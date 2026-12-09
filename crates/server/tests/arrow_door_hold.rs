//! What one Arrow stream can make the server hold or write, against what the
//! door charged for it. The heap is counted with a global allocator, which
//! sees the whole process, so the tests of this file take a lock and run one
//! at a time. The batches are built with `arrow_ipc`, because the fixtures
//! have none of these shapes.

mod arrow_common;
mod arrow_ipc;
mod common;

use arrow_common::*;
use arrow_ipc::*;
use common::{Feed, connect, opts};
use nwdb_server::{MAX_MESSAGE, Server, ServerOptions};
use nwdb_testkit::alloc::{Counting, live, max_single, peak, reset_peak};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: Counting = Counting;

static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const T: Duration = Duration::from_secs(120);

/// What the runtime, the client and the engine may allocate besides the
/// door's work while a test runs.
const SLACK: isize = 8 << 20;

async fn start(dir: &tempfile::TempDir, set: impl FnOnce(&mut ServerOptions)) -> Server {
    let mut o = opts(dir.path());
    set(&mut o);
    Server::start(o).await.unwrap()
}

/// Sends `message` as the first message of a new logs stream, half-closes,
/// and returns the statuses, the end, and the most heap that was live above
/// what was live before the message was sent.
async fn measure(server: &Server, message: Vec<u8>) -> (Vec<BatchStatus>, End, isize) {
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_LOGS, None).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let base = live();
    reset_peak();
    s.send(&message);
    drop(message);
    s.end();
    let (statuses, end) = s.finish(T).await;
    (statuses, end, peak() - base)
}

/// One million log records with no column at all. The message is a few
/// hundred bytes and declares no IPC data, so the decoding pool is charged
/// nothing for it; decoding it builds per-row tables (ids, resource and
/// scope ids, row lengths) and the first OTLP request before anything is
/// charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn log_records_without_columns_are_decoded_within_the_budget() {
    let _one = ONE_AT_A_TIME.lock().await;
    let budget = 8 << 20;
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.max_inflight_bytes = budget).await;
    let message = empty_logs(1, 1_000_000);
    let wire = message.len();
    let declared = nwdb_otap::Stream::new(nwdb_otap::Signal::Logs, Default::default())
        .measure(&message)
        .unwrap();
    let (statuses, end, grown) = measure(&server, message).await;
    eprintln!(
        "a message of {wire} bytes that declares {declared} IPC bytes: heap grew by {grown} \
         bytes with a budget of {budget}; {statuses:?} {end:?}"
    );
    assert_room_full(&server, "rows without columns").await;
    assert!(
        grown <= budget as isize + SLACK,
        "a message of {wire} bytes, charged {declared} bytes of IPC data, made the server hold \
         {grown} bytes; the whole budget is {budget}"
    );
    server.shutdown().await.unwrap();
}

/// Eight million attribute rows of six bytes each (a one-byte parent id, an
/// empty key, a one-byte type), compressed on the wire. The door charges the
/// bytes the IPC buffers declare; decoding them converts every id to four
/// bytes and keeps per-row lengths, an order and running sums.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attribute_rows_are_decoded_within_what_the_door_charged() {
    let _one = ONE_AT_A_TIME.lock().await;
    let n = 8_000_000;
    let attrs = payload(
        n,
        &[
            u8s("parent_id", vec![0; n]),
            strings("key", b"", n),
            u8s("type", vec![0; n]),
        ],
        &[],
        true,
    );
    let message = records(
        1,
        &[(LOGS, payload(1, &[], &[], false)), (LOG_ATTRS, attrs)],
    );
    let wire = message.len();
    let declared = nwdb_otap::Stream::new(nwdb_otap::Signal::Logs, Default::default())
        .measure(&message)
        .unwrap() as usize;
    // The decoding pool holds the declared bytes and a little more.
    let budget = 2 * (declared + (1 << 20));
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.max_inflight_bytes = budget).await;
    let (statuses, end, grown) = measure(&server, message).await;
    eprintln!(
        "{n} attribute rows in a message of {wire} bytes that declares {declared} IPC bytes: \
         heap grew by {grown} bytes ({:.1} times the declared bytes) with a budget of {budget}; \
         {statuses:?} {end:?}",
        grown as f64 / declared as f64
    );
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    assert_room_full(&server, "attribute rows").await;
    assert!(
        grown <= budget as isize + SLACK,
        "attribute rows declared as {declared} bytes made the server hold {grown} bytes; the \
         whole budget is {budget}"
    );
    server.shutdown().await.unwrap();
}

/// A log record whose resource has 512 attributes that all point at one
/// dictionary value of 1,000,000 bytes. Each attribute is under the decoder's
/// bound on one attribute, the batch is under its bound on OTLP bytes (2 GiB),
/// and the message is about a kilobyte. Its one OTLP request is 512 MB; it is
/// built in full before the door finds that it can never be charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_is_charged_before_it_is_built() {
    let _one = ONE_AT_A_TIME.lock().await;
    let budget = 64 << 20;
    let (n, value) = (512, vec![b'v'; 1_000_000]);
    let attrs = payload(
        n,
        &[
            u8s("parent_id", vec![0; n]),
            strings("key", b"k", n),
            u8s("type", vec![1; n]),
            dict_keys("str", 0, vec![0; n]),
        ],
        &[(0, vec![value.as_slice()])],
        true,
    );
    let logs = payload(
        1,
        &[
            structure("resource", 1, vec![u16s("id", vec![0])]),
            times("time_unix_nano", vec![1_700_000_000_000_000_000]),
        ],
        &[],
        true,
    );
    let message = records(7, &[(LOGS, logs), (RESOURCE_ATTRS, attrs)]);
    drop(value);
    let wire = message.len();
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.max_inflight_bytes = budget).await;
    let (statuses, end, grown) = measure(&server, message).await;
    eprintln!(
        "a message of {wire} bytes: heap grew by {grown} bytes, largest single allocation \
         {} bytes, with a budget of {budget}; {statuses:?} {end:?}",
        max_single()
    );
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    assert_room_full(&server, "large request").await;
    assert!(
        grown <= budget as isize + SLACK,
        "a message of {wire} bytes made the server build {grown} bytes before charging them; \
         the whole budget is {budget}"
    );
    server.shutdown().await.unwrap();
}

/// 32 log records, each with one attribute that points at a dictionary value
/// of 8 MiB, compressed on the wire to a few kilobytes. With the default
/// options every record is its own OTLP request of 8 MiB and is stored; the
/// decoder's bound on one batch (2 GiB of OTLP) allows 255 such records. An
/// export request is at most `MAX_MESSAGE` bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_message_stores_no_more_than_the_largest_export_request() {
    let _one = ONE_AT_A_TIME.lock().await;
    let rows = 32;
    let time = common::now_ns() as i64 - 1_000_000_000;
    let message = logs_with_large_attribute(3, rows, 8 << 20, time);
    let wire = message.len();
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let before = server.engine().stats();
    let t0 = Instant::now();
    let (statuses, end, grown) = measure(&server, message).await;
    let took = t0.elapsed();
    let after = server.engine().stats();
    let logged = after.bytes_ingested - before.bytes_ingested;
    eprintln!(
        "a message of {wire} bytes: {} records and {logged} bytes stored in {took:?}, heap grew \
         by {grown} bytes; {statuses:?} {end:?}",
        after.records_ingested - before.records_ingested
    );
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    assert_room_full(&server, "amplification").await;
    assert!(
        logged <= MAX_MESSAGE as u64,
        "a message of {wire} bytes made the server store {logged} bytes in {took:?}; one export \
         request is at most {MAX_MESSAGE}"
    );
    server.shutdown().await.unwrap();
}

/// Sixteen streams send the message of the first test at once, cut into
/// requests of 1 MiB. Each request is charged 28 MiB, so the streams take the
/// decoding pool one at a time, and each stream that waits holds its decoded
/// batch and its first request, built and not charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streams_that_wait_for_the_decoding_pool_hold_only_what_they_were_charged() {
    let _one = ONE_AT_A_TIME.lock().await;
    let budget = 64 << 20;
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.max_inflight_bytes = budget;
        o.arrow_request_bytes = 1 << 20;
    })
    .await;
    let message = empty_logs(1, 1_000_000);
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut streams = Vec::new();
    for _ in 0..16 {
        streams.push(Arrow::open(&mut send, ARROW_LOGS, None).await);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let base = live();
    reset_peak();
    for s in &mut streams {
        s.send(&message);
        s.end();
    }
    let mut ends = Vec::new();
    for s in &mut streams {
        let (statuses, end) = s.finish(T).await;
        ends.push((statuses.first().map(|s| s.status_code), end.code));
    }
    let grown = peak() - base;
    eprintln!(
        "16 streams of {} bytes each: heap grew by {grown} bytes with a budget of {budget}; \
         (status, end) {ends:?}",
        message.len()
    );
    assert_room_full(&server, "waiting streams").await;
    assert!(
        grown <= budget as isize + SLACK,
        "16 streams that sent {} bytes in all made the server hold {grown} bytes; the whole \
         budget is {budget}",
        16 * message.len()
    );
    server.shutdown().await.unwrap();
}
