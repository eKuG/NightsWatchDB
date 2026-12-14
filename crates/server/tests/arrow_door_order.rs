//! What an Arrow stream answers and stores when a batch cannot be stored
//! whole, when streams compete for the decoding pool and for the places among
//! the open streams, and when rows are skipped.

mod arrow_common;
mod arrow_ipc;
mod common;

use arrow_common::*;
use bytes::Bytes;
use common::{Feed, connect, opts};
use nwdb_server::{DECODE_FACTOR, DECODE_FIXED, LOGS_DECODE_FACTOR, Server, ServerOptions};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as V};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(30);

async fn start(dir: &tempfile::TempDir, set: impl FnOnce(&mut ServerOptions)) -> Server {
    let mut o = opts(dir.path());
    set(&mut o);
    Server::start(o).await.unwrap()
}

fn ingested(server: &Server) -> u64 {
    server.engine().stats().records_ingested
}

/// The decoder's limits as the door sets them for a decoding pool of `cap`.
fn door_limits(cap: usize, factor: usize) -> nwdb_otap::Limits {
    let d = nwdb_otap::Limits::default();
    let row = ((cap - DECODE_FIXED) / factor).min(64 << 20);
    nwdb_otap::Limits {
        max_ipc_bytes: d.max_ipc_bytes.min(cap as u64),
        max_row_bytes: d.max_row_bytes.min(row as u64),
        ..d
    }
}

/// A first message, a decoding pool and a request size such that its first
/// request fits the pool beside the message's IPC bytes and a later request
/// does not, while the decoder accepts every row.
fn first_fits_later_does_not() -> (Case, usize, usize) {
    for case in cases() {
        let (signal, factor) = match case.signal {
            Signal::Logs => (nwdb_otap::Signal::Logs, LOGS_DECODE_FACTOR),
            Signal::Traces => (nwdb_otap::Signal::Traces, DECODE_FACTOR),
            Signal::Metrics => continue,
        };
        let m = &case.messages[0];
        let s = nwdb_otap::Stream::new(signal, Default::default());
        let declared = s.measure(m).unwrap() as usize;
        let mut s = nwdb_otap::Stream::new(signal, Default::default());
        let lens: Vec<usize> = s
            .decode(m)
            .unwrap()
            .requests(1)
            .map(|r| r.unwrap().len() as usize)
            .collect();
        if lens.len() < 2 || lens[1..].iter().all(|l| *l <= lens[0]) {
            continue;
        }
        let cap = declared + factor * lens[0] + DECODE_FIXED;
        let mut s = nwdb_otap::Stream::new(signal, door_limits(cap, factor));
        if s.decode(m).is_ok() {
            return (case, cap, lens.len());
        }
    }
    panic!("no fixture has a later request larger than its first");
}

/// A first message whose later request cannot be charged is answered with a
/// permanent status, which makes the exporter drop the batch. Its first
/// request was stored by then: the sender believes the batch was refused,
/// and part of it is in the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_answered_with_a_permanent_status_has_none_of_its_rows_stored() {
    let (case, cap, requests) = first_fits_later_does_not();
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.max_inflight_bytes = 2 * cap;
        o.arrow_request_bytes = 1;
    })
    .await;
    let before = ingested(&server);
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, case.arrow_path(), None).await;
    s.send(&case.messages[0]);
    s.end();
    let (statuses, end) = s.finish(T).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stored = ingested(&server) - before;
    eprintln!(
        "{} message 0 ({requests} requests), decoding pool {cap}: {statuses:?} {end:?}, \
         {stored} requests stored",
        case.name
    );
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    let code = statuses[0].status_code;
    assert!(
        (code != INVALID_ARGUMENT && code != RESOURCE_EXHAUSTED) || stored == 0,
        "{}: the batch was answered {code} (the exporter drops it) after {stored} of its \
         requests were stored",
        case.name
    );
    assert_room_full(&server, "permanent status").await;
    server.shutdown().await.unwrap();
}

/// A one-span trace request whose OTLP is `len` bytes or a little more.
fn span_request(len: usize) -> Vec<u8> {
    let pad = |n: usize| {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![7; 16],
                        span_id: vec![7; 8],
                        name: "hold".into(),
                        start_time_unix_nano: common::now_ns(),
                        end_time_unix_nano: common::now_ns(),
                        attributes: vec![KeyValue {
                            key: "pad".into(),
                            value: Some(AnyValue {
                                value: Some(V::StringValue("p".repeat(n))),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec()
    };
    let base = pad(0).len();
    pad(len.saturating_sub(base))
}

/// Two streams each send a batch that the decoding pool can hold alone:
/// its IPC bytes and its request together. An unary export holds the pool
/// while both messages arrive; once it is durable both streams take their
/// IPC bytes, and then neither request fits beside the other stream's IPC
/// bytes: each holds what the other waits for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_streams_whose_batches_each_fit_the_decoding_pool_are_both_answered() {
    let case = load("traces-basic");
    let m = &case.messages[0];
    let declared = case.declared(0) as usize;
    let mut s = nwdb_otap::Stream::new(nwdb_otap::Signal::Traces, Default::default());
    let lens: Vec<usize> = s
        .decode(m)
        .unwrap()
        .requests(4 << 20)
        .map(|r| r.unwrap().len() as usize)
        .collect();
    assert_eq!(lens.len(), 1);
    let request = DECODE_FACTOR * lens[0] + DECODE_FIXED;
    let cap = 2 * declared + request - 1;
    // The export holds so much that no stream can take its IPC bytes.
    let hog = span_request((declared + request - DECODE_FIXED) / DECODE_FACTOR + 1);
    let held = (DECODE_FACTOR * hog.len() + DECODE_FIXED).min(cap);
    assert!(
        held > cap - declared && declared + request <= cap,
        "declared {declared}, request {request}, export {held}"
    );

    let dir = tempfile::tempdir().unwrap();
    let mut gate = None;
    let server = start(&dir, |o| {
        o.max_inflight_bytes = 2 * cap;
        o.budget_wait = Duration::from_secs(1);
        gate = Some(sync_gate(o));
    })
    .await;
    let gate = gate.unwrap();
    let addr = server.otlp_grpc_addr();
    let deadline = Instant::now() + T;
    let wait_for = |pool: usize, want: usize, what: &str| {
        let free = server.door_room()[pool].0;
        assert!(
            Instant::now() < deadline,
            "{what}: {free} free, {want} expected"
        );
        free != want
    };

    gate.store(true, Ordering::SeqCst);
    let export = tokio::spawn(export(addr, OTLP_TRACES, None, grpc(false, &hog)));
    while wait_for(2, cap - held, "the export holds its charge") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut a_send = connect::<Feed>(addr).await;
    let mut b_send = connect::<Feed>(addr).await;
    let mut a = Arrow::open(&mut a_send, ARROW_TRACES, None).await;
    let mut b = Arrow::open(&mut b_send, ARROW_TRACES, None).await;
    a.send(m);
    b.send(m);
    // Both messages read: the bytes-read pool holds them and the export.
    while wait_for(1, cap - hog.len() - 2 * m.len(), "both messages read") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.store(false, Ordering::SeqCst);
    assert_eq!(export.await.unwrap(), OK);
    a.end();
    b.end();
    let (a_statuses, a_end) = a.finish(T).await;
    let (b_statuses, b_end) = b.finish(T).await;
    eprintln!(
        "declared {declared}, request {request}, pool {cap}: A {a_statuses:?} {a_end:?}, \
         B {b_statuses:?} {b_end:?}"
    );
    assert_room_full(&server, "two streams").await;
    for (name, statuses, end) in [("A", &a_statuses, &a_end), ("B", &b_statuses, &b_end)] {
        assert!(
            statuses.len() == 1 && statuses[0].status_code == OK,
            "stream {name}: {statuses:?} {end:?}"
        );
    }
    server.shutdown().await.unwrap();
}

/// Log records with no time are not stored (the OTLP door counts them and
/// says so in its reply). An Arrow batch of such records gets a plain OK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn log_records_the_store_skips_are_reported_in_the_batch_status() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let before = ingested(&server);
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_LOGS, None).await;
    s.send(&arrow_ipc::empty_logs(5, 1000));
    s.end();
    let (statuses, end) = s.finish(T).await;
    let stored = ingested(&server) - before;
    eprintln!("1000 records without a time: {statuses:?} {end:?}, {stored} stored");
    assert_room_full(&server, "skipped rows").await;
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    assert_eq!(stored, 0);
    let st = &statuses[0];
    assert!(
        st.status_code != OK || !st.status_message.is_empty(),
        "1000 log records were dropped and the batch was answered {st:?}"
    );
    server.shutdown().await.unwrap();
}

/// One client opens `max_arrow_streams` streams and keeps them alive with an
/// empty message now and then. Another client's stream is refused at once,
/// each time it tries, for as long as the first client wants.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_client_cannot_keep_other_clients_streams_out_longer_than_budget_wait() {
    let dir = tempfile::tempdir().unwrap();
    let budget_wait = Duration::from_millis(500);
    let server = start(&dir, |o| {
        o.max_arrow_streams = 2;
        o.arrow_idle_timeout = Duration::from_secs(1);
        o.budget_wait = budget_wait;
    })
    .await;
    let addr = server.otlp_grpc_addr();
    let mut held_send = connect::<Feed>(addr).await;
    let mut held = Vec::new();
    for _ in 0..2 {
        let mut s = Arrow::open(&mut held_send, ARROW_TRACES, None).await;
        s.send(&[]);
        assert_eq!(s.status(T).await.status_code, OK);
        held.push(s);
    }
    let keep = tokio::spawn(async move {
        let until = Instant::now() + Duration::from_secs(8);
        while Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(400)).await;
            let mut alive = Vec::new();
            for mut s in held {
                s.raw(Bytes::from_static(&[0, 0, 0, 0, 0]));
                // A stream the server asks to end, to make room for another
                // client, ends instead of answering.
                if let Event::Status(_) = s.next(T).await {
                    alive.push(s);
                }
            }
            held = alive;
        }
        for s in &mut held {
            s.end();
        }
        held
    });

    // The other client tries every 200 ms for ten times budget_wait.
    let case = load("traces-basic");
    let mut send = connect::<Feed>(addr).await;
    let t0 = Instant::now();
    let (mut tries, mut ok) = (0, false);
    while !ok && t0.elapsed() < 10 * budget_wait {
        tries += 1;
        let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
        s.send(&case.messages[0]);
        s.end();
        let (statuses, _) = s.finish(T).await;
        ok = statuses.iter().any(|st| st.status_code == OK);
        if !ok {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    let mut held = keep.await.unwrap();
    for s in &mut held {
        let _ = s.finish(T).await;
    }
    assert_room_full(&server, "held streams").await;
    assert!(
        ok,
        "another client's {tries} streams were all refused over {:?}; budget_wait is \
         {budget_wait:?}",
        t0.elapsed()
    );
    server.shutdown().await.unwrap();
}

/// A stream's sender has half-closed while its batch is not durable yet, and
/// another stream asks for its place. Once the batch is durable the stream
/// sends the status it owes and ends `UNAVAILABLE` with the reason, and the
/// other stream is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_asked_to_end_after_its_sender_closed_still_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut gate = None;
    let server = start(&dir, |o| {
        o.max_arrow_streams = 1;
        o.budget_wait = Duration::from_secs(8);
        gate = Some(sync_gate(o));
    })
    .await;
    let gate = gate.unwrap();
    let addr = server.otlp_grpc_addr();
    let case = load("traces-basic");
    let before = ingested(&server);

    gate.store(true, Ordering::SeqCst);
    let mut send = connect::<Feed>(addr).await;
    let mut first = Arrow::open(&mut send, ARROW_TRACES, None).await;
    first.send(&case.messages[0]);
    first.end();
    let t0 = Instant::now();
    while ingested(&server) == before {
        assert!(t0.elapsed() < T, "the batch was never taken");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // The stream has seen its sender's half-close and waits for its batch.
    first.quiet(Duration::from_millis(300)).await;

    let mut other_send = connect::<Feed>(addr).await;
    let mut other = Arrow::open(&mut other_send, ARROW_TRACES, None).await;
    first.quiet(Duration::from_millis(300)).await;
    gate.store(false, Ordering::SeqCst);

    let (statuses, end) = first.finish(Duration::from_secs(10)).await;
    assert_all_ok(&statuses, &case.ids()[..1], "asked after its sender closed");
    assert_eq!(end.code, UNAVAILABLE, "{end:?}");
    assert!(end.message.contains("max_arrow_streams"), "{end:?}");

    other.send(&case.messages[0]);
    other.end();
    let (later, later_end) = other.finish(T).await;
    assert!(
        later.iter().any(|st| st.status_code == OK),
        "the stream that waited was not served: {later:?} {later_end:?}"
    );
    assert_room_full(&server, "a stream asked after its sender closed").await;
    let c = stats(&server).await;
    assert_eq!(c["arrow_streams_ended_asked"], 1, "{c}");
    server.shutdown().await.unwrap();
}

/// A stream has just got the only place and has not sent its first message
/// when another stream asks for the place. The first keeps it while its first
/// message is read: the message is stored and answered. The other is served
/// after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_keeps_its_place_while_its_first_message_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.max_arrow_streams = 1;
        o.budget_wait = Duration::from_secs(8);
    })
    .await;
    let addr = server.otlp_grpc_addr();
    let case = load("traces-basic");
    let mut send = connect::<Feed>(addr).await;
    let mut first = Arrow::open(&mut send, ARROW_TRACES, None).await;
    let t0 = Instant::now();
    while stats(&server).await["arrow_streams_opened"] != 1 {
        assert!(t0.elapsed() < T, "the first stream never got its place");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut other_send = connect::<Feed>(addr).await;
    let mut other = Arrow::open(&mut other_send, ARROW_TRACES, None).await;
    // Long enough for the other stream's request to reach the door.
    tokio::time::sleep(Duration::from_millis(200)).await;
    first.send(&case.messages[0]);
    first.end();
    let (statuses, end) = first.finish(T).await;
    other.send(&case.messages[0]);
    other.end();
    let (later, later_end) = other.finish(T).await;
    eprintln!("first: {statuses:?} {end:?}; other: {later:?} {later_end:?}");
    assert_room_full(&server, "a place kept for a first message").await;
    assert!(
        statuses.iter().any(|st| st.status_code == OK),
        "the stream that had the place lost it before its first message was read: \
         {statuses:?} {end:?}"
    );
    assert!(
        later.iter().any(|st| st.status_code == OK),
        "the stream that waited was not served: {later:?} {later_end:?}"
    );
    server.shutdown().await.unwrap();
}

/// One client keeps `max_arrow_streams` streams open and opens a new one at
/// once each time one of them ends, for as long as the test runs. Another
/// client's streams are still served, each within `budget_wait`: a stream
/// that waits for a place gets the first place freed, and keeps it while it
/// reads its first message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_reopens_at_once_cannot_keep_other_clients_streams_out() {
    let dir = tempfile::tempdir().unwrap();
    let budget_wait = Duration::from_millis(500);
    let server = start(&dir, |o| {
        o.max_arrow_streams = 2;
        o.arrow_idle_timeout = Duration::from_secs(1);
        o.budget_wait = budget_wait;
    })
    .await;
    let addr = server.otlp_grpc_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let mut holders = Vec::new();
    for _ in 0..2 {
        let stop = stop.clone();
        holders.push(tokio::spawn(async move {
            let mut send = connect::<Feed>(addr).await;
            let mut opened = 0;
            while !stop.load(Ordering::SeqCst) {
                let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
                opened += 1;
                s.send(&[]);
                // Kept alive until it ends; then the next opens at once.
                while let Event::Status(_) = s.next(T).await {
                    if stop.load(Ordering::SeqCst) {
                        s.end();
                        let _ = s.finish(T).await;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    s.send(&[]);
                }
            }
            opened
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    let case = load("traces-basic");
    let mut send = connect::<Feed>(addr).await;
    let mut tries = Vec::new();
    for _ in 0..5 {
        let t0 = Instant::now();
        let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
        s.send(&case.messages[0]);
        s.end();
        let (statuses, end) = s.finish(T).await;
        let ok = statuses.iter().any(|st| st.status_code == OK);
        tries.push((ok, t0.elapsed(), end.code, end.message));
    }
    stop.store(true, Ordering::SeqCst);
    let mut opened = 0;
    for h in holders {
        opened += h.await.unwrap();
    }
    eprintln!("the holding client opened {opened} streams; the other client's tries: {tries:?}");
    assert_room_full(&server, "streams reopened at once").await;
    for (ok, took, end, why) in &tries {
        assert!(
            *ok && *took < budget_wait + Duration::from_millis(500),
            "a stream of another client was answered {ok} after {took:?} (end {end} {why:?}); \
             budget_wait is {budget_wait:?}: {tries:?}"
        );
    }
    server.shutdown().await.unwrap();
}
