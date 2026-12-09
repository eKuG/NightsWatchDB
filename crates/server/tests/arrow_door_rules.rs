//! How an Arrow stream answers what it cannot store, and the bounds on what
//! a stream may hold. Every test ends with everything the door shares given
//! back.

mod arrow_common;
mod common;

use arrow_common::*;
use bytes::Bytes;
use common::{Feed, connect, frame, hpack_str, opts, read_frame};
use nwdb_otlp::METRICS_DECODE_FIXED;
use nwdb_server::{
    DECODE_FACTOR, DECODE_FIXED, LOGS_DECODE_FACTOR, METRICS_DOOR_FACTOR, Server, ServerOptions,
};
use serde_json::Value;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(30);

async fn start(dir: &tempfile::TempDir, set: impl FnOnce(&mut ServerOptions)) -> Server {
    let mut o = opts(dir.path());
    set(&mut o);
    Server::start(o).await.unwrap()
}

async fn flush(server: &Server) {
    let engine = server.engine().clone();
    tokio::task::spawn_blocking(move || engine.flush().unwrap())
        .await
        .unwrap();
}

fn ingested(server: &Server) -> u64 {
    server.engine().stats().records_ingested
}

async fn wait_ingested(server: &Server, n: u64) {
    let deadline = Instant::now() + T;
    while ingested(server) < n {
        assert!(
            Instant::now() < deadline,
            "{} of {n} stored",
            ingested(server)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// An unary export of the first expected request of traces-basic: OK.
async fn otlp_works(server: &Server) {
    let case = load("traces-basic");
    let code = export(
        server.otlp_grpc_addr(),
        OTLP_TRACES,
        None,
        grpc(false, &case.expected[0]),
    )
    .await;
    assert_eq!(code, OK);
}

fn garbage(id: i64) -> Vec<u8> {
    // A spans payload whose record is not Arrow IPC.
    batch_with(id, 40, b"not an arrow ipc stream")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_message_that_is_not_valid_gets_a_permanent_status() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;

    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&garbage(7));
    let (statuses, end) = s.finish(T).await;
    assert_eq!(statuses.len(), 1, "{statuses:?}");
    assert_eq!(
        (statuses[0].batch_id, statuses[0].status_code),
        (7, INVALID_ARGUMENT)
    );
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");

    // Not protobuf: there is no batch to answer, so the stream ends with the
    // status.
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(b"\xff\xff\xff");
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!(
        (end.code, end.trailers_only),
        (INVALID_ARGUMENT, true),
        "{end:?}"
    );
    assert_room_full(&server, "garbage first").await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_message_that_is_not_valid_ends_the_stream_without_its_status() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-basic");
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&case.messages[0]);
    s.send(&garbage(99));
    let (statuses, end) = s.finish(T).await;
    assert_all_ok(&statuses, &case.ids(), "garbage later");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert_room_full(&server, "garbage later").await;
    server.shutdown().await.unwrap();
}

/// What the decoding pool must grant at once for each message of a case: its
/// declared IPC bytes, held while the largest request of one row (a span, a
/// log record or a data point) is charged as the OTLP door charges a request.
/// With `arrow_request_bytes` 1 every request the door cuts is one row.
fn needs(case: &Case) -> Vec<usize> {
    let (factor, fixed) = match case.signal {
        Signal::Traces => (DECODE_FACTOR, DECODE_FIXED),
        Signal::Logs => (LOGS_DECODE_FACTOR, DECODE_FIXED),
        Signal::Metrics => (METRICS_DOOR_FACTOR, METRICS_DECODE_FIXED),
    };
    let mut s = nwdb_otap::Stream::new(case.signal, Default::default());
    case.messages
        .iter()
        .map(|m| {
            let declared = s.measure(m).unwrap() as usize;
            let largest = s.decode(m).unwrap().plan(1).largest as usize;
            declared + factor * largest + fixed
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_larger_than_the_decoding_pool_is_too_large() {
    // The first message: the pool is half of max_inflight_bytes. Its batch
    // is cut into requests of one row, so it is too large only when one row
    // does not fit beside its IPC bytes. As one request the metrics batch
    // would need more than the pool, which the OTLP door refuses for metrics.
    for name in ["traces-basic", "metrics-gauge-sum"] {
        let case = load(name);
        let need = needs(&case)[0];
        if case.signal == Signal::Metrics {
            let mut s = nwdb_otap::Stream::new(Signal::Metrics, Default::default());
            let declared = s.measure(&case.messages[0]).unwrap() as usize;
            let whole = s.decode(&case.messages[0]).unwrap().otlp_len() as usize;
            assert!(declared + METRICS_DOOR_FACTOR * whole + METRICS_DECODE_FIXED > need);
        }
        for (work, ok) in [(need, true), (need - 1, false)] {
            let dir = tempfile::tempdir().unwrap();
            let server = start(&dir, |o| {
                o.max_inflight_bytes = 2 * work;
                o.arrow_request_bytes = 1;
            })
            .await;
            let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
            let (statuses, end) = run_case(&mut send, &case, None).await;
            let want = if ok { OK } else { RESOURCE_EXHAUSTED };
            assert_eq!(statuses.len(), 1, "{name}: {statuses:?}");
            assert_eq!(statuses[0].status_code, want, "{name} {work}: {statuses:?}");
            assert_eq!((end.code, end.trailers_only), (OK, false));
            assert_room_full(&server, "too large first").await;
            server.shutdown().await.unwrap();
        }
    }

    // A later message: no status for it, and the stream ends UNAVAILABLE.
    let (case, n, needs) = cases()
        .into_iter()
        .filter(|c| c.signal == Signal::Traces)
        .find_map(|c| {
            let needs = needs(&c);
            let n =
                (1..needs.len()).find(|&n| needs[n] > needs[..n].iter().copied().max().unwrap())?;
            Some((c, n, needs))
        })
        .expect("a message that needs more than every one before it");
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.max_inflight_bytes = 2 * (needs[n] - 1);
        o.arrow_request_bytes = 1;
    })
    .await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let (statuses, end) = run_case(&mut send, &case, None).await;
    assert_all_ok(&statuses, &case.ids()[..n], "before the large one");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert_room_full(&server, "too large later").await;
    server.shutdown().await.unwrap();
}

/// Replies without what counts copies a merge has not dropped yet: the
/// `points` of the list of metrics and the `points_read` of a query.
/// A first message whose decoding alone needs more than the decoding pool
/// can ever grant gets a permanent status that names what to change, and
/// nothing of it is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_message_that_needs_more_than_the_decoding_pool_names_the_remedy() {
    let case = load("traces-basic");
    let declared = case.declared(0) as usize;
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.max_inflight_bytes = 2 * (declared - 1)).await;
    let before = ingested(&server);
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&case.messages[0]);
    s.end();
    let (statuses, end) = s.finish(T).await;
    assert_eq!(statuses.len(), 1, "{statuses:?} {end:?}");
    let st = &statuses[0];
    assert_eq!(st.status_code, RESOURCE_EXHAUSTED, "{st:?}");
    for remedy in ["exporter's batch size", "max_inflight_bytes"] {
        assert!(st.status_message.contains(remedy), "{st:?}");
    }
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
    assert_eq!(ingested(&server), before);
    assert_room_full(&server, "decoding needs more than the pool").await;
    server.shutdown().await.unwrap();
}

/// `arrow_batch_bytes` bounds the OTLP one batch is stored as. A first
/// message over it gets a permanent status that names the exporter's batch
/// size, and nothing of it is stored; one at the bound is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_over_arrow_batch_bytes_is_too_large_and_nothing_of_it_is_stored() {
    let case = load("traces-basic");
    let mut d = nwdb_otap::Stream::new(nwdb_otap::Signal::Traces, Default::default());
    let total = d
        .decode(&case.messages[0])
        .unwrap()
        .plan(4 << 20)
        .total_bytes as usize;
    for (bound, ok) in [(total, true), (total - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let server = start(&dir, |o| o.arrow_batch_bytes = bound).await;
        let before = ingested(&server);
        let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
        let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
        s.send(&case.messages[0]);
        s.end();
        let (statuses, end) = s.finish(T).await;
        assert_eq!(statuses.len(), 1, "{bound}: {statuses:?} {end:?}");
        let st = &statuses[0];
        if ok {
            assert_eq!(st.status_code, OK, "{bound}: {st:?}");
            assert!(ingested(&server) > before);
        } else {
            assert_eq!(st.status_code, RESOURCE_EXHAUSTED, "{bound}: {st:?}");
            for remedy in ["arrow_batch_bytes", "exporter's batch size"] {
                assert!(st.status_message.contains(remedy), "{st:?}");
            }
            assert_eq!(ingested(&server), before);
        }
        assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
        assert_room_full(&server, "arrow_batch_bytes").await;
        server.shutdown().await.unwrap();
    }
}

/// The first message of logs-basic as the door cuts it with
/// `arrow_request_bytes` 1: its rows and its requests.
fn logs_basic_cut() -> (Case, u64, u64) {
    let case = load("logs-basic");
    let mut d = nwdb_otap::Stream::new(nwdb_otap::Signal::Logs, Default::default());
    let batch = d.decode(&case.messages[0]).unwrap();
    let (rows, requests) = (batch.rows(), batch.plan(1).requests);
    assert!(requests > 2, "{requests} requests");
    (case, rows, requests)
}

/// The store refuses a request while its buffer is full, which clears as it
/// flushes. A request of a batch that the store refuses for a moment is
/// offered again until it is taken: the batch is answered OK once, every row
/// is stored once (log records have no identity that would hide a second
/// copy), and the stream goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_the_store_refuses_for_a_moment_is_stored_once_when_there_is_room() {
    let (case, rows, requests) = logs_basic_cut();
    let dir = tempfile::tempdir().unwrap();
    // Below buffer_bytes: only a flush empties the buffer, so every request
    // after the first is refused until the test flushes.
    let server = start(&dir, |o| {
        o.engine.max_buffered_bytes = 1;
        o.arrow_request_bytes = 1;
        o.budget_wait = Duration::from_secs(5);
    })
    .await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_LOGS, None).await;
    s.send(&case.messages[0]);
    let done = Arc::new(AtomicBool::new(false));
    let flusher = {
        let (engine, done) = (server.engine().clone(), done.clone());
        tokio::spawn(async move {
            let mut flushes = 0;
            while !done.load(Ordering::SeqCst) && flushes < 1000 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let e = engine.clone();
                tokio::task::spawn_blocking(move || e.flush().unwrap())
                    .await
                    .unwrap();
                flushes += 1;
            }
        })
    };
    let st = s.status(T).await;
    done.store(true, Ordering::SeqCst);
    flusher.await.unwrap();
    assert_eq!((st.batch_id, st.status_code), (case.ids()[0], OK), "{st:?}");
    s.end();
    let (more, end) = s.finish(T).await;
    assert!(more.is_empty(), "{more:?}");
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
    flush(&server).await;
    let engine = server.engine().stats();
    assert_eq!(engine.records_ingested, requests);
    assert_eq!(engine.log_rows, rows, "rows stored");
    let c = stats(&server).await;
    for (name, want) in [
        ("arrow_batches_ok", 1),
        ("arrow_batches_without_status", 0),
        ("arrow_batches_without_status_partly_stored", 0),
        ("arrow_requests_stored", requests),
        ("arrow_streams_opened", 1),
        ("arrow_streams_ended_sender_closed", 1),
    ] {
        assert_eq!(c[name], want, "{name}: {c}");
    }
    assert_room_full(&server, "refused for a moment").await;
    server.shutdown().await.unwrap();
}

/// A later request that the store still refuses after `budget_wait` ends the
/// stream without a status for its batch, as for any later request that
/// cannot be stored: the sender sends the batch again, and what was stored
/// of it is stored twice. The counters say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_the_store_refuses_beyond_budget_wait_ends_the_stream_without_a_status() {
    let (case, _, _) = logs_basic_cut();
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.engine.max_buffered_bytes = 1;
        o.arrow_request_bytes = 1;
        o.budget_wait = Duration::from_millis(300);
    })
    .await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_LOGS, None).await;
    s.send(&case.messages[0]);
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty(), "{statuses:?}");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert!(end.message.contains("buffered"), "{end:?}");
    assert_eq!(server.engine().stats().records_ingested, 1);
    let c = stats(&server).await;
    for (name, want) in [
        ("arrow_batches_ok", 0),
        ("arrow_batches_unavailable", 0),
        ("arrow_batches_without_status", 1),
        ("arrow_batches_without_status_partly_stored", 1),
        ("arrow_requests_stored", 1),
        ("arrow_streams_ended_error", 1),
    ] {
        assert_eq!(c[name], want, "{name}: {c}");
    }
    flush(&server).await;
    assert_room_full(&server, "refused beyond budget_wait").await;
    server.shutdown().await.unwrap();
}

fn without_copies(replies: Vec<Vec<u8>>) -> Vec<Value> {
    fn strip(v: &mut Value) {
        match v {
            Value::Object(m) => {
                m.remove("points");
                m.remove("points_read");
                m.values_mut().for_each(strip);
            }
            Value::Array(a) => a.iter_mut().for_each(strip),
            _ => {}
        }
    }
    replies
        .iter()
        .map(|r| {
            let mut v = serde_json::from_slice(r).unwrap();
            strip(&mut v);
            v
        })
        .collect()
}

/// An engine without room answers the batch UNAVAILABLE and the stream goes
/// on. The batch sent again on a new stream, from the start, is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_engine_without_room_answers_unavailable_and_the_stream_goes_on() {
    for name in ["traces-stream-dict-growth", "metrics-stream-dict-growth"] {
        let dir = tempfile::tempdir().unwrap();
        // Below buffer_bytes: only an explicit flush empties the buffer.
        let server = start(&dir, |o| o.engine.max_buffered_bytes = 1).await;
        let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
        let case = load(name);
        let ids = case.ids();
        let mut s = Arrow::open(&mut send, case.arrow_path(), None).await;
        s.send(&case.messages[0]);
        let st = s.status(T).await;
        assert_eq!((st.batch_id, st.status_code), (ids[0], OK), "{name}");
        s.send(&case.messages[1]);
        let st = s.status(T).await;
        assert_eq!(
            (st.batch_id, st.status_code),
            (ids[1], UNAVAILABLE),
            "{name}: {st:?}"
        );
        flush(&server).await;
        s.send(&case.messages[2]);
        let st = s.status(T).await;
        assert_eq!((st.batch_id, st.status_code), (ids[2], OK), "{st:?}");
        s.end();
        let (more, end) = s.finish(T).await;
        assert!(more.is_empty());
        assert_eq!(end.code, OK);
        flush(&server).await;

        // The sender sends the refused batch again on a new stream, where it
        // needs the dictionaries of the one before it.
        let mut s = Arrow::open(&mut send, case.arrow_path(), None).await;
        for n in 0..=1 {
            s.send(&case.messages[n]);
            let st = s.status(T).await;
            assert_eq!((st.batch_id, st.status_code), (ids[n], OK), "{st:?}");
            flush(&server).await;
        }
        s.end();
        assert_eq!(s.finish(T).await.1.code, OK);

        // What message 0 holds, stored twice, is read once. For traces the
        // view of each trace shows it once (the list counts both copies of a
        // span until a merge drops one, as for any retry that crosses a
        // flush); for metrics a point of the same series and time is one
        // point (the counts of stored rows still include the copy).
        let dir2 = tempfile::tempdir().unwrap();
        let otlp = start(&dir2, |_| {}).await;
        for e in &case.expected[..3] {
            let code = export(
                otlp.otlp_grpc_addr(),
                case.otlp_path(),
                None,
                grpc(false, e),
            )
            .await;
            assert_eq!(code, OK);
        }
        flush(&otlp).await;
        let (got, want) = (
            read_back(&server, &case).await,
            read_back(&otlp, &case).await,
        );
        assert!(want.len() > 1, "{name}: nothing stored");
        let (got, want) = match case.signal {
            Signal::Metrics => (without_copies(got), without_copies(want)),
            _ => (
                without_copies(got[1..].to_vec()),
                without_copies(want[1..].to_vec()),
            ),
        };
        assert_eq!(got, want, "{name}");
        assert_room_full(&server, "engine without room").await;
        server.shutdown().await.unwrap();
        otlp.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dictionary_pool_bounds_streams_and_not_otlp_calls() {
    let case = load("traces-stream-dict-growth");
    let dicts: Vec<u64> = case.decoded().into_iter().map(|(_, d)| d).collect();
    let (first, last) = (dicts[0] as usize, *dicts.iter().max().unwrap() as usize);
    assert!(first > 0 && last > first, "{dicts:?}");

    // One stream's dictionaries: just enough, and one byte short.
    for (pool, ok) in [(last, true), (last - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let server = start(&dir, |o| o.arrow_dictionary_bytes = pool).await;
        let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
        let (statuses, end) = run_case(&mut send, &case, None).await;
        if ok {
            assert_all_ok(&statuses, &case.ids(), "pool just large enough");
            assert_eq!(end.code, OK);
        } else {
            let n = dicts.iter().position(|&d| d as usize > pool).unwrap();
            assert_all_ok(&statuses, &case.ids()[..n], "pool one byte short");
            assert_eq!(
                (end.code, end.trailers_only),
                (UNAVAILABLE, false),
                "{end:?}"
            );
        }
        assert_room_full(&server, "dictionary bound").await;
        server.shutdown().await.unwrap();
    }

    // One idle stream holds the whole pool. The next stream that needs room
    // asks it to end: it owes no status, so it ends UNAVAILABLE without one,
    // and the newcomer is served. OTLP calls never wait for the pool.
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.arrow_dictionary_bytes = first).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let mut a = Arrow::open(&mut send, ARROW_TRACES, None).await;
    a.send(&case.messages[0]);
    assert_eq!(a.status(T).await.status_code, OK);
    assert_eq!(server.door_room()[3], (0, first));
    otlp_works(&server).await;
    let mut b = Arrow::open(&mut send, ARROW_TRACES, None).await;
    b.send(&case.messages[0]);
    assert_eq!(b.status(T).await.status_code, OK);
    let (statuses, end) = a.finish(T).await;
    assert!(statuses.is_empty(), "{statuses:?}");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert!(end.message.contains("arrow_dictionary_bytes"), "{end:?}");
    b.end();
    assert_eq!(b.finish(T).await.1.code, OK);
    assert_room_full(&server, "pool given back").await;
    let (statuses, _) = run_case(&mut send, &case, None).await;
    assert!(statuses.iter().all(|s| s.status_code == OK) && !statuses.is_empty());
    assert_room_full(&server, "dictionary pool").await;
    server.shutdown().await.unwrap();
}

/// A stream reads no message past `arrow_max_unacked` batches without a
/// status. Within `budget_wait` it goes on once a status leaves; after it the
/// stream ends UNAVAILABLE with the statuses it owes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unacknowledged_batches_are_bounded() {
    let case = load("traces-stream-dict-growth");
    let ids = case.ids();
    for (wait, ok) in [
        (Duration::from_secs(10), true),
        (Duration::from_millis(300), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut held = None;
        let server = start(&dir, |o| {
            o.arrow_max_unacked = 2;
            o.budget_wait = wait;
            held = Some(sync_gate(o));
        })
        .await;
        let held = held.unwrap();
        let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
        let before = ingested(&server);
        held.store(true, Ordering::SeqCst);
        let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
        for m in &case.messages[..4] {
            s.send(m);
        }
        s.end();
        wait_ingested(&server, before + 2).await;
        tokio::time::sleep(Duration::from_millis(if ok { 200 } else { 600 })).await;
        assert_eq!(ingested(&server), before + 2, "read past the bound");
        held.store(false, Ordering::SeqCst);
        let (statuses, end) = s.finish(T).await;
        if ok {
            assert_all_ok(&statuses, &ids[..4], "within budget_wait");
            assert_eq!(end.code, OK);
        } else {
            assert_all_ok(&statuses, &ids[..2], "past budget_wait");
            assert_eq!(
                (end.code, end.trailers_only),
                (UNAVAILABLE, false),
                "{end:?}"
            );
        }
        assert_room_full(&server, "unacked").await;
        server.shutdown().await.unwrap();
    }
}

/// A stream silent for `arrow_idle_timeout` ends with status OK. While it
/// waits it holds no call slot and nothing of the byte pools, only its
/// dictionaries and its place among the open streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_stream_holds_nothing_and_ends() {
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(2);
    let server = start(&dir, |o| o.arrow_idle_timeout = idle).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-stream-dict-growth");
    let full = server.door_room();

    // Never sends.
    let t0 = Instant::now();
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    tokio::time::sleep(idle / 4).await;
    let room = server.door_room();
    assert_eq!(room[..4], full[..4]);
    assert_eq!(room[4].0, full[4].0 - 1);
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!((end.code, end.trailers_only), (OK, true), "{end:?}");
    assert!(t0.elapsed() >= idle);

    // Sends now and then, each time within the timeout.
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    for m in &case.messages[..3] {
        s.send(m);
        assert_eq!(s.status(T).await.status_code, OK);
        tokio::time::sleep(idle / 4).await;
        let room = server.door_room();
        assert_eq!(room[..3], full[..3], "idle between messages");
        assert!(room[3].0 < full[3].0, "the dictionaries are held");
    }
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
    assert_room_full(&server, "idle").await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_ends_at_its_maximum_age() {
    let dir = tempfile::tempdir().unwrap();
    let age = Duration::from_millis(1500);
    let server = start(&dir, |o| o.arrow_max_age = age).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-stream-dict-growth");
    let t0 = Instant::now();
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&case.messages[0]);
    assert_eq!(s.status(T).await.status_code, OK);
    tokio::time::sleep(age / 2).await;
    s.send(&case.messages[1]);
    assert_eq!(s.status(T).await.status_code, OK);
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
    let took = t0.elapsed();
    assert!(
        took >= age && took < age + Duration::from_secs(5),
        "{took:?}"
    );
    assert_room_full(&server, "age").await;
    server.shutdown().await.unwrap();
}

/// `max_arrow_streams` bounds the open streams. A stream that finds every
/// place taken asks the stream that has owed no status for the longest to
/// end; that one owes none, so it ends UNAVAILABLE without a status, and the
/// newcomer is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_streams_are_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.max_arrow_streams = 2).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-basic");
    let mut open = Vec::new();
    for _ in 0..2 {
        let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
        s.send(&case.messages[0]);
        assert_eq!(s.status(T).await.status_code, OK);
        open.push(s);
    }
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    let mut first = open.remove(0);
    let (statuses, end) = first.finish(T).await;
    assert!(statuses.is_empty(), "{statuses:?}");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert!(end.message.contains("max_arrow_streams"), "{end:?}");
    let c = stats(&server).await;
    assert_eq!(c["arrow_streams_ended_asked"], 1, "{c}");
    for m in &case.messages {
        s.send(m);
    }
    s.end();
    let (statuses, end) = s.finish(T).await;
    assert_all_ok(&statuses, &case.ids(), "the newcomer");
    assert_eq!(end.code, OK);
    otlp_works(&server).await;
    let mut second = open.remove(0);
    second.end();
    assert_eq!(second.finish(T).await.1.code, OK);
    assert_room_full(&server, "open streams").await;
    server.shutdown().await.unwrap();
}

/// A newcomer asks a stream that owes no status to end before one that owes
/// one. When every stream owes one, the stream that has owed none for the
/// longest is asked: it reads nothing more, sends the statuses it owes as
/// their batches become durable, then ends UNAVAILABLE; the newcomer waits
/// for its place up to `budget_wait`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newcomer_asks_a_quiet_stream_to_end_and_its_batches_are_answered_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut gate = None;
    let server = start(&dir, |o| {
        o.max_arrow_streams = 2;
        o.budget_wait = Duration::from_secs(3);
        gate = Some(sync_gate(o));
    })
    .await;
    let gate = gate.unwrap();
    let case = load("traces-basic");
    let ids = case.ids();
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;

    let mut quiet = Arrow::open(&mut send, ARROW_TRACES, None).await;
    quiet.send(&case.messages[0]);
    assert_eq!(quiet.status(T).await.status_code, OK);
    let before = ingested(&server);
    gate.store(true, Ordering::SeqCst);
    let mut busy = Arrow::open(&mut send, ARROW_TRACES, None).await;
    busy.send(&case.messages[0]);
    wait_ingested(&server, before + 1).await;

    // The quiet stream makes room; the busy one goes on.
    let mut c = Arrow::open(&mut send, ARROW_TRACES, None).await;
    let (statuses, end) = quiet.finish(T).await;
    assert!(statuses.is_empty(), "{statuses:?}");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    c.send(&case.messages[0]);
    wait_ingested(&server, before + 2).await;

    // Both owe a status. The busy stream has owed one since before the
    // newcomer opened: it is asked, and ends once its batch is answered.
    let mut d = Arrow::open(&mut send, ARROW_TRACES, None).await;
    busy.quiet(Duration::from_millis(300)).await;
    gate.store(false, Ordering::SeqCst);
    let (statuses, end) = busy.finish(T).await;
    assert_all_ok(&statuses, &ids, "asked while it owed a status");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    d.send(&case.messages[0]);
    d.end();
    let (statuses, end) = d.finish(T).await;
    assert_all_ok(&statuses, &ids, "the second newcomer");
    assert_eq!(end.code, OK, "{end:?}");
    c.end();
    let (statuses, end) = c.finish(T).await;
    assert_all_ok(&statuses, &ids, "the first newcomer");
    assert_eq!(end.code, OK, "{end:?}");
    assert_room_full(&server, "asked to end").await;
    server.shutdown().await.unwrap();
}

/// A batch id used again while the batch that has it is not answered breaks
/// a rule the exporter keeps: the stream ends UNAVAILABLE, as for a later
/// message it cannot store. The first batch is answered once; the second is
/// not stored and gets no status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_id_used_again_before_its_status_ends_the_stream() {
    let dir = tempfile::tempdir().unwrap();
    let mut gate = None;
    let server = start(&dir, |o| gate = Some(sync_gate(o))).await;
    let gate = gate.unwrap();
    let case = load("traces-basic");
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let before = ingested(&server);
    gate.store(true, Ordering::SeqCst);
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&case.messages[0]);
    wait_ingested(&server, before + 1).await;
    s.send(&case.messages[0]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.store(false, Ordering::SeqCst);
    let (statuses, end) = s.finish(T).await;
    assert_all_ok(&statuses, &case.ids(), "the first of the two");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    assert!(end.message.contains("batch id"), "{end:?}");
    assert_eq!(ingested(&server), before + 1);
    assert_room_full(&server, "id used again").await;
    server.shutdown().await.unwrap();
}

/// A message that stops coming halfway ends the stream when `stall_timeout`
/// passes, and gives back what it was charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_stalls_ends_the_stream() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| o.stall_timeout = Duration::from_millis(300)).await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-basic");
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    let m = grpc(false, &case.messages[0]);
    s.raw(m.slice(..m.len() / 2));
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!(
        (end.code, end.trailers_only),
        (DEADLINE_EXCEEDED, true),
        "{end:?}"
    );
    assert_room_full(&server, "stall").await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failures_below_the_protocol_end_the_stream_as_the_otlp_door_answers_them() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let addr = server.otlp_grpc_addr();
    let mut send = connect::<Feed>(addr).await;
    let m = load("traces-basic").messages.remove(0);

    // A bad compressed flag, a length over the limit, an unknown encoding.
    let mut bad_flag = grpc(false, &m).to_vec();
    bad_flag[0] = 2;
    let over = Bytes::from_static(&[0, 0xff, 0xff, 0xff, 0xff]);
    for (raw, encoding, want) in [
        (Bytes::from(bad_flag), None, INVALID_ARGUMENT),
        (over, None, RESOURCE_EXHAUSTED),
        (grpc(true, &zstd(&m)), Some("br"), UNIMPLEMENTED),
    ] {
        let mut s = Arrow::open(&mut send, ARROW_TRACES, encoding).await;
        s.raw(raw.clone());
        let (statuses, end) = s.finish(T).await;
        assert!(statuses.is_empty());
        assert_eq!((end.code, end.trailers_only), (want, true), "{end:?}");
        assert_eq!(export(addr, OTLP_TRACES, encoding, raw).await, want);
    }

    // A zstd frame whose window is larger than the door decodes.
    let mut e = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
    e.window_log(27).unwrap();
    e.write_all(&m).unwrap();
    let wide = grpc(true, &e.finish().unwrap());
    let unary = export(addr, OTLP_TRACES, Some("zstd"), wide.clone()).await;
    assert_ne!(unary, OK);
    let mut s = Arrow::open(&mut send, ARROW_TRACES, Some("zstdarrow5")).await;
    s.raw(wide);
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!((end.code, end.trailers_only), (unary, true), "{end:?}");
    assert!(
        end.message.contains("arrow.zstd.window_size_mib"),
        "{end:?}"
    );

    // The same after a status was sent: in the trailers.
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&m);
    assert_eq!(s.status(T).await.status_code, OK);
    s.raw(Bytes::from_static(&[2, 0, 0, 0, 0]));
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!(
        (end.code, end.trailers_only),
        (INVALID_ARGUMENT, false),
        "{end:?}"
    );
    assert_room_full(&server, "below the protocol").await;
    server.shutdown().await.unwrap();
}

/// A bytes-read pool held by another call past `budget_wait` ends the stream
/// UNAVAILABLE, as the OTLP door answers then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_pool_ends_the_stream_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.max_inflight_bytes = 2 << 20;
        o.budget_wait = Duration::from_millis(300);
        o.stall_timeout = Duration::from_secs(3);
    })
    .await;
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    // An export that announces the whole bytes-read pool and sends nothing
    // more.
    let mut hog = Arrow::open(&mut send, OTLP_TRACES, None).await;
    hog.raw(Bytes::from(
        [&[0u8][..], &(1u32 << 20).to_be_bytes()].concat(),
    ));
    let deadline = Instant::now() + T;
    while server.door_room()[1].0 != 0 {
        assert!(Instant::now() < deadline, "the pool was never taken");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&load("traces-basic").messages[0]);
    let (statuses, end) = s.finish(T).await;
    assert!(statuses.is_empty());
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, true),
        "{end:?}"
    );
    assert_eq!(hog.finish(T).await.1.code, DEADLINE_EXCEEDED);
    assert_room_full(&server, "busy").await;
    server.shutdown().await.unwrap();
}

/// On shutdown a stream stops reading, sends the statuses it owes as their
/// batches become durable and ends UNAVAILABLE; it does not hold the server
/// up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_ends_open_streams() {
    let dir = tempfile::tempdir().unwrap();
    let mut held = None;
    let server = start(&dir, |o| held = Some(sync_gate(o))).await;
    let held = held.unwrap();
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let case = load("traces-basic");
    let before = ingested(&server);
    held.store(true, Ordering::SeqCst);
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    s.send(&case.messages[0]);
    wait_ingested(&server, before + 1).await;
    let t0 = Instant::now();
    let stop = tokio::spawn(server.shutdown());
    tokio::time::sleep(Duration::from_millis(300)).await;
    held.store(false, Ordering::SeqCst);
    let (statuses, end) = s.finish(T).await;
    assert_all_ok(&statuses, &case.ids(), "owed at shutdown");
    assert_eq!(
        (end.code, end.trailers_only),
        (UNAVAILABLE, false),
        "{end:?}"
    );
    stop.await.unwrap().unwrap();
    // Well within the 60 s an idle stream would wait.
    assert!(t0.elapsed() < Duration::from_secs(5), "{:?}", t0.elapsed());
}

// ---- raw HTTP/2 ----

/// A connection that announces `settings`, and has its preface answered.
fn raw_connect(addr: SocketAddr, settings: &[u8]) -> TcpStream {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frame(&mut out, 4, 0, 0, settings);
    s.write_all(&out).unwrap();
    loop {
        let (kind, flags) = read_frame(&mut s);
        if kind == 4 && flags & 1 == 0 {
            break;
        }
    }
    let mut ack = Vec::new();
    frame(&mut ack, 4, 1, 0, &[]);
    s.write_all(&ack).unwrap();
    s
}

/// HEADERS of an Arrow traces stream, then `body` in DATA frames.
fn raw_stream(s: &mut TcpStream, id: u32, body: &[u8]) {
    let mut h = vec![0x83, 0x86, 0x04];
    hpack_str(&mut h, ARROW_TRACES);
    h.push(0x01);
    hpack_str(&mut h, "localhost");
    for (name, value) in [("content-type", "application/grpc"), ("te", "trailers")] {
        h.push(0x00);
        hpack_str(&mut h, name);
        hpack_str(&mut h, value);
    }
    let mut out = Vec::new();
    frame(&mut out, 1, 0x4, id, &h);
    for piece in body.chunks(16 << 10) {
        frame(&mut out, 0, 0, id, piece);
    }
    s.write_all(&out).unwrap();
}

/// A sender that never reads its statuses: its window for them is zero. The
/// door reads at most `arrow_max_unacked` batches (one more may sit in the
/// HTTP/2 layer), then waits `budget_wait` and ends the stream. What is held
/// meanwhile is those statuses and what flow control lets the sender push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_that_never_reads_statuses_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |o| {
        o.arrow_max_unacked = 2;
        o.budget_wait = Duration::from_millis(300);
    })
    .await;
    let case = load("traces-stream-dict-growth");
    let before = ingested(&server);
    let body: Vec<u8> = case
        .messages
        .iter()
        .flat_map(|m| grpc(false, m).to_vec())
        .collect();
    let addr = server.otlp_grpc_addr();
    // SETTINGS_INITIAL_WINDOW_SIZE = 0.
    let s = tokio::task::spawn_blocking(move || {
        let mut s = raw_connect(addr, &[0, 4, 0, 0, 0, 0]);
        raw_stream(&mut s, 1, &body);
        s
    })
    .await
    .unwrap();
    wait_ingested(&server, before + 2).await;
    // The stream ends and gives back all but what its statuses hold.
    assert_room_full(&server, "statuses never read").await;
    let stored = ingested(&server) - before;
    assert!((2..=3).contains(&stored), "{stored} batches read");
    drop(s);
    assert_room_full(&server, "connection closed").await;
    server.shutdown().await.unwrap();
}

/// A stream reset in the middle of a message gives back what that message
/// was charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_reset_mid_message_gives_everything_back() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(&dir, |_| {}).await;
    let case = load("traces-basic");
    let m = grpc(false, &case.messages[0]);
    let addr = server.otlp_grpc_addr();
    let s = tokio::task::spawn_blocking(move || {
        let mut s = raw_connect(addr, &[]);
        raw_stream(&mut s, 1, &m[..m.len() / 2]);
        s
    })
    .await
    .unwrap();
    let deadline = Instant::now() + T;
    while server.door_room()[1].0 == server.door_room()[1].1 {
        assert!(Instant::now() < deadline, "the message was never charged");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let s = tokio::task::spawn_blocking(move || {
        let mut s = s;
        let mut rst = Vec::new();
        // RST_STREAM, CANCEL.
        frame(&mut rst, 3, 0, 1, &8u32.to_be_bytes());
        s.write_all(&rst).unwrap();
        s
    })
    .await
    .unwrap();
    assert_room_full(&server, "reset").await;
    drop(s);
    otlp_works(&server).await;
    server.shutdown().await.unwrap();
}
