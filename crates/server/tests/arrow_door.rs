//! The OpenTelemetry Arrow routes store what the OTLP routes store, and
//! answer each batch once, when it is durable.

mod arrow_common;
mod common;

use arrow_common::*;
use common::{Feed, connect, opts};
use nwdb_server::{Server, ServerOptions};
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::time::Duration;

const T: Duration = Duration::from_secs(30);

async fn start(o: ServerOptions) -> Server {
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

/// The cases whose OTLP requests differ from the reference byte for byte,
/// only in the order of keys in nested maps or in repeated keys (the decoder's
/// own fixture test lists the same).
const NORMALIZED: [&str; 7] = [
    "logs-basic",
    "logs-compression-none",
    "logs-edge-attributes",
    "traces-basic",
    "traces-compression-none",
    "traces-compression-zstd",
    "traces-edge-attributes",
];

/// The parsed replies, with what may differ between two servers that hold
/// the same rows taken out: the position of a log record in the log (`key`).
/// Parsing keeps the last of repeated keys and does not see their order.
fn parsed(replies: &[Vec<u8>], signal: Signal) -> Vec<Value> {
    replies
        .iter()
        .map(|r| {
            let mut v: Value = serde_json::from_slice(r).unwrap();
            if signal == Signal::Logs {
                for row in v["logs"].as_array_mut().unwrap() {
                    row.as_object_mut().unwrap().remove("key");
                }
            }
            v
        })
        .collect()
}

/// Metrics cases with a nested map whose keys come in another order than the
/// reference output has them (its order is random): a series id is built
/// from the attributes as they are, nested maps in their order, so the two
/// doors give these series other ids. Their series and exemplars are compared without ids.
const OTHER_IDS: [&str; 2] = ["metrics-compression-none", "metrics-gauge-sum"];

fn without_ids(replies: &mut [Value]) {
    for v in replies {
        for (list, id) in [("series", "id"), ("exemplars", "series")] {
            if let Some(Value::Array(items)) = v.get_mut(list) {
                for item in items.iter_mut() {
                    item.as_object_mut().unwrap().remove(id);
                }
                items.sort_by_key(|i| i.to_string());
            }
        }
    }
}

/// Cases of which the OTLP decoder refuses every row (a metric without a
/// name, points at time zero; a row filed at a time above `i64::MAX`): both
/// doors store nothing, and the Arrow batch is still answered OK.
const NOTHING_STORED: [&str; 4] = [
    "metrics-edge-attributes",
    "min-logs-time-past-i64",
    "min-metrics-time-past-i64",
    "min-traces-time-past-i64",
];

fn assert_same(case: &Case, got: &[Vec<u8>], want: &[Vec<u8>], what: &str) {
    let stored = want.iter().any(|r| r.len() > 40);
    assert_eq!(
        stored,
        !NOTHING_STORED.contains(&case.name.as_str()),
        "{}: stored {stored}",
        case.name
    );
    if case.signal == Signal::Traces && !NORMALIZED.contains(&case.name.as_str()) {
        assert!(got == want, "{} {what}: replies differ", case.name);
    }
    let (mut got, mut want) = (parsed(got, case.signal), parsed(want, case.signal));
    if OTHER_IDS.contains(&case.name.as_str()) {
        without_ids(&mut got);
        without_ids(&mut want);
    }
    assert_eq!(got, want, "{} {what}", case.name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_fixture_stores_what_the_otlp_door_stores() {
    let cases = cases();
    assert_eq!(cases.len(), 40);
    for case in &cases {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let plain = start(opts(dirs[0].path())).await;
        let zstd = start(opts(dirs[1].path())).await;
        let otlp = start(opts(dirs[2].path())).await;
        let ids = case.ids();

        // Uncompressed, through a gRPC library; every message is sent before
        // any status is read.
        let ch = channel(plain.otlp_grpc_addr()).await;
        let statuses = tonic_case(&ch, case).await.unwrap();
        assert_all_ok(&statuses, &ids, &case.name);

        // Compressed as the exporter compresses it by default.
        let mut send = connect::<Feed>(zstd.otlp_grpc_addr()).await;
        let (statuses, end) = run_case(&mut send, case, Some("zstdarrow5")).await;
        assert_all_ok(&statuses, &ids, &case.name);
        assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");

        export_expected(&otlp, case).await;

        let mut replies = Vec::new();
        for s in [&plain, &zstd, &otlp] {
            flush(s).await;
            replies.push(read_back(s, case).await);
        }
        assert_same(case, &replies[0], &replies[2], "uncompressed");
        assert_same(case, &replies[1], &replies[2], "zstdarrow5");
        for s in [plain, zstd, otlp] {
            assert_room_full(&s, &case.name).await;
            s.shutdown().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streams_share_one_connection() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(opts(dir.path())).await;
    let send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let names = [
        "traces-stream-dict-growth",
        "logs-stream-dict-growth",
        "metrics-stream-dict-growth",
        "traces-stream-dict-upgrade-u16",
        "logs-stream-dict-upgrade-u16",
        "metrics-stream-dict-upgrade-u16",
    ];
    let mut tasks = Vec::new();
    for name in names {
        let mut send = send.clone();
        tasks.push(tokio::spawn(async move {
            let case = load(name);
            let (statuses, end) = run_case(&mut send, &case, None).await;
            assert_all_ok(&statuses, &case.ids(), name);
            assert_eq!(end.code, OK);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_room_full(&server, "six streams").await;
    server.shutdown().await.unwrap();
}

/// Batches are stored one after the other without waiting for the previous
/// one to be durable; each is answered when it is, and a sender that
/// half-closes gets every status it is owed and then the trailers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_batches_are_answered_once_durable_after_a_half_close() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    let held = sync_gate(&mut o);
    let server = start(o).await;
    let case = load("traces-stream-dict-growth");
    let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
    let before = ingested(&server);
    held.store(true, Ordering::SeqCst);
    let mut s = Arrow::open(&mut send, ARROW_TRACES, None).await;
    for m in &case.messages {
        s.send(m);
    }
    s.end();
    // Every batch is taken by the engine while none is durable.
    let n = case.expected.iter().filter(|e| !e.is_empty()).count() as u64;
    let deadline = tokio::time::Instant::now() + T;
    while ingested(&server) < before + n {
        assert!(
            tokio::time::Instant::now() < deadline,
            "not all batches were stored"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    s.quiet(Duration::from_millis(300)).await;
    held.store(false, Ordering::SeqCst);
    let (statuses, end) = s.finish(T).await;
    assert_all_ok(&statuses, &case.ids(), "after the half-close");
    assert_eq!((end.code, end.trailers_only), (OK, false), "{end:?}");
    assert_room_full(&server, "half-close").await;
    server.shutdown().await.unwrap();
}

/// A batch cut into many requests is stored one request at a time, each
/// once the one before it is durable, is answered once, after all of them
/// are durable, and reads back as the same batch stored as one request. For
/// metrics the cut falls between the data points of one metric, whose
/// pieces each repeat the metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_cut_into_requests_is_answered_once_all_are_durable() {
    // A metrics case without points the store refuses, whose first batch
    // has a metric of more than one point.
    let metrics = [
        "metrics-gauge-sum",
        "metrics-summary",
        "metrics-edge-ordering",
        "metrics-compression-none",
    ]
    .into_iter()
    .map(load)
    .find_map(|case| {
        let mut s = nwdb_otap::Stream::new(Signal::Metrics, Default::default());
        let batch = s.decode(&case.messages[0]).unwrap();
        let metrics = batch.rows();
        let pieces = batch.plan(1).requests;
        (pieces > metrics).then_some((case, metrics + 1))
    })
    .expect("a metric of several points");
    for (case, cut) in [(load("traces-basic"), 3), metrics] {
        let dir = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path());
        o.arrow_request_bytes = 1;
        let held = sync_gate(&mut o);
        let server = start(o).await;
        let mut send = connect::<Feed>(server.otlp_grpc_addr()).await;
        let before = ingested(&server);
        held.store(true, Ordering::SeqCst);
        let mut s = Arrow::open(&mut send, case.arrow_path(), None).await;
        s.send(&case.messages[0]);
        let deadline = tokio::time::Instant::now() + T;
        while ingested(&server) < before + 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{}: nothing was stored",
                case.name
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        s.quiet(Duration::from_millis(300)).await;
        assert_eq!(
            ingested(&server),
            before + 1,
            "{}: a request was stored before the one before it was durable",
            case.name
        );
        held.store(false, Ordering::SeqCst);
        let status = s.status(T).await;
        assert_eq!((status.batch_id, status.status_code), (case.ids()[0], OK));
        assert!(
            ingested(&server) >= before + cut,
            "{}: the batch was not cut",
            case.name
        );
        s.end();
        let (more, end) = s.finish(T).await;
        assert!(more.is_empty(), "{more:?}");
        assert_eq!(end.code, OK);

        // What is stored is what the same batch stores as one request.
        let dir2 = tempfile::tempdir().unwrap();
        let whole = start(opts(dir2.path())).await;
        let mut send = connect::<Feed>(whole.otlp_grpc_addr()).await;
        let mut s = Arrow::open(&mut send, case.arrow_path(), None).await;
        s.send(&case.messages[0]);
        s.end();
        assert_all_ok(&s.finish(T).await.0, &case.ids()[..1], &case.name);
        flush(&server).await;
        flush(&whole).await;
        let got = read_back(&server, &case).await;
        let want = read_back(&whole, &case).await;
        assert!(!want.is_empty());
        assert_eq!(
            parsed(&got, case.signal),
            parsed(&want, case.signal),
            "{}",
            case.name
        );
        assert_room_full(&server, "cut batch").await;
        server.shutdown().await.unwrap();
        whole.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zstdarrow_is_zstd_on_the_otlp_routes_too() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(opts(dir.path())).await;
    let case = load("traces-basic");
    for n in 1..=10 {
        let message = grpc(true, &zstd(&case.expected[0]));
        let code = export(
            server.otlp_grpc_addr(),
            OTLP_TRACES,
            Some(&format!("zstdarrow{n}")),
            message,
        )
        .await;
        assert_eq!(code, OK, "zstdarrow{n}");
    }
    let message = grpc(true, &zstd(&case.expected[0]));
    let code = export(
        server.otlp_grpc_addr(),
        OTLP_TRACES,
        Some("zstdarrow11"),
        message,
    )
    .await;
    assert_eq!(code, UNIMPLEMENTED);
    assert_room_full(&server, "unary").await;
    server.shutdown().await.unwrap();
}
