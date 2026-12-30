//! The floor of free space through the doors: what a sender is told below it,
//! what the API goes on answering, and what the statistics say. The
//! measurement is a number the test sets.

mod arrow_common;
mod common;

use arrow_common::{
    Arrow, OK, OTLP_LOGS, OTLP_METRICS, OTLP_TRACES, UNAVAILABLE, grpc, load, stats,
};
use bytes::Bytes;
use common::{connect, http, http_body};
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_engine::Stage;
use nwdb_server::Server;
use serde_json::json;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const PROFILES: &str =
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export";
const HEAP: &[u8] =
    include_bytes!("../../otlp/tests/fixtures/profiles/collector-0.166.0-pprof-heap.bin");

const FLOOR: u64 = 1_000_000;
/// Enough for the floor and for whatever a test sends.
const ROOM: u64 = 1 << 40;
const T: Duration = Duration::from_secs(20);

struct Floored {
    server: Server,
    free: Arc<AtomicU64>,
    /// While this is true a flush waits once it has frozen the buffer. A refusal
    /// starts one, and what a request needs stays the same until it is over.
    held: Arc<AtomicBool>,
    _dir: tempfile::TempDir,
}

impl Floored {
    /// A server whose disk has room.
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let free = Arc::new(AtomicU64::new(ROOM));
        let mut o = common::opts(dir.path());
        o.budget_wait = Duration::from_millis(200);
        o.engine.min_free_bytes = FLOOR;
        let number = free.clone();
        o.engine.free_bytes = Some(Arc::new(move || Ok(number.load(Ordering::SeqCst))));
        let held = Arc::new(AtomicBool::new(false));
        let hold = held.clone();
        o.engine.stage_hook = Some(Arc::new(move |stage| {
            // For a minute at most, so that a test that fails ends too.
            let end = Instant::now() + Duration::from_secs(60);
            while stage == Stage::FlushFrozen && hold.load(Ordering::SeqCst) && Instant::now() < end
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        }));
        Floored {
            server: Server::start(o).await.unwrap(),
            free,
            held,
            _dir: dir,
        }
    }

    /// Sets the free bytes and waits until the engine no longer uses the old
    /// number: a reading is kept for 100 ms. Flushes go on only with [`ROOM`].
    async fn set(&self, free: u64) {
        self.held.store(free != ROOM, Ordering::SeqCst);
        self.free.store(free, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    /// Sets the free bytes to one less than a request needs now, and gives the
    /// refusal that follows.
    async fn set_low(&self) -> String {
        let buffered = self.server.engine().stats().buffered_bytes as u64;
        let needed = FLOOR + 2 * buffered;
        self.set(needed - 1).await;
        format!(
            "unavailable: {} bytes are free in the data directory, {needed} are needed: the \
             floor of 1000000 and 2 times the {buffered} that are buffered",
            needed - 1
        )
    }

    /// One export: the gRPC status and its message.
    async fn export(&self, path: &str, payload: &[u8]) -> (i32, String) {
        let mut send = connect::<Full<Bytes>>(self.server.otlp_grpc_addr()).await;
        let req = Request::post(format!("http://localhost{path}"))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(grpc(false, payload)))
            .unwrap();
        send.ready().await.unwrap();
        let (head, body) = send.send_request(req).await.unwrap().into_parts();
        let trailers = body.collect().await.unwrap().trailers().cloned();
        let text = |name: &str| {
            let of = |h: &http::HeaderMap| h.get(name).map(|v| v.to_str().unwrap().to_owned());
            of(&head.headers).or_else(|| trailers.as_ref().and_then(of))
        };
        let code = text("grpc-status").expect("no grpc-status");
        (
            code.parse().unwrap(),
            text("grpc-message").unwrap_or_default(),
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exports_of_every_signal_are_refused_below_the_floor_and_stored_above_it() {
    let s = Floored::start().await;
    let first = |name: &str| load(name).expected.swap_remove(0);
    let requests = [
        (OTLP_TRACES, first("traces-basic")),
        (OTLP_LOGS, first("logs-basic")),
        (OTLP_METRICS, first("metrics-gauge-sum")),
        (PROFILES, HEAP.to_vec()),
    ];
    let low = s.set_low().await;
    for (path, payload) in &requests {
        let got = s.export(path, payload).await;
        assert_eq!(got, (UNAVAILABLE, low.clone()), "{path}");
    }
    assert_eq!(s.server.engine().stats().records_ingested, 0);
    s.set(ROOM).await;
    for (path, payload) in &requests {
        assert_eq!(s.export(path, payload).await, (OK, String::new()), "{path}");
    }
    assert_eq!(s.server.engine().stats().records_ingested, 4);
    s.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_arrow_batch_below_the_floor_gets_unavailable_and_the_stream_goes_on() {
    let s = Floored::start().await;
    let case = load("traces-stream-dict-growth");
    let ids = case.ids();
    let mut send = connect(s.server.otlp_grpc_addr()).await;
    let mut stream = Arrow::open(&mut send, case.arrow_path(), None).await;
    for (n, code) in [(0, OK), (1, UNAVAILABLE), (2, OK)] {
        s.set(ROOM).await;
        let text = match code {
            OK => String::new(),
            _ => s.set_low().await,
        };
        stream.send(&case.messages[n]);
        let st = stream.status(T).await;
        assert_eq!((st.batch_id, st.status_code), (ids[n], code), "{st:?}");
        assert!(st.status_message.contains(&text), "{st:?}");
    }
    stream.end();
    let (more, end) = stream.finish(T).await;
    assert!(more.is_empty(), "{more:?}");
    assert_eq!(end.code, OK, "{end:?}");
    assert_eq!(stats(&s.server).await["records_ingested"], 2);
    s.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn below_the_floor_an_annotation_gets_503_and_reads_and_health_go_on() {
    let s = Floored::start().await;
    let payload = load("traces-basic").expected.swap_remove(0);
    assert_eq!(s.export(OTLP_TRACES, &payload).await.0, OK);
    let api = s.server.api_addr();
    let list = "/api/v1/traces?from=0&to=9000000000000000000&limit=1000";
    let list = http(api, "GET", list, "").await.json();
    let id = list["traces"][0]["trace_id"].as_str().unwrap().to_owned();
    let view = format!("/api/v1/traces/{id}");
    let stored = http(api, "GET", &view, "").await;
    assert_eq!(stored.status, 200);
    let v = stats(&s.server).await;
    // The number that a request is compared with: the floor and the reserve.
    let needed = FLOOR + 2 * v["buffered_bytes"].as_u64().unwrap();
    assert!(needed > FLOOR);
    assert_eq!(v["disk_free_bytes"], ROOM);
    assert_eq!(v["min_free_bytes"], needed);
    assert_eq!(v["ingest_refused_disk"], 0);
    assert_eq!(v["flush_failures"], 0);

    let low = s.set_low().await;
    let body = json!({"annotations": [
        {"trace_id": id, "name": "quality", "source": "test", "value": 1.0}
    ]});
    let body = body.to_string().into_bytes();
    let annotate = async || {
        let headers = "Content-Type: application/json\r\n";
        let body = Some(body.clone());
        http_body(api, "POST", "/api/v1/annotations", headers, body, None).await
    };
    let refused = annotate().await;
    assert_eq!(refused.status, 503);
    assert_eq!(refused.error(), low);
    let health = http(api, "GET", "/healthz", "").await;
    assert_eq!((health.status, &health.body[..]), (200, &b"ok"[..]));
    let read = http(api, "GET", &view, "").await;
    assert_eq!((read.status, read.body), (200, stored.body));
    let v = stats(&s.server).await;
    assert_eq!(v["disk_free_bytes"], needed - 1);
    assert_eq!(v["min_free_bytes"], needed);
    assert_eq!(v["ingest_refused_disk"], 1);
    assert_eq!(v["fatal"], false);
    assert_eq!(v["last_error"], json!(null));

    s.set(needed).await;
    assert_eq!(annotate().await.status, 200);
    s.set(ROOM).await;
    s.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_the_check_the_bytes_are_null() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    let v = stats(&server).await;
    for key in ["disk_free_bytes", "min_free_bytes"] {
        // A key that is missing would read as null too.
        assert!(v.as_object().unwrap().contains_key(key), "{key}");
        assert_eq!(v[key], json!(null), "{key}");
    }
    assert_eq!(v["ingest_refused_disk"], 0);
    server.shutdown().await.unwrap();
}

/// The binary, whose disk has less free than the floor from the beginning or no
/// floor at all: what it says of that until it listens.
#[test]
fn a_start_below_the_floor_says_once_how_the_floor_is_set() {
    let said = |floor: &str| -> Vec<String> {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_nightswatchdb"))
            .args(["--otlp-grpc-addr", "127.0.0.1:0"])
            .args(["--api-addr", "127.0.0.1:0", "--pg-addr", ""])
            .args(["--min-free-bytes", floor, "--data-dir"])
            .arg(dir.path())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let mut said = Vec::new();
        let listens = loop {
            match lines.next() {
                Some(Ok(l)) if l.starts_with("listening: ") => break true,
                Some(Ok(l)) => said.push(l.replace(dir.path().to_str().unwrap(), "DIR")),
                _ => break false,
            }
        };
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(listens, "{said:?}");
        said.retain(|l| l.contains("disk") || l.contains("floor"));
        said
    };
    assert_eq!(said("0"), [""; 0]);
    let said = said(&u64::MAX.to_string());
    let [line] = &said[..] else {
        panic!("{said:?}");
    };
    let start = "nightswatchdb: low on disk space: ";
    let (free, rest) = line.strip_prefix(start).unwrap().split_once(' ').unwrap();
    assert!(free.parse::<u64>().unwrap() > 0, "{line}");
    assert_eq!(
        rest,
        "bytes are free in DIR, the floor is 18446744073709551615; new data is refused until \
         space is back. The floor is set with --min-free-bytes or NWDB_MIN_FREE_BYTES; 0 turns \
         the check off"
    );
}
