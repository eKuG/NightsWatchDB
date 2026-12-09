//! What the Arrow door tests share: the fixture streams of the OTAP decoder,
//! a streaming client that controls every message, a real gRPC client, and
//! reading back what a server holds. A test file that uses it has
//! `mod common;` and `mod arrow_common;`.
#![allow(dead_code)]

use super::common::{self, Feed};
use bytes::{Buf, BufMut, Bytes};
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http2::SendRequest;
pub use nwdb_otap::Signal;
use nwdb_server::Server;
use prost::Message;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::codegen::tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::transport::{Channel, Endpoint};

pub const ARROW_TRACES: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowTracesService/ArrowTraces";
pub const ARROW_LOGS: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowLogsService/ArrowLogs";
pub const ARROW_METRICS: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics";
pub const OTLP_TRACES: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
pub const OTLP_LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
pub const OTLP_METRICS: &str = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";

pub const OK: i32 = 0;
pub const INVALID_ARGUMENT: i32 = 3;
pub const DEADLINE_EXCEEDED: i32 = 4;
pub const RESOURCE_EXHAUSTED: i32 = 8;
pub const UNIMPLEMENTED: i32 = 12;
pub const UNAVAILABLE: i32 = 14;

#[derive(Clone, PartialEq, prost::Message)]
pub struct BatchStatus {
    #[prost(int64, tag = "1")]
    pub batch_id: i64,
    #[prost(int32, tag = "2")]
    pub status_code: i32,
    #[prost(string, tag = "3")]
    pub status_message: String,
}

// ---- fixtures ----

/// One stream of the OTAP decoder's fixtures (`crates/otap/tests/fixtures`):
/// its messages and, for each, the OTLP request the reference consumer made
/// of it (empty for none).
pub struct Case {
    pub name: String,
    pub signal: Signal,
    pub messages: Vec<Vec<u8>>,
    pub expected: Vec<Vec<u8>>,
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../otap/tests/fixtures")
}

/// Every case, by name.
pub fn cases() -> Vec<Case> {
    let mut names: Vec<String> = std::fs::read_dir(fixtures())
        .unwrap()
        .filter(|e| e.as_ref().unwrap().path().is_dir())
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names.iter().map(|n| load(n)).collect()
}

pub fn load(name: &str) -> Case {
    let dir = fixtures().join(name);
    let stream = std::fs::read(dir.join("stream.bin")).unwrap();
    let mut messages = Vec::new();
    let mut rest = stream.as_slice();
    while !rest.is_empty() {
        let n = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        messages.push(rest[4..4 + n].to_vec());
        rest = &rest[4 + n..];
    }
    let expected = (0..messages.len())
        .map(|n| std::fs::read(dir.join(format!("expected-{n}.otlp"))).unwrap())
        .collect();
    // The signal is the first word of the name, after `min-` for the
    // smallest cases.
    let kind = name.strip_prefix("min-").unwrap_or(name);
    Case {
        name: name.to_owned(),
        signal: if kind.starts_with("logs-") {
            Signal::Logs
        } else if kind.starts_with("metrics-") {
            Signal::Metrics
        } else {
            Signal::Traces
        },
        messages,
        expected,
    }
}

impl Case {
    pub fn arrow_path(&self) -> &'static str {
        match self.signal {
            Signal::Traces => ARROW_TRACES,
            Signal::Logs => ARROW_LOGS,
            Signal::Metrics => ARROW_METRICS,
        }
    }

    pub fn otlp_path(&self) -> &'static str {
        match self.signal {
            Signal::Traces => OTLP_TRACES,
            Signal::Logs => OTLP_LOGS,
            Signal::Metrics => OTLP_METRICS,
        }
    }

    /// The times of every data point of the expected requests: none for
    /// traces and logs.
    pub fn point_times(&self) -> Vec<u64> {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::metrics::v1::metric::Data;
        if self.signal != Signal::Metrics {
            return Vec::new();
        }
        let mut times = Vec::new();
        for e in &self.expected {
            let r = ExportMetricsServiceRequest::decode(e.as_slice()).unwrap();
            for m in r
                .resource_metrics
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
            {
                match &m.data {
                    Some(Data::Gauge(g)) => {
                        times.extend(g.data_points.iter().map(|p| p.time_unix_nano))
                    }
                    Some(Data::Sum(g)) => {
                        times.extend(g.data_points.iter().map(|p| p.time_unix_nano))
                    }
                    Some(Data::Histogram(g)) => {
                        times.extend(g.data_points.iter().map(|p| p.time_unix_nano))
                    }
                    Some(Data::ExponentialHistogram(g)) => {
                        times.extend(g.data_points.iter().map(|p| p.time_unix_nano))
                    }
                    Some(Data::Summary(g)) => {
                        times.extend(g.data_points.iter().map(|p| p.time_unix_nano))
                    }
                    None => {}
                }
            }
        }
        times
    }

    /// The batch id of each message, and the bytes of dictionaries the
    /// stream holds after it, as the decoder sees them.
    pub fn decoded(&self) -> Vec<(i64, u64)> {
        let mut s = nwdb_otap::Stream::new(self.signal, Default::default());
        self.messages
            .iter()
            .map(|m| {
                let b = s.decode(m).unwrap();
                (b.batch_id(), s.held_bytes())
            })
            .collect()
    }

    pub fn ids(&self) -> Vec<i64> {
        self.decoded().into_iter().map(|(id, _)| id).collect()
    }

    /// The bytes of IPC data message `n` declares, in the stream.
    pub fn declared(&self, n: usize) -> u64 {
        let mut s = nwdb_otap::Stream::new(self.signal, Default::default());
        for m in &self.messages[..n] {
            s.decode(m).unwrap();
        }
        s.measure(&self.messages[n]).unwrap()
    }
}

/// A `BatchArrowRecords` with this batch id and one payload of type `ty`
/// whose record is `record`: valid protobuf, not valid OTAP unless the
/// record is.
pub fn batch_with(id: i64, ty: u64, record: &[u8]) -> Vec<u8> {
    use nwdb_testkit::proto::{ld, varint};
    let payload = [
        ld(1, b"schema"),
        [vec![0x10], varint(ty)].concat(),
        ld(3, record),
    ]
    .concat();
    [vec![0x08], varint(id as u64), ld(2, &payload)].concat()
}

/// `data` in a zstd frame that does not state its size, as a streaming
/// encoder writes it (the exporter's encoder does).
pub fn zstd(data: &[u8]) -> Vec<u8> {
    let mut e = zstd::stream::write::Encoder::new(Vec::new(), 5).unwrap();
    for piece in data.chunks(1000) {
        e.write_all(piece).unwrap();
    }
    e.finish().unwrap()
}

/// A gRPC message: flag, big-endian length, payload.
pub fn grpc(compressed: bool, payload: &[u8]) -> Bytes {
    let mut m = vec![u8::from(compressed)];
    m.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    m.extend_from_slice(payload);
    m.into()
}

// ---- a client that controls every message ----

/// How a stream ended: the gRPC status, its message, and whether the reply
/// was trailers-only. A stream that was reset or cut has code -1.
#[derive(Debug)]
pub struct End {
    pub code: i32,
    pub message: String,
    pub trailers_only: bool,
}

#[derive(Debug)]
pub enum Event {
    Status(BatchStatus),
    End(End),
}

/// An Arrow stream on a plain HTTP/2 client. Dropping `tx` half-closes it.
pub struct Arrow {
    pub tx: Option<mpsc::UnboundedSender<Bytes>>,
    events: mpsc::UnboundedReceiver<Event>,
}

impl Arrow {
    /// Opens a stream on `path` with an optional `grpc-encoding`.
    pub async fn open(send: &mut SendRequest<Feed>, path: &str, encoding: Option<&str>) -> Arrow {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut req = Request::post(format!("http://localhost{path}"))
            .header("content-type", "application/grpc")
            .header("te", "trailers");
        if let Some(e) = encoding {
            req = req.header("grpc-encoding", e);
        }
        send.ready().await.unwrap();
        let fut = send.send_request(req.body(Feed(rx)).unwrap());
        let (etx, events) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let cut = |e: &dyn std::fmt::Display| {
                Event::End(End {
                    code: -1,
                    message: e.to_string(),
                    trailers_only: false,
                })
            };
            let resp = match fut.await {
                Ok(r) => r,
                Err(e) => return drop(etx.send(cut(&e))),
            };
            let (parts, mut body) = resp.into_parts();
            assert_eq!(parts.status, 200);
            let code = |h: &http::HeaderMap| {
                h.get("grpc-status")
                    .map(|v| v.to_str().unwrap().parse::<i32>().unwrap())
            };
            let message = |h: &http::HeaderMap| {
                h.get("grpc-message")
                    .map(|v| v.to_str().unwrap().to_owned())
                    .unwrap_or_default()
            };
            if let Some(code) = code(&parts.headers) {
                let _ = etx.send(Event::End(End {
                    code,
                    message: message(&parts.headers),
                    trailers_only: true,
                }));
                return;
            }
            assert_eq!(parts.headers["content-type"], "application/grpc");
            let mut data = bytes::BytesMut::new();
            while let Some(frame) = body.frame().await {
                let frame = match frame {
                    Ok(f) => f,
                    Err(e) => return drop(etx.send(cut(&e))),
                };
                match frame.into_data() {
                    Ok(d) => {
                        data.put(d);
                        while data.len() >= 5 {
                            let len = u32::from_be_bytes(data[1..5].try_into().unwrap()) as usize;
                            if data.len() < 5 + len {
                                break;
                            }
                            assert_eq!(data[0], 0, "a reply message is compressed");
                            data.advance(5);
                            let m = data.split_to(len);
                            let _ = etx.send(Event::Status(BatchStatus::decode(m).unwrap()));
                        }
                    }
                    Err(f) => {
                        let t = f.into_trailers().unwrap();
                        assert!(data.is_empty(), "a status is cut short");
                        let _ = etx.send(Event::End(End {
                            code: code(&t).expect("trailers without grpc-status"),
                            message: message(&t),
                            trailers_only: false,
                        }));
                        return;
                    }
                }
            }
            let _ = etx.send(cut(&"the body ended without trailers"));
        });
        Arrow {
            tx: Some(tx),
            events,
        }
    }

    /// Sends `message` uncompressed.
    pub fn send(&self, message: &[u8]) {
        self.raw(grpc(false, message));
    }

    /// Sends `message` compressed with zstd.
    pub fn send_zstd(&self, message: &[u8]) {
        self.raw(grpc(true, &zstd(message)));
    }

    pub fn raw(&self, bytes: Bytes) {
        // The stream may be over already; what is sent then is lost.
        let _ = self.tx.as_ref().unwrap().send(bytes);
    }

    pub fn end(&mut self) {
        self.tx = None;
    }

    /// The next event, or a panic if there is none within `within`.
    pub async fn next(&mut self, within: Duration) -> Event {
        tokio::time::timeout(within, self.events.recv())
            .await
            .expect("no event in time")
            .expect("the stream's reader is gone")
    }

    /// The next status, or a panic if the stream ends instead.
    pub async fn status(&mut self, within: Duration) -> BatchStatus {
        match self.next(within).await {
            Event::Status(s) => s,
            Event::End(e) => panic!("the stream ended instead: {e:?}"),
        }
    }

    /// No event within `within`.
    pub async fn quiet(&mut self, within: Duration) {
        if let Ok(e) = tokio::time::timeout(within, self.events.recv()).await {
            panic!("expected nothing, got {e:?}");
        }
    }

    /// Every status until the end, and the end.
    pub async fn finish(&mut self, within: Duration) -> (Vec<BatchStatus>, End) {
        let mut statuses = Vec::new();
        loop {
            match self.next(within).await {
                Event::Status(s) => statuses.push(s),
                Event::End(e) => return (statuses, e),
            }
        }
    }
}

/// Sends every message of `case` on a new stream of `send`, pipelined,
/// half-closes, and returns the statuses and the end.
pub async fn run_case(
    send: &mut SendRequest<Feed>,
    case: &Case,
    encoding: Option<&str>,
) -> (Vec<BatchStatus>, End) {
    let mut s = Arrow::open(send, case.arrow_path(), encoding).await;
    for m in &case.messages {
        if encoding.is_some() {
            s.send_zstd(m);
        } else {
            s.send(m);
        }
    }
    s.end();
    s.finish(Duration::from_secs(30)).await
}

/// Statuses that answer each of `ids` once, with OK.
pub fn assert_all_ok(statuses: &[BatchStatus], ids: &[i64], what: &str) {
    let mut got: Vec<(i64, i32)> = statuses
        .iter()
        .map(|s| (s.batch_id, s.status_code))
        .collect();
    got.sort();
    let mut want: Vec<(i64, i32)> = ids.iter().map(|&id| (id, OK)).collect();
    want.sort();
    assert_eq!(got, want, "{what}: {statuses:?}");
}

// ---- a real gRPC client ----

pub struct BytesCodec;
pub struct BytesEnc;
pub struct BytesDec;

impl Encoder for BytesEnc {
    type Item = Bytes;
    type Error = tonic::Status;
    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), tonic::Status> {
        dst.put(item);
        Ok(())
    }
}

impl Decoder for BytesDec {
    type Item = Bytes;
    type Error = tonic::Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, tonic::Status> {
        let n = src.remaining();
        Ok(Some(src.copy_to_bytes(n)))
    }
}

impl Codec for BytesCodec {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = BytesEnc;
    type Decoder = BytesDec;
    fn encoder(&mut self) -> BytesEnc {
        BytesEnc
    }
    fn decoder(&mut self) -> BytesDec {
        BytesDec
    }
}

pub async fn channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// Sends every message of `case` on one stream through tonic, all of them
/// before reading any status, then half-closes; returns the statuses. An
/// error status of the stream is an `Err`.
pub async fn tonic_case(ch: &Channel, case: &Case) -> Result<Vec<BatchStatus>, tonic::Status> {
    let (tx, rx) = mpsc::unbounded_channel();
    for m in &case.messages {
        tx.send(Bytes::from(m.clone())).unwrap();
    }
    drop(tx);
    let mut grpc = Grpc::new(ch.clone());
    grpc.ready().await.unwrap();
    let path = PathAndQuery::from_static(case.arrow_path());
    let mut replies = grpc
        .streaming(
            tonic::Request::new(UnboundedReceiverStream::new(rx)),
            path,
            BytesCodec,
        )
        .await?
        .into_inner();
    let mut statuses = Vec::new();
    while let Some(m) = replies.message().await? {
        statuses.push(BatchStatus::decode(m).unwrap());
    }
    Ok(statuses)
}

// ---- the OTLP door ----

/// One unary export; returns the gRPC status.
pub async fn export(addr: SocketAddr, path: &str, encoding: Option<&str>, message: Bytes) -> i32 {
    let mut send = common::connect::<Full<Bytes>>(addr).await;
    let mut req = Request::post(format!("http://localhost{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if let Some(e) = encoding {
        req = req.header("grpc-encoding", e);
    }
    send.ready().await.unwrap();
    let resp = send
        .send_request(req.body(Full::new(message)).unwrap())
        .await
        .unwrap();
    let (parts, body) = resp.into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    let status = |h: &http::HeaderMap| {
        h.get("grpc-status")
            .map(|v| v.to_str().unwrap().parse().unwrap())
    };
    status(&parts.headers)
        .or_else(|| trailers.as_ref().and_then(status))
        .unwrap()
}

/// Sends each non-empty expected request of `case` through the OTLP door.
pub async fn export_expected(server: &Server, case: &Case) {
    for (n, e) in case.expected.iter().enumerate() {
        if !e.is_empty() {
            let code = export(
                server.otlp_grpc_addr(),
                case.otlp_path(),
                None,
                grpc(false, e),
            )
            .await;
            assert_eq!(code, OK, "{} expected-{n}", case.name);
        }
    }
}

// ---- reading back ----

/// The counters of `/api/v1/stats`.
pub async fn stats(server: &Server) -> serde_json::Value {
    serde_json::from_slice(&get(server, "/api/v1/stats").await).unwrap()
}

async fn get(server: &Server, target: &str) -> Vec<u8> {
    let r = common::http(server.api_addr(), "GET", target, "").await;
    assert_eq!(
        r.status,
        200,
        "{target}: {}",
        String::from_utf8_lossy(&r.body)
    );
    r.body
}

/// What a server returns for the data of `case`: for traces, the list and
/// then the view of each listed trace; for logs, the listing of every record;
/// for metrics, the list of streams and, for each stream, its series, its
/// exemplars and a query with every function over buckets fine enough to
/// hold the points apart (a function the stream does not allow is the 400
/// reply, compared as well).
pub async fn read_back(server: &Server, case: &Case) -> Vec<Vec<u8>> {
    match case.signal {
        Signal::Logs => {
            let body = get(
                server,
                &format!("/api/v1/logs?from=0&to={}&limit=1000", i64::MAX),
            )
            .await;
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert!(v.get("next").is_none(), "more than one page of logs");
            vec![body]
        }
        Signal::Traces => {
            let list = get(
                server,
                "/api/v1/traces?from=0&to=9000000000000000000&limit=1000",
            )
            .await;
            let v: serde_json::Value = serde_json::from_slice(&list).unwrap();
            let traces = v["traces"].as_array().unwrap();
            assert!(traces.len() < 1000, "more than one page of traces");
            let mut out = vec![list.clone()];
            for t in traces {
                let id = t["trace_id"].as_str().unwrap();
                out.push(get(server, &format!("/api/v1/traces/{id}")).await);
            }
            out
        }
        Signal::Metrics => read_metrics(server, &case.point_times()).await,
    }
}

async fn read_metrics(server: &Server, times: &[u64]) -> Vec<Vec<u8>> {
    // A point filed above `i64::MAX` is not stored, and no query reaches it.
    let times: Vec<u64> = times
        .iter()
        .copied()
        .filter(|t| *t <= i64::MAX as u64)
        .collect();
    let (Some(&first), Some(&last)) = (times.iter().min(), times.iter().max()) else {
        return Vec::new();
    };
    let (from, to) = (first.saturating_sub(1), last.max(first) + 1);
    let range = format!("from={from}&to={to}");
    let step = (to - from).div_ceil(2000).max(1);
    let list = get(server, &format!("/api/v1/metrics?{range}&limit=1000")).await;
    let v: serde_json::Value = serde_json::from_slice(&list).unwrap();
    assert!(v.get("next").is_none(), "more than one page of metrics");
    let mut out = vec![list.clone()];
    for m in v["metrics"].as_array().unwrap() {
        let mut select = format!(
            "name={}&kind={}&unit={}",
            escape(m["name"].as_str().unwrap()),
            m["kind"].as_str().unwrap(),
            escape(m["unit"].as_str().unwrap_or(""))
        );
        if let Some(t) = m.get("temporality") {
            select += &format!("&temporality={}", t.as_str().unwrap());
        }
        if let Some(b) = m.get("monotonic") {
            select += &format!("&monotonic={b}");
        }
        let series = get(
            server,
            &format!("/api/v1/metrics/series?{select}&{range}&limit=1000"),
        )
        .await;
        let s: serde_json::Value = serde_json::from_slice(&series).unwrap();
        assert!(s.get("next").is_none(), "more than one page of series");
        out.push(series);
        out.push(
            get(
                server,
                &format!("/api/v1/metrics/exemplars?{select}&{range}&limit=1000"),
            )
            .await,
        );
        for f in [
            "last",
            "min",
            "max",
            "avg",
            "sum",
            "count",
            "increase",
            "rate",
            "quantile&q=0.5",
            "quantile&q=0.99",
        ] {
            let target = format!("/api/v1/metrics/query?{select}&{range}&step={step}&fn={f}");
            let r = common::http(server.api_addr(), "GET", &target, "").await;
            assert!(r.status == 200 || r.status == 400, "{target}: {}", r.status);
            out.push(
                format!(
                    "{{\"status\":{},\"reply\":{}}}",
                    r.status,
                    String::from_utf8(r.body).unwrap()
                )
                .into_bytes(),
            );
        }
    }
    out
}

/// `s` percent-encoded for a query string.
fn escape(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The free and total units of the door's limits are equal again within a
/// few seconds: everything taken was given back.
pub async fn assert_room_full(server: &Server, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let room = server.door_room();
        if room.iter().all(|(free, total)| free == total) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: not everything was given back (free, total) of call slots, bytes read, \
             decoding, dictionaries, Arrow streams: {room:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Holds every log sync of a server while it is set: records are taken but
/// not durable.
pub fn sync_gate(
    o: &mut nwdb_server::ServerOptions,
) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let held = std::sync::Arc::new(AtomicBool::new(false));
    let hook = held.clone();
    o.engine.wal.sync_hook = Some(std::sync::Arc::new(move || {
        // Never for long: a test that fails while it holds must still end.
        let deadline = Instant::now() + Duration::from_secs(60);
        while hook.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }));
    held
}
