//! The gRPC door's profiles service: `ProfilesService/Export` is served by the
//! same code as the other services, so these tests check the routing, the
//! version header, the reply, the charge against the pool and replay at start.

use bytes::Bytes;
use common::{connect, http, now_ns, opts};
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_otlp::PROFILE_DECODE_FIXED;
use nwdb_server::{PROFILES_DOOR_FACTOR, Server, ZSTD_DECODE_FIXED};
use opentelemetry_proto::tonic::collector::profiles::v1development::{
    ExportProfilesPartialSuccess, ExportProfilesServiceRequest, ExportProfilesServiceResponse,
};
use opentelemetry_proto::tonic::profiles::v1development::{
    Profile, ProfilesDictionary, ResourceProfiles, Sample, ScopeProfiles, ValueType,
};
use prost::Message;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

mod common;

const PROFILES: &str =
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export";
const HEADER: &str = "otlp-profiles-development-version";
const HEAP: &[u8] =
    include_bytes!("../../otlp/tests/fixtures/profiles/collector-0.166.0-pprof-heap.bin");
const CPU: &[u8] =
    include_bytes!("../../otlp/tests/fixtures/profiles/collector-0.166.0-pprof-cpu.bin");
/// The samples of the two captured requests: 4 x 94 and 2 x 2.
const CAPTURED_SAMPLES: usize = 380;

const OK: u8 = 0;
const INVALID_ARGUMENT: u8 = 3;
const RESOURCE_EXHAUSTED: u8 = 8;
const UNAVAILABLE: u8 = 14;
const UNIMPLEMENTED: u8 = 12;

struct Reply {
    code: u8,
    message: String,
    /// The reply message, without its gRPC framing.
    body: Vec<u8>,
}

fn framed(compressed: bool, payload: &[u8]) -> Bytes {
    let mut m = vec![u8::from(compressed)];
    m.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    m.extend_from_slice(payload);
    m.into()
}

/// One call on a connection of its own, with the further `headers`.
async fn call(addr: SocketAddr, path: &str, headers: &[(&str, &str)], message: Bytes) -> Reply {
    let mut send = connect::<Full<Bytes>>(addr).await;
    let mut req = Request::post(format!("http://localhost{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    send.ready().await.unwrap();
    let resp = send
        .send_request(req.body(Full::new(message)).unwrap())
        .await
        .unwrap();
    let (parts, body) = resp.into_parts();
    let collected = body.collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    let data = collected.to_bytes();
    let status = |h: &http::HeaderMap| {
        h.get("grpc-status")
            .map(|v| v.to_str().unwrap().parse::<u8>().unwrap())
    };
    Reply {
        code: status(&parts.headers)
            .or_else(|| trailers.as_ref().and_then(status))
            .expect("no grpc-status"),
        message: parts
            .headers
            .get("grpc-message")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default(),
        body: data.get(5..).unwrap_or_default().to_vec(),
    }
}

async fn export(addr: SocketAddr, request: &[u8]) -> Reply {
    call(addr, PROFILES, &[(HEADER, "1")], framed(false, request)).await
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

/// The request's message in each encoding the door takes.
async fn export_as(addr: SocketAddr, encoding: Option<&str>, request: &[u8]) -> Reply {
    let message = match encoding {
        None => framed(false, request),
        Some("gzip") => framed(true, &gzip(request)),
        Some(_) => framed(true, &zstd::bulk::compress(request, 3).unwrap()),
    };
    let mut headers = vec![(HEADER, "1")];
    headers.extend(encoding.map(|e| ("grpc-encoding", e)));
    call(addr, PROFILES, &headers, message).await
}

/// A profile of one sample without stack for each entry of `values`; `None`
/// is a sample without a value, which refuses the profile.
fn profile(values: &[Option<i64>]) -> Profile {
    Profile {
        sample_type: Some(ValueType {
            type_strindex: 1,
            unit_strindex: 2,
        }),
        time_unix_nano: now_ns(),
        samples: values
            .iter()
            .map(|v| Sample {
                values: v.iter().copied().collect(),
                ..Sample::default()
            })
            .collect(),
        ..Profile::default()
    }
}

/// A request of `profiles`; `padding` is a string nothing refers to, to give
/// the request a size.
fn request(profiles: Vec<Profile>, padding: usize) -> Vec<u8> {
    ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            scope_profiles: vec![ScopeProfiles {
                profiles,
                ..Default::default()
            }],
            ..Default::default()
        }],
        dictionary: Some(ProfilesDictionary {
            string_table: vec![
                String::new(),
                "cpu".into(),
                "nanoseconds".into(),
                "x".repeat(padding),
            ],
            ..Default::default()
        }),
    }
    .encode_to_vec()
}

fn small() -> Vec<u8> {
    request(vec![profile(&[Some(1), Some(2)])], 0)
}

/// A request of exactly `len` bytes with two samples.
fn request_of(len: usize) -> Vec<u8> {
    let p = profile(&[Some(1), Some(2)]);
    let base = request(vec![p.clone()], len / 2).len() - len / 2;
    let out = request(vec![p], len - base);
    assert_eq!(out.len(), len);
    out
}

/// `n` bytes that do not compress.
fn noise(n: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15_u64;
    let mut out = Vec::with_capacity(n + 8);
    while out.len() < n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(n);
    out
}

/// A zstd frame as a streaming encoder writes it: without a content size.
fn unsized_zstd(data: &[u8]) -> Vec<u8> {
    let frame = zstd::stream::encode_all(data, 3).unwrap();
    assert!(matches!(
        zstd::zstd_safe::get_frame_content_size(&frame),
        Ok(None)
    ));
    frame
}

/// A request of two samples that carries `payload`, which the decoder drops.
fn with_payload(payload: Vec<u8>) -> Vec<u8> {
    let mut p = profile(&[Some(1), Some(2)]);
    p.original_payload_format = "pprof".into();
    p.original_payload = payload;
    request(vec![p], 0)
}

fn buffered(server: &Server) -> usize {
    server
        .engine()
        .snapshot()
        .buffered_profile_batches()
        .iter()
        .map(|b| b.num_rows())
        .sum()
}

async fn start(dir: &Path) -> Server {
    Server::start(opts(dir)).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn captured_requests_are_stored_in_every_encoding() {
    for encoding in [None, Some("gzip"), Some("zstd")] {
        let dir = tempfile::tempdir().unwrap();
        let server = start(dir.path()).await;
        for request in [HEAP, CPU] {
            let r = export_as(server.otlp_grpc_addr(), encoding, request).await;
            assert_eq!(r.code, OK, "{encoding:?}: {}", r.message);
            assert!(r.body.is_empty(), "{encoding:?}");
        }
        assert_eq!(buffered(&server), CAPTURED_SAMPLES, "{encoding:?}");
        assert_eq!(server.engine().stats().records_ingested, 2);
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_version_header_is_absent_or_1() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path()).await;
    let addr = server.otlp_grpc_addr();
    let message = framed(false, &small());
    let want =
        "the header otlp-profiles-development-version must be absent or have the one value 1";
    let refused: [&[(&str, &str)]; 4] = [
        &[(HEADER, "2")],
        &[(HEADER, "")],
        &[(HEADER, "1"), (HEADER, "1")],
        &[(HEADER, "1"), (HEADER, "2")],
    ];
    for headers in refused {
        let r = call(addr, PROFILES, headers, message.clone()).await;
        assert_eq!(r.code, INVALID_ARGUMENT, "{headers:?}");
        assert_eq!(r.message, want, "{headers:?}");
    }
    assert_eq!(server.engine().stats().records_ingested, 0);
    assert_eq!(buffered(&server), 0);

    // Decided before the body is read: a message whose stated length would be
    // refused for its size still gets the answer about the header.
    let too_long = Bytes::from_static(&[0, 0xff, 0xff, 0xff, 0xff]);
    let r = call(addr, PROFILES, &[(HEADER, "2")], too_long).await;
    assert_eq!((r.code, r.message.as_str()), (INVALID_ARGUMENT, want));

    let accepted: [&[(&str, &str)]; 2] = [&[], &[(HEADER, "1")]];
    for headers in accepted {
        let r = call(addr, PROFILES, headers, message.clone()).await;
        assert_eq!(r.code, OK, "{headers:?}: {}", r.message);
    }
    assert_eq!(buffered(&server), 4);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_profile_is_counted_once_and_the_others_are_stored() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path()).await;
    let addr = server.otlp_grpc_addr();
    // Three samples in the refused profile: the count is of profiles.
    let bad = || profile(&[Some(1), Some(1), None]);
    let good = || profile(&[Some(1), Some(2)]);
    let r = export(addr, &request(vec![good(), bad(), good()], 0)).await;
    assert_eq!(r.code, OK, "{}", r.message);
    let want = ExportProfilesServiceResponse {
        partial_success: Some(ExportProfilesPartialSuccess {
            rejected_profiles: 1,
            error_message: "profile 2 of the request: a sample has no value and no timestamp"
                .into(),
        }),
    };
    assert_eq!(r.body, want.encode_to_vec());
    assert_eq!(buffered(&server), 4);

    // A request of only refused profiles is acknowledged and stores nothing.
    let before = server.engine().stats().records_ingested;
    let r = export(addr, &request(vec![bad(), bad()], 0)).await;
    assert_eq!(r.code, OK, "{}", r.message);
    let reply = ExportProfilesServiceResponse::decode(r.body.as_slice()).unwrap();
    assert_eq!(reply.partial_success.unwrap().rejected_profiles, 2);
    assert_eq!(server.engine().stats().records_ingested, before);
    assert_eq!(buffered(&server), 4);
    server.shutdown().await.unwrap();
}

/// The charge of a request is more than the decoding half of the pool: it is
/// refused for good, not run alone, and nothing is stored. The largest request
/// the refusal names is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_over_pool_profiles_request_is_resource_exhausted_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    let pool = PROFILE_DECODE_FIXED + (4 << 20);
    o.max_inflight_bytes = 2 * pool;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let largest = (pool - PROFILE_DECODE_FIXED) / PROFILES_DOOR_FACTOR;
    let over = request_of(largest + 1);

    let r = export_as(addr, None, &over).await;
    assert_eq!(r.code, RESOURCE_EXHAUSTED, "{}", r.message);
    let want = PROFILES_DOOR_FACTOR * over.len() + PROFILE_DECODE_FIXED;
    assert_eq!(
        r.message,
        format!(
            "decoding a profiles request of {} bytes needs {want} bytes, more than the decoding \
             half of max_inflight_bytes ({pool}); the largest request accepted is {largest} \
             bytes; send smaller requests",
            over.len()
        )
    );
    for encoding in [Some("gzip"), Some("zstd")] {
        let r = export_as(addr, encoding, &over).await;
        assert_eq!(r.code, RESOURCE_EXHAUSTED, "{encoding:?}: {}", r.message);
    }
    assert_eq!(server.engine().stats().records_ingested, 0);
    assert_eq!(buffered(&server), 0);
    let room = server.door_room();
    assert!(room.iter().all(|(free, all)| free == all), "{room:?}");

    for request in [request_of(largest), small()] {
        let r = export(addr, &request).await;
        assert_eq!(r.code, OK, "{}", r.message);
    }
    assert_eq!(buffered(&server), 4);
    server.shutdown().await.unwrap();
}

/// A zstd frame without a content size is assumed to expand 64 times. That
/// assumption does not refuse it: what it really expands to does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsized_zstd_profiles_frame_is_refused_only_for_what_it_expands_to() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    // The pool admits 2 MiB of zstd request, above the smallest assumed size.
    let largest = 2 << 20;
    let fixed = PROFILE_DECODE_FIXED + ZSTD_DECODE_FIXED;
    let pool = fixed + PROFILES_DOOR_FACTOR * largest;
    o.max_inflight_bytes = 2 * pool;
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let headers = [(HEADER, "1"), ("grpc-encoding", "zstd")];
    let send = async |frame: &[u8]| call(addr, PROFILES, &headers, framed(true, frame)).await;
    let refusal = |size: String, bytes: usize| {
        format!(
            "decoding a profiles request of {size} bytes needs {} bytes, more than the decoding \
             half of max_inflight_bytes ({pool}); the largest request accepted is {largest} \
             bytes; send smaller requests",
            PROFILES_DOOR_FACTOR * bytes + fixed
        )
    };

    // 400 KiB that do not compress, and 1.5 MiB that compress to almost
    // nothing.
    for payload in [noise(400 << 10), vec![0; 3 << 19]] {
        let r = send(&unsized_zstd(&with_payload(payload))).await;
        assert_eq!(r.code, OK, "{}", r.message);
    }
    assert_eq!(buffered(&server), 4);

    // Really too large: noise, assumed far too large, and zeros, assumed far
    // too small, so that they are expanded a second time.
    for payload in [noise(largest), vec![0; largest]] {
        let r = send(&unsized_zstd(&with_payload(payload))).await;
        assert_eq!(r.code, RESOURCE_EXHAUSTED, "{}", r.message);
        let size = format!("at least {}", largest + 1);
        assert_eq!(r.message, refusal(size, largest + 1));
    }
    // A stated size over the admitted one is refused before the frame is
    // expanded: this one is cut short, which expanding would report.
    let over = with_payload(vec![0; largest]);
    let mut frame = zstd::bulk::compress(&over, 3).unwrap();
    frame.truncate(frame.len() - 4);
    let r = send(&frame).await;
    assert_eq!(r.code, RESOURCE_EXHAUSTED, "{}", r.message);
    assert_eq!(r.message, refusal(over.len().to_string(), over.len()));
    assert_eq!(server.engine().stats().records_ingested, 2);
    assert_eq!(buffered(&server), 4);
    let room = server.door_room();
    assert!(room.iter().all(|(free, all)| free == all), "{room:?}");
    server.shutdown().await.unwrap();
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A copy of the data directory taken while the samples are only in the log
/// and the buffer is what a killed server leaves: the next start replays it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unflushed_samples_are_replayed_once_at_start() {
    let dir = tempfile::tempdir().unwrap();
    let copied = tempfile::tempdir().unwrap();
    let server = start(dir.path()).await;
    for request in [HEAP, CPU] {
        let r = export(server.otlp_grpc_addr(), request).await;
        assert_eq!(r.code, OK, "{}", r.message);
    }
    assert_eq!(server.engine().stats().profile_parts, 0);
    copy(dir.path(), copied.path());
    server.shutdown().await.unwrap();

    // Once from the log, and once more after the clean stop of that server.
    for round in ["the log", "a part"] {
        let server = start(copied.path()).await;
        let stats = server.engine().stats();
        assert_eq!(
            buffered(&server) + stats.profile_samples as usize,
            CAPTURED_SAMPLES,
            "from {round}"
        );
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_service_is_told_the_four_that_are_served() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path()).await;
    let path = "/opentelemetry.proto.collector.profiles.v1.ProfilesService/Export";
    let r = call(server.otlp_grpc_addr(), path, &[], framed(false, &small())).await;
    assert_eq!(r.code, UNIMPLEMENTED);
    assert_eq!(
        r.message,
        "only TraceService/Export, LogsService/Export, MetricsService/Export and \
         ProfilesService/Export over gRPC are served"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stats_have_the_profile_fields() {
    let dir = tempfile::tempdir().unwrap();
    let stats = async |server: &Server| {
        let r = http(server.api_addr(), "GET", "/api/v1/stats", "").await;
        assert_eq!(r.status, 200);
        let j = r.json();
        [
            "profiles_buffered",
            "profile_parts",
            "profile_bytes",
            "profile_samples",
        ]
        .map(|f| j[f].as_u64().unwrap_or_else(|| panic!("{f}")))
    };
    let server = start(dir.path()).await;
    assert_eq!(stats(&server).await, [0; 4]);
    let r = export(server.otlp_grpc_addr(), &small()).await;
    assert_eq!(r.code, OK, "{}", r.message);
    assert_eq!(stats(&server).await, [2, 0, 0, 0]);
    // A clean stop writes the buffer into a part.
    server.shutdown().await.unwrap();
    let server = start(dir.path()).await;
    let [waiting, parts, bytes, samples] = stats(&server).await;
    assert_eq!((waiting, parts, samples), (0, 1, 2));
    assert!(bytes > 0);
    server.shutdown().await.unwrap();
}

/// While one request is decoded it has the whole decoding half. A frame that
/// states no size waits for the budget wait, is refused and takes nothing; the
/// first stream, reset while it decodes, gives all of its budget back when the
/// decoding ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_decoding_pool_refuses_the_next_and_a_reset_gives_it_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    let largest = 4 << 20;
    let pool = PROFILE_DECODE_FIXED + PROFILES_DOOR_FACTOR * largest + ZSTD_DECODE_FIXED;
    o.max_inflight_bytes = 2 * pool;
    o.budget_wait = Duration::from_millis(50);
    let server = Server::start(o).await.unwrap();
    let addr = server.otlp_grpc_addr();
    let work = |server: &Server| server.door_room()[2];

    // A request of many small samples of the largest size admitted.
    let samples = vec![Some(1); largest / 8];
    let mut p = profile(&samples);
    let mut big = request(vec![p.clone()], 0);
    while big.len() > largest {
        p.samples.truncate(p.samples.len() * 9 / 10);
        big = request(vec![p.clone()], 0);
    }
    let big = framed(true, &zstd::bulk::compress(&big, 3).unwrap());
    let mut send = connect::<Full<Bytes>>(addr).await;
    send.ready().await.unwrap();
    let held = send.send_request(
        Request::post(format!("http://localhost{PROFILES}"))
            .header("content-type", "application/grpc")
            .header("grpc-encoding", "zstd")
            .body(Full::new(big))
            .unwrap(),
    );
    let held = tokio::spawn(held);
    let t0 = Instant::now();
    while work(&server).0 == work(&server).1 {
        assert!(t0.elapsed() < Duration::from_secs(20), "never decoded");
        tokio::task::yield_now().await;
    }

    let headers = [(HEADER, "1"), ("grpc-encoding", "zstd")];
    let second = framed(true, &unsized_zstd(&with_payload(noise(300 << 10))));
    let r = call(addr, PROFILES, &headers, second).await;
    assert_eq!(r.code, UNAVAILABLE, "{}", r.message);
    assert!(work(&server).0 < work(&server).1, "the first has ended");

    // Dropping the response resets the stream.
    held.abort();
    let t0 = Instant::now();
    while !server.door_room().iter().all(|(free, all)| free == all) {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "{:?}",
            server.door_room()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let r = export(addr, &small()).await;
    assert_eq!(r.code, OK, "{}", r.message);
    server.shutdown().await.unwrap();
}
