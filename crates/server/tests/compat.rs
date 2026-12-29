//! Stored data stays readable. `fixtures/compat` keeps, for each release, a
//! small data directory and a small bucket that the release's own server wrote
//! (`scripts/compat-fixture.sh`), with the answers that server gave. This build
//! has to open copies of them with no flag, give the same answers, go on
//! writing to them, merge what they hold with new data and expire it.

mod common;
mod logs_common;
mod metrics_common;
mod profiles_common;

use logs_common::{flush, get, kv};
use nwdb_engine::{CompactionOptions, EngineStats, StoreOptions};
use nwdb_server::{Server, ServerOptions};
use nwdb_store::ObjectRemote;
use nwdb_testkit::fs::copy_dir;
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, Line, Link, Location, Profile, ProfilesDictionary, ResourceProfiles, Sample,
    ScopeProfiles, Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const SECOND: u64 = 1_000_000_000;
const HOUR: Duration = Duration::from_secs(3600);
/// The most bytes the kept directories of one release may have.
const MAX_RELEASE_BYTES: u64 = 2_097_152;
/// The starts of the two windows the kept data is in, 2 hours apart: each is
/// the start of a 15-minute window and of a 2-hour window. The recorded
/// requests are about the first five minutes of each.
const TA: u64 = 1_767_225_600 * SECOND;
const TB: u64 = TA + 7200 * SECOND;
/// The first trace id of the test's own data. The kept data has smaller ones.
const NEW_TRACE: u128 = 1000;

// ---- the kept directories ----

/// `fixtures/compat/<version>` of every release.
fn releases() -> Vec<PathBuf> {
    let kept = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat");
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(&kept)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();
    assert!(
        dirs.contains(&kept.join("0.1.0")),
        "the directory of the first release is missing: {dirs:?}"
    );
    dirs
}

fn bytes_under(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                bytes_under(&e.path())
            } else {
                e.metadata().unwrap().len()
            }
        })
        .sum()
}

/// The names in `<data>/parts`; none when there is no such directory.
fn part_dirs(data: &Path) -> BTreeSet<String> {
    std::fs::read_dir(data.join("parts")).map_or_else(
        |_| BTreeSet::new(),
        |entries| {
            entries
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect()
        },
    )
}

/// One recorded request and what the release answered.
struct Recorded {
    label: String,
    status: u16,
    /// The answer is about the whole 2-hour windows its range meets, so data
    /// written later into the same window changes it.
    whole_windows: bool,
    path: String,
    answer: Value,
}

/// `queries.txt` (`label|status|class|path`, one request a line) with
/// `answers/<line>.json`.
fn recorded(dir: &Path) -> Vec<Recorded> {
    let list = std::fs::read_to_string(dir.join("queries.txt"))
        .unwrap_or_else(|e| panic!("{}/queries.txt: {e}", dir.display()));
    let all: Vec<Recorded> = list
        .lines()
        .enumerate()
        .map(|(i, line)| {
            let f: Vec<&str> = line.splitn(4, '|').collect();
            let answer = std::fs::read(dir.join(format!("answers/{}.json", i + 1))).unwrap();
            Recorded {
                label: f[0].to_owned(),
                status: f[1].parse().unwrap(),
                whole_windows: match f[2] {
                    "window" => true,
                    "exact" => false,
                    other => panic!("unknown class {other} in: {line}"),
                },
                path: f[3].to_owned(),
                answer: serde_json::from_slice(&answer).unwrap(),
            }
        })
        .collect();
    assert!(
        !all.is_empty(),
        "{}: no request was recorded",
        dir.display()
    );
    all
}

// ---- comparing ----

/// The first difference that keeps `recorded` from being contained in `now`:
/// every key of a recorded object has to be there with a contained value,
/// arrays have to have the same length and are compared element by element, and
/// everything else has to be equal. A key that ends in `lsn` is a position in
/// the log, which is not part of what the data says, and is skipped. A key that
/// only the new answer has is allowed.
fn difference(at: &str, recorded: &Value, now: &Value) -> Option<String> {
    match (recorded, now) {
        (Value::Object(r), Value::Object(n)) => r
            .iter()
            .filter(|(key, _)| !key.ends_with("lsn"))
            .find_map(|(key, value)| {
                let at = format!("{at}.{key}");
                match n.get(key) {
                    Some(now) => difference(&at, value, now),
                    None => Some(format!("{at} is missing")),
                }
            }),
        (Value::Array(r), Value::Array(n)) if r.len() == n.len() => r
            .iter()
            .zip(n)
            .enumerate()
            .find_map(|(i, (r, n))| difference(&format!("{at}[{i}]"), r, n)),
        (Value::Array(r), Value::Array(n)) => Some(format!(
            "{at} has {} elements, recorded were {}",
            n.len(),
            r.len()
        )),
        _ => (recorded != now).then(|| format!("{at} is {now}, recorded was {recorded}")),
    }
}

/// Asks the recorded requests again and compares every answer. After the test
/// has written data of its own, the requests about whole windows are left out.
async fn compare(server: &Server, recorded: &[Recorded], whole_windows: bool, step: &str) {
    let mut wrong = Vec::new();
    for q in recorded
        .iter()
        .filter(|q| whole_windows || !q.whole_windows)
    {
        let r = get(server, &q.path).await;
        let d = if r.status == q.status {
            difference("answer", &q.answer, &r.json())
        } else {
            Some(format!("status {}, recorded was {}", r.status, q.status))
        };
        if let Some(d) = d {
            wrong.push(format!("{}: {d}", q.label));
        }
    }
    assert!(
        wrong.is_empty(),
        "{step}: {} answers are not what the release answered:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

// ---- the server ----

/// A server on the copies: nothing is flushed, merged or removed unless the
/// test asks. With `store` the manifest and the parts are in that directory.
fn opts(data: &Path, store: Option<&Path>) -> ServerOptions {
    let mut o = common::opts(data);
    o.engine.flush_interval = HOUR;
    o.engine.compaction.enabled = false;
    if let Some(dir) = store {
        let url = format!("file://{}", dir.display());
        let remote = ObjectRemote::new(&url, Vec::<(String, String)>::new()).unwrap();
        o.engine.store = Some(StoreOptions::new(Arc::new(remote)));
    }
    o
}

async fn start(options: ServerOptions, step: &str) -> Server {
    Server::start(options)
        .await
        .unwrap_or_else(|e| panic!("{step}: the server did not start: {e}"))
}

/// The live parts of each kind.
fn parts(s: &EngineStats) -> [usize; 5] {
    [
        s.parts,
        s.log_parts,
        s.metric_parts,
        s.profile_parts,
        s.annotation_parts,
    ]
}

/// Runs maintenance passes until `done` says so.
async fn maintain(server: &Server, step: &str, done: fn(&EngineStats) -> bool) {
    let engine = server.engine().clone();
    let ended = tokio::task::spawn_blocking(move || {
        for _ in 0..300 {
            engine.run_maintenance().unwrap();
            if done(&engine.stats()) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    })
    .await
    .unwrap();
    assert!(ended, "{step}: {:?}", server.engine().stats());
}

// ---- new data ----

fn resource() -> Option<Resource> {
    Some(Resource {
        attributes: vec![kv("service.name", "written-later")],
        ..Default::default()
    })
}

fn trace_request(trace: u128, at: u64) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource(),
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: trace.to_be_bytes().to_vec(),
                    span_id: vec![7; 8],
                    name: "written-later".into(),
                    start_time_unix_nano: at,
                    end_time_unix_nano: at + 1,
                    attributes: vec![kv("gen_ai.prompt", "a refund of the invoice, asked later")],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// One profile of one sample that ends at `at`.
fn profile_request(at: u64) -> Vec<u8> {
    let cpu = ValueType {
        type_strindex: 1,
        unit_strindex: 2,
    };
    ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: resource(),
            scope_profiles: vec![ScopeProfiles {
                profiles: vec![Profile {
                    sample_type: Some(cpu),
                    period_type: Some(cpu),
                    period: 10,
                    time_unix_nano: at - SECOND,
                    duration_nano: SECOND,
                    samples: vec![Sample {
                        stack_index: 1,
                        values: vec![70],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
        dictionary: Some(ProfilesDictionary {
            string_table: ["", "cpu", "nanoseconds", "main"].map(String::from).into(),
            function_table: vec![
                Function::default(),
                Function {
                    name_strindex: 3,
                    ..Default::default()
                },
            ],
            location_table: vec![
                Location::default(),
                Location {
                    lines: vec![Line {
                        function_index: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
            stack_table: vec![
                Stack::default(),
                Stack {
                    location_indices: vec![1],
                },
            ],
            link_table: vec![Link::default()],
            ..Default::default()
        }),
    }
    .encode_to_vec()
}

/// Writes new data of all five kinds into both windows, ten minutes after
/// their start, so outside every recorded range, and flushes it.
async fn write(server: &Server, step: &str) {
    let traces = [(NEW_TRACE, TA), (NEW_TRACE + 1, TB)];
    for (trace, window) in traces {
        let at = window + 600 * SECOND;
        common::ingest(server.otlp_grpc_addr(), trace_request(trace, at), false).await;
        logs_common::send(
            server,
            "written-later",
            vec![logs_common::record(at, 9, "a disk that came later")],
        )
        .await;
        metrics_common::send(
            server,
            "written-later",
            vec![metrics_common::gauge(
                "written.later",
                "1",
                vec![metrics_common::int_point(at as i64, 0, 7, vec![])],
            )],
        )
        .await;
        profiles_common::send_request(server, profile_request(at)).await;
        let body = json!({"annotations": [
            {"trace_id": format!("{trace:032x}"), "name": "quality", "value": 0.5}
        ]});
        let r = common::http_body(
            server.api_addr(),
            "POST",
            "/api/v1/annotations",
            "Content-Type: application/json\r\n",
            Some(body.to_string().into_bytes()),
            None,
        )
        .await;
        assert_eq!(r.status, 200, "{step}");
        assert_eq!(r.json()["accepted"], 1, "{step}: {}", r.json());
    }
    flush(server).await;
    for (trace, _) in traces {
        let r = get(server, &format!("/api/v1/traces/{trace:032x}")).await;
        assert_eq!(r.status, 200, "{step}: the new trace {trace} is not found");
        let trace = r.json();
        assert_eq!(trace["spans"][0]["name"], "written-later", "{step}");
        assert_eq!(trace["annotations"][0]["name"], "quality", "{step}");
    }
}

// ---- the steps ----

/// `dir` is `local/` or `bucket/` of a release. The bucket differs in two
/// things: its server was stopped cleanly, so its log holds nothing, and its
/// parts are not merged, because a window with a part that is not on the local
/// disk is left alone.
async fn a_later_build_goes_on_with(dir: &Path, bucket: bool) {
    let kept_requests = recorded(dir);
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    copy_dir(&dir.join("data"), &data);
    let kept_parts = part_dirs(&data);
    let store = bucket.then(|| tmp.path().join("store"));
    if let Some(store) = &store {
        copy_dir(&dir.join("store"), store);
        assert!(
            kept_parts.is_empty(),
            "every part is read from the store: {kept_parts:?}"
        );
    }
    let store = store.as_deref();
    let at = |step: &str| format!("{}, {step}", dir.display());

    let step = at("open");
    let server = start(opts(&data, store), &step).await;
    let s = server.engine().stats();
    assert!(parts(&s).iter().all(|n| *n >= 1), "{step}: {s:?}");
    if bucket {
        assert_eq!(s.acked_lsn, s.flushed_lsn, "{step}");
    } else {
        assert!(s.acked_lsn >= s.flushed_lsn + 5, "{step}: {s:?}");
        let buffered = [
            s.buffered_bytes,
            s.logs_buffered,
            s.metrics_buffered,
            s.profiles_buffered,
            s.annotations_buffered,
        ];
        assert!(buffered.iter().all(|n| *n > 0), "{step}: {s:?}");
    }
    compare(&server, &kept_requests, true, &step).await;

    let step = at("write");
    write(&server, &step).await;
    compare(&server, &kept_requests, false, &step).await;
    server.shutdown().await.unwrap();

    let merging = || {
        let mut o = opts(&data, store);
        o.engine.compaction = CompactionOptions {
            quiet: Duration::ZERO,
            retry_backoff: Duration::ZERO,
            background: false,
            ..Default::default()
        };
        o
    };
    if !bucket {
        let step = at("merge");
        let server = start(merging(), &step).await;
        maintain(&server, &step, |s| s.windows_with_many_parts == 0).await;
        // Two windows of five kinds, each with an old part and a new one.
        let merges = server.engine().stats().merges_done;
        let left: Vec<_> = part_dirs(&data)
            .intersection(&kept_parts)
            .cloned()
            .collect();
        assert!(
            merges >= 10 && left.is_empty(),
            "{step}: {merges} merges, and these kept parts are not merged: {left:?}"
        );
        compare(&server, &kept_requests, false, &step).await;
        server.shutdown().await.unwrap();
    }

    let step = at("restart");
    let server = start(merging(), &step).await;
    compare(&server, &kept_requests, false, &step).await;
    server.shutdown().await.unwrap();

    let step = at("expire");
    let mut o = opts(&data, store);
    o.engine.retention = Some(HOUR);
    // One second after the last window has been over for an hour.
    let now = (TB + 3 * 3600 * SECOND + SECOND) as i64;
    o.engine.clock = Some(Arc::new(move || now));
    let server = start(o, &step).await;
    maintain(&server, &step, |s| parts(s) == [0; 5]).await;
    let s = server.engine().stats();
    assert!(s.retention_parts_removed > 0, "{step}: {s:?}");
    for q in &kept_requests {
        let r = get(&server, &q.path).await;
        let what = format!("{step}: {}: status {}", q.label, r.status);
        assert!(r.status < 500, "{what}");
        if q.path.starts_with("/api/v1/traces/") {
            assert_eq!(r.status, 404, "{what}");
        } else if q.path.starts_with("/api/v1/traces?") {
            assert_eq!(r.json()["traces"], json!([]), "{what}");
        } else if q.path.starts_with("/api/v1/logs?") {
            assert_eq!(r.json()["logs"], json!([]), "{what}");
        }
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_data_directory_of_every_release_is_read_written_merged_and_expired() {
    for release in releases() {
        a_later_build_goes_on_with(&release.join("local"), false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bucket_of_every_release_is_read_written_and_expired() {
    for release in releases() {
        a_later_build_goes_on_with(&release.join("bucket"), true).await;
    }
}

#[test]
fn the_kept_directories_of_a_release_stay_small() {
    for release in releases() {
        let bytes = bytes_under(&release);
        assert!(
            bytes <= MAX_RELEASE_BYTES,
            "{}: {bytes} bytes",
            release.display()
        );
    }
}

/// The comparison itself: what an answer may gain, and what it may not lose.
#[test]
fn a_recorded_answer_is_contained_only_in_an_answer_that_says_the_same() {
    let recorded = json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}], "acked_lsn": 7});
    let contained = |now: Value| difference("answer", &recorded, &now).is_none();
    assert!(contained(recorded.clone()));
    assert!(contained(
        json!({"rows": [{"id": 1, "v": 0.5, "new": true}, {"id": 2}], "acked_lsn": 9, "new": []})
    ));
    // The log position may be gone.
    assert!(contained(json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}]})));
    for (why, now) in [
        ("a missing key", json!({"rows": [{"id": 1}, {"id": 2}]})),
        (
            "a changed number",
            json!({"rows": [{"id": 1, "v": 0.25}, {"id": 2}]}),
        ),
        (
            "an element more",
            json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}, {"id": 3}]}),
        ),
        (
            "another order",
            json!({"rows": [{"id": 2}, {"id": 1, "v": 0.5}]}),
        ),
        ("an object in place of an array", json!({"rows": {}})),
        ("null in place of an answer", Value::Null),
    ] {
        assert!(!contained(now), "{why}");
    }
}
