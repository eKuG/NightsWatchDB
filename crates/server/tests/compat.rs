//! Stored data stays readable. `fixtures/compat` keeps, for each release, small
//! data directories and small buckets that the release's own server wrote
//! (`scripts/compat-fixture.sh`), with the answers that server gave over HTTP and
//! over SQL. This build has to open copies of them with no flag, give the same
//! answers, go on writing to them, merge what they hold with new data and expire
//! it.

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
/// The first trace id of the test's own data. The kept data has none of them.
const NEW_TRACE: u128 = 1000;
/// The metric of the test's own data.
const NEW_METRIC: &str = "written.later";

/// The keys of an answer that a build after the release added on purpose: the
/// path of the key (`[]` is every element of an array), the build that added it,
/// and why. An answer with any other key that the release did not send is wrong:
/// a value read out of old data that is not in it looks the same.
const ADDED_KEYS: &[(&str, &str, &str)] = &[];

/// One of the directories the script writes for every release.
struct Kept {
    name: &'static str,
    /// The log records that are in no part, because the server died.
    records: u64,
    /// The server died while it wrote one more record.
    torn: bool,
    /// The installation had received profiles.
    profiles: bool,
}

const LOCAL: Kept = Kept {
    name: "local",
    records: 11,
    torn: true,
    profiles: true,
};
const BUCKET: Kept = Kept {
    name: "bucket",
    records: 5,
    torn: false,
    profiles: true,
};
const LOCAL_PLAIN: Kept = Kept {
    name: "local-plain",
    records: 0,
    torn: false,
    profiles: false,
};
const BUCKET_PLAIN: Kept = Kept {
    name: "bucket-plain",
    records: 0,
    torn: false,
    profiles: false,
};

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
    /// The answer is about the whole 2-hour windows its range meets, so it gains
    /// the metric that the test writes into them.
    whole_windows: bool,
    path: String,
    /// What the release answered while records were in its log only.
    answer: Value,
    /// What it answered when they were in parts, if that is something else: text
    /// search reads parts only.
    flushed: Option<Value>,
}

/// `queries.txt` (`label|status|class|path`, one request a line) with
/// `answers/<line>.json` and, for some, `answers/<line>.flushed.json`.
fn recorded(dir: &Path) -> Vec<Recorded> {
    let list = std::fs::read_to_string(dir.join("queries.txt"))
        .unwrap_or_else(|e| panic!("{}/queries.txt: {e}", dir.display()));
    let all: Vec<Recorded> = list
        .lines()
        .enumerate()
        .map(|(i, line)| {
            let f: Vec<&str> = line.splitn(4, '|').collect();
            let answer = |kind: &str| {
                let file = dir.join(format!("answers/{}{kind}.json", i + 1));
                let bytes = std::fs::read(file).ok()?;
                Some(serde_json::from_slice(&bytes).unwrap())
            };
            Recorded {
                label: f[0].to_owned(),
                status: f[1].parse().unwrap(),
                whole_windows: match f[2] {
                    "window" => true,
                    "exact" => false,
                    other => panic!("unknown class {other} in: {line}"),
                },
                path: f[3].to_owned(),
                answer: answer("").unwrap_or_else(|| panic!("no answer is kept for {line}")),
                flushed: answer(".flushed"),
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

/// The first difference between what the release answered and what this build
/// answers: objects have the same keys, arrays the same length and order, and
/// everything else is equal. A key that ends in `lsn` is a position in the log,
/// which is not part of what the data says, and is skipped, and so is a key of
/// `added` that only the new answer has.
fn difference(
    added: &[(&str, &str, &str)],
    at: &str,
    recorded: &Value,
    now: &Value,
) -> Option<String> {
    match (recorded, now) {
        (Value::Object(r), Value::Object(n)) => {
            let keys: BTreeSet<&String> = r.keys().chain(n.keys()).collect();
            keys.into_iter()
                .filter(|key| !key.ends_with("lsn"))
                .find_map(|key| {
                    let at = format!("{at}.{key}");
                    match (r.get(key), n.get(key)) {
                        (Some(r), Some(n)) => difference(added, &at, r, n),
                        (Some(_), None) => Some(format!("{at} is missing")),
                        (None, now) => (!added.iter().any(|(path, ..)| *path == every(&at)))
                            .then(|| format!("{at} is new: {}", now.unwrap_or(&Value::Null))),
                    }
                })
        }
        (Value::Array(r), Value::Array(n)) if r.len() == n.len() => r
            .iter()
            .zip(n)
            .enumerate()
            .find_map(|(i, (r, n))| difference(added, &format!("{at}[{i}]"), r, n)),
        (Value::Array(r), Value::Array(n)) => Some(format!(
            "{at} has {} elements, recorded were {}",
            n.len(),
            r.len()
        )),
        _ => (recorded != now).then(|| format!("{at} is {now}, recorded was {recorded}")),
    }
}

/// The path of a value with `[]` in place of every index.
fn every(at: &str) -> String {
    let mut pieces = at.split('[');
    let first = pieces.next().unwrap_or_default().to_owned();
    pieces.fold(first, |path, piece| {
        path + "[]" + piece.split_once(']').map_or(piece, |(_, rest)| rest)
    })
}

/// Asks the recorded requests again and compares every answer. When the test has
/// written data of its own and flushed, an answer is what the release gave after
/// a flush, and the lists of whole windows hold the metric of the test too: one
/// point in each window, and nothing else is new in them.
async fn compare(server: &Server, recorded: &[Recorded], written: bool, step: &str) {
    let mut wrong = Vec::new();
    for q in recorded {
        let flushed = q.flushed.as_ref().filter(|_| written);
        let mut expected = flushed.unwrap_or(&q.answer).clone();
        if written && q.whole_windows {
            let names = expected["metrics"].as_array_mut().unwrap();
            // The list is in the order of the names, and the kept ones are less.
            names.push(json!({
                "name": NEW_METRIC, "kind": "gauge", "unit": "1", "points": 1, "series_max": 1
            }));
        }
        let r = get(server, &q.path).await;
        let d = if r.status == q.status {
            difference(ADDED_KEYS, "answer", &expected, &r.json())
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

/// Whether the answer to `path` says that nothing is stored, for every route that
/// reads stored data.
fn says_nothing(path: &str, status: u16, answer: &Value) -> bool {
    let empty = |keys: &[&str]| status == 200 && keys.iter().all(|k| answer[k] == json!([]));
    match path.split('?').next().unwrap() {
        "/api/v1/traces" => empty(&["traces"]),
        "/api/v1/tokens" => empty(&["models"]),
        "/api/v1/graph" => empty(&["entities", "edges"]),
        "/api/v1/entities" => empty(&["entities"]),
        "/api/v1/search" => empty(&["spans"]),
        "/api/v1/logs" => empty(&["logs"]),
        "/api/v1/metrics" => empty(&["metrics"]),
        "/api/v1/profiles/types" => empty(&["types"]),
        "/api/v1/profiles/flamegraph" => {
            status == 200 && answer["rows"] == 0 && answer["total"] == 0
        }
        "/api/v1/metrics/series" | "/api/v1/metrics/query" | "/api/v1/metrics/exemplars" => {
            status == 404
        }
        other => {
            assert!(
                other.starts_with("/api/v1/traces/"),
                "what does {other} answer when nothing is stored?"
            );
            status == 404
        }
    }
}

// ---- SQL ----

/// SQL is in the binary only, so its answers are read from the binary, by a
/// client that speaks the PostgreSQL protocol by hand.
#[cfg(feature = "sql")]
mod sql {
    use super::Path;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    /// Kills the server however the test ends: nothing is flushed.
    struct Guard(Child);

    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn send(s: &mut TcpStream, kind: Option<u8>, body: &[u8]) {
        let mut m: Vec<u8> = kind.into_iter().collect();
        m.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        m.extend_from_slice(body);
        s.write_all(&m).unwrap();
    }

    /// Reads one backend message: its type byte and its body.
    fn message(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        s.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).unwrap();
        (head[0], body)
    }

    /// The columns of a data row, joined as the script records them.
    fn row(body: &[u8]) -> String {
        let (count, mut rest) = body.split_first_chunk::<2>().unwrap();
        let columns: Vec<String> = (0..u16::from_be_bytes(*count))
            .map(|_| {
                let (len, after) = rest.split_first_chunk::<4>().unwrap();
                rest = after;
                let Ok(len) = usize::try_from(i32::from_be_bytes(*len)) else {
                    return "NULL".to_owned();
                };
                let (value, after) = rest.split_at(len);
                rest = after;
                String::from_utf8(value.to_vec()).unwrap()
            })
            .collect();
        columns.join("\t") + "\n"
    }

    /// The rows of a statement, or the error it gave.
    fn rows(s: &mut TcpStream, statement: &str) -> String {
        send(s, Some(b'Q'), format!("{statement}\0").as_bytes());
        let mut rows = String::new();
        loop {
            match message(s) {
                (b'D', body) => rows += &row(&body),
                (b'E', body) => rows += &String::from_utf8_lossy(&body),
                (b'Z', _) => return rows,
                _ => {}
            }
        }
    }

    /// Starts the binary on a data directory (and a bucket), with no flag that
    /// tells it the data is old, and compares the rows of every statement in
    /// `<dir>/sql.txt` with `<dir>/sql/<line>.txt`.
    pub fn compare(dir: &Path, data: &Path, store: Option<&Path>, step: &str) {
        let any = "127.0.0.1:0";
        let mut command = Command::new(env!("CARGO_BIN_EXE_nightswatchdb"));
        command
            .args(["--otlp-grpc-addr", any, "--api-addr", any, "--pg-addr", any])
            .arg("--no-compaction")
            .arg("--data-dir")
            .arg(data)
            // The test must not depend on the free space of the machine.
            .env("NWDB_MIN_FREE_BYTES", "0")
            .stderr(Stdio::piped());
        if let Some(store) = store {
            command.arg(format!("--object-store=file://{}", store.display()));
        }
        let mut server = Guard(command.spawn().unwrap());
        let mut lines = BufReader::new(server.0.stderr.take().unwrap()).lines();
        let mut said = String::new();
        let addr = loop {
            let line = lines
                .next()
                .unwrap_or_else(|| panic!("{step}: the binary did not start:\n{said}"))
                .unwrap();
            if let Some((_, addr)) = line.split_once(", PostgreSQL on ") {
                break addr.split(',').next().unwrap().to_owned();
            }
            said += &(line + "\n");
        };
        // Keep reading so the server never blocks on a full pipe.
        std::thread::spawn(move || lines.for_each(drop));
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
        let mut hello = 196_608u32.to_be_bytes().to_vec();
        hello.extend_from_slice(b"user\0any\0database\0nwdb\0\0");
        send(&mut s, None, &hello);
        while message(&mut s).0 != b'Z' {}

        let list = std::fs::read_to_string(dir.join("sql.txt")).unwrap();
        assert!(!list.is_empty(), "{step}: no statement was recorded");
        let mut wrong = Vec::new();
        for (i, line) in list.lines().enumerate() {
            let (label, statement) = line.split_once('|').unwrap();
            let recorded = std::fs::read_to_string(dir.join(format!("sql/{}.txt", i + 1))).unwrap();
            let now = rows(&mut s, statement);
            if now != recorded {
                let (r, n) = recorded
                    .lines()
                    .zip(now.lines())
                    .find(|(r, n)| r != n)
                    .unwrap_or(("fewer or more rows", ""));
                wrong.push(format!(
                    "{label}:\n  recorded {r:.1500}\n  now      {n:.1500}"
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{step}: {} statements do not give the rows the release gave:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }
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
            engine.run_maintenance()?;
            if done(&engine.stats()) {
                return nwdb_core::Result::Ok(true);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(false)
    })
    .await
    .unwrap()
    .unwrap_or_else(|e| panic!("{step}: maintenance failed: {e}"));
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
                NEW_METRIC,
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

/// Copies of a kept data directory and of its bucket, if it has one.
/// `local_parts` is false for a data directory whose own copies of the parts are
/// lost, which are not needed: every part is then read from the bucket.
fn copies(dir: &Path, to: &Path, local_parts: bool) -> (PathBuf, Option<PathBuf>) {
    let data = to.join("data");
    copy_dir(&dir.join("data"), &data);
    if !local_parts {
        std::fs::remove_dir_all(data.join("parts")).unwrap();
    }
    let store = dir.join("store").is_dir().then(|| to.join("store"));
    if let Some(store) = &store {
        copy_dir(&dir.join("store"), store);
    }
    (data, store)
}

/// Everything a later build does with one kept directory.
async fn a_later_build_goes_on_with(release: &Path, kept: &Kept, local_parts: bool) {
    let dir = &release.join(kept.name);
    let kept_requests = recorded(dir);
    let tmp = tempfile::tempdir().unwrap();
    let (data, store) = copies(dir, tmp.path(), local_parts);
    let store = store.as_deref();
    let kept_parts = part_dirs(&data);
    let at = |step: &str| format!("{}, {step}", dir.display());

    let step = at("open");
    #[cfg(feature = "sql")]
    {
        let tmp = tempfile::tempdir().unwrap();
        let (data, store) = copies(dir, tmp.path(), local_parts);
        sql::compare(dir, &data, store.as_deref(), &step);
    }
    let log_bytes = bytes_under(&data.join("wal"));
    let server = start(opts(&data, store), &step).await;
    let s = server.engine().stats();
    let one_or_more = parts(&s).map(|n| n >= 1);
    assert_eq!(
        one_or_more,
        [true, true, true, kept.profiles, true],
        "{step}: {s:?}"
    );
    assert_eq!(s.acked_lsn - s.flushed_lsn, kept.records, "{step}: {s:?}");
    let buffered = [
        s.buffered_bytes,
        s.logs_buffered,
        s.metrics_buffered,
        s.profiles_buffered,
        s.annotations_buffered,
    ];
    assert!(
        buffered.iter().all(|n| (*n > 0) == (kept.records > 0)),
        "{step}: {s:?}"
    );
    assert_eq!(
        bytes_under(&data.join("wal")) < log_bytes,
        kept.torn,
        "{step}: the beginning of a record is cut off the log, and nothing else is"
    );
    assert_eq!(
        part_dirs(&data),
        kept_parts,
        "{step}: the parts on the local disk are used as they are"
    );
    compare(&server, &kept_requests, false, &step).await;

    let step = at("write");
    write(&server, &step).await;
    compare(&server, &kept_requests, true, &step).await;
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
    // A window with a part that is not on the local disk is not merged.
    if !kept_parts.is_empty() {
        let step = at("merge");
        let server = start(merging(), &step).await;
        maintain(&server, &step, |s| s.windows_with_many_parts == 0).await;
        // Every kept part is the only one of its kind and window, and the test
        // has written a new one beside it.
        let merges = server.engine().stats().merges_done;
        let left: Vec<_> = part_dirs(&data)
            .intersection(&kept_parts)
            .cloned()
            .collect();
        assert!(
            merges >= kept_parts.len() as u64 && left.is_empty(),
            "{step}: {merges} merges, and these kept parts are not merged: {left:?}"
        );
        compare(&server, &kept_requests, true, &step).await;
        server.shutdown().await.unwrap();
    }

    let step = at("restart");
    let server = start(merging(), &step).await;
    compare(&server, &kept_requests, true, &step).await;
    server.shutdown().await.unwrap();
    #[cfg(feature = "sql")]
    sql::compare(dir, &data, store, &step);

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
        assert!(
            says_nothing(&q.path, r.status, &r.json()),
            "{step}: {}: status {}, {}",
            q.label,
            r.status,
            r.json()
        );
    }
    server.shutdown().await.unwrap();
    let left = part_dirs(&data);
    assert!(left.is_empty(), "{step}: the disk still has {left:?}");
    if let Some(store) = store {
        // The directory of an object is not an object, and stays.
        let left = bytes_under(&store.join("parts"));
        assert_eq!(left, 0, "{step}: bytes of parts left in the bucket");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_data_directory_of_every_release_is_read_written_merged_and_expired() {
    for release in releases() {
        a_later_build_goes_on_with(&release, &LOCAL, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_data_directory_that_never_got_a_profile_is_too() {
    for release in releases() {
        a_later_build_goes_on_with(&release, &LOCAL_PLAIN, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bucket_of_every_release_is_read_written_merged_and_expired() {
    for release in releases() {
        a_later_build_goes_on_with(&release, &BUCKET, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bucket_of_every_release_is_read_without_the_parts_on_the_local_disk() {
    for release in releases() {
        a_later_build_goes_on_with(&release, &BUCKET, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bucket_that_never_got_a_profile_is_read_written_and_expired() {
    for release in releases() {
        a_later_build_goes_on_with(&release, &BUCKET_PLAIN, true).await;
    }
}

/// The version of the manifest depends on what an installation stores, and only
/// the newest manifest of a directory is read.
#[test]
fn the_directories_of_0_1_0_have_every_manifest_version_it_writes() {
    let release = &releases()[0];
    for (dir, version) in [
        ("local/data", 6),
        ("bucket/store", 6),
        ("local-plain/data", 4),
        ("bucket-plain/store", 5),
    ] {
        let mut files: Vec<PathBuf> = std::fs::read_dir(release.join(dir).join("manifest"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        let newest = std::fs::read_to_string(files.last().unwrap()).unwrap();
        let state: Value = serde_json::from_str(newest.lines().next().unwrap()).unwrap();
        assert_eq!(state["format_version"], version, "{dir}");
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

/// The comparison itself: an answer that says anything else is not the same.
#[test]
fn a_recorded_answer_equals_only_an_answer_that_says_the_same() {
    let recorded = json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}], "acked_lsn": 7});
    let same = |now: Value| difference(&[], "answer", &recorded, &now).is_none();
    assert!(same(recorded.clone()));
    // The log position may differ or be gone.
    assert!(same(
        json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}], "acked_lsn": 9})
    ));
    assert!(same(json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}]})));
    for (why, now) in [
        ("a missing key", json!({"rows": [{"id": 1}, {"id": 2}]})),
        (
            "a changed number",
            json!({"rows": [{"id": 1, "v": 0.25}, {"id": 2}]}),
        ),
        (
            "an integer in place of a double",
            json!({"rows": [{"id": 1.0, "v": 0.5}, {"id": 2}]}),
        ),
        (
            "an element more",
            json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}, {"id": 3}]}),
        ),
        (
            "another order",
            json!({"rows": [{"id": 2}, {"id": 1, "v": 0.5}]}),
        ),
        (
            "a key more in an element",
            json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2, "v": ""}]}),
        ),
        (
            "a key more",
            json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}], "new": []}),
        ),
        ("an object in place of an array", json!({"rows": {}})),
        ("null in place of an answer", Value::Null),
    ] {
        assert!(!same(now), "{why}");
    }

    // A key that a later build added on purpose is let through where it was
    // added, and nowhere else.
    let added = [("answer.rows[].new", "a later build", "a test")];
    let now = json!({"rows": [{"id": 1, "v": 0.5, "new": 1}, {"id": 2, "new": null}]});
    assert_eq!(difference(&added, "answer", &recorded, &now), None);
    let now = json!({"rows": [{"id": 1, "v": 0.5}, {"id": 2}], "new": 1});
    assert!(difference(&added, "answer", &recorded, &now).is_some());
}
