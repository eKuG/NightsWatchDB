//! Every byte of every file of a small log part other than `logs.idx`, set to
//! 0x00, to 0xff and to its value plus one, one at a time. For each, a fresh
//! open, `verify`, the trace lookups, `groups_rev`, `read_rows` and searches
//! must each return an error or exactly what the undamaged part returns, and
//! nothing may panic or ask for an allocation sized by the damage.
//!
//! The table's data pages are the documented exception: without `verify`, a
//! damaged data page that still decodes can be returned as data. So for
//! `logs.parquet` only `verify` (which must fail), the lookups that are
//! checked against the table, `groups_rev` (which reads no data page) and the
//! absence of panics are required.

mod log_support;

use arrow_array::RecordBatch;
use log_support::*;
use nwdb_core::{Error, PartMeta, TraceId};
use nwdb_segment::textindex::Query;
use nwdb_segment::{
    LOG_INDEX_FILE, LOGS_FILE, LogPartReader, PIECES_BLK, PIECES_IDX, SearchLimits,
    TEXT_INDEX_FILE, TEXT_ROWS_FILE, WriterOptions,
};
use nwdb_testkit::alloc::{Counting, max_single};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::cell::Cell;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Once;

#[global_allocator]
static ALLOC: Counting = Counting;

/// A single allocation above this, from a part of a few kilobytes, is sized
/// by the damage. (Reads and checks use buffers of up to 1 MiB.)
const BIG_ALLOCATION: usize = 8 << 20;

thread_local! {
    static QUIET: Cell<bool> = const { Cell::new(false) };
}

/// Panics inside [`caught`] are recorded, not printed; every other panic (a
/// failed assertion of the test) is printed as usual.
fn quiet_hook() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !QUIET.with(Cell::get) {
                default(info);
            }
        }));
    });
}

fn caught<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    QUIET.with(|q| q.set(true));
    let r = catch_unwind(AssertUnwindSafe(f));
    QUIET.with(|q| q.set(false));
    r.map_err(|p| {
        p.downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic".into())
    })
}

#[derive(Debug, Clone, PartialEq)]
enum Answer {
    Err(String),
    Unit,
    Rows(Vec<u32>),
    Groups(Vec<(Range<u64>, i64)>),
    Batches(Vec<RecordBatch>),
}

fn answer<T>(r: Result<T, Error>, f: impl FnOnce(T) -> Answer) -> Answer {
    match r {
        Ok(v) => f(v),
        Err(e) => Answer::Err(e.to_string()),
    }
}

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    meta: PartMeta,
    traces: Vec<TraceId>,
    queries: Vec<Query>,
    ranges: Vec<(i64, i64)>,
}

/// 90 rows in two row groups, with bodies, attributes and 5 traces: every
/// file is a few kilobytes.
fn fixture(seed: u64) -> Fixture {
    let mut rng = StdRng::seed_from_u64(seed);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 90, 5);
    for m in &mut model {
        // Keep the table small: a short body and at most one line of attrs.
        if m.body.as_ref().is_some_and(|b| b.len() > 200) {
            m.body = Some(b"\x0a\x0bshort again".to_vec());
        }
        if let Some(cut) = m.attrs.iter().position(|&b| b == b'\n') {
            m.attrs.truncate(cut);
        }
        m.origin %= 3;
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let (meta, _) = write_part(
        &root,
        1,
        &model,
        30,
        WriterOptions {
            row_group_rows: 48,
            ..options()
        },
    );
    let mut traces: Vec<TraceId> = model.iter().filter_map(|m| m.trace).collect();
    traces.sort_by_key(|t| t.0);
    traces.dedup();
    traces.push(trace_of(999));
    let mut queries: Vec<Query> = (0..8).map(|_| query(&mut rng, &w, 2)).collect();
    queries.push(Query::Term("ok".into()));
    queries.push(Query::Prefix("zq".into()));
    queries.push(Query::Not(Box::new(Query::Term("error".into()))));
    queries.push(Query::Phrase(vec!["short".into(), "again".into()]));
    let (lo, hi) = (model[0].time_ns, model.last().unwrap().time_ns);
    let ranges = vec![
        (i64::MIN, i64::MAX),
        (lo, lo),
        (hi, hi),
        ((lo + hi) / 2, hi),
        (lo - 10, lo - 1),
    ];
    Fixture {
        _tmp: tmp,
        root,
        meta,
        traces,
        queries,
        ranges,
    }
}

/// Every answer of the part in `dir`, each op caught on its own.
fn answers(f: &Fixture, dir: &Path) -> Result<Vec<(String, Answer)>, Answer> {
    let r = match caught(|| LogPartReader::open(dir, &f.meta)) {
        Err(p) => return Err(Answer::Err(format!("PANIC in open: {p}"))),
        Ok(Err(e)) => return Err(Answer::Err(e.to_string())),
        Ok(Ok(r)) => r,
    };
    let mut out = Vec::new();
    let mut run = |name: String, op: &dyn Fn() -> Answer| {
        let a = caught(op).unwrap_or_else(|p| Answer::Err(format!("PANIC: {p}")));
        out.push((name, a));
    };
    run("verify".into(), &|| answer(r.verify(), |_| Answer::Unit));
    for t in &f.traces {
        for last in [2, usize::MAX] {
            run(format!("trace_rows({t}, {last})"), &|| {
                answer(r.trace_rows(*t, last), Answer::Rows)
            });
        }
    }
    for &(a, b) in &f.ranges {
        run(format!("groups_rev({a}, {b})"), &|| {
            answer(r.groups_rev(a, b), Answer::Groups)
        });
    }
    run("read_rows(all)".into(), &|| {
        answer(r.read_rows(0, r.row_count(), None), Answer::Batches)
    });
    run("read_rows(3, 9, body+attrs)".into(), &|| {
        answer(
            r.read_rows(3, 9, Some(&["attrs", "time_ns", "body"])),
            Answer::Batches,
        )
    });
    for (i, q) in f.queries.iter().enumerate() {
        run(format!("search {i} {q:?}"), &|| {
            answer(
                r.search_counted(q, &SearchLimits::default()),
                |(rows, _)| Answer::Rows(rows),
            )
        });
    }
    Ok(out)
}

fn write_byte(path: &Path, at: u64, v: u8) {
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.write_all_at(&[v], at).unwrap();
}

/// Sweeps every byte of `name` and returns the findings: panics, big
/// allocations, and answers that are neither an error nor the undamaged one
/// (for ops `allowed` says may differ, those are not findings).
fn sweep(name: &str, allowed: &dyn Fn(&str) -> bool) -> Vec<String> {
    quiet_hook();
    let f = fixture(5);
    let dir = f.root.join("copy");
    nwdb_testkit::fs::copy_dir(&part_dir(&f.root, 1), &dir);
    let good = answers(&f, &dir).expect("the undamaged part opens");
    assert!(
        good.iter().all(|(_, a)| !matches!(a, Answer::Err(_))),
        "{good:?}"
    );
    let path = dir.join(name);
    let bytes = std::fs::read(&path).unwrap();
    eprintln!("{name}: {} bytes", bytes.len());
    let mut findings = Vec::new();
    let mut verify_passed = Vec::new();
    let (mut opened, mut cases) = (0usize, 0usize);
    let big_before = max_single();
    for at in 0..bytes.len() {
        let old = bytes[at];
        for v in [0x00, 0xff, old.wrapping_add(1)] {
            if v == old {
                continue;
            }
            cases += 1;
            write_byte(&path, at as u64, v);
            let before = max_single();
            match answers(&f, &dir) {
                Err(Answer::Err(m)) if m.starts_with("PANIC") => {
                    findings.push(format!("byte {at} = {v:#04x}: {m}"));
                }
                Err(_) => {}
                Ok(got) => {
                    opened += 1;
                    for ((op, a), (_, want)) in got.iter().zip(&good) {
                        let bad = match a {
                            Answer::Err(m) => m.starts_with("PANIC"),
                            _ => a != want && !allowed(op),
                        };
                        if bad {
                            let shown = match a {
                                Answer::Batches(_) => "other rows".to_string(),
                                other => format!("{other:?}"),
                            };
                            let wanted = match want {
                                Answer::Batches(_) => "the part's rows".to_string(),
                                other => format!("{other:?}"),
                            };
                            findings.push(format!(
                                "byte {at} = {v:#04x}: {op}: got {shown}, undamaged {wanted}"
                            ));
                        }
                    }
                    if got[0].1 == Answer::Unit {
                        verify_passed.push(format!("byte {at} = {v:#04x}"));
                    }
                }
            }
            let after = max_single();
            if after > before && after > BIG_ALLOCATION.max(big_before) {
                findings.push(format!(
                    "byte {at} = {v:#04x}: a single allocation of {after} bytes"
                ));
            }
            write_byte(&path, at as u64, old);
        }
    }
    eprintln!(
        "{name}: {cases} cases, {opened} opened, verify passed {} times, {} findings, \
         largest single allocation {} KiB (before the sweep {} KiB)",
        verify_passed.len(),
        findings.len(),
        max_single() >> 10,
        big_before >> 10
    );
    // Every damaged byte changes the file's checksum, which `verify` reads.
    for v in verify_passed {
        findings.push(format!("{v}: verify passed"));
    }
    findings
}

fn report(name: &str, findings: &[String]) {
    for f in findings.iter().take(40) {
        eprintln!("{name}: {f}");
    }
    let mut offsets: Vec<&str> = findings
        .iter()
        .filter_map(|f| f.split(" = ").next())
        .collect();
    offsets.dedup();
    let dropped = findings
        .iter()
        .filter(|f| {
            // Fewer row ranges than the undamaged answer: a group was left out.
            let Some((got, want)) = f.split_once(", undamaged ") else {
                return false;
            };
            got.contains("groups_rev") && got.matches("..").count() < want.matches("..").count()
        })
        .count();
    eprintln!(
        "{name}: findings at {} offsets: {offsets:?}; {dropped} lookups lost a row group that holds the range",
        offsets.len()
    );
    assert!(
        findings.is_empty(),
        "{name}: {} findings, the first: {:#?}",
        findings.len(),
        &findings[..findings.len().min(12)]
    );
}

#[test]
fn every_byte_of_pieces_idx_is_an_error_or_harmless() {
    report(PIECES_IDX, &sweep(PIECES_IDX, &|_| false));
}

#[test]
fn every_byte_of_pieces_blk_is_an_error_or_harmless() {
    report(PIECES_BLK, &sweep(PIECES_BLK, &|_| false));
}

#[test]
fn every_byte_of_text_idx_is_an_error_or_harmless() {
    report(TEXT_INDEX_FILE, &sweep(TEXT_INDEX_FILE, &|_| false));
}

#[test]
fn every_byte_of_text_rows_is_an_error_or_harmless() {
    report(TEXT_ROWS_FILE, &sweep(TEXT_ROWS_FILE, &|_| false));
}

/// The rows a read returns may carry the damage of a data page (documented);
/// a search of the pieces does not read the table. Everything else must be an
/// error or the undamaged answer.
#[test]
fn every_byte_of_logs_parquet_is_an_error_or_harmless_where_the_format_promises_it() {
    report(
        LOGS_FILE,
        &sweep(LOGS_FILE, &|op| op.starts_with("read_rows")),
    );
}

#[test]
fn every_byte_of_logs_idx_is_an_error_or_harmless() {
    report(LOG_INDEX_FILE, &sweep(LOG_INDEX_FILE, &|_| false));
}

/// Every shorter length of every file, and longer ones, is refused at open,
/// without a panic.
#[test]
fn every_truncation_and_extension_of_every_file_is_refused_at_open() {
    quiet_hook();
    let f = fixture(6);
    let dir = f.root.join("cut");
    nwdb_testkit::fs::copy_dir(&part_dir(&f.root, 1), &dir);
    let mut bad = Vec::new();
    for name in [
        LOGS_FILE,
        LOG_INDEX_FILE,
        PIECES_BLK,
        PIECES_IDX,
        TEXT_INDEX_FILE,
        TEXT_ROWS_FILE,
    ] {
        let path = dir.join(name);
        let bytes = std::fs::read(&path).unwrap();
        let mut lengths: Vec<usize> = (0..bytes.len()).collect();
        lengths.extend([bytes.len() + 1, bytes.len() + 4096]);
        for len in lengths {
            let mut v = bytes.clone();
            v.resize(len, 0);
            std::fs::write(&path, &v).unwrap();
            match caught(|| LogPartReader::open(&dir, &f.meta)) {
                Ok(Err(Error::Corrupt(_))) => {}
                Ok(Err(e)) => bad.push(format!("{name} of {len} bytes: not Corrupt: {e}")),
                Ok(Ok(_)) => bad.push(format!("{name} of {len} bytes: opened")),
                Err(p) => bad.push(format!("{name} of {len} bytes: PANIC {p}")),
            }
        }
        std::fs::write(&path, &bytes).unwrap();
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// Wherever `logs.parquet` holds the smallest or the largest `time_ns` of its
/// first row group as 8 raw bytes (the statistics in its footer and page
/// index), the top byte of that copy is moved by one, so the recorded range
/// no longer holds the group's rows: one byte of the file. The open reads the
/// footer, so `groups_rev` over the group's own times must still list the
/// group, or fail.
#[test]
fn one_damaged_byte_of_a_time_statistic_does_not_hide_a_row_group_from_groups_rev() {
    let f = fixture(5);
    let dir = f.root.join("stat");
    nwdb_testkit::fs::copy_dir(&part_dir(&f.root, 1), &dir);
    let r = LogPartReader::open(&dir, &f.meta).unwrap();
    let groups = r.groups_rev(i64::MIN, i64::MAX).unwrap();
    let (first, max0) = groups.last().unwrap().clone();
    assert_eq!(first.start, 0);
    let rows = r.read_rows(0, first.end, Some(&["time_ns"])).unwrap();
    let min0 = rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap()
        .value(0);
    drop(r);
    let path = dir.join(LOGS_FILE);
    let bytes = std::fs::read(&path).unwrap();
    let mut copies = Vec::new();
    for (value, step) in [(max0, -1i16), (min0, 1)] {
        for (at, w) in bytes.windows(8).enumerate() {
            if w == value.to_le_bytes() {
                copies.push((at + 7, (i16::from(bytes[at + 7]) + step) as u8));
            }
        }
    }
    assert!(!copies.is_empty());
    let mut hidden = Vec::new();
    for &(at, v) in &copies {
        write_byte(&path, at as u64, v);
        if let Ok(r) = LogPartReader::open(&dir, &f.meta) {
            assert!(r.verify().is_err(), "verify sees the damage at {at}");
            for (a, b) in [(min0, max0), (min0, min0), (max0, max0)] {
                if let Ok(g) = r.groups_rev(a, b)
                    && !g.iter().any(|(rows, _)| rows.start == 0)
                {
                    hidden.push(format!(
                        "byte {at} = {v:#04x}: groups_rev({a}, {b}) = {g:?}, without rows 0..{}",
                        first.end
                    ));
                }
            }
        }
        write_byte(&path, at as u64, bytes[at]);
    }
    assert!(
        hidden.is_empty(),
        "{LOGS_FILE} of {} bytes, rows 0..{} at times {min0}..={max0}; the raw copies of those \
         two times are at {:?}; one byte changed hides the group:\n{hidden:#?}",
        bytes.len(),
        first.end,
        copies.iter().map(|c| c.0 - 7).collect::<Vec<_>>()
    );
}
