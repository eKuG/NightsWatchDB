//! The part readers read through `PartFiles` and `ReadAt`, not through a
//! file: a part held in memory answers as the part on disk does, opening it
//! reads only what it keeps, reads announce their ranges first, a source that
//! cannot fetch is an I/O failure and not damage, and no reader holds a file.

mod log_support;
mod metric_support;
mod support;

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, Error, PartFiles, PartMeta, Result, SpanBatchBuilder, SpanId, SpanRecord, TraceId,
    is_unavailable, part_dir_name,
};
use nwdb_segment::{
    AnnotationReader, LogPartReader, MetricPartReader, PartReader, PartWriter, ScanOptions,
    WriterOptions,
};
use nwdb_testkit::parts::{Fail, Kind, MemParts, covered};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::path::{Path, PathBuf};

const SPAN_WINDOW_NS: i64 = 900_000_000_000;

/// A part of each kind, written by the normal writers.
enum Part {
    Spans(PathBuf),
    Logs(PathBuf, PartMeta),
    Metrics(PathBuf, PartMeta),
    Annotations(PathBuf, PartMeta),
}

enum Opened {
    Spans(PartReader),
    Logs(LogPartReader),
    Metrics(MetricPartReader),
    Annotations(AnnotationReader),
}

fn hash_batches(h: &mut DefaultHasher, batches: &[RecordBatch]) {
    for b in batches {
        format!("{b:?}").hash(h);
    }
}

impl Part {
    fn name(&self) -> &'static str {
        match self {
            Part::Spans(_) => "spans",
            Part::Logs(..) => "logs",
            Part::Metrics(..) => "metrics",
            Part::Annotations(..) => "annotations",
        }
    }

    fn dir(&self) -> &Path {
        match self {
            Part::Spans(d) | Part::Logs(d, _) | Part::Metrics(d, _) | Part::Annotations(d, _) => d,
        }
    }

    fn open(&self) -> Result<Opened> {
        Ok(match self {
            Part::Spans(d) => Opened::Spans(PartReader::open(d)?),
            Part::Logs(d, m) => Opened::Logs(LogPartReader::open(d, m)?),
            Part::Metrics(d, m) => Opened::Metrics(MetricPartReader::open(d, m)?),
            Part::Annotations(d, m) => Opened::Annotations(AnnotationReader::open(d, m)?),
        })
    }

    fn open_from(&self, files: &dyn PartFiles) -> Result<Opened> {
        Ok(match self {
            Part::Spans(_) => Opened::Spans(PartReader::open_from(files)?),
            Part::Logs(_, m) => Opened::Logs(LogPartReader::open_from(files, m)?),
            Part::Metrics(_, m) => Opened::Metrics(MetricPartReader::open_from(files, m)?),
            Part::Annotations(_, m) => Opened::Annotations(AnnotationReader::open_from(files, m)?),
        })
    }
}

impl Opened {
    /// A hash of everything the reader returns for every row.
    fn answer(&self) -> Result<u64> {
        let mut h = DefaultHasher::new();
        match self {
            Opened::Spans(r) => {
                for b in r.scan(ScanOptions::default())? {
                    hash_batches(&mut h, &[b?]);
                }
                hash_batches(&mut h, &r.read_summary_rows(0, r.trace_count())?);
                for e in r.trace_entries() {
                    hash_batches(&mut h, &r.read_trace(e.trace_id, None)?.unwrap());
                }
            }
            Opened::Logs(r) => hash_batches(&mut h, &r.read_rows(0, r.row_count(), None)?),
            Opened::Metrics(r) => {
                let m = r.meta();
                hash_batches(&mut h, &r.series_rows(0, m.traces, None)?);
                hash_batches(&mut h, &r.point_rows(0, m.rows, None)?);
            }
            Opened::Annotations(r) => {
                let mut c = r.cursor(None);
                while let Some(a) = c.next()? {
                    format!("{a:?}").hash(&mut h);
                }
            }
        }
        Ok(h.finish())
    }

    fn verify(&self) -> Result<()> {
        match self {
            Opened::Spans(r) => r.verify(),
            Opened::Logs(r) => r.verify(),
            Opened::Metrics(r) => r.verify(),
            Opened::Annotations(r) => r.verify(),
        }
    }
}

struct Row {
    trace_id: TraceId,
    attrs: Vec<u8>,
}

/// `traces` traces of `per_trace` spans, each with `attrs_len` random bytes
/// of attributes, stored inline.
fn write_spans(
    parts: &Path,
    id: u64,
    traces: usize,
    per_trace: usize,
    attrs_len: usize,
) -> PathBuf {
    let mut rng = StdRng::seed_from_u64(id);
    let mut w = PartWriter::create(
        parts,
        id,
        0,
        SPAN_WINDOW_NS,
        WriterOptions {
            row_group_rows: 500,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    for t in 0..traces {
        let mut tid = [0u8; 16];
        rng.fill_bytes(&mut tid);
        tid[..4].copy_from_slice(&(t as u32).to_be_bytes());
        let spans: Vec<Row> = (0..per_trace)
            .map(|_| {
                let mut attrs = vec![0u8; attrs_len];
                rng.fill_bytes(&mut attrs);
                Row {
                    trace_id: TraceId(tid),
                    attrs,
                }
            })
            .collect();
        let mut b = SpanBatchBuilder::new(BatchLimits {
            max_rows: 1 << 30,
            max_bytes: 1 << 40,
        });
        for (j, s) in spans.iter().enumerate() {
            b.append(&SpanRecord {
                trace_id: s.trace_id,
                span_id: SpanId((j as u64 + 1).to_be_bytes()),
                name: "chat",
                start_ns: 1_000 + (t * per_trace + j) as i64,
                end_ns: 2_000 + (t * per_trace + j) as i64,
                service_name: Some("agent"),
                attrs: &s.attrs,
                ..SpanRecord::default()
            });
        }
        w.write(&b.finish()).unwrap();
    }
    w.finish().unwrap();
    parts.join(part_dir_name(id))
}

fn all_parts(parts: &Path) -> Vec<Part> {
    let mut rng = StdRng::seed_from_u64(7);
    let span_dir = write_spans(parts, 1, 12, 40, 2_000);

    let w = log_support::world(&mut rng);
    let rows = log_support::rows(&mut rng, &w, 600, 30);
    let (log_meta, _) = log_support::write_part(parts, 2, &rows, 100, log_support::options());

    let model = metric_support::generate(&mut rng, 6, 10, 20);
    let metric_meta = metric_support::write_part(parts, 3, &model, 10, WriterOptions::default());

    let records: Vec<_> = (1..2_001u64)
        .map(|n| support::ann::score(u128::from(n), n))
        .collect();
    let ann_meta = support::ann::write_part(parts, 4, &records);

    vec![
        Part::Spans(span_dir),
        Part::Logs(log_support::part_dir(parts, 2), log_meta),
        Part::Metrics(metric_support::part_dir(parts, 3), metric_meta),
        Part::Annotations(support::ann::part_dir(parts, 4), ann_meta),
    ]
}

fn is_unavailable_io(e: &Error) -> bool {
    matches!(e, Error::Io(io) if is_unavailable(io))
}

fn err_of<T>(r: Result<T>) -> Error {
    match r {
        Ok(_) => panic!("expected an error"),
        Err(e) => e,
    }
}

#[test]
fn a_part_in_memory_answers_as_the_part_on_disk() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let on_disk = part.open().unwrap();
        let mem = MemParts::from_dir(part.dir());
        let in_memory = part.open_from(&mem).unwrap();
        assert_eq!(
            in_memory.answer().unwrap(),
            on_disk.answer().unwrap(),
            "{}",
            part.name()
        );
        in_memory.verify().unwrap();
        on_disk.verify().unwrap();
    }
}

#[test]
fn opening_a_part_asks_for_nothing_it_does_not_keep() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let mem = MemParts::from_dir(part.dir());
        let _open = part.open_from(&mem).unwrap();
        let calls = mem.calls();
        let exact: Vec<_> = calls.iter().filter(|c| c.kind == Kind::Exact).collect();
        assert!(exact.is_empty(), "{}: {exact:?}", part.name());
        assert!(
            calls.iter().any(|c| c.kind == Kind::Once),
            "{}: nothing was read",
            part.name()
        );
    }
}

#[test]
fn a_row_group_read_stays_inside_what_was_announced() {
    let tmp = tempfile::tempdir().unwrap();
    // Several pages per column chunk, so that a selection skips some.
    let dir = write_spans(tmp.path(), 1, 100, 20, 8_000);
    let mem = MemParts::from_dir(&dir);
    mem.set_remote(true);
    let r = PartReader::open_from(&mem).unwrap();
    let wanted = r.trace_entries()[57].trace_id;
    mem.clear();
    let got = r.read_trace(wanted, None).unwrap().unwrap();
    assert_eq!(got.iter().map(|b| b.num_rows()).sum::<usize>(), 20);

    let calls = mem.calls();
    let prefetched: Vec<Range<u64>> = calls
        .iter()
        .filter(|c| c.kind == Kind::Prefetch && c.file == "spans.parquet")
        .map(|c| c.offset..c.offset + c.len)
        .collect();
    let first_prefetch = calls
        .iter()
        .position(|c| c.kind == Kind::Prefetch)
        .expect("nothing was announced");
    let reads: Vec<_> = calls
        .iter()
        .enumerate()
        .filter(|(_, c)| c.kind == Kind::Exact && c.file == "spans.parquet")
        .collect();
    assert!(!reads.is_empty());
    for (at, c) in reads {
        assert!(at > first_prefetch, "read before anything was announced");
        assert!(
            covered(&prefetched, c.offset..c.offset + c.len),
            "read {c:?} is outside {prefetched:?}"
        );
    }
    // The announcement is of the pages the rows are in, not the whole file.
    let announced: u64 = prefetched.iter().map(|r| r.end - r.start).sum();
    let size = mem.bytes("spans.parquet").len() as u64;
    assert!(announced < size / 4, "{announced} of {size} bytes");
}

#[test]
fn a_source_that_cannot_fetch_is_an_io_failure_not_damage() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let name = part.name();
        let mem = MemParts::from_dir(part.dir());
        mem.set_remote(true);
        mem.fail(Fail::Everything);
        let e = err_of(part.open_from(&mem));
        assert!(is_unavailable_io(&e), "{name} at open: {e:?}");

        mem.fail(Fail::Nothing);
        let open = part.open_from(&mem).unwrap();
        mem.fail(Fail::Exact);
        let e = err_of(open.answer());
        assert!(is_unavailable_io(&e), "{name} during a read: {e:?}");
        mem.fail(Fail::Nothing);
        open.answer().unwrap();
    }

    // Announcing the ranges can fail too.
    let dir = write_spans(tmp.path(), 9, 4, 10, 100);
    let mem = MemParts::from_dir(&dir);
    mem.set_remote(true);
    let r = PartReader::open_from(&mem).unwrap();
    mem.fail(Fail::Prefetch);
    let e = err_of(r.read_trace(r.trace_entries()[0].trace_id, None));
    assert!(is_unavailable_io(&e), "{e:?}");
}

#[test]
fn a_source_that_gives_wrong_or_short_bytes_is_damage() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let name = part.name();
        let files: Vec<String> = std::fs::read_dir(part.dir())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        for file in files {
            // Short: the file ends early.
            let mem = MemParts::from_dir(part.dir());
            let bytes = mem.bytes(&file);
            if bytes.is_empty() {
                continue;
            }
            mem.replace(&file, bytes[..bytes.len() - 1].to_vec());
            let e = err_of(part.open_from(&mem));
            assert!(matches!(e, Error::Corrupt(_)), "{name}/{file} short: {e:?}");

            // Wrong: the same length, one byte changed in the middle.
            let mem = MemParts::from_dir(part.dir());
            let mut wrong = bytes.to_vec();
            wrong[bytes.len() / 2] ^= 0x40;
            mem.replace(&file, wrong);
            let outcome = part.open_from(&mem).and_then(|o| o.verify());
            let e = err_of(outcome);
            assert!(matches!(e, Error::Corrupt(_)), "{name}/{file} wrong: {e:?}");
        }
    }
}

#[test]
fn no_reader_holds_a_file() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = all_parts(tmp.path());
    let held: Vec<_> = parts
        .iter()
        .map(|p| (p.open().unwrap(), MemParts::from_dir(p.dir())))
        .collect();
    let expected: Vec<u64> = held.iter().map(|(o, _)| o.answer().unwrap()).collect();
    // Every directory entry is gone: a reader opened from the path keeps
    // working, and one opened from memory never needed the disk.
    let memory_readers: Vec<_> = parts
        .iter()
        .zip(&held)
        .map(|(p, (_, mem))| p.open_from(mem).unwrap())
        .collect();
    for p in &parts {
        std::fs::remove_dir_all(p.dir()).unwrap();
    }
    for (((disk, _), mem), want) in held.iter().zip(&memory_readers).zip(&expected) {
        assert_eq!(disk.answer().unwrap(), *want);
        disk.verify().unwrap();
        assert_eq!(mem.answer().unwrap(), *want);
        mem.verify().unwrap();
    }
}

#[test]
fn a_scattered_selection_stays_inside_what_was_announced() {
    let tmp = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(11);
    let w = log_support::world(&mut rng);
    // Bodies of 40 KB with no splitter: a column chunk of many pages, about
    // 25 rows each, so that every 40th row leaves some pages unread.
    let mut rows = log_support::rows(&mut rng, &w, 3_200, 30);
    for (i, r) in rows.iter_mut().enumerate() {
        let text = format!("row {i} ").repeat(6_000);
        let mut body = vec![0x0a];
        log_support::varint(&mut body, text.len());
        body.extend_from_slice(text.as_bytes());
        r.body = Some(body);
    }
    let options = WriterOptions {
        row_group_rows: 1_600,
        ..WriterOptions::default()
    };
    let (meta, _) = log_support::write_part(tmp.path(), 5, &rows, 100, options);
    let dir = log_support::part_dir(tmp.path(), 5);
    let mem = MemParts::from_dir(&dir);
    mem.set_remote(true);
    let r = LogPartReader::open_from(&mem, &meta).unwrap();

    let wanted: Vec<u32> = (0..3_200).step_by(40).collect();
    mem.clear();
    let got = r.read_selected(&wanted, Some(&["seq", "body"])).unwrap();
    assert_eq!(
        got.iter().map(|b| b.num_rows()).sum::<usize>(),
        wanted.len()
    );

    let calls = mem.calls();
    let file = calls
        .iter()
        .find(|c| c.kind == Kind::Exact)
        .expect("nothing was read")
        .file
        .clone();
    let mut prefetched: Vec<Range<u64>> = Vec::new();
    let mut announced_at = None;
    for (at, c) in calls.iter().enumerate() {
        if c.kind == Kind::Prefetch && c.file == file {
            announced_at.get_or_insert(at);
            prefetched.push(c.offset..c.offset + c.len);
        }
    }
    let announced_at = announced_at.expect("nothing was announced");
    for (at, c) in calls.iter().enumerate() {
        if c.kind == Kind::Exact && c.file == file {
            assert!(at > announced_at, "read before anything was announced");
            assert!(
                covered(&prefetched, c.offset..c.offset + c.len),
                "read {c:?} is outside the announced ranges"
            );
        }
    }
    // Pages that hold no selected row are not announced.
    let announced: u64 = prefetched.iter().map(|r| r.end - r.start).sum();
    let size = mem.bytes(&file).len() as u64;
    assert!(announced < size, "{announced} of {size} bytes");
}

/// A log part whose column chunks have many pages, and every 40th row of it.
fn scattered_log(parts: &Path) -> (PathBuf, PartMeta, Vec<u32>) {
    let mut rng = StdRng::seed_from_u64(11);
    let w = log_support::world(&mut rng);
    let mut rows = log_support::rows(&mut rng, &w, 3_200, 30);
    for (i, r) in rows.iter_mut().enumerate() {
        let text = format!("row {i} ").repeat(6_000);
        let mut body = vec![0x0a];
        log_support::varint(&mut body, text.len());
        body.extend_from_slice(text.as_bytes());
        r.body = Some(body);
    }
    let options = WriterOptions {
        row_group_rows: 1_600,
        ..WriterOptions::default()
    };
    let (meta, _) = log_support::write_part(parts, 5, &rows, 100, options);
    (
        log_support::part_dir(parts, 5),
        meta,
        (0..3_200).step_by(40).collect(),
    )
}

#[test]
fn a_local_read_announces_nothing_and_reads_the_same_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = write_spans(tmp.path(), 1, 100, 20, 8_000);
    let (log_dir, meta, wanted) = scattered_log(tmp.path());

    let mut answers = Vec::new();
    for remote in [false, true] {
        let mem = MemParts::from_dir(&dir);
        mem.set_remote(remote);
        let r = PartReader::open_from(&mem).unwrap();
        let id = r.trace_entries()[57].trace_id;
        mem.clear();
        let spans = r.read_trace(id, None).unwrap().unwrap();

        let log_mem = MemParts::from_dir(&log_dir);
        log_mem.set_remote(remote);
        let logs = LogPartReader::open_from(&log_mem, &meta).unwrap();
        log_mem.clear();
        let rows = logs.read_selected(&wanted, Some(&["seq", "body"])).unwrap();

        for m in [&mem, &log_mem] {
            let calls = m.calls();
            assert!(calls.iter().any(|c| c.kind == Kind::Exact), "no read");
            let announced = calls.iter().any(|c| c.kind == Kind::Prefetch);
            assert_eq!(announced, remote, "remote {remote}: {calls:?}");
        }
        let mut h = DefaultHasher::new();
        hash_batches(&mut h, &spans);
        hash_batches(&mut h, &rows);
        answers.push(h.finish());
    }
    assert_eq!(answers[0], answers[1]);
}

#[test]
fn opening_a_log_part_and_a_metric_part_opens_each_file_once() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        if !matches!(part.name(), "logs" | "metrics") {
            continue;
        }
        let mem = MemParts::from_dir(part.dir());
        let _open = part.open_from(&mem).unwrap();
        let mut opens: std::collections::BTreeMap<String, usize> = Default::default();
        for c in mem.calls().iter().filter(|c| c.kind == Kind::Open) {
            *opens.entry(c.file.clone()).or_default() += 1;
        }
        assert!(opens.len() >= 3, "{opens:?}");
        for (file, n) in opens {
            assert_eq!(n, 1, "{}: {file} was opened {n} times", part.name());
        }
    }
}
