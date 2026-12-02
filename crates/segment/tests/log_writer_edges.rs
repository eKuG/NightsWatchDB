//! The log part writer at its edges: times at the ends of `i64`, windows whose
//! end overflows, bodies of 0 to 10 bytes and bodies that are not protobuf,
//! attributes that are not UTF-8, the all-zero trace id, a body of tens of
//! MiB, nulls where the schema has none, and refusals that must leave what was
//! on disk as it was.

mod log_support;

use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, UInt64Array};
use arrow_schema::{Field, Schema};
use log_support::*;
use nwdb_core::{Error, TraceId, col};
use nwdb_segment::textindex::Query;
use nwdb_segment::{LogPartReader, LogPartWriter, MergeOptions, SearchLimits, merge_log_parts};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;
use std::sync::Arc;

fn entries(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

/// `n` plain rows (short string bodies, a trace id on most) whose keys are
/// given by `key(i)`.
fn plain(n: usize, key: impl Fn(usize) -> (i64, u64, u32)) -> Vec<Rec> {
    let mut rng = StdRng::seed_from_u64(n as u64);
    let w = world(&mut rng);
    let mut out = rows(&mut rng, &w, n, 3);
    for (i, r) in out.iter_mut().enumerate() {
        (r.time_ns, r.arrival, r.seq) = key(i);
        r.time_unix_nano = r.time_ns;
        r.observed = r.time_ns;
    }
    out
}

fn write_in(
    parts: &Path,
    id: u64,
    start: i64,
    window: i64,
    rows: &[Rec],
) -> (nwdb_core::PartMeta, LogPartReader) {
    let mut w = LogPartWriter::create(parts, id, start, window, options()).unwrap();
    for chunk in rows.chunks(7) {
        w.write(&batch_of(chunk)).unwrap();
    }
    let meta = w.finish(0).unwrap();
    let r = LogPartReader::open(part_dir(parts, id), &meta).unwrap();
    (meta, r)
}

fn check(r: &LogPartReader, model: &[Rec], what: &str) {
    r.verify().unwrap();
    assert_eq!(read_all(r), model, "{what}");
    let all: Vec<u64> = r
        .groups_rev(i64::MIN, i64::MAX)
        .unwrap()
        .iter()
        .flat_map(|(g, _)| g.clone())
        .collect();
    assert_eq!(all.len(), model.len(), "{what}: groups_rev of everything");
    for (i, m) in model.iter().enumerate() {
        let groups = r.groups_rev(m.time_ns, m.time_ns).unwrap();
        assert!(
            groups
                .iter()
                .any(|(g, max)| g.contains(&(i as u64)) && *max >= m.time_ns),
            "{what}: row {i} at {} is in no group of its time: {groups:?}",
            m.time_ns
        );
    }
    let mut traces: Vec<TraceId> = model.iter().filter_map(|m| m.trace).collect();
    traces.sort_by_key(|t| t.0);
    traces.dedup();
    for t in traces {
        let want: Vec<u32> = (0..model.len() as u32)
            .filter(|&i| model[i as usize].trace == Some(t))
            .collect();
        assert_eq!(r.trace_rows(t, usize::MAX).unwrap(), want, "{what}: {t}");
        assert_eq!(
            r.trace_rows(t, 1).unwrap(),
            want[want.len() - 1..].to_vec(),
            "{what}: {t}"
        );
    }
}

#[test]
fn times_at_the_ends_of_i64_and_windows_whose_end_overflows_round_trip_and_merge() {
    let cases: [(i64, i64, [i64; 3]); 5] = [
        (i64::MIN, 10, [i64::MIN, i64::MIN + 3, i64::MIN + 9]),
        (i64::MAX - 9, 10, [i64::MAX - 9, i64::MAX - 1, i64::MAX]),
        (
            i64::MAX - 9,
            i64::MAX,
            [i64::MAX - 9, i64::MAX - 1, i64::MAX],
        ),
        (i64::MIN, i64::MAX, [i64::MIN, -5, -2]),
        (0, i64::MAX, [0, 7, i64::MAX - 1]),
    ];
    for (start, window, times) in cases {
        let what = format!("window {start} + {window}");
        let tmp = tempfile::tempdir().unwrap();
        // Two parts that interleave by arrival at each of the three times.
        let model = plain(12, |i| (times[i / 4], i as u64, 0));
        let a: Vec<Rec> = model.iter().step_by(2).cloned().collect();
        let b: Vec<Rec> = model.iter().skip(1).step_by(2).cloned().collect();
        let (meta, ra) = write_in(tmp.path(), 1, start, window, &a);
        assert_eq!((meta.min_start_ns, meta.max_end_ns), (times[0], times[2]));
        check(&ra, &a, &what);
        let (_, rb) = write_in(tmp.path(), 2, start, window, &b);
        let (m, _) = merge_log_parts(
            &[&ra, &rb],
            tmp.path(),
            3,
            start,
            window,
            MergeOptions {
                writer: options(),
                chunk_bytes: 1,
                ..MergeOptions::default()
            },
        )
        .unwrap_or_else(|e| panic!("{what}: merge: {e}"));
        let out = LogPartReader::open(part_dir(tmp.path(), 3), &m).unwrap();
        check(&out, &model, &format!("{what}, merged"));
        assert_eq!((m.window_start_ns, m.window_ns), (start, window));
    }
}

#[test]
fn a_window_of_no_width_is_refused_and_leaves_nothing() {
    for window in [0, -1, i64::MIN] {
        let tmp = tempfile::tempdir().unwrap();
        let err = LogPartWriter::create(tmp.path(), 1, 0, window, options())
            .err()
            .unwrap();
        assert!(matches!(err, Error::InvalidArgument(_)), "{window}: {err}");
        assert!(entries(tmp.path()).is_empty());
    }
}

fn string_body(text: &[u8]) -> Vec<u8> {
    let mut v = vec![0x0a];
    varint(&mut v, text.len());
    v.extend_from_slice(text);
    v
}

/// Bodies of every length from 0 to 10 bytes, raw and as string values;
/// bodies that are not protobuf; attributes that are not UTF-8.
fn odd_rows() -> Vec<Rec> {
    let words = [
        "a",
        "bc",
        "def",
        "ghij",
        "klmno",
        "pqrstu",
        "vwxyz12",
        "34567890",
        "x2345678y",
    ];
    let mut bodies: Vec<Option<Vec<u8>>> = vec![None, Some(Vec::new()), Some(string_body(b""))];
    for w in words {
        bodies.push(Some(string_body(w.as_bytes())));
        bodies.push(Some(w.as_bytes().to_vec()));
    }
    // Exactly 7, 8 and 9 bytes in all, as string values.
    for n in [7usize, 8, 9] {
        bodies.push(Some(string_body(&b"qwertyuio"[..n - 2])));
    }
    // Not protobuf: a length past the end, a truncated varint, a bad tag.
    bodies.push(Some(vec![0x0a, 0x7f, b'h', b'i']));
    bodies.push(Some(vec![0x0a, 0xff]));
    bodies.push(Some(vec![0xff, 0xff, 0xff, 0xff, 0x0f]));
    bodies.push(Some(string_body(&[
        0xc3, 0x28, b' ', b'w', b'o', b'r', b'd',
    ])));
    let attrs: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"\n\n\n".to_vec(),
        vec![0xff, 0xfe, b'\n', 0xc0, 0xaf, b'z', b'q', b'9'],
        b"plain words here\nand another line".to_vec(),
        vec![b'x'; 1],
    ];
    let n = bodies.len() * 2;
    let mut out = plain(n, |i| (WINDOW_START + i as i64, 1, i as u32));
    for (i, r) in out.iter_mut().enumerate() {
        r.body = bodies[i % bodies.len()].clone();
        r.attrs = attrs[i % attrs.len()].clone();
    }
    out
}

#[test]
fn bodies_of_a_few_bytes_and_bodies_that_are_not_protobuf_round_trip_and_are_found() {
    let model = odd_rows();
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 5, options());
    check(&r, &model, "odd rows");
    let mut queries: Vec<Query> = [
        "a",
        "bc",
        "def",
        "ghij",
        "klmno",
        "pqrstu",
        "vwxyz12",
        "34567890",
        "x2345678y",
        "qwert",
        "qwertyu",
        "qwertyuio",
        "hi",
        "word",
        "zq9",
        "plain",
        "line",
        "x",
    ]
    .iter()
    .map(|w| Query::Term((*w).to_string()))
    .collect();
    queries.push(Query::Prefix("qw".into()));
    queries.push(Query::Prefix("x2".into()));
    queries.push(Query::Phrase(vec!["plain".into(), "words".into()]));
    queries.push(Query::Not(Box::new(Query::Term("a".into()))));
    for q in &queries {
        let (got, _) = r.search_counted(q, &SearchLimits::default()).unwrap();
        assert_eq!(got, brute(q, &model), "{q:?}");
    }
    // The same after a merge of two halves.
    let (_, a) = write_part(tmp.path(), 2, &model[..model.len() / 2], 3, options());
    let (_, b) = write_part(tmp.path(), 3, &model[model.len() / 2..], 3, options());
    let (meta, _) = merge_log_parts(
        &[&b, &a],
        tmp.path(),
        4,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions::default(),
    )
    .unwrap();
    let m = LogPartReader::open(part_dir(tmp.path(), 4), &meta).unwrap();
    check(&m, &model, "odd rows, merged");
    for q in &queries {
        let (got, _) = m.search_counted(q, &SearchLimits::default()).unwrap();
        assert_eq!(got, brute(q, &model), "merged: {q:?}");
    }
}

#[test]
fn the_all_zero_trace_id_is_a_trace_like_any_other() {
    let mut model = plain(30, |i| (WINDOW_START + i as i64, 1, 0));
    for (i, r) in model.iter_mut().enumerate() {
        r.trace = match i % 3 {
            0 => Some(TraceId([0; 16])),
            1 => None,
            _ => Some(TraceId([0xff; 16])),
        };
    }
    let tmp = tempfile::tempdir().unwrap();
    let (meta, r) = write_part(tmp.path(), 1, &model, 4, options());
    assert_eq!(meta.traces, 2);
    check(&r, &model, "zero ids");
}

#[test]
fn a_body_of_tens_of_mib_round_trips_is_found_and_merges() {
    // A string body that is one piece, and a bytes body that stays inline.
    let mut text = Vec::with_capacity(24 << 20);
    let mut i = 0u64;
    while text.len() < 24 << 20 {
        text.extend_from_slice(format!("word{} ", i % 5000).as_bytes());
        i += 1;
    }
    text.extend_from_slice(b"needleinthehaystack");
    let mut model = plain(6, |i| (WINDOW_START + i as i64, 1, 0));
    model[1].body = Some(string_body(&text));
    let mut bytes_body = vec![0x3a];
    varint(&mut bytes_body, 20 << 20);
    bytes_body.extend(std::iter::repeat_n(0xabu8, 20 << 20));
    model[4].body = Some(bytes_body);
    let tmp = tempfile::tempdir().unwrap();
    let (_, a) = write_part(tmp.path(), 1, &model[..3], 3, options());
    check(&a, &model[..3], "big, first half");
    let q = Query::Term("needleinthehaystack".into());
    assert_eq!(
        a.search_counted(&q, &SearchLimits::default()).unwrap().0,
        vec![1]
    );
    let (_, b) = write_part(tmp.path(), 2, &model[3..], 3, options());
    let (meta, _) = merge_log_parts(
        &[&a, &b],
        tmp.path(),
        3,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions {
            chunk_bytes: 1 << 20,
            ..MergeOptions::default()
        },
    )
    .unwrap();
    let m = LogPartReader::open(part_dir(tmp.path(), 3), &meta).unwrap();
    check(&m, &model, "big, merged");
    assert_eq!(
        m.search_counted(&q, &SearchLimits::default()).unwrap().0,
        vec![1]
    );
}

/// The batch of `rows` with column `name` replaced by `with`, under a schema
/// that lets every column hold nulls (as a file read back may say).
fn with_column(rows: &[Rec], name: &str, with: ArrayRef) -> RecordBatch {
    let batch = batch_of(rows);
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let mut columns = batch.columns().to_vec();
    let at = batch.schema().index_of(name).unwrap();
    columns[at] = with;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[test]
fn nulls_where_the_log_schema_has_none_are_refused_and_the_writer_goes_on() {
    let model = plain(6, |i| (WINDOW_START + i as i64, 1, 0));
    let tmp = tempfile::tempdir().unwrap();
    let mut w = LogPartWriter::create(tmp.path(), 1, WINDOW_START, WINDOW_NS, options()).unwrap();
    let n = model.len();
    let bad = [
        with_column(
            &model,
            col::TIME_NS,
            Arc::new(Int64Array::from_iter(
                (0..n).map(|i| (i != 2).then_some(WINDOW_START + i as i64)),
            )),
        ),
        with_column(
            &model,
            col::ATTRS,
            Arc::new(LargeBinaryArray::from_iter(
                (0..n).map(|i| (i != 0).then_some(&b"x"[..])),
            )),
        ),
        with_column(
            &model,
            col::ARRIVAL,
            Arc::new(UInt64Array::from_iter(
                (0..n).map(|i| (i != 5).then_some(1)),
            )),
        ),
    ];
    for b in &bad {
        let err = w.write(b).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    }
    w.write(&batch_of(&model)).unwrap();
    let meta = w.finish(0).unwrap();
    let r = LogPartReader::open(part_dir(tmp.path(), 1), &meta).unwrap();
    check(&r, &model, "after refused nulls");
}

#[test]
fn a_refused_create_leaves_what_was_on_disk_as_it_was() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    // A temporary directory of the id, someone else's, with a file in it.
    let name = nwdb_core::part_dir_name(1);
    let tmp_dir = parts.join(format!("{name}.tmp"));
    std::fs::create_dir(&tmp_dir).unwrap();
    std::fs::write(tmp_dir.join("logs.parquet"), b"theirs").unwrap();
    let err = LogPartWriter::create(parts, 1, WINDOW_START, WINDOW_NS, options())
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert_eq!(
        std::fs::read(tmp_dir.join("logs.parquet")).unwrap(),
        b"theirs"
    );
    // The final directory of the id.
    let final_dir = parts.join(nwdb_core::part_dir_name(2));
    std::fs::create_dir(&final_dir).unwrap();
    std::fs::write(final_dir.join("x"), b"mine").unwrap();
    let err = LogPartWriter::create(parts, 2, WINDOW_START, WINDOW_NS, options())
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert_eq!(entries(&final_dir), ["x"]);
    // A parts directory that is a file.
    let file = parts.join("a-file");
    std::fs::write(&file, b"f").unwrap();
    assert!(LogPartWriter::create(&file, 3, WINDOW_START, WINDOW_NS, options()).is_err());
    assert_eq!(std::fs::read(&file).unwrap(), b"f");
    let mut want = vec![
        name.clone() + ".tmp",
        nwdb_core::part_dir_name(2),
        "a-file".into(),
    ];
    want.sort();
    assert_eq!(entries(parts), want);
    // A merge onto an id in use is refused the same way.
    let model = plain(5, |i| (WINDOW_START + i as i64, 1, 0));
    let (_, r) = write_part(parts, 4, &model, 5, options());
    for id in [1, 2, 4] {
        let err = merge_log_parts(
            &[&r],
            parts,
            id,
            WINDOW_START,
            WINDOW_NS,
            MergeOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{id}: {err}");
    }
    assert_eq!(
        std::fs::read(tmp_dir.join("logs.parquet")).unwrap(),
        b"theirs"
    );
    assert_eq!(entries(&final_dir), ["x"]);
    r.verify().unwrap();
}
