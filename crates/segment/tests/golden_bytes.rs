//! Pins the bytes of every file of a span part (flushed and merged), of an
//! annotation part (written and merged), of a metric part and of a profile
//! part for fixed inputs, so a change of the
//! code that shares work between kinds of part cannot change a file unseen.
//! Only `PartMeta::created_unix_ms` (the clock) is left out.

mod metric_support;
mod profile_support;
mod support;

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, PartMeta, PayloadSplitter, RawColumn, SpanBatchBuilder, SpanId, SpanRecord,
    TraceId, part_dir_name,
};
use nwdb_segment::{
    MergeOptions, PartReader, PartWriter, WriterOptions, merge_annotation_parts, merge_parts,
};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use support::ann;

const WINDOW_START: i64 = 1_700_000_000_000_000_000;
const WINDOW_NS: i64 = 900_000_000_000;

struct Lines;

impl PayloadSplitter for Lines {
    fn cuts(&self, _: RawColumn, value: &[u8], cuts: &mut Vec<Range<usize>>) {
        let mut at = 0;
        for line in value.split(|&b| b == b'\n') {
            if !line.is_empty() {
                cuts.push(at..at + line.len());
            }
            at += line.len() + 1;
        }
    }
}

/// A small deterministic generator, independent of any library.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
}

/// A value of several lines, some of them shared by many values.
fn text(rng: &mut Lcg, lines: u64) -> Vec<u8> {
    let mut out = Vec::new();
    for _ in 0..lines {
        let n = rng.next() % 12;
        out.extend_from_slice(
            format!("line {n} of the shared text that is long enough to be a piece\n").as_bytes(),
        );
        if rng.next().is_multiple_of(3) {
            out.extend_from_slice(format!("unique {} words here\n", rng.next()).as_bytes());
        }
    }
    out
}

/// The spans of traces `from..to`, `arrival` marking the input.
fn batch(from: u64, to: u64, arrival: u64) -> RecordBatch {
    let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
    for t in from..to {
        let mut rng = Lcg(t * 7 + 1);
        for s in 0..(1 + t % 5) {
            let attrs = text(&mut rng, 2 + t % 4);
            let events = (s % 2 == 0).then(|| text(&mut rng, 3));
            let links = (s % 3 == 0).then(|| text(&mut rng, 1));
            let name = format!("span-{}", rng.next() % 4);
            let service = format!("service-{}", t % 3);
            b.append(&SpanRecord {
                trace_id: TraceId(
                    (u128::from(t) + 1)
                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        .to_be_bytes(),
                ),
                span_id: SpanId((s + 1).to_be_bytes()),
                parent_span_id: (s > 0).then(|| SpanId(s.to_be_bytes())),
                name: if t % 7 == 0 && arrival > 0 {
                    "variant"
                } else {
                    &name
                },
                kind: (t % 6) as i32,
                start_ns: WINDOW_START + (t * 10_000 + s * 100) as i64,
                end_ns: WINDOW_START + (t * 10_000 + s * 100 + 50 + t) as i64,
                status_code: (s % 3) as i32,
                service_name: Some(&service),
                input_tokens: (s % 2 == 0).then_some((t * 13) as i64),
                output_tokens: (s % 2 == 1).then_some((t * 17) as i64),
                resource: Some(b"resource-bytes-that-repeat"),
                scope: (t % 2 == 0).then_some(&b"scope"[..]),
                attrs: &attrs,
                events: events.as_deref(),
                links: links.as_deref(),
                arrival,
                ..SpanRecord::default()
            });
        }
    }
    b.finish()
}

fn options() -> WriterOptions {
    WriterOptions {
        row_group_rows: 40,
        splitter: Some(Arc::new(Lines)),
        piece_block_bytes: 4_096,
        row_list_budget_bytes: 2_048,
        text_index_budget_bytes: 1 << 20,
        ..WriterOptions::default()
    }
}

fn write_spans(parts: &Path, id: u64, from: u64, to: u64, arrival: u64) -> PartMeta {
    let mut w = PartWriter::create(parts, id, WINDOW_START, WINDOW_NS, options()).unwrap();
    for start in (from..to).step_by(7) {
        w.write(&batch(start, (start + 7).min(to), arrival))
            .unwrap();
    }
    w.finish().unwrap()
}

/// One line per file of the part directory: name, length, CRC-32C; then the
/// meta without its clock.
fn fingerprint(parts: &Path, mut meta: PartMeta) -> Vec<String> {
    let dir = parts.join(part_dir_name(meta.part_id));
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let mut out: Vec<String> = names
        .iter()
        .map(|n| {
            let bytes = std::fs::read(dir.join(n)).unwrap();
            format!("{n} {} {:08x}", bytes.len(), crc32c::crc32c(&bytes))
        })
        .collect();
    meta.created_unix_ms = 0;
    out.push(format!("{meta:?}"));
    out
}

fn check(name: &str, got: Vec<String>, want: &[&str]) {
    assert_eq!(
        got.iter().map(String::as_str).collect::<Vec<_>>(),
        want,
        "{name}: actual values\n{}",
        got.iter()
            .map(|l| format!("    \"{l}\","))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn span_parts_are_byte_for_byte_as_pinned() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let a = write_spans(parts, 1, 0, 30, 0);
    let b = write_spans(parts, 2, 20, 50, 1);
    check(
        "flushed part 1",
        fingerprint(parts, a.clone()),
        &[
            "pieces.blk 1272 0d79847d",
            "pieces.idx 267 48674bc7",
            "spans.parquet 24451 dd12d7f7",
            "summary.parquet 3787 27378043",
            "text.idx 2910 54720305",
            "text.rows 835 b32939f8",
            "traces.idx 1420 48674bc7",
            r#"PartMeta { part_id: 1, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 90, traces: 30, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000290479, files: {"pieces.blk": 1272, "pieces.idx": 267, "spans.parquet": 24451, "summary.parquet": 3787, "text.idx": 2910, "text.rows": 835, "traces.idx": 1420}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 191, logical_bytes: 35267, unique_bytes: 5633, stored_bytes: 1272 }, kind: Spans }"#,
        ],
    );
    check(
        "flushed part 2",
        fingerprint(parts, b.clone()),
        &[
            "pieces.blk 1243 fb8e3098",
            "pieces.idx 260 48674bc7",
            "spans.parquet 24506 898f5d99",
            "summary.parquet 3827 fcf8cd73",
            "text.idx 2935 70b9a93d",
            "text.rows 826 b9b994a5",
            "traces.idx 1420 48674bc7",
            r#"PartMeta { part_id: 2, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 90, traces: 30, min_start_ns: 1700000000000200000, max_end_ns: 1700000000000490499, files: {"pieces.blk": 1243, "pieces.idx": 260, "spans.parquet": 24506, "summary.parquet": 3827, "text.idx": 2935, "text.rows": 826, "traces.idx": 1420}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 184, logical_bytes: 35069, unique_bytes: 5437, stored_bytes: 1243 }, kind: Spans }"#,
        ],
    );

    let ra = PartReader::open(parts.join(part_dir_name(1))).unwrap();
    let rb = PartReader::open(parts.join(part_dir_name(2))).unwrap();
    let merge_options = MergeOptions {
        writer: options(),
        chunk_bytes: 1 << 20,
        ..MergeOptions::default()
    };
    let (m, _) = merge_parts(
        &[&ra, &rb],
        parts,
        3,
        WINDOW_START,
        WINDOW_NS,
        merge_options,
    )
    .unwrap();
    check(
        "merged part",
        fingerprint(parts, m),
        &[
            "pieces.blk 1954 cfa6ffa2",
            "pieces.idx 399 48674bc7",
            "spans.parquet 32744 1cb085d8",
            "summary.parquet 4165 b438966f",
            "text.idx 4354 1cacadca",
            "text.rows 1389 4a0ef73f",
            "traces.idx 2300 48674bc7",
            r#"PartMeta { part_id: 3, level: 1, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 150, traces: 50, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000490499, files: {"pieces.blk": 1954, "pieces.idx": 399, "spans.parquet": 32744, "summary.parquet": 4165, "text.idx": 4354, "text.rows": 1389, "traces.idx": 2300}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 303, logical_bytes: 58807, unique_bytes: 8708, stored_bytes: 1954 }, kind: Spans }"#,
        ],
    );
}

#[test]
fn annotation_parts_are_byte_for_byte_as_pinned() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let mut rng = StdRng::seed_from_u64(11);
    let one = ann::sorted_records(&mut rng, 150, 400);
    let mut two = ann::sorted_records(&mut rng, 90, 700);
    // Shifted, so the two inputs overlap in part and the merge has work.
    for a in &mut two {
        a.trace_id = ann::trace(u128::from_be_bytes(a.trace_id.0) + 30);
    }
    let a = ann::write_part(parts, 1, &one);
    let b = ann::write_part(parts, 2, &two);
    check(
        "annotation part 1",
        fingerprint(parts, a.clone()),
        &[
            "annotations.nwa 55198 a244e086",
            r#"PartMeta { part_id: 1, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 150, traces: 50, min_start_ns: 1700000004114174954, max_end_ns: 1700000895196984377, files: {"annotations.nwa": 55198}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
        ],
    );
    check(
        "annotation part 2",
        fingerprint(parts, b.clone()),
        &[
            "annotations.nwa 55967 1d41ec62",
            r#"PartMeta { part_id: 2, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 90, traces: 30, min_start_ns: 1700000007454551803, max_end_ns: 1700000892315469475, files: {"annotations.nwa": 55967}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
        ],
    );
    let (ra, rb) = (ann::open(parts, &a), ann::open(parts, &b));
    let (m, _) = merge_annotation_parts(
        &[&ra, &rb],
        parts,
        3,
        ann::WINDOW_START,
        ann::WINDOW_NS,
        1,
        None,
    )
    .unwrap();
    check(
        "merged annotation part",
        fingerprint(parts, m),
        &[
            "annotations.nwa 73737 62ff1c00",
            r#"PartMeta { part_id: 3, level: 1, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 180, traces: 60, min_start_ns: 1700000004114174954, max_end_ns: 1700000895196984377, files: {"annotations.nwa": 73737}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
        ],
    );
}

#[test]
fn metric_parts_are_byte_for_byte_as_pinned() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let mut rng = StdRng::seed_from_u64(21);
    let model = metric_support::generate(&mut rng, 6, 8, 20);
    let meta = metric_support::write_part(
        parts,
        1,
        &model,
        7,
        WriterOptions {
            row_group_bytes: 3_000,
            ..WriterOptions::default()
        },
    );
    check(
        "metric part",
        fingerprint(parts, meta),
        &[
            "metrics.idx 452 847008f9",
            "points.parquet 27405 6b941821",
            "series.parquet 5804 1853f709",
            r#"PartMeta { part_id: 1, level: 0, window_start_ns: 1700000000000000000, window_ns: 7200000000000, rows: 248, traces: 27, min_start_ns: 1700000000000000000, max_end_ns: 1700007080000000000, files: {"metrics.idx": 452, "points.parquet": 27405, "series.parquet": 5804}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Metrics }"#,
        ],
    );
}

#[test]
fn profile_parts_are_byte_for_byte_as_pinned() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let pool = profile_support::pool(21, 30, 25, 6);
    let meta = profile_support::write_part(
        parts,
        1,
        &profile_support::rows(22, 600, &pool),
        100,
        WriterOptions {
            row_group_bytes: 8_000,
            ..WriterOptions::default()
        },
    );
    check(
        "profile part",
        fingerprint(parts, meta),
        &[
            "frames.parquet 5747 e5e75733",
            "profiles.idx 533 21936d01",
            "samples.parquet 73277 5e8077d7",
            "stacks.parquet 1261 c6fe9961",
            r#"PartMeta { part_id: 1, level: 0, window_start_ns: 1699999200000000000, window_ns: 7200000000000, rows: 600, traces: 25, min_start_ns: 1699999192272325170, max_end_ns: 1700003100000000000, files: {"frames.parquet": 5747, "profiles.idx": 533, "samples.parquet": 73277, "stacks.parquet": 1261}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Profiles }"#,
        ],
    );
}
