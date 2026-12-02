//! The bytes of span and annotation parts for shapes `golden_bytes.rs` does
//! not pin, compared with the bytes the code before logs existed wrote for the
//! same inputs: a text index and row lists that spill many runs, row groups
//! cut by bytes inside traces, pieces of exactly the piece block size and one
//! byte either side, a part that holds its most pieces, a part of one span,
//! a merge of those in one-byte chunks, and annotation parts of one record
//! and of many blocks.
//!
//! The expected lines were printed by this file run against the code before
//! the log part was added (`main`), so a difference is a change of the files
//! the shared code writes.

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

/// A line of exactly `n` bytes (without its newline).
fn line_of(n: usize, tag: u64) -> Vec<u8> {
    let mut v = format!("exact {tag} ").into_bytes();
    while v.len() < n {
        v.push(b'a' + (v.len() % 26) as u8);
    }
    v.truncate(n);
    v
}

/// The spans of traces `from..to`; `spans` spans per trace (or 1 + t % 5).
fn batch(from: u64, to: u64, arrival: u64, spans: Option<u64>, exact: bool) -> RecordBatch {
    let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
    for t in from..to {
        let mut rng = Lcg(t * 7 + 1);
        for s in 0..spans.unwrap_or(1 + t % 5) {
            let mut attrs = text(&mut rng, 2 + t % 4);
            if exact {
                for n in [4095, 4096, 4097] {
                    attrs.extend(line_of(n, t * 10 + s));
                    attrs.push(b'\n');
                }
            }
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
                name: &name,
                kind: (t % 6) as i32,
                start_ns: WINDOW_START + (t * 10_000 + s * 100) as i64,
                end_ns: WINDOW_START + (t * 10_000 + s * 100 + 50 + t) as i64,
                status_code: (s % 3) as i32,
                service_name: Some(&service),
                input_tokens: (s % 2 == 0).then_some((t * 13) as i64),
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

fn base() -> WriterOptions {
    WriterOptions {
        splitter: Some(Arc::new(Lines)),
        ..WriterOptions::default()
    }
}

fn write(
    parts: &Path,
    id: u64,
    o: WriterOptions,
    traces: Range<u64>,
    spans: Option<u64>,
    exact: bool,
) -> Result<PartMeta, String> {
    let mut w =
        PartWriter::create(parts, id, WINDOW_START, WINDOW_NS, o).map_err(|e| e.to_string())?;
    let mut start = traces.start;
    while start < traces.end {
        let end = (start + 9).min(traces.end);
        w.write(&batch(start, end, id, spans, exact))
            .map_err(|e| e.to_string())?;
        start = end;
    }
    w.finish().map_err(|e| e.to_string())
}

fn fingerprint(parts: &Path, meta: Result<PartMeta, String>) -> Vec<String> {
    let mut meta = match meta {
        Ok(m) => m,
        Err(e) => return vec![format!("error: {e}")],
    };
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

fn all_shapes() -> Vec<String> {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let mut lines = Vec::new();
    let mut put = |name: &str, fp: Vec<String>| {
        for l in fp {
            lines.push(format!("{name}: {l}"));
        }
    };
    let tiny = WriterOptions {
        row_group_rows: 1_000,
        row_group_bytes: 6_000,
        piece_block_bytes: 4_096,
        dedup_window_bytes: 2_048,
        text_index_budget_bytes: 4_096,
        row_list_budget_bytes: 64,
        ..base()
    };
    put(
        "tiny budgets",
        fingerprint(parts, write(parts, 1, tiny.clone(), 0..80, None, false)),
    );
    let exact = WriterOptions {
        row_group_rows: 7,
        piece_block_bytes: 4_096,
        ..base()
    };
    put(
        "exact pieces",
        fingerprint(parts, write(parts, 2, exact, 0..12, Some(3), true)),
    );
    let few = WriterOptions {
        max_pieces: 40,
        min_piece_bytes: 30,
        ..base()
    };
    put(
        "few pieces",
        fingerprint(parts, write(parts, 3, few, 0..40, None, false)),
    );
    put(
        "one span",
        fingerprint(parts, write(parts, 4, base(), 5..6, Some(1), false)),
    );
    put(
        "no span",
        fingerprint(parts, write(parts, 5, base(), 0..0, None, false)),
    );

    let readers: Vec<PartReader> = [1u64, 2, 3, 4]
        .iter()
        .map(|&id| PartReader::open(parts.join(part_dir_name(id))).unwrap())
        .collect();
    let refs: Vec<&PartReader> = readers.iter().collect();
    let merged = merge_parts(
        &refs,
        parts,
        6,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions {
            writer: tiny,
            chunk_bytes: 1,
            verify_inputs: false,
            ..MergeOptions::default()
        },
    )
    .map(|(m, _)| m)
    .map_err(|e| e.to_string());
    put("merge in 1-byte chunks", fingerprint(parts, merged));

    let mut rng = StdRng::seed_from_u64(5);
    let one = ann::sorted_records(&mut rng, 1, 0);
    let many = ann::sorted_records(&mut rng, 700, 60);
    let a = ann::write_part(parts, 10, &one);
    let b = ann::write_part(parts, 11, &many);
    put(
        "annotation of one record",
        fingerprint(parts, Ok(a.clone())),
    );
    put(
        "annotation of many blocks",
        fingerprint(parts, Ok(b.clone())),
    );
    let ra = ann::open(parts, &a);
    let rb = ann::open(parts, &b);
    let m = merge_annotation_parts(&[&rb, &ra], parts, 12, WINDOW_START, WINDOW_NS, 1, None)
        .map(|(m, _)| m)
        .map_err(|e| e.to_string());
    put("annotation merge", fingerprint(parts, m));
    lines
}

#[test]
fn span_and_annotation_parts_of_more_shapes_are_the_bytes_main_wrote() {
    let got = all_shapes();
    for l in &got {
        println!("FP {l}");
    }
    // Printed by this file run against `main`, the code before logs.
    let want: &[&str] = &[
        r#"tiny budgets: pieces.blk 3450 25526b26"#,
        r#"tiny budgets: pieces.idx 631 48674bc7"#,
        r#"tiny budgets: spans.parquet 35991 493ad241"#,
        r#"tiny budgets: summary.parquet 4499 a7b1a310"#,
        r#"tiny budgets: text.idx 7429 c5ce7ce4"#,
        r#"tiny budgets: text.rows 2749 18f33811"#,
        r#"tiny budgets: traces.idx 3620 48674bc7"#,
        r#"tiny budgets: PartMeta { part_id: 1, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 240, traces: 80, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000790529, files: {"pieces.blk": 3450, "pieces.idx": 631, "spans.parquet": 35991, "summary.parquet": 4499, "text.idx": 7429, "text.rows": 2749, "traces.idx": 3620}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 515, logical_bytes: 94681, unique_bytes: 15665, stored_bytes: 3450 }, kind: Spans }"#,
        r#"exact pieces: pieces.blk 7790 59a38884"#,
        r#"exact pieces: pieces.idx 3090 48674bc7"#,
        r#"exact pieces: spans.parquet 38467 774047a6"#,
        r#"exact pieces: summary.parquet 3416 b623912f"#,
        r#"exact pieces: text.idx 2226 edb8989d"#,
        r#"exact pieces: text.rows 707 02dd8114"#,
        r#"exact pieces: traces.idx 628 48674bc7"#,
        r#"exact pieces: PartMeta { part_id: 2, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 36, traces: 12, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000110261, files: {"pieces.blk": 7790, "pieces.idx": 3090, "spans.parquet": 38467, "summary.parquet": 3416, "text.idx": 2226, "text.rows": 707, "traces.idx": 628}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 186, logical_bytes: 456605, unique_bytes: 444894, stored_bytes: 7790 }, kind: Spans }"#,
        r#"few pieces: pieces.blk 110 9bc87f92"#,
        r#"few pieces: pieces.idx 68 48674bc7"#,
        r#"few pieces: spans.parquet 15385 875cdad5"#,
        r#"few pieces: summary.parquet 3890 10fdedda"#,
        r#"few pieces: text.idx 415 2bb15a6d"#,
        r#"few pieces: text.rows 355 e46d85cb"#,
        r#"few pieces: traces.idx 1860 48674bc7"#,
        r#"few pieces: PartMeta { part_id: 3, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 120, traces: 40, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000390489, files: {"pieces.blk": 110, "pieces.idx": 68, "spans.parquet": 15385, "summary.parquet": 3890, "text.idx": 415, "text.rows": 355, "traces.idx": 1860}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 12, logical_bytes: 40932, unique_bytes: 710, stored_bytes: 110 }, kind: Spans }"#,
        r#"one span: pieces.blk 125 6685dee1"#,
        r#"one span: pieces.idx 65 48674bc7"#,
        r#"one span: spans.parquet 9288 badc06e2"#,
        r#"one span: summary.parquet 3187 f2a417e1"#,
        r#"one span: text.idx 405 02decc60"#,
        r#"one span: text.rows 87 e46d85cb"#,
        r#"one span: traces.idx 144 48674bc7"#,
        r#"one span: PartMeta { part_id: 4, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 1, traces: 1, min_start_ns: 1700000000000050000, max_end_ns: 1700000000000050055, files: {"pieces.blk": 125, "pieces.idx": 65, "spans.parquet": 9288, "summary.parquet": 3187, "text.idx": 405, "text.rows": 87, "traces.idx": 144}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 9, logical_bytes: 470, unique_bytes: 470, stored_bytes: 125 }, kind: Spans }"#,
        r#"no span: error: invalid argument: a part must contain at least one row"#,
        r#"merge in 1-byte chunks: pieces.blk 5565 1c108325"#,
        r#"merge in 1-byte chunks: pieces.idx 1407 48674bc7"#,
        r#"merge in 1-byte chunks: spans.parquet 36320 d12f9171"#,
        r#"merge in 1-byte chunks: summary.parquet 4505 6d494094"#,
        r#"merge in 1-byte chunks: text.idx 8217 fdb00200"#,
        r#"merge in 1-byte chunks: text.rows 2972 3154b09a"#,
        r#"merge in 1-byte chunks: traces.idx 3620 48674bc7"#,
        r#"merge in 1-byte chunks: PartMeta { part_id: 6, level: 1, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 249, traces: 80, min_start_ns: 1700000000000000000, max_end_ns: 1700000000000790529, files: {"pieces.blk": 5565, "pieces.idx": 1407, "spans.parquet": 36320, "summary.parquet": 4505, "text.idx": 8217, "text.rows": 2972, "traces.idx": 3620}, created_unix_ms: 0, format_version: 7, payload: PayloadTotals { pieces: 564, logical_bytes: 208493, unique_bytes: 127112, stored_bytes: 5565 }, kind: Spans }"#,
        r#"annotation of one record: annotations.nwa 166 4f7850a4"#,
        r#"annotation of one record: PartMeta { part_id: 10, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 1, traces: 1, min_start_ns: 1700000307913841740, max_end_ns: 1700000307913841740, files: {"annotations.nwa": 166}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
        r#"annotation of many blocks: annotations.nwa 52919 e3a52669"#,
        r#"annotation of many blocks: PartMeta { part_id: 11, level: 0, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 700, traces: 234, min_start_ns: 1700000002092162711, max_end_ns: 1700000899476778341, files: {"annotations.nwa": 52919}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
        r#"annotation merge: annotations.nwa 52919 e3a52669"#,
        r#"annotation merge: PartMeta { part_id: 12, level: 1, window_start_ns: 1700000000000000000, window_ns: 900000000000, rows: 700, traces: 234, min_start_ns: 1700000002092162711, max_end_ns: 1700000899476778341, files: {"annotations.nwa": 52919}, created_unix_ms: 0, format_version: 1, payload: PayloadTotals { pieces: 0, logical_bytes: 0, unique_bytes: 0, stored_bytes: 0 }, kind: Annotations }"#,
    ];
    assert_eq!(got, want);
}
