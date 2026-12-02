//! The memory of a merge of log parts follows the chunk and the writer's
//! window, not the size of the inputs: with the number of inputs held fixed
//! and their size doubled, the resident peak does not grow.
//!
//! The peak is the kernel's high-water mark of a process's resident memory
//! (`VmHWM`). The inputs are written by the test process; the merge runs in a
//! child process (this test binary, filtered to this one test) so that the
//! memory used to make the inputs is not in the measure.

#![cfg(target_os = "linux")]

use nwdb_core::{
    BatchLimits, LogBatchBuilder, LogRecord, Origin, PayloadSplitter, RawColumn, part_dir_name,
};
use nwdb_segment::{LogPartReader, LogPartWriter, MergeOptions, WriterOptions, merge_log_parts};
use nwdb_testkit::mem::memory as resident;
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const MIB: usize = 1 << 20;
const CHILD: &str = "NWDB_LOG_MERGE_MEMORY_PARTS";
const NAME: &str = "log_merge_memory_follows_the_chunk_not_the_inputs";
const WINDOW_NS: i64 = 900_000_000_000;

const PARTS: u64 = 6;
/// Rows per part, for the smaller and the larger set of inputs.
const ROWS_PER_PART: [usize; 2] = [12, 24];
/// Cut into pieces of 4 KiB: 156 KiB of text of its own, 4 KiB that every row
/// of every part shares.
const ATTRS: usize = 160 * 1024;
/// Not cut: stays in the row, so that rows are large as stored.
const BODY: usize = 64 * 1024;

const CHUNK: usize = 2 * MIB;
const WINDOW: usize = 2 * MIB;

/// Cuts only `attrs`, into 4 KiB pieces.
struct AttrsOnly;

impl PayloadSplitter for AttrsOnly {
    fn cuts(&self, column: RawColumn, value: &[u8], cuts: &mut Vec<Range<usize>>) {
        if column != RawColumn::Attrs {
            return;
        }
        let mut at = 0;
        while at < value.len() {
            let end = (at + 4096).min(value.len());
            cuts.push(at..end);
            at = end;
        }
    }
}

fn writer_options() -> WriterOptions {
    WriterOptions {
        splitter: Some(Arc::new(AttrsOnly)),
        dedup_window_bytes: WINDOW,
        row_group_bytes: 2 * MIB,
        text_index_budget_bytes: 1 << 20,
        row_list_budget_bytes: 1 << 20,
        ..WriterOptions::default()
    }
}

/// Writes the inputs: every part holds rows all through the window, so the
/// merge interleaves them all the way.
fn write_inputs(dir: &Path, rows_per_part: usize) -> u64 {
    let mut rng = StdRng::seed_from_u64(1);
    let mut shared = vec![0u8; 4096];
    rng.fill_bytes(&mut shared);
    let mut total = 0;
    for p in 0..PARTS {
        let mut w = LogPartWriter::create(dir, p + 1, 0, WINDOW_NS, writer_options()).unwrap();
        let mut b = LogBatchBuilder::new(BatchLimits {
            max_rows: 64,
            max_bytes: 32 * MIB,
        });
        for r in 0..rows_per_part {
            let mut attrs = shared.clone();
            let mut own = vec![0u8; ATTRS - 4096];
            rng.fill_bytes(&mut own);
            attrs.extend_from_slice(&own);
            let mut body = vec![0u8; BODY];
            rng.fill_bytes(&mut body);
            b.append(
                &LogRecord {
                    time_ns: (r as u64 * PARTS + p + 1) as i64,
                    arrival: p * 1_000 + r as u64 + 1,
                    body: Some(&body),
                    attrs: &attrs,
                    ..LogRecord::default()
                },
                &Origin::default(),
            );
            if b.is_full() {
                w.write(&b.finish()).unwrap();
            }
        }
        if !b.is_empty() {
            w.write(&b.finish()).unwrap();
        }
        w.finish(0).unwrap();
        total += dir_size(&dir.join(part_dir_name(p + 1)));
    }
    total
}

fn dir_size(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum()
}

fn open(dir: &Path, id: u64) -> LogPartReader {
    let part = dir.join(part_dir_name(id));
    // The metadata of a part is what its writer returned; rebuild what the
    // reader checks from the files.
    let bytes = std::fs::read(part.join("logs.idx")).unwrap();
    let f = &bytes[bytes.len() - 156..];
    let u64_at = |at: usize| u64::from_le_bytes(f[at..at + 8].try_into().unwrap());
    let i64_at = |at: usize| u64_at(at) as i64;
    let files = [
        "logs.parquet",
        "logs.idx",
        "pieces.blk",
        "pieces.idx",
        "text.idx",
        "text.rows",
    ]
    .iter()
    .map(|n| {
        (
            n.to_string(),
            std::fs::metadata(part.join(n)).unwrap().len(),
        )
    })
    .collect();
    let meta = nwdb_core::PartMeta {
        part_id: id,
        level: 0,
        window_start_ns: i64_at(16),
        window_ns: i64_at(24),
        rows: u64_at(32),
        traces: u64_at(40),
        min_start_ns: i64_at(64),
        max_end_ns: i64_at(72),
        files,
        created_unix_ms: 0,
        format_version: nwdb_segment::LOG_FORMAT_VERSION,
        payload: Default::default(),
        kind: nwdb_core::PartKind::Logs,
    };
    LogPartReader::open(part, &meta).unwrap()
}

/// The child: opens the inputs, merges them, and reports the peak.
fn child(dir: PathBuf) {
    let readers: Vec<LogPartReader> = (1..=PARTS).map(|p| open(&dir, p)).collect();
    let refs: Vec<&LogPartReader> = readers.iter().collect();
    let (before, rss) = resident();
    let options = MergeOptions {
        writer: writer_options(),
        chunk_bytes: CHUNK,
        ..MergeOptions::default()
    };
    let (_, stats) = merge_log_parts(&refs, &dir, 99, 0, WINDOW_NS, options).unwrap();
    let (peak, _) = resident();
    eprintln!(
        "MERGE-MEMORY before={before} rss={rss} peak={peak} rows={}",
        stats.rows_out
    );
}

fn run_child(dir: &Path) -> usize {
    let out = Command::new(std::env::current_exe().unwrap())
        .args([NAME, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the merge failed:\n{stderr}");
    let line = stderr
        .lines()
        .find(|l| l.starts_with("MERGE-MEMORY"))
        .unwrap_or_else(|| panic!("no report:\n{stderr}"));
    eprintln!("{line}");
    let field = |name: &str| -> usize {
        line.split_whitespace()
            .find_map(|w| w.strip_prefix(name))
            .unwrap()
            .parse()
            .unwrap()
    };
    field("peak=") - field("before=")
}

#[test]
fn log_merge_memory_follows_the_chunk_not_the_inputs() {
    if let Some(dir) = std::env::var_os(CHILD) {
        child(PathBuf::from(dir));
        return;
    }
    let small = tempfile::tempdir().unwrap();
    let large = tempfile::tempdir().unwrap();
    write_inputs(small.path(), ROWS_PER_PART[0]);
    let input_bytes = write_inputs(large.path(), ROWS_PER_PART[1]);
    assert!(input_bytes as usize > 50 * MIB);
    // The same number of inputs, half the size and the full size.
    let grew_half = run_child(small.path());
    let grew = run_child(large.path());
    eprintln!(
        "{} MiB of inputs on disk, chunk {} MiB, window {} MiB; the merge raised the resident \
         peak by {} MiB for inputs of half the size and {} MiB for all of it",
        input_bytes as usize / MIB,
        CHUNK / MIB,
        WINDOW / MIB,
        grew_half / MIB,
        grew / MIB
    );
    // The chunk, the output batch, a row group, the dedup window, a piece
    // block and the buffers of the Parquet readers and writer: well under the
    // inputs.
    assert!(
        grew < 30 * MIB,
        "the merge of {} MiB of inputs raised the peak by {} MiB",
        input_bytes as usize / MIB,
        grew / MIB
    );
    // Twice the size, the same memory.
    assert!(
        grew <= grew_half + 6 * MIB,
        "{} MiB for inputs of half the size, {} MiB for all of it",
        grew_half / MIB,
        grew / MIB
    );
    let merged = open(large.path(), 99);
    assert_eq!(merged.row_count(), PARTS * ROWS_PER_PART[1] as u64);
    merged.verify().unwrap();
}
