//! An open log part holds nothing per row, and the lookup of a trace holds
//! what the caller asked for and one block, not the trace.
//!
//! One test, so that nothing else in the process disturbs the allocator's
//! counters.

mod log_support;

use log_support::*;
use nwdb_core::PartMeta;
use nwdb_segment::{LogPartReader, WriterOptions};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;

#[global_allocator]
static ALLOC: Counting = Counting;

/// `n` rows with a trace id from `traces` traces and one of four short
/// bodies, in one row group.
fn write(parts: &Path, id: u64, n: usize, traces: u64) -> PartMeta {
    let mut rng = StdRng::seed_from_u64(id);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, n, 0);
    for (i, m) in model.iter_mut().enumerate() {
        m.trace = Some(trace_of(i as u64 * 7919 % traces));
        m.body = Some(
            [
                &b"\x0a\x05hello"[..],
                b"\x0a\x05world",
                b"\x0a\x04oops",
                b"\x0a\x02ok",
            ][i % 4]
                .to_vec(),
        );
        m.attrs.clear();
        m.origin = 0;
    }
    write_part(
        parts,
        id,
        &model,
        5_000,
        WriterOptions {
            row_group_rows: 1 << 20,
            ..options()
        },
    )
    .0
}

fn blocks(parts: &Path, id: u64) -> isize {
    let bytes = std::fs::read(part_dir(parts, id).join("logs.idx")).unwrap();
    u64::from_le_bytes(bytes[bytes.len() - 168 + 56..][..8].try_into().unwrap()) as isize
}

#[test]
fn an_open_reader_holds_nothing_per_row_and_a_lookup_holds_what_it_returns() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = tmp.path();
    let metas = [
        write(parts, 1, 2_000, 150),
        write(parts, 2, 60_000, 150),
        write(parts, 3, 60_000, 1),
    ];
    let open = |id: u64| {
        let before = live();
        let r = LogPartReader::open(part_dir(parts, id), &metas[id as usize - 1]).unwrap();
        (live() - before, r)
    };
    let (small, r_small) = open(1);
    let (big, r_big) = open(2);
    let extra_blocks = blocks(parts, 2) - blocks(parts, 1);
    assert!(extra_blocks > 30, "{extra_blocks}");
    eprintln!(
        "open reader: {small} bytes for 2,000 rows, {big} for 60,000, {extra_blocks} more index blocks"
    );
    // 58,000 more rows. What grows is the 36 bytes of each more block of the
    // index and Parquet's offset index, which has an entry per page of 4,096
    // rows in each column (about 10 KiB here); a structure of even one byte
    // per row would add 58,000.
    assert!(
        big <= small + 36 * extra_blocks + 32 * 1024,
        "an open reader grew from {small} to {big} bytes with its rows"
    );
    drop((r_small, r_big));

    // The newest rows of a trace of 60,000 rows: one block of the index and
    // what is returned, not the trace.
    let (_, r) = open(3);
    let trace = trace_of(0);
    let run = |last: usize| {
        let base = live();
        reset_peak();
        let rows = r.trace_rows(trace, last).unwrap();
        let held = peak() - base;
        assert_eq!(rows.len(), last.min(60_000));
        held
    };
    let few = run(10);
    let all = run(60_000);
    eprintln!("trace_rows: peak {few} bytes for 10 rows, {all} for all 60,000");
    assert!(few < 2 << 20, "10 rows held {few} bytes");
    // Each row the lookup returns is 4 bytes in the list and 16 in the check
    // of its trace id: the difference is what the rows cost, and none of it
    // is paid for rows not asked for.
    assert!(all > few + 60_000 * 4, "{all} against {few}");

    // A window of 100 rows well inside the trace costs what a window of the
    // newest 100 does, not what the rows above it hold.
    let (_, r) = open(3);
    let ids = r.trace_rows(trace, usize::MAX).unwrap();
    let below = ids[ids.len() / 2];
    let base = live();
    reset_peak();
    let window = r.trace_rows_below(trace, Some(below), 100).unwrap();
    let held = peak() - base;
    assert_eq!(window.len(), 100);
    eprintln!("trace_rows_below: peak {held} bytes for a window of 100 from the middle");
    assert!(held < 2 << 20, "a window of 100 held {held} bytes");
}
