//! The memory of a merge of profile parts follows the chunk and the number of
//! distinct stacks and frames, not the number of samples.
//!
//! The peak is counted by the allocator of the test binary, as bytes live at
//! once above those live when the merge starts.

mod profile_support;

use nwdb_segment::{MergeOptions, ProfilePartReader, WriterOptions, merge_profile_parts};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use profile_support::*;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;
const CHUNK: usize = MIB;

/// Peak of merging two parts of `samples` samples each over `stacks` stacks.
fn merge_peak(samples: usize, stacks: usize) -> usize {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(31, stacks / 4, stacks, 20);
    let options = WriterOptions {
        row_group_bytes: MIB,
        ..WriterOptions::default()
    };
    let readers: Vec<ProfilePartReader> = (1..3)
        .map(|id| {
            let meta = write_part(
                tmp.path(),
                id,
                &rows(id, samples, &pool),
                8192,
                options.clone(),
            );
            open(tmp.path(), &meta)
        })
        .collect();
    let refs: Vec<&ProfilePartReader> = readers.iter().collect();
    let before = live();
    reset_peak();
    let (meta, _) = merge_profile_parts(
        &refs,
        tmp.path(),
        100,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions {
            chunk_bytes: CHUNK,
            writer: options,
            verify_inputs: false,
            ..MergeOptions::default()
        },
    )
    .unwrap();
    let used = peak().saturating_sub(before).max(0) as usize;
    assert_eq!(meta.rows, 2 * samples as u64);
    open(tmp.path(), &meta).verify().unwrap();
    used
}

#[test]
fn the_peak_of_a_merge_does_not_grow_with_the_samples() {
    let few = merge_peak(100_000, 2_000);
    let many = merge_peak(400_000, 2_000);
    let wide = merge_peak(100_000, 40_000);
    eprintln!(
        "merge peak: 2x100k samples over 2,000 stacks {few} B, 2x400k {many} B, \
         2x100k over 40,000 stacks {wide} B"
    );
    // A range of each table of each input, and what the writer holds: the
    // rows waiting for Parquet (4 MiB a table), three row groups of 1 MiB of
    // counted bytes as Parquet encodes them, and dictionaries of at most 1 MiB
    // a column.
    let fixed = 8 * CHUNK + 16 * MIB;
    assert!(few < fixed, "{few}");
    assert!(many < fixed, "{many}");
    assert!(many < few + 8 * MIB, "{few} -> {many}");
    // 38,000 more stacks and 9,500 more frames: the join is some tens of bytes
    // each.
    assert!(wide < few + 16 * MIB, "{few} -> {wide}");
}
