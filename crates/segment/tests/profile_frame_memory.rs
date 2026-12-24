//! Frames that are small in the file and large when read: one mapping with a
//! large attribute set, shared by many frames. A merge, `verify` and a read by
//! slices hold a few rows of them at a time.

mod profile_support;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use nwdb_segment::{
    MergeOptions, ProfilePartReader, ProfilePartWriter, WriterOptions, merge_profile_parts,
    profile_col as p, sorted_profile_rows,
};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use profile_support::*;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;
const FRAMES: u32 = 20_000;

fn used<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = live();
    reset_peak();
    let out = f();
    (out, peak().saturating_sub(before).max(0) as usize)
}

#[test]
fn large_frames_are_held_a_few_at_a_time() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = ProfilePartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    let attrs = vec![7; 60 << 10];
    // 200 samples, each of its own 100 frames, 20 samples a write.
    for call in 0..10u64 {
        let rows: Vec<Row> = (call * 20..call * 20 + 20)
            .map(|k| {
                let stack = (k * 100..k * 100 + 100)
                    .map(|a| F {
                        mapping: "/usr/lib/a.so".to_string(),
                        mapping_attrs: attrs.clone(),
                        address: 0x1000 + a * 16,
                        ..F::default()
                    })
                    .collect();
                Row::at(k as i64, stack)
            })
            .collect();
        let built = batches(&rows, rows.len());
        let cols = columns(&built);
        w.write(&cols, &sorted_profile_rows(&cols, WINDOW_NS))
            .unwrap();
    }
    let meta = w.finish(0).unwrap();
    let reader = open(tmp.path(), &meta);
    assert_eq!(reader.frame_count(), u64::from(FRAMES));

    let (merged, merge) = used(|| {
        merge_profile_parts(
            &[&reader],
            tmp.path(),
            2,
            WINDOW_START,
            WINDOW_NS,
            MergeOptions {
                chunk_bytes: MIB,
                verify_inputs: false,
                ..MergeOptions::default()
            },
        )
        .unwrap()
        .0
    });
    let merged: ProfilePartReader = open(tmp.path(), &merged);
    let ((), verify) = used(|| merged.verify().unwrap());

    let rows: Vec<u32> = (0..FRAMES).collect();
    let ids = |b: &arrow_array::RecordBatch| -> Vec<Vec<u8>> {
        let ids = b.column(0).as_fixed_size_binary();
        (0..ids.len()).map(|i| ids.value(i).to_vec()).collect()
    };
    let want: Vec<Vec<u8>> = reader
        .frames(&rows, Some(&[p::FRAME_ID]))
        .unwrap()
        .iter()
        .flat_map(ids)
        .collect();
    let (got, slices) = used(|| {
        let mut got = Vec::new();
        for batch in merged
            .frame_slices(&rows, Some(&[p::FRAME_ID, p::MAPPING_ATTRS]))
            .unwrap()
        {
            let batch = batch.unwrap();
            assert!(batch.num_rows() <= 64);
            got.extend(ids(&batch));
        }
        got
    });
    assert_eq!(got, want);
    // A selection, and stacks.
    let some: Vec<u32> = (0..FRAMES).step_by(97).collect();
    let n: usize = merged
        .frame_slices(&some, None)
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum();
    assert_eq!(n, some.len());
    let n: usize = merged
        .stack_slices(&[0, 5, 199], None)
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum();
    assert_eq!(n, 3);

    eprintln!("large frames peak: merge {merge} B, verify {verify} B, slices {slices} B");
    // A slice is 64 rows of 60 KiB, under 4 MiB, decoded and copied once. The
    // merge also holds the writer's waiting rows (4 MiB a table) and its row
    // group. All the frames at once would be 1,170 MiB, 8,192 of them 480 MiB.
    assert!(merge < 64 * MIB, "{merge}");
    assert!(verify < 32 * MIB, "{verify}");
    assert!(slices < 24 * MIB, "{slices}");
}
