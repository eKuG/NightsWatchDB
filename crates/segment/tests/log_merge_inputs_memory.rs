//! The memory of a merge of log parts does not grow with the number of its
//! inputs: the same rows dealt to 2 inputs and to 30 merge within about the
//! same peak. One test, so nothing else in the process moves the counters.

mod log_support;

use log_support::*;
use nwdb_segment::{LogPartReader, MergeOptions, WriterOptions, merge_log_parts};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::path::Path;

#[global_allocator]
static ALLOC: Counting = Counting;

fn hex(rng: &mut StdRng, n: usize) -> String {
    let mut b = vec![0u8; n / 2];
    rng.fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Bytes the merge of `parts` holds at its peak above what was live before.
fn merge_peak(dir: &Path, parts: &[Vec<Rec>], first_id: u64, out: u64) -> isize {
    let readers: Vec<LogPartReader> = parts
        .iter()
        .enumerate()
        .map(|(i, rows)| {
            let o = WriterOptions {
                row_group_rows: 200,
                ..options()
            };
            write_part(dir, first_id + i as u64, rows, 100, o).1
        })
        .collect();
    let refs: Vec<&LogPartReader> = readers.iter().collect();
    let o = MergeOptions {
        writer: WriterOptions {
            row_group_rows: 500,
            ..options()
        },
        chunk_bytes: 1 << 20,
        ..MergeOptions::default()
    };
    let base = live();
    reset_peak();
    let (meta, _) = merge_log_parts(&refs, dir, out, WINDOW_START, WINDOW_NS, o).unwrap();
    let used = peak() - base;
    assert_eq!(meta.rows, parts.iter().map(Vec::len).sum::<usize>() as u64);
    used
}

#[test]
fn the_peak_of_a_merge_does_not_grow_with_the_number_of_inputs() {
    let mut rng = StdRng::seed_from_u64(3);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 6_000, 40);
    for m in &mut model {
        // About 1 KB of text no other row has, and no attributes.
        let mut text = Vec::new();
        text.extend_from_slice(b"\x0a\x88\x08");
        text.extend_from_slice(hex(&mut rng, 1032).as_bytes());
        m.body = Some(text);
        m.attrs.clear();
        m.origin %= 3;
    }
    let tmp = tempfile::tempdir().unwrap();
    let mut peaks = Vec::new();
    for (n, k) in [(0u64, 2usize), (1, 30), (2, 2)] {
        let parts: Vec<Vec<Rec>> = (0..k)
            .map(|p| model.iter().skip(p).step_by(k).cloned().collect())
            .collect();
        let dir = tmp.path().join(format!("run{n}"));
        let used = merge_peak(&dir, &parts, 1, 1000);
        eprintln!("{k} inputs: peak {} KiB above the start", used >> 10);
        peaks.push((k, used));
    }
    let two = peaks[0].1.max(peaks[2].1);
    let thirty = peaks[1].1;
    assert!(
        thirty <= two + two / 2 + (2 << 20),
        "30 inputs peak at {} KiB, 2 inputs at {} KiB",
        thirty >> 10,
        two >> 10
    );
}
