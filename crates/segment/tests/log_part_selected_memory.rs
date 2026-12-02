//! A read of selected rows holds the values of the rows selected and a page of
//! each column, not the values of the rows between them.
//!
//! One test, so that nothing else in the process disturbs the allocator's
//! counters.

mod log_support;

use log_support::*;
use nwdb_segment::WriterOptions;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};

#[global_allocator]
static ALLOC: Counting = Counting;

const ROWS: usize = 150;
const BIG: usize = 100_000;

#[test]
fn the_rows_between_two_selected_rows_are_not_rebuilt() {
    let mut rng = StdRng::seed_from_u64(9);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, ROWS, 0);
    for (i, m) in model.iter_mut().enumerate() {
        m.attrs.clear();
        m.origin = 0;
        m.body = Some(if i == 0 || i == ROWS - 1 {
            b"\x0a\x02ok".to_vec()
        } else {
            // Text that does not compress or repeat: BIG bytes of values.
            let mut text = vec![0u8; BIG];
            rng.fill_bytes(&mut text);
            text.iter_mut().for_each(|b| *b = b'a' + *b % 26);
            let mut body = vec![0x0a];
            varint(&mut body, BIG);
            body.extend(text);
            body
        });
    }
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(
        tmp.path(),
        1,
        &model,
        10,
        WriterOptions {
            row_group_rows: 1 << 20,
            ..options()
        },
    );
    assert_eq!(r.row_group_count(), 1);

    let held = |rows: &[u32]| {
        let base = live();
        reset_peak();
        let got = r.read_selected(rows, None).unwrap();
        let n: usize = got.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, rows.len());
        drop(got);
        peak() - base
    };
    let two = held(&[0, ROWS as u32 - 1]);
    let all: Vec<u32> = (0..ROWS as u32).collect();
    let every = held(&all);
    eprintln!("selected read: peak {two} bytes for 2 rows, {every} for all {ROWS}");
    assert!(
        every > (ROWS - 2) as isize * BIG as isize,
        "the control read held {every} bytes"
    );
    assert!(two < 4 << 20, "two small rows held {two} bytes");

    // The sizes are worked out the same way, without any value.
    let base = live();
    reset_peak();
    let sizes = r.value_bytes(&[0, ROWS as u32 - 1]).unwrap();
    assert!(
        peak() - base < 4 << 20,
        "sizing held {} bytes",
        peak() - base
    );
    assert_eq!(sizes.len(), 2);
}
