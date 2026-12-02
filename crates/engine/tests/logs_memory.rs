//! One `list_logs` call over a buffer of large log bodies holds the page and
//! the keys of its candidates, not the text of the buffer.
//!
//! Sequence: a buffer of `n` records with 256 KiB bodies; the heap peak of one
//! call asking for ten records is measured for `n` = 20 and `n` = 200.
//!
//! Guaranteed: the peak is the same within 1 MiB, and far below the text
//! buffered.

mod common;

use common::*;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const BODY: usize = 256 * 1024;

fn list_peak(n: usize) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for i in 0..n {
        let rows = [TLog {
            body: vec![b'a' + (i % 26) as u8; BODY],
            ..TLog::new(i as i64)
        }];
        ingest_logs(&e, &rows, 0).unwrap();
    }
    let q = nwdb_engine::LogQuery {
        limit: 10,
        max_bytes: 4 << 20,
        ..all_logs()
    };
    let snap = e.snapshot();
    // Warm up once, so lazily built state does not count.
    assert_eq!(snap.list_logs(&q).unwrap().batches.len(), 1);
    let before = live();
    reset_peak();
    let page = snap.list_logs(&q).unwrap();
    let grown = peak() - before;
    assert_eq!(from_log_batches(&page.batches).len(), 10);
    assert!(page.next.is_some());
    drop((page, snap));
    e.shutdown().unwrap();
    grown
}

#[test]
fn a_page_does_not_hold_the_text_of_the_buffer() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let small = list_peak(20);
    let large = list_peak(200);
    assert!(
        large < small + (1 << 20),
        "one call peaked {small} bytes above the start with 20 records buffered and {large} \
         with 200"
    );
    // 200 bodies are 50 MiB; the page is ten of them.
    assert!(large < 10 * BODY as isize * 2 + (1 << 20), "{large}");
}
