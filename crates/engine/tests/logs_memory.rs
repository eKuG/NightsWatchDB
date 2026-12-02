//! One `list_logs` call over large log bodies, in the buffer or in parts,
//! holds the page and the keys of its candidates, not the text of what is
//! stored.
//!
//! Sequence: `n` records with 256 KiB bodies; the heap peak of one call asking
//! for ten records is measured for `n` = 20 and `n` = 200, with the records in
//! the buffer and again with them flushed into parts. A second test asks for
//! a thousand records of 1 MiB bodies and gets the few the byte bound allows.
//!
//! Guaranteed: the peak is the same within 1 MiB however many records are
//! stored, and far below the text stored.

mod common;

use common::*;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const BODY: usize = 256 * 1024;

/// The bodies differ, so nothing is shared between the pieces of two records.
fn body(i: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|k| (i.wrapping_mul(7919) ^ k.wrapping_mul(2_654_435_761)) as u8)
        .collect()
}

fn list_peak(n: usize, flushed: bool) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    for i in 0..n {
        let rows = [TLog {
            body: body(i, BODY),
            ..TLog::new(i as i64)
        }];
        ingest_logs(&e, &rows, 0).unwrap();
    }
    if flushed {
        e.flush().unwrap();
        assert_eq!(e.stats().logs_buffered, 0);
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
    let small = list_peak(20, false);
    let large = list_peak(200, false);
    assert!(
        large < small + (1 << 20),
        "one call peaked {small} bytes above the start with 20 records buffered and {large} \
         with 200"
    );
    // 200 bodies are 50 MiB; the page is ten of them.
    assert!(large < 10 * BODY as isize * 2 + (1 << 20), "{large}");
}

#[test]
fn a_page_does_not_hold_the_text_of_the_parts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let small = list_peak(20, true);
    let large = list_peak(200, true);
    assert!(
        large < small + (1 << 20),
        "one call peaked {small} bytes above the start with 20 records in parts and {large} \
         with 200"
    );
    // The page is ten bodies, read and copied once more into the reply, and
    // the piece blocks they come from.
    assert!(large < 10 * BODY as isize * 4, "{large}");
}

/// A thousand records are asked for, and 1 MiB bodies fill the byte bound
/// after a few: only those are read, whatever the number of records.
#[test]
fn the_byte_bound_decides_before_any_value_is_read() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const BIG: usize = 1 << 20;
    let measure = |n: usize| {
        let dir = tempfile::tempdir().unwrap();
        let e = open(opts(dir.path()));
        for i in 0..n {
            let rows = [TLog {
                body: body(i, BIG),
                ..TLog::new(i as i64)
            }];
            ingest_logs(&e, &rows, 0).unwrap();
        }
        e.flush().unwrap();
        let q = nwdb_engine::LogQuery {
            limit: 1000,
            max_bytes: 4 << 20,
            ..all_logs()
        };
        let snap = e.snapshot();
        assert!(snap.list_logs(&q).is_ok());
        let before = live();
        reset_peak();
        let (page, stats) = snap.list_logs_with_stats(&q).unwrap();
        let grown = peak() - before;
        let rows = from_log_batches(&page.batches);
        // The bound is 4 MiB: four bodies, and the next one would pass it.
        assert_eq!(rows.len(), 3, "{stats:?}");
        assert!(page.next.is_some());
        assert!(stats.value_bytes_read <= 4 << 20, "{stats:?}");
        drop((page, snap));
        e.shutdown().unwrap();
        grown
    };
    let small = measure(10);
    let large = measure(60);
    assert!(
        large < small + (1 << 20),
        "{small} bytes above the start with 10 records and {large} with 60"
    );
    assert!(large < 16 << 20, "{large}");
}
