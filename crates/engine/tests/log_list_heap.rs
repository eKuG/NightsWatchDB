//! The heap one `list_logs` call grows by, measured with the counting
//! allocator.
//!
//! A page holds its values once: the buffers of its batches are reserved for
//! the rows the page keeps, so appending a row after a large one does not
//! double a buffer of several MiB.

mod common;
mod search_model;

use std::sync::Arc;

use common::*;
use nwdb_engine::{Engine, LogQuery};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use search_model::Lines;

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const MIB: isize = 1 << 20;
/// A page bound of 4 MiB.
const PAGE: u64 = 4 << 20;

/// One window holds every record the tests write.
fn engine(dir: &std::path::Path) -> Engine {
    let mut o = opts(dir);
    o.window_ns = 1 << 50;
    o.splitter = Some(Arc::new(Lines));
    open(o)
}

/// Bodies that differ and do not compress, so the stored text is as large as
/// the body.
fn body(i: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|k| (i.wrapping_mul(7919) ^ k.wrapping_mul(2_654_435_761)) as u8)
        .collect()
}

/// The heap growth, above the start, of the call, and the page it returned.
fn grown_by(e: &Engine, q: &LogQuery) -> (isize, Vec<(nwdb_engine::LogKey, TLog)>) {
    let snap = e.snapshot();
    // Warm up once, so lazily built state does not count.
    snap.list_logs(q).unwrap();
    let before = live();
    reset_peak();
    let page = snap.list_logs(q).unwrap();
    let grown = peak() - before;
    (grown, from_log_batches(&page.batches))
}

/// A page whose newest record is `big` bytes of body, followed by 20 small
/// ones.
fn big_then_small(flushed: bool, big: usize, max_bytes: u64) -> (isize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let small: Vec<TLog> = (0..20).map(TLog::new).collect();
    ingest_logs(&e, &small, 0).unwrap();
    let rows = [TLog {
        body: body(1, big),
        ..TLog::new(100)
    }];
    ingest_logs(&e, &rows, 0).unwrap();
    if flushed {
        e.flush().unwrap();
        assert_eq!(e.stats().logs_buffered, 0);
    }
    let q = LogQuery {
        limit: 100,
        max_bytes,
        ..all_logs()
    };
    let (grown, page) = grown_by(&e, &q);
    assert_eq!(page.len(), 21);
    e.shutdown().unwrap();
    (grown, page.iter().map(|r| r.1.body.len()).sum())
}

/// A record just under the page bound and 20 small ones: the page is its
/// values once, not the doubling of a buffer that held the large record.
#[test]
fn a_page_after_a_large_record_holds_its_values_once_from_the_buffer() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (grown, values) = big_then_small(false, PAGE as usize - 8192, PAGE);
    eprintln!("from the buffer: {grown} bytes for a page of {values}");
    assert!(values > PAGE as usize - 8192);
    // The page is the only new copy: the text it is read from is the buffer.
    assert!(
        grown < values as isize + MIB / 2,
        "{grown} bytes for a page of {values}"
    );
}

#[test]
fn a_page_after_a_large_record_holds_its_values_twice_at_most_from_a_part() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (grown, values) = big_then_small(true, PAGE as usize - 8192, PAGE);
    eprintln!("from a part: {grown} bytes for a page of {values}");
    // The record rebuilt from its stored text, and the page that copies it.
    assert!(
        grown < 2 * values as isize + MIB,
        "{grown} bytes for a page of {values}"
    );
}

/// One 32 MiB record from a part: the value rebuilt from the pieces and the
/// copy in the page.
#[test]
fn one_record_of_32_mib_from_a_part_costs_two_copies() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (grown, values) = big_then_small(true, 32 << 20, 64 << 20);
    eprintln!("32 MiB record from a part: {grown} bytes for {values}");
    assert!(
        grown < 2 * values as isize + 2 * MIB,
        "{grown} for {values}"
    );
}
