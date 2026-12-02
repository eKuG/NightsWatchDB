//! The heap one `list_logs` call grows by, measured with the counting
//! allocator.
//!
//! A page holds its values once: the buffers of its batches are reserved for
//! the rows the page keeps, so appending a row after a large one does not
//! double a buffer of several MiB. A listing for a trace or a text holds
//! nothing for the matching rows beyond one window of a trace's rows, or the
//! row numbers a search returns (4 bytes a row).

mod common;
mod search_model;
mod support;

use std::sync::Arc;

use common::*;
use nwdb_engine::{Engine, LogQuery};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use search_model::Lines;
use support::disk_state;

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

/// A trace of `n` records in one part. With `oldest_only` the record of the
/// lowest time has the severity the query asks for and no other has; without
/// it none has.
fn trace_heap(n: usize, oldest_only: bool) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for chunk in (0..n).collect::<Vec<_>>().chunks(20_000) {
        let rows: Vec<TLog> = chunk
            .iter()
            .map(|&i| TLog {
                trace: Some(7),
                severity: if oldest_only && i == 0 { 24 } else { 9 },
                ..TLog::new(i as i64)
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().log_parts, 1);
    let q = LogQuery {
        trace_id: Some(tid(7)),
        severity_min: Some(24),
        limit: 50,
        ..all_logs()
    };
    let (grown, page) = grown_by(&e, &q);
    if oldest_only {
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].1.time, 0);
        // What it costs to read that one row, with no trace to walk.
        let alone = LogQuery {
            before: Some(nwdb_engine::LogKey {
                time_ns: 1,
                arrival: 0,
                seq: 0,
            }),
            limit: 50,
            ..all_logs()
        };
        let (read_only, page) = grown_by(&e, &alone);
        assert_eq!(page.len(), 1);
        e.shutdown().unwrap();
        return grown - read_only;
    }
    assert!(page.is_empty());
    e.shutdown().unwrap();
    grown
}

/// The heap of a listing for a trace does not depend on how many records the
/// trace has: with a filter that rejects all of them it is a fixed figure
/// (one window), and when only the oldest record passes, the walk costs
/// nothing beyond reading that record (`trace_heap` returns the difference).
#[test]
fn the_heap_of_a_trace_listing_does_not_grow_with_the_records_of_the_trace() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let small = trace_heap(50_000, false);
    let large = trace_heap(400_000, false);
    eprintln!("trace, all rejected: 50k {small}, 400k {large}");
    // One window of 16,384 rows: the row numbers, the trace id column that
    // checks them and a chunk of key columns (measured 0.6 MB).
    assert!(large < MIB, "{large} bytes with 400k records");
    assert!(
        large < small + 128 * 1024,
        "{small} bytes with 50k records and {large} with 400k"
    );
    for n in [50_000, 400_000] {
        let extra = trace_heap(n, true);
        eprintln!("trace, oldest passes: {n} records, {extra} above reading the row");
        assert!(extra < 128 * 1024, "{extra} bytes with {n} records");
    }
}

/// A search that matches `n` records and a filter that rejects them all:
/// the heap is the row numbers of the matches, 4 bytes each.
fn text_heap(n: usize) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for chunk in (0..n).collect::<Vec<_>>().chunks(20_000) {
        let rows: Vec<TLog> = chunk
            .iter()
            .map(|&i| TLog {
                body: format!("needle {i}").into_bytes(),
                ..TLog::new(i as i64)
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().log_parts, 1);
    let q = LogQuery {
        text: Some(nwdb_textindex::parse("needle").unwrap()),
        severity_min: Some(24),
        limit: 50,
        ..all_logs()
    };
    let (grown, page) = grown_by(&e, &q);
    assert!(page.is_empty());
    e.shutdown().unwrap();
    grown
}

fn log_metas(dir: &std::path::Path) -> Vec<nwdb_core::PartMeta> {
    disk_state(dir)
        .0
        .parts
        .iter()
        .filter(|p| p.kind == nwdb_core::PartKind::Logs)
        .cloned()
        .collect()
}

fn part_dir(dir: &std::path::Path, id: u64) -> std::path::PathBuf {
    dir.join("parts").join(nwdb_core::part_dir_name(id))
}

/// The heap the search of a part itself peaks at, for the same query as
/// `text_heap`, which the engine call must not add to.
fn search_only_heap(n: usize) -> isize {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for chunk in (0..n).collect::<Vec<_>>().chunks(20_000) {
        let rows: Vec<TLog> = chunk
            .iter()
            .map(|&i| TLog {
                body: format!("needle {i}").into_bytes(),
                ..TLog::new(i as i64)
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
    }
    e.flush().unwrap();
    e.shutdown().unwrap();
    let meta = log_metas(dir.path()).remove(0);
    let reader =
        nwdb_segment::LogPartReader::open(part_dir(dir.path(), meta.part_id), &meta).unwrap();
    let text = nwdb_textindex::parse("needle").unwrap();
    let limits = nwdb_segment::SearchLimits::default();
    reader.search_counted(&text, &limits).unwrap();
    let before = live();
    reset_peak();
    let (rows, _) = reader.search_counted(&text, &limits).unwrap();
    let grown = peak() - before;
    assert_eq!(rows.len(), n);
    grown
}

#[test]
fn a_search_adds_nothing_to_the_matches_the_search_layer_holds() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut extra = Vec::new();
    for n in [50_000, 400_000] {
        let listing = text_heap(n);
        let search = search_only_heap(n);
        eprintln!(
            "text, {n} matches: listing {listing} ({:.1} bytes a row), search alone {search} \
             ({:.1} a row)",
            listing as f64 / n as f64,
            search as f64 / n as f64
        );
        extra.push(listing - search);
    }
    // What the engine holds besides the search's own result is one chunk of
    // key columns, whatever the number of matches.
    assert!(extra[1] < 512 * 1024, "{extra:?}");
    assert!(extra[1] < extra[0] + 128 * 1024, "{extra:?}");
}
