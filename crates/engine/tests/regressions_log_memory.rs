//! Checks of the buffer accounting of log rows against the heap they
//! hold, with the counting allocator.
//!
//! Promise (README, Logs): the memory of buffered log rows is counted with the
//! span and annotation buffers, in admission against `max_buffered_bytes` and
//! in `buffered_bytes`, so the limit bounds what the buffer holds. For
//! annotations the README pins that the counted bytes are never below the heap
//! held, "so the limit means the same for both kinds of request". Here: many
//! small log records, each its own request as a door sends them, and the heap
//! the buffer gives back when a flush empties it.

mod common;

use common::*;
use nwdb_testkit::alloc::{Counting, live};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counters are global: one test at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Ingests `n` requests with `put`, then flushes; returns the bytes counted
/// as buffered before the flush and the heap the flush gave back. What the
/// flush gives back is the buffer less what the new parts' readers keep, so
/// it is a lower bound of what the buffer held.
fn counted_and_freed(n: usize, put: impl Fn(&nwdb_engine::Engine, usize)) -> (usize, isize) {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // Lazily built state is built before measuring.
    put(&e, 0);
    e.flush().unwrap();
    for i in 1..=n {
        put(&e, i);
    }
    std::thread::sleep(std::time::Duration::from_millis(100));
    let counted = e.stats().buffered_bytes;
    let before = live();
    e.flush().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let freed = before - live();
    assert_eq!(e.stats().buffered_bytes, 0);
    e.shutdown().unwrap();
    (counted, freed)
}

#[test]
fn the_counted_bytes_of_small_log_records_are_not_below_the_heap_they_hold() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (counted, freed) = counted_and_freed(4_000, |e, i| {
        let r = TLog {
            body: vec![b'x'; 8],
            service: None,
            ..TLog::new(i as i64)
        };
        ingest_logs(e, &[r], 0).unwrap();
    });
    let (span_counted, span_freed) = counted_and_freed(4_000, |e, i| {
        ingest(e, &[TSpan::new(i as u128 + 1, 1, i as i64).root()]).unwrap();
    });
    // Where the difference comes from: the same batches as the door builds
    // them, held in a vector, against Arrow's estimate of them.
    let before = live();
    let batches: Vec<_> = (0..4_000)
        .flat_map(|i| {
            let r = TLog {
                body: vec![b'x'; 8],
                service: None,
                ..TLog::new(i as i64)
            };
            to_log_batches(&[r], 0)
        })
        .collect();
    let door_heap = live() - before;
    let door_estimate: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    drop(batches);
    assert!(
        counted as isize >= freed,
        "4,000 log records of one row were counted as {counted} bytes ({} a record) but a flush \
         gave back {freed} bytes of heap ({} a record) when it emptied the buffer; for spans the \
         same count gives {span_counted} counted and {span_freed} freed; the door's batches alone \
         hold {door_heap} bytes of heap against an estimate of {door_estimate}",
        counted / 4_000,
        freed / 4_000,
    );
}

/// The same for spans: one-span requests, as a door sends them.
#[test]
fn the_counted_bytes_of_small_span_requests_are_not_below_the_heap_they_hold() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (counted, freed) = counted_and_freed(4_000, |e, i| {
        ingest(e, &[TSpan::new(i as u128 + 1, 1, i as i64).root()]).unwrap();
    });
    assert!(
        counted as isize >= freed,
        "4,000 span requests of one span were counted as {counted} bytes ({} a request) but a \
         flush gave back {freed} bytes of heap ({} a request) when it emptied the buffer",
        counted / 4_000,
        freed / 4_000,
    );
}
