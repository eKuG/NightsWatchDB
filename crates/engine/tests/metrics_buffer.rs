//! Metric points in the engine's buffer: ingest, replay, admission, and what
//! a flush does with them while there is no metric part.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use common::*;
use nwdb_core::Error;
use nwdb_engine::Engine;

/// The bytes the engine counts for one column of a batch, besides its arrays.
const COLUMN_OVERHEAD: usize = 190;

fn buffered(e: &Engine) -> Vec<TPoint> {
    from_metric_batches(&e.snapshot().buffered_metric_batches())
}

fn points(from: i64, n: i64) -> Vec<TPoint> {
    (from..from + n)
        .map(|t| TPoint::new(&format!("m{}", t % 3), t, t * 10))
        .collect()
}

#[test]
fn a_metric_point_is_visible_once_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    assert!(buffered(&e).is_empty());
    let rows = points(1, 5);
    let (tx, rx) = mpsc::channel();
    let before = e.snapshot();
    e.ingest(
        METRIC_TAG,
        encode_points(&rows, 2),
        to_metric_batches(&rows, 2),
        move |r| {
            let _ = tx.send(r);
        },
    )
    .unwrap();
    rx.recv_timeout(Duration::from_secs(30)).unwrap().unwrap();
    // Acknowledged: in the buffer, in order, in the batches it was sent in.
    assert_eq!(buffered(&e), rows);
    assert_eq!(e.snapshot().buffered_metric_batches().len(), 3);
    assert_eq!(e.stats().metrics_buffered, 5);
    assert_eq!(e.stats().records_ingested, 1);
    // A snapshot taken before does not change.
    assert!(before.buffered_metric_batches().is_empty());
    // A second record follows the first.
    let more = points(10, 2);
    ingest_points(&e, &more, 0).unwrap();
    let all: Vec<TPoint> = rows.iter().chain(&more).cloned().collect();
    assert_eq!(buffered(&e), all);
    assert_eq!(e.stats().metrics_buffered, 7);
    e.shutdown().unwrap();
}

#[test]
fn a_record_mixing_metric_and_log_batches_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let rows = [TPoint::new("m", 1, 1)];
    let mut mixed = to_metric_batches(&rows, 0);
    mixed.extend(to_log_batches(&[TLog::new(1)], 0));
    let called = Arc::new(AtomicBool::new(false));
    let c = called.clone();
    let r = e.ingest(METRIC_TAG, encode_points(&rows, 0), mixed, move |_| {
        c.store(true, Ordering::SeqCst)
    });
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    std::thread::sleep(Duration::from_millis(50));
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(e.stats().records_ingested, 0);
    assert_eq!(e.stats().metrics_buffered, 0);
    assert_eq!(e.stats().logs_buffered, 0);

    // Logged as metrics, but the decoder of this tag also returns a log batch:
    // the log holds a record that cannot be replayed.
    let (tx, rx) = mpsc::channel();
    e.ingest(
        METRIC_MIXED_TAG,
        encode_points(&rows, 0),
        to_metric_batches(&rows, 0),
        move |r| {
            let _ = tx.send(r);
        },
    )
    .unwrap();
    rx.recv_timeout(Duration::from_secs(30)).unwrap().unwrap();
    drop(e);
    let again = Engine::open(opts(dir.path()), decoders());
    assert!(matches!(again, Err(Error::Corrupt(_))), "{:?}", again.err());
}

#[test]
fn replay_rebuilds_the_same_metric_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    ingest_points(&e, &points(1, 3), 2).unwrap();
    ingest(&e, &one(1)).unwrap();
    ingest_points(&e, &points(20, 4), 0).unwrap();
    ingest_logs(&e, &[TLog::new(5)], 0).unwrap();
    let points_before = buffered(&e);
    let batches_before = e.snapshot().buffered_metric_batches().len();
    let stats = e.stats();
    assert_eq!(points_before.len(), 7);
    e.shutdown().unwrap();

    let e = open(opts(dir.path()));
    assert_eq!(buffered(&e), points_before);
    // One batch per batch the requests carried: replay does not regroup.
    assert_eq!(e.snapshot().buffered_metric_batches().len(), batches_before);
    let again = e.stats();
    assert_eq!(again.metrics_buffered, stats.metrics_buffered);
    assert_eq!(again.buffered_bytes, stats.buffered_bytes);
    assert_eq!(again.logs_buffered, 1);
    assert_eq!(again.acked_lsn, stats.acked_lsn);
    e.shutdown().unwrap();
}

#[test]
fn the_metric_buffer_counts_toward_buffer_bytes_and_backpressure() {
    let big = |t| TPoint {
        attrs: vec![b'q'; 10_000],
        ..TPoint::new("big", t, 1)
    };
    // What the engine counts for each kind of record, measured on a scratch
    // engine, so the limit below does not depend on the size of a batch.
    let counted = |rows: &[TPoint]| {
        let scratch = tempfile::tempdir().unwrap();
        let e = open(opts(scratch.path()));
        ingest_points(&e, rows, 0).unwrap();
        let n = e.stats().buffered_bytes;
        e.shutdown().unwrap();
        n
    };
    let small_bytes = counted(&points(1, 4));
    let big_bytes = counted(&[big(0)]);
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.max_buffered_bytes = small_bytes + 2 * big_bytes + big_bytes / 2;
    let e = open(o);
    // Counted by the rule of spans and logs: the arrays and a fixed overhead
    // for each column.
    ingest_points(&e, &points(1, 4), 0).unwrap();
    let held: usize = e
        .snapshot()
        .buffered_metric_batches()
        .iter()
        .map(|b| b.get_array_memory_size() + COLUMN_OVERHEAD * b.num_columns())
        .sum();
    assert!(held > 0);
    assert_eq!(e.stats().buffered_bytes, held);

    let mut accepted = 0;
    let refused = loop {
        let called = Arc::new(AtomicBool::new(false));
        let c2 = called.clone();
        let rows = [big(accepted)];
        match e.ingest(
            METRIC_TAG,
            encode_points(&rows, 0),
            to_metric_batches(&rows, 0),
            move |_| c2.store(true, Ordering::SeqCst),
        ) {
            Ok(()) => {
                nwdb_testkit::wait_for("ack", Duration::from_secs(30), || {
                    called.load(Ordering::SeqCst)
                });
                accepted += 1;
            }
            Err(Error::Unavailable(_)) => break called,
            Err(other) => panic!("unexpected {other:?}"),
        }
        assert!(accepted < 1000, "never pushed back");
    };
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !refused.load(Ordering::SeqCst),
        "callback called on refusal"
    );
    assert_eq!(accepted, 2);
    assert_eq!(e.stats().metrics_buffered, accepted as usize + 4);
    // Spans are refused too: the buffers count together.
    let mut big_span = TSpan::new(1, 1, 1).root();
    big_span.attrs = vec![0; 1 << 20];
    assert!(matches!(
        e.ingest(
            TAG,
            encode(&[big_span.clone()]),
            to_batches(&[big_span]),
            |_| {}
        ),
        Err(Error::Unavailable(_))
    ));
    e.shutdown().unwrap();
    // After a replay the same points are counted.
    let again = open(opts(dir.path()));
    assert_eq!(again.stats().metrics_buffered, accepted as usize + 4);
    assert_eq!(again.stats().buffered_bytes, small_bytes + 2 * big_bytes);
    again.shutdown().unwrap();
}

#[test]
fn a_flush_keeps_buffered_metric_points_until_parts_exist() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    // Spans flushed before any metric arrive are in parts, and stay there.
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    let flushed = e.stats();
    assert_eq!(flushed.flushes, 1);
    assert_eq!(flushed.flushed_lsn, 1);

    ingest_points(&e, &points(1, 3), 0).unwrap();
    ingest(&e, &one(2)).unwrap();
    ingest_logs(&e, &[TLog::new(7)], 0).unwrap();
    // A flush with metric points buffered changes nothing: the metric points,
    // and with them the spans and logs that came after, stay buffered, and
    // the log position of the parts does not move.
    e.flush().unwrap();
    let s = e.stats();
    assert_eq!(s.flushes, 1);
    assert_eq!(s.flushed_lsn, 1);
    assert_eq!(s.acked_lsn, 4);
    assert_eq!(s.metrics_buffered, 3);
    assert_eq!(s.logs_buffered, 1);
    assert_eq!(s.parts, 1);
    assert_eq!(buffered(&e), points(1, 3));
    e.shutdown().unwrap();

    // Everything acknowledged is recovered once: the span that is in a part is
    // not replayed, the rest is.
    let e = open(opts(dir.path()));
    assert_eq!(buffered(&e), points(1, 3));
    let s = e.stats();
    assert_eq!(s.metrics_buffered, 3);
    assert_eq!(s.logs_buffered, 1);
    assert_eq!(s.flushed_lsn, 1);
    let spans = e.list_traces(&list_all()).unwrap();
    assert_eq!(spans.len(), 2);
    assert!(spans.iter().all(|t| t.span_count == 1));
    e.shutdown().unwrap();
}
