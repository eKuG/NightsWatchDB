//! The log part against a model: what is written is what is read, rows that
//! break the order or the window are refused and leave nothing behind, the
//! trace lookup, the pruning of row groups, and search equal what a scan of
//! the model gives.

mod log_support;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use log_support::*;
use nwdb_core::{BatchLimits, Error, PartKind, SpanBatchBuilder, SpanId, SpanRecord, TraceId};
use nwdb_segment::{
    LOG_FORMAT_VERSION, LOG_INDEX_FILE, LOGS_FILE, LogPartReader, LogPartWriter, PIECES_BLK,
    PIECES_IDX, SearchLimits, TEXT_INDEX_FILE, TEXT_ROWS_FILE, WriterOptions,
};
use nwdb_textindex::Query;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeSet;
use std::path::Path;

fn data(seed: u64, n: usize, traces: u64) -> (World, Vec<Rec>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let w = world(&mut rng);
    let rows = rows(&mut rng, &w, n, traces);
    (w, rows)
}

fn entries(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, Iterator::count)
}

// ------------------------------------------------------------ round trip ---

#[test]
fn what_is_written_is_what_is_read_whatever_the_batches_and_row_groups() {
    for (seed, n, batch_rows, group_rows) in [
        (1u64, 400usize, 400usize, 16_384usize),
        (2, 400, 1, 16_384),
        (3, 1_000, 37, 64),
        (4, 1_000, 1_000, 10),
        (5, 3, 2, 2),
    ] {
        let (_, model) = data(seed, n, 40);
        let tmp = tempfile::tempdir().unwrap();
        let (meta, r) = write_part(
            tmp.path(),
            1,
            &model,
            batch_rows,
            WriterOptions {
                row_group_rows: group_rows,
                ..options()
            },
        );
        assert_eq!(read_all(&r), model, "seed {seed}");
        r.verify().unwrap();

        assert_eq!(meta.kind, PartKind::Logs);
        assert_eq!(meta.format_version, LOG_FORMAT_VERSION);
        assert_eq!(meta.rows, n as u64);
        assert_eq!(r.row_count(), n as u64);
        let traces: BTreeSet<TraceId> = model.iter().filter_map(|m| m.trace).collect();
        assert_eq!(meta.traces, traces.len() as u64);
        assert_eq!(meta.min_start_ns, model.first().unwrap().time_ns);
        assert_eq!(meta.max_end_ns, model.last().unwrap().time_ns);
        assert_eq!(
            (meta.window_start_ns, meta.window_ns),
            (WINDOW_START, WINDOW_NS)
        );
        let names: BTreeSet<&str> = meta.files.keys().map(String::as_str).collect();
        assert_eq!(
            names,
            BTreeSet::from([
                LOGS_FILE,
                LOG_INDEX_FILE,
                PIECES_BLK,
                PIECES_IDX,
                TEXT_INDEX_FILE,
                TEXT_ROWS_FILE
            ])
        );
        for (name, len) in &meta.files {
            let on_disk = std::fs::metadata(part_dir(tmp.path(), 1).join(name))
                .unwrap()
                .len();
            assert_eq!(*len, on_disk, "{name}");
        }
        assert!(meta.payload.pieces > 0, "seed {seed}");
        assert_eq!(meta.payload.pieces, r.piece_store().totals().pieces);
        // The temporary directory is gone.
        assert_eq!(entries(tmp.path()), 1);

        // A projection comes back in the order asked for.
        let batches = r
            .read_rows(1, 2.min(n as u64 - 1), Some(&["seq", "time_ns"]))
            .unwrap();
        assert_eq!(batches[0].schema().field(0).name(), "seq");
        assert_eq!(batches[0].schema().field(1).name(), "time_ns");
        // A read outside the part is an error, not a short read.
        assert!(matches!(
            r.read_rows(n as u64, 1, None),
            Err(Error::InvalidArgument(_))
        ));
    }
}

#[test]
fn a_part_of_one_row_and_a_part_of_no_trace_ids() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, mut model) = data(7, 1, 0);
    let (meta, r) = write_part(tmp.path(), 1, &model, 1, options());
    assert_eq!((meta.rows, meta.traces), (1, 0));
    assert_eq!(read_all(&r), model);
    r.verify().unwrap();
    assert!(r.trace_rows(trace_of(1), 10).unwrap().is_empty());

    // Rows without a trace id: no index block at all.
    model = data(8, 300, 0).1;
    let (meta, r) = write_part(tmp.path(), 2, &model, 100, options());
    assert_eq!(meta.traces, 0);
    r.verify().unwrap();
    assert!(r.trace_rows(trace_of(0), 10).unwrap().is_empty());
    assert_eq!(r.index_blocks_read(), 0);
}

#[test]
fn an_empty_batch_is_nothing_and_a_part_of_no_rows_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = LogPartWriter::create(tmp.path(), 1, WINDOW_START, WINDOW_NS, options()).unwrap();
    w.write(&batch_of(&[])).unwrap();
    let err = w.finish(0).unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert_eq!(entries(tmp.path()), 0);
}

#[test]
fn what_a_caller_gets_wrong_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let create =
        |id, window, options| LogPartWriter::create(tmp.path(), id, WINDOW_START, window, options);
    assert!(matches!(
        create(1, 0, options()).err(),
        Some(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        create(
            1,
            WINDOW_NS,
            WriterOptions {
                row_list_budget_bytes: 0,
                ..options()
            }
        )
        .err(),
        Some(Error::InvalidArgument(_))
    ));
    assert_eq!(entries(tmp.path()), 0);

    // A span batch is not a log batch.
    let mut spans = SpanBatchBuilder::new(BatchLimits::DEFAULT);
    spans.append(&SpanRecord {
        trace_id: TraceId([1; 16]),
        span_id: SpanId([1; 8]),
        name: "n",
        ..SpanRecord::default()
    });
    let mut w = create(1, WINDOW_NS, options()).unwrap();
    let err = w.write(&spans.finish()).unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    // An id in use is refused.
    let (_, model) = data(9, 5, 3);
    w.write(&batch_of(&model)).unwrap();
    assert!(matches!(
        create(1, WINDOW_NS, options()).err(),
        Some(Error::InvalidArgument(_))
    ));
    w.finish(0).unwrap();
    assert!(matches!(
        create(1, WINDOW_NS, options()).err(),
        Some(Error::InvalidArgument(_))
    ));
}

// ------------------------------------------------------------- refusals ---

fn rec(time_offset: i64, arrival: u64, seq: u32) -> Rec {
    let mut r = data(1, 1, 0).1.remove(0);
    (r.time_ns, r.arrival, r.seq) = (WINDOW_START + time_offset, arrival, seq);
    r
}

/// Writes `first`, then `second` in the same batch or a later one, and returns
/// the error of the one that fails.
fn refused(first: &[Rec], second: &[Rec], one_batch: bool) -> Error {
    let tmp = tempfile::tempdir().unwrap();
    let mut w = LogPartWriter::create(tmp.path(), 1, WINDOW_START, WINDOW_NS, options()).unwrap();
    let err = if one_batch {
        w.write(&batch_of(&[first, second].concat())).unwrap_err()
    } else {
        w.write(&batch_of(first)).unwrap();
        w.write(&batch_of(second)).unwrap_err()
    };
    drop(w);
    // Nothing of the part is left, not even its temporary directory.
    assert_eq!(entries(tmp.path()), 0, "{err}");
    err
}

#[test]
fn rows_out_of_order_are_refused_and_leave_no_part() {
    let a = rec(10, 5, 2);
    for (second, what) in [
        (rec(10, 5, 2), "an equal key"),
        (rec(10, 5, 1), "a smaller seq"),
        (rec(10, 4, 9), "a smaller arrival"),
        (rec(9, 99, 99), "an earlier time"),
    ] {
        for one_batch in [true, false] {
            let err = refused(
                std::slice::from_ref(&a),
                std::slice::from_ref(&second),
                one_batch,
            );
            assert!(
                matches!(&err, Error::InvalidArgument(m) if m.contains("not greater")),
                "{what}: {err}"
            );
        }
    }
    // Inside one batch, in the middle of it.
    let err = refused(&[], &[rec(1, 1, 0), rec(2, 1, 0), rec(2, 1, 0)], true);
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
}

#[test]
fn rows_outside_the_window_are_refused_and_leave_no_part() {
    let a = rec(10, 1, 0);
    for (time_ns, what) in [
        (WINDOW_START - 1, "below"),
        (WINDOW_START + WINDOW_NS, "at the end bound"),
        (WINDOW_START + WINDOW_NS + 1, "past it"),
        (i64::MIN, "the smallest time"),
        (i64::MAX, "the largest time"),
    ] {
        let mut b = rec(0, 2, 0);
        b.time_ns = time_ns;
        // A later arrival, so only the window can refuse it.
        for one_batch in [true, false] {
            let err = refused(
                std::slice::from_ref(&a),
                std::slice::from_ref(&b),
                one_batch,
            );
            assert!(
                matches!(&err, Error::InvalidArgument(m) if m.contains("window")),
                "{what}: {err}"
            );
        }
    }
    // The bounds themselves are inside: the first and the last nanosecond.
    let tmp = tempfile::tempdir().unwrap();
    let (meta, r) = write_part(
        tmp.path(),
        1,
        &[rec(0, 1, 0), rec(WINDOW_NS - 1, 2, 0)],
        2,
        options(),
    );
    assert_eq!(
        (meta.min_start_ns, meta.max_end_ns),
        (WINDOW_START, WINDOW_START + WINDOW_NS - 1)
    );
    r.verify().unwrap();
}

#[test]
fn a_refused_batch_changes_nothing_and_the_writer_goes_on() {
    let (_, model) = data(11, 60, 5);
    let tmp = tempfile::tempdir().unwrap();
    let mut w = LogPartWriter::create(tmp.path(), 1, WINDOW_START, WINDOW_NS, options()).unwrap();
    w.write(&batch_of(&model[..20])).unwrap();
    // Rows of the past, and a good prefix before a bad row.
    assert!(w.write(&batch_of(&model[..20])).is_err());
    let mut mixed = model[20..30].to_vec();
    mixed.push(model[5].clone());
    assert!(w.write(&batch_of(&mixed)).is_err());
    w.write(&batch_of(&model[20..])).unwrap();
    let meta = w.finish(3).unwrap();
    assert_eq!(meta.level, 3);
    let r = LogPartReader::open(part_dir(tmp.path(), 1), &meta).unwrap();
    assert_eq!(read_all(&r), model);
    r.verify().unwrap();
}

// ----------------------------------------------------------- trace rows ---

/// 40 traces of every size: one with thousands of rows (several blocks), the
/// rest with a few, and rows that have none.
fn traced(seed: u64) -> Vec<Rec> {
    let (_, mut model) = data(seed, 7_000, 0);
    let mut rng = StdRng::seed_from_u64(seed);
    for (i, m) in model.iter_mut().enumerate() {
        m.trace = match rng.random_range(0..10) {
            0..=3 => Some(trace_of(0)),
            4 | 5 => None,
            _ => Some(trace_of(1 + (i as u64 % 40))),
        };
        m.body = None;
        m.attrs.clear();
    }
    model
}

fn model_rows(model: &[Rec], trace: TraceId, last: usize) -> Vec<u32> {
    let all: Vec<u32> = model
        .iter()
        .enumerate()
        .filter(|(_, m)| m.trace == Some(trace))
        .map(|(i, _)| i as u32)
        .collect();
    all[all.len().saturating_sub(last)..].to_vec()
}

#[test]
fn trace_rows_equal_the_model() {
    let model = traced(21);
    let tmp = tempfile::tempdir().unwrap();
    let (meta, r) = write_part(tmp.path(), 1, &model, 500, options());
    r.verify().unwrap();
    let big = model_rows(&model, trace_of(0), usize::MAX);
    assert!(
        big.len() > 2_500,
        "a trace must span blocks, has {}",
        big.len()
    );
    assert_eq!(meta.traces, 41);

    let absent = [
        trace_of(41),
        trace_of(9_999),
        TraceId([0; 16]),
        TraceId([0xff; 16]),
    ];
    for t in (0..=40).map(trace_of).chain(absent) {
        for last in [0, 1, 2, 7, 100, 820, 821, 2_000, usize::MAX] {
            assert_eq!(
                r.trace_rows(t, last).unwrap(),
                model_rows(&model, t, last),
                "trace {t}, last {last}"
            );
        }
    }
    // Rows with no trace id are listed for no trace.
    let listed: usize = (0..=40)
        .map(|n| r.trace_rows(trace_of(n), usize::MAX).unwrap().len())
        .sum();
    assert_eq!(listed, model.iter().filter(|m| m.trace.is_some()).count());

    // The newest few rows of a trace of many blocks read one block, not the
    // trace's index.
    let before = r.index_blocks_read();
    assert_eq!(r.trace_rows(trace_of(0), 5).unwrap(), big[big.len() - 5..]);
    assert_eq!(r.index_blocks_read() - before, 1);
    // A trace in no block reads at most one.
    let before = r.index_blocks_read();
    assert!(r.trace_rows(trace_of(9_999), 5).unwrap().is_empty());
    assert!(r.index_blocks_read() - before <= 1);
    assert_eq!(r.trace_rows(trace_of(0), 0).unwrap(), Vec::<u32>::new());
}

/// A window of a trace below a row is the newest rows of the model under it,
/// and windows asked one after the other list the whole trace newest first.
#[test]
fn trace_rows_below_equal_the_model_and_walk_a_trace_in_windows() {
    let model = traced(21);
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 500, options());
    let absent = [trace_of(41), TraceId([0; 16]), TraceId([0xff; 16])];
    for t in [0, 1, 20, 40].map(trace_of).into_iter().chain(absent) {
        let all = model_rows(&model, t, usize::MAX);
        let mut belows = vec![
            0u32,
            1,
            u32::MAX,
            model.len() as u32,
            model.len() as u32 + 1,
        ];
        for at in [0, 1, all.len() / 2, all.len().saturating_sub(1)] {
            if let Some(&row) = all.get(at) {
                belows.extend([row.saturating_sub(1), row, row + 1]);
            }
        }
        for below in belows {
            for max in [1usize, 2, 7, 820, 821, 3_000] {
                let under: Vec<u32> = all.iter().copied().filter(|&r| r < below).collect();
                let want = &under[under.len().saturating_sub(max)..];
                assert_eq!(
                    r.trace_rows_below(t, Some(below), max).unwrap(),
                    want,
                    "trace {t}, below {below}, max {max}"
                );
            }
        }
        assert_eq!(
            r.trace_rows_below(t, None, 7).unwrap(),
            r.trace_rows(t, 7).unwrap()
        );
        // Windows of 100 walk the trace newest first, each window below the
        // first row of the one before.
        let (mut seen, mut below) = (Vec::new(), None);
        loop {
            let window = r.trace_rows_below(t, below, 100).unwrap();
            let Some(&first) = window.first() else { break };
            seen.splice(0..0, window);
            below = Some(first);
        }
        assert_eq!(seen, all, "trace {t}");
    }
    assert!(
        r.trace_rows_below(trace_of(0), Some(5), 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_trace_that_starts_at_a_block_boundary_is_found_whole() {
    // Records of 20 bytes close a block at 16 KiB, after the 820th: make the
    // first trace exactly 820 rows, so the second starts a block, and again
    // with a trace that ends one row short of and one past the boundary.
    for first in [819usize, 820, 821, 1_640] {
        let (_, mut model) = data(33, first + 30, 0);
        for (i, m) in model.iter_mut().enumerate() {
            m.trace = Some(trace_of(if i < first { 1 } else { 2 }));
            m.body = None;
        }
        let tmp = tempfile::tempdir().unwrap();
        let (_, r) = write_part(tmp.path(), 1, &model, 400, options());
        r.verify().unwrap();
        for t in [1, 2, 3] {
            for last in [1, 30, 31, usize::MAX] {
                assert_eq!(
                    r.trace_rows(trace_of(t), last).unwrap(),
                    model_rows(&model, trace_of(t), last),
                    "first {first}, trace {t}, last {last}"
                );
            }
        }
    }
}

// ------------------------------------------------------------ groups_rev ---

#[test]
fn groups_rev_returns_the_groups_that_overlap_newest_first() {
    let (_, model) = data(41, 1_000, 10);
    let tmp = tempfile::tempdir().unwrap();
    let group_rows = 64usize;
    let (_, r) = write_part(
        tmp.path(),
        1,
        &model,
        100,
        WriterOptions {
            row_group_rows: group_rows,
            ..options()
        },
    );
    assert_eq!(r.row_group_count(), model.len().div_ceil(group_rows));
    let times: Vec<i64> = model.iter().map(|m| m.time_ns).collect();
    let (lo, hi) = (times[0], *times.last().unwrap());
    let group = |g: usize| g * group_rows..((g + 1) * group_rows).min(model.len());

    let mut rng = StdRng::seed_from_u64(5);
    let mut ranges = vec![
        (i64::MIN, i64::MAX),
        (lo, lo),
        (hi, hi),
        (hi + 1, i64::MAX),
        (i64::MIN, lo - 1),
        (times[100], times[100]),
        (times[100], times[99]),
    ];
    for _ in 0..300 {
        let a = rng.random_range(lo - 10..hi + 10);
        let b = a + rng.random_range(0..(hi - lo) / 3);
        ranges.push((a, b));
    }
    let mut pruned = 0;
    for (from, to) in ranges {
        let want: Vec<(std::ops::Range<u64>, i64)> = (0..r.row_group_count())
            .rev()
            .filter(|&g| {
                let rows = group(g);
                times[rows.end - 1] >= from && times[rows.start] <= to
            })
            .map(|g| {
                let rows = group(g);
                (rows.start as u64..rows.end as u64, times[rows.end - 1])
            })
            .collect();
        pruned += r.row_group_count() - want.len();
        assert_eq!(r.groups_rev(from, to).unwrap(), want, "{from}..={to}");
    }
    assert!(
        pruned > 500,
        "the ranges must exclude groups, excluded {pruned}"
    );
    // It reads no row, no index block and no piece.
    assert_eq!(r.index_blocks_read(), 0);
    assert_eq!(r.payload_blocks_loaded(), 0);

    // The rows of a returned group are the group's, and reading them is a
    // read of just that group.
    let (rows, max) = r.groups_rev(i64::MIN, i64::MAX).unwrap().remove(0);
    let got = r
        .read_rows(rows.start, rows.end - rows.start, Some(&["time_ns"]))
        .unwrap();
    let got: Vec<i64> = got
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert_eq!(got.last(), Some(&max));
}

// --------------------------------------------------------- value_bytes ---

#[test]
fn value_bytes_are_the_rebuilt_sizes_and_read_no_piece() {
    let (_, model) = data(51, 500, 10);
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 100, options());
    assert!(r.piece_store().totals().pieces > 0);
    let o = origins();

    // Rows apart from each other: each alone holds its origin values.
    let apart: Vec<u32> = (0..500).step_by(3).collect();
    let want: Vec<u64> = apart
        .iter()
        .map(|&i| model[i as usize].value_bytes(&o))
        .collect();
    assert_eq!(r.value_bytes(&apart).unwrap(), want);

    // A run of rows is measured the same: each row holds its own origin
    // values, whichever rows are asked for with it.
    let run: Vec<u32> = (100..160).collect();
    let want: Vec<u64> = run
        .iter()
        .map(|&i| model[i as usize].value_bytes(&o))
        .collect();
    assert_eq!(r.value_bytes(&run).unwrap(), want);
    for &i in &run {
        assert_eq!(
            r.value_bytes(&[i]).unwrap(),
            vec![model[i as usize].value_bytes(&o)],
            "row {i}"
        );
    }
    assert_eq!(r.payload_blocks_loaded(), 0, "a piece was read");

    // A body of kilobytes is counted at its rebuilt size, not its rope's.
    let (i, m) = model
        .iter()
        .enumerate()
        .find(|(_, m)| m.body.as_ref().is_some_and(|b| b.len() > 3000))
        .unwrap();
    assert!(r.value_bytes(&[i as u32]).unwrap()[0] >= m.body.as_ref().unwrap().len() as u64);
    assert_eq!(r.payload_blocks_loaded(), 0);

    assert!(r.value_bytes(&[]).unwrap().is_empty());
    for bad in [&[3u32, 3][..], &[4, 3], &[500]] {
        assert!(
            matches!(r.value_bytes(bad), Err(Error::InvalidArgument(_))),
            "{bad:?}"
        );
    }
}

// -------------------------------------------------------- read_selected ---

#[test]
fn selected_rows_are_the_rows_asked_for_with_the_columns_asked_for() {
    let (_, model) = data(53, 500, 10);
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 100, options());

    // Rows apart and in runs, over several pages and batches.
    let rows: Vec<u32> = (0..500)
        .filter(|i| i % 7 == 0 || (200..230).contains(i) || *i == 499)
        .collect();
    let got: Vec<Rec> = r
        .read_selected(&rows, None)
        .unwrap()
        .iter()
        .flat_map(recs_of)
        .collect();
    let want: Vec<Rec> = rows.iter().map(|&i| model[i as usize].clone()).collect();
    assert_eq!(got, want);

    let batches = r.read_selected(&rows, Some(&["seq", "time_ns"])).unwrap();
    let mut at = 0;
    for b in &batches {
        assert_eq!(b.schema().field(0).name(), "seq");
        assert_eq!(b.schema().field(1).name(), "time_ns");
        assert_eq!(b.num_columns(), 2);
        let (seq, time) = (
            b.column(0).as_primitive::<arrow_array::types::UInt32Type>(),
            b.column(1).as_primitive::<Int64Type>(),
        );
        for i in 0..b.num_rows() {
            let m = &model[rows[at] as usize];
            assert_eq!((seq.value(i), time.value(i)), (m.seq, m.time_ns));
            at += 1;
        }
    }
    assert_eq!(at, rows.len());

    assert!(r.read_selected(&[], None).unwrap().is_empty());
    for bad in [&[3u32, 3][..], &[4, 3], &[500]] {
        assert!(
            matches!(r.read_selected(bad, None), Err(Error::InvalidArgument(_))),
            "{bad:?}"
        );
    }
}

// --------------------------------------------------------------- search ---

#[test]
fn search_equals_a_scan_of_the_model() {
    for seed in 0..3u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let w = world(&mut rng);
        let model = rows(&mut rng, &w, 800, 20);
        let tmp = tempfile::tempdir().unwrap();
        let (_, r) = write_part(tmp.path(), 1, &model, 70, options());
        let mut nonempty = 0;
        for i in 0..150 {
            let q = query(&mut rng, &w, 3);
            let (got, _) = r.search_counted(&q, &SearchLimits::default()).unwrap();
            assert_eq!(got, brute(&q, &model), "seed {seed}, query {i}: {q:?}");
            nonempty += usize::from(!got.is_empty());
        }
        assert!(nonempty >= 30, "only {nonempty} of 150 queries found rows");
    }
}

#[test]
fn a_body_shorter_than_eight_bytes_is_found() {
    let mut model = data(61, 20, 3).1;
    for (m, text) in model.iter_mut().zip(["timeout", "ok", "no", "x"]) {
        let mut body = vec![0x0a, text.len() as u8];
        body.extend_from_slice(text.as_bytes());
        m.body = Some(body);
        m.attrs.clear();
    }
    let tmp = tempfile::tempdir().unwrap();
    // The options ask for a floor of 8 bytes: log parts use 1 regardless.
    let (_, r) = write_part(
        tmp.path(),
        1,
        &model,
        7,
        WriterOptions {
            min_piece_bytes: 8,
            ..options()
        },
    );
    for (row, word) in [(0u32, "timeout"), (1, "ok"), (2, "no"), (3, "x")] {
        let (got, _) = r
            .search_counted(&Query::Term(word.into()), &SearchLimits::default())
            .unwrap();
        assert_eq!(got, brute(&Query::Term(word.into()), &model));
        assert!(got.contains(&row), "{word}: {got:?}");
    }
}

// ---------------------------------------------------------- spill budget ---

#[test]
fn a_tiny_spill_budget_gives_the_same_files() {
    let (_, model) = data(71, 1_500, 25);
    let tmp = tempfile::tempdir().unwrap();
    let base = WriterOptions {
        row_group_rows: 200,
        ..options()
    };
    let (_, plain) = write_part(tmp.path(), 1, &model, 90, base.clone());
    let (_, spilled) = write_part(
        tmp.path(),
        2,
        &model,
        90,
        WriterOptions {
            // A few dozen pairs per run, and an index segment per piece.
            row_list_budget_bytes: 1_000,
            text_index_budget_bytes: 1,
            ..base
        },
    );
    let file = |id, name: &str| std::fs::read(part_dir(tmp.path(), id).join(name)).unwrap();
    for name in [
        LOGS_FILE,
        PIECES_BLK,
        PIECES_IDX,
        TEXT_INDEX_FILE,
        TEXT_ROWS_FILE,
    ] {
        assert!(file(1, name) == file(2, name), "{name} differs");
    }
    // The index differs in the part id of its footer, and so in the checksum
    // of the footer, and in nothing else.
    let (a, b) = (file(1, LOG_INDEX_FILE), file(2, LOG_INDEX_FILE));
    let at = a.len() - 168;
    assert!(
        a.len() == b.len() && a[..at + 8] == b[..at + 8],
        "blocks differ"
    );
    assert!(
        a[at + 16..a.len() - 4] == b[at + 16..b.len() - 4],
        "footers differ"
    );
    assert_eq!(read_all(&spilled), read_all(&plain));
    spilled.verify().unwrap();
}

// ------------------------------------------------------------ concurrency ---

#[test]
fn one_reader_serves_threads_and_outlives_its_directory() {
    let model = traced(81);
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 500, options());
    std::fs::remove_dir_all(part_dir(tmp.path(), 1)).unwrap();
    std::thread::scope(|s| {
        for t in 0..4u64 {
            let (r, model) = (&r, &model);
            s.spawn(move || {
                for n in 0..20 {
                    let trace = trace_of((t + n) % 41);
                    assert_eq!(
                        r.trace_rows(trace, 50).unwrap(),
                        model_rows(model, trace, 50)
                    );
                }
            });
        }
    });
    r.verify().unwrap();
}
