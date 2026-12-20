//! Grouping the rows of buffered batches by trace.
//!
//! One routine serves both the flush, which writes the groups into parts,
//! and the queries, which summarise the buffer. Using the same routine keeps
//! a trace's summary the same before and after it is flushed.

use std::cmp::Ordering;

use nwdb_core::{Result, SpanColumns, TraceId};

/// One row of a buffered batch, with the values the ordering needs.
#[derive(Clone, Copy)]
pub(crate) struct Entry {
    pub trace: [u8; 16],
    pub span: [u8; 8],
    pub start_ns: i64,
    /// The log record the row arrived in.
    pub arrival: u64,
    /// Index of the batch in the slice the rows came from.
    pub batch: u32,
    pub row: u32,
}

/// The rows of one trace: `entries[from..to]`, ordered by `(start_ns,
/// span_id)` with duplicate span ids removed.
#[derive(Clone, Copy)]
pub(crate) struct TraceRange {
    pub trace_id: TraceId,
    /// Earliest span start of the trace in these batches.
    pub start_ns: i64,
    pub from: usize,
    pub to: usize,
}

/// All rows of a set of batches, grouped by trace.
pub(crate) struct Grouped {
    pub entries: Vec<Entry>,
    /// Ordered by `(start_ns, trace_id)`.
    pub traces: Vec<TraceRange>,
}

/// A look at something that can end the work, such as a stop flag.
pub(crate) type Check<'a> = &'a mut dyn FnMut() -> Result<()>;

/// Rows between two calls of the check while rows are listed or merged.
const CHECK_EVERY: usize = 8_192;

/// What [`group_traces_checked`] holds at most for `rows` rows, in bytes: the
/// rows twice (while they are sorted), and the traces twice (a vector that
/// grew, or one that is sorted), counting every row as a trace of its own.
pub(crate) fn grouping_bytes(rows: usize) -> usize {
    grouping_bytes_of(rows, rows)
}

/// [`grouping_bytes`] when the number of traces is known.
pub(crate) fn grouping_bytes_of(rows: usize, traces: usize) -> usize {
    rows.saturating_mul(2 * size_of::<Entry>())
        .saturating_add(traces.saturating_mul(2 * size_of::<TraceRange>()))
}

/// Sorts `v` by `cmp`. With a check the sort is made of runs of
/// [`CHECK_EVERY`] values sorted one at a time, then merged in passes with a
/// second vector, and the check is called between runs and every
/// [`CHECK_EVERY`] values merged; the result is that of one sort of values
/// that `cmp` totally orders.
pub(crate) fn sort_checked<T: Copy>(
    v: &mut Vec<T>,
    cmp: impl Fn(&T, &T) -> Ordering,
    check: &mut Option<Check<'_>>,
) -> Result<()> {
    let Some(check) = check else {
        v.sort_unstable_by(cmp);
        return Ok(());
    };
    for run in v.chunks_mut(CHECK_EVERY) {
        check()?;
        run.sort_unstable_by(&cmp);
    }
    if v.len() <= CHECK_EVERY {
        return Ok(());
    }
    let mut out = Vec::with_capacity(v.len());
    let mut width = CHECK_EVERY;
    while width < v.len() {
        out.clear();
        for pair in v.chunks(2 * width) {
            let (left, right) = pair.split_at(width.min(pair.len()));
            let (mut l, mut r) = (0, 0);
            while l < left.len() || r < right.len() {
                if out.len() % CHECK_EVERY == 0 {
                    check()?;
                }
                if r == right.len() || (l < left.len() && cmp(&left[l], &right[r]).is_le()) {
                    out.push(left[l]);
                    l += 1;
                } else {
                    out.push(right[r]);
                    r += 1;
                }
            }
        }
        std::mem::swap(v, &mut out);
        width *= 2;
    }
    Ok(())
}

/// Groups the rows of `cols` by trace.
///
/// A span id seen twice in one trace is kept once: the occurrence with the
/// smallest `arrival`, and among equal ones the first in batch order. This is how a sender's retry after an unknown outcome
/// is made harmless within one flush.
pub(crate) fn group_traces(cols: &[SpanColumns<'_>]) -> Grouped {
    group_traces_checked(cols, None).expect("no check was given, so nothing ends the work")
}

/// [`group_traces`] that calls `check` at least every few thousand rows,
/// between its sorts and inside them; an error from it ends the work and is
/// returned. The result does not depend on the check.
pub(crate) fn group_traces_checked(
    cols: &[SpanColumns<'_>],
    check: Option<Check<'_>>,
) -> Result<Grouped> {
    let total: usize = cols.iter().map(SpanColumns::len).sum();
    group_traces_where(cols, check, |_| true, total)
}

/// [`group_traces_checked`] over the rows whose trace id `keep` accepts;
/// `capacity` is the number of rows expected to be kept.
pub(crate) fn group_traces_where(
    cols: &[SpanColumns<'_>],
    mut check: Option<Check<'_>>,
    keep: impl Fn(&[u8; 16]) -> bool,
    capacity: usize,
) -> Result<Grouped> {
    let mut entries = Vec::with_capacity(capacity);
    for (b, c) in cols.iter().enumerate() {
        for row in 0..c.len() {
            if row % CHECK_EVERY == 0
                && let Some(check) = &mut check
            {
                check()?;
            }
            let r = c.record(row);
            if !keep(&r.trace_id.0) {
                continue;
            }
            entries.push(Entry {
                trace: r.trace_id.0,
                span: r.span_id.0,
                start_ns: r.start_ns,
                arrival: r.arrival,
                batch: b as u32,
                row: row as u32,
            });
        }
    }
    // First sort by identity so duplicates are adjacent and the earliest
    // arrival comes first, then drop all but that one.
    sort_checked(
        &mut entries,
        |a, b| {
            (a.trace, a.span, a.arrival, a.batch, a.row)
                .cmp(&(b.trace, b.span, b.arrival, b.batch, b.row))
        },
        &mut check,
    )?;
    entries.dedup_by(|later, kept| later.trace == kept.trace && later.span == kept.span);
    sort_checked(
        &mut entries,
        |a, b| {
            (a.trace, a.start_ns, a.span, a.batch, a.row)
                .cmp(&(b.trace, b.start_ns, b.span, b.batch, b.row))
        },
        &mut check,
    )?;

    let mut traces = Vec::new();
    let mut from = 0;
    while from < entries.len() {
        if traces.len() % CHECK_EVERY == 0
            && let Some(check) = &mut check
        {
            check()?;
        }
        let trace = entries[from].trace;
        let mut to = from + 1;
        while to < entries.len() && entries[to].trace == trace {
            to += 1;
        }
        traces.push(TraceRange {
            trace_id: TraceId(trace),
            start_ns: entries[from].start_ns,
            from,
            to,
        });
        from = to;
    }
    sort_checked(
        &mut traces,
        |a, b| (a.start_ns, a.trace_id).cmp(&(b.start_ns, b.trace_id)),
        &mut check,
    )?;
    Ok(Grouped { entries, traces })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nwdb_core::{BatchLimits, SpanBatchBuilder, SpanId, SpanRecord};

    fn batch(span: u8, arrival: u64, start_ns: i64) -> arrow_array::RecordBatch {
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&SpanRecord {
            trace_id: TraceId([1; 16]),
            span_id: SpanId([span; 8]),
            start_ns,
            arrival,
            ..SpanRecord::default()
        });
        b.finish()
    }

    /// Sorting in runs and merging gives the sort's order, and a check that
    /// fails ends the work.
    #[test]
    fn a_checked_grouping_equals_the_plain_one_and_can_be_stopped() {
        let mut state = 7u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state >> 33
        };
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        for _ in 0..40_000 {
            b.append(&SpanRecord {
                trace_id: TraceId([(next() % 3_000) as u8; 16]),
                span_id: SpanId([(next() % 40) as u8; 8]),
                start_ns: (next() % 500) as i64,
                arrival: next() % 5,
                ..SpanRecord::default()
            });
        }
        let batch = b.finish();
        let cols = [SpanColumns::try_new(&batch).unwrap()];
        let plain = group_traces(&cols);
        let mut calls = 0;
        let mut count = || {
            calls += 1;
            Ok(())
        };
        let checked = group_traces_checked(&cols, Some(&mut count)).unwrap();
        assert!(calls > 6, "{calls} checks");
        let key = |e: &Entry| (e.trace, e.span, e.start_ns, e.arrival, e.batch, e.row);
        assert_eq!(
            plain.entries.iter().map(key).collect::<Vec<_>>(),
            checked.entries.iter().map(key).collect::<Vec<_>>()
        );
        let tkey = |t: &TraceRange| (t.trace_id, t.start_ns, t.from, t.to);
        assert_eq!(
            plain.traces.iter().map(tkey).collect::<Vec<_>>(),
            checked.traces.iter().map(tkey).collect::<Vec<_>>()
        );
        let mut n = 0;
        let mut stop_at_five = || {
            n += 1;
            if n == 5 {
                Err(nwdb_core::Error::unavailable("stopped"))
            } else {
                Ok(())
            }
        };
        assert!(group_traces_checked(&cols, Some(&mut stop_at_five)).is_err());
    }

    /// The copy with the smallest `arrival` is kept even when it comes later
    /// in batch order; batch order decides only among equal arrivals.
    #[test]
    fn the_smallest_arrival_is_kept_whatever_the_batch_order() {
        let batches = [batch(7, 9, 100), batch(7, 3, 200), batch(7, 3, 300)];
        let cols: Vec<_> = batches
            .iter()
            .map(|b| SpanColumns::try_new(b).unwrap())
            .collect();
        let g = group_traces(&cols);
        assert_eq!(g.entries.len(), 1);
        assert_eq!((g.entries[0].arrival, g.entries[0].start_ns), (3, 200));
    }
}
