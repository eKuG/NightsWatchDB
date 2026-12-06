//! Which copy of a span that is stored more than once is the one shown.
//!
//! Search and the span scan both show, of the copies of one `(trace id, span
//! id)`, the one with the smallest `arrival`, and among equal values the one
//! in the part that is first in the list.

use std::borrow::Borrow;
use std::collections::HashMap;

use arrow_array::{FixedSizeBinaryArray, UInt64Array};
use nwdb_core::{Result, SpanId, TraceId, col};

use crate::query::{Snapshot, column};

/// For each span id, the smallest `(arrival, part)` among its copies.
pub(crate) type Earliest = HashMap<[u8; 8], (u64, usize)>;

/// The most span entries the winner cache of one search holds in total. One
/// trace with more spans than this is still held whole.
pub(crate) const RIVALS_MAX_ENTRIES: usize = 1 << 20;

/// What one span entry of an [`Earliest`] is charged, and what the table of a
/// trace is charged besides its entries: the sizes of the hash tables with
/// their growth slack, rounded up.
pub(crate) const ENTRY_BYTES: usize = 64;
pub(crate) const TRACE_BYTES: usize = 160;

/// The smallest `(arrival, part)` of each span id of `trace` among the parts
/// `holders` (positions in the part list). One read of the trace in each.
pub(crate) fn earliest(snapshot: &Snapshot, trace: TraceId, holders: &[u32]) -> Result<Earliest> {
    let mut best = Earliest::new();
    for &h in holders {
        let h = h as usize;
        let reader = &snapshot.vis.parts[h].reader;
        let batches = reader.read_trace(trace, Some(&[col::SPAN_ID, col::ARRIVAL]))?;
        for batch in batches.into_iter().flatten() {
            let spans: &FixedSizeBinaryArray = column(&batch, col::SPAN_ID)?;
            let arrivals: &UInt64Array = column(&batch, col::ARRIVAL)?;
            for r in 0..batch.num_rows() {
                let id = SpanId::from_slice(spans.value(r))?.0;
                let rank = (arrivals.value(r), h);
                best.entry(id)
                    .and_modify(|b| *b = (*b).min(rank))
                    .or_insert(rank);
            }
        }
    }
    Ok(best)
}

/// The winners of the split traces a search asked about. When adding a trace
/// would take the span entries of all traces past `max_entries`, it is emptied
/// first: that costs reads again later, never a wrong answer.
pub(crate) struct WinnerCache {
    pub(crate) traces: HashMap<TraceId, Earliest>,
    pub(crate) entries: usize,
    pub(crate) max_entries: usize,
}

impl WinnerCache {
    pub(crate) fn new() -> Self {
        Self {
            traces: HashMap::new(),
            entries: 0,
            max_entries: RIVALS_MAX_ENTRIES,
        }
    }

    pub(crate) fn insert(&mut self, trace: TraceId, best: Earliest) {
        if self.entries + best.len() > self.max_entries {
            self.clear();
        }
        self.entries += best.len();
        self.traces.insert(trace, best);
    }

    pub(crate) fn clear(&mut self) {
        self.traces.clear();
        self.entries = 0;
    }

    /// The bytes the cache is charged.
    pub(crate) fn bytes(&self) -> usize {
        self.entries * ENTRY_BYTES + self.traces.len() * TRACE_BYTES
    }
}

/// Decides whether a row of one part is the copy of its span that is shown.
///
/// A span stored in several parts is shown from the row with the smallest
/// `arrival`; among equal values, from the part that is first in the list. A
/// trace that is not in the split map is in one part, which never holds a
/// span twice, so its rows win without a lookup. For a trace that is in the
/// map, the span ids and `arrival` of the trace's rows are read once from
/// every part that holds it (the one being searched included) and the winner
/// of each span id is kept for the rest of the search, so a split trace costs
/// one read per holder however many parts have matching rows in it.
pub(crate) struct Rivals<S> {
    snapshot: S,
    /// The part being searched.
    pub(crate) part: usize,
    /// For each split trace asked about, the smallest `(arrival, part)` of
    /// each of its span ids among all holders.
    pub(crate) cache: WinnerCache,
    /// Reads of a trace in a holder.
    pub(crate) lookups: u64,
}

impl<S: Borrow<Snapshot>> Rivals<S> {
    pub(crate) fn new(snapshot: S) -> Self {
        Self {
            snapshot,
            part: 0,
            cache: WinnerCache::new(),
            lookups: 0,
        }
    }

    /// True if another part holds a copy of the span that wins over this one.
    /// The time range and the query play no part: a copy that does not match
    /// still hides the ones that arrived after it.
    pub(crate) fn beaten(&mut self, trace: TraceId, span: SpanId, arrival: u64) -> Result<bool> {
        let snapshot: &Snapshot = self.snapshot.borrow();
        let Some(holders) = snapshot.vis.split.holders(&trace) else {
            return Ok(false);
        };
        if !self.cache.traces.contains_key(&trace) {
            self.lookups += holders.len() as u64;
            let best = earliest(snapshot, trace, holders)?;
            self.cache.insert(trace, best);
        }
        Ok(self
            .cache
            .traces
            .get(&trace)
            .and_then(|best| best.get(&span.0))
            .is_some_and(|&winner| winner < (arrival, self.part)))
    }

    /// The snapshot the rivals are read from.
    pub(crate) fn snapshot(&self) -> &Snapshot {
        self.snapshot.borrow()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn winners(n: u8) -> Earliest {
        (0..n).map(|i| ([i; 8], (u64::from(i), 0))).collect()
    }

    #[test]
    fn the_winner_cache_is_emptied_when_a_trace_would_pass_its_limit() {
        let mut c = WinnerCache::new();
        c.max_entries = 10;
        c.insert(TraceId([1; 16]), winners(6));
        c.insert(TraceId([2; 16]), winners(4));
        assert_eq!((c.traces.len(), c.entries), (2, 10), "at the limit, kept");
        c.insert(TraceId([3; 16]), winners(1));
        assert_eq!(
            (c.traces.len(), c.entries),
            (1, 1),
            "past it, emptied first"
        );
        assert!(c.traces.contains_key(&TraceId([3; 16])));
        // One trace larger than the whole limit is still kept.
        c.insert(TraceId([4; 16]), winners(12));
        assert_eq!((c.traces.len(), c.entries), (1, 12));
    }
}
