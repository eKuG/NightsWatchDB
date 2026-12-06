//! The scan of the span table.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{FixedSizeBinaryArray, RecordBatch, UInt64Array};
use nwdb_core::{Result, SpanId, TraceId, col, span_schema};
use nwdb_segment::{Scan, ScanOptions};

use super::{ScanLimits, column_positions};
use crate::query::{Snapshot, column};
use crate::rivals::{ENTRY_BYTES, Rivals, TRACE_BYTES, earliest};
use crate::split::gallop;

/// The column read from a part when none is asked for and no row needs
/// de-duplicating: the batches still need their rows counted, and this is a
/// narrow one.
const COUNT_COLUMN: &str = col::START_NS;

/// The columns the scan reads itself to tell the copies of a span apart.
const IDENTITY: [&str; 3] = [col::TRACE_ID, col::SPAN_ID, col::ARRIVAL];

/// What a run of rows kept out of a batch costs to hold, in bytes.
const RUN_BYTES: usize = size_of::<Range<usize>>();

/// What a part costs to hold during the scan: whether it has split traces and
/// where the walk of its trace index is.
const PART_BYTES: usize = 16;

/// What a row group of the part being read costs to hold.
const GROUP_BYTES: usize = size_of::<usize>();

impl Snapshot {
    /// Every span of the snapshot, as batches of the columns `columns`.
    ///
    /// **Visibility.** For every `(trace id, span id)` visible in the snapshot
    /// exactly one row is returned: the copy [`get_trace`](Self::get_trace)
    /// shows for that trace, whether it is in a part, in the buffer being
    /// flushed or in the active buffer, and whatever flush, merge or retention
    /// pass runs meanwhile. Of the copies of a span, the one with the smallest
    /// `arrival` is returned, and among equal values the first in snapshot
    /// order (parts in list order, then the buffer being flushed, then the
    /// active buffer). This is the rule of `get_trace` and
    /// [`search`](Self::search), a merge keeps the same copy, and so it can
    /// differ from what [`list_traces`](Self::list_traces) and
    /// [`aggregate_tokens`](Self::aggregate_tokens) count until the parts are
    /// merged: they count every copy.
    ///
    /// The copies of a span can be in parts of different windows, so no window
    /// is used to find them. A trace that is in one part only has no copy
    /// elsewhere among the parts; for a trace in several (the split map) every
    /// part that holds it is consulted, whatever the time range ruled out,
    /// because a copy outside the range can beat one inside it. A span of a
    /// buffer is looked up in the parts that hold its trace, and is returned
    /// only if no part has a copy that arrived no later than it.
    ///
    /// **Time range.** `from_ns..=to_ns` (both ends inclusive) is a hint on
    /// `start_ns`: every visible span (the winning copy) in it is returned, and
    /// spans outside it may be returned too, so the caller filters again. A
    /// copy that loses is never returned, in the range or not: the range
    /// decides which rows of a part are read, and the winner of each is then
    /// found among all the copies. Parts whose `min_start_ns` or
    /// [`max_start_ns`](nwdb_segment::PartReader::max_start_ns) are outside it
    /// are not read, and neither are row groups whose `start_ns` statistics are
    /// (a group with none is read); the window of a part plays no part. What
    /// is still read for a span that is in range is, for each split trace it
    /// is in, the span ids and `arrival` of the trace's rows in every part
    /// that holds it, in range or not. Buffered spans are not pruned by time.
    /// `i64::MIN..=i64::MAX` scans everything; `from_ns > to_ns` is nothing.
    ///
    /// **Columns.** Names from [`span_schema`](nwdb_core::span_schema), in the
    /// order wanted; each batch has exactly these columns, in this order, with
    /// the types of the schema (the dictionary columns stay dictionary
    /// columns). An unknown or repeated name is [`Error::InvalidArgument`]. An
    /// empty list is allowed: the batches have no column and the right number
    /// of rows. The scan reads `trace_id`, `span_id` and `arrival` itself when
    /// it must tell copies apart, even if they are not asked for, and does not
    /// return them unless they are. `attrs`, `events` and `links` are stored as
    /// references to shared text pieces and are rebuilt to their bytes if, and
    /// only if, they are asked for: a scan that asks for none of them reads no
    /// piece. (`resource` and `scope` are dictionary columns of the part, not
    /// pieces.)
    ///
    /// **Order and size.** No order of rows is promised. A batch holds at most
    /// the rows of the engine's `batch_limits`. Its bytes of values are what
    /// the part reader returns for rows of a part (its bound of
    /// [`BatchLimits::DEFAULT`](nwdb_core::BatchLimits::DEFAULT)) and what a buffered batch holds for buffered
    /// rows, or less (a batch is a slice of one of those). Where copies are
    /// left out a batch is cut in several, each a run of the rows kept, so a
    /// part with many lost copies gives many small batches.
    ///
    /// **Limits.** `limits.stop` is checked before every batch is returned,
    /// before every read, and while the buffer is indexed, so a scan that skips
    /// a lot or indexes a large buffer still stops; a stopped scan returns
    /// [`Error::Unavailable`] once and then ends. The state the scan holds
    /// besides the batch it is producing must fit `limits.state_bytes`, else
    /// [`Error::InvalidArgument`]; it never grows past it. It is, in bytes:
    ///
    /// - always, 16 for each part of the snapshot;
    /// - reading parts: 8 for each row group of the part being read, 16 for
    ///   each run of kept rows of the batch being cut, and the winner cache of
    ///   split traces, 64 for each span id of each trace held and 160 for each
    ///   trace. A trace is read into the cache before its rows are decided and
    ///   is charged first at the most spans its holders' indexes record for it;
    ///   when it would not fit with what is held, the cache is emptied (the
    ///   trace is read again if met again, which costs time, never a wrong
    ///   answer), and if it would not fit alone the scan fails. A trace in one
    ///   part costs nothing;
    /// - reading the buffers, after the cache is dropped: 40 for each buffered
    ///   row (an index of identity and position, sorted, never a set of
    ///   spans seen so far), and for one buffered trace at a time that a part
    ///   holds, 64 for each row of it in those parts and 160. Spans of a trace
    ///   that no part holds cost nothing besides the index.
    ///
    /// So the state is the larger of the two phases, which grows with the
    /// split traces met close together and with the rows buffered, not with the
    /// parts' rows or the spans seen. After any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_spans(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        self.span_scan(from_ns, to_ns, columns, limits)
    }

    /// [`scan_spans`](Self::scan_spans), with the counters of its work.
    pub(crate) fn span_scan(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<SpanScan> {
        let schema = span_schema();
        let positions = column_positions(columns, |n| schema.index_of(n).ok())?;
        let asked: Vec<String> = columns.iter().map(|c| (*c).to_owned()).collect();
        let plain = if asked.is_empty() {
            vec![COUNT_COLUMN.to_owned()]
        } else {
            asked.clone()
        };
        let mut dedup = asked;
        for name in IDENTITY {
            if !dedup.iter().any(|c| c == name) {
                dedup.push(name.to_owned());
            }
        }
        let buffers: Vec<Arc<RecordBatch>> = self
            .vis
            .frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.active.iter())
            .cloned()
            .collect();
        let parts = self.vis.parts.len();
        limits.check_state(parts * PART_BYTES)?;
        // The parts that hold a split trace are the ones whose rows may lose.
        let mut needs_dedup = vec![false; parts];
        for (n, (_, holders)) in self.vis.split.iter().enumerate() {
            if n % 8192 == 0 {
                limits.check_stop()?;
            }
            for &h in holders {
                needs_dedup[h as usize] = true;
            }
        }
        Ok(SpanScan {
            rivals: Rivals::new(self.clone()),
            snap: self,
            from_ns,
            to_ns,
            kept: (0..columns.len()).collect(),
            positions,
            plain,
            dedup,
            limits,
            needs_dedup,
            next_part: 0,
            part: 0,
            scan: None,
            group_bytes: 0,
            cur: None,
            run_bytes: 0,
            buffers,
            indexed: false,
            keep: Vec::new(),
            at: 0,
            buffer_reads: 0,
            stats: SpanScanStats::default(),
            done: from_ns > to_ns,
        })
    }
}

/// What a span scan did, for tests.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SpanScanStats {
    /// Parts ruled out by their start bounds alone.
    pub parts_out_of_range: u64,
    /// Parts whose row groups were listed for reading.
    pub parts_read: u64,
    /// Row groups read, and skipped by their `start_ns` statistics.
    pub row_groups_read: u64,
    pub row_groups_skipped: u64,
    /// Rows read from parts, before lost copies are dropped.
    pub rows_read: u64,
    /// Reads of a trace in a part to find which copy of its spans wins.
    pub rival_reads: u64,
    /// Rows of the buffers that were indexed.
    pub buffered_rows: u64,
}

/// One row of the buffers: what tells its copies apart, and where it is. The
/// derived order is the order of the rule: of one span, the smallest `arrival`,
/// then the first in the buffers.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Held {
    trace: [u8; 16],
    span: [u8; 8],
    arrival: u64,
    batch: u32,
    row: u32,
}

/// Adds `run` to `runs`, in pieces of at most `max` rows.
fn cut(runs: &mut Vec<Range<usize>>, run: Range<usize>, max: usize) {
    let mut at = run.start;
    while at < run.end {
        let end = (at + max).min(run.end);
        runs.push(at..end);
        at = end;
    }
}

/// A batch read from a part and the runs of its rows that are returned.
struct Cur {
    batch: RecordBatch,
    runs: std::vec::IntoIter<Range<usize>>,
}

pub(crate) struct SpanScan {
    snap: Snapshot,
    from_ns: i64,
    to_ns: i64,
    /// The first columns of a part's batch, which are the ones asked for.
    kept: Vec<usize>,
    /// Where each asked column is in the full schema, for buffered batches.
    positions: Vec<usize>,
    /// The names read from a part whose rows need no de-duplication: the asked
    /// columns, or the counting column.
    plain: Vec<String>,
    /// The names read from a part that holds a split trace: the asked columns
    /// and then the ones that tell copies apart that were not asked for.
    dedup: Vec<String>,
    limits: ScanLimits,
    /// For each part, whether it holds a split trace.
    needs_dedup: Vec<bool>,
    rivals: Rivals<Snapshot>,
    next_part: usize,
    /// The part being read, its scan and the bytes of the list of its row
    /// groups.
    part: usize,
    scan: Option<Scan>,
    group_bytes: usize,
    cur: Option<Cur>,
    run_bytes: usize,
    buffers: Vec<Arc<RecordBatch>>,
    /// Whether the buffers were indexed, and the rows that are returned, in
    /// buffer order, with how many were returned.
    indexed: bool,
    keep: Vec<Held>,
    at: usize,
    /// Reads of a trace in a part for a buffered span.
    buffer_reads: u64,
    stats: SpanScanStats,
    done: bool,
}

impl SpanScan {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn stats(&self) -> SpanScanStats {
        SpanScanStats {
            rival_reads: self.rivals.lookups + self.buffer_reads,
            ..self.stats
        }
    }

    /// What the scan holds while it reads parts, with `extra` bytes more.
    fn state(&self, extra: usize) -> usize {
        self.snap.vis.parts.len() * PART_BYTES
            + self.group_bytes
            + self.run_bytes
            + self.rivals.cache.bytes()
            + extra
    }

    /// Makes room in the winner cache for the trace of a row, which is about to
    /// be read into it, or fails if it cannot fit even alone.
    fn make_room(&mut self, trace: TraceId) -> Result<()> {
        let snap = self.rivals.snapshot();
        let Some(holders) = snap.vis.split.holders(&trace) else {
            return Ok(());
        };
        if self.rivals.cache.traces.contains_key(&trace) {
            return Ok(());
        }
        let rows: usize = holders
            .iter()
            .map(|&h| {
                snap.vis.parts[h as usize]
                    .reader
                    .find_trace(trace)
                    .map_or(0, |e| e.row_count as usize)
            })
            .sum();
        let cost = rows.saturating_mul(ENTRY_BYTES).saturating_add(TRACE_BYTES);
        let cached = self.rivals.cache.bytes();
        self.limits.check_state(self.state(cost) - cached)?;
        if self.state(cost) > self.limits.state_bytes {
            self.rivals.cache.clear();
        }
        // The read that follows can be a long one.
        self.limits.check_stop()
    }

    /// Starts the next part, or skips it if its start bounds rule it out.
    fn open_part(&mut self) -> Result<()> {
        let i = self.next_part;
        self.next_part += 1;
        let live = &self.snap.vis.parts[i];
        if live.meta.min_start_ns > self.to_ns || live.reader.max_start_ns()? < self.from_ns {
            self.stats.parts_out_of_range += 1;
            return Ok(());
        }
        let names = if self.needs_dedup[i] {
            &self.dedup
        } else {
            &self.plain
        };
        let scan = live.reader.scan(ScanOptions {
            projection: Some(names.clone()),
            start_ns_min: Some(self.from_ns),
            start_ns_max: Some(self.to_ns),
        })?;
        self.group_bytes = scan.row_groups_read() * GROUP_BYTES;
        self.limits.check_state(self.state(0))?;
        self.stats.parts_read += 1;
        self.stats.row_groups_read += scan.row_groups_read() as u64;
        self.stats.row_groups_skipped += scan.row_groups_skipped() as u64;
        self.part = i;
        self.rivals.part = i;
        self.scan = Some(scan);
        Ok(())
    }

    /// Finds the runs of rows of a batch of the current part that are returned.
    fn take_part_batch(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        self.stats.rows_read += rows as u64;
        let max = self.snap.limits.max_rows.max(1);
        let mut runs = Vec::new();
        if !self.needs_dedup[self.part] {
            cut(&mut runs, 0..rows, max);
        } else {
            let traces: &FixedSizeBinaryArray = column(&batch, col::TRACE_ID)?;
            let spans: &FixedSizeBinaryArray = column(&batch, col::SPAN_ID)?;
            let arrivals: &UInt64Array = column(&batch, col::ARRIVAL)?;
            let mut start = None;
            for r in 0..rows {
                if r % 4096 == 0 {
                    self.limits.check_stop()?;
                }
                let trace = TraceId::from_slice(traces.value(r))?;
                let span = SpanId::from_slice(spans.value(r))?;
                self.make_room(trace)?;
                if self.rivals.beaten(trace, span, arrivals.value(r))? {
                    if let Some(s) = start.take() {
                        cut(&mut runs, s..r, max);
                    }
                } else if start.is_none() {
                    start = Some(r);
                }
            }
            if let Some(s) = start {
                cut(&mut runs, s..rows, max);
            }
        }
        self.run_bytes = runs.len() * RUN_BYTES;
        self.limits.check_state(self.state(0))?;
        self.cur = Some(Cur {
            batch,
            runs: runs.into_iter(),
        });
        Ok(())
    }

    /// Finds, among the rows of the buffers, the ones that are returned: one
    /// of each span, the first by the rule, unless a part has a copy that
    /// wins over it.
    fn index_buffers(&mut self) -> Result<()> {
        self.indexed = true;
        self.rivals.cache.clear();
        self.run_bytes = 0;
        self.group_bytes = 0;
        let rows: usize = self.buffers.iter().map(|b| b.num_rows()).sum();
        self.stats.buffered_rows = rows as u64;
        let base = self.snap.vis.parts.len() * PART_BYTES + rows * size_of::<Held>();
        self.limits.check_state(base)?;
        let mut held: Vec<Held> = Vec::with_capacity(rows);
        for (b, batch) in self.buffers.iter().enumerate() {
            self.limits.check_stop()?;
            let traces: &FixedSizeBinaryArray = column(batch, col::TRACE_ID)?;
            let spans: &FixedSizeBinaryArray = column(batch, col::SPAN_ID)?;
            let arrivals: &UInt64Array = column(batch, col::ARRIVAL)?;
            for row in 0..batch.num_rows() {
                held.push(Held {
                    trace: TraceId::from_slice(traces.value(row))?.0,
                    span: SpanId::from_slice(spans.value(row))?.0,
                    arrival: arrivals.value(row),
                    batch: b as u32,
                    row: row as u32,
                });
            }
        }
        self.limits.check_stop()?;
        held.sort_unstable();
        self.limits.check_stop()?;

        let snap = self.snap.clone();
        let parts = &snap.vis.parts;
        // Traces come in ascending order, so the walk of each part's index
        // only moves forward.
        let mut cursors = vec![0usize; parts.len()];
        let (mut out, mut i) = (0usize, 0usize);
        while i < held.len() {
            self.limits.check_stop()?;
            let trace = TraceId(held[i].trace);
            let mut j = i + 1;
            while j < held.len() && held[j].trace == held[i].trace {
                j += 1;
            }
            let mut one = [0u32; 1];
            let holders: &[u32] = match snap.vis.split.holders(&trace) {
                Some(h) => h,
                None => {
                    // A trace that is not split is in at most one part.
                    let mut n = 0;
                    for (p, part) in parts.iter().enumerate() {
                        let entries = part.reader.trace_entries();
                        cursors[p] = gallop(entries, cursors[p], trace);
                        if entries.get(cursors[p]).is_some_and(|e| e.trace_id == trace) {
                            one[0] = p as u32;
                            n = 1;
                            break;
                        }
                    }
                    &one[..n]
                }
            };
            let best = if holders.is_empty() {
                None
            } else {
                let held_rows: usize = holders
                    .iter()
                    .map(|&h| {
                        parts[h as usize]
                            .reader
                            .find_trace(trace)
                            .map_or(0, |e| e.row_count as usize)
                    })
                    .sum();
                let cost = held_rows
                    .saturating_mul(ENTRY_BYTES)
                    .saturating_add(TRACE_BYTES);
                self.limits.check_state(base.saturating_add(cost))?;
                self.buffer_reads += holders.len() as u64;
                Some(earliest(&snap, trace, holders)?)
            };
            let mut previous: Option<[u8; 8]> = None;
            for k in i..j {
                let h = held[k];
                let first = previous != Some(h.span);
                previous = Some(h.span);
                // A part's copy wins unless the buffered one arrived before it.
                let beaten = best
                    .as_ref()
                    .and_then(|b| b.get(&h.span))
                    .is_some_and(|&(arrival, _)| arrival <= h.arrival);
                if first && !beaten {
                    held[out] = h;
                    out += 1;
                }
            }
            i = j;
        }
        held.truncate(out);
        held.sort_unstable_by_key(|h| (h.batch, h.row));
        self.keep = held;
        Ok(())
    }

    /// The next run of consecutive returned rows of one buffered batch.
    fn next_buffered_run(&mut self) -> Result<Option<RecordBatch>> {
        let Some(&first) = self.keep.get(self.at) else {
            return Ok(None);
        };
        let most = self.at.saturating_add(self.snap.limits.max_rows.max(1));
        let mut end = self.at + 1;
        while end < self.keep.len()
            && end < most
            && self.keep[end].batch == first.batch
            && self.keep[end].row == self.keep[end - 1].row + 1
        {
            end += 1;
        }
        let rows = end - self.at;
        self.at = end;
        let batch = &self.buffers[first.batch as usize];
        Ok(Some(
            batch
                .slice(first.row as usize, rows)
                .project(&self.positions)?,
        ))
    }

    /// Moves forward until a batch is ready or nothing is left.
    fn step(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            self.limits.check_stop()?;
            if let Some(cur) = &mut self.cur {
                if let Some(r) = cur.runs.next() {
                    return Ok(Some(cur.batch.slice(r.start, r.len()).project(&self.kept)?));
                }
                self.cur = None;
                self.run_bytes = 0;
            } else if let Some(scan) = &mut self.scan {
                match scan.next() {
                    Some(batch) => self.take_part_batch(batch?)?,
                    None => {
                        self.scan = None;
                        self.group_bytes = 0;
                    }
                }
            } else if self.next_part < self.snap.vis.parts.len() {
                self.open_part()?;
            } else if !self.indexed {
                self.index_buffers()?;
            } else {
                return self.next_buffered_run();
            }
        }
    }
}

impl Iterator for SpanScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.step() {
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
            Ok(next) => {
                self.done = next.is_none();
                next.map(Ok)
            }
        }
    }
}
