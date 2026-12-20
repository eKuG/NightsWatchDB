//! The walk of whole traces: every trace that starts in a time range, with all
//! its spans, one copy of each, as Arrow rows.
//!
//! The README of this crate ("Whole traces") states the rules. This file knows
//! nothing about what the spans mean: it takes column names and hands out
//! batches and `(batch, row)` pairs.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use arrow_array::{Array, FixedSizeBinaryArray, Int64Array, RecordBatch, UInt64Array};
use nwdb_core::{Error, Result, SpanColumns, SpanId, TraceId, col, span_schema};
use nwdb_segment::{ScanOptions, TraceEntry};

use crate::ScanLimits;
use crate::engine::LivePart;
use crate::query::{Snapshot, column};
use crate::rivals::{ENTRY_BYTES, TRACE_BYTES};
use crate::rows::{Entry, Grouped, group_traces_where, grouping_bytes_of, sort_checked};
use crate::scan::column_positions;
use crate::split::{SplitMap, gallop};

/// Nanoseconds in a minute, the grain at which a cap moves the covered range.
const MINUTE_NS: i64 = 60_000_000_000;

/// What the walk holds for each part of the snapshot, as `scan_spans` charges.
const PART_BYTES: usize = 16;

/// What the walk holds for each row group of the part being read.
const GROUP_BYTES: usize = size_of::<usize>();

/// What the walk holds for each minute of the plan.
const MINUTE_BYTES: usize = 64;

/// Entries between two looks at the stop flag while the plan is made.
const CHECK_EVERY: usize = 8_192;

/// The columns the walk reads itself to tell the copies of a span apart and to
/// find the end of a trace in a part.
const IDENTITY: [&str; 3] = [col::TRACE_ID, col::SPAN_ID, col::ARRIVAL];

/// Caps of a whole-trace walk. The span and split read caps and the plan of
/// the evicted read cap are checked from memory before any read; the evicted
/// read cap is checked again as the reads are made.
#[derive(Clone, Debug)]
pub struct WholeLimits {
    /// The stop flag, and the bytes of state the walk may hold for the
    /// grouping of the buffers and for the trace in hand, the bytes of its
    /// rows included.
    pub scan: ScanLimits,
    /// Spans of the traces walked.
    pub max_spans: u64,
    /// Reads of a trace from a part other than the one that emits it.
    pub max_split_reads: u64,
    /// Of those, reads from parts that are off the disk.
    pub max_evicted_reads: u64,
    /// A trace with more spans than this, or whose rows pass the state limit,
    /// is skipped and counted.
    pub max_trace_spans: u32,
}

/// What a walk did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WholeStats {
    /// `from_ns`, unless a cap moved it later (to a minute boundary).
    pub covered_from_ns: i64,
    /// Traces handed out.
    pub traces: u64,
    /// Spans handed out.
    pub spans: u64,
    /// Traces put together from more than one source (parts or the buffer).
    pub split_traces: u64,
    /// Reads of a trace from a part other than its emitter (for a buffered
    /// trace, every part that holds it).
    pub split_reads: u64,
    /// Of those, reads from parts that were off the disk.
    pub evicted_reads: u64,
    /// Copies of a span left out.
    pub duplicates_dropped: u64,
    /// Traces over `max_trace_spans` or over the state limit in bytes,
    /// skipped.
    pub traces_over_cap: u64,
    /// Spans, by the indexes, of those traces.
    pub spans_in_traces_over_cap: u64,
}

/// One whole trace: the winning copy of each span.
pub struct WholeTrace<'a> {
    /// The trace.
    pub trace_id: TraceId,
    /// The asked columns, in the order asked.
    pub batches: &'a [RecordBatch],
    /// `(batch, row)`, one per span id, in no promised order.
    pub rows: &'a [(u32, u32)],
}

impl Snapshot {
    /// Calls `each` once for every trace whose earliest span start, over every
    /// part and buffer that holds it, is in `[covered_from, to_ns)`, with all
    /// its spans, one copy of each (see the README, "Whole traces").
    ///
    /// Errors: [`Error::InvalidArgument`] for an unknown or repeated column,
    /// state over `limits.scan.state_bytes`, or a single minute over a cap;
    /// [`Error::Unavailable`] when stopped, or when a part left the disk
    /// during the walk and its read would pass `max_evicted_reads`; whatever `each` returns; the error
    /// of a damaged or unavailable part, as `scan_spans` gives it.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn whole_traces(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: &WholeLimits,
        each: impl FnMut(&WholeTrace<'_>) -> Result<()>,
    ) -> Result<WholeStats> {
        let schema = span_schema();
        let positions = column_positions(columns, |n| schema.index_of(n).ok())?;
        let mut names: Vec<String> = columns.iter().map(|c| (*c).to_owned()).collect();
        let mut internal = positions;
        for name in IDENTITY {
            if !names.iter().any(|n| n == name) {
                names.push(name.to_owned());
                internal.push(
                    schema
                        .index_of(name)
                        .map_err(|_| Error::corrupt(format!("the schema has no `{name}`")))?,
                );
            }
        }
        let mut stats = WholeStats {
            covered_from_ns: from_ns,
            ..WholeStats::default()
        };
        if from_ns >= to_ns {
            return Ok(stats);
        }
        limits.scan.check_stop()?;

        // Keep what the parts phase needs; the rest of the snapshot, the
        // buffers included, goes once the buffer phase is done.
        let Snapshot { vis, .. } = self;
        let buffers: Vec<Arc<RecordBatch>> = vis
            .frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(vis.active.iter())
            .cloned()
            .collect();
        let parts = vis.parts.clone();
        let split = vis.split.clone();
        drop(vis);

        let mut walk = Walk {
            parts: &parts,
            split: &split,
            limits,
            names,
            kept: (0..columns.len()).collect(),
            to_ns,
            stats: &mut stats,
            each,
        };
        walk.parts_bytes()?;
        let buffer = Buffer::build(&parts, &split, &limits.scan, to_ns, buffers, &internal)?;
        let ids: Vec<TraceId> = buffer.traces.iter().map(|t| t.id).collect();
        let plan = walk.plan(&buffer, &ids, from_ns)?;
        let covered = choose(&plan, from_ns, limits)?;
        walk.stats.covered_from_ns = covered;
        walk.buffer_phase(buffer, covered)?;
        walk.part_phase(&ids, covered)?;
        drop(walk);
        Ok(stats)
    }

    /// For tests: weak references to the first column of each batch of the
    /// buffers of this snapshot (the one being flushed and the active one).
    /// The walk keeps the columns it reads, not the buffered batches, so this
    /// is what shows whether it still holds buffered data.
    #[doc(hidden)]
    pub fn buffer_refs(&self) -> Vec<Weak<dyn Array>> {
        self.vis
            .frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.active.iter())
            .map(|b| Arc::downgrade(b.column(0)))
            .collect()
    }
}

/// The totals of the traces of one minute of trace start, from memory.
#[derive(Clone, Copy, Default)]
struct Totals {
    spans: u64,
    split: u64,
    evicted: u64,
}

impl Totals {
    fn add(&mut self, o: Totals) {
        self.spans = self.spans.saturating_add(o.spans);
        self.split = self.split.saturating_add(o.split);
        self.evicted = self.evicted.saturating_add(o.evicted);
    }

    fn fits(&self, l: &WholeLimits) -> bool {
        self.spans <= l.max_spans
            && self.split <= l.max_split_reads
            && self.evicted <= l.max_evicted_reads
    }
}

fn minute_of(ns: i64) -> i64 {
    ns.div_euclid(MINUTE_NS)
}

/// The earliest minute boundary from which the totals fit the caps. The
/// minutes are taken newest first; the walk covers from the oldest minute
/// that still fits.
fn choose(plan: &BTreeMap<i64, Totals>, from_ns: i64, l: &WholeLimits) -> Result<i64> {
    let mut sum = Totals::default();
    for (n, (&minute, t)) in plan.iter().rev().enumerate() {
        let mut next = sum;
        next.add(*t);
        if !next.fits(l) {
            if n == 0 {
                return Err(Error::invalid_argument(format!(
                    "the newest minute alone holds {} spans, {} split reads and {} evicted \
                     reads, over the caps of {}, {} and {}; narrow the range",
                    t.spans,
                    t.split,
                    t.evicted,
                    l.max_spans,
                    l.max_split_reads,
                    l.max_evicted_reads
                )));
            }
            let boundary = minute.saturating_add(1).saturating_mul(MINUTE_NS);
            return Ok(boundary.max(from_ns));
        }
        sum = next;
    }
    Ok(from_ns)
}

/// What deciding whether a part emits one of its traces gave.
enum Verdict {
    /// Not this part's, or out of range, or emitted from the buffer.
    Skip,
    /// This part's, but over `max_trace_spans`: `rows` spans by the indexes.
    Over(u64),
    Emit(Emit),
}

struct Emit {
    /// Spans of the trace by the indexes of every holder.
    rows: u64,
    /// The other parts that hold the trace.
    others: Vec<u32>,
}

/// A trace of the buffers.
struct BufTrace {
    id: TraceId,
    /// Its rows are `entries[from..to]` of the grouping.
    from: usize,
    to: usize,
    /// The smallest start of the trace over the buffers and its parts.
    start: i64,
    /// Spans by the buffers and the indexes of the parts.
    rows: u64,
    /// Rows of the trace in the buffers before copies were dropped.
    raw: u64,
    holders: Vec<u32>,
}

/// The grouped buffers: only the traces that can start before the range ends.
struct Buffer {
    /// The buffered batches cut to the walk's columns.
    batches: Vec<RecordBatch>,
    grouped: Grouped,
    /// Sorted by trace id.
    traces: Vec<BufTrace>,
    /// Copies dropped inside the buffers, for the traces that lost some.
    dropped: HashMap<TraceId, u64>,
}

impl Buffer {
    /// Two passes. The first holds a (trace id, start) pair for each buffered
    /// row, and then, for each distinct trace, its earliest start and its row
    /// count. A trace whose earliest start over the buffers and its parts is
    /// not before `to_ns` is not in the range, whatever dropping copies does
    /// to its start, so only the rows of the other traces are grouped.
    fn build(
        parts: &[Arc<LivePart>],
        split: &SplitMap,
        limits: &ScanLimits,
        to_ns: i64,
        buffers: Vec<Arc<RecordBatch>>,
        internal: &[usize],
    ) -> Result<Self> {
        let base = parts.len() * PART_BYTES;
        let cols = buffers
            .iter()
            .map(|b| SpanColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;
        // The first pass: one (trace id, start) pair for each buffered row,
        // sorted, then one pair and one row count for each distinct trace.
        // That is 24 bytes a row, twice while the sort merges.
        let total: usize = buffers.iter().map(|b| b.num_rows()).sum();
        let pair = size_of::<(TraceId, i64)>();
        let merging = if total > CHECK_EVERY { 2 } else { 1 };
        limits.check_state(base.saturating_add(total.saturating_mul(merging * pair)))?;
        let mut firsts: Vec<(TraceId, i64)> = Vec::with_capacity(total);
        for b in &buffers {
            limits.check_stop()?;
            let ids: &FixedSizeBinaryArray = column(b, col::TRACE_ID)?;
            let starts: &Int64Array = column(b, col::START_NS)?;
            for r in 0..ids.len() {
                firsts.push((TraceId::from_slice(ids.value(r))?, starts.value(r)));
            }
        }
        let mut check = || limits.check_stop();
        sort_checked(&mut firsts, |a, b| a.cmp(b), &mut Some(&mut check))?;
        let mut counts: Vec<u64> = Vec::new();
        let mut distinct = 0usize;
        for i in 0..firsts.len() {
            if distinct > 0 && firsts[distinct - 1].0 == firsts[i].0 {
                counts[distinct - 1] += 1;
            } else {
                firsts[distinct] = firsts[i];
                counts.push(1);
                distinct += 1;
            }
        }
        firsts.truncate(distinct);

        // The traces that can be in range, in id order, each with the parts
        // that hold it: the split map's, or the one part whose index has it,
        // found by a walk forward over the sorted indexes.
        let mut cursors = vec![0usize; parts.len()];
        let mut traces: Vec<BufTrace> = Vec::new();
        for (n, &(id, first)) in firsts.iter().enumerate() {
            if n.is_multiple_of(CHECK_EVERY) {
                limits.check_stop()?;
                limits.check_state(
                    base + distinct * (pair + size_of::<u64>())
                        + traces.len() * (size_of::<BufTrace>() + 16 + 56),
                )?;
            }
            let raw = counts[n];
            let holders: Vec<u32> = match split.holders(&id) {
                Some(h) => h.to_vec(),
                None => {
                    let mut found = Vec::new();
                    for (p, part) in parts.iter().enumerate() {
                        let entries = part.reader.trace_entries();
                        cursors[p] = gallop(entries, cursors[p], id);
                        if entries.get(cursors[p]).is_some_and(|e| e.trace_id == id) {
                            found.push(p as u32);
                            break;
                        }
                    }
                    found
                }
            };
            let mut start = i64::MAX;
            let mut spans = 0u64;
            for &h in &holders {
                let e = entry_of(parts, h as usize, id)?;
                start = start.min(e.start_ns);
                spans += u64::from(e.row_count);
            }
            if start.min(first) < to_ns {
                traces.push(BufTrace {
                    id,
                    from: 0,
                    to: 0,
                    start,
                    rows: spans,
                    raw,
                    holders,
                });
            }
        }
        drop((firsts, counts));

        let raw_rows: u64 = traces.iter().map(|t| t.raw).sum();
        let kept = usize::try_from(raw_rows).unwrap_or(usize::MAX);
        limits.check_state(
            base.saturating_add(traces.len().saturating_mul(size_of::<BufTrace>() + 16 + 56))
                .saturating_add(grouping_bytes_of(kept, traces.len())),
        )?;
        let mut check = || limits.check_stop();
        let grouped = group_traces_where(
            &cols,
            Some(&mut check),
            |t| traces.binary_search_by_key(t, |b| b.id.0).is_ok(),
            kept,
        )?;
        drop(cols);
        let batches = buffers
            .iter()
            .map(|b| b.project(internal).map_err(Error::from))
            .collect::<Result<Vec<_>>>()?;

        // A copy dropped by the grouping is counted for the trace that lost
        // it.
        let mut dropped = HashMap::new();
        for r in &grouped.traces {
            let Ok(i) = traces.binary_search_by_key(&r.trace_id, |b| b.id) else {
                return Err(Error::corrupt("the grouping made a trace nobody asked for"));
            };
            let t = &mut traces[i];
            let kept = (r.to - r.from) as u64;
            t.from = r.from;
            t.to = r.to;
            t.start = t.start.min(r.start_ns);
            t.rows += kept;
            if t.raw > kept {
                dropped.insert(t.id, t.raw - kept);
            }
        }
        // Every trace asked for has a row; one that has none (a start in the
        // parts only is impossible here) would hold an empty range.
        Ok(Self {
            batches,
            grouped,
            traces,
            dropped,
        })
    }
}

struct Walk<'a, F> {
    parts: &'a [Arc<LivePart>],
    split: &'a SplitMap,
    limits: &'a WholeLimits,
    /// The columns read: the asked ones, then the ones that tell copies apart.
    names: Vec<String>,
    /// The positions of the asked columns in `names`.
    kept: Vec<usize>,
    to_ns: i64,
    stats: &'a mut WholeStats,
    each: F,
}

/// The trace in hand in a part scan.
struct Cur {
    id: TraceId,
    emit: Emit,
    pieces: Vec<RecordBatch>,
    /// Bytes of the pieces held, and the same of the holders read, so far.
    bytes: usize,
    /// The bytes passed the limit: the pieces were dropped, the rest is
    /// skipped, and the trace is counted with those over the cap.
    over: bool,
}

/// The bytes a piece of `len` rows of `batch` stands for.
fn piece_bytes(batch: &RecordBatch, len: usize) -> usize {
    (batch.get_array_memory_size() as u128 * len as u128 / batch.num_rows().max(1) as u128) as usize
}

fn batches_bytes(b: &[RecordBatch]) -> usize {
    b.iter().map(RecordBatch::get_array_memory_size).sum()
}

/// The index entry of `id` in part `p`, which must hold it.
fn entry_of(parts: &[Arc<LivePart>], p: usize, id: TraceId) -> Result<TraceEntry> {
    parts[p].reader.find_trace(id).ok_or_else(|| {
        Error::corrupt("a trace is in the split map or a part list but not in the index")
    })
}

impl<F: FnMut(&WholeTrace<'_>) -> Result<()>> Walk<'_, F> {
    fn parts_bytes(&self) -> Result<()> {
        self.limits.scan.check_state(self.parts.len() * PART_BYTES)
    }

    /// Decides, from memory, whether part `p` emits the trace of `e`, with the
    /// range `[lo, to)`.
    fn classify(&self, buffered: &[TraceId], p: usize, e: &TraceEntry, lo: i64) -> Result<Verdict> {
        if e.start_ns < lo || e.start_ns >= self.to_ns {
            return Ok(Verdict::Skip);
        }
        // A buffered trace is emitted from the buffer.
        if buffered.binary_search(&e.trace_id).is_ok() {
            return Ok(Verdict::Skip);
        }
        let mut rows = u64::from(e.row_count);
        let mut others = Vec::new();
        if let Some(holders) = self.split.holders(&e.trace_id) {
            // The holder with the earliest start emits it, the lowest part on
            // a tie (the rule of `scan_traces`).
            let mut best = (e.start_ns, p);
            rows = 0;
            for &h in holders {
                let he = entry_of(self.parts, h as usize, e.trace_id)?;
                rows += u64::from(he.row_count);
                best = best.min((he.start_ns, h as usize));
                if h as usize != p {
                    others.push(h);
                }
            }
            if best.1 != p {
                return Ok(Verdict::Skip);
            }
        }
        if rows > u64::from(self.limits.max_trace_spans) {
            return Ok(Verdict::Over(rows));
        }
        Ok(Verdict::Emit(Emit { rows, others }))
    }

    fn evicted(&self, holders: &[u32]) -> u64 {
        holders
            .iter()
            .filter(|&&h| self.parts[h as usize].is_evicted())
            .count() as u64
    }

    /// Adds `t` to the plan's `minute`, charging a new minute before it is
    /// allocated.
    fn bump(&self, plan: &mut BTreeMap<i64, Totals>, minute: i64, t: Totals) -> Result<()> {
        if !plan.contains_key(&minute) {
            self.limits
                .scan
                .check_state(self.parts.len() * PART_BYTES + (plan.len() + 1) * MINUTE_BYTES)?;
        }
        plan.entry(minute).or_default().add(t);
        Ok(())
    }

    /// The spans, split reads and evicted reads of each minute of trace
    /// start, in memory only.
    fn plan(
        &self,
        buffer: &Buffer,
        ids: &[TraceId],
        from_ns: i64,
    ) -> Result<BTreeMap<i64, Totals>> {
        let stop = &self.limits.scan;
        let mut plan: BTreeMap<i64, Totals> = BTreeMap::new();
        for t in &buffer.traces {
            if t.start < from_ns
                || t.start >= self.to_ns
                || t.rows > u64::from(self.limits.max_trace_spans)
            {
                continue;
            }
            self.bump(
                &mut plan,
                minute_of(t.start),
                Totals {
                    spans: t.rows,
                    split: t.holders.len() as u64,
                    evicted: self.evicted(&t.holders),
                },
            )?;
        }
        let mut seen = 0usize;
        for (p, part) in self.parts.iter().enumerate() {
            if part.meta.min_start_ns >= self.to_ns || part.reader.max_start_ns()? < from_ns {
                continue;
            }
            for e in part.reader.trace_entries() {
                seen += 1;
                if seen.is_multiple_of(CHECK_EVERY) {
                    stop.check_stop()?;
                }
                if let Verdict::Emit(em) = self.classify(ids, p, e, from_ns)? {
                    self.bump(
                        &mut plan,
                        minute_of(e.start_ns),
                        Totals {
                            spans: em.rows,
                            split: em.others.len() as u64,
                            evicted: self.evicted(&em.others),
                        },
                    )?;
                }
            }
        }
        stop.check_state(self.parts.len() * PART_BYTES + plan.len() * MINUTE_BYTES)?;
        Ok(plan)
    }

    /// The traces of the buffers, each put together with its parts' rows.
    /// Consumes the buffer: nothing of it is held afterwards.
    fn buffer_phase(&mut self, buffer: Buffer, covered: i64) -> Result<()> {
        let base = self.parts.len() * PART_BYTES;
        for t in &buffer.traces {
            if t.start < covered || t.start >= self.to_ns {
                continue;
            }
            self.limits.scan.check_stop()?;
            if t.rows > u64::from(self.limits.max_trace_spans) {
                self.stats.traces_over_cap += 1;
                self.stats.spans_in_traces_over_cap += t.rows;
                continue;
            }
            self.charge(base, t.rows)?;
            let mut sources = Vec::with_capacity(t.holders.len());
            let mut held = 0usize;
            for &h in &t.holders {
                let got = self.read_holder(h as usize, t.id)?;
                held = held.saturating_add(batches_bytes(&got));
                sources.push((h as usize, got));
                if self.bytes_over(base, t.rows, held) {
                    break;
                }
            }
            if self.bytes_over(base, t.rows, held) {
                self.stats.traces_over_cap += 1;
                self.stats.spans_in_traces_over_cap += t.rows;
                continue;
            }
            self.stats.duplicates_dropped += buffer.dropped.get(&t.id).copied().unwrap_or(0);
            let rows = &buffer.grouped.entries[t.from..t.to];
            self.assemble(t.id, sources, Some((&buffer.batches, rows)))?;
        }
        Ok(())
    }

    /// The parts, in list order; a trace is emitted by its earliest holder.
    fn part_phase(&mut self, buffered: &[TraceId], covered: i64) -> Result<()> {
        let parts = self.parts;
        for (p, part) in parts.iter().enumerate() {
            if part.meta.min_start_ns >= self.to_ns || part.reader.max_start_ns()? < covered {
                continue;
            }
            self.limits.scan.check_stop()?;
            // Only the lower bound prunes: a trace that starts just before
            // the end of the range keeps its later spans in later groups.
            let scan = part.reader.scan(ScanOptions {
                projection: Some(self.names.clone()),
                start_ns_min: Some(covered),
                start_ns_max: None,
            })?;
            let base = parts.len() * PART_BYTES + scan.row_groups_read() * GROUP_BYTES;
            self.limits.scan.check_state(base)?;
            let mut cur: Option<Cur> = None;
            let mut skipping: Option<TraceId> = None;
            'part: for batch in scan {
                let batch = batch?;
                self.limits.scan.check_stop()?;
                let ids: &FixedSizeBinaryArray = column(&batch, col::TRACE_ID)?;
                let n = batch.num_rows();
                let mut r = 0;
                while r < n {
                    let id = TraceId::from_slice(ids.value(r))?;
                    let mut end = r + 1;
                    while end < n && ids.value(end) == ids.value(r) {
                        end += 1;
                    }
                    if cur.as_ref().is_some_and(|c| c.id == id) {
                        if let Some(c) = &mut cur {
                            self.hold(base, c, &batch, r, end - r);
                        }
                    } else if skipping != Some(id) {
                        if let Some(c) = cur.take() {
                            self.finish(p, c, base)?;
                        }
                        skipping = Some(id);
                        self.limits.scan.check_stop()?;
                        let e = entry_of(parts, p, id)?;
                        // Traces are in order of their start in the part.
                        if e.start_ns >= self.to_ns {
                            break 'part;
                        }
                        match self.classify(buffered, p, &e, covered)? {
                            Verdict::Skip => {}
                            Verdict::Over(rows) => {
                                self.stats.traces_over_cap += 1;
                                self.stats.spans_in_traces_over_cap += rows;
                            }
                            Verdict::Emit(emit) => {
                                skipping = None;
                                let mut c = Cur {
                                    id,
                                    emit,
                                    pieces: Vec::new(),
                                    bytes: 0,
                                    over: false,
                                };
                                self.hold(base, &mut c, &batch, r, end - r);
                                cur = Some(c);
                            }
                        }
                    }
                    r = end;
                }
            }
            if let Some(c) = cur.take() {
                self.finish(p, c, base)?;
            }
        }
        Ok(())
    }

    /// Puts together and hands out a trace that part `p` emits.
    fn finish(&mut self, p: usize, c: Cur, base: usize) -> Result<()> {
        self.charge(base, c.emit.rows)?;
        let rows = c.emit.rows;
        let mut over = c.over;
        let mut held = c.bytes;
        let mut sources = vec![(p, c.pieces)];
        for &h in &c.emit.others {
            if over {
                break;
            }
            let got = self.read_holder(h as usize, c.id)?;
            held = held.saturating_add(batches_bytes(&got));
            over = self.bytes_over(base, rows, held);
            sources.push((h as usize, got));
        }
        if over {
            self.stats.traces_over_cap += 1;
            self.stats.spans_in_traces_over_cap += rows;
            return Ok(());
        }
        sources.sort_by_key(|(rank, _)| *rank);
        self.assemble(c.id, sources, None)
    }

    /// Adds `len` rows of `batch` from `at` to the trace in hand, or drops
    /// what it holds when its bytes pass the limit.
    fn hold(&self, base: usize, c: &mut Cur, batch: &RecordBatch, at: usize, len: usize) {
        if c.over {
            return;
        }
        c.bytes = c.bytes.saturating_add(piece_bytes(batch, len));
        if self.bytes_over(base, c.emit.rows, c.bytes) {
            c.over = true;
            c.pieces = Vec::new();
        } else {
            c.pieces.push(batch.slice(at, len));
        }
    }

    /// Whether `bytes` of rows held for one trace of `rows` spans, with what
    /// the walk holds besides, pass the state limit.
    fn bytes_over(&self, base: usize, rows: u64, bytes: usize) -> bool {
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        self.limits
            .scan
            .check_state(
                base.saturating_add(rows.saturating_mul(ENTRY_BYTES))
                    .saturating_add(TRACE_BYTES)
                    .saturating_add(bytes),
            )
            .is_err()
    }

    fn charge(&self, base: usize, rows: u64) -> Result<()> {
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        self.limits.scan.check_state(
            base.saturating_add(rows.saturating_mul(ENTRY_BYTES))
                .saturating_add(TRACE_BYTES),
        )
    }

    /// Reads a trace from a part other than its emitter.
    fn read_holder(&mut self, h: usize, id: TraceId) -> Result<Vec<RecordBatch>> {
        self.limits.scan.check_stop()?;
        let names: Vec<&str> = self.names.iter().map(String::as_str).collect();
        let part = &self.parts[h];
        // The plan counted these from memory; a part can leave the disk after
        // that, so the cap holds at read time too.
        if part.is_evicted() {
            if self.stats.evicted_reads >= self.limits.max_evicted_reads {
                return Err(Error::unavailable(format!(
                    "parts left the disk during the walk: more than {} reads from parts that \
                     are off the disk; try again",
                    self.limits.max_evicted_reads
                )));
            }
            self.stats.evicted_reads += 1;
        }
        let got = part.reader.read_trace(id, Some(&names))?;
        self.stats.split_reads += 1;
        got.ok_or_else(|| Error::corrupt("a part's index has a trace its reader does not"))
    }

    /// Picks the winning copy of each span of a trace from its sources (parts
    /// in list order, each with its batches), then the buffered rows of spans
    /// no part has, and hands the trace out.
    fn assemble(
        &mut self,
        id: TraceId,
        sources: Vec<(usize, Vec<RecordBatch>)>,
        buffered: Option<(&[RecordBatch], &[Entry])>,
    ) -> Result<()> {
        let mut out: Vec<RecordBatch> = Vec::new();
        let mut rows: Vec<(u32, u32)> = Vec::new();
        let mut copies = 0u64;
        if sources.len() == 1 && buffered.is_none() {
            // One part holds a span once: every row wins.
            for b in &sources[0].1 {
                for r in 0..b.num_rows() {
                    rows.push((out.len() as u32, r as u32));
                }
                copies += b.num_rows() as u64;
                out.push(b.project(&self.kept)?);
            }
        } else {
            let mut best: HashMap<[u8; 8], (u64, usize, u32, u32)> = HashMap::new();
            for (rank, batches) in &sources {
                for b in batches {
                    let spans: &FixedSizeBinaryArray = column(b, col::SPAN_ID)?;
                    let arrivals: &UInt64Array = column(b, col::ARRIVAL)?;
                    let at = out.len() as u32;
                    out.push(b.project(&self.kept)?);
                    for r in 0..b.num_rows() {
                        copies += 1;
                        let span = SpanId::from_slice(spans.value(r))?.0;
                        let me = (arrivals.value(r), *rank, at, r as u32);
                        best.entry(span)
                            .and_modify(|w| {
                                if (me.0, me.1) < (w.0, w.1) {
                                    *w = me;
                                }
                            })
                            .or_insert(me);
                    }
                }
            }
            if let Some((batches, entries)) = buffered {
                let mut mapped: HashMap<u32, u32> = HashMap::new();
                for e in entries {
                    copies += 1;
                    if best.contains_key(&e.span) {
                        continue;
                    }
                    let at = match mapped.get(&e.batch) {
                        Some(&at) => at,
                        None => {
                            let at = out.len() as u32;
                            out.push(batches[e.batch as usize].project(&self.kept)?);
                            mapped.insert(e.batch, at);
                            at
                        }
                    };
                    best.insert(e.span, (e.arrival, usize::MAX, at, e.row));
                }
            }
            rows = best.values().map(|w| (w.2, w.3)).collect();
            rows.sort_unstable();
        }
        let multi = sources.len() + usize::from(buffered.is_some()) > 1;
        self.stats.duplicates_dropped += copies - rows.len() as u64;
        self.stats.traces += 1;
        self.stats.spans += rows.len() as u64;
        self.stats.split_traces += u64::from(multi);
        (self.each)(&WholeTrace {
            trace_id: id,
            batches: &out,
            rows: &rows,
        })
    }
}
