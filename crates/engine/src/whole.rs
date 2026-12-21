//! The walk of whole traces: every trace that starts in a time range, with all
//! its spans, one copy of each, as Arrow rows.
//!
//! The README of this crate ("Whole traces") states the rules. This file knows
//! nothing about what the spans mean: it takes column names and hands out
//! batches and `(batch, row)` pairs.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use arrow_array::cast::AsArray;
use arrow_array::{Array, FixedSizeBinaryArray, Int64Array, RecordBatch, UInt64Array};
use nwdb_core::{Error, Result, SpanId, TraceId, col, span_schema};
use nwdb_segment::{ScanOptions, TraceEntry};

use crate::ScanLimits;
use crate::engine::LivePart;
use crate::query::{Snapshot, column};
use crate::rivals::TRACE_BYTES;
use crate::rows::Entry;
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

/// Bytes of a piece of a trace read in one call (a slice), by the bytes per
/// row of the rows of the piece already read; at least one row.
const SLICE_BYTES: usize = 8 << 20;

/// Rows of a piece read in one call, at most.
const SLICE_ROWS: usize = 8_192;

/// Rows of the first slice of a piece.
const FIRST_SLICE_ROWS: usize = 64;

/// What the walk holds for each buffered batch (the projected batch and the
/// arrays of its span ids and arrivals), in bytes.
const BATCH_BYTES: usize = 1024;

/// What the walk holds for each span of the trace in hand while its copies
/// are put together, in the worst case. The map of winners has an entry of 32
/// bytes (8 of span id, 24 of arrival, rank, batch and row) and 1 byte of
/// control for each bucket; the table is at most 7/8 full and just after it
/// doubles about 7/16, so 16/7 buckets for each span; while it doubles the old
/// table (half as many buckets) is alive too. That is 33 x 1.5 x 16 / 7 = 113
/// bytes a span. The list of rows is 8 more, and the winning entries of a
/// buffered trace 48 more: 169.
const SPAN_BYTES: usize = 169;

/// The message of the error of a walk that was cut because parts left the
/// disk during it.
pub const PARTS_LEFT: &str = "parts left the disk during the walk";

/// The columns the walk reads itself to tell the copies of a span apart and to
/// find the end of a trace in a part.
const IDENTITY: [&str; 3] = [col::TRACE_ID, col::SPAN_ID, col::ARRIVAL];

/// Caps of a whole-trace walk. The span and split read caps and the plan of
/// the evicted read cap are checked from memory before any read; the evicted
/// read cap is checked again as the reads are made.
#[derive(Clone, Debug)]
pub struct WholeLimits {
    /// The stop flag, and the bytes of state the walk may hold, all of it
    /// together: 32 bytes for each buffered row and 1,024 for each buffered
    /// batch, 16 for each part, 64 for each minute of the plan and, for the
    /// trace in hand, 169 for each of its spans, 160 and the bytes of its
    /// rows.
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
            held: 0,
            plan_bytes: Cell::new(0),
            to_ns,
            stats: &mut stats,
            each,
        };
        walk.parts_bytes()?;
        let buffer = Buffer::build(&limits.scan, walk.base(), buffers, &internal)?;
        walk.held = buffer.bytes();
        let plan = walk.plan(&buffer, from_ns)?;
        let covered = choose(&plan, from_ns, limits)?;
        drop(plan);
        walk.plan_bytes.set(0);
        walk.stats.covered_from_ns = covered;
        walk.buffer_phase(&buffer, covered)?;
        let ids = buffer.into_ids();
        walk.held = ids.len() * REC_BYTES;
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

/// One buffered row as the walk keeps it: the trace, the start and where the
/// row is. The derived order is the one the buffer is sorted in.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Rec {
    trace: [u8; 16],
    start: i64,
    batch: u32,
    row: u32,
}

/// What the walk holds for each buffered row, for the whole walk: one [`Rec`],
/// 32 bytes, in one vector. A trace is a run of equal ids in it and has no
/// object of its own; after the buffers are handed out the vector keeps one
/// record for each distinct trace.
const REC_BYTES: usize = size_of::<Rec>();

/// What the winning copies of the spans of one trace of the buffers hold while
/// they are chosen, for each buffered row of the trace: a 32-byte copy record
/// and a 48-byte entry.
const SCRATCH_BYTES: usize = 32 + size_of::<Entry>();

/// A buffered row of one trace, with what tells its copies apart.
#[derive(Clone, Copy)]
struct Cand {
    span: [u8; 8],
    arrival: u64,
    start: i64,
    batch: u32,
    row: u32,
}

/// A trace of the buffers, put together from its run of records.
struct BufTrace {
    id: TraceId,
    /// The smallest start of the trace over the buffers and its parts.
    start: i64,
    /// Spans by the buffers (copies dropped) and the indexes of the parts.
    rows: u64,
    /// Rows of the trace in the buffers before copies were dropped.
    raw: u64,
    holders: Vec<u32>,
    /// The winning buffered row of each span, by `(start, span id, batch,
    /// row)`.
    entries: Vec<Entry>,
}

/// The buffered rows, as records sorted by `(trace, start, batch, row)`.
struct Buffer {
    /// The buffered batches cut to the walk's columns.
    batches: Vec<RecordBatch>,
    /// The span id and arrival columns of each batch.
    spans: Vec<(FixedSizeBinaryArray, UInt64Array)>,
    recs: Vec<Rec>,
}

impl Buffer {
    /// Lists one record for each buffered row and sorts them in place, the
    /// one allocation of `REC_BYTES` a row, charged before it is made with
    /// `BATCH_BYTES` for each batch. The
    /// sort is not interrupted by the stop flag; it is one in-memory sort of
    /// the records, which the engine's buffer limits keep to a few million.
    fn build(
        limits: &ScanLimits,
        base: usize,
        buffers: Vec<Arc<RecordBatch>>,
        internal: &[usize],
    ) -> Result<Self> {
        let total: usize = buffers.iter().map(|b| b.num_rows()).sum();
        limits.check_state(
            base.saturating_add(total.saturating_mul(REC_BYTES))
                .saturating_add(buffers.len().saturating_mul(BATCH_BYTES)),
        )?;
        let mut recs: Vec<Rec> = Vec::with_capacity(total);
        for (b, batch) in buffers.iter().enumerate() {
            limits.check_stop()?;
            let ids: &FixedSizeBinaryArray = column(batch, col::TRACE_ID)?;
            let starts: &Int64Array = column(batch, col::START_NS)?;
            for row in 0..ids.len() {
                recs.push(Rec {
                    trace: TraceId::from_slice(ids.value(row))?.0,
                    start: starts.value(row),
                    batch: b as u32,
                    row: row as u32,
                });
            }
        }
        limits.check_stop()?;
        recs.sort_unstable();
        limits.check_stop()?;
        let batches = buffers
            .iter()
            .map(|b| b.project(internal).map_err(Error::from))
            .collect::<Result<Vec<_>>>()?;
        let mut spans = Vec::with_capacity(batches.len());
        for b in &batches {
            let ids: &FixedSizeBinaryArray = column(b, col::SPAN_ID)?;
            let arrivals: &UInt64Array = column(b, col::ARRIVAL)?;
            spans.push((ids.clone(), arrivals.clone()));
        }
        Ok(Self {
            batches,
            spans,
            recs,
        })
    }

    /// What the walk holds for the buffers: the records and the batches.
    fn bytes(&self) -> usize {
        self.recs.len() * REC_BYTES + self.batches.len() * BATCH_BYTES
    }

    /// The traces left after the buffers are handed out, as one record each,
    /// sorted by id; the batches are let go.
    fn into_ids(self) -> Vec<Rec> {
        let mut recs = self.recs;
        recs.dedup_by_key(|r| r.trace);
        recs.shrink_to_fit();
        recs
    }

    /// One copy of each span of a trace's run: the occurrence with the
    /// smallest `arrival`, and among equal ones the first in batch order (the
    /// rule of the grouping the flush uses). Ordered by `(start, span id,
    /// batch, row)`; not empty for a run that is not.
    fn winners(&self, id: TraceId, run: &[Rec]) -> Result<Vec<Entry>> {
        let mut c: Vec<Cand> = Vec::with_capacity(run.len());
        for r in run {
            let (spans, arrivals) = &self.spans[r.batch as usize];
            c.push(Cand {
                span: SpanId::from_slice(spans.value(r.row as usize))?.0,
                arrival: arrivals.value(r.row as usize),
                start: r.start,
                batch: r.batch,
                row: r.row,
            });
        }
        c.sort_unstable_by_key(|x| (x.span, x.arrival, x.batch, x.row));
        c.dedup_by(|later, kept| later.span == kept.span);
        c.sort_unstable_by_key(|x| (x.start, x.span, x.batch, x.row));
        Ok(c.into_iter()
            .map(|x| Entry {
                trace: id.0,
                span: x.span,
                start_ns: x.start,
                arrival: x.arrival,
                batch: x.batch,
                row: x.row,
            })
            .collect())
    }

    /// Calls `each` for every trace of the buffers that can start before
    /// `to_ns` (its earliest start over the buffers and its parts is below
    /// it), in id order, with the parts that hold it. `held` is what the walk
    /// holds at the moment, which the copies of one trace are charged on top
    /// of before they are chosen. A trace that starts later than `to_ns` only
    /// because copies were dropped is given too; the caller looks at `start`.
    fn each_trace(
        &self,
        parts: &[Arc<LivePart>],
        split: &SplitMap,
        limits: &WholeLimits,
        to_ns: i64,
        held: impl Fn() -> usize,
        mut each: impl FnMut(BufTrace) -> Result<()>,
    ) -> Result<()> {
        let mut cursors = vec![0usize; parts.len()];
        let mut i = 0;
        while i < self.recs.len() {
            limits.scan.check_stop()?;
            let at = i;
            let key = self.recs[at].trace;
            while i < self.recs.len() && self.recs[i].trace == key {
                i += 1;
            }
            let run = &self.recs[at..i];
            let id = TraceId(key);
            // The parts that hold it: the split map's, or the one part whose
            // index has it, found by a walk forward over the sorted indexes.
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
            let mut rows = 0u64;
            for &h in &holders {
                let e = entry_of(parts, h as usize, id)?;
                start = start.min(e.start_ns);
                rows += u64::from(e.row_count);
            }
            // Not in the range, whatever dropping copies does to its start.
            if start.min(run[0].start) >= to_ns {
                continue;
            }
            // A run of more than twice the cap is over it whatever its copies
            // are: it is given with no entries, its copies not chosen.
            if run.len() as u64 > 2 * u64::from(limits.max_trace_spans) {
                each(BufTrace {
                    id,
                    start: start.min(run[0].start),
                    rows: rows + run.len() as u64,
                    raw: run.len() as u64,
                    holders,
                    entries: Vec::new(),
                })?;
                continue;
            }
            limits
                .scan
                .check_state(held().saturating_add(run.len().saturating_mul(SCRATCH_BYTES)))?;
            let entries = self.winners(id, run)?;
            each(BufTrace {
                id,
                start: start.min(entries[0].start_ns),
                rows: rows + entries.len() as u64,
                raw: run.len() as u64,
                holders,
                entries,
            })?;
        }
        Ok(())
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
    /// Bytes the walk holds for the records of the buffers.
    held: usize,
    /// Bytes the walk holds for the minutes of the plan.
    plan_bytes: Cell<usize>,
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

/// Rows of the next slice of a piece when `rows_read` rows of `bytes_read`
/// bytes are read: 64 for the first; then the rows that the bytes per row seen
/// put at 8 MiB, at least 1, at most 8,192 and at most four times the rows
/// read so far.
fn next_slice_rows(rows_read: usize, bytes_read: usize) -> usize {
    if rows_read == 0 {
        return FIRST_SLICE_ROWS;
    }
    let per_row = bytes_read.div_ceil(rows_read).max(1);
    (SLICE_BYTES / per_row)
        .clamp(1, SLICE_ROWS)
        .min(rows_read.saturating_mul(4))
}

/// How one column of a batch is measured, found once for the batch.
enum Kind<'a> {
    /// A string or binary column: the bytes between the offsets of the rows,
    /// and for each row the width of an offset (4 or 8).
    Off32(&'a [i32]),
    Off64(&'a [i64]),
    /// A column of one fixed width: the width times the rows.
    Fixed(usize),
    /// A dictionary column: the key width times the rows, and the share of
    /// the rows in the values (`bytes` is the size of the values, `rows` the
    /// rows of the column, as the values are shared by all of them).
    Dict {
        key: usize,
        bytes: usize,
        rows: usize,
    },
    /// Anything else: the share of the rows in the size of the array.
    Share {
        bytes: usize,
        rows: usize,
    },
}

/// The columns of one batch, measured once, so that the bytes of the rows of
/// one trace are a few additions with no test of the types.
struct Columns<'a>(Vec<(Kind<'a>, bool)>);

impl<'a> Columns<'a> {
    fn new(batch: &'a RecordBatch) -> Self {
        Self(
            batch
                .columns()
                .iter()
                .map(|c| {
                    let a: &dyn Array = c.as_ref();
                    let kind = if let Some(s) = a.as_string_opt::<i32>() {
                        Kind::Off32(s.value_offsets())
                    } else if let Some(s) = a.as_string_opt::<i64>() {
                        Kind::Off64(s.value_offsets())
                    } else if let Some(b) = a.as_binary_opt::<i32>() {
                        Kind::Off32(b.value_offsets())
                    } else if let Some(b) = a.as_binary_opt::<i64>() {
                        Kind::Off64(b.value_offsets())
                    } else if let Some(f) = a.as_fixed_size_binary_opt() {
                        Kind::Fixed(f.value_length() as usize)
                    } else if let Some(d) = a.as_any_dictionary_opt() {
                        Kind::Dict {
                            key: d.keys().data_type().primitive_width().unwrap_or(4),
                            bytes: d.values().get_array_memory_size(),
                            rows: a.len(),
                        }
                    } else if let Some(w) = a.data_type().primitive_width() {
                        Kind::Fixed(w)
                    } else {
                        Kind::Share {
                            bytes: a.get_array_memory_size(),
                            rows: a.len(),
                        }
                    };
                    (kind, a.null_count() > 0)
                })
                .collect(),
        )
    }

    /// The bytes rows `at..at + len` hold.
    fn bytes(&self, at: usize, len: usize) -> usize {
        let share = |bytes: usize, rows: usize| {
            (bytes as u128 * len as u128 / rows.max(1) as u128) as usize
        };
        self.0
            .iter()
            .map(|(kind, nulls)| {
                let own = match kind {
                    Kind::Off32(o) => offsets_bytes(o, at, len, 4),
                    Kind::Off64(o) => offsets_bytes(o, at, len, 8),
                    Kind::Fixed(w) => w * len,
                    Kind::Dict { key, bytes, rows } => key * len + share(*bytes, *rows),
                    Kind::Share { bytes, rows } => share(*bytes, *rows),
                };
                own.saturating_add(if *nulls { len.div_ceil(8) } else { 0 })
            })
            .fold(0, usize::saturating_add)
    }
}

/// The bytes rows `at..at + len` of `batch` hold by their own values, not by
/// their share of the batch: for a string or binary column the bytes between
/// the offsets of the rows and 4 or 8 for each offset, for a fixed-width
/// column the width times the rows, one bit a row of validity where the column
/// has nulls. A dictionary column counts its keys and, for its values, the
/// share of the rows (the values are shared by every row of the batch).
fn rows_bytes(batch: &RecordBatch, at: usize, len: usize) -> usize {
    Columns::new(batch).bytes(at, len)
}

fn offsets_bytes<O: Copy + Into<i64>>(offsets: &[O], at: usize, len: usize, width: usize) -> usize {
    let (lo, hi): (i64, i64) = (offsets[at].into(), offsets[at + len].into());
    usize::try_from(hi - lo)
        .unwrap_or(0)
        .saturating_add(len * width)
}

/// The index entry of `id` in part `p`, which must hold it.
fn entry_of(parts: &[Arc<LivePart>], p: usize, id: TraceId) -> Result<TraceEntry> {
    parts[p].reader.find_trace(id).ok_or_else(|| {
        Error::corrupt("a trace is in the split map or a part list but not in the index")
    })
}

impl<F: FnMut(&WholeTrace<'_>) -> Result<()>> Walk<'_, F> {
    /// Everything the walk holds besides the trace in hand: 16 bytes for each
    /// part, the records of the buffers and the minutes of the plan. Every
    /// check of a trace in hand starts from it, so the walk is held to its
    /// state limit as a whole.
    fn base(&self) -> usize {
        self.parts.len() * PART_BYTES + self.held + self.plan_bytes.get()
    }

    fn parts_bytes(&self) -> Result<()> {
        self.limits.scan.check_state(self.base())
    }

    /// Decides, from memory, whether part `p` emits the trace of `e`, with the
    /// range `[lo, to)`. `buffered` is sorted by trace id.
    fn classify(&self, buffered: &[Rec], p: usize, e: &TraceEntry, lo: i64) -> Result<Verdict> {
        if e.start_ns < lo || e.start_ns >= self.to_ns {
            return Ok(Verdict::Skip);
        }
        // A buffered trace is emitted from the buffer.
        if buffered
            .binary_search_by_key(&e.trace_id.0, |r| r.trace)
            .is_ok()
        {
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
            self.plan_bytes.set((plan.len() + 1) * MINUTE_BYTES);
            self.limits.scan.check_state(self.base())?;
        }
        plan.entry(minute).or_default().add(t);
        Ok(())
    }

    /// The spans, split reads and evicted reads of each minute of trace
    /// start, in memory only.
    fn plan(&self, buffer: &Buffer, from_ns: i64) -> Result<BTreeMap<i64, Totals>> {
        let stop = &self.limits.scan;
        let mut plan: BTreeMap<i64, Totals> = BTreeMap::new();
        buffer.each_trace(
            self.parts,
            self.split,
            self.limits,
            self.to_ns,
            || self.base(),
            |t| {
                if t.start < from_ns
                    || t.start >= self.to_ns
                    || t.rows > u64::from(self.limits.max_trace_spans)
                {
                    return Ok(());
                }
                self.bump(
                    &mut plan,
                    minute_of(t.start),
                    Totals {
                        spans: t.rows,
                        split: t.holders.len() as u64,
                        evicted: self.evicted(&t.holders),
                    },
                )
            },
        )?;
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
                if let Verdict::Emit(em) = self.classify(&buffer.recs, p, e, from_ns)? {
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
        self.plan_bytes.set(plan.len() * MINUTE_BYTES);
        stop.check_state(self.base())?;
        Ok(plan)
    }

    /// The traces of the buffers, each put together with its parts' rows.
    fn buffer_phase(&mut self, buffer: &Buffer, covered: i64) -> Result<()> {
        let base = self.base();
        let (parts, split, limits, to_ns) = (self.parts, self.split, self.limits, self.to_ns);
        buffer.each_trace(
            parts,
            split,
            limits,
            to_ns,
            || base,
            |t| {
                if t.start < covered || t.start >= to_ns {
                    return Ok(());
                }
                if t.rows > u64::from(limits.max_trace_spans) {
                    self.stats.traces_over_cap += 1;
                    self.stats.spans_in_traces_over_cap += t.rows;
                    return Ok(());
                }
                self.charge(base, t.rows)?;
                let mut sources = Vec::with_capacity(t.holders.len());
                let mut held = 0usize;
                for &h in &t.holders {
                    let Some((got, bytes)) =
                        self.read_piece(base, h as usize, t.id, t.rows, held)?
                    else {
                        self.stats.traces_over_cap += 1;
                        self.stats.spans_in_traces_over_cap += t.rows;
                        return Ok(());
                    };
                    held = held.saturating_add(bytes);
                    sources.push((h as usize, got));
                }
                self.stats.duplicates_dropped += t.raw - t.entries.len() as u64;
                self.assemble(t.id, sources, Some((&buffer.batches, &t.entries)))
            },
        )
    }

    /// The parts, in list order; a trace is emitted by its earliest holder.
    fn part_phase(&mut self, buffered: &[Rec], covered: i64) -> Result<()> {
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
            let base = self.base() + scan.row_groups_read() * GROUP_BYTES;
            self.limits.scan.check_state(base)?;
            let mut cur: Option<Cur> = None;
            let mut skipping: Option<TraceId> = None;
            'part: for batch in scan {
                let batch = batch?;
                self.limits.scan.check_stop()?;
                let cols = Columns::new(&batch);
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
                            self.hold(base, c, &cols, &batch, r, end - r);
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
                                self.hold(base, &mut c, &cols, &batch, r, end - r);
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
            match self.read_piece(base, h as usize, c.id, rows, held)? {
                Some((got, bytes)) => {
                    held = held.saturating_add(bytes);
                    sources.push((h as usize, got));
                }
                None => over = true,
            }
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
    fn hold(
        &self,
        base: usize,
        c: &mut Cur,
        cols: &Columns<'_>,
        batch: &RecordBatch,
        at: usize,
        len: usize,
    ) {
        if c.over {
            return;
        }
        c.bytes = c.bytes.saturating_add(cols.bytes(at, len));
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
                base.saturating_add(rows.saturating_mul(SPAN_BYTES))
                    .saturating_add(TRACE_BYTES)
                    .saturating_add(bytes),
            )
            .is_err()
    }

    fn charge(&self, base: usize, rows: u64) -> Result<()> {
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        self.limits.scan.check_state(
            base.saturating_add(rows.saturating_mul(SPAN_BYTES))
                .saturating_add(TRACE_BYTES),
        )
    }

    /// Reads the rows of trace `id` from part `h`, a part other than its
    /// emitter, for a trace of `rows` spans of which `held` bytes are in hand,
    /// and the bytes of what was read. The read is in slices of rows (see
    /// `next_slice_rows`) and the bytes of the rows are charged after each
    /// one: `None`, with what was read let go, when what the walk holds passes
    /// the state limit. So a piece is bounded while it is read, not before,
    /// and what is held passes the limit by at most one slice.
    fn read_piece(
        &mut self,
        base: usize,
        h: usize,
        id: TraceId,
        rows: u64,
        held: usize,
    ) -> Result<Option<(Vec<RecordBatch>, usize)>> {
        self.limits.scan.check_stop()?;
        let part = &self.parts[h];
        let entry = entry_of(self.parts, h, id)?;
        // The plan counted these from memory; a part can leave the disk after
        // that, so the cap holds at read time too.
        let evicted = part.is_evicted();
        if evicted && self.stats.evicted_reads >= self.limits.max_evicted_reads {
            return Err(Error::unavailable(format!(
                "{PARTS_LEFT}: more than {} reads from parts that are off the disk; try again",
                self.limits.max_evicted_reads
            )));
        }
        let names: Vec<&str> = self.names.iter().map(String::as_str).collect();
        let total = u64::from(entry.row_count);
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut at = 0u64;
        while at < total {
            self.limits.scan.check_stop()?;
            let take = (next_slice_rows(at as usize, bytes) as u64).min(total - at);
            if at == 0 {
                self.stats.split_reads += 1;
                self.stats.evicted_reads += u64::from(evicted);
            }
            let got = part
                .reader
                .read_rows(entry.first_row + at, take, Some(&names))?;
            bytes = got
                .iter()
                .map(|b| rows_bytes(b, 0, b.num_rows()))
                .fold(bytes, usize::saturating_add);
            out.extend(got);
            if self.bytes_over(base, rows, held.saturating_add(bytes)) {
                return Ok(None);
            }
            at += take;
        }
        Ok(Some((out, bytes)))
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, DictionaryArray, FixedSizeBinaryArray, LargeBinaryArray, StringArray,
    };

    /// A batch of one row of 1 MiB and 4,000 rows of 2 bytes: the huge row is
    /// charged about its own size, a small neighbour about its own, whatever
    /// the share of the batch is.
    #[test]
    fn rows_are_charged_by_their_own_bytes_not_by_their_share_of_the_batch() {
        let mut texts: Vec<String> = vec!["x".repeat(1 << 20)];
        texts.extend((0..4_000).map(|_| "ab".to_owned()));
        let n = texts.len();
        let blobs: Vec<Option<&[u8]>> = (0..n)
            .map(|i| if i % 2 == 0 { Some(&b"abcd"[..]) } else { None })
            .collect();
        let batch = RecordBatch::try_from_iter(vec![
            ("text", Arc::new(StringArray::from(texts)) as ArrayRef),
            (
                "n",
                Arc::new(Int64Array::from_iter_values(0..n as i64)) as ArrayRef,
            ),
            ("blob", Arc::new(LargeBinaryArray::from(blobs)) as ArrayRef),
        ])
        .unwrap();
        let share = batch.get_array_memory_size() / n;
        let huge = rows_bytes(&batch, 0, 1);
        let small = rows_bytes(&batch, 1, 1);
        assert!((1 << 20..(1 << 20) + 64).contains(&huge), "huge: {huge}");
        assert!(small < 64, "small: {small}");
        assert!(share > small * 4, "the share would be {share}");
        // 3 columns: the text and its 4-byte offset, 8 bytes of integer, the
        // 4 bytes of a blob and its 8-byte offset (row 2), and a validity
        // bit a row.
        assert_eq!(rows_bytes(&batch, 2, 1), 2 + 4 + 8 + 4 + 8 + 1);
        assert_eq!(rows_bytes(&batch, 1, 1), 2 + 4 + 8 + 8 + 1);
        let all = rows_bytes(&batch, 0, n);
        assert!(all >= huge + small * 3_000, "all: {all}");
    }

    /// A dictionary column of 10 rows with keys of 4 bytes, over 2 values:
    /// rows 2..7 are 5 keys of 4 bytes, 20 bytes, and half of the size of the
    /// values, the share of 5 rows of 10.
    #[test]
    fn a_dictionary_column_counts_its_keys_and_a_share_of_its_values() {
        let values = StringArray::from(vec!["alpha", "beta"]);
        let keys = arrow_array::Int32Array::from_iter_values((0..10).map(|i| i % 2));
        let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap();
        let size = dict.values().get_array_memory_size();
        let batch = RecordBatch::try_from_iter(vec![("d", Arc::new(dict) as ArrayRef)]).unwrap();
        assert_eq!(rows_bytes(&batch, 2, 5), 20 + size * 5 / 10);
        assert_eq!(rows_bytes(&batch, 0, 10), 40 + size);
    }

    /// A fixed-size binary column of 10 rows of 16 bytes: rows 2..5 are 3 rows
    /// of 16, 48 bytes; with a null in the column, one more byte of validity
    /// for the 3 rows (3 bits round up to 1 byte): 49.
    #[test]
    fn a_fixed_size_binary_column_counts_its_width_for_each_row() {
        let plain = FixedSizeBinaryArray::try_from_iter((0..10u8).map(|i| [i; 16])).unwrap();
        let batch = RecordBatch::try_from_iter(vec![("f", Arc::new(plain) as ArrayRef)]).unwrap();
        assert_eq!(rows_bytes(&batch, 2, 3), 48);
        let some = (0..10u8).map(|i| (i != 7).then_some([i; 16]));
        let with_null = FixedSizeBinaryArray::try_from_sparse_iter_with_size(some, 16).unwrap();
        let batch =
            RecordBatch::try_from_iter(vec![("f", Arc::new(with_null) as ArrayRef)]).unwrap();
        assert_eq!(rows_bytes(&batch, 2, 3), 49);
    }

    /// The first slice is 64 rows; a slice grows by at most four times the
    /// rows read, never passes 8,192 rows or 8 MiB by the bytes per row seen,
    /// and is never 0, whatever the rows weigh.
    #[test]
    fn slices_start_small_grow_by_four_and_follow_the_bytes_per_row() {
        assert_eq!(next_slice_rows(0, 0), 64);
        // Tiny rows: four times the 64 read, then 1,024, then the cap.
        assert_eq!(next_slice_rows(64, 64 * 10), 256);
        assert_eq!(next_slice_rows(256, 256 * 10), 1_024);
        assert_eq!(next_slice_rows(2_048, 2_048 * 10), 8_192);
        assert_eq!(next_slice_rows(1 << 20, 1 << 20), 8_192);
        // Rows of 64 KiB: 8 MiB holds 128 of them.
        assert_eq!(next_slice_rows(64, 64 * (64 << 10)), 128);
        // Rows of 10 MiB: one at a time, however many were read.
        assert_eq!(next_slice_rows(64, 64 * (10 << 20)), 1);
        assert_eq!(next_slice_rows(1, usize::MAX), 1);
        // No rows weigh nothing: the growth and the cap still apply.
        assert_eq!(next_slice_rows(64, 0), 256);
    }
}
