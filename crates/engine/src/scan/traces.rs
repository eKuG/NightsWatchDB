//! The scan of the trace summaries.

use arrow_array::{FixedSizeBinaryArray, RecordBatch};
use nwdb_core::{
    BatchLimits, Error, Result, SummaryBatchBuilder, SummaryColumns, TraceId, TraceSummary,
    summary_schema,
};
use nwdb_segment::SummaryScanRev;
use std::collections::HashMap;

use super::{ScanLimits, column_positions};
use crate::query::{ListStats, Snapshot, column};

impl Snapshot {
    /// Every trace of the snapshot, one summary row each, as batches of the
    /// columns `columns`.
    ///
    /// **Visibility.** Exactly one row for each trace visible in the
    /// snapshot, equal field for field to the summary
    /// [`list_traces`](Self::list_traces) returns for it (no filters, a range
    /// that holds it). That is the listing's rule, not the spans scan's: the
    /// summary of a trace is the merge of the partial summaries of every part
    /// that holds it and of the buffers, whatever copy of a span each was made
    /// from, so a span stored twice (a sender's retry that crossed a flush) is
    /// counted twice in `span_count` and in the token sums until the parts are
    /// merged, and once after. A scan of spans shows one copy.
    ///
    /// **Time range.** `from_ns..=to_ns` (both ends inclusive) is a hint on
    /// the `start_ns` of the merged summary: every trace whose merged start is
    /// in it is returned, and traces outside it may be returned too, so the
    /// caller filters again. A returned row is always the merged summary of
    /// the whole trace, never a partial one. The range is used where it is
    /// certainly safe: a part's summary row groups whose `start_ns`
    /// statistics are outside it are not read, and a trace whose merged start
    /// is outside it, known from the in-memory trace indexes and the
    /// buffers' summaries before anything is read for it, is skipped.
    /// `i64::MIN..=i64::MAX` scans everything.
    ///
    /// **Columns.** Names from [`summary_schema`], in the order wanted; each
    /// batch has exactly these columns, in this order, with the types of the
    /// schema. An unknown or repeated name is [`Error::InvalidArgument`]. An
    /// empty list is allowed: the batches have no column and the right
    /// number of rows.
    ///
    /// **How each trace is emitted once.** A trace that is in the buffers is
    /// emitted from the buffers: its partial from the buffers is merged with
    /// the partial of each part that holds it (the snapshot's split map, or
    /// the first part whose index has it), each read as one summary row, as
    /// `list_traces` does. A trace that is not in the buffers is emitted from
    /// the one part that holds it, or, if it is split over several, from the
    /// holder with the earliest `start_ns` in its index, the lowest position
    /// on a tie: every part reads its summary rows, and a row of a split trace
    /// is emitted only by that holder, which reads one summary row of each
    /// other holder and merges them in part order. No set of the traces seen
    /// is kept, and the cost is a summary row read per extra holder of a
    /// split trace and an index search per holder (in memory).
    ///
    /// **Order and size.** No order of rows is promised. A batch holds at most
    /// the rows of the engine's `batch_limits`, and at most as many bytes of
    /// `root_service`, `root_name`, `models`, `session_id` and `user_id`
    /// values as its `max_bytes`; one summary larger than that is a batch
    /// alone.
    ///
    /// **Memory.** Besides the batch it is producing the scan holds the
    /// summaries of the buffers' traces (as `list_traces` does) and their ids,
    /// which are bounded by the buffer, the summary row group being read of
    /// one part, and the partial summaries of the split trace being merged.
    /// All of it is charged to `limits.state_bytes`, at its size in memory;
    /// over it is [`Error::InvalidArgument`], never growth. The buffers'
    /// summaries are built when the scan starts, before they can be counted.
    ///
    /// **Limits.** `limits.stop` is checked before every batch, before every
    /// row of a part's summaries and before every read of a partial summary,
    /// so a scan that skips a lot, or merges a trace with many holders, still
    /// stops; a stopped scan returns [`Error::Unavailable`] once and then
    /// ends. After any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_traces(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        let schema = summary_schema();
        let positions = column_positions(columns, |n| schema.index_of(n).ok())?;
        Ok(TraceScan {
            snap: self,
            from_ns,
            to_ns,
            positions,
            limits,
            started: false,
            buffer: HashMap::new(),
            buffer_bytes: 0,
            queue: Vec::new(),
            next_part: 0,
            scan: None,
            part: 0,
            group: Vec::new(),
            cur: None,
            row: 0,
            group_bytes: 0,
            held: None,
            builder: SummaryBatchBuilder::new(),
            bytes: 0,
            done: from_ns > to_ns,
        })
    }
}

/// Bytes of a summary in memory: the struct and what its strings point to.
fn summary_bytes(s: &TraceSummary) -> usize {
    size_of::<TraceSummary>() + value_bytes(s)
}

/// Bytes of the values of a summary that count against a batch's byte bound.
fn value_bytes(s: &TraceSummary) -> usize {
    let opt = |o: &Option<String>| o.as_ref().map_or(0, String::len);
    opt(&s.root_service)
        + opt(&s.root_name)
        + opt(&s.session_id)
        + opt(&s.user_id)
        + s.models
            .iter()
            .map(|m| size_of::<String>() + m.len())
            .sum::<usize>()
}

struct TraceScan {
    snap: Snapshot,
    from_ns: i64,
    to_ns: i64,
    /// Where each asked column is in the full schema.
    positions: Vec<usize>,
    limits: ScanLimits,
    started: bool,
    /// The partial summaries of the buffers' traces, and the traces still to
    /// emit from them.
    buffer: HashMap<TraceId, TraceSummary>,
    buffer_bytes: usize,
    queue: Vec<TraceId>,
    /// The next part to open, the part being read, its remaining row groups
    /// and the group being read.
    next_part: usize,
    scan: Option<SummaryScanRev>,
    part: usize,
    group: Vec<RecordBatch>,
    /// The batch being read, and the next row of it to look at.
    cur: Option<RecordBatch>,
    row: usize,
    group_bytes: usize,
    /// A summary that did not fit the batch being made, for the next one.
    held: Option<TraceSummary>,
    builder: SummaryBatchBuilder,
    bytes: usize,
    done: bool,
}

impl TraceScan {
    /// Builds the buffers' summaries and charges them.
    fn start(&mut self) -> Result<()> {
        self.started = true;
        self.buffer = self.snap.buffer_summaries()?;
        self.queue = self.buffer.keys().copied().collect();
        self.buffer_bytes = self.buffer.values().map(summary_bytes).sum::<usize>()
            + self.buffer.len() * 3 * size_of::<TraceId>();
        self.limits.check_state(self.buffer_bytes)
    }

    /// Charges the state held now, with `extra` more bytes.
    fn charge(&self, extra: usize) -> Result<()> {
        self.limits
            .check_state(self.buffer_bytes + self.group_bytes + extra)
    }

    fn in_range(&self, start: i64) -> bool {
        (self.from_ns..=self.to_ns).contains(&start)
    }

    /// The partial summary one part holds for a trace.
    fn partial(&self, part: usize, id: TraceId) -> Result<TraceSummary> {
        self.limits.check_stop()?;
        let reader = &self.snap.vis.parts[part].reader;
        Snapshot::part_summary(reader, id, &mut ListStats::default())?.ok_or_else(|| {
            Error::corrupt(format!("trace {id} is in the split map but not in a part"))
        })
    }

    /// The start of the trace in a part's index, held in memory.
    fn index_start(&self, part: usize, id: TraceId) -> Result<i64> {
        self.snap.vis.parts[part]
            .reader
            .find_trace(id)
            .map(|e| e.start_ns)
            .ok_or_else(|| {
                Error::corrupt(format!("trace {id} is in the split map but not in a part"))
            })
    }

    /// Merges partials given in part order, then the buffer's last, as
    /// `list_traces` merges them.
    fn merge(partials: Vec<TraceSummary>) -> Result<TraceSummary> {
        let mut it = partials.into_iter();
        let mut merged = it.next().expect("a trace has a partial");
        for s in it {
            merged.merge(&s)?;
        }
        Ok(merged)
    }

    /// The next trace of the buffers, merged with its parts' partials, if
    /// its merged start is in the range.
    fn next_buffered(&mut self) -> Result<Option<TraceSummary>> {
        while let Some(id) = self.queue.pop() {
            self.limits.check_stop()?;
            let own = &self.buffer[&id];
            // The parts that hold the trace: the split map's, or the first
            // part whose index has it.
            let holders: Vec<usize> = match self.snap.vis.split.holders(&id) {
                Some(h) => h.iter().map(|&x| x as usize).collect(),
                None => self
                    .snap
                    .vis
                    .parts
                    .iter()
                    .position(|p| p.reader.find_trace(id).is_some())
                    .into_iter()
                    .collect(),
            };
            // The merged start is the smallest start of the partials, and the
            // parts' are in memory.
            let mut start = own.start_ns;
            for &h in &holders {
                start = start.min(self.index_start(h, id)?);
            }
            if !self.in_range(start) {
                continue;
            }
            let mut partials = Vec::with_capacity(holders.len() + 1);
            let mut held = summary_bytes(own);
            for &h in &holders {
                self.charge(held)?;
                let s = self.partial(h, id)?;
                held += summary_bytes(&s);
                partials.push(s);
            }
            self.charge(held)?;
            partials.push(self.buffer[&id].clone());
            return Self::merge(partials).map(Some);
        }
        Ok(None)
    }

    /// Opens the next part that can hold a trace of the range.
    fn open_part(&mut self) -> Result<()> {
        let i = self.next_part;
        self.next_part += 1;
        let live = &self.snap.vis.parts[i];
        if live.meta.min_start_ns > self.to_ns {
            return Ok(());
        }
        self.scan = Some(
            live.reader
                .scan_summary_rev(Some(self.from_ns), Some(self.to_ns))?,
        );
        self.part = i;
        Ok(())
    }

    /// The summary of the trace of row `row` of the group, if this part is
    /// the one that emits it.
    fn emit_row(
        &self,
        cols: &SummaryColumns<'_>,
        ids: &FixedSizeBinaryArray,
        row: usize,
    ) -> Result<Option<TraceSummary>> {
        let id = TraceId(ids.value(row).try_into().expect("16 bytes"));
        let own = cols.summary(row);
        if !self.in_range(own.start_ns) || self.buffer.contains_key(&id) {
            return Ok(None);
        }
        let Some(holders) = self.snap.vis.split.holders(&id) else {
            return Ok(Some(own));
        };
        // The holder with the earliest start in its index emits the trace,
        // the lowest part on a tie.
        let mut designated = None;
        for &h in holders {
            let key = (self.index_start(h as usize, id)?, h as usize);
            if designated.is_none_or(|d| key < d) {
                designated = Some(key);
            }
        }
        if designated.map(|d| d.1) != Some(self.part) {
            return Ok(None);
        }
        let mut partials = Vec::with_capacity(holders.len());
        let mut held = summary_bytes(&own);
        let mut own = Some(own);
        for &h in holders {
            self.charge(held)?;
            let s = if h as usize == self.part {
                own.take().expect("the part holds the trace once")
            } else {
                let s = self.partial(h as usize, id)?;
                held += summary_bytes(&s);
                s
            };
            partials.push(s);
        }
        self.charge(held)?;
        Self::merge(partials).map(Some)
    }

    /// The next summary to emit, or `None` at the end.
    fn step(&mut self) -> Result<Option<TraceSummary>> {
        if !self.started {
            self.start()?;
        }
        if let Some(s) = self.next_buffered()? {
            return Ok(Some(s));
        }
        loop {
            self.limits.check_stop()?;
            if let Some(batch) = self.cur.take() {
                let cols = SummaryColumns::try_new(&batch)?;
                let ids: &FixedSizeBinaryArray = column(&batch, "trace_id")?;
                while self.row < cols.len() {
                    self.limits.check_stop()?;
                    let row = self.row;
                    self.row += 1;
                    if let Some(s) = self.emit_row(&cols, ids, row)? {
                        self.cur = Some(batch);
                        return Ok(Some(s));
                    }
                }
            } else if let Some(batch) = self.group.pop() {
                self.cur = Some(batch);
                self.row = 0;
            } else if let Some(scan) = self.scan.as_mut() {
                match scan.next_group()? {
                    Some(mut batches) => {
                        batches.reverse();
                        self.group_bytes =
                            batches.iter().map(RecordBatch::get_array_memory_size).sum();
                        self.charge(0)?;
                        self.group = batches;
                    }
                    None => {
                        self.scan = None;
                        self.group_bytes = 0;
                    }
                }
            } else if self.next_part < self.snap.vis.parts.len() {
                self.open_part()?;
            } else {
                return Ok(None);
            }
        }
    }

    /// The next batch, or `None` at the end.
    fn batch(&mut self) -> Result<Option<RecordBatch>> {
        self.limits.check_stop()?;
        let BatchLimits {
            max_rows,
            max_bytes,
        } = self.snap.limits;
        loop {
            let s = match self.held.take() {
                Some(s) => s,
                None => match self.step()? {
                    Some(s) => s,
                    None => break,
                },
            };
            let w = value_bytes(&s);
            if !self.builder.is_empty()
                && (self.builder.len() >= max_rows || self.bytes.saturating_add(w) > max_bytes)
            {
                self.held = Some(s);
                break;
            }
            self.bytes = self.bytes.saturating_add(w);
            self.builder.append(&s);
        }
        if self.builder.is_empty() {
            return Ok(None);
        }
        self.bytes = 0;
        Ok(Some(self.builder.finish().project(&self.positions)?))
    }
}

impl Iterator for TraceScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.batch() {
            Ok(Some(b)) => Some(Ok(b)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}
