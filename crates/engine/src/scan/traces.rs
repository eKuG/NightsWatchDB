//! The scan of the trace summaries.

use arrow_array::{FixedSizeBinaryArray, RecordBatch};
use nwdb_core::{
    BatchLimits, Error, Result, SummaryBatchBuilder, SummaryColumns, TraceId, TraceSummary,
    summary_schema,
};
use nwdb_segment::SummaryScanRev;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;

use super::{ScanLimits, column_positions};
use crate::query::{Snapshot, column};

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
    /// is kept. The row of another holder is found from the `(start_ns,
    /// trace_id)` keys of its summary row group and read with the rows of its
    /// block, a run of a data page's rows (8 to 4,096, as many as fit an eighth
    /// of the state limit); keys and rows are kept for the next lookups: the
    /// cost is a block read per extra holder of a split trace (shared with the
    /// traces next to it, and a page is decoded about once whatever the order
    /// of the lookups) and an index search per holder (in memory).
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
    /// one part, the keys and rows of summary row groups of other holders
    /// (least recently used dropped to stay within the limit), and the partial
    /// summaries of the split trace being merged. All of it is charged to
    /// `limits.state_bytes`, at its size in memory; over it is
    /// [`Error::InvalidArgument`], never growth. Every charge first drops
    /// cached keys and rows, least recently used first, until it fits, so the
    /// cache is never the reason for a refusal. What grouping the buffered
    /// rows can hold (an upper bound) is charged before it is allocated, and
    /// the buffers' summaries as each is built. Reading a row decodes a data page of each
    /// column (1 MiB at most), freed at once and not charged.
    ///
    /// **Limits.** `limits.stop` is checked before every batch, before every
    /// row of a part's summaries, before every read of a partial summary and
    /// while the buffered spans are grouped (between the sorts and inside
    /// them) and for every buffered trace summarised when the scan starts, so a scan
    /// that skips a lot, merges a trace with many holders or starts over a
    /// large buffer still stops; a stopped scan returns [`Error::Unavailable`] once and then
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
            keys: VecDeque::new(),
            blocks: VecDeque::new(),
            cache_bytes: 0,
            row_bytes: 256,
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

/// The keys of one summary row group of a part, in file order.
struct GroupKeys {
    part: usize,
    rows: Range<u64>,
    keys: Vec<(i64, TraceId)>,
}

/// Summary rows decoded together, so that lookups close to each other cost
/// one read; held as summaries, so that their size is exact.
struct RowBlock {
    part: usize,
    rows: Range<u64>,
    summaries: Vec<TraceSummary>,
    bytes: usize,
}

/// Fewest and most summary rows read at once for one lookup. A data page of a
/// part's summary file holds up to `MAX_BLOCK` rows and a read decodes whole
/// pages, so a block of that size costs a page and no more.
const MIN_BLOCK: u64 = 8;
const MAX_BLOCK: u64 = 4_096;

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
    /// The `(start_ns, trace_id)` keys of summary row groups of other
    /// holders, by (part, rows of the group), the most recently used first.
    /// They find the row of a trace without decoding the group.
    keys: VecDeque<GroupKeys>,
    /// Decoded rows of those groups, a page at most each, by (part, rows),
    /// the most recently used first; and the bytes of keys and blocks.
    blocks: VecDeque<RowBlock>,
    cache_bytes: usize,
    /// Bytes of a summary in memory, as measured on the last block read.
    row_bytes: usize,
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
        let limits = &self.limits;
        let mut bytes = 0usize;
        // Each summary is charged as it is built, with its id's share of the
        // queue and the map; a stop is seen before each one. What grouping the
        // rows and making the map can hold is charged before it is allocated.
        self.buffer = self.snap.buffer_summaries_with(
            |s| {
                limits.check_stop()?;
                if let Some(s) = s {
                    bytes += summary_bytes(s) + 3 * size_of::<TraceId>();
                    limits.check_state(bytes)?;
                }
                Ok(())
            },
            |b| limits.check_state(b),
        )?;
        self.queue = self.buffer.keys().copied().collect();
        self.buffer_bytes = bytes;
        self.limits.check_state(self.buffer_bytes)
    }

    /// Charges the state held now, with `extra` more bytes. Every charge goes
    /// through here: the cache is dropped to make room first, so it is never
    /// the reason for a refusal, and only the state that cannot be given up
    /// (the buffers' summaries, the group being read, `extra`) can be over
    /// the limit.
    fn charge(&mut self, extra: usize) -> Result<()> {
        self.make_room(extra);
        self.limits
            .check_state(self.buffer_bytes + self.group_bytes + self.cache_bytes + extra)
    }

    fn in_range(&self, start: i64) -> bool {
        (self.from_ns..=self.to_ns).contains(&start)
    }

    /// Drops cached blocks, then cached keys, least recently used first, until
    /// `extra` more bytes fit besides the rest of the state, or nothing is
    /// cached.
    fn make_room(&mut self, extra: usize) {
        let base = self.buffer_bytes + self.group_bytes + extra;
        while base + self.cache_bytes > self.limits.state_bytes {
            if let Some(b) = self.blocks.pop_back() {
                self.cache_bytes -= b.bytes;
            } else if let Some(k) = self.keys.pop_back() {
                self.cache_bytes -= k.keys.len() * size_of::<(i64, TraceId)>();
            } else {
                break;
            }
        }
    }

    /// The part row of a trace's summary, and the rows of its group, from the
    /// keys of the group (cached).
    fn locate(
        &mut self,
        part: usize,
        id: TraceId,
        start: i64,
        held: usize,
    ) -> Result<(u64, Range<u64>)> {
        let groups = self.snap.vis.parts[part].reader.summary_groups_at(start)?;
        for rows in groups {
            let at = match self
                .keys
                .iter()
                .position(|k| k.part == part && k.rows == rows)
            {
                Some(at) => at,
                None if (rows.end - rows.start) as usize * size_of::<(i64, TraceId)>()
                    > self.limits.state_bytes / 4 =>
                {
                    // Keys that would take over the state are not kept: the
                    // group is searched a slice at a time.
                    let mut from = rows.start;
                    while from < rows.end {
                        self.limits.check_stop()?;
                        let to = rows.end.min(from + 512);
                        let keys = self.snap.vis.parts[part].reader.summary_keys(from..to)?;
                        if let Ok(i) = keys.binary_search(&(start, id)) {
                            return Ok((from + i as u64, rows));
                        }
                        from = to;
                    }
                    continue;
                }
                None => {
                    let keys = self.snap.vis.parts[part]
                        .reader
                        .summary_keys(rows.clone())?;
                    let bytes = keys.len() * size_of::<(i64, TraceId)>();
                    self.charge(held + bytes)?;
                    self.cache_bytes += bytes;
                    self.keys.push_front(GroupKeys {
                        part,
                        rows: rows.clone(),
                        keys,
                    });
                    0
                }
            };
            if let Ok(i) = self.keys[at].keys.binary_search(&(start, id)) {
                let entry = self.keys.remove(at).expect("found");
                let row = entry.rows.start + i as u64;
                self.keys.push_front(entry);
                return Ok((row, rows));
            }
        }
        Err(Error::corrupt(format!(
            "trace {id} is in a part's index but not in its summary"
        )))
    }

    /// The rows read at once for a lookup: the most whole pages' worth that
    /// fits an eighth of the state limit at the size a summary was last
    /// measured, a power of two from `MIN_BLOCK` to `MAX_BLOCK`.
    fn block_rows(&self) -> u64 {
        let fit = (self.limits.state_bytes / 8 / self.row_bytes.max(1)) as u64;
        1 << fit.clamp(MIN_BLOCK, MAX_BLOCK).ilog2()
    }

    /// Reads and caches the block of rows around row `row` of `group` of a
    /// part, as large as `block_rows` says, or smaller if it does not fit
    /// beside the rest of the state.
    fn read_block(&mut self, part: usize, row: u64, group: Range<u64>, held: usize) -> Result<()> {
        let mut most = MAX_BLOCK;
        loop {
            self.limits.check_stop()?;
            let n = self.block_rows().min(most);
            let first = group.start + (row - group.start) / n * n;
            let count = (group.end - first).min(n);
            let batches = self.snap.vis.parts[part]
                .reader
                .read_summary_rows(first, count)?;
            let mut summaries = Vec::with_capacity(count as usize);
            for b in &batches {
                let cols = SummaryColumns::try_new(b)?;
                summaries.extend((0..cols.len()).map(|i| cols.summary(i)));
            }
            drop(batches);
            let bytes = summaries.iter().map(summary_bytes).sum::<usize>();
            self.row_bytes = (bytes / summaries.len().max(1)).max(1);
            match self.charge(held + bytes) {
                Ok(()) => {
                    self.cache_bytes += bytes;
                    self.blocks.push_front(RowBlock {
                        part,
                        rows: first..first + count,
                        summaries,
                        bytes,
                    });
                    return Ok(());
                }
                Err(_) if n > MIN_BLOCK => most = n / 2,
                Err(e) => return Err(e),
            }
        }
    }

    /// The partial summary one part holds for a trace, with `held` bytes
    /// charged besides what is cached here.
    ///
    /// The row is found from the keys of the summary row group it is in
    /// (`start_ns` and trace id, 24 bytes a row) and read with the rows of its
    /// block (up to a data page of the group's rows, at a multiple of the
    /// block's size from the group's first), so no row group is decoded whole
    /// and a page is decoded about once whatever the order of the lookups.
    /// Keys and blocks are kept for the next lookups and dropped least
    /// recently used first to stay within the state limit; a block that alone
    /// passes the limit is [`Error::InvalidArgument`].
    fn partial(&mut self, part: usize, id: TraceId, held: usize) -> Result<TraceSummary> {
        self.limits.check_stop()?;
        let missing =
            || Error::corrupt(format!("trace {id} is in the split map but not in a part"));
        let start = self.snap.vis.parts[part]
            .reader
            .find_trace(id)
            .ok_or_else(missing)?
            .start_ns;
        let (row, group) = self.locate(part, id, start, held)?;
        let at = match self
            .blocks
            .iter()
            .position(|b| b.part == part && b.rows.contains(&row))
        {
            Some(at) => at,
            None => {
                self.read_block(part, row, group, held)?;
                0
            }
        };
        let block = self.blocks.remove(at).expect("found");
        let found = block
            .summaries
            .get((row - block.rows.start) as usize)
            .cloned();
        self.blocks.push_front(block);
        found.ok_or_else(missing)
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
            let (own_start, own_bytes) = (own.start_ns, summary_bytes(own));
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
            let mut start = own_start;
            for &h in &holders {
                start = start.min(self.index_start(h, id)?);
            }
            if !self.in_range(start) {
                continue;
            }
            let mut partials = Vec::with_capacity(holders.len() + 1);
            let mut held = own_bytes;
            for &h in &holders {
                self.charge(held)?;
                let s = self.partial(h, id, held)?;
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
        &mut self,
        cols: &SummaryColumns<'_>,
        ids: &FixedSizeBinaryArray,
        row: usize,
    ) -> Result<Option<TraceSummary>> {
        let id = TraceId(ids.value(row).try_into().expect("16 bytes"));
        let own = cols.summary(row);
        if !self.in_range(own.start_ns) || self.buffer.contains_key(&id) {
            return Ok(None);
        }
        let Some(holders) = self.snap.vis.split.holders(&id).map(<[u32]>::to_vec) else {
            return Ok(Some(own));
        };
        // The holder with the earliest start in its index emits the trace,
        // the lowest part on a tie.
        let mut designated = None;
        for &h in &holders {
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
        for &h in &holders {
            self.charge(held)?;
            let s = if h as usize == self.part {
                own.take().expect("the part holds the trace once")
            } else {
                let s = self.partial(h as usize, id, held)?;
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
