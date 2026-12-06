//! The scan of the log table.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use nwdb_core::{BatchLimits, LogColumns, Result, col, log_schema};

use super::{ScanLimits, column_positions};
use crate::logs::value_bytes;
use crate::query::Snapshot;

/// The column read from a part when none is asked for: the batches still need
/// their rows counted, and this is the narrowest.
const COUNT_COLUMN: &str = col::TIME_NS;

/// Rows read first from a row group, before their rebuilt size is known.
const FIRST_CHUNK: u64 = 64;

impl Snapshot {
    /// Every log record of the snapshot, as batches of the columns `columns`.
    ///
    /// **Visibility.** Each record visible in the snapshot is returned exactly
    /// once, whether it is in a log part, in the buffer being flushed or in the
    /// active buffer, and whatever flush, merge or retention pass runs
    /// meanwhile. Logs have no identity, so nothing is de-duplicated: two
    /// records that are equal are two rows.
    ///
    /// **Time range.** `from_ns..=to_ns` (both ends inclusive) is a hint on
    /// `time_ns`: every visible record in it is returned, and records outside
    /// it may be returned too, so the caller filters again. Parts whose time
    /// bounds are outside it and row groups whose `time_ns` statistics are
    /// outside it are not read; buffered records are returned as they are.
    /// `i64::MIN..=i64::MAX` scans everything.
    ///
    /// **Columns.** Names from [`log_schema`], in the order wanted; each batch
    /// has exactly these columns, in this order, with the types of the schema.
    /// An unknown or repeated name is [`Error::InvalidArgument`]. An empty list
    /// is allowed: the batches have no column and the right number of rows.
    /// `body` and `attrs` are stored as references to shared text pieces and
    /// are rebuilt to their bytes if, and only if, they are asked for: a scan
    /// that asks for neither reads no piece.
    ///
    /// **Order and size.** No order of rows is promised. A batch holds at most
    /// the rows of the engine's `batch_limits`, and at most the bytes of values
    /// of `batch_limits` for buffered records (counted as a page of
    /// [`list_logs`](Self::list_logs) counts) and of
    /// [`BatchLimits::DEFAULT`] for records of parts (the part reader's bound);
    /// one record larger than the byte bound is a batch alone. Besides the
    /// batch it is producing the scan holds the batches of one chunk of rows of
    /// a part: the first chunk of a row group is at most 64 rows, and each next
    /// one is as many rows as the byte bound allows at the size of the rows
    /// just rebuilt.
    ///
    /// **Limits.** `limits.stop` is checked before every batch is returned and
    /// before every read, so a scan that skips a lot still stops; a stopped
    /// scan returns [`Error::Unavailable`] once and then ends. The state the
    /// scan holds besides batches is the list of row groups of the part it is
    /// reading (16 bytes each) and, for a buffered batch, the list of its cuts
    /// (16 bytes each); it must fit `limits.state_bytes`, else
    /// [`Error::InvalidArgument`]. After any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_logs(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        let schema = log_schema();
        let positions = column_positions(columns, |n| schema.index_of(n).ok())?;
        let read: Vec<String> = if columns.is_empty() {
            vec![COUNT_COLUMN.to_owned()]
        } else {
            columns.iter().map(|c| (*c).to_owned()).collect()
        };
        let buffers: VecDeque<Arc<RecordBatch>> = self
            .vis
            .log_frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.log_active.iter())
            .cloned()
            .collect();
        Ok(LogScan {
            snap: self,
            from_ns,
            to_ns,
            positions,
            read,
            limits,
            buffers,
            next_part: 0,
            groups: Vec::new().into_iter(),
            rest: 0..0,
            part: 0,
            chunk: 1,
            pending: VecDeque::new(),
            done: from_ns > to_ns,
        })
    }
}

/// Where a buffered batch is cut so that no piece passes `limits`: at most
/// `max_rows` rows and `max_bytes` of values, but one row at least.
fn cuts(limits: BatchLimits, batch: &RecordBatch) -> Result<Vec<Range<usize>>> {
    let c = LogColumns::try_new(batch)?;
    let mut out = Vec::new();
    let (mut start, mut bytes) = (0usize, 0u64);
    for row in 0..c.len() {
        let w = value_bytes(&c, row);
        if row > start
            && (row - start >= limits.max_rows || bytes.saturating_add(w) > limits.max_bytes as u64)
        {
            out.push(start..row);
            (start, bytes) = (row, 0);
        }
        bytes = bytes.saturating_add(w);
    }
    if start < c.len() {
        out.push(start..c.len());
    }
    Ok(out)
}

struct LogScan {
    snap: Snapshot,
    from_ns: i64,
    to_ns: i64,
    /// Where each asked column is in the full schema, for buffered batches.
    positions: Vec<usize>,
    /// The names read from a part: the asked columns, or the counting column.
    read: Vec<String>,
    limits: ScanLimits,
    buffers: VecDeque<Arc<RecordBatch>>,
    next_part: usize,
    /// The row groups of the part being read that are still to be read, and
    /// the rows left of the group being read.
    groups: std::vec::IntoIter<Range<u64>>,
    rest: Range<u64>,
    /// The part being read, and the rows read from it at a time.
    part: usize,
    chunk: u64,
    pending: VecDeque<RecordBatch>,
    done: bool,
}

impl LogScan {
    /// Reads the next chunk of the group being read.
    fn read_chunk(&mut self) -> Result<()> {
        let count = (self.rest.end - self.rest.start).min(self.chunk);
        let names: Vec<&str> = self.read.iter().map(String::as_str).collect();
        let reader = &self.snap.vis.log_parts[self.part].reader;
        let batches = reader.read_rows(self.rest.start, count, Some(&names))?;
        self.rest.start += count;
        // The next chunk is sized from what these rows are as rebuilt, which
        // is what the scan holds, not from their stored size.
        let held: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let per_row = (held as u64 / count.max(1)).max(1);
        self.chunk = self.rows_for(per_row);
        // A read of at most `chunk` rows, which is at most `max_rows`, returns
        // batches within the row limit.
        for b in batches {
            // Only the counting column was read if none was asked for.
            self.pending.push_back(if self.positions.is_empty() {
                b.project(&[])?
            } else {
                b
            });
        }
        Ok(())
    }

    /// Cuts one buffered batch into pending batches.
    fn take_buffer(&mut self, b: &RecordBatch) -> Result<()> {
        let cuts = cuts(self.snap.limits, b)?;
        self.limits
            .check_state(cuts.len() * size_of::<Range<usize>>())?;
        for r in cuts {
            self.pending
                .push_back(b.slice(r.start, r.len()).project(&self.positions)?);
        }
        Ok(())
    }

    /// Starts the next part, or skips it if its time bounds rule it out.
    fn open_part(&mut self) -> Result<()> {
        let i = self.next_part;
        self.next_part += 1;
        let live = &self.snap.vis.log_parts[i];
        if live.meta.min_start_ns > self.to_ns || live.meta.max_end_ns < self.from_ns {
            return Ok(());
        }
        let groups: Vec<Range<u64>> = live
            .reader
            .groups_rev(self.from_ns, self.to_ns)?
            .into_iter()
            .map(|(rows, _)| rows)
            .collect();
        self.limits
            .check_state(groups.len() * size_of::<Range<u64>>())?;
        self.part = i;
        self.groups = groups.into_iter();
        Ok(())
    }

    /// How many rows of `per_row` bytes the byte bound allows, within the row
    /// limit (a limit of 0 is 1), and at least one.
    fn rows_for(&self, per_row: u64) -> u64 {
        let limits = self.snap.limits;
        (limits.max_bytes as u64 / per_row.max(1)).clamp(1, (limits.max_rows as u64).max(1))
    }

    /// Sets the group to read next. The first chunk is sized from the stored
    /// row size but is at most `FIRST_CHUNK` rows, since a stored row can be a
    /// short reference to a large body; later chunks follow the rebuilt size.
    fn open_group(&mut self, group: Range<u64>) {
        let reader = &self.snap.vis.log_parts[self.part].reader;
        let est = reader.estimated_row_bytes(group.start);
        self.chunk = self.rows_for(est).min(FIRST_CHUNK);
        self.rest = group;
    }

    /// Moves forward until a batch is pending or nothing is left.
    fn fill(&mut self) -> Result<()> {
        while self.pending.is_empty() {
            self.limits.check_stop()?;
            if self.rest.start < self.rest.end {
                self.read_chunk()?;
            } else if let Some(group) = self.groups.next() {
                self.open_group(group);
            } else if self.next_part < self.snap.vis.log_parts.len() {
                self.open_part()?;
            } else if let Some(b) = self.buffers.pop_front() {
                self.take_buffer(&b)?;
            } else {
                return Ok(());
            }
        }
        Ok(())
    }
}

impl Iterator for LogScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        // A stop is seen even when a batch is already waiting.
        let step = self.limits.check_stop().and_then(|()| self.fill());
        match step {
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
            Ok(()) => {
                let next = self.pending.pop_front();
                self.done = next.is_none();
                next.map(Ok)
            }
        }
    }
}
