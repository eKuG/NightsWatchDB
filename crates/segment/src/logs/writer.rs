//! Writing one log part.

use super::{Footer, LOG_FORMAT_VERSION, LOG_INDEX_FILE, LOGS_FILE, MAX_LOG_PART_ROWS, TraceRow};
use crate::blocks::BlockWriter;
use crate::index::FileChecksum;
use crate::rows::RowsWriter;
use crate::spill::SpillSort;
use crate::writer::WriterOptions;
use crate::{PIECES_BLK, PIECES_IDX, TEXT_INDEX_FILE, TEXT_ROWS_FILE};
use arrow_array::RecordBatch;
use nwdb_core::{
    Error, LogColumns, PartKind, PartMeta, RawColumn, Result, TraceId, col, log_schema,
};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// The raw columns of the log table.
const LOG_RAW_COLUMNS: [(&str, RawColumn); 2] =
    [(col::BODY, RawColumn::Body), (col::ATTRS, RawColumn::Attrs)];

#[cfg(test)]
thread_local! {
    /// Replaces [`MAX_LOG_PART_ROWS`] on this thread, so a test need not write
    /// ten million rows to reach it.
    pub(crate) static ROW_CAP: std::cell::Cell<u64> = const { std::cell::Cell::new(MAX_LOG_PART_ROWS) };
}

#[cfg(test)]
pub(super) fn row_cap() -> u64 {
    ROW_CAP.with(|c| c.get())
}

#[cfg(not(test))]
pub(super) fn row_cap() -> u64 {
    MAX_LOG_PART_ROWS
}

/// The sort key of a row.
type Key = (i64, u64, u32);

/// Writes one immutable log part: `logs.parquet`, `logs.idx`, `pieces.blk`,
/// `pieces.idx`, `text.idx` and `text.rows` in a directory that appears under
/// its final name only when [`finish`](Self::finish) has made all of them
/// durable.
///
/// Rows must come in strictly increasing order of `(time_ns, arrival, seq)`,
/// across batches, and every `time_ns` must lie in the window the part was
/// created for. Log parts are always written with
/// [`WriterOptions::min_piece_bytes`] of 1, whatever the options say, so that a
/// short body is searchable. At most 10,000,000 rows are accepted.
///
/// Memory is what a span writer holds for its table, piece store and text
/// files, plus the `(trace id, row)` pairs of the rows that have a trace id,
/// within [`WriterOptions::row_list_budget_bytes`] (20 bytes a pair); the rest
/// goes to run files in the temporary directory. It does not grow with the
/// number of rows. Dropping a writer that was not finished removes the
/// temporary directory.
pub struct LogPartWriter {
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    out: RowsWriter,
    pairs: SpillSort<TraceRow>,
    /// The key of the last row written.
    last: Option<Key>,
    /// `time_ns` of the first row, the smallest of the part.
    first_time_ns: i64,
}

impl LogPartWriter {
    /// Starts a part in `<parts_dir>/<part_dir_name(part_id)>.tmp`, for the
    /// window `window_start_ns` and `window_ns`, which are recorded in the
    /// [`PartMeta`] and bound every row's `time_ns`. Creates `parts_dir` if it
    /// does not exist.
    ///
    /// Fails with [`Error::InvalidArgument`] if the final or the temporary
    /// directory already exists, if `window_ns` is not positive, or if
    /// `options` has a zero bound. After [`Error::Fatal`] from `finish` the
    /// part may or may not exist: do not reuse the id.
    pub fn create(
        parts_dir: impl AsRef<Path>,
        part_id: u64,
        window_start_ns: i64,
        window_ns: i64,
        mut options: WriterOptions,
    ) -> Result<Self> {
        options.validate()?;
        if window_ns <= 0 {
            return Err(Error::invalid_argument(format!(
                "window_ns must be positive, got {window_ns}"
            )));
        }
        options.min_piece_bytes = 1;
        let budget = options.row_list_budget_bytes;
        let out = RowsWriter::create(
            parts_dir.as_ref(),
            part_id,
            options,
            LOGS_FILE,
            log_schema(),
            &LOG_RAW_COLUMNS,
        )?;
        let pairs = SpillSort::new(out.tmp_dir(), LOG_INDEX_FILE, budget);
        Ok(Self {
            part_id,
            window_start_ns,
            window_ns,
            out,
            pairs,
            last: None,
            first_time_ns: 0,
        })
    }

    /// Appends a batch with the log schema, whose `body` and `attrs` hold raw
    /// values.
    ///
    /// A batch whose rows are not in strictly increasing key order after the
    /// rows written so far, that has a `time_ns` outside the window, that
    /// would take the part past its row cap, or that has the wrong schema, is
    /// refused with [`Error::InvalidArgument`] before any of it is written,
    /// and the writer stays usable.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_batch(batch, true)
    }

    /// Like [`write`](Self::write), for a batch whose `body` and `attrs`
    /// already are ropes of this part's piece store; see
    /// [`add_references`](Self::add_references).
    pub(crate) fn write_stored(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_batch(batch, false)
    }

    fn write_batch(&mut self, batch: &RecordBatch, raw: bool) -> Result<()> {
        self.out.check_usable()?;
        let columns = LogColumns::try_new(batch)?;
        if columns.is_empty() {
            return Ok(());
        }
        let first_row = self.out.rows();
        if first_row + columns.len() as u64 > row_cap() {
            return Err(Error::invalid_argument(format!(
                "a log part holds at most {} rows: it has {first_row} and the batch adds {}",
                row_cap(),
                columns.len()
            )));
        }
        // Everything that can be refused is, before the first row is written.
        let mut last = self.last;
        for row in 0..columns.len() {
            let r = columns.record(row);
            let in_window = r
                .time_ns
                .checked_sub(self.window_start_ns)
                .is_some_and(|d| (0..self.window_ns).contains(&d));
            if !in_window {
                return Err(Error::invalid_argument(format!(
                    "row {row} has time_ns {} outside the window {} + {}",
                    r.time_ns, self.window_start_ns, self.window_ns
                )));
            }
            let key = (r.time_ns, r.arrival, r.seq);
            if last.is_some_and(|l| l >= key) {
                return Err(Error::invalid_argument(format!(
                    "row {row} has key (time_ns, arrival, seq) {key:?}, not greater than the \
                     previous row's {:?}",
                    last.expect("checked")
                )));
            }
            last = Some(key);
        }

        self.out.write_rows(batch, raw)?;
        if self.last.is_none() {
            self.first_time_ns = columns.record(0).time_ns;
        }
        self.last = last;
        for row in 0..columns.len() {
            if let Some(t) = columns.record(row).trace_id {
                let pair = TraceRow(t.0, (first_row + row as u64) as u32);
                if let Err(e) = self.pairs.add(std::iter::once(pair)) {
                    self.out.mark_broken();
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// Stores `bytes` as a piece of this part, or finds the piece that holds
    /// them, as [`RowsWriter::intern_piece`] does.
    pub(crate) fn intern_piece(&mut self, bytes: &[u8]) -> Result<Option<u32>> {
        self.out.intern_piece(bytes)
    }

    /// Counts `bytes` more bytes of references to pieces, for ropes written
    /// with [`write_stored`](Self::write_stored).
    pub(crate) fn add_references(&mut self, bytes: u64) {
        self.out.add_references(bytes);
    }

    /// Writes the trace index, makes the part durable and moves it to its
    /// final directory, and returns its metadata, with `level` as its
    /// compaction level.
    ///
    /// Fails with [`Error::InvalidArgument`] if no rows were written. On any
    /// failure before the directory is renamed, nothing is left behind, but
    /// the caller must use a new part id for the next attempt. If a step after
    /// the rename fails the part may or may not be durable and the result is
    /// [`Error::Fatal`]: do not reuse the id, restart.
    pub fn finish(mut self, level: u8) -> Result<PartMeta> {
        self.out.check_usable()?;
        let rows = self.out.rows();
        let Some((max_time_ns, _, _)) = self.last else {
            return Err(Error::invalid_argument(
                "a part must contain at least one row",
            ));
        };
        let done = self.out.finish_rows()?;
        let tail = {
            let file = File::open(self.out.tmp_dir().join(LOGS_FILE))?;
            let mut bytes = vec![0u8; (done.table.len - done.table_tail_offset) as usize];
            file.read_exact_at(&mut bytes, done.table_tail_offset)?;
            crc32c::crc32c(&bytes)
        };

        let file = File::create_new(self.out.tmp_dir().join(LOG_INDEX_FILE))?;
        let mut blocks = BlockWriter::new(file);
        let (mut entries, mut traces, mut previous) = (0u64, 0u64, None);
        self.pairs.finish(|TraceRow(trace, row)| {
            if previous != Some(trace) {
                traces += 1;
                previous = Some(trace);
            }
            entries += 1;
            blocks.record(TraceId(trace), |b| {
                b.extend_from_slice(&trace);
                b.extend_from_slice(&row.to_le_bytes());
            })
        })?;
        blocks.close_block()?;
        let footer = Footer {
            part_id: self.part_id,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            rows,
            traces,
            entries,
            blocks: blocks.blocks_written(),
            min_time_ns: self.first_time_ns,
            max_time_ns,
            logs: done.table,
            pieces_blk: done.pieces_blk,
            pieces_idx: done.pieces_idx,
            text_index: done.text.index,
            text_rows: done.text.rows,
            text_index_footer: done.text.index_footer,
            text_rows_footer: done.text.rows_footer,
            table_crc: blocks.table_crc(),
            tail_offset: done.table_tail_offset,
            tail_crc: tail,
        };
        let index_len = blocks.finish(&footer.encode())?;
        self.out.check_lengths(&[
            (LOGS_FILE, done.table),
            (
                LOG_INDEX_FILE,
                FileChecksum {
                    len: index_len,
                    crc32c: 0,
                },
            ),
            (PIECES_BLK, done.pieces_blk),
            (PIECES_IDX, done.pieces_idx),
            (TEXT_INDEX_FILE, done.text.index),
            (TEXT_ROWS_FILE, done.text.rows),
        ])?;

        let files = self.out.commit(&[
            LOGS_FILE,
            LOG_INDEX_FILE,
            PIECES_BLK,
            PIECES_IDX,
            TEXT_INDEX_FILE,
            TEXT_ROWS_FILE,
        ])?;
        Ok(PartMeta {
            part_id: self.part_id,
            level,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            rows,
            traces,
            min_start_ns: self.first_time_ns,
            max_end_ns: max_time_ns,
            files,
            created_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64),
            format_version: LOG_FORMAT_VERSION,
            payload: done.totals,
            kind: PartKind::Logs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nwdb_core::{BatchLimits, LogBatchBuilder, LogRecord, Origin};

    fn batch(first: u64, n: u64) -> RecordBatch {
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        for i in first..first + n {
            b.append(
                &LogRecord {
                    time_ns: 5,
                    arrival: i,
                    ..LogRecord::default()
                },
                &Origin::default(),
            );
        }
        b.finish()
    }

    #[test]
    fn the_row_cap_refuses_a_batch_that_would_pass_it_and_the_writer_stays_usable() {
        ROW_CAP.with(|c| c.set(10));
        let tmp = tempfile::tempdir().unwrap();
        let mut w = LogPartWriter::create(tmp.path(), 1, 0, 100, WriterOptions::default()).unwrap();
        w.write(&batch(0, 6)).unwrap();
        let err = w.write(&batch(6, 5)).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidArgument(m) if m.contains("at most 10")),
            "{err}"
        );
        // The refused batch left no trace: a batch up to the cap is taken.
        w.write(&batch(6, 4)).unwrap();
        let err = w.write(&batch(10, 1)).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
        let meta = w.finish(0).unwrap();
        assert_eq!(meta.rows, 10);
        ROW_CAP.with(|c| c.set(MAX_LOG_PART_ROWS));
    }
}
