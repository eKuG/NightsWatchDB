//! Writing one part.

use crate::index::{self, FileChecksum, FileChecksums, INDEX_FILE, TraceEntry};
use crate::rows::{RowsWriter, new_parquet_writer, parquet_props};
use crate::text::{DEFAULT_ROW_LIST_BUDGET_BYTES, DEFAULT_TEXT_INDEX_BUDGET_BYTES};
use crate::{PIECES_BLK, PIECES_IDX, SPANS_FILE, SUMMARY_FILE, TEXT_INDEX_FILE, TEXT_ROWS_FILE};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use nwdb_core::{
    Error, PartMeta, PayloadSplitter, RawColumn, Result, SpanColumns, SummaryBatchBuilder,
    SummaryBuilder, TraceId, TraceSummary, col, span_schema, summary_schema,
};
use nwdb_payload::PieceObserver;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Version of the part's file formats, recorded in [`PartMeta`] and in the
/// header of `traces.idx`. It must be raised on any change to the columns of
/// the Parquet files, their types or order, or the meaning of the raw
/// encodings in them. Version 2 added the length and CRC-32C of both Parquet
/// files to `traces.idx`; version 3 made the origin columns dictionary
/// columns; version 4 stores `attrs`, `events` and `links` as ropes and adds
/// the piece store, `pieces.blk` and `pieces.idx`, whose length and CRC-32C
/// are in `traces.idx` too; version 5 adds the CRC-32C of the rebuilt value to
/// every rope that has a reference; version 6 adds the length of the rebuilt
/// value to those ropes, and the text index and the piece-to-rows lists,
/// `text.idx` and `text.rows`, whose length and CRC-32C are in `traces.idx`
/// too; version 7 adds the `arrival` column to `spans.parquet`, adds the
/// CRC-32C of each group to the group index of `text.rows`, and records the
/// footer checksums of `text.idx` and `text.rows` in `traces.idx`.
pub const FORMAT_VERSION: u32 = 7;

/// The default for [`WriterOptions::dedup_window_bytes`]: 64 MiB.
pub const DEFAULT_DEDUP_WINDOW_BYTES: usize = 64 << 20;

/// The default for [`WriterOptions::piece_block_bytes`]: 1 MiB.
pub const DEFAULT_PIECE_BLOCK_BYTES: usize = 1 << 20;

/// The default for [`WriterOptions::min_piece_bytes`]: 8.
pub const DEFAULT_MIN_PIECE_BYTES: usize = 8;

/// The default for [`WriterOptions::max_pieces`]: 16,777,216.
pub const DEFAULT_MAX_PIECES: usize = 1 << 24;

/// Refuses a part written with another format version, saying so plainly. A
/// higher version was written by a newer release, and going back to an older
/// release is not supported; a lower one was written by a development version
/// before release 0.1.0. Release 0.1.0 writes version 7: a release that
/// changes the format goes on reading it, so this comparison then accepts
/// every version the build has a reader for, and no part is rewritten at the
/// start.
pub fn check_format_version(found: u32) -> nwdb_core::Result<()> {
    if found == FORMAT_VERSION {
        return Ok(());
    }
    Err(nwdb_core::Error::corrupt(format!(
        "the part has format version {found} but this build reads version {FORMAT_VERSION}; {}",
        unread_version(found, FORMAT_VERSION)
    )))
}

/// The end of the message that refuses a part, of any kind, of format version
/// `found` when this build reads version `reads`.
pub(crate) fn unread_version(found: u32, reads: u32) -> &'static str {
    if found > reads {
        "a newer release wrote it, and there is no migration back to an older release"
    } else {
        "parts of development versions before release 0.1.0 cannot be read, and there is no \
         migration"
    }
}

/// Rows per batch handed to the summary writer.
const SUMMARY_BATCH_ROWS: usize = 8_192;

/// Tuning of how a part is written. The defaults are the production values;
/// smaller ones exist so tests can produce many row groups cheaply.
#[derive(Clone)]
pub struct WriterOptions {
    /// A span row group is closed at this many rows. Default 16,384.
    pub row_group_rows: usize,
    /// A span row group is closed once this many value bytes (the lengths of
    /// all strings and raw columns, as in
    /// [`BatchLimits`](nwdb_core::BatchLimits)) have been written to it. The
    /// row that crosses the bound stays in the group, so a group can exceed
    /// it by one row. Default 64 MiB.
    pub row_group_bytes: usize,
    /// A summary row group is closed at this many rows. Default 16,384.
    pub summary_row_group_rows: usize,
    /// Decides which bytes of `attrs`, `events` and `links` are stored once in
    /// the piece store instead of in the row. `None` stores every value
    /// inline. Default `None`.
    pub splitter: Option<Arc<dyn PayloadSplitter>>,
    /// How many uncompressed bytes of recent piece blocks the writer keeps in
    /// memory to recognise repeated pieces (see
    /// [`PieceWriterOptions::dedup_window_bytes`]). Default 64 MiB. A smaller
    /// window never loses data; a repeat that falls outside it is stored
    /// again.
    pub dedup_window_bytes: usize,
    /// Uncompressed size at which a piece block is closed. Default 1 MiB.
    pub piece_block_bytes: usize,
    /// A cut shorter than this is stored inline, whatever the splitter says: a
    /// reference and a table entry cost more than such a piece. Default 8.
    pub min_piece_bytes: usize,
    /// Once the part holds this many pieces, further new text is stored
    /// inline; pieces that exist can still be referenced. The writer and every
    /// open reader keep a few bytes per piece, and a sender decides how many
    /// there are, so this bounds them; sharing is lost beyond it, nothing
    /// else. Default 16,777,216.
    pub max_pieces: usize,
    /// Told about each piece the first time it is stored, before the batch
    /// that holds it is written. `None` by default.
    pub piece_observer: Option<Arc<dyn PieceObserver>>,
    /// Memory the text index builder may hold for its open segment (see
    /// `nwdb_textindex::IndexOptions::segment_budget_bytes`; values below
    /// 1 MiB are raised to it). Default 32 MiB.
    pub text_index_budget_bytes: usize,
    /// Bytes of `(piece, row)` pairs held before they are sorted and written
    /// to a run file in the part's temporary directory; the runs are merged
    /// into `text.rows` when the part is finished. Eight bytes a pair. Default
    /// 32 MiB. Must be greater than zero.
    pub row_list_budget_bytes: usize,
}

impl std::fmt::Debug for WriterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriterOptions")
            .field("row_group_rows", &self.row_group_rows)
            .field("row_group_bytes", &self.row_group_bytes)
            .field("summary_row_group_rows", &self.summary_row_group_rows)
            .field("splitter", &self.splitter.as_ref().map(|_| "<splitter>"))
            .field("dedup_window_bytes", &self.dedup_window_bytes)
            .field("piece_block_bytes", &self.piece_block_bytes)
            .field("min_piece_bytes", &self.min_piece_bytes)
            .field("max_pieces", &self.max_pieces)
            .field(
                "piece_observer",
                &self.piece_observer.as_ref().map(|_| "<observer>"),
            )
            .field("text_index_budget_bytes", &self.text_index_budget_bytes)
            .field("row_list_budget_bytes", &self.row_list_budget_bytes)
            .finish()
    }
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            row_group_rows: 16_384,
            row_group_bytes: 64 * 1024 * 1024,
            summary_row_group_rows: 16_384,
            splitter: None,
            dedup_window_bytes: DEFAULT_DEDUP_WINDOW_BYTES,
            piece_block_bytes: DEFAULT_PIECE_BLOCK_BYTES,
            min_piece_bytes: DEFAULT_MIN_PIECE_BYTES,
            max_pieces: DEFAULT_MAX_PIECES,
            piece_observer: None,
            text_index_budget_bytes: DEFAULT_TEXT_INDEX_BUDGET_BYTES,
            row_list_budget_bytes: DEFAULT_ROW_LIST_BUDGET_BYTES,
        }
    }
}

impl WriterOptions {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.row_group_rows == 0
            || self.row_group_bytes == 0
            || self.summary_row_group_rows == 0
            || self.piece_block_bytes == 0
            || self.row_list_budget_bytes == 0
        {
            return Err(Error::invalid_argument(
                "writer options must all be greater than zero",
            ));
        }
        Ok(())
    }
}

/// The trace whose spans are currently arriving.
struct Current {
    trace_id: TraceId,
    first_row: u64,
    rows: u64,
}

/// Writes one immutable part: `spans.parquet`, `traces.idx`, `summary.parquet`,
/// `pieces.blk`, `pieces.idx`, `text.idx` and `text.rows` in a directory that appears under its final
/// name only when [`finish`](Self::finish) has made all of them durable.
///
/// Memory use while writing is the Parquet writer's row group (at most
/// [`WriterOptions::row_group_bytes`] of stored value bytes, plus one row), the
/// de-duplication window ([`WriterOptions::dedup_window_bytes`]) with the open
/// piece block and the hash map over its pieces, the length of every piece in
/// its compact on-disk form (one to three bytes each, at most
/// [`WriterOptions::max_pieces`] of them), and one [`TraceEntry`] and one
/// [`TraceSummary`] per trace so far, and the text index and the pairs of
/// pieces and rows, each within its own budget
/// ([`WriterOptions::text_index_budget_bytes`] and
/// [`WriterOptions::row_list_budget_bytes`]). It does not grow with the number of
/// spans or with the amount of unique text.
///
/// Dropping a writer that was not finished removes the temporary directory.
pub struct PartWriter {
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,

    out: RowsWriter,

    entries: Vec<TraceEntry>,
    /// Ids of traces that have ended, to reject a trace that comes back.
    finished: HashSet<TraceId>,
    current: Option<Current>,
    summarizer: SummaryBuilder,
    summaries: Vec<TraceSummary>,

    level: u8,
}

impl PartWriter {
    /// Starts a part in `<parts_dir>/<part_dir_name(part_id)>.tmp`.
    ///
    /// `window_start_ns` and `window_ns` describe the time window the part
    /// covers and are recorded in the returned [`PartMeta`]. Creates
    /// `parts_dir` if it does not exist.
    ///
    /// Fails with [`Error::InvalidArgument`] if the final or the temporary
    /// directory already exists, if `window_ns` is not positive, or if
    /// `options` has a zero bound.
    ///
    /// After any error from [`write`](Self::write) or
    /// [`finish`](Self::finish) other than [`Error::Fatal`], the writer is
    /// gone or unusable and nothing is left behind; the caller must still
    /// use a new part id for the next attempt. After [`Error::Fatal`] the
    /// part may or may not exist and be durable: do not reuse the id and
    /// restart.
    pub fn create(
        parts_dir: impl AsRef<Path>,
        part_id: u64,
        window_start_ns: i64,
        window_ns: i64,
        options: WriterOptions,
    ) -> Result<Self> {
        options.validate()?;
        if window_ns <= 0 {
            return Err(Error::invalid_argument(format!(
                "window_ns must be positive, got {window_ns}"
            )));
        }
        let out = RowsWriter::create(
            parts_dir.as_ref(),
            part_id,
            options,
            SPANS_FILE,
            span_schema(),
            &SPAN_RAW_COLUMNS,
        )?;
        Ok(Self {
            part_id,
            window_start_ns,
            window_ns,
            out,
            entries: Vec::new(),
            finished: HashSet::new(),
            current: None,
            summarizer: SummaryBuilder::new(),
            summaries: Vec::new(),
            level: 0,
        })
    }

    /// Appends a batch with the span schema.
    ///
    /// All spans of one trace must arrive contiguously, though a trace may
    /// continue into the next batch, and a trace that has ended must not
    /// appear again. Spans are stored in the order given. A batch that breaks
    /// these rules, or has the wrong schema, is rejected with
    /// [`Error::InvalidArgument`] before any of it is written, and the writer
    /// stays usable.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_batch(batch, true)
    }

    /// Like [`write`](Self::write), for a batch whose `attrs`, `events` and
    /// `links` already are ropes of this part's piece store (their references
    /// name pieces this writer holds, and the references are counted with
    /// [`add_references`](Self::add_references)). The splitter is not asked.
    pub(crate) fn write_stored(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_batch(batch, false)
    }

    /// `raw` says whether the raw columns of `batch` still have to be turned
    /// into ropes. Everything else, the contiguity rules, the summary and the
    /// row groups, is the same for both.
    fn write_batch(&mut self, batch: &RecordBatch, raw: bool) -> Result<()> {
        self.out.check_usable()?;
        let columns = SpanColumns::try_new(batch)?;
        if columns.is_empty() {
            return Ok(());
        }
        let runs = self.plan_runs(batch)?;

        // Nothing below can fail except the Parquet write, after which the
        // writer is marked broken.
        for (trace_id, range) in &runs {
            if self
                .current
                .as_ref()
                .is_some_and(|c| c.trace_id != *trace_id)
            {
                self.end_current_trace();
            }
            let first_row = self.out.rows() + range.start as u64;
            let current = self.current.get_or_insert(Current {
                trace_id: *trace_id,
                first_row,
                rows: 0,
            });
            current.rows += range.len() as u64;
            for row in range.clone() {
                self.summarizer
                    .push(&columns.record(row))
                    .expect("the run holds one trace");
            }
        }
        self.out.write_rows(batch, raw)
    }

    /// Splits a batch into runs of equal trace id and checks the contiguity
    /// rules without changing any state.
    fn plan_runs(&self, batch: &RecordBatch) -> Result<Vec<(TraceId, Range<usize>)>> {
        let ids = batch.column(0).as_fixed_size_binary();
        let mut runs: Vec<(TraceId, Range<usize>)> = Vec::new();
        for row in 0..ids.len() {
            let id = TraceId::from_slice(ids.value(row)).expect("column width is checked");
            match runs.last_mut() {
                Some((last, range)) if *last == id => range.end = row + 1,
                _ => runs.push((id, row..row + 1)),
            }
        }

        let mut ended_in_batch: HashSet<TraceId> = HashSet::new();
        let mut open = self.current.as_ref().map(|c| (c.trace_id, c.rows));
        for (id, range) in &runs {
            let before = match open {
                Some((open_id, rows)) if open_id == *id => rows,
                Some((open_id, _)) => {
                    ended_in_batch.insert(open_id);
                    0
                }
                None => 0,
            };
            if before == 0 && (self.finished.contains(id) || ended_in_batch.contains(id)) {
                return Err(Error::invalid_argument(format!(
                    "trace {id} appears again after other traces: the spans of a trace must be \
                     written contiguously"
                )));
            }
            let total = before + range.len() as u64;
            if total > u64::from(u32::MAX) {
                return Err(Error::invalid_argument(format!(
                    "trace {id} has more than {} spans",
                    u32::MAX
                )));
            }
            open = Some((*id, total));
        }
        Ok(runs)
    }

    fn end_current_trace(&mut self) {
        let Some(current) = self.current.take() else {
            return;
        };
        let summary = self
            .summarizer
            .finish_trace()
            .expect("a trace in progress has spans");
        self.entries.push(TraceEntry {
            trace_id: current.trace_id,
            first_row: current.first_row,
            row_count: u32::try_from(current.rows).expect("checked when the rows arrived"),
            start_ns: summary.start_ns,
            end_ns: summary.end_ns,
        });
        self.finished.insert(current.trace_id);
        self.summaries.push(summary);
    }

    /// Sets the compaction level recorded in the part's [`PartMeta`]. A flush
    /// leaves it at 0.
    pub(crate) fn set_level(&mut self, level: u8) {
        self.level = level;
    }

    /// Stores `bytes` as a piece of this part, or finds the piece that holds
    /// them, under the same rules a splitter's cuts follow: once the part
    /// holds `max_pieces` pieces only a piece that exists is used, and `None`
    /// says the bytes must go inline. A new piece is announced to the
    /// observer. The use is not counted; see
    /// [`add_references`](Self::add_references).
    pub(crate) fn intern_piece(&mut self, bytes: &[u8]) -> Result<Option<u32>> {
        self.out.intern_piece(bytes)
    }

    /// Counts `bytes` more bytes of references to pieces, for ropes written
    /// with [`write_stored`](Self::write_stored). Every reference in every row
    /// written must be counted once, or `verify` finds the part inconsistent.
    pub(crate) fn add_references(&mut self, bytes: u64) {
        self.out.add_references(bytes);
    }

    /// Writes the summary and the index, makes the part durable and moves it
    /// to its final directory.
    ///
    /// Fails with [`Error::InvalidArgument`] if no rows were written. On any
    /// failure before the directory is renamed, nothing is left behind, but
    /// the caller must use a new part id for the next attempt. If a step
    /// after the rename fails (syncing the parts directory), the part may or
    /// may not be durable and the result is [`Error::Fatal`]: the caller must
    /// not reuse the id and should restart.
    pub fn finish(mut self) -> Result<PartMeta> {
        self.out.check_usable()?;
        self.end_current_trace();
        if self.out.rows() == 0 {
            return Err(Error::invalid_argument(
                "a part must contain at least one row",
            ));
        }

        let done = self.out.finish_rows()?;
        let summary_sum = self.write_summary()?;
        self.out.check_lengths(&[
            (SPANS_FILE, done.table),
            (SUMMARY_FILE, summary_sum),
            (PIECES_BLK, done.pieces_blk),
            (PIECES_IDX, done.pieces_idx),
            (TEXT_INDEX_FILE, done.text.index),
            (TEXT_ROWS_FILE, done.text.rows),
        ])?;

        self.entries.sort_by_key(|e| e.trace_id);
        let checksums = FileChecksums {
            spans: done.table,
            summary: summary_sum,
            pieces_blk: done.pieces_blk,
            pieces_idx: done.pieces_idx,
            text_index: done.text.index,
            text_rows: done.text.rows,
            text_index_footer: done.text.index_footer,
            text_rows_footer: done.text.rows_footer,
        };
        write_synced(
            &self.out.tmp_dir().join(INDEX_FILE),
            &index::encode(&self.entries, checksums),
        )?;

        let files = self.out.commit(&[
            SPANS_FILE,
            INDEX_FILE,
            SUMMARY_FILE,
            PIECES_BLK,
            PIECES_IDX,
            TEXT_INDEX_FILE,
            TEXT_ROWS_FILE,
        ])?;

        Ok(PartMeta {
            part_id: self.part_id,
            level: self.level,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            rows: self.out.rows(),
            traces: self.entries.len() as u64,
            min_start_ns: self
                .entries
                .iter()
                .map(|e| e.start_ns)
                .min()
                .expect("rows > 0"),
            max_end_ns: self
                .entries
                .iter()
                .map(|e| e.end_ns)
                .max()
                .expect("rows > 0"),
            files,
            created_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64),
            format_version: FORMAT_VERSION,
            payload: done.totals,
            kind: nwdb_core::PartKind::Spans,
        })
    }

    /// Writes `summary.parquet` and returns its length and checksum.
    fn write_summary(&mut self) -> Result<FileChecksum> {
        self.summaries.sort_by_key(|s| (s.start_ns, s.trace_id));
        let (mut writer, file, digest) = new_parquet_writer(
            &self.out.tmp_dir().join(SUMMARY_FILE),
            summary_schema(),
            parquet_props(self.out.options().summary_row_group_rows),
        )?;
        let mut builder = SummaryBatchBuilder::new();
        for summary in &self.summaries {
            builder.append(summary);
            if builder.len() >= SUMMARY_BATCH_ROWS {
                writer.write(&builder.finish()).map_err(Error::other)?;
            }
        }
        if !builder.is_empty() {
            writer.write(&builder.finish()).map_err(Error::other)?;
        }
        writer.close().map_err(Error::other)?;
        file.sync_all()?;
        Ok(digest.get())
    }
}

/// The raw columns of the span table, in schema terms.
pub(crate) const SPAN_RAW_COLUMNS: [(&str, RawColumn); 3] = [
    (col::ATTRS, RawColumn::Attrs),
    (col::EVENTS, RawColumn::Events),
    (col::LINKS, RawColumn::Links),
];

fn write_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = File::create_new(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Makes the next [`sync_after_rename`] on this thread fail.
    pub(crate) static FAIL_SYNC_AFTER_RENAME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn sync_after_rename(dir: &Path) -> Result<()> {
    #[cfg(test)]
    if FAIL_SYNC_AFTER_RENAME.with(|f| f.replace(false)) {
        return Err(std::io::Error::other("injected failure").into());
    }
    sync_dir(dir)
}

/// The directory that holds `path`; `.` for a bare relative name.
pub(crate) fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Creates `dir` and any missing parents, and syncs the parent of every
/// directory it created: a new directory is not durable until its parent has
/// been synced.
pub(crate) fn create_dir_all_synced(dir: &Path) -> Result<()> {
    let mut missing = Vec::new();
    let mut p = dir;
    while !p.as_os_str().is_empty() && !p.exists() {
        missing.push(p);
        match p.parent() {
            Some(parent) => p = parent,
            None => break,
        }
    }
    fs::create_dir_all(dir)?;
    for created in missing {
        sync_dir(parent_of(created))?;
    }
    Ok(())
}

/// Bytes of the key a row holds for each dictionary column.
const KEY_BYTES: u64 = 4;

/// Total length of the values of a dictionary.
fn dictionary_value_bytes(values: &ArrayRef) -> u64 {
    match values.data_type() {
        DataType::Utf8 => values.as_string::<i32>().value_data().len() as u64,
        DataType::LargeBinary => values.as_binary::<i64>().value_data().len() as u64,
        _ => 0,
    }
}

/// Per-row sum of the lengths of every string and binary value, the same
/// measure as [`BatchLimits`](nwdb_core::BatchLimits) uses: a dictionary
/// column counts its 4-byte key in every row and its values once.
pub(crate) fn row_value_bytes(batch: &RecordBatch) -> Vec<u64> {
    fn add<O: Copy + Into<i64>>(out: &mut [u64], offsets: &[O]) {
        for (sum, w) in out.iter_mut().zip(offsets.windows(2)) {
            *sum += (w[1].into() - w[0].into()) as u64;
        }
    }
    let mut out = vec![0u64; batch.num_rows()];
    for column in batch.columns() {
        match column.data_type() {
            DataType::Utf8 => add(&mut out, column.as_string::<i32>().value_offsets()),
            DataType::LargeBinary => add(&mut out, column.as_binary::<i64>().value_offsets()),
            // A row holds its key; the values are stored once, so they are
            // charged to the first row of the batch, once, instead of to
            // every row that uses them.
            DataType::Dictionary(_, _) => {
                let dict = column.as_any_dictionary();
                for sum in out.iter_mut() {
                    *sum += KEY_BYTES;
                }
                if let Some(first) = out.first_mut() {
                    *first += dictionary_value_bytes(dict.values());
                }
            }
            _ => {}
        }
    }
    out
}

/// Per-row sum of the lengths of every string and binary value, each row
/// measured alone: a dictionary column counts its 4-byte key and the length of
/// the value the key names, in every row.
pub(crate) fn row_own_bytes(batch: &RecordBatch) -> Vec<u64> {
    fn add<O: Copy + Into<i64>>(out: &mut [u64], offsets: &[O]) {
        for (sum, w) in out.iter_mut().zip(offsets.windows(2)) {
            *sum += (w[1].into() - w[0].into()) as u64;
        }
    }
    let mut out = vec![0u64; batch.num_rows()];
    for column in batch.columns() {
        match column.data_type() {
            DataType::Utf8 => add(&mut out, column.as_string::<i32>().value_offsets()),
            DataType::LargeBinary => add(&mut out, column.as_binary::<i64>().value_offsets()),
            DataType::Dictionary(_, _) => {
                let dict = column.as_any_dictionary();
                let values = dict.values();
                // A dictionary with no value has only null rows.
                let keys = if values.is_empty() {
                    Vec::new()
                } else {
                    dict.normalized_keys()
                };
                for (row, sum) in out.iter_mut().enumerate() {
                    *sum += KEY_BYTES;
                    if !values.is_empty() && column.is_valid(row) {
                        *sum += match values.data_type() {
                            DataType::Utf8 => values.as_string::<i32>().value(keys[row]).len(),
                            DataType::LargeBinary => {
                                values.as_binary::<i64>().value(keys[row]).len()
                            }
                            _ => 0,
                        } as u64;
                    }
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use nwdb_core::{BatchLimits, SpanBatchBuilder, SpanId, SpanRecord, part_dir_name};

    #[test]
    fn a_failure_after_the_rename_is_fatal() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = PartWriter::create(tmp.path(), 5, 0, 1_000, WriterOptions::default()).unwrap();
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&SpanRecord {
            trace_id: TraceId([1; 16]),
            span_id: SpanId([1; 8]),
            name: "n",
            ..SpanRecord::default()
        });
        w.write(&b.finish()).unwrap();
        FAIL_SYNC_AFTER_RENAME.with(|f| f.set(true));
        let err = w.finish().unwrap_err();
        assert!(
            matches!(&err, Error::Fatal(m) if m.contains("do not reuse")),
            "{err}"
        );
        // The part is in place (it may be durable), and its id is taken.
        let dir = tmp.path().join(part_dir_name(5));
        assert!(dir.is_dir());
        assert!(
            !tmp.path()
                .join(format!("{}.tmp", part_dir_name(5)))
                .exists()
        );
        let again = PartWriter::create(tmp.path(), 5, 0, 1_000, WriterOptions::default());
        assert!(matches!(again.err(), Some(Error::InvalidArgument(_))));
    }

    #[test]
    fn a_span_batch_without_one_of_the_raw_columns_is_refused_and_the_writer_stays_usable() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = PartWriter::create(tmp.path(), 6, 0, 1_000, WriterOptions::default()).unwrap();
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&SpanRecord {
            trace_id: TraceId([1; 16]),
            span_id: SpanId([1; 8]),
            name: "n",
            attrs: b"some attributes",
            ..SpanRecord::default()
        });
        let batch = b.finish();
        for (name, _) in SPAN_RAW_COLUMNS {
            let schema = batch.schema();
            let keep: Vec<usize> = (0..schema.fields().len())
                .filter(|&i| schema.field(i).name() != name)
                .collect();
            let without = batch.project(&keep).unwrap();
            let err = w.write(&without).unwrap_err();
            assert!(matches!(err, Error::InvalidArgument(_)), "{name}: {err}");
        }
        w.write(&batch).unwrap();
        w.finish().unwrap();
    }

    #[test]
    fn value_bytes_match_the_core_measure() {
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        let mut expected = Vec::new();
        for i in 0..5usize {
            let attrs = vec![7u8; i * 100];
            let before = b.value_bytes();
            b.append(&SpanRecord {
                trace_id: TraceId([1; 16]),
                span_id: SpanId([i as u8; 8]),
                name: "n",
                service_name: (i % 2 == 0).then_some("service"),
                attrs: &attrs,
                events: (i % 3 == 0).then_some(&attrs[..]),
                ..SpanRecord::default()
            });
            expected.push((b.value_bytes() - before) as u64);
        }
        let batch = b.finish();
        assert_eq!(row_value_bytes(&batch), expected);
        // A slice measures the rows it covers, and carries the dictionary
        // ("service", 7 bytes) on its first row, whether or not that row is
        // the one that introduced the value.
        assert_eq!(
            row_value_bytes(&batch.slice(2, 2)),
            [expected[2] + 7, expected[3]]
        );
    }
}
