//! Reading one log part.

use super::{
    FOOTER_BYTES, Footer, LOG_INDEX_FILE, LOGS_FILE, MAGIC, RECORD_BYTES, check_log_format_version,
};
use crate::blocks::{Blocks, ENTRY_BYTES, u32_at};
use crate::held::Held;
use crate::reader::{Table, check_sum};
use crate::search::{TextFiles, TextRecord};
use crate::{PIECES_BLK, PIECES_IDX, SearchLimits, TEXT_INDEX_FILE, TEXT_ROWS_FILE, TextStats};
use arrow_array::Array;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use nwdb_core::{DirFiles, Error, PartFiles, PartKind, PartMeta, Result, TraceId, col, log_schema};
use nwdb_payload::PieceReader;
use nwdb_textindex::Query;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn bad(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(LOG_INDEX_FILE, msg)
}

/// The columns [`LogPartReader::value_bytes`] measures: every string and
/// binary column.
const VALUE_COLUMNS: [&str; 11] = [
    col::SEVERITY_TEXT,
    col::BODY,
    col::ATTRS,
    col::EVENT_NAME,
    col::RESOURCE,
    col::SERVICE_NAME,
    col::RESOURCE_SCHEMA_URL,
    col::SCOPE,
    col::SCOPE_NAME,
    col::SCOPE_VERSION,
    col::SCOPE_SCHEMA_URL,
];

/// Rows read at a time when `verify` goes over the `trace_id` column.
const VERIFY_ROWS: u64 = 64 * 1024;

/// A count and an order-independent sum of hashes of `(trace id, row)` pairs.
#[derive(Default)]
pub(crate) struct PairDigest {
    count: u64,
    sum: u64,
}

impl PairDigest {
    fn add(&mut self, trace: &[u8], row: u32) {
        use std::hash::Hasher;
        let mut h = std::hash::DefaultHasher::new();
        h.write(trace);
        h.write_u32(row);
        self.count += 1;
        self.sum = self.sum.wrapping_add(h.finish());
    }
}

/// The order of two records of a trace block: the trace id's bytes, then the
/// row.
fn key(record: &[u8]) -> (&[u8], u32) {
    (&record[..16], u32_at(record, 16))
}

/// Reads one log part. Holds the open files, the Parquet footers and offset
/// indexes of `logs.parquet`, the piece lengths, the text files' directories
/// and the block table of `logs.idx` (36 bytes per block, about 0.04 bytes per
/// row that has a trace id); nothing per row.
///
/// Reads are positioned reads, so one reader serves many threads and keeps
/// working after the part directory has been removed.
pub struct LogPartReader {
    dir: PathBuf,
    meta: PartMeta,
    footer: Footer,
    blocks: Blocks,
    logs: Table,
    store: Arc<PieceReader>,
    text: TextFiles,
}

impl LogPartReader {
    /// Opens the part in `part_dir`, whose metadata is `meta`, and checks, in
    /// this order, each as [`Error::Corrupt`] naming the file (a missing file
    /// as well). First `meta` itself: that its kind is logs and its format
    /// version the one this build reads. Then:
    ///
    /// 1. `logs.idx` ends in a footer with the magic;
    /// 2. the format version, before anything else is looked at;
    /// 3. the footer's checksum;
    /// 4. the part id and the window are those of `meta`;
    /// 5. the file's length is the one `meta.files` records, and the block
    ///    table fits in it;
    /// 6. the blocks, the table and the footer add up to the file;
    /// 7. the table's checksum;
    /// 8. the blocks are contiguous from offset 0;
    /// 9. first keys do not decrease;
    /// 10. every block's lengths are within bounds;
    /// 11. the footer's row count, trace count and time range are `meta`'s,
    ///     there are no more entries than rows, no more traces than entries,
    ///     and the blocks' lengths are 20 bytes per entry;
    /// 12. each other file has the length the footer records and `meta.files`
    ///     lists, `pieces.idx`
    ///     the recorded checksum (which binds every piece block), both text
    ///     files the recorded footer checksums and as many documents and lists
    ///     as the part has pieces, and `logs.parquet` the checksum the footer
    ///     records for its tail (the page indexes and the Parquet footer, which
    ///     are read once and checked before the library sees them), the log
    ///     schema and the row count of `meta`.
    ///
    /// No block of `logs.idx` and no data page is read. See
    /// [`verify`](Self::verify) for the rest.
    pub fn open(part_dir: impl AsRef<Path>, meta: &PartMeta) -> Result<Self> {
        Self::open_from(&DirFiles::new(part_dir.as_ref()), meta)
    }

    /// Like [`open`](Self::open), over the files of the part as `files` gives
    /// them.
    pub fn open_from(files: &dyn PartFiles, meta: &PartMeta) -> Result<Self> {
        if meta.kind != PartKind::Logs {
            return Err(Error::corrupt(format!(
                "the part's metadata is of a {:?} part, not a log part",
                meta.kind
            )));
        }
        check_log_format_version(meta.format_version)?;
        let file = files
            .open(LOG_INDEX_FILE)
            .map_err(|e| Error::part_file_open(LOG_INDEX_FILE, e))?;
        let len = file.size()?;
        if len < FOOTER_BYTES as u64 {
            return Err(bad(format!(
                "file has {len} bytes, fewer than the {FOOTER_BYTES} of the footer"
            )));
        }
        let mut f = [0u8; FOOTER_BYTES];
        file.read_once(&mut f, len - FOOTER_BYTES as u64)
            .map_err(|e| Error::read_failed(LOG_INDEX_FILE, e))?;
        if &f[0..4] != MAGIC {
            return Err(bad("bad magic: not a log part"));
        }
        if let Err(Error::Corrupt(msg)) = check_log_format_version(u32_at(&f, 4)) {
            return Err(bad(msg));
        }
        if crc32c::crc32c(&f[..FOOTER_BYTES - 4]) != u32_at(&f, FOOTER_BYTES - 4) {
            return Err(bad("footer checksum mismatch"));
        }
        let footer = Footer::decode(&f);
        if footer.part_id != meta.part_id
            || footer.window_start_ns != meta.window_start_ns
            || footer.window_ns != meta.window_ns
        {
            return Err(bad(format!(
                "the footer is of part {} (window {} + {}), not of part {} (window {} + {})",
                footer.part_id,
                footer.window_start_ns,
                footer.window_ns,
                meta.part_id,
                meta.window_start_ns,
                meta.window_ns
            )));
        }
        if meta.files.get(LOG_INDEX_FILE) != Some(&len) {
            return Err(bad(format!(
                "file has {len} bytes but the part's metadata says {:?}",
                meta.files.get(LOG_INDEX_FILE)
            )));
        }
        let blocks = Blocks::open(
            file,
            LOG_INDEX_FILE,
            len,
            FOOTER_BYTES,
            footer.blocks,
            footer.table_crc,
        )?;
        if footer.rows != meta.rows
            || footer.traces != meta.traces
            || footer.min_time_ns != meta.min_start_ns
            || footer.max_time_ns != meta.max_end_ns
        {
            return Err(bad(
                "the footer's row count, trace count or time range differs from the part's metadata",
            ));
        }
        if footer.entries > footer.rows || footer.traces > footer.entries {
            return Err(bad(format!(
                "the footer has {} entries and {} traces for {} rows",
                footer.entries, footer.traces, footer.rows
            )));
        }
        let mut record_bytes = 0u64;
        for (i, e) in blocks.table.as_chunks::<ENTRY_BYTES>().0.iter().enumerate() {
            let ulen = u32_at(e, 28);
            if !(ulen as usize).is_multiple_of(RECORD_BYTES) {
                return Err(bad(format!(
                    "block {i} declares {ulen} uncompressed bytes, not a whole number of records"
                )));
            }
            record_bytes += u64::from(ulen);
        }
        if record_bytes != footer.entries.saturating_mul(RECORD_BYTES as u64) {
            return Err(bad(format!(
                "the blocks hold {} records but the footer has {} entries",
                record_bytes / RECORD_BYTES as u64,
                footer.entries
            )));
        }

        let held = Held::new(files);
        for (name, recorded) in [
            (LOGS_FILE, footer.logs.len),
            (PIECES_BLK, footer.pieces_blk.len),
            (PIECES_IDX, footer.pieces_idx.len),
            (TEXT_INDEX_FILE, footer.text_index.len),
            (TEXT_ROWS_FILE, footer.text_rows.len),
        ] {
            let on_disk = held.open_and_size(name)?;
            if on_disk != recorded {
                return Err(Error::corrupt_in(
                    name,
                    format!("file has {on_disk} bytes but {LOG_INDEX_FILE} recorded {recorded}"),
                ));
            }
            if meta.files.get(name) != Some(&recorded) {
                return Err(Error::corrupt_in(
                    name,
                    format!(
                        "file has {recorded} bytes but the part's metadata says {:?}",
                        meta.files.get(name)
                    ),
                ));
            }
        }
        let files: &dyn PartFiles = &held;
        let store = Arc::new(PieceReader::open_recorded_from(
            files,
            footer.pieces_blk,
            footer.pieces_idx,
        )?);
        let text = TextFiles::open(
            files,
            &TextRecord {
                index: footer.text_index,
                rows: footer.text_rows,
                index_footer: footer.text_index_footer,
                rows_footer: footer.text_rows_footer,
                recorded_by: LOG_INDEX_FILE,
                table: LOGS_FILE,
            },
            store.totals().pieces,
        )?;
        let mut logs = Table::open(
            files,
            LOGS_FILE,
            LOG_INDEX_FILE,
            &log_schema(),
            footer.logs.len,
            Some((footer.tail_offset, footer.tail_crc)),
        )?;
        logs.store = Some(store.clone());
        if logs.rows() != meta.rows {
            return Err(Error::corrupt_in(
                LOGS_FILE,
                format!(
                    "{} rows but the part's metadata says {}",
                    logs.rows(),
                    meta.rows
                ),
            ));
        }
        Ok(Self {
            dir: files.location(),
            meta: meta.clone(),
            footer,
            blocks,
            logs,
            store,
            text,
        })
    }

    /// The metadata the part was opened with.
    pub fn meta(&self) -> &PartMeta {
        &self.meta
    }

    /// Number of rows.
    pub fn row_count(&self) -> u64 {
        self.meta.rows
    }

    /// Number of row groups in `logs.parquet`.
    pub fn row_group_count(&self) -> usize {
        self.logs.row_group_count()
    }

    /// Blocks of `logs.idx` read since open.
    pub fn index_blocks_read(&self) -> u64 {
        self.blocks.blocks_read()
    }

    /// Piece blocks read and decompressed since open. A read that returns
    /// neither `body` nor `attrs` leaves it unchanged, and so does
    /// [`value_bytes`](Self::value_bytes).
    pub fn payload_blocks_loaded(&self) -> u64 {
        self.store.blocks_loaded()
    }

    /// The part's piece store, as [`PartReader::piece_store`](crate::PartReader::piece_store).
    pub fn piece_store(&self) -> &PieceReader {
        &self.store
    }

    /// Counts describing the part's text files.
    pub fn text_stats(&self) -> TextStats {
        self.text.stats()
    }

    /// Checks everything the part is bound by, reading all of it: the length
    /// and CRC-32C of `logs.parquet`, `pieces.blk` and `pieces.idx` against the
    /// footer, every piece block, both text files in full, every rope of every
    /// row against the store, and every block of `logs.idx` (with the order of
    /// its records across the file and its counts against the footer). Fails
    /// with [`Error::Corrupt`] naming the file. It reads the handles this
    /// reader holds open, so a part that passes opens, as long as its files were
    /// not replaced after this reader opened them.
    ///
    /// This costs a sequential read of the part and a rebuild of every value,
    /// so [`open`](Self::open) does not do it; compaction and a scrubber should.
    pub fn verify(&self) -> Result<()> {
        let index = self.verify_files()?;
        self.text.verify()?;
        self.logs.verify_ropes()?;
        self.verify_trace_ids(index)
    }

    /// The part of [`verify`](Self::verify) that reads the files and rebuilds
    /// no value: `logs.parquet`, the piece store and the blocks of `logs.idx`.
    /// The checksum of `logs.parquet` covers every rope, so a part that passes
    /// holds the ropes it was written with, which is all a caller that carries
    /// them over unchanged needs to know.
    pub(crate) fn verify_files(&self) -> Result<PairDigest> {
        self.logs.verify(self.footer.logs)?;
        let (blk, idx) = self.store.file_sums()?;
        for (name, now, recorded) in [
            (PIECES_BLK, blk, self.footer.pieces_blk),
            (PIECES_IDX, idx, self.footer.pieces_idx),
        ] {
            check_sum(name, LOG_INDEX_FILE, now.len, now, recorded)?;
        }
        self.store.verify()?;
        self.verify_blocks()
    }

    /// Compares the `trace_id` column of the table with what the index holds:
    /// the same rows under the same traces, whatever the order. One batch of
    /// the column is held at a time.
    fn verify_trace_ids(&self, index: PairDigest) -> Result<()> {
        let projection = self.logs.projection(Some(&[col::TRACE_ID]))?;
        let mut table = PairDigest::default();
        for group in 0..self.logs.row_group_count() {
            let range = self.logs.group_range(group);
            let mut first = range.start;
            while first < range.end {
                let count = (range.end - first).min(VERIFY_ROWS);
                for batch in self
                    .logs
                    .read_rows(first, count, projection.as_ref(), false)?
                {
                    let ids = batch.column(0).as_fixed_size_binary();
                    for i in 0..batch.num_rows() {
                        if !ids.is_null(i) {
                            table.add(ids.value(i), (first + i as u64) as u32);
                        }
                    }
                    first += batch.num_rows() as u64;
                }
            }
        }
        if table.count != index.count || table.sum != index.sum {
            return Err(bad(format!(
                "the index lists {} rows under traces but the table's trace_id column holds {} \
                 rows with a trace id, or not the same rows under the same traces",
                index.count, table.count
            )));
        }
        Ok(())
    }

    /// The directory the part was opened from, to name it in an error.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// About how many bytes row `row` takes as stored: the average of its row
    /// group. The merge and the engine's scan size their reads with it before
    /// they have read anything.
    pub fn estimated_row_bytes(&self, row: u64) -> u64 {
        self.logs.estimated_row_bytes(row)
    }

    /// Reads every block of `logs.idx`.
    fn verify_blocks(&self) -> Result<PairDigest> {
        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        let (mut entries, mut traces) = (0u64, 0u64);
        let mut previous: Option<[u8; RECORD_BYTES]> = None;
        let mut digest = PairDigest::default();
        for i in 0..self.blocks.len() {
            self.block(i, &mut comp, &mut raw)?;
            if let Some(p) = &previous
                && key(p) >= key(&raw)
            {
                return Err(bad(format!(
                    "block {i} does not follow the records of the block before it"
                )));
            }
            for r in raw.as_chunks::<RECORD_BYTES>().0.iter() {
                if previous.is_none_or(|p| p[..16] != r[..16]) {
                    traces += 1;
                }
                entries += 1;
                digest.add(&r[..16], u32_at(r, 16));
                previous = Some(*r);
            }
        }
        if entries != self.footer.entries || traces != self.footer.traces {
            return Err(bad(format!(
                "the blocks hold {entries} entries of {traces} traces, the footer says {} of {}",
                self.footer.entries, self.footer.traces
            )));
        }
        Ok(digest)
    }

    /// Loads block `i` into `raw` and checks it: its checksum and length (by
    /// the block layer), that it holds whole records, that it starts with the
    /// trace id its table entry names, that its records increase strictly and
    /// that every row is one of the part's.
    fn block(&self, i: usize, comp: &mut Vec<u8>, raw: &mut Vec<u8>) -> Result<()> {
        self.blocks.load(i, comp, raw)?;
        if raw.is_empty() || !raw.len().is_multiple_of(RECORD_BYTES) {
            return Err(bad(format!(
                "block {i} holds {} bytes, not a whole number of records",
                raw.len()
            )));
        }
        if raw[..16] != self.blocks.first_key(i) {
            return Err(bad(format!(
                "block {i} does not start with the trace id its table entry names"
            )));
        }
        let mut previous: Option<&[u8]> = None;
        for r in raw.as_chunks::<RECORD_BYTES>().0.iter() {
            if u64::from(u32_at(r, 16)) >= self.meta.rows {
                return Err(bad(format!(
                    "block {i} lists row {} but the part has {} rows",
                    u32_at(r, 16),
                    self.meta.rows
                )));
            }
            if previous.is_some_and(|p| key(p) >= key(r)) {
                return Err(bad(format!(
                    "block {i} has records that do not increase strictly"
                )));
            }
            previous = Some(r);
        }
        Ok(())
    }

    /// The row groups of `logs.parquet` whose `time_ns` statistics overlap the
    /// inclusive range `from_ns..=to_ns`, newest first, each as its rows and
    /// the largest `time_ns` its statistics allow (`i64::MAX` if it has none).
    /// A group that has no statistics is kept. It reads no data page and no
    /// block: the caller reads the rows it wants with
    /// [`read_rows`](Self::read_rows) and filters them by time.
    pub fn groups_rev(&self, from_ns: i64, to_ns: i64) -> Result<Vec<(Range<u64>, i64)>> {
        let mut groups = self
            .logs
            .overlapping(col::TIME_NS, Some(from_ns), Some(to_ns))?;
        groups.reverse();
        groups
            .into_iter()
            .map(|g| Ok((self.logs.group_range(g), self.logs.max_of(col::TIME_NS, g)?)))
            .collect()
    }

    /// Reads `count` rows from row `first` of `logs.parquet`, with `body` and
    /// `attrs` rebuilt. `projection` names the columns to return, in the order
    /// wanted; `None` returns all of them. Fails with
    /// [`Error::InvalidArgument`] if the rows are not inside the part. No
    /// returned batch holds much more than the byte bound of
    /// [`BatchLimits::DEFAULT`](nwdb_core::BatchLimits::DEFAULT) in values.
    pub fn read_rows(
        &self,
        first: u64,
        count: u64,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.logs.projection(projection)?;
        self.logs.read_rows(first, count, projection.as_ref(), true)
    }

    /// Like [`read_rows`](Self::read_rows), but `body` and `attrs` are
    /// returned as stored: ropes, and no piece is read.
    pub fn read_rows_stored(
        &self,
        first: u64,
        count: u64,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.logs.projection(projection)?;
        self.logs
            .read_rows(first, count, projection.as_ref(), false)
    }

    /// The value bytes each of `rows` takes once rebuilt, from the stored
    /// ropes, without reading any piece, in one pass over the table. `rows`
    /// must be strictly ascending and inside the part. The measure is that of
    /// [`BatchLimits`](nwdb_core::BatchLimits) for a row read alone: the
    /// lengths of the strings and binaries of the row, and for each of its
    /// seven origin keys 4 bytes and the length of the value it names. A row
    /// is measured the same whichever rows are asked for with it.
    pub fn value_bytes(&self, rows: &[u32]) -> Result<Vec<u64>> {
        let projection = self.logs.projection(Some(&VALUE_COLUMNS))?;
        self.logs.value_bytes(rows, projection.as_ref())
    }

    /// Reads `rows`, which must be strictly ascending and inside the part, in
    /// one pass: a page that holds none of them is not read, every other page
    /// is decoded once, and `body` and `attrs` are rebuilt for these rows
    /// only. `projection` names the columns to return, in the order wanted;
    /// `None` returns all of them. The batches hold the rows in order, and no
    /// batch holds much more than the byte bound of
    /// [`BatchLimits::DEFAULT`](nwdb_core::BatchLimits::DEFAULT) in values.
    /// Memory is that of the rows selected plus one page of each column read,
    /// whatever the rows skipped hold. Fails with [`Error::InvalidArgument`]
    /// if the rows do not ascend or are not inside the part.
    pub fn read_selected(
        &self,
        rows: &[u32],
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.logs.projection(projection)?;
        self.logs.read_selected(rows, projection.as_ref(), true)
    }

    /// The last `last` rows of `trace`, ascending: the newest, since rows are
    /// in time order. Rows with no trace id are never listed. It is
    /// [`trace_rows_below`](Self::trace_rows_below) with no upper bound.
    pub fn trace_rows(&self, trace: TraceId, last: usize) -> Result<Vec<u32>> {
        self.trace_rows_below(trace, None, last)
    }

    /// The newest `max` rows of `trace` whose row number is below `below`
    /// (all of them when it is `None`), ascending: a window of the trace's
    /// rows, to be walked newest first by asking again with the first row of
    /// the window as `below`. Rows with no trace id are never listed. The
    /// rows of a trace are one run of consecutive records of the index, so it
    /// reads only the blocks of `logs.idx` that hold the window, from the
    /// last, and stops as soon as it has `max` rows; with `below` it first
    /// finds the end of the window by a binary search over the blocks of the
    /// trace (one block read for each step). Memory is one block and the rows
    /// returned, so it is bounded by `max`, whatever the trace holds. Each row
    /// listed is then read from `logs.parquet` to check that it holds `trace`;
    /// a row that does not is [`Error::Corrupt`] naming `logs.idx`.
    ///
    /// Besides the checks of [`open`](Self::open), every block read is checked
    /// for its CRC, its decompression into exactly its declared length, that it
    /// holds whole records in strict order, that its first record is its table
    /// entry's trace, that it ends before the block read before it starts, and
    /// that every row is below the part's row count.
    pub fn trace_rows_below(
        &self,
        trace: TraceId,
        below: Option<u32>,
        max: usize,
    ) -> Result<Vec<u32>> {
        let mut rows = Vec::new();
        if max == 0 {
            return Ok(rows);
        }
        let (start, end) = self.blocks.range(Some(trace.0));
        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        // The blocks to walk are `start..top`: with `below`, those whose first
        // record is before `(trace, below)`; the others hold nothing under it.
        let mut top = end;
        if let Some(below) = below {
            let (mut lo, mut hi) = (start, end);
            while lo < hi {
                let mid = (lo + hi) / 2;
                self.block(mid, &mut comp, &mut raw)?;
                if key(&raw[..RECORD_BYTES]) < (&trace.0[..], below) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            top = lo;
        }
        let mut later: Option<[u8; RECORD_BYTES]> = None;
        'blocks: for i in (start..top).rev() {
            self.block(i, &mut comp, &mut raw)?;
            let tail = &raw[raw.len() - RECORD_BYTES..];
            if let Some(l) = &later
                && key(tail) >= key(l)
            {
                return Err(bad(format!(
                    "block {i} does not end before the block after it starts"
                )));
            }
            later = Some(raw[..RECORD_BYTES].try_into().expect("a record"));
            for r in raw.as_chunks::<RECORD_BYTES>().0.iter().rev() {
                match r[..16].cmp(&trace.0[..]) {
                    std::cmp::Ordering::Greater => {}
                    // Everything before is smaller: the trace has no more rows.
                    std::cmp::Ordering::Less => break 'blocks,
                    std::cmp::Ordering::Equal => {
                        let row = u32_at(r, 16);
                        if below.is_some_and(|b| row >= b) {
                            continue;
                        }
                        rows.push(row);
                        if rows.len() == max {
                            break 'blocks;
                        }
                    }
                }
            }
        }
        rows.reverse();

        let projection = self.logs.projection(Some(&[col::TRACE_ID]))?;
        let mut at = 0;
        for batch in self.logs.read_selected(&rows, projection.as_ref(), false)? {
            let ids = batch.column(0).as_fixed_size_binary();
            for i in 0..batch.num_rows() {
                if ids.is_null(i) || ids.value(i) != &trace.0[..] {
                    return Err(bad(format!(
                        "row {} is listed for trace {trace} but holds another trace id",
                        rows[at]
                    )));
                }
                at += 1;
            }
        }
        if at != rows.len() {
            return Err(bad("rows listed for a trace could not all be read"));
        }
        Ok(rows)
    }

    /// The ascending rows whose text matches `query`, and the bytes of piece
    /// text read to confirm phrases and long words; see
    /// [`PartReader::search_counted`](crate::PartReader::search_counted). A
    /// row's text is the union of the pieces its `body` and `attrs` refer to.
    pub fn search_counted(&self, query: &Query, limits: &SearchLimits) -> Result<(Vec<u32>, u64)> {
        self.text
            .search_counted(&self.store, self.meta.rows, query, limits)
    }
}
