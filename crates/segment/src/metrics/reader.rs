//! Reading one metric part.

use super::{
    FOOTER_BYTES, Footer, MAGIC, MAX_RECORD_BYTES, METRIC_INDEX_FILE, MIN_RECORD_BYTES,
    POINTS_FILE, SERIES_FILE, StreamEntry, check_metric_format_version, name_key,
};
use crate::blocks::{Blocks, ENTRY_BYTES, u32_at};
use crate::held::Held;
use crate::reader::Table;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use nwdb_core::{
    DirFiles, Error, PartFiles, PartKind, PartMeta, Result, col, points_schema, series_schema,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

fn bad(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(METRIC_INDEX_FILE, msg)
}

fn bad_series(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(SERIES_FILE, msg)
}

fn bad_points(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(POINTS_FILE, msg)
}

/// The columns of a series row that a read of a stream checks.
const CHECK_COLUMNS: [&str; 8] = [
    col::NAME,
    col::KIND,
    col::TEMPORALITY,
    col::MONOTONIC,
    col::UNIT,
    col::SERIES_ID,
    col::FIRST_POINT,
    col::POINTS,
];

/// Series rows read at a time when `verify` goes over a stream.
const VERIFY_SERIES_ROWS: u64 = 8_192;
/// Points read at a time when `verify` goes over the times.
const VERIFY_POINT_ROWS: u64 = 64 * 1024;

/// What a reader has done since it was opened, for tests that pin the read
/// pattern. A range is one call of [`MetricPartReader::series_rows`],
/// [`stream_series`](MetricPartReader::stream_series) or
/// [`point_rows`](MetricPartReader::point_rows); `verify` is not counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadCounters {
    /// Files opened: the three of the part, once, at open.
    pub files_opened: u64,
    /// Blocks of `metrics.idx` read and decompressed.
    pub blocks_read: u64,
    /// Ranges of `series.parquet` read.
    pub series_ranges: u64,
    /// Ranges of `points.parquet` read.
    pub point_ranges: u64,
    /// Series rows returned.
    pub series_rows_read: u64,
    /// Points returned.
    pub point_rows_read: u64,
}

/// Reads one metric part. Holds the open files, the Parquet footers and
/// offset indexes of both tables, and the block table of `metrics.idx` (36
/// bytes per 16 KiB of directory); nothing per series or point.
///
/// Reads are positioned reads, so one reader serves many threads and keeps
/// working after the part directory has been removed.
pub struct MetricPartReader {
    dir: PathBuf,
    meta: PartMeta,
    footer: Footer,
    blocks: Blocks,
    series: Table,
    points: Table,
    series_ranges: AtomicU64,
    point_ranges: AtomicU64,
    series_rows: AtomicU64,
    point_rows: AtomicU64,
}

/// A string of a dictionary column at `row`, which must not be null.
fn dict_str(column: &ArrayRef, row: usize) -> Result<&str> {
    let d = column.as_dictionary::<Int32Type>();
    let values = d.values().as_string::<i32>();
    match d.key(row) {
        Some(k) if k < values.len() => Ok(values.value(k)),
        _ => Err(bad_series(
            "a dictionary key is null or outside its dictionary",
        )),
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
    batch.column(
        batch
            .schema()
            .index_of(name)
            .expect("the read included the column"),
    )
}

/// Checks the series rows of one stream, as they come, against its directory
/// record.
struct StreamCheck<'a> {
    stream: &'a StreamEntry,
    last_id: Option<[u8; 16]>,
    rows: u64,
    points: u64,
}

impl<'a> StreamCheck<'a> {
    fn new(stream: &'a StreamEntry) -> Self {
        Self {
            stream,
            last_id: None,
            rows: 0,
            points: 0,
        }
    }

    /// Checks the rows of `batch`, which has the [`CHECK_COLUMNS`], and tells
    /// `each` the number of points of every series row.
    fn batch(
        &mut self,
        batch: &RecordBatch,
        each: &mut dyn FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let s = self.stream;
        let name = column(batch, col::NAME);
        let kind = column(batch, col::KIND).as_primitive::<arrow_array::types::UInt8Type>();
        let temporality =
            column(batch, col::TEMPORALITY).as_primitive::<arrow_array::types::UInt8Type>();
        let monotonic = column(batch, col::MONOTONIC).as_boolean();
        let unit = column(batch, col::UNIT);
        let ids = column(batch, col::SERIES_ID).as_fixed_size_binary();
        let first =
            column(batch, col::FIRST_POINT).as_primitive::<arrow_array::types::UInt64Type>();
        let points = column(batch, col::POINTS).as_primitive::<arrow_array::types::UInt64Type>();
        for row in 0..batch.num_rows() {
            let at = s.first_series + self.rows;
            let same = dict_str(name, row)? == s.name
                && kind.value(row) == s.kind
                && temporality.value(row) == s.temporality
                && monotonic.value(row) == s.monotonic
                && dict_str(unit, row)? == s.unit;
            if !same {
                return Err(bad_series(format!(
                    "series row {at} does not have the identity of its stream {:?} in {METRIC_INDEX_FILE}",
                    s.name
                )));
            }
            let id: [u8; 16] = ids.value(row).try_into().expect("16 bytes");
            if self.last_id.is_some_and(|l| l >= id) {
                return Err(bad_series(format!(
                    "series row {at} has a series_id that does not increase"
                )));
            }
            self.last_id = Some(id);
            if first.value(row) != s.first_point + self.points || points.value(row) == 0 {
                return Err(bad_series(format!(
                    "series row {at} has first_point {} and {} points, not the {} and at least \
                     one that the rows before it lead to",
                    first.value(row),
                    points.value(row),
                    s.first_point + self.points
                )));
            }
            self.points = self.points.saturating_add(points.value(row));
            self.rows += 1;
            each(points.value(row))?;
        }
        Ok(())
    }

    fn finish(&self) -> Result<()> {
        if self.rows != self.stream.series || self.points != self.stream.points {
            return Err(bad_series(format!(
                "the series rows of stream {:?} hold {} series and {} points, {METRIC_INDEX_FILE} \
                 says {} and {}",
                self.stream.name, self.rows, self.points, self.stream.series, self.stream.points
            )));
        }
        Ok(())
    }
}

/// The times of `points.parquet` in order, one chunk at a time, checked to
/// increase strictly within each series.
struct Times<'a> {
    reader: &'a MetricPartReader,
    next_row: u64,
    buf: Vec<i64>,
    pos: usize,
}

impl Times<'_> {
    fn next(&mut self) -> Result<i64> {
        if self.pos == self.buf.len() {
            let r = self.reader;
            let count = (r.footer.points - self.next_row).min(VERIFY_POINT_ROWS);
            let projection = r.points.projection(Some(&[col::TIME_NS]))?;
            self.buf.clear();
            for b in r
                .points
                .read_rows(self.next_row, count, projection.as_ref(), false)?
            {
                self.buf.extend_from_slice(
                    b.column(0)
                        .as_primitive::<arrow_array::types::Int64Type>()
                        .values(),
                );
            }
            if self.buf.is_empty() {
                return Err(bad_points("fewer points than the series rows say"));
            }
            self.next_row += self.buf.len() as u64;
            self.pos = 0;
        }
        self.pos += 1;
        Ok(self.buf[self.pos - 1])
    }

    /// Takes the `n` times of one series, checks them, and returns the first
    /// and the last.
    fn series(&mut self, n: u64) -> Result<(i64, i64)> {
        let f = &self.reader.footer;
        let first = self.next()?;
        let mut last = first;
        for k in 0..n {
            let t = if k == 0 { first } else { self.next()? };
            let in_window = t
                .checked_sub(f.window_start_ns)
                .is_some_and(|d| (0..f.window_ns).contains(&d));
            if !in_window || (k > 0 && t <= last) {
                return Err(bad_points(format!(
                    "the point at row {} has time_ns {t}, outside the window or not greater than \
                     the one before it in its series",
                    self.next_row - (self.buf.len() - self.pos) as u64 - 1
                )));
            }
            last = t;
        }
        Ok((first, last))
    }
}

impl MetricPartReader {
    /// Opens the part in `part_dir`, whose metadata is `meta`, and checks, in
    /// this order, each as [`Error::Corrupt`] naming the file (a missing file
    /// as well). First `meta` itself: that its kind is metrics and its format
    /// version the one this build reads. Then:
    ///
    /// 1. `metrics.idx` ends in a footer with the magic;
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
    /// 11. the footer's point count, series count and time range are `meta`'s,
    ///     the counts are consistent (streams, then series, then points, each
    ///     no fewer than the one before), the time range is inside the window,
    ///     and the blocks' lengths allow exactly that many records;
    /// 12. each Parquet file has the length the footer records and `meta.files`
    ///     lists, the checksum the footer records for its tail (the page
    ///     indexes and the Parquet footer, which are read once and checked
    ///     before the library sees them), its schema, and as many rows as the
    ///     footer has series or points.
    ///
    /// No block of `metrics.idx` and no data page is read. See
    /// [`verify`](Self::verify) for the rest.
    pub fn open(part_dir: impl AsRef<Path>, meta: &PartMeta) -> Result<Self> {
        Self::open_from(&DirFiles::new(part_dir.as_ref()), meta)
    }

    /// Like [`open`](Self::open), over the files of the part as `files` gives
    /// them.
    pub fn open_from(files: &dyn PartFiles, meta: &PartMeta) -> Result<Self> {
        if meta.kind != PartKind::Metrics {
            return Err(Error::corrupt(format!(
                "the part's metadata is of a {:?} part, not a metric part",
                meta.kind
            )));
        }
        check_metric_format_version(meta.format_version)?;
        let file = files
            .open(METRIC_INDEX_FILE)
            .map_err(|e| Error::part_file_open(METRIC_INDEX_FILE, e))?;
        let len = file.size()?;
        if len < FOOTER_BYTES as u64 {
            return Err(bad(format!(
                "file has {len} bytes, fewer than the {FOOTER_BYTES} of the footer"
            )));
        }
        let mut f = [0u8; FOOTER_BYTES];
        file.read_once(&mut f, len - FOOTER_BYTES as u64)
            .map_err(|e| Error::read_failed(METRIC_INDEX_FILE, e))?;
        if &f[0..4] != MAGIC {
            return Err(bad("bad magic: not a metric part"));
        }
        if let Err(Error::Corrupt(msg)) = check_metric_format_version(u32_at(&f, 4)) {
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
        if meta.files.get(METRIC_INDEX_FILE) != Some(&len) {
            return Err(bad(format!(
                "file has {len} bytes but the part's metadata says {:?}",
                meta.files.get(METRIC_INDEX_FILE)
            )));
        }
        let blocks = Blocks::open(
            file,
            METRIC_INDEX_FILE,
            len,
            FOOTER_BYTES,
            footer.blocks,
            footer.table_crc,
        )?;
        if footer.points != meta.rows
            || footer.series != meta.traces
            || footer.min_time_ns != meta.min_start_ns
            || footer.max_time_ns != meta.max_end_ns
        {
            return Err(bad(
                "the footer's point count, series count or time range differs from the part's \
                 metadata",
            ));
        }
        let in_window = |t: i64| {
            t.checked_sub(footer.window_start_ns)
                .is_some_and(|d| (0..footer.window_ns).contains(&d))
        };
        if footer.streams == 0
            || footer.streams > footer.series
            || footer.series > footer.points
            || footer.blocks == 0
            || footer.min_time_ns > footer.max_time_ns
            || !in_window(footer.min_time_ns)
            || !in_window(footer.max_time_ns)
        {
            return Err(bad(format!(
                "the footer has {} streams, {} series and {} points, times {} to {} in the \
                 window {} + {}",
                footer.streams,
                footer.series,
                footer.points,
                footer.min_time_ns,
                footer.max_time_ns,
                footer.window_start_ns,
                footer.window_ns
            )));
        }
        let record_bytes: u64 = blocks
            .table
            .as_chunks::<ENTRY_BYTES>()
            .0
            .iter()
            .map(|e| u64::from(u32_at(e, 28)))
            .sum();
        if record_bytes < footer.streams.saturating_mul(MIN_RECORD_BYTES as u64)
            || record_bytes > footer.streams.saturating_mul(MAX_RECORD_BYTES as u64)
        {
            return Err(bad(format!(
                "the blocks hold {record_bytes} bytes of records, which cannot be the {} streams \
                 the footer has",
                footer.streams
            )));
        }
        let held = Held::new(files);
        for (name, recorded) in [
            (SERIES_FILE, footer.series_file.len),
            (POINTS_FILE, footer.points_file.len),
        ] {
            let on_disk = held.open_and_size(name)?;
            if on_disk != recorded {
                return Err(Error::corrupt_in(
                    name,
                    format!("file has {on_disk} bytes but {METRIC_INDEX_FILE} recorded {recorded}"),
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
        let series = Table::open(
            files,
            SERIES_FILE,
            METRIC_INDEX_FILE,
            &series_schema(),
            footer.series_file.len,
            Some(footer.series_tail),
        )?;
        let points = Table::open(
            files,
            POINTS_FILE,
            METRIC_INDEX_FILE,
            &points_schema(),
            footer.points_file.len,
            Some(footer.points_tail),
        )?;
        for (name, have, want) in [
            (SERIES_FILE, series.rows(), footer.series),
            (POINTS_FILE, points.rows(), footer.points),
        ] {
            if have != want {
                return Err(Error::corrupt_in(
                    name,
                    format!("{have} rows but {METRIC_INDEX_FILE} recorded {want}"),
                ));
            }
        }
        Ok(Self {
            dir: files.location(),
            meta: meta.clone(),
            footer,
            blocks,
            series,
            points,
            series_ranges: AtomicU64::new(0),
            point_ranges: AtomicU64::new(0),
            series_rows: AtomicU64::new(0),
            point_rows: AtomicU64::new(0),
        })
    }

    /// The directory the part was opened from, to name it in an error.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// About how many bytes series row `row` takes, uncompressed: the average
    /// of its row group, at least 1. The merge sizes its ranges with it.
    pub(crate) fn estimated_series_row_bytes(&self, row: u64) -> u64 {
        self.series.estimated_row_bytes(row)
    }

    /// The same for point row `row`.
    pub(crate) fn estimated_point_row_bytes(&self, row: u64) -> u64 {
        self.points.estimated_row_bytes(row)
    }

    /// The metadata the part was opened with.
    pub fn meta(&self) -> &PartMeta {
        &self.meta
    }

    /// What this reader has read since it was opened.
    pub fn reads(&self) -> ReadCounters {
        ReadCounters {
            files_opened: 3,
            blocks_read: self.blocks.blocks_read(),
            series_ranges: self.series_ranges.load(Ordering::Relaxed),
            point_ranges: self.point_ranges.load(Ordering::Relaxed),
            series_rows_read: self.series_rows.load(Ordering::Relaxed),
            point_rows_read: self.point_rows.load(Ordering::Relaxed),
        }
    }

    /// Loads directory block `i` and checks it: its checksum and length (by
    /// the block layer), that it holds whole records and no others, that its
    /// records increase strictly, that its keys lie between the first keys of
    /// the table entry of the block and of the next, and that every record's
    /// ranges and times are inside the part's.
    fn block(&self, i: usize, comp: &mut Vec<u8>, raw: &mut Vec<u8>) -> Result<Vec<StreamEntry>> {
        self.blocks.load(i, comp, raw)?;
        let (first_key, next_key) = (
            self.blocks.first_key(i),
            (i + 1 < self.blocks.len()).then(|| self.blocks.first_key(i + 1)),
        );
        let f = &self.footer;
        let mut out: Vec<StreamEntry> = Vec::new();
        let mut at = 0;
        while at < raw.len() {
            let (e, n) =
                StreamEntry::decode(&raw[at..]).map_err(|m| bad(format!("block {i}: {m}")))?;
            at += n;
            let ranges = |first: u64, count: u64, total: u64| {
                first.checked_add(count).is_some_and(|end| end <= total)
            };
            let ok = e.key() >= first_key
                && next_key.is_none_or(|k| e.key() <= k)
                && (out.is_empty() || out[out.len() - 1].identity() < e.identity())
                && e.series >= 1
                && e.points >= e.series
                && ranges(e.first_series, e.series, f.series)
                && ranges(e.first_point, e.points, f.points)
                && e.min_time_ns <= e.max_time_ns
                && e.min_time_ns >= f.min_time_ns
                && e.max_time_ns <= f.max_time_ns;
            if !ok {
                return Err(bad(format!(
                    "block {i} has a record of {:?} that is out of order or out of range",
                    e.name
                )));
            }
            out.push(e);
        }
        if out.first().is_none_or(|e| e.key() != first_key) {
            return Err(bad(format!(
                "block {i} does not start with the key its table entry names"
            )));
        }
        Ok(out)
    }

    /// Calls `each` with the streams of the part in order, starting with the
    /// first whose name sorts after `after` (all of them for `None`), until it
    /// returns `Ok(false)` or the streams end. Reads only the blocks it
    /// walks: from the one that can hold the first stream wanted.
    pub fn streams(
        &self,
        after: Option<&str>,
        each: &mut dyn FnMut(StreamEntry) -> Result<bool>,
    ) -> Result<()> {
        let start = after.map_or(0, |a| self.blocks.range(Some(name_key(a.as_bytes()))).0);
        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        let mut previous: Option<StreamEntry> = None;
        for i in start..self.blocks.len() {
            for e in self.block(i, &mut comp, &mut raw)? {
                if previous
                    .as_ref()
                    .is_some_and(|p| p.identity() >= e.identity())
                {
                    return Err(bad(format!(
                        "block {i} does not follow the records of the block before it"
                    )));
                }
                let skip = after.is_some_and(|a| e.name.as_bytes() <= a.as_bytes());
                previous = Some(e.clone());
                if !skip && !each(e)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Every stream whose name is `name`, in order: one for each kind,
    /// temporality, monotonic flag and unit the part has under that name.
    /// Reads the blocks that can hold the name, found by its first 16 bytes,
    /// and no series row.
    pub fn find(&self, name: &str) -> Result<Vec<StreamEntry>> {
        let (lo, hi) = self.blocks.range(Some(name_key(name.as_bytes())));
        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        let mut out = Vec::new();
        for i in lo..hi {
            out.extend(
                self.block(i, &mut comp, &mut raw)?
                    .into_iter()
                    .filter(|e| e.name == name),
            );
        }
        Ok(out)
    }

    /// Reads `count` series rows from row `first` of `series.parquet`, as one
    /// range. `projection` names the columns to return, in the order wanted;
    /// `None` returns all of them. Fails with [`Error::InvalidArgument`] if the
    /// rows are not inside the part. The rows are not checked against the
    /// directory; see [`stream_series`](Self::stream_series).
    pub fn series_rows(
        &self,
        first: u64,
        count: u64,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.series.projection(projection)?;
        let out = self
            .series
            .read_rows(first, count, projection.as_ref(), false)?;
        self.series_ranges.fetch_add(1, Ordering::Relaxed);
        self.series_rows.fetch_add(count, Ordering::Relaxed);
        Ok(out)
    }

    /// Reads the series rows of `stream`, as one range, and checks them
    /// against its record: every row has the stream's identity, `series_id`
    /// strictly increases, `first_point` follows from the points of the rows
    /// before, and the series and points add up to the record's. Any
    /// mismatch is [`Error::Corrupt`] naming `series.parquet`. `projection` is
    /// as for [`series_rows`](Self::series_rows); the columns the checks need
    /// are read as well, and not returned unless asked for.
    pub fn stream_series(
        &self,
        stream: &StreamEntry,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let schema = series_schema();
        let wanted: Vec<&str> = match projection {
            Some(p) => p.to_vec(),
            None => schema.fields().iter().map(|f| f.name().as_str()).collect(),
        };
        let mut read = wanted.clone();
        read.extend(CHECK_COLUMNS.iter().filter(|c| !wanted.contains(c)));
        let batches = self.series_rows(stream.first_series, stream.series, Some(&read))?;
        let mut check = StreamCheck::new(stream);
        for b in &batches {
            check.batch(b, &mut |_| Ok(()))?;
        }
        check.finish()?;
        if read.len() == wanted.len() {
            return Ok(batches);
        }
        let keep: Vec<usize> = (0..wanted.len()).collect();
        batches
            .iter()
            .map(|b| b.project(&keep).map_err(Error::from))
            .collect()
    }

    /// Reads `count` points from row `first` of `points.parquet`, as one
    /// range. `projection` names the columns to return, in the order wanted;
    /// `None` returns all of them. Fails with [`Error::InvalidArgument`] if the
    /// rows are not inside the part, and with [`Error::Corrupt`] if a `time_ns`
    /// read is outside the part's time range.
    pub fn point_rows(
        &self,
        first: u64,
        count: u64,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.points.projection(projection)?;
        let out = self
            .points
            .read_rows(first, count, projection.as_ref(), false)?;
        for b in &out {
            if let Ok(i) = b.schema().index_of(col::TIME_NS) {
                let times = b.column(i).as_primitive::<arrow_array::types::Int64Type>();
                if times
                    .values()
                    .iter()
                    .any(|&t| t < self.footer.min_time_ns || t > self.footer.max_time_ns)
                {
                    return Err(bad_points(
                        "a time_ns is outside the time range of the part",
                    ));
                }
            }
        }
        self.point_ranges.fetch_add(1, Ordering::Relaxed);
        self.point_rows.fetch_add(count, Ordering::Relaxed);
        Ok(out)
    }

    /// Checks everything the part is bound by, reading all of it: the length
    /// and CRC-32C of both tables against the footer, every block of
    /// `metrics.idx` (the order of its records across the file, the ranges of
    /// series and points chained from 0 to the footer's totals, and its counts
    /// against the footer), and then, stream by stream, every series row
    /// against its record (identity, `series_id` order, `first_point`,
    /// `points`) and every point time against its series (strictly
    /// increasing, inside the window, with the minimum and maximum of the
    /// record). Fails with [`Error::Corrupt`] naming the file. It reads the
    /// handles this reader holds open. A chunk of series rows and a chunk of
    /// times are held at a time.
    pub fn verify(&self) -> Result<()> {
        self.series.verify(self.footer.series_file)?;
        self.points.verify(self.footer.points_file)?;
        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        let mut times = Times {
            reader: self,
            next_row: 0,
            buf: Vec::new(),
            pos: 0,
        };
        let projection = self.series.projection(Some(&CHECK_COLUMNS))?;
        let (mut streams, mut series, mut points) = (0u64, 0u64, 0u64);
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        let mut previous: Option<StreamEntry> = None;
        for i in 0..self.blocks.len() {
            for e in self.block(i, &mut comp, &mut raw)? {
                if previous
                    .as_ref()
                    .is_some_and(|p| p.identity() >= e.identity())
                {
                    return Err(bad(format!(
                        "block {i} does not follow the records of the block before it"
                    )));
                }
                if e.first_series != series || e.first_point != points {
                    return Err(bad(format!(
                        "the ranges of stream {:?} do not continue those of the stream before it",
                        e.name
                    )));
                }
                streams += 1;
                series += e.series;
                points += e.points;
                min = min.min(e.min_time_ns);
                max = max.max(e.max_time_ns);

                let mut check = StreamCheck::new(&e);
                let (mut lo, mut hi) = (i64::MAX, i64::MIN);
                let mut next = e.first_series;
                while next < e.first_series + e.series {
                    let n = (e.first_series + e.series - next).min(VERIFY_SERIES_ROWS);
                    for b in self.series.read_rows(next, n, projection.as_ref(), false)? {
                        next += b.num_rows() as u64;
                        check.batch(&b, &mut |n| {
                            let (first, last) = times.series(n)?;
                            lo = lo.min(first);
                            hi = hi.max(last);
                            Ok(())
                        })?;
                    }
                }
                check.finish()?;
                if lo != e.min_time_ns || hi != e.max_time_ns {
                    return Err(bad_points(format!(
                        "the times of stream {:?} run from {lo} to {hi}, {METRIC_INDEX_FILE} says \
                         {} to {}",
                        e.name, e.min_time_ns, e.max_time_ns
                    )));
                }
                previous = Some(e);
            }
        }
        let f = &self.footer;
        if (streams, series, points, min, max)
            != (f.streams, f.series, f.points, f.min_time_ns, f.max_time_ns)
        {
            return Err(bad(format!(
                "the blocks hold {streams} streams, {series} series and {points} points with \
                 times {min} to {max}, the footer says {}, {}, {} and {} to {}",
                f.streams, f.series, f.points, f.min_time_ns, f.max_time_ns
            )));
        }
        Ok(())
    }
}
