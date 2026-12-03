//! Writing one metric part.

use super::{
    Footer, MAX_METRIC_NAME_BYTES, MAX_METRIC_UNIT_BYTES, METRIC_FORMAT_VERSION, METRIC_INDEX_FILE,
    POINTS_FILE, SERIES_FILE, StreamEntry,
};
use crate::blocks::BlockWriter;
use crate::index::FileChecksum;
use crate::rows::{
    Digest, FileWriter, METRIC_ROW_GROUP_ROWS, MetricTable, PartDir, close_table,
    metric_parquet_props, new_parquet_writer,
};
use crate::writer::{WriterOptions, row_value_bytes};
use arrow_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeBinaryDictionaryBuilder,
    StringDictionaryBuilder, UInt8Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use nwdb_core::{
    Error, Origin, PartKind, PartMeta, PayloadTotals, Result, col, points_schema, series_schema,
};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Series rows are written to Parquet in batches of this many rows.
const SERIES_BATCH_ROWS: usize = 8_192;
/// A batch of series rows is also written once it holds this many bytes.
const SERIES_BATCH_BYTES: usize = 4 << 20;
/// Bytes a point counts for in a row group before its list values and exemplars.
const POINT_BASE_BYTES: u64 = 64;
/// Bytes a list element counts for.
const LIST_ELEMENT_BYTES: u64 = 8;
/// Bytes a series row counts for besides its strings and binaries.
const SERIES_BASE_BYTES: u64 = 32;

/// One series, as the writer takes it: the identity of its stream, its id,
/// and the values of its first point that the table keeps.
#[derive(Debug, Clone, Copy)]
pub struct SeriesRow<'a> {
    /// `name` column: the metric's name.
    pub name: &'a str,
    /// `kind` column: the field number of the data oneof (5 gauge, 7 sum, 9 histogram, 10 exponential histogram, 11 summary).
    pub kind: u8,
    /// `temporality` column.
    pub temporality: u8,
    /// `monotonic` column.
    pub monotonic: bool,
    /// `unit` column.
    pub unit: &'a str,
    /// `series_id` column: the 128-bit identity of the series.
    pub series_id: [u8; 16],
    /// `description` column, from the first point of the series.
    pub description: Option<&'a str>,
    /// `metadata` column, from the first point of the series.
    pub metadata: Option<&'a [u8]>,
    /// The seven origin columns.
    pub origin: Origin<'a>,
    /// `attrs` column: the series' attributes as received.
    pub attrs: &'a [u8],
}

/// One Parquet table of the part, with its row groups cut by rows and by bytes.
struct TableOut {
    writer: Option<FileWriter>,
    file: Arc<File>,
    digest: Arc<Digest>,
    max_bytes: u64,
    group_rows: usize,
    group_bytes: u64,
}

impl TableOut {
    fn create(
        path: &Path,
        schema: SchemaRef,
        table: MetricTable,
        max_bytes: usize,
    ) -> Result<Self> {
        let props = metric_parquet_props(table, &schema);
        let (writer, file, digest) = new_parquet_writer(path, schema, props)?;
        Ok(Self {
            writer: Some(writer),
            file,
            digest,
            max_bytes: max_bytes as u64,
            group_rows: 0,
            group_bytes: 0,
        })
    }

    fn full(&self) -> bool {
        self.group_rows >= METRIC_ROW_GROUP_ROWS || self.group_bytes >= self.max_bytes
    }

    /// Writes the rows of `batch`, `row_bytes` being the bytes each counts
    /// for, in pieces that close each row group at the row or byte bound. A
    /// row larger than the byte bound forms a group by itself.
    fn write(&mut self, batch: &RecordBatch, row_bytes: &[u64]) -> Result<()> {
        let mut start = 0;
        while start < row_bytes.len() {
            let mut end = start;
            loop {
                self.group_bytes += row_bytes[end];
                self.group_rows += 1;
                end += 1;
                if end == row_bytes.len() || self.full() {
                    break;
                }
            }
            let full = self.full();
            let writer = self.writer.as_mut().expect("writer is open");
            writer
                .write(&batch.slice(start, end - start))
                .map_err(Error::other)?;
            if full {
                writer.flush().map_err(Error::other)?;
                self.group_rows = 0;
                self.group_bytes = 0;
            }
            start = end;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(FileChecksum, u64)> {
        let writer = self.writer.take().expect("writer is open");
        close_table(writer, &self.file, &self.digest)
    }
}

/// The series rows of the batch being filled. The counts of the series that
/// is still open are not in it yet.
struct SeriesBatch {
    name: StringDictionaryBuilder<Int32Type>,
    kind: UInt8Builder,
    temporality: UInt8Builder,
    monotonic: BooleanBuilder,
    unit: StringDictionaryBuilder<Int32Type>,
    series_id: FixedSizeBinaryBuilder,
    description: StringDictionaryBuilder<Int32Type>,
    metadata: LargeBinaryBuilder,
    service_name: StringDictionaryBuilder<Int32Type>,
    scope_name: StringDictionaryBuilder<Int32Type>,
    scope_version: StringDictionaryBuilder<Int32Type>,
    resource_schema_url: StringDictionaryBuilder<Int32Type>,
    scope_schema_url: StringDictionaryBuilder<Int32Type>,
    resource: LargeBinaryDictionaryBuilder<Int32Type>,
    scope: LargeBinaryDictionaryBuilder<Int32Type>,
    attrs: LargeBinaryBuilder,
    first_point: Vec<u64>,
    points: Vec<u64>,
    bytes: usize,
}

fn put_str(b: &mut StringDictionaryBuilder<Int32Type>, v: Option<&str>) {
    match v {
        Some(v) => {
            b.append(v).expect("a batch has under 2^31 distinct values");
        }
        None => b.append_null(),
    }
}

fn put_bin(b: &mut LargeBinaryDictionaryBuilder<Int32Type>, v: Option<&[u8]>) {
    match v {
        Some(v) => {
            b.append(v).expect("a batch has under 2^31 distinct values");
        }
        None => b.append_null(),
    }
}

impl SeriesBatch {
    fn new() -> Self {
        Self {
            name: StringDictionaryBuilder::new(),
            kind: UInt8Builder::new(),
            temporality: UInt8Builder::new(),
            monotonic: BooleanBuilder::new(),
            unit: StringDictionaryBuilder::new(),
            series_id: FixedSizeBinaryBuilder::new(16),
            description: StringDictionaryBuilder::new(),
            metadata: LargeBinaryBuilder::new(),
            service_name: StringDictionaryBuilder::new(),
            scope_name: StringDictionaryBuilder::new(),
            scope_version: StringDictionaryBuilder::new(),
            resource_schema_url: StringDictionaryBuilder::new(),
            scope_schema_url: StringDictionaryBuilder::new(),
            resource: LargeBinaryDictionaryBuilder::new(),
            scope: LargeBinaryDictionaryBuilder::new(),
            attrs: LargeBinaryBuilder::new(),
            first_point: Vec::new(),
            points: Vec::new(),
            bytes: 0,
        }
    }

    /// Rows whose counts are known.
    fn closed_rows(&self) -> usize {
        self.points.len()
    }

    fn push(&mut self, r: &SeriesRow<'_>) {
        put_str(&mut self.name, Some(r.name));
        self.kind.append_value(r.kind);
        self.temporality.append_value(r.temporality);
        self.monotonic.append_value(r.monotonic);
        put_str(&mut self.unit, Some(r.unit));
        self.series_id
            .append_value(r.series_id)
            .expect("an id is 16 bytes");
        put_str(&mut self.description, r.description);
        self.metadata.append_option(r.metadata);
        let o = &r.origin;
        put_str(&mut self.service_name, o.service_name);
        put_str(&mut self.scope_name, o.scope_name);
        put_str(&mut self.scope_version, o.scope_version);
        put_str(&mut self.resource_schema_url, o.resource_schema_url);
        put_str(&mut self.scope_schema_url, o.scope_schema_url);
        put_bin(&mut self.resource, o.resource);
        put_bin(&mut self.scope, o.scope);
        self.attrs.append_value(r.attrs);
        self.bytes += r.name.len()
            + r.unit.len()
            + r.description.map_or(0, str::len)
            + r.metadata.map_or(0, <[u8]>::len)
            + r.attrs.len()
            + o.resource.map_or(0, <[u8]>::len)
            + o.scope.map_or(0, <[u8]>::len)
            + 128;
    }

    fn finish(&mut self) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.name.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(self.temporality.finish()),
            Arc::new(self.monotonic.finish()),
            Arc::new(self.unit.finish()),
            Arc::new(self.series_id.finish()),
            Arc::new(self.description.finish()),
            Arc::new(self.metadata.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.resource_schema_url.finish()),
            Arc::new(self.scope_schema_url.finish()),
            Arc::new(self.resource.finish()),
            Arc::new(self.scope.finish()),
            Arc::new(self.attrs.finish()),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.first_point))),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.points))),
        ];
        self.bytes = 0;
        RecordBatch::try_new(series_schema(), columns)
            .expect("the builders produce the series schema")
    }
}

/// The series whose points are being appended.
struct OpenSeries {
    first_point: u64,
    points: u64,
    last_time: Option<i64>,
}

/// The bytes each point counts for in a row group: 64, 8 for each list
/// element and the length of its exemplars.
fn point_row_bytes(batch: &RecordBatch) -> Vec<u64> {
    let mut out = vec![POINT_BASE_BYTES; batch.num_rows()];
    for column in batch.columns() {
        match column.data_type() {
            DataType::List(_) => {
                for (sum, w) in out
                    .iter_mut()
                    .zip(column.as_list::<i32>().value_offsets().windows(2))
                {
                    *sum += (w[1] - w[0]) as u64 * LIST_ELEMENT_BYTES;
                }
            }
            DataType::LargeBinary => {
                for (sum, w) in out
                    .iter_mut()
                    .zip(column.as_binary::<i64>().value_offsets().windows(2))
                {
                    *sum += (w[1] - w[0]) as u64;
                }
            }
            _ => {}
        }
    }
    out
}

/// The CRC-32C of the bytes of `path` from `offset` to its end.
fn crc_from(path: &Path, offset: u64, len: u64) -> Result<u32> {
    let file = File::open(path)?;
    let mut bytes = vec![0u8; (len - offset) as usize];
    file.read_exact_at(&mut bytes, offset)?;
    Ok(crc32c::crc32c(&bytes))
}

/// Writes one immutable metric part: `series.parquet`, `points.parquet` and
/// `metrics.idx` in a directory that appears under its final name only when
/// [`finish`](Self::finish) has made all of them durable.
///
/// Series come in strictly increasing order of `(name, kind, temporality,
/// monotonic, unit, series_id)`, by the bytes of each; each is started by
/// [`series`](Self::series) and followed by its points, in strictly
/// increasing order of `time_ns`, every time inside the window. A series has
/// at least one point.
///
/// Memory is one batch of series rows (at most 8,192 rows or 4 MiB), one batch
/// of points as the caller made it, the row group being filled in each table
/// (at most [`WriterOptions::row_group_bytes`] of value bytes, counting a point
/// as 64 bytes, 8 for each list element and its exemplar bytes, and at most
/// 1,048,576 rows) and the directory block being filled; it does not grow with
/// the number of series, points or streams. Dropping a writer that was not
/// finished removes the temporary directory.
pub struct MetricPartWriter {
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    dir: PartDir,
    series_out: TableOut,
    points_out: TableOut,
    batch: SeriesBatch,
    directory: BlockWriter,
    /// The stream being filled; written to the directory when the next
    /// starts.
    stream: Option<StreamEntry>,
    open: Option<OpenSeries>,
    last_id: Option<[u8; 16]>,
    streams: u64,
    series: u64,
    points: u64,
    min_time_ns: i64,
    max_time_ns: i64,
    broken: bool,
}

impl MetricPartWriter {
    /// Starts a part in `<parts_dir>/<part_dir_name(part_id)>.tmp`, for the
    /// window `window_start_ns` and `window_ns`, which are recorded in the
    /// [`PartMeta`] and bound every point's `time_ns`. Creates `parts_dir` if
    /// it does not exist. Metric tables always use 1,048,576 rows as the row
    /// group bound; `options.row_group_bytes` is the byte bound.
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
        options: WriterOptions,
    ) -> Result<Self> {
        options.validate()?;
        if window_ns <= 0 {
            return Err(Error::invalid_argument(format!(
                "window_ns must be positive, got {window_ns}"
            )));
        }
        let dir = PartDir::create(parts_dir.as_ref(), part_id)?;
        let tmp = dir.tmp_dir();
        let series_out = TableOut::create(
            &tmp.join(SERIES_FILE),
            series_schema(),
            MetricTable::Series,
            options.row_group_bytes,
        )?;
        let points_out = TableOut::create(
            &tmp.join(POINTS_FILE),
            points_schema(),
            MetricTable::Points,
            options.row_group_bytes,
        )?;
        let directory = BlockWriter::new(File::create_new(tmp.join(METRIC_INDEX_FILE))?);
        Ok(Self {
            part_id,
            window_start_ns,
            window_ns,
            dir,
            series_out,
            points_out,
            batch: SeriesBatch::new(),
            directory,
            stream: None,
            open: None,
            last_id: None,
            streams: 0,
            series: 0,
            points: 0,
            min_time_ns: i64::MAX,
            max_time_ns: i64::MIN,
            broken: false,
        })
    }

    fn check_usable(&self) -> Result<()> {
        if self.broken {
            return Err(Error::invalid_argument(
                "writer is unusable after an earlier write failed",
            ));
        }
        Ok(())
    }

    /// Starts the next series: the points that follow belong to it. Fails with
    /// [`Error::InvalidArgument`], leaving the writer as it was, if the
    /// series does not come after the last one in the order above, if its
    /// name or unit is longer than 1,024 bytes, or if the series before it
    /// has no points.
    pub fn series(&mut self, row: &SeriesRow<'_>) -> Result<()> {
        self.check_usable()?;
        if row.name.len() > MAX_METRIC_NAME_BYTES || row.unit.len() > MAX_METRIC_UNIT_BYTES {
            return Err(Error::invalid_argument(format!(
                "a metric name or unit is at most {MAX_METRIC_NAME_BYTES} bytes: got {} and {}",
                row.name.len(),
                row.unit.len()
            )));
        }
        let identity = (
            row.name.as_bytes(),
            row.kind,
            row.temporality,
            row.monotonic,
            row.unit.as_bytes(),
        );
        let new_stream = match &self.stream {
            None => true,
            Some(s) => match identity.cmp(&s.identity()) {
                std::cmp::Ordering::Less => {
                    return Err(Error::invalid_argument(format!(
                        "series of stream {:?} comes after a stream that sorts after it",
                        row.name
                    )));
                }
                std::cmp::Ordering::Equal => {
                    if self.last_id.is_some_and(|l| l >= row.series_id) {
                        return Err(Error::invalid_argument(format!(
                            "series_id of a series of {:?} is not greater than the one before it",
                            row.name
                        )));
                    }
                    false
                }
                std::cmp::Ordering::Greater => true,
            },
        };
        if self.open.as_ref().is_some_and(|o| o.points == 0) {
            return Err(Error::invalid_argument(
                "the series before this one has no points",
            ));
        }
        self.close_series().inspect_err(|_| self.broken = true)?;
        if new_stream {
            self.close_stream().inspect_err(|_| self.broken = true)?;
            self.stream = Some(StreamEntry {
                name: row.name.to_string(),
                kind: row.kind,
                temporality: row.temporality,
                monotonic: row.monotonic,
                unit: row.unit.to_string(),
                first_series: self.series,
                series: 0,
                first_point: self.points,
                points: 0,
                min_time_ns: i64::MAX,
                max_time_ns: i64::MIN,
            });
        }
        self.batch.push(row);
        self.stream.as_mut().expect("a stream is open").series += 1;
        self.series += 1;
        self.last_id = Some(row.series_id);
        self.open = Some(OpenSeries {
            first_point: self.points,
            points: 0,
            last_time: None,
        });
        Ok(())
    }

    /// Appends the rows of `batch`, which has the points schema, to the
    /// current series.
    ///
    /// A batch with the wrong schema, a `time_ns` outside the window or not
    /// greater than the one before it in the series, or no series to belong
    /// to, is refused with [`Error::InvalidArgument`] before any of it is
    /// written, and the writer stays usable.
    pub fn points(&mut self, batch: &RecordBatch) -> Result<()> {
        self.check_usable()?;
        let schema = points_schema();
        let same = batch.num_columns() == schema.fields().len()
            && batch
                .schema()
                .fields()
                .iter()
                .zip(schema.fields())
                .all(|(h, w)| h.name() == w.name() && h.data_type() == w.data_type());
        if !same {
            return Err(Error::invalid_argument(
                "batch does not have the points schema",
            ));
        }
        let Some(open) = &self.open else {
            return Err(Error::invalid_argument("points before any series"));
        };
        if batch.num_rows() == 0 {
            return Ok(());
        }
        for name in [col::TIME_NS, col::START_NS, col::FLAGS] {
            let at = schema.index_of(name).expect("a points column");
            if batch.column(at).null_count() > 0 {
                return Err(Error::invalid_argument(format!("{name} holds a null")));
            }
        }
        let times = batch
            .column(schema.index_of(col::TIME_NS).expect("a points column"))
            .as_primitive::<arrow_array::types::Int64Type>();
        let mut last = open.last_time;
        for (row, &t) in times.values().iter().enumerate() {
            let in_window = t
                .checked_sub(self.window_start_ns)
                .is_some_and(|d| (0..self.window_ns).contains(&d));
            if !in_window {
                return Err(Error::invalid_argument(format!(
                    "point {row} has time_ns {t} outside the window {} + {}",
                    self.window_start_ns, self.window_ns
                )));
            }
            if last.is_some_and(|l| l >= t) {
                return Err(Error::invalid_argument(format!(
                    "point {row} has time_ns {t}, not greater than the previous point's {}",
                    last.expect("checked")
                )));
            }
            last = Some(t);
        }
        let n = batch.num_rows() as u64;
        self.points_out
            .write(batch, &point_row_bytes(batch))
            .inspect_err(|_| self.broken = true)?;
        let (first, last) = (times.value(0), last.expect("the batch has rows"));
        let open = self.open.as_mut().expect("checked above");
        open.points += n;
        open.last_time = Some(last);
        let stream = self.stream.as_mut().expect("a stream is open");
        stream.points += n;
        stream.min_time_ns = stream.min_time_ns.min(first);
        stream.max_time_ns = stream.max_time_ns.max(last);
        self.points += n;
        self.min_time_ns = self.min_time_ns.min(first);
        self.max_time_ns = self.max_time_ns.max(last);
        Ok(())
    }

    /// Records the counts of the open series, and writes the batch of series
    /// rows if it is full.
    fn close_series(&mut self) -> Result<()> {
        let Some(open) = self.open.take() else {
            return Ok(());
        };
        self.batch.first_point.push(open.first_point);
        self.batch.points.push(open.points);
        if self.batch.closed_rows() >= SERIES_BATCH_ROWS || self.batch.bytes >= SERIES_BATCH_BYTES {
            self.flush_series()?;
        }
        Ok(())
    }

    fn flush_series(&mut self) -> Result<()> {
        if self.batch.closed_rows() == 0 {
            return Ok(());
        }
        let batch = self.batch.finish();
        let mut bytes = row_value_bytes(&batch);
        bytes.iter_mut().for_each(|b| *b += SERIES_BASE_BYTES);
        self.series_out.write(&batch, &bytes)
    }

    fn close_stream(&mut self) -> Result<()> {
        let Some(stream) = self.stream.take() else {
            return Ok(());
        };
        self.streams += 1;
        self.directory.record(stream.key(), |b| stream.encode(b))
    }

    /// Writes the directory, makes the part durable and moves it to its final
    /// directory, and returns its metadata, with `level` as its compaction
    /// level.
    ///
    /// Fails with [`Error::InvalidArgument`] if no points were written or the
    /// last series has none. On any failure before the directory is renamed,
    /// nothing is left behind, but the caller must use a new part id for the
    /// next attempt. If a step after the rename fails the part may or may not
    /// be durable and the result is [`Error::Fatal`]: do not reuse the id,
    /// restart.
    pub fn finish(mut self, level: u8) -> Result<PartMeta> {
        self.check_usable()?;
        if self.points == 0 || self.open.as_ref().is_some_and(|o| o.points == 0) {
            return Err(Error::invalid_argument(
                "a part must contain at least one point, and every series at least one",
            ));
        }
        self.close_series()?;
        self.flush_series()?;
        self.close_stream()?;
        self.directory.close_block()?;
        let (series_file, series_tail) = self.series_out.finish()?;
        let (points_file, points_tail) = self.points_out.finish()?;
        let tmp = self.dir.tmp_dir().to_path_buf();
        let footer = Footer {
            part_id: self.part_id,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            points: self.points,
            series: self.series,
            streams: self.streams,
            blocks: self.directory.blocks_written(),
            min_time_ns: self.min_time_ns,
            max_time_ns: self.max_time_ns,
            series_file,
            points_file,
            table_crc: self.directory.table_crc(),
            series_tail: (
                series_tail,
                crc_from(&tmp.join(SERIES_FILE), series_tail, series_file.len)?,
            ),
            points_tail: (
                points_tail,
                crc_from(&tmp.join(POINTS_FILE), points_tail, points_file.len)?,
            ),
        };
        let index_len = self.directory.finish(&footer.encode())?;
        for (name, want) in [
            (SERIES_FILE, series_file.len),
            (POINTS_FILE, points_file.len),
            (METRIC_INDEX_FILE, index_len),
        ] {
            let on_disk = std::fs::metadata(tmp.join(name))?.len();
            if on_disk != want {
                return Err(Error::other(format!(
                    "{name} has {on_disk} bytes on disk but {want} were written"
                )));
            }
        }
        let files = self
            .dir
            .commit(&[SERIES_FILE, POINTS_FILE, METRIC_INDEX_FILE])?;
        Ok(PartMeta {
            part_id: self.part_id,
            level,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            rows: self.points,
            traces: self.series,
            min_start_ns: self.min_time_ns,
            max_end_ns: self.max_time_ns,
            files,
            created_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64),
            format_version: METRIC_FORMAT_VERSION,
            payload: PayloadTotals::default(),
            kind: PartKind::Metrics,
        })
    }
}
