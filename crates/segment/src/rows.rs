//! What every kind of part that has a Parquet main table shares: the writer of
//! that table with its row groups, the piece store and text index that its raw
//! columns feed, the digests of the files, and the commit of the part
//! directory. What a row means (traces, summaries, the index file) is for the
//! writer of the kind of part.

use crate::index::FileChecksum;
use crate::text::{TextFinished, TextWriter};
use crate::writer::{
    WriterOptions, create_dir_all_synced, parent_of, row_value_bytes, sync_after_rename, sync_dir,
};
use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};
use nwdb_core::{Error, PayloadSplitter, PayloadTotals, RawColumn, Result, col, part_dir_name};
use nwdb_payload::{MAX_PIECE_BYTES, PieceObserver, PieceWriter, PieceWriterOptions, rope};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{
    DeltaBinaryPackedEncoderOptions, EnabledStatistics, WriterProperties, WriterPropertiesBuilder,
};
use parquet::schema::types::ColumnPath;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

const ZSTD_LEVEL: i32 = 3;
/// `attrs` is most of the bytes of a part and is long text with many repeats:
/// from level 6 on zstd finds them, and a part is 4 to 5 bytes per span
/// smaller than at level 3. Every other column gains almost nothing from a
/// higher level, so only this one pays the time.
const ATTRS_ZSTD_LEVEL: i32 = 6;
/// Size at which a data page is closed. Parquet's default, stated here
/// because the read path relies on pages being small enough to skip.
const DATA_PAGE_BYTES: usize = 1 << 20;
/// Data pages also close at this many rows, so a lookup of one trace does not
/// have to decode a page of tens of thousands of unrelated small rows.
const DATA_PAGE_ROWS: usize = 4_096;
/// The Parquet writer checks its page limits between groups of this many
/// values. It is small so that, together with the writer's own byte-aware
/// splitting of large values, one 1 MiB value never drags hundreds of others
/// into the same page.
const WRITE_BATCH_VALUES: usize = 256;
const IO_BUFFER: usize = 1 << 20;

/// Writer settings for any table of a part, with the settings of a column
/// chosen by its name. The raw binary columns (`resource`, `scope`, `attrs`,
/// `events`, `links`, `body`) get no statistics (nothing prunes by them) and, except
/// `resource` and `scope`, no dictionary: `attrs`, `events` and `links` are
/// close to unique per row, so a dictionary is wasted work, while `resource`
/// and `scope` repeat heavily. A name the table does not have is ignored. A
/// log column that a span column has a counterpart of is set as it is: `body`
/// as `attrs`, `time_ns` as `start_ns`.
pub(crate) fn parquet_props(row_group_rows: usize) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(ZSTD_LEVEL).expect("level is within zstd's range"),
        ))
        // Chunk statistics are what row group pruning reads. Page statistics
        // (the column index) are kept only for `start_ns`, below: nothing
        // prunes pages by another column and the index costs about a quarter
        // of a byte per span.
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_statistics_enabled(ColumnPath::from("start_ns"), EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("time_ns"), EnabledStatistics::Page)
        // The offset index is on by default; stated so a change of default
        // cannot silently disable page skipping.
        .set_offset_index_disabled(false)
        .set_bloom_filter_enabled(false)
        .set_max_row_group_row_count(Some(row_group_rows))
        .set_data_page_size_limit(DATA_PAGE_BYTES)
        .set_dictionary_page_size_limit(DATA_PAGE_BYTES)
        .set_data_page_row_count_limit(DATA_PAGE_ROWS)
        .set_write_batch_size(WRITE_BATCH_VALUES);
    for name in ["resource", "scope", "attrs", "events", "links", "body"] {
        builder =
            builder.set_column_statistics_enabled(ColumnPath::from(name), EnabledStatistics::None);
    }
    for name in ["attrs", "events", "links", "body"] {
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(name), false);
    }
    for name in ["resource", "scope"] {
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(name), true);
    }
    for name in ["attrs", "body"] {
        builder = builder.set_column_compression(
            ColumnPath::from(name),
            Compression::ZSTD(
                ZstdLevel::try_new(ATTRS_ZSTD_LEVEL).expect("level is within zstd's range"),
            ),
        );
    }
    // Encodings by column, for every table (the summary has some of the same
    // columns). Ids are random bytes and a dictionary only adds its keys.
    // Timestamps and token counts are numbers of which only the low bytes
    // vary: the delta of a sorted value, or the bytes split by position so
    // that zstd sees the constant ones together, is far smaller than
    // dictionary keys over thousands of distinct values.
    for name in ["trace_id", "span_id", "parent_span_id"] {
        builder = builder
            .set_column_dictionary_enabled(ColumnPath::from(name), false)
            .set_column_encoding(ColumnPath::from(name), Encoding::PLAIN);
    }
    // The two sort keys of a table and the times a log record was sent with
    // are numbers that mostly grow, or repeat, along the rows.
    for name in [
        "start_ns",
        "time_ns",
        "time_unix_nano",
        "observed_time_unix_nano",
        "seq",
    ] {
        builder = builder
            .set_column_dictionary_enabled(ColumnPath::from(name), false)
            .set_column_encoding(ColumnPath::from(name), Encoding::DELTA_BINARY_PACKED);
    }
    for name in ["end_ns", "input_tokens", "output_tokens"] {
        builder = builder
            .set_column_dictionary_enabled(ColumnPath::from(name), false)
            .set_column_encoding(ColumnPath::from(name), Encoding::BYTE_STREAM_SPLIT);
    }
    // Rows of one trace mostly arrived in the same log record, so the deltas
    // are mostly zero.
    builder = builder
        .set_column_dictionary_enabled(ColumnPath::from("arrival"), false)
        .set_column_encoding(ColumnPath::from("arrival"), Encoding::DELTA_BINARY_PACKED);
    builder.build()
}

/// Rows a metric table's row group is closed at.
pub(crate) const METRIC_ROW_GROUP_ROWS: usize = 1 << 20;
/// Rows a data page of a metric table is closed at.
const METRIC_PAGE_ROWS: usize = 65_536;
/// Size at which the dictionary of a column of a metric table stops growing
/// and the column falls back to its other encoding. Larger than the 1 MiB of
/// the span and log tables, so `start_ns` rarely falls back.
pub(crate) const METRIC_DICTIONARY_PAGE_BYTES: usize = 4 << 20;
/// The Parquet writer checks its page limits between groups of this many
/// values.
const METRIC_WRITE_BATCH_VALUES: usize = 1024;

/// The two Parquet tables of a metric part.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetricTable {
    Series,
    Points,
}

/// Writer settings of `series.parquet` and `points.parquet` of a metric part,
/// the ones a measurement on generated metric data chose (see the
/// crate's `README.md`). Columns are matched by the name of their top-level
/// field, so the elements of a list column are covered too. Settings by name
/// of the span and log tables do not apply: in a table ordered by series the
/// time goes back at every series boundary, which a delta encoding handles
/// badly.
///
/// `time_ns` is byte-stream-split with no dictionary. `start_ns` uses a
/// dictionary, with byte-stream-split as the encoding a dictionary that
/// outgrows [`METRIC_DICTIONARY_PAGE_BYTES`] falls back to, not PLAIN.
///
/// # Panics
///
/// Panics on a column of `schema` that has no decided encoding.
pub(crate) fn metric_parquet_props(table: MetricTable, schema: &Schema) -> WriterProperties {
    let level = |n| Compression::ZSTD(ZstdLevel::try_new(n).expect("level is within zstd's range"));
    let mut b = WriterProperties::builder()
        .set_compression(level(ZSTD_LEVEL))
        // No dictionary unless a column asks for it below.
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(false)
        .set_bloom_filter_enabled(false)
        .set_max_row_group_row_count(Some(METRIC_ROW_GROUP_ROWS))
        .set_data_page_row_count_limit(METRIC_PAGE_ROWS)
        .set_data_page_size_limit(DATA_PAGE_BYTES)
        .set_dictionary_page_size_limit(METRIC_DICTIONARY_PAGE_BYTES)
        .set_write_batch_size(METRIC_WRITE_BATCH_VALUES);
    let parquet_schema = ArrowSchemaConverter::new()
        .convert(schema)
        .expect("a metric schema converts");
    for column in parquet_schema.columns() {
        let path: ColumnPath = column.path().clone();
        let name = path.parts()[0].as_str();
        let dict = |b: WriterPropertiesBuilder| b.set_column_dictionary_enabled(path.clone(), true);
        let split = |b: WriterPropertiesBuilder| {
            b.set_column_encoding(path.clone(), Encoding::BYTE_STREAM_SPLIT)
        };
        b = match (table, name) {
            // Adjacent series share their times: byte-stream-split and page
            // compression beat a dictionary, and have no dictionary size to outgrow.
            (_, col::TIME_NS) => split(b),
            (_, col::START_NS) => split(dict(b)),
            (_, col::FLAGS) => dict(b),
            (_, col::INT_VALUE | col::DOUBLE_VALUE | col::SUM | col::MIN | col::MAX) => split(b),
            (
                _,
                col::BOUNDS
                | col::SCALE
                | col::ZERO_THRESHOLD
                | col::POSITIVE_OFFSET
                | col::NEGATIVE_OFFSET,
            ) => dict(b),
            // Counts, exemplars and the flag stay PLAIN: page compression does
            // the rest.
            (
                _,
                col::COUNT
                | col::ZERO_COUNT
                | col::BUCKET_COUNTS
                | col::POSITIVE_COUNTS
                | col::NEGATIVE_COUNTS
                | col::QUANTILES
                | col::QUANTILE_VALUES
                | col::EXEMPLARS
                | col::MONOTONIC,
            ) => b,
            (MetricTable::Series, col::SERIES_ID | col::METADATA | col::ATTRS) => b,
            (MetricTable::Series, col::FIRST_POINT) => b
                .set_column_encoding(path.clone(), Encoding::DELTA_BINARY_PACKED)
                .set_column_delta_binary_packed_encoder_options(
                    path.clone(),
                    DeltaBinaryPackedEncoderOptions::try_new(256, 4).expect("a valid block layout"),
                ),
            (
                MetricTable::Series,
                col::NAME
                | col::UNIT
                | col::DESCRIPTION
                | col::KIND
                | col::TEMPORALITY
                | col::POINTS
                | col::RESOURCE
                | col::SCOPE
                | col::SERVICE_NAME
                | col::RESOURCE_SCHEMA_URL
                | col::SCOPE_NAME
                | col::SCOPE_VERSION
                | col::SCOPE_SCHEMA_URL,
            ) => dict(b),
            _ => panic!("column {name} has no decided encoding"),
        };
        // Raw binary columns are never pruned by value.
        if matches!(
            name,
            col::RESOURCE | col::SCOPE | col::ATTRS | col::METADATA | col::EXEMPLARS
        ) {
            b = b.set_column_statistics_enabled(path.clone(), EnabledStatistics::None);
        }
        if name == col::ATTRS {
            b = b.set_column_compression(path, level(ATTRS_ZSTD_LEVEL));
        }
    }
    b.build()
}

/// Rows a data page of `samples.parquet` is closed at.
const PROFILE_SAMPLE_PAGE_ROWS: usize = 16_384;
/// Rows a data page of `stacks.parquet` is closed at. It is read by row
/// number, and its rows are long lists, so small pages mean little is read for
/// a row.
const PROFILE_STACK_PAGE_ROWS: usize = 1_024;
/// The same for `frames.parquet`, whose rows are short.
const PROFILE_FRAME_PAGE_ROWS: usize = 4_096;

/// The three Parquet tables of a profile part.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProfileTable {
    Samples,
    Stacks,
    Frames,
}

/// Writer settings of the tables of a profile part. Columns are matched by the
/// name of their top-level field, so the elements of a list column are covered
/// too. Every page is compressed with zstd.
///
/// - Columns that the schema declares as dictionaries, the values a profile
///   repeats on every row (period, profile id, start, duration, dropped
///   count), the ids of a linked span, which many samples of the span share,
///   and the strings, attributes and mapping ranges of frames, which many
///   frames share, use a dictionary.
/// - `time_ns` is sorted within a run of the directory, and `timestamps` rise
///   within a sample: delta encoding leaves small numbers.
/// - Sample values, stack and frame row numbers and addresses are small or
///   near integers whose high bytes repeat: byte-stream-split lines those up
///   for the compression.
/// - Ids that are hashes and the booleans stay PLAIN.
///
/// # Panics
///
/// Panics on a column of `schema` that has no decided encoding.
pub(crate) fn profile_parquet_props(table: ProfileTable, schema: &Schema) -> WriterProperties {
    use crate::profiles::profile_col as p;
    let page_rows = match table {
        ProfileTable::Samples => PROFILE_SAMPLE_PAGE_ROWS,
        ProfileTable::Stacks => PROFILE_STACK_PAGE_ROWS,
        ProfileTable::Frames => PROFILE_FRAME_PAGE_ROWS,
    };
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(ZSTD_LEVEL).expect("level is within zstd's range"),
        ))
        // No dictionary unless a column asks for it below.
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(false)
        .set_bloom_filter_enabled(false)
        .set_max_row_group_row_count(Some(METRIC_ROW_GROUP_ROWS))
        .set_data_page_row_count_limit(page_rows)
        .set_data_page_size_limit(DATA_PAGE_BYTES)
        .set_dictionary_page_size_limit(DATA_PAGE_BYTES)
        .set_write_batch_size(METRIC_WRITE_BATCH_VALUES);
    let parquet_schema = ArrowSchemaConverter::new()
        .convert(schema)
        .expect("a profile schema converts");
    if table == ProfileTable::Samples {
        // Times rise within a run of the directory: page statistics let a
        // short range find its rows without reading the column.
        b = b
            .set_column_statistics_enabled(ColumnPath::from(col::TIME_NS), EnabledStatistics::Page);
    }
    for column in parquet_schema.columns() {
        let path: ColumnPath = column.path().clone();
        let name = path.parts()[0].as_str();
        let dictionary_type = schema
            .field_with_name(name)
            .is_ok_and(|f| matches!(f.data_type(), DataType::Dictionary(_, _)));
        b = match name {
            _ if dictionary_type => b.set_column_dictionary_enabled(path, true),
            p::PERIOD
            | p::PROFILE_ID
            | p::PROFILE_START_NS
            | p::OBSERVATIONS
            | p::DURATION_NS
            | col::DROPPED_ATTRIBUTES_COUNT
            | col::TRACE_ID
            | col::SPAN_ID
            | p::FUNCTION_NAME
            | p::SYSTEM_NAME
            | p::FILE_NAME
            | p::MAPPING_FILE_NAME
            | p::MAPPING_ATTRS
            | p::LOCATION_ATTRS
            | p::MEMORY_START
            | p::MEMORY_LIMIT
            | p::FILE_OFFSET => b.set_column_dictionary_enabled(path, true),
            col::TIME_NS | col::TIMESTAMPS => {
                b.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED)
            }
            col::VALUE
            | col::VALUES
            | col::STACK
            | p::FRAMES
            | p::START_LINE
            | p::LINE
            | p::COLUMN
            | p::ADDRESS
            | p::RAW_ADDRESS => b.set_column_encoding(path, Encoding::BYTE_STREAM_SPLIT),
            p::STACK_ID | p::FRAME_ID | p::INLINED | p::ADDRESS_IS_NORMALISED => b,
            _ => panic!("no decided encoding for the profile column {name}"),
        };
    }
    b.build()
}

/// Length and CRC-32C of everything written to a file so far.
#[derive(Default)]
pub(crate) struct Digest {
    crc: AtomicU32,
    len: AtomicU64,
}

impl Digest {
    // Only the thread that owns the writer updates it, so plain load and
    // store suffice.
    fn add(&self, bytes: &[u8]) {
        let crc = crc32c::crc32c_append(self.crc.load(Ordering::Relaxed), bytes);
        self.crc.store(crc, Ordering::Relaxed);
        self.len.fetch_add(bytes.len() as u64, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> FileChecksum {
        FileChecksum {
            len: self.len.load(Ordering::Relaxed),
            crc32c: self.crc.load(Ordering::Relaxed),
        }
    }
}

/// A file shared between the Parquet writer, which owns it for writing, and
/// the part writer, which syncs it after the Parquet writer has finished. It
/// digests every byte that reaches the file.
pub(crate) struct SharedFile {
    file: Arc<File>,
    digest: Arc<Digest>,
}

impl SharedFile {
    pub(crate) fn new(file: Arc<File>, digest: Arc<Digest>) -> Self {
        Self { file, digest }
    }
}

impl Write for SharedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = (&*self.file).write(buf)?;
        self.digest.add(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        (&*self.file).flush()
    }
}

pub(crate) type FileWriter = ArrowWriter<BufWriter<SharedFile>>;

/// Creates the Parquet file at `path` with the writer settings `props`, for
/// the tables of a kind of part that has its own (see [`parquet_props`]).
pub(crate) fn new_parquet_writer(
    path: &Path,
    schema: SchemaRef,
    props: WriterProperties,
) -> Result<(FileWriter, Arc<File>, Arc<Digest>)> {
    let file = Arc::new(File::create_new(path)?);
    let digest = Arc::new(Digest::default());
    let sink = BufWriter::with_capacity(
        IO_BUFFER,
        SharedFile {
            file: file.clone(),
            digest: digest.clone(),
        },
    );
    let writer = ArrowWriter::try_new(sink, schema, Some(props)).map_err(Error::other)?;
    Ok((writer, file, digest))
}

fn group_is_full(options: &WriterOptions, rows: usize, bytes: u64) -> bool {
    rows >= options.row_group_rows || bytes >= options.row_group_bytes as u64
}

/// Where the tail of a Parquet file that an open reads starts: the first page
/// index if the table has one, else the Parquet footer. It must not be 0, which
/// would make the writer and every open read and hold the whole file.
fn table_tail_start(file: &File, index_start: Option<u64>) -> Result<u64> {
    if let Some(start) = index_start {
        return Ok(start);
    }
    let len = file.metadata()?.len();
    let mut tail = [0u8; 8];
    file.read_exact_at(&mut tail, len.saturating_sub(8))?;
    footer_start(len, tail)
}

/// Closes a Parquet writer made by [`new_parquet_writer`] and syncs its file.
/// Returns the length and checksum of the file and where its tail starts.
pub(crate) fn close_table(
    writer: FileWriter,
    file: &File,
    digest: &Digest,
) -> Result<(FileChecksum, u64)> {
    let metadata = writer.close().map_err(Error::other)?;
    file.sync_all()?;
    let index_start = metadata
        .row_groups()
        .iter()
        .flat_map(|g| g.columns())
        .flat_map(|c| [c.column_index_offset(), c.offset_index_offset()])
        .flatten()
        .min()
        .map(|o| o as u64);
    Ok((digest.get(), table_tail_start(file, index_start)?))
}

/// Where the Parquet footer starts in a file of `len` bytes whose last eight
/// bytes are `tail`: the length of the footer as four little-endian bytes, then
/// `PAR1`.
fn footer_start(len: u64, tail: [u8; 8]) -> Result<u64> {
    if &tail[4..] != b"PAR1" {
        return Err(Error::other("the table does not end with a Parquet footer"));
    }
    let footer = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
    len.checked_sub(8 + footer)
        .ok_or_else(|| Error::other("the Parquet footer is longer than the table"))
}

/// What [`RowsWriter::finish_rows`] made.
pub(crate) struct RowsFinished {
    /// The main table.
    pub table: FileChecksum,
    /// Where the page indexes of the main table start, which is where what an
    /// open reads begins: the page indexes, then the Parquet footer. The start of
    /// the footer if the table has no page index.
    pub table_tail_offset: u64,
    pub pieces_blk: FileChecksum,
    pub pieces_idx: FileChecksum,
    pub text: TextFinished,
    pub totals: PayloadTotals,
}

/// The directory a part is built in: `<parts_dir>/<part_dir_name(part_id)>.tmp`,
/// which appears under its final name only at [`commit`](Self::commit).
/// Dropping a `PartDir` that did not commit removes the temporary directory.
pub(crate) struct PartDir {
    tmp_dir: PathBuf,
    final_dir: PathBuf,
    part_id: u64,
    committed: bool,
}

impl PartDir {
    /// Makes the temporary directory, and `parts_dir` if it does not exist.
    /// Fails with [`Error::InvalidArgument`] if the final or the temporary
    /// directory already exists.
    pub(crate) fn create(parts_dir: &Path, part_id: u64) -> Result<Self> {
        let name = part_dir_name(part_id);
        let final_dir = parts_dir.join(&name);
        let tmp_dir = parts_dir.join(format!("{name}.tmp"));
        for dir in [&final_dir, &tmp_dir] {
            if dir.exists() {
                return Err(Error::invalid_argument(format!(
                    "part directory {} already exists",
                    dir.display()
                )));
            }
        }
        create_dir_all_synced(parts_dir)?;
        fs::create_dir(&tmp_dir)?;
        Ok(Self {
            tmp_dir,
            final_dir,
            part_id,
            committed: false,
        })
    }

    /// The temporary directory the part is built in.
    pub(crate) fn tmp_dir(&self) -> &Path {
        &self.tmp_dir
    }

    /// Makes the directory durable and moves it to its final name, and returns
    /// the length of each of `names`, the files of the part. On any failure
    /// before the rename nothing is left behind. If a step after the rename
    /// fails (syncing the parts directory), the part may or may not be durable
    /// and the result is [`Error::Fatal`]: the part id must not be reused.
    pub(crate) fn commit(&mut self, names: &[&str]) -> Result<BTreeMap<String, u64>> {
        let mut files = BTreeMap::new();
        for name in names {
            files.insert(
                name.to_string(),
                fs::metadata(self.tmp_dir.join(name))?.len(),
            );
        }
        sync_dir(&self.tmp_dir)?;
        fs::rename(&self.tmp_dir, &self.final_dir)?;
        self.committed = true;
        // The rename has happened: from here on the part may exist, so a
        // failure must not look like one that left nothing behind.
        sync_after_rename(parent_of(&self.final_dir)).map_err(|e| {
            Error::fatal(format!(
                "part {} was renamed into place but syncing {} failed ({e}); it may or may not \
                 be durable: do not reuse the part id and restart",
                self.part_id,
                parent_of(&self.final_dir).display()
            ))
        })?;
        Ok(files)
    }
}

impl Drop for PartDir {
    fn drop(&mut self) {
        if !self.committed {
            // Best effort: the directory may already be gone.
            let _ = fs::remove_dir_all(&self.tmp_dir);
        }
    }
}

/// Writes the main table of a part and everything its raw columns feed:
/// `pieces.blk`, `pieces.idx`, `text.idx` and `text.rows`, in a directory that
/// appears under its final name only when the writer of the kind of part has
/// called [`commit`](Self::commit). Dropping a writer that did not commit
/// removes the temporary directory.
pub(crate) struct RowsWriter {
    dir: PartDir,
    options: WriterOptions,
    table: Option<FileWriter>,
    sink: Option<PayloadSink>,
    table_file: Arc<File>,
    table_digest: Arc<Digest>,
    /// Rows and value bytes in the row group being filled.
    group_rows: usize,
    group_bytes: u64,
    /// Rows accepted so far.
    rows: u64,
    /// Set when a failure left the files in an unknown state.
    broken: bool,
}

impl RowsWriter {
    /// Makes `<parts_dir>/<part_dir_name(part_id)>.tmp` and in it the main
    /// table `table_file`, of `schema`, and the piece store and text files.
    /// `raw_columns` are the columns of the table that hold ropes. `options`
    /// must have been validated. Creates `parts_dir` if it does not exist, and
    /// fails with [`Error::InvalidArgument`] if the final or the temporary
    /// directory already exists.
    pub(crate) fn create(
        parts_dir: &Path,
        part_id: u64,
        options: WriterOptions,
        table_file: &str,
        schema: SchemaRef,
        raw_columns: &'static [(&'static str, RawColumn)],
    ) -> Result<Self> {
        // A failure below drops `dir`, which removes the directory.
        let dir = PartDir::create(parts_dir, part_id)?;
        let (table, table_file, table_digest) = new_parquet_writer(
            &dir.tmp_dir().join(table_file),
            schema,
            parquet_props(options.row_group_rows),
        )?;
        let sink = PayloadSink::create(dir.tmp_dir(), &options, raw_columns)?;
        Ok(Self {
            dir,
            options,
            table: Some(table),
            sink: Some(sink),
            table_file,
            table_digest,
            group_rows: 0,
            group_bytes: 0,
            rows: 0,
            broken: false,
        })
    }

    /// Rows accepted so far.
    pub(crate) fn rows(&self) -> u64 {
        self.rows
    }

    pub(crate) fn options(&self) -> &WriterOptions {
        &self.options
    }

    /// The temporary directory the part is built in.
    pub(crate) fn tmp_dir(&self) -> &Path {
        self.dir.tmp_dir()
    }

    /// Fails if an earlier write left the files in an unknown state.
    pub(crate) fn check_usable(&self) -> Result<()> {
        if self.broken {
            return Err(Error::invalid_argument(
                "writer is unusable after an earlier write failed",
            ));
        }
        Ok(())
    }

    /// Makes every later write fail, for a writer of a kind of part whose own
    /// state could not be brought in step with the rows.
    pub(crate) fn mark_broken(&mut self) {
        self.broken = true;
    }

    /// Appends the rows of `batch`, in pieces that close each row group at the
    /// row or byte bound. `raw` says whether the raw columns of `batch` still
    /// have to be turned into ropes; if not, they already are ropes of this
    /// part's piece store, and their references have been counted with
    /// [`add_references`](Self::add_references). After a failure the writer is
    /// broken.
    pub(crate) fn write_rows(&mut self, batch: &RecordBatch, raw: bool) -> Result<()> {
        let first_row = self.rows;
        self.rows += batch.num_rows() as u64;
        let written = self.write_group_rows(batch, raw, first_row);
        if written.is_err() {
            self.broken = true;
        }
        written
    }

    fn write_group_rows(&mut self, batch: &RecordBatch, raw: bool, first_row: u64) -> Result<()> {
        // The raw columns become ropes first, so that the row group bound
        // counts what is stored.
        let stored = if raw {
            self.sink.as_mut().expect("writer is open").store(batch)?
        } else {
            batch.clone()
        };
        let batch = &stored;
        self.sink
            .as_mut()
            .expect("writer is open")
            .note_rows(batch, first_row)?;
        let row_bytes = row_value_bytes(batch);
        let table = self.table.as_mut().expect("writer is open");
        let mut start = 0;
        while start < row_bytes.len() {
            let mut end = start;
            // At least one row per piece, so a row larger than the byte
            // bound still makes progress and forms a group by itself.
            loop {
                self.group_bytes += row_bytes[end];
                self.group_rows += 1;
                end += 1;
                if end == row_bytes.len()
                    || group_is_full(&self.options, self.group_rows, self.group_bytes)
                {
                    break;
                }
            }
            table
                .write(&batch.slice(start, end - start))
                .map_err(Error::other)?;
            if group_is_full(&self.options, self.group_rows, self.group_bytes) {
                table.flush().map_err(Error::other)?;
                self.group_rows = 0;
                self.group_bytes = 0;
            }
            start = end;
        }
        Ok(())
    }

    /// Stores `bytes` as a piece of this part, or finds the piece that holds
    /// them, under the same rules a splitter's cuts follow: once the part
    /// holds `max_pieces` pieces only a piece that exists is used, and `None`
    /// says the bytes must go inline. A new piece is announced to the
    /// observer. The use is not counted; see
    /// [`add_references`](Self::add_references).
    pub(crate) fn intern_piece(&mut self, bytes: &[u8]) -> Result<Option<u32>> {
        self.sink.as_mut().expect("writer is open").intern(bytes)
    }

    /// Counts `bytes` more bytes of references to pieces, for ropes written
    /// with `write_rows(_, false)`. Every reference in every row written must
    /// be counted once, or `verify` finds the part inconsistent.
    pub(crate) fn add_references(&mut self, bytes: u64) {
        self.sink
            .as_mut()
            .expect("writer is open")
            .pieces
            .add_references(bytes);
    }

    /// Closes and syncs the main table and finishes the piece store and the
    /// text files.
    pub(crate) fn finish_rows(&mut self) -> Result<RowsFinished> {
        let table = self.table.take().expect("writer is open");
        let (table_sum, table_tail_offset) =
            close_table(table, &self.table_file, &self.table_digest)?;

        let PayloadSink { pieces, text, .. } = self.sink.take().expect("writer is open");
        let store = pieces.finish()?;
        let text = text.finish(store.totals.pieces)?;
        Ok(RowsFinished {
            table: table_sum,
            table_tail_offset,
            pieces_blk: store.blocks,
            pieces_idx: store.index,
            text,
            totals: store.totals,
        })
    }

    /// Checks that each file is as long on disk as the writer says it wrote.
    pub(crate) fn check_lengths(&self, files: &[(&str, FileChecksum)]) -> Result<()> {
        for (name, sum) in files {
            let on_disk = fs::metadata(self.dir.tmp_dir().join(name))?.len();
            if on_disk != sum.len {
                return Err(Error::other(format!(
                    "{name} has {on_disk} bytes on disk but {} were written",
                    sum.len
                )));
            }
        }
        Ok(())
    }

    /// Commits the part directory; see [`PartDir::commit`].
    pub(crate) fn commit(&mut self, names: &[&str]) -> Result<BTreeMap<String, u64>> {
        self.dir.commit(names)
    }
}

/// Turns the raw columns of a batch into ropes, storing the cut-out pieces.
struct PayloadSink {
    /// The columns of the batches that hold raw values, by name. A column the
    /// batch does not have is skipped.
    columns: &'static [(&'static str, RawColumn)],
    splitter: Option<Arc<dyn PayloadSplitter>>,
    observer: Option<Arc<dyn PieceObserver>>,
    min_piece_bytes: usize,
    max_pieces: u64,
    pieces: PieceWriter,
    /// The text index and the lists of rows of each piece. Every piece enters
    /// the part through `intern` and every rope is written by `write_rows`, so
    /// they are fed from there for flushes and merges alike.
    text: TextWriter,
    cuts: Vec<Range<usize>>,
    ids: Vec<u32>,
    rope: Vec<u8>,
    row_pieces: Vec<u32>,
}

impl PayloadSink {
    fn create(
        dir: &Path,
        options: &WriterOptions,
        columns: &'static [(&'static str, RawColumn)],
    ) -> Result<Self> {
        Ok(Self {
            columns,
            splitter: options.splitter.clone(),
            observer: options.piece_observer.clone(),
            min_piece_bytes: options.min_piece_bytes,
            max_pieces: options.max_pieces as u64,
            pieces: PieceWriter::create(
                dir,
                PieceWriterOptions {
                    block_bytes: options.piece_block_bytes,
                    dedup_window_bytes: options.dedup_window_bytes,
                },
            )?,
            text: TextWriter::create(
                dir,
                options.text_index_budget_bytes,
                options.row_list_budget_bytes,
            )?,
            cuts: Vec::new(),
            ids: Vec::new(),
            rope: Vec::new(),
            row_pieces: Vec::new(),
        })
    }

    /// Notes the pieces every row of a batch of ropes refers to, `first_row`
    /// being the part's row number of the batch's first row.
    fn note_rows(&mut self, batch: &RecordBatch, first_row: u64) -> Result<()> {
        let schema = batch.schema();
        let mut columns = Vec::with_capacity(self.columns.len());
        for (name, _) in self.columns {
            let Ok(at) = schema.index_of(name) else {
                continue;
            };
            columns.push(batch.column(at).as_binary::<i64>());
        }
        for row in 0..batch.num_rows() {
            self.row_pieces.clear();
            for column in &columns {
                if column.is_null(row) {
                    continue;
                }
                for id in rope::piece_ids(column.value(row)) {
                    self.row_pieces
                        .push(id.map_err(|e| Error::other(format!("a rope is malformed: {e:?}")))?);
                }
            }
            self.text
                .add_row(first_row + row as u64, &mut self.row_pieces)?;
        }
        Ok(())
    }

    /// The batch with its raw columns replaced by their ropes.
    fn store(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        for &(name, raw) in self.columns {
            let Ok(at) = schema.index_of(name) else {
                continue;
            };
            let source = batch.column(at).as_binary::<i64>();
            let mut out = LargeBinaryBuilder::with_capacity(source.len(), 0);
            for row in 0..source.len() {
                if source.is_null(row) {
                    out.append_null();
                    continue;
                }
                self.rope.clear();
                self.encode(raw, source.value(row))?;
                out.append_value(&self.rope);
            }
            columns[at] = Arc::new(out.finish());
        }
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    /// The id of the piece that holds `bytes`, stored now if the part may
    /// still take a new piece (the observer hears of it) and has no such piece;
    /// `None` when it may not and has none. The use is not counted.
    fn intern(&mut self, bytes: &[u8]) -> Result<Option<u32>> {
        if self.pieces.piece_count() >= self.max_pieces {
            return Ok(self.pieces.find_unreferenced(bytes));
        }
        let added = self.pieces.add_piece_unreferenced(bytes)?;
        if added.new {
            self.text.add_piece(added.id, bytes)?;
            if let Some(observer) = &self.observer {
                observer.piece_stored(added.id, bytes);
            }
        }
        Ok(Some(added.id))
    }

    /// Appends the rope of one value to `self.rope`. A splitter whose ranges
    /// break the contract gets its value stored whole; a cut that is too short
    /// to be worth a piece, or that would make a new piece in a part that
    /// already holds the most it may, stays inline.
    fn encode(&mut self, raw: RawColumn, value: &[u8]) -> Result<()> {
        self.cuts.clear();
        if let Some(splitter) = &self.splitter
            && !value.is_empty()
        {
            splitter.cuts(raw, value, &mut self.cuts);
            if !rope::cuts_are_valid(value.len(), &self.cuts)
                || self.cuts.iter().any(|c| c.len() > MAX_PIECE_BYTES)
            {
                self.cuts.clear();
            }
        }
        self.ids.clear();
        let mut kept = 0;
        for i in 0..self.cuts.len() {
            let cut = self.cuts[i].clone();
            if cut.len() < self.min_piece_bytes {
                continue;
            }
            let bytes = &value[cut.clone()];
            let Some(id) = self.intern(bytes)? else {
                continue;
            };
            self.pieces.add_references(bytes.len() as u64);
            self.cuts[kept] = cut;
            self.ids.push(id);
            kept += 1;
        }
        self.cuts.truncate(kept);
        rope::encode_cut(value, &self.cuts, &self.ids, &mut self.rope);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::LargeBinaryArray;
    use arrow_schema::{DataType, Field, Schema};
    use nwdb_core::RawColumn;

    const COLUMNS: &[(&str, RawColumn)] =
        &[("attrs", RawColumn::Attrs), ("events", RawColumn::Events)];

    /// Cuts every value in two.
    struct Halves;

    impl PayloadSplitter for Halves {
        fn cuts(&self, _: RawColumn, value: &[u8], cuts: &mut Vec<Range<usize>>) {
            cuts.push(0..value.len() / 2);
            cuts.push(value.len() / 2..value.len());
        }
    }

    fn sink(dir: &Path) -> PayloadSink {
        let options = WriterOptions {
            splitter: Some(Arc::new(Halves)),
            ..WriterOptions::default()
        };
        PayloadSink::create(dir, &options, COLUMNS).unwrap()
    }

    fn batch(columns: &[(&str, &[&[u8]])]) -> RecordBatch {
        let fields: Vec<_> = columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::LargeBinary, true))
            .collect();
        let arrays: Vec<ArrayRef> = columns
            .iter()
            .map(|(_, values)| {
                Arc::new(LargeBinaryArray::from_iter_values(values.iter())) as ArrayRef
            })
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    #[test]
    fn a_column_the_batch_does_not_have_is_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sink = sink(tmp.path());
        let value: &[u8] = b"sixteen bytes!!!";
        // No `events` column in this batch, and a column that is no raw column
        // is left as it is.
        let b = batch(&[("attrs", &[value]), ("other", &[value])]);
        let stored = sink.store(&b).unwrap();
        let attrs = stored.column(0).as_binary::<i64>().value(0);
        assert_ne!(attrs, value, "attrs became a rope");
        assert_eq!(stored.column(1).as_binary::<i64>().value(0), value);
        sink.note_rows(&stored, 0).unwrap();

        // The same with the other raw column alone.
        let b = batch(&[("events", &[b"another sixteen!!"])]);
        let stored = sink.store(&b).unwrap();
        assert_ne!(
            stored.column(0).as_binary::<i64>().value(0),
            b"another sixteen!!"
        );
        sink.note_rows(&stored, 1).unwrap();
    }

    #[test]
    fn the_tail_of_a_table_without_a_page_index_starts_at_its_footer() {
        // The pure computation: eight bytes, the footer length then the magic.
        let mut tail = [0u8; 8];
        tail[..4].copy_from_slice(&300u32.to_le_bytes());
        tail[4..].copy_from_slice(b"PAR1");
        assert_eq!(footer_start(1_000, tail).unwrap(), 1_000 - 8 - 300);
        assert_eq!(footer_start(308, tail).unwrap(), 0);
        // A footer longer than the file, and no magic, are refused.
        assert!(footer_start(307, tail).is_err());
        tail[7] = b'X';
        assert!(footer_start(1_000, tail).is_err());

        // A real table: the footer starts where the page indexes end, so with
        // no index the tail is the footer, never the whole file.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "attrs",
            DataType::LargeBinary,
            true,
        )]));
        let (mut writer, file, _) =
            new_parquet_writer(&path, schema.clone(), parquet_props(100)).unwrap();
        let values: Vec<Vec<u8>> = (0..500u32).map(|i| i.to_le_bytes().to_vec()).collect();
        let array = LargeBinaryArray::from_iter_values(values.iter());
        writer
            .write(&RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap())
            .unwrap();
        let metadata = writer.close().unwrap();
        let indexes_end = metadata
            .row_groups()
            .iter()
            .flat_map(|g| g.columns())
            .map(|c| c.offset_index_offset().unwrap() + i64::from(c.offset_index_length().unwrap()))
            .max()
            .unwrap() as u64;
        assert_eq!(table_tail_start(&file, Some(77)).unwrap(), 77);
        let at = table_tail_start(&file, None).unwrap();
        assert!(at > 0);
        assert_eq!(at, indexes_end);
        assert!(at < file.metadata().unwrap().len());
    }
}
