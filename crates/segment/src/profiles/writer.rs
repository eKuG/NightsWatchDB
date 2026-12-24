//! Writing one profile part.

use super::{
    ENTRY_GOES_ON, ENTRY_SLICE_BYTES, ENTRY_START, Footer, FrameIds, MAX_ENTRY_BYTES,
    PROFILE_FORMAT_VERSION, PROFILE_FRAMES_FILE, PROFILE_INDEX_FILE, PROFILE_SAMPLES_FILE,
    PROFILE_STACKS_FILE, ProfileEntry, ProfileRowRef, ProfileSortKey, observations,
    profile_frames_schema, profile_samples_schema, profile_sort_key, profile_stacks_schema,
};
use crate::blocks::{BlockWriter, Key};
use crate::index::FileChecksum;
use crate::rows::{
    Digest, FileWriter, METRIC_ROW_GROUP_ROWS, PartDir, ProfileTable, close_table,
    new_parquet_writer, profile_parquet_props,
};
use crate::writer::WriterOptions;
use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, FixedSizeBinaryBuilder, Int64Builder, LargeBinaryBuilder,
    LargeBinaryDictionaryBuilder, ListBuilder, StringBuilder, StringDictionaryBuilder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, SchemaRef};
use nwdb_core::{
    Error, Frame, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS,
    Origin, PartKind, PartMeta, PayloadTotals, ProfileColumns, Result,
};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Rows of a table are handed to Parquet in batches of this many rows ...
const BATCH_ROWS: usize = 8_192;
/// ... or of about this many bytes.
const BATCH_BYTES: u64 = 4 << 20;
/// The most bytes of a row group of `stacks.parquet`: a reader keeps the pages
/// of the stacks it gathers, so these groups stay smaller than the others.
const STACK_GROUP_BYTES: usize = 16 << 20;
/// Bytes a row counts for besides its strings, binaries and lists.
const SAMPLE_BASE_BYTES: u64 = 128;
const STACK_BASE_BYTES: u64 = 24;
const FRAME_BASE_BYTES: u64 = 96;

/// One sample, borrowing from wherever it is: a buffered batch or a part.
#[derive(Debug, Clone, Copy)]
pub(super) struct Sample<'a> {
    pub origin: Origin<'a>,
    pub key: ProfileSortKey<'a>,
    pub profile_id: Option<[u8; 16]>,
    pub profile_start_ns: i64,
    pub duration_ns: i64,
    pub profile_attrs: &'a [u8],
    pub dropped_attributes_count: u32,
    pub value: i64,
    pub observations: i64,
    pub values: &'a [i64],
    pub timestamps: &'a [i64],
    pub attrs: &'a [u8],
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
}

/// One table of the part: the rows waiting for Parquet and the row group being
/// filled, closed by rows and by the bytes counted for each row.
struct TableOut {
    writer: Option<FileWriter>,
    file: Arc<File>,
    digest: Arc<Digest>,
    max_bytes: u64,
    group_rows: usize,
    group_bytes: u64,
    batch_rows: usize,
    batch_bytes: u64,
}

impl TableOut {
    fn create(
        path: &Path,
        schema: SchemaRef,
        table: ProfileTable,
        max_bytes: usize,
    ) -> Result<Self> {
        let props = profile_parquet_props(table, &schema);
        let (writer, file, digest) = new_parquet_writer(path, schema, props)?;
        Ok(Self {
            writer: Some(writer),
            file,
            digest,
            max_bytes: max_bytes as u64,
            group_rows: 0,
            group_bytes: 0,
            batch_rows: 0,
            batch_bytes: 0,
        })
    }

    /// Counts a row added to the builders. True when the builders must be
    /// handed to [`write`](Self::write).
    fn row(&mut self, bytes: u64) -> bool {
        self.batch_rows += 1;
        self.batch_bytes += bytes;
        self.batch_rows >= BATCH_ROWS
            || self.batch_bytes >= BATCH_BYTES
            || self.group_rows + self.batch_rows >= METRIC_ROW_GROUP_ROWS
            || self.group_bytes + self.batch_bytes >= self.max_bytes
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let writer = self.writer.as_mut().expect("writer is open");
        writer.write(batch).map_err(Error::other)?;
        self.group_rows += std::mem::take(&mut self.batch_rows);
        self.group_bytes += std::mem::take(&mut self.batch_bytes);
        if self.group_rows >= METRIC_ROW_GROUP_ROWS || self.group_bytes >= self.max_bytes {
            writer.flush().map_err(Error::other)?;
            self.group_rows = 0;
            self.group_bytes = 0;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(FileChecksum, u64)> {
        let writer = self.writer.take().expect("writer is open");
        close_table(writer, &self.file, &self.digest)
    }
}

/// A dictionary column being built, and the number of values in it.
struct Dictionary<B> {
    builder: B,
    values: i32,
}

type Text = Dictionary<StringDictionaryBuilder<Int32Type>>;
type Bytes = Dictionary<LargeBinaryDictionaryBuilder<Int32Type>>;

impl<B: ArrayBuilder + Default> Dictionary<B> {
    fn new() -> Self {
        Self {
            builder: B::default(),
            values: 0,
        }
    }

    /// Counts the value of `key`, of `len` bytes: `len` if the value is new in
    /// the batch being built, else 0.
    fn added(&mut self, key: i32, len: usize) -> u64 {
        if key < self.values {
            return 0;
        }
        self.values += 1;
        len as u64
    }

    fn finish(&mut self) -> ArrayRef {
        self.values = 0;
        self.builder.finish()
    }
}

fn int_list() -> ListBuilder<Int64Builder> {
    ListBuilder::new(Int64Builder::new()).with_field(Field::new("item", DataType::Int64, false))
}

struct SampleBuilders {
    service_name: Text,
    scope_name: Text,
    scope_version: Text,
    resource_schema_url: Text,
    scope_schema_url: Text,
    resource: Bytes,
    scope: Bytes,
    sample_type: Text,
    sample_unit: Text,
    period_type: Text,
    period_unit: Text,
    period: Int64Builder,
    profile_id: FixedSizeBinaryBuilder,
    profile_start_ns: Int64Builder,
    duration_ns: Int64Builder,
    profile_attrs: Bytes,
    dropped: UInt32Builder,
    time_ns: Int64Builder,
    value: Int64Builder,
    observations: Int64Builder,
    values: ListBuilder<Int64Builder>,
    timestamps: ListBuilder<Int64Builder>,
    attrs: Bytes,
    trace_id: FixedSizeBinaryBuilder,
    span_id: FixedSizeBinaryBuilder,
    stack: UInt32Builder,
}

/// Appends `v` and returns the bytes it added to the dictionary.
fn put_str(b: &mut Text, v: Option<&str>) -> u64 {
    match v {
        Some(v) => {
            let key = b
                .builder
                .append(v)
                .expect("a batch has under 2^31 distinct values");
            b.added(key, v.len())
        }
        None => {
            b.builder.append_null();
            0
        }
    }
}

fn put_bin(b: &mut Bytes, v: Option<&[u8]>) -> u64 {
    match v {
        Some(v) => {
            let key = b
                .builder
                .append(v)
                .expect("a batch has under 2^31 distinct values");
            b.added(key, v.len())
        }
        None => {
            b.builder.append_null();
            0
        }
    }
}

fn put_fixed<const N: usize>(b: &mut FixedSizeBinaryBuilder, v: Option<[u8; N]>) {
    match v {
        Some(v) => b.append_value(v).expect("the width is the builder's"),
        None => b.append_null(),
    }
}

impl SampleBuilders {
    fn new() -> Self {
        Self {
            service_name: Text::new(),
            scope_name: Text::new(),
            scope_version: Text::new(),
            resource_schema_url: Text::new(),
            scope_schema_url: Text::new(),
            resource: Bytes::new(),
            scope: Bytes::new(),
            sample_type: Text::new(),
            sample_unit: Text::new(),
            period_type: Text::new(),
            period_unit: Text::new(),
            period: Int64Builder::new(),
            profile_id: FixedSizeBinaryBuilder::new(16),
            profile_start_ns: Int64Builder::new(),
            duration_ns: Int64Builder::new(),
            profile_attrs: Bytes::new(),
            dropped: UInt32Builder::new(),
            time_ns: Int64Builder::new(),
            value: Int64Builder::new(),
            observations: Int64Builder::new(),
            values: int_list(),
            timestamps: int_list(),
            attrs: Bytes::new(),
            trace_id: FixedSizeBinaryBuilder::new(16),
            span_id: FixedSizeBinaryBuilder::new(8),
            stack: UInt32Builder::new(),
        }
    }

    /// Appends a row and returns the bytes it counts for: a fixed amount, its
    /// lists and the dictionary values it is the first to use in the batch.
    fn push(&mut self, s: &Sample<'_>, stack: u32) -> u64 {
        let o = &s.origin;
        let mut added = 0;
        added += put_str(&mut self.service_name, s.key.service_name);
        added += put_str(&mut self.scope_name, o.scope_name);
        added += put_str(&mut self.scope_version, o.scope_version);
        added += put_str(&mut self.resource_schema_url, o.resource_schema_url);
        added += put_str(&mut self.scope_schema_url, o.scope_schema_url);
        added += put_bin(&mut self.resource, o.resource);
        added += put_bin(&mut self.scope, o.scope);
        added += put_str(&mut self.sample_type, Some(s.key.sample_type));
        added += put_str(&mut self.sample_unit, Some(s.key.sample_unit));
        added += put_str(&mut self.period_type, Some(s.key.period_type));
        added += put_str(&mut self.period_unit, Some(s.key.period_unit));
        self.period.append_value(s.key.period);
        put_fixed(&mut self.profile_id, s.profile_id);
        self.profile_start_ns.append_value(s.profile_start_ns);
        self.duration_ns.append_value(s.duration_ns);
        added += put_bin(&mut self.profile_attrs, Some(s.profile_attrs));
        self.dropped.append_value(s.dropped_attributes_count);
        self.time_ns.append_value(s.key.time_ns);
        self.value.append_value(s.value);
        self.observations.append_value(s.observations);
        self.values.values().append_slice(s.values);
        self.values.append(true);
        self.timestamps.values().append_slice(s.timestamps);
        self.timestamps.append(true);
        added += put_bin(&mut self.attrs, Some(s.attrs));
        put_fixed(&mut self.trace_id, s.trace_id);
        put_fixed(&mut self.span_id, s.span_id);
        self.stack.append_value(stack);
        SAMPLE_BASE_BYTES + added + 8 * (s.values.len() + s.timestamps.len()) as u64
    }

    fn finish(&mut self) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            self.service_name.finish(),
            self.scope_name.finish(),
            self.scope_version.finish(),
            self.resource_schema_url.finish(),
            self.scope_schema_url.finish(),
            self.resource.finish(),
            self.scope.finish(),
            self.sample_type.finish(),
            self.sample_unit.finish(),
            self.period_type.finish(),
            self.period_unit.finish(),
            Arc::new(self.period.finish()),
            Arc::new(self.profile_id.finish()),
            Arc::new(self.profile_start_ns.finish()),
            Arc::new(self.duration_ns.finish()),
            self.profile_attrs.finish(),
            Arc::new(self.dropped.finish()),
            Arc::new(self.time_ns.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.observations.finish()),
            Arc::new(self.values.finish()),
            Arc::new(self.timestamps.finish()),
            self.attrs.finish(),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.stack.finish()),
        ];
        RecordBatch::try_new(profile_samples_schema(), columns)
            .expect("the builders produce the samples schema")
    }
}

struct StackBuilders {
    id: FixedSizeBinaryBuilder,
    frames: ListBuilder<UInt32Builder>,
}

impl StackBuilders {
    fn new() -> Self {
        Self {
            id: FixedSizeBinaryBuilder::new(16),
            frames: ListBuilder::new(UInt32Builder::new()).with_field(Field::new(
                "item",
                DataType::UInt32,
                false,
            )),
        }
    }

    fn finish(&mut self) -> RecordBatch {
        RecordBatch::try_new(
            profile_stacks_schema(),
            vec![Arc::new(self.id.finish()), Arc::new(self.frames.finish())],
        )
        .expect("the builders produce the stacks schema")
    }
}

#[derive(Default)]
struct FrameBuilders {
    id: Option<FixedSizeBinaryBuilder>,
    function_name: StringBuilder,
    system_name: StringBuilder,
    file_name: StringBuilder,
    start_line: Int64Builder,
    line: Int64Builder,
    column: Int64Builder,
    inlined: BooleanBuilder,
    mapping_file_name: StringBuilder,
    mapping_attrs: LargeBinaryBuilder,
    address_is_normalised: BooleanBuilder,
    address: UInt64Builder,
    location_attrs: LargeBinaryBuilder,
    raw_address: UInt64Builder,
    memory_start: UInt64Builder,
    memory_limit: UInt64Builder,
    file_offset: UInt64Builder,
}

impl FrameBuilders {
    fn push(&mut self, id: [u8; 16], f: &Frame<'_>) {
        self.id
            .get_or_insert_with(|| FixedSizeBinaryBuilder::new(16))
            .append_value(id)
            .expect("an id is 16 bytes");
        self.function_name.append_value(f.function_name);
        self.system_name.append_value(f.system_name);
        self.file_name.append_value(f.file_name);
        self.start_line.append_value(f.start_line);
        self.line.append_value(f.line);
        self.column.append_value(f.column);
        self.inlined.append_value(f.inlined);
        self.mapping_file_name.append_value(f.mapping_file_name);
        self.mapping_attrs.append_value(f.mapping_attrs);
        self.address_is_normalised
            .append_value(f.address_is_normalised);
        self.address.append_value(f.address);
        self.location_attrs.append_value(f.location_attrs);
        self.raw_address.append_value(f.raw_address);
        self.memory_start.append_value(f.memory_start);
        self.memory_limit.append_value(f.memory_limit);
        self.file_offset.append_value(f.file_offset);
    }

    /// Only called with at least one row.
    fn finish(&mut self) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.id.as_mut().expect("a row was added").finish()),
            Arc::new(self.function_name.finish()),
            Arc::new(self.system_name.finish()),
            Arc::new(self.file_name.finish()),
            Arc::new(self.start_line.finish()),
            Arc::new(self.line.finish()),
            Arc::new(self.column.finish()),
            Arc::new(self.inlined.finish()),
            Arc::new(self.mapping_file_name.finish()),
            Arc::new(self.mapping_attrs.finish()),
            Arc::new(self.address_is_normalised.finish()),
            Arc::new(self.address.finish()),
            Arc::new(self.location_attrs.finish()),
            Arc::new(self.raw_address.finish()),
            Arc::new(self.memory_start.finish()),
            Arc::new(self.memory_limit.finish()),
            Arc::new(self.file_offset.finish()),
        ];
        RecordBatch::try_new(profile_frames_schema(), columns)
            .expect("the builders produce the frames schema")
    }
}

/// The key of a service name in the block layer: its first 16 bytes, zero
/// padded. Entries come in the order of the names, so keys never decrease.
fn service_key(service: Option<&str>) -> Key {
    let name = service.unwrap_or("").as_bytes();
    let mut key = [0u8; 16];
    let n = name.len().min(16);
    key[..n].copy_from_slice(&name[..n]);
    key
}

/// The CRC-32C of the bytes of `path` from `offset` to its end.
fn crc_from(path: &Path, offset: u64, len: u64) -> Result<u32> {
    let file = File::open(path)?;
    let mut bytes = vec![0u8; (len - offset) as usize];
    file.read_exact_at(&mut bytes, offset)?;
    Ok(crc32c::crc32c(&bytes))
}

/// Writes one immutable profile part: `samples.parquet`, `stacks.parquet`,
/// `frames.parquet` and `profiles.idx` in a directory that appears under its
/// final name only when [`finish`](Self::finish) has made all of them durable.
///
/// Samples come in the order of [`ProfileSortKey`] (equal keys are kept, in
/// the order given), every `time_ns` inside the window. Each distinct stack and
/// frame of the samples is stored once, told apart by `stack_id` and
/// `frame_id`, and numbered in the order of first use.
///
/// Memory is, for each table, the rows waiting for Parquet (about 4 MiB) and
/// the row group being filled (at most
/// [`WriterOptions::row_group_bytes`] of counted bytes, 16 MiB for stacks, and
/// 1,048,576 rows), and about 50 bytes for each distinct stack and frame of
/// the part. Dropping a writer that was not finished removes the temporary
/// directory.
pub struct ProfilePartWriter {
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    dir: PartDir,
    samples_out: TableOut,
    stacks_out: TableOut,
    frames_out: TableOut,
    samples: SampleBuilders,
    stacks: StackBuilders,
    frames: FrameBuilders,
    stack_rows: HashMap<[u8; 16], u32>,
    frame_rows: HashMap<[u8; 16], u32>,
    directory: BlockWriter,
    /// The run being filled.
    entry: Option<ProfileEntry>,
    entries: u64,
    rows: u64,
    min_start_ns: i64,
    max_time_ns: i64,
    max_samples: u64,
    max_stacks: u64,
    max_frames: u64,
    broken: bool,
}

impl ProfilePartWriter {
    /// Starts a part in `<parts_dir>/<part_dir_name(part_id)>.tmp`, for the
    /// window `window_start_ns` and `window_ns`, which are recorded in the
    /// [`PartMeta`] and bound every sample's `time_ns`. Creates `parts_dir` if
    /// it does not exist. `options.row_group_bytes` is the byte bound of a row
    /// group; no other option applies.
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
        let max = options.row_group_bytes;
        let samples_out = TableOut::create(
            &tmp.join(PROFILE_SAMPLES_FILE),
            profile_samples_schema(),
            ProfileTable::Samples,
            max,
        )?;
        let stacks_out = TableOut::create(
            &tmp.join(PROFILE_STACKS_FILE),
            profile_stacks_schema(),
            ProfileTable::Stacks,
            max.min(STACK_GROUP_BYTES),
        )?;
        let frames_out = TableOut::create(
            &tmp.join(PROFILE_FRAMES_FILE),
            profile_frames_schema(),
            ProfileTable::Frames,
            max,
        )?;
        let directory = BlockWriter::new(File::create_new(tmp.join(PROFILE_INDEX_FILE))?);
        Ok(Self {
            part_id,
            window_start_ns,
            window_ns,
            dir,
            samples_out,
            stacks_out,
            frames_out,
            samples: SampleBuilders::new(),
            stacks: StackBuilders::new(),
            frames: FrameBuilders::default(),
            stack_rows: HashMap::new(),
            frame_rows: HashMap::new(),
            directory,
            entry: None,
            entries: 0,
            rows: 0,
            min_start_ns: i64::MAX,
            max_time_ns: i64::MIN,
            max_samples: MAX_PROFILE_PART_SAMPLES,
            max_stacks: MAX_PROFILE_PART_STACKS,
            max_frames: MAX_PROFILE_PART_FRAMES,
            broken: false,
        })
    }

    /// Lowers the caps of this part, for tests.
    #[doc(hidden)]
    pub fn set_caps(&mut self, samples: u64, stacks: u64, frames: u64) {
        self.max_samples = samples.min(MAX_PROFILE_PART_SAMPLES);
        self.max_stacks = stacks.min(MAX_PROFILE_PART_STACKS);
        self.max_frames = frames.min(MAX_PROFILE_PART_FRAMES);
    }

    /// Samples written so far.
    pub fn samples(&self) -> u64 {
        self.rows
    }

    /// Distinct stacks written so far.
    pub fn stacks(&self) -> u64 {
        self.stack_rows.len() as u64
    }

    /// Distinct frames written so far.
    pub fn frames(&self) -> u64 {
        self.frame_rows.len() as u64
    }

    /// True once a cap is reached: the part takes no more samples, or no more
    /// new stacks or frames. A flush that cuts with
    /// [`profile_cuts`](super::profile_cuts) does not need to ask.
    pub fn is_full(&self) -> bool {
        self.rows >= self.max_samples
            || self.stacks() >= self.max_stacks
            || self.frames() >= self.max_frames
    }

    fn check_usable(&self) -> Result<()> {
        if self.broken {
            return Err(Error::invalid_argument(
                "writer is unusable after an earlier write failed",
            ));
        }
        Ok(())
    }

    /// Why a sample with `key` cannot follow the ones written, if it cannot.
    fn check_key(&self, last: Option<ProfileSortKey<'_>>, key: ProfileSortKey<'_>) -> Result<()> {
        let inside = key
            .time_ns
            .checked_sub(self.window_start_ns)
            .is_some_and(|d| (0..self.window_ns).contains(&d));
        if !inside {
            return Err(Error::invalid_argument(format!(
                "a sample has time_ns {} outside the window {} + {}",
                key.time_ns, self.window_start_ns, self.window_ns
            )));
        }
        if last.is_some_and(|l| l > key) {
            return Err(Error::invalid_argument(format!(
                "a sample with key {key:?} comes after one that sorts after it"
            )));
        }
        let names = [
            key.service_name.unwrap_or(""),
            key.sample_type,
            key.sample_unit,
            key.period_type,
            key.period_unit,
        ];
        if names.iter().map(|n| n.len()).sum::<usize>() > MAX_ENTRY_BYTES / 2 {
            return Err(Error::invalid_argument(
                "a service name, type or unit too long for the directory",
            ));
        }
        Ok(())
    }

    /// The sort key of the last sample written.
    fn last_key(&self) -> Option<ProfileSortKey<'_>> {
        self.entry.as_ref().map(|e| ProfileSortKey {
            time_ns: e.max_time_ns,
            ..e.identity()
        })
    }

    /// Appends the rows `rows` of the buffered batches `cols`, in the order
    /// given, which must be that of [`ProfileSortKey`], after the rows written
    /// before. A part's rows come from
    /// [`sorted_profile_rows`](super::sorted_profile_rows) and
    /// [`profile_cuts`](super::profile_cuts).
    ///
    /// A row that is out of order or outside the window, a row number outside
    /// its batch, or rows that would take the
    /// part past its caps are refused with [`Error::InvalidArgument`] before
    /// any of the call is written, and the writer stays usable.
    pub fn write(&mut self, cols: &[ProfileColumns<'_>], rows: &[ProfileRowRef]) -> Result<()> {
        self.check_usable()?;
        if self.rows.saturating_add(rows.len() as u64) > self.max_samples {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} samples",
                self.max_samples
            )));
        }
        // Everything that can be refused is, before the first row is written.
        let mut last = self.last_key();
        let mut new_stacks: HashSet<[u8; 16]> = HashSet::new();
        let mut new_frames: HashSet<[u8; 16]> = HashSet::new();
        let mut ids = FrameIds::new(cols.len());
        for at in rows {
            let (b, row) = (at.batch as usize, at.row as usize);
            let c = cols
                .get(b)
                .filter(|c| row < c.len())
                .ok_or_else(|| Error::invalid_argument("a row that the batches do not have"))?;
            let key = profile_sort_key(c, row);
            self.check_key(last, key)?;
            last = Some(key);
            let stack = c.stack_key(row);
            let id = c.stack_id(stack);
            if !self.stack_rows.contains_key(&id) && new_stacks.insert(id) {
                for &f in c.stack_frames(stack) {
                    let frame = ids.get(c, b, f as usize)?;
                    if !self.frame_rows.contains_key(&frame) {
                        new_frames.insert(frame);
                    }
                }
            }
        }
        if self.stacks() + new_stacks.len() as u64 > self.max_stacks {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} stacks",
                self.max_stacks
            )));
        }
        if self.frames() + new_frames.len() as u64 > self.max_frames {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} frames",
                self.max_frames
            )));
        }

        let mut members = Vec::new();
        for at in rows {
            let (b, row) = (at.batch as usize, at.row as usize);
            let c = &cols[b];
            let key = c.stack_key(row);
            let id = c.stack_id(key);
            let stack = match self.stack_rows.get(&id) {
                Some(&s) => s,
                None => {
                    members.clear();
                    for &f in c.stack_frames(key) {
                        let f = f as usize;
                        let frame = ids.get(c, b, f)?;
                        let n = match self.frame_rows.get(&frame) {
                            Some(&n) => n,
                            None => self.intern_frame(frame, &c.frame(f))?,
                        };
                        members.push(n);
                    }
                    self.intern_stack(id, &members)?
                }
            };
            let p = c.profile(c.profile_key(row));
            let link = c.link(row).unwrap_or_default();
            let sample = Sample {
                origin: c.origin(row),
                key: profile_sort_key(c, row),
                profile_id: p.profile_id,
                profile_start_ns: p.profile_start_ns,
                duration_ns: p.duration_ns,
                profile_attrs: p.attrs,
                dropped_attributes_count: p.dropped_attributes_count,
                value: c.value(row),
                observations: observations(c.values(row).len(), c.timestamps(row).len()) as i64,
                values: c.values(row),
                timestamps: c.timestamps(row),
                attrs: c.attrs(c.attrs_key(row)),
                trace_id: link.trace_id.map(|t| t.0),
                span_id: link.span_id.map(|s| s.0),
            };
            self.push(&sample, stack)?;
        }
        Ok(())
    }

    /// The row of the frame `id` in the frame table, adding it if new.
    pub(super) fn intern_frame(&mut self, id: [u8; 16], frame: &Frame<'_>) -> Result<u32> {
        if let Some(&n) = self.frame_rows.get(&id) {
            return Ok(n);
        }
        if self.frames() >= self.max_frames {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} frames",
                self.max_frames
            )));
        }
        let n = u32::try_from(self.frame_rows.len())
            .map_err(|_| Error::invalid_argument("a profile part holds under 2^32 frames"))?;
        self.frame_rows.insert(id, n);
        self.frames.push(id, frame);
        let bytes = FRAME_BASE_BYTES
            + (frame.function_name.len()
                + frame.system_name.len()
                + frame.file_name.len()
                + frame.mapping_file_name.len()
                + frame.mapping_attrs.len()
                + frame.location_attrs.len()) as u64;
        if self.frames_out.row(bytes) {
            let batch = self.frames.finish();
            self.frames_out
                .write(&batch)
                .inspect_err(|_| self.broken = true)?;
        }
        Ok(n)
    }

    /// The row of the stack `id` in the stack table, adding it, with the frame
    /// rows `frames`, if new. Call it only for the stack of the sample that is
    /// pushed next: that keeps the numbers in the order of first use.
    pub(super) fn intern_stack(&mut self, id: [u8; 16], frames: &[u32]) -> Result<u32> {
        if let Some(&n) = self.stack_rows.get(&id) {
            return Ok(n);
        }
        if self.stacks() >= self.max_stacks {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} stacks",
                self.max_stacks
            )));
        }
        let n = u32::try_from(self.stack_rows.len())
            .map_err(|_| Error::invalid_argument("a profile part holds under 2^32 stacks"))?;
        self.stack_rows.insert(id, n);
        self.stacks.id.append_value(id).expect("an id is 16 bytes");
        self.stacks.frames.values().append_slice(frames);
        self.stacks.frames.append(true);
        if self
            .stacks_out
            .row(STACK_BASE_BYTES + 4 * frames.len() as u64)
        {
            let batch = self.stacks.finish();
            self.stacks_out
                .write(&batch)
                .inspect_err(|_| self.broken = true)?;
        }
        Ok(n)
    }

    /// Appends one sample whose stack is row `stack`.
    pub(super) fn push(&mut self, s: &Sample<'_>, stack: u32) -> Result<()> {
        self.check_usable()?;
        self.check_key(self.last_key(), s.key)?;
        if self.rows >= self.max_samples {
            return Err(Error::invalid_argument(format!(
                "a profile part holds at most {} samples",
                self.max_samples
            )));
        }
        let new_run = self.entry.as_ref().is_none_or(|e| {
            e.identity()
                != ProfileSortKey {
                    time_ns: 0,
                    ..s.key
                }
        });
        if new_run {
            self.close_entry().inspect_err(|_| self.broken = true)?;
            self.entry = Some(ProfileEntry {
                service_name: s.key.service_name.map(str::to_string),
                sample_type: s.key.sample_type.to_string(),
                sample_unit: s.key.sample_unit.to_string(),
                period_type: s.key.period_type.to_string(),
                period_unit: s.key.period_unit.to_string(),
                period: s.key.period,
                first_row: self.rows,
                min_time_ns: s.key.time_ns,
                max_time_ns: s.key.time_ns,
                min_start_ns: s.profile_start_ns,
                max_duration_ns: s.duration_ns,
                times: 1,
                ..ProfileEntry::default()
            });
        }
        let e = self.entry.as_mut().expect("a run is open");
        e.rows += 1;
        e.sum += i128::from(s.value);
        // Saturating: a merge without `verify` carries what its input says.
        e.observations = e.observations.saturating_add(s.observations.unsigned_abs());
        e.times += u64::from(s.key.time_ns != e.max_time_ns);
        e.max_time_ns = s.key.time_ns;
        e.min_start_ns = e.min_start_ns.min(s.profile_start_ns);
        e.max_duration_ns = e.max_duration_ns.max(s.duration_ns);
        self.min_start_ns = self.min_start_ns.min(s.profile_start_ns);
        self.max_time_ns = self.max_time_ns.max(s.key.time_ns);
        self.rows += 1;

        let bytes = self.samples.push(s, stack);
        if self.samples_out.row(bytes) {
            let batch = self.samples.finish();
            self.samples_out
                .write(&batch)
                .inspect_err(|_| self.broken = true)?;
        }
        Ok(())
    }

    fn close_entry(&mut self) -> Result<()> {
        let Some(entry) = self.entry.take() else {
            return Ok(());
        };
        self.entries += 1;
        let key = service_key(entry.service_name.as_deref());
        let mut bytes = Vec::new();
        entry.encode(&mut bytes);
        let mut marker = ENTRY_START;
        for slice in bytes.chunks(ENTRY_SLICE_BYTES) {
            self.directory.record(key, |b| {
                b.push(marker);
                b.extend_from_slice(&(slice.len() as u16).to_le_bytes());
                b.extend_from_slice(slice);
            })?;
            marker = ENTRY_GOES_ON;
        }
        Ok(())
    }

    /// Writes the directory, makes the part durable and moves it to its final
    /// directory, and returns its metadata, with `level` as its compaction
    /// level.
    ///
    /// Fails with [`Error::InvalidArgument`] if no sample was written. On any
    /// failure before the directory is renamed, nothing is left behind, but
    /// the caller must use a new part id for the next attempt. If a step after
    /// the rename fails the part may or may not be durable and the result is
    /// [`Error::Fatal`]: do not reuse the id, restart.
    pub fn finish(mut self, level: u8) -> Result<PartMeta> {
        self.check_usable()?;
        if self.rows == 0 {
            return Err(Error::invalid_argument(
                "a part must contain at least one sample",
            ));
        }
        self.close_entry()?;
        self.directory.close_block()?;
        if self.samples_out.batch_rows > 0 {
            let batch = self.samples.finish();
            self.samples_out.write(&batch)?;
        }
        if self.stacks_out.batch_rows > 0 {
            let batch = self.stacks.finish();
            self.stacks_out.write(&batch)?;
        }
        if self.frames_out.batch_rows > 0 {
            let batch = self.frames.finish();
            self.frames_out.write(&batch)?;
        }
        let tmp = self.dir.tmp_dir().to_path_buf();
        let mut files = [FileChecksum { len: 0, crc32c: 0 }; 3];
        let mut tails = [(0, 0); 3];
        for (i, (out, name)) in [
            (&mut self.samples_out, PROFILE_SAMPLES_FILE),
            (&mut self.stacks_out, PROFILE_STACKS_FILE),
            (&mut self.frames_out, PROFILE_FRAMES_FILE),
        ]
        .into_iter()
        .enumerate()
        {
            let (sum, tail) = out.finish()?;
            files[i] = sum;
            tails[i] = (tail, crc_from(&tmp.join(name), tail, sum.len)?);
        }
        let footer = Footer {
            part_id: self.part_id,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            samples: self.rows,
            stacks: self.stack_rows.len() as u64,
            frames: self.frame_rows.len() as u64,
            entries: self.entries,
            blocks: self.directory.blocks_written(),
            min_start_ns: self.min_start_ns,
            max_time_ns: self.max_time_ns,
            files,
            table_crc: self.directory.table_crc(),
            tails,
        };
        let index_len = self.directory.finish(&footer.encode())?;
        for (name, want) in [
            (PROFILE_SAMPLES_FILE, files[0].len),
            (PROFILE_STACKS_FILE, files[1].len),
            (PROFILE_FRAMES_FILE, files[2].len),
            (PROFILE_INDEX_FILE, index_len),
        ] {
            let on_disk = std::fs::metadata(tmp.join(name))?.len();
            if on_disk != want {
                return Err(Error::other(format!(
                    "{name} has {on_disk} bytes on disk but {want} were written"
                )));
            }
        }
        let files = self.dir.commit(&[
            PROFILE_SAMPLES_FILE,
            PROFILE_STACKS_FILE,
            PROFILE_FRAMES_FILE,
            PROFILE_INDEX_FILE,
        ])?;
        Ok(PartMeta {
            part_id: self.part_id,
            level,
            window_start_ns: self.window_start_ns,
            window_ns: self.window_ns,
            rows: self.rows,
            traces: self.stack_rows.len() as u64,
            min_start_ns: self.min_start_ns,
            max_end_ns: self.max_time_ns,
            files,
            created_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64),
            format_version: PROFILE_FORMAT_VERSION,
            payload: PayloadTotals::default(),
            kind: PartKind::Profiles,
        })
    }
}
