//! The scan of the profile samples, in the buffer table's terms plus the
//! columns made from the frames of a sample's stack.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{Future, poll_fn};
use std::mem::size_of;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use arrow_array::builder::{
    ArrayBuilder, FixedSizeBinaryBuilder, Int64Builder, LargeBinaryDictionaryBuilder, ListBuilder,
    StringBuilder, StringDictionaryBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use nwdb_core::{
    Error, Frame, ProfileColumns, Result, build_id, col, frame_key, frame_label, value_is_additive,
};
use nwdb_segment::{
    PROFILE_LABEL_COLUMNS, ProfileEntry, ProfilePartReader, ServiceFilter, profile_col,
    profile_frame_at,
};

use super::{ScanLimits, column_positions};
use crate::engine::LiveProfilePart;
use crate::query::Snapshot;

/// The most sample rows of one read; a read also ends at about 8 MiB.
const CHUNK_ROWS: u64 = 16_384;
/// Sample rows whose stacks are loaded together.
const STRETCH_ROWS: usize = 1_024;

/// The column names of the scan, in the order of its schema.
const COLUMNS: [&str; 30] = [
    col::TIME_NS,
    col::VALUE,
    "value_kind",
    profile_col::SAMPLE_TYPE,
    profile_col::SAMPLE_UNIT,
    profile_col::PERIOD_TYPE,
    profile_col::PERIOD_UNIT,
    profile_col::PERIOD,
    profile_col::PROFILE_ID,
    profile_col::PROFILE_START_NS,
    profile_col::DURATION_NS,
    col::SERVICE_NAME,
    col::RESOURCE,
    col::SCOPE,
    col::ATTRS,
    profile_col::PROFILE_ATTRS,
    col::TRACE_ID,
    col::SPAN_ID,
    profile_col::STACK_ID,
    col::TIMESTAMPS,
    col::VALUES,
    "function",
    "functions",
    "system_names",
    "files",
    "lines",
    "addresses",
    "mapping_files",
    "build_ids",
    "frame_types",
];

/// One output column being built.
enum Column {
    Int(Int64Builder),
    Text(StringBuilder),
    /// Text that many rows share.
    Shared(StringDictionaryBuilder<Int32Type>),
    /// Bytes that many rows share.
    Blob(LargeBinaryDictionaryBuilder<Int32Type>),
    Id(FixedSizeBinaryBuilder),
    Ints(ListBuilder<Int64Builder>),
    Texts(ListBuilder<StringBuilder>),
}

impl Column {
    fn new(name: &str) -> Self {
        match name {
            col::TIME_NS
            | col::VALUE
            | profile_col::PERIOD
            | profile_col::PROFILE_START_NS
            | profile_col::DURATION_NS => Self::Int(Int64Builder::new()),
            col::SERVICE_NAME => Self::Shared(StringDictionaryBuilder::new()),
            col::RESOURCE | col::SCOPE | col::ATTRS | profile_col::PROFILE_ATTRS => {
                Self::Blob(LargeBinaryDictionaryBuilder::new())
            }
            profile_col::PROFILE_ID | col::TRACE_ID | profile_col::STACK_ID => {
                Self::Id(FixedSizeBinaryBuilder::new(16))
            }
            col::SPAN_ID => Self::Id(FixedSizeBinaryBuilder::new(8)),
            col::TIMESTAMPS | col::VALUES | "lines" => {
                Self::Ints(ListBuilder::new(Int64Builder::new()))
            }
            "functions" | "system_names" | "files" | "addresses" | "mapping_files"
            | "build_ids" | "frame_types" => Self::Texts(ListBuilder::new(StringBuilder::new())),
            _ => Self::Text(StringBuilder::new()),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int(b) => ArrayBuilder::finish(b),
            Self::Text(b) => ArrayBuilder::finish(b),
            Self::Shared(b) => ArrayBuilder::finish(b),
            Self::Blob(b) => ArrayBuilder::finish(b),
            Self::Id(b) => ArrayBuilder::finish(b),
            Self::Ints(b) => ArrayBuilder::finish(b),
            Self::Texts(b) => ArrayBuilder::finish(b),
        }
    }

    /// Appends the row's value of the column `name` and returns about how many
    /// bytes it resolves to.
    fn push(&mut self, name: &str, row: &Row<'_>) -> Result<usize> {
        Ok(match self {
            Self::Int(b) => {
                b.append_value(match name {
                    col::TIME_NS => row.time_ns,
                    col::VALUE => row.value,
                    profile_col::PERIOD => row.period,
                    profile_col::PROFILE_START_NS => row.start_ns,
                    _ => row.duration_ns,
                });
                8
            }
            Self::Text(b) => {
                let text = match name {
                    "value_kind" if value_is_additive(row.sample_type, row.sample_unit) => {
                        "additive"
                    }
                    "value_kind" => "unknown",
                    profile_col::SAMPLE_TYPE => row.sample_type,
                    profile_col::SAMPLE_UNIT => row.sample_unit,
                    profile_col::PERIOD_TYPE => row.period_type,
                    profile_col::PERIOD_UNIT => row.period_unit,
                    _ => row.frames.first().map_or("", |f| &f.function),
                };
                if name == "function" && row.frames.is_empty() {
                    b.append_null();
                } else {
                    b.append_value(text);
                }
                text.len() + 4
            }
            Self::Shared(b) => match row.service {
                Some(s) => {
                    b.append(s).map_err(|e| Error::Other(Box::new(e)))?;
                    s.len() + 4
                }
                None => {
                    b.append_null();
                    4
                }
            },
            Self::Blob(b) => {
                let bytes = match name {
                    col::RESOURCE => row.resource,
                    col::SCOPE => row.scope,
                    col::ATTRS => Some(row.attrs),
                    _ => Some(row.profile_attrs),
                };
                match bytes {
                    Some(v) => {
                        b.append(v).map_err(|e| Error::Other(Box::new(e)))?;
                        v.len() + 4
                    }
                    None => {
                        b.append_null();
                        4
                    }
                }
            }
            Self::Id(b) => {
                let id = match name {
                    profile_col::PROFILE_ID => row.profile_id,
                    col::TRACE_ID => row.trace_id,
                    col::SPAN_ID => row.span_id,
                    _ => Some(&row.stack_id[..]),
                };
                match id {
                    Some(id) => b.append_value(id).map_err(|e| Error::Other(Box::new(e)))?,
                    None => b.append_null(),
                }
                16
            }
            Self::Ints(b) => {
                let n = match name {
                    col::VALUES => {
                        b.values().append_slice(row.values);
                        row.values.len()
                    }
                    col::TIMESTAMPS => {
                        b.values().append_slice(row.timestamps);
                        row.timestamps.len()
                    }
                    _ => {
                        for f in row.frames {
                            b.values().append_value(f.line);
                        }
                        row.frames.len()
                    }
                };
                b.append(true);
                n * 8 + 4
            }
            Self::Texts(b) => {
                let mut bytes = 4;
                for f in row.frames {
                    let text: &str = match name {
                        "functions" => &f.function,
                        "system_names" => &f.system_name,
                        "files" => &f.file,
                        "addresses" => &f.address,
                        "mapping_files" => &f.mapping_file,
                        "build_ids" => &f.build_id,
                        _ => &f.frame_type,
                    };
                    b.values().append_value(text);
                    bytes += text.len() + 4;
                }
                b.append(true);
                bytes
            }
        })
    }
}

/// An empty batch with every column the scan of the profile samples can yield.
///
/// Types: the integers are `Int64`; `service_name` is a dictionary of `Utf8`
/// and `resource`, `scope`, `attrs` and `profile_attrs` are dictionaries of
/// `LargeBinary` (the engine's attribute, resource and scope encodings);
/// `profile_id`, `trace_id` and `stack_id` are `FixedSizeBinary(16)` and
/// `span_id` `FixedSizeBinary(8)`, the first three of them nullable;
/// `timestamps`, `values` and `lines` are lists of `Int64`; `functions`,
/// `system_names`, `files`, `addresses`, `mapping_files`, `build_ids` and
/// `frame_types` are lists of `Utf8`, leaf first and of equal length;
/// `function`, `value_kind` and the type, unit and period type names are
/// `Utf8`. An address is the normalised one as `0x` hex text; a frame without
/// a file, mapping, build id or type, or without an address, has the empty
/// string there; `function` is
/// null for an empty stack.
pub fn profile_scan_empty() -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(
        COLUMNS.map(|name| (name, Column::new(name).finish(), true)),
    )
    .expect("empty columns of one length")
}

/// What a row shows of one frame. A text that no asked column shows is
/// empty. Equal texts are one, whichever frames show them.
struct Shown {
    function: Arc<str>,
    system_name: Arc<str>,
    file: Arc<str>,
    line: i64,
    address: Arc<str>,
    mapping_file: Arc<str>,
    build_id: Arc<str>,
    frame_type: Arc<str>,
}

/// Bytes charged for a distinct text beside its own, and for a frame beside
/// its texts.
const TEXT_BYTES: usize = 64;
const SHOWN_BYTES: usize = size_of::<Shown>() + 48;

/// The frame columns a scan was asked for.
#[derive(Clone, Copy, Default)]
struct Needs {
    label: bool,
    system_name: bool,
    file: bool,
    line: bool,
    address: bool,
    mapping_file: bool,
    build_id: bool,
    frame_type: bool,
}

impl Needs {
    fn new(names: &[&str]) -> Self {
        let has = |n: &str| names.contains(&n);
        Self {
            label: has("function") || has("functions"),
            system_name: has("system_names"),
            file: has("files"),
            line: has("lines"),
            address: has("addresses"),
            mapping_file: has("mapping_files"),
            build_id: has("build_ids"),
            frame_type: has("frame_types"),
        }
    }

    fn any(self) -> bool {
        self.label
            || self.system_name
            || self.file
            || self.line
            || self.address
            || self.mapping_file
            || self.build_id
            || self.frame_type
    }

    /// The columns of `frames.parquet` these need.
    fn projection(self) -> Vec<&'static str> {
        use profile_col as p;
        let mut out = Vec::new();
        for (wanted, columns) in [
            (self.label, &PROFILE_LABEL_COLUMNS[..]),
            (self.system_name, &[p::SYSTEM_NAME]),
            (self.file, &[p::FILE_NAME]),
            (self.line, &[p::LINE]),
            (self.address, &[p::ADDRESS, p::ADDRESS_IS_NORMALISED]),
            (self.mapping_file, &[p::MAPPING_FILE_NAME]),
            (self.build_id, &[p::MAPPING_ATTRS]),
            (self.frame_type, &[p::LOCATION_ATTRS]),
        ] {
            for &c in columns.iter().filter(|_| wanted) {
                if !out.contains(&c) {
                    out.push(c);
                }
            }
        }
        out
    }
}

/// A stack as read: its id and frame numbers.
struct Stack {
    id: [u8; 16],
    frames: Vec<u32>,
}

/// Bytes charged for a stack beside its frame numbers, and for the list of
/// each row's frames.
const STACK_BYTES: usize = 64;

/// The stacks and frames of the part or buffered batch being read, kept while
/// they fit the state limit.
#[derive(Default)]
struct Cache {
    stacks: HashMap<u32, Stack>,
    frames: HashMap<u32, Arc<Shown>>,
    texts: HashSet<Arc<str>>,
    bytes: usize,
}

/// Where stacks and frames come from.
enum Source<'a> {
    Part(&'a ProfilePartReader),
    Buffer(&'a ProfileColumns<'a>),
}

/// Stack and frame rows read from parts, for tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProfileScanReads {
    /// Rows of `stacks.parquet`.
    pub stacks: u64,
    /// Rows of `frames.parquet`.
    pub frames: u64,
}

impl Cache {
    fn clear(&mut self) {
        *self = Self::default();
    }

    fn text(&mut self, text: &str) -> Arc<str> {
        if let Some(t) = self.texts.get(text) {
            return t.clone();
        }
        let t: Arc<str> = Arc::from(text);
        self.bytes += TEXT_BYTES + text.len();
        self.texts.insert(t.clone());
        t
    }

    fn put_frame(&mut self, number: u32, f: &Frame<'_>, needs: Needs) {
        // The key of a frame with nothing but its location attributes is its
        // type, when it has one.
        let typed = needs.frame_type.then(|| {
            frame_key(&Frame {
                location_attrs: f.location_attrs,
                ..Frame::default()
            })
        });
        let frame_type = match typed.as_deref().and_then(<[u8]>::split_first) {
            Some((2, t)) => String::from_utf8_lossy(t).into_owned(),
            _ => String::new(),
        };
        // Address 0 as sent means that there is none; a normalised 0 is a
        // place.
        let address = if needs.address && (f.address != 0 || f.address_is_normalised) {
            format!("0x{:x}", f.address)
        } else {
            String::new()
        };
        let label = if needs.label {
            frame_label(f)
        } else {
            String::new()
        };
        let id = needs
            .build_id
            .then(|| build_id(f.mapping_attrs))
            .flatten()
            .unwrap_or_default();
        let shown = Shown {
            function: self.text(&label),
            system_name: self.text(if needs.system_name { f.system_name } else { "" }),
            file: self.text(if needs.file { f.file_name } else { "" }),
            line: f.line,
            address: self.text(&address),
            mapping_file: self.text(if needs.mapping_file {
                f.mapping_file_name
            } else {
                ""
            }),
            build_id: self.text(&id),
            frame_type: self.text(&frame_type),
        };
        self.bytes += SHOWN_BYTES;
        self.frames.insert(number, Arc::new(shown));
    }

    fn put_stack(&mut self, number: u32, id: [u8; 16], frames: Vec<u32>) {
        self.bytes += STACK_BYTES + 4 * frames.len();
        self.stacks.insert(number, Stack { id, frames });
    }

    /// Makes the stacks numbered `wanted` (ascending, distinct), and their
    /// frames if any frame column is asked for, all present. When they do not
    /// fit beside what earlier rows left, that is dropped and they are read
    /// once more.
    fn load(
        &mut self,
        source: &Source<'_>,
        wanted: &[u32],
        needs: Needs,
        limits: &ScanLimits,
        reads: &mut ProfileScanReads,
    ) -> Result<()> {
        let older = !self.stacks.is_empty();
        let Some(mut over) = self.fill(source, wanted, needs, limits, reads)? else {
            return Ok(());
        };
        if older {
            self.clear();
            match self.fill(source, wanted, needs, limits, reads)? {
                None => return Ok(()),
                Some(bytes) => over = bytes,
            }
        }
        limits.check_state(over)
    }

    /// Reads what is missing, a slice at a time. Stops with the bytes it would
    /// take as soon as they pass the limit.
    fn fill(
        &mut self,
        source: &Source<'_>,
        wanted: &[u32],
        needs: Needs,
        limits: &ScanLimits,
        reads: &mut ProfileScanReads,
    ) -> Result<Option<usize>> {
        let over = |bytes: usize| (bytes > limits.state_bytes).then_some(bytes);
        let missing: Vec<u32> = wanted
            .iter()
            .copied()
            .filter(|s| !self.stacks.contains_key(s))
            .collect();
        match source {
            Source::Part(reader) if !missing.is_empty() => {
                if missing
                    .last()
                    .is_some_and(|&s| u64::from(s) >= reader.stack_count())
                {
                    return Err(Error::corrupt(
                        "a sample names a stack its part does not have",
                    ));
                }
                let mut at = missing.iter();
                for b in reader.stack_slices(&missing, None)? {
                    limits.check_stop()?;
                    let b = b?;
                    let slice = b.get_array_memory_size();
                    if let Some(bytes) = over(self.bytes + slice) {
                        return Ok(Some(bytes));
                    }
                    let ids = b.column(0).as_fixed_size_binary();
                    let lists = b.column(1).as_list::<i32>();
                    for row in 0..b.num_rows() {
                        let &number = at.next().ok_or_else(short_read)?;
                        let mut id = [0; 16];
                        id.copy_from_slice(ids.value(row));
                        let list = lists.value(row);
                        let members = list.as_primitive::<UInt32Type>().values().to_vec();
                        self.put_stack(number, id, members);
                        reads.stacks += 1;
                        if let Some(bytes) = over(self.bytes + slice) {
                            return Ok(Some(bytes));
                        }
                    }
                }
                if at.next().is_some() {
                    return Err(short_read());
                }
            }
            Source::Part(_) => {}
            Source::Buffer(cols) => {
                for &number in &missing {
                    let key = number as usize;
                    let members = cols.stack_frames(key).iter().map(|&f| f as u32).collect();
                    self.put_stack(number, cols.stack_id(key), members);
                    if let Some(bytes) = over(self.bytes) {
                        return Ok(Some(bytes));
                    }
                }
            }
        }
        if !needs.any() {
            return Ok(None);
        }
        let mut missing: Vec<u32> = wanted
            .iter()
            .flat_map(|s| self.stacks[s].frames.iter().copied())
            .filter(|f| !self.frames.contains_key(f))
            .collect();
        missing.sort_unstable();
        missing.dedup();
        if missing.is_empty() {
            return Ok(None);
        }
        match source {
            Source::Part(reader) => {
                if missing
                    .last()
                    .is_some_and(|&f| u64::from(f) >= reader.frame_count())
                {
                    return Err(Error::corrupt(
                        "a stack names a frame its part does not have",
                    ));
                }
                let mut at = missing.iter();
                for b in reader.frame_slices(&missing, Some(&needs.projection()))? {
                    limits.check_stop()?;
                    let b = b?;
                    let slice = b.get_array_memory_size();
                    if let Some(bytes) = over(self.bytes + slice) {
                        return Ok(Some(bytes));
                    }
                    for row in 0..b.num_rows() {
                        let &number = at.next().ok_or_else(short_read)?;
                        self.put_frame(number, &profile_frame_at(&b, row), needs);
                        reads.frames += 1;
                        if let Some(bytes) = over(self.bytes + slice) {
                            return Ok(Some(bytes));
                        }
                    }
                }
                if at.next().is_some() {
                    return Err(short_read());
                }
            }
            Source::Buffer(cols) => {
                for number in missing {
                    self.put_frame(number, &cols.frame(number as usize), needs);
                    if let Some(bytes) = over(self.bytes) {
                        return Ok(Some(bytes));
                    }
                }
            }
        }
        Ok(None)
    }

    /// The id of a loaded stack and, if frames were loaded, its frames.
    fn stack(&self, number: u32, frames: bool) -> ([u8; 16], Vec<Arc<Shown>>) {
        let stack = &self.stacks[&number];
        let list = if frames {
            stack
                .frames
                .iter()
                .map(|f| self.frames[f].clone())
                .collect()
        } else {
            Vec::new()
        };
        (stack.id, list)
    }
}

fn short_read() -> Error {
    Error::corrupt("a profile part returned another number of rows than was asked for")
}

/// One sample as the columns take it. A field whose column was not read is
/// empty.
#[derive(Default)]
struct Row<'a> {
    time_ns: i64,
    value: i64,
    sample_type: &'a str,
    sample_unit: &'a str,
    period_type: &'a str,
    period_unit: &'a str,
    period: i64,
    profile_id: Option<&'a [u8]>,
    start_ns: i64,
    duration_ns: i64,
    service: Option<&'a str>,
    resource: Option<&'a [u8]>,
    scope: Option<&'a [u8]>,
    attrs: &'a [u8],
    profile_attrs: &'a [u8],
    trace_id: Option<&'a [u8]>,
    span_id: Option<&'a [u8]>,
    stack_id: [u8; 16],
    timestamps: &'a [i64],
    values: &'a [i64],
    frames: &'a [Arc<Shown>],
}

fn int(batch: &RecordBatch, name: &str, row: usize) -> i64 {
    batch
        .column_by_name(name)
        .map_or(0, |c| c.as_primitive::<Int64Type>().value(row))
}

fn ints<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> &'a [i64] {
    let Some(c) = batch.column_by_name(name) else {
        return &[];
    };
    let list = c.as_list::<i32>();
    let offsets = list.value_offsets();
    let values = list.values().as_primitive::<Int64Type>().values();
    &values[offsets[row] as usize..offsets[row + 1] as usize]
}

fn id<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> Option<&'a [u8]> {
    let c = batch.column_by_name(name)?.as_fixed_size_binary();
    c.is_valid(row).then(|| c.value(row))
}

fn blob<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> Result<Option<&'a [u8]>> {
    let Some(c) = batch.column_by_name(name) else {
        return Ok(None);
    };
    let d = c.as_dictionary::<Int32Type>();
    if d.is_null(row) {
        return Ok(None);
    }
    let values = d.values().as_binary::<i64>();
    match d.key(row) {
        Some(k) if k < values.len() => Ok(Some(values.value(k))),
        _ => Err(Error::corrupt("a dictionary key is outside its dictionary")),
    }
}

/// The sample batches of one read of a part that are not yet rows.
#[derive(Default)]
struct Run {
    batches: VecDeque<RecordBatch>,
    /// The next row of the first batch.
    next: usize,
    /// How many of the batches have their stacks loaded.
    loaded: usize,
}

/// The stack numbers of a batch of samples.
fn stack_numbers(batch: &RecordBatch) -> Result<&[u32]> {
    let column = batch
        .column_by_name(col::STACK)
        .ok_or_else(|| Error::corrupt("a profile part without a stack column"))?;
    Ok(column.as_primitive::<UInt32Type>().values())
}

/// The directory entries of one part, one at a time, for a scan that lives
/// longer than a borrow of the part: an async block owns the part and the
/// iterator that borrows it, and gives one entry each time it is polled.
struct Entries {
    walk: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    slot: Arc<Mutex<Option<Result<ProfileEntry>>>>,
}

impl Entries {
    fn new(live: Arc<LiveProfilePart>, service: Option<String>) -> Self {
        let slot = Arc::new(Mutex::new(None));
        let out = Arc::clone(&slot);
        let walk = async move {
            let filter = service
                .as_deref()
                .map_or(ServiceFilter::All, ServiceFilter::Named);
            for entry in live.reader.entries(filter) {
                let mut entry = Some(entry);
                poll_fn(|_| match entry.take() {
                    Some(e) => {
                        *out.lock().unwrap_or_else(PoisonError::into_inner) = Some(e);
                        Poll::Pending
                    }
                    None => Poll::Ready(()),
                })
                .await;
            }
        };
        Self {
            walk: Some(Box::pin(walk)),
            slot,
        }
    }

    fn next(&mut self) -> Option<Result<ProfileEntry>> {
        let walk = self.walk.as_mut()?;
        let mut context = Context::from_waker(Waker::noop());
        if walk.as_mut().poll(&mut context).is_ready() {
            self.walk = None;
        }
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

/// The iterator of [`Snapshot::scan_profile_samples`].
pub struct ProfileScan {
    snap: Snapshot,
    buffers: Vec<Arc<RecordBatch>>,
    from: i64,
    to: i64,
    service: Option<String>,
    sample_type: Option<String>,
    names: Vec<&'static str>,
    columns: Vec<Column>,
    /// The empty batch of the asked columns.
    template: RecordBatch,
    /// Columns read from the samples of a part.
    read: Vec<&'static str>,
    want_stacks: bool,
    needs: Needs,
    limits: ScanLimits,
    /// `state_bytes` as given; `limits` holds what the entry in hand leaves.
    state_bytes: usize,
    part: usize,
    /// The directory of the current part, as far as it is read.
    walk: Option<Entries>,
    /// The entry whose run is being read.
    entry: Option<ProfileEntry>,
    /// Rows of the current entry already read.
    done_rows: u64,
    run: Run,
    batch: usize,
    batch_row: usize,
    cache: Cache,
    reads: ProfileScanReads,
    rows: usize,
    bytes: usize,
    done: bool,
}

impl Snapshot {
    /// Every profile sample, as batches of the columns `columns`, which are
    /// names of [`profile_scan_empty`]; an unknown or repeated name is
    /// [`Error::InvalidArgument`], an empty list is allowed. Samples of parts
    /// come first, then those of the buffer; no other order is promised.
    ///
    /// **Pushdown.** `from_ns..=to_ns` (both ends inclusive), `service` and
    /// `sample_type` are hints: every sample that matches is returned and
    /// others may be. Runs of a part that cannot match are not read.
    ///
    /// **Cost.** Only the asked columns of the samples are read. The stacks of
    /// a part are read only if `stack_id` or a column made from the frames is
    /// asked for, and the frames only for the latter.
    ///
    /// **Size and limits.** A batch holds at most the rows of the engine's
    /// `batch_limits` and ends with the row that reaches its byte bound,
    /// counting every shared value and frame at each row that shows it. The
    /// stacks and frames kept between rows are charged to
    /// `limits.state_bytes` and dropped when they would pass it; if one read
    /// alone passes it the scan fails with [`Error::InvalidArgument`].
    /// The directory of a part is read a block at a time as the runs are
    /// reached, with a service named only the blocks that can hold it; the
    /// names of the entry in hand count against `limits.state_bytes`.
    /// `limits.stop` is checked before every entry and read and between the
    /// slices that stacks and frames are read in. After an error, damage in a
    /// directory block included, the iterator ends.
    pub fn scan_profile_samples(
        self,
        from_ns: i64,
        to_ns: i64,
        service: Option<&str>,
        sample_type: Option<&str>,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<ProfileScan> {
        let positions = column_positions(columns, |n| COLUMNS.iter().position(|c| *c == n))?;
        let names: Vec<&'static str> = positions.iter().map(|&p| COLUMNS[p]).collect();
        let template = profile_scan_empty()
            .project(&positions)
            .map_err(|e| Error::Other(Box::new(e)))?;
        let needs = Needs::new(&names);
        let want_stacks = needs.any() || names.contains(&profile_col::STACK_ID);
        let mut read = vec![col::TIME_NS];
        for &n in &names {
            match n {
                col::VALUE
                | profile_col::PROFILE_ID
                | profile_col::PROFILE_START_NS
                | profile_col::DURATION_NS
                | col::RESOURCE
                | col::SCOPE
                | col::ATTRS
                | profile_col::PROFILE_ATTRS
                | col::TRACE_ID
                | col::SPAN_ID
                | col::VALUES
                | col::TIMESTAMPS => read.push(n),
                _ => {}
            }
        }
        if want_stacks {
            read.push(col::STACK);
        }
        Ok(ProfileScan {
            buffers: self.buffered_profile_batches(),
            snap: self,
            from: from_ns,
            to: to_ns,
            service: service.map(String::from),
            sample_type: sample_type.map(String::from),
            columns: names.iter().map(|n| Column::new(n)).collect(),
            names,
            template,
            read,
            want_stacks,
            needs,
            part: 0,
            walk: None,
            entry: None,
            state_bytes: limits.state_bytes,
            limits,
            done_rows: 0,
            run: Run::default(),
            batch: 0,
            batch_row: 0,
            cache: Cache::default(),
            reads: ProfileScanReads::default(),
            rows: 0,
            bytes: 0,
            done: from_ns > to_ns,
        })
    }
}

impl ProfileScan {
    /// Stack and frame rows read from parts so far.
    #[doc(hidden)]
    pub fn reads(&self) -> ProfileScanReads {
        self.reads
    }

    fn full(&self) -> bool {
        self.rows >= self.snap.limits.max_rows || self.bytes >= self.snap.limits.max_bytes
    }

    /// Takes rows of the parts until the batch is full; false when the parts
    /// are used up.
    fn part_rows(&mut self) -> Result<bool> {
        while !self.full() {
            let Some(live) = self.snap.vis.profile_parts.get(self.part) else {
                return Ok(false);
            };
            if self.entry.is_none() {
                self.limits.check_stop()?;
                let walk = self
                    .walk
                    .get_or_insert_with(|| Entries::new(Arc::clone(live), self.service.clone()));
                let Some(e) = walk.next() else {
                    self.walk = None;
                    self.part += 1;
                    self.cache.clear();
                    continue;
                };
                let e = e?;
                // Its names are held while its run is read.
                let held = e.service_name.as_deref().map_or(0, str::len)
                    + e.sample_type.len()
                    + e.sample_unit.len()
                    + e.period_type.len()
                    + e.period_unit.len();
                self.limits.state_bytes = self.state_bytes;
                self.limits.check_state(held)?;
                self.limits.state_bytes -= held;
                self.entry = Some(e);
            }
            let Some(e) = self.entry.clone() else {
                continue;
            };
            if self.run.batches.is_empty() {
                let meets = e.max_time_ns >= self.from
                    && e.min_time_ns <= self.to
                    && self
                        .service
                        .as_deref()
                        .is_none_or(|s| e.service_name.as_deref() == Some(s))
                    && self
                        .sample_type
                        .as_deref()
                        .is_none_or(|t| *e.sample_type == *t);
                if !meets || self.done_rows == e.rows {
                    self.entry = None;
                    self.done_rows = 0;
                    continue;
                }
                self.limits.check_stop()?;
                let rows = e.first_row + self.done_rows..e.first_row + e.rows;
                // All that one read returns is used, so that a page is decoded
                // again only where one read ends and the next begins.
                let batches = live
                    .reader
                    .sample_chunks(rows, CHUNK_ROWS, Some(&self.read))
                    .next()
                    .ok_or_else(short_read)??;
                for batch in batches.into_iter().filter(|b| b.num_rows() > 0) {
                    self.done_rows += batch.num_rows() as u64;
                    self.run.batches.push_back(batch);
                }
                if self.run.batches.is_empty() {
                    return Err(short_read());
                }
            }
            if self.want_stacks && self.run.loaded == 0 {
                let (mut wanted, mut rows, mut first) = (Vec::new(), 0, self.run.next);
                for batch in &self.run.batches {
                    if rows >= STRETCH_ROWS {
                        break;
                    }
                    let numbers = stack_numbers(batch)?;
                    for (row, &number) in numbers.iter().enumerate().skip(first) {
                        let t = int(batch, col::TIME_NS, row);
                        if (self.from..=self.to).contains(&t) {
                            wanted.push(number);
                        }
                    }
                    rows += numbers.len() - first;
                    first = 0;
                    self.run.loaded += 1;
                }
                wanted.sort_unstable();
                wanted.dedup();
                if !wanted.is_empty() {
                    self.cache.load(
                        &Source::Part(&live.reader),
                        &wanted,
                        self.needs,
                        &self.limits,
                        &mut self.reads,
                    )?;
                }
            }
            let batch = self.run.batches[0].clone();
            while self.run.next < batch.num_rows()
                && self.rows < self.snap.limits.max_rows
                && self.bytes < self.snap.limits.max_bytes
            {
                let row = self.run.next;
                self.run.next += 1;
                let time_ns = int(&batch, col::TIME_NS, row);
                if time_ns < self.from {
                    continue;
                }
                if time_ns > self.to {
                    // The rows of a run ascend by time.
                    self.run = Run::default();
                    self.done_rows = e.rows;
                    break;
                }
                let (stack_id, frames) = if self.want_stacks {
                    self.cache
                        .stack(stack_numbers(&batch)?[row], self.needs.any())
                } else {
                    Default::default()
                };
                let bytes = push(
                    &self.names,
                    &mut self.columns,
                    &part_row(&batch, &e, row, time_ns, stack_id, &frames)?,
                )?;
                self.bytes += bytes;
                self.rows += 1;
            }
            if !self.run.batches.is_empty() && self.run.next == batch.num_rows() {
                self.run.batches.pop_front();
                self.run.next = 0;
                self.run.loaded = self.run.loaded.saturating_sub(1);
            }
        }
        Ok(true)
    }

    fn buffer_rows(&mut self) -> Result<()> {
        while !self.full() {
            let Some(batch) = self.buffers.get(self.batch).cloned() else {
                return Ok(());
            };
            self.limits.check_stop()?;
            self.limits.state_bytes = self.state_bytes;
            let cols = ProfileColumns::try_new(&batch)?;
            while self.batch_row < cols.len() && !self.full() {
                let row = self.batch_row;
                self.batch_row += 1;
                let time_ns = cols.time_ns(row);
                let origin = cols.origin(row);
                if time_ns < self.from
                    || time_ns > self.to
                    || self
                        .service
                        .as_deref()
                        .is_some_and(|s| origin.service_name != Some(s))
                {
                    continue;
                }
                let p = cols.profile(cols.profile_key(row));
                if self
                    .sample_type
                    .as_deref()
                    .is_some_and(|t| p.sample_type != t)
                {
                    continue;
                }
                let (stack_id, frames) = if self.want_stacks {
                    let number = cols.stack_key(row) as u32;
                    self.cache.load(
                        &Source::Buffer(&cols),
                        &[number],
                        self.needs,
                        &self.limits,
                        &mut self.reads,
                    )?;
                    self.cache.stack(number, self.needs.any())
                } else {
                    Default::default()
                };
                let link = cols.link(row).unwrap_or_default();
                let (values, timestamps) = (cols.values(row), cols.timestamps(row));
                let bytes = push(
                    &self.names,
                    &mut self.columns,
                    &Row {
                        time_ns,
                        value: cols.value(row),
                        sample_type: p.sample_type,
                        sample_unit: p.sample_unit,
                        period_type: p.period_type,
                        period_unit: p.period_unit,
                        period: p.period,
                        profile_id: p.profile_id.as_ref().map(|i| &i[..]),
                        start_ns: p.profile_start_ns,
                        duration_ns: p.duration_ns,
                        service: origin.service_name,
                        resource: origin.resource,
                        scope: origin.scope,
                        attrs: cols.attrs(cols.attrs_key(row)),
                        profile_attrs: p.attrs,
                        trace_id: link.trace_id.as_ref().map(|i| &i.0[..]),
                        span_id: link.span_id.as_ref().map(|i| &i.0[..]),
                        stack_id,
                        timestamps,
                        values,
                        frames: &frames,
                    },
                )?;
                self.bytes += bytes;
                self.rows += 1;
            }
            if self.batch_row == cols.len() {
                self.batch += 1;
                self.batch_row = 0;
                self.cache.clear();
            }
        }
        Ok(())
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        self.limits.check_stop()?;
        if !self.part_rows()? {
            self.buffer_rows()?;
        }
        if self.rows == 0 {
            return Ok(None);
        }
        let columns: Vec<ArrayRef> = self.columns.iter_mut().map(Column::finish).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        self.rows = 0;
        self.bytes = 0;
        RecordBatch::try_new_with_options(self.template.schema(), columns, &options)
            .map(Some)
            .map_err(|e| Error::Other(Box::new(e)))
    }
}

fn push(names: &[&str], columns: &mut [Column], row: &Row<'_>) -> Result<usize> {
    let mut bytes = 0;
    for (name, column) in names.iter().zip(columns) {
        bytes += column.push(name, row)?;
    }
    Ok(bytes)
}

fn part_row<'a>(
    batch: &'a RecordBatch,
    e: &'a ProfileEntry,
    row: usize,
    time_ns: i64,
    stack_id: [u8; 16],
    frames: &'a [Arc<Shown>],
) -> Result<Row<'a>> {
    let values = ints(batch, col::VALUES, row);
    let timestamps = ints(batch, col::TIMESTAMPS, row);
    Ok(Row {
        time_ns,
        value: int(batch, col::VALUE, row),
        sample_type: &e.sample_type,
        sample_unit: &e.sample_unit,
        period_type: &e.period_type,
        period_unit: &e.period_unit,
        period: e.period,
        profile_id: id(batch, profile_col::PROFILE_ID, row),
        start_ns: int(batch, profile_col::PROFILE_START_NS, row),
        duration_ns: int(batch, profile_col::DURATION_NS, row),
        service: e.service_name.as_deref(),
        resource: blob(batch, col::RESOURCE, row)?,
        scope: blob(batch, col::SCOPE, row)?,
        attrs: blob(batch, col::ATTRS, row)?.unwrap_or_default(),
        profile_attrs: blob(batch, profile_col::PROFILE_ATTRS, row)?.unwrap_or_default(),
        trace_id: id(batch, col::TRACE_ID, row),
        span_id: id(batch, col::SPAN_ID, row),
        stack_id,
        timestamps,
        values,
        frames,
    })
}

impl Iterator for ProfileScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let out = self.next_batch().transpose();
        if !matches!(out, Some(Ok(_))) {
            self.done = true;
        }
        out
    }
}
