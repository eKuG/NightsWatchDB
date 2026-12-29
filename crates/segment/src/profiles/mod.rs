//! The profile part: the samples of one profile window, in the files of a part
//! with three Parquet tables (one row per sample, per distinct stack and per
//! distinct frame) and a directory with one entry for each run of equal
//! `(service_name, sample type, sample unit, period type, period unit,
//! period)` in the samples. This module holds the schemas, the sort order and
//! the cuts of a flush, the directory record and the footer. The format is
//! described in the crate's `README.md`.
//!
//! A sample names its stack by row number in `stacks.parquet`, a stack names
//! its frames by row number in `frames.parquet`. Stacks are numbered in the
//! order the sorted samples first use them, frames in the order the stacks
//! first use them. The writer builds the tables that way, `verify` checks it
//! and the merge relies on it: it reads each input's stacks and frames once,
//! front to back.

mod merge;
mod reader;
mod writer;

pub use merge::merge_profile_parts;
#[doc(hidden)]
pub use merge::merge_profile_parts_capped;
pub use reader::{ProfileEntries, ProfilePartReader};
pub use writer::ProfilePartWriter;

use crate::blocks::Key;
use crate::blocks::{i64_at, u32_at, u64_at};
use crate::index::FileChecksum;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use nwdb_core::{
    Error, Frame, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS,
    ProfileColumns, Result, col, frame_id, window_start,
};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

/// Version of the profile part format, recorded in `PartMeta::format_version`
/// of a profile part and in the footer of `profiles.idx`.
pub const PROFILE_FORMAT_VERSION: u32 = 1;
/// File name of the samples inside a profile part directory.
pub const PROFILE_SAMPLES_FILE: &str = "samples.parquet";
/// File name of the distinct stacks of a profile part.
pub const PROFILE_STACKS_FILE: &str = "stacks.parquet";
/// File name of the distinct frames of a profile part.
pub const PROFILE_FRAMES_FILE: &str = "frames.parquet";
/// File name of the directory of a profile part: directory blocks, block table
/// and the footer that binds the other files.
pub const PROFILE_INDEX_FILE: &str = "profiles.idx";

pub(crate) const MAGIC: &[u8; 4] = b"NWPF";
pub(crate) const FOOTER_BYTES: usize = 168;
/// Bytes of the footer at the end of `profiles.idx`.
pub const PROFILE_INDEX_FOOTER_BYTES: usize = FOOTER_BYTES;
/// A directory entry is written to the block layer in slices of at most this
/// many bytes, so that a long service name cannot pass the block bound.
pub(crate) const ENTRY_SLICE_BYTES: usize = 8 * 1024;
/// Marker of the record that holds the first slice of an entry, and of one
/// that goes on with it.
pub(crate) const ENTRY_START: u8 = 0;
pub(crate) const ENTRY_GOES_ON: u8 = 1;
/// Marker and `u16` length in front of each slice.
pub(crate) const SLICE_HEADER_BYTES: usize = 3;
/// The most bytes of one directory entry: far above what a service name of
/// 64 KiB and types and units of 1 KiB take.
pub(crate) const MAX_ENTRY_BYTES: usize = 1 << 20;

/// Which entries of a directory to read. A service of no name and one named
/// `""` are different, and the first of the two sorts before the second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceFilter<'a> {
    /// Every entry.
    All,
    /// The entries of exactly this `service_name`.
    Named(&'a str),
    /// The entries of samples with no `service_name`.
    Unnamed,
}

/// The key of a directory record: the start of the service name. No name and
/// `""` share it.
pub(crate) fn service_key(service: Option<&str>) -> Key {
    let name = service.unwrap_or("").as_bytes();
    let mut key = [0u8; 16];
    let n = name.len().min(16);
    key[..n].copy_from_slice(&name[..n]);
    key
}

// Magic and version, part id and window, five counts, two times, three files
// of 12 bytes, the table checksum, three tails of 12 bytes and the footer's
// own checksum.
const _: () = assert!(8 + 3 * 8 + 5 * 8 + 2 * 8 + 3 * 12 + 4 + 3 * 12 + 4 == FOOTER_BYTES);

/// Names of the columns of a profile part that no table in `nwdb_core::col`
/// names.
pub mod profile_col {
    /// Sample type name.
    pub const SAMPLE_TYPE: &str = "sample_type";
    /// Sample type unit.
    pub const SAMPLE_UNIT: &str = "sample_unit";
    /// Period type name.
    pub const PERIOD_TYPE: &str = "period_type";
    /// Period type unit.
    pub const PERIOD_UNIT: &str = "period_unit";
    /// Events between two samples.
    pub const PERIOD: &str = "period";
    /// Profile id, null for none.
    pub const PROFILE_ID: &str = "profile_id";
    /// Start of collection.
    pub const PROFILE_START_NS: &str = "profile_start_ns";
    /// Length of collection.
    pub const DURATION_NS: &str = "duration_ns";
    /// Attributes of the profile.
    pub const PROFILE_ATTRS: &str = "profile_attrs";
    /// The number of timestamps of a sample, or of values when it has none.
    pub const OBSERVATIONS: &str = "observations";
    /// Identity of a stack.
    pub const STACK_ID: &str = "stack_id";
    /// Frame row numbers of a stack, leaf first.
    pub const FRAMES: &str = "frames";
    /// Identity of a frame.
    pub const FRAME_ID: &str = "frame_id";
    /// Function name.
    pub const FUNCTION_NAME: &str = "function_name";
    /// System name of the function.
    pub const SYSTEM_NAME: &str = "system_name";
    /// Source file.
    pub const FILE_NAME: &str = "file_name";
    /// Line on which the function starts.
    pub const START_LINE: &str = "start_line";
    /// Source line.
    pub const LINE: &str = "line";
    /// Source column.
    pub const COLUMN: &str = "column";
    /// True for an inlined line.
    pub const INLINED: &str = "inlined";
    /// File name of the mapping.
    pub const MAPPING_FILE_NAME: &str = "mapping_file_name";
    /// Attributes of the mapping.
    pub const MAPPING_ATTRS: &str = "mapping_attrs";
    /// Whether `address` is normalised.
    pub const ADDRESS_IS_NORMALISED: &str = "address_is_normalised";
    /// The address that identifies the frame.
    pub const ADDRESS: &str = "address";
    /// Attributes of the location.
    pub const LOCATION_ATTRS: &str = "location_attrs";
    /// The address as sent.
    pub const RAW_ADDRESS: &str = "raw_address";
    /// Start of the mapping in memory.
    pub const MEMORY_START: &str = "memory_start";
    /// End of the mapping in memory.
    pub const MEMORY_LIMIT: &str = "memory_limit";
    /// Offset of the mapping in its file.
    pub const FILE_OFFSET: &str = "file_offset";
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, false)))
}

fn dict_of(value: DataType) -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(value))
}

fn schema(cache: &'static OnceLock<SchemaRef>, fields: impl FnOnce() -> Vec<Field>) -> SchemaRef {
    cache
        .get_or_init(|| Arc::new(Schema::new(fields())))
        .clone()
}

/// The schema of `samples.parquet`.
pub fn profile_samples_schema() -> SchemaRef {
    static S: OnceLock<SchemaRef> = OnceLock::new();
    schema(&S, || {
        use DataType::*;
        use profile_col as p;
        let f = Field::new;
        vec![
            f(col::SERVICE_NAME, dict_of(Utf8), true),
            f(col::SCOPE_NAME, dict_of(Utf8), true),
            f(col::SCOPE_VERSION, dict_of(Utf8), true),
            f(col::RESOURCE_SCHEMA_URL, dict_of(Utf8), true),
            f(col::SCOPE_SCHEMA_URL, dict_of(Utf8), true),
            f(col::RESOURCE, dict_of(LargeBinary), true),
            f(col::SCOPE, dict_of(LargeBinary), true),
            f(p::SAMPLE_TYPE, dict_of(Utf8), false),
            f(p::SAMPLE_UNIT, dict_of(Utf8), false),
            f(p::PERIOD_TYPE, dict_of(Utf8), false),
            f(p::PERIOD_UNIT, dict_of(Utf8), false),
            f(p::PERIOD, Int64, false),
            f(p::PROFILE_ID, FixedSizeBinary(16), true),
            f(p::PROFILE_START_NS, Int64, false),
            f(p::DURATION_NS, Int64, false),
            f(p::PROFILE_ATTRS, dict_of(LargeBinary), false),
            f(col::DROPPED_ATTRIBUTES_COUNT, UInt32, false),
            f(col::TIME_NS, Int64, false),
            f(col::VALUE, Int64, false),
            f(profile_col::OBSERVATIONS, Int64, false),
            f(col::VALUES, list_of(Int64), false),
            f(col::TIMESTAMPS, list_of(Int64), false),
            f(col::ATTRS, dict_of(LargeBinary), false),
            f(col::TRACE_ID, FixedSizeBinary(16), true),
            f(col::SPAN_ID, FixedSizeBinary(8), true),
            f(col::STACK, UInt32, false),
        ]
    })
}

/// The schema of `stacks.parquet`.
pub fn profile_stacks_schema() -> SchemaRef {
    static S: OnceLock<SchemaRef> = OnceLock::new();
    schema(&S, || {
        vec![
            Field::new(profile_col::STACK_ID, DataType::FixedSizeBinary(16), false),
            Field::new(profile_col::FRAMES, list_of(DataType::UInt32), false),
        ]
    })
}

/// The schema of `frames.parquet`: the frame id and one column for each field
/// of [`Frame`].
pub fn profile_frames_schema() -> SchemaRef {
    static S: OnceLock<SchemaRef> = OnceLock::new();
    schema(&S, || {
        use DataType::*;
        use profile_col as p;
        let f = |name, t| Field::new(name, t, false);
        vec![
            f(p::FRAME_ID, FixedSizeBinary(16)),
            f(p::FUNCTION_NAME, Utf8),
            f(p::SYSTEM_NAME, Utf8),
            f(p::FILE_NAME, Utf8),
            f(p::START_LINE, Int64),
            f(p::LINE, Int64),
            f(p::COLUMN, Int64),
            f(p::INLINED, Boolean),
            f(p::MAPPING_FILE_NAME, Utf8),
            f(p::MAPPING_ATTRS, LargeBinary),
            f(p::ADDRESS_IS_NORMALISED, Boolean),
            f(p::ADDRESS, UInt64),
            f(p::LOCATION_ATTRS, LargeBinary),
            f(p::RAW_ADDRESS, UInt64),
            f(p::MEMORY_START, UInt64),
            f(p::MEMORY_LIMIT, UInt64),
            f(p::FILE_OFFSET, UInt64),
        ]
    })
}

/// The columns of `frames.parquet` that `frame_label` and `frame_key` look at:
/// the projection for a read that names frames or merges them.
pub const PROFILE_LABEL_COLUMNS: [&str; 7] = [
    profile_col::FUNCTION_NAME,
    profile_col::SYSTEM_NAME,
    profile_col::MAPPING_FILE_NAME,
    profile_col::MAPPING_ATTRS,
    profile_col::ADDRESS_IS_NORMALISED,
    profile_col::ADDRESS,
    profile_col::LOCATION_ATTRS,
];

/// The frame in row `row` of a batch of `frames.parquet`. A column the batch
/// does not have (it was not asked for) reads as empty, zero or false, so a
/// caller that projects must ask for every column its use looks at; for
/// `frame_label` and `frame_key` those are [`PROFILE_LABEL_COLUMNS`].
///
/// # Panics
///
/// Panics if `row` is not a row of the batch, or a column has another type
/// than in [`profile_frames_schema`].
pub fn profile_frame_at(batch: &RecordBatch, row: usize) -> Frame<'_> {
    use profile_col as p;
    let column = |name| batch.column_by_name(name);
    let text = |name| column(name).map_or("", |c| c.as_string::<i32>().value(row));
    let bytes = |name| column(name).map_or(&[][..], |c| c.as_binary::<i64>().value(row));
    let int = |name| column(name).map_or(0, |c| c.as_primitive::<Int64Type>().value(row));
    let word = |name| column(name).map_or(0, |c| c.as_primitive::<UInt64Type>().value(row));
    let flag = |name| column(name).is_some_and(|c| c.as_boolean().value(row));
    Frame {
        function_name: text(p::FUNCTION_NAME),
        system_name: text(p::SYSTEM_NAME),
        file_name: text(p::FILE_NAME),
        start_line: int(p::START_LINE),
        line: int(p::LINE),
        column: int(p::COLUMN),
        inlined: flag(p::INLINED),
        mapping_file_name: text(p::MAPPING_FILE_NAME),
        mapping_attrs: bytes(p::MAPPING_ATTRS),
        address_is_normalised: flag(p::ADDRESS_IS_NORMALISED),
        address: word(p::ADDRESS),
        location_attrs: bytes(p::LOCATION_ATTRS),
        raw_address: word(p::RAW_ADDRESS),
        memory_start: word(p::MEMORY_START),
        memory_limit: word(p::MEMORY_LIMIT),
        file_offset: word(p::FILE_OFFSET),
    }
}

/// Refuses a part written with another format version, saying so plainly. A
/// release that changes the format goes on reading this version.
pub fn check_profile_format_version(found: u32) -> Result<()> {
    if found == PROFILE_FORMAT_VERSION {
        return Ok(());
    }
    Err(Error::corrupt(format!(
        "the profile part has format version {found} but this build reads version \
         {PROFILE_FORMAT_VERSION}; {}",
        crate::writer::unread_version(found, PROFILE_FORMAT_VERSION)
    )))
}

/// What orders the samples of a profile part, and what one directory entry
/// covers (all but `time_ns`). The order of the fields is the sort order; a
/// sample without a service name comes before every one with a name, and
/// strings compare by their bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProfileSortKey<'a> {
    /// `service_name`.
    pub service_name: Option<&'a str>,
    /// Sample type name.
    pub sample_type: &'a str,
    /// Sample type unit.
    pub sample_unit: &'a str,
    /// Period type name.
    pub period_type: &'a str,
    /// Period type unit.
    pub period_unit: &'a str,
    /// Events between two samples.
    pub period: i64,
    /// End of the profile's collection.
    pub time_ns: i64,
}

/// The sort key of a row of a buffered batch. Decodes the row's profile
/// record.
///
/// # Panics
///
/// Panics if `row >= cols.len()`.
pub fn profile_sort_key<'a>(cols: &ProfileColumns<'a>, row: usize) -> ProfileSortKey<'a> {
    let p = cols.profile(cols.profile_key(row));
    ProfileSortKey {
        service_name: cols.origin(row).service_name,
        sample_type: p.sample_type,
        sample_unit: p.sample_unit,
        period_type: p.period_type,
        period_unit: p.period_unit,
        period: p.period,
        time_ns: cols.time_ns(row),
    }
}

/// Where a buffered sample is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProfileRowRef {
    /// Index into the batches.
    pub batch: u32,
    /// Row of that batch.
    pub row: u32,
}

/// Every row of `cols` in the order parts are written in: by window of width
/// `window_ns`, then by [`ProfileSortKey`], then by batch and row. This is the
/// order [`profile_cuts`] and [`ProfilePartWriter::write`] take.
///
/// Memory while it runs is about 32 bytes a row and one entry for each
/// distinct key; the result is 8 bytes a row.
pub fn sorted_profile_rows(cols: &[ProfileColumns<'_>], window_ns: i64) -> Vec<ProfileRowRef> {
    // Number the distinct keys (without the time) as they come, then rank
    // them, so that rows sort by integers.
    let mut numbers: HashMap<ProfileSortKey<'_>, u32> = HashMap::new();
    let mut rows = Vec::with_capacity(cols.iter().map(ProfileColumns::len).sum());
    for (batch, c) in cols.iter().enumerate() {
        for row in 0..c.len() {
            let mut key = profile_sort_key(c, row);
            let time_ns = std::mem::take(&mut key.time_ns);
            let next = numbers.len() as u32;
            let number = *numbers.entry(key).or_insert(next);
            let at = ProfileRowRef {
                batch: batch as u32,
                row: row as u32,
            };
            rows.push((window_start(time_ns, window_ns), number, time_ns, at));
        }
    }
    let mut order: Vec<(ProfileSortKey<'_>, u32)> = numbers.into_iter().collect();
    order.sort_unstable();
    let mut rank = vec![0u32; order.len()];
    for (i, (_, number)) in order.iter().enumerate() {
        rank[*number as usize] = i as u32;
    }
    rows.sort_unstable_by_key(|&(window, number, time, at)| {
        (window, rank[number as usize], time, at.batch, at.row)
    });
    rows.into_iter().map(|r| r.3).collect()
}

/// Cuts the rows of [`sorted_profile_rows`] into the parts they are written
/// as: a part has rows of one window, at most
/// [`MAX_PROFILE_PART_SAMPLES`](nwdb_core::MAX_PROFILE_PART_SAMPLES) of them,
/// at most [`MAX_PROFILE_PART_STACKS`](nwdb_core::MAX_PROFILE_PART_STACKS)
/// distinct stacks and at most
/// [`MAX_PROFILE_PART_FRAMES`](nwdb_core::MAX_PROFILE_PART_FRAMES) distinct
/// frames, all counted exactly, by id. Each part is its window start and its
/// range of `rows`.
pub fn profile_cuts(
    cols: &[ProfileColumns<'_>],
    rows: &[ProfileRowRef],
    window_ns: i64,
) -> Vec<(i64, Range<usize>)> {
    profile_cuts_capped(
        cols,
        rows,
        window_ns,
        (
            MAX_PROFILE_PART_SAMPLES,
            MAX_PROFILE_PART_STACKS,
            MAX_PROFILE_PART_FRAMES,
        ),
    )
}

/// [`profile_cuts`] with other caps, for tests.
#[doc(hidden)]
pub fn profile_cuts_capped(
    cols: &[ProfileColumns<'_>],
    rows: &[ProfileRowRef],
    window_ns: i64,
    (max_samples, max_stacks, max_frames): (u64, u64, u64),
) -> Vec<(i64, Range<usize>)> {
    let mut out = Vec::new();
    let mut stacks: HashSet<[u8; 16]> = HashSet::new();
    let mut frames: HashSet<[u8; 16]> = HashSet::new();
    let mut ids = FrameIds::new(cols.len());
    let mut new_frames: HashSet<[u8; 16]> = HashSet::new();
    let (mut from, mut window) = (0, 0);
    for (i, at) in rows.iter().enumerate() {
        let c = &cols[at.batch as usize];
        let row = at.row as usize;
        let w = window_start(c.time_ns(row), window_ns);
        let key = c.stack_key(row);
        let id = c.stack_id(key);
        let known = stacks.contains(&id);
        new_frames.clear();
        if !known {
            for &f in c.stack_frames(key) {
                // A frame that does not decode is refused by the writer.
                if let Ok(frame) = ids.get(c, at.batch as usize, f as usize)
                    && !frames.contains(&frame)
                {
                    new_frames.insert(frame);
                }
            }
        }
        let full = (i - from) as u64 >= max_samples
            || (!known && stacks.len() as u64 >= max_stacks)
            || (frames.len() + new_frames.len()) as u64 > max_frames;
        if i > from && (w != window || full) {
            out.push((window, from..i));
            from = i;
            stacks.clear();
            frames.clear();
            // The new part has none of this stack's frames yet.
            new_frames.extend(
                c.stack_frames(key)
                    .iter()
                    .filter_map(|&f| ids.get(c, at.batch as usize, f as usize).ok()),
            );
        }
        window = w;
        stacks.insert(id);
        frames.extend(new_frames.iter().copied());
    }
    if from < rows.len() {
        out.push((window, from..rows.len()));
    }
    out
}

/// The ids of the frames of buffered batches, each frame decoded and hashed
/// once.
pub(crate) struct FrameIds(Vec<Vec<Option<[u8; 16]>>>);

impl FrameIds {
    pub(crate) fn new(batches: usize) -> Self {
        Self(vec![Vec::new(); batches])
    }

    /// The id of frame key `key` of `cols`, which is batch `batch`.
    pub(crate) fn get(
        &mut self,
        cols: &ProfileColumns<'_>,
        batch: usize,
        key: usize,
    ) -> Result<[u8; 16]> {
        let ids = &mut self.0[batch];
        if ids.is_empty() {
            ids.resize(cols.frame_count(), None);
        }
        if let Some(id) = ids[key] {
            return Ok(id);
        }
        let id = frame_id(&cols.frame(key));
        ids[key] = Some(id);
        Ok(id)
    }
}

/// One run of the samples of a part: the samples of one service, sample type
/// and unit, period type and unit and period. Entries that follow each other
/// share the names they have in common, so a clone copies no text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProfileEntry {
    /// `service_name`.
    pub service_name: Option<Arc<str>>,
    /// Sample type name.
    pub sample_type: Arc<str>,
    /// Sample type unit.
    pub sample_unit: Arc<str>,
    /// Period type name.
    pub period_type: Arc<str>,
    /// Period type unit.
    pub period_unit: Arc<str>,
    /// Events between two samples.
    pub period: i64,
    /// Row of its first sample in `samples.parquet`.
    pub first_row: u64,
    /// Number of samples.
    pub rows: u64,
    /// Sum of `value`.
    pub sum: i128,
    /// Sum over the rows of the number of timestamps, or of values when a row
    /// has no timestamps.
    pub observations: u64,
    /// Smallest `time_ns`.
    pub min_time_ns: i64,
    /// Largest `time_ns`.
    pub max_time_ns: i64,
    /// Smallest `profile_start_ns`.
    pub min_start_ns: i64,
    /// Largest `duration_ns`.
    pub max_duration_ns: i64,
    /// Number of distinct `time_ns` in this entry of this part. It cannot be
    /// added across parts, or to the buffer: they can share times.
    pub times: u64,
}

/// Number of observations of a sample with these lists.
pub(crate) fn observations(values: usize, timestamps: usize) -> u64 {
    if timestamps == 0 {
        values as u64
    } else {
        timestamps as u64
    }
}

impl ProfileEntry {
    /// The key without the time: what orders entries and what rows of one
    /// entry share.
    pub(crate) fn identity(&self) -> ProfileSortKey<'_> {
        ProfileSortKey {
            service_name: self.service_name.as_deref(),
            sample_type: &self.sample_type,
            sample_unit: &self.sample_unit,
            period_type: &self.period_type,
            period_unit: &self.period_unit,
            period: self.period,
            time_ns: 0,
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        let text = |out: &mut Vec<u8>, s: &str| {
            // A string of a sample is far under 4 GiB.
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        };
        out.push(u8::from(self.service_name.is_some()));
        text(out, self.service_name.as_deref().unwrap_or(""));
        for s in [
            &self.sample_type,
            &self.sample_unit,
            &self.period_type,
            &self.period_unit,
        ] {
            text(out, s);
        }
        out.extend_from_slice(&self.period.to_le_bytes());
        out.extend_from_slice(&self.first_row.to_le_bytes());
        out.extend_from_slice(&self.rows.to_le_bytes());
        out.extend_from_slice(&self.sum.to_le_bytes());
        out.extend_from_slice(&self.observations.to_le_bytes());
        out.extend_from_slice(&self.min_time_ns.to_le_bytes());
        out.extend_from_slice(&self.max_time_ns.to_le_bytes());
        out.extend_from_slice(&self.min_start_ns.to_le_bytes());
        out.extend_from_slice(&self.max_duration_ns.to_le_bytes());
        out.extend_from_slice(&self.times.to_le_bytes());
    }

    /// Reads the record at the start of `raw` and moves `raw` past it. A name
    /// equal to that of `before` is shared with it, not copied.
    pub(crate) fn decode(raw: &mut &[u8], before: Option<&Self>) -> Option<Self> {
        fn take<'a>(raw: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
            let (head, rest) = raw.split_at_checked(n)?;
            *raw = rest;
            Some(head)
        }
        fn text<'a>(raw: &mut &'a [u8]) -> Option<&'a str> {
            let n = u32_at(take(raw, 4)?, 0) as usize;
            std::str::from_utf8(take(raw, n)?).ok()
        }
        fn share(s: &str, before: Option<&Arc<str>>) -> Arc<str> {
            match before {
                Some(b) if **b == *s => b.clone(),
                _ => s.into(),
            }
        }
        let present = take(raw, 1)?[0];
        let service = text(raw)?;
        if present > 1 || (present == 0 && !service.is_empty()) {
            return None;
        }
        let service =
            (present == 1).then(|| share(service, before.and_then(|b| b.service_name.as_ref())));
        let sample_type = share(text(raw)?, before.map(|b| &b.sample_type));
        let sample_unit = share(text(raw)?, before.map(|b| &b.sample_unit));
        let period_type = share(text(raw)?, before.map(|b| &b.period_type));
        let period_unit = share(text(raw)?, before.map(|b| &b.period_unit));
        let n = take(raw, 88)?;
        Some(Self {
            service_name: service,
            sample_type,
            sample_unit,
            period_type,
            period_unit,
            period: i64_at(n, 0),
            first_row: u64_at(n, 8),
            rows: u64_at(n, 16),
            sum: i128::from_le_bytes(n[24..40].try_into().expect("16 bytes")),
            observations: u64_at(n, 40),
            min_time_ns: i64_at(n, 48),
            max_time_ns: i64_at(n, 56),
            min_start_ns: i64_at(n, 64),
            max_duration_ns: i64_at(n, 72),
            times: u64_at(n, 80),
        })
    }
}

/// What the footer of `profiles.idx` holds: the identity of the part, its
/// counts, and the length and checksum of the three tables.
pub(crate) struct Footer {
    pub part_id: u64,
    pub window_start_ns: i64,
    pub window_ns: i64,
    pub samples: u64,
    pub stacks: u64,
    pub frames: u64,
    pub entries: u64,
    pub blocks: u64,
    pub min_start_ns: i64,
    pub max_time_ns: i64,
    /// Samples, stacks and frames, in this order.
    pub files: [FileChecksum; 3],
    pub table_crc: u32,
    /// Where the tail of each Parquet file that an open reads starts, and the
    /// CRC-32C of those bytes.
    pub tails: [(u64, u32); 3],
}

impl Footer {
    pub(crate) fn encode(&self) -> [u8; FOOTER_BYTES] {
        let mut out = Vec::with_capacity(FOOTER_BYTES);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&PROFILE_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.part_id.to_le_bytes());
        out.extend_from_slice(&self.window_start_ns.to_le_bytes());
        out.extend_from_slice(&self.window_ns.to_le_bytes());
        for n in [
            self.samples,
            self.stacks,
            self.frames,
            self.entries,
            self.blocks,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out.extend_from_slice(&self.min_start_ns.to_le_bytes());
        out.extend_from_slice(&self.max_time_ns.to_le_bytes());
        for sum in self.files {
            out.extend_from_slice(&sum.len.to_le_bytes());
            out.extend_from_slice(&sum.crc32c.to_le_bytes());
        }
        out.extend_from_slice(&self.table_crc.to_le_bytes());
        for (offset, crc) in self.tails {
            out.extend_from_slice(&offset.to_le_bytes());
            out.extend_from_slice(&crc.to_le_bytes());
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out.try_into().expect("the footer is 168 bytes")
    }

    /// Reads the fields of a footer whose magic, version and checksum have
    /// been checked.
    pub(crate) fn decode(f: &[u8; FOOTER_BYTES]) -> Self {
        let sum = |at| FileChecksum {
            len: u64_at(f, at),
            crc32c: u32_at(f, at + 8),
        };
        let tail = |at| (u64_at(f, at), u32_at(f, at + 8));
        Self {
            part_id: u64_at(f, 8),
            window_start_ns: i64_at(f, 16),
            window_ns: i64_at(f, 24),
            samples: u64_at(f, 32),
            stacks: u64_at(f, 40),
            frames: u64_at(f, 48),
            entries: u64_at(f, 56),
            blocks: u64_at(f, 64),
            min_start_ns: i64_at(f, 72),
            max_time_ns: i64_at(f, 80),
            files: [sum(88), sum(100), sum(112)],
            table_crc: u32_at(f, 124),
            tails: [tail(128), tail(140), tail(152)],
        }
    }
}
