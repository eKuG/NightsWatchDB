//! The profile buffer table: its schema, builder and reader.
//!
//! One row per OTLP `Sample`. A row holds one 32-bit dictionary key for each
//! thing it shares with other rows, never a copy, so that a small request
//! cannot decode to a large batch. In order:
//!
//! | Column | Type | Content |
//! |---|---|---|
//! | seven origin columns | dictionary | as in the other tables |
//! | `profile` | `Dictionary(Int32, LargeBinary)` | an encoded [`ProfileRecord`] |
//! | `attrs` | `Dictionary(Int32, LargeBinary)` | the sample's attributes, as in the span table |
//! | `link` | `Dictionary(Int32, LargeBinary)`, nullable | 16 bytes of trace id, 8 of span id, zeros for an absent one |
//! | `stack` | `Dictionary(Int32, Struct)` | see below |
//! | `time_ns` | `Int64` | end of the profile's collection |
//! | `value` | `Int64` | the sum of `values`, or the number of timestamps |
//! | `values` | `List(Int64)` | as sent |
//! | `timestamps` | `List(Int64)` | as sent |
//!
//! The `stack` column has two levels, so that each distinct stack of a batch
//! is stored once, each distinct frame once, and the text frames share (of a
//! mapping, a function, a location's attributes) once:
//!
//! ```text
//! stack: keys (one per row)
//!          |
//!          v
//!        Struct { id: FixedSizeBinary(16),        one entry per distinct stack
//!                 frames: List<keys>              leaf first
//!        }                        |
//!                                 v
//!                               LargeBinary       one small entry per
//!                                                 distinct frame id, then
//!                                                 the texts they refer to
//! ```
//!
//! A frame is distinct by its [`frame_id`], so of two frames that differ only
//! outside their identity the first one's are kept. [`ProfileColumns::frame`]
//! puts a frame together again; the entries are described in `entry.rs`.
//!
//! Like the metric buffer, the table has no `arrival` or `seq` column and is
//! never written to disk. Every distinct value lives in the batch itself:
//! dictionaries start over with each batch, and a key means something only
//! with the arrays of its own batch.

mod entry;
mod frame;

pub use frame::{
    Frame, build_id, frame_id, frame_key, frame_label, normalise_address, stack_id,
    value_is_additive,
};

use crate::builder::{PRESIZED_ROWS, STRING_COLUMN_LIMIT};
use crate::columns::{Dict, dict, get};
use crate::origin::{Interner, KEY_BYTES, ORIGIN_COLUMNS, OriginBuilder, OriginColumn, slot};
use crate::schema::check_batch;
use crate::{BatchLimits, Error, Origin, OriginKeys, Result, SpanId, TraceId, col};
use arrow_array::builder::{Int64Builder, LargeBinaryBuilder, ListBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array,
    LargeBinaryArray, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use frame::{Reader, put_bytes};
use std::collections::HashMap;
use std::hash::RandomState;
use std::sync::{Arc, OnceLock};

/// What a frame takes in a batch beside the texts it shares and its offset.
pub const FRAME_ENTRY_BYTES: usize = entry::FRAME_ENTRY_BYTES;

const RECORD_VERSION: u8 = 1;
/// Bytes of the offset of one value of a binary or string dictionary.
const OFFSET_BYTES: usize = 8;
const LINK_BYTES: usize = TraceId::LEN + SpanId::LEN;
/// Dictionary columns beside the origin ones: profile, attrs, link, stack.
const OWN_KEYS: usize = 4;
/// Bytes of a row without its list elements: the keys, `time_ns`, `value` and
/// the two list offsets.
const ROW_BYTES: usize = (ORIGIN_COLUMNS + OWN_KEYS) * KEY_BYTES + 2 * 8 + 2 * 4;

/// What all samples of one OTLP `Profile` share.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProfileRecord<'a> {
    /// The profile id, absent if the sender gave none.
    pub profile_id: Option<[u8; 16]>,
    /// Start of collection, Unix nanoseconds.
    pub profile_start_ns: i64,
    /// Length of collection.
    pub duration_ns: i64,
    /// Name of the sample type, such as `cpu`.
    pub sample_type: &'a str,
    /// Unit of the sample type.
    pub sample_unit: &'a str,
    /// Name of the period type.
    pub period_type: &'a str,
    /// Unit of the period type.
    pub period_unit: &'a str,
    /// Events between two samples, 0 if unset.
    pub period: i64,
    /// Attributes of the profile, encoded as the `attrs` column is.
    pub attrs: &'a [u8],
    /// Attributes the sender dropped.
    pub dropped_attributes_count: u32,
}

impl<'a> ProfileRecord<'a> {
    /// Appends the encoded record to `out`: a version byte, then the fields
    /// with a `u32` length before each string and byte field, little-endian.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.push(RECORD_VERSION);
        out.push(u8::from(self.profile_id.is_some()));
        if let Some(id) = self.profile_id {
            out.extend_from_slice(&id);
        }
        out.extend_from_slice(&self.profile_start_ns.to_le_bytes());
        out.extend_from_slice(&self.duration_ns.to_le_bytes());
        put_bytes(out, self.sample_type.as_bytes());
        put_bytes(out, self.sample_unit.as_bytes());
        put_bytes(out, self.period_type.as_bytes());
        put_bytes(out, self.period_unit.as_bytes());
        out.extend_from_slice(&self.period.to_le_bytes());
        put_bytes(out, self.attrs);
        out.extend_from_slice(&self.dropped_attributes_count.to_le_bytes());
    }

    /// Reads a record written by [`encode`](Self::encode), which must be the
    /// whole of `bytes`.
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        let mut r = Reader::new("profile record", bytes, RECORD_VERSION)?;
        let record = Self {
            profile_id: if r.bool()? { Some(r.array()?) } else { None },
            profile_start_ns: r.i64()?,
            duration_ns: r.i64()?,
            sample_type: r.str()?,
            sample_unit: r.str()?,
            period_type: r.str()?,
            period_unit: r.str()?,
            period: r.i64()?,
            attrs: r.bytes()?,
            dropped_attributes_count: r.u32()?,
        };
        r.end()?;
        Ok(record)
    }
}

/// The span a sample was taken in. Either id may be absent; an all-zero id is
/// an absent one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Link {
    /// The trace.
    pub trace_id: Option<TraceId>,
    /// The span.
    pub span_id: Option<SpanId>,
}

impl Link {
    fn to_bytes(self) -> [u8; LINK_BYTES] {
        let mut out = [0; LINK_BYTES];
        out[..TraceId::LEN].copy_from_slice(&self.trace_id.unwrap_or_default().0);
        out[TraceId::LEN..].copy_from_slice(&self.span_id.unwrap_or_default().0);
        out
    }

    fn from_bytes(bytes: &[u8; LINK_BYTES]) -> Self {
        let mut trace = TraceId::default();
        let mut span = SpanId::default();
        trace.0.copy_from_slice(&bytes[..TraceId::LEN]);
        span.0.copy_from_slice(&bytes[TraceId::LEN..]);
        Self {
            trace_id: (!trace.is_zero()).then_some(trace),
            span_id: (!span.is_zero()).then_some(span),
        }
    }
}

macro_rules! key_type {
    ($($(#[$doc:meta])* $name:ident),*) => {$(
        $(#[$doc])*
        ///
        /// Valid until the builder's next `finish`; see
        /// [`ProfileBatchBuilder`].
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name {
            batch: u64,
            key: u32,
        }
    )*};
}

key_type!(
    /// A frame interned in the batch being built.
    FrameKey,
    /// A stack interned in the batch being built.
    StackKey,
    /// A profile record interned in the batch being built.
    ProfileKey,
    /// An attribute set interned in the batch being built.
    AttrsKey,
    /// A link interned in the batch being built.
    LinkKey
);

/// One row for [`ProfileBatchBuilder::append`].
#[derive(Debug, Clone, Copy)]
pub struct ProfileRow<'a> {
    /// From [`ProfileBatchBuilder::intern_origin`].
    pub origin: OriginKeys,
    /// From [`ProfileBatchBuilder::intern_profile`].
    pub profile: ProfileKey,
    /// From [`ProfileBatchBuilder::intern_attrs`].
    pub attrs: AttrsKey,
    /// From [`ProfileBatchBuilder::intern_link`]; `None` for no link.
    pub link: Option<LinkKey>,
    /// From [`ProfileBatchBuilder::intern_stack`].
    pub stack: StackKey,
    /// `time_ns` column.
    pub time_ns: i64,
    /// `value` column.
    pub value: i64,
    /// `values` column.
    pub values: &'a [i64],
    /// `timestamps` column.
    pub timestamps: &'a [i64],
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, false)))
}

fn dict_of(value: DataType) -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(value))
}

/// The fields of the values of the `stack` dictionary.
fn stack_fields() -> Fields {
    Fields::from(vec![
        Field::new("id", DataType::FixedSizeBinary(16), false),
        Field::new("frames", list_of(dict_of(DataType::LargeBinary)), false),
    ])
}

/// The Arrow schema of the profile buffer table. Built once and shared.
pub fn profile_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            use DataType::*;
            let f = Field::new;
            Arc::new(Schema::new(vec![
                f(col::SERVICE_NAME, dict_of(Utf8), true),
                f(col::SCOPE_NAME, dict_of(Utf8), true),
                f(col::SCOPE_VERSION, dict_of(Utf8), true),
                f(col::RESOURCE_SCHEMA_URL, dict_of(Utf8), true),
                f(col::SCOPE_SCHEMA_URL, dict_of(Utf8), true),
                f(col::RESOURCE, dict_of(LargeBinary), true),
                f(col::SCOPE, dict_of(LargeBinary), true),
                f(col::PROFILE, dict_of(LargeBinary), false),
                f(col::ATTRS, dict_of(LargeBinary), false),
                f(col::LINK, dict_of(LargeBinary), true),
                f(col::STACK, dict_of(Struct(stack_fields())), false),
                f(col::TIME_NS, Int64, false),
                f(col::VALUE, Int64, false),
                f(col::VALUES, list_of(Int64), false),
                f(col::TIMESTAMPS, list_of(Int64), false),
            ]))
        })
        .clone()
}

fn int_list() -> ListBuilder<Int64Builder> {
    ListBuilder::new(Int64Builder::new()).with_field(Field::new("item", DataType::Int64, false))
}

/// The distinct frames and stacks of the batch being built.
#[derive(Default)]
struct Stacks {
    frame_keys: HashMap<[u8; 16], u32>,
    frame_ids: Vec<[u8; 16]>,
    /// The frame entries.
    frames: LargeBinaryBuilder,
    /// The distinct texts of the frames, numbered in the order interned.
    texts: Interner,
    /// A text while it is being made.
    scratch: Vec<u8>,
    stack_keys: HashMap<[u8; 16], u32>,
    stack_ids: Vec<[u8; 16]>,
    /// Frame keys of all stacks, back to back.
    members: Vec<i32>,
    /// Number of frames of each stack.
    lengths: Vec<usize>,
}

impl Stacks {
    /// The dictionary values of the `stack` column; leaves `self` empty.
    fn finish(&mut self) -> ArrayRef {
        let Stacks {
            stack_ids,
            members,
            lengths,
            mut frames,
            mut texts,
            ..
        } = std::mem::take(self);
        let (data, ends) = texts.take();
        let mut start = 0;
        for end in ends {
            frames.append_value(&data[start..end]);
            start = end;
        }
        let frames = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(members),
            Arc::new(frames.finish()),
        )
        .expect("every frame key was handed out by this builder");
        let lists = ListArray::try_new(
            Arc::new(Field::new("item", frames.data_type().clone(), false)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(frames),
            None,
        )
        .expect("the lengths add up to the keys");
        let ids = FixedSizeBinaryArray::try_new(16, stack_ids.as_flattened().to_vec().into(), None)
            .expect("every id is 16 bytes");
        Arc::new(
            StructArray::try_new(stack_fields(), vec![Arc::new(ids), Arc::new(lists)], None)
                .expect("one id and one list for each stack"),
        )
    }
}

/// Accumulates samples into a batch with the profile schema.
///
/// The shared things of a row are interned first, each distinct value once
/// per batch, and [`append`](Self::append) takes their keys. Check
/// [`is_full`](Self::is_full) after every append and call
/// [`finish`](Self::finish) when it is true: only between rows, so that all
/// keys of a row are of one batch.
///
/// # Across a cut
///
/// `finish` invalidates every key. A decoder that caches keys by request
/// index keeps them as they are, asks [`is_current_frame`] and its siblings
/// before using one, and interns again when the answer is no. Only what the
/// new batch refers to is encoded again.
///
/// [`is_current_frame`]: Self::is_current_frame
pub struct ProfileBatchBuilder {
    limits: BatchLimits,
    rows: usize,
    /// Bytes of the batch being built without the origin dictionaries.
    bytes: usize,
    /// Bytes of the batches already finished.
    finished_bytes: usize,
    origin: OriginBuilder,
    /// Number of the batch being built, the same as the origin keys'.
    batch: u64,
    hasher: RandomState,
    profile: OriginColumn,
    attrs: OriginColumn,
    link: OriginColumn,
    stacks: Stacks,
    stack_column: Vec<i32>,
    time_ns: Int64Builder,
    value: Int64Builder,
    values: ListBuilder<Int64Builder>,
    timestamps: ListBuilder<Int64Builder>,
}

impl ProfileBatchBuilder {
    /// Creates an empty builder with the given limits.
    pub fn new(limits: BatchLimits) -> Self {
        let n = limits.max_rows.min(PRESIZED_ROWS);
        let origin = OriginBuilder::new(n);
        Self {
            limits,
            rows: 0,
            bytes: 0,
            finished_bytes: 0,
            batch: origin.batch(),
            origin,
            hasher: RandomState::new(),
            profile: OriginColumn::new(n),
            attrs: OriginColumn::new(n),
            link: OriginColumn::new(n),
            stacks: Stacks::default(),
            stack_column: Vec::with_capacity(n),
            time_ns: Int64Builder::with_capacity(n),
            value: Int64Builder::with_capacity(n),
            values: int_list(),
            timestamps: int_list(),
        }
    }

    /// Stores the values of `origin`, each distinct value once per batch.
    pub fn intern_origin(&mut self, origin: &Origin<'_>) -> OriginKeys {
        self.origin.intern(origin)
    }

    /// Stores a frame given as [`Frame::encode`] wrote it, once for each
    /// [`frame_id`], and returns its key and id. Bytes that do not decode are
    /// an error.
    pub fn intern_frame(&mut self, encoded: &[u8]) -> Result<(FrameKey, [u8; 16])> {
        let (frame, identity) = Frame::decode_split(encoded)?;
        let id = frame::hash(identity);
        let s = &mut self.stacks;
        let next = s.frame_ids.len() as u32;
        let key = *s.frame_keys.entry(id).or_insert(next);
        if key == next {
            s.frame_ids.push(id);
            let (hasher, bytes) = (&self.hasher, &mut self.bytes);
            let texts = &mut s.texts;
            let numbers = entry::intern_texts(&frame, &mut s.scratch, |text| {
                let (before, entries) = (texts.data.len(), texts.ends.len());
                let number = texts.intern(hasher, text);
                *bytes += texts.data.len() - before + OFFSET_BYTES * (texts.ends.len() - entries);
                number
            });
            s.frames.append_value(entry::frame_entry(&frame, numbers));
            *bytes += FRAME_ENTRY_BYTES + OFFSET_BYTES;
        }
        let batch = self.batch;
        Ok((FrameKey { batch, key }, id))
    }

    /// Stores the stack of these frames, leaf first, once for each
    /// [`stack_id`].
    ///
    /// # Panics
    ///
    /// Panics if a key is not of the batch being built.
    pub fn intern_stack(&mut self, frames: &[FrameKey]) -> StackKey {
        let ids: Vec<[u8; 16]> = frames
            .iter()
            .map(|f| {
                self.check(f.batch);
                self.stacks.frame_ids[f.key as usize]
            })
            .collect();
        let id = stack_id(&ids);
        let s = &mut self.stacks;
        let next = s.stack_ids.len() as u32;
        let key = *s.stack_keys.entry(id).or_insert(next);
        if key == next {
            s.stack_ids.push(id);
            s.members.extend(frames.iter().map(|f| f.key as i32));
            s.lengths.push(frames.len());
            self.bytes += id.len() + frames.len() * KEY_BYTES + KEY_BYTES;
        }
        StackKey {
            batch: self.batch,
            key,
        }
    }

    /// The `stack_id` of an interned stack.
    ///
    /// # Panics
    ///
    /// Panics if the key is not of the batch being built.
    pub fn stack_id_of(&self, stack: StackKey) -> [u8; 16] {
        self.check(stack.batch);
        self.stacks.stack_ids[stack.key as usize]
    }

    /// Stores a record given as [`ProfileRecord::encode`] wrote it. Bytes
    /// that do not decode are an error.
    pub fn intern_profile(&mut self, encoded: &[u8]) -> Result<ProfileKey> {
        ProfileRecord::decode(encoded)?;
        let key = intern(&mut self.profile, &self.hasher, &mut self.bytes, encoded);
        Ok(ProfileKey {
            batch: self.batch,
            key,
        })
    }

    /// Stores an attribute set, encoded as the `attrs` column of the span
    /// table is.
    pub fn intern_attrs(&mut self, attrs: &[u8]) -> AttrsKey {
        let key = intern(&mut self.attrs, &self.hasher, &mut self.bytes, attrs);
        AttrsKey {
            batch: self.batch,
            key,
        }
    }

    /// Stores a link; `None`, a null in the column, if it has neither id.
    pub fn intern_link(&mut self, link: Link) -> Option<LinkKey> {
        let bytes = link.to_bytes();
        if bytes == [0; LINK_BYTES] {
            return None;
        }
        let key = intern(&mut self.link, &self.hasher, &mut self.bytes, &bytes);
        Some(LinkKey {
            batch: self.batch,
            key,
        })
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_origin(&self, key: &OriginKeys) -> bool {
        self.origin.is_current(key)
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_frame(&self, key: FrameKey) -> bool {
        key.batch == self.batch
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_stack(&self, key: StackKey) -> bool {
        key.batch == self.batch
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_profile(&self, key: ProfileKey) -> bool {
        key.batch == self.batch
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_attrs(&self, key: AttrsKey) -> bool {
        key.batch == self.batch
    }

    /// True if `key` is of the batch being built.
    pub fn is_current_link(&self, key: LinkKey) -> bool {
        key.batch == self.batch
    }

    fn check(&self, batch: u64) {
        assert_eq!(
            batch, self.batch,
            "a key from a batch that was already finished, or from another builder"
        );
    }

    /// Bytes [`append`](Self::append) adds for a row with lists of these
    /// lengths.
    pub fn row_bytes(values: usize, timestamps: usize) -> usize {
        ROW_BYTES.saturating_add(values.saturating_add(timestamps).saturating_mul(8))
    }

    /// Adds one row.
    ///
    /// # Panics
    ///
    /// Panics if a key is not of the batch being built, instead of storing
    /// keys that point at the wrong values.
    pub fn append(&mut self, row: &ProfileRow<'_>) {
        for batch in [row.profile.batch, row.attrs.batch, row.stack.batch] {
            self.check(batch);
        }
        if let Some(link) = row.link {
            self.check(link.batch);
        }
        self.origin.push(&row.origin);
        self.profile.push_key(Some(row.profile.key));
        self.attrs.push_key(Some(row.attrs.key));
        self.link.push_key(row.link.map(|l| l.key));
        self.stack_column.push(row.stack.key as i32);
        self.time_ns.append_value(row.time_ns);
        self.value.append_value(row.value);
        self.values.values().append_slice(row.values);
        self.values.append(true);
        self.timestamps.values().append_slice(row.timestamps);
        self.timestamps.append(true);
        self.rows += 1;
        self.bytes += Self::row_bytes(row.values.len(), row.timestamps.len());
    }

    /// Rows appended since the last [`finish`](Self::finish).
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// True if no row has been appended.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Bytes of the batch being built: each distinct dictionary value and its
    /// offset once, and [`row_bytes`](Self::row_bytes) of every row. It is a
    /// count of the content written, not of the heap held: buffers grow by
    /// doubling and [`finish`](Self::finish) does not shrink them.
    pub fn value_bytes(&self) -> usize {
        self.bytes
            + self.origin.dictionary_bytes()
            + OFFSET_BYTES * self.origin.dictionary_entries()
    }

    /// [`value_bytes`](Self::value_bytes) of this batch and of every batch
    /// finished before it: what a bound on the whole output counts. It never
    /// goes down, and it counts a value again in each batch that stores it.
    pub fn bytes_written(&self) -> usize {
        self.finished_bytes + self.value_bytes()
    }

    /// True once the row bound or the byte bound has been reached, or a
    /// string dictionary holds 1 GiB.
    pub fn is_full(&self) -> bool {
        self.rows >= self.limits.max_rows
            || self.value_bytes() >= self.limits.max_bytes
            || self.origin.longest_string_dictionary() >= STRING_COLUMN_LIMIT
    }

    /// Returns the rows appended so far as a batch with the profile schema
    /// and resets the builder to empty. Every key made before this call is
    /// invalid after it. A value interned and used by no row is in the batch
    /// all the same.
    pub fn finish(&mut self) -> RecordBatch {
        self.finished_bytes = self.bytes_written();
        self.rows = 0;
        self.bytes = 0;
        let [
            resource,
            service_name,
            resource_schema_url,
            scope,
            scope_name,
            scope_version,
            scope_schema_url,
        ] = self.origin.finish();
        self.batch = self.origin.batch();
        let stack = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(std::mem::take(&mut self.stack_column)),
            self.stacks.finish(),
        )
        .expect("every stack key was handed out by this builder");
        let columns: Vec<ArrayRef> = vec![
            service_name,
            scope_name,
            scope_version,
            resource_schema_url,
            scope_schema_url,
            resource,
            scope,
            self.profile.finish_bytes(),
            self.attrs.finish_bytes(),
            self.link.finish_bytes(),
            Arc::new(stack),
            Arc::new(self.time_ns.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.values.finish()),
            Arc::new(self.timestamps.finish()),
        ];
        RecordBatch::try_new(profile_schema(), columns)
            .expect("builders produce the profile schema")
    }
}

/// Stores `value` in the dictionary of `column`, counting it if it is new.
fn intern(column: &mut OriginColumn, hasher: &RandomState, bytes: &mut usize, value: &[u8]) -> u32 {
    let (before, entries) = (column.dict.data.len(), column.dict.ends.len());
    let key = column.intern(hasher, value);
    *bytes += column.dict.data.len() - before + OFFSET_BYTES * (column.dict.ends.len() - entries);
    key
}

/// The values of a list column of integers.
#[derive(Clone, Copy)]
struct Ints<'a> {
    offsets: &'a [i32],
    values: &'a [i64],
}

impl<'a> Ints<'a> {
    fn new(batch: &'a RecordBatch, name: &str) -> Result<Self> {
        let array: &ListArray = get("profile", batch, name)?;
        let values = array
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|v| v.null_count() == 0)
            .ok_or_else(|| Error::invalid_argument(format!("profile batch column `{name}`")))?;
        Ok(Self {
            offsets: array.value_offsets(),
            values: values.values(),
        })
    }

    fn get(&self, row: usize) -> &'a [i64] {
        &self.values[self.offsets[row] as usize..self.offsets[row + 1] as usize]
    }
}

/// Typed, checked access to a batch with the profile schema.
///
/// Rows give dictionary keys; the distinct values are read by key, from 0 to
/// the matching count. Nothing is copied.
#[derive(Clone, Copy)]
pub struct ProfileColumns<'a> {
    service_name: Dict<'a, StringArray>,
    scope_name: Dict<'a, StringArray>,
    scope_version: Dict<'a, StringArray>,
    resource_schema_url: Dict<'a, StringArray>,
    scope_schema_url: Dict<'a, StringArray>,
    resource: Dict<'a, LargeBinaryArray>,
    scope: Dict<'a, LargeBinaryArray>,
    profile: Dict<'a, LargeBinaryArray>,
    attrs: Dict<'a, LargeBinaryArray>,
    link: Dict<'a, LargeBinaryArray>,
    stack: Dict<'a, StructArray>,
    stack_ids: &'a FixedSizeBinaryArray,
    stack_offsets: &'a [i32],
    stack_members: &'a [i32],
    /// The frame entries, then the texts.
    frames: &'a LargeBinaryArray,
    frame_count: usize,
    time_ns: &'a [i64],
    value: &'a [i64],
    values: Ints<'a>,
    timestamps: Ints<'a>,
}

fn part<T: 'static>(array: &ArrayRef) -> Result<&T> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| Error::invalid_argument("profile batch column `stack`"))
}

impl<'a> ProfileColumns<'a> {
    /// Checks that `batch` has the profile schema, that every key is inside
    /// its dictionary, that every profile record and link decodes, that every
    /// stack names frames and that every frame and the texts it names are
    /// whole, and wraps it.
    pub fn try_new(batch: &'a RecordBatch) -> Result<Self> {
        check_batch("profile", &profile_schema(), batch)?;
        const W: &str = "profile";
        let bad = |why: &str| Error::invalid_argument(format!("profile batch: {why}"));
        let stack: Dict<'a, StructArray> = dict(W, batch, col::STACK)?;
        let stack_ids: &FixedSizeBinaryArray = part(stack.values.column(0))?;
        let lists: &ListArray = part(stack.values.column(1))?;
        let members: &DictionaryArray<Int32Type> = part(lists.values())?;
        let frames: &LargeBinaryArray = part(members.values())?;
        if frames.null_count() > 0 {
            return Err(bad("a null attribute set, frame or stack"));
        }
        let frame_count = frames
            .iter()
            .take_while(|e| e.is_some_and(entry::is_frame))
            .count();
        let text = |n: usize| {
            let at = frame_count.checked_add(n)?;
            (at < frames.len()).then(|| frames.value(at))
        };
        for at in frame_count..frames.len() {
            entry::check_text(frames.value(at))?;
        }
        for at in 0..frame_count {
            entry::assemble(frames.value(at), text)?;
        }
        let keys = members.keys();
        if keys.null_count() > 0
            || keys
                .values()
                .iter()
                .any(|&k| usize::try_from(k).map_or(true, |k| k >= frame_count))
        {
            return Err(bad("a frame key that names no frame"));
        }
        let columns = Self {
            service_name: dict(W, batch, col::SERVICE_NAME)?,
            scope_name: dict(W, batch, col::SCOPE_NAME)?,
            scope_version: dict(W, batch, col::SCOPE_VERSION)?,
            resource_schema_url: dict(W, batch, col::RESOURCE_SCHEMA_URL)?,
            scope_schema_url: dict(W, batch, col::SCOPE_SCHEMA_URL)?,
            resource: dict(W, batch, col::RESOURCE)?,
            scope: dict(W, batch, col::SCOPE)?,
            profile: dict(W, batch, col::PROFILE)?,
            attrs: dict(W, batch, col::ATTRS)?,
            link: dict(W, batch, col::LINK)?,
            stack,
            stack_ids,
            stack_offsets: lists.value_offsets(),
            stack_members: keys.values(),
            frames,
            frame_count,
            time_ns: get::<Int64Array>(W, batch, col::TIME_NS)?.values(),
            value: get::<Int64Array>(W, batch, col::VALUE)?.values(),
            values: Ints::new(batch, col::VALUES)?,
            timestamps: Ints::new(batch, col::TIMESTAMPS)?,
        };
        if columns.attrs.values.null_count() > 0 || columns.stack.values.null_count() > 0 {
            return Err(bad("a null attribute set, frame or stack"));
        }
        for record in columns.profile.values.iter() {
            ProfileRecord::decode(record.ok_or_else(|| bad("a null profile record"))?)?;
        }
        if columns
            .link
            .values
            .iter()
            .any(|l| l.map(<[u8]>::len) != Some(LINK_BYTES))
        {
            return Err(bad("a link that is not 24 bytes"));
        }
        Ok(columns)
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.time_ns.len()
    }

    /// True if the batch has no rows.
    pub fn is_empty(&self) -> bool {
        self.time_ns.is_empty()
    }

    /// `time_ns` of a row. This and the other methods that take a row panic
    /// if `row >= self.len()`.
    pub fn time_ns(&self, row: usize) -> i64 {
        self.time_ns[row]
    }

    /// `value` of a row.
    pub fn value(&self, row: usize) -> i64 {
        self.value[row]
    }

    /// `values` of a row.
    pub fn values(&self, row: usize) -> &'a [i64] {
        self.values.get(row)
    }

    /// `timestamps` of a row.
    pub fn timestamps(&self, row: usize) -> &'a [i64] {
        self.timestamps.get(row)
    }

    /// The key of a row's profile record.
    pub fn profile_key(&self, row: usize) -> usize {
        self.profile.keys.value(row) as usize
    }

    /// Number of distinct profile records.
    pub fn profile_count(&self) -> usize {
        self.profile.values.len()
    }

    /// A profile record by key. Panics if `key >= self.profile_count()`.
    pub fn profile(&self, key: usize) -> ProfileRecord<'a> {
        ProfileRecord::decode(self.profile.values.value(key)).expect("`try_new` decoded it")
    }

    /// The key of a row's attribute set.
    pub fn attrs_key(&self, row: usize) -> usize {
        self.attrs.keys.value(row) as usize
    }

    /// Number of distinct attribute sets.
    pub fn attrs_count(&self) -> usize {
        self.attrs.values.len()
    }

    /// An attribute set by key. Panics if `key >= self.attrs_count()`.
    pub fn attrs(&self, key: usize) -> &'a [u8] {
        self.attrs.values.value(key)
    }

    /// The link of a row, `None` if it has none.
    pub fn link(&self, row: usize) -> Option<Link> {
        let key = self.link.key(row)?;
        let bytes = self.link.values.value(key).try_into();
        Some(Link::from_bytes(
            bytes.expect("`try_new` checked the length"),
        ))
    }

    /// The key of a row's stack.
    pub fn stack_key(&self, row: usize) -> usize {
        self.stack.keys.value(row) as usize
    }

    /// Number of distinct stacks.
    pub fn stack_count(&self) -> usize {
        self.stack_ids.len()
    }

    /// The `stack_id` of a stack. Panics if `key >= self.stack_count()`.
    pub fn stack_id(&self, key: usize) -> [u8; 16] {
        let mut id = [0; 16];
        id.copy_from_slice(self.stack_ids.value(key));
        id
    }

    /// The frame keys of a stack, leaf first; each is below
    /// [`frame_count`](Self::frame_count). Panics if
    /// `key >= self.stack_count()`.
    pub fn stack_frames(&self, key: usize) -> &'a [i32] {
        let (start, end) = (self.stack_offsets[key], self.stack_offsets[key + 1]);
        &self.stack_members[start as usize..end as usize]
    }

    /// Number of distinct frames.
    pub fn frame_count(&self) -> usize {
        self.frame_count
    }

    /// A frame by key. Panics if `key >= self.frame_count()`.
    pub fn frame(&self, key: usize) -> Frame<'a> {
        assert!(key < self.frame_count, "no frame has key {key}");
        let frames = self.frames;
        entry::assemble(frames.value(key), |n| {
            Some(frames.value(self.frame_count + n))
        })
        .expect("`try_new` assembled it")
    }

    /// The dictionary key of each origin column at `row`, in [`Origin`] field
    /// order, `None` for a null.
    pub fn origin_keys(&self, row: usize) -> [Option<u32>; ORIGIN_COLUMNS] {
        let mut out = [None; ORIGIN_COLUMNS];
        let mut put = |i: usize, key: Option<usize>| out[i] = key.map(|k| k as u32);
        put(slot::RESOURCE, self.resource.key(row));
        put(slot::SERVICE_NAME, self.service_name.key(row));
        put(slot::RESOURCE_SCHEMA_URL, self.resource_schema_url.key(row));
        put(slot::SCOPE, self.scope.key(row));
        put(slot::SCOPE_NAME, self.scope_name.key(row));
        put(slot::SCOPE_VERSION, self.scope_version.key(row));
        put(slot::SCOPE_SCHEMA_URL, self.scope_schema_url.key(row));
        out
    }

    /// The origin values of a row, borrowed from the batch.
    pub fn origin(&self, row: usize) -> Origin<'a> {
        Origin {
            resource: self.resource.get(row),
            service_name: self.service_name.get(row),
            resource_schema_url: self.resource_schema_url.get(row),
            scope: self.scope.get(row),
            scope_name: self.scope_name.get(row),
            scope_version: self.scope_version.get(row),
            scope_schema_url: self.scope_schema_url.get(row),
        }
    }
}

#[cfg(test)]
mod tests;
