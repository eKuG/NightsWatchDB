//! Arrow IPC streams, one per payload type, continued across the messages of a
//! gRPC stream.
//!
//! The encapsulated messages of a payload are framed here and decoded one by
//! one: the schema once, then dictionary batches, then one record batch.
//! Dictionaries are kept as lists of chunks; a delta batch appends a chunk and
//! nothing already held is copied. Record batches are decoded with the key
//! column in place of every dictionary column (the two have the same layout),
//! and the keys are resolved against the chunks later, with bounds checks.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_ipc::reader::RecordBatchDecoder;
use arrow_ipc::{
    BodyCompressionMethod, CompressionType, Endianness, Message, MessageHeader, MetadataVersion,
    root_as_message,
};
use arrow_schema::{DataType, Field, Schema};

use crate::Limits;
use crate::cbor;
use crate::cols::SHORT;
use crate::error::{Error, arrow, invalid, too_large};
use crate::schema::{self, Layout, Plan, Ser, Spec};

/// What a dictionary chunk holds besides the bytes its buffers declare: the
/// array and its buffer handles, each buffer rounded up to 64 bytes, and its
/// place in the list of chunks.
const CHUNK_BYTES: u64 = 512;
/// What the state of one payload type holds besides its schema and its
/// dictionaries: the plan for the columns the model knows and the tables of
/// dictionaries.
const TYPE_BYTES: u64 = 4096;
/// What one decoded payload holds besides its columns and rows: its record
/// batch, the reader's maps and the structures of its table.
const PAYLOAD_BYTES: u64 = 2048;
/// What one column the model reads holds while its batch is held: the
/// decoded array and its buffer handles, and the column the reader makes of
/// it.
const COLUMN_BYTES: u64 = 320;
/// What a row holds for each column that comes through a dictionary: its
/// key, widened to 32 bits.
const KEY_BYTES: u64 = 4;
/// What a row holds when its map and slice values come through a
/// dictionary: the length of its entry, in a hash map of 16-byte slots at
/// most a little over half full.
const LEN_BYTES: u64 = 40;
/// What a column that comes through a dictionary holds for each chunk of the
/// dictionary while its batch is held: the chunk's typed array and its first
/// index.
const VIEW_BYTES: u64 = 192;
/// What a class of [`crate::cols::Same`] holds for one long entry: a 24-byte
/// and a 16-byte hash map slot, each map at most a little over half full.
const CLASS_BYTES: u64 = 100;
/// What a decompressed buffer holds beyond its bytes: rounding to 64 bytes.
const BUFFER_BYTES: u64 = 64;

/// An IPC message of a payload, with its flatbuffer header and its body.
pub(crate) struct Frame<'a> {
    pub msg: Message<'a>,
    pub body: &'a [u8],
}

/// Reads the next encapsulated message from `rest`. The end of the bytes, or an
/// end-of-stream marker that is the last thing in them, gives `None`.
pub(crate) fn next_frame<'a>(rest: &mut &'a [u8]) -> Result<Option<Frame<'a>>, Error> {
    if rest.is_empty() {
        return Ok(None);
    }
    let word = |b: &[u8], at: usize| -> Result<u32, Error> {
        b.get(at..at + 4)
            .map(|w| u32::from_le_bytes(w.try_into().unwrap()))
            .ok_or_else(|| invalid("ipc: truncated message prefix"))
    };
    let (hdr, len) = if word(rest, 0)? == u32::MAX {
        (8, word(rest, 4)?)
    } else {
        (4, word(rest, 0)?)
    };
    let len = i32::try_from(len)
        .ok()
        .and_then(|l| usize::try_from(l).ok())
        .ok_or_else(|| invalid("ipc: negative metadata length"))?;
    if len == 0 {
        *rest = &rest[hdr..];
        return if rest.is_empty() {
            Ok(None)
        } else {
            Err(invalid("ipc: data after the end-of-stream marker"))
        };
    }
    let after = &rest[hdr..];
    if len > after.len() {
        return Err(invalid("ipc: metadata runs past the end of the payload"));
    }
    let (meta, after) = after.split_at(len);
    let msg = root_as_message(meta).map_err(|e| invalid(format!("ipc: bad message: {e}")))?;
    let body_len = usize::try_from(msg.bodyLength())
        .ok()
        .filter(|n| *n <= after.len())
        .ok_or_else(|| invalid("ipc: body runs past the end of the payload"))?;
    let (body, after) = after.split_at(body_len);
    *rest = after;
    Ok(Some(Frame { msg, body }))
}

/// The most a zstd frame can decompress to, per byte of the frame.
const MAX_RATIO: u64 = 32 * 1024;

/// What the buffers of a record batch or dictionary batch declare, from
/// their sizes alone: nothing is decompressed or allocated.
struct Sizes {
    /// Bytes once decompressed.
    total: u64,
    /// A buffer declares more than its frame could hold; the caller refuses
    /// that after it has compared the size with its limit.
    implausible: bool,
    compressed: bool,
    buffers: u64,
    /// Bytes of the buffers that do not start at a multiple of 8 in the body,
    /// which the decoder copies to align them.
    misaligned: u64,
    /// Bytes of the buffer that was asked for once decompressed, or `total`
    /// when there is no such buffer.
    picked: u64,
}

fn sizes(rb: &arrow_ipc::RecordBatch<'_>, body: &[u8], pick: usize) -> Result<Sizes, Error> {
    let compressed = match rb.compression() {
        None => false,
        Some(c) => {
            if c.codec() != CompressionType::ZSTD || c.method() != BodyCompressionMethod::BUFFER {
                return Err(invalid("ipc: only zstd buffer compression is supported"));
            }
            true
        }
    };
    let bufs = rb
        .buffers()
        .ok_or_else(|| invalid("ipc: record batch has no buffers"))?;
    let mut s = Sizes {
        total: 0,
        implausible: false,
        compressed,
        buffers: bufs.len() as u64,
        misaligned: 0,
        picked: u64::MAX,
    };
    for (k, b) in bufs.iter().enumerate() {
        let (off, len) = (b.offset(), b.length());
        let range = usize::try_from(off)
            .ok()
            .zip(usize::try_from(len).ok())
            .and_then(|(o, l)| Some((o, o.checked_add(l)?)))
            .filter(|(_, end)| *end <= body.len())
            .ok_or_else(|| invalid("ipc: a buffer lies outside the body"))?;
        let n = if !compressed {
            (range.1 - range.0) as u64
        } else if range.1 == range.0 {
            0
        } else {
            let prefix = body
                .get(range.0..range.0 + 8)
                .filter(|_| range.1 - range.0 >= 8)
                .ok_or_else(|| invalid("ipc: a compressed buffer has no length prefix"))?;
            let frame = (range.1 - range.0 - 8) as u64;
            match i64::from_le_bytes(prefix.try_into().unwrap()) {
                -1 => frame,
                n if n >= 0 => {
                    // No frame holds more than this many times its own size:
                    // a run of one repeated byte costs 4 bytes per 128 KiB block.
                    s.implausible |= (n as u64) > frame.saturating_mul(MAX_RATIO);
                    n as u64
                }
                _ => return Err(invalid("ipc: a compressed buffer declares a negative size")),
            }
        };
        if range.0 % 8 != 0 {
            s.misaligned = s.misaligned.saturating_add(n);
        }
        if k == pick {
            s.picked = n;
        }
        s.total = s.total.saturating_add(n);
    }
    if s.picked == u64::MAX {
        s.picked = s.total;
    }
    Ok(s)
}

/// The longest value of a binary column whose offsets are buffer `k` of an
/// uncompressed body, read from the offsets; `None` when they cannot be read.
fn longest(rb: &arrow_ipc::RecordBatch<'_>, body: &[u8], k: usize) -> Option<u64> {
    let b = rb.buffers()?.iter().nth(k)?;
    let start = usize::try_from(b.offset()).ok()?;
    let end = start.checked_add(usize::try_from(b.length()).ok()?)?;
    let (offsets, _) = body.get(start..end)?.as_chunks::<4>();
    let mut prev: Option<i64> = None;
    let mut most = 0;
    for o in offsets.iter().map(|c| i64::from(i32::from_le_bytes(*c))) {
        if let Some(p) = prev {
            most = most.max(u64::try_from(o - p).unwrap_or(0));
        }
        prev = Some(o);
    }
    Some(most)
}

/// The bytes the buffers of a payload message declare once decompressed, and
/// whether one declares more than its frame could hold.
fn declared(rb: &arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<(u64, bool), Error> {
    let s = sizes(rb, body, usize::MAX)?;
    Ok((s.total, s.implausible))
}

/// The rows a record batch declares, refused over the limit of its table.
fn rows(rb: &arrow_ipc::RecordBatch<'_>, root: bool, limits: &Limits) -> Result<u64, Error> {
    let (max, what) = if root {
        (limits.max_root_rows, "root")
    } else {
        (limits.max_child_rows, "child")
    };
    let rows = u64::try_from(rb.length()).map_err(|_| invalid("ipc: negative row count"))?;
    if rows > max {
        return Err(too_large(format!("more than {max} {what} rows")));
    }
    Ok(rows)
}

/// What a schema holds once converted, refused over its limit.
fn schema_bytes(fb: &arrow_ipc::Schema<'_>, limits: &Limits) -> Result<u64, Error> {
    let n = schema::cost(fb);
    if n > limits.max_schema_bytes {
        return Err(too_large(format!(
            "a schema holds more than {} bytes",
            limits.max_schema_bytes
        )));
    }
    Ok(n)
}

/// What the messages of one payload declare, read from their headers alone.
#[derive(Default)]
pub(crate) struct Declared {
    /// Bytes of the IPC buffers once decompressed.
    pub ipc: u64,
    /// An upper bound of what decoding the payload and holding its batch
    /// take beyond the message, including what the stream keeps of it, but
    /// not `scratch`.
    pub held: u64,
    /// The most the CBOR parser holds at once for a value of the payload.
    pub scratch: u64,
    /// A compressed buffer declares more bytes than its frame can hold.
    pub implausible: bool,
}

/// The `AnyValue` body length of each map or slice value of a dictionary
/// that a message checked, by entry, for entries of at least
/// [`CHECKED_MIN`] bytes: a later message that refers to one does not parse
/// it again. A replacement dictionary starts a new one.
pub(crate) type Checked = Arc<Mutex<HashMap<u32, u64>>>;

/// The smallest entry [`Checked`] keeps: a later message parses a smaller one
/// again, at no more than this many bytes for each row that refers to it.
pub(crate) const CHECKED_MIN: usize = 1024;

/// What one entry of [`Checked`] holds: a 16-byte slot of a hash map at most
/// a little over half full.
const CHECKED_BYTES: u64 = 40;

/// The values of one dictionary: the chunks, oldest first.
struct Dict {
    chunks: Vec<ArrayRef>,
    /// The bytes the chunks' buffers declare, and [`CHUNK_BYTES`] for each.
    bytes: u64,
    checked: Checked,
    /// The bytes of the largest entry, and the entries longer than
    /// [`SHORT`], of a string or binary dictionary.
    largest: u64,
    long: u64,
}

/// The largest entry of a string or binary dictionary chunk, and the entries
/// longer than [`SHORT`]: what reading rows that refer to them may hold.
fn entry_stats(a: &ArrayRef) -> (u64, u64) {
    let offsets = match a.as_binary_opt::<i32>() {
        Some(b) => b.value_offsets(),
        None => match a.as_string_opt::<i32>() {
            Some(s) => s.value_offsets(),
            None => return (0, 0),
        },
    };
    offsets.windows(2).fold((0, 0), |(m, l), w| {
        let n = (w[1] - w[0]) as u64;
        (m.max(n), l + u64::from(n > SHORT as u64))
    })
}

fn checked_len(c: &Checked) -> u64 {
    c.lock().unwrap_or_else(|e| e.into_inner()).len() as u64
}

/// The IPC stream of one payload type.
struct TypeState {
    schema_id: String,
    plan: Option<Arc<Plan>>,
    /// What the schema behind `plan` holds, as [`schema::cost`] counts it.
    schema_bytes: u64,
    dicts: HashMap<i64, Dict>,
}

impl TypeState {
    fn dict_bytes(&self) -> u64 {
        self.dicts.values().map(|d| d.bytes).sum()
    }

    fn chunks(&self, id: i64) -> u64 {
        self.dicts.get(&id).map_or(0, |d| d.chunks.len() as u64)
    }

    /// Everything the state holds.
    fn held(&self) -> u64 {
        let checked: u64 = self.dicts.values().map(|d| checked_len(&d.checked)).sum();
        TYPE_BYTES
            + self.schema_id.len() as u64
            + self.schema_bytes
            + self.dict_bytes()
            + checked * CHECKED_BYTES
    }
}

/// A payload decoded: its record batch and the dictionaries its columns use.
pub(crate) struct Decoded {
    pub batch: RecordBatch,
    pub plan: Arc<Plan>,
    pub dicts: HashMap<i64, Vec<ArrayRef>>,
    pub checked: HashMap<i64, Checked>,
}

/// The state of all the IPC streams of one gRPC stream.
#[derive(Default)]
pub(crate) struct Ipc {
    types: HashMap<i32, TypeState>,
}

fn version_ok(v: MetadataVersion) -> bool {
    v == MetadataVersion::V4 || v == MetadataVersion::V5
}

impl Ipc {
    /// Bytes of dictionaries held, all payload types together, as
    /// [`Limits::max_dictionary_bytes`] counts them.
    #[cfg(test)]
    pub(crate) fn dictionary_bytes(&self) -> u64 {
        self.types.values().map(TypeState::dict_bytes).sum()
    }

    /// Everything held between messages, all payload types together.
    pub(crate) fn held_bytes(&self) -> u64 {
        self.types.values().map(TypeState::held).sum()
    }

    /// What a payload of type `ty` declares, from the headers of its messages
    /// and the state of its stream; nothing is decoded or allocated from what
    /// the headers declare. `table` and `root` are as for [`Ipc::payload`].
    pub(crate) fn declared(
        &self,
        ty: i32,
        schema_id: &str,
        record: &[u8],
        table: &[Spec],
        root: bool,
        limits: &Limits,
    ) -> Result<Declared, Error> {
        let mut d = Declared::default();
        // The state the payload continues, unless a new schema id starts it
        // again.
        let st = self.types.get(&ty).filter(|s| s.schema_id == schema_id);
        if st.is_none() {
            d.held += TYPE_BYTES;
        }
        let mut layout = st
            .and_then(|s| s.plan.as_deref())
            .map_or_else(Layout::default, |p| p.layout.clone());
        // The largest map or slice value of a dictionary, and the bytes of
        // its entries; a new chunk counts as one entry.
        let (mut ser_largest, mut ser_bytes) = match (st, layout.ser) {
            (Some(s), Some(Ser::Dict(id))) => {
                s.dicts.get(&id).map_or((0, 0), |d| (d.largest, d.bytes))
            }
            _ => (0, 0),
        };
        // Long dictionary entries, of which the columns that compare the
        // values of consecutive rows keep classes.
        let mut long: u64 = st.map_or(0, |s| s.dicts.values().map(|d| d.long).sum());
        // Views of dictionary chunks by the columns that read them.
        let mut views: u64 = st.map_or(0, |s| layout.dicts.iter().map(|id| s.chunks(*id)).sum());
        let compares =
            ty == crate::tables::ty::SPAN_EVENTS || table.iter().any(|s| s.name == "key");
        let mut rest = record;
        while let Some(f) = next_frame(&mut rest)? {
            match f.msg.header_type() {
                MessageHeader::Schema => {
                    let fb = f
                        .msg
                        .header_as_schema()
                        .ok_or_else(|| invalid("ipc: schema message has no schema"))?;
                    // The converted schema and the plan made from it.
                    let n = schema_bytes(&fb, limits)?;
                    d.held = d.held.saturating_add(n.saturating_mul(2));
                    layout = schema::layout(table, &fb);
                }
                MessageHeader::DictionaryBatch => {
                    let db = f
                        .msg
                        .header_as_dictionary_batch()
                        .ok_or_else(|| invalid("ipc: bad dictionary batch"))?;
                    let rb = db
                        .data()
                        .ok_or_else(|| invalid("ipc: dictionary batch has no data"))?;
                    let s = sizes(&rb, f.body, usize::MAX)?;
                    d.ipc = d.ipc.saturating_add(s.total);
                    d.implausible |= s.implausible;
                    // The body is copied and decoded, its buffers decompressed
                    // first if they are compressed, and the values copied out.
                    let decompressed = if s.compressed {
                        s.total + BUFFER_BYTES * s.buffers
                    } else {
                        0
                    };
                    d.held = d.held.saturating_add(
                        (f.body.len() as u64)
                            .saturating_add(s.total)
                            .saturating_add(decompressed)
                            .saturating_add(CHUNK_BYTES),
                    );
                    long = long.saturating_add(s.total / (SHORT as u64 + 1));
                    if matches!(layout.ser, Some(Ser::Dict(id)) if id == db.id()) {
                        ser_largest = ser_largest.max(s.total);
                        ser_bytes = ser_bytes.saturating_add(s.total);
                    }
                    views += layout.dicts.iter().filter(|id| **id == db.id()).count() as u64;
                }
                MessageHeader::RecordBatch => {
                    let rb = f
                        .msg
                        .header_as_record_batch()
                        .ok_or_else(|| invalid("ipc: bad record batch"))?;
                    let pick = match layout.ser {
                        Some(Ser::Buffer(k)) => k,
                        _ => usize::MAX,
                    };
                    let s = sizes(&rb, f.body, pick)?;
                    d.ipc = d.ipc.saturating_add(s.total);
                    d.implausible |= s.implausible;
                    let rows = rows(&rb, root, limits)?;
                    // The body is copied; its buffers are then decompressed, or
                    // copied again where they are not aligned.
                    let copies = if s.compressed {
                        s.total + BUFFER_BYTES * s.buffers
                    } else {
                        s.misaligned
                    };
                    let ser = match layout.ser {
                        // The longest value, read from the offsets that
                        // precede the values when the body is not compressed.
                        Some(Ser::Buffer(k)) if !s.compressed && k > 0 => {
                            longest(&rb, f.body, k - 1).map_or(s.picked, |n| n.min(s.picked))
                        }
                        Some(Ser::Buffer(_)) => s.picked,
                        Some(Ser::Dict(_)) => ser_largest,
                        None => 0,
                    };
                    // Entries checked for later messages: at most one per
                    // CHECKED_MIN bytes of values.
                    let checked = match layout.ser {
                        Some(Ser::Dict(_)) => ser_bytes / CHECKED_MIN as u64 * CHECKED_BYTES,
                        _ => 0,
                    };
                    let per_row = crate::tables::row_bytes(ty)
                        + KEY_BYTES * layout.dicts.len() as u64
                        + if matches!(layout.ser, Some(Ser::Dict(_))) {
                            LEN_BYTES
                        } else {
                            0
                        };
                    let classes = if compares && !layout.dicts.is_empty() {
                        long.saturating_mul(CLASS_BYTES)
                    } else {
                        0
                    };
                    d.held = d.held.saturating_add(
                        (f.body.len() as u64)
                            .saturating_add(copies)
                            .saturating_add(rows.saturating_mul(per_row))
                            .saturating_add(COLUMN_BYTES * layout.columns + PAYLOAD_BYTES)
                            .saturating_add(classes)
                            .saturating_add(checked),
                    );
                    if rows > 0 {
                        d.scratch = cbor::scratch_bytes(ser, limits.max_cbor_elements);
                    }
                }
                _ => return Err(invalid("ipc: unexpected message type")),
            }
        }
        d.held = d.held.saturating_add(views.saturating_mul(VIEW_BYTES));
        Ok(d)
    }

    #[cfg(test)]
    pub(crate) fn chunks(&self, ty: i32, id: i64) -> Vec<ArrayRef> {
        self.types[&ty].dicts[&id].chunks.clone()
    }

    /// Applies the messages of a payload and returns its record batch.
    pub(crate) fn payload(
        &mut self,
        ty: i32,
        schema_id: &str,
        record: &[u8],
        table: &'static [Spec],
        root: bool,
        limits: &Limits,
    ) -> Result<Decoded, Error> {
        if self.types.get(&ty).is_none_or(|s| s.schema_id != schema_id) {
            // A new schema id starts the payload type's stream again.
            self.types.insert(
                ty,
                TypeState {
                    schema_id: schema_id.to_string(),
                    plan: None,
                    schema_bytes: 0,
                    dicts: HashMap::new(),
                },
            );
        }
        let others: u64 = self
            .types
            .iter()
            .filter(|(t, _)| **t != ty)
            .map(|(_, s)| s.dict_bytes())
            .sum();
        let st = self.types.get_mut(&ty).expect("inserted above");
        let mut rest = record;
        let mut batch = None;
        while let Some(f) = next_frame(&mut rest)? {
            match f.msg.header_type() {
                MessageHeader::Schema => {
                    if st.plan.is_some() {
                        return Err(invalid("ipc: a second schema in one stream"));
                    }
                    let fb = f
                        .msg
                        .header_as_schema()
                        .ok_or_else(|| invalid("ipc: schema message has no schema"))?;
                    if fb.endianness() != Endianness::Little {
                        return Err(invalid("ipc: big-endian data is not supported"));
                    }
                    let n = schema_bytes(&fb, limits)?;
                    let s = arrow_ipc::convert::try_fb_to_schema(fb)
                        .map_err(|e| arrow("ipc: schema", e))?;
                    st.plan = Some(Arc::new(schema::compile(table, &s, &fb)?));
                    st.schema_bytes = n;
                }
                MessageHeader::DictionaryBatch => {
                    if batch.is_some() {
                        return Err(invalid("ipc: a dictionary after the record batch"));
                    }
                    let plan = st
                        .plan
                        .clone()
                        .ok_or_else(|| invalid("ipc: no schema yet"))?;
                    let d = f
                        .msg
                        .header_as_dictionary_batch()
                        .ok_or_else(|| invalid("ipc: bad dictionary batch"))?;
                    if !version_ok(f.msg.version()) {
                        return Err(invalid("ipc: unsupported metadata version"));
                    }
                    let data = d
                        .data()
                        .ok_or_else(|| invalid("ipc: dictionary batch has no data"))?;
                    let id = d.id();
                    if plan.skip.contains(&id) {
                        continue;
                    }
                    let value_type = plan
                        .keep
                        .get(&id)
                        .ok_or_else(|| invalid(format!("ipc: unknown dictionary id {id}")))?;
                    let bytes = declared(&data, f.body)?.0 + CHUNK_BYTES;
                    let held = st.dict_bytes();
                    let old = st.dicts.get(&id);
                    let (kept, chunks) = match (d.isDelta(), old) {
                        (false, old) => (held - old.map_or(0, |o| o.bytes), 1),
                        (true, Some(o)) => (held, o.chunks.len() + 1),
                        (true, None) => {
                            return Err(invalid("ipc: a delta dictionary with nothing to extend"));
                        }
                    };
                    if chunks > limits.max_dictionary_chunks {
                        return Err(too_large(format!(
                            "dictionary {id} has more than {} chunks",
                            limits.max_dictionary_chunks
                        )));
                    }
                    if others.saturating_add(kept).saturating_add(bytes)
                        > limits.max_dictionary_bytes
                    {
                        return Err(too_large(format!(
                            "dictionaries hold more than {} bytes",
                            limits.max_dictionary_bytes
                        )));
                    }
                    let values = compact(&decode(&data, f.body, f.msg.version(), value_type)?)?;
                    let dict = st.dicts.entry(id).or_insert_with(|| Dict {
                        chunks: Vec::new(),
                        bytes: 0,
                        checked: Checked::default(),
                        largest: 0,
                        long: 0,
                    });
                    if !d.isDelta() {
                        dict.chunks.clear();
                        dict.bytes = 0;
                        dict.checked = Checked::default();
                        dict.largest = 0;
                        dict.long = 0;
                    }
                    let (largest, long) = entry_stats(&values);
                    dict.largest = dict.largest.max(largest);
                    dict.long += long;
                    dict.chunks.push(values);
                    dict.bytes += bytes;
                }
                MessageHeader::RecordBatch => {
                    if batch.is_some() {
                        return Err(invalid("ipc: more than one record batch in a payload"));
                    }
                    let plan = st
                        .plan
                        .clone()
                        .ok_or_else(|| invalid("ipc: no schema yet"))?;
                    let rb = f
                        .msg
                        .header_as_record_batch()
                        .ok_or_else(|| invalid("ipc: bad record batch"))?;
                    if !version_ok(f.msg.version()) {
                        return Err(invalid("ipc: unsupported metadata version"));
                    }
                    rows(&rb, root, limits)?;
                    let buf = Buffer::from_slice_ref(f.body);
                    let none = HashMap::new();
                    let b = RecordBatchDecoder::try_new(
                        &buf,
                        rb,
                        plan.schema.clone(),
                        &none,
                        &f.msg.version(),
                    )
                    .map_err(|e| arrow("ipc: record batch", e))?
                    .with_projection(Some(plan.proj.as_slice()))
                    .read_record_batch()
                    .map_err(|e| arrow("ipc: record batch", e))?;
                    batch = Some((b, plan));
                }
                _ => return Err(invalid("ipc: unexpected message type")),
            }
        }
        let (batch, plan) = batch.ok_or_else(|| invalid("ipc: payload has no record batch"))?;
        let dicts = plan
            .dict_of
            .values()
            .filter_map(|r| Some((r.id, st.dicts.get(&r.id)?.chunks.clone())))
            .collect();
        let checked = plan
            .dict_of
            .values()
            .filter_map(|r| Some((r.id, st.dicts.get(&r.id)?.checked.clone())))
            .collect();
        Ok(Decoded {
            batch,
            plan,
            dicts,
            checked,
        })
    }
}

/// Decodes the values of a dictionary batch: a one-column batch of `value_type`.
fn decode(
    data: &arrow_ipc::RecordBatch<'_>,
    body: &[u8],
    version: MetadataVersion,
    value_type: &DataType,
) -> Result<ArrayRef, Error> {
    let schema = Arc::new(Schema::new(vec![Field::new("", value_type.clone(), true)]));
    let buf = Buffer::from_slice_ref(body);
    let none = HashMap::new();
    let b = RecordBatchDecoder::try_new(&buf, *data, schema, &none, &version)
        .map_err(|e| arrow("ipc: dictionary", e))?
        .read_record_batch()
        .map_err(|e| arrow("ipc: dictionary", e))?;
    Ok(b.column(0).clone())
}

/// A copy of a dictionary chunk that holds only the bytes its buffers
/// declare: the IPC body it was decoded from may hold bytes that no buffer
/// refers to, and a chunk outlives its message.
fn compact(a: &ArrayRef) -> Result<ArrayRef, Error> {
    let d = a.to_data();
    let copy = |b: &Buffer| Buffer::from_slice_ref(b.as_slice());
    let nulls = d
        .nulls()
        .map(|n| NullBuffer::new(BooleanBuffer::new(copy(n.buffer()), n.offset(), n.len())));
    let buffers = d.buffers().iter().map(copy).collect();
    let d = d
        .into_builder()
        .buffers(buffers)
        .nulls(nulls)
        .build()
        .map_err(|e| arrow("ipc: dictionary", e))?;
    Ok(make_array(d))
}
