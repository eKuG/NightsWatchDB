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
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::RecordBatchDecoder;
use arrow_ipc::{
    BodyCompressionMethod, CompressionType, Endianness, Message, MessageHeader, MetadataVersion,
    root_as_message,
};
use arrow_schema::{DataType, Field, Schema};

use crate::Limits;
use crate::error::{Error, arrow, invalid, too_large};
use crate::schema::{self, Plan, Spec};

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

/// The bytes a record batch or dictionary batch holds once decompressed, from
/// the sizes its buffers declare: nothing is decompressed or allocated. The
/// flag says that a buffer declares more than its frame could hold; the caller
/// refuses that after it has compared the size with its limit.
fn declared(rb: &arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<(u64, bool), Error> {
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
    let mut total = 0u64;
    let mut implausible = false;
    for b in bufs {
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
                    implausible |= (n as u64) > frame.saturating_mul(MAX_RATIO);
                    n as u64
                }
                _ => return Err(invalid("ipc: a compressed buffer declares a negative size")),
            }
        };
        total = total.saturating_add(n);
    }
    Ok((total, implausible))
}

/// The declared decompressed bytes of the messages of one payload, and
/// whether a buffer declares more than its frame could hold.
pub(crate) fn declared_payload(record: &[u8]) -> Result<(u64, bool), Error> {
    let mut rest = record;
    let mut total = 0u64;
    let mut implausible = false;
    while let Some(f) = next_frame(&mut rest)? {
        let rb = match f.msg.header_type() {
            MessageHeader::Schema => continue,
            MessageHeader::RecordBatch => f.msg.header_as_record_batch(),
            MessageHeader::DictionaryBatch => {
                f.msg.header_as_dictionary_batch().and_then(|d| d.data())
            }
            _ => return Err(invalid("ipc: unexpected message type")),
        };
        let rb = rb.ok_or_else(|| invalid("ipc: message has no data"))?;
        let (n, bad) = declared(&rb, f.body)?;
        total = total.saturating_add(n);
        implausible |= bad;
    }
    Ok((total, implausible))
}

/// The values of one dictionary: the chunks, oldest first.
struct Dict {
    chunks: Vec<ArrayRef>,
    bytes: u64,
}

/// The IPC stream of one payload type.
struct TypeState {
    schema_id: String,
    plan: Option<Arc<Plan>>,
    dicts: HashMap<i64, Dict>,
}

impl TypeState {
    fn bytes(&self) -> u64 {
        self.dicts.values().map(|d| d.bytes).sum()
    }
}

/// A payload decoded: its record batch and the dictionaries its columns use.
pub(crate) struct Decoded {
    pub batch: RecordBatch,
    pub plan: Arc<Plan>,
    pub dicts: HashMap<i64, Vec<ArrayRef>>,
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
    /// Bytes of dictionaries held, all payload types together.
    pub(crate) fn dictionary_bytes(&self) -> u64 {
        self.types.values().map(TypeState::bytes).sum()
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
                    dicts: HashMap::new(),
                },
            );
        }
        let others: u64 = self
            .types
            .iter()
            .filter(|(t, _)| **t != ty)
            .map(|(_, s)| s.bytes())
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
                    let s = arrow_ipc::convert::try_fb_to_schema(fb)
                        .map_err(|e| arrow("ipc: schema", e))?;
                    st.plan = Some(Arc::new(schema::compile(table, &s, &fb)?));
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
                    let (bytes, _) = declared(&data, f.body)?;
                    let held = st.bytes();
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
                    let values = decode(&data, f.body, f.msg.version(), value_type)?;
                    let dict = st.dicts.entry(id).or_insert_with(|| Dict {
                        chunks: Vec::new(),
                        bytes: 0,
                    });
                    if !d.isDelta() {
                        dict.chunks.clear();
                        dict.bytes = 0;
                    }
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
                    let (rows, max, what) = if root {
                        (rb.length(), limits.max_root_rows, "root")
                    } else {
                        (rb.length(), limits.max_child_rows, "child")
                    };
                    let rows =
                        u64::try_from(rows).map_err(|_| invalid("ipc: negative row count"))?;
                    if rows > max {
                        return Err(too_large(format!("more than {max} {what} rows")));
                    }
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
        Ok(Decoded { batch, plan, dicts })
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
