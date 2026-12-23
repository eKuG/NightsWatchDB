//! Attributes that name their key or their strings by index into the string
//! table, rewritten into plain OTLP bytes.

use super::Stop;
use super::dict::Dict;
use crate::MAX_DEPTH;
use crate::wire::{Cur, Wire, put_varint};

pub(super) const TOO_BIG: &str = "an attribute, resource or scope is over 64 KiB";
/// Moved bytes cost one byte of budget for this many, so that a request can
/// make the resolver move at most this many times its budget.
pub(super) const MOVED_PER_BYTE: usize = 16;
const TOO_DEEP: &str = "an attribute value is nested too deeply";

/// Where the plain bytes go. Writing past `max` is refused before the copy.
pub(super) struct Out<'b> {
    pub(super) buf: &'b mut Vec<u8>,
    pub(super) max: usize,
    /// Set when an index was followed, so the plain bytes differ from the
    /// bytes received.
    pub(super) referenced: bool,
    /// Bytes moved to put lengths before nested bodies: at most the bytes
    /// written times twice the depth.
    pub(super) moved: usize,
}

impl Out<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Stop> {
        if bytes.len() > self.max.saturating_sub(self.buf.len()) {
            return Err(Stop::Reject(TOO_BIG));
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    fn varint(&mut self, v: u64) -> Result<(), Stop> {
        let mut tmp = Vec::with_capacity(10);
        put_varint(&mut tmp, v);
        self.put(&tmp)
    }

    pub(super) fn bytes_field(&mut self, field: u32, bytes: &[u8]) -> Result<(), Stop> {
        self.varint(u64::from(field) << 3 | 2)?;
        self.varint(bytes.len() as u64)?;
        self.put(bytes)
    }

    /// A length-delimited field whose body `f` writes.
    pub(super) fn message(
        &mut self,
        field: u32,
        f: impl FnOnce(&mut Self) -> Result<(), Stop>,
    ) -> Result<(), Stop> {
        self.varint(u64::from(field) << 3 | 2)?;
        let start = self.buf.len();
        f(self)?;
        let mut len = Vec::with_capacity(10);
        put_varint(&mut len, (self.buf.len() - start) as u64);
        if len.len() > self.max.saturating_sub(self.buf.len()) {
            return Err(Stop::Reject(TOO_BIG));
        }
        self.moved += self.buf.len() - start;
        self.buf.splice(start..start, len);
        Ok(())
    }

    /// Copies the field whose tag `c` has just read, unchanged.
    fn copy(&mut self, field: u32, wire: Wire, c: &mut Cur<'_>) -> Result<(), Stop> {
        let tag = u64::from(field) << 3;
        match wire {
            Wire::Varint => {
                let v = c.varint()?;
                self.varint(tag)?;
                self.varint(v)
            }
            Wire::Fixed64 => {
                let v = c.fixed64()?;
                self.varint(tag | 1)?;
                self.put(&v.to_le_bytes())
            }
            Wire::Len => {
                let v = c.len_delimited()?;
                self.bytes_field(field, v)
            }
            Wire::Fixed32 => {
                let v = c.fixed32()?;
                self.varint(tag | 5)?;
                self.put(&v.to_le_bytes())
            }
        }
    }
}

/// Writes the body of the plain form of `KeyValue` `kv`: the inline key when
/// it is not empty, else the string its `key_strindex` names, then the value.
fn key_value(dict: &mut Dict<'_>, kv: &[u8], depth: usize, out: &mut Out<'_>) -> Result<(), Stop> {
    let (mut inline, mut index, mut has_index) = (&[][..], 0i32, false);
    let mut c = Cur::new(kv);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => inline = c.expect_len(w)?,
            3 => (index, has_index) = (c.expect_varint(w)? as i32, true),
            _ => c.skip(w)?,
        }
    }
    let key = if inline.is_empty() {
        dict.string(index)?.as_bytes()
    } else {
        inline
    };
    out.referenced |= has_index || (inline.is_empty() && !key.is_empty());
    if !key.is_empty() {
        out.bytes_field(1, key)?;
    }
    let mut c = Cur::new(kv);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 | 3 => c.skip(w)?,
            2 => {
                let value = c.expect_len(w)?;
                out.message(2, |out| any_value(dict, value, depth, out))?;
            }
            _ => out.copy(f, w, &mut c)?,
        }
    }
    Ok(())
}

/// Writes the body of an `AnyValue` with every string reference replaced by
/// the string. Each member stays where it was, so the last one still wins.
pub(super) fn any_value(
    dict: &mut Dict<'_>,
    value: &[u8],
    depth: usize,
    out: &mut Out<'_>,
) -> Result<(), Stop> {
    if depth >= MAX_DEPTH {
        return Err(Stop::Reject(TOO_DEEP));
    }
    let mut c = Cur::new(value);
    while let Some((f, w)) = c.next_field()? {
        match f {
            // ArrayValue and KeyValueList: field 1 repeats.
            5 | 6 => {
                let list = c.expect_len(w)?;
                out.message(f, |out| {
                    let mut c = Cur::new(list);
                    while let Some((g, w)) = c.next_field()? {
                        if g != 1 {
                            out.copy(g, w, &mut c)?;
                            continue;
                        }
                        let item = c.expect_len(w)?;
                        out.message(1, |out| {
                            if f == 5 {
                                any_value(dict, item, depth + 1, out)
                            } else {
                                key_value(dict, item, depth + 1, out)
                            }
                        })?;
                    }
                    Ok(())
                })?;
            }
            8 => {
                let index = c.expect_varint(w)? as i32;
                out.referenced = true;
                let s = dict.string(index)?;
                out.bytes_field(1, s.as_bytes())?;
            }
            _ => out.copy(f, w, &mut c)?,
        }
    }
    Ok(())
}

/// Writes a `Resource` or `InstrumentationScope` with the attributes in field
/// `attributes` made plain and every other field unchanged.
pub(super) fn message(
    dict: &mut Dict<'_>,
    msg: &[u8],
    attributes: u32,
    out: &mut Out<'_>,
) -> Result<(), Stop> {
    let mut c = Cur::new(msg);
    while let Some((f, w)) = c.next_field()? {
        if f == attributes {
            let kv = c.expect_len(w)?;
            out.message(f, |out| key_value(dict, kv, 0, out))?;
        } else {
            out.copy(f, w, &mut c)?;
        }
    }
    Ok(())
}
