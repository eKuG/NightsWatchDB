//! A bounded reader for the CBOR the sender uses for map and slice values, and
//! the OTLP `AnyValue` it turns into.
//!
//! The sender writes a map as an indefinite-length map with text keys and a
//! slice as an indefinite-length array; scalars are text, integers, floats,
//! byte strings, booleans and null. Anything else (tags, non-text keys,
//! integers outside `i64`, simple values) is refused, as the reference
//! consumer does. Nothing here allocates from a length the input declares:
//! items are pushed one at a time as they are read, and strings are never
//! copied, so a parse holds at most [`scratch_bytes`].

use crate::error::{Error, invalid, too_large};
use crate::wire::{put_fixed64, put_ld, put_uint, varint_len, wrap};

/// A string as it is in the input: one definite-length string, or the chunks
/// of an indefinite-length one with their heads, which are written one after
/// another. Text is checked as UTF-8 chunk by chunk, so the whole is too.
#[derive(Clone, Copy)]
pub(crate) struct Text<'a> {
    raw: &'a [u8],
    len: u32,
    chunked: bool,
}

impl Text<'_> {
    fn len(&self) -> u64 {
        u64::from(self.len)
    }

    /// The string as field `field`.
    fn put(&self, out: &mut Vec<u8>, field: u8) {
        put_ld(out, field, self.len());
        if !self.chunked {
            out.extend_from_slice(self.raw);
            return;
        }
        let mut p = Parser {
            rest: self.raw,
            items: Vec::new(),
            max_depth: 0,
            max_items: 0,
        };
        // Every chunk head was read once already, so none of these fail.
        while let Ok(b) = p.byte() {
            if let Ok(Some(n)) = p.arg(b & 31)
                && let Ok(s) = p.take(n as usize)
            {
                out.extend_from_slice(s);
            }
        }
    }
}

pub(crate) enum Node<'a> {
    Empty,
    Str(Text<'a>),
    Int(i64),
    Double(f64),
    Bool(bool),
    Bytes(Text<'a>),
    /// Element count; the elements follow.
    Arr(u32),
    /// Pair count; each pair is a `Str` key followed by the value's subtree.
    Map(u32),
}

/// A parsed value in preorder.
pub(crate) struct Item<'a> {
    node: Node<'a>,
    /// Length of the `AnyValue` message body this value becomes.
    len: u32,
    /// For containers: length of the `ArrayValue` / `KeyValueList` body.
    inner: u32,
}

struct Parser<'a> {
    rest: &'a [u8],
    items: Vec<Item<'a>>,
    max_depth: usize,
    max_items: usize,
}

fn length(n: u64) -> Result<u32, Error> {
    u32::try_from(n).map_err(|_| too_large("a CBOR value is longer than 4 GiB as OTLP"))
}

fn half(bits: u16) -> f64 {
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exp = i32::from((bits >> 10) & 0x1f);
    let frac = f64::from(bits & 0x3ff);
    match exp {
        0 => sign * frac * 2f64.powi(-24),
        31 if frac == 0.0 => sign * f64::INFINITY,
        31 => f64::NAN,
        _ => sign * (1.0 + frac / 1024.0) * 2f64.powi(exp - 15),
    }
}

impl<'a> Parser<'a> {
    fn byte(&mut self) -> Result<u8, Error> {
        let (&b, rest) = self
            .rest
            .split_first()
            .ok_or_else(|| invalid("cbor: truncated"))?;
        self.rest = rest;
        Ok(b)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        if self.rest.len() < n {
            return Err(invalid("cbor: truncated"));
        }
        let (head, rest) = self.rest.split_at(n);
        self.rest = rest;
        Ok(head)
    }

    /// The argument of an initial byte; `None` for the indefinite marker.
    fn arg(&mut self, info: u8) -> Result<Option<u64>, Error> {
        Ok(Some(match info {
            0..=23 => u64::from(info),
            24 => u64::from(self.byte()?),
            25 => u64::from(u16::from_be_bytes(self.take(2)?.try_into().unwrap())),
            26 => u64::from(u32::from_be_bytes(self.take(4)?.try_into().unwrap())),
            27 => u64::from_be_bytes(self.take(8)?.try_into().unwrap()),
            31 => return Ok(None),
            _ => return Err(invalid("cbor: reserved additional information")),
        }))
    }

    fn push(&mut self, node: Node<'a>, len: u64, inner: u64) -> Result<usize, Error> {
        if self.items.len() >= self.max_items {
            return Err(too_large(format!(
                "a CBOR value has more than {} elements",
                self.max_items
            )));
        }
        self.items.push(Item {
            node,
            len: length(len)?,
            inner: length(inner)?,
        });
        Ok(self.items.len() - 1)
    }

    fn at_break(&mut self) -> Result<bool, Error> {
        match self.rest.first() {
            None => Err(invalid("cbor: truncated")),
            Some(0xff) => {
                self.rest = &self.rest[1..];
                Ok(true)
            }
            Some(_) => Ok(false),
        }
    }

    /// A byte or text string (`major` 2 or 3) whose initial byte is read.
    fn string(&mut self, major: u8, info: u8) -> Result<Text<'a>, Error> {
        let start = self.rest;
        match self.arg(info)? {
            Some(n) => {
                let n = usize::try_from(n)
                    .ok()
                    .filter(|n| *n <= self.rest.len())
                    .ok_or_else(|| invalid("cbor: truncated"))?;
                let s = self.take(n)?;
                if major == 3 && std::str::from_utf8(s).is_err() {
                    return Err(invalid("cbor: text is not UTF-8"));
                }
                Ok(Text {
                    raw: s,
                    len: length(n as u64)?,
                    chunked: false,
                })
            }
            None => {
                let mut len = 0u64;
                while !self.at_break()? {
                    let b = self.byte()?;
                    let info = b & 31;
                    if b >> 5 != major || info == 31 {
                        return Err(invalid("cbor: bad chunk in an indefinite string"));
                    }
                    len += self.string(major, info)?.len();
                }
                // The chunks, without the break that ends them.
                let used = start.len() - self.rest.len() - 1;
                Ok(Text {
                    raw: &start[..used],
                    len: length(len)?,
                    chunked: true,
                })
            }
        }
    }

    fn text(&mut self, b: u8) -> Result<Text<'a>, Error> {
        if b >> 5 != 3 {
            return Err(invalid("cbor: map key is not text"));
        }
        self.string(3, b & 31)
    }

    fn value(&mut self, depth: usize) -> Result<usize, Error> {
        let b = self.byte()?;
        let (major, info) = (b >> 5, b & 31);
        match major {
            0 => {
                let v = self
                    .arg(info)?
                    .ok_or_else(|| invalid("cbor: bad integer"))?;
                let v = i64::try_from(v).map_err(|_| invalid("cbor: integer out of range"))?;
                self.push(Node::Int(v), 1 + varint_len(v as u64) as u64, 0)
            }
            1 => {
                let v = self
                    .arg(info)?
                    .ok_or_else(|| invalid("cbor: bad integer"))?;
                let v = i64::try_from(v).map_err(|_| invalid("cbor: integer out of range"))?;
                let v = -1 - v;
                self.push(Node::Int(v), 1 + varint_len(v as u64) as u64, 0)
            }
            2 => {
                let s = self.string(2, info)?;
                self.push(Node::Bytes(s), wrap(s.len()), 0)
            }
            3 => {
                let s = self.string(3, info)?;
                self.push(Node::Str(s), wrap(s.len()), 0)
            }
            4 | 5 => {
                if depth + 1 > self.max_depth {
                    return Err(too_large(format!(
                        "a CBOR value is nested deeper than {}",
                        self.max_depth
                    )));
                }
                let n = self.arg(info)?;
                let idx = self.push(Node::Empty, 0, 0)?;
                let (mut count, mut inner) = (0u64, 0u64);
                // A definite count is only a bound for the loop: every element
                // takes at least one byte, so it cannot exceed what is left.
                if n.is_some_and(|n| n > self.rest.len() as u64 * (major as u64 - 3)) {
                    return Err(invalid("cbor: container count runs past the input"));
                }
                loop {
                    match n {
                        Some(n) if count == n => break,
                        Some(_) => {}
                        None if self.at_break()? => break,
                        None => {}
                    }
                    if major == 4 {
                        let child = self.value(depth + 1)?;
                        inner += wrap(u64::from(self.items[child].len));
                    } else {
                        let kb = self.byte()?;
                        let key = self.text(kb)?;
                        let klen = key.len();
                        self.push(Node::Str(key), 0, 0)?;
                        let child = self.value(depth + 1)?;
                        let vlen = u64::from(self.items[child].len);
                        let kv = if klen > 0 { wrap(klen) } else { 0 } + wrap(vlen);
                        inner += wrap(kv);
                    }
                    count += 1;
                }
                let count32 = length(count)?;
                let it = &mut self.items[idx];
                it.node = if major == 4 {
                    Node::Arr(count32)
                } else {
                    Node::Map(count32)
                };
                it.inner = length(inner)?;
                it.len = length(wrap(inner))?;
                Ok(idx)
            }
            6 => Err(invalid("cbor: tagged values are not supported")),
            _ => match info {
                20 | 21 => self.push(Node::Bool(info == 21), 2, 0),
                22 | 23 => self.push(Node::Empty, 0, 0),
                25 => {
                    let bits = u16::from_be_bytes(self.take(2)?.try_into().unwrap());
                    self.push(Node::Double(half(bits)), 9, 0)
                }
                26 => {
                    let v = f32::from_be_bytes(self.take(4)?.try_into().unwrap());
                    self.push(Node::Double(f64::from(v)), 9, 0)
                }
                27 => {
                    let v = f64::from_be_bytes(self.take(8)?.try_into().unwrap());
                    self.push(Node::Double(v), 9, 0)
                }
                _ => Err(invalid("cbor: unsupported simple value")),
            },
        }
    }
}

/// The most one parse of a value of `bytes` bytes holds at a time with
/// `max_items` items: its item list, sized once, as an item takes at least
/// one byte.
pub(crate) fn scratch_bytes(bytes: u64, max_items: usize) -> u64 {
    bytes
        .min(max_items as u64)
        .saturating_mul(std::mem::size_of::<Item<'_>>() as u64)
}

/// Parses exactly one CBOR data item. `max_depth` bounds the nesting of arrays
/// and maps; `max_items` bounds the number of values and keys in all.
pub(crate) fn parse(
    data: &[u8],
    max_depth: usize,
    max_items: usize,
) -> Result<Vec<Item<'_>>, Error> {
    let mut p = Parser {
        rest: data,
        items: Vec::with_capacity(max_items.min(data.len())),
        max_depth,
        max_items,
    };
    p.value(0)?;
    if !p.rest.is_empty() {
        return Err(invalid("cbor: bytes after the value"));
    }
    Ok(p.items)
}

/// Length of the `AnyValue` body of a parsed value.
pub(crate) fn body_len(items: &[Item<'_>]) -> u64 {
    u64::from(items[0].len)
}

/// Writes the `AnyValue` body of the value at `i`; returns the index after its subtree.
fn write_at(items: &[Item<'_>], i: usize, out: &mut Vec<u8>) -> usize {
    let it = &items[i];
    match &it.node {
        Node::Empty => i + 1,
        Node::Str(s) => {
            s.put(out, 1);
            i + 1
        }
        Node::Bool(b) => {
            put_uint(out, 2, u64::from(*b));
            i + 1
        }
        Node::Int(v) => {
            put_uint(out, 3, *v as u64);
            i + 1
        }
        Node::Double(v) => {
            put_fixed64(out, 4, v.to_bits());
            i + 1
        }
        Node::Bytes(b) => {
            b.put(out, 7);
            i + 1
        }
        Node::Arr(n) => {
            put_ld(out, 5, u64::from(it.inner));
            let mut next = i + 1;
            for _ in 0..*n {
                put_ld(out, 1, u64::from(items[next].len));
                next = write_at(items, next, out);
            }
            next
        }
        Node::Map(n) => {
            put_ld(out, 6, u64::from(it.inner));
            let mut next = i + 1;
            for _ in 0..*n {
                let Node::Str(key) = &items[next].node else {
                    unreachable!("a map key is always text")
                };
                let vlen = u64::from(items[next + 1].len);
                let klen = key.len();
                let kv = if klen > 0 { wrap(klen) } else { 0 } + wrap(vlen);
                put_ld(out, 1, kv);
                // The reference marshaller writes fields from the highest
                // number down, so the value comes before the key.
                put_ld(out, 2, vlen);
                next = write_at(items, next + 1, out);
                if klen > 0 {
                    key.put(out, 1);
                }
            }
            next
        }
    }
}

pub(crate) fn write_body(items: &[Item<'_>], out: &mut Vec<u8>) {
    write_at(items, 0, out);
}
