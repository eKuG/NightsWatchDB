//! Protobuf wire format: a bounds-checked reader for `BatchArrowRecords` and the
//! small writing helpers the OTLP output uses.

use crate::error::{Error, invalid};

/// Longest `schema_id` accepted. Senders use short counters; the state of a
/// stream keeps one per payload type.
const MAX_SCHEMA_ID: usize = 1024;

/// One `ArrowPayload` of a message; `record` borrows from the message.
pub(crate) struct Payload<'a> {
    pub schema_id: &'a str,
    pub ty: i32,
    pub record: &'a [u8],
}

/// A parsed `BatchArrowRecords`.
pub(crate) struct Message<'a> {
    pub batch_id: i64,
    pub payloads: Vec<Payload<'a>>,
}

fn varint(buf: &mut &[u8]) -> Result<u64, Error> {
    let mut v = 0u64;
    for i in 0..10 {
        let Some((&b, rest)) = buf.split_first() else {
            return Err(invalid("message: truncated varint"));
        };
        *buf = rest;
        if i == 9 && b > 1 {
            return Err(invalid("message: varint is longer than 64 bits"));
        }
        v |= u64::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err(invalid("message: varint is longer than 10 bytes"))
}

fn len_delimited<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let n = varint(buf)?;
    let n = usize::try_from(n)
        .ok()
        .filter(|n| *n <= buf.len())
        .ok_or_else(|| invalid("message: a length runs past the end of the message"))?;
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Ok(head)
}

/// Skips the value of a field of an unknown number or ignored content.
fn skip(wire: u64, buf: &mut &[u8]) -> Result<(), Error> {
    let fixed = |buf: &mut &[u8], n: usize| {
        if buf.len() < n {
            return Err(invalid("message: truncated fixed-width field"));
        }
        *buf = &buf[n..];
        Ok(())
    };
    match wire {
        0 => varint(buf).map(drop),
        1 => fixed(buf, 8),
        2 => len_delimited(buf).map(drop),
        5 => fixed(buf, 4),
        _ => Err(invalid("message: unsupported wire type")),
    }
}

fn payload(mut buf: &[u8]) -> Result<Payload<'_>, Error> {
    let (mut schema_id, mut ty, mut record) = ("", 0i32, &[][..]);
    while !buf.is_empty() {
        let tag = varint(&mut buf)?;
        match (tag >> 3, tag & 7) {
            (1, 2) => {
                let s = len_delimited(&mut buf)?;
                if s.len() > MAX_SCHEMA_ID {
                    return Err(invalid("arrow_payloads.schema_id is too long"));
                }
                schema_id = std::str::from_utf8(s)
                    .map_err(|_| invalid("arrow_payloads.schema_id is not UTF-8"))?;
            }
            // An enum is a varint; the low 32 bits are the value.
            (2, 0) => ty = varint(&mut buf)? as i32,
            (3, 2) => record = len_delimited(&mut buf)?,
            (_, w) => skip(w, &mut buf)?,
        }
    }
    Ok(Payload {
        schema_id,
        ty,
        record,
    })
}

/// Parses the message. `max_payloads` is checked while reading, so a message
/// full of empty payloads cannot grow the list.
pub(crate) fn parse(mut buf: &[u8], max_payloads: usize) -> Result<Message<'_>, Error> {
    let mut batch_id = 0i64;
    let mut payloads = Vec::new();
    while !buf.is_empty() {
        let tag = varint(&mut buf)?;
        match (tag >> 3, tag & 7) {
            (1, 0) => batch_id = varint(&mut buf)? as i64,
            (2, 2) => {
                if payloads.len() >= max_payloads {
                    return Err(crate::error::too_large(format!(
                        "message has more than {max_payloads} payloads"
                    )));
                }
                payloads.push(payload(len_delimited(&mut buf)?)?);
            }
            // `headers` (3) and anything unknown are ignored.
            (_, w) => skip(w, &mut buf)?,
        }
    }
    Ok(Message { batch_id, payloads })
}

// ---- writing ----

pub(crate) fn varint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

pub(crate) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Size of a length-delimited field with a body of `len` bytes and a one-byte tag.
pub(crate) fn wrap(len: u64) -> u64 {
    1 + varint_len(len) as u64 + len
}

/// A field header: tag (field numbers below 16 only) and body length.
pub(crate) fn put_ld(out: &mut Vec<u8>, field: u8, len: u64) {
    out.push(field << 3 | 2);
    put_varint(out, len);
}

pub(crate) fn put_str(out: &mut Vec<u8>, field: u8, s: &[u8]) {
    put_ld(out, field, s.len() as u64);
    out.extend_from_slice(s);
}

pub(crate) fn put_fixed64(out: &mut Vec<u8>, field: u8, v: u64) {
    out.push(field << 3 | 1);
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_fixed32(out: &mut Vec<u8>, field: u8, v: u32) {
    put_varint(out, u64::from(field) << 3 | 5);
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_uint(out: &mut Vec<u8>, field: u8, v: u64) {
    out.push(field << 3);
    put_varint(out, v);
}

/// Where an OTLP message goes: into a buffer, or only into a byte count. The
/// code that lays a message out is written once against this trait, so the
/// size it reports is the size it writes.
pub(crate) trait Sink {
    /// A tag with a length; the body follows through `data` or `nested`.
    fn head(&mut self, field: u8, len: u64);
    fn data(&mut self, b: &[u8]);
    fn num(&mut self, field: u8, v: u64);
    fn fixed64(&mut self, field: u8, v: u64);
    fn fixed32(&mut self, field: u8, v: u32);
    /// A body of `n` bytes that is only built when writing.
    fn nested(
        &mut self,
        n: u64,
        f: &mut dyn FnMut(&mut Vec<u8>) -> Result<(), Error>,
    ) -> Result<(), Error>;
    fn bytes(&mut self, field: u8, b: &[u8]) {
        self.head(field, b.len() as u64);
        self.data(b);
    }
    /// Adds `n` bytes that are already measured. Only a counter takes them;
    /// a writer returns false and the caller writes the bytes itself.
    fn add_len(&mut self, _n: u64) -> bool {
        false
    }
}

/// The size of what would be written.
pub(crate) struct Count(pub u64);

impl Sink for Count {
    fn add_len(&mut self, n: u64) -> bool {
        self.0 += n;
        true
    }
    fn head(&mut self, _: u8, len: u64) {
        self.0 += 1 + varint_len(len) as u64;
    }
    fn data(&mut self, b: &[u8]) {
        self.0 += b.len() as u64;
    }
    fn num(&mut self, _: u8, v: u64) {
        self.0 += 1 + varint_len(v) as u64;
    }
    fn fixed64(&mut self, _: u8, _: u64) {
        self.0 += 9;
    }
    fn fixed32(&mut self, field: u8, _: u32) {
        self.0 += 4 + varint_len(u64::from(field) << 3 | 5) as u64;
    }
    fn nested(
        &mut self,
        n: u64,
        _: &mut dyn FnMut(&mut Vec<u8>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.0 += n;
        Ok(())
    }
}

impl Sink for Vec<u8> {
    fn head(&mut self, field: u8, len: u64) {
        put_ld(self, field, len);
    }
    fn data(&mut self, b: &[u8]) {
        self.extend_from_slice(b);
    }
    fn num(&mut self, field: u8, v: u64) {
        put_uint(self, field, v);
    }
    fn fixed64(&mut self, field: u8, v: u64) {
        put_fixed64(self, field, v);
    }
    fn fixed32(&mut self, field: u8, v: u32) {
        put_fixed32(self, field, v);
    }
    fn nested(
        &mut self,
        n: u64,
        f: &mut dyn FnMut(&mut Vec<u8>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let before = self.len();
        f(self)?;
        if (self.len() - before) as u64 != n {
            return Err(invalid("internal: a length was computed wrong"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_len_matches_put_varint() {
        for v in [0u64, 1, 127, 128, 16383, 16384, u32::MAX as u64, u64::MAX] {
            let mut b = Vec::new();
            put_varint(&mut b, v);
            assert_eq!(b.len(), varint_len(v), "{v}");
            let mut s = &b[..];
            assert_eq!(varint(&mut s).unwrap(), v);
        }
    }

    #[test]
    fn rejects_overlong_varint_and_groups() {
        let mut s = &[0xffu8; 10][..];
        assert!(varint(&mut s).is_err());
        let mut s = &[0x80u8; 3][..];
        assert!(varint(&mut s).is_err());
        assert!(parse(&[0x0b], 4).is_err(), "start-group wire type");
    }
}
