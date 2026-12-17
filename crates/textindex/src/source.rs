//! Positioned reads, and the buffered counting writer used by the writers.

use std::io::{self, Write};

pub use nwdb_core::ReadAt;

/// Reads `len` bytes at `offset` after checking that they lie inside a source
/// of `total` bytes. The check comes before the allocation, so a length taken
/// from a damaged file can never size a buffer larger than the file.
pub(crate) fn read_checked<S: ReadAt + ?Sized>(
    src: &S,
    total: u64,
    offset: u64,
    len: u64,
    what: &str,
) -> nwdb_core::Result<Vec<u8>> {
    read_checked_with(src, total, offset, len, what, false)
}

/// [`read_checked`] for bytes the reader keeps (a directory, an index read at
/// open): the source is asked for them with [`ReadAt::read_once`].
pub(crate) fn read_checked_once<S: ReadAt + ?Sized>(
    src: &S,
    total: u64,
    offset: u64,
    len: u64,
    what: &str,
) -> nwdb_core::Result<Vec<u8>> {
    read_checked_with(src, total, offset, len, what, true)
}

fn read_checked_with<S: ReadAt + ?Sized>(
    src: &S,
    total: u64,
    offset: u64,
    len: u64,
    what: &str,
    once: bool,
) -> nwdb_core::Result<Vec<u8>> {
    let end = offset.checked_add(len);
    if end.is_none_or(|e| e > total) {
        return Err(nwdb_core::Error::corrupt(format!(
            "{what} lies outside the file"
        )));
    }
    let len = usize::try_from(len)
        .map_err(|_| nwdb_core::Error::corrupt(format!("{what} is too large")))?;
    let mut buf = vec![0u8; len];
    if once {
        src.read_once(&mut buf, offset)?;
    } else {
        src.read_exact_at(&mut buf, offset)?;
    }
    Ok(buf)
}

/// A buffered writer that counts the bytes it has accepted.
pub(crate) struct Sink<W: Write> {
    inner: W,
    buf: Vec<u8>,
    pos: u64,
}

const SINK_BUF: usize = 64 * 1024;

impl<W: Write> Sink<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(SINK_BUF),
            pos: 0,
        }
    }

    /// Bytes accepted so far.
    pub fn pos(&self) -> u64 {
        self.pos
    }

    pub fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.pos += bytes.len() as u64;
        if self.buf.len() + bytes.len() > SINK_BUF {
            self.inner.write_all(&self.buf)?;
            self.buf.clear();
        }
        if bytes.len() >= SINK_BUF {
            self.inner.write_all(bytes)
        } else {
            self.buf.extend_from_slice(bytes);
            Ok(())
        }
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.inner.write_all(&self.buf)?;
        self.buf.clear();
        self.inner.flush()
    }
}
