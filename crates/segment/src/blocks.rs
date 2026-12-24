//! Compressed blocks of records, a table with the first trace id of each, and
//! the checks and the lookup that go with them: the part of the annotation
//! file and of `logs.idx` that does not depend on what a record holds. What
//! comes after the table, the footer, is the caller's.
//!
//! A block is a zstd frame of whole records, closed once it holds
//! [`BLOCK_TARGET_BYTES`] uncompressed bytes. The table has [`ENTRY_BYTES`]
//! per block: `first_key[16] | offset u64 | clen u32 | ulen u32 | crc32c
//! u32` of the compressed bytes, all little-endian. A file is the blocks, the
//! table, then the footer. A key is 16 bytes compared as bytes: a trace id, or
//! whatever else the file's records are ordered by.

use nwdb_core::{Error, ReadAt, Result};
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The key records are ordered by: 16 bytes, compared as bytes.
pub(crate) type Key = [u8; 16];

/// Bytes of a block's entry in the table.
pub(crate) const ENTRY_BYTES: usize = 36;
/// A block is closed once it holds this many uncompressed bytes.
const BLOCK_TARGET_BYTES: usize = 16 * 1024;
/// The most uncompressed bytes a block may declare.
pub(crate) const MAX_ULEN: u32 = 32 * 1024;
/// The most compressed bytes a block may declare: what zstd can make of
/// [`MAX_ULEN`] bytes, rounded up.
const MAX_CLEN: u32 = 2 * MAX_ULEN;
const ZSTD_LEVEL: i32 = 3;

pub(crate) fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

pub(crate) fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().expect("8 bytes"))
}

pub(crate) fn i64_at(b: &[u8], at: usize) -> i64 {
    u64_at(b, at) as i64
}

/// Writes the blocks of a file and keeps its table.
pub(crate) struct BlockWriter {
    file: File,
    /// Bytes of compressed blocks written so far.
    written: u64,
    /// The open block: whole records, uncompressed.
    block: Vec<u8>,
    block_first: Option<Key>,
    /// [`ENTRY_BYTES`] for each closed block.
    table: Vec<u8>,
}

impl BlockWriter {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            written: 0,
            block: Vec::new(),
            block_first: None,
            table: Vec::new(),
        }
    }

    /// Adds one record with `key` to the open block, `encode` appending its
    /// bytes, and closes the block if it has reached its size.
    pub(crate) fn record(&mut self, key: Key, encode: impl FnOnce(&mut Vec<u8>)) -> Result<()> {
        if self.block.is_empty() {
            self.block_first = Some(key);
        }
        encode(&mut self.block);
        if self.block.len() >= BLOCK_TARGET_BYTES {
            self.close_block()?;
        }
        Ok(())
    }

    /// Blocks closed so far.
    pub(crate) fn blocks_written(&self) -> u64 {
        (self.table.len() / ENTRY_BYTES) as u64
    }

    /// Closes the open block, if there is one.
    pub(crate) fn close_block(&mut self) -> Result<()> {
        let Some(first) = self.block_first.take() else {
            return Ok(());
        };
        let packed = zstd::bulk::compress(&self.block, ZSTD_LEVEL).map_err(Error::other)?;
        (&self.file).write_all(&packed)?;
        self.table.extend_from_slice(&first);
        self.table.extend_from_slice(&self.written.to_le_bytes());
        self.table
            .extend_from_slice(&(packed.len() as u32).to_le_bytes());
        self.table
            .extend_from_slice(&(self.block.len() as u32).to_le_bytes());
        self.table
            .extend_from_slice(&crc32c::crc32c(&packed).to_le_bytes());
        self.written += packed.len() as u64;
        self.block.clear();
        Ok(())
    }

    /// The checksum the footer records for the table.
    pub(crate) fn table_crc(&self) -> u32 {
        crc32c::crc32c(&self.table)
    }

    /// Writes the table and then `footer`, syncs the file, and returns its
    /// length. The last block must have been closed.
    pub(crate) fn finish(&self, footer: &[u8]) -> Result<u64> {
        (&self.file).write_all(&self.table)?;
        (&self.file).write_all(footer)?;
        self.file.sync_all()?;
        Ok(self.written + self.table.len() as u64 + footer.len() as u64)
    }
}

struct Entry {
    first: Key,
    offset: u64,
    clen: u32,
    ulen: u32,
    crc: u32,
}

/// The open blocks of a file: the table, held in memory, and the file.
/// Nothing is held per record.
pub(crate) struct Blocks {
    file: Arc<dyn ReadAt>,
    name: &'static str,
    /// [`ENTRY_BYTES`] for each block.
    pub(crate) table: Vec<u8>,
    read: AtomicU64,
}

impl Blocks {
    /// Reads the table of the `blocks` blocks of `file`, which is `len` bytes
    /// with a footer of `footer_bytes` at the end and the table before it, and
    /// checks, in this order: that the table fits (before anything sized by the
    /// file's content is allocated), that the blocks, table and footer add up
    /// to the file, the table's checksum against `table_crc`, that blocks are
    /// contiguous from offset 0, that first keys do not decrease, and that
    /// every block's lengths are within their ceilings. A file of no blocks
    /// passes; whether it may have none is for the caller. Errors are
    /// [`Error::Corrupt`] naming `name`.
    pub(crate) fn open(
        file: impl ReadAt + 'static,
        name: &'static str,
        len: u64,
        footer_bytes: usize,
        blocks: u64,
        table_crc: u32,
    ) -> Result<Self> {
        let bad = |msg: String| Error::corrupt_in(name, msg);
        let table_bytes = blocks
            .checked_mul(ENTRY_BYTES as u64)
            .filter(|t| t.saturating_add(footer_bytes as u64) <= len)
            .ok_or_else(|| bad(format!("{blocks} blocks do not fit in {len} bytes")))?;
        let mut table = vec![0u8; table_bytes as usize];
        file.read_once(&mut table, len - footer_bytes as u64 - table_bytes)
            .map_err(|e| Error::read_failed(name, e))?;
        let r = Self {
            file: Arc::new(file),
            name,
            table,
            read: AtomicU64::new(0),
        };
        let clen_sum: u64 = (0..blocks as usize)
            .map(|i| u64::from(r.entry(i).clen))
            .sum();
        if clen_sum + table_bytes + footer_bytes as u64 != len {
            return Err(bad(format!(
                "file has {len} bytes but its blocks, table and footer add up to {}",
                clen_sum + table_bytes + footer_bytes as u64
            )));
        }
        if crc32c::crc32c(&r.table) != table_crc {
            return Err(bad("block table checksum mismatch".into()));
        }
        let mut next_offset = 0u64;
        let mut prev_first: Option<Key> = None;
        for i in 0..blocks as usize {
            let e = r.entry(i);
            if e.offset != next_offset {
                return Err(bad(format!(
                    "block {i} starts at {} but the one before it ends at {next_offset}",
                    e.offset
                )));
            }
            next_offset += u64::from(e.clen);
            if prev_first.is_some_and(|p| p > e.first) {
                return Err(bad(format!(
                    "block {i} has a smaller first key than block {}",
                    i - 1
                )));
            }
            prev_first = Some(e.first);
        }
        for i in 0..blocks as usize {
            let e = r.entry(i);
            if e.ulen == 0 || e.ulen > MAX_ULEN || e.clen == 0 || e.clen > MAX_CLEN {
                return Err(bad(format!(
                    "block {i} declares {} compressed and {} uncompressed bytes",
                    e.clen, e.ulen
                )));
            }
        }
        Ok(r)
    }

    pub(crate) fn len(&self) -> usize {
        self.table.len() / ENTRY_BYTES
    }

    fn entry(&self, i: usize) -> Entry {
        let b = &self.table[i * ENTRY_BYTES..(i + 1) * ENTRY_BYTES];
        Entry {
            first: b[0..16].try_into().expect("16 bytes"),
            offset: u64_at(b, 16),
            clen: u32_at(b, 24),
            ulen: u32_at(b, 28),
            crc: u32_at(b, 32),
        }
    }

    /// The first key of block `i`, from the table.
    pub(crate) fn first_key(&self, i: usize) -> Key {
        self.table[i * ENTRY_BYTES..i * ENTRY_BYTES + 16]
            .try_into()
            .expect("16 bytes")
    }

    /// Blocks loaded since open.
    pub(crate) fn blocks_read(&self) -> u64 {
        self.read.load(Ordering::Relaxed)
    }

    /// The blocks to read for the records of `key`, or for all of them when
    /// it is `None`, as a range of block numbers.
    pub(crate) fn range(&self, key: Option<Key>) -> (usize, usize) {
        let blocks = self.len();
        match key {
            None => (0, blocks),
            Some(t) => {
                // The first block whose successor starts at or after `t`:
                // the blocks before it end before `t`.
                let (mut lo, mut hi) = (0, blocks);
                while lo < hi {
                    let mid = (lo + hi) / 2;
                    if mid + 1 == blocks || self.first_key(mid + 1) >= t {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                let mut end = lo;
                while end < blocks && self.first_key(end) <= t {
                    end += 1;
                }
                (lo, end)
            }
        }
    }

    /// Tells a source that fetches over a network that blocks `lo..hi` are
    /// about to be read; they are next to each other in the file.
    pub(crate) fn announce(&self, lo: usize, hi: usize) -> Result<()> {
        if lo >= hi || !self.file.is_remote() {
            return Ok(());
        }
        let (first, last) = (self.entry(lo), self.entry(hi - 1));
        let range = first.offset..last.offset + u64::from(last.clen);
        self.file
            .prefetch(std::slice::from_ref(&range))
            .map_err(|e| Error::read_failed(self.name, e))
    }

    /// Reads block `i` into `comp` (its compressed bytes, checked against the
    /// table's checksum) and decompresses it into `raw`, which on success
    /// holds exactly the length the table declares.
    pub(crate) fn load(&self, i: usize, comp: &mut Vec<u8>, raw: &mut Vec<u8>) -> Result<()> {
        let bad = |msg: String| Error::corrupt_in(self.name, msg);
        let e = self.entry(i);
        comp.clear();
        comp.resize(e.clen as usize, 0);
        self.file
            .read_exact_at(comp, e.offset)
            .map_err(|err| match err.kind() {
                std::io::ErrorKind::UnexpectedEof => {
                    bad(format!("block {i} ends past the end of the file"))
                }
                _ => Error::Io(err),
            })?;
        self.read.fetch_add(1, Ordering::Relaxed);
        if crc32c::crc32c(comp) != e.crc {
            return Err(bad(format!("block {i}: checksum mismatch")));
        }
        // The capacity is the declared length, never what the frame says.
        let out = zstd::bulk::decompress(comp, e.ulen as usize)
            .map_err(|err| bad(format!("block {i} does not decompress ({err})")))?;
        if out.len() != e.ulen as usize {
            return Err(bad(format!(
                "block {i} decompresses to {} bytes, not {}",
                out.len(),
                e.ulen
            )));
        }
        *raw = out;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: &str = "records.idx";
    const FOOTER: usize = 8;

    /// Records of 20 bytes, the trace id and a row number, as `logs.idx` holds
    /// them: `per_trace` consecutive records for each of `traces` traces.
    fn write(dir: &std::path::Path, traces: u128, per_trace: u32) -> (u64, u64, u32) {
        let file = File::create_new(dir.join(NAME)).unwrap();
        let mut w = BlockWriter::new(file);
        let mut row = 0u32;
        for t in 1..=traces {
            for _ in 0..per_trace {
                w.record((t * 1000).to_be_bytes(), |b| {
                    b.extend_from_slice(&(t * 1000).to_be_bytes());
                    b.extend_from_slice(&row.to_le_bytes());
                })
                .unwrap();
                row += 1;
            }
        }
        w.close_block().unwrap();
        let len = w.finish(&[7u8; FOOTER]).unwrap();
        (len, w.blocks_written(), w.table_crc())
    }

    fn open(dir: &std::path::Path, len: u64, blocks: u64, crc: u32) -> Result<Blocks> {
        let file = File::open(dir.join(NAME)).unwrap();
        Blocks::open(file, NAME, len, FOOTER, blocks, crc)
    }

    #[test]
    fn records_of_twenty_bytes_round_trip_and_are_found_by_trace() {
        let tmp = tempfile::tempdir().unwrap();
        let (len, blocks, crc) = write(tmp.path(), 300, 10);
        // 3000 records of 20 bytes close a block at 16 KiB: 820 records each.
        assert_eq!(blocks, 4);
        assert_eq!(len, std::fs::metadata(tmp.path().join(NAME)).unwrap().len());
        let b = open(tmp.path(), len, blocks, crc).unwrap();
        assert_eq!(b.len(), 4);
        assert_eq!(b.range(None), (0, 4));

        let (mut comp, mut raw) = (Vec::new(), Vec::new());
        let mut rows = Vec::new();
        for i in 0..b.len() {
            b.load(i, &mut comp, &mut raw).unwrap();
            assert_eq!(raw.len() % 20, 0);
            assert_eq!(raw[..16], b.first_key(i));
            rows.extend(raw.chunks(20).map(|r| u32_at(r, 16)));
        }
        assert_eq!(rows, (0..3000).collect::<Vec<_>>());
        assert_eq!(b.blocks_read(), 4);

        // Every trace's rows are in the blocks `range` names, and only there.
        for t in 1..=300u128 {
            let key = (t * 1000).to_be_bytes();
            let (start, end) = b.range(Some(key));
            let mut found = Vec::new();
            for i in start..end {
                b.load(i, &mut comp, &mut raw).unwrap();
                found.extend(
                    raw.chunks(20)
                        .filter(|r| r[..16] == key)
                        .map(|r| u32_at(r, 16)),
                );
            }
            let first = (t as u32 - 1) * 10;
            assert_eq!(found, (first..first + 10).collect::<Vec<_>>(), "trace {t}");
        }
        // A trace between two others, and one past the last, have no blocks to
        // read or none that hold it.
        assert_eq!(b.range(Some(5u128.to_be_bytes())).0, 0);
        let (start, end) = b.range(Some(u128::MAX.to_be_bytes()));
        assert_eq!(start, end - 1);
    }

    #[test]
    fn a_trace_that_spans_blocks_is_found_in_all_of_them() {
        let tmp = tempfile::tempdir().unwrap();
        // One trace of 2000 records covers three blocks; a second follows.
        let file = File::create_new(tmp.path().join(NAME)).unwrap();
        let mut w = BlockWriter::new(file);
        for (t, n) in [(1u128, 2000u32), (2, 3)] {
            for row in 0..n {
                w.record(t.to_be_bytes(), |b| {
                    b.extend_from_slice(&t.to_be_bytes());
                    b.extend_from_slice(&row.to_le_bytes());
                })
                .unwrap();
            }
        }
        w.close_block().unwrap();
        let len = w.finish(&[0u8; FOOTER]).unwrap();
        let b = open(tmp.path(), len, w.blocks_written(), w.table_crc()).unwrap();
        assert_eq!(b.len(), 3);
        assert_eq!(b.range(Some(1u128.to_be_bytes())), (0, 3));
        assert_eq!(b.range(Some(2u128.to_be_bytes())), (2, 3));
    }

    #[test]
    fn a_file_of_no_blocks_opens_and_has_no_range() {
        let tmp = tempfile::tempdir().unwrap();
        let w = BlockWriter::new(File::create_new(tmp.path().join(NAME)).unwrap());
        let len = w.finish(&[0u8; FOOTER]).unwrap();
        assert_eq!(len, FOOTER as u64);
        let b = open(tmp.path(), len, 0, w.table_crc()).unwrap();
        assert_eq!(b.len(), 0);
        assert_eq!(b.range(None), (0, 0));
        assert_eq!(b.range(Some([1; 16])), (0, 0));
    }

    #[test]
    fn the_open_checks_name_the_file() {
        let tmp = tempfile::tempdir().unwrap();
        let (len, blocks, crc) = write(tmp.path(), 300, 10);
        for (len, blocks, crc, what) in [
            (len, u64::MAX, crc, "do not fit"),
            (len + 1, blocks, crc, "add up"),
            (len, blocks, crc ^ 1, "table checksum"),
        ] {
            let err = open(tmp.path(), len, blocks, crc).err().unwrap();
            let Error::Corrupt(m) = err else {
                panic!("{err:?}")
            };
            assert!(m.starts_with(NAME) && m.contains(what), "{m}");
        }
    }
}
