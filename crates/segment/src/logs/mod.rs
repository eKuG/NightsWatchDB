//! The log part: the log records of one time window, in the files of a part
//! with a Parquet main table. What it shares with the span part (the table
//! writer, the piece store, the text files and their search, the blocks of
//! the trace index) lives in the modules those use; this one holds what is
//! about log records: their order, `logs.idx` and the checks that bind the
//! files together. The format is described in the crate's `README.md`.

mod merge;
mod reader;
mod writer;

pub use merge::merge_log_parts;
pub use reader::LogPartReader;
pub use writer::LogPartWriter;

use crate::blocks::{i64_at, u32_at, u64_at};
use crate::index::FileChecksum;
use crate::spill::Pair;
use nwdb_core::{Error, Result};

/// Version of the log part format, recorded in `PartMeta::format_version` of a
/// log part and in the footer of `logs.idx`.
pub const LOG_FORMAT_VERSION: u32 = 1;
/// File name of the log rows inside a log part directory.
pub const LOGS_FILE: &str = "logs.parquet";
/// File name of the trace index of a log part: trace blocks, block table and
/// the footer that binds the other files.
pub const LOG_INDEX_FILE: &str = "logs.idx";

/// Most rows a log part may hold. A search that has a negation or a leaf over
/// more rows than a part has is refused (`SearchLimits::max_leaf_rows`, 10
/// million by default), so a part larger than that could not be searched.
pub const MAX_LOG_PART_ROWS: u64 = 10_000_000;

pub(crate) const MAGIC: &[u8; 4] = b"NWLG";
pub(crate) const FOOTER_BYTES: usize = 168;
/// Bytes of the footer at the end of `logs.idx`; its second field is the format version.
pub const LOG_INDEX_FOOTER_BYTES: usize = FOOTER_BYTES;
/// Bytes of a record of a trace block: `trace_id[16] | row u32`.
pub(crate) const RECORD_BYTES: usize = 20;

// 80 bytes of identity and counts, five files of 12 bytes, three 4-byte checksums,
// the tail of `logs.parquet` (offset u64, checksum u32) and the footer's own checksum.
const _: () = assert!(80 + 5 * 12 + 3 * 4 + 12 + 4 == FOOTER_BYTES);

/// Refuses a part written with another format version, saying so plainly. A
/// release that changes the format goes on reading this version.
pub fn check_log_format_version(found: u32) -> Result<()> {
    if found == LOG_FORMAT_VERSION {
        return Ok(());
    }
    Err(Error::corrupt(format!(
        "the log part has format version {found} but this build reads version \
         {LOG_FORMAT_VERSION}; {}",
        crate::writer::unread_version(found, LOG_FORMAT_VERSION)
    )))
}

/// What the footer of `logs.idx` holds: the identity of the part, its counts,
/// and the length and checksum of every other file.
pub(crate) struct Footer {
    pub part_id: u64,
    pub window_start_ns: i64,
    pub window_ns: i64,
    pub rows: u64,
    pub traces: u64,
    pub entries: u64,
    pub blocks: u64,
    pub min_time_ns: i64,
    pub max_time_ns: i64,
    pub logs: FileChecksum,
    pub pieces_blk: FileChecksum,
    pub pieces_idx: FileChecksum,
    pub text_index: FileChecksum,
    pub text_rows: FileChecksum,
    pub text_index_footer: u32,
    pub text_rows_footer: u32,
    pub table_crc: u32,
    /// Where the tail of `logs.parquet` that the open reads starts (the page
    /// indexes, then the Parquet footer, to the end of the file) and the
    /// CRC-32C of those bytes.
    pub tail_offset: u64,
    pub tail_crc: u32,
}

impl Footer {
    pub(crate) fn encode(&self) -> [u8; FOOTER_BYTES] {
        let mut out = Vec::with_capacity(FOOTER_BYTES);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&LOG_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.part_id.to_le_bytes());
        out.extend_from_slice(&self.window_start_ns.to_le_bytes());
        out.extend_from_slice(&self.window_ns.to_le_bytes());
        out.extend_from_slice(&self.rows.to_le_bytes());
        out.extend_from_slice(&self.traces.to_le_bytes());
        out.extend_from_slice(&self.entries.to_le_bytes());
        out.extend_from_slice(&self.blocks.to_le_bytes());
        out.extend_from_slice(&self.min_time_ns.to_le_bytes());
        out.extend_from_slice(&self.max_time_ns.to_le_bytes());
        for sum in [
            self.logs,
            self.pieces_blk,
            self.pieces_idx,
            self.text_index,
            self.text_rows,
        ] {
            out.extend_from_slice(&sum.len.to_le_bytes());
            out.extend_from_slice(&sum.crc32c.to_le_bytes());
        }
        out.extend_from_slice(&self.text_index_footer.to_le_bytes());
        out.extend_from_slice(&self.text_rows_footer.to_le_bytes());
        out.extend_from_slice(&self.table_crc.to_le_bytes());
        out.extend_from_slice(&self.tail_offset.to_le_bytes());
        out.extend_from_slice(&self.tail_crc.to_le_bytes());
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
        Self {
            part_id: u64_at(f, 8),
            window_start_ns: i64_at(f, 16),
            window_ns: i64_at(f, 24),
            rows: u64_at(f, 32),
            traces: u64_at(f, 40),
            entries: u64_at(f, 48),
            blocks: u64_at(f, 56),
            min_time_ns: i64_at(f, 64),
            max_time_ns: i64_at(f, 72),
            logs: sum(80),
            pieces_blk: sum(92),
            pieces_idx: sum(104),
            text_index: sum(116),
            text_rows: sum(128),
            text_index_footer: u32_at(f, 140),
            text_rows_footer: u32_at(f, 144),
            table_crc: u32_at(f, 148),
            tail_offset: u64_at(f, 152),
            tail_crc: u32_at(f, 160),
        }
    }
}

/// `(trace id, row)`, as the trace blocks hold it, ordered by the trace id's
/// bytes and then the row.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TraceRow(pub [u8; 16], pub u32);

impl Pair for TraceRow {
    const BYTES: usize = RECORD_BYTES;
    fn write(&self, out: &mut [u8]) {
        out[..16].copy_from_slice(&self.0);
        out[16..].copy_from_slice(&self.1.to_le_bytes());
    }
    fn read(b: &[u8]) -> Self {
        Self(
            b[..16].try_into().expect("16 bytes"),
            u32::from_le_bytes(b[16..].try_into().expect("4 bytes")),
        )
    }
}
