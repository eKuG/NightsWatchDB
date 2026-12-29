//! The metric part: the points of one metric window, in the files of a part
//! with two Parquet tables (one row per series, one row per point) and a
//! directory of streams. What it shares with the other kinds of part (the
//! table writer and reader, the block layer, the commit of the part
//! directory) lives in the modules those use; this one holds what is about
//! metrics: their order, `metrics.idx` and the checks that bind the files
//! together. The format is described in the crate's `README.md`.

mod merge;
mod reader;
mod writer;

pub use merge::merge_metric_parts;
pub use reader::{MetricPartReader, ReadCounters};
pub use writer::{MetricPartWriter, SeriesRow};

use crate::blocks::{Key, i64_at, u32_at, u64_at};
use crate::index::FileChecksum;
use nwdb_core::{Error, Result};

/// Version of the metric part format, recorded in `PartMeta::format_version`
/// of a metric part and in the footer of `metrics.idx`.
pub const METRIC_FORMAT_VERSION: u32 = 1;
/// File name of the series rows inside a metric part directory.
pub const SERIES_FILE: &str = "series.parquet";
/// File name of the points inside a metric part directory.
pub const POINTS_FILE: &str = "points.parquet";
/// File name of the stream directory of a metric part: directory blocks, block
/// table and the footer that binds the other files.
pub const METRIC_INDEX_FILE: &str = "metrics.idx";
/// Most bytes of a metric name. A longer one is refused by the writer.
pub const MAX_METRIC_NAME_BYTES: usize = 1024;
/// Most bytes of a unit. A longer one is refused by the writer.
pub const MAX_METRIC_UNIT_BYTES: usize = 1024;

pub(crate) const MAGIC: &[u8; 4] = b"NWMT";
pub(crate) const FOOTER_BYTES: usize = 136;
/// Bytes of the footer at the end of `metrics.idx`.
pub const METRIC_INDEX_FOOTER_BYTES: usize = FOOTER_BYTES;
/// The fixed bytes of a directory record: two lengths, three flags and six
/// 8-byte numbers. A record with empty name and unit is this long.
pub(crate) const MIN_RECORD_BYTES: usize = 2 + 2 + 3 + 6 * 8;
pub(crate) const MAX_RECORD_BYTES: usize =
    MIN_RECORD_BYTES + MAX_METRIC_NAME_BYTES + MAX_METRIC_UNIT_BYTES;

// 80 bytes of identity and counts, two files of 12 bytes, the table checksum,
// two tails of 12 bytes and the footer's own checksum.
const _: () = assert!(80 + 2 * 12 + 4 + 2 * 12 + 4 == FOOTER_BYTES);

/// Refuses a part written with another format version, saying so plainly. A
/// release that changes the format goes on reading this version.
pub fn check_metric_format_version(found: u32) -> Result<()> {
    if found == METRIC_FORMAT_VERSION {
        return Ok(());
    }
    Err(Error::corrupt(format!(
        "the metric part has format version {found} but this build reads version \
         {METRIC_FORMAT_VERSION}; {}",
        crate::writer::unread_version(found, METRIC_FORMAT_VERSION)
    )))
}

/// One stream of a part: the metric of one name, kind, temporality, monotonic
/// flag and unit, with the ranges of its series rows and of its points.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEntry {
    /// Metric name.
    pub name: String,
    /// Field number of the data oneof.
    pub kind: u8,
    /// Temporality as sent.
    pub temporality: u8,
    /// `Sum.is_monotonic`.
    pub monotonic: bool,
    /// Unit.
    pub unit: String,
    /// Row of its first series in `series.parquet`.
    pub first_series: u64,
    /// Number of series.
    pub series: u64,
    /// Row of its first point in `points.parquet`.
    pub first_point: u64,
    /// Number of points.
    pub points: u64,
    /// Smallest point time of the stream.
    pub min_time_ns: i64,
    /// Largest point time of the stream.
    pub max_time_ns: i64,
}

/// The key of a name in the block layer: its first 16 bytes, zero padded.
/// Names ordered by bytes have keys that never decrease.
pub(crate) fn name_key(name: &[u8]) -> Key {
    let mut key = [0u8; 16];
    let n = name.len().min(16);
    key[..n].copy_from_slice(&name[..n]);
    key
}

/// The order of streams: name, kind, temporality, monotonic, unit.
pub(crate) type Identity<'a> = (&'a [u8], u8, u8, bool, &'a [u8]);

impl StreamEntry {
    pub(crate) fn identity(&self) -> Identity<'_> {
        (
            self.name.as_bytes(),
            self.kind,
            self.temporality,
            self.monotonic,
            self.unit.as_bytes(),
        )
    }

    pub(crate) fn key(&self) -> Key {
        name_key(self.name.as_bytes())
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.name.len() as u16).to_le_bytes());
        out.extend_from_slice(self.name.as_bytes());
        out.extend_from_slice(&[self.kind, self.temporality, u8::from(self.monotonic)]);
        out.extend_from_slice(&(self.unit.len() as u16).to_le_bytes());
        out.extend_from_slice(self.unit.as_bytes());
        for n in [
            self.first_series,
            self.series,
            self.first_point,
            self.points,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out.extend_from_slice(&self.min_time_ns.to_le_bytes());
        out.extend_from_slice(&self.max_time_ns.to_le_bytes());
    }

    /// Reads the record at the start of `raw`, and returns it and its length,
    /// or says what is wrong with it.
    pub(crate) fn decode(raw: &[u8]) -> std::result::Result<(Self, usize), &'static str> {
        let short = "a record is cut short";
        let name_len = usize::from(u16::from_le_bytes(
            raw.get(..2).ok_or(short)?.try_into().expect("2 bytes"),
        ));
        if name_len > MAX_METRIC_NAME_BYTES {
            return Err("a record has a name that is too long");
        }
        let mut at = 2;
        let name = raw.get(at..at + name_len).ok_or(short)?;
        at += name_len;
        let flags = raw.get(at..at + 5).ok_or(short)?;
        let (kind, temporality, monotonic) = (flags[0], flags[1], flags[2]);
        let unit_len = usize::from(u16::from_le_bytes([flags[3], flags[4]]));
        at += 5;
        if unit_len > MAX_METRIC_UNIT_BYTES {
            return Err("a record has a unit that is too long");
        }
        let unit = raw.get(at..at + unit_len).ok_or(short)?;
        at += unit_len;
        let numbers = raw.get(at..at + 48).ok_or(short)?;
        at += 48;
        if monotonic > 1 {
            return Err("a record has a monotonic flag that is not 0 or 1");
        }
        let (Ok(name), Ok(unit)) = (std::str::from_utf8(name), std::str::from_utf8(unit)) else {
            return Err("a record has a name or unit that is not UTF-8");
        };
        Ok((
            Self {
                name: name.to_string(),
                kind,
                temporality,
                monotonic: monotonic == 1,
                unit: unit.to_string(),
                first_series: u64_at(numbers, 0),
                series: u64_at(numbers, 8),
                first_point: u64_at(numbers, 16),
                points: u64_at(numbers, 24),
                min_time_ns: i64_at(numbers, 32),
                max_time_ns: i64_at(numbers, 40),
            },
            at,
        ))
    }
}

/// What the footer of `metrics.idx` holds: the identity of the part, its
/// counts, and the length and checksum of both tables.
pub(crate) struct Footer {
    pub part_id: u64,
    pub window_start_ns: i64,
    pub window_ns: i64,
    pub points: u64,
    pub series: u64,
    pub streams: u64,
    pub blocks: u64,
    pub min_time_ns: i64,
    pub max_time_ns: i64,
    pub series_file: FileChecksum,
    pub points_file: FileChecksum,
    pub table_crc: u32,
    /// Where the tail of each Parquet file that an open reads starts, and the
    /// CRC-32C of those bytes.
    pub series_tail: (u64, u32),
    pub points_tail: (u64, u32),
}

impl Footer {
    pub(crate) fn encode(&self) -> [u8; FOOTER_BYTES] {
        let mut out = Vec::with_capacity(FOOTER_BYTES);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&METRIC_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.part_id.to_le_bytes());
        out.extend_from_slice(&self.window_start_ns.to_le_bytes());
        out.extend_from_slice(&self.window_ns.to_le_bytes());
        for n in [self.points, self.series, self.streams, self.blocks] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out.extend_from_slice(&self.min_time_ns.to_le_bytes());
        out.extend_from_slice(&self.max_time_ns.to_le_bytes());
        for sum in [self.series_file, self.points_file] {
            out.extend_from_slice(&sum.len.to_le_bytes());
            out.extend_from_slice(&sum.crc32c.to_le_bytes());
        }
        out.extend_from_slice(&self.table_crc.to_le_bytes());
        for (offset, crc) in [self.series_tail, self.points_tail] {
            out.extend_from_slice(&offset.to_le_bytes());
            out.extend_from_slice(&crc.to_le_bytes());
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out.try_into().expect("the footer is 136 bytes")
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
            points: u64_at(f, 32),
            series: u64_at(f, 40),
            streams: u64_at(f, 48),
            blocks: u64_at(f, 56),
            min_time_ns: i64_at(f, 64),
            max_time_ns: i64_at(f, 72),
            series_file: sum(80),
            points_file: sum(92),
            table_crc: u32_at(f, 104),
            series_tail: (u64_at(f, 108), u32_at(f, 116)),
            points_tail: (u64_at(f, 120), u32_at(f, 128)),
        }
    }
}
