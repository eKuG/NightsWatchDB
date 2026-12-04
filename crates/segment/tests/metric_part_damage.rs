//! Damaged and foreign metric part files: damage is an error naming the file
//! and never a wrong answer, whatever the byte that is damaged.

mod metric_support;
mod support;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use metric_support::*;
use nwdb_core::{Error, PartMeta};
use nwdb_segment::{
    METRIC_INDEX_FILE, METRIC_INDEX_FOOTER_BYTES, MetricPartReader, POINTS_FILE, SERIES_FILE,
    WriterOptions, check_metric_format_version,
};
use nwdb_testkit::fs::copy_dir;
use parquet::arrow::ArrowWriter;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::PathBuf;
use std::sync::Arc;
use support::{corrupt, flip};

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    meta: PartMeta,
}

impl Fixture {
    fn dir(&self) -> PathBuf {
        part_dir(&self.root, 1)
    }

    fn copy(&self, name: &str) -> PathBuf {
        let to = self.root.join(name);
        copy_dir(&self.dir(), &to);
        to
    }
}

/// A part of `streams` streams of one series each, so that the directory has
/// several blocks while every file is small.
fn fixture(seed: u64, streams: usize, points: usize, group_bytes: usize) -> Fixture {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model = generate(&mut rng, streams, 1, points);
    // Long, similar names make the directory several blocks.
    for (i, s) in model.iter_mut().enumerate() {
        s.stream.name = format!("a.long.metric.name.that.repeats.{i:06}");
    }
    model.sort_by(|a, b| a.stream.cmp(&b.stream));
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let meta = write_part(
        &root,
        1,
        &model,
        16,
        WriterOptions {
            row_group_bytes: group_bytes,
            ..WriterOptions::default()
        },
    );
    Fixture {
        _tmp: tmp,
        root,
        meta,
    }
}

fn open_err(dir: &std::path::Path, meta: &PartMeta) -> String {
    corrupt(
        MetricPartReader::open(dir, meta)
            .err()
            .expect("open must fail"),
    )
}

/// The message of the first failure of opening the part or of reading every
/// block of its directory.
fn walk_err(dir: &std::path::Path, meta: &PartMeta) -> Option<String> {
    match MetricPartReader::open(dir, meta) {
        Err(e) => Some(corrupt(e)),
        Ok(r) => r.streams(None, &mut |_| Ok(true)).err().map(corrupt),
    }
}

#[test]
fn every_flipped_bit_or_truncation_of_metrics_idx_is_corrupt() {
    let f = fixture(1, 300, 3, 64 << 20);
    let path = f.dir().join(METRIC_INDEX_FILE);
    let bytes = std::fs::read(&path).unwrap();
    let len = bytes.len() as u64;
    assert!(
        len < 9_000,
        "the index must be small to flip every bit, is {len}"
    );
    let blocks = u64::from_le_bytes(
        bytes[bytes.len() - METRIC_INDEX_FOOTER_BYTES + 56..][..8]
            .try_into()
            .unwrap(),
    );
    assert!(blocks >= 2, "{blocks}");

    // Every bit of every byte.
    for at in 0..len {
        for bit in 0..8 {
            flip(&path, at, bit);
            // The directory is read in full, as `verify` does for it; the
            // tables are not read, because only the directory is damaged.
            let msg = walk_err(&f.dir(), &f.meta)
                .unwrap_or_else(|| panic!("byte {at} bit {bit} went unnoticed"));
            assert!(
                msg.starts_with(METRIC_INDEX_FILE),
                "byte {at} bit {bit}: {msg}"
            );
            flip(&path, at, bit);
        }
    }
    // Put back, it is a good part.
    assert_eq!(open_and_verify(&f.dir(), &f.meta), None);

    // Every truncation, whether or not the metadata was told of the shorter
    // file, and a longer file, and a missing one.
    let dir = f.copy("t");
    let with_len = |len: usize| {
        let mut m = f.meta.clone();
        m.files.insert(METRIC_INDEX_FILE.into(), len as u64);
        m
    };
    for len in 0..bytes.len() {
        std::fs::write(dir.join(METRIC_INDEX_FILE), &bytes[..len]).unwrap();
        for meta in [f.meta.clone(), with_len(len)] {
            let msg = open_err(&dir, &meta);
            assert!(msg.starts_with(METRIC_INDEX_FILE), "{len}: {msg}");
        }
    }
    let mut longer = bytes.clone();
    longer.push(0);
    std::fs::write(dir.join(METRIC_INDEX_FILE), &longer).unwrap();
    for meta in [f.meta.clone(), with_len(longer.len())] {
        assert!(open_err(&dir, &meta).starts_with(METRIC_INDEX_FILE));
    }
    std::fs::remove_file(dir.join(METRIC_INDEX_FILE)).unwrap();
    assert!(open_err(&dir, &f.meta).starts_with(METRIC_INDEX_FILE));
}

#[test]
fn sampled_damage_to_either_table_is_found_by_open_or_verify() {
    let f = fixture(2, 40, 40, 1_500);
    let dir = f.copy("d");
    for name in [SERIES_FILE, POINTS_FILE] {
        let path = dir.join(name);
        let len = std::fs::metadata(&path).unwrap().len();
        assert!(len > 64, "{name} is {len} bytes");
        // The first and last bytes, and 40 others spread over the file.
        let mut offsets: Vec<u64> = (0..8).chain(len - 8..len).collect();
        offsets.extend((1..=40).map(|i| len * i / 41));
        for at in offsets {
            for bit in [0, 7] {
                flip(&path, at, bit);
                let msg = open_and_verify(&dir, &f.meta)
                    .unwrap_or_else(|| panic!("{name}: byte {at} bit {bit} went unnoticed"));
                assert!(msg.contains(name), "{name}: byte {at} bit {bit}: {msg}");
                flip(&path, at, bit);
            }
        }
        // Shorter and longer files are refused by their length before they
        // are read.
        let bytes = std::fs::read(&path).unwrap();
        for len in [0, 1, bytes.len() / 2, bytes.len() - 1] {
            std::fs::write(&path, &bytes[..len]).unwrap();
            let msg = open_err(&dir, &f.meta);
            assert!(
                msg.starts_with(name) && msg.contains(METRIC_INDEX_FILE),
                "{name}: {msg}"
            );
        }
        let mut longer = bytes.clone();
        longer.push(0);
        std::fs::write(&path, &longer).unwrap();
        assert!(open_err(&dir, &f.meta).starts_with(name));
        std::fs::remove_file(&path).unwrap();
        assert!(open_err(&dir, &f.meta).starts_with(name));
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(open_and_verify(&dir, &f.meta), None);
}

#[test]
fn files_of_another_metric_part_are_refused() {
    // Two parts of one id, one window and one shape, with other content.
    let a = fixture(3, 40, 20, 1_500);
    let b = fixture(4, 40, 20, 1_500);
    for name in [SERIES_FILE, POINTS_FILE, METRIC_INDEX_FILE] {
        let dir = a.copy("x");
        std::fs::copy(b.dir().join(name), dir.join(name)).unwrap();
        let msg = open_and_verify(&dir, &a.meta)
            .unwrap_or_else(|| panic!("{name} of another part was taken"));
        assert!(msg.contains(name), "{name}: {msg}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
    // A part of another kind, and a part of another id, are refused as well.
    let mut other = a.meta.clone();
    other.kind = nwdb_core::PartKind::Logs;
    assert!(MetricPartReader::open(a.dir(), &other).is_err());
    other = a.meta.clone();
    other.part_id += 1;
    assert!(open_err(&a.dir(), &other).starts_with(METRIC_INDEX_FILE));
    other = a.meta.clone();
    other.window_start_ns += 1;
    assert!(open_err(&a.dir(), &other).starts_with(METRIC_INDEX_FILE));
    other = a.meta.clone();
    other.rows += 1;
    assert!(open_err(&a.dir(), &other).starts_with(METRIC_INDEX_FILE));
}

#[test]
fn a_metric_part_of_another_version_is_refused_with_a_message() {
    let f = fixture(5, 20, 5, 1_500);
    assert!(check_metric_format_version(1).is_ok());
    let Error::Corrupt(m) = check_metric_format_version(2).unwrap_err() else {
        panic!("not Corrupt")
    };
    assert!(
        m.contains("format version 2") && m.contains("reads version 1"),
        "{m}"
    );

    // The metadata of another version.
    let mut meta = f.meta.clone();
    meta.format_version = 2;
    let m = corrupt(MetricPartReader::open(f.dir(), &meta).err().unwrap());
    assert!(
        m.contains("format version 2") && m.contains("version 1"),
        "{m}"
    );

    // The footer of another version, before its checksum is looked at.
    let dir = f.copy("v");
    let path = dir.join(METRIC_INDEX_FILE);
    let len = std::fs::metadata(&path).unwrap().len();
    let at = len - METRIC_INDEX_FOOTER_BYTES as u64 + 4;
    flip(&path, at, 1);
    let m = open_err(&dir, &f.meta);
    assert!(
        m.starts_with(METRIC_INDEX_FILE)
            && m.contains("format version 3")
            && m.contains("version 1"),
        "{m}"
    );
}

// ------------------------------------------------ files made to agree ---

const FOOTER: usize = METRIC_INDEX_FOOTER_BYTES;

/// A directory name not used before in this test run.
fn unique(prefix: &str) -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!(
        "{prefix}{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )
}
const ENTRY: usize = 36;

fn get_u32(v: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(v[at..at + 4].try_into().unwrap())
}

fn get_u64(v: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(v[at..at + 8].try_into().unwrap())
}

fn put_u32(v: &mut [u8], at: usize, x: u32) {
    v[at..at + 4].copy_from_slice(&x.to_le_bytes());
}

fn put_u64(v: &mut [u8], at: usize, x: u64) {
    v[at..at + 8].copy_from_slice(&x.to_le_bytes());
}

/// The table checksum and the footer checksum of `bytes` made right, so that
/// only the check under test can refuse the file.
fn reseal(bytes: &mut [u8]) {
    let f = bytes.len() - FOOTER;
    let blocks = get_u64(&bytes[f..], 56) as usize;
    let table_crc = crc32c::crc32c(&bytes[f - ENTRY * blocks..f]);
    put_u32(&mut bytes[f..], 104, table_crc);
    let crc = crc32c::crc32c(&bytes[f..f + FOOTER - 4]);
    put_u32(&mut bytes[f..], FOOTER - 4, crc);
}

/// The records of one decompressed block of `metrics.idx`, each as its bytes.
fn records(raw: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < raw.len() {
        let name_len = usize::from(u16::from_le_bytes([raw[at], raw[at + 1]]));
        let unit_at = at + 2 + name_len + 3;
        let unit_len = usize::from(u16::from_le_bytes([raw[unit_at], raw[unit_at + 1]]));
        let end = unit_at + 2 + unit_len + 48;
        out.push(raw[at..end].to_vec());
        at = end;
    }
    out
}

/// The name of a record.
fn name_of(record: &[u8]) -> String {
    let n = usize::from(u16::from_le_bytes([record[0], record[1]]));
    String::from_utf8(record[2..2 + n].to_vec()).unwrap()
}

/// The first 16 bytes of the name of a record, zero padded.
fn key_of(record: &[u8]) -> [u8; 16] {
    let name = name_of(record);
    let mut key = [0u8; 16];
    let n = name.len().min(16);
    key[..n].copy_from_slice(&name.as_bytes()[..n]);
    key
}

/// The blocks of a `metrics.idx` as lists of records.
fn blocks_of(bytes: &[u8]) -> Vec<Vec<Vec<u8>>> {
    let f = bytes.len() - FOOTER;
    let blocks = get_u64(&bytes[f..], 56) as usize;
    let table = &bytes[f - ENTRY * blocks..f];
    (0..blocks)
        .map(|i| {
            let e = &table[i * ENTRY..];
            let (offset, clen, ulen) = (
                get_u64(e, 16) as usize,
                get_u32(e, 24) as usize,
                get_u32(e, 28) as usize,
            );
            let raw = zstd::bulk::decompress(&bytes[offset..offset + clen], ulen).unwrap();
            records(&raw)
        })
        .collect()
}

/// A `metrics.idx` of `blocks`, with the footer of `template` and every
/// length and checksum that follows from them.
fn index_of(template: &[u8], blocks: &[Vec<Vec<u8>>]) -> Vec<u8> {
    let (mut packed, mut table) = (Vec::new(), Vec::new());
    for block in blocks {
        let raw: Vec<u8> = block.concat();
        let comp = zstd::bulk::compress(&raw, 3).unwrap();
        table.extend_from_slice(&key_of(&block[0]));
        table.extend_from_slice(&(packed.len() as u64).to_le_bytes());
        table.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        table.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        table.extend_from_slice(&crc32c::crc32c(&comp).to_le_bytes());
        packed.extend_from_slice(&comp);
    }
    let mut out = packed;
    out.extend_from_slice(&table);
    out.extend_from_slice(&template[template.len() - FOOTER..]);
    reseal(&mut out);
    out
}

/// A copy of the part with `bytes` as its index, and the metadata to open it
/// with.
fn with_index(f: &Fixture, bytes: &[u8]) -> (PathBuf, PartMeta) {
    let dir = f.copy(&unique("i"));
    std::fs::write(dir.join(METRIC_INDEX_FILE), bytes).unwrap();
    let mut meta = f.meta.clone();
    meta.files
        .insert(METRIC_INDEX_FILE.into(), bytes.len() as u64);
    (dir, meta)
}

/// Like `fixture`, with names that differ in their first 16 bytes, so that
/// the keys of the directory differ as well.
fn spread_fixture(seed: u64) -> Fixture {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model = generate(&mut rng, 300, 1, 3);
    for (i, s) in model.iter_mut().enumerate() {
        s.stream.name = format!("{i:06}.long.metric.name.that.repeats");
    }
    model.sort_by(|a, b| a.stream.cmp(&b.stream));
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let meta = write_part(&root, 1, &model, 16, WriterOptions::default());
    Fixture {
        _tmp: tmp,
        root,
        meta,
    }
}

#[test]
fn a_directory_out_of_order_is_refused_though_every_checksum_agrees() {
    // Both fixtures have several blocks. In the first the names share their
    // first 16 bytes, so every key is the same; in the second they do not.
    let same = fixture(6, 300, 3, 64 << 20);
    let spread = spread_fixture(7);
    for f in [&same, &spread] {
        let bytes = std::fs::read(f.dir().join(METRIC_INDEX_FILE)).unwrap();
        let blocks = blocks_of(&bytes);
        assert!(blocks.len() >= 2);
        // Rebuilt unchanged, the part is good.
        let (dir, meta) = with_index(f, &index_of(&bytes, &blocks));
        assert_eq!(open_and_verify(&dir, &meta), None);
    }

    // The first key of a block is below the one of the block before it: found
    // at open, with no block read.
    let bytes = std::fs::read(spread.dir().join(METRIC_INDEX_FILE)).unwrap();
    let blocks = blocks_of(&bytes);
    let mut swapped = index_of(&bytes, &blocks);
    let table = swapped.len() - FOOTER - ENTRY * blocks.len();
    let a = swapped[table..table + 16].to_vec();
    let b = swapped[table + ENTRY..table + ENTRY + 16].to_vec();
    swapped[table..table + 16].copy_from_slice(&b);
    swapped[table + ENTRY..table + ENTRY + 16].copy_from_slice(&a);
    reseal(&mut swapped);
    let (dir, meta) = with_index(&spread, &swapped);
    let msg = open_err(&dir, &meta);
    assert!(
        msg.starts_with(METRIC_INDEX_FILE) && msg.contains("first key"),
        "{msg}"
    );

    // Two records of a block swapped: the stream lookup, which reads one
    // block, refuses it.
    let bytes = std::fs::read(same.dir().join(METRIC_INDEX_FILE)).unwrap();
    let mut blocks = blocks_of(&bytes);
    let name = name_of(&blocks[0][0]);
    blocks[0].swap(0, 1);
    let (dir, meta) = with_index(&same, &index_of(&bytes, &blocks));
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    let msg = corrupt(r.find(&name).err().expect("find must fail"));
    assert!(msg.starts_with(METRIC_INDEX_FILE), "{msg}");

    // The last record of a block and the first of the next swapped: each block
    // is in order and the keys agree, but the directory is not. The walk over
    // the directory refuses it, as does `verify`.
    let mut blocks = blocks_of(&bytes);
    let last = blocks[0].len() - 1;
    let (x, y) = (blocks[0][last].clone(), blocks[1][0].clone());
    blocks[0][last] = y;
    blocks[1][0] = x;
    let (dir, meta) = with_index(&same, &index_of(&bytes, &blocks));
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    let msg = corrupt(r.streams(None, &mut |_| Ok(true)).err().expect("must fail"));
    assert!(
        msg.starts_with(METRIC_INDEX_FILE) && msg.contains("does not follow"),
        "{msg}"
    );
    assert!(r.verify().is_err());

    // A record whose key is past the first key of the next block, and a block
    // whose first record is not the key its table entry names: each refused by
    // the lookup of a name in that block.
    let bytes = std::fs::read(spread.dir().join(METRIC_INDEX_FILE)).unwrap();
    let blocks = blocks_of(&bytes);
    let rebuilt = index_of(&bytes, &blocks);
    let table = rebuilt.len() - FOOTER - ENTRY * blocks.len();

    let mut early = rebuilt.clone();
    early[table + ENTRY..table + ENTRY + 16].copy_from_slice(&key_of(&blocks[0][1]));
    reseal(&mut early);
    let (dir, meta) = with_index(&spread, &early);
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    let msg = corrupt(r.find(&name_of(&blocks[0][0])).err().expect("must fail"));
    assert!(msg.starts_with(METRIC_INDEX_FILE), "{msg}");

    let mut low = rebuilt.clone();
    low[table..table + 16].copy_from_slice(&[0u8; 16]);
    reseal(&mut low);
    let (dir, meta) = with_index(&spread, &low);
    let r = MetricPartReader::open(&dir, &meta).unwrap();
    let msg = corrupt(r.find(&name_of(&blocks[0][0])).err().expect("must fail"));
    assert!(msg.starts_with(METRIC_INDEX_FILE), "{msg}");
}

/// A copy of the part with its footer changed by `edit` and its checksum made
/// right, and the metadata to open it with, whose lengths of the tables are
/// the footer's.
fn with_footer(f: &Fixture, edit: impl FnOnce(&mut [u8])) -> (PathBuf, PartMeta) {
    let dir = f.copy(&unique("f"));
    let path = dir.join(METRIC_INDEX_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() - FOOTER;
    edit(&mut bytes[at..]);
    let crc = crc32c::crc32c(&bytes[at..at + FOOTER - 4]);
    put_u32(&mut bytes[at..], FOOTER - 4, crc);
    std::fs::write(&path, &bytes).unwrap();
    let mut meta = f.meta.clone();
    meta.files
        .insert(SERIES_FILE.into(), get_u64(&bytes[at..], 80));
    meta.files
        .insert(POINTS_FILE.into(), get_u64(&bytes[at..], 92));
    (dir, meta)
}

#[test]
fn what_the_footer_records_of_each_table_is_checked() {
    let f = fixture(8, 40, 40, 1_500);
    // Where each table's length, checksum, and tail offset are in the footer;
    // the tail's checksum follows its offset by 8 bytes.
    for (name, len_at, crc_at, tail_at) in [(SERIES_FILE, 80, 88, 108), (POINTS_FILE, 92, 100, 120)]
    {
        // A length that is not the file's, though the metadata agrees with
        // the footer: refused at open, naming the table.
        let (dir, meta) = with_footer(&f, |v| {
            let n = get_u64(v, len_at);
            put_u64(v, len_at, n + 1);
        });
        let msg = open_err(&dir, &meta);
        assert!(
            msg.starts_with(name) && msg.contains(METRIC_INDEX_FILE),
            "{name}: {msg}"
        );

        // A checksum of the whole table that is not its: open does not read
        // the table, `verify` does.
        let (dir, meta) = with_footer(&f, |v| {
            let n = get_u32(v, crc_at);
            put_u32(v, crc_at, n ^ 1);
        });
        let r = MetricPartReader::open(&dir, &meta).unwrap();
        let msg = corrupt(r.verify().err().expect("verify must fail"));
        assert!(
            msg.starts_with(name) && msg.contains("checksum"),
            "{name}: {msg}"
        );

        // A checksum of the tail that is not its, and a tail that starts
        // past the end of the file: both refused at open.
        let (dir, meta) = with_footer(&f, |v| {
            let n = get_u32(v, tail_at + 8);
            put_u32(v, tail_at + 8, n ^ 1);
        });
        let msg = open_err(&dir, &meta);
        assert!(
            msg.starts_with(name) && msg.contains("checksum"),
            "{name}: {msg}"
        );
        let (dir, meta) = with_footer(&f, |v| {
            let n = get_u64(v, len_at);
            put_u64(v, tail_at, n + 1);
        });
        let msg = open_err(&dir, &meta);
        assert!(
            msg.starts_with(name) && msg.contains("tail"),
            "{name}: {msg}"
        );
    }
}

// ----------------------------------------------- forged tables and index ---

/// A record of the directory, decoded.
#[derive(Clone)]
struct Rec {
    name: String,
    flags: [u8; 3],
    unit: String,
    nums: [u64; 6],
}

impl Rec {
    fn decode(raw: &[u8]) -> Rec {
        let name_len = usize::from(u16::from_le_bytes([raw[0], raw[1]]));
        let unit_at = 2 + name_len + 3;
        let unit_len = usize::from(u16::from_le_bytes([raw[unit_at], raw[unit_at + 1]]));
        let numbers = &raw[unit_at + 2 + unit_len..];
        Rec {
            name: name_of(raw),
            flags: raw[2 + name_len..2 + name_len + 3].try_into().unwrap(),
            unit: String::from_utf8(raw[unit_at + 2..unit_at + 2 + unit_len].to_vec()).unwrap(),
            nums: std::array::from_fn(|i| get_u64(numbers, i * 8)),
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = (self.name.len() as u16).to_le_bytes().to_vec();
        out.extend_from_slice(self.name.as_bytes());
        out.extend_from_slice(&self.flags);
        out.extend_from_slice(&(self.unit.len() as u16).to_le_bytes());
        out.extend_from_slice(self.unit.as_bytes());
        for n in self.nums {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out
    }

    // The numbers of a record, in the order they are stored.
    const FIRST_SERIES: usize = 0;
    const SERIES: usize = 1;
    const FIRST_POINT: usize = 2;
    const POINTS: usize = 3;
    const MAX_TIME: usize = 5;
}

fn secs(n: i64) -> i64 {
    WINDOW_START + n * 1_000_000_000
}

/// Four series of two streams, whose times in seconds from the window start
/// are the ones given. The first stream holds neither the smallest nor the
/// largest time of the part.
fn forge_model() -> Vec<SeriesModel> {
    let series = |name: &str, id: u8, times: &[i64]| SeriesModel {
        stream: Stream {
            name: name.into(),
            kind: 5,
            temporality: 0,
            monotonic: false,
            unit: String::new(),
        },
        id: [id; 16],
        description: None,
        metadata: None,
        origin: OriginOwned::default(),
        attrs: Vec::new(),
        pts: times
            .iter()
            .map(|&t| Pt {
                time_ns: secs(t),
                start_ns: WINDOW_START,
                double_value: Some(1.0),
                ..Pt::default()
            })
            .collect(),
    };
    vec![
        series("a", 1, &[10, 20, 30, 40]),
        series("a", 2, &[15, 25, 35, 45]),
        series("b", 1, &[5, 50, 60, 70]),
        series("b", 2, &[12, 22]),
    ]
}

fn forge_fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let meta = write_part(&root, 1, &forge_model(), 16, WriterOptions::default());
    Fixture {
        _tmp: tmp,
        root,
        meta,
    }
}

/// Rewrites the footer of the index in `dir` with `edit`, and its checksum.
fn edit_footer(dir: &std::path::Path, edit: impl FnOnce(&mut [u8])) {
    let path = dir.join(METRIC_INDEX_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() - FOOTER;
    edit(&mut bytes[at..]);
    let crc = crc32c::crc32c(&bytes[at..at + FOOTER - 4]);
    put_u32(&mut bytes[at..], FOOTER - 4, crc);
    std::fs::write(&path, &bytes).unwrap();
}

/// Rewrites the records of the directory in `dir`, as one block, with `edit`.
fn edit_records(dir: &std::path::Path, meta: &mut PartMeta, edit: impl FnOnce(&mut Vec<Rec>)) {
    let path = dir.join(METRIC_INDEX_FILE);
    let bytes = std::fs::read(&path).unwrap();
    let mut recs: Vec<Rec> = blocks_of(&bytes)
        .iter()
        .flatten()
        .map(|r| Rec::decode(r))
        .collect();
    edit(&mut recs);
    let block: Vec<Vec<u8>> = recs.iter().map(Rec::encode).collect();
    let out = index_of(&bytes, &[block]);
    meta.files
        .insert(METRIC_INDEX_FILE.into(), out.len() as u64);
    std::fs::write(&path, out).unwrap();
}

/// Rewrites table `name` in `dir` from its rows changed by `edit`, and what
/// the index records of it: its length, its checksum and its tail, which is
/// taken to be the whole file.
fn edit_table(
    dir: &std::path::Path,
    meta: &mut PartMeta,
    name: &str,
    edit: impl FnOnce(RecordBatch) -> RecordBatch,
) {
    let r = MetricPartReader::open(dir, meta).unwrap();
    let batches = if name == SERIES_FILE {
        r.series_rows(0, meta.traces, None).unwrap()
    } else {
        r.point_rows(0, meta.rows, None).unwrap()
    };
    let schema = batches[0].schema();
    let batch = edit(arrow_select::concat::concat_batches(&schema, &batches).unwrap());
    drop(r);
    let path = dir.join(name);
    let file = std::fs::File::create(&path).unwrap();
    let mut w = ArrowWriter::try_new(file, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let crc = crc32c::crc32c(&bytes);
    let len = bytes.len() as u64;
    meta.files.insert(name.into(), len);
    let (len_at, tail_at) = if name == SERIES_FILE {
        (80, 108)
    } else {
        (92, 120)
    };
    edit_footer(dir, |v| {
        put_u64(v, len_at, len);
        put_u32(v, len_at + 8, crc);
        put_u64(v, tail_at, 0);
        put_u32(v, tail_at + 8, crc);
    });
}

/// `batch` with the values of its `column` at the rows given replaced.
fn set(batch: RecordBatch, column: &str, rows: &[(usize, u64)]) -> RecordBatch {
    let at = batch.schema().index_of(column).unwrap();
    let mut columns = batch.columns().to_vec();
    columns[at] = if column == "time_ns" {
        let mut v: Vec<i64> = columns[at]
            .as_primitive::<arrow_array::types::Int64Type>()
            .values()
            .to_vec();
        for &(row, x) in rows {
            v[row] = x as i64;
        }
        Arc::new(arrow_array::Int64Array::from(v))
    } else {
        let mut v: Vec<u64> = columns[at]
            .as_primitive::<arrow_array::types::UInt64Type>()
            .values()
            .to_vec();
        for &(row, x) in rows {
            v[row] = x;
        }
        Arc::new(arrow_array::UInt64Array::from(v))
    };
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

fn cell(batch: &RecordBatch, column: &str, row: usize) -> u64 {
    let c = batch.column_by_name(column).unwrap();
    match c.data_type() {
        arrow_schema::DataType::Int64 => {
            c.as_primitive::<arrow_array::types::Int64Type>().value(row) as u64
        }
        _ => c
            .as_primitive::<arrow_array::types::UInt64Type>()
            .value(row),
    }
}

fn verify_err(dir: &std::path::Path, meta: &PartMeta) -> String {
    corrupt(
        MetricPartReader::open(dir, meta)
            .unwrap()
            .verify()
            .err()
            .expect("verify must fail"),
    )
}

#[test]
fn forged_parts_agree_with_the_writer_until_one_thing_is_changed() {
    let f = forge_fixture();
    assert_eq!(open_and_verify(&f.dir(), &f.meta), None);
    // The same tables written again by the Parquet writer, and the same
    // records, are as good.
    let dir = f.copy(&unique("g"));
    let mut meta = f.meta.clone();
    edit_table(&dir, &mut meta, SERIES_FILE, |b| b);
    edit_table(&dir, &mut meta, POINTS_FILE, |b| b);
    edit_records(&dir, &mut meta, |_| {});
    assert_eq!(open_and_verify(&dir, &meta), None);
}

#[test]
fn verify_refuses_times_that_do_not_increase_or_leave_the_window() {
    let f = forge_fixture();
    // The first series, rows 0 to 3 of the points: a time equal to the one
    // before it, then one below it, neither at an end of the series.
    for (row, to) in [(2, 20), (2, 15)] {
        let dir = f.copy(&unique("t"));
        let mut meta = f.meta.clone();
        edit_table(&dir, &mut meta, POINTS_FILE, |b| {
            set(b, "time_ns", &[(row, secs(to) as u64)])
        });
        let msg = verify_err(&dir, &meta);
        assert!(
            msg.starts_with(POINTS_FILE) && msg.contains("not greater"),
            "{msg}"
        );
    }
    // The first point of the series before the window, and the last after it:
    // the refusal is of the point, not of the time range it makes wrong.
    for (row, at) in [(0, WINDOW_START - 1), (3, WINDOW_START + WINDOW_NS)] {
        let dir = f.copy(&unique("w"));
        let mut meta = f.meta.clone();
        edit_table(&dir, &mut meta, POINTS_FILE, |b| {
            set(b, "time_ns", &[(row, at as u64)])
        });
        let msg = verify_err(&dir, &meta);
        assert!(
            msg.starts_with(POINTS_FILE) && msg.contains("outside the window"),
            "{msg}"
        );
    }
}

#[test]
fn verify_refuses_first_points_that_do_not_chain() {
    let f = forge_fixture();
    // One series row with a first_point that is not where the rows before it
    // lead to.
    let dir = f.copy(&unique("c"));
    let mut meta = f.meta.clone();
    edit_table(&dir, &mut meta, SERIES_FILE, |b| {
        let v = cell(&b, "first_point", 1);
        set(b, "first_point", &[(1, v + 1)])
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(SERIES_FILE) && msg.contains("first_point"),
        "{msg}"
    );

    // A record of the directory whose first point is not where the stream
    // before it ends.
    let dir = f.copy(&unique("c"));
    let mut meta = f.meta.clone();
    edit_records(&dir, &mut meta, |recs| {
        recs[0].nums[Rec::FIRST_POINT] += 1;
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(METRIC_INDEX_FILE) && msg.contains("do not continue"),
        "{msg}"
    );
    let _ = (Rec::FIRST_SERIES, Rec::SERIES);
}

#[test]
fn verify_refuses_totals_and_time_ranges_that_the_directory_gets_wrong() {
    let f = forge_fixture();
    // The first stream says it has a point more than its series rows add up
    // to, and the second starts and ends one later, with its series rows
    // saying so: only the totals of the first are wrong.
    let dir = f.copy(&unique("s"));
    let mut meta = f.meta.clone();
    edit_records(&dir, &mut meta, |recs| {
        recs[0].nums[Rec::POINTS] += 1;
        recs[1].nums[Rec::FIRST_POINT] += 1;
        recs[1].nums[Rec::POINTS] -= 1;
    });
    edit_table(&dir, &mut meta, SERIES_FILE, |b| {
        let (a, c) = (cell(&b, "first_point", 2), cell(&b, "first_point", 3));
        set(b, "first_point", &[(2, a + 1), (3, c + 1)])
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(SERIES_FILE) && msg.contains("hold"),
        "{msg}"
    );

    // A stream whose last time is not the one its record says.
    let dir = f.copy(&unique("s"));
    let mut meta = f.meta.clone();
    edit_records(&dir, &mut meta, |recs| {
        recs[0].nums[Rec::MAX_TIME] -= 1_000_000_000;
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(POINTS_FILE) && msg.contains("the times of stream"),
        "{msg}"
    );

    // A footer whose first time is not the one the records add up to, with
    // the metadata agreeing with it.
    let dir = f.copy(&unique("s"));
    let mut meta = f.meta.clone();
    meta.min_start_ns -= 1;
    edit_footer(&dir, |v| {
        let n = get_u64(v, 64);
        put_u64(v, 64, n - 1);
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(METRIC_INDEX_FILE) && msg.contains("the blocks hold"),
        "{msg}"
    );
}
