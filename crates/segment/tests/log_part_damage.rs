//! Damaged and foreign log part files: every open check and every read check,
//! and the guarantee that damage is an error naming the file and never a wrong
//! answer, whatever the byte that is damaged.

mod log_support;
mod support;

use log_support::*;
use nwdb_core::{PartMeta, TraceId};
use nwdb_segment::{
    LOG_INDEX_FILE, LOGS_FILE, LogPartReader, PIECES_BLK, PIECES_IDX, TEXT_INDEX_FILE,
    TEXT_ROWS_FILE, check_log_format_version,
};
use nwdb_testkit::fs::copy_dir;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::{Path, PathBuf};
use support::{corrupt, flip};

const FOOTER: usize = 156;
const OTHER_FILES: [&str; 5] = [
    LOGS_FILE,
    PIECES_BLK,
    PIECES_IDX,
    TEXT_INDEX_FILE,
    TEXT_ROWS_FILE,
];

// -------------------------------------------------------------- fixture ---

/// A part of 1,700 rows in two traces of 850 consecutive rows each, so that
/// the index has three blocks that compress to almost nothing. With `bodies`
/// the rows have bodies and attributes, so the other files have some size.
struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    meta: PartMeta,
    model: Vec<Rec>,
}

fn fixture(seed: u64, bodies: bool) -> Fixture {
    let mut rng = StdRng::seed_from_u64(seed);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 1_700, 0);
    for (i, m) in model.iter_mut().enumerate() {
        m.trace = Some(trace_of(1 + i as u64 / 850));
        if !bodies {
            m.body = None;
            m.attrs.clear();
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let (meta, _) = write_part(
        &root,
        1,
        &model,
        300,
        nwdb_segment::WriterOptions {
            row_group_rows: 256,
            ..options()
        },
    );
    Fixture {
        _tmp: tmp,
        root,
        meta,
        model,
    }
}

impl Fixture {
    fn dir(&self) -> PathBuf {
        part_dir(&self.root, 1)
    }

    /// A copy of the part in a directory of its own.
    fn copy(&self, name: &str) -> PathBuf {
        let to = self.root.join(name);
        copy_dir(&self.dir(), &to);
        to
    }

    fn traces(&self) -> [TraceId; 2] {
        [trace_of(1), trace_of(2)]
    }

    /// `meta` with the length of the index set to `len`.
    fn meta_with_index_len(&self, len: usize) -> PartMeta {
        let mut m = self.meta.clone();
        m.files.insert(LOG_INDEX_FILE.into(), len as u64);
        m
    }
}

fn open_err(dir: &Path, meta: &PartMeta) -> String {
    corrupt(
        LogPartReader::open(dir, meta)
            .err()
            .expect("open must fail"),
    )
}

/// The message of the first failure of any read of the trace blocks, or of
/// `verify`.
fn read_err(r: &LogPartReader, traces: &[TraceId]) -> Option<String> {
    for t in traces {
        if let Err(e) = r.trace_rows(*t, usize::MAX) {
            return Some(corrupt(e));
        }
    }
    r.verify().err().map(corrupt)
}

// ------------------------------------------------------------ every byte ---

#[test]
fn every_flipped_bit_of_the_index_is_refused_at_open_or_at_the_read_that_touches_it() {
    let f = fixture(1, false);
    let path = f.dir().join(LOG_INDEX_FILE);
    let len = std::fs::metadata(&path).unwrap().len();
    assert!(
        len < 6_000,
        "the index must be small to flip every bit, is {len}"
    );
    let blocks = u64::from_le_bytes(
        std::fs::read(&path).unwrap()[len as usize - FOOTER + 56..][..8]
            .try_into()
            .unwrap(),
    );
    assert_eq!(blocks, 3);
    for at in 0..len {
        for bit in 0..8 {
            flip(&path, at, bit);
            let msg = match LogPartReader::open(f.dir(), &f.meta) {
                Err(e) => corrupt(e),
                Ok(r) => read_err(&r, &f.traces())
                    .unwrap_or_else(|| panic!("byte {at} bit {bit} went unnoticed")),
            };
            assert!(
                msg.starts_with(LOG_INDEX_FILE),
                "byte {at} bit {bit}: {msg}"
            );
            flip(&path, at, bit);
        }
    }
    // Put back, it is a good part.
    let r = LogPartReader::open(f.dir(), &f.meta).unwrap();
    r.verify().unwrap();
}

#[test]
fn every_truncation_of_the_index_is_refused_at_open() {
    let f = fixture(2, false);
    let bytes = std::fs::read(f.dir().join(LOG_INDEX_FILE)).unwrap();
    let dir = f.copy("t");
    for len in 0..bytes.len() {
        std::fs::write(dir.join(LOG_INDEX_FILE), &bytes[..len]).unwrap();
        // Whether or not the metadata was told of the shorter file.
        for meta in [f.meta.clone(), f.meta_with_index_len(len)] {
            let msg = open_err(&dir, &meta);
            assert!(msg.starts_with(LOG_INDEX_FILE), "{len}: {msg}");
        }
    }
    // A longer file as well.
    let mut longer = bytes.clone();
    longer.push(0);
    std::fs::write(dir.join(LOG_INDEX_FILE), &longer).unwrap();
    for meta in [f.meta.clone(), f.meta_with_index_len(longer.len())] {
        assert!(open_err(&dir, &meta).starts_with(LOG_INDEX_FILE));
    }
    let _ = std::fs::remove_file(dir.join(LOG_INDEX_FILE));
    assert!(open_err(&dir, &f.meta).starts_with(LOG_INDEX_FILE));
}

#[test]
fn damage_in_any_other_file_is_refused_at_open_or_by_verify_naming_the_file() {
    let f = fixture(3, true);
    let dir = f.copy("d");
    for name in OTHER_FILES {
        let path = dir.join(name);
        let len = std::fs::metadata(&path).unwrap().len();
        assert!(len > 64, "{name} is {len} bytes");
        // The first and last bytes, and 40 others spread over the file.
        let mut offsets: Vec<u64> = (0..8).chain(len - 8..len).collect();
        offsets.extend((1..=40).map(|i| len * i / 41));
        for at in offsets {
            for bit in [0, 7] {
                flip(&path, at, bit);
                let msg =
                    match LogPartReader::open(&dir, &f.meta) {
                        Err(e) => corrupt(e),
                        Ok(r) => corrupt(r.verify().err().unwrap_or_else(|| {
                            panic!("{name}: byte {at} bit {bit} went unnoticed")
                        })),
                    };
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
                msg.starts_with(name) && msg.contains(LOG_INDEX_FILE),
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
    LogPartReader::open(&dir, &f.meta)
        .unwrap()
        .verify()
        .unwrap();
}

#[test]
fn the_files_of_another_log_part_are_refused_each_in_turn() {
    // Two parts of one id, one window and one shape, with other content.
    let a = fixture(4, true);
    let b = fixture(5, true);
    for name in OTHER_FILES.into_iter().chain([LOG_INDEX_FILE]) {
        let dir = a.copy("x");
        std::fs::copy(b.dir().join(name), dir.join(name)).unwrap();
        let msg = match LogPartReader::open(&dir, &a.meta) {
            Err(e) => corrupt(e),
            Ok(r) => corrupt(
                r.verify()
                    .err()
                    .unwrap_or_else(|| panic!("{name} of another part was taken")),
            ),
        };
        assert!(msg.contains(name), "{name}: {msg}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

// ------------------------------------------------------------- the index ---

/// The index file split into its blocks, table and footer.
struct Idx {
    blocks: Vec<u8>,
    table: Vec<u8>,
    footer: Vec<u8>,
}

fn put_u32(v: &mut [u8], at: usize, x: u32) {
    v[at..at + 4].copy_from_slice(&x.to_le_bytes());
}

fn put_u64(v: &mut [u8], at: usize, x: u64) {
    v[at..at + 8].copy_from_slice(&x.to_le_bytes());
}

fn edit32(v: &mut [u8], at: usize, f: impl FnOnce(u32) -> u32) {
    let x = f(get_u32(v, at));
    put_u32(v, at, x);
}

fn edit64(v: &mut [u8], at: usize, f: impl FnOnce(u64) -> u64) {
    let x = f(get_u64(v, at));
    put_u64(v, at, x);
}

fn get_u32(v: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(v[at..at + 4].try_into().unwrap())
}

fn get_u64(v: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(v[at..at + 8].try_into().unwrap())
}

impl Idx {
    fn of(bytes: &[u8]) -> Idx {
        let f = bytes.len() - FOOTER;
        let blocks = get_u64(&bytes[f..], 56) as usize;
        let t = f - 36 * blocks;
        let table = bytes[t..f].to_vec();
        let clen: usize = (0..blocks)
            .map(|i| get_u32(&table[i * 36..], 24) as usize)
            .sum();
        Idx {
            blocks: bytes[..clen].to_vec(),
            table,
            footer: bytes[f..].to_vec(),
        }
    }

    /// The file with the table's checksum and the footer's recomputed, so that
    /// only the check under test can refuse it.
    fn join(&self) -> Vec<u8> {
        let mut footer = self.footer.clone();
        put_u32(&mut footer, 148, crc32c::crc32c(&self.table));
        let crc = crc32c::crc32c(&footer[..152]);
        put_u32(&mut footer, 152, crc);
        [self.blocks.as_slice(), &self.table, &footer].concat()
    }

    fn join_raw(&self) -> Vec<u8> {
        [self.blocks.as_slice(), &self.table, &self.footer].concat()
    }

    /// The blocks of `records` (each a list of `(trace, row)` for one block),
    /// with the footer's counts made to agree with them.
    fn of_records(template: &Idx, records: &[Vec<(TraceId, u32)>]) -> Idx {
        let mut idx = Idx {
            blocks: Vec::new(),
            table: Vec::new(),
            footer: template.footer.clone(),
        };
        let (mut entries, mut traces) = (0u64, 0u64);
        let mut previous = None;
        for block in records {
            let raw: Vec<u8> = block
                .iter()
                .flat_map(|(t, row)| t.0.into_iter().chain(row.to_le_bytes()))
                .collect();
            for (t, _) in block {
                entries += 1;
                traces += u64::from(previous != Some(*t));
                previous = Some(*t);
            }
            let packed = zstd::bulk::compress(&raw, 3).unwrap();
            idx.table.extend_from_slice(&block[0].0.0);
            idx.table
                .extend_from_slice(&(idx.blocks.len() as u64).to_le_bytes());
            idx.table
                .extend_from_slice(&(packed.len() as u32).to_le_bytes());
            idx.table
                .extend_from_slice(&(raw.len() as u32).to_le_bytes());
            idx.table
                .extend_from_slice(&crc32c::crc32c(&packed).to_le_bytes());
            idx.blocks.extend_from_slice(&packed);
        }
        put_u64(&mut idx.footer, 40, traces);
        put_u64(&mut idx.footer, 48, entries);
        put_u64(&mut idx.footer, 56, records.len() as u64);
        idx
    }
}

/// A copy of the part with `bytes` as its index, and the metadata to open it
/// with: the length of the index and the trace count in its footer.
fn with_index(f: &Fixture, bytes: &[u8]) -> (PathBuf, PartMeta) {
    let dir = f.copy("i");
    std::fs::write(dir.join(LOG_INDEX_FILE), bytes).unwrap();
    let mut meta = f.meta_with_index_len(bytes.len());
    meta.traces = get_u64(&bytes[bytes.len() - FOOTER..], 40);
    (dir, meta)
}

fn index_of(f: &Fixture) -> Idx {
    Idx::of(&std::fs::read(f.dir().join(LOG_INDEX_FILE)).unwrap())
}

/// The part's own `(trace, row)` pairs in the order the index has them, cut
/// into blocks of 820 as the writer cuts them.
fn pairs(f: &Fixture) -> Vec<(TraceId, u32)> {
    let mut v: Vec<(TraceId, u32)> = f
        .model
        .iter()
        .enumerate()
        .map(|(i, m)| (m.trace.unwrap(), i as u32))
        .collect();
    v.sort_by_key(|&(t, r)| (t.0, r));
    v
}

fn blocks_of(pairs: &[(TraceId, u32)]) -> Vec<Vec<(TraceId, u32)>> {
    pairs.chunks(820).map(<[_]>::to_vec).collect()
}

#[test]
fn the_rebuilt_index_is_the_written_one() {
    // The helpers above write what the writer writes, so the cases below
    // damage one thing each.
    let f = fixture(7, false);
    let idx = index_of(&f);
    let rebuilt = Idx::of_records(&idx, &blocks_of(&pairs(&f)));
    let (dir, meta) = with_index(&f, &rebuilt.join());
    let r = LogPartReader::open(&dir, &meta).unwrap();
    r.verify().unwrap();
    assert_eq!(
        rebuilt.join(),
        std::fs::read(f.dir().join(LOG_INDEX_FILE)).unwrap()
    );
}

#[test]
fn the_open_checks_are_made_in_order() {
    let f = fixture(8, false);
    let good = index_of(&f);
    // `edit` damages the index; the first check that can see it refuses it.
    let case = |edit: &dyn Fn(&mut Idx), fix: bool| -> String {
        let mut i = Idx {
            blocks: good.blocks.clone(),
            table: good.table.clone(),
            footer: good.footer.clone(),
        };
        edit(&mut i);
        let bytes = if fix { i.join() } else { i.join_raw() };
        let (dir, meta) = with_index(&f, &bytes);
        open_err(&dir, &meta)
    };

    // 1. magic, before the version and every checksum.
    let m = case(
        &|i| {
            i.footer[0..4].copy_from_slice(b"XXXX");
            put_u32(&mut i.footer, 4, 9);
        },
        false,
    );
    assert!(m.contains("magic"), "{m}");
    // 2. version, before the footer's checksum.
    let m = case(&|i| put_u32(&mut i.footer, 4, 2), false);
    assert!(
        m.contains("format version 2") && m.contains("no migration"),
        "{m}"
    );
    assert!(m.starts_with(LOG_INDEX_FILE));
    // 3. the footer's checksum, before the part id.
    let m = case(&|i| put_u64(&mut i.footer, 8, 9), false);
    assert!(m.contains("footer checksum"), "{m}");
    // 4. the part id and the window.
    let m = case(&|i| put_u64(&mut i.footer, 8, 9), true);
    assert!(m.contains("part 9") && m.contains("not of part 1"), "{m}");
    let m = case(&|i| put_u64(&mut i.footer, 16, 1), true);
    assert!(m.contains("window"), "{m}");
    let m = case(&|i| put_u64(&mut i.footer, 24, 1), true);
    assert!(m.contains("window"), "{m}");
    // 5. the length the metadata records, before anything sized by the file.
    let bytes = good.join();
    let dir = f.copy("len");
    std::fs::write(dir.join(LOG_INDEX_FILE), &bytes).unwrap();
    let mut meta = f.meta.clone();
    meta.files
        .insert(LOG_INDEX_FILE.into(), bytes.len() as u64 + 1);
    assert!(open_err(&dir, &meta).contains("metadata says"));
    meta.files.remove(LOG_INDEX_FILE);
    assert!(open_err(&dir, &meta).contains("metadata says"));
    //    and the table that has to fit
    let m = case(&|i| put_u64(&mut i.footer, 56, u64::MAX), true);
    assert!(m.contains("do not fit"), "{m}");
    // 6. the blocks, table and footer add up to the file.
    let m = case(&|i| edit32(&mut i.table, 24, |x| x + 1), true);
    assert!(m.contains("add up"), "{m}");
    // 7. the table's checksum.
    let m = case(&|i| i.table[20] ^= 1, false);
    assert!(m.contains("table checksum"), "{m}");
    // 8. contiguous blocks.
    let m = case(&|i| put_u64(&mut i.table, 36 + 16, 1), true);
    assert!(m.contains("block 1 starts at"), "{m}");
    // 9. first keys do not decrease.
    let m = case(&|i| i.table[36..52].copy_from_slice(&[0; 16]), true);
    assert!(m.contains("smaller first key"), "{m}");
    // 10. lengths in bounds.
    for (at, v) in [(28, 0), (28, 32 * 1024 + 20), (24, 0), (24, 70_000)] {
        let m = case(&|i| put_u32(&mut i.table, at, v), true);
        // A compressed length off by itself also breaks the sum of lengths.
        assert!(
            m.contains("declares") || m.contains("add up"),
            "{at} {v}: {m}"
        );
    }
    // 11. the counts against the metadata, and the entries against the rows
    // and the blocks.
    let m = case(&|i| edit64(&mut i.footer, 32, |x| x + 1), true);
    assert!(m.contains("differs from the part's metadata"), "{m}");
    for at in [64, 72] {
        let m = case(&|i| put_u64(&mut i.footer, at, 0), true);
        assert!(m.contains("differs from the part's metadata"), "{m}");
    }
    let rows = f.meta.rows;
    let m = case(&|i| put_u64(&mut i.footer, 48, rows + 1), true);
    assert!(m.contains("entries"), "{m}");
    let m = case(&|i| put_u64(&mut i.footer, 48, 1_699), true);
    assert!(m.contains("the blocks hold"), "{m}");
    let m = case(&|i| put_u64(&mut i.footer, 40, 5_000), true);
    assert!(m.contains("differs") || m.contains("traces"), "{m}");
    let m = case(&|i| edit32(&mut i.table, 28, |x| x - 1), true);
    assert!(m.contains("whole number of records"), "{m}");
    // 12. the other files' lengths, against the footer.
    for (name, at) in [
        (LOGS_FILE, 80),
        (PIECES_BLK, 92),
        (PIECES_IDX, 104),
        (TEXT_INDEX_FILE, 116),
        (TEXT_ROWS_FILE, 128),
    ] {
        let m = case(&|i| edit64(&mut i.footer, at, |x| x + 1), true);
        assert!(m.starts_with(name) && m.contains("recorded"), "{name}: {m}");
    }
    //     and the file's checksum of `pieces.idx`, the text footers and the
    //     rows of the table.
    let m = case(&|i| edit32(&mut i.footer, 112, |x| x ^ 1), true);
    assert!(m.contains(PIECES_IDX), "{m}");
    let m = case(&|i| edit32(&mut i.footer, 140, |x| x ^ 1), true);
    assert!(m.starts_with(TEXT_INDEX_FILE), "{m}");
    let m = case(&|i| edit32(&mut i.footer, 144, |x| x ^ 1), true);
    assert!(m.starts_with(TEXT_ROWS_FILE), "{m}");

    // The metadata's counts are checked against the footer, too.
    for edit in [
        (|m: &mut PartMeta| m.rows += 1) as fn(&mut PartMeta),
        |m| m.traces += 1,
        |m| m.min_start_ns -= 1,
        |m| m.max_end_ns += 1,
        |m| m.part_id += 1,
        |m| m.window_ns += 1,
        |m| m.window_start_ns += 1,
    ] {
        let mut meta = f.meta.clone();
        edit(&mut meta);
        assert!(open_err(&f.dir(), &meta).starts_with(LOG_INDEX_FILE));
    }
    // A part whose rows are not the table's rows.
    let mut meta = f.meta.clone();
    meta.rows -= 1;
    assert!(open_err(&f.dir(), &meta).contains("differs"));
}

#[test]
fn the_version_message_names_both_versions() {
    check_log_format_version(1).unwrap();
    for v in [0, 2, u32::MAX] {
        let msg = corrupt(check_log_format_version(v).unwrap_err());
        assert!(
            msg.contains(&format!("version {v}"))
                && msg.contains("reads version 1")
                && msg.contains("no migration"),
            "{msg}"
        );
    }
}

// ---------------------------------------------------------- read checks ---

/// Opens the part with `idx` and returns the first error of reading the
/// trace blocks of `trace`, or of `verify`; the open must pass.
fn read_check(f: &Fixture, idx: &Idx, trace: TraceId) -> (String, String) {
    let (dir, meta) = with_index(f, &idx.join());
    let r = LogPartReader::open(&dir, &meta).unwrap();
    let t = corrupt(
        r.trace_rows(trace, usize::MAX)
            .expect_err("the read must fail"),
    );
    let v = corrupt(r.verify().expect_err("verify must fail"));
    (t, v)
}

#[test]
fn every_read_check_names_the_index() {
    let f = fixture(9, false);
    let template = index_of(&f);
    let pairs = pairs(&f);
    let (first, second) = (pairs[0].0, pairs[pairs.len() - 1].0);
    assert_ne!(first, second);
    let rows = f.meta.rows as u32;

    // A row that is not one of the part's.
    let mut p = pairs.clone();
    p[10].1 = rows;
    p[10..].sort_by_key(|&(t, r)| (t.0, r));
    let (t, v) = read_check(&f, &Idx::of_records(&template, &blocks_of(&p)), first);
    assert!(
        t.starts_with(LOG_INDEX_FILE) && t.contains("lists row"),
        "{t}"
    );
    assert!(
        v.starts_with(LOG_INDEX_FILE) && v.contains("lists row"),
        "{v}"
    );

    // Records that do not increase: swapped, and repeated.
    let mut p = blocks_of(&pairs);
    p[0].swap(100, 101);
    let (t, v) = read_check(&f, &Idx::of_records(&template, &p), first);
    assert!(
        t.contains("strictly") && v.contains("strictly"),
        "{t} / {v}"
    );
    let mut p = blocks_of(&pairs);
    p[0][101] = p[0][100];
    let (t, v) = read_check(&f, &Idx::of_records(&template, &p), first);
    assert!(
        t.contains("strictly") && v.contains("strictly"),
        "{t} / {v}"
    );

    // A block that starts before the one before it ends: both have the same
    // first key, so the table passes at open.
    let one_trace: Vec<(TraceId, u32)> = (0..1_640u32).map(|r| (first, r)).collect();
    let mut blocks = blocks_of(&one_trace);
    for (_, row) in &mut blocks[1] {
        *row -= 700;
    }
    let (t, v) = read_check(&f, &Idx::of_records(&template, &blocks), first);
    assert!(
        t.contains("does not end before") && v.contains("does not follow"),
        "{t} / {v}"
    );

    // A row listed for a trace that it does not hold.
    let mut p = pairs.clone();
    let (a, b) = (p[3].1, p[900].1);
    assert_ne!(f.model[a as usize].trace, f.model[b as usize].trace);
    p[3].0 = f.model[b as usize].trace.unwrap();
    p.sort_by_key(|&(t, r)| (t.0, r));
    let idx = Idx::of_records(&template, &blocks_of(&p));
    let (dir, meta) = with_index(&f, &idx.join());
    let r = LogPartReader::open(&dir, &meta).unwrap();
    // `trace_rows` reads the row it lists and finds the other trace.
    let wrong = f.model[b as usize].trace.unwrap();
    let msg = corrupt(r.trace_rows(wrong, usize::MAX).unwrap_err());
    assert!(
        msg.starts_with(LOG_INDEX_FILE) && msg.contains("another trace id"),
        "{msg}"
    );

    // A block whose first record is not the table's trace, and a block that
    // does not decompress to the length the table declares.
    let mut idx = Idx::of_records(&template, &blocks_of(&pairs));
    idx.table[36..52].copy_from_slice(&second.0);
    // Keep the keys ordered: the last block's first key is not smaller.
    let big = [0xff; 16];
    idx.table[72..88].copy_from_slice(&big);
    let (dir, meta) = with_index(&f, &idx.join());
    let r = LogPartReader::open(&dir, &meta).unwrap();
    let v = corrupt(r.verify().unwrap_err());
    assert!(
        v.starts_with(LOG_INDEX_FILE) && v.contains("does not start with"),
        "{v}"
    );

    // (one record fewer than the part has rows, so that the entries stay
    // within them)
    let mut idx = Idx::of_records(&template, &blocks_of(&pairs[..pairs.len() - 1]));
    // The last block's declared length, a record too long.
    let at = 2 * 36 + 28;
    edit32(&mut idx.table, at, |x| x + 20);
    let entries = get_u64(&idx.footer, 48) + 1;
    put_u64(&mut idx.footer, 48, entries);
    let (t, v) = read_check(&f, &idx, second);
    assert!(
        t.contains("decompress") && v.contains("decompress"),
        "{t} / {v}"
    );

    // A block whose bytes were changed after its checksum was made.
    let mut idx = Idx::of_records(&template, &blocks_of(&pairs));
    idx.blocks[5] ^= 1;
    let (t, v) = read_check(&f, &idx, first);
    assert!(
        t.contains("checksum") && v.contains("checksum"),
        "{t} / {v}"
    );

    // Counts that the blocks do not have, agreed by the metadata too.
    let mut idx = Idx::of_records(&template, &blocks_of(&pairs));
    put_u64(&mut idx.footer, 40, 3);
    let (dir, meta) = with_index(&f, &idx.join());
    let r = LogPartReader::open(&dir, &meta).unwrap();
    let v = corrupt(r.verify().unwrap_err());
    assert!(
        v.starts_with(LOG_INDEX_FILE) && v.contains("the blocks hold"),
        "{v}"
    );
}

#[test]
fn verify_names_the_file_it_finds_damaged() {
    let f = fixture(10, true);
    LogPartReader::open(f.dir(), &f.meta)
        .unwrap()
        .verify()
        .unwrap();
    // A byte of the table's pages, found by the checksum recorded in the
    // index when the table was written.
    let dir = f.copy("v");
    let len = std::fs::metadata(dir.join(LOGS_FILE)).unwrap().len();
    flip(&dir.join(LOGS_FILE), len / 3, 2);
    let r = LogPartReader::open(&dir, &f.meta).unwrap();
    let msg = corrupt(r.verify().unwrap_err());
    assert!(
        msg.starts_with(LOGS_FILE) && msg.contains(LOG_INDEX_FILE),
        "{msg}"
    );
}
