//! Damaged, foreign and forged profile part files: damage is an error naming
//! the file, at open, at a read or at `verify`, and never a panic.

mod profile_support;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
mod support;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt32Type};
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, Int64Array, ListArray, RecordBatch, UInt32Array,
};
use arrow_schema::{DataType, Schema};
use arrow_select::take::take;
use nwdb_core::{
    Error, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS, PartKind,
    PartMeta,
};
use nwdb_segment::{
    MergeOptions, PROFILE_FRAMES_FILE, PROFILE_INDEX_FILE, PROFILE_INDEX_FOOTER_BYTES,
    PROFILE_SAMPLES_FILE, PROFILE_STACKS_FILE, ProfilePartReader, WriterOptions,
    check_profile_format_version, merge_profile_parts,
};
use nwdb_testkit::fs::copy_dir;
use parquet::arrow::ArrowWriter;
use profile_support::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use support::{corrupt, flip};

const FILES: [&str; 4] = [
    PROFILE_SAMPLES_FILE,
    PROFILE_STACKS_FILE,
    PROFILE_FRAMES_FILE,
    PROFILE_INDEX_FILE,
];

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    meta: PartMeta,
}

impl Fixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let pool = pool(11, 30, 25, 6);
        let meta = write_part(
            &root,
            1,
            &rows(12, 400, &pool),
            100,
            WriterOptions::default(),
        );
        Fixture {
            _tmp: tmp,
            root,
            meta,
        }
    }

    fn dir(&self) -> PathBuf {
        part_dir(&self.root, 1)
    }

    fn copy(&self, name: &str) -> PathBuf {
        let to = self.root.join(name);
        copy_dir(&self.dir(), &to);
        to
    }
}

/// Opens the part, reads all of it and verifies it: the first error.
fn everything(dir: &Path, meta: &PartMeta) -> Option<Error> {
    let r = match ProfilePartReader::open(dir, meta) {
        Ok(r) => r,
        Err(e) => return Some(e),
    };
    let stacks: Vec<u32> = (0..r.stack_count() as u32).collect();
    let frames: Vec<u32> = (0..r.frame_count() as u32).collect();
    // The reads may or may not notice; they must not panic.
    let read = r
        .samples(0, r.sample_count(), None)
        .err()
        .or(r.stacks(&stacks, None).err())
        .or(r.frames(&frames, None).err());
    let verified = r.verify().err();
    verified.or(read)
}

#[test]
fn every_flipped_byte_of_the_directory_and_footer_is_corrupt() {
    let f = Fixture::new();
    let dir = f.copy("flipped");
    let path = dir.join(PROFILE_INDEX_FILE);
    let len = std::fs::metadata(&path).unwrap().len();
    assert!(
        len < 4096,
        "the index must be small to flip every byte: {len}"
    );
    for at in 0..len {
        let bit = (at % 8) as u8;
        flip(&path, at, bit);
        // Open reads no block of the directory: `verify` does.
        let err = everything(&dir, &f.meta)
            .unwrap_or_else(|| panic!("byte {at} of {len} went unnoticed"));
        let msg = corrupt(err);
        assert!(msg.starts_with(PROFILE_INDEX_FILE), "{msg}");
        flip(&path, at, bit);
    }
    assert!(everything(&dir, &f.meta).is_none());
}

#[test]
fn flipped_bytes_of_the_tables_are_found_by_open_or_verify() {
    let f = Fixture::new();
    let dir = f.copy("flipped");
    for name in [
        PROFILE_SAMPLES_FILE,
        PROFILE_STACKS_FILE,
        PROFILE_FRAMES_FILE,
    ] {
        let path = dir.join(name);
        let len = std::fs::metadata(&path).unwrap().len();
        for at in (0..len).step_by(61).chain([len - 1, len - 5, len - 9]) {
            flip(&path, at, 4);
            let err = everything(&dir, &f.meta)
                .unwrap_or_else(|| panic!("{name}: byte {at} of {len} went unnoticed"));
            let msg = corrupt(err);
            assert!(msg.starts_with(name), "{name} at {at}: {msg}");
            flip(&path, at, 4);
        }
    }
    assert!(everything(&dir, &f.meta).is_none());
}

#[test]
fn truncated_and_missing_files_are_corrupt_at_open() {
    let f = Fixture::new();
    for name in FILES {
        let dir = f.copy(&format!("cut-{name}"));
        let path = dir.join(name);
        let bytes = std::fs::read(&path).unwrap();
        for keep in [bytes.len() - 1, bytes.len() / 2, 0] {
            std::fs::write(&path, &bytes[..keep]).unwrap();
            let err = ProfilePartReader::open(&dir, &f.meta).err().unwrap();
            corrupt(err);
        }
        std::fs::remove_file(&path).unwrap();
        corrupt(ProfilePartReader::open(&dir, &f.meta).err().unwrap());
    }
}

#[test]
fn another_kind_version_or_part_is_refused() {
    let f = Fixture::new();
    let dir = f.dir();
    let open = |meta: &PartMeta| corrupt(ProfilePartReader::open(&dir, meta).err().unwrap());
    let mut meta = f.meta.clone();
    meta.kind = PartKind::Metrics;
    assert!(open(&meta).contains("not a profile part"));
    let mut meta = f.meta.clone();
    meta.format_version = 2;
    let msg = open(&meta);
    assert!(msg.contains("there is no migration"));
    assert!(msg.contains("a newer release wrote it"), "{msg}");
    assert!(check_profile_format_version(1).is_ok());
    for edit in [
        (|m: &mut PartMeta| m.part_id = 9) as fn(&mut PartMeta),
        |m| m.rows += 1,
        |m| m.traces += 1,
        |m| m.min_start_ns += 1,
        |m| m.max_end_ns += 1,
        |m| m.window_start_ns += 1,
    ] {
        let mut meta = f.meta.clone();
        edit(&mut meta);
        open(&meta);
    }

    // A footer that says it is of a later version, with a checksum to match.
    let dir = f.copy("later");
    let path = dir.join(PROFILE_INDEX_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    let footer = bytes.len() - PROFILE_INDEX_FOOTER_BYTES;
    bytes[footer + 4] = 2;
    let crc = crc32c::crc32c(&bytes[footer..bytes.len() - 4]);
    let end = bytes.len();
    bytes[end - 4..].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, bytes).unwrap();
    let msg = corrupt(ProfilePartReader::open(&dir, &f.meta).err().unwrap());
    assert!(msg.contains("there is no migration"), "{msg}");
}

/// Table `i` of the part (samples, stacks, frames) as one batch.
fn read_table(r: &ProfilePartReader, i: usize) -> RecordBatch {
    let batches = match i {
        0 => r.samples(0, r.sample_count(), None),
        1 => r.stacks(&(0..r.stack_count() as u32).collect::<Vec<_>>(), None),
        _ => r.frames(&(0..r.frame_count() as u32).collect::<Vec<_>>(), None),
    }
    .unwrap();
    assert_eq!(batches.len(), 1);
    batches.into_iter().next().unwrap()
}

/// A copy of the part with table `i` replaced by `edit` of it. The footer
/// records the new length and tail checksum, and the checksum of the whole
/// file only if `seal` is set.
fn forged(
    f: &Fixture,
    name: &str,
    i: usize,
    seal: bool,
    edit: impl FnOnce(RecordBatch) -> RecordBatch,
) -> (PathBuf, PartMeta) {
    let batch = edit(read_table(
        &ProfilePartReader::open(f.dir(), &f.meta).unwrap(),
        i,
    ));
    let dir = f.copy(name);
    let file = [
        PROFILE_SAMPLES_FILE,
        PROFILE_STACKS_FILE,
        PROFILE_FRAMES_FILE,
    ][i];
    let mut bytes = Vec::new();
    let mut w = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    std::fs::write(dir.join(file), &bytes).unwrap();
    let mut meta = f.meta.clone();
    meta.files.insert(file.to_string(), bytes.len() as u64);

    let path = dir.join(PROFILE_INDEX_FILE);
    let mut index = std::fs::read(&path).unwrap();
    let footer = index.len() - PROFILE_INDEX_FOOTER_BYTES;
    let mut put = |at: usize, value: &[u8]| {
        index[footer + at..footer + at + value.len()].copy_from_slice(value);
    };
    put(88 + 12 * i, &(bytes.len() as u64).to_le_bytes());
    if seal {
        put(96 + 12 * i, &crc32c::crc32c(&bytes).to_le_bytes());
    }
    put(128 + 12 * i, &4u64.to_le_bytes());
    put(136 + 12 * i, &crc32c::crc32c(&bytes[4..]).to_le_bytes());
    let end = index.len();
    let crc = crc32c::crc32c(&index[footer..end - 4]);
    index[end - 4..].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, index).unwrap();
    (dir, meta)
}

fn verify_err(dir: &Path, meta: &PartMeta) -> String {
    corrupt(
        ProfilePartReader::open(dir, meta)
            .unwrap()
            .verify()
            .expect_err("verify must fail"),
    )
}

fn replace(batch: RecordBatch, column: usize, array: ArrayRef) -> RecordBatch {
    let mut columns = batch.columns().to_vec();
    columns[column] = array;
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

/// `column` of 16-byte ids with a bit of the first one flipped.
fn wrong_id(batch: RecordBatch, column: usize) -> RecordBatch {
    let ids = batch.column(column).as_fixed_size_binary();
    let mut bytes = ids.value_data().to_vec();
    bytes[0] ^= 1;
    let ids = FixedSizeBinaryArray::try_new(16, bytes.into(), None).unwrap();
    replace(batch, column, Arc::new(ids))
}

#[test]
fn verify_refuses_what_checksums_alone_would_pass() {
    let f = Fixture::new();
    // Rewriting a table unchanged is accepted, so each refusal below is of
    // the change.
    for i in 0..3 {
        let (dir, meta) = forged(&f, &format!("same{i}"), i, true, |b| b);
        ProfilePartReader::open(&dir, &meta)
            .unwrap()
            .verify()
            .unwrap();
    }

    let (dir, meta) = forged(&f, "stack-id", 1, true, |b| wrong_id(b, 0));
    assert!(verify_err(&dir, &meta).contains("stack_id is not the hash"));
    let (dir, meta) = forged(&f, "frame-id", 2, true, |b| wrong_id(b, 0));
    assert!(verify_err(&dir, &meta).contains("frame_id is not the hash"));

    // Stack numbers in another order than first use.
    let stack_column = read_table(&ProfilePartReader::open(f.dir(), &f.meta).unwrap(), 0)
        .schema()
        .index_of("stack")
        .unwrap();
    for (name, change, want) in [
        (
            "order",
            (|n: u32| if n < 2 { 1 - n } else { n }) as fn(u32) -> u32,
            "used before",
        ),
        ("range", |n| n + 1000, "out of range"),
    ] {
        let (dir, meta) = forged(&f, name, 0, true, |b| {
            let stacks = b.column(stack_column).as_primitive::<UInt32Type>();
            let changed: UInt32Array = stacks.values().iter().map(|&n| Some(change(n))).collect();
            let changed = UInt32Array::from(changed.values().to_vec());
            replace(b, stack_column, Arc::new(changed))
        });
        let msg = verify_err(&dir, &meta);
        assert!(msg.contains(want), "{msg}");
    }
}

#[test]
fn a_table_with_another_checksum_than_recorded_is_refused_by_verify() {
    let f = Fixture::new();
    for (i, file) in [
        PROFILE_SAMPLES_FILE,
        PROFILE_STACKS_FILE,
        PROFILE_FRAMES_FILE,
    ]
    .into_iter()
    .enumerate()
    {
        // Every value is as before; only the bytes differ.
        let (dir, meta) = forged(&f, &format!("crc{i}"), i, false, |b| b);
        let msg = verify_err(&dir, &meta);
        assert!(
            msg.starts_with(file) && msg.contains("checksum mismatch"),
            "{msg}"
        );
    }
}

#[test]
fn a_merge_names_the_damaged_input_and_leaves_nothing() {
    let f = Fixture::new();
    let good = ProfilePartReader::open(f.dir(), &f.meta).unwrap();
    // Found by the check of the inputs, and, without it, by the merge itself.
    let (crc_dir, crc_meta) = forged(&f, "crc", 2, false, |b| b);
    let stack_column = read_table(&good, 0).schema().index_of("stack").unwrap();
    let (order_dir, order_meta) = forged(&f, "order", 0, true, |b| {
        let stacks = b.column(stack_column).as_primitive::<UInt32Type>();
        let swapped: Vec<u32> = stacks
            .values()
            .iter()
            .map(|&n| if n < 2 { 1 - n } else { n })
            .collect();
        replace(b, stack_column, Arc::new(UInt32Array::from(swapped)))
    });
    let time_column = read_table(&good, 0).schema().index_of("time_ns").unwrap();
    let (back_dir, back_meta) = forged(&f, "back", 0, true, |b| {
        let times = b.column(time_column).as_primitive::<Int64Type>();
        let reversed: Vec<i64> = times.values().iter().rev().copied().collect();
        replace(b, time_column, Arc::new(Int64Array::from(reversed)))
    });
    for (dir, meta, verify_inputs, want) in [
        (crc_dir, crc_meta, true, "checksum mismatch"),
        (order_dir, order_meta, false, "order of first use"),
        (back_dir, back_meta, false, "sorts after"),
    ] {
        let bad = ProfilePartReader::open(dir, &meta).unwrap();
        let out = tempfile::tempdir().unwrap();
        let options = MergeOptions {
            verify_inputs,
            ..MergeOptions::default()
        };
        let err = merge_profile_parts(
            &[&good, &bad],
            out.path(),
            2,
            WINDOW_START,
            WINDOW_NS,
            options,
        )
        .err()
        .unwrap();
        let msg = corrupt(err);
        assert!(
            msg.contains(want) && msg.contains("merge input 1 ("),
            "{msg}"
        );
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    }
}

/// A part of two samples over two frames: stacks `[a, b]` and `[b, a]`.
fn two_stacks() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let (a, b) = (F::named("a"), F::named("b"));
    let model = [
        Row::at(1, vec![a.clone(), b.clone()]),
        Row::at(2, vec![b, a]),
    ];
    let meta = write_part(&root, 1, &model, 10, WriterOptions::default());
    Fixture {
        _tmp: tmp,
        root,
        meta,
    }
}

#[test]
fn verify_refuses_frames_out_of_order_and_stacks_unused_or_twice() {
    let f = two_stacks();
    let (dir, meta) = forged(&f, "frames", 1, true, |b| {
        let lists: &ListArray = b.column(1).as_list();
        let DataType::List(item) = lists.data_type() else {
            panic!("a list")
        };
        let swapped = ListArray::new(
            item.clone(),
            lists.offsets().clone(),
            Arc::new(UInt32Array::from(vec![1, 0, 1, 0])),
            None,
        );
        replace(b, 1, Arc::new(swapped))
    });
    let msg = verify_err(&dir, &meta);
    assert!(
        msg.starts_with(PROFILE_STACKS_FILE) && msg.contains("used before"),
        "{msg}"
    );

    let (dir, meta) = forged(&f, "twice", 1, true, |b| {
        let first = UInt32Array::from(vec![0, 0]);
        let columns: Vec<ArrayRef> = b
            .columns()
            .iter()
            .map(|c| take(c, &first, None).unwrap())
            .collect();
        RecordBatch::try_new(b.schema(), columns).unwrap()
    });
    assert!(verify_err(&dir, &meta).contains("a stack is stored twice"));

    let stack_column = read_table(&open(&f.root, &f.meta), 0)
        .schema()
        .index_of("stack")
        .unwrap();
    let (dir, meta) = forged(&f, "unused", 0, true, |b| {
        replace(b, stack_column, Arc::new(UInt32Array::from(vec![0, 0])))
    });
    assert!(verify_err(&dir, &meta).contains("a stack that no sample uses"));
}

#[test]
fn a_null_in_a_sample_column_that_has_none_is_refused() {
    let f = Fixture::new();
    let (dir, meta) = forged(&f, "null", 0, true, |b| {
        let schema = b.schema();
        let fields: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect();
        let mut columns = b.columns().to_vec();
        let at = schema.index_of("time_ns").unwrap();
        let mut times: Vec<Option<i64>> = columns[at].as_primitive::<Int64Type>().iter().collect();
        times[0] = None;
        columns[at] = Arc::new(Int64Array::from(times));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    });
    let msg = verify_err(&dir, &meta);
    assert!(msg.contains("a null in column time_ns"), "{msg}");
}

#[test]
fn a_footer_past_a_cap_is_refused_at_open() {
    let f = two_stacks();
    for (at, cap) in [
        (32, MAX_PROFILE_PART_SAMPLES),
        (40, MAX_PROFILE_PART_STACKS),
        (48, MAX_PROFILE_PART_FRAMES),
    ] {
        let dir = f.copy(&format!("cap{at}"));
        let mut meta = f.meta.clone();
        match at {
            32 => meta.rows = cap + 1,
            40 => meta.traces = cap + 1,
            _ => {}
        }
        edit_index(&dir, &mut meta, |_, footer| {
            footer[at..at + 8].copy_from_slice(&(cap + 1).to_le_bytes());
        });
        let msg = corrupt(ProfilePartReader::open(&dir, &meta).err().unwrap());
        assert!(msg.contains("past the caps"), "{msg}");
    }
}

/// Rewrites `profiles.idx`, which has one block: `edit` gets the records of
/// the block and the footer, and every checksum is made to match.
fn edit_index(dir: &Path, meta: &mut PartMeta, edit: impl FnOnce(&mut Vec<u8>, &mut [u8])) {
    let path = dir.join(PROFILE_INDEX_FILE);
    let index = std::fs::read(&path).unwrap();
    let footer_at = index.len() - PROFILE_INDEX_FOOTER_BYTES;
    let mut footer = index[footer_at..].to_vec();
    let mut table = index[footer_at - 36..footer_at].to_vec();
    let clen = u32::from_le_bytes(table[24..28].try_into().unwrap()) as usize;
    assert_eq!(clen + 36, footer_at, "one block");
    let mut raw = zstd::bulk::decompress(&index[..clen], 32 << 10).unwrap();
    edit(&mut raw, &mut footer);
    let mut out = zstd::bulk::compress(&raw, 3).unwrap();
    table[24..28].copy_from_slice(&(out.len() as u32).to_le_bytes());
    table[28..32].copy_from_slice(&(raw.len() as u32).to_le_bytes());
    table[32..36].copy_from_slice(&crc32c::crc32c(&out).to_le_bytes());
    footer[124..128].copy_from_slice(&crc32c::crc32c(&table).to_le_bytes());
    let crc = crc32c::crc32c(&footer[..PROFILE_INDEX_FOOTER_BYTES - 4]);
    footer[PROFILE_INDEX_FOOTER_BYTES - 4..].copy_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&table);
    out.extend_from_slice(&footer);
    meta.files
        .insert(PROFILE_INDEX_FILE.to_string(), out.len() as u64);
    std::fs::write(&path, out).unwrap();
}

#[test]
fn a_wrong_marker_or_sum_in_the_directory_is_refused() {
    // Two entries: the second sample is of another period.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let mut other = Row::at(2, Vec::new());
    other.period += 1;
    let meta = write_part(
        &root,
        1,
        &[Row::at(1, Vec::new()), other],
        10,
        WriterOptions::default(),
    );
    let f = Fixture {
        _tmp: tmp,
        root,
        meta,
    };
    // A record: marker, u16 length, slice.
    let second = |raw: &[u8]| 3 + usize::from(u16::from_le_bytes([raw[1], raw[2]]));
    for (name, at_second, marker, want) in [
        (
            "first",
            false,
            1,
            "a continuation where an entry is expected",
        ),
        (
            "second",
            true,
            1,
            "a continuation where an entry is expected",
        ),
        ("unknown", true, 2, "unknown marker"),
    ] {
        let dir = f.copy(name);
        let mut meta = f.meta.clone();
        edit_index(&dir, &mut meta, |raw, _| {
            let at = if at_second { second(raw) } else { 0 };
            assert_eq!(raw[at], 0);
            raw[at] = marker;
        });
        let msg = verify_err(&dir, &meta);
        assert!(msg.contains(want), "{name}: {msg}");
    }

    let dir = f.copy("sum");
    let mut meta = f.meta.clone();
    edit_index(&dir, &mut meta, |raw, _| {
        // An entry ends: sum 16 bytes, then six 8-byte numbers.
        let end = second(raw);
        raw[end - 64] ^= 4;
    });
    let msg = verify_err(&dir, &meta);
    assert!(msg.contains("does not add up"), "{msg}");
}

#[test]
fn observations_that_do_not_agree_with_the_lists_are_refused() {
    let f = Fixture::new();
    let at = read_table(&open(&f.root, &f.meta), 0)
        .schema()
        .index_of("observations")
        .unwrap();
    let (dir, meta) = forged(&f, "observations", 0, true, |b| {
        let mut n = b.column(at).as_primitive::<Int64Type>().values().to_vec();
        n[0] += 1;
        replace(b, at, Arc::new(Int64Array::from(n)))
    });
    let msg = verify_err(&dir, &meta);
    assert!(msg.contains("observations of a sample"), "{msg}");
}

/// Lowers the value count in the header of the first data page of `column`
/// from 20 to 10: the column ends early and nothing else changes.
fn shorten_page(dir: &Path, file: &str, column: &str) {
    let path = dir.join(file);
    let meta = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
        .unwrap()
        .metadata()
        .clone();
    let chunk = meta.row_group(0).columns().iter();
    let at = chunk
        .into_iter()
        .find(|c| c.column_path().string() == column)
        .unwrap()
        .data_page_offset() as usize;
    let mut bytes = std::fs::read(&path).unwrap();
    // The data page header (field 2c) and its first field, the value count,
    // as zigzag varints.
    let count = at
        + bytes[at..]
            .windows(2)
            .position(|w| w == [0x2c, 0x15])
            .unwrap()
        + 2;
    assert_eq!(bytes[count], 40);
    bytes[count] = 20;
    std::fs::write(&path, bytes).unwrap();
}

#[test]
fn a_page_with_fewer_values_than_asked_for_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let model: Vec<Row> = (0..20)
        .map(|k| Row::at(k, vec![F::named(&format!("f{k}"))]))
        .collect();
    let meta = write_part(tmp.path(), 1, &model, 20, WriterOptions::default());
    let dir = part_dir(tmp.path(), 1);
    shorten_page(&dir, PROFILE_FRAMES_FILE, "function_name");
    shorten_page(&dir, PROFILE_SAMPLES_FILE, "period");
    let r = ProfilePartReader::open(&dir, &meta).unwrap();
    let rows: Vec<u32> = (0..20).collect();
    let want = "10 rows were read where 20 were asked for";
    let by_number = corrupt(r.frames(&rows, Some(&["function_name"])).unwrap_err());
    assert!(by_number.contains(want), "{by_number}");
    let by_range = corrupt(r.samples(0, 20, Some(&["period"])).unwrap_err());
    assert!(by_range.contains(want), "{by_range}");
    let slices = r.frame_slices(&rows, Some(&["function_name"])).unwrap();
    let last = corrupt(slices.last().unwrap().unwrap_err());
    assert!(last.contains(want), "{last}");
}
