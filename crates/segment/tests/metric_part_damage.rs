//! Damaged and foreign metric part files: damage is an error naming the file
//! and never a wrong answer, whatever the byte that is damaged.

mod metric_support;
mod support;

use metric_support::*;
use nwdb_core::{Error, PartMeta};
use nwdb_segment::{
    METRIC_INDEX_FILE, METRIC_INDEX_FOOTER_BYTES, MetricPartReader, POINTS_FILE, SERIES_FILE,
    WriterOptions, check_metric_format_version,
};
use nwdb_testkit::fs::copy_dir;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::PathBuf;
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
