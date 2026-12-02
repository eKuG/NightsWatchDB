//! A `logs.idx` whose blocks are well formed and whose checksums are right,
//! but that does not say what the table holds: a row filed under another
//! trace, a row left out, a row of no trace listed. Whatever the index says,
//! a lookup must return the model's rows or fail, and `verify`, which reads
//! every block, must not pass an index that would make a lookup silently
//! short.

mod log_support;

use log_support::*;
use nwdb_core::{PartMeta, TraceId};
use nwdb_segment::{LOG_INDEX_FILE, LogPartReader, WriterOptions};
use nwdb_testkit::fs::copy_dir;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::{Path, PathBuf};

const FOOTER: usize = 168;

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

/// A part of 400 rows in 6 traces (and some rows with none), written in
/// small row groups.
struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    meta: PartMeta,
    model: Vec<Rec>,
}

fn fixture() -> Fixture {
    let mut rng = StdRng::seed_from_u64(77);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 400, 6);
    // Every trace has at least two rows, so moving one row keeps the count.
    for (i, m) in model.iter_mut().enumerate().take(12) {
        m.trace = Some(trace_of(i as u64 % 6));
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let (meta, _) = write_part(
        &root,
        1,
        &model,
        100,
        WriterOptions {
            row_group_rows: 64,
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

    fn pairs(&self) -> Vec<(TraceId, u32)> {
        let mut v: Vec<(TraceId, u32)> = self
            .model
            .iter()
            .enumerate()
            .filter_map(|(i, m)| m.trace.map(|t| (t, i as u32)))
            .collect();
        v.sort_by_key(|&(t, r)| (t.0, r));
        v
    }

    fn traces(&self) -> Vec<TraceId> {
        let mut t: Vec<TraceId> = self.model.iter().filter_map(|m| m.trace).collect();
        t.sort_by_key(|t| t.0);
        t.dedup();
        t
    }

    fn model_rows(&self, trace: TraceId) -> Vec<u32> {
        (0..self.model.len() as u32)
            .filter(|&i| self.model[i as usize].trace == Some(trace))
            .collect()
    }

    /// A copy of the part whose index holds `pairs` (one block per 820
    /// records, as the writer cuts them), every count and checksum made to
    /// agree, and the metadata to open it with.
    fn with_pairs(&self, name: &str, pairs: &[(TraceId, u32)]) -> (PathBuf, PartMeta) {
        let bytes = std::fs::read(self.dir().join(LOG_INDEX_FILE)).unwrap();
        let mut footer = bytes[bytes.len() - FOOTER..].to_vec();
        let (mut blocks, mut table) = (Vec::new(), Vec::new());
        let (mut entries, mut traces, mut previous) = (0u64, 0u64, None);
        for block in pairs.chunks(820) {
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
            table.extend_from_slice(&block[0].0.0);
            table.extend_from_slice(&(blocks.len() as u64).to_le_bytes());
            table.extend_from_slice(&(packed.len() as u32).to_le_bytes());
            table.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            table.extend_from_slice(&crc32c::crc32c(&packed).to_le_bytes());
            blocks.extend_from_slice(&packed);
        }
        put_u64(&mut footer, 40, traces);
        put_u64(&mut footer, 48, entries);
        put_u64(&mut footer, 56, (table.len() / 36) as u64);
        put_u32(&mut footer, 148, crc32c::crc32c(&table));
        let crc = crc32c::crc32c(&footer[..164]);
        put_u32(&mut footer, 164, crc);
        let file = [blocks, table, footer].concat();

        let dir = self.root.join(name);
        copy_dir(&self.dir(), &dir);
        std::fs::write(dir.join(LOG_INDEX_FILE), &file).unwrap();
        let mut meta = self.meta.clone();
        meta.files
            .insert(LOG_INDEX_FILE.to_string(), file.len() as u64);
        meta.traces = get_u64(&file[file.len() - FOOTER..], 40);
        assert_eq!(get_u32(&file[file.len() - FOOTER..], 4), 1);
        (dir, meta)
    }
}

/// What every lookup answers against the model, for an index that may lie:
/// the traces whose lookup returned a row of another trace, with or without
/// `verify` refusing the part, and, for a part `verify` passes, rows other
/// than the model's, without an error. A part that `verify` refuses may answer
/// short (a lookup cannot see a row that the index leaves out without reading
/// the table), but never with a row that is not the trace's.
fn silently_wrong(f: &Fixture, dir: &Path, meta: &PartMeta) -> Vec<String> {
    let r = match LogPartReader::open(dir, meta) {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let verified = r.verify().is_ok();
    let mut wrong = Vec::new();
    for t in f.traces() {
        for last in [1, 2, usize::MAX] {
            let all = f.model_rows(t);
            let want = all[all.len().saturating_sub(last)..].to_vec();
            if let Ok(got) = r.trace_rows(t, last) {
                let foreign = got.iter().any(|row| !all.contains(row));
                if foreign || (verified && got != want) {
                    wrong.push(format!(
                        "trace {t} last {last}: got {got:?}, model {want:?}"
                    ));
                }
            }
        }
    }
    wrong
}

#[test]
fn the_rebuilt_index_is_the_written_one() {
    let f = fixture();
    let (dir, meta) = f.with_pairs("same", &f.pairs());
    assert_eq!(
        std::fs::read(dir.join(LOG_INDEX_FILE)).unwrap(),
        std::fs::read(f.dir().join(LOG_INDEX_FILE)).unwrap()
    );
    LogPartReader::open(&dir, &meta).unwrap().verify().unwrap();
    assert!(silently_wrong(&f, &dir, &meta).is_empty());
}

#[test]
fn a_row_filed_under_another_trace_is_never_a_silently_short_lookup() {
    let f = fixture();
    let traces = f.traces();
    let (a, b) = (traces[0], traces[1]);
    let row_of_a = *f.model_rows(a).last().unwrap();
    // (a, row) becomes (b, row): every count stays the same.
    let mut pairs = f.pairs();
    let at = pairs.iter().position(|&p| p == (a, row_of_a)).unwrap();
    pairs[at].0 = b;
    pairs.sort_by_key(|&(t, r)| (t.0, r));
    let (dir, meta) = f.with_pairs("moved", &pairs);
    let wrong = silently_wrong(&f, &dir, &meta);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_row_left_out_of_the_index_is_never_a_silently_short_lookup() {
    let f = fixture();
    let a = f.traces()[2];
    let newest = *f.model_rows(a).last().unwrap();
    let pairs: Vec<_> = f
        .pairs()
        .into_iter()
        .filter(|&p| p != (a, newest))
        .collect();
    let (dir, meta) = f.with_pairs("dropped", &pairs);
    let wrong = silently_wrong(&f, &dir, &meta);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_row_of_no_trace_listed_under_a_trace_is_refused() {
    let f = fixture();
    let bare = f.model.iter().position(|m| m.trace.is_none()).unwrap() as u32;
    let a = f.traces()[3];
    let mut pairs = f.pairs();
    pairs.push((a, bare));
    pairs.sort_by_key(|&(t, r)| (t.0, r));
    let (dir, meta) = f.with_pairs("bare", &pairs);
    let r = LogPartReader::open(&dir, &meta).unwrap();
    assert!(r.trace_rows(a, usize::MAX).is_err());
    let wrong = silently_wrong(&f, &dir, &meta);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Metadata that disagrees with the part on what `logs.idx` does not bind is
/// refused at open, naming what disagrees.
#[test]
fn metadata_that_disagrees_on_kind_version_or_other_lengths_is_refused() {
    let f = fixture();
    type Case = (&'static str, fn(&mut PartMeta), &'static str);
    let edits: [Case; 4] = [
        (
            "kind spans",
            |m| m.kind = nwdb_core::PartKind::Spans,
            "not a log part",
        ),
        (
            "format_version 9",
            |m| m.format_version = 9,
            "format version 9",
        ),
        (
            "logs.parquet one byte longer",
            |m| {
                *m.files.get_mut("logs.parquet").unwrap() += 1;
            },
            "logs.parquet",
        ),
        (
            "no pieces.blk",
            |m| {
                m.files.remove("pieces.blk");
            },
            "pieces.blk",
        ),
    ];
    for (what, edit, names) in edits {
        let mut meta = f.meta.clone();
        edit(&mut meta);
        let err = LogPartReader::open(f.dir(), &meta)
            .map(|_| ())
            .expect_err(what);
        assert!(
            matches!(err, nwdb_core::Error::Corrupt(_)) && err.to_string().contains(names),
            "{what}: {err}"
        );
    }
}
