//! The merge of log parts for shapes the model tests do not draw: 30 inputs
//! dealt row by row, inputs that hold one time each with only arrivals to
//! order them, inputs whose order is the reverse of their rows', a tree of
//! merges, a stop at every piece, and damage after open with the inputs'
//! verification off.

mod log_support;

use log_support::*;
use nwdb_core::{Error, PartMeta, TraceId};
use nwdb_segment::textindex::Query;
use nwdb_segment::{
    LOG_INDEX_FILE, LogPartReader, MergeOptions, PIECES_BLK, PieceObserver, SearchLimits,
    TEXT_INDEX_FILE, WriterOptions, merge_log_parts,
};
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn entries(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

fn opts(chunk_bytes: usize) -> MergeOptions {
    MergeOptions {
        writer: WriterOptions {
            row_group_rows: 50,
            ..options()
        },
        chunk_bytes,
        ..MergeOptions::default()
    }
}

fn inputs(dir: &Path, parts: &[Vec<Rec>], first_id: u64) -> Vec<LogPartReader> {
    parts
        .iter()
        .enumerate()
        .map(|(i, rows)| {
            let o = WriterOptions {
                row_group_rows: 7 + i,
                ..options()
            };
            write_part(dir, first_id + i as u64, rows, 9, o).1
        })
        .collect()
}

fn merge(readers: &[&LogPartReader], dir: &Path, id: u64, o: MergeOptions) -> LogPartReader {
    let (meta, _) = merge_log_parts(readers, dir, id, WINDOW_START, WINDOW_NS, o).unwrap();
    let r = LogPartReader::open(part_dir(dir, id), &meta).unwrap();
    r.verify().unwrap();
    r
}

fn assert_model(r: &LogPartReader, model: &[Rec], w: &World, what: &str) {
    assert_eq!(read_all(r), model, "{what}");
    let mut traces: Vec<TraceId> = model.iter().filter_map(|m| m.trace).collect();
    traces.sort_by_key(|t| t.0);
    traces.dedup();
    for t in traces {
        let all: Vec<u32> = (0..model.len() as u32)
            .filter(|&i| model[i as usize].trace == Some(t))
            .collect();
        for last in [1, 3, usize::MAX] {
            let want = all[all.len().saturating_sub(last)..].to_vec();
            assert_eq!(r.trace_rows(t, last).unwrap(), want, "{what}: {t} {last}");
        }
    }
    let mut rng = StdRng::seed_from_u64(model.len() as u64);
    for _ in 0..40 {
        let q = query(&mut rng, w, 3);
        let (got, _) = r.search_counted(&q, &SearchLimits::default()).unwrap();
        assert_eq!(got, brute(&q, model), "{what}: {q:?}");
    }
    for q in [
        Query::Term("the".into()),
        Query::Not(Box::new(Query::Term("the".into()))),
    ] {
        let (got, _) = r.search_counted(&q, &SearchLimits::default()).unwrap();
        assert_eq!(got, brute(&q, model), "{what}: {q:?}");
    }
}

fn model(seed: u64, n: usize) -> (World, Vec<Rec>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let w = world(&mut rng);
    let rows = rows(&mut rng, &w, n, 9);
    (w, rows)
}

#[test]
fn thirty_inputs_dealt_row_by_row_merge_to_the_model() {
    let (w, model) = model(1, 600);
    let k = 30;
    let parts: Vec<Vec<Rec>> = (0..k)
        .map(|p| model.iter().skip(p).step_by(k).cloned().collect())
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let readers = inputs(tmp.path(), &parts, 1);
    let refs: Vec<&LogPartReader> = readers.iter().collect();
    for (id, chunk) in [(100, 1), (101, 4096), (102, 1 << 25)] {
        let r = merge(&refs, tmp.path(), id, opts(chunk));
        assert_model(&r, &model, &w, &format!("30 dealt, chunk {chunk}"));
    }
}

#[test]
fn inputs_of_one_time_each_ordered_by_arrival_alone_merge_to_the_model() {
    let (w, mut model) = model(2, 300);
    // Three times only; within one, the arrivals of the inputs interleave.
    for (i, m) in model.iter_mut().enumerate() {
        m.time_ns = WINDOW_START + (i / 100) as i64;
        m.arrival = i as u64;
        m.seq = (i % 3) as u32;
    }
    let parts: Vec<Vec<Rec>> = (0..4)
        .map(|p| {
            model
                .iter()
                .enumerate()
                .filter(|(i, _)| (i * 7 + i / 13) % 4 == p)
                .map(|(_, m)| m.clone())
                .collect()
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let readers = inputs(tmp.path(), &parts, 1);
    let refs: Vec<&LogPartReader> = readers.iter().rev().collect();
    let r = merge(&refs, tmp.path(), 50, opts(1));
    assert_model(&r, &model, &w, "equal times");
}

#[test]
fn inputs_given_newest_first_with_no_overlap_merge_to_the_model() {
    let (w, model) = model(3, 500);
    let parts: Vec<Vec<Rec>> = model.chunks(100).map(<[Rec]>::to_vec).collect();
    let tmp = tempfile::tempdir().unwrap();
    let readers = inputs(tmp.path(), &parts, 1);
    let refs: Vec<&LogPartReader> = readers.iter().rev().collect();
    for (id, chunk) in [(60, 1), (61, 1 << 20)] {
        let r = merge(&refs, tmp.path(), id, opts(chunk));
        assert_model(&r, &model, &w, &format!("newest first, chunk {chunk}"));
    }
}

#[test]
fn a_tree_of_merges_equals_one_merge() {
    let (w, model) = model(4, 480);
    let parts: Vec<Vec<Rec>> = (0..4)
        .map(|p| model.iter().skip(p).step_by(4).cloned().collect())
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let r = inputs(tmp.path(), &parts, 1);
    let ab = merge(&[&r[0], &r[1]], tmp.path(), 10, opts(3000));
    let cd = merge(&[&r[3], &r[2]], tmp.path(), 11, opts(1));
    let tree = merge(&[&cd, &ab], tmp.path(), 12, opts(1 << 20));
    let once = merge(&[&r[0], &r[1], &r[2], &r[3]], tmp.path(), 13, opts(1 << 20));
    assert_model(&tree, &model, &w, "tree");
    assert_model(&once, &model, &w, "once");
    assert_eq!(tree.meta().traces, once.meta().traces);
    assert_eq!(tree.text_stats().pieces, once.text_stats().pieces);
}

/// Sets the flag once `at` pieces have been stored.
struct StopAt {
    seen: AtomicUsize,
    at: usize,
    flag: Arc<AtomicBool>,
}

impl PieceObserver for StopAt {
    fn piece_stored(&self, _: u32, _: &[u8]) {
        if self.seen.fetch_add(1, Ordering::Relaxed) + 1 == self.at {
            self.flag.store(true, Ordering::Relaxed);
        }
    }
}

#[test]
fn a_stop_after_any_piece_is_unavailable_or_a_whole_part_and_leaves_no_temporary() {
    let (w, model) = model(5, 240);
    let parts: Vec<Vec<Rec>> = (0..3)
        .map(|p| model.iter().skip(p).step_by(3).cloned().collect())
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let readers = inputs(tmp.path(), &parts, 1);
    let refs: Vec<&LogPartReader> = readers.iter().collect();
    let before = entries(tmp.path());
    let counted = Arc::new(StopAt {
        seen: AtomicUsize::new(0),
        at: usize::MAX,
        flag: Arc::new(AtomicBool::new(false)),
    });
    let mut o = opts(1);
    o.writer.piece_observer = Some(counted.clone());
    let all = merge(&refs, tmp.path(), 99, o);
    assert_model(&all, &model, &w, "unstopped");
    std::fs::remove_dir_all(part_dir(tmp.path(), 99)).unwrap();
    let pieces = counted.seen.load(Ordering::Relaxed);
    assert!(pieces > 20, "{pieces}");
    let (mut stopped, mut finished) = (0, 0);
    for at in 1..=pieces {
        let flag = Arc::new(AtomicBool::new(false));
        let mut o = opts(1);
        o.writer.piece_observer = Some(Arc::new(StopAt {
            seen: AtomicUsize::new(0),
            at,
            flag: flag.clone(),
        }));
        o.stop = Some(flag);
        match merge_log_parts(&refs, tmp.path(), 99, WINDOW_START, WINDOW_NS, o) {
            Err(Error::Unavailable(m)) => {
                assert_eq!(m, "the merge was stopped");
                assert_eq!(entries(tmp.path()), before, "stop at piece {at}");
                stopped += 1;
            }
            Ok((meta, _)) => {
                let r = LogPartReader::open(part_dir(tmp.path(), 99), &meta).unwrap();
                r.verify().unwrap();
                assert_eq!(read_all(&r), model, "stop at piece {at}");
                drop(r);
                std::fs::remove_dir_all(part_dir(tmp.path(), 99)).unwrap();
                finished += 1;
            }
            Err(e) => panic!("stop at piece {at}: {e}"),
        }
    }
    eprintln!("{pieces} pieces: {stopped} stopped, {finished} finished");
    assert!(stopped > 0);
    for r in &readers {
        r.verify().unwrap();
    }
}

fn flip_in_place(path: &Path, at: u64) {
    use std::os::unix::fs::FileExt;
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut b = [0u8; 1];
    f.read_exact_at(&mut b, at).unwrap();
    b[0] ^= 0x41;
    f.write_all_at(&b, at).unwrap();
}

#[test]
fn damage_after_open_without_verifying_inputs_is_corrupt_or_does_not_reach_the_output() {
    let (w, model) = model(6, 300);
    let parts: Vec<Vec<Rec>> = (0..3)
        .map(|p| model.iter().skip(p).step_by(3).cloned().collect())
        .collect();
    for file in [PIECES_BLK, LOG_INDEX_FILE, TEXT_INDEX_FILE] {
        for place in [0.0, 0.3, 0.6, 0.99] {
            let tmp = tempfile::tempdir().unwrap();
            let readers = inputs(tmp.path(), &parts, 1);
            let refs: Vec<&LogPartReader> = readers.iter().collect();
            let path = part_dir(tmp.path(), 2).join(file);
            let len = std::fs::metadata(&path).unwrap().len();
            let at = ((len - 1) as f64 * place) as u64;
            flip_in_place(&path, at);
            let before = entries(tmp.path());
            let mut o = opts(2000);
            o.verify_inputs = false;
            match merge_log_parts(&refs, tmp.path(), 40, WINDOW_START, WINDOW_NS, o) {
                Ok((meta, _)) => {
                    let r = LogPartReader::open(part_dir(tmp.path(), 40), &meta).unwrap();
                    r.verify().unwrap();
                    assert_model(&r, &model, &w, &format!("{file} at {at}"));
                }
                Err(Error::Corrupt(m)) => {
                    assert!(
                        m.contains("merge input 1") && m.contains(file),
                        "{file} at {at}: {m}"
                    );
                    assert_eq!(entries(tmp.path()), before);
                }
                Err(e) => panic!("{file} at {at}: {e:?}"),
            }
        }
    }
}

#[test]
fn a_merge_of_parts_of_other_windows_and_ids_keeps_the_metadata_it_was_given() {
    let (_, model) = model(7, 40);
    let tmp = tempfile::tempdir().unwrap();
    let readers = inputs(tmp.path(), &[model[..20].to_vec(), model[20..].to_vec()], 1);
    let refs: Vec<&LogPartReader> = readers.iter().collect();
    let (meta, stats): (PartMeta, _) = merge_log_parts(
        &refs,
        tmp.path(),
        9,
        WINDOW_START - 5,
        WINDOW_NS + 10,
        MergeOptions {
            level: 7,
            ..opts(1)
        },
    )
    .unwrap();
    assert_eq!(
        (
            meta.part_id,
            meta.level,
            meta.window_start_ns,
            meta.window_ns
        ),
        (9, 7, WINDOW_START - 5, WINDOW_NS + 10)
    );
    assert_eq!((stats.rows_in, stats.rows_out, meta.rows), (40, 40, 40));
    let r = LogPartReader::open(part_dir(tmp.path(), 9), &meta).unwrap();
    assert_eq!(read_all(&r), model);
}
