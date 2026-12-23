//! Merging profile parts: the output holds the samples of the inputs, each
//! resolving to the frames it had, in sort order, with stacks and frames
//! joined by id.

mod profile_support;

use nwdb_core::{Error, PartMeta};
use nwdb_segment::{
    MergeOptions, ProfilePartReader, WriterOptions, merge_profile_parts, merge_profile_parts_capped,
};
use nwdb_testkit::parts::{Kind, MemParts};
use profile_support::*;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn options(chunk_bytes: usize) -> MergeOptions {
    MergeOptions {
        chunk_bytes,
        level: 1,
        ..MergeOptions::default()
    }
}

/// Writes one part for each of `inputs`, merges them into part 100 and checks
/// the output against the inputs together.
fn merge_and_check(root: &Path, inputs: &[Vec<Row>], chunk_bytes: usize) -> PartMeta {
    let readers: Vec<ProfilePartReader> = inputs
        .iter()
        .enumerate()
        .map(|(i, rows)| {
            let id = i as u64 + 1;
            let meta = write_part(root, id, rows, 71, WriterOptions::default());
            open(root, &meta)
        })
        .collect();
    let refs: Vec<&ProfilePartReader> = readers.iter().collect();
    let (meta, stats) = merge_profile_parts(
        &refs,
        root,
        100,
        WINDOW_START,
        WINDOW_NS,
        options(chunk_bytes),
    )
    .unwrap();
    let all: Vec<Row> = inputs.concat();
    let merged = open(root, &meta);
    merged.verify().unwrap();
    // Sorting by the whole row compares multisets; the order of equal keys is
    // by input, which the model in input order has.
    assert_eq!(read_back(&merged), sorted(&all));
    let stacks: BTreeSet<_> = all.iter().map(|r| r.stack.clone()).collect();
    let frames: BTreeSet<_> = all.iter().flat_map(|r| r.stack.clone()).collect();
    assert_eq!(merged.stack_count(), stacks.len() as u64);
    assert_eq!(merged.frame_count(), frames.len() as u64);
    assert_eq!(meta.rows, all.len() as u64);
    assert_eq!(meta.level, 1);
    assert_eq!(stats.rows_in, stats.rows_out);
    assert_eq!(stats.traces, meta.traces);
    meta
}

#[test]
fn random_merges_keep_every_sample_and_what_it_resolves_to() {
    for (seed, parts, chunk_bytes) in [(1u64, 2, 1 << 20), (2, 3, 4096), (3, 5, 64), (4, 1, 8192)] {
        let tmp = tempfile::tempdir().unwrap();
        // One pool: the inputs share stacks.
        let pool = pool(seed, 50, 60, 9);
        let inputs: Vec<Vec<Row>> = (0..parts)
            .map(|i| rows(seed * 100 + i, 400, &pool))
            .collect();
        merge_and_check(tmp.path(), &inputs, chunk_bytes);
    }
}

#[test]
fn inputs_with_nothing_in_common_merge() {
    let tmp = tempfile::tempdir().unwrap();
    let inputs: Vec<Vec<Row>> = (0..3)
        .map(|i| {
            (0..200)
                .map(|k| {
                    let name = format!("part{i}.f{}", k % 17);
                    Row::at(
                        k * 3 + i,
                        vec![F::named(&name), F::named(&format!("{name}.caller"))],
                    )
                })
                .collect()
        })
        .collect();
    merge_and_check(tmp.path(), &inputs, 2048);
}

#[test]
fn a_merged_part_merges_again_and_equal_keys_are_all_kept() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(9, 30, 20, 5);
    let same = rows(10, 300, &pool);
    let first = merge_and_check(tmp.path(), &[same.clone(), same.clone()], 4096);
    let a = open(tmp.path(), &first);
    let (meta, _) = merge_profile_parts(
        &[&a, &a],
        tmp.path(),
        101,
        WINDOW_START,
        WINDOW_NS,
        options(4096),
    )
    .unwrap();
    assert_eq!(meta.rows, 1200);
    assert_eq!(meta.traces, first.traces);
    let merged = open(tmp.path(), &meta);
    merged.verify().unwrap();
    let mut want = read_back(&a);
    want.extend(read_back(&a));
    want.sort_by(|a, b| a.key().cmp(&b.key()));
    let mut got = read_back(&merged);
    got.sort();
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn a_merge_past_a_cap_is_refused_and_leaves_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let inputs: Vec<ProfilePartReader> = (0..2)
        .map(|i| {
            let model: Vec<Row> = (0..10)
                .map(|k| Row::at(k, vec![F::named(&format!("p{i}f{k}"))]))
                .collect();
            let meta = write_part(tmp.path(), i + 1, &model, 10, WriterOptions::default());
            open(tmp.path(), &meta)
        })
        .collect();
    let refs: Vec<&ProfilePartReader> = inputs.iter().collect();
    let merge = |caps| {
        merge_profile_parts_capped(
            &refs,
            tmp.path(),
            100,
            WINDOW_START,
            WINDOW_NS,
            options(4096),
            caps,
        )
    };
    for caps in [(19, 100, 100), (100, 19, 100), (100, 100, 19)] {
        let err = merge(caps).err().unwrap();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 2);
    }
    assert_eq!(merge((20, 20, 20)).unwrap().0.traces, 20);
}

#[test]
fn a_merge_is_stopped_and_refused_for_the_wrong_window() {
    let tmp = tempfile::tempdir().unwrap();
    let meta = write_part(
        tmp.path(),
        1,
        &[Row::at(1, vec![F::named("f")])],
        10,
        WriterOptions::default(),
    );
    let r = open(tmp.path(), &meta);
    let stop = MergeOptions {
        stop: Some(Arc::new(AtomicBool::new(true))),
        ..MergeOptions::default()
    };
    let err = merge_profile_parts(&[&r], tmp.path(), 2, WINDOW_START, WINDOW_NS, stop)
        .err()
        .unwrap();
    assert!(matches!(err, Error::Unavailable(_)), "{err}");
    let err = merge_profile_parts(
        &[&r],
        tmp.path(),
        2,
        WINDOW_START + WINDOW_NS,
        WINDOW_NS,
        options(4096),
    )
    .err()
    .unwrap();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert!(merge_profile_parts(&[], tmp.path(), 2, WINDOW_START, WINDOW_NS, options(1)).is_err());
}

#[test]
fn a_frame_seen_at_two_places_is_stored_once_with_the_copy_met_first() {
    let frame = |name: &str, load| F {
        load,
        ..F::named(name)
    };
    let stack = |load| vec![frame("f", load), frame("g", load)];
    let taller = |load| vec![frame("f", load), frame("g", load), frame("h", load)];
    // What a part keeps: the first copy of f and g, and the only one of h.
    let kept = |r: &Row, first| {
        let mut r = r.clone();
        for f in &mut r.stack {
            f.load = if f.function == "h" { 2 } else { first };
        }
        r
    };
    let tmp = tempfile::tempdir().unwrap();
    // Two batches of one row each.
    let a = [Row::at(1, stack(1)), Row::at(3, taller(2))];
    let meta = write_part(tmp.path(), 1, &a, 1, WriterOptions::default());
    let ra = open(tmp.path(), &meta);
    assert_eq!((ra.stack_count(), ra.frame_count()), (2, 3));
    assert_eq!(read_back(&ra), [kept(&a[0], 1), kept(&a[1], 1)]);

    let b = [Row::at(0, stack(5)), Row::at(2, taller(2))];
    let meta = write_part(tmp.path(), 2, &b, 1, WriterOptions::default());
    let rb = open(tmp.path(), &meta);
    let (meta, _) = merge_profile_parts(
        &[&ra, &rb],
        tmp.path(),
        3,
        WINDOW_START,
        WINDOW_NS,
        options(4096),
    )
    .unwrap();
    let merged = open(tmp.path(), &meta);
    merged.verify().unwrap();
    assert_eq!((merged.stack_count(), merged.frame_count()), (2, 3));
    let mut want: Vec<Row> = [&b[0], &a[0], &b[1], &a[1]].map(|r| kept(r, 5)).into();
    // h came first with the second input's sample at 2.
    want.iter_mut()
        .flat_map(|r| &mut r.stack)
        .filter(|f| f.function == "h")
        .for_each(|f| f.load = 2);
    assert_eq!(read_back(&merged), want);
}

#[test]
fn inputs_of_many_row_groups_and_pages_merge_row_by_row() {
    let tmp = tempfile::tempdir().unwrap();
    let inputs: Vec<Vec<Row>> = (0..2i64)
        .map(|i| {
            (0..6000i64)
                .map(|k| {
                    // Half of the stacks of the second input are the first's.
                    let n = k + i * 3000;
                    let leaf = F::named(&format!("leaf{n}"));
                    let root = F::named(&format!("root{}", n % 100));
                    Row::at(k * 2 + i, vec![leaf, root])
                })
                .collect()
        })
        .collect();
    let small = WriterOptions {
        row_group_bytes: 16 << 10,
        ..WriterOptions::default()
    };
    let readers: Vec<ProfilePartReader> = inputs
        .iter()
        .zip(1..)
        .map(|(rows, id)| {
            open(
                tmp.path(),
                &write_part(tmp.path(), id, rows, 500, small.clone()),
            )
        })
        .collect();
    let (meta, _) = merge_profile_parts(
        &[&readers[0], &readers[1]],
        tmp.path(),
        3,
        WINDOW_START,
        WINDOW_NS,
        MergeOptions {
            writer: small.clone(),
            ..options(32 << 10)
        },
    )
    .unwrap();
    assert_eq!((meta.rows, meta.traces), (12_000, 9000));
    let merged = open(tmp.path(), &meta);
    assert!(merged.frame_count() > 4096);
    let want = sorted(&inputs.concat());
    let got = read_back(&merged);
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(g, w);
    }
    merged.verify().unwrap();
}

#[test]
fn a_stop_in_the_middle_of_a_merge_leaves_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let model: Vec<Row> = (0..20_000)
        .map(|k| Row::at(k, vec![F::named(&format!("f{}", k % 500))]))
        .collect();
    let meta = write_part(tmp.path(), 1, &model, 8192, WriterOptions::default());
    let mem = MemParts::from_dir(&part_dir(tmp.path(), 1));
    let r = ProfilePartReader::open_from(&mem, &meta).unwrap();
    mem.clear();
    let ranges = || {
        mem.calls()
            .iter()
            .filter(|c| c.file == "samples.parquet" && c.kind == Kind::Exact)
            .count()
    };
    let stop = Arc::new(AtomicBool::new(false));
    let done = AtomicBool::new(false);
    let err = std::thread::scope(|s| {
        s.spawn(|| {
            while ranges() == 0 && !done.load(Ordering::Relaxed) {
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
        });
        let result = merge_profile_parts(
            &[&r],
            tmp.path(),
            2,
            WINDOW_START,
            WINDOW_NS,
            MergeOptions {
                stop: Some(stop.clone()),
                verify_inputs: false,
                ..options(4096)
            },
        );
        done.store(true, Ordering::Relaxed);
        result.err().unwrap()
    });
    assert!(matches!(err, Error::Unavailable(_)), "{err}");
    assert!(ranges() > 0);
    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 1);
}
