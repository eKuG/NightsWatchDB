//! Crash injection with profile samples beside spans in the log: the
//! crash-test child ingests a profile record for each span record and aborts
//! itself at a named stage of a flush, a merge or a retention pass. After the
//! restart every acknowledged sample is there once, and no directory is left
//! over.

mod common;
mod profile_support;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use common::*;
use nwdb_core::{PartKind, PartMeta, part_dir_name};
use nwdb_segment::ProfilePartReader;
use profile_support::*;
use support::{copy_dir, disk_state, recover_and_check, run_child};

type Ids = BTreeSet<u64>;

fn env(stage: &str, n: u64) -> Vec<(&'static str, String)> {
    vec![
        ("NWDB_ABORT_AT", format!("{stage}:{n}")),
        ("NWDB_PROFILES", "with".to_string()),
    ]
}

/// What the child acknowledged before it aborted at `stage`, the `n`-th
/// time: span record ids and profile record ids.
fn crash_at(dir: &Path, stage: &str, n: u64) -> (Ids, Ids) {
    let run = run_child(dir, 0, 0, &env(stage, n), None);
    run.assert_aborted_at(stage);
    (
        run.acked.into_iter().collect(),
        run.profiles.into_iter().collect(),
    )
}

/// Recovers `dir` and checks that both samples of every record of `profiles`
/// are there, that no sample is there twice (a record that was logged and not
/// acknowledged may be there) or is one of `gone`, that every span record of
/// `spans` is there once and that no directory is left over.
fn recover(
    dir: &Path,
    (spans, profiles): (&Ids, &Ids),
    gone: &[Sample],
    small_buffer: bool,
    what: &str,
    sentinel: u128,
) {
    let mut o = opts(dir);
    if small_buffer {
        // The replay flushes while it reads.
        o.buffer_bytes = 2048;
    }
    let e = open_profiles(o);
    let mut count: BTreeMap<Sample, usize> = BTreeMap::new();
    for s in everywhere(&e) {
        *count.entry(s).or_default() += 1;
    }
    for (s, &n) in &count {
        assert_eq!(n, 1, "{what}: {s:?} is there {n} times");
        assert!(
            crash_samples(s.value as u64).contains(s),
            "{what}: {s:?} was never sent"
        );
        assert!(!gone.contains(s), "{what}: {s:?} came back");
    }
    for &id in profiles {
        for s in crash_samples(id) {
            assert!(
                count.contains_key(&s) || gone.contains(&s),
                "{what}: acknowledged {s:?} is lost"
            );
        }
    }
    e.shutdown().unwrap();
    // Everything is in parts now, so the common decoders can open it.
    recover_and_check(dir, spans, false, what, sentinel)
        .shutdown()
        .unwrap();
    let (_, unreferenced) = disk_state(dir);
    assert!(unreferenced.is_empty(), "{what}: {unreferenced:?}");
}

#[test]
fn abort_at_every_flush_stage_keeps_each_acknowledged_sample_once() {
    // The second flush of the child. A flush writes a span part or two and
    // three profile parts, and `PartWritten` is named by how many parts have
    // been written in all.
    let mut cases: Vec<(&str, u64)> = vec![
        ("FlushFrozen", 2),
        ("AllPartsWritten", 2),
        ("Committed", 2),
        ("Published", 2),
        ("LogRotated", 2),
        ("Trimmed", 2),
    ];
    cases.extend([1, 2, 3, 4, 6, 9].map(|n| ("PartWritten", n)));
    for (i, (stage, n)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let (spans, profiles) = crash_at(dir.path(), stage, n);
        assert!(!spans.is_empty() && !profiles.is_empty(), "{stage}:{n}");
        let what = format!("{stage}:{n}");
        recover(
            dir.path(),
            (&spans, &profiles),
            &[],
            i % 2 == 1,
            &what,
            i as u128,
        );
    }
}

#[test]
fn abort_at_every_merge_and_retention_stage_holding_profile_parts() {
    let base = tempfile::tempdir().unwrap();
    let (spans_before, profiles_before) = crash_at(base.path(), "Trimmed", 8);
    let (base_state, _) = disk_state(base.path());

    // Merges: the policy takes the window with the most parts first, the
    // older window and then the kind among equals.
    let mut groups: BTreeMap<(i64, PartKind), Vec<PartMeta>> = BTreeMap::new();
    for p in &base_state.parts {
        groups
            .entry((p.window_start_ns, p.kind))
            .or_default()
            .push(p.clone());
    }
    let mut merges: Vec<_> = groups.into_iter().filter(|(_, v)| v.len() >= 2).collect();
    merges.sort_by_key(|(_, v)| std::cmp::Reverse(v.len()));
    let at = merges
        .iter()
        .position(|((_, kind), _)| *kind == PartKind::Profiles)
        .expect("the base has no window with two profile parts");
    let (window, inputs) = (merges[at].0.0, merges[at].1.clone());
    let input_ids: BTreeSet<u64> = inputs.iter().map(|m| m.part_id).collect();
    let input_samples: u64 = inputs.iter().map(|m| m.rows).sum();
    let deleted_before: usize = merges[..at].iter().map(|(_, v)| v.len()).sum();
    let n = at as u64 + 1;
    for (i, (stage, n)) in [
        ("MergeStarting", n),
        ("MergeWritten", n),
        ("ReplaceMapBuilt", n),
        ("BeforeReplaceCommit", n),
        ("ReplaceCommitted", n),
        ("ReplacePublished", n),
        ("PartDirDeleted", deleted_before as u64 + 1),
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let mut vars = env(stage, n);
        vars.push(("NWDB_COMPACT", "2".to_string()));
        // No flush of the child's own while the merge runs.
        vars.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        let run = run_child(dir.path(), 5_000_000, 0, &vars, None);
        run.assert_aborted_at(stage);

        let (state, _) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        let merged: Vec<&PartMeta> = state
            .parts
            .iter()
            .filter(|p| p.kind == PartKind::Profiles && p.window_start_ns == window)
            .filter(|p| p.level > 0)
            .collect();
        if i < 4 {
            assert!(input_ids.is_subset(&live), "{stage}");
            assert!(merged.is_empty(), "{stage}");
        } else {
            assert!(input_ids.is_disjoint(&live), "{stage}");
            assert_eq!(merged.len(), 1, "{stage}");
            assert_eq!(merged[0].rows, input_samples, "{stage}");
        }

        let spans: Ids = spans_before.iter().chain(&run.acked).copied().collect();
        let profiles: Ids = profiles_before
            .iter()
            .chain(&run.profiles)
            .copied()
            .collect();
        recover(
            dir.path(),
            (&spans, &profiles),
            &[],
            i % 2 == 0,
            &format!("merge, {stage}"),
            100 + i as u128,
        );
    }

    // Retention: a clock at which the first profile window, and with it every
    // span window of the base, is expired when the child opens the directory.
    let (cutoff_end, retention_ns) = (PW, 1_000);
    let expired: Vec<&PartMeta> = base_state
        .parts
        .iter()
        .filter(|p| p.window_start_ns + p.window_ns <= cutoff_end)
        .collect();
    let expired_ids: BTreeSet<u64> = expired.iter().map(|p| p.part_id).collect();
    assert!(expired.len() < base_state.parts.len(), "nothing is kept");
    let expired_samples: Vec<Sample> = expired
        .iter()
        .filter(|p| p.kind == PartKind::Profiles)
        .flat_map(|m| {
            let dir = base.path().join("parts").join(part_dir_name(m.part_id));
            part_samples(&ProfilePartReader::open(dir, m).unwrap())
        })
        .collect();
    assert!(!expired_samples.is_empty());
    let expired_spans: Ids = {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(base.path(), copy.path());
        let e = open_profiles(opts(copy.path()));
        let ids = e
            .snapshot()
            .part_traces()
            .into_iter()
            .filter(|(id, _)| expired_ids.contains(id))
            .flat_map(|(_, traces)| traces)
            .map(|t| u128::from_be_bytes(t.0) as u64 - 1)
            .collect();
        e.shutdown().unwrap();
        ids
    };
    for (i, stage) in [
        "RetentionDecided",
        "ReplaceMapBuilt",
        "BeforeReplaceCommit",
        "ReplaceCommitted",
        "ReplacePublished",
        "PartDirDeleted",
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let mut vars = env(stage, 1);
        vars.push(("NWDB_RETENTION_NS", retention_ns.to_string()));
        vars.push(("NWDB_CLOCK_NS", (cutoff_end + retention_ns).to_string()));
        vars.push(("NWDB_BUFFER_BYTES", (1u64 << 30).to_string()));
        let run = run_child(dir.path(), 5_000_000, 0, &vars, None);
        run.assert_aborted_at(stage);

        let committed = i >= 3;
        let (state, _) = disk_state(dir.path());
        let live: BTreeSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
        if committed {
            assert!(expired_ids.is_disjoint(&live), "{stage}");
        } else {
            assert!(expired_ids.is_subset(&live), "{stage}");
        }
        let mut spans: Ids = spans_before.iter().chain(&run.acked).copied().collect();
        let profiles: Ids = profiles_before
            .iter()
            .chain(&run.profiles)
            .copied()
            .collect();
        let mut gone: &[Sample] = &[];
        if committed {
            spans.retain(|id| !expired_spans.contains(id));
            gone = &expired_samples;
        }
        recover(
            dir.path(),
            (&spans, &profiles),
            gone,
            i % 2 == 0,
            &format!("retention, {stage}"),
            200 + i as u128,
        );
    }
}
