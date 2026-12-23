//! Tests of the profile parts that need the engine's internals: the cut of a
//! window at the part caps and the merge that the caps do not allow (the caps
//! are lowered for the test thread).

// The other in-crate tests include the same support files.
#[allow(clippy::duplicate_mod)]
#[path = "../tests/common/mod.rs"]
mod common;
#[allow(clippy::duplicate_mod)]
#[path = "../tests/profile_support/mod.rs"]
mod profile_support;

use common::*;
use profile_support::*;

use crate::flush::PROFILE_PART_CAPS;

/// Seven samples over three stacks (`read main`, `write main` and the empty
/// one) of three frames, cut by each cap in turn.
#[test]
fn a_window_above_a_part_cap_is_cut_into_parts() {
    let many = u64::MAX;
    for (caps, shape) in [
        ((3, many, many), vec![3, 3, 1]),
        ((many, 1, many), vec![1; 7]),
        ((many, many, 2), vec![1, 2, 1, 2, 1]),
    ] {
        PROFILE_PART_CAPS.with(|c| c.set(caps));
        let dir = tempfile::tempdir().unwrap();
        let e = open_profiles(opts(dir.path()));
        // One service, so that the parts hold the samples in time order.
        let mut rows = samples(1, 7);
        for r in &mut rows {
            r.service = "api".to_string();
        }
        ingest_profiles(&e, &rows).unwrap();
        e.flush().unwrap();
        let got: Vec<usize> = parts(&e.snapshot()).iter().map(|p| p.1.len()).collect();
        assert_eq!(got, shape, "{caps:?}");
        assert_eq!(everywhere(&e), sorted(&rows));
        e.shutdown().unwrap();
    }
}

/// Two parts of four samples, two stacks and three frames each: a cap that
/// the sums pass leaves them as they are, one that the sums meet does not.
#[test]
fn a_merge_over_a_cap_is_not_planned() {
    let many = u64::MAX;
    let rows = vec![
        sample("api", 1, 1, &["read", "main"]),
        sample("api", 2, 1, &["write", "main"]),
        sample("api", 3, 1, &["read", "main"]),
        sample("api", 4, 1, &["write", "main"]),
    ];
    for (caps, merged) in [
        ((7, many, many), false),
        ((many, 3, many), false),
        ((many, many, 5), false),
        ((8, 4, 6), true),
    ] {
        PROFILE_PART_CAPS.with(|c| c.set(caps));
        let dir = tempfile::tempdir().unwrap();
        let e = open_profiles(compact_opts(dir.path()));
        for _ in 0..2 {
            ingest_profiles(&e, &rows).unwrap();
            e.flush().unwrap();
        }
        let unsettled = e.stats().windows_with_many_parts;
        assert_eq!(unsettled, usize::from(merged), "{caps:?}");
        e.run_maintenance().unwrap();
        let s = e.stats();
        assert_eq!(s.profile_parts, if merged { 1 } else { 2 }, "{caps:?}");
        assert_eq!(s.last_compaction_error, None, "{caps:?}");
        assert_eq!(
            everywhere(&e),
            sorted(&[rows.clone(), rows.clone()].concat())
        );
        e.shutdown().unwrap();
    }
}
