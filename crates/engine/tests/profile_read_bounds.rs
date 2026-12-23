//! A flame graph or list of types over its bounds is an error, never a part
//! of an answer.

mod common;
mod profile_read_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::opts;
use nwdb_engine::{Engine, ProfileError, ProfileLimits};
use profile_read_support::*;
use tempfile::TempDir;

fn part_of_100_rows() -> (Engine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let rows: Vec<S> = (1..=100)
        .map(|t| s(t, 1, vec![f(&format!("f{t}"))]))
        .collect();
    put(&e, &rows);
    e.flush().unwrap();
    (e, dir)
}

#[test]
fn a_stop_during_the_rows_ends_the_query_before_the_next_chunk() {
    let (e, _dir) = part_of_100_rows();
    for types in [false, true] {
        let scan = scan_limits(1 << 20);
        let (stop, chunks) = (scan.stop.clone(), Arc::new(AtomicUsize::new(0)));
        let seen = chunks.clone();
        let limits = ProfileLimits::new(scan, None).with_chunks(
            10,
            Arc::new(move || {
                seen.fetch_add(1, Ordering::SeqCst);
                stop.store(true, Ordering::SeqCst);
            }),
        );
        // The types read rows only of a run that is partly in the range.
        let mut q = all_types();
        q.from_ns = 1;
        let out = if types {
            e.snapshot().profile_types(&q, &limits).map(drop)
        } else {
            e.snapshot().flamegraph(&cpu(), &limits).map(drop)
        };
        assert!(matches!(out, Err(ProfileError::Stopped)), "{out:?}");
        assert_eq!(chunks.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn a_deadline_that_passes_during_the_rows_ends_the_query() {
    let (e, _dir) = part_of_100_rows();
    let chunks = Arc::new(AtomicUsize::new(0));
    let seen = chunks.clone();
    let deadline = Instant::now() + Duration::from_secs(2);
    let limits = ProfileLimits::new(scan_limits(1 << 20), Some(deadline)).with_chunks(
        10,
        Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        }),
    );
    let out = e.snapshot().flamegraph(&cpu(), &limits);
    assert!(matches!(out, Err(ProfileError::Deadline)), "{out:?}");
    assert_eq!(chunks.load(Ordering::SeqCst), 1);
}

#[test]
fn state_over_the_limit_is_an_error_from_parts_and_from_the_buffer() {
    let (e, _dir) = part_of_100_rows();
    let over = |bytes| {
        let limits = ProfileLimits::new(scan_limits(bytes), None);
        e.snapshot().flamegraph(&cpu(), &limits)
    };
    // The sums fit, the tree does not.
    for bytes in [100, 10_000] {
        let out = over(bytes);
        assert!(
            matches!(out, Err(ProfileError::StateLimit { limit }) if limit == bytes),
            "{out:?}"
        );
    }
    assert_eq!(over(1 << 20).unwrap().total, 100);
    let out = e
        .snapshot()
        .profile_types(&all_types(), &ProfileLimits::new(scan_limits(10), None));
    assert!(
        matches!(out, Err(ProfileError::StateLimit { .. })),
        "{out:?}"
    );
    put(&e, &[s(200, 1, vec![f("buffered")])]);
    let q = nwdb_engine::FlameQuery {
        from_ns: 150,
        ..cpu()
    };
    let out = e
        .snapshot()
        .flamegraph(&q, &ProfileLimits::new(scan_limits(100), None));
    assert!(
        matches!(out, Err(ProfileError::StateLimit { .. })),
        "{out:?}"
    );
}
