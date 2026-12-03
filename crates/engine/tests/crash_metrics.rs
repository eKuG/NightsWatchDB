//! Real process death at random moments, with metric records flowing and
//! flushes writing metric parts: every acknowledged point must be read once
//! after the restart, from a part or from the log.

mod common;
mod support;

use std::collections::BTreeSet;
use std::time::Duration;

use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{check_metrics, present_ids, run_child};

#[test]
fn acknowledged_metric_points_survive_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(0x3e7c);
    let mut acked = BTreeSet::new();
    let mut metrics: BTreeSet<u64> = BTreeSet::new();
    for iteration in 0..8u64 {
        let kill_after = Duration::from_millis(rng.random_range(5..400));
        let pause_us = if rng.random_bool(0.5) {
            0
        } else {
            rng.random_range(1_000..8_000)
        };
        let run = run_child(
            dir.path(),
            iteration * 1_000_000,
            pause_us,
            &[("NWDB_METRICS", "with".to_string())],
            Some(kill_after),
        );
        acked.extend(&run.acked);
        metrics.extend(&run.metrics);
        let mut o = opts(dir.path());
        o.wal.sync = nwdb_wal::SyncMode::Data;
        if iteration % 4 >= 2 {
            o.buffer_bytes = 2048;
        }
        let e = open(o);
        check_metrics(&e, &metrics, &format!("iteration {iteration}"));
        assert!(present_ids(&e).is_superset(&acked));
        if iteration % 2 == 0 {
            e.shutdown().unwrap();
        }
    }
    assert!(!metrics.is_empty());
}
