//! Real process death at random moments, with metric records flowing. No
//! metric part exists yet, so every acknowledged point must come back from the
//! log, once.

mod common;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use support::{present_ids, run_child};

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
        let mut count: BTreeMap<String, usize> = BTreeMap::new();
        for p in from_metric_batches(&e.snapshot().buffered_metric_batches()) {
            *count.entry(p.name).or_default() += 1;
        }
        assert!(
            count.values().all(|&n| n == 1),
            "iteration {iteration}: a point is shown twice"
        );
        for id in &metrics {
            for suffix in ["a", "b"] {
                assert!(
                    count.contains_key(&format!("m{id}{suffix}")),
                    "iteration {iteration}: acknowledged metric record {id} lost point {suffix}"
                );
            }
        }
        assert!(present_ids(&e).is_superset(&acked));
        if iteration % 2 == 0 {
            e.shutdown().unwrap();
        }
    }
    assert!(!metrics.is_empty());
}
