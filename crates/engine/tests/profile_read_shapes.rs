//! Many stacks, random trees under every node limit, snapshots held across a
//! flush and a merge, and rows of unusual shape.

mod common;
mod profile_read_support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use common::{compact_fully, compact_opts, opts};
use nwdb_core::PROFILE_WINDOW_NS;
use nwdb_engine::{
    Engine, FlameGraph, FlameQuery, ProfileLimits, ProfileTypesQuery, Snapshot, Stage,
};
use profile_read_support::*;

#[test]
fn more_stacks_than_one_read_resolves_give_the_whole_graph() {
    // 10,000 distinct stacks over shared and own frames.
    let rows: Vec<S> = (0..10_000)
        .map(|k| {
            let stack = vec![
                f(&format!("leaf{k}")),
                f(&format!("mid{}", k % 100)),
                f("main"),
            ];
            s(k + 1, k % 5 + 1, stack)
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    put(&e, &rows);
    e.flush().unwrap();
    let limits =
        ProfileLimits::new(scan_limits(256 << 20), None).with_chunks(1_000, Arc::new(|| {}));
    let q = FlameQuery {
        max_nodes: Some(20_000),
        ..cpu()
    };
    let g = e.snapshot().flamegraph(&q, &limits).unwrap();
    assert_eq!(got(&g), model(&rows, &q));
}

/// `total` is `self` and the children at every node.
fn adds_up(g: &FlameGraph) {
    let mut under = vec![0i64; g.nodes.len()];
    for n in g.nodes.iter().skip(1) {
        under[n.parent as usize] += n.total;
    }
    for (n, under) in g.nodes.iter().zip(under) {
        assert_eq!(n.total, n.self_value + under, "{n:?}");
    }
}

/// The invariants of the fold, not a model of which nodes stay: every node
/// adds up, the root is that of the whole graph, the nodes kept are as many
/// as asked, and the reply does not depend on where the rows are.
#[test]
fn random_trees_fold_to_the_same_reply_wherever_the_rows_are() {
    for seed in 1..=3u64 {
        let mut state = seed;
        let mut next = |n: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) % n
        };
        let rows: Vec<S> = (0..60)
            .map(|k| {
                let depth = next(5);
                let stack = (0..depth).map(|_| f(&format!("f{}", next(4)))).collect();
                s(k + 1, next(9) as i64, stack)
            })
            .collect();
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let buffer = open_profiles(opts(dirs[0].path()));
        put(&buffer, &rows);
        let two = open_profiles(opts(dirs[1].path()));
        for half in rows.chunks(30) {
            put(&two, half);
            two.flush().unwrap();
        }
        let merged = open_profiles(compact_opts(dirs[2].path()));
        for half in rows.chunks(30) {
            put(&merged, half);
            merged.flush().unwrap();
        }
        compact_fully(&merged);
        assert_eq!(merged.stats().profile_parts, 1);
        let whole = flame(&buffer, &cpu());
        let all = whole.nodes.len();
        for max in 1..=all {
            let q = FlameQuery {
                max_nodes: Some(max),
                ..cpu()
            };
            let g = flame(&buffer, &q);
            adds_up(&g);
            assert_eq!(g.total, whole.total);
            let other = g.names.iter().position(|n| n == "other");
            let kept = g
                .nodes
                .iter()
                .filter(|n| Some(n.name as usize) != other)
                .count();
            assert_eq!(kept, max, "seed {seed}");
            assert_eq!(flame(&two, &q), g, "two parts, seed {seed}, max {max}");
            assert_eq!(flame(&merged, &q), g, "merged, seed {seed}, max {max}");
        }
    }
}

/// The types, the flame graph with and without a filter, and the scan of one
/// snapshot against the model.
fn agrees(s: &Snapshot, rows: &[S], queries: &[FlameQuery]) {
    for q in queries {
        let g = s.flamegraph(q, &limits()).unwrap();
        let want = model(rows, q);
        assert!(want.rows > 0, "the query selects something: {q:?}");
        assert_eq!(got(&g), want, "{q:?}");
        let t = ProfileTypesQuery {
            from_ns: q.from_ns,
            to_ns: q.to_ns,
            service: q.service.clone(),
            trace_id: q.trace_id,
            span_id: q.span_id,
        };
        let got = s.profile_types(&t, &limits()).unwrap();
        assert_eq!(got_types(&got), model_types(rows, &t), "{t:?}");
    }
    let mut got = Vec::new();
    let columns = ["time_ns", "value", "function"];
    let scan = s
        .clone()
        .scan_profile_samples(
            i64::MIN,
            i64::MAX,
            None,
            None,
            &columns,
            scan_limits(1 << 20),
        )
        .unwrap();
    for b in scan {
        let b = b.unwrap();
        for row in 0..b.num_rows() {
            use arrow_array::Array;
            use arrow_array::cast::AsArray;
            use arrow_array::types::Int64Type;
            let int = |i: usize| b.column(i).as_primitive::<Int64Type>().value(row);
            let function = b.column(2).as_string::<i32>();
            let function = function
                .is_valid(row)
                .then(|| function.value(row).to_string());
            got.push((int(0), int(1), function));
        }
    }
    let mut want: Vec<_> = rows
        .iter()
        .map(|r| (r.time, r.value, r.stack.first().map(F::label)))
        .collect();
    got.sort();
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn a_snapshot_held_across_a_flush_or_a_merge_answers_as_before() {
    let (first, second) = (mixed(100, 60), mixed(200, 60));
    let all = [first.clone(), second.clone()].concat();
    let queries = [cpu()];

    // A flush stopped between freeze and publish.
    let dir = tempfile::tempdir().unwrap();
    let (frozen, at_freeze) = mpsc::channel();
    let (go, release) = mpsc::channel::<()>();
    let release = Mutex::new(release);
    let armed = Arc::new(AtomicBool::new(false));
    let mut o = opts(dir.path());
    let hook_armed = armed.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::FlushFrozen && hook_armed.swap(false, Ordering::SeqCst) {
            frozen.send(()).unwrap();
            release.lock().unwrap().recv().unwrap();
        }
        Ok(())
    }));
    let e: Engine = open_profiles(o);
    put(&e, &first);
    armed.store(true, Ordering::SeqCst);
    std::thread::scope(|scope| {
        scope.spawn(|| e.flush().unwrap());
        at_freeze.recv().unwrap();
        put(&e, &second);
        let held = e.snapshot();
        agrees(&held, &all, &queries);
        go.send(()).unwrap();
    });
    agrees(&e.snapshot(), &all, &queries);
    e.shutdown().unwrap();

    // A snapshot of two parts, read after they were merged away.
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(compact_opts(dir.path()));
    for rows in [&first, &second] {
        put(&e, rows);
        e.flush().unwrap();
    }
    let held = e.snapshot();
    compact_fully(&e);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().profile_parts, 1);
    agrees(&held, &all, &queries);
}

#[test]
fn rows_without_a_service_and_a_profile_of_three_weeks_over_two_windows() {
    let base = 1_000 * PROFILE_WINDOW_NS;
    let weeks = 21 * 24 * 3_600 * 1_000_000_000;
    let heap = |time, value| S {
        service: String::new(),
        ty: "inuse_space".into(),
        unit: "bytes".into(),
        start: time - weeks,
        trace: 1,
        span: 1,
        ..s(time, value, vec![f("alloc"), f("main")])
    };
    let unnamed = S {
        service: String::new(),
        ..s(base + 3, 4, vec![f("main")])
    };
    let rows = vec![
        heap(base + 5, 100),
        heap(base + PROFILE_WINDOW_NS + 5, 200),
        unnamed,
        s(base + PROFILE_WINDOW_NS + 3, 8, vec![f("main")]),
    ];
    let range = FlameQuery {
        from_ns: base,
        to_ns: base + 2 * PROFILE_WINDOW_NS,
        ..cpu()
    };
    let snapshot_type = FlameQuery {
        sample_type: "inuse_space".into(),
        sum: true,
        ..range.clone()
    };
    let queries = [
        range.clone(),
        snapshot_type.clone(),
        FlameQuery {
            trace_id: Some(trace_id(1)),
            ..snapshot_type.clone()
        },
        // Before either profile ends, but after it started.
        FlameQuery {
            from_ns: base - weeks / 2,
            to_ns: base - weeks / 3,
            trace_id: Some(trace_id(1)),
            ..snapshot_type.clone()
        },
        FlameQuery {
            unit: Some("nanoseconds".into()),
            period_type: Some("cpu".into()),
            period_unit: Some("nanoseconds".into()),
            ..range
        },
    ];
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    put(&e, &rows);
    agrees(&e.snapshot(), &rows, &queries);
    e.flush().unwrap();
    assert_eq!(e.stats().profile_parts, 2);
    agrees(&e.snapshot(), &rows, &queries);
}
