//! The rules of the flame graph and the list of types: the shape of the tree,
//! what is refused, the filters, the ends of the range and the node limit.

mod common;
mod profile_read_support;

use common::opts;
use nwdb_engine::{Engine, FlameQuery, ProfileChoice, ProfileError, ProfileTypesQuery};
use profile_read_support::*;
use tempfile::TempDir;

/// An engine holding each slice as a part, and the last in the buffer.
fn engine(inputs: &[Vec<S>]) -> (Engine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    for (i, rows) in inputs.iter().enumerate() {
        if !rows.is_empty() {
            put(&e, rows);
        }
        if i + 1 < inputs.len() {
            e.flush().unwrap();
        }
    }
    (e, dir)
}

fn refused(e: &Engine, q: &FlameQuery) -> ProfileError {
    e.snapshot().flamegraph(q, &limits()).expect_err("refused")
}

fn path(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn recursion_inline_chains_places_and_names_make_the_documented_nodes() {
    let other_file = F {
        file: "other.rs".into(),
        ..f("read")
    };
    let inlined = F {
        inlined: true,
        ..f("hash")
    };
    let rows = vec![
        s(1, 1, vec![f("walk"), f("walk"), f("main")]),
        s(2, 2, vec![inlined, f("insert"), f("main")]),
        // One place, loaded at two addresses.
        s(3, 4, vec![place("/lib/libc.so", 0x20, 0x1000), f("main")]),
        s(4, 8, vec![place("/lib/libc.so", 0x20, 0x7000), f("main")]),
        // The same label from another file of the same base name.
        s(5, 16, vec![place("/opt/libc.so", 0x20, 0x1000), f("main")]),
        // One function name in two files is one node.
        s(6, 32, vec![f("read"), f("main")]),
        s(7, 64, vec![other_file, f("main")]),
        s(8, 128, Vec::new()),
    ];
    for flushed in [false, true] {
        let (e, _dir) = engine(std::slice::from_ref(&rows));
        if flushed {
            e.flush().unwrap();
        }
        let g = flame(&e, &cpu());
        assert_eq!(got(&g), model(&rows, &cpu()));
        let nodes = nodes(&g);
        assert_eq!(nodes[0], (path(&[]), 255, 128), "the empty stack");
        let at = |p: &[&str]| {
            let p = path(p);
            nodes
                .iter()
                .filter(|n| n.0 == p)
                .map(|n| (n.1, n.2))
                .collect::<Vec<_>>()
        };
        assert_eq!(at(&["main", "walk", "walk"]), [(1, 1)]);
        assert_eq!(at(&["main", "insert", "hash"]), [(2, 2)]);
        assert_eq!(at(&["main", "libc.so+0x20"]), [(12, 12), (16, 16)]);
        assert_eq!(at(&["main", "read"]), [(96, 96)]);
    }
}

#[test]
fn values_of_two_units_or_two_periods_of_a_count_are_refused_with_the_choices() {
    let count = |time, period| S {
        ty: "samples".into(),
        unit: "count".into(),
        period,
        ..s(time, 1, vec![f("main")])
    };
    let micro = S {
        unit: "microseconds".into(),
        ..s(2, 1, vec![f("main")])
    };
    let (e, _dir) = engine(&[
        vec![s(1, 1, vec![f("main")]), count(3, 10)],
        vec![micro, count(4, 20)],
    ]);
    let choice = |unit: &str, period| ProfileChoice {
        unit: unit.into(),
        period_type: "cpu".into(),
        period_unit: "nanoseconds".into(),
        period,
    };
    match refused(&e, &cpu()) {
        ProfileError::Choices { choices: c, .. } => assert_eq!(
            c,
            [
                choice("microseconds", Some(10)),
                choice("nanoseconds", Some(10))
            ]
        ),
        other => panic!("{other:?}"),
    }
    let samples = FlameQuery {
        sample_type: "samples".into(),
        ..cpu()
    };
    match refused(&e, &samples) {
        ProfileError::Choices { choices: c, .. } => {
            assert_eq!(c, [choice("count", Some(10)), choice("count", Some(20))])
        }
        other => panic!("{other:?}"),
    }
    // Naming one choice answers.
    let q = FlameQuery {
        period: Some(20),
        ..samples
    };
    assert_eq!(flame(&e, &q).total, 1);
    let q = FlameQuery {
        unit: Some("microseconds".into()),
        ..cpu()
    };
    assert_eq!(flame(&e, &q).total, 1);
    // Two periods of a time are one sum, with no period to report.
    let other = S {
        period: 99,
        ..s(5, 1, vec![f("main")])
    };
    put(&e, &[other]);
    let q = FlameQuery {
        unit: Some("nanoseconds".into()),
        ..cpu()
    };
    let g = flame(&e, &q);
    assert_eq!((g.total, g.period), (2, None));
}

#[test]
fn a_snapshot_is_added_only_within_one_time_or_on_request() {
    let held = |time, value| S {
        ty: "inuse_space".into(),
        unit: "bytes".into(),
        ..s(time, value, vec![f("main")])
    };
    let q = FlameQuery {
        sample_type: "inuse_space".into(),
        ..cpu()
    };
    // One time, in two parts and the buffer: the times must not be added up.
    let (e, _dir) = engine(&[vec![held(5, 1)], vec![held(5, 2)], vec![held(5, 4)]]);
    let g = flame(&e, &q);
    assert_eq!(
        (g.total, g.profile_times, g.aggregation),
        (7, 1, "snapshot")
    );
    // A second time, in a part of its own.
    let (e, _dir) = engine(&[vec![held(5, 1)], vec![held(6, 2)]]);
    assert!(matches!(refused(&e, &q), ProfileError::NotAdditive { .. }));
    let g = flame(
        &e,
        &FlameQuery {
            sum: true,
            ..q.clone()
        },
    );
    assert_eq!((g.total, g.profile_times, g.aggregation), (3, 2, "sum"));
    let list = types(&e, &all_types());
    assert_eq!((list[0].additive, list[0].sum), (false, None));
}

#[test]
fn a_span_needs_its_trace_and_a_total_must_fit_64_bits() {
    let (e, _dir) = engine(&[
        vec![s(1, i64::MAX, vec![f("a")])],
        vec![s(2, i64::MAX, vec![f("b")])],
    ]);
    assert!(matches!(refused(&e, &cpu()), ProfileError::TotalTooLarge));
    // In the list only that entry has no sum; the others are answered.
    let ordinary = S {
        service: "web".into(),
        ..s(3, 7, vec![f("c")])
    };
    put(&e, &[ordinary]);
    let sums: Vec<_> = types(&e, &all_types())
        .iter()
        .map(|t| (t.service.as_deref().map(String::from), t.additive, t.sum))
        .collect();
    let want = [("api", None), ("web", Some(7))];
    assert_eq!(
        sums,
        want.map(|(name, sum)| (Some(name.to_string()), true, sum))
    );
    let q = FlameQuery {
        span_id: Some(span_id(1)),
        ..cpu()
    };
    assert!(matches!(refused(&e, &q), ProfileError::SpanWithoutTrace));
    let q = ProfileTypesQuery {
        span_id: Some(span_id(1)),
        ..all_types()
    };
    assert!(matches!(
        e.snapshot().profile_types(&q, &limits()),
        Err(ProfileError::SpanWithoutTrace)
    ));
}

#[test]
fn a_row_at_from_is_out_and_a_row_at_to_is_in() {
    let rows = vec![
        s(10, 1, vec![f("a")]),
        s(11, 2, vec![f("a")]),
        s(20, 4, vec![f("a")]),
        s(21, 8, vec![f("a")]),
    ];
    let q = FlameQuery {
        from_ns: 10,
        to_ns: 20,
        ..cpu()
    };
    let types_q = ProfileTypesQuery {
        from_ns: 10,
        to_ns: 20,
        ..all_types()
    };
    for inputs in [vec![rows.clone()], vec![rows.clone(), Vec::new()]] {
        let (e, _dir) = engine(&inputs);
        assert_eq!(flame(&e, &q).total, 6);
        assert_eq!(
            got_types(&types(&e, &types_q)),
            model_types(&rows, &types_q)
        );
        // An entry that ends at `from` has nothing in the range.
        let q = FlameQuery {
            from_ns: 21,
            to_ns: 30,
            ..cpu()
        };
        assert_eq!(flame(&e, &q).rows, 0);
    }
}

#[test]
fn a_trace_filter_takes_profiles_that_overlap_the_range() {
    let linked = |start, time, value, span| S {
        start,
        trace: 1,
        span,
        ..s(time, value, vec![f("main")])
    };
    let rows = vec![
        // Starts before the range, ends inside.
        linked(5, 15, 1, 1),
        // Starts inside, ends after it.
        linked(18, 40, 2, 2),
        // Ends where the range starts, and starts after it ends.
        linked(1, 10, 4, 1),
        linked(21, 30, 8, 1),
        s(12, 16, vec![f("main")]),
    ];
    let q = FlameQuery {
        from_ns: 10,
        to_ns: 20,
        trace_id: Some(trace_id(1)),
        ..cpu()
    };
    for inputs in [vec![rows.clone()], vec![rows.clone(), Vec::new()]] {
        let (e, _dir) = engine(&inputs);
        let g = flame(&e, &q);
        assert_eq!((g.total, g.rows, g.trace_total), (3, 2, None));
        let span = FlameQuery {
            span_id: Some(span_id(2)),
            ..q.clone()
        };
        let g = flame(&e, &span);
        assert_eq!((g.total, g.trace_total), (2, Some(3)));
        let none = FlameQuery {
            span_id: Some(span_id(9)),
            ..q.clone()
        };
        let g = flame(&e, &none);
        assert_eq!((g.total, g.rows, g.trace_total), (0, 0, Some(3)));
        let t = ProfileTypesQuery {
            from_ns: 10,
            to_ns: 20,
            trace_id: Some(trace_id(1)),
            ..all_types()
        };
        assert_eq!(got_types(&types(&e, &t)), model_types(&rows, &t));
    }
}

#[test]
fn negative_values_are_left_out_and_counted() {
    let rows = vec![
        s(1, 5, vec![f("a")]),
        s(2, -3, vec![f("a")]),
        s(3, -4, vec![f("only_negative")]),
    ];
    let (e, _dir) = engine(std::slice::from_ref(&rows));
    let g = flame(&e, &cpu());
    assert_eq!(got(&g), model(&rows, &cpu()));
    assert_eq!((g.total, g.negative_rows, g.negative_total), (5, 2, -7));
    assert_eq!(g.nodes.len(), 2);
    assert_eq!(types(&e, &all_types())[0].sum, Some(-2));
}

#[test]
fn the_node_limit_folds_the_smallest_after_the_whole_merge() {
    // `b` is the smaller in each input and the largest in all.
    let (e, _dir) = engine(&[
        vec![s(1, 10, vec![f("a")]), s(1, 6, vec![f("b")])],
        vec![s(2, 10, vec![f("c")]), s(2, 6, vec![f("b")])],
    ]);
    let q = |max| FlameQuery {
        max_nodes: Some(max),
        ..cpu()
    };
    assert_eq!(
        nodes(&flame(&e, &q(2))),
        [
            (path(&[]), 32, 0),
            (path(&["b"]), 12, 12),
            (path(&["other"]), 20, 20),
        ]
    );
    // Equal totals: the lower depth first, then the path.
    let (e, _dir) = engine(&[vec![
        s(1, 4, vec![f("y"), f("x")]),
        s(1, 4, vec![f("z")]),
        s(1, 1, vec![f("other"), f("x")]),
    ]]);
    assert_eq!(
        nodes(&flame(&e, &q(3))),
        [
            (path(&[]), 9, 0),
            (path(&["x"]), 5, 0),
            (path(&["x", "other"]), 5, 5),
            (path(&["z"]), 4, 4),
        ]
    );
    let all = flame(&e, &q(5));
    assert_eq!(all.nodes.len(), 5);
    assert_eq!(flame(&e, &q(0)).nodes.len(), 2, "the root is always kept");
}

#[test]
fn the_total_of_a_trace_obeys_the_rule_of_its_own_query() {
    let held = |time, value, span| S {
        ty: "delay".into(),
        trace: 1,
        span,
        ..s(time, value, vec![f("main")])
    };
    // Span 1 at time 100, span 2 at times 100 and 200.
    let (e, _dir) = engine(&[
        vec![held(100, 5, 1), held(100, 7, 2)],
        vec![held(200, 9, 2)],
    ]);
    let q = |span, sum| FlameQuery {
        sample_type: "delay".into(),
        trace_id: Some(trace_id(1)),
        span_id: Some(span_id(span)),
        sum,
        ..cpu()
    };
    let g = flame(&e, &q(1, false));
    assert_eq!((g.total, g.trace_total), (5, None));
    assert_eq!(flame(&e, &q(1, true)).trace_total, Some(21));
    // A span without samples takes the trace's one kind, and is not refused.
    for (sum, total) in [(false, None), (true, Some(21))] {
        let g = flame(&e, &q(9, sum));
        assert_eq!((g.total, g.rows, g.trace_total), (0, 0, total));
        assert_eq!(g.unit.as_deref(), Some("nanoseconds"));
        assert_eq!(
            (g.period_type.as_deref(), g.period),
            (Some("cpu"), Some(10))
        );
    }
    // With two kinds in the trace there is nothing to take, and no refusal.
    put(
        &e,
        &[S {
            unit: "microseconds".into(),
            ..held(100, 1, 2)
        }],
    );
    let g = flame(&e, &q(9, true));
    assert_eq!((g.total, g.unit, g.trace_total), (0, None, None));
    // The span's kind picks the rows of the trace.
    assert_eq!(flame(&e, &q(1, true)).trace_total, Some(21));
}

#[test]
fn a_mixed_selection_lists_its_first_100_choices() {
    let rows: Vec<S> = (1..=130)
        .map(|p| S {
            ty: "samples".into(),
            unit: "count".into(),
            period: p,
            ..s(1, 1, vec![f("main")])
        })
        .collect();
    let (e, _dir) = engine(&[rows]);
    let q = FlameQuery {
        sample_type: "samples".into(),
        ..cpu()
    };
    match refused(&e, &q) {
        ProfileError::Choices { choices, more } => assert_eq!((choices.len(), more), (100, 30)),
        other => panic!("{other:?}"),
    }
}
