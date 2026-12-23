//! The same rows give the same flame graph and types from the buffer, from
//! parts, from both, after a merge and from a bucket.

mod bucket_support;
mod common;
mod profile_read_support;

use bucket_support::*;
use common::*;
use nwdb_engine::{Engine, FlameQuery, ProfileTypesQuery};
use profile_read_support::*;

fn queries() -> Vec<FlameQuery> {
    let base = cpu();
    vec![
        base.clone(),
        FlameQuery {
            from_ns: 120,
            to_ns: 310,
            ..base.clone()
        },
        FlameQuery {
            service: Some("worker".into()),
            ..base.clone()
        },
        FlameQuery {
            trace_id: Some(trace_id(1)),
            from_ns: 100,
            to_ns: 200,
            ..base.clone()
        },
        FlameQuery {
            trace_id: Some(trace_id(2)),
            span_id: Some(span_id(1)),
            ..base.clone()
        },
        FlameQuery {
            sample_type: "inuse_space".into(),
            sum: true,
            ..base
        },
    ]
}

fn type_queries() -> Vec<ProfileTypesQuery> {
    vec![
        all_types(),
        ProfileTypesQuery {
            from_ns: 120,
            to_ns: 310,
            ..all_types()
        },
        ProfileTypesQuery {
            service: Some("api".into()),
            trace_id: Some(trace_id(1)),
            ..all_types()
        },
    ]
}

/// Compares every query with the model and returns the replies.
fn check(e: &Engine, rows: &[S]) -> Vec<nwdb_engine::FlameGraph> {
    for q in type_queries() {
        assert_eq!(got_types(&types(e, &q)), model_types(rows, &q), "{q:?}");
    }
    queries()
        .iter()
        .map(|q| {
            let g = flame(e, q);
            let want = model(rows, q);
            assert!(want.rows > 0, "the query selects something: {q:?}");
            assert_eq!(got(&g), want, "{q:?}");
            if let Some(span) = q.span_id {
                let whole = FlameQuery {
                    span_id: None,
                    ..q.clone()
                };
                assert_eq!(g.trace_total, Some(model(rows, &whole).total), "{span:?}");
            }
            g
        })
        .collect()
}

#[test]
fn the_buffer_parts_both_and_a_merge_answer_alike() {
    let (first, second) = (mixed(100, 150), mixed(200, 150));
    let all = [first.clone(), second.clone()].concat();
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    put(&e, &first);
    put(&e, &second);
    let buffered = check(&e, &all);
    e.shutdown().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    put(&e, &first);
    e.flush().unwrap();
    put(&e, &second);
    assert_eq!(check(&e, &all), buffered, "a part and the buffer");
    e.flush().unwrap();
    assert_eq!(e.stats().profile_parts, 2);
    assert_eq!(check(&e, &all), buffered, "two parts");
    e.shutdown().unwrap();

    let e = open_profiles(compact_opts(dir.path()));
    compact_fully(&e);
    assert_eq!(e.stats().profile_parts, 1);
    assert_eq!(check(&e, &all), buffered, "one merged part");
    e.shutdown().unwrap();
}

#[test]
fn evicted_parts_answer_the_queries_and_the_scan() {
    let rows = mixed(100, 150);
    let b = Bucket::memory();
    let dir = tempfile::tempdir().unwrap();
    let mut o = bopts(dir.path(), &b);
    o.store.as_mut().unwrap().local_bytes = 0;
    let e = open_profiles(o);
    put(&e, &rows);
    e.flush().unwrap();
    e.run_maintenance().unwrap();
    assert!(local_part_dirs(dir.path()).is_empty());
    check(&e, &rows);
    let scanned: usize = e
        .snapshot()
        .scan_profile_samples(
            i64::MIN,
            i64::MAX,
            None,
            None,
            &["functions", "value"],
            scan_limits(1 << 20),
        )
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .sum();
    assert_eq!(scanned, rows.len());
    e.shutdown().unwrap();
}
