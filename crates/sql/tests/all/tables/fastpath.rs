//! `spans.trace_id = '<hex>'` is answered through the trace index, and gives what the scan gives.

use super::data::{self, TRACES};
use super::world::*;
use super::{query, scalar};

fn world() -> World {
    let mut w = World::open();
    data::rich(&mut w);
    w
}

/// Rows read, scans started and trace lookups made while `f` ran.
fn work(w: &World, f: impl FnOnce()) -> (u64, u64, u64) {
    let before = w.stats.counts();
    f();
    let after = w.stats.counts();
    (
        after.rows - before.rows,
        after.scans - before.scans,
        after.trace_lookups - before.trace_lookups,
    )
}

#[test]
fn a_lookup_by_trace_id_returns_the_rows_of_the_scan_and_reads_only_that_trace() {
    let w = world();
    let total: usize = query(&w, "SELECT count(*) FROM spans")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    for t in TRACES {
        let id = data::hex(data::id(t));
        let mut fast = Vec::new();
        let (rows, scans, lookups) = work(&w, || {
            fast = query(&w, &format!("SELECT * FROM spans WHERE trace_id = '{id}'"));
        });
        // The same condition written so that it is no hint: a scan of everything.
        let mut slow = Vec::new();
        let (slow_rows, slow_scans, slow_lookups) = work(&w, || {
            slow = query(
                &w,
                &format!("SELECT * FROM spans WHERE trace_id || '' = '{id}'"),
            );
        });
        assert!(!fast.is_empty());
        let mut fast_sorted = fast.clone();
        fast_sorted.sort();
        slow.sort();
        assert_eq!(fast_sorted, slow, "trace {id}");
        assert_eq!((scans, lookups), (0, 1), "{id}");
        assert_eq!((slow_scans, slow_lookups), (1, 0), "{id}");
        // The lookup read the rows of the trace, the scan all of them.
        assert_eq!(rows as usize, fast.len(), "{id}");
        assert_eq!(slow_rows as usize, total, "{id}");
        assert!(rows < slow_rows);
    }
}

#[test]
fn a_lookup_combines_with_other_filters_and_columns() {
    let w = world();
    let id = data::hex(data::id(data::T1));
    let got = query(
        &w,
        &format!(
            "SELECT span_id, name FROM spans WHERE trace_id = '{id}' AND start_ns >= 10200 ORDER BY span_id"
        ),
    );
    let s = |a: &str, b: &str| vec![Some(a.to_string()), Some(b.to_string())];
    assert_eq!(
        got,
        vec![
            s("0000000000000003", "op-3"),
            s("0000000000000004", "op-4"),
            s("0000000000000005", "op-5"),
        ]
    );
    let id2 = data::hex(data::id(data::T2));
    assert_eq!(
        scalar(
            &w,
            &format!("SELECT count(*) FROM spans WHERE trace_id = '{id}' OR trace_id = '{id2}'")
        )
        .as_deref(),
        Some("7")
    );
}

#[test]
fn text_that_is_not_a_canonical_id_matches_nothing_without_reading() {
    let w = world();
    let id = data::hex(data::id(data::T1));
    let unknown = "0".repeat(32);
    for text in [
        id.to_uppercase(),
        id[..31].to_string(),
        format!("{id}0"),
        format!("{}g", &id[..31]),
        String::new(),
        format!(" {}", &id[..31]),
    ] {
        let mut rows = Vec::new();
        let (read, scans, lookups) = work(&w, || {
            rows = query(
                &w,
                &format!("SELECT * FROM spans WHERE trace_id = '{text}'"),
            );
        });
        assert!(rows.is_empty(), "{text:?}");
        assert_eq!((read, scans, lookups), (0, 0, 0), "{text:?}");
        // The same through a scan.
        assert_eq!(
            scalar(
                &w,
                &format!("SELECT count(*) FROM spans WHERE trace_id || '' = '{text}'")
            )
            .as_deref(),
            Some("0")
        );
    }
    // A canonical id that no trace has is a lookup that finds nothing.
    let (read, scans, lookups) = work(&w, || {
        assert!(
            query(
                &w,
                &format!("SELECT * FROM spans WHERE trace_id = '{unknown}'")
            )
            .is_empty()
        );
    });
    assert_eq!((read, scans, lookups), (0, 0, 1));
}

#[test]
fn only_spans_trace_id_is_a_key() {
    let w = world();
    let id = data::hex(data::id(data::T1));
    for text in [
        format!("SELECT * FROM traces WHERE trace_id = '{id}'"),
        format!("SELECT * FROM logs WHERE trace_id = '{id}'"),
        format!("SELECT * FROM annotations WHERE trace_id = '{id}'"),
        "SELECT * FROM metric_series WHERE name = 'm.cpu'".to_string(),
        "SELECT * FROM spans WHERE service_name = 'svc'".to_string(),
    ] {
        let (_, scans, lookups) = work(&w, || {
            query(&w, &text);
        });
        assert_eq!((scans, lookups), (1, 0), "{text}");
    }
}
