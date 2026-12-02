//! A rough timing of `list_logs` over many large log parts: about 40 parts of
//! about 50,000 rows each, one per window. Run it by hand, in release:
//! `cargo test --release -p nwdb-engine --test log_list_timing -- --ignored --nocapture`.

mod common;
mod search_model;

use std::sync::Arc;
use std::time::Instant;

use common::*;
use nwdb_engine::LogQuery;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use search_model::Lines;

const PARTS: i64 = 40;
const ROWS: i64 = 50_000;
const WINDOW: i64 = 1_000_000;
const TEMPLATES: usize = 300;

fn body(rng: &mut StdRng, templates: &[String]) -> Vec<u8> {
    let t = &templates[rng.random_range(0..TEMPLATES)];
    let mut s = t.replace("{n}", &rng.random_range(0..1_000_000u32).to_string());
    match rng.random_range(0..3) {
        0 => s.push_str(" gateway"),
        1 => s.push_str(" connection reset"),
        _ => {}
    }
    s.into_bytes()
}

fn p50(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

#[test]
#[ignore = "a timing, not a check; run by hand"]
fn newest_hundred_over_many_log_parts() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.window_ns = WINDOW;
    o.splitter = Some(Arc::new(Lines));
    let e = open(o);
    let mut rng = StdRng::seed_from_u64(11);
    let words = [
        "alpha", "bravo", "delta", "echo", "foxtrot", "golf", "hotel", "india",
    ];
    let templates: Vec<String> = (0..TEMPLATES)
        .map(|i| {
            let mut s = format!(
                "{} {} handled request {{n}} for tenant {} on shard {} ",
                words[i % 8],
                words[(i / 8) % 8],
                i,
                i % 17
            );
            while s.len() < 80 {
                s.push_str(words[(i + s.len()) % 8]);
                s.push(' ');
            }
            s
        })
        .collect();
    let t0 = Instant::now();
    for w in 0..PARTS {
        let mut rows: Vec<TLog> = (0..ROWS)
            .map(|i| {
                let mut r = TLog::new(w * WINDOW + i * 19);
                r.service = Some(format!("svc{}", rng.random_range(0..5)));
                r.severity = if rng.random_bool(0.015) { 17 } else { 9 };
                r.body = body(&mut rng, &templates);
                r
            })
            .collect();
        // 12 traces a window, 40 rows each, close together.
        for t in 0..12 {
            let at = rng.random_range(0..ROWS as usize - 3_000);
            for _ in 0..40 {
                rows[at + rng.random_range(0..2_000)].trace = Some((w * 12 + t + 1) as u128);
            }
        }
        ingest_logs(&e, &rows, 0).unwrap();
        e.flush().unwrap();
    }
    eprintln!(
        "built {} log parts in {:?}",
        e.stats().log_parts,
        t0.elapsed()
    );
    let snap = e.snapshot();
    let base = LogQuery {
        limit: 100,
        ..all_logs()
    };
    let tenth = {
        let mut before = None;
        for _ in 0..9 {
            before = snap
                .list_logs(&LogQuery {
                    before,
                    ..base.clone()
                })
                .unwrap()
                .next;
        }
        before
    };
    let queries = [
        ("newest 100", base.clone()),
        (
            "one service",
            LogQuery {
                service: Some("svc2".into()),
                ..base.clone()
            },
        ),
        (
            "severity ERROR",
            LogQuery {
                severity_min: Some(17),
                ..base.clone()
            },
        ),
        (
            "one trace",
            LogQuery {
                trace_id: Some(tid(20 * 12 + 5)),
                ..base.clone()
            },
        ),
        (
            "word",
            LogQuery {
                text: Some(nwdb_textindex::parse("gateway").unwrap()),
                ..base.clone()
            },
        ),
        (
            "phrase",
            LogQuery {
                text: Some(nwdb_textindex::parse("\"connection reset\"").unwrap()),
                ..base.clone()
            },
        ),
        (
            "tenth page",
            LogQuery {
                before: tenth,
                ..base.clone()
            },
        ),
    ];
    for (name, q) in queries {
        let mut ms = Vec::new();
        let mut stats = Default::default();
        let mut records = 0;
        for _ in 0..200 {
            let t = Instant::now();
            let (page, st) = snap.list_logs_with_stats(&q).unwrap();
            ms.push(t.elapsed().as_secs_f64() * 1000.0);
            stats = st;
            records = page.batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        eprintln!(
            "{name:16} p50 {:8.3} ms  records {records}  {stats:?}",
            p50(ms)
        );
    }
}

/// One part of 400,000 rows of one trace, all of the word `needle`, and
/// filters that reject every row (or all but the oldest): the time the walk
/// takes for each row it passes.
#[test]
#[ignore = "a timing, not a check; run by hand"]
fn a_trace_and_a_search_that_match_every_row_of_a_part() {
    const N: usize = 400_000;
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.window_ns = 1 << 50;
    o.splitter = Some(Arc::new(Lines));
    let e = open(o);
    for chunk in (0..N).collect::<Vec<_>>().chunks(20_000) {
        let rows: Vec<TLog> = chunk
            .iter()
            .map(|&i| TLog {
                trace: Some(7),
                severity: if i == 0 { 24 } else { 9 },
                body: format!("needle {i}").into_bytes(),
                ..TLog::new(i as i64)
            })
            .collect();
        ingest_logs(&e, &rows, 0).unwrap();
    }
    e.flush().unwrap();
    let snap = e.snapshot();
    let base = LogQuery {
        limit: 100,
        severity_min: Some(24),
        ..all_logs()
    };
    let queries = [
        (
            "trace, all rejected",
            LogQuery {
                trace_id: Some(tid(7)),
                severity_min: Some(25),
                ..base.clone()
            },
        ),
        (
            "trace, oldest passes",
            LogQuery {
                trace_id: Some(tid(7)),
                ..base.clone()
            },
        ),
        (
            "word, all rejected",
            LogQuery {
                text: Some(nwdb_textindex::parse("needle").unwrap()),
                severity_min: Some(25),
                ..base.clone()
            },
        ),
    ];
    for (name, q) in queries {
        let mut ms = Vec::new();
        let mut stats = Default::default();
        for _ in 0..7 {
            let t = Instant::now();
            let (_, st) = snap.list_logs_with_stats(&q).unwrap();
            ms.push(t.elapsed().as_secs_f64() * 1000.0);
            stats = st;
        }
        let ms = p50(ms);
        eprintln!(
            "{name:22} p50 {ms:9.3} ms, {:.0} ns a row  {stats:?}",
            ms * 1e6 / N as f64
        );
    }
}
