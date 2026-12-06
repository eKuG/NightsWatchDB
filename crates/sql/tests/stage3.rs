//! Stage 3: scan arguments, memory cap, deadline, producer stop, session cost.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::StreamExt;
use nwdb_sql::engine::{self, new_session};
use nwdb_sql::scan::GenTable;

fn ctx_with(
    rows: usize,
    batch: usize,
    delay_ms: u64,
    mem: Option<usize>,
) -> (datafusion::prelude::SessionContext, Arc<GenTable>) {
    let ctx = new_session(mem);
    let t = Arc::new(GenTable::new(rows, batch, Duration::from_millis(delay_ms)));
    ctx.register_table("t", t.clone()).unwrap();
    (ctx, t)
}

#[tokio::test(flavor = "multi_thread")]
async fn scan_arguments() {
    for sql in [
        "SELECT a FROM t WHERE ts >= 1 AND ts < 9 AND b = 'x' LIMIT 3",
        "SELECT a FROM t LIMIT 3",
        "SELECT a FROM t WHERE ts >= 1 LIMIT 3",
        "SELECT a, count(*) FROM t WHERE b = 'x' GROUP BY a ORDER BY 2 DESC LIMIT 2",
    ] {
        let (ctx, t) = ctx_with(100, 10, 0, None);
        let rows: usize = engine::run(&ctx, sql)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        let calls = t.calls.lock().unwrap().clone();
        eprintln!("SQL: {sql}\n  rows={rows}\n  scan calls={calls:#?}");
        assert_eq!(calls.len(), 1);
    }
    // Plan text for the first statement.
    let (ctx, _t) = ctx_with(100, 10, 0, None);
    let p = engine::plan(
        &ctx,
        "EXPLAIN SELECT a FROM t WHERE ts >= 1 AND ts < 9 AND b = 'x' LIMIT 3",
    )
    .await
    .unwrap();
    for b in engine::collect(engine::execute(&ctx, p).await.unwrap())
        .await
        .unwrap()
    {
        eprintln!(
            "{}",
            datafusion::arrow::util::pretty::pretty_format_batches(&[b]).unwrap()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_limit_is_enforced_without_spilling() {
    let mem = Some(2 * 1024 * 1024);
    for sql in [
        "SELECT u, count(*) FROM t GROUP BY u",
        "SELECT u FROM t ORDER BY u DESC",
        "SELECT count(DISTINCT u) FROM t",
    ] {
        let (ctx, _t) = ctx_with(400_000, 8192, 0, mem);
        let r = engine::run(&ctx, sql).await;
        match &r {
            Ok(b) => eprintln!(
                "MEM {sql}: UNEXPECTED OK rows={}",
                b.iter().map(|b| b.num_rows()).sum::<usize>()
            ),
            Err(e) => eprintln!(
                "MEM {sql}:\n  {e}\n  debug-variant={:?}",
                std::mem::discriminant(e)
            ),
        }
        assert!(r.is_err(), "{sql}");
    }
    // The same query with a generous cap works.
    let (ctx, _t) = ctx_with(400_000, 8192, 0, Some(2 * 1024 * 1024 * 1024));
    let b = engine::run(
        &ctx,
        "SELECT count(*) FROM (SELECT u, count(*) FROM t GROUP BY u)",
    )
    .await
    .unwrap();
    eprintln!("MEM ok with large cap: {b:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deadline_and_producer_stop() {
    let (ctx, t) = ctx_with(10_000_000, 1000, 20, None);
    let p = engine::plan(&ctx, "SELECT count(*) FROM t").await.unwrap();
    let stream = engine::execute(&ctx, p).await.unwrap();
    let started = Instant::now();
    let r = tokio::time::timeout(Duration::from_millis(300), engine::collect(stream)).await;
    assert!(r.is_err(), "deadline must fire");
    eprintln!(
        "DEADLINE fired after {:?}; batches so far={}",
        started.elapsed(),
        t.stats.batches.load(Ordering::SeqCst)
    );
    // The stream was dropped with the timed-out future; the producer must notice on its next send.
    let t0 = Instant::now();
    while !t.stats.stopped_by_drop.load(Ordering::SeqCst) && t0.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let after = t.stats.batches.load(Ordering::SeqCst);
    eprintln!(
        "DEADLINE producer stopped_by_drop={} after {:?}, batches={after}",
        t.stats.stopped_by_drop.load(Ordering::SeqCst),
        t0.elapsed()
    );
    assert!(t.stats.stopped_by_drop.load(Ordering::SeqCst));
    assert!(!t.stats.finished.load(Ordering::SeqCst));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        after,
        t.stats.batches.load(Ordering::SeqCst),
        "no batches after stop"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn early_drop_stops_producer() {
    let (ctx, t) = ctx_with(10_000_000, 1000, 0, None);
    let p = engine::plan(&ctx, "SELECT u FROM t").await.unwrap();
    let mut stream = engine::execute(&ctx, p).await.unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.num_rows() > 0);
    drop(stream);
    let t0 = Instant::now();
    while !t.stats.stopped_by_drop.load(Ordering::SeqCst) && t0.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    eprintln!(
        "DROP producer stopped_by_drop={} in {:?}, batches={}",
        t.stats.stopped_by_drop.load(Ordering::SeqCst),
        t0.elapsed(),
        t.stats.batches.load(Ordering::SeqCst)
    );
    assert!(t.stats.stopped_by_drop.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread")]
async fn session_cost() {
    const N: u32 = 300;
    let sql = "SELECT a FROM t WHERE ts >= 1 AND ts < 9 AND b = 'x' LIMIT 3";
    let t = Arc::new(GenTable::new(100, 10, Duration::ZERO));

    let s = Instant::now();
    for _ in 0..N {
        std::hint::black_box(new_session(None));
    }
    let create = s.elapsed() / N;

    let s = Instant::now();
    for _ in 0..N {
        let c = new_session(None);
        c.register_table("t", t.clone()).unwrap();
    }
    let create_reg = s.elapsed() / N;

    let s = Instant::now();
    for _ in 0..N {
        let c = new_session(None);
        c.register_table("t", t.clone()).unwrap();
        engine::plan(&c, sql).await.unwrap();
    }
    let fresh_plan = s.elapsed() / N;

    let c = new_session(None);
    c.register_table("t", t.clone()).unwrap();
    let s = Instant::now();
    for _ in 0..N {
        engine::plan(&c, sql).await.unwrap();
    }
    let reuse_plan = s.elapsed() / N;

    let s = Instant::now();
    for _ in 0..N {
        let c = new_session(None);
        c.register_table("t", t.clone()).unwrap();
        engine::run(&c, sql).await.unwrap();
    }
    let fresh_run = s.elapsed() / N;
    let s = Instant::now();
    for _ in 0..N {
        engine::run(&c, sql).await.unwrap();
    }
    let reuse_run = s.elapsed() / N;
    eprintln!(
        "SESSION COST (us, mean of {N}, profile debug_assertions={}): create={} create+register={} fresh create+register+plan={} reuse plan={} fresh create+register+plan+execute={} reuse plan+execute={}",
        cfg!(debug_assertions),
        create.as_micros(),
        create_reg.as_micros(),
        fresh_plan.as_micros(),
        reuse_plan.as_micros(),
        fresh_run.as_micros(),
        reuse_run.as_micros()
    );
}
