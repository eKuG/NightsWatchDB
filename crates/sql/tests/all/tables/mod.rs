//! The engine's tables through SQL: `EngineSource` over a real engine, built through its ingest API.
//! Every test that runs SQL has an outer time limit, so a statement that does not stop fails the test.

use std::future::Future;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use nwdb_sql::SqlError;

// The engine's own tests include the same support file.
#[path = "../../../../engine/tests/common/mod.rs"]
mod common;

mod aggregates;
mod data;
mod fastpath;
mod json;
mod limits;
mod profiles;
mod projection;
mod reference;
mod rows;
mod schema;
mod semconv;
mod snapshot;
mod time;
mod values;
pub(crate) mod world;

use world::World;

/// Runs `f` to the end on a runtime of its own; a future that takes longer than `secs` seconds fails the
/// test, and so does a scan thread that outlives the runtime by ten seconds.
fn run<F: Future>(secs: u64, f: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let out = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(secs), f)
            .await
            .expect("the test hung")
    });
    rt.shutdown_timeout(Duration::from_secs(10));
    out
}

fn run_sql(w: &World, text: &str) -> Result<Vec<RecordBatch>, SqlError> {
    run(60, crate::support::run(&w.sql, text))
}

/// The rows of a statement as text, `None` for NULL, timestamps with their nanoseconds.
fn query(w: &World, text: &str) -> Vec<Vec<Option<String>>> {
    reference::cells(&run_sql(w, text).unwrap_or_else(|e| panic!("{text}: {e}")))
}

/// The one value of a statement.
fn scalar(w: &World, text: &str) -> Option<String> {
    let rows = query(w, text);
    assert_eq!(rows.len(), 1, "{text}");
    rows[0][0].clone()
}

/// [`scalar`] inside a running future, NULL as `NULL`.
async fn scalar_text(w: &World, text: &str) -> String {
    let batches = crate::support::run(&w.sql, text)
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"));
    reference::cells(&batches)[0][0]
        .clone()
        .unwrap_or_else(|| "NULL".into())
}

/// The error of a statement that must fail.
fn error_of(w: &World, text: &str) -> SqlError {
    match run_sql(w, text) {
        Ok(_) => panic!("accepted: {text}"),
        Err(e) => e,
    }
}

/// Waits for `cond`, at most ten seconds.
async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let started = Instant::now();
    while !cond() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
