//! Spike: SQL over the stored data with DataFusion and a PostgreSQL wire front end.

pub mod engine;
pub mod pgcat;
pub mod rewrite;
pub mod scan;
pub mod wire;

/// A trivial call so a binary that depends on this crate keeps DataFusion linked.
pub fn ping() -> usize {
    engine::new_session(None)
        .state()
        .config()
        .target_partitions()
}
