//! Spike server: PostgreSQL wire protocol over the SQL slice. `NWDB_SPIKE_ADDR` (default 0.0.0.0:5432),
//! `NWDB_MEM_MB` (statement memory pool, default 64), `NWDB_TIMEOUT_MS` (statement deadline, default 5000).

use std::time::Duration;

use nwdb_sql::wire::{Cfg, serve};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

#[tokio::main]
async fn main() {
    let addr = std::env::var("NWDB_SPIKE_ADDR").unwrap_or_else(|_| "0.0.0.0:5432".into());
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    println!("listening on {addr}");
    let cfg = Cfg {
        mem_limit: env("NWDB_MEM_MB", 64usize) << 20,
        timeout: Duration::from_millis(env("NWDB_TIMEOUT_MS", 5000u64)),
        max_rows: env("NWDB_MAX_ROWS", 1_000_000usize),
    };
    serve(listener, cfg).await;
}
