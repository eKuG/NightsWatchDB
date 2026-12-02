//! The README of the log listing: "Any method but GET is a 405, a bad `Host`
//! a 421, and the route takes a concurrency slot like the other reads." A
//! cross-site GET is a read and is answered.

mod common;
mod logs_common;

use logs_common::{get, logs, record, send};
use nwdb_server::Server;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_method_but_get_is_a_405_on_the_log_listing() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = common::opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    let server = Server::start(o).await.unwrap();
    send(
        &server,
        "svc",
        vec![record(common::now_ns() - 1_000_000_000, 9, "x")],
    )
    .await;
    let api = server.api_addr();

    // A cross-site GET is a read: answered.
    let r = common::http(
        api,
        "GET",
        "/api/v1/logs",
        "Origin: http://evil.example\r\nSec-Fetch-Site: cross-site\r\n",
    )
    .await;
    assert_eq!(logs(&r).len(), 1);
    assert!(!r.headers.contains("access-control-"), "{}", r.headers);
    assert_eq!(logs(&get(&server, "/api/v1/logs").await).len(), 1);

    let mut wrong = Vec::new();
    for method in ["HEAD", "OPTIONS", "TRACE"] {
        let r = common::http(api, method, "/api/v1/logs", "").await;
        if r.status != 405 {
            wrong.push(format!("{method}: {}\n{}", r.status, r.headers));
        }
    }
    server.shutdown().await.unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
