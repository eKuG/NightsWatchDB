//! The fields of `/api/v1/stats` for credentials, TLS and the series cap.

mod common;

use common::{http, opts};
use nwdb_server::Server;

#[tokio::test(flavor = "multi_thread")]
async fn stats_has_the_access_and_series_fields() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let stats = http(server.api_addr(), "GET", "/api/v1/stats", "")
        .await
        .json();
    for field in [
        "auth_refused_otlp",
        "auth_refused_api",
        "auth_refused_sql",
        "tls_handshakes_failed",
        "max_series",
        "series_counted",
        "metric_points_over_series_cap",
    ] {
        assert!(stats[field].is_number(), "{field}: {stats}");
    }
    server.shutdown().await.unwrap();
}
