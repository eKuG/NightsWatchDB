//! The fields of `/api/v1/stats` for credentials, TLS and the series cap.

mod common;

use common::{http, opts};
use nwdb_access::{Access, Secret, Settings};
use nwdb_server::Server;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

#[tokio::test(flavor = "multi_thread")]
async fn stats_has_the_access_and_series_fields() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = opts(dir.path());
    options.access = Access::open(&Settings {
        token: Some(Secret::new(TOKEN.to_owned())),
        ..Settings::default()
    })
    .unwrap();
    let server = Server::start(options).await.unwrap();
    let (addr, path) = (server.api_addr(), "/api/v1/stats");
    assert_eq!(http(addr, "GET", path, "").await.status, 401);
    let token = format!("Authorization: Bearer {TOKEN}\r\n");
    let stats = http(addr, "GET", path, &token).await.json();
    for (field, value) in [
        ("auth_refused_otlp", 0),
        ("auth_refused_api", 1),
        ("auth_refused_sql", 0),
        ("tls_handshakes_failed", 0),
        ("max_series", 1_000_000),
        ("series_counted", 0),
        ("metric_points_over_series_cap", 0),
    ] {
        assert_eq!(stats[field], value, "{field}: {stats}");
    }
    server.shutdown().await.unwrap();
}
