//! The fields of `/api/v1/stats` for credentials, TLS, the series cap and the
//! lines for the operator.

mod common;

use common::{http, opts};
use nwdb_access::{Access, Secret, Settings};
use nwdb_core::{operator_lines, say};
use nwdb_server::Server;
use std::process::{Command, Stdio};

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
        ("operator_lines_dropped", 0),
    ] {
        assert_eq!(stats[field], value, "{field}: {stats}");
    }
    server.shutdown().await.unwrap();
}

/// A process whose standard error nobody reads drops lines and counts them.
/// This test runs itself again as that process.
#[tokio::test(flavor = "multi_thread")]
async fn stats_has_the_number_of_dropped_lines() {
    const NAME: &str = "stats_has_the_number_of_dropped_lines";
    const UNREAD: &str = "NWDB_TEST_UNREAD";
    if std::env::var_os(UNREAD).is_none() {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", NAME]).env(UNREAD, "1");
        // The output has what the test says when it fails.
        let output = Stdio::piped();
        let mut child = command.stdout(output).stderr(Stdio::piped()).spawn();
        let child = child.as_mut().unwrap();
        let mut said = String::new();
        let stdout = child.stdout.as_mut().unwrap();
        std::io::Read::read_to_string(stdout, &mut said).unwrap();
        assert!(child.wait().unwrap().success(), "{said}");
        return;
    }
    while operator_lines().dropped() == 0 {
        say!("a line that nobody reads");
    }
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(opts(dir.path())).await.unwrap();
    let stats = http(server.api_addr(), "GET", "/api/v1/stats", "").await;
    let dropped = operator_lines().dropped();
    assert_eq!(stats.json()["operator_lines_dropped"], dropped);
    server.shutdown().await.unwrap();
}
