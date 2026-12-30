//! The server in bucket mode: the request counts in the stats, the start-up
//! line, and the errors for options that need a bucket.

mod common;

use nwdb_server::Server;
use nwdb_store::ObjectRemote;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;

const BIN: &str = env!("CARGO_BIN_EXE_nightswatchdb");

/// The binary without a floor for the free disk space: a test must not depend
/// on the free space of the machine.
fn binary() -> Command {
    let mut command = Command::new(BIN);
    command.env("NWDB_MIN_FREE_BYTES", "0");
    command
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stats_show_bucket_requests_only_in_bucket_mode() {
    let local = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(local.path())).await.unwrap();
    let stats = common::http(server.api_addr(), "GET", "/api/v1/stats", "")
        .await
        .json();
    assert!(stats.get("bucket_requests").is_none());
    assert!(stats["parts"].is_number(), "the existing fields stay");
    server.shutdown().await.unwrap();

    let (data, bucket) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let url = format!("file://{}", bucket.path().display());
    let remote = ObjectRemote::new(&url, Vec::<(String, String)>::new()).unwrap();
    let mut options = common::opts(data.path());
    options.engine.store = Some(nwdb_engine::StoreOptions::new(Arc::new(remote)));
    let server = Server::start(options).await.unwrap();
    let stats = common::http(server.api_addr(), "GET", "/api/v1/stats", "")
        .await
        .json();
    let counts = &stats["bucket_requests"];
    // Opening the bucket wrote the first manifest version.
    assert!(counts["conditional_puts"].as_u64().unwrap() >= 1, "{stats}");
    for kind in [
        "puts",
        "gets",
        "range_gets",
        "multi_gets",
        "ranges",
        "lists",
        "deletes",
        "bytes_up",
        "bytes_down",
    ] {
        assert!(counts[kind].is_u64(), "{kind}: {counts}");
    }
    assert!(stats["parts"].is_number(), "the existing fields stay");
    server.shutdown().await.unwrap();
}

#[test]
fn the_start_line_names_the_bucket_without_its_query_string() {
    let (data, bucket) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut child = binary()
        .args([
            "--otlp-grpc-addr",
            "127.0.0.1:0",
            "--api-addr",
            "127.0.0.1:0",
        ])
        .args([
            "--pg-addr",
            "",
            "--local-bytes",
            "4096",
            "--store-cache-bytes=2048",
        ])
        .arg("--object-store")
        .arg(format!("file://{}?sig=SECRET", bucket.path().display()))
        .arg("--data-dir")
        .arg(data.path())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let mut seen = Vec::new();
    for line in lines {
        let line = line.unwrap();
        let done = line.starts_with("listening: ");
        seen.push(line);
        if done {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let all = seen.join("\n");
    assert!(!all.contains("SECRET"), "{all}");
    let line = seen
        .iter()
        .find(|l| l.contains("bucket mode on"))
        .unwrap_or_else(|| panic!("no bucket line in {all}"));
    assert!(line.contains(&format!("file://{}", bucket.path().display())));
    assert!(line.contains("4096") && line.contains("2048"), "{line}");
}

#[test]
fn bucket_options_without_a_bucket_stop_the_start() {
    for args in [
        &["--take-over"][..],
        &["--discard-local-log"],
        &["--local-bytes", "1"],
        &["--store-cache-bytes", "1"],
    ] {
        let out = binary().args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("needs --object-store"), "{args:?}: {err}");
    }
}

#[cfg(not(feature = "object-store"))]
#[test]
fn a_cloud_url_names_the_missing_feature() {
    let out = binary()
        .args(["--object-store", "az://box/p"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("object-store"));
}
