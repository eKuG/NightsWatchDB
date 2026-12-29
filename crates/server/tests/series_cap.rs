//! The cap on metric series, through the doors: what a sender is told, what is
//! stored and what the statistics say. The periods and the clock are the unit
//! tests of the cap.

mod arrow_common;
mod common;
mod metrics_common;

use arrow_common::{ARROW_METRICS, Arrow, OK, load, stats};
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use metrics_common::*;
use nwdb_server::{Server, ServerOptions};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::metrics::v1::Metric;
use prost::Message;
use std::sync::OnceLock;
use std::time::Duration;

const CAP_10: &str = "the server has 10 metric series, the most it accepts (--max-series); \
                      points of further new series are not stored (metric m)";

/// Options with a cap, whose buffer is not flushed.
fn capped(dir: &std::path::Path, max: u64, per_metric: u64) -> ServerOptions {
    let mut o = common::opts(dir);
    o.engine.flush_interval = Duration::from_secs(3600);
    o.engine.compaction.enabled = false;
    o.max_series = max;
    o.max_series_per_metric = Some(per_metric);
    o
}

/// The time of every point. [`t0`] steps on every 100 seconds, so it is read
/// once.
fn time() -> i64 {
    static TIME: OnceLock<i64> = OnceLock::new();
    *TIME.get_or_init(t0)
}

/// A gauge with one point for each of `series`; the value is the number of the
/// series.
fn metric(name: &str, series: impl IntoIterator<Item = u64>) -> Metric {
    let t = time();
    gauge(
        name,
        "1",
        series
            .into_iter()
            .map(|i| int_point(t, 0, i as i64, vec![kv("k", &format!("{i:04}"))]))
            .collect(),
    )
}

/// Sends the metrics as one request: the number of refused points and the
/// reason.
async fn send_to(server: &Server, metrics: Vec<Metric>) -> (i64, String) {
    let payload = ExportMetricsServiceRequest {
        resource_metrics: vec![resource_metrics("svc", metrics)],
    }
    .encode_to_vec();
    let mut send = common::connect::<Full<Bytes>>(server.otlp_grpc_addr()).await;
    let req = Request::post(format!("http://localhost{METRICS}"))
        .header("content-type", "application/grpc")
        .body(Full::new(arrow_common::grpc(false, &payload)))
        .unwrap();
    send.ready().await.unwrap();
    let resp = send.send_request(req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let collected = body.collect().await.unwrap();
    let status = |h: &http::HeaderMap| h.get("grpc-status").map(|v| v.to_str().unwrap().to_owned());
    let got = status(&parts.headers).or_else(|| collected.trailers().and_then(status));
    assert_eq!(got.as_deref(), Some("0"));
    let data = collected.to_bytes();
    let reply = ExportMetricsServiceResponse::decode(data.get(5..).unwrap_or_default()).unwrap();
    reply
        .partial_success
        .map(|p| (p.rejected_data_points, p.error_message))
        .unwrap_or_default()
}

/// Every point acknowledged and stored, in the buffer or in a part.
fn stored(server: &Server) -> u64 {
    let s = server.engine().stats();
    s.metrics_buffered as u64 + s.metric_points
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_series_over_the_cap_is_refused_and_known_ones_are_not() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(capped(dir.path(), 10, 10)).await.unwrap();
    assert_eq!(
        send_to(&server, vec![metric("m", 0..10)]).await,
        (0, String::new())
    );
    assert_eq!(
        send_to(&server, vec![metric("m", [10])]).await,
        (1, CAP_10.to_owned())
    );
    assert_eq!(stored(&server), 10);
    // At the cap, the points of the known series are all stored.
    assert_eq!(send_to(&server, vec![metric("m", 0..10)]).await.0, 0);
    assert_eq!(stored(&server), 20);
    let s = stats(&server).await;
    assert_eq!(s["max_series"], 10);
    assert_eq!(s["series_counted"], 10);
    assert_eq!(s["metric_points_over_series_cap"], 1);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_metric_takes_no_more_than_its_share() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(capped(dir.path(), 100, 5)).await.unwrap();
    let got = send_to(&server, vec![metric("a", 0..6), metric("b", 0..5)]).await;
    let why = "metric a has 5 series, the most one metric may have (--max-series-per-metric); \
               points of further new series are not stored";
    assert_eq!(got, (1, why.to_owned()));
    assert_eq!(stored(&server), 10);
    server.shutdown().await.unwrap();
}

/// Known, new and refused series in mixed rows, four rows to a batch: exactly
/// the accepted points are read back, and a metric whose points are all
/// refused is not in the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exactly_the_accepted_points_are_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = capped(dir.path(), 10, 10);
    o.engine.batch_limits.max_rows = 4;
    let server = Server::start(o).await.unwrap();
    assert_eq!(send_to(&server, vec![metric("m", 0..6)]).await.0, 0);
    // 0 to 5 are known, 100 to 103 take the last places, 104 on are refused;
    // a repeated series has its first answer.
    let mixed = [
        0, 100, 1, 101, 101, 102, 2, 103, 104, 104, 3, 105, 103, 106, 4,
    ];
    let got = send_to(
        &server,
        vec![metric("m", mixed), metric("unseen", [1, 2, 3])],
    )
    .await;
    assert_eq!(got, (7, CAP_10.to_owned()));
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let t = time();
        let q = format!(
            "/api/v1/metrics/query?name=m&from={}&to={}&step={}&fn=last&by=k",
            t - SECOND,
            t + SECOND,
            2 * SECOND
        );
        let reply = ok(&server, &q).await;
        let got: Vec<(String, f64)> = reply["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| {
                let k = g["key"]["k"].as_str().unwrap().to_owned();
                (k, g["values"][0].as_f64().unwrap())
            })
            .collect();
        let want: Vec<(String, f64)> = (0..6)
            .chain(100..104)
            .map(|i| (format!("{i:04}"), i as f64))
            .collect();
        assert_eq!(got, want, "flushed: {flushed}");
        let list = ok(&server, "/api/v1/metrics").await;
        assert_eq!(list["metrics"].as_array().unwrap().len(), 1, "{list}");
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_arrow_stream_is_told_the_number_of_refused_points() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(capped(dir.path(), 1, 1)).await.unwrap();
    let case = load("metrics-gauge-sum");
    let mut send = common::connect(server.otlp_grpc_addr()).await;
    let mut s = Arrow::open(&mut send, ARROW_METRICS, None).await;
    for m in &case.messages {
        s.send(m);
    }
    s.end();
    let (statuses, end) = s.finish(Duration::from_secs(30)).await;
    assert_eq!(end.code, OK, "{end:?}");
    let mut refused = 0;
    for st in statuses {
        assert_eq!(st.status_code, OK, "{st:?}");
        if !st.status_message.is_empty() {
            let (n, rest) = st.status_message.split_once(' ').unwrap();
            assert!(
                rest.starts_with(
                    "data points of the batch were not stored; the first: \
                     the server has 1 metric series"
                ),
                "{st:?}"
            );
            refused += n.parse::<u64>().unwrap();
        }
    }
    assert!(refused > 0);
    assert_eq!(stored(&server) + refused, case.point_times().len() as u64);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_of_which_nothing_is_left_is_not_logged() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(capped(dir.path(), 10, 10)).await.unwrap();
    assert_eq!(send_to(&server, vec![metric("m", 0..10)]).await.0, 0);
    let before = server.engine().stats().records_ingested;
    let got = send_to(&server, vec![metric("m", 10..15)]).await;
    assert_eq!(got, (5, CAP_10.to_owned()));
    assert_eq!(server.engine().stats().records_ingested, before);
    assert_eq!(stored(&server), 10);
    server.shutdown().await.unwrap();
}

/// The log holds a request as it was sent, and a replay is not capped: after a
/// crash the refused points of a partly refused request are there too.
#[test]
fn after_a_crash_the_log_is_replayed_without_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = || tokio::runtime::Runtime::new().unwrap();
    let first = runtime();
    first.block_on(async {
        let server = Server::start(capped(dir.path(), 10, 10)).await.unwrap();
        assert_eq!(send_to(&server, vec![metric("m", 0..8)]).await.0, 0);
        assert_eq!(send_to(&server, vec![metric("m", 8..13)]).await.0, 3);
        // Refused whole, so not in the log.
        assert_eq!(send_to(&server, vec![metric("m", 13..15)]).await.0, 2);
        assert_eq!(stored(&server), 10);
    });
    // The server goes without a flush.
    drop(first);
    runtime().block_on(async {
        let server = Server::start(capped(dir.path(), 10, 10)).await.unwrap();
        assert_eq!(server.engine().stats().metric_points, 0);
        assert_eq!(stored(&server), 13);
        server.shutdown().await.unwrap();
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cap_of_zero_is_no_cap() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(capped(dir.path(), 0, 1)).await.unwrap();
    assert_eq!(send_to(&server, vec![metric("m", 0..1000)]).await.0, 0);
    assert_eq!(stored(&server), 1000);
    let s = stats(&server).await;
    assert_eq!(s["series_counted"], 0);
    assert_eq!(s["metric_points_over_series_cap"], 0);
    server.shutdown().await.unwrap();
}

/// The share of the default options is a unit test of the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_cap_is_a_million_series() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    assert_eq!(stats(&server).await["max_series"], 1_000_000);
    assert_eq!(send_to(&server, vec![metric("m", 0..3)]).await.0, 0);
    assert_eq!(stats(&server).await["series_counted"], 3);
    server.shutdown().await.unwrap();
}
