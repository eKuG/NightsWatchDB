//! What the metric routes guarantee when a name is read by another name of it:
//! one reply comes from one state of the database, a listing in pages stays on
//! one stream when the client follows the rule, and the fallback goes only to
//! a name that has points in the range asked.

mod common;
mod metrics_common;

use metrics_common::*;
use nwdb_core::{METRIC_WINDOW_NS, window_start};
use std::time::Duration;

const S: i64 = SECOND;
const OLD_DB: &str = "db.client.connections.usage";
const NEW_DB: &str = "db.client.connection.count";

fn range(t: i64) -> String {
    format!("from={t}&to={}", t + 60 * S)
}

/// Two other names of one metric arrive in one export request, so the
/// database holds neither or both. Asked by the name they share, a reply read
/// from one state of the database is 404 (neither) or 400 (both); it never
/// reads one of them alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fallback_reads_every_name_from_one_state_of_the_database() {
    const NEW: &str = "k8s.replicationcontroller.pod.available";
    const PUBLISH: &str = "k8s.replication_controller.available_pods";
    const RECEIVE: &str = "k8s.replicationcontroller.available_pods";
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    // Buffered points of another metric: each look at the buffer takes a
    // while, so a request runs long enough to meet a concurrent export.
    for b in 0..10i64 {
        let points = (0..10_000i64)
            .map(|i| int_point(t + 10 * S + b * 10_000 + i, 0, i, vec![]))
            .collect();
        send(&server, "svc", vec![gauge("filler", "1", points)]).await;
    }
    let mut seen = Vec::new();
    for k in 0..60u64 {
        // A unit of its own makes each round a new pair of streams.
        let unit = format!("u{k}");
        let target = format!(
            "/api/v1/metrics/query?name={NEW}&fn=count&unit={unit}&{}",
            range(t)
        );
        let pair = vec![
            gauge(PUBLISH, &unit, vec![int_point(t + 10 * S, 0, 1, vec![])]),
            gauge(RECEIVE, &unit, vec![int_point(t + 10 * S, 0, 1, vec![])]),
        ];
        let (_, r) = tokio::join!(
            async {
                tokio::time::sleep(Duration::from_millis(k % 30 * 4)).await;
                send(&server, "svc", pair).await;
            },
            get(&server, &target),
        );
        let body = String::from_utf8_lossy(&r.body[..r.body.len().min(200)]).into_owned();
        seen.push((k, r.status, body));
    }
    let torn: Vec<_> = seen.iter().filter(|(_, s, _)| *s == 200).collect();
    let statuses: Vec<u16> = seen.iter().map(|(_, s, _)| *s).collect();
    assert!(
        torn.is_empty(),
        "{} of {} replies read one of two names stored together: {:?}; all statuses: {statuses:?}",
        torn.len(),
        seen.len(),
        torn.first()
    );
    server.shutdown().await.unwrap();
}

/// A listing of series in pages, read under another name of the metric: a
/// client that asks for the following pages by the stored name the first reply
/// carries covers exactly that stream, also when the name asked is stored in
/// between; a client that keeps asking by the name asked gets a reply without
/// `name`, which differs from page one's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pages_of_one_listing_read_one_stream_when_the_client_follows_the_name() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let points = |n: i64, at: i64| {
        (0..n)
            .map(|i| int_point(t + at * S, 0, i, vec![kv("i", &i.to_string())]))
            .collect()
    };
    send(&server, "svc", vec![gauge(OLD_DB, "1", points(4, 10))]).await;
    let first = ok(
        &server,
        &format!("/api/v1/metrics/series?name={NEW_DB}&limit=2&{}", range(t)),
    )
    .await;
    assert_eq!(first["name"], OLD_DB);
    let next = first["next"].as_str().expect("a next page").to_string();
    // The name asked is stored before the client asks for the second page.
    send(&server, "svc", vec![gauge(NEW_DB, "1", points(6, 20))]).await;
    // Following the rule: the second page is asked by the stored name.
    let stored = first["name"].as_str().unwrap();
    let second = ok(
        &server,
        &format!(
            "/api/v1/metrics/series?name={stored}&limit=1000&after={next}&{}",
            range(t)
        ),
    )
    .await;
    let ids = |j: &serde_json::Value| -> Vec<String> {
        j["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["id"].as_str().unwrap().to_string())
            .collect()
    };
    let all = ok(
        &server,
        &format!(
            "/api/v1/metrics/series?name={OLD_DB}&limit=1000&{}",
            range(t)
        ),
    )
    .await;
    let mut pages = ids(&first);
    pages.extend(ids(&second));
    assert_eq!(pages, ids(&all));
    assert_eq!(pages.len(), 4);
    // Not following it: the name asked is an exact hit now, with no `name`.
    let other = ok(
        &server,
        &format!(
            "/api/v1/metrics/series?name={NEW_DB}&limit=1000&after={next}&{}",
            range(t)
        ),
    )
    .await;
    assert!(other.get("name").is_none());
    assert!(first.get("name").is_some());
    server.shutdown().await.unwrap();
}

/// The fallback goes only to a name that has points in the range asked: a
/// cumulative counter whose last point is just before `from`, in the window
/// before, has a stream that `increase` resolves (it reads ten minutes back for
/// predecessors) but no series with a point in the range. Asked by its own
/// name the answer is an empty 200; asked by the other name of the metric it
/// is the not-found error for the name asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fallback_goes_only_to_a_name_with_points_in_range() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    // The start of the window of a time well in the past, plus one minute.
    let w = window_start(t0() - 4 * 3600 * S, METRIC_WINDOW_NS);
    let from = w + 60 * S;
    send(
        &server,
        "svc",
        vec![sum(
            OLD_DB,
            "1",
            true,
            true,
            vec![int_point(w - 60 * S, w - 600 * S, 5, vec![])],
        )],
    )
    .await;
    let q = |name: &str| {
        format!(
            "/api/v1/metrics/query?name={name}&fn=increase&step={}&from={from}&to={}",
            60 * S,
            from + 120 * S
        )
    };
    let direct = get(&server, &q(OLD_DB)).await;
    assert_eq!(direct.status, 200);
    assert_eq!(direct.json()["groups"], serde_json::json!([]));
    let via = get(&server, &q(NEW_DB)).await;
    assert_eq!(via.status, 404);
    assert_eq!(
        via.error(),
        format!("no metric stream named `{NEW_DB}` in range")
    );
    // The list route does not take `semconv`.
    let r = get(&server, "/api/v1/metrics?semconv=off").await;
    assert_eq!(r.status, 400);
    assert_eq!(r.error(), "unknown parameter `semconv`");
    server.shutdown().await.unwrap();
}

/// A series with very long attributes is still found by the probe: the page
/// budget cannot cut the first series, so a name with such a series counts as
/// stored and is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_probe_finds_a_series_whose_attributes_are_very_long() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let long = "x".repeat(200_000);
    send(
        &server,
        "svc",
        vec![gauge(
            OLD_DB,
            "1",
            vec![
                int_point(
                    t + 10 * S,
                    0,
                    1,
                    vec![kv("long.a", &long), kv("long.b", &long)],
                ),
                int_point(
                    t + 10 * S,
                    0,
                    2,
                    vec![kv("long.a", &long), kv("other", "1")],
                ),
            ],
        )],
    )
    .await;
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let r = get(
            &server,
            &format!(
                "/api/v1/metrics/series?name={NEW_DB}&limit=1000&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(r.status, 200, "flushed {flushed}");
        let j = r.json();
        assert_eq!(j["name"], OLD_DB);
        assert_eq!(j["series"].as_array().unwrap().len(), 2);
    }
    server.shutdown().await.unwrap();
}

/// The fallback refuses to choose only when two other names of the metric
/// have points in the range asked: a fleet that moved from the oldest name to
/// the middle one before the range is read by the middle one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fallback_refuses_only_when_two_other_names_have_points_in_range() {
    const OLDEST: &str = "messaging.publish.messages";
    const MIDDLE: &str = "messaging.client.published.messages";
    const CURRENT: &str = "messaging.client.sent.messages";
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let w = window_start(t0(), METRIC_WINDOW_NS);
    send(
        &server,
        "svc",
        vec![
            gauge(OLDEST, "1", vec![int_point(w + 10 * S, 0, 1, vec![])]),
            gauge(MIDDLE, "1", vec![int_point(w + 70 * S, 0, 1, vec![])]),
        ],
    )
    .await;
    let range = format!("from={}&to={}", w + 60 * S, w + 120 * S);
    let oldest = ok(
        &server,
        &format!("/api/v1/metrics/series?name={OLDEST}&{range}"),
    )
    .await;
    let r = get(
        &server,
        &format!("/api/v1/metrics/series?name={CURRENT}&{range}"),
    )
    .await;
    assert_eq!(
        r.status,
        200,
        "`{OLDEST}` has {} series in range, yet: {}",
        oldest["series"].as_array().unwrap().len(),
        String::from_utf8_lossy(&r.body)
    );
    server.shutdown().await.unwrap();
}
