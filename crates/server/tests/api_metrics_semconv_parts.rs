//! Another name of a metric counts as stored in range only when it has a
//! series with a point in the range asked. A part lists every series of a
//! stream whose record meets the range, also one whose points are all before
//! and after it; the buffer lists only points in the range. The same request
//! must get the same answer before and after a flush.

mod common;
mod metrics_common;

use metrics_common::*;
use nwdb_core::{METRIC_WINDOW_NS, window_start};
use nwdb_server::Server;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::Metric;
use serde_json::json;

const S: i64 = SECOND;
const OLDEST: &str = "messaging.publish.messages";
const MIDDLE: &str = "messaging.client.published.messages";
const CURRENT: &str = "messaging.client.sent.messages";

/// The oldest name has points before and after the range and none in it; the
/// middle name has one in it. Asked by the current name, the middle name is
/// read, from the buffer and from a part alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_with_points_only_outside_the_range_does_not_count_in_buffer_or_part() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let w = window_start(t0(), METRIC_WINDOW_NS);
    send(
        &server,
        "svc",
        vec![
            gauge(
                OLDEST,
                "1",
                vec![
                    int_point(w + 10 * S, 0, 1, vec![]),
                    int_point(w + 200 * S, 0, 1, vec![]),
                ],
            ),
            gauge(MIDDLE, "1", vec![int_point(w + 70 * S, 0, 1, vec![])]),
        ],
    )
    .await;
    let range = format!("from={}&to={}", w + 60 * S, w + 120 * S);
    let mut seen = Vec::new();
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let oldest = get(
            &server,
            &format!("/api/v1/metrics/query?name={OLDEST}&fn=count&{range}"),
        )
        .await;
        let r = get(
            &server,
            &format!("/api/v1/metrics/series?name={CURRENT}&{range}"),
        )
        .await;
        seen.push(format!(
            "flushed {flushed}: {OLDEST} count {} {}; {CURRENT} series {} {}",
            oldest.status,
            String::from_utf8_lossy(&oldest.body),
            r.status,
            String::from_utf8_lossy(&r.body)
        ));
        seen.push(format!("status {}", r.status));
    }
    assert_eq!(
        seen.iter().filter(|s| *s == "status 200").count(),
        2,
        "{seen:#?}"
    );
    server.shutdown().await.unwrap();
}

/// A fleet moved from the old name to the new one after the range, in the
/// same two-hour window. Asked by the new name for the range, which only the
/// old name has points in, the old name is read: the reply is not an empty
/// answer under the new name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_name_is_read_when_the_new_name_is_stored_only_after_the_range() {
    const OLD: &str = "db.client.connections.usage";
    const NEW: &str = "db.client.connection.count";
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let w = window_start(t0(), METRIC_WINDOW_NS);
    send(
        &server,
        "svc",
        vec![
            gauge(OLD, "1", vec![int_point(w + 70 * S, 0, 1, vec![])]),
            gauge(NEW, "1", vec![int_point(w + 200 * S, 0, 1, vec![])]),
        ],
    )
    .await;
    let range = format!("from={}&to={}", w + 60 * S, w + 120 * S);
    let mut seen = Vec::new();
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let r = get(
            &server,
            &format!("/api/v1/metrics/query?name={NEW}&fn=count&{range}"),
        )
        .await;
        let body = String::from_utf8_lossy(&r.body).into_owned();
        seen.push(format!("flushed {flushed}: {} {body}", r.status));
        seen.push(format!("read old {}", body.contains(OLD)));
    }
    assert_eq!(
        seen.iter().filter(|s| *s == "read old true").count(),
        2,
        "{seen:#?}"
    );
    server.shutdown().await.unwrap();
}

// ---- the rule: a name counts when it has a point in the range ----

const OLD: &str = "db.client.connections.usage";
const NEW: &str = "db.client.connection.count";

/// A gauge with one point at `at` seconds after the start of the window.
fn at(name: &str, window: i64, at: i64, attrs: Vec<KeyValue>) -> Metric {
    gauge(name, "1", vec![int_point(window + at * S, 0, 1, attrs)])
}

/// The range (w + 60 s, w + 120 s].
fn range_of(w: i64) -> String {
    format!("from={}&to={}", w + 60 * S, w + 120 * S)
}

/// The three routes for a name, the range and extra parameters.
fn three(name: &str, w: i64, extra: &str) -> [String; 3] {
    let r = range_of(w);
    [
        format!("/api/v1/metrics/series?name={name}&{r}{extra}"),
        format!("/api/v1/metrics/query?name={name}&fn=count&{r}{extra}"),
        format!("/api/v1/metrics/exemplars?name={name}&{r}{extra}"),
    ]
}

/// The same data in three places: all in the buffer, all in a part, and the
/// first request of `metrics` in a part with the others in the buffer. Each
/// request holds one metric.
async fn places(metrics: Vec<Metric>) -> Vec<(&'static str, tempfile::TempDir, Server)> {
    let mut out = Vec::new();
    for place in ["buffer", "part", "part and buffer"] {
        let dir = tempfile::tempdir().unwrap();
        let srv = server(dir.path()).await;
        for (i, m) in metrics.iter().enumerate() {
            send(&srv, "svc", vec![m.clone()]).await;
            if place == "part and buffer" && i == 0 {
                flush(&srv).await;
            }
        }
        if place == "part" {
            flush(&srv).await;
        }
        out.push((place, dir, srv));
    }
    out
}

async fn body(server: &Server, target: &str) -> (u16, Vec<u8>) {
    let r = get(server, target).await;
    (r.status, r.body)
}

/// The reply of every route is the one `semconv=off` gives.
async fn same_as_off(server: &Server, place: &str, targets: &[String; 3]) {
    for t in targets {
        assert_eq!(
            body(server, t).await,
            body(server, &format!("{t}&semconv=off")).await,
            "{place}: {t}"
        );
    }
}

/// The name asked has a point in the range: its reply is the one without the
/// rule, whether or not the other name has points there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_with_a_point_in_range_is_read_as_asked() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    for (place, _dir, srv) in places(vec![at(OLD, w, 70, vec![]), at(NEW, w, 80, vec![])]).await {
        for name in [OLD, NEW] {
            let targets = three(name, w, "");
            same_as_off(&srv, place, &targets).await;
            let j = ok(&srv, &targets[1]).await;
            assert_eq!(j["name"], json!(name));
            assert!(j.get("name_asked").is_none());
            assert_eq!(j["groups"][0]["values"][0], json!(1), "{place}");
        }
        srv.shutdown().await.unwrap();
    }
}

/// The name asked is in the window but has no point in the range, and one
/// other name has: that name is read and the reply says so, on every route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_name_asked_reads_the_one_other_name_that_has_points() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    // Both directions of the pair, and the chain asked by its current name
    // with its oldest name empty in range and its middle name not.
    let cases = [
        (
            NEW,
            OLD,
            vec![at(OLD, w, 70, vec![]), at(NEW, w, 200, vec![])],
        ),
        (
            OLD,
            NEW,
            vec![at(NEW, w, 70, vec![]), at(OLD, w, 200, vec![])],
        ),
        (
            CURRENT,
            MIDDLE,
            vec![
                at(MIDDLE, w, 70, vec![]),
                at(OLDEST, w, 10, vec![]),
                at(CURRENT, w, 200, vec![]),
            ],
        ),
    ];
    for (asked, stored, metrics) in cases {
        for (place, _dir, srv) in places(metrics).await {
            let [series, query, exemplars] = three(asked, w, "");
            for target in [&series, &exemplars] {
                let j = ok(&srv, target).await;
                assert_eq!(j["name"], json!(stored), "{place}: {target}");
                assert_eq!(j["name_asked"], json!(asked), "{place}: {target}");
            }
            assert_eq!(
                ok(&srv, &series).await["series"].as_array().unwrap().len(),
                1
            );
            let j = ok(&srv, &query).await;
            assert_eq!(j["name"], json!(stored), "{place}");
            assert_eq!(j["name_asked"], json!(asked), "{place}");
            assert_eq!(j["groups"][0]["values"][0], json!(1), "{place}");
            // With the rule off the answer is the name asked's own, empty.
            let off = ok(&srv, &format!("{query}&semconv=off")).await;
            assert_eq!(off["name"], json!(asked));
            assert_eq!(off["groups"], json!([]));
            srv.shutdown().await.unwrap();
        }
    }
}

/// The name asked is in the window with no point in the range and no other
/// name has one: the answer is the name asked's own empty one, byte for byte
/// the one `semconv=off` gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_name_asked_with_no_other_name_in_range_is_its_own_empty_answer() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    for (place, _dir, srv) in places(vec![at(OLD, w, 10, vec![]), at(NEW, w, 200, vec![])]).await {
        let targets = three(NEW, w, "");
        same_as_off(&srv, place, &targets).await;
        for t in &targets {
            let r = get(&srv, t).await;
            assert_eq!(r.status, 200, "{place}: {t}");
            assert!(!String::from_utf8_lossy(&r.body).contains("name_asked"));
        }
        assert_eq!(ok(&srv, &targets[1]).await["groups"], json!([]));
        srv.shutdown().await.unwrap();
    }
}

/// The name asked has no point in the range and two other names have: a 400
/// that lists them in the table's order for the name asked (for the current
/// name of a chain, its earlier names nearest first).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_name_asked_with_two_other_names_in_range_is_the_listing_error() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    let metrics = vec![
        at(OLDEST, w, 70, vec![]),
        at(MIDDLE, w, 80, vec![]),
        at(CURRENT, w, 200, vec![]),
    ];
    let want = format!(
        "`{CURRENT}` is not stored in range, and more than one of its other names is: \
         `{MIDDLE}`, `{OLDEST}`; ask for one of them"
    );
    for (place, _dir, srv) in places(metrics).await {
        for t in three(CURRENT, w, "") {
            let r = get(&srv, &t).await;
            assert_eq!(r.status, 400, "{place}: {t}");
            assert_eq!(r.error(), want, "{place}: {t}");
        }
        // The oldest name asked, absent in the range: its later names, the
        // current name first (here only the middle one has points).
        srv.shutdown().await.unwrap();
    }
    let metrics = vec![
        at(MIDDLE, w, 70, vec![]),
        at(CURRENT, w, 80, vec![]),
        at(OLDEST, w, 200, vec![]),
    ];
    let want = format!(
        "`{OLDEST}` is not stored in range, and more than one of its other names is: \
         `{CURRENT}`, `{MIDDLE}`; ask for one of them"
    );
    for (place, _dir, srv) in places(metrics).await {
        for t in three(OLDEST, w, "") {
            let r = get(&srv, &t).await;
            assert_eq!(r.status, 400, "{place}: {t}");
            assert_eq!(r.error(), want, "{place}: {t}");
        }
        srv.shutdown().await.unwrap();
    }
}

/// The name asked has points in the range that an `attr.` filter removes,
/// while the other name has points that match it: the reply is the name
/// asked's own empty answer and nothing else is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filter_that_empties_the_name_asked_does_not_read_another_name() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    let metrics = vec![
        at(OLD, w, 70, vec![kv("k", "b")]),
        at(NEW, w, 70, vec![kv("k", "a")]),
    ];
    for (place, _dir, srv) in places(metrics).await {
        let targets = three(NEW, w, "&attr.k=b");
        same_as_off(&srv, place, &targets).await;
        assert_eq!(ok(&srv, &targets[0]).await["series"], json!([]), "{place}");
        let j = ok(&srv, &targets[1]).await;
        assert_eq!(j["name"], json!(NEW));
        assert_eq!(j["groups"], json!([]));
        assert!(j.get("name_asked").is_none());
        srv.shutdown().await.unwrap();
    }
}

/// The name asked is not stored in range, and the only other name has a
/// stream in the window but no point in the range: the 404 of the name asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_other_name_with_no_point_in_range_gives_the_not_found_of_the_name_asked() {
    let w = window_start(t0(), METRIC_WINDOW_NS);
    for (place, _dir, srv) in places(vec![at(OLD, w, 10, vec![]), at(OLD, w, 200, vec![])]).await {
        for t in three(NEW, w, "") {
            let r = get(&srv, &t).await;
            assert_eq!(r.status, 404, "{place}: {t}");
            assert_eq!(
                r.error(),
                format!("no metric stream named `{NEW}` in range")
            );
        }
        srv.shutdown().await.unwrap();
    }
}
