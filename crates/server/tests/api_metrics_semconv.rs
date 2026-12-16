//! The metric routes and the names that mean the same in the OpenTelemetry
//! semantic conventions: a stream or an attribute key is found by an earlier or
//! a later name, only when the name asked is not there, and never added up.
//! Each case is read from the buffer and from a part.

mod common;
mod metrics_common;

use metrics_common::*;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::{Metric, ResourceMetrics};
use opentelemetry_proto::tonic::resource::v1::Resource;
use serde_json::{Value as Json, json};

const S: i64 = SECOND;
const OLD_DB: &str = "db.client.connections.usage";
const NEW_DB: &str = "db.client.connection.count";
const OLD_AI: &str = "gen_ai.client.operation.time_to_first_chunk";
const NEW_AI: &str = "gen_ai.client.inference.time_to_first_chunk";

fn range(t: i64) -> String {
    format!("from={t}&to={}", t + 60 * S)
}

/// The three routes that take a stream selection, for one name and extra
/// parameters.
fn routes(name: &str, t: i64, extra: &str) -> [String; 3] {
    let r = range(t);
    [
        format!("/api/v1/metrics/series?name={name}&{r}{extra}"),
        format!("/api/v1/metrics/query?name={name}&fn=count&{r}{extra}"),
        format!("/api/v1/metrics/exemplars?name={name}&{r}{extra}"),
    ]
}

/// The status and the bytes of a reply.
async fn raw(server: &nwdb_server::Server, target: &str) -> (u16, Vec<u8>) {
    let r = get(server, target).await;
    (r.status, r.body)
}

/// Every route answers with the same bytes with `semconv=off` as without it.
async fn same_as_off(server: &nwdb_server::Server, name: &str, t: i64, extra: &str) {
    for target in routes(name, t, extra) {
        let on = raw(server, &target).await;
        let off = raw(server, &format!("{target}&semconv=off")).await;
        assert_eq!(on, off, "{target}");
    }
}

/// Runs `check` on the buffer and again on the parts.
async fn both_places<F, Fut>(server: &nwdb_server::Server, check: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    check().await;
    flush(server).await;
    check().await;
}

fn gauge_at(name: &str, unit: &str, t: i64, v: i64, attrs: Vec<KeyValue>) -> Metric {
    gauge(name, unit, vec![int_point(t + 10 * S, 0, v, attrs)])
}

/// A delta counter with one point per value, 10 s apart.
fn delta_counter(name: &str, t: i64, values: &[i64]) -> Metric {
    let points = values
        .iter()
        .enumerate()
        .map(|(i, v)| int_point(t + (10 + 10 * i as i64) * S, t, *v, vec![]))
        .collect();
    sum(name, "{connection}", false, true, points)
}

fn resource_of(attrs: Vec<KeyValue>, metrics: Vec<Metric>) -> ResourceMetrics {
    let mut r = resource_metrics("unused", metrics);
    r.resource = Some(Resource {
        attributes: attrs,
        ..Default::default()
    });
    r
}

/// The stream read is the one stored, and the three replies say so, in both
/// directions, for a gauge and for a histogram with an exemplar.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_is_read_by_its_earlier_and_its_later_name_and_the_reply_says_so() {
    let t = t0();
    for (stored, asked, unit, histo) in [
        (OLD_DB, NEW_DB, "{connection}", false),
        (NEW_DB, OLD_DB, "{connection}", false),
        (OLD_AI, NEW_AI, "s", true),
        (NEW_AI, OLD_AI, "s", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = server(dir.path()).await;
        let metric = if histo {
            histogram(
                stored,
                unit,
                false,
                vec![hist_point(
                    t + 10 * S,
                    t,
                    &[1.0],
                    &[1, 1],
                    vec![exemplar_double(t + 9 * S, 0.5)],
                )],
            )
        } else {
            gauge_at(stored, unit, t, 3, vec![])
        };
        send(&server, "svc", vec![metric]).await;
        both_places(&server, || async {
            let [series, _, exemplars] = routes(asked, t, "");
            let query = format!(
                "/api/v1/metrics/query?name={asked}&fn={}&{}",
                if histo { "increase" } else { "count" },
                range(t)
            );
            let j = ok(&server, &series).await;
            assert_eq!(j["series"].as_array().unwrap().len(), 1);
            assert_eq!(j["name"], json!(stored));
            assert_eq!(j["name_asked"], json!(asked));
            let j = ok(&server, &query).await;
            assert_eq!(j["name"], json!(stored));
            assert_eq!(j["name_asked"], json!(asked));
            assert_eq!(
                j["groups"][0]["values"][0],
                json!(if histo { 2 } else { 1 })
            );
            let j = ok(&server, &exemplars).await;
            assert_eq!(j["name"], json!(stored));
            assert_eq!(j["name_asked"], json!(asked));
            assert_eq!(j["exemplars"].as_array().unwrap().len(), usize::from(histo));
            // Asked by the stored name, the replies carry neither member, and
            // `semconv=off` gives the same bytes.
            let [series, _, exemplars] = routes(stored, t, "");
            let query = query.replace(asked, stored);
            for target in [series, query, exemplars] {
                let j = ok(&server, &target).await;
                assert!(j.get("name_asked").is_none(), "{target}");
                assert_eq!(
                    raw(&server, &target).await,
                    raw(&server, &format!("{target}&semconv=off")).await
                );
            }
        })
        .await;
        server.shutdown().await.unwrap();
    }
}

/// `attr.` and `by` find a key by its other name, in both directions, at the
/// point level and at the resource level, and echo the key as typed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attribute_keys_are_found_by_their_other_names() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    export(
        &server,
        vec![
            resource_of(
                vec![kv("s", "A")],
                vec![gauge_at("g", "1", t, 1, vec![kv("db.system", "postgres")])],
            ),
            resource_of(
                vec![kv("s", "B")],
                vec![gauge_at(
                    "g",
                    "1",
                    t,
                    2,
                    vec![kv("db.system.name", "mysql")],
                )],
            ),
            resource_of(
                vec![kv("s", "C"), kv("gen_ai.system", "openai")],
                vec![gauge_at("g", "1", t, 3, vec![])],
            ),
            resource_of(
                vec![kv("s", "D")],
                vec![gauge_at(
                    "g",
                    "1",
                    t,
                    4,
                    vec![kv("gen_ai.provider.name", "acme")],
                )],
            ),
        ],
    )
    .await;
    both_places(&server, || async {
        for (filter, n) in [
            ("attr.db.system.name=postgres", 1),
            ("attr.db.system=mysql", 1),
            ("attr.db.system=postgres", 1),
            ("attr.db.system.name=mysql", 1),
            ("attr.db.system.name=oracle", 0),
            ("attr.gen_ai.provider.name=openai", 1),
            ("attr.gen_ai.system=acme", 1),
            ("attr.gen_ai.system=openai", 1),
        ] {
            let j = ok(
                &server,
                &format!("/api/v1/metrics/series?name=g&{}&{filter}", range(t)),
            )
            .await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "{filter}");
        }
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=g&fn=count&by=db.system.name,gen_ai.provider.name&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["by"], json!(["db.system.name", "gen_ai.provider.name"]));
        let keys: Vec<Json> = j["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["key"].clone())
            .collect();
        let key = |a: Json, b: Json| json!({"db.system.name": a, "gen_ai.provider.name": b});
        assert_eq!(
            keys,
            [
                key(json!(null), json!("acme")),
                key(json!(null), json!("openai")),
                key(json!("mysql"), json!(null)),
                key(json!("postgres"), json!(null)),
            ]
        );
    })
    .await;
    server.shutdown().await.unwrap();
}

/// Both names stored in range: each name reads only its own stream, with the
/// bytes `semconv=off` gives; a counter sent under both names is not doubled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_names_stored_are_two_streams_and_nothing_is_added_up() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    send(
        &server,
        "svc",
        vec![
            delta_counter(OLD_DB, t, &[3, 4]),
            delta_counter(NEW_DB, t, &[3, 4]),
        ],
    )
    .await;
    both_places(&server, || async {
        for name in [OLD_DB, NEW_DB] {
            same_as_off(&server, name, t, "").await;
            for f in ["sum", "increase"] {
                let j = ok(
                    &server,
                    &format!("/api/v1/metrics/query?name={name}&fn={f}&{}", range(t)),
                )
                .await;
                assert_eq!(j["name"], json!(name));
                assert!(j.get("name_asked").is_none());
                assert_eq!(j["groups"][0]["values"][0], json!(7), "{name} {f}");
            }
            let j = ok(&server, &routes(name, t, "")[0]).await;
            assert!(j.get("name").is_none());
        }
    })
    .await;
    server.shutdown().await.unwrap();
}

/// A renamed metric whose unit changed is not in the table: the new name does
/// not find the old stream, on every route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_that_changed_the_unit_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    send(
        &server,
        "svc",
        vec![gauge_at("http.server.duration", "ms", t, 5, vec![])],
    )
    .await;
    both_places(&server, || async {
        for target in routes("http.server.request.duration", t, "") {
            let r = get(&server, &target).await;
            assert_eq!(r.status, 404, "{target}");
            assert_eq!(
                r.error(),
                "no metric stream named `http.server.request.duration` in range"
            );
        }
    })
    .await;
    server.shutdown().await.unwrap();
}

/// The three names of a chain (the oldest, the middle, the newest) find each
/// other through its two-way renames, and a name that is stored is read
/// exactly. The table holds no metric with two earlier names that are not a
/// chain, so "two earlier names of one name do not find each other" cannot be
/// shown on a metric today; it is checked on attribute keys in the SQL tests
/// and in the semconv crate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_names_of_a_chain_find_each_other_and_a_stored_name_is_read_exactly() {
    const OLDEST: &str = "k8s.replication_controller.available_pods";
    const MIDDLE: &str = "k8s.replicationcontroller.available_pods";
    const NEWEST: &str = "k8s.replicationcontroller.pod.available";
    let t = t0();
    for (stored, asked, found) in [
        (vec![OLDEST], MIDDLE, Some(OLDEST)),
        (vec![MIDDLE], OLDEST, Some(MIDDLE)),
        (vec![OLDEST], NEWEST, Some(OLDEST)),
        (vec![MIDDLE], NEWEST, Some(MIDDLE)),
        (vec![NEWEST], OLDEST, Some(NEWEST)),
        (vec![NEWEST], MIDDLE, Some(NEWEST)),
        (vec![OLDEST, MIDDLE], OLDEST, Some(OLDEST)),
        (vec![OLDEST, MIDDLE], MIDDLE, Some(MIDDLE)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = server(dir.path()).await;
        send(
            &server,
            "svc",
            stored
                .iter()
                .map(|n| gauge_at(n, "s", t, 1, vec![]))
                .collect(),
        )
        .await;
        both_places(&server, || async {
            for (i, target) in routes(asked, t, "").into_iter().enumerate() {
                let r = get(&server, &target).await;
                match found {
                    None => {
                        assert_eq!(r.status, 404, "{stored:?} {asked}");
                        assert_eq!(
                            r.error(),
                            format!("no metric stream named `{asked}` in range")
                        );
                    }
                    Some(n) => {
                        assert_eq!(r.status, 200, "{stored:?} {asked}");
                        // Only the query reply always has the name read.
                        if i == 1 {
                            assert_eq!(r.json()["name"], json!(n), "{stored:?} {asked}");
                        }
                    }
                }
            }
        })
        .await;
        server.shutdown().await.unwrap();
    }
}

/// An old key behind a one-way rename does not find the new key: a series
/// with only `db.collection.name` is not matched by `attr.db.cassandra.table`,
/// while the new key finds a series with only the old key. Two old keys of one
/// new key do not find each other. (No metric name is one-way in the table
/// today, so this is shown on attribute keys.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_key_behind_a_one_way_rename_does_not_find_the_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    export(
        &server,
        vec![
            resource_of(
                vec![kv("s", "A")],
                vec![gauge_at(
                    "g",
                    "1",
                    t,
                    1,
                    vec![kv("db.cassandra.table", "a")],
                )],
            ),
            resource_of(
                vec![kv("s", "B")],
                vec![gauge_at(
                    "g",
                    "1",
                    t,
                    2,
                    vec![kv("db.collection.name", "b")],
                )],
            ),
        ],
    )
    .await;
    both_places(&server, || async {
        for (filter, n) in [
            ("attr.db.collection.name=a", 1),
            ("attr.db.collection.name=b", 1),
            ("attr.db.cassandra.table=a", 1),
            ("attr.db.cassandra.table=b", 0),
            ("attr.db.mongodb.collection=a", 0),
        ] {
            let j = ok(
                &server,
                &format!("/api/v1/metrics/series?name=g&{}&{filter}", range(t)),
            )
            .await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "{filter}");
        }
    })
    .await;
    server.shutdown().await.unwrap();
}

/// A bare attribute key such as `state` is not renamed: a host metric with
/// `state=idle` is not matched by `db.client.connection.state`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_state_key_is_not_matched_by_the_connection_state_key() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    send(
        &server,
        "svc",
        vec![gauge_at(
            "system.cpu.time",
            "s",
            t,
            1,
            vec![kv("state", "idle")],
        )],
    )
    .await;
    both_places(&server, || async {
        for (filter, n) in [
            ("attr.state=idle", 1),
            ("attr.db.client.connection.state=idle", 0),
        ] {
            let j = ok(
                &server,
                &format!(
                    "/api/v1/metrics/series?name=system.cpu.time&{}&{filter}",
                    range(t)
                ),
            )
            .await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "{filter}");
        }
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=system.cpu.time&fn=count&by=db.client.connection.state&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["groups"][0]["key"], json!({"db.client.connection.state": null}));
    })
    .await;
    server.shutdown().await.unwrap();
}

/// The key asked, exactly, at the resource level wins over another name of it
/// at the point level: the answer is the one without the new rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_exact_key_at_the_resource_wins_over_another_name_at_the_point() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    export(
        &server,
        vec![resource_of(
            vec![kv("db.system", "from-resource")],
            vec![gauge_at(
                "g",
                "1",
                t,
                1,
                vec![kv("db.system.name", "from-point")],
            )],
        )],
    )
    .await;
    both_places(&server, || async {
        for (filter, n) in [
            ("attr.db.system=from-resource", 1),
            ("attr.db.system=from-point", 0),
            ("attr.db.system.name=from-point", 1),
            ("attr.db.system.name=from-resource", 0),
        ] {
            let target = format!("/api/v1/metrics/series?name=g&{}&{filter}", range(t));
            let j = ok(&server, &target).await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "{filter}");
            assert_eq!(
                raw(&server, &target).await,
                raw(&server, &format!("{target}&semconv=off")).await
            );
        }
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=g&fn=count&by=db.system&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["groups"][0]["key"], json!({"db.system": "from-resource"}));
    })
    .await;
    server.shutdown().await.unwrap();
}

/// `semconv=off` compares exactly, a bad value is 400, and an unknown name
/// gives the same error with the rule on and off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn semconv_off_is_exact_and_a_bad_value_is_400() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    send(
        &server,
        "svc",
        vec![gauge_at(
            OLD_DB,
            "1",
            t,
            1,
            vec![kv("db.system", "postgres")],
        )],
    )
    .await;
    both_places(&server, || async {
        for target in routes(NEW_DB, t, "&semconv=off") {
            let r = get(&server, &target).await;
            assert_eq!(r.status, 404, "{target}");
            assert_eq!(
                r.error(),
                format!("no metric stream named `{NEW_DB}` in range")
            );
        }
        for (on, n) in [("on", 1), ("off", 0)] {
            let j = ok(
                &server,
                &format!(
                    "/api/v1/metrics/series?name={OLD_DB}&{}&attr.db.system.name=postgres&semconv={on}",
                    range(t)
                ),
            )
            .await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "semconv={on}");
        }
        for target in routes(OLD_DB, t, "&semconv=bogus") {
            assert_eq!(bad(&server, &target).await, "`semconv` must be on or off");
        }
        for target in routes("no.such.metric", t, "") {
            let on = get(&server, &target).await;
            let off = get(&server, &format!("{target}&semconv=off")).await;
            assert_eq!(on.status, 404);
            assert_eq!(on.error(), "no metric stream named `no.such.metric` in range");
            assert_eq!((on.status, on.body), (off.status, off.body));
        }
    })
    .await;
    server.shutdown().await.unwrap();
}

/// A name with two streams of different units stays the engine's "matches 2
/// streams" error, with and without the rule, and is not retried under
/// another name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_name_is_the_same_error_with_the_rule_on() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    send(
        &server,
        "svc",
        vec![
            gauge_at(OLD_DB, "1", t, 1, vec![]),
            gauge_at(OLD_DB, "{connection}", t, 2, vec![]),
        ],
    )
    .await;
    both_places(&server, || async {
        // Asked by the stored name, and by the later name that reaches it.
        for name in [OLD_DB, NEW_DB] {
            for target in routes(name, t, "") {
                let r = get(&server, &target).await;
                assert_eq!(r.status, 400, "{target}");
                assert!(
                    r.error()
                        .starts_with(&format!("`{OLD_DB}` matches 2 streams")),
                    "{}",
                    r.error()
                );
            }
        }
        same_as_off(&server, OLD_DB, t, "").await;
        // A unit narrows it to one, and the later name then finds it.
        let j = ok(&server, &routes(NEW_DB, t, "&unit=1")[1]).await;
        assert_eq!(j["name"], json!(OLD_DB));
        assert_eq!(j["unit"], json!("1"));
    })
    .await;
    server.shutdown().await.unwrap();
}

/// The name asked is absent and more than one of its other names is stored:
/// a 400 that lists them in table order, on every route, for two earlier names
/// of one name and for two links of a chain; with only one of them stored it
/// is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn several_other_names_stored_is_an_error_that_lists_them() {
    let t = t0();
    let msg = |asked: &str, names: &str| {
        format!(
            "`{asked}` is not stored in range, and more than one of its other names is: \
             {names}; ask for one of them"
        )
    };
    for (stored, asked, listed) in [
        (
            vec![
                "k8s.replication_controller.available_pods",
                "k8s.replicationcontroller.available_pods",
            ],
            "k8s.replicationcontroller.pod.available",
            "`k8s.replicationcontroller.available_pods`, `k8s.replication_controller.available_pods`",
        ),
        // The middle name of a chain of three (publish.messages, then
        // published.messages, then sent.messages), with its later and its
        // earlier name stored.
        (
            vec![
                "messaging.client.sent.messages",
                "messaging.publish.messages",
            ],
            "messaging.client.published.messages",
            "`messaging.client.sent.messages`, `messaging.publish.messages`",
        ),
        // The current name of the chain, with both earlier names stored.
        (
            vec![
                "messaging.client.published.messages",
                "messaging.publish.messages",
            ],
            "messaging.client.sent.messages",
            "`messaging.client.published.messages`, `messaging.publish.messages`",
        ),
        // The oldest name, with both later names stored: the current name
        // first.
        (
            vec![
                "messaging.client.published.messages",
                "messaging.client.sent.messages",
            ],
            "messaging.publish.messages",
            "`messaging.client.sent.messages`, `messaging.client.published.messages`",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = server(dir.path()).await;
        send(
            &server,
            "svc",
            stored
                .iter()
                .map(|n| gauge_at(n, "s", t, 1, vec![]))
                .collect(),
        )
        .await;
        both_places(&server, || async {
            for target in routes(asked, t, "") {
                let r = get(&server, &target).await;
                assert_eq!(r.status, 400, "{target}");
                assert_eq!(r.error(), msg(asked, listed), "{target}");
            }
            // The off switch and a name that is stored are not affected.
            same_as_off(&server, stored[0], t, "").await;
            for target in routes(asked, t, "&semconv=off") {
                assert_eq!(get(&server, &target).await.status, 404);
            }
        })
        .await;
        server.shutdown().await.unwrap();
    }
}

/// The fallback with `by=` and an `attr.` filter: the probe leaves the query's
/// groups alone, so the groups, the keys and the values are those of the
/// stored name asked directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fallback_leaves_the_groups_of_a_query_right() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let attr = |k: &str, v: &str| vec![kv(k, v), kv("zone", "z1")];
    send(
        &server,
        "svc",
        vec![gauge(
            OLD_DB,
            "{connection}",
            vec![
                int_point(t + 10 * S, 0, 1, attr("db.system", "postgres")),
                int_point(t + 10 * S, 0, 2, attr("db.system", "mysql")),
                int_point(
                    t + 10 * S,
                    0,
                    4,
                    vec![kv("db.system", "mysql"), kv("zone", "z2")],
                ),
            ],
        )],
    )
    .await;
    both_places(&server, || async {
        let q = |name: &str| {
            format!(
                "/api/v1/metrics/query?name={name}&fn=last&by=db.system.name&attr.zone=z1&{}",
                range(t)
            )
        };
        let via = ok(&server, &q(NEW_DB)).await;
        let direct = ok(&server, &q(OLD_DB)).await;
        assert_eq!(via["name_asked"], json!(NEW_DB));
        assert_eq!(via["groups"], direct["groups"]);
        let values: Vec<(Json, Json)> = via["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| (g["key"]["db.system.name"].clone(), g["values"][0].clone()))
            .collect();
        assert_eq!(
            values,
            [(json!("mysql"), json!(2)), (json!("postgres"), json!(1))]
        );
    })
    .await;
    server.shutdown().await.unwrap();
}
