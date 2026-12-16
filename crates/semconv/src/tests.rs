use super::*;
use crate::table::{ATTR_TABLE, METRIC_TABLE};

type Excluded = &'static [(&'static str, &'static str, &'static str)];

const REASONS: [&str; 10] = [
    "conditional",
    "template",
    "reused",
    "superseded",
    "unconfirmed",
    "conflict",
    "type",
    "unit",
    "instrument",
    "override",
];

type NamesFn = fn(&str) -> Option<&'static [&'static str]>;
type CurrentFn = fn(&str) -> &str;
type Kind = (&'static str, super::Table, NamesFn, CurrentFn, Excluded);

fn kinds() -> [Kind; 2] {
    [
        (
            "attributes",
            ATTR_TABLE,
            attr_names,
            current_attr,
            EXCLUDED_ATTRS,
        ),
        (
            "metrics",
            METRIC_TABLE,
            metric_names,
            current_metric,
            EXCLUDED_METRICS,
        ),
    ]
}

// The tables are filled and the version is the tag the file was made from.
#[test]
fn version_is_the_pinned_tag_and_tables_are_filled() {
    assert_eq!(VERSION, "1.46.0");
    for (kind, table, ..) in kinds() {
        assert!(table.len() > 50, "{kind}");
    }
}

// The table is sorted by name with no name twice, so binary search is sound.
#[test]
fn table_names_are_sorted_and_unique() {
    for (kind, table, ..) in kinds() {
        assert!(table.windows(2).all(|w| w[0].0 < w[1].0), "{kind}");
    }
}

// Each slice starts with its own name and has no repeats. A name that is its
// own current name lists its earlier names after it. Every name of a list has the same current name as the name asked.
#[test]
fn each_slice_starts_with_its_name_and_has_no_repeats() {
    for (kind, table, _, current_of, _) in kinds() {
        for (name, current, names) in table {
            assert_eq!(names[0], *name, "{kind}");
            let mut sorted = names.to_vec();
            sorted.sort();
            sorted.dedup();
            assert_eq!(sorted.len(), names.len(), "{kind}: {name}");
            if name == current {
                assert!(names.len() >= 2, "{kind}: {name}");
            }
            for m in *names {
                assert_eq!(current_of(m), *current, "{kind}: {m} in the list of {name}");
            }
            assert_eq!(current_of(name), *current, "{kind}");
        }
    }
}

// The current name lists every earlier name: for every name n, n is in the
// list of its current name. A name whose list is only itself still has an
// entry, because its current name differs from it.
#[test]
fn the_current_name_lists_every_earlier_name() {
    for (kind, table, names_of, ..) in kinds() {
        for (name, current, names) in table {
            let list =
                names_of(current).unwrap_or_else(|| panic!("{kind}: {current} has no entry"));
            assert_eq!(list[0], *current, "{kind}");
            assert!(
                list.contains(name),
                "{kind}: {name} not in the list of {current}"
            );
            if names.len() == 1 {
                assert_ne!(name, current, "{kind}: {name} has an entry of nothing");
            }
        }
    }
}

// The relation is not symmetric: some name lists a name that does not list it
// back (an earlier name behind a one-way rename), and some pairs do list each
// other (a two-way rename).
#[test]
fn some_pairs_of_names_match_in_one_direction_only_and_some_in_both() {
    let mut one_way = 0;
    let mut both = 0;
    for (name, _, names) in ATTR_TABLE {
        for m in *names {
            if m == name {
                continue;
            }
            if attr_names(m).is_some_and(|l| l.contains(name)) {
                both += 1;
            } else {
                one_way += 1;
            }
        }
    }
    assert!(one_way > 0 && both > 0, "{one_way} {both}");
}

// A name in no rename has no list and is its own current name; lookups are
// exact (case and spelling).
#[test]
fn unknown_names_are_only_themselves() {
    for name in ["", "my.own.key", "HTTP.METHOD", "http.method ", "http"] {
        assert_eq!(attr_names(name), None, "{name:?}");
        assert_eq!(current_attr(name), name);
        assert_eq!(metric_names(name), None, "{name:?}");
        assert_eq!(current_metric(name), name);
    }
}

// The lists of left-out renames are sorted (old, new, reason) with no repeats,
// use only the eight reasons, and never name a pair the table holds (except the undone half of a reverted rename).
#[test]
fn excluded_lists_are_sorted_and_use_known_reasons() {
    for (kind, _, names_of, _, excluded) in kinds() {
        assert!(excluded.windows(2).all(|w| w[0] < w[1]), "{kind}");
        for (old, new, reason) in excluded {
            assert_ne!(old, new);
            assert!(REASONS.contains(reason), "{kind}: {old} {reason}");
            // a reused old name is the undone half of a reverted rename, so
            // the two names are the same through the later rename
            if *reason == "reused" {
                continue;
            }
            if let Some(list) = names_of(old) {
                assert!(
                    !list.contains(new),
                    "{kind}: {old} -> {new} is both in the table and left out"
                );
            }
        }
    }
}

fn names(f: fn(&str) -> Option<&'static [&'static str]>, key: &str) -> Vec<&'static str> {
    f(key)
        .unwrap_or_else(|| panic!("{key} is not in the table"))
        .to_vec()
}

// Renames that the HTTP, database, GenAI and user conventions made and that
// stay two-way, each one checked against the schema file or the registry of
// the pinned tag: the two names list each other.
#[test]
fn well_known_two_way_renames_list_each_other() {
    for (old, new) in [
        ("http.method", "http.request.method"),
        ("http.status_code", "http.response.status_code"),
        ("http.url", "url.full"),
        ("db.statement", "db.query.text"),
        ("db.system", "db.system.name"),
        ("gen_ai.system", "gen_ai.provider.name"),
        ("gen_ai.usage.prompt_tokens", "gen_ai.usage.input_tokens"),
        (
            "gen_ai.usage.completion_tokens",
            "gen_ai.usage.output_tokens",
        ),
        (
            "gen_ai.usage.cache_creation.input_tokens",
            "gen_ai.usage.cache_write.input_tokens",
        ),
    ] {
        assert_eq!(names(attr_names, old), [old, new], "{old}");
        assert_eq!(names(attr_names, new), [new, old], "{new}");
        assert_eq!(current_attr(old), new);
        assert_eq!(current_attr(new), new);
    }
}

// The hand-added GenAI metric renames are two-way.
#[test]
fn hand_added_genai_metric_renames_list_each_other() {
    for chunk in ["time_to_first_chunk", "time_per_output_chunk"] {
        let old = format!("gen_ai.client.operation.{chunk}");
        let new = format!("gen_ai.client.inference.{chunk}");
        assert_eq!(names(metric_names, &old), [old.as_str(), new.as_str()]);
        assert_eq!(names(metric_names, &new), [new.as_str(), old.as_str()]);
    }
}

// db.cassandra.keyspace was renamed to db.name and db.name to db.namespace.
// db.name is a rename of every database system, so db.name to db.namespace is
// two-way (an `=` line); db.cassandra.keyspace and db.hbase.namespace are
// specific to one system, so their renames to db.name are one-way. The
// current name lists every earlier name, nearest first: the two names one
// rename away (db.elasticsearch.cluster.name, db.name, a tie in byte order),
// then the two that are two renames away (db.cassandra.keyspace,
// db.hbase.namespace, a tie in byte order); db.name lists db.namespace and its
// two earlier names; db.cassandra.keyspace lists only itself though its
// current name is db.namespace.
#[test]
fn specific_database_names_are_found_by_the_generic_name_and_not_the_reverse() {
    assert_eq!(
        names(attr_names, "db.namespace"),
        [
            "db.namespace",
            "db.elasticsearch.cluster.name",
            "db.name",
            "db.cassandra.keyspace",
            "db.hbase.namespace"
        ]
    );
    assert_eq!(
        names(attr_names, "db.name"),
        [
            "db.name",
            "db.namespace",
            "db.cassandra.keyspace",
            "db.hbase.namespace"
        ]
    );
    assert_eq!(
        names(attr_names, "db.cassandra.keyspace"),
        ["db.cassandra.keyspace"]
    );
    assert_eq!(current_attr("db.cassandra.keyspace"), "db.namespace");
    assert_eq!(
        names(attr_names, "db.hbase.namespace"),
        ["db.hbase.namespace"]
    );
    assert_eq!(
        names(attr_names, "db.elasticsearch.cluster.name"),
        ["db.elasticsearch.cluster.name"]
    );
}

// net.host.name was renamed to server.address, and so were other names:
// server.address lists net.host.name (an earlier name) but net.host.name lists
// only itself, since on a client span server.address is the remote host.
#[test]
fn a_generic_new_name_lists_the_old_one_but_not_the_reverse() {
    assert_eq!(names(attr_names, "net.host.name"), ["net.host.name"]);
    assert_eq!(current_attr("net.host.name"), "server.address");
    assert!(names(attr_names, "server.address").contains(&"net.host.name"));
    assert_eq!(names(attr_names, "net.host.port"), ["net.host.port"]);
    assert!(names(attr_names, "server.port").contains(&"net.host.port"));
}

// faas.execution was renamed to faas.invocation_id and that to
// faas.invocation.id: a chain of three, two-way all along. The first lists the
// later names, current-most first; the last lists both earlier names.
#[test]
fn chain_of_three_two_way_names_lists_every_name_both_ways() {
    assert_eq!(
        names(attr_names, "faas.execution"),
        ["faas.execution", "faas.invocation.id", "faas.invocation_id"]
    );
    assert_eq!(
        names(attr_names, "faas.invocation_id"),
        ["faas.invocation_id", "faas.invocation.id", "faas.execution"]
    );
    assert_eq!(
        names(attr_names, "faas.invocation.id"),
        ["faas.invocation.id", "faas.invocation_id", "faas.execution"]
    );
}

// db.cassandra.table and db.mongodb.collection were both renamed to
// db.collection.name. The new name lists them; neither lists the other or
// the new name.
#[test]
fn two_old_names_with_one_new_name_list_only_themselves() {
    assert_eq!(
        names(attr_names, "db.cassandra.table"),
        ["db.cassandra.table"]
    );
    assert_eq!(
        names(attr_names, "db.mongodb.collection"),
        ["db.mongodb.collection"]
    );
    let new = names(attr_names, "db.collection.name");
    assert!(new.contains(&"db.cassandra.table") && new.contains(&"db.mongodb.collection"));
    assert_eq!(current_attr("db.cassandra.table"), "db.collection.name");
}

// A GenAI provider-specific name is one-way to the generic name.
#[test]
fn hand_added_provider_specific_name_is_one_way() {
    assert_eq!(
        names(attr_names, "gen_ai.openai.request.seed"),
        ["gen_ai.openai.request.seed"]
    );
    assert!(names(attr_names, "gen_ai.request.seed").contains(&"gen_ai.openai.request.seed"));
}

// Metric renames: the cpu metrics that were renamed to system.cpu.* and back
// follow the later rename and are two-way. The two Kubernetes controller names
// form a chain (replication_controller to replicationcontroller to the new
// name; upstream also lists the oldest name straight to the newest, which adds
// nothing), two-way all along, each name listing the others. No metric in the
// table has two earlier names that are not a chain, so no metric rename is
// one-way.
#[test]
fn metric_renames_are_chains_and_two_way() {
    assert_eq!(
        names(metric_names, "cpu.time"),
        ["cpu.time", "system.cpu.time"]
    );
    assert_eq!(current_metric("cpu.time"), "system.cpu.time");
    assert!(EXCLUDED_METRICS.contains(&("system.cpu.time", "cpu.time", "reused")));
    let oldest = "k8s.replication_controller.available_pods";
    let middle = "k8s.replicationcontroller.available_pods";
    let new = "k8s.replicationcontroller.pod.available";
    assert_eq!(names(metric_names, oldest), [oldest, new, middle]);
    assert_eq!(names(metric_names, middle), [middle, new, oldest]);
    assert_eq!(names(metric_names, new), [new, middle, oldest]);
    assert_eq!(current_metric(oldest), new);
    // Every metric name lists every other name of its chain: the relation is
    // symmetric for metrics.
    for (name, _, list) in METRIC_TABLE {
        for m in *list {
            assert!(
                metric_names(m).is_some_and(|l| l.contains(name)),
                "{name} is in the list of {m} only one way"
            );
        }
    }
}

// Upstream lists the oldest name of a chain again, straight to the newest.
// The chain stays and nothing is one-way: messaging.kafka.message.offset,
// messaging.kafka.offset and kafka.offset find each other, the newer earlier
// name first; rpc.connect_rpc.error_code is one-way to the generic
// rpc.response.status_code (a line of the overrides file).
#[test]
fn a_chain_listed_twice_upstream_is_one_chain() {
    assert_eq!(
        names(attr_names, "messaging.kafka.message.offset"),
        [
            "messaging.kafka.message.offset",
            "kafka.offset",
            "messaging.kafka.offset"
        ]
    );
    assert_eq!(
        names(attr_names, "kafka.offset"),
        [
            "kafka.offset",
            "messaging.kafka.offset",
            "messaging.kafka.message.offset"
        ]
    );
    assert_eq!(
        names(attr_names, "rpc.connect_rpc.error_code"),
        ["rpc.connect_rpc.error_code"]
    );
    assert_eq!(
        names(attr_names, "rpc.response.status_code"),
        [
            "rpc.response.status_code",
            "rpc.status_code",
            "rpc.connect_rpc.error_code"
        ]
    );
    assert_eq!(
        names(attr_names, "telemetry.auto.version"),
        ["telemetry.auto.version"]
    );
    assert!(names(attr_names, "telemetry.distro.version").contains(&"telemetry.auto.version"));
}

// Renames that must not be read as plain renames stay out of the table, each
// with the reason it is left out: a duration whose unit changed, bare words
// that hold for named metrics only, a moved attribute, a folded value, values
// that go to several attributes or have no replacement, merges, a split, a
// name that is live again with another meaning, a typo in the schema file.
#[test]
fn renames_that_are_not_plain_stay_out_with_their_reason() {
    assert_eq!(metric_names("http.server.duration"), None);
    assert_eq!(metric_names("http.server.request.duration"), None);
    assert!(EXCLUDED_METRICS.contains(&(
        "http.server.duration",
        "http.server.request.duration",
        "unit"
    )));
    for name in [
        "state",
        "type",
        "direction",
        "pool.name",
        "enduser.id",
        "enduser.role",
        "code.function",
        "message.id",
        "message.type",
        "net.sock.peer.name",
        "http.request_content_length",
        "http.request_content_length_uncompressed",
        "http.response_content_length_uncompressed",
        "io.state",
    ] {
        assert_eq!(attr_names(name), None, "{name}");
        assert_eq!(current_attr(name), name);
        assert!(
            EXCLUDED_ATTRS.iter().any(|e| e.0 == name),
            "{name} is not listed as left out"
        );
    }
    for name in [
        "v8js.memory.heap.limit",
        "messaging.publish.duration",
        "messaging.receive.duration",
        "messaging.receive.messages",
        "messaging.process.messages",
        "k8s.container.cpu.limit",
        "k8s.container.cpu.request",
        "k8s.container.memory.limit",
        "k8s.container.memory.request",
    ] {
        assert_eq!(metric_names(name), None, "{name}");
        assert!(
            EXCLUDED_METRICS
                .iter()
                .any(|e| e.0 == name && e.2 == "override"),
            "{name} is not listed as removed by an override"
        );
    }
    let has = |old, new, reason| EXCLUDED_ATTRS.contains(&(old, new, reason));
    assert!(has("state", "system.cpu.state", "conditional"));
    assert!(has("state", "db.client.connection.state", "conditional"));
    assert!(has("enduser.id", "user.id", "unconfirmed"));
    assert!(has("code.function", "code.function.name", "unconfirmed"));
    assert!(has("net.host.ip", "net.sock.host.addr", "conflict"));
    assert!(has("io.state", "ios.app.state", "override"));
    assert!(has(
        "feature_flag.evaluation.error.message",
        "error.message",
        "superseded"
    ));
}

// The otel SDK metrics whose instrument changed (an up-down counter that
// became a counter) are left out.
#[test]
fn a_metric_whose_instrument_changed_is_left_out() {
    assert_eq!(metric_names("otel.sdk.exporter.span.exported.count"), None);
    assert!(EXCLUDED_METRICS.contains(&(
        "otel.sdk.exporter.span.exported.count",
        "otel.sdk.exporter.span.exported",
        "instrument"
    )));
}

// A rename of the latest version is read as the new name of the same
// attribute: feature_flag.evaluation.error.message ends at
// feature_flag.error.message.
#[test]
fn newest_schema_version_decides_the_target() {
    assert_eq!(
        current_attr("feature_flag.evaluation.error.message"),
        "feature_flag.error.message"
    );
}
