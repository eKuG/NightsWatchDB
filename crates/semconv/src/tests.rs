use super::*;
use crate::table::{ATTR_TABLE, METRIC_TABLE};

type Excluded = &'static [(&'static str, &'static str, &'static str)];

const REASONS: [&str; 8] = [
    "conditional",
    "template",
    "reused",
    "superseded",
    "unconfirmed",
    "conflict",
    "unit",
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

// Each slice starts with its own name, has no repeats, and holds at least one
// other name. After the name come its later names, ending with the current
// name first and the nearest last, then its earlier names in ascending byte
// order; the current name sits right after the name unless the name is the
// current one.
#[test]
fn each_slice_starts_with_its_name_and_has_no_repeats() {
    for (kind, table, ..) in kinds() {
        for (name, current, names) in table {
            assert_eq!(names[0], *name, "{kind}");
            assert!(names.len() >= 2, "{kind}: {name}");
            let mut sorted = names.to_vec();
            sorted.sort();
            sorted.dedup();
            assert_eq!(sorted.len(), names.len(), "{kind}: {name}");
            if name == current {
                // the earlier names follow, ascending
                assert!(names[1..].windows(2).all(|w| w[0] < w[1]), "{kind}: {name}");
            } else {
                assert_eq!(names[1], *current, "{kind}: {name}");
            }
        }
    }
}

// "The same" is symmetric: for every name n and every m in its list, n is in
// the list of m; and every name in a list has an entry of its own.
#[test]
fn being_the_same_name_is_symmetric() {
    for (kind, table, names_of, ..) in kinds() {
        for (name, _, names) in table {
            for m in *names {
                let back = names_of(m).unwrap_or_else(|| panic!("{kind}: {m} has no entry"));
                assert!(back.contains(name), "{kind}: {name} not in the list of {m}");
            }
        }
    }
}

// A name and all its later names have the same current name, and the current
// name is a name whose own current name is itself.
#[test]
fn a_name_and_its_later_names_share_the_current_name() {
    for (kind, table, names_of, current_of, _) in kinds() {
        for (name, current, names) in table {
            assert_eq!(current_of(name), *current, "{kind}");
            assert_eq!(current_of(current), *current, "{kind}: {current}");
            // the names between the name and the current one share it
            let at = names.iter().position(|n| n == current).unwrap();
            for later in &names[..=at] {
                assert_eq!(current_of(later), *current, "{kind}: {later}");
            }
            assert!(names_of(current).is_some(), "{kind}");
        }
    }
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

// Renames that the HTTP, database, GenAI and user conventions made, each one
// checked against the schema file or the registry of the pinned tag, in both
// directions.
#[test]
fn well_known_renames_hold_in_both_directions() {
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
    ] {
        assert_eq!(names(attr_names, old), [old, new], "{old}");
        assert_eq!(names(attr_names, new), [new, old], "{new}");
        assert_eq!(current_attr(old), new);
        assert_eq!(current_attr(new), new);
    }
}

// The GenAI rename after 1.46 that is added by hand: both directions.
#[test]
fn hand_added_genai_attribute_rename_holds_in_both_directions() {
    let old = "gen_ai.usage.cache_creation.input_tokens";
    let new = "gen_ai.usage.cache_write.input_tokens";
    assert_eq!(names(attr_names, old), [old, new]);
    assert_eq!(names(attr_names, new), [new, old]);
    assert_eq!(current_attr(old), new);
}

// The hand-added GenAI metric renames hold, with the old name first in its
// own list and the new name first in its own.
#[test]
fn hand_added_genai_metric_renames_hold() {
    for chunk in ["time_to_first_chunk", "time_per_output_chunk"] {
        let old = format!("gen_ai.client.operation.{chunk}");
        let new = format!("gen_ai.client.inference.{chunk}");
        assert_eq!(names(metric_names, &old), [old.as_str(), new.as_str()]);
        assert_eq!(names(metric_names, &new), [new.as_str(), old.as_str()]);
    }
}

// db.cassandra.keyspace was renamed to db.name and db.name to db.namespace: a
// chain of three. The ends are the same name; the list of the first holds the
// later names, current first; the list of the last holds all earlier names.
#[test]
fn chain_of_three_names_makes_its_ends_the_same_name() {
    assert_eq!(
        names(attr_names, "db.cassandra.keyspace"),
        ["db.cassandra.keyspace", "db.namespace", "db.name"]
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
    assert_eq!(current_attr("db.cassandra.keyspace"), "db.namespace");
    assert!(names(attr_names, "db.namespace").contains(&"db.cassandra.keyspace"));
}

// db.cassandra.table and db.mongodb.collection were both renamed to
// db.collection.name. Each is the same as the new name, and they are not the
// same as each other.
#[test]
fn two_old_names_with_one_new_name_are_not_each_others_names() {
    let a = names(attr_names, "db.cassandra.table");
    let b = names(attr_names, "db.mongodb.collection");
    assert_eq!(a, ["db.cassandra.table", "db.collection.name"]);
    assert_eq!(b, ["db.mongodb.collection", "db.collection.name"]);
    assert!(!a.contains(&"db.mongodb.collection"));
    assert!(!b.contains(&"db.cassandra.table"));
    let new = names(attr_names, "db.collection.name");
    assert!(new.contains(&"db.cassandra.table") && new.contains(&"db.mongodb.collection"));
}

// The metric rename whose unit did not change is in the table; the cpu
// metrics that were renamed to system.cpu.* and back follow the later rename.
#[test]
fn metric_renames_with_the_same_unit_are_in_the_table() {
    assert_eq!(
        names(metric_names, "cpu.time"),
        ["cpu.time", "system.cpu.time"]
    );
    assert_eq!(current_metric("cpu.time"), "system.cpu.time");
    assert!(EXCLUDED_METRICS.contains(&("system.cpu.time", "cpu.time", "reused")));
}

// Renames that must not be read as plain renames stay out of the table, each
// with the reason it is left out: a duration whose unit changed, bare words
// that hold for named metrics only, a moved attribute, a folded value, values
// that go to several attributes or have no replacement.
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
        "code.function",
        "message.id",
        "message.type",
        "net.sock.peer.name",
        "http.request_content_length",
    ] {
        assert_eq!(attr_names(name), None, "{name}");
        assert_eq!(current_attr(name), name);
        assert!(
            EXCLUDED_ATTRS.iter().any(|e| e.0 == name),
            "{name} is not listed as left out"
        );
    }
    let has = |old, new, reason| EXCLUDED_ATTRS.contains(&(old, new, reason));
    assert!(has("state", "system.cpu.state", "conditional"));
    assert!(has("state", "db.client.connection.state", "conditional"));
    assert!(has("enduser.id", "user.id", "unconfirmed"));
    assert!(has("code.function", "code.function.name", "unconfirmed"));
    assert!(has("net.host.ip", "net.sock.host.addr", "conflict"));
    assert!(has(
        "feature_flag.evaluation.error.message",
        "error.message",
        "superseded"
    ));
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
