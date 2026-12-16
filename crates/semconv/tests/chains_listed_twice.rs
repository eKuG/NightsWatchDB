//! Upstream lists the oldest name of a chain a second time, straight to the
//! newest name: schema 1.27.0 has `messaging.kafka.message.offset:
//! messaging.kafka.offset`, and 1.45.0 has both
//! `messaging.kafka.message.offset: kafka.offset` and
//! `messaging.kafka.offset: kafka.offset`. The three names are one chain, not
//! two old names of one new name. The same holds for `rpc.status_code`
//! (1.39.0, 1.45.0), `db.client.connection.limit` (1.26.0, 1.45.0) and
//! `k8s.replicationcontroller.pod.available` (1.31.0, 1.38.0).

use nwdb_semconv::{attr_names, metric_names};

type Lookup = fn(&str) -> Option<&'static [&'static str]>;

fn names(f: Lookup, n: &str) -> Vec<&'static str> {
    f(n).map(<[_]>::to_vec).unwrap_or_default()
}

/// A middle name of a chain finds the newest name of the chain.
#[test]
fn a_middle_name_of_a_chain_finds_the_newest_name() {
    let cases: [(Lookup, &str, &str); 5] = [
        (attr_names, "messaging.kafka.offset", "kafka.offset"),
        (attr_names, "rpc.response.status_code", "rpc.status_code"),
        (
            metric_names,
            "db.client.connection.max",
            "db.client.connection.limit",
        ),
        (
            metric_names,
            "k8s.replicationcontroller.available_pods",
            "k8s.replicationcontroller.pod.available",
        ),
        (
            metric_names,
            "k8s.replicationcontroller.desired_pods",
            "k8s.replicationcontroller.pod.desired",
        ),
    ];
    let mut wrong = Vec::new();
    for (f, middle, newest) in cases {
        let list = names(f, middle);
        if !list.contains(&newest) {
            wrong.push(format!("{middle} lists {list:?}, not {newest}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The newest name lists the newer of two earlier names first, so that a
/// reader that takes the first name with a value takes the newest one.
#[test]
fn the_newest_name_lists_the_newer_earlier_name_first() {
    let cases: [(Lookup, &str, &str, &str); 3] = [
        (
            attr_names,
            "kafka.offset",
            "messaging.kafka.offset",
            "messaging.kafka.message.offset",
        ),
        (
            attr_names,
            "rpc.status_code",
            "rpc.response.status_code",
            "rpc.connect_rpc.error_code",
        ),
        (
            metric_names,
            "k8s.replicationcontroller.pod.available",
            "k8s.replicationcontroller.available_pods",
            "k8s.replication_controller.available_pods",
        ),
    ];
    let mut wrong = Vec::new();
    for (f, newest, newer, older) in cases {
        let list = names(f, newest);
        let at = |n: &str| list.iter().position(|x| *x == n);
        if at(newer) > at(older) {
            wrong.push(format!("{newest} lists {list:?}: {older} before {newer}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
