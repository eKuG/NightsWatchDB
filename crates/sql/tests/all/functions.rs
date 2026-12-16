//! `attr(json_text, key)`.

use crate::support::*;

/// `attr` of a JSON text given as a SQL literal.
async fn attr(json: &str, key: &str) -> Option<String> {
    let (sql, _) = product_engine();
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    scalar(&sql, &format!("SELECT attr({}, {})", lit(json), lit(key))).await
}

#[tokio::test]
async fn strings_come_back_without_quotes_and_unescaped() {
    assert_eq!(attr(r#"{"a":"x"}"#, "a").await.as_deref(), Some("x"));
    assert_eq!(
        attr(r#"{"a":"x\"y\\zé\n"}"#, "a").await.as_deref(),
        Some("x\"y\\z\u{e9}\n")
    );
    assert_eq!(attr(r#"{"a":""}"#, "a").await.as_deref(), Some(""));
    assert_eq!(
        attr(r#"{"":"empty key"}"#, "").await.as_deref(),
        Some("empty key")
    );
    assert_eq!(attr(r#"{"a b":"v"}"#, "a b").await.as_deref(), Some("v"));
    assert_eq!(attr(r#"{"hé":"v"}"#, "h\u{e9}").await.as_deref(), Some("v"));
}

#[tokio::test]
async fn other_values_come_back_as_json_text() {
    for (json, want) in [
        (r#"{"a":2}"#, "2"),
        (r#"{"a":-1.50}"#, "-1.50"),
        (r#"{"a":1e3}"#, "1e3"),
        (r#"{"a":true}"#, "true"),
        (r#"{"a":false}"#, "false"),
        (r#"{"a":null}"#, "null"),
        (r#"{"a":{"b":1}}"#, r#"{"b":1}"#),
        (r#"{"a":[1,"x",null]}"#, r#"[1,"x",null]"#),
        (r#"{ "a" : 7 , "b" : 8 }"#, "7"),
    ] {
        assert_eq!(attr(json, "a").await.as_deref(), Some(want), "{json}");
    }
}

#[tokio::test]
async fn only_top_level_keys_count() {
    let j = r#"{"outer":{"k":"inner"},"list":[{"k":"in list"}],"s":"{\"k\":\"in string\"}"}"#;
    assert_eq!(attr(j, "k").await, None);
    assert_eq!(attr(j, "outer").await.as_deref(), Some(r#"{"k":"inner"}"#));
    assert_eq!(attr(j, "s").await.as_deref(), Some(r#"{"k":"in string"}"#));
}

#[tokio::test]
async fn the_last_of_equal_keys_wins() {
    assert_eq!(
        attr(r#"{"k":"first","k":"last"}"#, "k").await.as_deref(),
        Some("last")
    );
    assert_eq!(
        attr(r#"{"k":"a","j":1,"k":"b","k":"c"}"#, "k")
            .await
            .as_deref(),
        Some("c")
    );
    assert_eq!(
        attr(r#"{"k":1,"k":"two"}"#, "k").await.as_deref(),
        Some("two")
    );
    assert_eq!(
        attr(r#"{"k":"one","k":2}"#, "k").await.as_deref(),
        Some("2")
    );
    assert_eq!(
        attr(r#"{"k":"x","k":null}"#, "k").await.as_deref(),
        Some("null")
    );
    // A duplicate inside a nested object is not a duplicate of the top level.
    assert_eq!(
        attr(r#"{"k":"top","n":{"k":"nested","k":"nested2"}}"#, "k")
            .await
            .as_deref(),
        Some("top")
    );
    // Equal after unescaping.
    assert_eq!(
        attr(r#"{"a":"1","a":"2"}"#, "a").await.as_deref(),
        Some("2")
    );
}

#[tokio::test]
async fn absent_keys_and_text_that_is_not_an_object_are_null() {
    assert_eq!(attr(r#"{"a":1}"#, "b").await, None);
    assert_eq!(attr(r#"{"a":1}"#, "A").await, None);
    assert_eq!(attr("{}", "a").await, None);
    for json in [
        "[1,2]",
        r#"[{"a":1}]"#,
        r#""a""#,
        "42",
        "true",
        "null",
        "not json",
        "",
        "   ",
        "{",
        r#"{"a":1"#,
        r#"{"a":1} x"#,
        r#"{'a':1}"#,
    ] {
        assert_eq!(attr(json, "a").await, None, "{json:?}");
    }
}

#[tokio::test]
async fn null_input_gives_null() {
    let (sql, _) = product_engine();
    assert_eq!(scalar(&sql, "SELECT attr(NULL, 'a')").await, None);
    assert_eq!(scalar(&sql, "SELECT attr('{\"a\":1}', NULL)").await, None);
    assert_eq!(scalar(&sql, "SELECT attr(NULL, NULL)").await, None);
    assert_eq!(
        scalar(
            &sql,
            "SELECT attr(parent_span_id, 'a') FROM spans WHERE parent_span_id IS NULL"
        )
        .await,
        None
    );
}

#[tokio::test]
async fn large_input() {
    // One 6 MB string value.
    let big = "x".repeat(6 << 20);
    let json = format!(r#"{{"a":"{big}","b":1}}"#);
    let got = attr(&json, "a").await.unwrap();
    assert_eq!(got.len(), big.len());
    assert_eq!(attr(&json, "b").await.as_deref(), Some("1"));
    // Many keys, the wanted one duplicated at both ends.
    let mut json = String::from(r#"{"k":"first""#);
    for i in 0..100_000 {
        json.push_str(&format!(r#","key{i}":{i}"#));
    }
    json.push_str(r#","k":"last"}"#);
    assert_eq!(attr(&json, "k").await.as_deref(), Some("last"));
    assert_eq!(attr(&json, "key99999").await.as_deref(), Some("99999"));
    // Deep nesting inside a value does not matter to the top level.
    let deep = format!(
        r#"{{"a":{}1{},"b":"ok"}}"#,
        "[".repeat(100),
        "]".repeat(100)
    );
    assert_eq!(attr(&deep, "b").await.as_deref(), Some("ok"));
}

#[tokio::test]
async fn over_a_column() {
    let (sql, _) = product_engine();
    assert_eq!(
        column(&sql, "SELECT attr(attrs, 'k') FROM spans ORDER BY 1").await,
        vec!["v0", "v1", "v2"]
    );
    assert_eq!(
        column(
            &sql,
            "SELECT attr(attrs, 'n') FROM spans WHERE attr(attrs, 'k') = 'v2'"
        )
        .await,
        vec!["2"]
    );
    assert_eq!(
        column(
            &sql,
            "SELECT count(*)::text FROM logs WHERE attr(resource, 'missing') IS NULL"
        )
        .await,
        vec!["3"]
    );
}

// ---- names that mean the same thing (semantic-convention renames) ----

/// A function of two text arguments given as SQL literals.
async fn call2(f: &str, json: &str, key: &str) -> Option<String> {
    let (sql, _) = product_engine();
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    scalar(&sql, &format!("SELECT {f}({}, {})", lit(json), lit(key))).await
}

/// `canonical_attr` or `canonical_metric` of a text, or of NULL.
async fn canonical(f: &str, text: Option<&str>) -> Option<String> {
    let (sql, _) = product_engine();
    let arg = text.map_or("NULL".to_string(), |t| format!("'{t}'"));
    scalar(&sql, &format!("SELECT {f}({arg})")).await
}

// An older name stored and the newer asked, and the reverse, for renames of three groups.
#[tokio::test]
async fn attr_finds_a_renamed_key_in_both_directions() {
    for (old, new) in [
        ("http.method", "http.request.method"),
        ("db.statement", "db.query.text"),
        ("gen_ai.system", "gen_ai.provider.name"),
    ] {
        assert_eq!(
            attr(&format!(r#"{{"{old}":"v"}}"#), new).await.as_deref(),
            Some("v"),
            "{old} stored, {new} asked"
        );
        assert_eq!(
            attr(&format!(r#"{{"{new}":"v"}}"#), old).await.as_deref(),
            Some("v"),
            "{new} stored, {old} asked"
        );
    }
}

// With both names on one row the key asked wins, whichever it is.
#[tokio::test]
async fn the_key_asked_wins_when_both_names_are_present() {
    let j = r#"{"http.method":"old","http.request.method":"new"}"#;
    assert_eq!(attr(j, "http.method").await.as_deref(), Some("old"));
    assert_eq!(attr(j, "http.request.method").await.as_deref(), Some("new"));
    // A key present with a JSON null is present: it is not skipped.
    let j = r#"{"http.method":null,"http.request.method":"new"}"#;
    assert_eq!(attr(j, "http.method").await.as_deref(), Some("null"));
}

// A chain of three names: each finds the other two.
#[tokio::test]
async fn a_chain_of_three_names_finds_each_other() {
    let names = ["faas.execution", "faas.invocation_id", "faas.invocation.id"];
    for stored in names {
        for asked in names {
            assert_eq!(
                attr(&format!(r#"{{"{stored}":"v"}}"#), asked)
                    .await
                    .as_deref(),
                Some("v"),
                "{stored} stored, {asked} asked"
            );
        }
    }
}

// Two old names of one new name do not find each other, and neither finds the
// new name (the renames are one-way); the new name finds either; the canonical
// name of an old one is still the new name.
#[tokio::test]
async fn two_old_names_of_one_new_name_find_neither_each_other_nor_the_new_name() {
    let (a, b, new) = (
        "db.cassandra.table",
        "db.mongodb.collection",
        "db.collection.name",
    );
    assert_eq!(attr(&format!(r#"{{"{a}":"v"}}"#), b).await, None);
    assert_eq!(attr(&format!(r#"{{"{b}":"v"}}"#), a).await, None);
    assert_eq!(
        attr(&format!(r#"{{"{a}":"v"}}"#), new).await.as_deref(),
        Some("v")
    );
    assert_eq!(
        attr(&format!(r#"{{"{b}":"v"}}"#), new).await.as_deref(),
        Some("v")
    );
    assert_eq!(attr(&format!(r#"{{"{new}":"v"}}"#), a).await, None);
    assert_eq!(
        canonical("canonical_attr", Some(a)).await.as_deref(),
        Some(new)
    );
}

// Names that look alike but are not renames of each other stay unequal.
#[tokio::test]
async fn names_that_are_not_renames_stay_unequal() {
    for (x, y) in [
        ("enduser.id", "user.id"),
        ("state", "db.client.connection.state"),
        ("code.function", "code.function.name"),
    ] {
        assert_eq!(
            attr(&format!(r#"{{"{x}":"v"}}"#), y).await,
            None,
            "{x} stored, {y} asked"
        );
        assert_eq!(
            attr(&format!(r#"{{"{y}":"v"}}"#), x).await,
            None,
            "{y} stored, {x} asked"
        );
    }
}

// `attr_exact` finds only the key it is given; NULL and non-objects behave as in `attr`.
#[tokio::test]
async fn attr_exact_finds_only_the_exact_key() {
    let j = r#"{"http.method":"v"}"#;
    assert_eq!(
        call2("attr_exact", j, "http.method").await.as_deref(),
        Some("v")
    );
    assert_eq!(call2("attr_exact", j, "http.request.method").await, None);
    assert_eq!(call2("attr_exact", "[1]", "a").await, None);
    assert_eq!(call2("attr_exact", "{", "a").await, None);
    assert_eq!(
        call2("attr_exact", r#"{"k":"first","k":"last"}"#, "k")
            .await
            .as_deref(),
        Some("last")
    );
    let (sql, _) = product_engine();
    assert_eq!(scalar(&sql, "SELECT attr_exact(NULL, 'a')").await, None);
    assert_eq!(scalar(&sql, "SELECT attr_exact('{}', NULL)").await, None);
}

// The canonical functions give the current name, the text itself for an unknown name, NULL for NULL.
#[tokio::test]
async fn canonical_functions_give_the_current_name() {
    assert_eq!(
        canonical("canonical_attr", Some("http.method"))
            .await
            .as_deref(),
        Some("http.request.method")
    );
    assert_eq!(
        canonical("canonical_attr", Some("http.request.method"))
            .await
            .as_deref(),
        Some("http.request.method")
    );
    assert_eq!(
        canonical("canonical_attr", Some("my.own.key"))
            .await
            .as_deref(),
        Some("my.own.key")
    );
    assert_eq!(canonical("canonical_attr", None).await, None);
    assert_eq!(
        canonical("canonical_metric", Some("db.client.connections.usage"))
            .await
            .as_deref(),
        Some("db.client.connection.count")
    );
    assert_eq!(
        canonical("canonical_metric", Some("db.client.connection.count"))
            .await
            .as_deref(),
        Some("db.client.connection.count")
    );
    assert_eq!(
        canonical("canonical_metric", Some("my.metric"))
            .await
            .as_deref(),
        Some("my.metric")
    );
    assert_eq!(canonical("canonical_metric", None).await, None);
}

// Two earlier names behind one-way renames have one current name, so grouping by it puts them together.
#[tokio::test]
async fn canonical_metric_puts_earlier_names_of_one_name_together() {
    let a = canonical(
        "canonical_metric",
        Some("k8s.replication_controller.available_pods"),
    )
    .await;
    let b = canonical(
        "canonical_metric",
        Some("k8s.replicationcontroller.available_pods"),
    )
    .await;
    assert_eq!(a, b);
    assert_eq!(
        a.as_deref(),
        Some("k8s.replicationcontroller.pod.available")
    );
}
