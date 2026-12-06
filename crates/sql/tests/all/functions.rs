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
