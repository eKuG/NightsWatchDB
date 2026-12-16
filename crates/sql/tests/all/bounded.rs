//! The scalar functions of the session: every one is classified, the ones that build values of a size set
//! by an argument, or take longer than linear time, refuse calls over their limits, and the ones that
//! reach types the tables never produce are absent.

use std::collections::BTreeSet;

use nwdb_sql::{ErrorClass, Limits, Sql};

use crate::support::*;

/// Functions whose result size and time are bounded by the size of their arguments: not wrapped.
#[rustfmt::skip]
const UNCHANGED: &[&str] = &[
    "abs", "acos", "acosh", "any_match", "array_add", "array_any_match", "array_any_value",
    "array_avg", "array_compact", "array_contains",
    "array_dims", "array_distance", "array_distinct", "array_element", "array_empty",
    "array_except", "array_extract", "array_filter", "array_first", "array_has", "array_has_all",
    "array_has_any", "array_indexof", "array_intersect", "array_length", "array_lower", "array_max",
    "array_min", "array_ndims", "array_normalize", "array_pop_back", "array_pop_front",
    "array_position", "array_positions", "array_product", 
    "array_remove", "array_remove_all", "array_remove_n", "array_reverse",
    "array_scale", "array_slice", "array_sort", "array_subtract", "array_sum", "array_transform",
    "array_union", "array_upper", "arrays_overlap", "arrays_zip", "arrow_field", "arrow_metadata",
    "arrow_typeof", "ascii", "asin", "asinh", "atan", "atan2", "atanh", "attr", "attr_exact", "bit_length",
    "canonical_attr", "canonical_metric",
    "cardinality", "cbrt", "ceil", "char_length", "character_length", "chr", "coalesce",
    "col_description", "contains", "cos", "cosh", "cosine_distance", "cot",
    "current_database", "current_date", "current_schema", "current_schemas", "current_setting",
    "current_time", "current_timestamp", "current_user", "date_bin", "date_format", "date_part",
    "date_trunc", "datepart", "datetrunc", "decode", "degrees", "dot_product", "element_at",
    "empty", "encode", "ends_with", "exp", "factorial", "file_row_index", "find_in_set", "flatten",
    "floor", "format_type", "from_unixtime", "gcd", "get_field", "greatest", "ifnull", "initcap",
    "inner_product", "input_file_name", "instr", "isnan", "iszero", "lcm", "least", "left",
    "length", "list_add", "list_any_match", "list_any_value", "list_avg", 
    "list_compact", "list_contains", "list_dims", "list_distance", "list_distinct",
    "list_element", "list_empty", "list_except", "list_extract", "list_filter", "list_first",
    "list_has", "list_has_all", "list_has_any", "list_indexof", "list_intersect", "list_length",
    "list_max", "list_ndims", "list_normalize", "list_pop_back", "list_pop_front", "list_position",
    "list_positions", "list_product", 
    "list_remove", "list_remove_all", "list_remove_n", "list_reverse", "list_scale", "list_slice",
    "list_sort", "list_subtract", "list_sum", "list_transform", "list_union", "list_zip", "ln",
    "log", "log10", "log2", "lower", "make_array", "make_date", "make_list", "make_time", "map",
    "map_entries", "map_extract", "map_keys", "map_values", "named_struct", "nanvl", "now",
    "nullif", "nvl", "nvl2", "obj_description", "octet_length", "overlay", "parse_ident",
    "pg_database_size", "pg_encoding_to_char", "pg_function_is_visible", "pg_get_constraintdef",
    "pg_get_expr", "pg_get_function_arguments", "pg_get_function_result", "pg_get_functiondef",
    "pg_get_indexdef", "pg_get_partkeydef", "pg_get_ruledef", "pg_get_statisticsobjdef_columns",
    "pg_get_triggerdef", "pg_get_userbyid", "pg_get_viewdef", "pg_indexes_size",
    "pg_relation_is_publishable", "pg_relation_size", "pg_stat_get_numscans",
    "pg_table_is_visible", "pg_table_size", "pg_tablespace_location", "pg_total_relation_size",
    "pg_type_is_visible", "pg_typeof", "pi", "position", "pow",
    "power", "quote_ident", "radians", "rand", "random", "regclass_oid", "regexp_count",
    "regexp_instr", "regexp_like", "regexp_match", "reverse", "right", "round", "row",
    "session_user", "shobj_description", "signum", "sin", "sinh", "split_part", "sqrt", "starts_with", "string_to_array",
    "string_to_list", "strpos", "struct", "substr", "substr_index", "substring", "substring_index",
    "tan", "tanh", "timezone", "to_char", "to_date", "to_hex", "to_local_time", "to_time",
    "to_timestamp", "to_timestamp_micros", "to_timestamp_millis", "to_timestamp_nanos",
    "to_timestamp_seconds", "to_unixtime", "today", "translate", "trunc", "union_extract",
    "union_tag", "upper", "user", "uuid", "version", "with_metadata",
];

/// Functions whose result size is set by the value or size of an argument; a call over the cap on the
/// size of a value is refused (the list forms of `range` and `generate_series` are here too).
const CAPPED: &[&str] = &[
    "repeat",
    "lpad",
    "rpad",
    "array_repeat",
    "list_repeat",
    "array_resize",
    "list_resize",
    "range",
    "generate_series",
    "replace",
    "regexp_replace",
    "array_to_string",
    "list_to_string",
    "array_join",
    "list_join",
    "concat_ws",
    "array_replace",
    "list_replace",
    "array_replace_n",
    "list_replace_n",
    "array_replace_all",
    "list_replace_all",
    "concat",
    "array_concat",
    "array_cat",
    "list_concat",
    "list_cat",
    "array_append",
    "array_push_back",
    "list_append",
    "list_push_back",
    "array_prepend",
    "array_push_front",
    "list_prepend",
    "list_push_front",
];

/// The planners of the session, which write operators as function calls. They were looked at: none
/// writes an operator as a call that builds a value, except that `NestedFunctionPlanner` writes `||` of
/// lists as `array_concat`, `array_append` and `array_prepend`, which the session puts through their
/// capped forms; `||` of texts and bytes is the operator, which the session plans as a capped call.
const PLANNERS: &[&str] = &[
    "CoreFunctionPlanner",
    "NestedFunctionPlanner",
    "FieldAccessPlanner",
    "DatetimeFunctionPlanner",
    "UnicodeFunctionPlanner",
    "AggregateFunctionPlanner",
    "WindowFunctionPlanner",
];

/// Functions whose time grows faster than their input: a call over the cap on work is refused.
const INPUT_CAPPED: &[&str] = &["levenshtein", "btrim", "ltrim", "rtrim", "trim"];

/// Functions that are not registered: they reach large strings, lists and views.
const ABSENT: &[&str] = &[
    "arrow_cast",
    "arrow_try_cast",
    "cast_to_type",
    "try_cast_to_type",
];

fn sorted(lists: &[&[&str]]) -> Vec<String> {
    let all: BTreeSet<String> = lists
        .iter()
        .flat_map(|l| l.iter().map(|s| s.to_string()))
        .collect();
    all.into_iter().collect()
}

/// A function that a library upgrade adds, or one that changes class, fails here until it is looked at:
/// is the size of its result, and its time, bounded by the size of its arguments?
#[test]
fn every_registered_function_is_classified() {
    let registered = nwdb_sql::registered_functions();
    let classified = sorted(&[UNCHANGED, CAPPED, INPUT_CAPPED]);
    let unclassified: Vec<_> = registered
        .iter()
        .filter(|n| !classified.contains(n))
        .collect();
    let gone: Vec<_> = classified
        .iter()
        .filter(|n| !registered.contains(n))
        .collect();
    assert!(
        unclassified.is_empty() && gone.is_empty(),
        "registered but not classified: {unclassified:?}; classified but not registered: {gone:?}"
    );
    for name in ABSENT {
        assert!(
            !registered.contains(&name.to_string()),
            "{name} is registered"
        );
    }
    let planners = nwdb_sql::expression_planners();
    assert_eq!(
        planners, PLANNERS,
        "a planner that writes operators as calls was added or removed: look at what it writes"
    );
    // What the engine wraps and drops is what this file lists.
    let (wrapped, absent) = nwdb_sql::bounded_functions();
    let listed = sorted(&[CAPPED, INPUT_CAPPED, ABSENT]);
    for name in wrapped.iter().chain(&absent) {
        assert!(
            listed.contains(&name.to_string()),
            "{name} is wrapped or dropped but not listed here"
        );
    }
}

async fn class_of(sql: &Sql, text: &str) -> Result<(), ErrorClass> {
    run(sql, text).await.map(|_| ()).map_err(|e| e.class())
}

/// One call over the limit of each capped function, under every name it has.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_over_its_limit_is_refused_by_every_capped_function() {
    let (sql, _) = product_engine();
    let cases = [
        ("repeat", "SELECT repeat('x', 100000000)"),
        ("lpad", "SELECT lpad('x', 100000000)"),
        ("rpad", "SELECT rpad('x', 100000000, 'ab')"),
        ("array_repeat", "SELECT array_repeat(1, 100000000)"),
        ("list_repeat", "SELECT list_repeat(1, 100000000)"),
        (
            "array_resize",
            "SELECT array_resize(make_array(1), 100000000)",
        ),
        (
            "list_resize",
            "SELECT list_resize(make_array(1), 100000000)",
        ),
        ("range", "SELECT range(1, 100000000)"),
        ("generate_series", "SELECT generate_series(1, 100000000)"),
        (
            "replace",
            "SELECT replace(repeat('x', 100000), 'x', repeat('y', 100000))",
        ),
        (
            "regexp_replace",
            "SELECT regexp_replace(repeat('x', 100000), 'x', repeat('y', 100000), 'g')",
        ),
        (
            "array_to_string",
            "SELECT array_to_string(array_repeat('a', 1000), repeat(',', 100000))",
        ),
        (
            "list_to_string",
            "SELECT list_to_string(array_repeat('a', 1000), repeat(',', 100000))",
        ),
        (
            "array_join",
            "SELECT array_join(array_repeat('a', 1000), repeat(',', 100000))",
        ),
        (
            "list_join",
            "SELECT list_join(array_repeat('a', 1000), repeat(',', 100000))",
        ),
        (
            "concat_ws",
            "SELECT concat_ws(repeat(',', 10000000), 'a', 'b', 'c')",
        ),
        (
            "array_replace",
            "SELECT array_replace(array_repeat('a', 1000), 'a', repeat('b', 100000))",
        ),
        (
            "list_replace",
            "SELECT list_replace(array_repeat('a', 1000), 'a', repeat('b', 100000))",
        ),
        (
            "array_replace_n",
            "SELECT array_replace_n(array_repeat('a', 1000), 'a', repeat('b', 100000), 5)",
        ),
        (
            "list_replace_n",
            "SELECT list_replace_n(array_repeat('a', 1000), 'a', repeat('b', 100000), 5)",
        ),
        (
            "array_replace_all",
            "SELECT array_replace_all(array_repeat('a', 1000), 'a', repeat('b', 100000))",
        ),
        (
            "list_replace_all",
            "SELECT list_replace_all(array_repeat('a', 1000), 'a', repeat('b', 100000))",
        ),
        (
            "concat",
            "SELECT concat(repeat('x', 10000000), repeat('y', 10000000))",
        ),
        (
            "array_concat",
            "SELECT array_concat(range(1500000), range(1500000))",
        ),
        (
            "array_cat",
            "SELECT array_cat(range(1500000), range(1500000))",
        ),
        (
            "list_concat",
            "SELECT list_concat(range(1500000), range(1500000))",
        ),
        (
            "list_cat",
            "SELECT list_cat(range(1500000), range(1500000))",
        ),
        (
            "array_append",
            "SELECT array_append(make_array(repeat('x', 10000000)), repeat('y', 10000000))",
        ),
        (
            "array_push_back",
            "SELECT array_push_back(make_array(repeat('x', 10000000)), repeat('y', 10000000))",
        ),
        (
            "list_append",
            "SELECT list_append(make_array(repeat('x', 10000000)), repeat('y', 10000000))",
        ),
        (
            "list_push_back",
            "SELECT list_push_back(make_array(repeat('x', 10000000)), repeat('y', 10000000))",
        ),
        (
            "array_prepend",
            "SELECT array_prepend(repeat('y', 10000000), make_array(repeat('x', 10000000)))",
        ),
        (
            "array_push_front",
            "SELECT array_push_front(repeat('y', 10000000), make_array(repeat('x', 10000000)))",
        ),
        (
            "list_prepend",
            "SELECT list_prepend(repeat('y', 10000000), make_array(repeat('x', 10000000)))",
        ),
        (
            "list_push_front",
            "SELECT list_push_front(repeat('y', 10000000), make_array(repeat('x', 10000000)))",
        ),
        (
            "levenshtein",
            "SELECT levenshtein(repeat('a', 5000), repeat('b', 5000))",
        ),
        (
            "btrim",
            "SELECT btrim(repeat('a', 5000), repeat('b', 5000))",
        ),
        (
            "ltrim",
            "SELECT ltrim(repeat('a', 5000), repeat('b', 5000))",
        ),
        (
            "rtrim",
            "SELECT rtrim(repeat('a', 5000), repeat('b', 5000))",
        ),
        (
            "trim",
            "SELECT trim(BOTH repeat('b', 5000) FROM repeat('a', 5000))",
        ),
    ];
    let covered: BTreeSet<_> = cases.iter().map(|(n, _)| n.to_string()).collect();
    assert_eq!(
        covered.into_iter().collect::<Vec<_>>(),
        sorted(&[CAPPED, INPUT_CAPPED]),
        "every capped function has a case"
    );
    let mut wrong = vec![];
    for (name, text) in cases {
        if class_of(&sql, text).await != Err(ErrorClass::ResourceLimit) {
            wrong.push(format!("{name}: {text}"));
        }
    }
    assert!(wrong.is_empty(), "not refused as ResourceLimit: {wrong:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_capped_functions_answer_within_their_limits() {
    let (sql, _) = product_engine();
    let got = run(
        &sql,
        "SELECT repeat('ab', 3), lpad('x', 4, '*'), rpad('x', 3, 'yz'), array_to_string(make_array(1, 2, 3), ','), \
         levenshtein('kitten', 'sitting'), replace('aXb', 'X', 'yy'), regexp_replace('abc', 'b', 'X', 'g'), \
         btrim('xxaxx', 'x'), cardinality(range(1, 11)), cardinality(generate_series(1, 10)), \
         cardinality(array_repeat(1, 5)), array_to_string(array_resize(make_array(1), 3, 0), '-'), \
         concat_ws('-', 'a', 'b', 'c'), array_to_string(array_replace_all(make_array('a', 'b', 'a'), 'a', 'zz'), ','), \
         regexp_like('abc', 'b.')",
    )
    .await
    .unwrap();
    let want: Vec<Option<String>> = [
        "ababab", "***x", "xyz", "1,2,3", "3", "ayyb", "aXc", "a", "10", "10", "5", "1-0-0",
        "a-b-c", "zz,b,zz", "true",
    ]
    .iter()
    .map(|s| Some(s.to_string()))
    .collect();
    assert_eq!(cells(&got), vec![want]);
}

/// The cap on a value is the memory limit of the statement when that is lower.
#[tokio::test(flavor = "multi_thread")]
async fn a_low_memory_limit_lowers_the_cap_on_a_value() {
    let ok = "SELECT length(repeat('x', 100000))";
    let (sql, _) = product_engine();
    assert_eq!(class_of(&sql, ok).await, Ok(()));
    let small = engine(
        TestSource::product(vec![]),
        Limits {
            memory_bytes: 10_000,
            ..Limits::default()
        },
    );
    assert_eq!(class_of(&small, ok).await, Err(ErrorClass::ResourceLimit));
}

#[tokio::test(flavor = "multi_thread")]
async fn functions_that_reach_other_types_are_not_there() {
    let (sql, _) = product_engine();
    for name in ABSENT {
        let text = format!("SELECT {name}('x', 'LargeUtf8')");
        assert_eq!(
            class_of(&sql, &text).await,
            Err(ErrorClass::UndefinedFunction),
            "{text}"
        );
    }
}

/// `range` and `generate_series` as table functions are not wrapped: a long one streams.
#[tokio::test(flavor = "multi_thread")]
async fn the_table_forms_of_the_series_functions_still_work() {
    let (sql, _) = product_engine();
    let got = run(
        &sql,
        "SELECT count(*) FROM generate_series(1, 1000) AS g(x)",
    )
    .await
    .unwrap();
    assert_eq!(cells(&got), vec![vec![Some("1000".to_string())]]);
}
