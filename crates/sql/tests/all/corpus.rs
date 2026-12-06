//! The statements three real clients sent (psql 17.12, CloudBeaver 26.3, Grafana), run against the six
//! tables of the product schema, with their recorded parameters. Index numbers are positions in
//! `corpus.json`.

use std::collections::BTreeSet;

use futures::StreamExt;
use nwdb_sql::{Cancel, Sql, StatementKind};

use crate::support::*;

#[derive(serde::Deserialize)]
struct Item {
    client: String,
    action: String,
    params: Vec<String>,
    sql: String,
}

fn items() -> Vec<Item> {
    serde_json::from_str(include_str!("../corpus.json")).unwrap()
}

struct Out {
    kind: StatementKind,
    names: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
}

impl Out {
    fn col(&self, name: &str) -> Vec<Option<String>> {
        let i = self
            .names
            .iter()
            .position(|n| n == name)
            .unwrap_or_else(|| panic!("no column {name} in {:?}", self.names));
        self.rows.iter().map(|r| r[i].clone()).collect()
    }

    fn texts(&self, name: &str) -> Vec<String> {
        self.col(name)
            .into_iter()
            .map(|c| c.unwrap_or_else(|| "NULL".into()))
            .collect()
    }
}

async fn run_item(sql: &Sql, it: &Item) -> Out {
    let params: Vec<Option<String>> = it.params.iter().cloned().map(Some).collect();
    let p = sql
        .prepare(&it.sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{} / {}: prepare failed: {e}", it.client, it.action));
    if p.kind() != StatementKind::Query {
        return Out {
            kind: p.kind(),
            names: vec![],
            rows: vec![],
        };
    }
    let described = p.schema();
    let mut stream = p
        .execute(&params, Cancel::new())
        .await
        .unwrap_or_else(|e| panic!("{} / {}: {e}\n{}", it.client, it.action, it.sql));
    let mut batches = vec![];
    while let Some(b) = stream.next().await {
        batches
            .push(b.unwrap_or_else(|e| panic!("{} / {}: {e}\n{}", it.client, it.action, it.sql)));
    }
    let names: Vec<String> = described
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    // What prepare described is what execute returns.
    assert_eq!(
        names,
        stream
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
    );
    for b in &batches {
        assert_eq!(b.schema().fields().len(), names.len());
        assert_eq!(
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            names
        );
    }
    Out {
        kind: StatementKind::Query,
        names,
        rows: cells(&batches),
    }
}

async fn item(i: usize) -> Out {
    let (sql, _) = product_engine();
    run_item(&sql, &items()[i]).await
}

const SPANS: [&str; 16] = [
    "trace_id",
    "span_id",
    "parent_span_id",
    "name",
    "kind",
    "start_ns",
    "start_time",
    "end_ns",
    "end_time",
    "status_code",
    "service_name",
    "attrs",
    "resource",
    "scope",
    "events",
    "links",
];

const SPANS_PG: [&str; 16] = [
    "text",
    "text",
    "text",
    "text",
    "integer",
    "bigint",
    "timestamp with time zone",
    "bigint",
    "timestamp with time zone",
    "integer",
    "text",
    "text",
    "text",
    "text",
    "text",
    "text",
];

fn sorted_six() -> Vec<String> {
    let mut v: Vec<String> = [
        "spans",
        "traces",
        "logs",
        "metric_series",
        "metric_points",
        "annotations",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    v.sort();
    v
}

#[tokio::test(flavor = "multi_thread")]
async fn the_whole_corpus_runs_and_nothing_helper_is_shown() {
    let all = items();
    assert_eq!(all.len(), 80);
    assert_eq!(all.iter().filter(|i| i.client == "psql").count(), 29);
    assert_eq!(all.iter().filter(|i| i.client == "cloudbeaver").count(), 44);
    assert_eq!(all.iter().filter(|i| i.client == "grafana").count(), 7);
    let (sql, _) = product_engine();
    let mut kinds = std::collections::BTreeMap::new();
    for it in &all {
        let out = run_item(&sql, it).await;
        *kinds.entry(format!("{:?}", out.kind)).or_insert(0) += 1;
        for n in &out.names {
            assert!(
                !n.contains('\u{1}'),
                "{} / {}: helper name {n:?}",
                it.client,
                it.action
            );
        }
    }
    assert_eq!(kinds["Query"], 76);
    assert_eq!(kinds["Set"], 3);
    assert_eq!(kinds["Empty"], 1);
    assert_eq!(kinds.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn control_statements_of_the_clients() {
    assert_eq!(item(24).await.kind, StatementKind::Set); // SET application_name (JDBC)
    assert_eq!(item(25).await.kind, StatementKind::Set);
    assert_eq!(item(31).await.kind, StatementKind::Set);
    assert_eq!(item(48).await.kind, StatementKind::Empty); // Grafana `-- ping`
}

#[tokio::test(flavor = "multi_thread")]
async fn psql_connect_and_counts() {
    let o = item(0).await;
    assert_eq!(o.names, vec!["?column?"]);
    assert_eq!(o.rows, vec![vec![Some("1".to_string())]]);
    for i in [22, 47] {
        assert_eq!(
            item(i).await.rows,
            vec![vec![Some("3".to_string())]],
            "item {i}"
        );
    }
    let o = item(23).await; // WHERE service_name = $1 AND kind = $2 with ('svc', '1')
    assert_eq!(o.names, vec!["count"]);
    assert_eq!(o.rows, vec![vec![Some("1".to_string())]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn psql_list_commands() {
    let o = item(1).await; // \l
    assert_eq!(o.texts("Name"), vec!["nwdb"]);
    assert_eq!(o.texts("Owner"), vec!["nwdb"]);
    let o = item(2).await; // \dn
    assert_eq!(o.texts("Name"), vec!["public"]);
    let o = item(3).await; // \dt
    assert_eq!(o.names, vec!["Schema", "Name", "Type", "Owner"]);
    assert_eq!(o.texts("Schema"), vec!["public"; 6]);
    assert_eq!(o.texts("Name"), sorted_six());
    assert_eq!(o.texts("Type"), vec!["table"; 6]);
    assert_eq!(item(20).await.rows.len(), 0); // \dv: no views
    assert_eq!(item(21).await.rows.len(), 0); // \df attr: functions are not listed
}

#[tokio::test(flavor = "multi_thread")]
async fn psql_describe_table() {
    let o = item(4).await; // finds the table by name
    assert_eq!(o.texts("relname"), vec!["spans"]);
    assert_eq!(o.texts("oid"), vec!["16385"]);
    assert_eq!(o.texts("nspname"), vec!["public"]);
    for i in [6, 14] {
        // \d and \d+: the column list with types
        let o = item(i).await;
        assert_eq!(o.texts("attname"), SPANS, "item {i}");
        assert_eq!(o.texts("format_type"), SPANS_PG, "item {i}");
        let notnull: Vec<bool> = o.texts("attnotnull").iter().map(|s| s == "true").collect();
        let want: Vec<bool> = [
            true, true, false, true, true, true, true, true, true, true, false, true, false, false,
            false, false,
        ]
        .to_vec();
        assert_eq!(notnull, want, "item {i}");
    }
    for i in [5, 13] {
        assert_eq!(item(i).await.rows.len(), 1, "item {i}: the table row"); // relkind etc.
    }
    // Policies, publications, statistics, inheritance: none of them exist.
    for i in [7, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19] {
        let o = item(i).await;
        assert!(o.rows.len() <= 1, "item {i}");
    }
    let o = item(5).await;
    assert_eq!(o.texts("relkind"), vec!["r"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn cloudbeaver_connect() {
    let o = item(26).await; // search_path
    assert_eq!(o.rows, vec![vec![Some("public".to_string())]]);
    let o = item(27).await;
    assert_eq!(
        o.rows,
        vec![vec![Some("public".to_string()), Some("nwdb".to_string())]]
    );
    let o = item(28).await; // the schema tree
    assert_eq!(
        o.texts("nspname"),
        vec!["information_schema", "pg_catalog", "public"]
    );
    assert_eq!(o.names[..2], ["oid", "oid"]);
    let o = item(32).await; // the database node
    assert_eq!(o.texts("datname"), vec!["nwdb"]);
    let o = item(33).await;
    assert_eq!(o.texts("setting"), vec!["on"]);
    assert_eq!(
        item(35).await.rows[0][0]
            .as_deref()
            .map(|v| v.contains("17.12")),
        Some(true)
    );
    assert!(item(34).await.rows[0][0].is_some()); // keywords
    assert_eq!(item(36).await.rows.len(), 0);
    assert_eq!(item(39).await.rows.len(), 0);
    assert!(item(38).await.rows.len() >= 10); // types
}

#[tokio::test(flavor = "multi_thread")]
async fn cloudbeaver_tree_has_schema_public_the_tables_and_their_columns() {
    // Tables node: pg_class of namespace 2200 (public).
    let o = item(40).await;
    assert_eq!(o.texts("oid").len(), 6);
    let mut names = o.texts("relname");
    names.sort();
    assert_eq!(names, sorted_six());
    assert_eq!(o.texts("relnamespace"), vec!["2200"; 6]);
    assert_eq!(o.texts("relkind"), vec!["r"; 6]);
    // Columns of spans: attribute node.
    let o = item(41).await;
    assert_eq!(o.texts("relname"), vec!["spans"; 16]);
    assert_eq!(o.texts("attname"), SPANS);
    assert_eq!(
        o.texts("attnum"),
        (1..=16).map(|i| i.to_string()).collect::<Vec<_>>()
    );
    // Constraints and indexes: none.
    assert_eq!(item(42).await.rows.len(), 0);
    assert_eq!(item(43).await.rows.len(), 0);
    // The data view: the table itself and the key / not-null probe.
    let o = item(44).await;
    assert_eq!(o.names, SPANS);
    assert_eq!(o.rows.len(), 3);
    let o = item(45).await;
    let arms = items()[45].sql.matches("UNION ALL").count() + 1;
    assert_eq!(arms, 15);
    assert_eq!(o.texts("attname"), SPANS[..arms].to_vec());
    assert_eq!(item(46).await.rows.len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn grafana_version_and_extensions() {
    assert_eq!(item(49).await.rows, vec![vec![Some("1700".to_string())]]);
    assert_eq!(item(49).await.names, vec!["version"]);
    assert_eq!(item(50).await.rows.len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn grafana_lists_the_tables_and_the_columns() {
    let o = item(51).await;
    assert_eq!(o.names, vec!["table"], "no helper column");
    assert_eq!(o.texts("table"), sorted_six());
    let o = item(52).await;
    assert_eq!(o.names, vec!["column", "type"]);
    let got: BTreeSet<(String, String)> =
        o.texts("column").into_iter().zip(o.texts("type")).collect();
    let want: BTreeSet<(String, String)> = SPANS
        .iter()
        .zip(SPANS_PG)
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect();
    assert_eq!(got, want);
    assert_eq!(o.rows.len(), 16);
}

#[tokio::test(flavor = "multi_thread")]
async fn grafana_queries_with_the_time_filter() {
    // The recorded ones ask for 2026 and the test data is from 2023: no rows, right columns.
    let o = item(53).await;
    assert_eq!(o.names, vec!["time", "avg_v"]);
    assert_eq!(o.rows.len(), 0);
    let o = item(54).await;
    assert_eq!(o.names, vec!["time", "severity_text", "body"]);
    assert_eq!(o.rows.len(), 0);
    // The same statements over the range of the data.
    let (sql, source) = product_engine();
    let o = run_item(
        &sql,
        &Item {
            client: "grafana".into(),
            action: "timeseries".into(),
            params: vec![],
            sql: "SELECT floor(extract(epoch from time)/60)*60 AS time, avg(double_value) AS avg_v FROM metric_points \
                  WHERE time BETWEEN '2023-11-14T22:00:00.000000001Z' AND '2023-11-14T23:00:00Z' GROUP BY 1 ORDER BY 1"
                .into(),
        },
    )
    .await;
    assert_eq!(
        o.rows,
        vec![vec![
            Some("1699999980.0".to_string()),
            Some("0.75".to_string())
        ]]
    );
    // And the table was told the range.
    assert_eq!(
        source.requests.last().time,
        Some((
            1_700_000_000_000_000_000 - 800_000_000_000 + 1,
            1_700_000_000_000_000_000 + 2_800_000_000_000
        ))
    );
    let o = run_item(
        &sql,
        &Item {
            client: "grafana".into(),
            action: "table".into(),
            params: vec![],
            sql: "SELECT time, severity_text, body FROM logs WHERE time BETWEEN '2023-11-14T22:13:20Z' AND '2023-11-14T22:13:21Z' ORDER BY time LIMIT 5".into(),
        },
    )
    .await;
    assert_eq!(o.rows.len(), 2);
    assert_eq!(
        o.rows[0][0].as_deref(),
        Some("2023-11-14 22:13:20.000000+00:00")
    );
}

/// Seven recorded `psql` statements (`\d` and `\d+`) cannot be planned as sent and are answered by the
/// canned replacements: they must keep their column names and have no rows (there are no policies,
/// publications or collations).
#[tokio::test(flavor = "multi_thread")]
async fn the_canned_psql_replacements_keep_the_shape_psql_reads() {
    for i in [7, 15] {
        let o = item(i).await;
        assert_eq!(
            o.names,
            [
                "polname",
                "polpermissive",
                "roles",
                "qual",
                "check_expr",
                "cmd"
            ],
            "item {i}"
        );
        assert!(o.rows.is_empty(), "item {i}");
    }
    for i in [9, 17] {
        let o = item(i).await;
        assert_eq!(o.names, ["pubname", "a", "b"], "item {i}");
        assert!(o.rows.is_empty(), "item {i}");
    }
    for i in [6, 14] {
        let o = item(i).await;
        assert_eq!(o.rows.len(), 16);
        assert!(
            o.col("attcollation").iter().all(|c| c.is_none()),
            "item {i}"
        );
    }
    assert_eq!(item(13).await.rows.len(), 1);
    // Matched on the statement with its white space collapsed.
    let (sql, _) = product_engine();
    let mut it = items().swap_remove(9);
    it.sql = it.sql.replace(' ', "   ").replace('\n', "\r\n");
    assert_eq!(run_item(&sql, &it).await.names, ["pubname", "a", "b"]);
    // Any other text is left alone, white space in a literal included.
    assert_eq!(scalar(&sql, "SELECT 'a   b  c'").await.unwrap(), "a   b  c");
    assert_eq!(
        scalar(&sql, "SELECT 'SELECT pubname'").await.unwrap(),
        "SELECT pubname"
    );
}

/// What PostgreSQL 17 names the columns of these statements. Items 55 to 79 of the corpus are statements
/// that failed before the catalog had the table, column or function they read: the folders of CloudBeaver
/// (DBeaver), the table folders, and four `psql` commands. The stub tables are empty by design, so they
/// answer no rows.
const FOLDER_COLUMNS: &[(usize, &[&str])] = &[
    (
        56,
        &[
            "poid",
            "oid",
            "proname",
            "pronamespace",
            "proowner",
            "prolang",
            "procost",
            "prorows",
            "provariadic",
            "prosupport",
            "prokind",
            "prosecdef",
            "proleakproof",
            "proisstrict",
            "proretset",
            "provolatile",
            "proparallel",
            "pronargs",
            "pronargdefaults",
            "prorettype",
            "proargtypes",
            "proallargtypes",
            "proargmodes",
            "proargnames",
            "proargdefaults",
            "protrftypes",
            "prosrc",
            "probin",
            "prosqlbody",
            "proconfig",
            "proacl",
            "arg_defaults",
            "description",
        ],
    ),
    (
        58,
        &[
            "proc_oid",
            "proc_name",
            "aggfnoid",
            "aggkind",
            "aggnumdirectargs",
            "aggtransfn",
            "aggfinalfn",
            "aggcombinefn",
            "aggserialfn",
            "aggdeserialfn",
            "aggmtransfn",
            "aggminvtransfn",
            "aggmfinalfn",
            "aggfinalextra",
            "aggmfinalextra",
            "aggfinalmodify",
            "aggmfinalmodify",
            "aggsortop",
            "aggtranstype",
            "aggtransspace",
            "aggmtranstype",
            "aggmtransspace",
            "agginitval",
            "aggminitval",
        ],
    ),
    (
        59,
        &[
            "oid",
            "evtname",
            "evtevent",
            "evtowner",
            "evtfoid",
            "evtenabled",
            "evttags",
            "description",
        ],
    ),
    (
        60,
        &[
            "oid",
            "subname",
            "subowner",
            "subenabled",
            "subbinary",
            "substream",
            "subslotname",
            "subsynccommit",
            "subpublications",
            "subtwophasestate",
            "description",
        ],
    ),
    (
        61,
        &[
            "oid",
            "tbls",
            "schema_name",
            "oid",
            "extname",
            "extowner",
            "extnamespace",
            "extrelocatable",
            "extversion",
            "extconfig",
            "extcondition",
        ],
    ),
    (
        62,
        &[
            "oid",
            "oid",
            "spcname",
            "spcowner",
            "spcacl",
            "spcoptions",
            "loc",
        ],
    ),
    (
        63,
        &[
            "oid",
            "oid",
            "fdwname",
            "fdwowner",
            "fdwhandler",
            "fdwvalidator",
            "fdwacl",
            "fdwoptions",
            "handler_schema_id",
        ],
    ),
    (
        64,
        &[
            "oid",
            "oid",
            "srvname",
            "srvowner",
            "srvfdw",
            "srvtype",
            "srvversion",
            "srvacl",
            "srvoptions",
        ],
    ),
    (
        65,
        &[
            "oid",
            "rolname",
            "rolsuper",
            "rolinherit",
            "rolcreaterole",
            "rolcreatedb",
            "rolcanlogin",
            "rolreplication",
            "rolconnlimit",
            "rolpassword",
            "rolvaliduntil",
            "rolbypassrls",
            "rolconfig",
            "oid",
            "description",
        ],
    ),
    (
        66,
        &[
            "oid",
            "oid",
            "opcmethod",
            "opcname",
            "opcnamespace",
            "opcowner",
            "opcfamily",
            "opcintype",
            "opcdefault",
            "opckeytype",
        ],
    ),
    (
        67,
        &[
            "oid",
            "oid",
            "opfmethod",
            "opfname",
            "opfnamespace",
            "opfowner",
        ],
    ),
    (68, &["encid", "encname"]),
    (
        69,
        &[
            "oid",
            "oid",
            "lanname",
            "lanowner",
            "lanispl",
            "lanpltrusted",
            "lanplcallfoid",
            "laninline",
            "lanvalidator",
            "lanacl",
        ],
    ),
    (
        70,
        &["name", "default_version", "installed_version", "comment"],
    ),
    (
        71,
        &[
            "oid",
            "oid",
            "tgrelid",
            "tgparentid",
            "tgname",
            "tgfoid",
            "tgtype",
            "tgenabled",
            "tgisinternal",
            "tgconstrrelid",
            "tgconstrindid",
            "tgconstraint",
            "tgdeferrable",
            "tginitdeferred",
            "tgnargs",
            "tgattr",
            "tgargs",
            "tgqual",
            "tgoldtable",
            "tgnewtable",
            "func_schema_id",
            "description",
        ],
    ),
    (
        72,
        &[
            "oid",
            "oid",
            "rulename",
            "ev_class",
            "ev_type",
            "ev_enabled",
            "is_instead",
            "ev_qual",
            "ev_action",
            "definition",
        ],
    ),
    (
        73,
        &[
            "schemaname",
            "tablename",
            "policyname",
            "permissive",
            "roles",
            "cmd",
            "qual",
            "with_check",
        ],
    ),
    (74, &["total_rel_size", "rel_size"]),
    (75, &["Schema", "Name", "Description"]),
    (
        76,
        &[
            "rolname",
            "rolsuper",
            "rolinherit",
            "rolcreaterole",
            "rolcreatedb",
            "rolcanlogin",
            "rolconnlimit",
            "rolvaliduntil",
            "rolreplication",
            "rolbypassrls",
        ],
    ),
    (77, &["Name", "Version", "Schema", "Description"]),
    (78, &["Name", "Owner", "Access privileges", "Description"]),
];

#[tokio::test(flavor = "multi_thread")]
async fn statements_of_the_folders_of_database_tools_run_and_have_the_columns_of_postgresql() {
    let all = items();
    assert_eq!(all[55].client, "cloudbeaver");
    assert_eq!(all[79].action, "psql pg_typeof");
    for (i, columns) in FOLDER_COLUMNS {
        let o = item(*i).await;
        assert_eq!(o.names, *columns, "item {i}: {}", all[*i].action);
        let want = match i {
            65 | 74 | 76 | 78 => 1,
            _ => 0,
        };
        assert_eq!(o.rows.len(), want, "item {i}: {}", all[*i].action);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_type_folder_lists_the_type_rows_with_the_columns_clients_read() {
    // Item 55 asks for all types, item 57 for those of schema `public`, which has none.
    for (i, rows) in [(55, 36), (57, 0)] {
        let o = item(i).await;
        assert_eq!(o.names[..2], ["oid", "oid"], "item {i}");
        assert_eq!(
            o.names[o.names.len() - 3..],
            ["relkind", "base_type_name", "description"],
            "item {i}"
        );
        assert_eq!(o.rows.len(), rows, "item {i}");
        if rows == 0 {
            continue;
        }
        for c in [
            "typname",
            "typcategory",
            "typinput",
            "typarray",
            "typelem",
            "typlen",
        ] {
            assert!(o.names.iter().any(|n| n == c), "item {i}: no {c}");
        }
        let by = |n: &str| -> std::collections::BTreeMap<String, String> {
            o.texts("typname").into_iter().zip(o.texts(n)).collect()
        };
        let (cat, arr) = (by("typcategory"), by("typarray"));
        assert_eq!(cat["int8"], "N");
        assert_eq!(cat["text"], "S");
        assert_eq!(cat["timestamptz"], "D");
        assert_eq!(cat["bool"], "B");
        assert_eq!(cat["_text"], "A");
        assert_eq!(arr["text"], "1009");
        assert_eq!(arr["timestamptz"], "1185");
        assert_eq!(arr["_text"], "0");
        // Every scalar type that has an array type names a type that is listed.
        for (name, oid) in &arr {
            if oid != "0" {
                assert!(
                    o.texts("oid").contains(oid),
                    "item {i}: the array type {oid} of {name} is not listed"
                );
            }
        }
    }
    // The statements that read the roles, sizes and types as values.
    assert_eq!(item(65).await.texts("rolname"), vec!["nwdb"]);
    let o = item(74).await;
    assert_eq!(
        o.rows,
        vec![vec![Some("0".to_string()), Some("0".to_string())]]
    );
    assert_eq!(
        item(78).await.rows,
        vec![vec![
            Some("public".to_string()),
            Some("nwdb".to_string()),
            None,
            None
        ]]
    );
    let o = item(79).await;
    assert_eq!(
        o.rows,
        vec![vec![
            Some("bigint".to_string()),
            Some("text".to_string()),
            Some("timestamp with time zone".to_string())
        ]]
    );
}
