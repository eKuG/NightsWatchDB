//! The statements three real clients sent, over the wire, in the protocol each of them used, and the
//! rows checked against what the SQL core returns for the same statement.

use arrow_schema::DataType;
use futures::StreamExt;
use nwdb_sql::{Cancel, StatementKind};

use super::client::*;
use super::fixtures::*;
use crate::support::{cells, product_engine};

#[derive(serde::Deserialize)]
struct Item {
    client: String,
    action: String,
    proto: String,
    params: Vec<String>,
    sql: String,
}

/// Whether a cell as the wire sends it is the cell as the core prints it.
fn same(dt: &DataType, core: &Option<String>, wire: &Option<String>) -> bool {
    match (core, wire) {
        (None, None) => return true,
        (Some(_), None) | (None, Some(_)) => return false,
        _ => {}
    }
    let (c, w) = (core.as_deref().unwrap(), wire.as_deref().unwrap());
    match dt {
        DataType::Boolean => (c == "true") == (w == "t") && (c == "true" || c == "false"),
        DataType::Timestamp(_, Some(_)) => c.replace("+00:00", "+00") == w,
        DataType::List(_) | DataType::LargeList(_) => w.starts_with('{') && w.ends_with('}'),
        DataType::Float32 | DataType::Float64 => match (c.parse::<f64>(), w.parse::<f64>()) {
            (Ok(a), Ok(b)) => a == b || (a.is_nan() && b.is_nan()),
            _ => c == w,
        },
        _ => c == w,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_recorded_statements_over_the_wire() {
    limited(180, async {
        let items: Vec<Item> = serde_json::from_str(include_str!("../../corpus.json")).unwrap();
        assert_eq!(items.len(), 55);
        let srv = start_product().await;
        let (sql, _) = product_engine();
        let mut c = Client::connect(srv.addr).await;
        let (mut simple, mut extended, mut rows_total, mut control) = (0, 0, 0, 0);
        for (i, it) in items.iter().enumerate() {
            let label = format!("#{i} {} / {} ({})", it.client, it.action, it.proto);
            // What the core says.
            let prepared = sql
                .prepare(&it.sql, &[])
                .await
                .unwrap_or_else(|e| panic!("{label}: {e}"));
            let params: Vec<Option<String>> = it.params.iter().cloned().map(Some).collect();
            // What the wire says, in the protocol the client used.
            let reply = if it.proto == "simple" {
                simple += 1;
                c.simple(&it.sql).await
            } else {
                extended += 1;
                let ps: Vec<Option<&[u8]>> = it.params.iter().map(|p| Some(p.as_bytes())).collect();
                c.send_all(&[
                    parse("", &it.sql, &[]),
                    bind("", "", &[], &ps, &[]),
                    describe(b'P', ""),
                    execute("", 0),
                    sync(),
                ])
                .await;
                c.until_ready().await
            };
            assert!(
                reply.errors().is_empty(),
                "{label}: {:?}\n{}",
                reply.errors(),
                it.sql
            );
            if prepared.kind() != StatementKind::Query {
                control += 1;
                assert!(reply.rows().is_empty(), "{label}");
                continue;
            }
            let mut stream = prepared.execute(&params, Cancel::new()).await.unwrap();
            let mut batches = vec![];
            while let Some(b) = stream.next().await {
                batches.push(b.unwrap());
            }
            let schema = prepared.schema();
            let core_rows = cells(&batches);
            let wire_rows = reply.rows();
            // The columns, with the types the wire declares for them.
            let fields = reply.fields();
            let names: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
            assert_eq!(
                fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>(),
                names,
                "{label}"
            );
            assert!(fields.iter().all(|f| f.format == 0), "{label}");
            // The rows.
            assert_eq!(
                wire_rows.len(),
                core_rows.len(),
                "{label}: row count\n{}",
                it.sql
            );
            for (r, (core, wire)) in core_rows.iter().zip(&wire_rows).enumerate() {
                assert_eq!(core.len(), wire.len(), "{label}");
                for (k, ((cc, wc), f)) in core.iter().zip(wire).zip(schema.fields()).enumerate() {
                    assert!(
                        same(f.data_type(), cc, wc),
                        "{label}: row {r}, column {} ({}): core {cc:?}, wire {wc:?}",
                        k,
                        names[k]
                    );
                }
            }
            assert_eq!(reply.command_tags().len(), 1, "{label}");
            let word = match it
                .sql
                .split_whitespace()
                .next()
                .map(str::to_uppercase)
                .as_deref()
            {
                Some("SHOW") => "SHOW",
                Some("EXPLAIN") => "EXPLAIN",
                _ => "SELECT",
            };
            assert_eq!(
                reply.command_tags()[0],
                format!("{word} {}", core_rows.len()),
                "{label}"
            );
            rows_total += wire_rows.len();
        }
        assert_eq!((simple + extended, control), (55, control));
        assert!(
            simple >= 25 && extended >= 20,
            "{simple} simple, {extended} extended"
        );
        assert!(rows_total > 50, "{rows_total} rows in all");
    })
    .await;
}
