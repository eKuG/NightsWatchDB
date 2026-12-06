//! Serves one small in-memory table, `spans`, over the PostgreSQL wire protocol, so a client such as
//! `psql` can be pointed at it: `cargo run -p nwdb-sql --example wire_demo_server -- 0.0.0.0:5432`.

use std::sync::Arc;

use arrow_array::TimestampNanosecondArray;
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use nwdb_sql::wire::{WireConfig, serve};
use nwdb_sql::{Limits, ScanIter, ScanRequest, Source, Sql, SqlError, Table, TableHints};

const ROWS: usize = 1000;

struct Spans;

impl Table for Spans {
    fn name(&self) -> &str {
        "spans"
    }

    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("span_id", DataType::Utf8, false),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("kind", DataType::Int32, false),
            Field::new(
                "start_time",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("duration_ms", DataType::Float64, true),
            Field::new("ok", DataType::Boolean, false),
        ]))
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        let all: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("span-{i:04}")),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| ["checkout", "cart", "search"][i % 3]),
            )),
            Arc::new(Int32Array::from_iter_values(
                (0..ROWS).map(|i| (i % 5) as i32),
            )),
            Arc::new(
                TimestampNanosecondArray::from_iter_values(
                    (0..ROWS).map(|i| 1_700_000_000_000_000_000 + i as i64 * 1_000_000_000),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Float64Array::from_iter(
                (0..ROWS).map(|i| (i % 7 != 0).then_some(i as f64 / 4.0)),
            )),
            Arc::new(BooleanArray::from_iter((0..ROWS).map(|i| Some(i % 4 != 0)))),
        ];
        let schema = self.schema();
        let fields: Vec<Field> = request
            .columns
            .iter()
            .map(|&c| schema.field(c).clone())
            .collect();
        let arrays: Vec<ArrayRef> = request.columns.iter().map(|&c| all[c].clone()).collect();
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            arrays,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(ROWS)),
        )
        .map_err(|e| SqlError::new(nwdb_sql::ErrorClass::Internal, e.to_string()))?;
        Ok(Box::new(std::iter::once(Ok(batch))))
    }
}

struct Demo;

impl Source for Demo {
    fn statement(&self) -> Result<Vec<Arc<dyn Table>>, SqlError> {
        Ok(vec![Arc::new(Spans)])
    }
}

#[tokio::main]
async fn main() {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:5432".into());
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    println!("listening on {addr}");
    let sql = Sql::new(Arc::new(Demo), Limits::default());
    serve(listener, WireConfig::new(sql), std::future::pending()).await;
}
