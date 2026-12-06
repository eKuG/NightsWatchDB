//! Test tables and helpers: the six tables of the product schema over fixed data, and generated tables
//! for streaming, limits and cancellation.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    RecordBatchOptions, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use nwdb_sql::{
    Cancel, Limits, ScanIter, ScanRequest, Source, Sql, SqlError, Table, TableHints, TimeColumn,
};

/// 2023-11-14T22:13:20Z in nanoseconds.
pub const BASE: i64 = 1_700_000_000_000_000_000;

pub fn utc() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

type Column = (&'static str, DataType, bool);

/// The log of every scan request the tables of a source received: (table, request).
#[derive(Default)]
pub struct Requests(Mutex<Vec<(String, ScanRequest)>>);

impl Requests {
    pub fn all(&self) -> Vec<(String, ScanRequest)> {
        self.0.lock().unwrap().clone()
    }

    pub fn last(&self) -> ScanRequest {
        self.all().pop().expect("a scan happened").1
    }

    pub fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

/// A table over fixed rows that ignores every hint, so the engine's own filtering is what is tested.
pub struct FixedTable {
    name: &'static str,
    columns: Vec<Column>,
    rows: usize,
    time: Vec<&'static str>,
    keys: Vec<&'static str>,
    requests: Arc<Requests>,
}

impl FixedTable {
    pub fn schema_of(columns: &[Column]) -> SchemaRef {
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, t, nullable)| Field::new(*n, t.clone(), *nullable))
                .collect::<Vec<_>>(),
        ))
    }

    fn array(&self, name: &str, ty: &DataType, nullable: bool) -> ArrayRef {
        let n = self.rows;
        let ns = |i: usize| BASE + i as i64 * 1_000_000_000;
        match ty {
            DataType::Int64 if name.ends_with("_ns") => {
                Arc::new(Int64Array::from_iter_values((0..n).map(ns)))
            }
            DataType::Int64 => Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64))),
            DataType::Int32 => Arc::new(Int32Array::from_iter_values((0..n).map(|i| i as i32))),
            DataType::Float64 => Arc::new(Float64Array::from_iter_values(
                (0..n).map(|i| i as f64 * 0.5),
            )),
            DataType::Boolean => {
                Arc::new(BooleanArray::from_iter((0..n).map(|i| Some(i % 2 == 0))))
            }
            DataType::Timestamp(..) => Arc::new(
                TimestampNanosecondArray::from_iter_values((0..n).map(ns)).with_timezone("UTC"),
            ),
            DataType::Utf8 => Arc::new(StringArray::from_iter((0..n).map(|i| {
                if nullable && i == 0 && name.starts_with("parent") {
                    return None;
                }
                Some(match name {
                    "service_name" => "svc".to_string(),
                    "attrs" | "resource" | "scope" | "events" | "links" => {
                        format!("{{\"k\":\"v{i}\",\"n\":{i}}}")
                    }
                    _ => format!("{}-{name}-{i}", self.name),
                })
            }))),
            other => panic!("test table has no generator for {other}"),
        }
    }
}

impl Table for FixedTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        Self::schema_of(&self.columns)
    }

    fn hints(&self) -> TableHints {
        let index = |n: &str| self.columns.iter().position(|c| c.0 == n).unwrap();
        TableHints {
            time: self
                .time
                .iter()
                .map(|n| TimeColumn {
                    column: index(n),
                    unit: TimeUnit::Nanosecond,
                })
                .collect(),
            keys: self.keys.iter().map(|n| index(n)).collect(),
        }
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        self.requests
            .0
            .lock()
            .unwrap()
            .push((self.name.to_string(), request.clone()));
        let columns: Vec<ArrayRef> = request
            .columns
            .iter()
            .map(|&c| {
                let (n, t, nullable) = &self.columns[c];
                self.array(n, t, *nullable)
            })
            .collect();
        let schema = Arc::new(self.schema().project(&request.columns).unwrap());
        let batch = RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::new().with_row_count(Some(self.rows)),
        )
        .unwrap();
        Ok(Box::new(std::iter::once(Ok(batch))))
    }
}

/// What a generated table did.
#[derive(Default)]
pub struct GenStats {
    /// Batches produced.
    pub produced: AtomicUsize,
    /// The iterator ran out of batches.
    pub finished: AtomicBool,
    /// The iterator was dropped: the scan thread is done with it.
    pub ended: AtomicBool,
    /// The scan saw its stop flag set.
    pub stopped: AtomicBool,
    /// `state_bytes` of the last request.
    pub state_bytes: AtomicUsize,
}

/// A table `(n BIGINT, s TEXT)` of `batches` batches of `batch_rows` rows, one batch per `delay`.
pub struct GenTable {
    pub name: &'static str,
    pub batches: usize,
    pub batch_rows: usize,
    pub delay: Duration,
    pub stats: Arc<GenStats>,
}

impl GenTable {
    pub fn new(name: &'static str, batches: usize, batch_rows: usize, delay: Duration) -> Self {
        Self {
            name,
            batches,
            batch_rows,
            delay,
            stats: Arc::default(),
        }
    }

    /// A table that never ends, a batch of 1000 rows every 20 ms.
    pub fn endless(name: &'static str) -> Self {
        Self::new(name, usize::MAX, 1000, Duration::from_millis(20))
    }
}

struct GenIter {
    next: usize,
    last: usize,
    batch_rows: usize,
    delay: Duration,
    stats: Arc<GenStats>,
    stop: Arc<AtomicBool>,
    columns: Vec<usize>,
}

impl Iterator for GenIter {
    type Item = Result<RecordBatch, SqlError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.stop.load(Ordering::Relaxed) {
            self.stats.stopped.store(true, Ordering::SeqCst);
            return None;
        }
        if self.next >= self.last {
            self.stats.finished.store(true, Ordering::SeqCst);
            return None;
        }
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        let from = self.next * self.batch_rows;
        self.next += 1;
        self.stats.produced.fetch_add(1, Ordering::SeqCst);
        let rows = self.batch_rows;
        let all: [(Field, ArrayRef); 2] = [
            (
                Field::new("n", DataType::Int64, false),
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| (from + i) as i64),
                )),
            ),
            (
                Field::new("s", DataType::Utf8, false),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("row-{}", from + i)),
                )),
            ),
        ];
        let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) =
            self.columns.iter().map(|&c| all[c].clone()).unzip();
        Some(Ok(RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .unwrap()))
    }
}

impl Drop for GenIter {
    fn drop(&mut self) {
        // A scan blocked on a full channel never calls `next` again: it learns of the stop by the
        // channel closing, and the flag is what the engine set before that.
        if self.stop.load(Ordering::SeqCst) {
            self.stats.stopped.store(true, Ordering::SeqCst);
        }
        self.stats.ended.store(true, Ordering::SeqCst);
    }
}

impl Table for GenTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        FixedTable::schema_of(&[("n", DataType::Int64, false), ("s", DataType::Utf8, false)])
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        self.stats
            .state_bytes
            .store(request.state_bytes, Ordering::SeqCst);
        Ok(Box::new(GenIter {
            next: 0,
            last: self.batches,
            batch_rows: self.batch_rows,
            delay: self.delay,
            stats: self.stats.clone(),
            stop: request.stop,
            columns: request.columns,
        }))
    }
}

/// A table that fails or misbehaves on purpose.
pub struct BadTable {
    pub name: &'static str,
    pub mode: Bad,
}

pub enum Bad {
    /// `scan` itself fails with this error.
    Fails(SqlError),
    /// The batches have other columns than were asked for.
    WrongColumns,
}

impl Table for BadTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        FixedTable::schema_of(&[("n", DataType::Int64, false), ("s", DataType::Utf8, false)])
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, _request: ScanRequest) -> Result<ScanIter, SqlError> {
        match &self.mode {
            Bad::Fails(e) => Err(e.clone()),
            Bad::WrongColumns => {
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("x", DataType::Boolean, false)])),
                    vec![Arc::new(BooleanArray::from(vec![true]))],
                )
                .unwrap();
                Ok(Box::new(std::iter::once(Ok(batch))))
            }
        }
    }
}

/// A source over tables chosen by the test; counts the calls of `statement`.
pub struct TestSource {
    tables: Vec<Arc<dyn Table>>,
    pub calls: AtomicUsize,
    pub requests: Arc<Requests>,
}

impl Source for TestSource {
    fn statement(&self) -> Result<Vec<Arc<dyn Table>>, SqlError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.tables.clone())
    }
}

impl TestSource {
    pub fn new(tables: Vec<Arc<dyn Table>>, requests: Arc<Requests>) -> Arc<Self> {
        Arc::new(Self {
            tables,
            calls: AtomicUsize::new(0),
            requests,
        })
    }

    /// The six tables of the product schema, in this order (the first has oid 16385), plus `extra`.
    pub fn product(extra: Vec<Arc<dyn Table>>) -> Arc<Self> {
        let requests = Arc::new(Requests::default());
        let mk = |name: &'static str,
                  rows: usize,
                  columns: Vec<Column>,
                  time: Vec<&'static str>,
                  keys: Vec<&'static str>|
         -> Arc<dyn Table> {
            Arc::new(FixedTable {
                name,
                columns,
                rows,
                time,
                keys,
                requests: requests.clone(),
            })
        };
        let t = DataType::Utf8;
        let i64_ = DataType::Int64;
        let i32_ = DataType::Int32;
        let mut tables = vec![
            mk(
                "spans",
                3,
                vec![
                    ("trace_id", t.clone(), false),
                    ("span_id", t.clone(), false),
                    ("parent_span_id", t.clone(), true),
                    ("name", t.clone(), false),
                    ("kind", i32_.clone(), false),
                    ("start_ns", i64_.clone(), false),
                    ("start_time", utc(), false),
                    ("end_ns", i64_.clone(), false),
                    ("end_time", utc(), false),
                    ("status_code", i32_.clone(), false),
                    ("service_name", t.clone(), true),
                    ("attrs", t.clone(), false),
                    ("resource", t.clone(), true),
                    ("scope", t.clone(), true),
                    ("events", t.clone(), true),
                    ("links", t.clone(), true),
                ],
                vec!["start_ns", "start_time"],
                vec!["trace_id", "service_name"],
            ),
            mk(
                "traces",
                2,
                vec![
                    ("trace_id", t.clone(), false),
                    ("start_ns", i64_.clone(), false),
                    ("start_time", utc(), false),
                    ("end_ns", i64_.clone(), false),
                    ("end_time", utc(), false),
                    ("root_service", t.clone(), true),
                    ("root_name", t.clone(), true),
                    ("span_count", i32_.clone(), false),
                    ("error", DataType::Boolean, false),
                ],
                vec!["start_ns", "start_time"],
                vec!["trace_id"],
            ),
            mk(
                "logs",
                3,
                vec![
                    ("time_ns", i64_.clone(), false),
                    ("time", utc(), false),
                    ("observed_time_ns", i64_.clone(), false),
                    ("severity_number", i32_.clone(), false),
                    ("severity_text", t.clone(), true),
                    ("body", t.clone(), true),
                    ("attrs", t.clone(), false),
                    ("trace_id", t.clone(), true),
                    ("span_id", t.clone(), true),
                    ("service_name", t.clone(), true),
                    ("resource", t.clone(), true),
                ],
                vec!["time_ns", "time"],
                vec!["trace_id"],
            ),
            mk(
                "metric_series",
                2,
                vec![
                    ("series_id", t.clone(), false),
                    ("name", t.clone(), false),
                    ("unit", t.clone(), false),
                    ("kind", i32_.clone(), false),
                    ("monotonic", DataType::Boolean, false),
                    ("service_name", t.clone(), true),
                    ("attrs", t.clone(), false),
                ],
                vec![],
                vec!["name"],
            ),
            mk(
                "metric_points",
                4,
                vec![
                    ("series_id", t.clone(), false),
                    ("time_ns", i64_.clone(), false),
                    ("time", utc(), false),
                    ("double_value", DataType::Float64, true),
                    ("int_value", i64_.clone(), true),
                    ("service_name", t.clone(), true),
                ],
                vec!["time_ns", "time"],
                vec!["series_id"],
            ),
            mk(
                "annotations",
                2,
                vec![
                    ("trace_id", t.clone(), false),
                    ("span_id", t.clone(), true),
                    ("name", t.clone(), false),
                    ("source", t.clone(), false),
                    ("score", DataType::Float64, true),
                    ("label", t.clone(), true),
                    ("time_ns", i64_.clone(), false),
                    ("time", utc(), false),
                ],
                vec!["time_ns", "time"],
                vec!["trace_id"],
            ),
        ];
        tables.extend(extra);
        Self::new(tables, requests)
    }
}

pub fn engine(source: Arc<dyn Source>, limits: Limits) -> Sql {
    Sql::new(source, limits)
}

pub fn product_engine() -> (Sql, Arc<TestSource>) {
    let source = TestSource::product(vec![]);
    (engine(source.clone(), Limits::default()), source)
}

/// Run a statement to the end.
pub async fn run(sql: &Sql, text: &str) -> Result<Vec<RecordBatch>, SqlError> {
    run_with(sql, text, &[]).await
}

pub async fn run_with(
    sql: &Sql,
    text: &str,
    parameters: &[Option<String>],
) -> Result<Vec<RecordBatch>, SqlError> {
    let prepared = sql.prepare(text, &[]).await?;
    let mut stream = prepared.execute(parameters, Cancel::new()).await?;
    let mut out = vec![];
    while let Some(b) = stream.next().await {
        out.push(b?);
    }
    Ok(out)
}

/// The rows as text, `None` for NULL; timestamps as Arrow prints them.
pub fn cells(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    // The formats the wire front end uses: a timestamp with a time zone always shows its offset.
    let options = FormatOptions::default()
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.6f%:z"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.6f"));
    let mut rows = vec![];
    for b in batches {
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .zip(&formatters)
                    .map(|(c, f)| {
                        (!c.is_null(i) && c.data_type() != &DataType::Null)
                            .then(|| f.value(i).to_string())
                    })
                    .collect(),
            );
        }
    }
    rows
}

pub async fn rows(sql: &Sql, text: &str) -> Vec<Vec<Option<String>>> {
    cells(
        &run(sql, text)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e}")),
    )
}

/// One column of a query as plain strings (NULL as `NULL`).
pub async fn column(sql: &Sql, text: &str) -> Vec<String> {
    rows(sql, text)
        .await
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_else(|| "NULL".into()))
        .collect()
}

/// A single value.
pub async fn scalar(sql: &Sql, text: &str) -> Option<String> {
    let r = rows(sql, text).await;
    assert_eq!(r.len(), 1, "{text}");
    r[0][0].clone()
}

pub fn names(batches: &[RecordBatch]) -> Vec<String> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

pub async fn error_class(sql: &Sql, text: &str) -> nwdb_sql::ErrorClass {
    match run(sql, text).await {
        Ok(_) => panic!("accepted: {text}"),
        Err(e) => e.class(),
    }
}

/// What a `ProbeTable` does after its first batch.
#[derive(Clone, Copy)]
pub enum Probe {
    /// Waits for the stop flag without producing anything.
    WaitsForStop,
    /// Keeps producing and never looks at the stop flag.
    IgnoresStop,
}

/// A table that gives one batch and then waits or keeps going, to see how the adapter ends a scan.
/// A scan that is never told ends by itself after four seconds, so a broken adapter fails a test
/// instead of leaving a thread behind.
pub struct ProbeTable {
    pub name: &'static str,
    pub mode: Probe,
    pub ended: Arc<AtomicBool>,
}

struct ProbeIter {
    mode: Probe,
    first: bool,
    started: std::time::Instant,
    stop: Arc<AtomicBool>,
    ended: Arc<AtomicBool>,
}

fn probe_batch() -> Option<Result<RecordBatch, SqlError>> {
    Some(Ok(RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from_iter_values(0..10))],
    )
    .unwrap()))
}

impl Iterator for ProbeIter {
    type Item = Result<RecordBatch, SqlError>;

    fn next(&mut self) -> Option<Self::Item> {
        if std::mem::take(&mut self.first) {
            return probe_batch();
        }
        let over = |t: &std::time::Instant| t.elapsed() > Duration::from_secs(4);
        match self.mode {
            Probe::WaitsForStop => {
                while !self.stop.load(Ordering::Relaxed) && !over(&self.started) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                None
            }
            Probe::IgnoresStop => {
                if over(&self.started) {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
                probe_batch()
            }
        }
    }
}

impl Drop for ProbeIter {
    fn drop(&mut self) {
        self.ended.store(true, Ordering::SeqCst);
    }
}

impl Table for ProbeTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        FixedTable::schema_of(&[("n", DataType::Int64, false)])
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        Ok(Box::new(ProbeIter {
            mode: self.mode,
            first: true,
            started: std::time::Instant::now(),
            stop: request.stop,
            ended: self.ended.clone(),
        }))
    }
}
