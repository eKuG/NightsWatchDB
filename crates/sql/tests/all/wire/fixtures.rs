//! Servers and tables for the wire tests.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    ListArray, RecordBatch, RecordBatchOptions, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
};
use arrow_schema::{Field, Schema, SchemaRef};
use nwdb_access::{Access, Settings, TlsFiles};
use nwdb_sql::wire::{WireConfig, serve};
use nwdb_sql::{Limits, ScanIter, ScanRequest, Source, Sql, SqlError, Table, TableHints};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::support::{Bad, BadTable, GenStats, GenTable, TestSource};

/// A token with the `read` right and one with the `ingest` right. Test values, no secrets.
pub const READ: &str = "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr";
pub const INGEST: &str = "iiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiiii";

/// Credentials of both tokens in the file `dir/tokens`, and with `tls` a certificate, whose path
/// is returned.
pub fn with_token(dir: &Path, tls: bool) -> (Arc<Access>, Option<PathBuf>) {
    let auth_file = dir.join("tokens");
    std::fs::write(
        &auth_file,
        format!("reader read {READ}\nwriter ingest {INGEST}\n"),
    )
    .unwrap();
    let made = tls.then(|| nwdb_testkit::tls::certificate(dir, "sql"));
    let cert = made.as_ref().map(|c| c.cert.clone());
    let access = Access::open(&Settings {
        auth_file: Some(auth_file),
        token: None,
        tls: made.map(|c| TlsFiles {
            cert: c.cert,
            key: c.key,
        }),
    })
    .unwrap();
    (access, cert)
}

/// A table of fixed arrays; every column is nullable.
pub struct MemTable {
    pub name: &'static str,
    pub cols: Vec<(&'static str, ArrayRef)>,
}

impl Table for MemTable {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.cols
                .iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ))
    }

    fn hints(&self) -> TableHints {
        TableHints::default()
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        let schema = Arc::new(self.schema().project(&request.columns).unwrap());
        let arrays = request
            .columns
            .iter()
            .map(|&c| self.cols[c].1.clone())
            .collect();
        let rows = self.cols[0].1.len();
        let batch = RecordBatch::try_new_with_options(
            schema,
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .unwrap();
        Ok(Box::new(std::iter::once(Ok(batch))))
    }
}

fn texts(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

/// Four rows of every supported type: extremes, NULLs, empty arrays, tricky text and floats.
pub fn types_table() -> MemTable {
    let mut at = ListBuilder::new(StringBuilder::new());
    for v in ["a", "b c", "NULL", "x,y", "\"q\"", "\\", ""] {
        at.values().append_value(v);
    }
    at.append(true);
    at.append(true); // empty
    at.append_null();
    at.values().append_null();
    at.values().append_value("x");
    at.append(true);
    let ai8 = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(i64::MIN), Some(0), Some(i64::MAX)]),
        Some(vec![]),
        None,
        Some(vec![Some(1), None, Some(3)]),
    ]);
    let af8 = ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
        Some(vec![Some(1.5), Some(f64::MIN_POSITIVE)]),
        Some(vec![]),
        None,
        Some(vec![
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ]),
    ]);
    MemTable {
        name: "types",
        cols: vec![
            ("id", Arc::new(Int32Array::from(vec![0, 1, 2, 3]))),
            (
                "b",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    None,
                ])),
            ),
            (
                "i2",
                Arc::new(Int16Array::from(vec![
                    Some(i16::MIN),
                    Some(i16::MAX),
                    None,
                    Some(0),
                ])),
            ),
            (
                "i4",
                Arc::new(Int32Array::from(vec![
                    Some(i32::MIN),
                    Some(i32::MAX),
                    None,
                    Some(-1),
                ])),
            ),
            (
                "i8",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(i64::MAX),
                    None,
                    Some(1),
                ])),
            ),
            (
                "f4",
                Arc::new(Float32Array::from(vec![
                    Some(f32::MAX),
                    Some(f32::MIN),
                    None,
                    Some(f32::NAN),
                ])),
            ),
            (
                "f8",
                Arc::new(Float64Array::from(vec![
                    Some(f64::MAX),
                    Some(f64::MIN),
                    None,
                    Some(f64::NEG_INFINITY),
                ])),
            ),
            (
                "t",
                texts(&[
                    Some("h\u{e9}llo \u{2713} \u{1d11e}"),
                    Some(""),
                    None,
                    Some("line1\nline2 'q' \"dq\" \\"),
                ]),
            ),
            (
                "ts_ns",
                Arc::new(
                    TimestampNanosecondArray::from(vec![
                        Some(1_700_000_000_123_456_789),
                        Some(0),
                        None,
                        Some(i64::MAX),
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "ts_us",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![
                        Some(1_700_000_000_123_456),
                        Some(946_684_800_000_001),
                        None,
                        Some(946_684_800_000_000),
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "ts_ms",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        Some(-1),
                        Some(946_684_800_123),
                        None,
                        Some(0),
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "ts_s",
                Arc::new(
                    TimestampSecondArray::from(vec![
                        Some(946_684_800),
                        Some(-62_135_596_800),
                        None,
                        Some(253_402_300_799),
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "o",
                Arc::new(UInt32Array::from(vec![
                    Some(u32::MAX),
                    Some(0),
                    None,
                    Some(7),
                ])),
            ),
            ("ai8", Arc::new(ai8)),
            ("af8", Arc::new(af8)),
            ("at", Arc::new(at.finish())),
        ],
    }
}

/// Timestamps at the edge of what the wire carries (in seconds, so they can go past it).
pub fn edge_table() -> MemTable {
    MemTable {
        name: "edge",
        cols: vec![
            ("id", Arc::new(Int32Array::from(vec![0, 1, 2, 3]))),
            (
                "ts",
                Arc::new(
                    TimestampSecondArray::from(vec![
                        253_402_300_799,
                        253_402_300_800,
                        -62_135_596_800,
                        -62_135_596_801,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "t",
                texts(&[Some("a\0b"), Some("fine"), Some("a\0"), Some("")]),
            ),
        ],
    }
}

/// A source that can be made slow to plan, or held until the test lets it go on.
pub struct GateSource {
    pub inner: Arc<TestSource>,
    pub delay_ms: AtomicU64,
    /// While set, a statement waits here.
    pub held: AtomicBool,
    /// How many statements have waited because of `held`.
    pub waited: AtomicUsize,
}

impl Source for GateSource {
    fn statement(&self) -> Result<Vec<Arc<dyn Table>>, SqlError> {
        let d = self.delay_ms.load(Ordering::SeqCst);
        // This is a thread of the engine, not a worker of the test's runtime: it may just sleep.
        if d > 0 {
            std::thread::sleep(Duration::from_millis(d));
        }
        if self.held.load(Ordering::SeqCst) {
            self.waited.fetch_add(1, Ordering::SeqCst);
            let end = Instant::now() + Duration::from_secs(60);
            while self.held.load(Ordering::SeqCst) && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.inner.statement()
    }
}

/// A running server with the tables the tests use.
pub struct Srv {
    pub addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
    pub source: Arc<TestSource>,
    pub gate: Arc<GateSource>,
    /// Endless table, a batch of 1000 rows every 20 ms.
    pub slow: Arc<GenStats>,
    /// Endless table, 8192-row batches as fast as they are taken.
    pub fast: Arc<GenStats>,
    /// Three batches of 1000 rows.
    pub gen_: Arc<GenStats>,
    /// Twenty batches of 100 rows, one every 50 ms.
    pub trickle: Arc<GenStats>,
}

pub async fn start() -> Srv {
    start_with(Limits::default(), |_| {}).await
}

pub async fn start_with(limits: Limits, tune: impl FnOnce(&mut WireConfig)) -> Srv {
    let slow = Arc::new(GenTable::endless("slow"));
    let fast = Arc::new(GenTable::new("fast", usize::MAX, 8192, Duration::ZERO));
    let gen_ = Arc::new(GenTable::new("gen", 3, 1000, Duration::ZERO));
    let trickle = Arc::new(GenTable::new("trickle", 20, 100, Duration::from_millis(50)));
    // 200 batches of 8192 rows: 1.6 million rows.
    let big = Arc::new(GenTable::new("big", 200, 8192, Duration::ZERO));
    let stats = (
        slow.stats.clone(),
        fast.stats.clone(),
        gen_.stats.clone(),
        trickle.stats.clone(),
    );
    let extra: Vec<Arc<dyn Table>> = vec![
        slow,
        fast,
        gen_,
        trickle,
        big,
        Arc::new(types_table()),
        Arc::new(edge_table()),
        Arc::new(BadTable {
            name: "badpath",
            mode: Bad::Fails(SqlError::new(
                nwdb_sql::ErrorClass::Internal,
                "cannot open /var/lib/nwdb/part-0001.seg: permission denied",
            )),
        }),
        Arc::new(BadTable {
            name: "badcols",
            mode: Bad::WrongColumns,
        }),
    ];
    let mut srv = launch(extra, limits, tune).await;
    srv.slow = stats.0;
    srv.fast = stats.1;
    srv.gen_ = stats.2;
    srv.trickle = stats.3;
    srv
}

/// A server over the six product tables only, as the catalog tests see them.
pub async fn start_product() -> Srv {
    start_product_with(|_| {}).await
}

pub async fn start_product_with(tune: impl FnOnce(&mut WireConfig)) -> Srv {
    launch(vec![], Limits::default(), tune).await
}

async fn launch(
    extra: Vec<Arc<dyn Table>>,
    limits: Limits,
    tune: impl FnOnce(&mut WireConfig),
) -> Srv {
    let source = TestSource::product(extra);
    let gate = Arc::new(GateSource {
        inner: source.clone(),
        delay_ms: AtomicU64::new(0),
        held: AtomicBool::new(false),
        waited: AtomicUsize::new(0),
    });
    let mut config = WireConfig::new(Sql::new(gate.clone(), limits));
    tune(&mut config);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(serve(l, config, async move {
        let _ = rx.await;
    }));
    Srv {
        addr,
        stop: Some(tx),
        task: Some(task),
        source,
        gate,
        slow: Arc::default(),
        fast: Arc::default(),
        gen_: Arc::default(),
        trickle: Arc::default(),
    }
}

impl Srv {
    /// Ask the server to stop; returns how long `serve` took to return (the test fails if it does not
    /// within `limit`).
    pub async fn stop(&mut self, limit: Duration) -> Duration {
        let t = Instant::now();
        let _ = self.stop.take().expect("stopped twice").send(());
        tokio::time::timeout(limit, self.task.take().unwrap())
            .await
            .expect("serve did not return in time")
            .expect("serve panicked");
        t.elapsed()
    }
}

impl Drop for Srv {
    fn drop(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

/// Run a test body under a time limit, so a property that stops holding fails instead of hanging.
pub async fn limited<F: std::future::Future>(secs: u64, f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(secs), f)
        .await
        .unwrap_or_else(|_| panic!("the test did not finish within {secs} s"))
}

/// Poll until `cond` holds, up to `limit`.
pub async fn eventually(limit: Duration, what: &str, cond: impl Fn() -> bool) {
    let end = Instant::now() + limit;
    while !cond() {
        assert!(Instant::now() < end, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
