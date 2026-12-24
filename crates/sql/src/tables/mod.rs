//! The tables of the storage engine, as SQL sees them: [`EngineSource`] hands out one table for each scan of
//! the engine, all bound to one snapshot. The conversion rules are in [`convert`] and in the README.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef, TimeUnit};
use nwdb_core::Error;
use nwdb_engine::{Engine, ScanLimits, Snapshot};

use crate::{ErrorClass, ScanIter, ScanRequest, Source, SqlError, Table, TableHints, TimeColumn};
use convert::{Conv, convert, sql_type};

mod annotations;
mod convert;
mod logs;
mod metric_points;
mod metric_series;
mod profile_samples;
mod spans;
mod traces;

/// The batches of an engine scan.
type EngineIter = Box<dyn Iterator<Item = nwdb_core::Result<RecordBatch>> + Send>;

/// Starts the engine's scan of a table: the snapshot, the request, the engine columns wanted (each once,
/// in the order the batches must have them), the limits and the counters.
type ScanFn = fn(
    &Snapshot,
    &ScanRequest,
    &[&'static str],
    ScanLimits,
    &ReadStats,
) -> nwdb_core::Result<EngineIter>;

/// One SQL column and where it comes from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Col {
    /// The SQL name.
    pub name: &'static str,
    /// The name of the engine column it is made from.
    pub source: &'static str,
    /// How.
    pub conv: Conv,
}

/// A column that is the engine column of the same name, converted by `conv`.
pub(crate) const fn col(name: &'static str, conv: Conv) -> Col {
    Col {
        name,
        source: name,
        conv,
    }
}

/// The timestamp twin `name` of the nanosecond column `source`.
pub(crate) const fn twin(name: &'static str, source: &'static str) -> Col {
    Col {
        name,
        source,
        conv: Conv::Time,
    }
}

/// One table: its columns, the engine schema the types come from, and its scan.
pub(crate) struct Spec {
    pub name: &'static str,
    pub columns: &'static [Col],
    /// The engine schema that has every source column.
    pub core: fn() -> SchemaRef,
    /// The nanosecond column and its timestamp twin that carry the time hint, if the scan takes a range.
    pub time: Option<(&'static str, &'static str)>,
    /// The column that may be answered by `column = 'constant'`, if any.
    pub key: Option<&'static str>,
    /// Another such column, for a scan that takes two.
    pub second_key: Option<&'static str>,
    /// Columns that rows can repeat at length; a statement that reads one runs in small batches.
    pub long: &'static [&'static str],
    pub scan: ScanFn,
    schema: OnceLock<SchemaRef>,
}

impl Spec {
    pub(crate) const fn new(
        name: &'static str,
        columns: &'static [Col],
        core: fn() -> SchemaRef,
        time: Option<(&'static str, &'static str)>,
        key: Option<&'static str>,
        scan: ScanFn,
    ) -> Self {
        Self {
            name,
            columns,
            core,
            time,
            key,
            second_key: None,
            long: &[],
            scan,
            schema: OnceLock::new(),
        }
    }

    const fn second_key(mut self, name: &'static str) -> Self {
        self.second_key = Some(name);
        self
    }

    const fn long(mut self, names: &'static [&'static str]) -> Self {
        self.long = names;
        self
    }

    fn index(&self, name: &str) -> usize {
        self.columns
            .iter()
            .position(|c| c.name == name)
            .expect("a hint names a column of the table")
    }

    fn schema(&self) -> SchemaRef {
        self.schema
            .get_or_init(|| {
                let core = (self.core)();
                let fields: Vec<Field> = self
                    .columns
                    .iter()
                    .map(|c| {
                        let src = core
                            .field_with_name(c.source)
                            .expect("a source column is in the engine schema");
                        let nullable = src.is_nullable() || c.conv == Conv::Time;
                        Field::new(c.name, sql_type(src.data_type(), c.conv), nullable)
                    })
                    .collect();
                Arc::new(Schema::new(fields))
            })
            .clone()
    }

    fn hints(&self) -> TableHints {
        let mut hints = TableHints::default();
        if let Some((ns, twin)) = self.time {
            for name in [ns, twin] {
                hints.time.push(TimeColumn {
                    column: self.index(name),
                    unit: TimeUnit::Nanosecond,
                });
            }
        }
        for key in self.key.into_iter().chain(self.second_key) {
            hints.keys.push(self.index(key));
        }
        hints
    }
}

/// Rows of a batch in a statement that reads a column of [`Spec::long`].
const LONG_BATCH_ROWS: usize = 256;

/// The inclusive range of a request, the whole time axis when it has none.
fn range(request: &ScanRequest) -> (i64, i64) {
    request.time.unwrap_or((i64::MIN, i64::MAX))
}

/// What the scans of a source did, for tests and for a server that wants to show it. All counts are since
/// the source was made.
#[derive(Default)]
pub struct ReadStats {
    scans: AtomicU64,
    trace_lookups: AtomicU64,
    rows: AtomicU64,
    batches: AtomicU64,
    json_values: AtomicU64,
    running: AtomicU64,
    stopped: AtomicU64,
    requested: Mutex<BTreeMap<&'static str, Vec<&'static str>>>,
}

/// The counters of [`ReadStats`] at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadCounts {
    /// Engine scans started (a trace answered through the trace index is not one).
    pub scans: u64,
    /// Traces answered through the trace index instead of a scan.
    pub trace_lookups: u64,
    /// Rows the engine returned, before SQL filtered them again.
    pub rows: u64,
    /// Batches the engine returned.
    pub batches: u64,
    /// Values passed to the JSON renderer.
    pub json_values: u64,
    /// Engine scans whose row iterator is still alive.
    pub running: u64,
    /// Engine scans that ended because they were told to stop.
    pub stopped: u64,
}

impl ReadStats {
    /// The counters now.
    pub fn counts(&self) -> ReadCounts {
        ReadCounts {
            scans: self.scans.load(Ordering::SeqCst),
            trace_lookups: self.trace_lookups.load(Ordering::SeqCst),
            rows: self.rows.load(Ordering::SeqCst),
            batches: self.batches.load(Ordering::SeqCst),
            json_values: self.json_values.load(Ordering::SeqCst),
            running: self.running.load(Ordering::SeqCst),
            stopped: self.stopped.load(Ordering::SeqCst),
        }
    }

    /// The engine columns the last scan of `table` asked for, in order.
    pub fn requested(&self, table: &str) -> Option<Vec<String>> {
        let log = self.requested.lock().unwrap_or_else(|e| e.into_inner());
        log.get(table)
            .map(|names| names.iter().map(|n| (*n).to_owned()).collect())
    }
}

/// The tables of the engine, in the order they are listed.
fn specs() -> [&'static Spec; 7] {
    [
        &spans::SPEC,
        &traces::SPEC,
        &logs::SPEC,
        &metric_series::SPEC,
        &metric_points::SPEC,
        &annotations::SPEC,
        &profile_samples::SPEC,
    ]
}

/// The storage engine as a [`Source`]: `spans`, `traces`, `logs`, `metric_series`, `metric_points`,
/// `annotations` and `profile_samples`. Each statement takes one snapshot of the engine and every table of the statement reads it.
pub struct EngineSource {
    engine: Engine,
    stats: Arc<ReadStats>,
}

impl EngineSource {
    /// A source over `engine` (a clone of the handle the server holds).
    pub fn new(engine: Engine) -> Self {
        Self {
            engine,
            stats: Arc::default(),
        }
    }

    /// What the scans of this source did.
    pub fn stats(&self) -> Arc<ReadStats> {
        self.stats.clone()
    }
}

impl Source for EngineSource {
    fn statement(&self) -> Result<Vec<Arc<dyn Table>>, SqlError> {
        let snapshot = self.engine.snapshot();
        Ok(specs()
            .into_iter()
            .map(|spec| {
                Arc::new(EngineTable {
                    spec,
                    snapshot: snapshot.clone(),
                    stats: self.stats.clone(),
                }) as Arc<dyn Table>
            })
            .collect())
    }
}

struct EngineTable {
    spec: &'static Spec,
    snapshot: Snapshot,
    stats: Arc<ReadStats>,
}

impl Table for EngineTable {
    fn name(&self) -> &str {
        self.spec.name
    }

    fn schema(&self) -> SchemaRef {
        self.spec.schema()
    }

    fn hints(&self) -> TableHints {
        self.spec.hints()
    }

    fn batch_rows(&self, columns: &[usize]) -> Option<usize> {
        let long = |&i: &usize| self.spec.long.contains(&self.spec.columns[i].name);
        columns.iter().any(long).then_some(LONG_BATCH_ROWS)
    }

    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError> {
        let spec = self.spec;
        let columns: Vec<Col> = request.columns.iter().map(|&i| spec.columns[i]).collect();
        // The engine is asked for each source column once: a timestamp twin and its nanoseconds share one.
        let mut names: Vec<&'static str> = Vec::new();
        for c in &columns {
            if !names.contains(&c.source) {
                names.push(c.source);
            }
        }
        self.stats
            .requested
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(spec.name, names.clone());
        let limits = ScanLimits {
            stop: request.stop.clone(),
            state_bytes: request.state_bytes,
        };
        let inner =
            (spec.scan)(&self.snapshot, &request, &names, limits, &self.stats).map_err(to_sql)?;
        let schema = spec
            .schema()
            .project(&request.columns)
            .map_err(|e| SqlError::new(ErrorClass::Internal, e.to_string()))?;
        self.stats.running.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Rows {
            inner,
            columns,
            schema: Arc::new(schema),
            stats: self.stats.clone(),
            done: false,
        }))
    }
}

/// The error classes the SQL core expects: a stop is a cancellation, state over the limit is a resource
/// limit, anything else is internal with the engine's message.
fn to_sql(e: Error) -> SqlError {
    match e {
        Error::Unavailable(m) => SqlError::new(ErrorClass::Cancelled, m),
        Error::InvalidArgument(m) => SqlError::new(ErrorClass::ResourceLimit, m),
        other => SqlError::new(ErrorClass::Internal, other.to_string()),
    }
}

/// An engine scan, converted batch by batch.
struct Rows {
    inner: EngineIter,
    columns: Vec<Col>,
    schema: SchemaRef,
    stats: Arc<ReadStats>,
    done: bool,
}

impl Rows {
    fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch, SqlError> {
        let engine_schema = batch.schema();
        let mut arrays = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            let at = engine_schema.index_of(c.source).map_err(|_| {
                SqlError::new(
                    ErrorClass::Internal,
                    format!("the engine returned no column `{}`", c.source),
                )
            })?;
            arrays.push(convert(
                c.conv,
                c.name,
                batch.column(at),
                &self.stats.json_values,
            )?);
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| SqlError::new(ErrorClass::Internal, e.to_string()))
    }
}

impl Iterator for Rows {
    type Item = Result<RecordBatch, SqlError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = match self.inner.next()? {
            Ok(batch) => {
                self.stats
                    .rows
                    .fetch_add(batch.num_rows() as u64, Ordering::SeqCst);
                self.stats.batches.fetch_add(1, Ordering::SeqCst);
                self.convert(&batch)
            }
            Err(e) => {
                if matches!(e, Error::Unavailable(_)) {
                    self.stats.stopped.fetch_add(1, Ordering::SeqCst);
                }
                Err(to_sql(e))
            }
        };
        self.done = item.is_err();
        Some(item)
    }
}

impl Drop for Rows {
    fn drop(&mut self) {
        self.stats.running.fetch_sub(1, Ordering::SeqCst);
    }
}
