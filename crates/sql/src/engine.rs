//! The engine of the crate: limits, a fresh session per statement, prepare and a streaming execute.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder};
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as Df;
use futures::Stream;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;

use crate::catalog::{self, PgTypes};
use crate::rewrite::HIDDEN;
use crate::statement::{self, Segment, StatementKind};
use crate::table::{Source, Table};
use crate::threads::Threads;
use crate::{ErrorClass, SqlError};

/// How long a statement over the concurrency cap waits for a free slot before it fails.
pub const STATEMENT_WAIT: Duration = Duration::from_secs(1);

/// Per-statement and global limits.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Memory the operators of one statement may hold (hash tables, sort buffers). Over it the statement
    /// fails; nothing spills to disk. Default 256 MiB.
    pub memory_bytes: usize,
    /// Wall-clock time of one statement from the start of `execute`, rows streaming included. Default 60 s.
    pub deadline: Duration,
    /// Statements running at once; one more waits [`STATEMENT_WAIT`] and then fails. Default 8.
    pub max_statements: usize,
    /// State a single table scan may hold, handed to the table in `ScanRequest::state_bytes`. Default 64 MiB.
    pub scan_state_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            memory_bytes: 256 << 20,
            deadline: Duration::from_secs(60),
            max_statements: 8,
            scan_state_bytes: 64 << 20,
        }
    }
}

/// Parameters a statement may have: the count of a Bind message is 16 bits.
pub(crate) const MAX_PARAMETERS: usize = 65_535;

struct Shared {
    source: Arc<dyn Source>,
    limits: Limits,
    slots: Arc<Semaphore>,
    threads: Threads,
}

/// The SQL engine over one [`Source`]. Cheap to clone; clones share the concurrency cap.
#[derive(Clone)]
pub struct Sql {
    shared: Arc<Shared>,
}

impl Sql {
    /// An engine reading `source` under `limits`.
    pub fn new(source: Arc<dyn Source>, limits: Limits) -> Self {
        Self {
            shared: Arc::new(Shared {
                slots: Arc::new(Semaphore::new(limits.max_statements)),
                threads: Threads::new(),
                source,
                limits,
            }),
        }
    }

    /// Cut a text into its statements. Runs on the planning threads (see the README), so the caller's
    /// runtime does not spend its threads or its stack on the text.
    pub(crate) async fn split(&self, sql: &str) -> Result<Vec<Segment>, SqlError> {
        let sql = sql.to_string();
        self.shared
            .threads
            .run(move |_| statement::split(&sql))
            .await?
    }

    /// Parse and plan `sql` without running it. `parameter_types` are hints for `$n` placeholders whose type
    /// the planner cannot infer from the statement; an inferred type wins over a hint. The text is parsed
    /// and planned on a thread of the engine, with a stack of its own; only the text is kept.
    pub async fn prepare(
        &self,
        sql: &str,
        parameter_types: &[Option<DataType>],
    ) -> Result<Prepared, SqlError> {
        let text: Arc<str> = sql.into();
        let shared = self.shared.clone();
        let hints = parameter_types.to_vec();
        let job_text = text.clone();
        let (kind, schema, parameter_types) = self
            .shared
            .threads
            .run(move |handle| -> Result<_, SqlError> {
                guarded_job(|| {
                    let parsed = statement::parse(&job_text)?;
                    let mut schema = Arc::new(Schema::empty());
                    let mut types = vec![];
                    if let Some(stmt) = parsed.statement {
                        let planned = handle.block_on(shared.plan(stmt))?;
                        types = parameter_types_of(&planned.plan, &hints)?;
                        // A placeholder has no type in the plan: the columns computed from one are typed
                        // once the placeholders carry the types they are bound with.
                        let typed = bind(planned.plan.clone(), &types, &vec![None; types.len()])
                            .unwrap_or(planned.plan);
                        schema = present(typed.schema().as_arrow()).0;
                    }
                    Ok((parsed.kind, schema, types))
                })
            })
            .await??;
        Ok(Prepared {
            shared: self.shared.clone(),
            kind,
            text,
            schema,
            parameter_types,
        })
    }
}

/// A planned statement.
///
/// It keeps the text, not the syntax tree (which costs a multiple of the text): every run parses and plans
/// again.
pub struct Prepared {
    shared: Arc<Shared>,
    kind: StatementKind,
    text: Arc<str>,
    schema: SchemaRef,
    parameter_types: Vec<DataType>,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prepared")
            .field("kind", &self.kind)
            .finish()
    }
}

impl Prepared {
    /// Who answers the statement.
    pub fn kind(&self) -> StatementKind {
        self.kind
    }

    /// The result columns, named as PostgreSQL names them; empty for a control statement.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// The type of each `$n` parameter (text if neither the planner nor a hint knew).
    pub fn parameter_types(&self) -> &[DataType] {
        &self.parameter_types
    }

    /// Run the statement with text parameters (`None` is NULL). Every run plans again in a fresh session
    /// over a fresh `Source::statement()`, so a prepared statement holds no snapshot between runs. The
    /// returned stream ends with an error of class `Deadline` or `Cancelled` when the deadline passes or
    /// `cancel` fires, also while rows are flowing; dropping it stops the scans.
    pub async fn execute(
        &self,
        parameters: &[Option<String>],
        cancel: Cancel,
    ) -> Result<RowStream, SqlError> {
        if self.kind != StatementKind::Query {
            return Err(SqlError::new(
                ErrorClass::Internal,
                "a control statement is answered by the caller, not executed",
            ));
        }
        if parameters.len() != self.parameter_types.len() {
            return Err(SqlError::new(
                ErrorClass::Syntax,
                format!(
                    "the statement takes {} parameters, {} given",
                    self.parameter_types.len(),
                    parameters.len()
                ),
            ));
        }
        let limits = &self.shared.limits;
        let deadline = Instant::now() + limits.deadline;
        let permit =
            tokio::time::timeout(STATEMENT_WAIT, self.shared.slots.clone().acquire_owned())
                .await
                .map_err(|_| {
                    SqlError::new(
                        ErrorClass::ResourceLimit,
                        format!(
                            "too many statements are running (at most {})",
                            limits.max_statements
                        ),
                    )
                })?
                .map_err(|_| SqlError::new(ErrorClass::Internal, "statement slots closed"))?;
        let shared = self.shared.clone();
        let text = self.text.clone();
        let types = self.parameter_types.clone();
        let parameters = parameters.to_vec();
        let (ctx, plan) = self
            .shared
            .threads
            .run(move |handle| -> Result<_, SqlError> {
                guarded_job(|| {
                    let stmt = statement::parse(&text)?.statement.ok_or_else(|| {
                        SqlError::new(ErrorClass::Internal, "statement has no query")
                    })?;
                    let planned = handle.block_on(shared.plan(stmt))?;
                    let plan = bind(planned.plan, &types, &parameters)?;
                    Ok((planned.ctx, plan))
                })
            })
            .await??;
        let stream = guarded(async {
            let df = ctx.execute_logical_plan(plan).await?;
            Ok(df.execute_stream().await?)
        })
        .await?;
        let (schema, keep) = present(stream.schema().as_ref());
        Ok(RowStream {
            schema,
            keep,
            inner: Some(stream),
            deadline: Box::pin(tokio::time::sleep_until(deadline.into())),
            cancelled: Box::pin(cancel.cancelled()),
            permit: Some(permit),
        })
    }
}

/// A panic while a statement is prepared or run ends that statement with an `Internal` error; the
/// process, the slots and the engine are unharmed.
async fn guarded<T>(f: impl Future<Output = Result<T, SqlError>>) -> Result<T, SqlError> {
    use futures::FutureExt;
    AssertUnwindSafe(f)
        .catch_unwind()
        .await
        .unwrap_or_else(|p| Err(panicked(p)))
}

/// [`guarded`] for a job on a planning thread.
fn guarded_job<T>(f: impl FnOnce() -> Result<T, SqlError>) -> Result<T, SqlError> {
    std::panic::catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|p| Err(panicked(p)))
}

fn panicked(payload: Box<dyn std::any::Any + Send>) -> SqlError {
    let what = payload
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    SqlError::new(
        ErrorClass::Internal,
        format!("the statement failed unexpectedly\n{what}"),
    )
}

struct Planned {
    ctx: SessionContext,
    plan: LogicalPlan,
}

impl Shared {
    /// A fresh session over the tables of one `Source::statement()` call, and the checked plan.
    async fn plan(&self, stmt: Df) -> Result<Planned, SqlError> {
        let tables = self.source.statement()?;
        validate(&tables)?;
        let ctx = session(&self.limits)?;
        catalog::install(&ctx, &tables, self.limits.scan_state_bytes);
        let plan = ctx.state().statement_to_plan(stmt).await?;
        // Every statement goes through this check: DDL, DML, COPY and engine statements are refused.
        SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_copy(false)
            .with_allow_statements(false)
            .verify_plan(&plan)
            .map_err(|e| SqlError::new(ErrorClass::ReadOnly, e.to_string()))?;
        Ok(Planned { ctx, plan })
    }
}

/// A fresh session: PostgreSQL dialect, UTC, one partition, a memory pool of its own and no spilling.
fn session(limits: &Limits) -> Result<SessionContext, SqlError> {
    let runtime = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_memory_limit(limits.memory_bytes, 1.0)
        .build_arc()?;
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("nwdb", "public")
        .with_information_schema(false)
        .with_target_partitions(1)
        .set_str("datafusion.sql_parser.dialect", "postgresql")
        .set_str("datafusion.execution.time_zone", "UTC");
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_type_planner(Arc::new(PgTypes))
        .build();
    Ok(SessionContext::new_with_state(state))
}

/// Names are lower case and unique, timestamps are UTC: what clients and the catalog rely on.
fn validate(tables: &[Arc<dyn Table>]) -> Result<(), SqlError> {
    let bad = |m: String| Err(SqlError::new(ErrorClass::Internal, m));
    for (i, t) in tables.iter().enumerate() {
        if t.name() != t.name().to_lowercase() {
            return bad(format!("table name `{}` is not lower case", t.name()));
        }
        if tables[..i].iter().any(|o| o.name() == t.name()) {
            return bad(format!("table `{}` is listed twice", t.name()));
        }
        for f in t.schema().fields() {
            if let DataType::Timestamp(_, tz) = f.data_type()
                && tz.as_deref() != Some("UTC")
            {
                return bad(format!(
                    "column `{}.{}` is a timestamp that is not in UTC",
                    t.name(),
                    f.name()
                ));
            }
        }
    }
    Ok(())
}

/// The type of every `$n` up to the highest one used.
fn parameter_types_of(
    plan: &LogicalPlan,
    hints: &[Option<DataType>],
) -> Result<Vec<DataType>, SqlError> {
    let found = plan.get_parameter_types()?;
    let count = found
        .keys()
        .filter_map(|k| k.strip_prefix('$')?.parse::<usize>().ok())
        .max()
        .unwrap_or(0);
    if count > MAX_PARAMETERS {
        return Err(SqlError::new(
            ErrorClass::TooComplex,
            format!(
                "statement is too complex: it uses parameter ${count}, at most {MAX_PARAMETERS} parameters are allowed"
            ),
        ));
    }
    Ok((1..=count)
        .map(|i| {
            found
                .get(&format!("${i}"))
                .cloned()
                .flatten()
                .or_else(|| hints.get(i - 1).cloned().flatten())
                .unwrap_or(DataType::Utf8)
        })
        .collect())
}

fn bind(
    plan: LogicalPlan,
    types: &[DataType],
    parameters: &[Option<String>],
) -> Result<LogicalPlan, SqlError> {
    if parameters.is_empty() {
        return Ok(plan);
    }
    let mut values = Vec::with_capacity(parameters.len());
    for (i, (p, dt)) in parameters.iter().zip(types).enumerate() {
        let bad = |e: datafusion::error::DataFusionError| {
            SqlError::new(
                ErrorClass::Syntax,
                format!("invalid value for parameter ${}: {e}", i + 1),
            )
        };
        values.push(match p {
            None => ScalarValue::try_from(dt).map_err(bad)?,
            Some(s) => match dt {
                DataType::List(item) => list_value(s, item.data_type()).map_err(bad)?,
                _ => ScalarValue::try_from_string(s.clone(), dt).map_err(bad)?,
            },
        });
    }
    Ok(plan.with_param_values(values)?)
}

/// A one-dimensional array in PostgreSQL's text form, `{a,"b c",NULL}`, as a list of `item` values.
fn list_value(
    text: &str,
    item: &DataType,
) -> Result<ScalarValue, datafusion::error::DataFusionError> {
    let bad =
        || datafusion::error::DataFusionError::Plan(format!("malformed array literal: {text}"));
    let inner = text
        .trim()
        .strip_prefix('{')
        .and_then(|t| t.strip_suffix('}'))
        .ok_or_else(bad)?;
    // (element text, whether it was quoted)
    let mut elements: Vec<(String, bool)> = vec![];
    let (mut cur, mut quoted, mut in_quotes, mut any) = (String::new(), false, false, false);
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        any = true;
        match c {
            '\\' => cur.push(chars.next().ok_or_else(bad)?),
            '"' => {
                in_quotes = !in_quotes;
                quoted = true;
            }
            ',' if !in_quotes => {
                elements.push((std::mem::take(&mut cur), quoted));
                quoted = false;
            }
            c => cur.push(c),
        }
    }
    if in_quotes {
        return Err(bad());
    }
    if any {
        elements.push((cur, quoted));
    }
    let mut values = Vec::with_capacity(elements.len());
    for (e, quoted) in elements {
        values.push(if !quoted && e.trim().eq_ignore_ascii_case("null") {
            ScalarValue::try_from(item)?
        } else if quoted {
            ScalarValue::try_from_string(e, item)?
        } else {
            ScalarValue::try_from_string(e.trim().to_string(), item)?
        });
    }
    Ok(ScalarValue::List(ScalarValue::new_list_nullable(
        &values, item,
    )))
}

/// The schema a client sees and the columns that stay: the text of a name before [`HIDDEN`] is shown, a
/// column whose name starts with it is helper data and is dropped.
fn present(schema: &Schema) -> (SchemaRef, Vec<usize>) {
    let mut keep = vec![];
    let mut fields = vec![];
    for (i, f) in schema.fields().iter().enumerate() {
        if f.name().starts_with(HIDDEN) {
            continue;
        }
        let shown = f.name().split(HIDDEN).next().unwrap_or("").to_string();
        keep.push(i);
        fields.push(f.as_ref().clone().with_name(shown));
    }
    (
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        keep,
    )
}

/// Cancels a running statement from outside. Clones share the state; cancelling is permanent.
#[derive(Clone, Default)]
pub struct Cancel(Arc<CancelState>);

#[derive(Default)]
struct CancelState {
    flag: AtomicBool,
    notify: Notify,
}

impl Cancel {
    /// A handle not yet cancelled.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancel every statement that holds this handle.
    pub fn cancel(&self) {
        self.0.flag.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }

    pub(crate) async fn cancelled(self) {
        // A Notified created before the flag is read cannot miss notify_waiters.
        let notified = self.0.notify.notified();
        if !self.0.flag.load(Ordering::SeqCst) {
            notified.await;
        }
    }
}

/// The rows of a running statement. Ends with an error after the deadline or a cancel; dropping it stops
/// the table scans and frees the statement's slot.
pub struct RowStream {
    schema: SchemaRef,
    keep: Vec<usize>,
    inner: Option<SendableRecordBatchStream>,
    deadline: Pin<Box<Sleep>>,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    permit: Option<OwnedSemaphorePermit>,
}

impl RowStream {
    /// The result columns, as `Prepared::schema`.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// When the statement's deadline passes.
    pub(crate) fn deadline_at(&self) -> tokio::time::Instant {
        self.deadline.deadline()
    }

    fn finish(&mut self) {
        self.inner = None;
        self.permit = None;
    }

    /// Resolves with the `Deadline` or `Cancelled` error once either happens while the stream is open,
    /// and ends the statement (scans stopped, slot freed). The stream only notices them when it is
    /// polled, so a caller that is blocked on its own output waits on this too. Never resolves for a
    /// stream that has ended.
    pub(crate) async fn expired(&mut self) -> SqlError {
        std::future::poll_fn(|cx| {
            if self.inner.is_none() {
                return Poll::Pending;
            }
            if self.cancelled.as_mut().poll(cx).is_ready() {
                self.finish();
                return Poll::Ready(SqlError::new(ErrorClass::Cancelled, "statement cancelled"));
            }
            if self.deadline.as_mut().poll(cx).is_ready() {
                self.finish();
                return Poll::Ready(SqlError::new(
                    ErrorClass::Deadline,
                    "statement ran past its deadline",
                ));
            }
            Poll::Pending
        })
        .await
    }
}

impl Stream for RowStream {
    type Item = Result<RecordBatch, SqlError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.inner.is_none() {
            return Poll::Ready(None);
        }
        // The limits are checked before the data, so a fast producer cannot starve them.
        if this.cancelled.as_mut().poll(cx).is_ready() {
            this.finish();
            return Poll::Ready(Some(Err(SqlError::new(
                ErrorClass::Cancelled,
                "statement cancelled",
            ))));
        }
        if this.deadline.as_mut().poll(cx).is_ready() {
            this.finish();
            return Poll::Ready(Some(Err(SqlError::new(
                ErrorClass::Deadline,
                "statement ran past its deadline",
            ))));
        }
        let inner = this.inner.as_mut().expect("checked above");
        let polled = catch_unwind(AssertUnwindSafe(|| inner.as_mut().poll_next(cx)));
        let own = |p| datafusion::error::DataFusionError::External(Box::new(panicked(p)));
        match polled.unwrap_or_else(|p| Poll::Ready(Some(Err(own(p))))) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.finish();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(e))) => {
                this.finish();
                Poll::Ready(Some(Err(e.into())))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let shown = batch
                    .project(&this.keep)
                    .and_then(|b| {
                        RecordBatch::try_new_with_options(
                            this.schema.clone(),
                            b.columns().to_vec(),
                            &arrow_array::RecordBatchOptions::new()
                                .with_row_count(Some(b.num_rows())),
                        )
                    })
                    .map_err(|e| SqlError::new(ErrorClass::Internal, e.to_string()));
                Poll::Ready(Some(shown))
            }
        }
    }
}
