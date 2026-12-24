//! The engine of the crate: limits, a fresh session per statement, prepare and a streaming execute.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::array::{ArrayRef, StringBuilder};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::catalog::default_table_source::source_as_provider;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, TryCast};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr,
    PlanProperties, RecordBatchStream, ReplaceChildrenOptions, execute_stream,
};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as Df;
use futures::{FutureExt, Stream, StreamExt};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::Sleep;

use crate::catalog::{self, PgTypes};
use crate::rewrite::HIDDEN;
use crate::scan::Provider;
use crate::statement::{self, MAX_TYPE_DEPTH, Segment, StatementKind};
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
    /// State the table scans of one statement may hold together, divided evenly between its scans and
    /// handed to each table in `ScanRequest::state_bytes`. Default 64 MiB.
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
    /// `cancel` fires, also while rows are flowing; dropping it tells the statement's driver to stop, which
    /// frees the slot once the driver has ended.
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
        let stop = Cancel::new();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (tx, rx) = mpsc::channel(ROW_QUEUE);
        let driver = Driver {
            shared: self.shared.clone(),
            text: self.text.clone(),
            types: self.parameter_types.clone(),
            parameters: parameters.to_vec(),
            deadline: deadline.into(),
            stop: stop.clone(),
            ready: Some(ready_tx),
            tx,
            permit,
        };
        // The permit moves into the closure: when the thread cannot start, it is released here.
        std::thread::Builder::new()
            .name("nwdb-sql-run".into())
            .stack_size(DRIVER_STACK_BYTES)
            .spawn(move || driver.run())
            .map_err(|e| {
                SqlError::new(ErrorClass::Internal, format!("cannot start a thread: {e}"))
            })?;
        let mut deadline = Box::pin(tokio::time::sleep_until(deadline.into()));
        let again = cancel.clone();
        let mut cancelled: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(cancel.cancelled());
        // The statement is parsed and planned on its driver: the caller stops waiting at the deadline or a
        // cancel, whatever the driver is doing. The stream it then gets ends with that error at its first
        // poll, as a stream does when the limit passes later.
        let ready = tokio::select! {
            biased;
            _ = &mut cancelled => None,
            _ = &mut deadline => None,
            r = ready_rx => Some(r.unwrap_or_else(|_| {
                Err(SqlError::new(ErrorClass::Internal, "the statement failed unexpectedly"))
            })),
        };
        let schema = match ready {
            Some(Ok(schema)) => schema,
            Some(Err(e)) => {
                stop.cancel();
                return Err(e);
            }
            None => {
                stop.cancel();
                // A future that has completed is not polled again.
                cancelled = Box::pin(again.cancelled());
                self.schema.clone()
            }
        };
        Ok(RowStream {
            schema,
            rx,
            deadline,
            cancelled,
            stop,
            ended: false,
        })
    }
}

/// Stack of a driver thread. The memory is only used as deep as a statement recurses.
pub(crate) const DRIVER_STACK_BYTES: usize = 64 << 20;

/// Batches in flight between a driver and its [`RowStream`].
const ROW_QUEUE: usize = 2;

/// What a driver sends to its stream.
enum Msg {
    Batch(RecordBatch),
    /// The statement produced all its rows.
    Done,
    Error(SqlError),
}

/// One running statement. It owns a thread (at most `max_statements` exist: the thread holds the slot
/// until it ends) that parses, plans and runs the statement on a current-thread runtime of its own, so
/// no SQL computation runs on the runtime of the caller. The caller's [`RowStream`] only receives.
struct Driver {
    shared: Arc<Shared>,
    text: Arc<str>,
    types: Vec<DataType>,
    parameters: Vec<Option<String>>,
    deadline: tokio::time::Instant,
    stop: Cancel,
    /// The schema of the result, or why there is none; taken once the stream is built.
    ready: Option<oneshot::Sender<Result<SchemaRef, SqlError>>>,
    tx: mpsc::Sender<Msg>,
    permit: OwnedSemaphorePermit,
}

impl Driver {
    fn run(mut self) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        match rt {
            Ok(rt) => {
                rt.block_on(async {
                    // A panic ends the statement with an Internal error; the slot is released below.
                    let ended = AssertUnwindSafe(self.drive()).catch_unwind().await;
                    if let Err(p) = ended {
                        self.send_error(panicked(p)).await;
                    }
                });
                // Waits for the scan threads, which were told to stop when the stream was dropped.
                drop(rt);
            }
            Err(e) => {
                if let Some(ready) = self.ready.take() {
                    let _ = ready.send(Err(SqlError::new(
                        ErrorClass::Internal,
                        format!("cannot start a runtime: {e}"),
                    )));
                }
            }
        }
        drop(self.permit);
    }

    /// Tell the caller the statement failed: as the answer to its wait for the stream if that is still
    /// open, else as the next item of the stream.
    async fn send_error(&mut self, e: SqlError) {
        if let Some(ready) = self.ready.take() {
            let _ = ready.send(Err(e));
            return;
        }
        let stopped = self.stop.clone().cancelled();
        tokio::select! {
            _ = self.tx.send(Msg::Error(e)) => {}
            _ = stopped => {}
        }
    }

    async fn drive(&mut self) {
        let stopped = self.stop.clone().cancelled();
        tokio::pin!(stopped);
        let timeout = tokio::time::sleep_until(self.deadline);
        tokio::pin!(timeout);
        let built = tokio::select! {
            biased;
            _ = &mut stopped => return,
            _ = &mut timeout => return,
            b = build(
                self.shared.clone(),
                self.text.clone(),
                self.types.clone(),
                std::mem::take(&mut self.parameters),
                Halt { stop: self.stop.clone(), deadline: self.deadline.into_std() },
            ) => b,
        };
        let (mut stream, schema, keep) = match built {
            Ok(b) => b,
            Err(e) => return self.send_error(e).await,
        };
        let Some(ready) = self.ready.take() else {
            return;
        };
        if ready.send(Ok(schema.clone())).is_err() {
            return;
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut stopped => return,
                _ = &mut timeout => {
                    let _ = self.tx.try_send(Msg::Error(SqlError::new(
                        ErrorClass::Deadline,
                        "statement ran past its deadline",
                    )));
                    return;
                }
                n = stream.next() => n,
            };
            let msg = match next {
                None => Msg::Done,
                Some(Err(e)) => Msg::Error(e.into()),
                Some(Ok(batch)) => match shown(&batch, &keep, &schema) {
                    Ok(b) => Msg::Batch(b),
                    Err(e) => Msg::Error(e),
                },
            };
            let last = !matches!(msg, Msg::Batch(_));
            tokio::select! {
                biased;
                _ = &mut stopped => return,
                _ = &mut timeout => return,
                sent = self.tx.send(msg) => if sent.is_err() { return },
            }
            if last {
                return;
            }
        }
    }
}

/// Parse, plan, bind and start the stream of a statement.
async fn build(
    shared: Arc<Shared>,
    text: Arc<str>,
    types: Vec<DataType>,
    parameters: Vec<Option<String>>,
    halt: Halt,
) -> Result<(SendableRecordBatchStream, SchemaRef, Vec<usize>), SqlError> {
    let stmt = statement::parse(&text)?
        .statement
        .ok_or_else(|| SqlError::new(ErrorClass::Internal, "statement has no query"))?;
    let planned = shared.plan(stmt).await?;
    let plan = bind(planned.plan, &types, &parameters)?;
    bound_batches(&planned.ctx, &plan)?;
    let df = planned.ctx.execute_logical_plan(plan).await?;
    let task = Arc::new(df.task_ctx());
    // Once the plan is optimized, so that nothing is planned around the wrappers.
    let physical = df
        .create_physical_plan()
        .await?
        .transform_up(|p| Ok(Transformed::yes(halt.wrap(p))))?
        .data;
    let stream = execute_stream(physical, task)?;
    let (schema, keep) = present(stream.schema().as_ref());
    Ok((stream, schema, keep))
}

/// Lowers the batch size of the statement's session when a scan reads columns whose table asks for it
/// ([`Table::batch_rows`]). It holds for every operator of the statement; other statements keep the
/// usual size.
fn bound_batches(ctx: &SessionContext, plan: &LogicalPlan) -> Result<(), SqlError> {
    // Which columns a scan reads is known once the plan is optimized. Only a statement that scans a
    // table with such columns is optimized here as well as for the run.
    if batch_rows(plan)?.is_none() {
        return Ok(());
    }
    if let Some(rows) = batch_rows(&ctx.state().optimize(plan)?)? {
        let state = ctx.state_ref();
        state
            .write()
            .config_mut()
            .options_mut()
            .set("datafusion.execution.batch_size", &rows.to_string())?;
    }
    Ok(())
}

/// The smallest batch size any scan of `plan` asks for; a scan without a projection reads every column.
fn batch_rows(plan: &LogicalPlan) -> Result<Option<usize>, SqlError> {
    let mut least: Option<usize> = None;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            let any: &dyn std::any::Any = provider.as_ref();
            if let Some(provider) = any.downcast_ref::<Provider>() {
                let columns = scan.projection.as_ref().map_or_else(
                    || (0..provider.table.schema().fields().len()).collect(),
                    |p| p.to_vec(),
                );
                if let Some(rows) = provider.table.batch_rows(&columns) {
                    least = Some(least.map_or(rows, |l| l.min(rows)));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(least)
}

/// The stop signal and the deadline of a running statement, as its operators see them.
#[derive(Clone)]
struct Halt {
    stop: Cancel,
    deadline: Instant,
}

impl Halt {
    fn wrap(&self, inner: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Halting {
            inner,
            halt: self.clone(),
        })
    }

    fn error(&self) -> Option<SqlError> {
        if self.stop.0.flag.load(Ordering::SeqCst) {
            Some(SqlError::new(ErrorClass::Cancelled, "statement cancelled"))
        } else if Instant::now() >= self.deadline {
            Some(SqlError::new(
                ErrorClass::Deadline,
                "statement ran past its deadline",
            ))
        } else {
            None
        }
    }
}

/// An operator of the physical plan whose output stream looks at the statement's stop signal and
/// deadline before each batch, so that an operator that pulls batches in a loop (a join feeding an
/// aggregate without ever returning `Pending`) ends within one batch of work once the statement is told
/// to stop. Every operator gets one once the plan is optimized; it shows, counts, describes and
/// downcasts as the operator it wraps, so results, `EXPLAIN` and `EXPLAIN ANALYZE` are unchanged.
struct Halting {
    inner: Arc<dyn ExecutionPlan>,
    halt: Halt,
}

impl std::fmt::Debug for Halting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.inner, f)
    }
}

impl DisplayAs for Halting {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.inner.fmt_as(t, f)
    }
}

impl ExecutionPlan for Halting {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.inner.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inner.children()
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self
            .halt
            .wrap(self.inner.clone().replace_children(children, options)?))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self.halt.wrap(self.inner.clone().reset_state()?))
    }

    fn with_new_state(
        &self,
        state: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner.with_new_state(state).map(|p| self.halt.wrap(p))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        Ok(Box::pin(Halted {
            inner: self.inner.execute(partition, ctx)?,
            halt: self.halt.clone(),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.inner.metrics()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }
}

/// The output stream of a [`Halting`] operator.
struct Halted {
    inner: SendableRecordBatchStream,
    halt: Halt,
}

impl Stream for Halted {
    type Item = datafusion::common::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(e) = self.halt.error() {
            return Poll::Ready(Some(Err(DataFusionError::External(Box::new(e)))));
        }
        self.inner.poll_next_unpin(cx)
    }
}

impl RecordBatchStream for Halted {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

/// A batch with the columns a client sees.
fn shown(batch: &RecordBatch, keep: &[usize], schema: &SchemaRef) -> Result<RecordBatch, SqlError> {
    batch
        .project(keep)
        .and_then(|b| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                b.columns().to_vec(),
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
            )
        })
        .map_err(|e| SqlError::new(ErrorClass::Internal, e.to_string()))
}

/// Runs a job of a planning thread; a panic in it is an `Internal` error of that statement.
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
        let budget = Arc::new(AtomicUsize::new(self.limits.scan_state_bytes));
        catalog::install(&ctx, &tables, budget.clone(), self.limits.memory_bytes);
        let plan = ctx.state().statement_to_plan(stmt).await?;
        // Before anything else walks the plan: it is a tree whose shared parts (a CTE read twice) count
        // once for each use, as every later stage sees them.
        plan_budget(&plan)?;
        // Every result column, before a description, an encoder or a formatter is built from it.
        shallow(plan.schema().fields().iter().map(|f| f.data_type()))?;
        // The scan state budget of the statement is divided between its scans, which all exist at once.
        let scans = storage_scans(&plan)?;
        budget.store(
            self.limits.scan_state_bytes / scans.max(1),
            Ordering::Relaxed,
        );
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

/// Scans of storage tables one statement may hold at once; each has a thread and its own state.
pub(crate) const MAX_SCANS: usize = 8;

/// Nodes a logical plan may have: plan nodes and the nodes of their expressions, sub-queries included,
/// a part shared by two uses counted for each. An IN list of 65,536 literals fits.
pub(crate) const MAX_PLAN_NODES: usize = 70_000;
/// Levels of a logical plan on one path from its root, plan and expression nodes.
pub(crate) const MAX_PLAN_DEPTH: usize = 1_000;
/// The nodes of a logical plan, each counted once for each level it is nested in: the optimizer takes
/// time that grows with it (a chain of `n` operators weighs about `n * n`).
pub(crate) const MAX_PLAN_WEIGHT: usize = 600_000;

/// The size of a plan, counted until the first limit is passed, so the count costs at most the limits.
#[derive(Default)]
struct PlanSize {
    nodes: usize,
    depth: usize,
    deepest: usize,
    weight: usize,
    /// A cast to a type that nests more than [`MAX_TYPE_DEPTH`] levels was seen.
    deep_type: bool,
}

impl PlanSize {
    fn enter(&mut self) -> TreeNodeRecursion {
        self.nodes += 1;
        self.depth += 1;
        self.deepest = self.deepest.max(self.depth);
        self.weight = self.weight.saturating_add(self.depth);
        if self.over() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        }
    }

    fn over(&self) -> bool {
        self.nodes > MAX_PLAN_NODES
            || self.deepest > MAX_PLAN_DEPTH
            || self.weight > MAX_PLAN_WEIGHT
            || self.deep_type
    }
}

impl<'n> TreeNodeVisitor<'n> for PlanSize {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &'n LogicalPlan) -> datafusion::common::Result<TreeNodeRecursion> {
        if self.enter() == TreeNodeRecursion::Stop {
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|e| e.visit(&mut ExprSize(self)))
    }

    fn f_up(&mut self, _: &'n LogicalPlan) -> datafusion::common::Result<TreeNodeRecursion> {
        self.depth -= 1;
        Ok(TreeNodeRecursion::Continue)
    }
}

struct ExprSize<'a>(&'a mut PlanSize);

impl<'n> TreeNodeVisitor<'n> for ExprSize<'_> {
    type Node = Expr;

    fn f_down(&mut self, e: &'n Expr) -> datafusion::common::Result<TreeNodeRecursion> {
        if let Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) = e {
            self.0.deep_type |= too_deep(field.data_type(), MAX_TYPE_DEPTH);
        }
        Ok(self.0.enter())
    }

    fn f_up(&mut self, _: &'n Expr) -> datafusion::common::Result<TreeNodeRecursion> {
        self.0.depth -= 1;
        Ok(TreeNodeRecursion::Continue)
    }
}

/// A plan over [`MAX_PLAN_NODES`], [`MAX_PLAN_DEPTH`] or [`MAX_PLAN_WEIGHT`] is `TooComplex`. The walk
/// recurses through the library's guarded recursion, which grows the stack on the heap when it runs low.
fn plan_budget(plan: &LogicalPlan) -> Result<(), SqlError> {
    let mut size = PlanSize::default();
    plan.visit_with_subqueries(&mut size)?;
    if size.deep_type {
        return Err(deep_type());
    }
    if size.over() {
        return Err(SqlError::new(
            ErrorClass::TooComplex,
            format!(
                "statement is too complex: its plan has more than {MAX_PLAN_NODES} nodes, nests more \
                 than {MAX_PLAN_DEPTH} levels or weighs more than {MAX_PLAN_WEIGHT}"
            ),
        ));
    }
    Ok(())
}

/// Whether `t` nests more than `left` levels of lists, structs, maps, unions or dictionaries. It stops at
/// the limit, so it recurses at most that deep.
fn too_deep(t: &DataType, left: usize) -> bool {
    let inner: Vec<&DataType> = match t {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => vec![f.data_type()],
        DataType::Struct(fs) => fs.iter().map(|f| f.data_type()).collect(),
        DataType::Union(fs, _) => fs.iter().map(|(_, f)| f.data_type()).collect(),
        DataType::Dictionary(_, v) => vec![v.as_ref()],
        DataType::RunEndEncoded(_, v) => vec![v.data_type()],
        _ => return false,
    };
    left == 0 || inner.into_iter().any(|t| too_deep(t, left - 1))
}

fn deep_type() -> SqlError {
    SqlError::new(
        ErrorClass::TooComplex,
        format!("statement is too complex: a type in it nests more than {MAX_TYPE_DEPTH} levels"),
    )
}

/// Types of result columns and parameters nest at most [`MAX_TYPE_DEPTH`] levels.
fn shallow<'a>(types: impl IntoIterator<Item = &'a DataType>) -> Result<(), SqlError> {
    match types.into_iter().any(|t| too_deep(t, MAX_TYPE_DEPTH)) {
        true => Err(deep_type()),
        false => Ok(()),
    }
}

/// The number of scans of storage tables in the plan (subqueries included; catalog tables are in memory
/// and do not count). More than [`MAX_SCANS`] is an error.
fn storage_scans(plan: &LogicalPlan) -> Result<usize, SqlError> {
    let mut scans = 0;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            let any: &dyn std::any::Any = provider.as_ref();
            if any.is::<Provider>() {
                scans += 1;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if scans > MAX_SCANS {
        return Err(SqlError::new(
            ErrorClass::TooComplex,
            format!(
                "statement is too complex: it reads {scans} storage tables at once, at most {MAX_SCANS} are allowed"
            ),
        ));
    }
    Ok(scans)
}

/// A fresh session: PostgreSQL dialect, UTC, one partition, a memory pool of its own and no spilling.
pub(crate) fn session(limits: &Limits) -> Result<SessionContext, SqlError> {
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
    let types: Vec<DataType> = (1..=count)
        .map(|i| {
            found
                .get(&format!("${i}"))
                .cloned()
                .flatten()
                .or_else(|| hints.get(i - 1).cloned().flatten())
                .unwrap_or(DataType::Utf8)
        })
        .collect();
    shallow(&types)?;
    Ok(types)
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
                ErrorClass::DataException,
                format!("invalid value for parameter ${}: {e}", i + 1),
            )
        };
        values.push(match p {
            None => ScalarValue::try_from(dt).map_err(bad)?,
            Some(s) => match dt {
                DataType::List(item) => list_value(s, item.data_type()).map_err(bad)?,
                DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
                    nanoseconds(s, zone.clone()).map_err(bad)?
                }
                _ => ScalarValue::try_from_string(s.clone(), dt).map_err(bad)?,
            },
        });
    }
    Ok(plan.with_param_values(values)?)
}

/// A timestamp parameter the planner typed in nanoseconds from the column it is compared with. The wire
/// carries 0001-01-01 to 9999-12-31, which nanoseconds in 64 bits do not: a time outside 1677-09-21 to
/// 2262-04-11 becomes the earliest or the latest nanosecond, before or after every stored time.
fn nanoseconds(
    text: &str,
    zone: Option<Arc<str>>,
) -> Result<ScalarValue, datafusion::error::DataFusionError> {
    let exact = ScalarValue::try_from_string(
        text.to_string(),
        &DataType::Timestamp(TimeUnit::Nanosecond, zone.clone()),
    );
    if exact.is_ok() {
        return exact;
    }
    match ScalarValue::try_from_string(
        text.to_string(),
        &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
    )? {
        ScalarValue::TimestampMicrosecond(v, _) => Ok(ScalarValue::TimestampNanosecond(
            v.map(|m| m.saturating_mul(1_000)),
            zone,
        )),
        _ => exact,
    }
}

/// A one-dimensional array in PostgreSQL's text form, `{a,"b c",NULL}`, as a list of `item` values. The
/// elements are gathered as one text array and cast to `item` together: about the size of the text, not
/// a value of the library for each element.
fn list_value(
    text: &str,
    item: &DataType,
) -> Result<ScalarValue, datafusion::error::DataFusionError> {
    let bad = || datafusion::error::DataFusionError::Plan("malformed array literal".to_string());
    let inner = text
        .trim()
        .strip_prefix('{')
        .and_then(|t| t.strip_suffix('}'))
        .ok_or_else(bad)?;
    let mut elements = StringBuilder::with_capacity(0, inner.len());
    // An element is NULL when it is the unquoted word NULL; unquoted elements are trimmed.
    let mut push = |cur: &mut String, quoted: bool| {
        if quoted {
            elements.append_value(cur.as_str());
        } else if cur.trim().eq_ignore_ascii_case("null") {
            elements.append_null();
        } else {
            elements.append_value(cur.trim());
        }
        cur.clear();
    };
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
                push(&mut cur, quoted);
                quoted = false;
            }
            c => cur.push(c),
        }
    }
    if in_quotes {
        return Err(bad());
    }
    if any {
        push(&mut cur, quoted);
    }
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    let values: ArrayRef = cast_with_options(&elements.finish(), item, &strict)?;
    Ok(SingleRowListArrayBuilder::new(values)
        .with_nullable(true)
        .build_list_scalar())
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
/// the statement's driver, which frees the slot once it has ended.
pub struct RowStream {
    schema: SchemaRef,
    rx: mpsc::Receiver<Msg>,
    deadline: Pin<Box<Sleep>>,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    stop: Cancel,
    ended: bool,
}

impl Drop for RowStream {
    fn drop(&mut self) {
        self.stop.cancel();
    }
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
        self.ended = true;
        self.stop.cancel();
        self.rx.close();
    }

    /// The error of a stream whose limits have passed, if they have; ends the statement.
    fn expiry(&mut self, cx: &mut Context<'_>) -> Option<SqlError> {
        let error = if self.cancelled.as_mut().poll(cx).is_ready() {
            SqlError::new(ErrorClass::Cancelled, "statement cancelled")
        } else if self.deadline.as_mut().poll(cx).is_ready() {
            SqlError::new(ErrorClass::Deadline, "statement ran past its deadline")
        } else {
            return None;
        };
        self.finish();
        Some(error)
    }

    /// Resolves with the `Deadline` or `Cancelled` error once either happens while the stream is open,
    /// and ends the statement. The stream only notices them when it is polled, so a caller that is
    /// blocked on its own output waits on this too. Never resolves for a stream that has ended.
    pub(crate) async fn expired(&mut self) -> SqlError {
        std::future::poll_fn(|cx| {
            if self.ended {
                return Poll::Pending;
            }
            match self.expiry(cx) {
                Some(e) => Poll::Ready(e),
                None => Poll::Pending,
            }
        })
        .await
    }
}

impl Stream for RowStream {
    type Item = Result<RecordBatch, SqlError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.ended {
            return Poll::Ready(None);
        }
        // The limits are checked before the data, so a fast producer cannot starve them.
        if let Some(e) = this.expiry(cx) {
            return Poll::Ready(Some(Err(e)));
        }
        match this.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Msg::Batch(b))) => Poll::Ready(Some(Ok(b))),
            Poll::Ready(Some(Msg::Done)) => {
                this.finish();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Msg::Error(e))) => {
                this.finish();
                Poll::Ready(Some(Err(e)))
            }
            // The driver ended without a word: the deadline passed in the driver a moment before the
            // timer of this side did, or it failed.
            Poll::Ready(None) => {
                let late = tokio::time::Instant::now() >= this.deadline.deadline();
                this.finish();
                Poll::Ready(Some(Err(if late {
                    SqlError::new(ErrorClass::Deadline, "statement ran past its deadline")
                } else {
                    SqlError::new(ErrorClass::Internal, "the statement failed unexpectedly")
                })))
            }
        }
    }
}
