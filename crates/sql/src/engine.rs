//! Session construction and the statement pipeline: parse, plan, refuse, execute.

use std::sync::Arc;

use datafusion::common::{Result, ScalarValue};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

/// Runtime environment and configuration shared by every kind of session.
pub fn base(
    mem_limit: Option<usize>,
) -> (
    SessionConfig,
    Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) {
    let mut rt = RuntimeEnvBuilder::new().with_disk_manager_builder(
        DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
    );
    if let Some(limit) = mem_limit {
        rt = rt.with_memory_limit(limit, 1.0);
    }
    let rt = rt.build_arc().expect("runtime env");
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("nwdb", "public")
        .with_information_schema(true)
        .with_target_partitions(4)
        .set_str("datafusion.sql_parser.dialect", "postgresql");
    (config, rt)
}

/// A fresh session for one statement: optional memory cap, no spilling, PostgreSQL dialect.
pub fn new_session(mem_limit: Option<usize>) -> SessionContext {
    let (config, rt) = base(mem_limit);
    SessionContext::new_with_config_rt(config, rt)
}

/// Read-only: no DDL, no DML, no COPY, no SET/transaction statements.
pub fn sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false)
}

/// Parse, plan and check one statement.
pub async fn plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan> {
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let stmt = state.sql_to_statement(sql, &dialect)?;
    let plan = state.statement_to_plan(stmt).await?;
    sql_options().verify_plan(&plan)?;
    Ok(plan)
}

/// Start executing a checked plan.
pub async fn execute(ctx: &SessionContext, plan: LogicalPlan) -> Result<SendableRecordBatchStream> {
    ctx.execute_logical_plan(plan).await?.execute_stream().await
}

/// Parse text parameters into the types the planner inferred for `$1`, `$2`, ...
pub fn bind_text_params(plan: LogicalPlan, params: &[Option<String>]) -> Result<LogicalPlan> {
    let types = plan.get_parameter_types()?;
    let mut values = Vec::with_capacity(params.len());
    for (i, p) in params.iter().enumerate() {
        let dt = types.get(&format!("${}", i + 1)).cloned().flatten();
        values.push(match (p, dt) {
            (None, Some(dt)) => ScalarValue::try_from(&dt)?,
            (None, None) => ScalarValue::Utf8(None),
            (Some(s), Some(dt)) => ScalarValue::try_from_string(s.clone(), &dt)?,
            (Some(s), None) => ScalarValue::Utf8(Some(s.clone())),
        });
    }
    plan.with_param_values(values)
}

/// Collect a stream into batches.
pub async fn collect(
    stream: SendableRecordBatchStream,
) -> Result<Vec<datafusion::arrow::array::RecordBatch>> {
    use futures::TryStreamExt;
    stream.try_collect().await
}

/// Convenience for tests: run one statement to completion.
pub async fn run(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Vec<datafusion::arrow::array::RecordBatch>> {
    let p = plan(ctx, sql).await?;
    collect(execute(ctx, p).await?).await
}

/// Keeps `Arc` in the public surface of this module for callers that share a session.
pub type SharedSession = Arc<SessionContext>;

/// Where a statement failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// The SQL text did not parse (or no statement was present).
    Parse,
    /// The planner rejected it (unknown table, function, type, unsupported syntax).
    Plan,
    /// The read-only check refused it.
    Refused,
    /// It failed while running.
    Exec,
}

/// An error tagged with the stage that produced it.
#[derive(Debug)]
pub struct StageError {
    /// Stage of failure.
    pub stage: Stage,
    /// The underlying error.
    pub err: datafusion::error::DataFusionError,
}

/// Parse, rewrite, plan and check one statement, tagging the failing stage.
pub async fn plan_staged(
    ctx: &SessionContext,
    sql: &str,
) -> std::result::Result<LogicalPlan, StageError> {
    let e = |stage| move |err| StageError { stage, err };
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let rewrite_on = std::env::var_os("NWDB_NO_REWRITE").is_none();
    let text = if rewrite_on {
        crate::rewrite::text(sql)
    } else {
        sql.to_string()
    };
    let mut stmt = state
        .sql_to_statement(&text, &dialect)
        .map_err(e(Stage::Parse))?;
    if rewrite_on {
        crate::rewrite::statement(&mut stmt);
    }
    let plan = state
        .statement_to_plan(stmt)
        .await
        .map_err(e(Stage::Plan))?;
    sql_options()
        .verify_plan(&plan)
        .map_err(e(Stage::Refused))?;
    Ok(plan)
}

/// Bind text parameters and run a checked plan to completion.
pub async fn exec_staged(
    ctx: &SessionContext,
    plan: LogicalPlan,
    params: &[Option<String>],
) -> std::result::Result<Vec<datafusion::arrow::array::RecordBatch>, StageError> {
    let e = |stage| move |err| StageError { stage, err };
    let plan = if params.is_empty() {
        plan
    } else {
        bind_text_params(plan, params).map_err(e(Stage::Plan))?
    };
    let stream = execute(ctx, plan).await.map_err(e(Stage::Exec))?;
    collect(stream).await.map_err(e(Stage::Exec))
}

/// Parse, rewrite, plan, check, bind text parameters and run to completion, tagging the failing stage.
pub async fn run_staged(
    ctx: &SessionContext,
    sql: &str,
    params: &[Option<String>],
) -> std::result::Result<Vec<datafusion::arrow::array::RecordBatch>, StageError> {
    let plan = plan_staged(ctx, sql).await?;
    exec_staged(ctx, plan, params).await
}
