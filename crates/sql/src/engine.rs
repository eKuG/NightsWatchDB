//! Session construction and the statement pipeline: parse, plan, refuse, execute.

use std::sync::Arc;

use datafusion::common::{Result, ScalarValue};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

/// A fresh session for one statement: optional memory cap, no spilling, PostgreSQL dialect.
pub fn new_session(mem_limit: Option<usize>) -> SessionContext {
    let mut rt = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled));
    if let Some(limit) = mem_limit {
        rt = rt.with_memory_limit(limit, 1.0);
    }
    let rt = rt.build_arc().expect("runtime env");
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("nwdb", "public")
        .with_information_schema(true)
        .with_target_partitions(4)
        .set_str("datafusion.sql_parser.dialect", "postgresql");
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
pub async fn collect(stream: SendableRecordBatchStream) -> Result<Vec<datafusion::arrow::array::RecordBatch>> {
    use futures::TryStreamExt;
    stream.try_collect().await
}

/// Convenience for tests: run one statement to completion.
pub async fn run(ctx: &SessionContext, sql: &str) -> Result<Vec<datafusion::arrow::array::RecordBatch>> {
    let p = plan(ctx, sql).await?;
    collect(execute(ctx, p).await?).await
}

/// Keeps `Arc` in the public surface of this module for callers that share a session.
pub type SharedSession = Arc<SessionContext>;
