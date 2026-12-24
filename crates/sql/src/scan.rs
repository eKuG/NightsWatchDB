//! The adapter between a [`Table`] and the SQL library: one partition per scan, the table read on a
//! blocking thread, its batches handed over through a small bounded channel.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::Stream;

use crate::hints;
use crate::table::{ScanRequest, Table, TableHints};
use crate::{ErrorClass, SqlError};

/// Batches in flight between a scan thread and the engine. Memory in flight is this times the batch size.
pub(crate) const SCAN_QUEUE: usize = 2;

/// A [`Table`] as the SQL library's table.
#[derive(Debug)]
pub(crate) struct Provider {
    pub(crate) table: Arc<dyn Table>,
    schema: SchemaRef,
    hints: TableHints,
    /// The scan state budget of each scan of the statement; the engine sets it once it has counted the
    /// scans, before any is planned.
    state_bytes: Arc<AtomicUsize>,
}

impl Provider {
    pub(crate) fn new(table: Arc<dyn Table>, state_bytes: Arc<AtomicUsize>) -> Self {
        Self {
            schema: table.schema(),
            hints: table.hints(),
            table,
            state_bytes,
        }
    }
}

impl fmt::Debug for dyn Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Table({})", self.name())
    }
}

#[async_trait]
impl TableProvider for Provider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns: Vec<usize> = projection
            .map(|p| p.to_vec())
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&columns)?);
        let found = hints::extract(filters, &self.schema, &self.hints);
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(ScanExec {
            table: self.table.clone(),
            schema,
            columns,
            time: found.time,
            equals: found.equals,
            state_bytes: self.state_bytes.load(Ordering::Relaxed),
            props,
        }))
    }

    /// Every filter is Inexact: the engine always filters again, so no result depends on a hint.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

struct ScanExec {
    table: Arc<dyn Table>,
    /// The projected schema.
    schema: SchemaRef,
    columns: Vec<usize>,
    time: Option<(i64, i64)>,
    equals: Vec<(usize, String)>,
    state_bytes: usize,
    props: Arc<PlanProperties>,
}

impl fmt::Debug for ScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScanExec")
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ScanExec: table={} columns={:?} time={:?} equals={:?}",
            self.table.name(),
            self.columns,
            self.time,
            self.equals
        )
    }
}

impl ExecutionPlan for ScanExec {
    fn name(&self) -> &str {
        "ScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let rows = context.session_config().batch_size();
        let stop = Arc::new(AtomicBool::new(false));
        let request = ScanRequest {
            columns: self.columns.clone(),
            time: self.time,
            equals: self.equals.clone(),
            stop: stop.clone(),
            state_bytes: self.state_bytes,
        };
        let mut builder = RecordBatchReceiverStreamBuilder::new(self.schema.clone(), SCAN_QUEUE);
        let tx = builder.tx();
        let table = self.table.clone();
        let expected = self.schema.clone();
        let stop_in = stop.clone();
        builder.spawn_blocking(move || {
            for item in table.scan(request).map_err(to_df)? {
                let batch = item.map_err(to_df)?;
                check_batch(&batch, &expected)?;
                let mut at = 0;
                loop {
                    let n = rows.min(batch.num_rows() - at);
                    let part = part(&batch, at, n)?;
                    at += n;
                    // A failed send means the reader is gone.
                    if stop_in.load(Ordering::Relaxed) || tx.blocking_send(Ok(part)).is_err() {
                        return Ok(());
                    }
                    if at == batch.num_rows() {
                        break;
                    }
                }
            }
            Ok(())
        });
        Ok(Box::pin(StopOnDrop {
            inner: builder.build(),
            stop,
        }))
    }
}

/// The `n` rows of `batch` from `at`: the batch itself when that is all of it, else a copy. A slice would
/// share the buffers of the whole batch, and an operator that keeps it is charged all of them.
fn part(batch: &RecordBatch, at: usize, n: usize) -> Result<RecordBatch> {
    if n == batch.num_rows() {
        return Ok(batch.clone());
    }
    if batch.num_columns() == 0 {
        return Ok(batch.slice(at, n));
    }
    let rows = UInt32Array::from_iter_values(at as u32..(at + n) as u32);
    Ok(take_record_batch(batch, &rows)?)
}

fn to_df(e: SqlError) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// A table that returns other columns than it was asked for would corrupt every later operator.
fn check_batch(batch: &RecordBatch, expected: &SchemaRef) -> Result<()> {
    let ok = batch.num_columns() == expected.fields().len()
        && batch
            .schema()
            .fields()
            .iter()
            .zip(expected.fields())
            .all(|(a, b)| a.data_type() == b.data_type());
    if ok {
        Ok(())
    } else {
        Err(to_df(SqlError::new(
            ErrorClass::Internal,
            "a table returned columns other than the requested ones",
        )))
    }
}

/// Sets the scan's stop flag when the reader drops the stream, so a table in the middle of a long read
/// hears it too, not only at its next send.
struct StopOnDrop {
    inner: SendableRecordBatchStream,
    stop: Arc<AtomicBool>,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl Stream for StopOnDrop {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for StopOnDrop {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.inner.schema()
    }
}
