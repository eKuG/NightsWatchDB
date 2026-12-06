//! A generated table whose scan runs on a blocking thread behind a bounded channel.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::TableType;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};

/// What `scan` was called with.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanCall {
    /// Projected column indexes.
    pub projection: Option<Vec<usize>>,
    /// Filter expressions, rendered.
    pub filters: Vec<String>,
    /// Pushed limit.
    pub limit: Option<usize>,
}

/// What the blocking producers did.
#[derive(Debug, Default)]
pub struct ProducerStats {
    /// Batches handed to the channel.
    pub batches: AtomicUsize,
    /// Set when a send failed because the stream was dropped.
    pub stopped_by_drop: AtomicBool,
    /// Set when the producer ran to the end.
    pub finished: AtomicBool,
}

/// Table `(ts bigint, a text, b text, u text)`; row i has ts=i, a="a<i%100>", b = x for even i else y, u="u<i>".
#[derive(Debug)]
pub struct GenTable {
    schema: SchemaRef,
    rows: usize,
    batch_rows: usize,
    batch_delay: Duration,
    /// Every `scan` call, in order.
    pub calls: Arc<Mutex<Vec<ScanCall>>>,
    /// Shared producer counters.
    pub stats: Arc<ProducerStats>,
}

impl GenTable {
    /// A table of `rows` rows delivered in batches of `batch_rows`, sleeping `batch_delay` before each batch.
    pub fn new(rows: usize, batch_rows: usize, batch_delay: Duration) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("u", DataType::Utf8, false),
        ]));
        Self {
            schema,
            rows,
            batch_rows,
            batch_delay,
            calls: Arc::default(),
            stats: Arc::default(),
        }
    }
}

#[async_trait::async_trait]
impl TableProvider for GenTable {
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
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.calls.lock().unwrap().push(ScanCall {
            projection: projection.map(|p| p.to_vec()),
            filters: filters.iter().map(|f| f.to_string()).collect(),
            limit,
        });
        let proj: Vec<usize> = projection
            .map(|p| p.to_vec())
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&proj)?);
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(GenExec {
            schema,
            proj,
            rows: self.rows,
            batch_rows: self.batch_rows,
            delay: self.batch_delay,
            // Only a limit with no filter above can be honoured here; the engine keeps its own limit anyway.
            limit,
            stats: self.stats.clone(),
            props,
        }))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

#[derive(Debug)]
struct GenExec {
    schema: SchemaRef,
    proj: Vec<usize>,
    rows: usize,
    batch_rows: usize,
    delay: Duration,
    limit: Option<usize>,
    stats: Arc<ProducerStats>,
    props: Arc<PlanProperties>,
}

impl DisplayAs for GenExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "GenExec: proj={:?} limit={:?}", self.proj, self.limit)
    }
}

fn make_batch(schema: &SchemaRef, proj: &[usize], from: usize, to: usize) -> Result<RecordBatch> {
    let cols: Vec<ArrayRef> = proj
        .iter()
        .map(|&c| -> ArrayRef {
            match c {
                0 => Arc::new(Int64Array::from_iter_values((from..to).map(|i| i as i64))),
                1 => Arc::new(StringArray::from_iter_values(
                    (from..to).map(|i| format!("a{}", i % 100)),
                )),
                2 => Arc::new(StringArray::from_iter_values(
                    (from..to).map(|i| if i % 2 == 0 { "x" } else { "y" }),
                )),
                _ => Arc::new(StringArray::from_iter_values(
                    (from..to).map(|i| format!("u{i}")),
                )),
            }
        })
        .collect();
    let opts = RecordBatchOptions::new().with_row_count(Some(to - from));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        cols,
        &opts,
    )?)
}

impl ExecutionPlan for GenExec {
    fn name(&self) -> &str {
        "GenExec"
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
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut builder = RecordBatchReceiverStreamBuilder::new(self.schema.clone(), 2);
        let tx = builder.tx();
        let (schema, proj, rows, step, delay, stats) = (
            self.schema.clone(),
            self.proj.clone(),
            self.limit.map_or(self.rows, |l| l.min(self.rows)),
            self.batch_rows,
            self.delay,
            self.stats.clone(),
        );
        builder.spawn_blocking(move || {
            let mut from = 0;
            while from < rows {
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
                let to = (from + step).min(rows);
                let batch = make_batch(&schema, &proj, from, to)?;
                if tx.blocking_send(Ok(batch)).is_err() {
                    stats.stopped_by_drop.store(true, Ordering::SeqCst);
                    return Ok(());
                }
                stats.batches.fetch_add(1, Ordering::SeqCst);
                from = to;
            }
            stats.finished.store(true, Ordering::SeqCst);
            Ok(())
        });
        Ok(builder.build())
    }
}
