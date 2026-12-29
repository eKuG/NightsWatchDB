//! The cap on the number of metric series. Here it lets every point through;
//! it is the place where points of new series over the cap are taken out.

use arrow_array::RecordBatch;
use nwdb_otlp::DecodeStats;
use std::sync::Arc;
use std::time::SystemTime;

/// The answer to: is the cap on by default? 0 is off.
pub(crate) const MAX_SERIES: u64 = 1_000_000;

/// The time the cap reads. For tests.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// One cap, shared by the OTLP door and the API.
pub(crate) struct SeriesCap {
    max: u64,
    #[expect(dead_code)]
    per_metric: Option<u64>,
    #[expect(dead_code)]
    clock: Clock,
}

impl SeriesCap {
    pub(crate) fn new(max: u64, per_metric: Option<u64>, clock: Clock) -> Self {
        Self {
            max,
            per_metric,
            clock,
        }
    }

    /// Takes the points of new series over the cap out of `batches` and adds
    /// them to `stats.rejected`. So far it returns `batches` as they are.
    pub(crate) fn apply(
        &self,
        batches: Vec<RecordBatch>,
        _stats: &mut DecodeStats,
    ) -> Vec<RecordBatch> {
        batches
    }

    /// `max_series`, `series_counted`, `metric_points_over_series_cap`.
    pub(crate) fn fields(&self) -> [(&'static str, u64); 3] {
        [
            ("max_series", self.max),
            ("series_counted", 0),
            ("metric_points_over_series_cap", 0),
        ]
    }
}
