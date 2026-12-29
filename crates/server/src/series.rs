//! The cap on the number of metric series: points of new series over the cap
//! are taken out of a request before it is stored.
//!
//! A series is remembered for the period of two hours in which it was last
//! seen and for the one after it, so one in steady use is never refused. Only
//! the last 8 bytes of its id are kept. The sets are not stored: they start
//! empty, and a replay of the log is not capped.

#![cfg_attr(
    not(test),
    deny(clippy::print_stderr, clippy::print_stdout, clippy::dbg_macro)
)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use nwdb_core::{col, say};
use nwdb_otlp::DecodeStats;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// The answer to: is the cap on by default? 0 is off.
pub(crate) const MAX_SERIES: u64 = 1_000_000;

/// The length of a period.
const PERIOD_SECONDS: u64 = 2 * 60 * 60;

/// How much of a metric name a reason quotes, in bytes.
const NAME_IN_REASON: usize = 128;

/// The time the cap reads. For tests.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// One cap, shared by the OTLP door and the API.
pub(crate) struct SeriesCap {
    max: u64,
    /// The most series one metric may have.
    share: u64,
    clock: Clock,
    /// Hashes metric names. Keyed at random, as the sender chooses them.
    names: RandomState,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    period: u64,
    /// The series seen in this period, and those seen in the one before and
    /// not since. No series is in both.
    now: Generation,
    before: Generation,
    /// A refusal of this period has been printed.
    told: bool,
    refused: u64,
}

#[derive(Default)]
struct Generation {
    series: HashSet<u64>,
    /// The number of `series` of each metric, by the hash of its name.
    metrics: HashMap<u64, u64>,
}

impl Generation {
    fn add(&mut self, series: u64, metric: u64) {
        self.series.insert(series);
        *self.metrics.entry(metric).or_default() += 1;
    }

    fn take(&mut self, series: u64, metric: u64) {
        self.series.remove(&series);
        if let Some(n) = self.metrics.get_mut(&metric) {
            *n -= 1;
            if *n == 0 {
                self.metrics.remove(&metric);
            }
        }
    }

    fn of(&self, metric: u64) -> u64 {
        self.metrics.get(&metric).copied().unwrap_or(0)
    }

    fn clear(&mut self) {
        self.series.clear();
        self.metrics.clear();
    }
}

impl State {
    fn counted(&self) -> u64 {
        (self.now.series.len() + self.before.series.len()) as u64
    }

    /// Forgets what is too old at `period`. A clock that has gone back changes
    /// nothing.
    fn turn(&mut self, period: u64) {
        if period <= self.period {
            return;
        }
        if period - self.period == 1 {
            std::mem::swap(&mut self.now, &mut self.before);
        } else {
            self.before.clear();
        }
        self.now.clear();
        self.period = period;
        self.told = false;
    }
}

impl SeriesCap {
    pub(crate) fn new(max: u64, per_metric: Option<u64>, clock: Clock) -> Self {
        Self {
            max,
            share: per_metric.unwrap_or(max / 4).max(1),
            clock,
            names: RandomState::new(),
            state: Mutex::default(),
        }
    }

    /// Takes the points of new series over the cap out of `batches` and adds
    /// them to `stats.rejected`. A batch that loses no point is passed on as
    /// it is; one that loses all of them is dropped.
    pub(crate) fn apply(
        &self,
        batches: Vec<RecordBatch>,
        stats: &mut DecodeStats,
    ) -> Vec<RecordBatch> {
        if self.max == 0 {
            return batches;
        }
        let mut out = Vec::with_capacity(batches.len());
        // Each batch is dropped before the next is filtered, so at most one
        // exists twice.
        for batch in batches {
            let Some((keep, refused)) = self.judge(&batch, stats) else {
                out.push(batch);
                continue;
            };
            stats.rejected += refused;
            stats.rows -= refused;
            if refused < batch.num_rows() as u64 {
                let keep = BooleanArray::from(keep);
                out.push(filter_record_batch(&batch, &keep).expect("one flag for each row"));
            }
        }
        out
    }

    /// Counts the series of `batch`. `None` if every row is accepted;
    /// otherwise which rows are, and how many are not.
    fn judge(&self, batch: &RecordBatch, stats: &mut DecodeStats) -> Option<(Vec<bool>, u64)> {
        let column = |name| batch.column_by_name(name).expect("a metrics batch");
        let ids = column(col::SERIES_ID).as_fixed_size_binary();
        let names = column(col::NAME).as_dictionary::<Int32Type>();
        let texts = names.values().as_string::<i32>();

        let mut keep = Vec::new();
        let mut refused = 0;
        let mut line = None;
        // The id of the row before and its answer, and the last name hashed.
        let mut last = None;
        let mut hashed = None;

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let state = &mut *guard;
        let since_1970 = (self.clock)()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        state.turn(since_1970.as_secs() / PERIOD_SECONDS);
        for row in 0..ids.len() {
            // The last 8 bytes: an id begins with 4 bytes that every series of
            // a resource shares.
            let id = u64::from_le_bytes(ids.value(row)[8..].try_into().expect("16 bytes"));
            let accepted = match last {
                Some((previous, answer)) if previous == id => answer,
                _ if state.now.series.contains(&id) => true,
                _ => {
                    let key = names.keys().value(row);
                    let metric = match hashed {
                        Some((k, hash)) if k == key => hash,
                        _ => self.names.hash_one(texts.value(key as usize)),
                    };
                    hashed = Some((key, metric));
                    if state.before.series.contains(&id) {
                        state.before.take(id, metric);
                        state.now.add(id, metric);
                        true
                    } else {
                        let full = state.counted() >= self.max;
                        let accepted =
                            !full && state.now.of(metric) + state.before.of(metric) < self.share;
                        if accepted {
                            state.now.add(id, metric);
                        } else {
                            let first_of_period = !std::mem::replace(&mut state.told, true);
                            if first_of_period || stats.rejected_reason.is_none() {
                                let why = self.reason(full, texts.value(key as usize));
                                if first_of_period {
                                    line = Some(why.clone());
                                }
                                stats.rejected_reason.get_or_insert(why);
                            }
                        }
                        accepted
                    }
                }
            };
            last = Some((id, accepted));
            if !accepted {
                if keep.is_empty() {
                    keep = vec![true; ids.len()];
                }
                keep[row] = false;
                refused += 1;
            }
        }
        state.refused += refused;
        drop(guard);
        if let Some(line) = line {
            say!("nightswatchdb: {line}");
        }
        (refused > 0).then_some((keep, refused))
    }

    /// Why a point of the metric `name` is refused: the cap is `full`, or the
    /// metric has its share.
    fn reason(&self, full: bool, name: &str) -> String {
        let name: String = name[..name.floor_char_boundary(NAME_IN_REASON)]
            .chars()
            .map(|c| if c.is_control() { '?' } else { c })
            .collect();
        if full {
            format!(
                "the server has {} metric series, the most it accepts (--max-series); points of \
                 further new series are not stored (metric {name})",
                self.max
            )
        } else {
            format!(
                "metric {name} has {} series, the most one metric may have \
                 (--max-series-per-metric); points of further new series are not stored",
                self.share
            )
        }
    }

    /// `max_series`, `series_counted`, `metric_points_over_series_cap`.
    pub(crate) fn fields(&self) -> [(&'static str, u64); 3] {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        [
            ("max_series", self.max),
            ("series_counted", state.counted()),
            ("metric_points_over_series_cap", state.refused),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nwdb_core::BatchLimits;
    use nwdb_otlp::MetricDecoder;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric,
    };
    use prost::Message;
    use std::sync::atomic::{AtomicU64, Ordering};

    const P: u64 = PERIOD_SECONDS;

    /// A cap whose clock reads the seconds since 1970 in the returned cell.
    fn cap(max: u64, per_metric: u64) -> (SeriesCap, Arc<AtomicU64>) {
        let seconds = Arc::new(AtomicU64::new(1000 * P));
        let read = seconds.clone();
        let clock: Clock = Arc::new(move || {
            UNIX_EPOCH + std::time::Duration::from_secs(read.load(Ordering::SeqCst))
        });
        (SeriesCap::new(max, Some(per_metric), clock), seconds)
    }

    /// The batches of one request: a gauge point for each of `series` of the
    /// metric `name`, decoded `rows` to a batch.
    fn batches(name: &str, series: impl Iterator<Item = u64>, rows: usize) -> Vec<RecordBatch> {
        let data_points = series
            .map(|i| NumberDataPoint {
                attributes: vec![KeyValue {
                    key: "k".into(),
                    value: Some(AnyValue {
                        value: Some(Value::IntValue(i as i64)),
                    }),
                    ..Default::default()
                }],
                time_unix_nano: 1,
                value: Some(
                    opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(1),
                ),
                ..Default::default()
            })
            .collect();
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: name.into(),
                        data: Some(metric::Data::Gauge(Gauge { data_points })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let limits = BatchLimits {
            max_rows: rows,
            ..BatchLimits::DEFAULT
        };
        MetricDecoder::new(limits)
            .decode_with_stats(&request.encode_to_vec())
            .unwrap()
            .0
    }

    /// Sends one point for each of `series` of the metric `name`: the points
    /// stored and refused.
    fn send(cap: &SeriesCap, name: &str, series: std::ops::Range<u64>) -> (u64, u64) {
        let batches = batches(name, series, 7);
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let mut stats = DecodeStats {
            rows,
            ..Default::default()
        };
        let kept = cap.apply(batches, &mut stats);
        let kept: u64 = kept.iter().map(|b| b.num_rows() as u64).sum();
        assert_eq!((kept, kept + stats.rejected), (stats.rows, rows));
        (kept, stats.rejected)
    }

    fn counted(cap: &SeriesCap) -> u64 {
        cap.fields()[1].1
    }

    #[test]
    fn a_series_in_use_is_not_refused_when_others_fill_the_cap_first() {
        let (cap, clock) = cap(100, 100);
        assert_eq!(send(&cap, "honest", 0..50), (50, 0));
        clock.fetch_add(P, Ordering::SeqCst);
        for name in ["a", "b", "c", "d"] {
            send(&cap, name, 0..30);
        }
        assert_eq!(counted(&cap), 100);
        assert_eq!(send(&cap, "honest", 0..50), (50, 0));
    }

    #[test]
    fn steady_series_are_never_refused_while_others_churn() {
        let (cap, clock) = cap(100, 100);
        assert_eq!(send(&cap, "honest", 0..20), (20, 0));
        for period in 0..5 {
            let new = period * 100;
            send(&cap, "churn", new..new + 100);
            assert!(counted(&cap) <= 100);
            assert_eq!(send(&cap, "honest", 0..20), (20, 0));
            clock.fetch_add(P, Ordering::SeqCst);
        }
    }

    /// The share counts the series of both periods, and gives back those of
    /// the period that is dropped.
    #[test]
    fn the_share_follows_the_series_from_period_to_period() {
        let (cap, clock) = cap(100, 10);
        assert_eq!(send(&cap, "m", 0..10), (10, 0));
        clock.fetch_add(P, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 0..5), (5, 0));
        assert_eq!(send(&cap, "m", 10..11), (0, 1));
        clock.fetch_add(P, Ordering::SeqCst);
        // The five not seen are forgotten.
        assert_eq!(send(&cap, "m", 10..16), (5, 1));
        assert_eq!(counted(&cap), 10);
    }

    #[test]
    fn a_series_is_remembered_for_the_period_after_the_one_it_was_seen_in() {
        let (cap, clock) = cap(10, 10);
        assert_eq!(send(&cap, "quiet", 0..2), (2, 0));
        clock.fetch_add(P, Ordering::SeqCst);
        assert_eq!(send(&cap, "others", 0..8), (8, 0));
        // Silent for one period: series 0 comes back although the cap is full.
        assert_eq!(send(&cap, "quiet", 0..1), (1, 0));
        clock.fetch_add(P, Ordering::SeqCst);
        assert_eq!(send(&cap, "others", 0..10), (9, 1));
        // Silent for two: series 1 is new, and there is no room.
        assert_eq!(send(&cap, "quiet", 1..2), (0, 1));
        assert_eq!(send(&cap, "quiet", 0..1), (1, 0));
    }

    #[test]
    fn a_clock_that_goes_back_forgets_nothing() {
        let (cap, clock) = cap(10, 10);
        let start = clock.load(Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 0..10), (10, 0));
        for back in [3600, 86_400, start] {
            clock.store(start - back, Ordering::SeqCst);
            assert_eq!(send(&cap, "m", 0..11), (10, 1));
        }
        // Past the period it was in, the periods go on as before.
        clock.store(start + 2 * P, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 20..30), (10, 0));
    }

    #[test]
    fn a_clock_before_1970_is_read_as_1970() {
        let clock: Clock =
            Arc::new(|| UNIX_EPOCH - std::time::Duration::from_secs(10 * PERIOD_SECONDS));
        let cap = SeriesCap::new(1, None, clock);
        assert_eq!(send(&cap, "m", 0..2), (1, 1));
    }

    #[test]
    fn a_share_above_the_cap_has_no_effect() {
        let (cap, _) = cap(3, 100);
        assert_eq!(send(&cap, "m", 0..5), (3, 2));
    }

    #[test]
    fn the_first_refusal_of_a_period_is_the_one_printed() {
        let (cap, clock) = cap(1, 1);
        let told = || cap.state.lock().unwrap().told;
        send(&cap, "m", 0..1);
        assert!(!told());
        send(&cap, "m", 1..2);
        assert!(told());
        clock.fetch_add(P, Ordering::SeqCst);
        send(&cap, "m", 0..1);
        assert!(!told());
    }

    #[test]
    fn a_batch_without_a_refused_point_is_the_same_batch_and_an_empty_one_is_dropped() {
        let (cap, _) = cap(4, 4);
        let sent = batches("m", 0..12, 4);
        let first = sent[0].column(0).to_data().buffers()[0].as_ptr();
        let mut stats = DecodeStats {
            rows: 12,
            ..Default::default()
        };
        stats.rejected_reason = Some("earlier".into());
        let kept = cap.apply(sent, &mut stats);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].column(0).to_data().buffers()[0].as_ptr(), first);
        assert_eq!((stats.rows, stats.rejected), (4, 8));
        assert_eq!(stats.rejected_reason.as_deref(), Some("earlier"));
        assert_eq!(cap.fields()[2].1, 8);
    }

    #[test]
    fn a_name_in_a_reason_is_short_and_on_one_line() {
        let (cap, _) = cap(1, 1);
        let name = format!("a\r\n\u{0}{}", "é".repeat(65_536));
        let why = cap.reason(false, &name);
        let quoted = format!("metric a???{} has 1 series", "é".repeat(62));
        assert!(why.starts_with(&quoted), "{why}");
        assert!(cap.reason(true, "").ends_with("(metric )"));
    }

    #[test]
    fn the_default_share_is_a_quarter_of_the_default_cap() {
        let options = crate::ServerOptions::new("unused");
        let cap = SeriesCap::new(
            options.max_series,
            options.max_series_per_metric,
            options.series_clock,
        );
        assert_eq!(cap.fields()[0].1, 1_000_000);
        let mut stats = DecodeStats {
            rows: 250_001,
            ..Default::default()
        };
        cap.apply(batches("m", 0..250_001, 8192), &mut stats);
        assert_eq!((stats.rows, stats.rejected), (250_000, 1));
        let why = stats.rejected_reason.unwrap();
        assert!(why.starts_with("metric m has 250000 series"), "{why}");
    }

    #[test]
    fn threads_share_one_cap_exactly() {
        let (cap, _) = cap(5000, 5000);
        let start = std::sync::Barrier::new(8);
        let (stored, refused) = std::thread::scope(|s| {
            let threads: Vec<_> = (1..=8)
                .map(|t| {
                    let (cap, start) = (&cap, &start);
                    s.spawn(move || {
                        start.wait();
                        let shared = send(cap, "m", 0..1000);
                        let own = send(cap, "m", t * 1000..(t + 1) * 1000);
                        (shared.0 + own.0, shared.1 + own.1)
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1))
        });
        assert_eq!(counted(&cap), 5000);
        assert_eq!(stored + refused, 16_000);
        assert_eq!(cap.fields()[2].1, refused);
        // 9000 series were sent and 5000 accepted: each refused one has one
        // point, or eight if it is one that all threads send.
        assert!(refused >= 4000, "{refused}");
    }
}
