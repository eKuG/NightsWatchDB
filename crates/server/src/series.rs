//! The cap on the number of metric series: points of new series over the cap
//! are taken out of a request before it is stored.
//!
//! A series is remembered for the period of two hours in which it was last
//! seen and for the one after it, so one in steady use is never refused. Only
//! the last 8 bytes of its id are kept. The sets are not stored: they start
//! empty, and a replay of the log is not capped.

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use nwdb_core::{LineQueue, col, operator_lines};
use nwdb_otlp::DecodeStats;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// The answer to: is the cap on by default? 0 is off.
pub(crate) const MAX_SERIES: u64 = 1_000_000;

/// The length of a period.
const PERIOD_SECONDS: u64 = 2 * 60 * 60;

/// How much of a metric name a reason quotes, in bytes.
const NAME_IN_REASON: usize = 128;

/// The time the cap reads. For tests.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// The clock that reads `now` now. It runs at an even pace: when the system's
/// is set, forward or back, no set is emptied early and none is kept too long.
pub(crate) fn steady(now: SystemTime) -> Clock {
    let since = Instant::now();
    Arc::new(move || now + since.elapsed())
}

/// One cap, shared by the OTLP door and the API.
pub(crate) struct SeriesCap {
    max: u64,
    /// The most series one metric may have.
    share: u64,
    clock: Clock,
    /// Hashes metric names. Keyed at random, as the sender chooses them.
    names: RandomState,
    state: Mutex<State>,
    /// Where the first refusal of a period is told.
    lines: &'static LineQueue,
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
            lines: operator_lines(),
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
            self.lines.say(format_args!("nightswatchdb: {line}"));
        }
        (refused > 0).then_some((keep, refused))
    }

    /// Why a point of the metric `name` is refused: the cap is `full`, or the
    /// metric has its share.
    fn reason(&self, full: bool, name: &str) -> String {
        let name: String = name[..name.floor_char_boundary(NAME_IN_REASON)]
            .chars()
            // The separators of lines and of paragraphs are no control
            // characters, but a reader may break a line at them all the same.
            .map(|c| match c {
                '\u{2028}' | '\u{2029}' => '?',
                c if c.is_control() => '?',
                c => c,
            })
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
    use nwdb_core::{BatchLimits, MetricColumns};
    use nwdb_otlp::MetricDecoder;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::metrics::v1::{
        Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
        HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Summary,
        SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric,
        number_data_point, summary_data_point::ValueAtQuantile,
    };
    use prost::Message;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Duration;

    const P: u64 = PERIOD_SECONDS;

    /// A cap whose clock reads the seconds since 1970 in the returned cell.
    fn cap(max: u64, per_metric: u64) -> (SeriesCap, Arc<AtomicU64>) {
        let seconds = Arc::new(AtomicU64::new(1000 * P));
        let read = seconds.clone();
        let clock: Clock =
            Arc::new(move || UNIX_EPOCH + Duration::from_secs(read.load(Ordering::SeqCst)));
        (SeriesCap::new(max, Some(per_metric), clock), seconds)
    }

    /// The attributes that make a point one of the series `i` of its metric.
    fn attributes(i: u64) -> Vec<KeyValue> {
        vec![KeyValue {
            key: "k".into(),
            value: Some(AnyValue {
                value: Some(Value::IntValue(i as i64)),
            }),
            ..Default::default()
        }]
    }

    /// The batches of one request: a gauge point for each of `series` of the
    /// metric `name`, decoded `rows` to a batch.
    fn batches(name: &str, series: impl Iterator<Item = u64>, rows: usize) -> Vec<RecordBatch> {
        let data_points = series
            .map(|i| NumberDataPoint {
                attributes: attributes(i),
                time_unix_nano: 1,
                value: Some(number_data_point::Value::AsInt(1)),
                ..Default::default()
            })
            .collect();
        decode(
            vec![Metric {
                name: name.into(),
                data: Some(metric::Data::Gauge(Gauge { data_points })),
                ..Default::default()
            }],
            rows,
        )
    }

    /// The batches of a request with these metrics.
    fn decode(metrics: Vec<Metric>, rows: usize) -> Vec<RecordBatch> {
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics,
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
            // Only a new series is sent, which cannot bring back the ten.
            assert_eq!(send(&cap, "m", 10..11), (0, 1));
            assert_eq!(counted(&cap), 10);
            assert_eq!(cap.state.lock().unwrap().period, start / P);
        }
        // Past the period it was in, the periods go on as before.
        clock.store(start + 2 * P, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 20..30), (10, 0));
    }

    #[test]
    fn a_clock_before_1970_is_read_as_1970() {
        let clock: Clock = Arc::new(|| UNIX_EPOCH - Duration::from_secs(10 * PERIOD_SECONDS));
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
        let file = tempfile::NamedTempFile::new().unwrap();
        let out = Box::new(file.reopen().unwrap());
        let lines: &LineQueue = Box::leak(Box::new(LineQueue::new(out)));
        let (cap, clock) = cap(1, 1);
        let cap = SeriesCap { lines, ..cap };
        let printed = || {
            assert!(lines.flush(Duration::from_secs(30)));
            std::fs::read_to_string(file.path()).unwrap()
        };
        let line = |name| {
            format!(
                "nightswatchdb: the server has 1 metric series, the most it accepts \
                 (--max-series); points of further new series are not stored (metric {name})\n"
            )
        };
        send(&cap, "m", 0..1);
        assert_eq!(printed(), "");
        send(&cap, "first", 1..3);
        assert_eq!(printed(), line("first"));
        send(&cap, "second", 1..2);
        assert_eq!(printed(), line("first"));
        clock.fetch_add(P, Ordering::SeqCst);
        send(&cap, "m", 0..1);
        assert_eq!(printed(), line("first"));
        send(&cap, "third", 1..2);
        assert_eq!(printed(), line("first") + &line("third"));
    }

    /// A series is remembered for two borders of a period, which are two hours
    /// apart, and only a batch turns the period over.
    #[test]
    fn a_period_is_two_hours_and_the_statistics_do_not_end_it() {
        const DAY: u64 = 86_400;
        let (cap, clock) = cap(1, 1);
        clock.store(100 * DAY, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 0..1), (1, 0));
        clock.store(100 * DAY + 4 * 3600 - 1, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 1..2), (0, 1));
        clock.store(100 * DAY + 4 * 3600, Ordering::SeqCst);
        assert_eq!(counted(&cap), 1);
        assert_eq!(cap.state.lock().unwrap().period, 100 * DAY / P + 1);
        assert_eq!(send(&cap, "m", 1..2), (1, 0));
        assert_eq!(counted(&cap), 1);
    }

    /// The default clock never asks the system for the time again.
    #[test]
    fn the_default_clock_goes_on_from_its_start_whatever_the_system_says() {
        let start = UNIX_EPOCH + Duration::from_secs(1000 * P);
        let clock = steady(start);
        let first = clock();
        assert!(first >= start);
        std::thread::sleep(Duration::from_millis(20));
        let passed = clock().duration_since(first).unwrap();
        assert!(passed >= Duration::from_millis(20), "{passed:?}");
        // Far less than from 1970 to now, and far more than the test takes.
        assert!(clock() < start + Duration::from_secs(P));
    }

    #[test]
    fn a_panic_under_the_lock_does_not_stop_the_cap() {
        let fail = Arc::new(AtomicBool::new(true));
        let clock: Clock = Arc::new({
            let fail = fail.clone();
            move || {
                assert!(!fail.load(Ordering::SeqCst), "a clock that fails");
                UNIX_EPOCH
            }
        });
        let cap = SeriesCap::new(1, None, clock);
        let once = std::panic::AssertUnwindSafe(|| send(&cap, "m", 0..1));
        assert!(std::panic::catch_unwind(once).is_err());
        assert!(cap.state.is_poisoned());
        fail.store(false, Ordering::SeqCst);
        assert_eq!(send(&cap, "m", 0..2), (1, 1));
        assert_eq!(counted(&cap), 1);
    }

    /// The columns with lists take another way through the filter than the
    /// others. Every second series is refused, and each row that is kept is
    /// the row that was sent.
    #[test]
    fn kept_rows_of_every_kind_of_point_are_unchanged() {
        let exemplars = |i: u64| {
            let with = |n: u64| Exemplar {
                time_unix_nano: 100 * i + n,
                span_id: vec![n as u8 + 1; 8],
                value: Some(exemplar::Value::AsInt(i as i64)),
                ..Default::default()
            };
            (0..i % 3).map(with).collect::<Vec<_>>()
        };
        // Lists of another length in each row.
        let counts = |i: u64| (0..i % 5 + 1).map(|n| 10 * i + n).collect::<Vec<_>>();
        let metrics = |series: &[u64]| {
            let numbers = series.iter().map(|&i| NumberDataPoint {
                attributes: attributes(i),
                time_unix_nano: 1 + i,
                exemplars: exemplars(i),
                value: Some(number_data_point::Value::AsDouble(i as f64)),
                ..Default::default()
            });
            let histograms = series.iter().map(|&i| HistogramDataPoint {
                attributes: attributes(i),
                time_unix_nano: 1 + i,
                count: counts(i).iter().sum(),
                explicit_bounds: (1..counts(i).len()).map(|n| n as f64).collect(),
                bucket_counts: counts(i),
                exemplars: exemplars(i),
                ..Default::default()
            });
            let exponential = series.iter().map(|&i| ExponentialHistogramDataPoint {
                attributes: attributes(i),
                time_unix_nano: 1 + i,
                count: counts(i).iter().sum::<u64>() + 1,
                zero_count: 1,
                scale: i as i32,
                positive: Some(Buckets {
                    offset: i as i32,
                    bucket_counts: counts(i),
                }),
                exemplars: exemplars(i),
                ..Default::default()
            });
            let summaries = series.iter().map(|&i| SummaryDataPoint {
                attributes: attributes(i),
                time_unix_nano: 1 + i,
                quantile_values: (0..i % 4)
                    .map(|n| ValueAtQuantile {
                        quantile: n as f64 / 4.0,
                        value: (i + n) as f64,
                    })
                    .collect(),
                ..Default::default()
            });
            let of = |name: &str, data| Metric {
                name: name.into(),
                data: Some(data),
                ..Default::default()
            };
            vec![
                of(
                    "number",
                    metric::Data::Gauge(Gauge {
                        data_points: numbers.collect(),
                    }),
                ),
                of(
                    "histogram",
                    metric::Data::Histogram(Histogram {
                        data_points: histograms.collect(),
                        aggregation_temporality: 2,
                    }),
                ),
                of(
                    "exponential",
                    metric::Data::ExponentialHistogram(ExponentialHistogram {
                        data_points: exponential.collect(),
                        aggregation_temporality: 2,
                    }),
                ),
                of(
                    "summary",
                    metric::Data::Summary(Summary {
                        data_points: summaries.collect(),
                    }),
                ),
            ]
        };
        const SERIES: u64 = 20;
        let all: Vec<u64> = (0..SERIES).collect();
        let even: Vec<u64> = (0..SERIES).step_by(2).collect();
        let known = 4 * even.len() as u64;
        let (cap, _) = cap(known, known);
        let mut stats = DecodeStats {
            rows: known,
            ..Default::default()
        };
        cap.apply(decode(metrics(&even), 7), &mut stats);
        assert_eq!((stats.rows, stats.rejected), (known, 0));

        let sent = decode(metrics(&all), 7);
        let mut stats = DecodeStats {
            rows: 4 * SERIES,
            ..Default::default()
        };
        let kept = cap.apply(sent.clone(), &mut stats);
        assert_eq!((stats.rows, stats.rejected), (known, known));
        let columns = |batches: &'static [RecordBatch]| {
            let batches = batches.iter().map(|b| (b.num_rows(), b));
            batches
                .flat_map(|(rows, b)| {
                    let columns = MetricColumns::try_new(b).unwrap();
                    (0..rows).map(move |row| columns.record(row))
                })
                .collect::<Vec<_>>()
        };
        let sent = columns(sent.leak());
        assert_eq!(sent.len() as u64, 4 * SERIES);
        // The kinds of lists the test is about are there.
        assert!(sent.iter().any(|r| r.bounds.is_some_and(|b| b.len() > 1)));
        assert!(
            sent.iter()
                .any(|r| r.positive_counts.is_some_and(|c| c.len() > 1))
        );
        assert!(
            sent.iter()
                .any(|r| r.quantiles.is_some_and(|q| q.len() > 1))
        );
        assert!(sent.iter().any(|r| r.exemplars.is_some()));
        let want: Vec<_> = sent.into_iter().step_by(2).collect();
        assert_eq!(columns(kept.leak()), want);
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
        // Three bytes and then two for each character: the cut would fall into
        // the middle of one.
        let name = format!("a\r\n{}", "é".repeat(65_536));
        let why = cap.reason(false, &name);
        let quoted = format!("metric a??{} has 1 series", "é".repeat(62));
        assert!(why.starts_with(&quoted), "{why}");
        assert!(cap.reason(true, "").ends_with("(metric )"));
        // What a reader may break a line at, besides the control characters.
        let name = "a\u{0}b\u{85}c\u{2028}d\u{2029}e";
        assert!(cap.reason(true, name).ends_with("(metric a?b?c?d?e)"));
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
