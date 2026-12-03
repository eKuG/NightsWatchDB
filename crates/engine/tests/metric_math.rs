//! The bucket math of a metric read. Every expected value is written out by
//! hand from the rules of the read specification (R1 to R29); times are in
//! seconds in the inputs and scaled to nanoseconds by the helpers.

use nwdb_core::MetricRecord;
use nwdb_engine::metric_math::{
    Grid, GridError, MetricFn, Plan, Scratch, SeriesState, Stream, check_function, default_step,
};

const S: i64 = 1_000_000_000;

const GAUGE: Stream = Stream {
    kind: 5,
    temporality: 0,
    monotonic: false,
};
const CUM_SUM: Stream = Stream {
    kind: 7,
    temporality: 2,
    monotonic: true,
};
const DELTA_SUM: Stream = Stream {
    kind: 7,
    temporality: 1,
    monotonic: true,
};
const DELTA_UPDOWN: Stream = Stream {
    kind: 7,
    temporality: 1,
    monotonic: false,
};
const DELTA_HIST: Stream = Stream {
    kind: 9,
    temporality: 1,
    monotonic: false,
};
const CUM_HIST: Stream = Stream {
    kind: 9,
    temporality: 2,
    monotonic: false,
};
const DELTA_EXP: Stream = Stream {
    kind: 10,
    temporality: 1,
    monotonic: false,
};
const CUM_EXP: Stream = Stream {
    kind: 10,
    temporality: 2,
    monotonic: false,
};

struct Out {
    values: Vec<Option<f64>>,
    incompatible: Vec<u32>,
    series: u64,
}

/// Runs one group of series through the module. `range` is (from, to, step)
/// in seconds. None means no group is listed (R25).
fn run(
    stream: Stream,
    func: MetricFn,
    range: (i64, i64, i64),
    series: &[&[MetricRecord<'_>]],
) -> Option<Out> {
    let grid = Grid::new(range.0 * S, range.1 * S, range.2 * S).unwrap();
    let plan = Plan::new(stream, func, grid).unwrap();
    let mut cells = None;
    let mut sc = Scratch::default();
    let mut listed = 0;
    for points in series {
        let mut st = SeriesState::default();
        for p in *points {
            listed += u64::from(st.push(&plan, &mut cells, &mut sc, p));
        }
        st.finish(&mut cells);
    }
    let cells = cells?;
    let mut values = Vec::new();
    let incompatible = cells.finish(&plan, &mut values);
    Some(Out {
        values,
        incompatible,
        series: listed,
    })
}

fn vals(
    stream: Stream,
    func: MetricFn,
    range: (i64, i64, i64),
    series: &[&[MetricRecord<'_>]],
) -> Vec<Option<f64>> {
    run(stream, func, range, series)
        .expect("a group is listed")
        .values
}

/// An int number point.
fn int(t: i64, start: i64, v: i64) -> MetricRecord<'static> {
    MetricRecord {
        time_ns: t * S,
        start_ns: start * S,
        int_value: Some(v),
        ..Default::default()
    }
}

fn dbl(t: i64, start: i64, v: f64) -> MetricRecord<'static> {
    MetricRecord {
        time_ns: t * S,
        start_ns: start * S,
        double_value: Some(v),
        ..Default::default()
    }
}

fn flagged(t: i64, start: i64) -> MetricRecord<'static> {
    MetricRecord {
        time_ns: t * S,
        start_ns: start * S,
        flags: 1,
        ..Default::default()
    }
}

/// An explicit histogram point; `count` is the sum of the counts.
fn explicit<'a>(t: i64, start: i64, bounds: &'a [f64], counts: &'a [u64]) -> MetricRecord<'a> {
    MetricRecord {
        time_ns: t * S,
        start_ns: start * S,
        count: Some(counts.iter().sum()),
        bounds: Some(bounds),
        bucket_counts: Some(counts),
        ..Default::default()
    }
}

/// An exponential histogram point; `count` is every count added up.
#[allow(clippy::too_many_arguments)]
fn expo<'a>(
    t: i64,
    start: i64,
    scale: i32,
    zero: u64,
    threshold: f64,
    pos: (i32, &'a [u64]),
    neg: (i32, &'a [u64]),
) -> MetricRecord<'a> {
    MetricRecord {
        time_ns: t * S,
        start_ns: start * S,
        count: Some(zero + pos.1.iter().sum::<u64>() + neg.1.iter().sum::<u64>()),
        scale: Some(scale),
        zero_count: Some(zero),
        zero_threshold: Some(threshold),
        positive_offset: Some(pos.0),
        positive_counts: Some(pos.1),
        negative_offset: Some(neg.0),
        negative_counts: Some(neg.1),
        ..Default::default()
    }
}

fn is_nan(v: Option<f64>) -> bool {
    v.is_some_and(f64::is_nan)
}

fn q(q: f64) -> MetricFn {
    MetricFn::Quantile(q)
}

#[test]
fn cumulative_increase_resets_on_start_change_and_on_decrease() {
    // Case 1 (R2, R14, R20, R21): 950 is the baseline, 1150 is a reset.
    let pts = [
        int(950, 10, 10),
        int(1050, 10, 15),
        int(1150, 10, 4),
        int(1250, 10, 9),
    ];
    let range = (1000, 1300, 100);
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [Some(5.0), Some(4.0), Some(5.0)]
    );
    assert_eq!(
        vals(CUM_SUM, MetricFn::Rate, range, &[&pts]),
        [Some(0.05), Some(0.04), Some(0.05)]
    );
    // Case 2 (R21, R22): a new start is a new chain; its first point adds in full.
    let pts = [
        int(950, 10, 1),
        int(1050, 10, 3),
        int(1150, 1120, 4),
        int(1250, 1120, 6),
    ];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [Some(2.0), Some(4.0), Some(2.0)]
    );
}

#[test]
fn a_first_point_counts_fully_only_when_its_start_is_inside_the_read() {
    let range = (1000, 1200, 100);
    // Case 3 (R2, R22): start 920 is after read_from = 1000 - max(100, 600)
    // = 400.
    let pts = [int(1050, 920, 7), int(1150, 920, 9)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [Some(7.0), Some(2.0)]
    );
    // Case 4 (R22): start 350 is older than the read, so 1050 is a baseline.
    let pts = [int(1050, 350, 7), int(1150, 350, 9)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [None, Some(2.0)]
    );
}

#[test]
fn an_unknown_start_point_is_a_baseline() {
    // Case 5 (R21, R22): start = time is an unknown start; 1150 shares the
    // start and adds 10.
    let pts = [int(1050, 1050, 1_000_000), int(1150, 1050, 1_000_010)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, Some(10.0)]
    );
    // Case 6 (R21, R22): mid-stream restart with an unknown start.
    let pts = [
        int(950, 10, 100),
        int(1050, 10, 120),
        int(1150, 1150, 3),
        int(1250, 1150, 8),
    ];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1300, 100), &[&pts]),
        [Some(20.0), None, Some(5.0)]
    );
    // R21: a start after the point's time counts as absent, so the first
    // point of that chain is a baseline and the second one adds.
    let pts = [int(1050, 5000, 7)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, None]
    );
    let pts = [int(1050, 5000, 7), int(1150, 0, 9)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, Some(2.0)]
    );
}

#[test]
fn two_starts_in_one_series_are_two_chains() {
    // Case 7 (R21): writer A has start 10, writer B has start 20, one series.
    let pts = [
        int(1010, 10, 100),
        int(1040, 20, 50),
        int(1070, 10, 110),
        int(1100, 20, 55),
        int(1130, 10, 120),
        int(1160, 20, 60),
    ];
    let out = run(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]).unwrap();
    assert_eq!(out.values, [Some(15.0), Some(15.0)]);
    assert_eq!(out.series, 1);
}

#[test]
fn no_recorded_value_is_skipped_and_the_chain_continues() {
    // Case 8 (R5, R22): 1150 takes 1020 as its predecessor and adds 8 - 5.
    let pts = [int(1020, 920, 5), flagged(1050, 920), int(1150, 920, 8)];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [Some(5.0), Some(3.0)]
    );
}

#[test]
fn a_flagged_latest_point_removes_the_series_from_last() {
    // Case 9 (R10, R25): the group is listed (1020 is valued), the cell is null.
    let pts = [dbl(1020, 0, 5.0), flagged(1080, 0)];
    let out = run(GAUGE, MetricFn::Last, (1000, 1100, 100), &[&pts]).unwrap();
    assert_eq!(out.values, [None]);
    assert_eq!(out.series, 1);
    // Case 31's shape (R5, R25): a series with only flagged points lists nothing.
    let pts = [flagged(1050, 0)];
    assert!(run(GAUGE, MetricFn::Count, (1000, 1100, 100), &[&pts]).is_none());
    // R10: a flagged point in an earlier bucket does not hide a later valued one.
    let pts = [dbl(1020, 0, 5.0), flagged(1080, 0), dbl(1150, 0, 9.0)];
    assert_eq!(
        vals(GAUGE, MetricFn::Last, (1000, 1200, 100), &[&pts]),
        [None, Some(9.0)]
    );
}

#[test]
fn delta_increase_is_the_sum_of_the_bucket() {
    // Case 10 (R6, R7, R13): points on the edges of the buckets.
    let a = MetricRecord {
        time_ns: 1100 * S,
        start_ns: 1000 * S,
        int_value: Some(10),
        ..Default::default()
    };
    let b = MetricRecord {
        time_ns: 1200 * S,
        start_ns: 1100 * S,
        int_value: Some(20),
        ..Default::default()
    };
    let range = (1000, 1200, 100);
    assert_eq!(
        vals(DELTA_SUM, MetricFn::Increase, range, &[&[a, b]]),
        [Some(10.0), Some(20.0)]
    );
    assert_eq!(
        vals(DELTA_SUM, MetricFn::Rate, range, &[&[a, b]]),
        [Some(0.1), Some(0.2)]
    );
    // R7: a delta point whose start is before `from` counts in full; one
    // whose time is after `to` does not count.
    let early = MetricRecord {
        time_ns: 1050 * S,
        start_ns: 900 * S,
        int_value: Some(7),
        ..Default::default()
    };
    let late = MetricRecord {
        time_ns: 1300 * S,
        start_ns: 1200 * S,
        int_value: Some(5),
        ..Default::default()
    };
    assert_eq!(
        vals(DELTA_SUM, MetricFn::Increase, range, &[&[early, late]]),
        [Some(7.0), None]
    );
}

#[test]
fn buckets_are_open_at_the_start_closed_at_the_end_and_aligned_to_from() {
    // Case 11 (R1, R6).
    let g = Grid::new(1000 * S, 1250 * S, 100 * S).unwrap();
    assert_eq!(g.buckets(), 3);
    assert_eq!(
        [g.edge(0), g.edge(1), g.edge(2), g.edge(3)],
        [1000 * S, 1100 * S, 1200 * S, 1250 * S]
    );
    assert_eq!(g.bucket_of(1000 * S), None);
    assert_eq!(g.bucket_of(1000 * S + 1), Some(0));
    assert_eq!(g.bucket_of(1100 * S), Some(0));
    assert_eq!(g.bucket_of(1100 * S + 1), Some(1));
    assert_eq!(g.bucket_of(1250 * S), Some(2));
    assert_eq!(g.bucket_of(1250 * S + 1), None);
    let pts = [dbl(1000, 0, 1.0), dbl(1100, 0, 2.0), dbl(1250, 0, 3.0)];
    assert_eq!(
        vals(GAUGE, MetricFn::Count, (1000, 1250, 100), &[&pts]),
        [Some(1.0), None, Some(1.0)]
    );
    // Case 15 (R1, R6, R28): 334 buckets, the last one (999, 1000].
    let g = Grid::new(0, 1000, 3).unwrap();
    assert_eq!(g.buckets(), 334);
    assert_eq!((g.edge(333), g.edge(334)), (999, 1000));
    assert_eq!((g.width_ns(0), g.width_ns(333)), (3, 1));
    assert_eq!(g.bucket_of(1000), Some(333));
    assert_eq!(Grid::new(5, 5, 1), Err(GridError::Range));
    assert_eq!(Grid::new(-1, 5, 1), Err(GridError::Range));
    assert_eq!(Grid::new(0, 5, 0), Err(GridError::Step));
    assert_eq!(Grid::new(0, 2001, 1), Err(GridError::TooManyBuckets));
    assert!(Grid::new(0, 2000, 1).is_ok());
    // The default step is at least 60 s: 3600 s gives max(36 s, 60 s).
    assert_eq!(default_step(0, 3600 * S), 60 * S);
    assert_eq!(default_step(0, 12_000 * S), 120 * S);
    assert_eq!(default_step(0, 6_000 * S + 1), 60 * S + 1);
    // R1: the arithmetic is in i128, so the extremes do not overflow.
    let g = Grid::new(0, i64::MAX, i64::MAX).unwrap();
    assert_eq!((g.buckets(), g.edge(1)), (1, i64::MAX));
}

#[test]
fn rate_is_increase_over_the_bucket_width() {
    // Case 12 (R14, R22): the last bucket is 50 s wide.
    let pts = [int(1150, 10, 0), int(1240, 10, 10)];
    let range = (1000, 1250, 100);
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [None, None, Some(10.0)]
    );
    assert_eq!(
        vals(CUM_SUM, MetricFn::Rate, range, &[&pts]),
        [None, None, Some(0.2)]
    );
    // Case 13 (R2, R7, R14): a counter rising 1 a second, exported every 60 s.
    // read_from = 1000 - max(90, 600) = 400, and the point at 1000 only
    // serves as the predecessor of 1060.
    let g = Grid::new(1000 * S, 1270 * S, 90 * S).unwrap();
    assert_eq!(
        Plan::new(CUM_SUM, MetricFn::Rate, g).unwrap().read_from(),
        400 * S
    );
    // A step longer than the look back reads one step back.
    let g = Grid::new(1000 * S, 3000 * S, 900 * S).unwrap();
    assert_eq!(
        Plan::new(CUM_SUM, MetricFn::Rate, g).unwrap().read_from(),
        100 * S
    );
    let pts = [
        int(1000, 10, 0),
        int(1060, 10, 60),
        int(1120, 10, 120),
        int(1180, 10, 180),
        int(1240, 10, 240),
    ];
    let range = (1000, 1270, 90);
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, range, &[&pts]),
        [Some(60.0), Some(120.0), Some(60.0)]
    );
    assert_eq!(
        vals(CUM_SUM, MetricFn::Rate, range, &[&pts]),
        [
            Some(0.6666666666666666),
            Some(1.3333333333333333),
            Some(0.6666666666666666)
        ]
    );
    // R2: the read starts at `from` for functions that do not look back, and
    // never below 0.
    let g = Grid::new(1000 * S, 1270 * S, 90 * S).unwrap();
    assert_eq!(
        Plan::new(GAUGE, MetricFn::Last, g).unwrap().read_from(),
        1000 * S
    );
    let g = Grid::new(50, 1000, 90).unwrap();
    assert_eq!(
        Plan::new(CUM_SUM, MetricFn::Rate, g).unwrap().read_from(),
        0
    );
}

#[test]
fn pooled_functions_and_last_match_hand_computed_cases() {
    // Case 14 (R10, R11): A has 5 and 7, B has 100, in one bucket.
    let a = [dbl(1010, 0, 5.0), dbl(1060, 0, 7.0)];
    let b = [dbl(1050, 0, 100.0)];
    let range = (1000, 1100, 100);
    let get = |f| vals(GAUGE, f, range, &[&a, &b]);
    assert_eq!(get(MetricFn::Last), [Some(107.0)]);
    assert_eq!(get(MetricFn::Min), [Some(5.0)]);
    assert_eq!(get(MetricFn::Max), [Some(100.0)]);
    assert_eq!(get(MetricFn::Avg), [Some(37.333333333333336)]);
    assert_eq!(get(MetricFn::Count), [Some(3.0)]);
    assert_eq!(
        run(GAUGE, MetricFn::Count, range, &[&a, &b])
            .unwrap()
            .series,
        2
    );
    // R12: a delta up-down counter with +3 and -1 in one bucket sums to 2.
    let d = [int(1010, 1000, 3), int(1060, 1000, -1)];
    assert_eq!(vals(DELTA_UPDOWN, MetricFn::Sum, range, &[&d]), [Some(2.0)]);
    // R8: `sum` is not allowed on a gauge (cases 14, 37), nor `last` on a delta sum.
    let err = check_function(&GAUGE, MetricFn::Sum).unwrap_err();
    assert_eq!(
        err,
        "`sum` is not allowed on this stream; allowed: last, min, max, avg, count"
    );
    assert!(check_function(&DELTA_UPDOWN, MetricFn::Last).is_err());
    assert!(check_function(&CUM_SUM, MetricFn::Sum).is_err());
    assert!(check_function(&GAUGE, MetricFn::Rate).is_err());
    assert!(check_function(&DELTA_UPDOWN, MetricFn::Rate).is_err());
    assert!(check_function(&DELTA_SUM, MetricFn::Increase).is_ok());
    assert!(check_function(&CUM_SUM, MetricFn::Rate).is_ok());
    assert!(check_function(&CUM_HIST, MetricFn::Increase).is_ok());
    assert!(check_function(&DELTA_EXP, q(0.5)).is_ok());
    assert!(check_function(&DELTA_EXP, MetricFn::Last).is_err());
    assert!(check_function(&DELTA_EXP, q(1.5)).is_err());
    let summary = Stream {
        kind: 11,
        temporality: 0,
        monotonic: false,
    };
    assert_eq!(
        check_function(&summary, MetricFn::Count).unwrap_err(),
        "summary points cannot be queried yet"
    );
    // R10: a series that is fed in two calls (two parts) counts once, and its
    // latest point in a bucket wins across the calls.
    let grid = Grid::new(1000 * S, 1100 * S, 100 * S).unwrap();
    let plan = Plan::new(GAUGE, MetricFn::Last, grid).unwrap();
    let (mut cells, mut sc, mut st) = (None, Scratch::default(), SeriesState::default());
    assert!(st.push(&plan, &mut cells, &mut sc, &a[0]));
    assert!(!st.push(&plan, &mut cells, &mut sc, &a[1]));
    st.finish(&mut cells);
    let mut values = Vec::new();
    cells.unwrap().finish(&plan, &mut values);
    assert_eq!(values, [Some(7.0)]);
}

#[test]
fn explicit_quantile_matches_hand_computed_cases() {
    let at = |bounds: &[f64], counts: &[u64], q: f64| {
        let p = explicit(1050, 1000, bounds, counts);
        vals(
            DELTA_HIST,
            MetricFn::Quantile(q),
            (1000, 1100, 100),
            &[&[p]],
        )[0]
    };
    // Case 16 (R16).
    let (b, c) = ([1.0, 2.0, 4.0], [0, 2, 2, 0]);
    assert_eq!(at(&b, &c, 0.0), Some(1.0));
    assert_eq!(at(&b, &c, 0.5), Some(2.0));
    assert_eq!(at(&b, &c, 0.75), Some(3.0));
    assert_eq!(at(&b, &c, 1.0), Some(4.0));
    // Case 17: the first bucket interpolates from 0, unless its bound is not positive.
    assert_eq!(at(&[10.0, 20.0], &[4, 0, 0], 0.5), Some(5.0));
    assert_eq!(at(&[-5.0, 20.0], &[4, 0, 0], 0.5), Some(-5.0));
    // Case 18: the overflow bucket gives the last bound; no bounds gives NaN.
    assert_eq!(at(&[10.0, 20.0], &[0, 0, 3], 0.5), Some(20.0));
    assert!(is_nan(at(&[], &[3], 0.5)));
    // Case 19 (R9): a total of 0 is NaN, a bucket with no point is null.
    let p = explicit(1050, 1000, &[1.0, 2.0], &[0, 0, 0]);
    let v = vals(DELTA_HIST, q(0.5), (1000, 1200, 100), &[&[p]]);
    assert!(is_nan(v[0]));
    assert_eq!(v[1], None);
    // R15: two delta points in one cell add their vectors: [1, 3] and [1, 1].
    let p1 = explicit(1020, 1000, &[1.0, 2.0], &[1, 3, 0]);
    let p2 = explicit(1030, 1000, &[1.0, 2.0], &[1, 1, 0]);
    assert_eq!(
        vals(DELTA_HIST, q(0.5), (1000, 1100, 100), &[&[p1, p2]]),
        [Some(1.25)]
    );
}

#[test]
fn histogram_reset_is_decided_per_point() {
    let range = (1000, 1200, 100);
    let bounds = [1.0, 2.0];
    // Case 20 (R15, R16, R20): bucket 1 fell from 5 to 3, so p is a reset and
    // is taken whole: increase 11, and the vector [8, 3, 0] gives 5.5/8 = 0.6875.
    let r = explicit(1050, 10, &bounds, &[5, 5, 0]);
    let p = explicit(1150, 10, &bounds, &[8, 3, 0]);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(11.0)]
    );
    assert_eq!(
        vals(CUM_HIST, q(0.5), range, &[&[r, p]]),
        [None, Some(0.6875)]
    );
    // No reset: every bucket grew, p - r = [3, 1, 0], increase 4, and
    // rank 2 of 4 falls in bucket 0 at 2/3.
    let p = explicit(1150, 10, &bounds, &[8, 6, 0]);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(4.0)]
    );
    assert_eq!(
        vals(CUM_HIST, q(0.5), range, &[&[r, p]]),
        [None, Some(0.6666666666666666)]
    );
    // A change of bounds is a reset even when every count grew.
    let p = explicit(1150, 10, &[1.0, 3.0], &[6, 6, 0]);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(12.0)]
    );
    // A smaller zero-bucket-free total (count) is a reset too.
    let mut p = explicit(1150, 10, &bounds, &[6, 6, 0]);
    p.count = Some(9);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(9.0)]
    );
    // R21: a first point with a start inside the read adds in full.
    let p = explicit(1150, 950, &bounds, &[2, 1, 0]);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, range, &[&[p]]),
        [None, Some(3.0)]
    );
}

#[test]
fn mismatched_bounds_or_thresholds_make_the_cell_null_and_list_it() {
    // Case 21 (R9, R15): bounds [1, 2] and [1, 3] in bucket 1.
    let p1 = explicit(1150, 1100, &[1.0, 2.0], &[1, 1, 1]);
    let p2 = explicit(1160, 1100, &[1.0, 3.0], &[1, 1, 1]);
    let out = run(DELTA_HIST, q(0.5), (1000, 1200, 100), &[&[p1, p2]]).unwrap();
    assert_eq!(out.values, [None, None]);
    assert_eq!(out.incompatible, [1]);
    // Equal bounds in the same cell are fine.
    let p2 = explicit(1160, 1100, &[1.0, 2.0], &[1, 1, 1]);
    let out = run(DELTA_HIST, q(0.5), (1000, 1200, 100), &[&[p1, p2]]).unwrap();
    assert_eq!(out.values, [None, Some(1.5)]);
    assert!(out.incompatible.is_empty());
    // Case 29 (R17): zero thresholds 0 and 0.001 in bucket 0.
    let a = expo(1050, 1000, 0, 0, 0.0, (0, &[1]), (0, &[]));
    let b = expo(1060, 1000, 0, 0, 0.001, (0, &[1]), (0, &[]));
    let out = run(DELTA_EXP, q(0.5), (1000, 1200, 100), &[&[a, b]]).unwrap();
    assert_eq!(out.values, [None, None]);
    assert_eq!(out.incompatible, [0]);
    // Incompatible cells stay incompatible when a third point arrives.
    let c = expo(1070, 1000, 0, 0, 0.0, (0, &[1]), (0, &[]));
    let out = run(DELTA_EXP, q(0.5), (1000, 1200, 100), &[&[a, b, c]]).unwrap();
    assert_eq!(out.incompatible, [0]);
}

#[test]
fn exponential_quantile_matches_hand_computed_cases_across_scales() {
    let one = |pts: &[MetricRecord<'_>], q: f64| {
        vals(DELTA_EXP, MetricFn::Quantile(q), (1000, 1100, 100), &[pts])[0]
    };
    // Case 22 (R18): scale 0, positive [2, 2].
    let p = [expo(1050, 1000, 0, 0, 0.0, (0, &[2, 2]), (0, &[]))];
    assert_eq!(one(&p, 0.0), Some(1.0));
    assert_eq!(one(&p, 0.25), Some(std::f64::consts::SQRT_2)); // 1.4142135623730951
    assert_eq!(one(&p, 0.75), Some(2.8284271247461903));
    assert_eq!(one(&p, 1.0), Some(4.0));
    // Case 23 (R17, R18): scale 1 offset 2 [1] and scale 0 offset 1 [1] meet
    // at scale 0, index 1, count 2.
    let p = [
        expo(1050, 1000, 1, 0, 0.0, (2, &[1]), (0, &[])),
        expo(1060, 1000, 0, 0, 0.0, (1, &[1]), (0, &[])),
    ];
    assert_eq!(one(&p, 0.5), Some(2.8284271247461903));
    // Case 24: scale 1 offset -1 [4] goes to index -1 at scale 0, (0.5, 1].
    let p = [
        expo(1050, 1000, 1, 0, 0.0, (-1, &[4]), (0, &[])),
        expo(1060, 1000, 0, 0, 0.0, (0, &[0]), (0, &[])),
    ];
    assert_eq!(one(&p, 0.5), Some(std::f64::consts::FRAC_1_SQRT_2)); // 0.7071067811865476
    // Case 25: scale 1 offset 1 [0, 3] has its 3 at absolute index 2, which is
    // index 1 at scale 0; with scale 0 offset 0 [1]: index 0 has 1, index 1 has 3.
    let p = [
        expo(1050, 1000, 1, 0, 0.0, (1, &[0, 3]), (0, &[])),
        expo(1060, 1000, 0, 0, 0.0, (0, &[1]), (0, &[])),
    ];
    assert_eq!(one(&p, 0.5), Some(2.5198420997897464));
    // Case 26 (R18): negative buckets come most negative first, then zero.
    let p = [expo(1050, 1000, 0, 1, 0.0, (0, &[1]), (0, &[1, 1]))];
    assert_eq!(one(&p, 0.0), Some(-4.0));
    assert_eq!(one(&p, 0.125), Some(-2.8284271247461903));
    assert_eq!(one(&p, 0.5), Some(-1.0));
    assert_eq!(one(&p, 0.625), Some(0.0));
    assert_eq!(one(&p, 1.0), Some(2.0));
    // Case 27 (R19): scale -10 by exponent arithmetic.
    let p = [expo(1050, 1000, -10, 0, 0.0, (0, &[2]), (0, &[]))];
    assert_eq!(one(&p, 0.5), Some(1.3407807929942597e154));
    assert_eq!(one(&p, 1.0), Some(f64::INFINITY));
    let p = [expo(1050, 1000, -10, 0, 0.0, (-1, &[2]), (0, &[]))];
    assert_eq!(one(&p, 0.5), Some(7.458340731200207e-155));
    // R19: a negative bucket beyond f64 is -Inf.
    let p = [expo(1050, 1000, -10, 0, 0.0, (0, &[]), (0, &[2]))];
    assert_eq!(one(&p, 0.0), Some(f64::NEG_INFINITY));
    // R18: no observations is NaN.
    let p = [expo(1050, 1000, 0, 0, 0.0, (0, &[0, 0]), (0, &[]))];
    assert!(is_nan(one(&p, 0.5)));
    // The example of the API text, group "m1", all in one cell each:
    // bucket 0 of A: scale 0, [2, 2], rank 2 ends in index 0 with frac 1: 2.
    let p = [expo(1050, 1000, 0, 0, 0.0, (0, &[2, 2]), (0, &[]))];
    assert_eq!(one(&p, 0.5), Some(2.0));
    // Bucket 5 of that example: scale -10, offset 1, [2], q 0.5 is beyond f64.
    let p = [expo(1050, 1000, -10, 0, 0.0, (1, &[2]), (0, &[]))];
    assert_eq!(one(&p, 0.5), Some(f64::INFINITY));
    // Scale 20: the value comes from exp2 of the exponent, 2^(1/2^20) here.
    let p = [expo(1050, 1000, 20, 0, 0.0, (0, &[1]), (0, &[]))];
    // Compared with a tolerance of 1e-15 around 1.0000006610.
    let v = one(&p, 1.0).unwrap();
    assert!((v - 1.000_000_661_036_882_1).abs() < 1e-15, "{v}");
}

#[test]
fn a_scale_increase_or_threshold_change_is_a_reset() {
    let range = (1000, 1200, 100);
    // Case 28, first half (R17, R20): r at scale 1 offset 2 [3] comes down to
    // scale 0 index 1 with 3, p at scale 0 offset 1 [5] is not a reset;
    // index 1 gains 2.
    let r = expo(1050, 10, 1, 0, 0.0, (2, &[3]), (0, &[]));
    let p = expo(1150, 10, 0, 0, 0.0, (1, &[5]), (0, &[]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(2.0)]
    );
    assert_eq!(
        vals(CUM_EXP, q(0.5), range, &[&[r, p]]),
        [None, Some(2.8284271247461903)]
    );
    // Case 28, second half: the scale rose from 0 to 1, so p is taken whole.
    let r = expo(1050, 10, 0, 0, 0.0, (1, &[5]), (0, &[]));
    let p = expo(1150, 10, 1, 0, 0.0, (2, &[6]), (0, &[]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(6.0)]
    );
    assert_eq!(
        vals(CUM_EXP, q(0.5), range, &[&[r, p]]),
        [None, Some(2.378414230005442)]
    );
    // A zero threshold change is a reset: p is whole (5), not 5 - 3.
    let r = expo(1050, 10, 0, 0, 0.0, (0, &[3]), (0, &[]));
    let p = expo(1150, 10, 0, 0, 0.001, (0, &[5]), (0, &[]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(5.0)]
    );
    // An index that p does not hold counts as 0 there: r has index 1, p has
    // only index 0, so p is a reset even though its total grew.
    let r = expo(1050, 10, 0, 0, 0.0, (1, &[2]), (0, &[]));
    let p = expo(1150, 10, 0, 0, 0.0, (0, &[9]), (0, &[]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(9.0)]
    );
    // A smaller zero count and a smaller negative bucket are resets as well.
    let r = expo(1050, 10, 0, 2, 0.0, (0, &[1]), (0, &[4]));
    let p = expo(1150, 10, 0, 1, 0.0, (0, &[5]), (0, &[4]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(10.0)]
    );
    let p = expo(1150, 10, 0, 3, 0.0, (0, &[5]), (0, &[3]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(11.0)]
    );
    // No reset with a zero bucket and a negative bucket: p - r = zero 3,
    // positive [4], negative [1]; rank 4 of 8 ends in the zero bucket.
    let p = expo(1150, 10, 0, 5, 0.0, (0, &[5]), (0, &[5]));
    assert_eq!(
        vals(CUM_EXP, MetricFn::Increase, range, &[&[r, p]]),
        [None, Some(8.0)]
    );
    assert_eq!(vals(CUM_EXP, q(0.5), range, &[&[r, p]]), [None, Some(0.0)]);
}

#[test]
fn int_counter_differences_are_exact_above_2_pow_53() {
    // Case 32 (R27): f64 subtraction would give 0.
    let pts = [
        int(1050, 10, 9_007_199_254_740_992),
        int(1150, 10, 9_007_199_254_740_993),
    ];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, Some(1.0)]
    );
    // R20, R27: two ints compare as ints, so 2^53 + 1 then 2^53 is a reset
    // that adds the whole value, where f64 would see equal values.
    let pts = [
        int(1050, 10, 9_007_199_254_740_993),
        int(1150, 10, 9_007_199_254_740_992),
    ];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, Some(9_007_199_254_740_992.0)]
    );
    // Histogram counts are differenced in i128.
    let b = [1.0];
    let r = explicit(1050, 10, &b, &[u64::MAX - 1, 0]);
    let p = explicit(1150, 10, &b, &[u64::MAX, 0]);
    assert_eq!(
        vals(CUM_HIST, MetricFn::Increase, (1000, 1200, 100), &[&[r, p]]),
        [None, Some(1.0)]
    );
}

#[test]
fn non_finite_inputs_follow_their_rule() {
    // Case 33 (R26): NaN, 1, 3 in one bucket.
    let pts = [dbl(1010, 0, f64::NAN), dbl(1020, 0, 1.0), dbl(1030, 0, 3.0)];
    let range = (1000, 1100, 100);
    assert_eq!(vals(GAUGE, MetricFn::Min, range, &[&pts]), [Some(1.0)]);
    assert_eq!(vals(GAUGE, MetricFn::Max, range, &[&pts]), [Some(3.0)]);
    assert!(is_nan(vals(GAUGE, MetricFn::Avg, range, &[&pts])[0]));
    assert_eq!(vals(GAUGE, MetricFn::Count, range, &[&pts]), [Some(3.0)]);
    assert_eq!(vals(GAUGE, MetricFn::Last, range, &[&pts]), [Some(3.0)]);
    // NaN last in time: `last` returns it as it is.
    let pts2 = [dbl(1020, 0, 1.0), dbl(1030, 0, f64::NAN)];
    assert!(is_nan(vals(GAUGE, MetricFn::Last, range, &[&pts2])[0]));
    // Every value NaN: `min` and `max` are NaN.
    let nans = [dbl(1010, 0, f64::NAN), dbl(1020, 0, f64::NAN)];
    assert!(is_nan(vals(GAUGE, MetricFn::Min, range, &[&nans])[0]));
    assert!(is_nan(vals(GAUGE, MetricFn::Max, range, &[&nans])[0]));
    // IEEE sums: +Inf and -Inf give NaN; a lone +Inf stays.
    let inf = [dbl(1010, 0, f64::INFINITY), dbl(1020, 0, f64::NEG_INFINITY)];
    assert!(is_nan(vals(GAUGE, MetricFn::Avg, range, &[&inf])[0]));
    let inf = [dbl(1010, 0, f64::INFINITY), dbl(1020, 0, 1.0)];
    assert_eq!(
        vals(GAUGE, MetricFn::Avg, range, &[&inf]),
        [Some(f64::INFINITY)]
    );
    assert_eq!(
        vals(GAUGE, MetricFn::Max, range, &[&inf]),
        [Some(f64::INFINITY)]
    );
    // Case 34 (R21, R26): in a cumulative monotonic sum the NaN is not a
    // valued point and is never a predecessor: 1150 adds 4 - 1.
    let pts = [
        dbl(950, 10, 1.0),
        dbl(1050, 10, f64::NAN),
        dbl(1150, 10, 4.0),
    ];
    assert_eq!(
        vals(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]),
        [None, Some(3.0)]
    );
    // A NaN or an infinity alone lists no group there.
    let pts = [dbl(1050, 10, f64::NAN), dbl(1060, 10, f64::INFINITY)];
    assert!(run(CUM_SUM, MetricFn::Increase, (1000, 1200, 100), &[&pts]).is_none());
    // R9: an infinite delta total renders as an infinite value.
    let pts = [dbl(1050, 1000, f64::INFINITY)];
    assert_eq!(
        vals(DELTA_SUM, MetricFn::Increase, (1000, 1100, 100), &[&pts]),
        [Some(f64::INFINITY)]
    );
}

/// A small linear congruential generator: the property test needs no crate.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[test]
fn the_sum_of_increase_over_all_buckets_equals_one_walk_over_the_points() {
    let mut rng = Lcg(7);
    for _ in 0..300 {
        // A cumulative series that rises and sometimes falls back (a reset).
        let n = 2 + rng.next(60) as usize;
        let (mut t, mut v) = (1000 + rng.next(100) as i64, rng.next(50) as i64);
        let mut pts = Vec::new();
        for _ in 0..n {
            pts.push(int(t, 10, v));
            t += 1 + rng.next(70) as i64;
            v = if rng.next(5) == 0 {
                rng.next(10) as i64
            } else {
                v + rng.next(20) as i64
            };
        }
        let last = pts.last().unwrap().time_ns / S;
        let from = 1000 + rng.next((last - 1000) as u64 + 1) as i64;
        let to = last + rng.next(200) as i64;
        let step = 5 + rng.next(300) as i64;
        if from >= to {
            continue;
        }
        let grid = Grid::new(from * S, to * S, step * S).unwrap();
        let plan = Plan::new(CUM_SUM, MetricFn::Increase, grid).unwrap();
        let read_from = plan.read_from();
        // The model: walk the points of the read once, in order.
        let (mut total, mut prev) = (0i64, None);
        for p in &pts {
            if p.time_ns <= read_from || p.time_ns > to * S {
                continue;
            }
            let v = p.int_value.unwrap();
            if let Some(r) = prev
                && p.time_ns > from * S
            {
                total += if v < r { v } else { v - r };
            }
            prev = Some(v);
        }
        let out = run(CUM_SUM, MetricFn::Increase, (from, to, step), &[&pts]);
        let got: f64 = out.map_or(0.0, |o| o.values.iter().flatten().sum());
        assert_eq!(got, total as f64, "from {from} to {to} step {step}");
    }
}
