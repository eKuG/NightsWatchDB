//! A random walk of metric ingests over every kind of stream (equal times,
//! retried requests, late points, many windows, cumulative and delta points,
//! resets, flagged points), flushes, clean restarts, crashes, merges and
//! retention passes with a clock that moves. After every step every allowed
//! function of every stream, the stream list, the series and the exemplars
//! are compared with a model that keeps every copy of every point in arrival
//! order and applies the read rules of the specification to the first copy.
//!
//! The model does not use the engine's arithmetic: it computes each cell from
//! the rules directly, from all the points of the range at once, where the
//! engine streams them through carried state.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::*;
use nwdb_core::{Error, METRIC_WINDOW_NS};
use nwdb_engine::{
    CompactionOptions, Engine, EngineOptions, ExemplarQuery, MetricAnswer, MetricFn, MetricQuery,
    SeriesQuery, SeriesView, Snapshot,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const W: i64 = METRIC_WINDOW_NS;
/// Points fall in this many metric windows.
const WINDOWS: i64 = 6;
/// Point times and query edges are multiples of this, give or take one.
const U: i64 = W / 8;
const RETENTION: i64 = 2 * W;
/// 10 minutes, as the read specification fixes it.
const LOOK_BACK: i64 = 600_000_000_000;
const SEEDS: u64 = 1_000;
const STEPS: usize = 12;
const SUMMARY: u8 = 11;
const NO_RECORDED_VALUE: u32 = 1;

/// One stream of the walk.
#[derive(Clone, Copy, Debug)]
struct Def {
    name: &'static str,
    kind: u8,
    temporality: u8,
    monotonic: bool,
}

const fn def(name: &'static str, kind: u8, temporality: u8, monotonic: bool) -> Def {
    Def {
        name,
        kind,
        temporality,
        monotonic,
    }
}

const DEFS: [Def; 10] = [
    def("g", GAUGE, 0, false),
    def("c", SUM, CUMULATIVE, true),
    def("u", SUM, CUMULATIVE, false),
    def("d", SUM, DELTA, true),
    def("n", SUM, DELTA, false),
    def("h", HISTOGRAM, CUMULATIVE, false),
    def("hd", HISTOGRAM, DELTA, false),
    def("x", EXPONENTIAL, CUMULATIVE, false),
    def("xd", EXPONENTIAL, DELTA, false),
    def("s", SUMMARY, 0, false),
];

/// The series of every stream; `z` is the one the filters leave out.
const SERIES: [&str; 5] = ["a0", "a1", "b0", "b1", "z0"];

/// The functions the read specification allows for a stream (R8).
fn allowed(d: &Def, q: f64) -> Vec<MetricFn> {
    use MetricFn::*;
    match (d.kind, d.temporality, d.monotonic) {
        (GAUGE, ..) | (SUM, CUMULATIVE, false) => vec![Last, Min, Max, Avg, Count],
        (SUM, CUMULATIVE, true) => vec![Last, Min, Max, Avg, Count, Increase, Rate],
        (SUM, _, false) => vec![Sum, Min, Max, Avg, Count],
        (SUM, _, true) => vec![Sum, Min, Max, Avg, Count, Increase, Rate],
        (HISTOGRAM | EXPONENTIAL, ..) => vec![Increase, Rate, Quantile(q)],
        _ => vec![],
    }
}

/// A function the specification does not allow for the stream.
fn refused(d: &Def) -> MetricFn {
    use MetricFn::*;
    match (d.kind, d.temporality, d.monotonic) {
        (GAUGE, ..) => Sum,
        (SUM, CUMULATIVE, true) => Sum,
        (SUM, CUMULATIVE, false) => Rate,
        (SUM, _, true) => Last,
        (SUM, _, false) => Increase,
        _ => Count,
    }
}

/// The group of a series by its attributes: everything in one group, by the
/// first letter, or one group per series; `None` is filtered out.
fn group_key(attrs: &[u8], grouping: u8) -> Option<String> {
    let text = String::from_utf8(attrs.to_vec()).unwrap();
    match grouping {
        0 => Some(String::new()),
        _ if text.starts_with('z') => None,
        1 => Some(text[..1].to_string()),
        _ => Some(text),
    }
}

// --- Points -----------------------------------------------------------------

/// What the next cumulative point of a series grows from.
#[derive(Clone, Default)]
struct Running {
    value: i64,
    bounds: Vec<f64>,
    counts: Vec<u64>,
    scale: i32,
    offset: i32,
    zero: u64,
}

impl Running {
    /// The same exponential buckets one scale lower.
    fn scale_down(&mut self) {
        let mut at: BTreeMap<i64, u64> = BTreeMap::new();
        for (k, &c) in self.counts.iter().enumerate() {
            *at.entry((i64::from(self.offset) + k as i64) >> 1)
                .or_default() += c;
        }
        let first = *at.keys().next().unwrap();
        let last = *at.keys().last().unwrap();
        self.counts = (first..=last)
            .map(|j| at.get(&j).copied().unwrap_or(0))
            .collect();
        self.offset = first as i32;
        self.scale -= 1;
    }
}

struct Gen {
    rng: StdRng,
    running: HashMap<(&'static str, &'static str), Running>,
}

impl Gen {
    fn point(&mut self, d: &Def) -> TMetric {
        let rng = &mut self.rng;
        let attrs = SERIES[rng.random_range(0..SERIES.len())];
        let window = rng.random_range(0..WINDOWS);
        let t = (window * W + rng.random_range(0..4) * 2 * U + rng.random_range(0..2)).max(1);
        let mut p = TMetric::gauge(d.name, attrs, t, 0);
        p.kind = d.kind;
        p.temporality = d.temporality;
        p.monotonic = d.monotonic;
        p.int = None;
        let cumulative = d.temporality == CUMULATIVE;
        p.start = if cumulative {
            match rng.random_range(0..10) {
                0 => 0,
                1 => t,
                2 => t + 5,
                3 => window * W + U,
                _ => 1,
            }
        } else {
            (t - 10).max(0)
        };
        let r = self.running.entry((d.name, attrs)).or_default();
        let fresh = !cumulative || rng.random_bool(0.15);
        match d.kind {
            GAUGE | SUM => {
                let grows = cumulative && d.monotonic;
                if grows {
                    if fresh {
                        r.value = rng.random_range(0..10);
                    } else {
                        r.value += rng.random_range(0..6);
                    }
                }
                let v = if grows {
                    r.value
                } else {
                    rng.random_range(-20..20)
                };
                if rng.random_bool(0.7) {
                    p.int = Some(v);
                } else {
                    p.double = Some(match rng.random_range(0..30) {
                        0 => f64::NAN,
                        1 => f64::INFINITY,
                        2 => f64::NEG_INFINITY,
                        _ => v as f64 + 0.5,
                    });
                }
            }
            HISTOGRAM => {
                if fresh || r.counts.is_empty() {
                    r.bounds = match rng.random_range(0..8) {
                        0 => vec![],
                        1 => vec![1.0, 3.0, 10.0],
                        _ => vec![1.0, 2.0, 5.0],
                    };
                    r.counts = vec![0; r.bounds.len() + 1];
                }
                for c in &mut r.counts {
                    *c += rng.random_range(0..3);
                }
                p.bounds = Some(r.bounds.clone());
                p.bucket_counts = Some(r.counts.clone());
                p.count = Some(r.counts.iter().sum());
            }
            EXPONENTIAL => {
                if fresh || r.counts.is_empty() {
                    r.scale = rng.random_range(-2..4);
                    r.offset = rng.random_range(-3..3);
                    r.counts = vec![0; rng.random_range(1..4)];
                    r.zero = 0;
                } else if rng.random_bool(0.1) {
                    r.scale_down();
                }
                for c in &mut r.counts {
                    *c += rng.random_range(0..3);
                }
                r.zero += rng.random_range(0..2);
                p.scale = Some(r.scale);
                p.positive_offset = Some(r.offset);
                p.positive_counts = Some(r.counts.clone());
                p.zero_count = Some(r.zero);
                p.zero_threshold = Some(if rng.random_bool(0.05) { 0.001 } else { 0.0 });
                p.count = Some(r.counts.iter().sum::<u64>() + r.zero);
            }
            _ => {
                p.double = Some(rng.random_range(0..10) as f64);
                p.count = Some(rng.random_range(1..5));
            }
        }
        if rng.random_bool(0.1) {
            p = p.flagged();
        }
        if rng.random_bool(0.3) {
            let (a, b) = (rng.random_range(0..250), rng.random_range(0..250));
            p.exemplars = Some(if rng.random_bool(0.5) {
                vec![2, a, b]
            } else {
                vec![1, a, 1, b]
            });
        }
        p
    }

    /// One request: points of random streams, some at the time of another
    /// point of the request with another value.
    fn request(&mut self) -> Vec<TMetric> {
        let n = self.rng.random_range(1..=10);
        let mut out: Vec<TMetric> = Vec::with_capacity(n + 2);
        for _ in 0..n {
            let d = DEFS[self.rng.random_range(0..DEFS.len())];
            out.push(self.point(&d));
        }
        if self.rng.random_bool(0.3) {
            let mut again = out[self.rng.random_range(0..out.len())].clone();
            again.int = again.int.map(|v| v + 3);
            again.double = again.double.map(|v| v * 2.0);
            again.count = again.count.map(|v| v + 1);
            out.push(again);
        }
        out
    }
}

// --- The model ----------------------------------------------------------------

/// Every copy of every point, in arrival order, and whether it is in a part.
#[derive(Default)]
struct Model {
    copies: Vec<(TMetric, bool)>,
}

/// One kept point per (series, time) of a stream: series by id, points by
/// time.
type Kept<'a> = BTreeMap<[u8; 16], Vec<&'a TMetric>>;

impl Model {
    fn ingest(&mut self, points: &[TMetric]) {
        self.copies
            .extend(points.iter().map(|p| (p.clone(), false)));
    }

    fn flush(&mut self) {
        for c in &mut self.copies {
            c.1 = true;
        }
    }

    /// A retention pass at `now`: the copies in parts whose window has ended
    /// by `now - RETENTION` are gone; buffered ones stay.
    fn expire(&mut self, now: i64) {
        let cutoff = now - RETENTION;
        self.copies
            .retain(|(p, in_part)| !*in_part || (p.time / W + 1) * W > cutoff);
    }

    fn buffered(&self) -> usize {
        self.copies.iter().filter(|c| !c.1).count()
    }

    /// The first copy of each (series, time) of the stream (R4).
    fn kept(&self, name: &str) -> Kept<'_> {
        let mut first: BTreeMap<([u8; 16], i64), &TMetric> = BTreeMap::new();
        for (p, _) in self.copies.iter().filter(|c| c.0.name == name) {
            first.entry((p.series_id(), p.time)).or_insert(p);
        }
        let mut out: Kept<'_> = BTreeMap::new();
        for ((id, _), p) in first {
            out.entry(id).or_default().push(p);
        }
        out
    }

    /// Section 2: whether the stream resolves over the read range
    /// `(read_from, to]`: whether any copy of it, in a part or buffered, is
    /// in a window that holds a time of that range.
    fn present(&self, name: &str, read_from: i64, to: i64) -> bool {
        self.copies.iter().any(|(p, _)| {
            let window = p.time / W * W;
            p.name == name && window <= to && window + W - 1 > read_from
        })
    }
}

/// A number value: ints stay ints (R27).
#[derive(Clone, Copy, Debug)]
enum Num {
    I(i64),
    D(f64),
}

impl Num {
    fn of(p: &TMetric) -> Option<Num> {
        match (p.int, p.double) {
            (Some(i), _) => Some(Num::I(i)),
            (None, Some(d)) => Some(Num::D(d)),
            _ => None,
        }
    }

    fn f(self) -> f64 {
        match self {
            Num::I(i) => i as f64,
            Num::D(d) => d,
        }
    }
}

/// An exponential count vector at its scale (R17).
#[derive(Clone, Debug)]
struct Exp {
    scale: i32,
    zero: u64,
    threshold: f64,
    pos: BTreeMap<i64, u64>,
}

impl Exp {
    fn of(p: &TMetric) -> Exp {
        let offset = i64::from(p.positive_offset.unwrap_or(0));
        let mut pos = BTreeMap::new();
        for (k, &c) in p
            .positive_counts
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .enumerate()
        {
            if c > 0 {
                pos.insert(offset + k as i64, c);
            }
        }
        Exp {
            scale: p.scale.unwrap_or(0),
            zero: p.zero_count.unwrap_or(0),
            threshold: p.zero_threshold.unwrap_or(0.0),
            pos,
        }
    }

    /// The buckets at scale `t`, at most this one's.
    fn at_scale(&self, t: i32) -> BTreeMap<i64, u64> {
        let mut out = BTreeMap::new();
        for (&j, &c) in &self.pos {
            *out.entry(j >> (self.scale - t)).or_default() += c;
        }
        out
    }
}

/// What one counted point adds to a cell.
#[derive(Clone, Debug)]
enum Amount {
    Num(f64),
    Explicit(Vec<f64>, Vec<u64>),
    Exp(Exp),
}

/// What a cumulative point adds in full: its value, its count, or its count
/// vector for a quantile.
fn whole(d: &Def, f: MetricFn, p: &TMetric) -> Amount {
    match d.kind {
        SUM => Amount::Num(Num::of(p).unwrap().f()),
        _ if !matches!(f, MetricFn::Quantile(_)) => Amount::Num(p.count.unwrap() as f64),
        HISTOGRAM => Amount::Explicit(p.bounds.clone().unwrap(), p.bucket_counts.clone().unwrap()),
        _ => Amount::Exp(Exp::of(p)),
    }
}

/// R20: whether `p` is a reset against its predecessor `r`, and the amount
/// it adds.
fn chain_amount(d: &Def, f: MetricFn, p: &TMetric, r: &TMetric) -> Amount {
    let quantile = matches!(f, MetricFn::Quantile(_));
    let whole = || whole(d, f, p);
    let count_diff = || (i128::from(p.count.unwrap()) - i128::from(r.count.unwrap())) as f64;
    match d.kind {
        SUM => {
            let (a, b) = (Num::of(p).unwrap(), Num::of(r).unwrap());
            match (a, b) {
                (Num::I(x), Num::I(y)) if x < y => whole(),
                (Num::I(x), Num::I(y)) => Amount::Num((i128::from(x) - i128::from(y)) as f64),
                _ if a.f() < b.f() => whole(),
                _ => Amount::Num(a.f() - b.f()),
            }
        }
        HISTOGRAM => {
            let (pc, rc) = (
                p.bucket_counts.as_deref().unwrap(),
                r.bucket_counts.as_deref().unwrap(),
            );
            let at = |s: &[u64], k: usize| s.get(k).copied().unwrap_or(0);
            let reset = p.count < r.count
                || p.bounds != r.bounds
                || (0..pc.len().max(rc.len())).any(|k| at(pc, k) < at(rc, k));
            if reset {
                whole()
            } else if quantile {
                Amount::Explicit(
                    p.bounds.clone().unwrap(),
                    (0..pc.len()).map(|k| pc[k] - at(rc, k)).collect(),
                )
            } else {
                Amount::Num(count_diff())
            }
        }
        _ => {
            let (pe, re) = (Exp::of(p), Exp::of(r));
            let mut reset = p.count < r.count
                || pe.zero < re.zero
                || pe.threshold != re.threshold
                || pe.scale > re.scale;
            let down = if reset {
                BTreeMap::new()
            } else {
                re.at_scale(pe.scale)
            };
            reset |= down
                .iter()
                .any(|(j, &c)| pe.pos.get(j).copied().unwrap_or(0) < c);
            if reset {
                whole()
            } else if quantile {
                let pos = pe
                    .pos
                    .iter()
                    .map(|(&j, &c)| (j, c - down.get(&j).copied().unwrap_or(0)))
                    .filter(|&(_, c)| c > 0)
                    .collect();
                Amount::Exp(Exp {
                    scale: pe.scale,
                    zero: pe.zero - re.zero,
                    threshold: pe.threshold,
                    pos,
                })
            } else {
                Amount::Num(count_diff())
            }
        }
    }
}

/// R16.
fn explicit_quantile(bounds: &[f64], counts: &[u64], q: f64) -> f64 {
    let n: u64 = counts.iter().sum();
    if n == 0 || bounds.is_empty() {
        return f64::NAN;
    }
    let rank = q * n as f64;
    let mut before = 0u64;
    for (i, &c) in counts.iter().enumerate() {
        if c == 0 {
            continue;
        }
        if (before + c) as f64 >= rank {
            let frac = (rank - before as f64) / c as f64;
            return if i == 0 {
                if bounds[0] > 0.0 {
                    bounds[0] * frac
                } else {
                    bounds[0]
                }
            } else if i == bounds.len() {
                bounds[i - 1]
            } else {
                bounds[i - 1] + (bounds[i] - bounds[i - 1]) * frac
            };
        }
        before += c;
    }
    unreachable!("the rank is at most the total")
}

/// R17 to R19, with no negative buckets.
fn exp_quantile(vs: &[Exp], q: f64) -> Option<f64> {
    if vs.iter().any(|v| v.threshold != vs[0].threshold) {
        return None;
    }
    let t = vs.iter().map(|v| v.scale).min().unwrap();
    let mut pos: BTreeMap<i64, u64> = BTreeMap::new();
    for v in vs {
        for (j, c) in v.at_scale(t) {
            *pos.entry(j).or_default() += c;
        }
    }
    let zero: u64 = vs.iter().map(|v| v.zero).sum();
    let n = zero + pos.values().sum::<u64>();
    if n == 0 {
        return Some(f64::NAN);
    }
    let rank = q * n as f64;
    let mut before = 0u64;
    for (j, c) in std::iter::once((None, zero)).chain(pos.into_iter().map(|(j, c)| (Some(j), c))) {
        if c == 0 {
            continue;
        }
        if (before + c) as f64 >= rank {
            let frac = (rank - before as f64) / c as f64;
            return Some(match j {
                None => 0.0,
                Some(j) => ((j as f64 + frac) * (-f64::from(t)).exp2()).exp2(),
            });
        }
        before += c;
    }
    unreachable!("the rank is at most the total")
}

/// The cells, listed series and incompatible buckets of one listed group.
type Group = (Vec<Option<f64>>, u64, Vec<u32>);

/// R2: a cumulative `increase`, `rate` or `quantile` reads back the larger of
/// one step and 10 minutes; every other read starts at `from`.
fn model_read_from(d: &Def, f: MetricFn, from: i64, step: i64) -> i64 {
    use MetricFn::*;
    let chained = d.temporality == CUMULATIVE && matches!(f, Increase | Rate | Quantile(_));
    if chained {
        (from - step.max(LOOK_BACK)).max(0)
    } else {
        from
    }
}

/// What the model answers for a query: the listed groups by key, and the
/// fewest point rows the engine must read.
fn model_query(
    kept: &Kept<'_>,
    d: &Def,
    f: MetricFn,
    (from, to, step): (i64, i64, i64),
    grouping: u8,
) -> (BTreeMap<String, Group>, u64) {
    use MetricFn::*;
    let n = ((to - from + step - 1) / step) as usize;
    let bucket = |t: i64| (t > from && t <= to).then(|| ((t - from - 1) / step) as usize);
    let width = |i: usize| {
        let edge = |i: usize| (from + i as i64 * step).min(to);
        (edge(i + 1) - edge(i)) as f64 / 1e9
    };
    let cumulative = d.temporality == CUMULATIVE;
    let chained = cumulative && matches!(f, Increase | Rate | Quantile(_));
    let read_from = model_read_from(d, f, from, step);
    let cum_mono = d.kind == SUM && cumulative && d.monotonic;
    let flagged = |p: &TMetric| p.flags & NO_RECORDED_VALUE != 0;
    let valued = |p: &TMetric| {
        !flagged(p)
            && (!matches!(d.kind, GAUGE | SUM)
                || Num::of(p).is_some_and(|v| !cum_mono || v.f().is_finite()))
    };

    let mut amounts: BTreeMap<String, (u64, Vec<Vec<Amount>>)> = BTreeMap::new();
    let mut fewest_reads = 0;
    for pts in kept.values() {
        let Some(key) = group_key(&pts[0].attrs, grouping) else {
            continue;
        };
        fewest_reads += pts
            .iter()
            .filter(|p| p.time > read_from && p.time <= to)
            .count() as u64;
        // R25: a series counts if it has a valued point in the range.
        if !pts.iter().any(|p| bucket(p.time).is_some() && valued(p)) {
            continue;
        }
        let g = amounts
            .entry(key)
            .or_insert_with(|| (0, vec![Vec::new(); n]));
        g.0 += 1;
        let cells = &mut g.1;
        let in_range = pts.iter().filter(|p| bucket(p.time).is_some());
        match f {
            // R10: the latest valued point of the series in each bucket,
            // nothing if the latest kept point there is flagged.
            Last => {
                let mut latest: BTreeMap<usize, Option<f64>> = BTreeMap::new();
                for p in in_range {
                    if flagged(p) {
                        latest.insert(bucket(p.time).unwrap(), None);
                    } else if valued(p) {
                        latest.insert(bucket(p.time).unwrap(), Some(Num::of(p).unwrap().f()));
                    }
                }
                for (b, v) in latest {
                    if let Some(v) = v {
                        cells[b].push(Amount::Num(v));
                    }
                }
            }
            _ if chained => {
                // R21, R22: chains by start, from the read start.
                let mut prev: HashMap<i64, &TMetric> = HashMap::new();
                for &p in pts
                    .iter()
                    .filter(|p| p.time > read_from && p.time <= to && valued(p))
                {
                    let t = p.time;
                    let start = if p.start <= 0 || p.start > t {
                        0
                    } else {
                        p.start
                    };
                    let amount = match prev.get(&start) {
                        Some(&r) => Some(chain_amount(d, f, p, r)),
                        None if t > from && 0 < start && start < t && start >= read_from => {
                            Some(whole(d, f, p))
                        }
                        None => None,
                    };
                    prev.insert(start, p);
                    if let (Some(a), Some(b)) = (amount, bucket(t)) {
                        cells[b].push(a);
                    }
                }
            }
            _ => {
                for p in in_range.filter(|p| valued(p)) {
                    let b = bucket(p.time).unwrap();
                    cells[b].push(match (d.kind, f) {
                        (GAUGE | SUM, _) => Amount::Num(Num::of(p).unwrap().f()),
                        (_, Quantile(_)) if d.kind == HISTOGRAM => Amount::Explicit(
                            p.bounds.clone().unwrap(),
                            p.bucket_counts.clone().unwrap(),
                        ),
                        (_, Quantile(_)) => Amount::Exp(Exp::of(p)),
                        _ => Amount::Num(p.count.unwrap() as f64),
                    });
                }
            }
        }
    }

    let mut out = BTreeMap::new();
    for (key, (series, cells)) in amounts {
        let mut values = Vec::with_capacity(n);
        let mut incompatible = Vec::new();
        for (i, c) in cells.into_iter().enumerate() {
            if c.is_empty() {
                values.push(None);
                continue;
            }
            let nums: Vec<f64> = c
                .iter()
                .filter_map(|a| match a {
                    Amount::Num(x) => Some(*x),
                    _ => None,
                })
                .collect();
            let sum = || nums.iter().sum::<f64>();
            // R26: min and max pass over NaN unless every value is NaN.
            let pick = |better: fn(f64, f64) -> bool| {
                let mut v: Option<f64> = None;
                for &x in nums.iter().filter(|x| !x.is_nan()) {
                    if v.is_none_or(|v| better(x, v)) {
                        v = Some(x);
                    }
                }
                v.unwrap_or(f64::NAN)
            };
            let v = match f {
                Count => Some(nums.len() as f64),
                Min => Some(pick(|x, v| x < v)),
                Max => Some(pick(|x, v| x > v)),
                Avg => Some(sum() / nums.len() as f64),
                Rate => Some(sum() / width(i)),
                Last | Sum | Increase => Some(sum()),
                Quantile(q) if d.kind == HISTOGRAM => {
                    let bounds = match &c[0] {
                        Amount::Explicit(b, _) => b.clone(),
                        _ => unreachable!(),
                    };
                    let mut counts = vec![0u64; bounds.len() + 1];
                    let mut same = true;
                    for a in &c {
                        let Amount::Explicit(b, k) = a else {
                            unreachable!()
                        };
                        same &= *b == bounds;
                        for (x, y) in counts.iter_mut().zip(k) {
                            *x += y;
                        }
                    }
                    if same {
                        Some(explicit_quantile(&bounds, &counts, q))
                    } else {
                        incompatible.push(i as u32);
                        None
                    }
                }
                Quantile(q) => {
                    let vs: Vec<Exp> = c
                        .iter()
                        .map(|a| match a {
                            Amount::Exp(e) => e.clone(),
                            _ => unreachable!(),
                        })
                        .collect();
                    let v = exp_quantile(&vs, q);
                    if v.is_none() {
                        incompatible.push(i as u32);
                    }
                    v
                }
            };
            values.push(v);
        }
        out.insert(key, (values, series, incompatible));
    }
    (out, fewest_reads)
}

// --- The engine side -----------------------------------------------------------

fn options(dir: &std::path::Path, now: &Arc<AtomicI64>, rng: &mut StdRng) -> EngineOptions {
    let mut o = opts(dir);
    o.retention = Some(Duration::from_nanos(RETENTION as u64));
    o.maintenance_interval = Duration::from_secs(3600);
    let now = now.clone();
    o.clock = Some(Arc::new(move || now.load(Ordering::SeqCst)));
    // Merging off, merging each quiet window whole, or only the tiered rule,
    // which leaves older parts beside a merged one.
    let mode = rng.random_range(0..3);
    if mode > 0 {
        let min_parts = rng.random_range(2..=4);
        o.compaction = CompactionOptions {
            enabled: true,
            min_parts,
            max_parts: rng.random_range(min_parts..=8),
            quiet: if mode == 1 {
                Duration::ZERO
            } else {
                Duration::from_secs(3600)
            },
            retry_backoff: Duration::ZERO,
            background: false,
            ..CompactionOptions::default()
        };
    }
    o
}

fn query(
    s: &Snapshot,
    d: &Def,
    f: MetricFn,
    (from, to, step): (i64, i64, i64),
    grouping: u8,
) -> (nwdb_core::Result<MetricAnswer>, HashMap<u32, String>) {
    let mut ids: HashMap<String, u32> = HashMap::new();
    let mut group_of = |v: &SeriesView<'_>| {
        Ok(group_key(v.attrs, grouping).map(|k| {
            let next = ids.len() as u32;
            *ids.entry(k).or_insert(next)
        }))
    };
    let r = s.metric_query(&mut MetricQuery {
        stream: sel(d.name),
        from_ns: from,
        to_ns: to,
        step_ns: step,
        func: f,
        group_of: &mut group_of,
        max_groups: 100,
        state_bytes: STATE_BYTES,
    });
    (r, ids.into_iter().map(|(k, v)| (v, k)).collect())
}

fn same(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) if x.is_nan() || y.is_nan() => x.is_nan() && y.is_nan(),
        (Some(x), Some(y)) if x.is_infinite() || y.is_infinite() => x == y,
        (Some(x), Some(y)) => (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0),
        _ => false,
    }
}

/// A range and step for a query: edges on multiples of `U`, give or take one.
fn random_range(rng: &mut StdRng) -> (i64, i64, i64) {
    let from = (rng.random_range(0..WINDOWS * 8) * U + rng.random_range(-1..=1)).max(0);
    let len = (rng.random_range(1..=16) * U + rng.random_range(-1..=1)).max(1);
    let steps = [U, 2 * U, W, len, U / 2 + 1, 3 * U + 1, 7 * U];
    (from, from + len, steps[rng.random_range(0..steps.len())])
}

fn check_query(
    s: &Snapshot,
    model: &Model,
    d: &Def,
    f: MetricFn,
    range: (i64, i64, i64),
    grouping: u8,
    what: &str,
) {
    let (from, to, step) = range;
    let present = model.present(d.name, model_read_from(d, f, from, step), to);
    let (r, names) = query(s, d, f, range, grouping);
    let what = format!(
        "{what}: {} {f:?} over {range:?}, grouping {grouping}",
        d.name
    );
    let allowed = allowed(d, 0.5)
        .iter()
        .any(|a| std::mem::discriminant(a) == std::mem::discriminant(&f));
    let ans = match r {
        Err(Error::NotFound(_)) if !present => return,
        Err(Error::InvalidArgument(_)) if present && !allowed => return,
        Ok(a) if present && allowed => a,
        other => panic!("{what}: present {present}, allowed {allowed}: {other:?}"),
    };
    let n = ((to - from + step - 1) / step) as usize;
    let k = ans.group_ids.len();
    assert_eq!(ans.groups as usize, k, "{what}");
    assert_eq!(
        (ans.cells.len(), ans.series.len(), ans.incompatible.len()),
        (k * n, k, k),
        "{what}"
    );
    let mut got: BTreeMap<String, Group> = BTreeMap::new();
    for (i, id) in ans.group_ids.iter().enumerate() {
        let key = names
            .get(id)
            .unwrap_or_else(|| panic!("{what}: group {id} never handed out"));
        got.insert(
            key.clone(),
            (
                ans.cells[i * n..(i + 1) * n].to_vec(),
                ans.series[i],
                ans.incompatible[i].clone(),
            ),
        );
    }
    let kept = model.kept(d.name);
    let (want, fewest) = model_query(&kept, d, f, range, grouping);
    let equal = got.len() == want.len()
        && got.iter().zip(&want).all(|((ka, a), (kb, b))| {
            ka == kb && a.1 == b.1 && a.2 == b.2 && a.0.iter().zip(&b.0).all(|(x, y)| same(*x, *y))
        });
    assert!(equal, "{what}:\n engine {got:?}\n  model {want:?}");
    for (cells, _, incompatible) in want.values() {
        let valued = cells.iter().flatten();
        VALUES.fetch_add(valued.clone().count() as u64, Ordering::Relaxed);
        NANS.fetch_add(
            valued.filter(|v| v.is_nan()).count() as u64,
            Ordering::Relaxed,
        );
        INCOMPATIBLE.fetch_add(incompatible.len() as u64, Ordering::Relaxed);
    }
    let copies = model.copies.iter().filter(|c| c.0.name == d.name).count() as u64;
    assert!(
        fewest <= ans.points_read && ans.points_read <= copies,
        "{what}: points_read {} outside {fewest}..={copies}",
        ans.points_read
    );
}

/// The exemplar items of the kept, unflagged points of a stream in
/// `(from, to]`, by series, time and stored order.
fn model_exemplars(
    kept: &Kept<'_>,
    from: i64,
    to: i64,
    keep_z: bool,
) -> Vec<([u8; 16], i64, Vec<u8>)> {
    let mut out = Vec::new();
    for (id, pts) in kept {
        if !keep_z && pts[0].attrs[0] == b'z' {
            continue;
        }
        for p in pts
            .iter()
            .filter(|p| p.time > from && p.time <= to && p.flags & NO_RECORDED_VALUE == 0)
        {
            let mut rest = p.exemplars.as_deref().unwrap_or(&[]);
            while let [len, tail @ ..] = rest {
                let len = usize::from(*len);
                out.push((*id, p.time, tail[..len].to_vec()));
                rest = &tail[len..];
            }
        }
    }
    out
}

fn check(e: &Engine, model: &Model, rng: &mut StdRng, what: &str) {
    let s = e.snapshot();
    let stats = e.stats();
    assert_eq!(stats.metrics_buffered, model.buffered(), "{what}");
    let in_parts: Vec<&TMetric> = model.copies.iter().filter(|c| c.1).map(|c| &c.0).collect();
    let mut distinct: Vec<([u8; 16], i64)> =
        in_parts.iter().map(|p| (p.series_id(), p.time)).collect();
    distinct.sort_unstable();
    distinct.dedup();
    assert!(
        distinct.len() as u64 <= stats.metric_points
            && stats.metric_points <= in_parts.len() as u64,
        "{what}: {} points in parts, {} distinct of {} copies",
        stats.metric_points,
        distinct.len(),
        in_parts.len()
    );

    // Every allowed function of every stream, and one refused one.
    for _ in 0..2 {
        let range = random_range(rng);
        let grouping = rng.random_range(0..3);
        let q = [0.0, 0.25, 0.5, 0.9, 1.0][rng.random_range(0..5)];
        for d in &DEFS {
            for f in allowed(d, q).into_iter().chain([refused(d)]) {
                check_query(&s, model, d, f, range, grouping, what);
            }
        }
    }

    // The stream list and the series over whole windows: what the parts'
    // records cover is then exactly what the points cover. Which streams
    // resolve follows the windows the range touches, for every read.
    let a = rng.random_range(0..WINDOWS);
    let b = rng.random_range(a + 1..=WINDOWS + 1);
    let (from, to) = ((a * W - 1).max(0), b * W - 1);
    let listed = s.list_metrics(from, to, None, 100).unwrap();
    let names: Vec<&str> = listed.iter().map(|m| m.name.as_str()).collect();
    let mut want: Vec<&str> = DEFS
        .iter()
        .filter(|d| model.present(d.name, from, to))
        .map(|d| d.name)
        .collect();
    want.sort_unstable();
    assert_eq!(names, want, "{what}: streams over ({from}, {to}]");
    for m in &listed {
        let d = DEFS.iter().find(|d| d.name == m.name).unwrap();
        assert_eq!(
            (m.kind, m.temporality, m.monotonic, m.unit.as_str()),
            (d.kind, d.temporality, d.monotonic, "1"),
            "{what}"
        );
        let in_range =
            |c: &&(TMetric, bool)| c.0.name == d.name && c.0.time > from && c.0.time <= to;
        let buffered = model
            .copies
            .iter()
            .filter(in_range)
            .filter(|c| !c.1)
            .count() as u64;
        let stored: Vec<&(TMetric, bool)> = model
            .copies
            .iter()
            .filter(in_range)
            .filter(|c| c.1)
            .collect();
        let mut kinds: Vec<([u8; 16], i64)> =
            stored.iter().map(|c| (c.0.series_id(), c.0.time)).collect();
        kinds.sort_unstable();
        kinds.dedup();
        let (lo, hi) = (
            kinds.len() as u64 + buffered,
            stored.len() as u64 + buffered,
        );
        assert!(
            lo <= m.points && m.points <= hi,
            "{what}: {} points of {} not in {lo}..={hi}",
            m.points,
            m.name
        );
        assert!(
            (1..=SERIES.len() as u64).contains(&m.series_max),
            "{what}: {m:?}"
        );
    }
    let keep_z = rng.random_bool(0.5);
    let filter = |v: &SeriesView<'_>| keep_z || v.attrs[0] != b'z';
    for d in &DEFS {
        let kept = model.kept(d.name);
        let present = model.present(d.name, from, to);
        let mut got = Vec::new();
        let mut after = None;
        let limit = rng.random_range(1..=4);
        loop {
            let page = match s.metric_series(&SeriesQuery {
                stream: sel(d.name),
                from_ns: from,
                to_ns: to,
                after,
                limit,
                max_bytes: usize::MAX,
                filter: &filter,
            }) {
                Err(Error::NotFound(_)) if !present => break,
                r => r.unwrap_or_else(|e| panic!("{what}: series of {}: {e:?}", d.name)),
            };
            got.extend(page.series.iter().map(|s| s.series_id));
            match page.next {
                Some(n) => after = Some(n),
                None => break,
            }
        }
        let want: Vec<[u8; 16]> = kept
            .iter()
            .filter(|(_, pts)| keep_z || pts[0].attrs[0] != b'z')
            .filter(|(_, pts)| pts.iter().any(|p| p.time > from && p.time <= to))
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(
            got, want,
            "{what}: series of {} over ({from}, {to}]",
            d.name
        );
    }

    // Exemplars over a range of a query.
    let (from, to, _) = random_range(rng);
    let limit = if rng.random_bool(0.5) {
        1_000
    } else {
        rng.random_range(1..6)
    };
    for d in &DEFS {
        let present = model.present(d.name, from, to);
        let page = match s.metric_exemplars(&ExemplarQuery {
            stream: sel(d.name),
            from_ns: from,
            to_ns: to,
            limit,
            max_bytes: usize::MAX,
            filter: &filter,
        }) {
            Err(Error::NotFound(_)) if !present => continue,
            r => r.unwrap_or_else(|e| panic!("{what}: exemplars of {}: {e:?}", d.name)),
        };
        let want = model_exemplars(&model.kept(d.name), from, to, keep_z);
        let got: Vec<([u8; 16], i64, Vec<u8>)> = page
            .exemplars
            .into_iter()
            .map(|x| (x.series_id, x.point_time_ns, x.bytes))
            .collect();
        assert_eq!(
            got[..],
            want[..want.len().min(limit)],
            "{what}: exemplars of {} over ({from}, {to}]",
            d.name
        );
        assert_eq!(
            page.truncated,
            want.len() > limit,
            "{what}: exemplars of {}",
            d.name
        );
    }
}

/// What the walks did, summed over seeds, so the test can tell that it
/// reached merges, retention and dropped copies.
#[derive(Default)]
struct Reached {
    merges: AtomicU64,
    removed: AtomicU64,
    dropped: AtomicU64,
}

/// Cells the model and the engine agreed on: with a value, "NaN", and
/// incompatible.
static VALUES: AtomicU64 = AtomicU64::new(0);
static NANS: AtomicU64 = AtomicU64::new(0);
static INCOMPATIBLE: AtomicU64 = AtomicU64::new(0);

impl Reached {
    fn add(&self, e: &Engine) {
        let s = e.stats();
        self.merges.fetch_add(s.merges_done, Ordering::Relaxed);
        self.removed
            .fetch_add(s.retention_parts_removed, Ordering::Relaxed);
        self.dropped
            .fetch_add(s.metric_points_deduplicated, Ordering::Relaxed);
    }
}

fn walk(seed: u64, reached: &Reached) {
    let dir = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(0));
    let mut g = Gen {
        rng: StdRng::seed_from_u64(seed),
        running: HashMap::new(),
    };
    let mut e = open(options(dir.path(), &now, &mut g.rng));
    let mut model = Model::default();
    let mut last: Option<(Vec<TMetric>, usize)> = None;
    let pass = |e: &Engine, model: &mut Model| {
        e.run_maintenance().unwrap();
        model.expire(now.load(Ordering::SeqCst));
    };
    for step in 0..STEPS {
        let op = g.rng.random_range(0..12);
        let what = match op {
            0..=5 => {
                // A retried request is the same request again.
                let (points, per_batch) = match (op, &last) {
                    (5, Some(l)) => l.clone(),
                    _ => (g.request(), g.rng.random_range(0..4)),
                };
                ingest_metrics(&e, &points, per_batch).unwrap();
                model.ingest(&points);
                last = Some((points, per_batch));
                if op == 5 { "retry" } else { "ingest" }
            }
            6 | 7 => {
                e.flush().unwrap();
                model.flush();
                pass(&e, &mut model);
                "flush"
            }
            8 => {
                now.fetch_add(g.rng.random_range(W..3 * W), Ordering::SeqCst);
                pass(&e, &mut model);
                "clock"
            }
            9 | 10 => {
                reached.add(&e);
                if op == 9 {
                    e.shutdown().unwrap();
                    model.flush();
                }
                drop(e);
                e = open(options(dir.path(), &now, &mut g.rng));
                pass(&e, &mut model);
                if op == 9 { "restart" } else { "crash" }
            }
            _ => {
                pass(&e, &mut model);
                "pass"
            }
        };
        check(
            &e,
            &model,
            &mut g.rng,
            &format!("seed {seed}, step {step} ({what})"),
        );
    }
    reached.add(&e);
    e.shutdown().unwrap();
}

/// The walk for `SEEDS` seeds, on as many threads as the machine has. A
/// failing seed is printed; `NWDB_SEED=<n>` runs that one alone.
#[test]
fn model_walk_with_metrics() {
    let started = Instant::now();
    let reached = Reached::default();
    if let Some(seed) = std::env::var("NWDB_SEED").ok().map(|s| s.parse().unwrap()) {
        walk(seed, &reached);
        return;
    }
    let next = AtomicU64::new(0);
    let failed = std::sync::Mutex::new(Vec::new());
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::SeqCst);
                if seed >= SEEDS || failed.lock().unwrap().len() >= 5 {
                    return;
                }
                if catch_unwind(AssertUnwindSafe(|| walk(seed, &reached))).is_err() {
                    eprintln!("model_walk_with_metrics: seed {seed} failed (NWDB_SEED={seed} runs it alone)");
                    failed.lock().unwrap().push(seed);
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    eprintln!(
        "model_walk_with_metrics: {SEEDS} seeds in {:.1} s; {} merges, {} parts removed by retention, {} copies dropped; cells: {} with a value, {} NaN, {} incompatible",
        started.elapsed().as_secs_f64(),
        reached.merges.load(Ordering::Relaxed),
        reached.removed.load(Ordering::Relaxed),
        reached.dropped.load(Ordering::Relaxed),
        VALUES.load(Ordering::Relaxed),
        NANS.load(Ordering::Relaxed),
        INCOMPATIBLE.load(Ordering::Relaxed),
    );
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
    for (what, n) in [
        ("merges", &reached.merges),
        ("parts removed by retention", &reached.removed),
        ("copies dropped", &reached.dropped),
        ("cells with a value", &VALUES),
        ("NaN cells", &NANS),
        ("incompatible cells", &INCOMPATIBLE),
    ] {
        assert!(n.load(Ordering::Relaxed) > 0, "the walks reached no {what}");
    }
}
