//! The arithmetic of a metric read: pure functions that turn the points of a
//! stream into one value per (group, bucket). No I/O and no engine state.
//!
//! # How a caller drives it
//!
//! 1. Build a [`Grid`] (the buckets, R1 and R6) and a [`Plan`] (the stream, the
//!    function and the grid; it checks R8 and knows the read start of R2).
//! 2. Keep one `Option<GroupCells>` per group number, all `None` at first, and
//!    one [`Scratch`] for the whole query.
//! 3. Keep one [`SeriesState`] per series. Feed it the points of that series
//!    with [`SeriesState::push`], in time order, already de-duplicated (R4),
//!    with times in `(plan.read_from(), to]` (points outside are ignored). A
//!    series may be fed in several calls, for example one per part, as long as
//!    the order is by time and the same `SeriesState` is used.
//! 4. When a series will get no more points, call [`SeriesState::finish`].
//! 5. At the end, call [`GroupCells::finish`] on each `Some` group. A group is
//!    listed (R25) exactly when its slot became `Some`, which `push` does on
//!    the first valued point in `(from, to]`. `push` returns `true` the first
//!    time a series has such a point, which is the count for `series`.
//!
//! # State between calls
//!
//! - Per series: one [`SeriesState`]. It holds one chain per distinct start
//!   time of the series (R21), in a map by start, so finding the chain of a
//!   point costs the same however many chains there are, and the pending
//!   `last` value (R10). A chain counts [`CHAIN_BYTES`] for its entry. A
//!   histogram chain also holds a copy of its previous point: 8 bytes per
//!   bucket (explicit: bounds and counts; exponential: 16 bytes for each
//!   non-empty bucket). [`SeriesState::heap_bytes`] reports it. The state can
//!   be dropped after `finish`; a series that is split over several parts
//!   must keep it until its last part.
//! - Per group: the [`GroupCells`], one per listed group. Number functions use
//!   16 bytes a bucket. A quantile keeps a count vector per cell: 8 bytes per
//!   explicit bucket, 16 per non-empty exponential bucket. See
//!   [`GroupCells::heap_bytes`].
//! - Per query: one [`Scratch`], whose vectors are reused for every point, so
//!   a point allocates nothing once they have grown.
//!
//! A caller that bounds the state while it grows feeds each point with
//! [`SeriesState::push_measured`], which also returns by how much the point
//! changed the two `heap_bytes` figures: a running total, without counting
//! everything again.

use nwdb_core::MetricRecord;
use std::collections::BTreeMap;
use std::mem;

/// `kind` of a gauge.
pub const KIND_GAUGE: u8 = 5;
/// `kind` of a sum.
pub const KIND_SUM: u8 = 7;
/// `kind` of an explicit-bounds histogram.
pub const KIND_HISTOGRAM: u8 = 9;
/// `kind` of an exponential histogram.
pub const KIND_EXPONENTIAL_HISTOGRAM: u8 = 10;
/// `kind` of a summary.
pub const KIND_SUMMARY: u8 = 11;
/// `temporality` of a delta stream.
pub const TEMPORALITY_DELTA: u8 = 1;
/// `temporality` of a cumulative stream.
pub const TEMPORALITY_CUMULATIVE: u8 = 2;
/// The most buckets a query may have (R28).
pub const MAX_BUCKETS: u32 = 2000;

/// The `flags` bit that marks a point with no recorded value.
pub(crate) const NO_RECORDED_VALUE: u32 = 1;
/// 60 s, the smallest default step.
const MIN_DEFAULT_STEP_NS: i128 = 60_000_000_000;
/// 10 minutes: the least a cumulative `increase`, `rate` or `quantile` reads
/// back before `from` (R2), so that with a step shorter than the export
/// interval the first point in range still finds its predecessor.
pub const LOOK_BACK_NS: i64 = 600_000_000_000;

/// A query function (R8 to R19).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MetricFn {
    /// Latest value per series, summed over the group.
    Last,
    /// Smallest counted value.
    Min,
    /// Largest counted value.
    Max,
    /// Mean of the counted values.
    Avg,
    /// Sum of the counted values (delta sums only).
    Sum,
    /// Number of counted points.
    Count,
    /// `Increase` over the bucket's width in seconds.
    Rate,
    /// Amount added in the bucket.
    Increase,
    /// Quantile of the histogram, with `q` in 0 to 1.
    Quantile(f64),
}

impl MetricFn {
    /// The name the API uses for the function.
    pub fn name(&self) -> &'static str {
        match self {
            MetricFn::Last => "last",
            MetricFn::Min => "min",
            MetricFn::Max => "max",
            MetricFn::Avg => "avg",
            MetricFn::Sum => "sum",
            MetricFn::Count => "count",
            MetricFn::Rate => "rate",
            MetricFn::Increase => "increase",
            MetricFn::Quantile(_) => "quantile",
        }
    }
}

/// The identity of a stream that decides what can be computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stream {
    /// `kind`: 5, 7, 9, 10 or 11.
    pub kind: u8,
    /// `temporality`: 0, 1 or 2.
    pub temporality: u8,
    /// `monotonic`; false for every kind but sum.
    pub monotonic: bool,
}

/// The functions R8 allows on a stream, by name. Empty for a summary.
pub fn allowed_functions(s: &Stream) -> &'static [&'static str] {
    const GAUGE: &[&str] = &["last", "min", "max", "avg", "count"];
    const CUM_MONO: &[&str] = &["last", "min", "max", "avg", "count", "increase", "rate"];
    const DELTA: &[&str] = &["sum", "min", "max", "avg", "count"];
    const DELTA_MONO: &[&str] = &["sum", "min", "max", "avg", "count", "increase", "rate"];
    const HIST: &[&str] = &["increase", "rate", "quantile"];
    let temporal = s.temporality == TEMPORALITY_DELTA || s.temporality == TEMPORALITY_CUMULATIVE;
    let delta = s.temporality == TEMPORALITY_DELTA;
    match s.kind {
        KIND_GAUGE => GAUGE,
        KIND_SUM if temporal => match (delta, s.monotonic) {
            (false, false) => GAUGE,
            (false, true) => CUM_MONO,
            (true, false) => DELTA,
            (true, true) => DELTA_MONO,
        },
        KIND_HISTOGRAM | KIND_EXPONENTIAL_HISTOGRAM if temporal => HIST,
        _ => &[],
    }
}

/// R8: whether `func` may be computed on `stream`. The error is the message
/// for the 400 that names the allowed functions.
pub fn check_function(stream: &Stream, func: MetricFn) -> Result<(), String> {
    if stream.kind == KIND_SUMMARY {
        return Err("summary points cannot be queried yet".to_string());
    }
    let allowed = allowed_functions(stream);
    if !allowed.contains(&func.name()) {
        return Err(format!(
            "`{}` is not allowed on this stream; allowed: {}",
            func.name(),
            allowed.join(", ")
        ));
    }
    if let MetricFn::Quantile(q) = func
        && !(0.0..=1.0).contains(&q)
    {
        return Err("`q` must be 0 to 1".to_string());
    }
    Ok(())
}

/// Why a range and step are refused (R1, R28).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GridError {
    /// `from` < 0 or `from` >= `to`.
    Range,
    /// `step` < 1.
    Step,
    /// More than [`MAX_BUCKETS`] buckets.
    TooManyBuckets,
}

/// R2: where a read of `func` on a stream of `temporality` starts. A
/// cumulative `increase`, `rate` or `quantile` reads back the larger of one
/// step and [`LOOK_BACK_NS`], never below 0, for the predecessors of its
/// first points; every other read starts at `from`.
pub fn read_from(temporality: u8, func: MetricFn, from: i64, step: i64) -> i64 {
    let back = temporality == TEMPORALITY_CUMULATIVE
        && matches!(
            func,
            MetricFn::Increase | MetricFn::Rate | MetricFn::Quantile(_)
        );
    if back {
        from.saturating_sub(step.max(LOOK_BACK_NS)).max(0)
    } else {
        from
    }
}

/// R1: the step used when the request has none.
pub fn default_step(from: i64, to: i64) -> i64 {
    let d = i128::from(to) - i128::from(from);
    ((d + 99) / 100).max(MIN_DEFAULT_STEP_NS) as i64
}

/// The buckets of a query (R1, R6): bucket i is
/// `(from + i * step, min(from + (i + 1) * step, to)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grid {
    from: i64,
    to: i64,
    step: i64,
    n: u32,
}

impl Grid {
    /// Checks 0 <= `from` < `to`, `step` >= 1 and at most [`MAX_BUCKETS`]
    /// buckets. All arithmetic is in i128.
    pub fn new(from: i64, to: i64, step: i64) -> Result<Grid, GridError> {
        if from < 0 || from >= to {
            return Err(GridError::Range);
        }
        if step < 1 {
            return Err(GridError::Step);
        }
        let d = i128::from(to) - i128::from(from);
        let n = (d + i128::from(step) - 1) / i128::from(step);
        if n > i128::from(MAX_BUCKETS) {
            return Err(GridError::TooManyBuckets);
        }
        Ok(Grid {
            from,
            to,
            step,
            n: n as u32,
        })
    }

    /// The number of buckets.
    pub fn buckets(&self) -> usize {
        self.n as usize
    }

    /// The start of bucket `i` (exclusive); `edge(buckets())` is `to`.
    pub fn edge(&self, i: usize) -> i64 {
        (i128::from(self.from) + i as i128 * i128::from(self.step)).min(i128::from(self.to)) as i64
    }

    /// The width of bucket `i` in nanoseconds; the last may be narrower.
    pub fn width_ns(&self, i: usize) -> i64 {
        self.edge(i + 1) - self.edge(i)
    }

    /// The bucket that holds time `t`: none at or before `from`, none after `to`.
    pub fn bucket_of(&self, t: i64) -> Option<usize> {
        if t <= self.from || t > self.to {
            return None;
        }
        Some(((i128::from(t) - i128::from(self.from) - 1) / i128::from(self.step)) as usize)
    }
}

/// What a series' points turn into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// `last`.
    Last,
    /// Number points pooled in the bucket: min, max, avg, count, sum and the
    /// delta `increase` and `rate`.
    Pooled,
    /// Cumulative `increase` and `rate` of a monotonic sum.
    CumNumber,
    /// `increase` and `rate` of a histogram's `count`.
    HistCount,
    /// `quantile` of an explicit histogram.
    Explicit,
    /// `quantile` of an exponential histogram.
    Exponential,
}

/// A checked query: stream, function and buckets.
#[derive(Debug, Clone, Copy)]
pub struct Plan {
    stream: Stream,
    func: MetricFn,
    grid: Grid,
    class: Class,
    read_from: i64,
}

impl Plan {
    /// Checks `func` against R8 and works out the read start (R2).
    pub fn new(stream: Stream, func: MetricFn, grid: Grid) -> Result<Plan, String> {
        check_function(&stream, func)?;
        let hist = stream.kind == KIND_HISTOGRAM || stream.kind == KIND_EXPONENTIAL_HISTOGRAM;
        let cumulative = stream.temporality == TEMPORALITY_CUMULATIVE;
        let class = match func {
            MetricFn::Last => Class::Last,
            MetricFn::Quantile(_) if stream.kind == KIND_HISTOGRAM => Class::Explicit,
            MetricFn::Quantile(_) => Class::Exponential,
            MetricFn::Rate | MetricFn::Increase if hist => Class::HistCount,
            MetricFn::Rate | MetricFn::Increase if cumulative => Class::CumNumber,
            _ => Class::Pooled,
        };
        Ok(Plan {
            stream,
            func,
            grid,
            class,
            read_from: read_from(stream.temporality, func, grid.from, grid.step),
        })
    }

    /// The buckets.
    pub fn grid(&self) -> &Grid {
        &self.grid
    }

    /// R2: the points to feed have time in `(read_from, to]`.
    pub fn read_from(&self) -> i64 {
        self.read_from
    }

    /// R22: a point with no predecessor adds itself in full.
    fn first_counts(&self, start: i64, time: i64) -> bool {
        time > self.grid.from && 0 < start && start < time && start >= self.read_from
    }
}

/// A number point's value, int or double.
#[derive(Debug, Clone, Copy)]
enum Num {
    Int(i64),
    Double(f64),
}

impl Num {
    fn f(self) -> f64 {
        match self {
            Num::Int(i) => i as f64,
            Num::Double(d) => d,
        }
    }

    /// R20: ints compare as ints.
    fn below(self, r: Num) -> bool {
        match (self, r) {
            (Num::Int(a), Num::Int(b)) => a < b,
            _ => self.f() < r.f(),
        }
    }

    /// R27: the difference of two ints is taken in i128.
    fn minus(self, r: Num) -> f64 {
        match (self, r) {
            (Num::Int(a), Num::Int(b)) => (i128::from(a) - i128::from(b)) as f64,
            _ => self.f() - r.f(),
        }
    }
}

/// A sorted list of (absolute bucket index, count), counts above 0.
type Sparse = Vec<(i64, u64)>;

fn sparse_bytes(s: &Sparse) -> usize {
    s.capacity() * mem::size_of::<(i64, u64)>()
}

/// Reusable buffers. One per query; they only ever grow.
#[derive(Debug, Default)]
pub struct Scratch {
    pos: Sparse,
    neg: Sparse,
    rpos: Sparse,
    rneg: Sparse,
    apos: Sparse,
    aneg: Sparse,
    t1: Sparse,
    t2: Sparse,
    counts: Vec<u64>,
}

fn sparse(offset: i32, counts: &[u64], out: &mut Sparse) {
    out.clear();
    for (k, &c) in counts.iter().enumerate() {
        if c > 0 {
            out.push((i64::from(offset) + k as i64, c));
        }
    }
}

/// R17: indexes at a scale `d` steps lower, by arithmetic shift; counts that
/// land on one index are added.
fn shift_into(src: &[(i64, u64)], d: i64, out: &mut Sparse) {
    let d = d.clamp(0, 63) as u32;
    out.clear();
    for &(j, c) in src {
        let j = j >> d;
        match out.last_mut() {
            Some(last) if last.0 == j => last.1 = last.1.saturating_add(c),
            _ => out.push((j, c)),
        }
    }
}

fn merge(a: &mut Sparse, b: &[(i64, u64)], tmp: &mut Sparse) {
    tmp.clear();
    let (mut i, mut k) = (0, 0);
    while i < a.len() || k < b.len() {
        let take_a = k == b.len() || (i < a.len() && a[i].0 <= b[k].0);
        let take_b = i == a.len() || (k < b.len() && b[k].0 <= a[i].0);
        let (j, c) = match (take_a, take_b) {
            (true, true) => (a[i].0, a[i].1.saturating_add(b[k].1)),
            (true, false) => a[i],
            _ => b[k],
        };
        i += usize::from(take_a);
        k += usize::from(take_b);
        tmp.push((j, c));
    }
    mem::swap(a, tmp);
}

fn count_at(s: &[(i64, u64)], j: i64) -> u64 {
    s.binary_search_by_key(&j, |e| e.0).map_or(0, |k| s[k].1)
}

/// Whether every bucket of `r` is at most the same bucket of `cur`.
fn covers(cur: &[(i64, u64)], r: &[(i64, u64)]) -> bool {
    r.iter().all(|&(j, c)| count_at(cur, j) >= c)
}

fn subtract(cur: &[(i64, u64)], r: &[(i64, u64)], out: &mut Sparse) {
    out.clear();
    for &(j, c) in cur {
        let a = c.saturating_sub(count_at(r, j));
        if a > 0 {
            out.push((j, a));
        }
    }
}

/// One cell of a number function.
#[derive(Debug, Clone, Copy, Default)]
struct Cell {
    n: u64,
    v: f64,
}

impl Cell {
    fn add(&mut self, f: MetricFn, x: f64) {
        match f {
            MetricFn::Min if self.n == 0 || self.v.is_nan() || x < self.v => self.v = x,
            MetricFn::Max if self.n == 0 || self.v.is_nan() || x > self.v => self.v = x,
            MetricFn::Min | MetricFn::Max | MetricFn::Count => {}
            _ => self.v += x,
        }
        self.n += 1;
    }

    fn value(&self, f: MetricFn, width_secs: f64) -> Option<f64> {
        if self.n == 0 {
            return None;
        }
        Some(match f {
            MetricFn::Count => self.n as f64,
            MetricFn::Avg => self.v / self.n as f64,
            MetricFn::Rate => self.v / width_secs,
            _ => self.v,
        })
    }
}

/// One cell of an explicit quantile: the count vector (R15).
#[derive(Debug, Clone, Default)]
struct ExplicitCell {
    n: u64,
    incompatible: bool,
    bounds: Vec<f64>,
    counts: Vec<u64>,
}

impl ExplicitCell {
    fn add(&mut self, bounds: &[f64], counts: &[u64]) {
        self.n += 1;
        if self.incompatible {
            return;
        }
        if self.n == 1 {
            self.bounds.extend_from_slice(bounds);
            self.counts.extend_from_slice(counts);
        } else if self.bounds != bounds {
            self.incompatible = true;
            self.bounds = Vec::new();
            self.counts = Vec::new();
        } else {
            if self.counts.len() < counts.len() {
                self.counts.resize(counts.len(), 0);
            }
            for (a, &c) in self.counts.iter_mut().zip(counts) {
                *a = a.saturating_add(c);
            }
        }
    }
}

/// One cell of an exponential quantile: the merged vectors (R17).
#[derive(Debug, Clone, Default)]
struct ExpCell {
    n: u64,
    incompatible: bool,
    threshold: f64,
    scale: i32,
    zero: u64,
    pos: Sparse,
    neg: Sparse,
}

impl ExpCell {
    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        scale: i32,
        zero: u64,
        threshold: f64,
        pos: &[(i64, u64)],
        neg: &[(i64, u64)],
        t1: &mut Sparse,
        t2: &mut Sparse,
    ) {
        self.n += 1;
        if self.incompatible {
            return;
        }
        if self.n == 1 {
            self.scale = scale;
            self.threshold = threshold;
        } else if self.threshold != threshold {
            self.incompatible = true;
            self.pos = Vec::new();
            self.neg = Vec::new();
            return;
        }
        let t = self.scale.min(scale);
        let down_cell = i64::from(self.scale) - i64::from(t);
        let down_new = i64::from(scale) - i64::from(t);
        for (cell, new) in [(&mut self.pos, pos), (&mut self.neg, neg)] {
            if down_cell > 0 {
                shift_into(cell, down_cell, t1);
                mem::swap(cell, t1);
            }
            if down_new > 0 {
                shift_into(new, down_new, t2);
                merge(cell, t2, t1);
            } else {
                merge(cell, new, t1);
            }
        }
        self.scale = t;
        self.zero = self.zero.saturating_add(zero);
    }
}

/// `2^(x * 2^-scale)`, as an exponent, never as a power of a base (R19).
fn pow2(x: f64, scale: i32) -> f64 {
    if x == 0.0 {
        return 1.0;
    }
    (x * (-f64::from(scale)).exp2()).exp2()
}

/// R16: the quantile of one count vector. NaN when it has no observations or
/// no bounds.
fn explicit_quantile(bounds: &[f64], counts: &[u64], q: f64) -> f64 {
    let n: u128 = counts.iter().map(|&c| u128::from(c)).sum();
    if n == 0 || bounds.is_empty() {
        return f64::NAN;
    }
    let rank = q * n as f64;
    let (mut before, mut pick) = (0u128, None);
    for (i, &c) in counts.iter().enumerate() {
        if c == 0 {
            continue;
        }
        let after = before + u128::from(c);
        pick = Some((i, before, c));
        if after as f64 >= rank {
            break;
        }
        before = after;
    }
    let Some((i, before, c)) = pick else {
        return f64::NAN;
    };
    let frac = (rank - before as f64) / c as f64;
    let last = bounds.len() - 1;
    if i == 0 {
        if bounds[0] > 0.0 {
            bounds[0] * frac
        } else {
            bounds[0]
        }
    } else if i > last {
        bounds[last]
    } else {
        bounds[i - 1] + (bounds[i] - bounds[i - 1]) * frac
    }
}

/// R18, R19: the quantile of one merged exponential cell.
fn exp_quantile(cell: &ExpCell, q: f64) -> f64 {
    #[derive(Clone, Copy)]
    enum Side {
        Neg,
        Zero,
        Pos,
    }
    let sum = |s: &Sparse| s.iter().map(|e| u128::from(e.1)).sum::<u128>();
    let n = sum(&cell.neg) + u128::from(cell.zero) + sum(&cell.pos);
    if n == 0 {
        return f64::NAN;
    }
    let rank = q * n as f64;
    let order = cell
        .neg
        .iter()
        .rev()
        .map(|&(j, c)| (Side::Neg, j, c))
        .chain(std::iter::once((Side::Zero, 0, cell.zero)))
        .chain(cell.pos.iter().map(|&(j, c)| (Side::Pos, j, c)));
    let (mut before, mut pick) = (0u128, None);
    for (side, j, c) in order {
        if c == 0 {
            continue;
        }
        let after = before + u128::from(c);
        pick = Some((side, j, before, c));
        if after as f64 >= rank {
            break;
        }
        before = after;
    }
    let Some((side, j, before, c)) = pick else {
        return f64::NAN;
    };
    let frac = (rank - before as f64) / c as f64;
    match side {
        Side::Pos => pow2(j as f64 + frac, cell.scale),
        Side::Neg => -pow2(j as f64 + 1.0 - frac, cell.scale),
        Side::Zero => 0.0,
    }
}

/// The cells of one listed group: one per bucket.
#[derive(Debug, Clone)]
pub struct GroupCells {
    numbers: Vec<Cell>,
    explicit: Vec<ExplicitCell>,
    exponential: Vec<ExpCell>,
}

impl GroupCells {
    /// Empty cells for the plan.
    pub fn new(plan: &Plan) -> GroupCells {
        let n = plan.grid.buckets();
        let (a, b, c) = match plan.class {
            Class::Explicit => (0, n, 0),
            Class::Exponential => (0, 0, n),
            _ => (n, 0, 0),
        };
        GroupCells {
            numbers: vec![Cell::default(); a],
            explicit: vec![ExplicitCell::default(); b],
            exponential: vec![ExpCell::default(); c],
        }
    }

    /// Bytes held, for the state budget (R29).
    pub fn heap_bytes(&self) -> usize {
        self.numbers.capacity() * mem::size_of::<Cell>()
            + self.explicit.capacity() * mem::size_of::<ExplicitCell>()
            + self.exponential.capacity() * mem::size_of::<ExpCell>()
            + (0..self.explicit.len().max(self.exponential.len()))
                .map(|b| self.cell_heap(b))
                .sum::<usize>()
    }

    /// The bytes the vectors of the quantile cell of bucket `b` hold.
    fn cell_heap(&self, b: usize) -> usize {
        self.explicit
            .get(b)
            .map_or(0, |c| (c.bounds.capacity() + c.counts.capacity()) * 8)
            + self
                .exponential
                .get(b)
                .map_or(0, |c| sparse_bytes(&c.pos) + sparse_bytes(&c.neg))
    }

    /// Appends one entry per bucket to `values` (None is null; NaN and the
    /// infinities are values, R9) and returns the indexes of the buckets made
    /// null by incompatible bounds or thresholds.
    pub fn finish(&self, plan: &Plan, values: &mut Vec<Option<f64>>) -> Vec<u32> {
        let mut incompatible = Vec::new();
        let q = match plan.func {
            MetricFn::Quantile(q) => q,
            _ => 0.0,
        };
        for i in 0..plan.grid.buckets() {
            let v = match plan.class {
                Class::Explicit => {
                    let c = &self.explicit[i];
                    if c.incompatible {
                        incompatible.push(i as u32);
                        None
                    } else {
                        (c.n > 0).then(|| explicit_quantile(&c.bounds, &c.counts, q))
                    }
                }
                Class::Exponential => {
                    let c = &self.exponential[i];
                    if c.incompatible {
                        incompatible.push(i as u32);
                        None
                    } else {
                        (c.n > 0).then(|| exp_quantile(c, q))
                    }
                }
                _ => {
                    let width = plan.grid.width_ns(i) as f64 / 1e9;
                    self.numbers[i].value(plan.func, width)
                }
            };
            values.push(v);
        }
        incompatible
    }
}

/// The previous point of an explicit histogram chain.
#[derive(Debug, Default)]
struct HistPrev {
    count: u64,
    bounds: Vec<f64>,
    counts: Vec<u64>,
}

/// The previous point of an exponential histogram chain.
#[derive(Debug, Default)]
struct ExpPrev {
    count: u64,
    scale: i32,
    zero: u64,
    threshold: f64,
    pos: Sparse,
    neg: Sparse,
}

#[derive(Debug)]
enum Prev {
    Empty,
    Number(Num),
    Hist(HistPrev),
    Exp(ExpPrev),
}

/// The valued points of one series that share one start (R21).
#[derive(Debug)]
struct Chain {
    start: i64,
    prev: Prev,
}

/// What a chain costs besides the heap its previous point holds: its entry
/// in the series' map, counted twice for its share of the map's nodes, which
/// are a little over half full when the starts come in order.
pub const CHAIN_BYTES: usize = 2 * mem::size_of::<(i64, Chain)>();

impl Chain {
    /// The bytes the copy of its previous point holds.
    fn heap_bytes(&self) -> usize {
        match &self.prev {
            Prev::Hist(h) => (h.bounds.capacity() + h.counts.capacity()) * 8,
            Prev::Exp(e) => sparse_bytes(&e.pos) + sparse_bytes(&e.neg),
            _ => 0,
        }
    }
}

/// The start a point's chain is known by (R21): 0 for an absent start or one
/// after the point's time.
fn chain_start(p: &MetricRecord<'_>) -> i64 {
    if p.start_ns <= 0 || p.start_ns > p.time_ns {
        0
    } else {
        p.start_ns
    }
}

/// What a chain adds for a point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Amount {
    Whole,
    Diff,
}

/// The sink of a point's amount: the group's cells and the bucket, when the
/// point is in `(from, to]`.
type Sink<'a> = Option<(&'a mut GroupCells, usize)>;

/// The carry state of one series (R21, R10, R25).
#[derive(Debug, Default)]
pub struct SeriesState {
    chains: BTreeMap<i64, Chain>,
    last: Option<(usize, Option<f64>)>,
    listed: bool,
}

impl SeriesState {
    /// Bytes held outside the struct itself, for the state budget (R29).
    pub fn heap_bytes(&self) -> usize {
        self.chains
            .values()
            .map(|c| CHAIN_BYTES + c.heap_bytes())
            .sum()
    }

    fn chain(&mut self, start: i64) -> &mut Chain {
        self.chains.entry(start).or_insert(Chain {
            start,
            prev: Prev::Empty,
        })
    }

    /// As [`push`](Self::push), and by how many bytes the point changed
    /// [`heap_bytes`](Self::heap_bytes) of this state plus
    /// [`GroupCells::heap_bytes`] of `cells` (negative when they shrank).
    /// Only the chain and the cell the point reaches are looked at, so the
    /// cost does not grow with the chains or the buckets.
    pub fn push_measured(
        &mut self,
        plan: &Plan,
        cells: &mut Option<GroupCells>,
        sc: &mut Scratch,
        p: &MetricRecord<'_>,
    ) -> (bool, isize) {
        let start = chain_start(p);
        let bucket = plan.grid.bucket_of(p.time_ns);
        let had_cells = cells.is_some();
        let held = |st: &SeriesState, cells: &Option<GroupCells>| {
            st.chains
                .get(&start)
                .map_or(0, |c| CHAIN_BYTES + c.heap_bytes())
                + match (cells, bucket) {
                    (Some(g), _) if !had_cells => g.heap_bytes(),
                    (Some(g), Some(b)) => g.cell_heap(b),
                    _ => 0,
                }
        };
        let before = held(self, cells);
        let first = self.push(plan, cells, sc, p);
        (first, held(self, cells) as isize - before as isize)
    }

    fn commit_last(cells: &mut Option<GroupCells>, b: usize, v: Option<f64>) {
        if let (Some(x), Some(g)) = (v, cells.as_mut()) {
            g.numbers[b].add(MetricFn::Sum, x);
        }
    }

    fn set_last(&mut self, cells: &mut Option<GroupCells>, b: usize, v: Option<f64>) {
        if let Some((pb, pv)) = self.last
            && pb != b
        {
            Self::commit_last(cells, pb, pv);
        }
        self.last = Some((b, v));
    }

    /// Adds the series' pending `last` value to its group. Call it once the
    /// series has no more points.
    pub fn finish(&mut self, cells: &mut Option<GroupCells>) {
        if let Some((b, v)) = self.last.take() {
            Self::commit_last(cells, b, v);
        }
    }

    /// Feeds the next point of the series, in time order and already
    /// de-duplicated. Returns true the first time this series has a valued
    /// point in `(from, to]` (R25); the group's slot in `cells` is made then.
    pub fn push(
        &mut self,
        plan: &Plan,
        cells: &mut Option<GroupCells>,
        sc: &mut Scratch,
        p: &MetricRecord<'_>,
    ) -> bool {
        let t = p.time_ns;
        if t <= plan.read_from || t > plan.grid.to {
            return false;
        }
        let bucket = plan.grid.bucket_of(t);
        if p.flags & NO_RECORDED_VALUE != 0 {
            // R5, R10: no value and never a predecessor, but a flagged latest
            // point removes the series from `last`.
            if let (Class::Last, Some(b)) = (plan.class, bucket) {
                self.set_last(cells, b, None);
            }
            return false;
        }
        let num_class = matches!(plan.class, Class::Last | Class::Pooled | Class::CumNumber);
        let num = match (p.int_value, p.double_value) {
            (Some(i), _) => Some(Num::Int(i)),
            (None, Some(d)) => Some(Num::Double(d)),
            _ => None,
        };
        if num_class {
            let Some(v) = num else { return false };
            let cum_mono = plan.stream.kind == KIND_SUM
                && plan.stream.temporality == TEMPORALITY_CUMULATIVE
                && plan.stream.monotonic;
            if cum_mono && !v.f().is_finite() {
                return false;
            }
        }
        let first = bucket.is_some() && !self.listed;
        if bucket.is_some() {
            self.listed = true;
            cells.get_or_insert_with(|| GroupCells::new(plan));
        }
        let mut sink: Sink<'_> = cells.as_mut().zip(bucket);
        let start = chain_start(p);
        match plan.class {
            Class::Last => {
                if let (Some(v), Some(b)) = (num, bucket) {
                    self.set_last(cells, b, Some(v.f()));
                }
            }
            Class::Pooled => {
                if let (Some(v), Some((g, b))) = (num, sink) {
                    g.numbers[b].add(plan.func, v.f());
                }
            }
            Class::CumNumber => {
                let Some(v) = num else { return first };
                let r = mem::replace(&mut self.chain(start).prev, Prev::Number(v));
                let amount = match r {
                    Prev::Number(r) if v.below(r) => Some(v.f()),
                    Prev::Number(r) => Some(v.minus(r)),
                    _ => plan.first_counts(start, t).then(|| v.f()),
                };
                if let (Some(a), Some((g, b))) = (amount, sink) {
                    g.numbers[b].add(plan.func, a);
                }
            }
            Class::HistCount | Class::Explicit | Class::Exponential => {
                let cumulative = plan.stream.temporality == TEMPORALITY_CUMULATIVE;
                let exp = plan.stream.kind == KIND_EXPONENTIAL_HISTOGRAM;
                match (cumulative, exp) {
                    (false, false) => delta_explicit(plan, p, &mut sink),
                    (false, true) => delta_exp(plan, sc, p, &mut sink),
                    (true, false) => cum_explicit(self.chain(start), plan, sc, p, &mut sink),
                    (true, true) => cum_exp(self.chain(start), plan, sc, p, &mut sink),
                }
            }
        }
        first
    }
}

fn delta_explicit(plan: &Plan, p: &MetricRecord<'_>, sink: &mut Sink<'_>) {
    let Some((g, b)) = sink else { return };
    if plan.class == Class::Explicit {
        g.explicit[*b].add(p.bounds.unwrap_or(&[]), p.bucket_counts.unwrap_or(&[]));
    } else {
        g.numbers[*b].add(plan.func, p.count.unwrap_or(0) as f64);
    }
}

fn delta_exp(plan: &Plan, sc: &mut Scratch, p: &MetricRecord<'_>, sink: &mut Sink<'_>) {
    let Some((g, b)) = sink else { return };
    if plan.class == Class::Exponential {
        sparse(
            p.positive_offset.unwrap_or(0),
            p.positive_counts.unwrap_or(&[]),
            &mut sc.pos,
        );
        sparse(
            p.negative_offset.unwrap_or(0),
            p.negative_counts.unwrap_or(&[]),
            &mut sc.neg,
        );
        g.exponential[*b].add(
            p.scale.unwrap_or(0),
            p.zero_count.unwrap_or(0),
            p.zero_threshold.unwrap_or(0.0),
            &sc.pos,
            &sc.neg,
            &mut sc.t1,
            &mut sc.t2,
        );
    } else {
        g.numbers[*b].add(plan.func, p.count.unwrap_or(0) as f64);
    }
}

fn cum_explicit(
    ch: &mut Chain,
    plan: &Plan,
    sc: &mut Scratch,
    p: &MetricRecord<'_>,
    sink: &mut Sink<'_>,
) {
    let bounds = p.bounds.unwrap_or(&[]);
    let counts = p.bucket_counts.unwrap_or(&[]);
    let count = p.count.unwrap_or(0);
    let had = matches!(ch.prev, Prev::Hist(_));
    if !had {
        ch.prev = Prev::Hist(HistPrev::default());
    }
    let Prev::Hist(r) = &mut ch.prev else { return };
    let amount = if had {
        // R20: one reset test per point.
        let width = counts.len().max(r.counts.len());
        let at = |s: &[u64], k: usize| s.get(k).copied().unwrap_or(0);
        let reset = count < r.count
            || bounds != r.bounds.as_slice()
            || (0..width).any(|k| at(counts, k) < at(&r.counts, k));
        Some(if reset { Amount::Whole } else { Amount::Diff })
    } else {
        plan.first_counts(ch.start, p.time_ns)
            .then_some(Amount::Whole)
    };
    if let (Some(a), Some((g, b))) = (amount, sink.as_mut()) {
        if plan.class == Class::Explicit {
            if a == Amount::Whole {
                g.explicit[*b].add(bounds, counts);
            } else {
                sc.counts.clear();
                sc.counts.extend(
                    counts
                        .iter()
                        .enumerate()
                        .map(|(k, &c)| c - r.counts.get(k).copied().unwrap_or(0)),
                );
                g.explicit[*b].add(bounds, &sc.counts);
            }
        } else {
            let x = if a == Amount::Whole {
                count as f64
            } else {
                (i128::from(count) - i128::from(r.count)) as f64
            };
            g.numbers[*b].add(plan.func, x);
        }
    }
    r.count = count;
    r.bounds.clear();
    r.bounds.extend_from_slice(bounds);
    r.counts.clear();
    r.counts.extend_from_slice(counts);
}

fn cum_exp(
    ch: &mut Chain,
    plan: &Plan,
    sc: &mut Scratch,
    p: &MetricRecord<'_>,
    sink: &mut Sink<'_>,
) {
    let count = p.count.unwrap_or(0);
    let scale = p.scale.unwrap_or(0);
    let zero = p.zero_count.unwrap_or(0);
    let threshold = p.zero_threshold.unwrap_or(0.0);
    let Scratch {
        pos,
        neg,
        rpos,
        rneg,
        apos,
        aneg,
        t1,
        t2,
        ..
    } = sc;
    sparse(
        p.positive_offset.unwrap_or(0),
        p.positive_counts.unwrap_or(&[]),
        pos,
    );
    sparse(
        p.negative_offset.unwrap_or(0),
        p.negative_counts.unwrap_or(&[]),
        neg,
    );
    let had = matches!(ch.prev, Prev::Exp(_));
    if !had {
        ch.prev = Prev::Exp(ExpPrev::default());
    }
    let Prev::Exp(r) = &mut ch.prev else { return };
    let amount = if had {
        // R20, R17: the predecessor is brought down to p's scale first.
        let mut reset =
            count < r.count || zero < r.zero || threshold != r.threshold || scale > r.scale;
        if !reset {
            let d = i64::from(r.scale) - i64::from(scale);
            shift_into(&r.pos, d, rpos);
            shift_into(&r.neg, d, rneg);
            reset = !covers(pos, rpos) || !covers(neg, rneg);
        }
        Some(if reset { Amount::Whole } else { Amount::Diff })
    } else {
        plan.first_counts(ch.start, p.time_ns)
            .then_some(Amount::Whole)
    };
    if let (Some(a), Some((g, b))) = (amount, sink.as_mut()) {
        if plan.class == Class::Exponential {
            if a == Amount::Whole {
                g.exponential[*b].add(scale, zero, threshold, pos, neg, t1, t2);
            } else {
                subtract(pos, rpos, apos);
                subtract(neg, rneg, aneg);
                g.exponential[*b].add(scale, zero - r.zero, threshold, apos, aneg, t1, t2);
            }
        } else {
            let x = if a == Amount::Whole {
                count as f64
            } else {
                (i128::from(count) - i128::from(r.count)) as f64
            };
            g.numbers[*b].add(plan.func, x);
        }
    }
    r.count = count;
    r.scale = scale;
    r.zero = zero;
    r.threshold = threshold;
    r.pos.clone_from(pos);
    r.neg.clone_from(neg);
}
