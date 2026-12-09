//! Metrics: the metric table, one table of data points per kind of metric, the
//! exemplars of the points, and the attributes of all of them.
//!
//! A data point belongs to the metric whose id is its (delta-coded) parent id,
//! and its attributes and exemplars to its own id. A metric is written as one
//! message; when a request cannot hold it whole, [`MetricCols::emit`] writes a
//! run of its points instead, with the rest of the message repeated.

use arrow_array::types::{Float64Type, UInt8Type, UInt64Type};
use arrow_array::{ArrowPrimitiveType, PrimitiveArray};

use crate::Limits;
use crate::cols::{
    Access, Boolc, Col, F64c, Fixed, I32c, I64c, Lists, Quantiles, Reader, Str, Ts, U32c, U64c,
    Uints,
};
use crate::error::{Error, invalid};
use crate::ipc::Decoded;
use crate::tables::{
    Attrs, Children, Common, Parts, checked_len, distinct, emit_attrs, emit_children, ids, put_id,
    reader, sorted_by, time, ty,
};
use crate::wire::{Count, Sink, put_varint, varint_len, wrap};

fn get<A: Access>(c: &Option<Col<A>>, i: usize) -> Option<A::Item<'_>> {
    c.as_ref().and_then(|c| c.get(i))
}

/// A signed 32-bit value as the varint of a `sint32` field.
fn zigzag(v: i32) -> u64 {
    u64::from(((v << 1) ^ (v >> 31)) as u32)
}

/// The elements of a list as a packed field of 8-byte values.
fn put_fixed_list<S: Sink, T: ArrowPrimitiveType>(
    s: &mut S,
    field: u8,
    l: &Option<Lists<T>>,
    i: usize,
    bytes: fn(T::Native) -> [u8; 8],
) -> Result<(), Error> {
    let Some(l) = l else { return Ok(()) };
    let (a, b) = l.range(i)?;
    if a == b {
        return Ok(());
    }
    let n = (b - a) as u64 * 8;
    s.head(field, n);
    s.nested(n, &mut |o| {
        for j in a..b {
            o.extend_from_slice(&bytes(l.get(j)));
        }
        Ok(())
    })
}

/// The elements of a list of unsigned numbers as a packed varint field.
fn put_varint_list<S: Sink>(
    s: &mut S,
    field: u8,
    l: &Option<Lists<UInt64Type>>,
    i: usize,
) -> Result<(), Error> {
    let Some(l) = l else { return Ok(()) };
    let (a, b) = l.range(i)?;
    if a == b {
        return Ok(());
    }
    let n: u64 = (a..b).map(|j| varint_len(l.get(j)) as u64).sum();
    s.head(field, n);
    s.nested(n, &mut |o| {
        for j in a..b {
            put_varint(o, l.get(j));
        }
        Ok(())
    })
}

/// The id of each data point's metric, resolved: a running sum, or the value
/// itself under `plain`. A null reads as zero, as in the reference consumer.
fn metric_ids(raw: Option<Uints>, plain: bool, rows: usize) -> Result<Vec<u32>, Error> {
    let mut out = Vec::with_capacity(rows);
    let mut acc = 0u64;
    for i in 0..rows {
        let v = u64::from(raw.as_ref().and_then(|r| r.get(i)).unwrap_or(0));
        acc = if plain { v } else { acc + v };
        if acc > u64::from(u16::MAX) {
            return Err(invalid("a data point's metric id passes its range"));
        }
        out.push(acc as u32);
    }
    Ok(out)
}

// ---- exemplars ----

/// The value an exemplar parent id was last coded against: a row whose value
/// equals it stores the difference of the parent ids.
#[derive(Clone, Copy, PartialEq)]
enum Last {
    Nothing,
    Int(i64),
    Double(f64),
}

pub(crate) struct Exemplars {
    ch: Children,
    time: Option<Ts>,
    int: Option<I64c>,
    double: Option<F64c>,
    span: Option<Fixed>,
    trace: Option<Fixed>,
}

impl Exemplars {
    fn read(d: &Decoded, attrs: Option<Attrs>, l: &Limits) -> Result<Option<Self>, Error> {
        let n = d.batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let r = reader(d);
        let int: Option<I64c> = r.col("int_value")?;
        let double: Option<F64c> = r.col("double_value")?;
        let raw = r.uints("parent_id")?;
        let plain = d.plan.plain.contains("parent_id");
        let mut parent = Vec::with_capacity(n);
        let (mut prev, mut last) = (0u32, Last::Nothing);
        for i in 0..n {
            let v = raw.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
            let delta = |prev: u32| {
                prev.checked_add(v)
                    .ok_or_else(|| invalid("an exemplar parent id passes its range"))
            };
            let p = if plain {
                v
            } else if let Some(x) = get(&int, i) {
                if last == Last::Int(x) {
                    delta(prev)?
                } else {
                    last = Last::Int(x);
                    v
                }
            } else if let Some(x) = get(&double, i) {
                // Equal as numbers: a NaN never continues a run.
                if matches!(last, Last::Double(y) if y == x) {
                    delta(prev)?
                } else {
                    last = Last::Double(x);
                    v
                }
            } else {
                delta(prev)?
            };
            parent.push(p);
            prev = p;
        }
        let ch = Children::new(d, attrs, parent)?;
        let mut e = Self {
            ch,
            time: r.col("time_unix_nano")?,
            int,
            double,
            span: r.col("span_id")?,
            trace: r.col("trace_id")?,
        };
        for i in 0..n {
            let mut c = Count(0);
            e.emit(i, &mut c)?;
            let len = checked_len(c.0, l, "an exemplar")?;
            e.ch.len.push(len);
        }
        Ok(Some(e))
    }

    /// One `Exemplar`, with the value where the reference marshaller puts a `oneof`.
    fn emit<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        put_id(s, 4, get(&self.span, i));
        put_id(s, 5, get(&self.trace, i));
        // The reference consumer sets the integer when there is one.
        if let Some(v) = get(&self.int, i) {
            s.fixed64(6, v as u64);
        } else if let Some(v) = get(&self.double, i) {
            s.fixed64(3, v.to_bits());
        }
        let t = time(get(&self.time, i).unwrap_or(0))?;
        if t != 0 {
            s.fixed64(2, t);
        }
        emit_attrs(&self.ch.attrs, self.ch.id[i], 7, s)
    }
}

// ---- data points ----

struct Buckets {
    offset: Option<I32c>,
    counts: Option<Lists<UInt64Type>>,
}

impl Buckets {
    fn read(r: &Reader<'_>, name: &str) -> Result<Self, Error> {
        Ok(Self {
            offset: r.col(&format!("{name}.offset"))?,
            counts: r.list(&format!("{name}.bucket_counts"))?,
        })
    }

    /// The `Buckets` message of row `i` as field `field`; always written.
    fn emit<S: Sink>(&self, i: usize, field: u8, s: &mut S) -> Result<(), Error> {
        let mut c = Count(0);
        self.body(i, &mut c)?;
        s.head(field, c.0);
        s.nested(c.0, &mut |o| self.body(i, o))
    }

    fn body<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        put_varint_list(s, 2, &self.counts, i)?;
        let offset = get(&self.offset, i).unwrap_or(0);
        if offset != 0 {
            s.num(1, zigzag(offset));
        }
        Ok(())
    }
}

// One value per table, behind a box in `Dps`; the variants differ in size by design.
#[allow(clippy::large_enum_variant)]
enum Cols {
    Number {
        int: Option<I64c>,
        double: Option<F64c>,
    },
    Histogram {
        count: Option<U64c>,
        sum: Option<F64c>,
        counts: Option<Lists<UInt64Type>>,
        bounds: Option<Lists<Float64Type>>,
        min: Option<F64c>,
        max: Option<F64c>,
    },
    Exponential {
        count: Option<U64c>,
        sum: Option<F64c>,
        scale: Option<I32c>,
        zero_count: Option<U64c>,
        positive: Buckets,
        negative: Buckets,
        min: Option<F64c>,
        max: Option<F64c>,
        zero_threshold: Option<F64c>,
    },
    Summary {
        count: Option<U64c>,
        sum: Option<F64c>,
        quantiles: Option<Quantiles>,
    },
}

/// The points of one kind in one batch.
pub(crate) struct Dps {
    /// Each row's own id, the key of its attributes and exemplars.
    id: Vec<Option<u32>>,
    /// The metric each row belongs to.
    parent: Vec<u32>,
    /// Row numbers by metric, rows of one metric in the order they arrived.
    order: Vec<u32>,
    /// `prefix[k]` is the size of the first `k` rows of `order` as repeated
    /// `data_points` fields.
    prefix: Vec<u64>,
    len: Vec<u32>,
    start: Option<Ts>,
    time: Option<Ts>,
    flags: Option<U32c>,
    attrs: Option<Attrs>,
    exemplars: Option<Exemplars>,
    cols: Cols,
}

/// The four kinds of points.
#[derive(Clone, Copy)]
enum Kind {
    Number,
    Histogram,
    Exponential,
    Summary,
}

impl Kind {
    /// The payload types of the table, its attributes, and its exemplars and
    /// their attributes if the kind has any.
    fn payloads(self) -> (i32, i32, Option<(i32, i32)>) {
        match self {
            Kind::Number => (
                ty::NUMBER_POINTS,
                ty::NUMBER_POINT_ATTRS,
                Some((ty::NUMBER_EXEMPLARS, ty::NUMBER_EXEMPLAR_ATTRS)),
            ),
            Kind::Histogram => (
                ty::HISTOGRAM_POINTS,
                ty::HISTOGRAM_POINT_ATTRS,
                Some((ty::HISTOGRAM_EXEMPLARS, ty::HISTOGRAM_EXEMPLAR_ATTRS)),
            ),
            Kind::Exponential => (
                ty::EXP_HISTOGRAM_POINTS,
                ty::EXP_HISTOGRAM_POINT_ATTRS,
                Some((
                    ty::EXP_HISTOGRAM_EXEMPLARS,
                    ty::EXP_HISTOGRAM_EXEMPLAR_ATTRS,
                )),
            ),
            Kind::Summary => (ty::SUMMARY_POINTS, ty::SUMMARY_POINT_ATTRS, None),
        }
    }
}

impl Dps {
    /// Reads the tables of one kind. Attributes and exemplars are read even
    /// when no table of points uses them.
    fn read(kind: Kind, parts: &mut Parts, l: &Limits) -> Result<Option<Self>, Error> {
        let (point, attr, ex) = kind.payloads();
        let mut attrs = |t: i32| {
            parts
                .remove(&t)
                .map_or(Ok(None), |d| Attrs::read(&d, u32::MAX, l))
        };
        let own = attrs(attr)?;
        let ex_attrs = match ex {
            Some((_, ea)) => attrs(ea)?,
            None => None,
        };
        let exemplars = match ex.and_then(|(e, _)| parts.remove(&e)) {
            Some(d) => Exemplars::read(&d, ex_attrs, l)?,
            None => None,
        };
        let Some(d) = parts.remove(&point) else {
            return Ok(None);
        };
        let n = d.batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let r = reader(&d);
        let id = ids(&r, "id", u32::MAX, "a data point id")?;
        if !distinct(&id) {
            return Err(invalid("two data points have the same id"));
        }
        let parent = metric_ids(r.uints("parent_id")?, d.plan.plain.contains("parent_id"), n)?;
        let cols = match kind {
            Kind::Number => Cols::Number {
                int: r.col("int_value")?,
                double: r.col("double_value")?,
            },
            Kind::Histogram => Cols::Histogram {
                count: r.col("count")?,
                sum: r.col("sum")?,
                counts: r.list("bucket_counts")?,
                bounds: r.list("explicit_bounds")?,
                min: r.col("min")?,
                max: r.col("max")?,
            },
            Kind::Exponential => Cols::Exponential {
                count: r.col("count")?,
                sum: r.col("sum")?,
                scale: r.col("scale")?,
                zero_count: r.col("zero_count")?,
                positive: Buckets::read(&r, "positive")?,
                negative: Buckets::read(&r, "negative")?,
                min: r.col("min")?,
                max: r.col("max")?,
                zero_threshold: r.col("zero_threshold")?,
            },
            Kind::Summary => Cols::Summary {
                count: r.col("count")?,
                sum: r.col("sum")?,
                quantiles: r.quantiles("quantile")?,
            },
        };
        let order = sorted_by(&parent);
        let mut p = Self {
            id,
            parent,
            order,
            prefix: Vec::new(),
            len: Vec::with_capacity(n),
            start: r.col("start_time_unix_nano")?,
            time: r.col("time_unix_nano")?,
            flags: r.col("flags")?,
            attrs: own,
            exemplars,
            cols,
        };
        for i in 0..n {
            let mut c = Count(0);
            p.emit(i, &mut c)?;
            p.len.push(checked_len(c.0, l, "a data point")?);
        }
        let mut sum = 0u64;
        p.prefix = std::iter::once(0)
            .chain(p.order.iter().map(|&r| {
                sum += wrap(u64::from(p.len[r as usize]));
                sum
            }))
            .collect();
        Ok(Some(p))
    }

    /// The exemplars of row `i` as repeated field `field`.
    fn emit_exemplars<S: Sink>(&self, i: usize, field: u8, s: &mut S) -> Result<(), Error> {
        if let (Some(e), Some(id)) = (&self.exemplars, self.id[i]) {
            emit_children(&e.ch, id, field, s, |r, o| e.emit(r, o))?;
        }
        Ok(())
    }

    /// One data point. Fields are written in the reference marshaller's
    /// order: the order of the fields of its message turned around, which is
    /// highest first except that the attributes come last for most kinds.
    fn emit<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let flags = get(&self.flags, i).unwrap_or(0);
        let t = time(get(&self.time, i).unwrap_or(0))?;
        let start = time(get(&self.start, i).unwrap_or(0))?;
        let times = |s: &mut S| {
            if t != 0 {
                s.fixed64(3, t);
            }
            if start != 0 {
                s.fixed64(2, start);
            }
        };
        let count = |s: &mut S, field: u8, c: &Option<U64c>| {
            let v = get(c, i).unwrap_or(0);
            if v != 0 {
                s.fixed64(field, v);
            }
        };
        let optional = |s: &mut S, field: u8, c: &Option<F64c>| {
            if let Some(v) = get(c, i) {
                s.fixed64(field, v.to_bits());
            }
        };
        let nonzero = |s: &mut S, field: u8, c: &Option<F64c>| {
            if let Some(v) = get(c, i).filter(|v| *v != 0.0) {
                s.fixed64(field, v.to_bits());
            }
        };
        match &self.cols {
            Cols::Number { int, double } => {
                if flags != 0 {
                    s.num(8, u64::from(flags));
                }
                self.emit_exemplars(i, 5, s)?;
                // The reference consumer sets the integer when there is one.
                if let Some(v) = get(int, i) {
                    s.fixed64(6, v as u64);
                } else if let Some(v) = get(double, i) {
                    s.fixed64(4, v.to_bits());
                }
                times(s);
                emit_attrs(&self.attrs, self.id[i], 7, s)
            }
            Cols::Histogram {
                count: c,
                sum,
                counts,
                bounds,
                min,
                max,
            } => {
                optional(s, 12, max);
                optional(s, 11, min);
                if flags != 0 {
                    s.num(10, u64::from(flags));
                }
                self.emit_exemplars(i, 8, s)?;
                put_fixed_list(s, 7, bounds, i, f64::to_le_bytes)?;
                put_fixed_list(s, 6, counts, i, u64::to_le_bytes)?;
                optional(s, 5, sum);
                count(s, 4, c);
                times(s);
                emit_attrs(&self.attrs, self.id[i], 9, s)
            }
            Cols::Exponential {
                count: c,
                sum,
                scale,
                zero_count,
                positive,
                negative,
                min,
                max,
                zero_threshold,
            } => {
                nonzero(s, 14, zero_threshold);
                optional(s, 13, max);
                optional(s, 12, min);
                self.emit_exemplars(i, 11, s)?;
                if flags != 0 {
                    s.num(10, u64::from(flags));
                }
                negative.emit(i, 9, s)?;
                positive.emit(i, 8, s)?;
                count(s, 7, zero_count);
                let scale = get(scale, i).unwrap_or(0);
                if scale != 0 {
                    s.num(6, zigzag(scale));
                }
                optional(s, 5, sum);
                count(s, 4, c);
                times(s);
                emit_attrs(&self.attrs, self.id[i], 1, s)
            }
            Cols::Summary {
                count: c,
                sum,
                quantiles,
            } => {
                if flags != 0 {
                    s.num(8, u64::from(flags));
                }
                if let Some(q) = quantiles {
                    let (a, b) = q.range(i)?;
                    for j in a..b {
                        let (quantile, value) = q.get(j);
                        let n = u64::from(quantile != 0.0) * 9 + u64::from(value != 0.0) * 9;
                        s.head(6, n);
                        s.nested(n, &mut |o| {
                            if value != 0.0 {
                                o.fixed64(2, value.to_bits());
                            }
                            if quantile != 0.0 {
                                o.fixed64(1, quantile.to_bits());
                            }
                            Ok(())
                        })?;
                    }
                }
                nonzero(s, 5, sum);
                count(s, 4, c);
                times(s);
                emit_attrs(&self.attrs, self.id[i], 7, s)
            }
        }
    }
}

// ---- metrics ----

pub(crate) struct MetricCols {
    /// The `metric_type` of each row: 0 to 5.
    kind: Vec<u8>,
    name: Option<Str>,
    description: Option<Str>,
    unit: Option<Str>,
    temporality: Option<I32c>,
    monotonic: Option<Boolc>,
    metadata: Option<Attrs>,
    number: Option<Dps>,
    histogram: Option<Dps>,
    exponential: Option<Dps>,
    summary: Option<Dps>,
    /// For each metric, the part of its table's `order` that holds its points.
    range: Vec<(u32, u32)>,
    /// Bytes of each metric outside its data message: metadata, unit,
    /// description and name.
    head: Vec<u64>,
    /// Bytes of each data message outside its points.
    fixed: Vec<u64>,
}

impl MetricCols {
    pub(crate) fn read(
        r: &Reader<'_>,
        c: &Common,
        parts: &mut Parts,
        l: &Limits,
    ) -> Result<Self, Error> {
        let n = r.batch.num_rows();
        let kind_col: Option<Col<PrimitiveArray<UInt8Type>>> = r.col("metric_type")?;
        let mut kind = Vec::with_capacity(n);
        for i in 0..n {
            let t = get(&kind_col, i).unwrap_or(0);
            if t > 5 {
                return Err(invalid(format!("unknown metric type {t}")));
            }
            kind.push(t);
        }
        let metadata = parts
            .remove(&ty::METRIC_ATTRS)
            .map_or(Ok(None), |d| Attrs::read(&d, u32::from(u16::MAX), l))?;
        let mut m = Self {
            kind,
            name: r.col("name")?,
            description: r.col("description")?,
            unit: r.col("unit")?,
            temporality: r.col("aggregation_temporality")?,
            monotonic: r.col("is_monotonic")?,
            metadata,
            number: Dps::read(Kind::Number, parts, l)?,
            histogram: Dps::read(Kind::Histogram, parts, l)?,
            exponential: Dps::read(Kind::Exponential, parts, l)?,
            summary: Dps::read(Kind::Summary, parts, l)?,
            range: Vec::with_capacity(n),
            head: Vec::with_capacity(n),
            fixed: Vec::with_capacity(n),
        };
        for i in 0..n {
            let range = match (c.id[i], m.table(i)) {
                (Some(id), Some(d)) => {
                    let first = |end: bool| {
                        d.order.partition_point(|&r| {
                            let p = d.parent[r as usize];
                            if end { p <= id } else { p < id }
                        }) as u32
                    };
                    (first(false), first(true))
                }
                _ => (0, 0),
            };
            m.range.push(range);
            let mut h = Count(0);
            m.emit_meta(c, i, &mut h)?;
            m.emit_names(i, &mut h);
            m.head.push(u64::from(checked_len(h.0, l, "a metric")?));
            let mut f = Count(0);
            m.emit_fixed(i, &mut f);
            m.fixed.push(f.0);
        }
        Ok(m)
    }

    /// The table of points that metric `i` reads, if its kind has one.
    fn table(&self, i: usize) -> Option<&Dps> {
        match self.kind[i] {
            1 | 2 => self.number.as_ref(),
            3 => self.histogram.as_ref(),
            4 => self.exponential.as_ref(),
            5 => self.summary.as_ref(),
            _ => None,
        }
    }

    /// The field of `Metric` that holds the data of metric `i`, if it has any.
    fn field(&self, i: usize) -> Option<u8> {
        match self.kind[i] {
            1 => Some(5),
            2 => Some(7),
            3 => Some(9),
            4 => Some(10),
            5 => Some(11),
            _ => None,
        }
    }

    /// How many points metric `i` has.
    pub(crate) fn points(&self, i: usize) -> u32 {
        self.range[i].1 - self.range[i].0
    }

    /// The size of the points `lo..hi` of metric `i`, as repeated fields.
    fn points_len(&self, i: usize, lo: u32, hi: u32) -> u64 {
        match self.table(i) {
            Some(d) => {
                let at = self.range[i].0;
                d.prefix[(at + hi) as usize] - d.prefix[(at + lo) as usize]
            }
            None => 0,
        }
    }

    /// The size of metric `i` with only its points `lo..hi`.
    pub(crate) fn piece_len(&self, i: usize, lo: u32, hi: u32) -> u64 {
        self.head[i]
            + match self.field(i) {
                Some(_) => wrap(self.fixed[i] + self.points_len(i, lo, hi)),
                None => 0,
            }
    }

    /// The metadata of metric `i`: the first field written.
    fn emit_meta<S: Sink>(&self, c: &Common, i: usize, s: &mut S) -> Result<(), Error> {
        emit_attrs(&self.metadata, c.id[i], 12, s)
    }

    /// Unit, description and name: the last fields written.
    fn emit_names<S: Sink>(&self, i: usize, s: &mut S) {
        for (field, col) in [(3, &self.unit), (2, &self.description), (1, &self.name)] {
            let v = get(col, i).unwrap_or("");
            if !v.is_empty() {
                s.bytes(field, v.as_bytes());
            }
        }
    }

    /// What the data message holds besides its points: the temporality and,
    /// for a sum, whether it is monotonic.
    fn emit_fixed<S: Sink>(&self, i: usize, s: &mut S) {
        let kind = self.kind[i];
        if kind == 2 && get(&self.monotonic, i).unwrap_or(false) {
            s.num(3, 1);
        }
        if matches!(kind, 2..=4) {
            let t = get(&self.temporality, i).unwrap_or(0);
            if t != 0 {
                s.num(2, i64::from(t) as u64);
            }
        }
    }

    /// Metric `i` with its points `lo..hi`.
    pub(crate) fn emit<S: Sink>(
        &self,
        c: &Common,
        i: usize,
        lo: u32,
        hi: u32,
        s: &mut S,
    ) -> Result<(), Error> {
        self.emit_meta(c, i, s)?;
        if let Some(field) = self.field(i) {
            let n = self.fixed[i] + self.points_len(i, lo, hi);
            s.head(field, n);
            s.nested(n, &mut |o| {
                self.emit_fixed(i, o);
                if let Some(d) = self.table(i) {
                    let at = self.range[i].0;
                    for &r in &d.order[(at + lo) as usize..(at + hi) as usize] {
                        let n = u64::from(d.len[r as usize]);
                        o.head(1, n);
                        o.nested(n, &mut |o| d.emit(r as usize, o))?;
                    }
                }
                Ok(())
            })?;
        }
        self.emit_names(i, s);
        Ok(())
    }
}
