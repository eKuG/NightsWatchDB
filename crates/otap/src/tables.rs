//! The tables of one batch, with every id resolved, and the OTLP messages they
//! become. A message is laid out once, against [`Sink`], so the length that is
//! computed (without building anything) is the length that is written.

use arrow_array::StringArray;
use std::collections::HashMap;

use crate::cbor;
use crate::cols::{
    Access, Bin, Boolc, Col, Dur, F64c, Fixed, I32c, I64c, Reader, Same, Str, Ts, U8c, U32c,
};
use crate::error::{Error, invalid, too_large};
use crate::ipc::{CHECKED_MIN, Decoded};
use crate::metrics::MetricCols;
use crate::wire::{Count, Sink, varint_len, wrap};
use crate::{Limits, Signal};

/// Payload type numbers (`ArrowPayloadType`).
pub(crate) mod ty {
    pub const RESOURCE_ATTRS: i32 = 1;
    pub const SCOPE_ATTRS: i32 = 2;
    pub const METRICS: i32 = 10;
    pub const NUMBER_POINTS: i32 = 11;
    pub const SUMMARY_POINTS: i32 = 12;
    pub const HISTOGRAM_POINTS: i32 = 13;
    pub const EXP_HISTOGRAM_POINTS: i32 = 14;
    pub const NUMBER_POINT_ATTRS: i32 = 15;
    pub const SUMMARY_POINT_ATTRS: i32 = 16;
    pub const HISTOGRAM_POINT_ATTRS: i32 = 17;
    pub const EXP_HISTOGRAM_POINT_ATTRS: i32 = 18;
    pub const NUMBER_EXEMPLARS: i32 = 19;
    pub const HISTOGRAM_EXEMPLARS: i32 = 20;
    pub const EXP_HISTOGRAM_EXEMPLARS: i32 = 21;
    pub const NUMBER_EXEMPLAR_ATTRS: i32 = 22;
    pub const HISTOGRAM_EXEMPLAR_ATTRS: i32 = 23;
    pub const EXP_HISTOGRAM_EXEMPLAR_ATTRS: i32 = 24;
    pub const METRIC_ATTRS: i32 = 26;
    pub const LOGS: i32 = 30;
    pub const LOG_ATTRS: i32 = 31;
    pub const SPANS: i32 = 40;
    pub const SPAN_ATTRS: i32 = 41;
    pub const SPAN_EVENTS: i32 = 42;
    pub const SPAN_LINKS: i32 = 43;
    pub const SPAN_EVENT_ATTRS: i32 = 44;
    pub const SPAN_LINK_ATTRS: i32 = 45;
}

/// What one row of a table of payload type `ty` holds while its batch is
/// decoded and held, besides its IPC buffers and the keys of its dictionary
/// columns: the per-row vectors the readers of this crate build, at their
/// exact capacity, with the largest temporary ones that live at the same time.
pub(crate) fn row_bytes(ty: i32) -> u64 {
    match ty {
        // `Common`: id, resource id and scope id as `Option<u32>` (8 each);
        // `Tables`: row, resource and scope lengths (8, 4, 4); and one id
        // column read as `u32`, or the copy that checks ids are distinct (4).
        ty::LOGS | ty::SPANS => 44,
        // As above, and `MetricCols`: type (1), point range (8), header
        // length (8) and data field length (8).
        ty::METRICS => 69,
        // `Attrs`: parent ids read (4) and resolved (4), `KeyValue` lengths
        // (4), order (4), prefix sums (8) and the scratch of a stable sort (2).
        ty::RESOURCE_ATTRS
        | ty::SCOPE_ATTRS
        | ty::SPAN_ATTRS
        | ty::SPAN_EVENT_ATTRS
        | ty::SPAN_LINK_ATTRS
        | ty::LOG_ATTRS
        | ty::METRIC_ATTRS
        | ty::NUMBER_POINT_ATTRS
        | ty::SUMMARY_POINT_ATTRS
        | ty::HISTOGRAM_POINT_ATTRS
        | ty::EXP_HISTOGRAM_POINT_ATTRS
        | ty::NUMBER_EXEMPLAR_ATTRS
        | ty::HISTOGRAM_EXEMPLAR_ATTRS
        | ty::EXP_HISTOGRAM_EXEMPLAR_ATTRS => 26,
        // `Children` of events, links and exemplars: parent ids read (4) and
        // resolved (4), ids read (4) and resolved as `Option<u32>` (8), order
        // (4), lengths (4) and sort scratch (2).
        ty::SPAN_EVENTS
        | ty::SPAN_LINKS
        | ty::NUMBER_EXEMPLARS
        | ty::HISTOGRAM_EXEMPLARS
        | ty::EXP_HISTOGRAM_EXEMPLARS => 30,
        // `Dps`: ids as `Option<u32>` (8), metric ids resolved (4), order (4),
        // prefix sums (8), lengths (4) and sort scratch (2), and one id
        // column read as `u32` (4).
        _ => 34,
    }
}

pub(crate) fn reader(d: &Decoded) -> Reader<'_> {
    Reader {
        batch: &d.batch,
        plan: &d.plan,
        dicts: &d.dicts,
        checked: &d.checked,
    }
}

pub(crate) fn is_zero(b: &[u8]) -> bool {
    b.iter().all(|x| *x == 0)
}

/// The largest length a stored message length may take.
fn max_len(l: &Limits) -> u64 {
    l.max_row_bytes.min(u64::from(u32::MAX))
}

pub(crate) fn checked_len(n: u64, l: &Limits, what: &str) -> Result<u32, Error> {
    if n > max_len(l) {
        return Err(too_large(format!(
            "{what} is {n} bytes as OTLP, more than {}",
            max_len(l)
        )));
    }
    Ok(n as u32)
}

/// A time that OTLP carries as an unsigned number. The producer writes
/// `int64(t)`, so a time of 2^63 or more arrives negative, and the reference
/// consumer converts it back bit for bit.
pub(crate) fn time(v: i64) -> u64 {
    v as u64
}

/// `values` is true when no two rows have the same id (rows without one are not counted).
pub(crate) fn distinct(ids: &[Option<u32>]) -> bool {
    let mut v: Vec<u32> = ids.iter().flatten().copied().collect();
    if v.windows(2).all(|w| w[0] < w[1]) {
        return true;
    }
    v.sort_unstable();
    v.windows(2).all(|w| w[0] != w[1])
}

/// Resolves an id column: delta-encoded ids are a running sum, plain ones are
/// taken as they are. `mask` is the largest id of the column's width
/// (`u16::MAX` or `u32::MAX`): the sum wraps there, as the reference's
/// unsigned arithmetic does. A row with no id stays without.
pub(crate) fn ids(r: &Reader<'_>, path: &str, mask: u32) -> Result<Vec<Option<u32>>, Error> {
    let rows = r.batch.num_rows();
    let Some(raw) = r.uints(path)? else {
        return Ok(vec![None; rows]);
    };
    let plain = r.plan.plain.contains(path);
    let mut acc = 0u32;
    Ok((0..rows)
        .map(|i| {
            let v = raw.get(i)?;
            acc = if plain { v } else { acc.wrapping_add(v) } & mask;
            Some(acc)
        })
        .collect())
}

/// Rows indexed by parent id: `order` lists row numbers sorted by parent, rows
/// of one parent in the order they arrived.
pub(crate) fn sorted_by(parent: &[u32]) -> Vec<u32> {
    let mut order: Vec<u32> = (0..parent.len() as u32).collect();
    if !parent.windows(2).all(|w| w[0] <= w[1]) {
        order.sort_by_key(|&r| parent[r as usize]);
    }
    order
}

pub(crate) fn rows_of<'a>(order: &'a [u32], parent: &[u32], p: u32) -> &'a [u32] {
    let lo = order.partition_point(|&r| parent[r as usize] < p);
    let hi = order.partition_point(|&r| parent[r as usize] <= p);
    &order[lo..hi]
}

// ---- values: attributes and log bodies ----

/// The columns that carry a value of any kind: `type` and one column per kind.
struct Vals {
    ty: Option<U8c>,
    str_: Option<Str>,
    int: Option<I64c>,
    double: Option<F64c>,
    flag: Option<Boolc>,
    bytes: Option<Bin>,
    ser: Option<Bin>,
    depth: usize,
    items: usize,
    /// The `AnyValue` body length of each dictionary entry of `ser` that a
    /// map or slice row reads.
    lens: HashMap<u32, u64>,
}

impl Vals {
    /// `prefix` is empty for attribute tables and `body.` for log bodies.
    /// A map or slice value that rows share through a dictionary entry is
    /// checked and measured here once, not once per row, so the time decoding
    /// takes follows the input, not rows times the size of a shared value.
    /// Every row's value is measured by the caller, which checks the others.
    fn read(r: &Reader<'_>, prefix: &str, l: &Limits) -> Result<Self, Error> {
        let p = |n: &str| format!("{prefix}{n}");
        let mut v = Self {
            ty: r.col(&p("type"))?,
            str_: r.col(&p("str"))?,
            int: r.col(&p("int"))?,
            double: r.col(&p("double"))?,
            flag: r.col(&p("bool"))?,
            bytes: r.col(&p("bytes"))?,
            ser: r.col(&p("ser"))?,
            depth: l.max_cbor_depth,
            items: l.max_cbor_elements,
            lens: HashMap::new(),
        };
        let mut lens = HashMap::new();
        let checked = r.checked(&p("ser"));
        let mut checked = checked
            .as_ref()
            .map(|c| c.lock().unwrap_or_else(|e| e.into_inner()));
        for i in 0..r.batch.num_rows() {
            if let (5 | 6, Some(k)) = (v.ty(i), v.ser.as_ref().and_then(|c| c.key(i)))
                && !lens.contains_key(&k)
            {
                let n = match checked.as_ref().and_then(|c| c.get(&k)) {
                    Some(n) => *n,
                    None => {
                        let n = cbor::body_len(&v.parse(i)?);
                        let long = v.ser.as_ref().and_then(|c| c.get(i)).map_or(0, <[u8]>::len)
                            >= CHECKED_MIN;
                        if let (true, Some(c)) = (long, checked.as_mut()) {
                            c.insert(k, n);
                        }
                        n
                    }
                };
                lens.insert(k, n);
            }
        }
        drop(checked);
        v.lens = lens;
        Ok(v)
    }

    fn ty(&self, i: usize) -> u8 {
        self.ty.as_ref().and_then(|c| c.get(i)).unwrap_or(0)
    }

    fn parse(&self, i: usize) -> Result<Vec<cbor::Item<'_>>, Error> {
        let data = self
            .ser
            .as_ref()
            .and_then(|c| c.get(i))
            .ok_or_else(|| invalid("a map or slice value has no serialized form"))?;
        cbor::parse(data, self.depth, self.items)
    }

    /// The body of an `AnyValue` that is not a map or a slice.
    fn scalar<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        match self.ty(i) {
            0 => {}
            1 => s.bytes(
                1,
                self.str_
                    .as_ref()
                    .and_then(|c| c.get(i))
                    .unwrap_or("")
                    .as_bytes(),
            ),
            2 => s.num(
                3,
                self.int.as_ref().and_then(|c| c.get(i)).unwrap_or(0) as u64,
            ),
            3 => s.fixed64(
                4,
                self.double
                    .as_ref()
                    .and_then(|c| c.get(i))
                    .unwrap_or(0.0)
                    .to_bits(),
            ),
            4 => s.num(
                2,
                u64::from(self.flag.as_ref().and_then(|c| c.get(i)).unwrap_or(false)),
            ),
            7 => s.bytes(7, self.bytes.as_ref().and_then(|c| c.get(i)).unwrap_or(&[])),
            t => return Err(invalid(format!("unknown value type {t}"))),
        }
        Ok(())
    }

    /// The value of row `i` as field `field`: the `AnyValue` message with its
    /// header. It is always written; an empty value is a message of length 0.
    fn field<S: Sink>(&self, i: usize, field: u8, s: &mut S) -> Result<(), Error> {
        if matches!(self.ty(i), 5 | 6) {
            let key = self.ser.as_ref().and_then(|c| c.key(i));
            let n = match key.and_then(|k| self.lens.get(&k)) {
                Some(n) => *n,
                None => cbor::body_len(&self.parse(i)?),
            };
            s.head(field, n);
            // Only a writer runs this, for a value it writes.
            return s.nested(n, &mut |o| {
                cbor::write_body(&self.parse(i)?, o);
                Ok(())
            });
        }
        let mut c = Count(0);
        self.scalar(i, &mut c)?;
        s.head(field, c.0);
        self.scalar(i, s)
    }
}

// ---- attributes ----

/// An attribute table, with parent ids resolved.
pub(crate) struct Attrs {
    parent: Vec<u32>,
    order: Vec<u32>,
    /// `prefix[k]` is the size of the first `k` rows of `order` as repeated
    /// `KeyValue` fields, so the size of one parent's attributes is a lookup.
    prefix: Vec<u64>,
    key: Str,
    vals: Vals,
    kv_len: Vec<u32>,
}

impl Attrs {
    /// `None` when the table has no rows. `mask` is the largest parent id of
    /// the table's width: `u16::MAX` or `u32::MAX`.
    pub(crate) fn read(d: &Decoded, mask: u32, l: &Limits) -> Result<Option<Self>, Error> {
        let n = d.batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let r = reader(d);
        let raw = r
            .uints("parent_id")?
            .ok_or_else(|| invalid("an attribute table has no parent_id"))?;
        let key = r
            .col::<StringArray>("key")?
            .ok_or_else(|| invalid("an attribute table has no key"))?;
        let vals = Vals::read(&r, "", l)?;
        if vals.ty.is_none() {
            return Err(invalid("an attribute table has no type"));
        }
        let plain = d.plan.plain.contains("parent_id");
        let mut a = Self {
            parent: Vec::with_capacity(n),
            order: Vec::new(),
            prefix: Vec::new(),
            key,
            vals,
            kv_len: Vec::with_capacity(n),
        };
        let mut prev = 0u32;
        let mut same: [Same; 3] = Default::default();
        for i in 0..n {
            let delta = raw.get(i).unwrap_or(0);
            // The reference reads the column at the table's width and sums in
            // it, so a difference may wrap back to a smaller parent.
            let p = if !plain && i > 0 && a.same(i - 1, i, &mut same) {
                prev.wrapping_add(delta)
            } else {
                delta
            } & mask;
            a.parent.push(p);
            prev = p;
            let mut c = Count(0);
            a.kv(i, &mut c)?;
            a.kv_len.push(checked_len(c.0, l, "an attribute")?);
        }
        a.order = sorted_by(&a.parent);
        let mut sum = 0u64;
        a.prefix = std::iter::once(0)
            .chain(a.order.iter().map(|&r| {
                sum += wrap(u64::from(a.kv_len[r as usize]));
                sum
            }))
            .collect();
        Ok(Some(a))
    }

    fn key(&self, i: usize) -> &str {
        self.key.get(i).unwrap_or("")
    }

    /// Whether row `b` continues the run of row `a` for quasi-delta decoding:
    /// the same type, key and value, for the kinds that have a comparable
    /// value. The reference compares values as it reads them, where a null or
    /// absent column is the kind's zero (`""`, 0, 0.0, false, empty bytes), so
    /// a null equals a null and equals that zero; a NaN equals nothing. Maps,
    /// slices and empty values never continue a run.
    /// `same` holds what comparisons of the key, string and bytes columns
    /// learned so far in this table.
    fn same(&self, a: usize, b: usize, same: &mut [Same; 3]) -> bool {
        let v = &self.vals;
        let t = v.ty(a);
        if t != v.ty(b) || !self.key.same_bytes(a, b, &mut same[0]) {
            return false;
        }
        fn eq<'c, A: Access>(c: &'c Option<Col<A>>, a: usize, b: usize, zero: A::Item<'c>) -> bool
        where
            A::Item<'c>: PartialEq,
        {
            let get = |i| c.as_ref().and_then(|c| c.get(i)).unwrap_or(zero);
            get(a) == get(b)
        }
        match t {
            1 => v
                .str_
                .as_ref()
                .is_none_or(|c| c.same_bytes(a, b, &mut same[1])),
            2 => eq(&v.int, a, b, 0),
            3 => eq(&v.double, a, b, 0.0),
            4 => eq(&v.flag, a, b, false),
            7 => v
                .bytes
                .as_ref()
                .is_none_or(|c| c.same_bytes(a, b, &mut same[2])),
            _ => false,
        }
    }

    /// One `KeyValue`. Messages are written with the highest field number
    /// first, as the reference marshaller does.
    fn kv<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        self.vals.field(i, 2, s)?;
        let k = self.key(i);
        if !k.is_empty() {
            s.bytes(1, k.as_bytes());
        }
        Ok(())
    }

    /// The attributes of `parent` as repeated field `field`, in row order.
    pub(crate) fn emit<S: Sink>(&self, parent: u32, field: u8, s: &mut S) -> Result<(), Error> {
        let lo = self
            .order
            .partition_point(|&r| self.parent[r as usize] < parent);
        let hi = self
            .order
            .partition_point(|&r| self.parent[r as usize] <= parent);
        if s.add_len(self.prefix[hi] - self.prefix[lo]) {
            return Ok(());
        }
        for &r in &self.order[lo..hi] {
            let n = u64::from(self.kv_len[r as usize]);
            s.head(field, n);
            s.nested(n, &mut |o| self.kv(r as usize, o))?;
        }
        Ok(())
    }
}

pub(crate) fn emit_attrs<S: Sink>(
    attrs: &Option<Attrs>,
    id: Option<u32>,
    field: u8,
    s: &mut S,
) -> Result<(), Error> {
    if let (Some(a), Some(id)) = (attrs, id) {
        a.emit(id, field, s)?;
    }
    Ok(())
}

// ---- events and links ----

/// A child table of spans (events or links): rows by parent span id.
pub(crate) struct Children {
    parent: Vec<u32>,
    order: Vec<u32>,
    /// The id of each row that has attributes.
    pub(crate) id: Vec<Option<u32>>,
    pub(crate) attrs: Option<Attrs>,
    pub(crate) len: Vec<u32>,
}

impl Children {
    /// Reads the id and parent id columns. `same` says whether a row continues
    /// the run of the previous one (the parent id is then a delta).
    fn read(
        d: &Decoded,
        attrs: Option<Attrs>,
        mut same: impl FnMut(usize) -> bool,
    ) -> Result<Self, Error> {
        let r = reader(d);
        let n = d.batch.num_rows();
        let raw = r
            .uints("parent_id")?
            .ok_or_else(|| invalid("a child table has no parent_id"))?;
        let plain = d.plan.plain.contains("parent_id");
        let mut parent: Vec<u32> = Vec::with_capacity(n);
        for i in 0..n {
            // The column is 16 bits wide and the reference sums in 16 bits.
            let delta = raw.get(i).unwrap_or(0);
            parent.push(if !plain && i > 0 && same(i) {
                parent[i - 1].wrapping_add(delta) & u32::from(u16::MAX)
            } else {
                delta
            });
        }
        Self::new(d, attrs, parent)
    }

    /// A child table whose parent ids are already resolved.
    pub(crate) fn new(d: &Decoded, attrs: Option<Attrs>, parent: Vec<u32>) -> Result<Self, Error> {
        let id = ids(&reader(d), "id", u32::MAX)?;
        if !distinct(&id) {
            return Err(invalid("two rows of a child table have the same id"));
        }
        let order = sorted_by(&parent);
        Ok(Self {
            parent,
            order,
            id,
            attrs,
            len: Vec::new(),
        })
    }
}

pub(crate) struct Events {
    ch: Children,
    time: Option<Ts>,
    name: Option<Str>,
    dac: Option<U32c>,
}

impl Events {
    fn read(d: &Decoded, attrs: Option<Attrs>, l: &Limits) -> Result<Option<Self>, Error> {
        if d.batch.num_rows() == 0 {
            return Ok(None);
        }
        let r = reader(d);
        let name = r.col::<StringArray>("name")?;
        let mut same = Same::default();
        let ch = Children::read(d, attrs, |i| {
            name.as_ref()
                .is_none_or(|c| c.same_bytes(i - 1, i, &mut same))
        })?;
        let mut e = Self {
            ch,
            time: r.col("time_unix_nano")?,
            name,
            dac: r.col("dropped_attributes_count")?,
        };
        for i in 0..d.batch.num_rows() {
            let mut c = Count(0);
            e.emit(i, &mut c)?;
            let n = checked_len(c.0, l, "an event")?;
            e.ch.len.push(n);
        }
        Ok(Some(e))
    }

    fn emit<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let t = time(self.time.as_ref().and_then(|c| c.get(i)).unwrap_or(0));
        let dac = self.dac.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if dac != 0 {
            s.num(4, u64::from(dac));
        }
        emit_attrs(&self.ch.attrs, self.ch.id[i], 3, s)?;
        let name = self.name.as_ref().and_then(|c| c.get(i)).unwrap_or("");
        if !name.is_empty() {
            s.bytes(2, name.as_bytes());
        }
        if t != 0 {
            s.fixed64(1, t);
        }
        Ok(())
    }
}

pub(crate) struct Links {
    ch: Children,
    trace_id: Option<Fixed>,
    span_id: Option<Fixed>,
    state: Option<Str>,
    dac: Option<U32c>,
    flags: Option<U32c>,
}

impl Links {
    fn read(d: &Decoded, attrs: Option<Attrs>, l: &Limits) -> Result<Option<Self>, Error> {
        if d.batch.num_rows() == 0 {
            return Ok(None);
        }
        let r = reader(d);
        let trace_id = r.col::<arrow_array::FixedSizeBinaryArray>("trace_id")?;
        let tid = |i: usize| trace_id.as_ref().and_then(|c| c.get(i));
        let ch = Children::read(d, attrs, |i| tid(i) == tid(i - 1))?;
        let mut k = Self {
            ch,
            trace_id,
            span_id: r.col("span_id")?,
            state: r.col("trace_state")?,
            dac: r.col("dropped_attributes_count")?,
            flags: r.col("flags")?,
        };
        for i in 0..d.batch.num_rows() {
            let mut c = Count(0);
            k.emit(i, &mut c)?;
            let n = checked_len(c.0, l, "a link")?;
            k.ch.len.push(n);
        }
        Ok(Some(k))
    }

    fn emit<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let fl = self.flags.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if fl != 0 {
            s.fixed32(6, fl);
        }
        let dac = self.dac.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if dac != 0 {
            s.num(5, u64::from(dac));
        }
        emit_attrs(&self.ch.attrs, self.ch.id[i], 4, s)?;
        let st = self.state.as_ref().and_then(|c| c.get(i)).unwrap_or("");
        if !st.is_empty() {
            s.bytes(3, st.as_bytes());
        }
        put_id(s, 2, self.span_id.as_ref().and_then(|c| c.get(i)));
        put_id(s, 1, self.trace_id.as_ref().and_then(|c| c.get(i)));
        Ok(())
    }
}

/// An id field. It is always written; an all-zero id is the same as none.
pub(crate) fn put_id<S: Sink>(s: &mut S, field: u8, id: Option<&[u8]>) {
    s.bytes(field, id.filter(|i| !is_zero(i)).unwrap_or(&[]));
}

pub(crate) fn emit_children<S: Sink, F>(
    ch: &Children,
    parent: u32,
    field: u8,
    s: &mut S,
    emit: F,
) -> Result<(), Error>
where
    F: Fn(usize, &mut Vec<u8>) -> Result<(), Error>,
{
    for &r in rows_of(&ch.order, &ch.parent, parent) {
        let n = u64::from(ch.len[r as usize]);
        s.head(field, n);
        s.nested(n, &mut |o| emit(r as usize, o))?;
    }
    Ok(())
}

// ---- the root tables ----

/// What spans and logs have in common: resource, scope and ids.
pub(crate) struct Common {
    pub id: Vec<Option<u32>>,
    pub res_id: Vec<Option<u32>>,
    pub scope_id: Vec<Option<u32>>,
    res_url: Option<Str>,
    res_dropped: Option<U32c>,
    scope_name: Option<Str>,
    scope_version: Option<Str>,
    scope_dropped: Option<U32c>,
    schema_url: Option<Str>,
    res_attrs: Option<Attrs>,
    scope_attrs: Option<Attrs>,
}

impl Common {
    fn read(
        r: &Reader<'_>,
        res_attrs: Option<Attrs>,
        scope_attrs: Option<Attrs>,
    ) -> Result<Self, Error> {
        let max = u32::from(u16::MAX);
        let id = ids(r, "id", max)?;
        if !distinct(&id) {
            return Err(invalid("two rows have the same id"));
        }
        Ok(Self {
            id,
            res_id: ids(r, "resource.id", max)?,
            scope_id: ids(r, "scope.id", max)?,
            res_url: r.col("resource.schema_url")?,
            res_dropped: r.col("resource.dropped_attributes_count")?,
            scope_name: r.col("scope.name")?,
            scope_version: r.col("scope.version")?,
            scope_dropped: r.col("scope.dropped_attributes_count")?,
            schema_url: r.col("schema_url")?,
            res_attrs,
            scope_attrs,
        })
    }

    pub(crate) fn res_url(&self, i: usize) -> &str {
        self.res_url.as_ref().and_then(|c| c.get(i)).unwrap_or("")
    }

    pub(crate) fn scope_url(&self, i: usize) -> &str {
        self.schema_url
            .as_ref()
            .and_then(|c| c.get(i))
            .unwrap_or("")
    }

    fn res_body<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let d = self
            .res_dropped
            .as_ref()
            .and_then(|c| c.get(i))
            .unwrap_or(0);
        if d != 0 {
            s.num(2, u64::from(d));
        }
        emit_attrs(&self.res_attrs, self.res_id[i], 1, s)
    }

    fn scope_body<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        fn get(c: &Option<Str>, i: usize) -> &str {
            c.as_ref().and_then(|c| c.get(i)).unwrap_or("")
        }
        let d = self
            .scope_dropped
            .as_ref()
            .and_then(|c| c.get(i))
            .unwrap_or(0);
        if d != 0 {
            s.num(4, u64::from(d));
        }
        emit_attrs(&self.scope_attrs, self.scope_id[i], 3, s)?;
        let (name, version) = (get(&self.scope_name, i), get(&self.scope_version, i));
        if !version.is_empty() {
            s.bytes(2, version.as_bytes());
        }
        if !name.is_empty() {
            s.bytes(1, name.as_bytes());
        }
        Ok(())
    }

    /// The `Resource` message with its header, as field 1; always written.
    pub(crate) fn resource<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let mut c = Count(0);
        self.res_body(i, &mut c)?;
        s.head(1, c.0);
        s.nested(c.0, &mut |o| self.res_body(i, o))
    }

    /// The `InstrumentationScope` message with its header, as field 1; always written.
    pub(crate) fn scope<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        let mut c = Count(0);
        self.scope_body(i, &mut c)?;
        s.head(1, c.0);
        s.nested(c.0, &mut |o| self.scope_body(i, o))
    }
}

pub(crate) struct SpanCols {
    start: Option<Ts>,
    dur: Option<Dur>,
    trace_id: Fixed,
    span_id: Fixed,
    state: Option<Str>,
    parent: Option<Fixed>,
    flags: Option<U32c>,
    name: Option<Str>,
    kind: Option<I32c>,
    dac: Option<U32c>,
    dec: Option<U32c>,
    dlc: Option<U32c>,
    code: Option<I32c>,
    message: Option<Str>,
    attrs: Option<Attrs>,
    events: Option<Events>,
    links: Option<Links>,
}

pub(crate) struct LogCols {
    time: Option<Ts>,
    observed: Option<Ts>,
    trace_id: Option<Fixed>,
    span_id: Option<Fixed>,
    severity: Option<I32c>,
    severity_text: Option<Str>,
    event_name: Option<Str>,
    body: Vals,
    dac: Option<U32c>,
    flags: Option<U32c>,
    attrs: Option<Attrs>,
}

pub(crate) enum Kind {
    Spans(Box<SpanCols>),
    Logs(Box<LogCols>),
    Metrics(Box<MetricCols>),
}

/// A batch: its root rows and everything they refer to.
pub(crate) struct Tables {
    pub c: Common,
    pub kind: Kind,
    /// Length of each root row as OTLP: the span, log record or metric message
    /// (a metric with all its data points).
    pub row_len: Vec<u64>,
    /// Length of the resource of each row as a resource group carries it,
    /// with its schema url, but without the group's scopes.
    pub res_len: Vec<u32>,
    /// Length of the scope of each row as a scope group carries it, with its
    /// schema url, but without the group's rows.
    pub scope_len: Vec<u32>,
}

impl SpanCols {
    fn emit<S: Sink>(&self, c: &Common, i: usize, s: &mut S) -> Result<(), Error> {
        let get = |c: &Option<U32c>| c.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        let id = c.id[i];
        let code = self.code.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        let msg = self.message.as_ref().and_then(|c| c.get(i)).unwrap_or("");
        let mut n = 0;
        if code != 0 {
            n += 1 + varint_len(i64::from(code) as u64) as u64;
        }
        if !msg.is_empty() {
            n += wrap(msg.len() as u64);
        }
        s.head(15, n);
        if code != 0 {
            s.num(3, i64::from(code) as u64);
        }
        if !msg.is_empty() {
            s.bytes(2, msg.as_bytes());
        }
        if get(&self.dlc) != 0 {
            s.num(14, u64::from(get(&self.dlc)));
        }
        if let (Some(lk), Some(id)) = (&self.links, id) {
            emit_children(&lk.ch, id, 13, s, |r, o| lk.emit(r, o))?;
        }
        if get(&self.dec) != 0 {
            s.num(12, u64::from(get(&self.dec)));
        }
        if let (Some(ev), Some(id)) = (&self.events, id) {
            emit_children(&ev.ch, id, 11, s, |r, o| ev.emit(r, o))?;
        }
        if get(&self.dac) != 0 {
            s.num(10, u64::from(get(&self.dac)));
        }
        emit_attrs(&self.attrs, id, 9, s)?;
        let start = self.start.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        // A span may end before it starts; the duration is then negative. The
        // reference adds the two as 64-bit integers that wrap.
        let dur = self.dur.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        let end = time(start.wrapping_add(dur));
        let start = time(start);
        if end != 0 {
            s.fixed64(8, end);
        }
        if start != 0 {
            s.fixed64(7, start);
        }
        let kind = self.kind.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if kind != 0 {
            s.num(6, i64::from(kind) as u64);
        }
        let name = self.name.as_ref().and_then(|c| c.get(i)).unwrap_or("");
        if !name.is_empty() {
            s.bytes(5, name.as_bytes());
        }
        if get(&self.flags) != 0 {
            s.fixed32(16, get(&self.flags));
        }
        put_id(s, 4, self.parent.as_ref().and_then(|c| c.get(i)));
        let state = self.state.as_ref().and_then(|c| c.get(i)).unwrap_or("");
        if !state.is_empty() {
            s.bytes(3, state.as_bytes());
        }
        put_id(s, 2, self.span_id.get(i));
        put_id(s, 1, self.trace_id.get(i));
        Ok(())
    }
}

impl LogCols {
    fn emit<S: Sink>(&self, c: &Common, i: usize, s: &mut S) -> Result<(), Error> {
        let ts = |c: &Option<Ts>| time(c.as_ref().and_then(|c| c.get(i)).unwrap_or(0));
        let (t, observed) = (ts(&self.time), ts(&self.observed));
        let name = self
            .event_name
            .as_ref()
            .and_then(|c| c.get(i))
            .unwrap_or("");
        if !name.is_empty() {
            s.bytes(12, name.as_bytes());
        }
        put_id(s, 10, self.span_id.as_ref().and_then(|c| c.get(i)));
        put_id(s, 9, self.trace_id.as_ref().and_then(|c| c.get(i)));
        let get = |c: &Option<U32c>| c.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if get(&self.flags) != 0 {
            s.fixed32(8, get(&self.flags));
        }
        if get(&self.dac) != 0 {
            s.num(7, u64::from(get(&self.dac)));
        }
        emit_attrs(&self.attrs, c.id[i], 6, s)?;
        self.body.field(i, 5, s)?;
        let text = self
            .severity_text
            .as_ref()
            .and_then(|c| c.get(i))
            .unwrap_or("");
        if !text.is_empty() {
            s.bytes(3, text.as_bytes());
        }
        let sev = self.severity.as_ref().and_then(|c| c.get(i)).unwrap_or(0);
        if sev != 0 {
            s.num(2, i64::from(sev) as u64);
        }
        if observed != 0 {
            s.fixed64(11, observed);
        }
        if t != 0 {
            s.fixed64(1, t);
        }
        Ok(())
    }
}

impl Tables {
    /// The span or log record message of root row `i`.
    pub(crate) fn emit_row<S: Sink>(&self, i: usize, s: &mut S) -> Result<(), Error> {
        match &self.kind {
            Kind::Spans(k) => k.emit(&self.c, i, s),
            Kind::Logs(k) => k.emit(&self.c, i, s),
            Kind::Metrics(k) => k.emit(&self.c, i, 0, k.points(i), s),
        }
    }

    /// Data points of root row `i` that a request may split between: 0 unless
    /// the row is a metric.
    pub(crate) fn points(&self, i: usize) -> u32 {
        match &self.kind {
            Kind::Metrics(k) => k.points(i),
            _ => 0,
        }
    }

    /// The size of root row `i` holding only its data points `lo..hi`.
    pub(crate) fn piece_len(&self, i: usize, lo: u32, hi: u32) -> u64 {
        match &self.kind {
            Kind::Metrics(k) => k.piece_len(i, lo, hi),
            _ => self.row_len[i],
        }
    }

    /// Root row `i` holding only its data points `lo..hi`.
    pub(crate) fn emit_piece<S: Sink>(
        &self,
        i: usize,
        lo: u32,
        hi: u32,
        s: &mut S,
    ) -> Result<(), Error> {
        match &self.kind {
            Kind::Metrics(k) => k.emit(&self.c, i, lo, hi, s),
            _ => self.emit_row(i, s),
        }
    }
}

/// The decoded payloads of one batch, by payload type.
pub(crate) type Parts = HashMap<i32, Decoded>;

/// Builds the tables of a batch from its root payload and the others.
/// `None` when the root has no rows.
pub(crate) fn build(signal: Signal, mut parts: Parts, l: &Limits) -> Result<Option<Tables>, Error> {
    let spans = signal == Signal::Traces;
    let root_ty = match signal {
        Signal::Traces => ty::SPANS,
        Signal::Logs => ty::LOGS,
        Signal::Metrics => ty::METRICS,
    };
    let Some(root) = parts.remove(&root_ty) else {
        return Ok(None);
    };
    let rows = root.batch.num_rows();
    if rows == 0 {
        return Ok(None);
    }
    let mut attrs = |t: i32, max: u32| -> Result<Option<Attrs>, Error> {
        parts
            .remove(&t)
            .map_or(Ok(None), |d| Attrs::read(&d, max, l))
    };
    let u16max = u32::from(u16::MAX);
    let res_attrs = attrs(ty::RESOURCE_ATTRS, u16max)?;
    let scope_attrs = attrs(ty::SCOPE_ATTRS, u16max)?;
    let r = reader(&root);
    let c = Common::read(&r, res_attrs, scope_attrs)?;
    let kind = if signal == Signal::Metrics {
        Kind::Metrics(Box::new(MetricCols::read(&r, &c, &mut parts, l)?))
    } else if spans {
        let span_attrs = attrs(ty::SPAN_ATTRS, u16max)?;
        let event_attrs = attrs(ty::SPAN_EVENT_ATTRS, u32::MAX)?;
        let link_attrs = attrs(ty::SPAN_LINK_ATTRS, u32::MAX)?;
        let events = match parts.remove(&ty::SPAN_EVENTS) {
            Some(d) => Events::read(&d, event_attrs, l)?,
            None => None,
        };
        let links = match parts.remove(&ty::SPAN_LINKS) {
            Some(d) => Links::read(&d, link_attrs, l)?,
            None => None,
        };
        let required = |p: &str| {
            r.col(p)?
                .ok_or_else(|| invalid(format!("spans have no {p}")))
        };
        Kind::Spans(Box::new(SpanCols {
            start: r.col("start_time_unix_nano")?,
            dur: r.col("duration_time_unix_nano")?,
            trace_id: required("trace_id")?,
            span_id: required("span_id")?,
            state: r.col("trace_state")?,
            parent: r.col("parent_span_id")?,
            flags: r.col("flags")?,
            name: r.col("name")?,
            kind: r.col("kind")?,
            dac: r.col("dropped_attributes_count")?,
            dec: r.col("dropped_events_count")?,
            dlc: r.col("dropped_links_count")?,
            code: r.col("status.code")?,
            message: r.col("status.status_message")?,
            attrs: span_attrs,
            events,
            links,
        }))
    } else {
        Kind::Logs(Box::new(LogCols {
            time: r.col("time_unix_nano")?,
            observed: r.col("observed_time_unix_nano")?,
            trace_id: r.col("trace_id")?,
            span_id: r.col("span_id")?,
            severity: r.col("severity_number")?,
            severity_text: r.col("severity_text")?,
            event_name: r.col("event_name")?,
            body: Vals::read(&r, "body.", l)?,
            dac: r.col("dropped_attributes_count")?,
            flags: r.col("flags")?,
            attrs: attrs(ty::LOG_ATTRS, u16max)?,
        }))
    };
    let mut t = Tables {
        c,
        kind,
        row_len: Vec::with_capacity(rows),
        res_len: Vec::with_capacity(rows),
        scope_len: Vec::with_capacity(rows),
    };
    for i in 0..rows {
        let mut n = Count(0);
        t.emit_row(i, &mut n)?;
        t.row_len.push(n.0);
        let (res, scope) = (t.res_fixed(i)?, t.scope_fixed(i)?);
        // The largest request a row needs alone: the row with the resource
        // and scope it carries, or for a metric its largest data point with
        // its header. A request of more than one row stays under the target.
        let piece = match t.points(i) {
            0 => t.piece_len(i, 0, 0),
            n => (0..n).map(|p| t.piece_len(i, p, p + 1)).max().unwrap_or(0),
        };
        checked_len(
            wrap(res + wrap(scope + wrap(piece))),
            l,
            "a request that holds one row",
        )?;
        // Both are parts of the request just checked, so they fit.
        t.res_len.push(res as u32);
        t.scope_len.push(scope as u32);
    }
    Ok(Some(t))
}
