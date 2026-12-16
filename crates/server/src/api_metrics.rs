//! The four metric routes: the list of streams, the series of a stream, the
//! query and the exemplars. Each reads its page or answer from one snapshot
//! that the engine drops before the first byte is sent, then writes the reply
//! straight to the socket. The routes that take a stream selection read the
//! name asked and, when that name has no point in the range and the table
//! knows another name of the metric that has, that name, all on the one
//! snapshot (see `by_names`).

use super::{Api, ApiError, Params, Slot, json_str, short, stream};
use axum::extract::{Extension, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use nwdb_core::{Error, Result};
use nwdb_engine::metric_math::default_step;
use nwdb_engine::{
    ExemplarPage, ExemplarQuery, MetricAnswer, MetricFn, MetricQuery, SeriesPage, SeriesQuery,
    SeriesView, Snapshot, StreamSel,
};
use nwdb_otlp::{
    write_any_value, write_attrs, write_exemplar_members, write_resource, write_scope_attrs,
};
use nwdb_semconv::{attr_names, metric_names};
use std::collections::{BTreeSet, HashMap};
use std::io::{self, Write};

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;
/// The rendered values a series or exemplar page may hold before it stops; a
/// reply is at most this plus one item.
const PAGE_BYTES: usize = 4 << 20;
const MAX_GROUPS: u32 = 100;
const MAX_BY_KEYS: usize = 3;
/// The state a query may hold, in the engine and in the map of group keys.
const STATE_BYTES: usize = 64 << 20;
/// Longest engine message a 400 or 404 repeats: a name or a unit in it came
/// from the request.
const MESSAGE_BYTES: usize = 2048;
const KINDS: &str = "gauge, sum, histogram, exponential_histogram, summary";
const FUNCTIONS: &str = "last, min, max, avg, sum, count, increase, rate, quantile";

/// Whether a failure is the client's: the engine says so for a stream that
/// is not there, one that is not one, and a query it refuses. Those answer
/// with the engine's own short message; any other failure is the server's.
fn client_error<T>(r: Result<T>) -> Result<std::result::Result<T, ApiError>> {
    match r {
        Ok(v) => Ok(Ok(v)),
        Err(Error::InvalidArgument(m)) => Ok(Err(ApiError::bad(short(&m, MESSAGE_BYTES)))),
        Err(Error::NotFound(m)) => Ok(Err(ApiError::new(
            StatusCode::NOT_FOUND,
            short(&m, MESSAGE_BYTES),
        ))),
        Err(e) => Err(e),
    }
}

// ---- parameters ----

/// The parameters that select a stream, the range and the `attr.` filters.
struct Select {
    name: String,
    kind: Option<u8>,
    unit: Option<String>,
    temporality: Option<u8>,
    monotonic: Option<bool>,
    attrs: Vec<(String, String)>,
    /// Whether another name of a metric or an attribute key counts (the
    /// default); with `semconv=off` every name is compared exactly.
    semconv: bool,
    from: i64,
    to: i64,
}

impl Select {
    fn parse(p: &mut Params) -> std::result::Result<Self, ApiError> {
        let (from, to) = range(p)?;
        let name = p
            .take("name")
            .ok_or_else(|| ApiError::bad("`name` is required"))?;
        let kind = p
            .take("kind")
            .map(|v| match v.as_str() {
                "gauge" => Ok(5),
                "sum" => Ok(7),
                "histogram" => Ok(9),
                "exponential_histogram" => Ok(10),
                "summary" => Ok(11),
                _ => Err(ApiError::bad(format!("`kind` must be one of {KINDS}"))),
            })
            .transpose()?;
        let temporality = p
            .take("temporality")
            .map(|v| match v.as_str() {
                "delta" => Ok(1),
                "cumulative" => Ok(2),
                _ => Err(ApiError::bad("`temporality` must be delta or cumulative")),
            })
            .transpose()?;
        let monotonic = p
            .take("monotonic")
            .map(|v| match v.as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(ApiError::bad("`monotonic` must be true or false")),
            })
            .transpose()?;
        let semconv = match p.take("semconv").as_deref() {
            None | Some("on") => true,
            Some("off") => false,
            Some(_) => return Err(ApiError::bad("`semconv` must be on or off")),
        };
        Ok(Self {
            name,
            kind,
            unit: p.take("unit"),
            temporality,
            monotonic,
            attrs: p.take_prefixed("attr.")?,
            semconv,
            from,
            to,
        })
    }

    /// The selection with `name` in place of the name asked.
    fn stream_of<'a>(&'a self, name: &'a str) -> StreamSel<'a> {
        StreamSel {
            name,
            kind: self.kind,
            unit: self.unit.as_deref(),
            temporality: self.temporality,
            monotonic: self.monotonic,
        }
    }

    /// Whether the series passes every `attr.` filter.
    fn passes(&self, v: &SeriesView<'_>) -> bool {
        self.attrs
            .iter()
            .all(|(k, want)| lookup_text(v, k, self.semconv).is_some_and(|t| t == *want))
    }
}

/// The text the engine's not-found error has for a name.
fn no_stream(name: &str) -> String {
    format!("no metric stream named `{name}` in range")
}

/// Whether the stream of `name` has a point in the range asked, whatever the
/// `attr.` filters are; a name with no stream in range has none.
fn has_point(s: &Snapshot, sel: &Select, name: &str) -> Result<bool> {
    match s.metric_has_point(&sel.stream_of(name), sel.from, sel.to) {
        Err(Error::NotFound(m)) if m == no_stream(name) => Ok(false),
        r => r,
    }
}

/// Runs `call` with the name asked and decides which name the answer is read
/// under. A name counts when it has at least one point in the range asked,
/// whatever the `attr.` filters are. The name asked counts when its answer is
/// not empty (`is_empty`), or when it is empty and the name has a point in the
/// range (the filters removed it): then the answer is the name asked's own,
/// as without `semconv`. When the name asked does not count (the engine has no
/// stream of that name in range, or its stream has no point in the range),
/// `semconv` is on and the table knows the name, the other names of the
/// metric are looked at: with exactly one that counts, `call` runs once more
/// with it and the name read is returned; with none, what the name asked gave
/// is returned (its empty answer or its not-found); with more than one it is
/// an error that lists them, because an answer from one would leave the others
/// out. Any other error, an ambiguous name among them, is returned as it is.
///
/// Everything reads `s`, one snapshot, so that one request sees one state of
/// the database.
///
/// Cost: a non-empty answer, an exact hit, `semconv=off` and a name the table
/// does not know cost nothing beyond `call`. Otherwise one `metric_has_point`
/// for the name asked (only when its answer was empty, not when it was not
/// found) and one for each other name, in the worst case two (the longest list
/// of the table has three names), each reading the time column of the stream's
/// points up to the first in range for each series (up to the end of the range
/// for a series with none), then at most one more `call`.
fn by_names<T>(
    s: &Snapshot,
    sel: &Select,
    mut call: impl FnMut(StreamSel<'_>) -> Result<T>,
    is_empty: impl Fn(&T) -> bool,
) -> Result<(T, Option<&'static str>)> {
    let first = call(sel.stream_of(&sel.name));
    let others = match (&first, metric_names(&sel.name)) {
        (_, None) => return first.map(|t| (t, None)),
        _ if !sel.semconv => return first.map(|t| (t, None)),
        (Ok(t), _) if !is_empty(t) => return first.map(|t| (t, None)),
        (Err(Error::NotFound(m)), Some(names)) if *m == no_stream(&sel.name) => &names[1..],
        (Err(_), _) => return first.map(|t| (t, None)),
        (Ok(_), Some(names)) => {
            if has_point(s, sel, &sel.name)? {
                return first.map(|t| (t, None));
            }
            &names[1..]
        }
    };
    let mut counting = Vec::new();
    for &name in others {
        if has_point(s, sel, name)? {
            counting.push(name);
        }
    }
    match counting[..] {
        [] => first.map(|t| (t, None)),
        [name] => call(sel.stream_of(name)).map(|t| (t, Some(name))),
        _ => Err(Error::invalid_argument(format!(
            "`{}` is not stored in range, and more than one of its other names is: {}; \
             ask for one of them",
            sel.name,
            counting
                .iter()
                .map(|n| format!("`{n}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// What a reply says when another name than the one asked was read.
fn write_name_read(out: &mut dyn Write, read: Option<&str>, asked: &str) -> io::Result<()> {
    if let Some(read) = read {
        out.write_all(b",\"name\":")?;
        json_str(out, read)?;
        out.write_all(b",\"name_asked\":")?;
        json_str(out, asked)?;
    }
    Ok(())
}

/// `from` and `to`, with 0 <= `from` < `to`.
fn range(p: &mut Params) -> std::result::Result<(i64, i64), ApiError> {
    let (from, to) = p.range()?;
    if from < 0 || from >= to {
        return Err(ApiError::bad(
            "`from` must be at least 0 and less than `to`",
        ));
    }
    Ok((from, to))
}

fn series_id(v: &str) -> Option<[u8; 16]> {
    if v.len() != 32 || !v.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut id = [0u8; 16];
    for (i, b) in id.iter_mut().enumerate() {
        *b = u8::from_str_radix(&v[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(id)
}

fn hex(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

// ---- attribute text (R23) ----

enum Val<'a> {
    Varint(u64),
    Fixed64(u64),
    Fixed32,
    Len(&'a [u8]),
}

fn varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    for i in 0..10u32 {
        let b = *buf.get(*pos)?;
        *pos += 1;
        if i == 9 && b > 1 {
            return None;
        }
        v |= u64::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return Some(v);
        }
    }
    None
}

fn take<'a>(buf: &'a [u8], pos: &mut usize, n: u64) -> Option<&'a [u8]> {
    let n = usize::try_from(n).ok()?;
    let head = buf.get(*pos..)?.get(..n)?;
    *pos += n;
    Some(head)
}

/// One field of a message: its number and value.
fn field<'a>(buf: &'a [u8], pos: &mut usize) -> Option<(u64, Val<'a>)> {
    let tag = varint(buf, pos)?;
    let val = match tag & 7 {
        0 => Val::Varint(varint(buf, pos)?),
        1 => Val::Fixed64(u64::from_le_bytes(take(buf, pos, 8)?.try_into().ok()?)),
        2 => {
            let n = varint(buf, pos)?;
            Val::Len(take(buf, pos, n)?)
        }
        5 => {
            take(buf, pos, 4)?;
            Val::Fixed32
        }
        _ => return None,
    };
    Some((tag >> 3, val))
}

/// The fields of a message, up to the first one that cannot be read;
/// `Err(())` is that one.
fn fields(buf: &[u8]) -> impl Iterator<Item = std::result::Result<(u64, Val<'_>), ()>> {
    let mut pos = 0;
    let mut bad = false;
    std::iter::from_fn(move || {
        if bad || pos >= buf.len() {
            return None;
        }
        let f = field(buf, &mut pos).ok_or(());
        bad = f.is_err();
        Some(f)
    })
}

/// The last value of `key` in a list of `KeyValue` messages: `None` when the
/// key is not there, `Some(None)` when it has no value.
fn last_value<'a>(kvs: impl Iterator<Item = &'a [u8]>, key: &str) -> Option<Option<&'a [u8]>> {
    let mut found = None;
    for kv in kvs {
        let (mut k, mut v): (&[u8], Option<&[u8]>) = (&[], None);
        let mut ok = true;
        for f in fields(kv) {
            match f {
                Ok((1, Val::Len(b))) => k = b,
                Ok((2, Val::Len(b))) => v = Some(b),
                Ok((1 | 2, _)) | Err(()) => ok = false,
                Ok(_) => {}
            }
        }
        if ok && k == key.as_bytes() {
            found = Some(v);
        }
    }
    found
}

/// The elements of the `attrs` column: length-prefixed messages.
fn prefixed(column: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut pos = 0;
    std::iter::from_fn(move || {
        if pos >= column.len() {
            return None;
        }
        let n = varint(column, &mut pos)?;
        take(column, &mut pos, n)
    })
}

/// The text of the value of `key` in the point attributes, else in the
/// resource attributes. Only when neither has the key and `semconv` is on,
/// the other names of the key are tried in table order, each at the point
/// level and then the resource level. `None` when none has it.
fn lookup_text(v: &SeriesView<'_>, key: &str, semconv: bool) -> Option<String> {
    if let Some(t) = lookup_exact(v, key) {
        return Some(t);
    }
    if !semconv {
        return None;
    }
    // The first name of the table is the key itself.
    attr_names(key)?[1..]
        .iter()
        .find_map(|k| lookup_exact(v, k))
}

/// The text of the value of exactly `key` in the point attributes, else in
/// the resource attributes; `None` when neither has it.
fn lookup_exact(v: &SeriesView<'_>, key: &str) -> Option<String> {
    if let Some(found) = last_value(prefixed(v.attrs), key) {
        return Some(value_text(found));
    }
    let resource = v.origin.resource?;
    let kvs = fields(resource).filter_map(|f| match f {
        Ok((1, Val::Len(b))) => Some(b),
        _ => None,
    });
    last_value(kvs, key).map(value_text)
}

/// The text a value compares as: a string as it is, a bool as `true` or
/// `false`, an int in decimal, a double in the shortest form that reads back
/// (`{:?}`), anything else as the JSON the API writes for it.
fn value_text(v: Option<&[u8]>) -> String {
    let json = |v: &[u8]| {
        let mut out = Vec::new();
        // Writing to a Vec cannot fail.
        let _ = write_any_value(&mut out, v);
        String::from_utf8_lossy(&out).into_owned()
    };
    let Some(v) = v else {
        return "null".into();
    };
    // The fields form a oneof: the last one on the wire wins.
    let mut last = None;
    for f in fields(v) {
        match f {
            Ok((n @ 1..=7, val)) => last = Some((n, val)),
            Ok(_) => {}
            Err(()) => return json(v),
        }
    }
    match last {
        None => "null".into(),
        Some((1, Val::Len(b))) => String::from_utf8_lossy(b).into_owned(),
        Some((2, Val::Varint(x))) => (x != 0).to_string(),
        Some((3, Val::Varint(x))) => (x as i64).to_string(),
        Some((4, Val::Fixed64(x))) => {
            let d = f64::from_bits(x);
            if d.is_nan() {
                "NaN".into()
            } else if d.is_infinite() {
                (if d > 0.0 { "+Inf" } else { "-Inf" }).into()
            } else {
                format!("{d:?}")
            }
        }
        // A list, a map or bytes, or a field of the wrong wire type.
        Some(_) => json(v),
    }
}

// ---- list ----

/// `GET /api/v1/metrics`: the streams with a point in the range.
pub(super) async fn list(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> std::result::Result<Response, ApiError> {
    let mut p = Params::parse(raw)?;
    let (from, to) = range(&mut p)?;
    let limit = p.limit(DEFAULT_LIMIT, MAX_LIMIT)?;
    let after = p.take("after");
    p.finish()?;
    // One name more than the page, to know whether another follows.
    let mut streams = api
        .run(slot.clone(), move |e| {
            e.list_metrics(from, to, after.as_deref(), limit + 1)
        })
        .await?;
    // The engine gives at most limit + 1 names; the last is the extra one.
    let mut next = None;
    let extra = streams.last().map(|s| s.name.clone());
    let names = streams
        .iter()
        .map(|s| &s.name)
        .collect::<BTreeSet<_>>()
        .len();
    if names > limit {
        streams.retain(|s| Some(&s.name) != extra.as_ref());
        next = streams.last().map(|s| s.name.clone());
    }
    Ok(stream(slot, move |out| {
        out.write_all(b"{\"metrics\":[")?;
        for (i, s) in streams.iter().enumerate() {
            if i > 0 {
                out.write_all(b",")?;
            }
            out.write_all(b"{\"name\":")?;
            json_str(out, &s.name)?;
            write!(out, ",\"kind\":\"{}\"", kind_name(s.kind))?;
            if s.temporality != 0 {
                write!(
                    out,
                    ",\"temporality\":\"{}\"",
                    temporality_name(s.temporality)
                )?;
            }
            if s.kind == 7 {
                write!(out, ",\"monotonic\":{}", s.monotonic)?;
            }
            out.write_all(b",\"unit\":")?;
            json_str(out, &s.unit)?;
            write!(
                out,
                ",\"points\":{},\"series_max\":{}}}",
                s.points, s.series_max
            )?;
        }
        out.write_all(b"]")?;
        if let Some(n) = &next {
            out.write_all(b",\"next\":")?;
            json_str(out, n)?;
        }
        out.write_all(b"}")
    }))
}

fn kind_name(kind: u8) -> String {
    match kind {
        5 => "gauge".into(),
        7 => "sum".into(),
        9 => "histogram".into(),
        10 => "exponential_histogram".into(),
        11 => "summary".into(),
        k => k.to_string(),
    }
}

fn temporality_name(t: u8) -> String {
    match t {
        1 => "delta".into(),
        2 => "cumulative".into(),
        t => t.to_string(),
    }
}

// ---- series ----

/// `GET /api/v1/metrics/series`: the series of one stream, by id.
pub(super) async fn series(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> std::result::Result<Response, ApiError> {
    let mut p = Params::parse(raw)?;
    let sel = Select::parse(&mut p)?;
    let limit = p.limit(DEFAULT_LIMIT, MAX_LIMIT)?;
    let after = p
        .take("after")
        .map(|v| series_id(&v).ok_or_else(|| ApiError::bad("`after` must be 32 hex digits")))
        .transpose()?;
    p.finish()?;
    let asked = sel.name.clone();
    let (page, read) = api
        .run(slot.clone(), move |e| {
            let s = e.snapshot();
            let filter = |v: &SeriesView<'_>| sel.passes(v);
            client_error(by_names(
                &s,
                &sel,
                |stream| {
                    s.metric_series(&SeriesQuery {
                        stream,
                        from_ns: sel.from,
                        to_ns: sel.to,
                        after,
                        limit,
                        max_bytes: PAGE_BYTES,
                        filter: &filter,
                    })
                },
                |page| page.series.is_empty(),
            ))
        })
        .await??;
    Ok(stream(slot, move |out| {
        render_series(out, &page, read, &asked)
    }))
}

/// Counts what is written through it.
struct Counted<'a> {
    out: &'a mut dyn Write,
    n: usize,
}

impl Write for Counted<'_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.out.write_all(b)?;
        self.n += b.len();
        Ok(b.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

fn render_series(
    out: &mut dyn Write,
    page: &SeriesPage,
    read: Option<&str>,
    asked: &str,
) -> io::Result<()> {
    out.write_all(b"{\"series\":[")?;
    let mut out = Counted { out, n: 0 };
    let mut next = page.next;
    for (i, s) in page.series.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        write!(out, "{{\"id\":\"{}\",\"resource\":", hex(&s.series_id))?;
        match &s.resource {
            Some(r) => write_resource(&mut out, r)?,
            None => out.write_all(b"{}")?,
        }
        out.write_all(b",\"scope\":{")?;
        let mut first = true;
        for (k, v) in [("name", &s.scope_name), ("version", &s.scope_version)] {
            if let Some(v) = v.as_deref().filter(|v| !v.is_empty()) {
                if !std::mem::take(&mut first) {
                    out.write_all(b",")?;
                }
                write!(out, "\"{k}\":")?;
                json_str(&mut out, v)?;
            }
        }
        if !first {
            out.write_all(b",")?;
        }
        out.write_all(b"\"attributes\":")?;
        match &s.scope {
            Some(sc) => write_scope_attrs(&mut out, sc)?,
            None => out.write_all(b"{}")?,
        }
        out.write_all(b"},\"attributes\":")?;
        write_attrs(&mut out, &s.attrs)?;
        out.write_all(b"}")?;
        // The series that takes the values past the bound is the last one.
        if out.n > PAGE_BYTES && i + 1 < page.series.len() {
            next = Some(s.series_id);
            break;
        }
    }
    out.out.write_all(b"]")?;
    if let Some(id) = next {
        write!(out.out, ",\"next\":\"{}\"", hex(&id))?;
    }
    write_name_read(out.out, read, asked)?;
    out.out.write_all(b"}")
}

// ---- query ----

/// What a query answers, with the key text of each listed group.
struct Answer {
    answer: MetricAnswer,
    /// The key of each listed group, in `by` order.
    keys: Vec<Vec<Option<String>>>,
    /// The listed groups in key order.
    order: Vec<usize>,
}

/// `GET /api/v1/metrics/query`: one value per group and bucket.
pub(super) async fn query(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> std::result::Result<Response, ApiError> {
    let mut p = Params::parse(raw)?;
    let sel = Select::parse(&mut p)?;
    let step = match p.int("step")? {
        Some(s) if s < 1 => return Err(ApiError::bad("`step` must be at least 1")),
        Some(s) => s,
        None => default_step(sel.from, sel.to),
    };
    let name = p
        .take("fn")
        .ok_or_else(|| ApiError::bad("`fn` is required"))?;
    let q = p.float("q")?;
    let func = match name.as_str() {
        "last" => MetricFn::Last,
        "min" => MetricFn::Min,
        "max" => MetricFn::Max,
        "avg" => MetricFn::Avg,
        "sum" => MetricFn::Sum,
        "count" => MetricFn::Count,
        "increase" => MetricFn::Increase,
        "rate" => MetricFn::Rate,
        "quantile" => match q {
            Some(q) if (0.0..=1.0).contains(&q) => MetricFn::Quantile(q),
            Some(_) => return Err(ApiError::bad("`q` must be 0 to 1")),
            None => return Err(ApiError::bad("`q` is required with `fn=quantile`")),
        },
        _ => return Err(ApiError::bad(format!("`fn` must be one of {FUNCTIONS}"))),
    };
    if q.is_some() && name != "quantile" {
        return Err(ApiError::bad("`q` is only allowed with `fn=quantile`"));
    }
    let by: Vec<String> = match p.take("by") {
        None => Vec::new(),
        Some(v) => {
            let keys: Vec<String> = v.split(',').map(str::to_owned).collect();
            let distinct = keys
                .iter()
                .enumerate()
                .all(|(i, k)| !k.is_empty() && !keys[..i].contains(k));
            if keys.len() > MAX_BY_KEYS || !distinct {
                return Err(ApiError::bad(format!(
                    "`by` must be 1 to {MAX_BY_KEYS} distinct, non-empty keys"
                )));
            }
            keys
        }
    };
    p.finish()?;
    let (from, to) = (sel.from, sel.to);
    let by_keys = by.clone();
    let asked = sel.name.clone();
    let got = api
        .run(slot.clone(), move |e| {
            let s = e.snapshot();
            let mut groups: HashMap<Vec<Option<String>>, u32> = HashMap::new();
            let mut bytes = 0usize;
            let group_of = |groups: &mut HashMap<Vec<Option<String>>, u32>,
                            bytes: &mut usize,
                            v: &SeriesView<'_>|
             -> Result<Option<u32>> {
                if !sel.passes(v) {
                    return Ok(None);
                }
                let key: Vec<Option<String>> =
                    by.iter().map(|k| lookup_text(v, k, sel.semconv)).collect();
                if let Some(id) = groups.get(&key) {
                    return Ok(Some(*id));
                }
                *bytes += 64
                    + key
                        .iter()
                        .map(|k| 24 + k.as_ref().map_or(0, String::len))
                        .sum::<usize>();
                if *bytes > STATE_BYTES {
                    return Err(Error::invalid_argument(
                        "the query needs more than 64 MiB of state; narrow the range, add \
                         filters or group by fewer keys",
                    ));
                }
                let id = groups.len() as u32;
                groups.insert(key, id);
                Ok(Some(id))
            };
            let answer = client_error(by_names(
                &s,
                &sel,
                |stream| {
                    // Each call starts from no groups: a call that listed
                    // none can still have numbered series.
                    groups.clear();
                    bytes = 0;
                    let mut numbered = |v: &SeriesView<'_>| group_of(&mut groups, &mut bytes, v);
                    s.metric_query(&mut MetricQuery {
                        stream,
                        from_ns: from,
                        to_ns: to,
                        step_ns: step,
                        func,
                        group_of: &mut numbered,
                        max_groups: MAX_GROUPS,
                        state_bytes: STATE_BYTES,
                    })
                },
                |a| a.groups == 0,
            ))?;
            Ok(answer.map(|(answer, _)| {
                let mut by_id: HashMap<u32, Vec<Option<String>>> =
                    groups.into_iter().map(|(k, id)| (id, k)).collect();
                let keys: Vec<_> = answer
                    .group_ids
                    .iter()
                    .map(|id| by_id.remove(id).unwrap_or_default())
                    .collect();
                let mut order: Vec<usize> = (0..keys.len()).collect();
                // None before any text, text by bytes.
                order.sort_by(|a, b| keys[*a].cmp(&keys[*b]));
                Answer {
                    answer,
                    keys,
                    order,
                }
            }))
        })
        .await??;
    Ok(stream(slot, move |out| {
        render_query(out, &got, &by_keys, step, from, to, (&name, &asked))
    }))
}

fn render_query(
    out: &mut dyn Write,
    got: &Answer,
    by: &[String],
    step: i64,
    from: i64,
    to: i64,
    (func, asked): (&str, &str),
) -> io::Result<()> {
    let a = &got.answer;
    let s = &a.stream;
    out.write_all(b"{\"name\":")?;
    json_str(out, &s.name)?;
    if s.name != asked {
        out.write_all(b",\"name_asked\":")?;
        json_str(out, asked)?;
    }
    write!(out, ",\"kind\":\"{}\",\"unit\":", kind_name(s.kind))?;
    json_str(out, &s.unit)?;
    if s.temporality != 0 {
        write!(
            out,
            ",\"temporality\":\"{}\"",
            temporality_name(s.temporality)
        )?;
    }
    if s.kind == 7 {
        write!(out, ",\"monotonic\":{}", s.monotonic)?;
    }
    write!(
        out,
        ",\"fn\":\"{func}\",\"step\":{step},\"from\":{from},\"to\":{to},\"by\":["
    )?;
    for (i, k) in by.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        json_str(out, k)?;
    }
    out.write_all(b"],\"groups\":[")?;
    let buckets = a.cells.len().checked_div(a.groups as usize).unwrap_or(0);
    for (n, &g) in got.order.iter().enumerate() {
        if n > 0 {
            out.write_all(b",")?;
        }
        out.write_all(b"{\"key\":{")?;
        for (i, (k, v)) in by.iter().zip(&got.keys[g]).enumerate() {
            if i > 0 {
                out.write_all(b",")?;
            }
            json_str(out, k)?;
            out.write_all(b":")?;
            match v {
                Some(v) => json_str(out, v)?,
                None => out.write_all(b"null")?,
            }
        }
        write!(out, "}},\"series\":{},\"values\":[", a.series[g])?;
        for (i, c) in a.cells[g * buckets..(g + 1) * buckets].iter().enumerate() {
            if i > 0 {
                out.write_all(b",")?;
            }
            match c {
                None => out.write_all(b"null")?,
                Some(v) if v.is_nan() => out.write_all(b"\"NaN\"")?,
                Some(v) if v.is_infinite() => {
                    out.write_all(if *v > 0.0 { b"\"+Inf\"" } else { b"\"-Inf\"" })?;
                }
                Some(v) => {
                    // Rust writes 2.0 for 2; JSON needs neither.
                    let t = format!("{v:?}");
                    out.write_all(t.strip_suffix(".0").unwrap_or(&t).as_bytes())?;
                }
            }
        }
        out.write_all(b"],\"incompatible\":[")?;
        for (i, b) in a.incompatible[g].iter().enumerate() {
            if i > 0 {
                out.write_all(b",")?;
            }
            write!(out, "{b}")?;
        }
        out.write_all(b"]}")?;
    }
    write!(out, "],\"points_read\":{}}}", a.points_read)
}

// ---- exemplars ----

/// `GET /api/v1/metrics/exemplars`: the exemplars of one stream, by series
/// and point time.
pub(super) async fn exemplars(
    State(api): State<Api>,
    Extension(slot): Extension<Slot>,
    RawQuery(raw): RawQuery,
) -> std::result::Result<Response, ApiError> {
    let mut p = Params::parse(raw)?;
    let sel = Select::parse(&mut p)?;
    let limit = p.limit(DEFAULT_LIMIT, MAX_LIMIT)?;
    p.finish()?;
    let asked = sel.name.clone();
    let (page, read) = api
        .run(slot.clone(), move |e| {
            let s = e.snapshot();
            let filter = |v: &SeriesView<'_>| sel.passes(v);
            client_error(by_names(
                &s,
                &sel,
                |stream| {
                    s.metric_exemplars(&ExemplarQuery {
                        stream,
                        from_ns: sel.from,
                        to_ns: sel.to,
                        limit,
                        max_bytes: PAGE_BYTES,
                        filter: &filter,
                    })
                },
                |page| page.exemplars.is_empty(),
            ))
        })
        .await??;
    Ok(stream(slot, move |out| {
        render_exemplars(out, &page, read, &asked)
    }))
}

/// One item of the reply: the series and the point time, then the members of
/// the exemplar as the writer of the column gives them.
fn exemplar_item(series: &[u8; 16], point_time: i64, message: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "{{\"series\":\"{}\",\"point_time\":{point_time},",
        hex(series)
    )
    .into_bytes();
    // Writing to a Vec cannot fail.
    let _ = write_exemplar_members(&mut out, message);
    out.push(b'}');
    out
}

fn render_exemplars(
    out: &mut dyn Write,
    page: &ExemplarPage,
    read: Option<&str>,
    asked: &str,
) -> io::Result<()> {
    out.write_all(b"{\"exemplars\":[")?;
    let (mut written, mut truncated) = (0usize, page.truncated);
    for (i, e) in page.exemplars.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        let item = exemplar_item(&e.series_id, e.point_time_ns, &e.bytes);
        out.write_all(&item)?;
        written += item.len();
        // The exemplar that takes the values past the bound is the last one.
        if written > PAGE_BYTES && i + 1 < page.exemplars.len() {
            truncated = true;
            break;
        }
    }
    write!(out, "],\"truncated\":{truncated}")?;
    write_name_read(out, read, asked)?;
    out.write_all(b"}")
}
