//! The four metric reads: the list of streams, the series of a stream, the
//! query and the exemplars. Each reads one snapshot: the live metric parts
//! that can hold a time of its range, the frozen buffer and the active buffer.
//!
//! # Snapshot order
//!
//! Every read takes its inputs in one order, the snapshot order: the live
//! metric parts by part id, then the frozen buffer, then the active buffer,
//! each buffer batch by batch and row by row (arrival order). Points with
//! equal `(series_id, time_ns)` are one point, and the copy kept is the first
//! in snapshot order (R4); a listed series takes its fields from the first
//! input that holds it. A flush gives its parts higher ids than every live
//! part and keeps the first copy in arrival order, so the copy a read keeps
//! does not change when the points move from the buffer into parts.
//!
//! # How a read walks
//!
//! The stream is resolved from the directory records of the parts and from
//! the buffer by the windows its read range touches: a stream resolves when
//! a part whose window meets the read range has an entry of it, or the buffer
//! has a point of it in such a window, whatever the times of the entry or the
//! point, so a read finds the same stream before and after a flush or a
//! merge; one that has no point in the range itself answers with nothing in
//! it. The stream list uses the same rule. The inputs are merged by
//! `series_id`: each part's series rows of the stream, read a chunk at a time,
//! and the buffer's points of the stream, sorted with 40-byte keys. The points
//! of one series merge by time across the inputs that hold it. A part's points
//! are read from the row the series needs, a chunk at a time, so the points of
//! consecutive series come in one range and the points of a series that is
//! skipped are never read unless they lie inside a chunk already wanted. A
//! query walks the windows in time order, one cluster of overlapping windows at
//! a time, and carries the state of each series from one to the next.
//!
//! # Memory
//!
//! The parts of a merge share `SERIES_CHUNK` series rows and
//! `POINT_CHUNK` points: each of `n` parts reads `1/n` of them at a time,
//! at least one row, and keeps them in buffers cut to those rows. So a series
//! or exemplar read holds its page (`max_bytes` and one item more), the
//! buffered keys of the stream in range, 8,192 series rows and 8,192 points
//! in all (one of each per part when there are more parts than that) and the
//! decoding of one read, whatever the number of parts. A query holds the
//! same chunks per cluster, besides its state budget.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Display;
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type, UInt32Type, UInt64Type};
use arrow_array::{
    Array, ArrayAccessor, ArrowPrimitiveType, LargeBinaryArray, PrimitiveArray, RecordBatch,
    StringArray,
};
use nwdb_core::{
    Error, METRIC_WINDOW_NS, MetricColumns, MetricRecord, Origin, Result, col, part_dir_name,
    window_start,
};
use nwdb_segment::{ReadCounters, StreamEntry};

use crate::engine::LiveMetricPart;
pub use crate::metric_math::MetricFn;
use crate::metric_math::{
    Grid, GridError, GroupCells, KIND_EXPONENTIAL_HISTOGRAM, KIND_GAUGE, KIND_HISTOGRAM, KIND_SUM,
    KIND_SUMMARY, NO_RECORDED_VALUE, Plan, Scratch, SeriesState, Stream, TEMPORALITY_CUMULATIVE,
    TEMPORALITY_DELTA, read_from,
};
use crate::query::Snapshot;

/// Series rows read at a time, shared by the parts of a merge.
const SERIES_CHUNK: u64 = 8_192;
/// Points read at a time, at most, shared by the parts of a merge.
const POINT_CHUNK: u64 = 8_192;

/// The columns of the series rows every read takes, in this order.
const SERIES_COLUMNS: [&str; 11] = [
    col::SERIES_ID,
    col::FIRST_POINT,
    col::POINTS,
    col::SERVICE_NAME,
    col::SCOPE_NAME,
    col::SCOPE_VERSION,
    col::RESOURCE_SCHEMA_URL,
    col::SCOPE_SCHEMA_URL,
    col::RESOURCE,
    col::SCOPE,
    col::ATTRS,
];

/// [`SERIES_COLUMNS`] and then `description` and `metadata`, which a scan of
/// series reads and the reads of a stream do not.
pub(crate) const SERIES_DETAIL_COLUMNS: [&str; 13] = [
    col::SERIES_ID,
    col::FIRST_POINT,
    col::POINTS,
    col::SERVICE_NAME,
    col::SCOPE_NAME,
    col::SCOPE_VERSION,
    col::RESOURCE_SCHEMA_URL,
    col::SCOPE_SCHEMA_URL,
    col::RESOURCE,
    col::SCOPE,
    col::ATTRS,
    col::DESCRIPTION,
    col::METADATA,
];

/// Every column of `points.parquet`, in the order of the schema.
const POINT_COLUMNS: [&str; 21] = [
    col::TIME_NS,
    col::START_NS,
    col::FLAGS,
    col::INT_VALUE,
    col::DOUBLE_VALUE,
    col::COUNT,
    col::SUM,
    col::MIN,
    col::MAX,
    col::BOUNDS,
    col::BUCKET_COUNTS,
    col::SCALE,
    col::ZERO_COUNT,
    col::ZERO_THRESHOLD,
    col::POSITIVE_OFFSET,
    col::NEGATIVE_OFFSET,
    col::POSITIVE_COUNTS,
    col::NEGATIVE_COUNTS,
    col::QUANTILES,
    col::QUANTILE_VALUES,
    col::EXEMPLARS,
];

/// The point columns a query takes, in this order: the first 5 for numbers,
/// the first 8 for explicit histograms, all for exponential histograms.
const VALUE_COLUMNS: [&str; 15] = [
    col::TIME_NS,
    col::START_NS,
    col::FLAGS,
    col::INT_VALUE,
    col::DOUBLE_VALUE,
    col::COUNT,
    col::BOUNDS,
    col::BUCKET_COUNTS,
    col::SCALE,
    col::ZERO_COUNT,
    col::ZERO_THRESHOLD,
    col::POSITIVE_OFFSET,
    col::NEGATIVE_OFFSET,
    col::POSITIVE_COUNTS,
    col::NEGATIVE_COUNTS,
];

/// The only point column a scan that asks for no other takes.
const TIME_COLUMNS: [&str; 1] = [col::TIME_NS];

/// The point columns an exemplar read takes, in this order.
const EXEMPLAR_COLUMNS: [&str; 3] = [col::TIME_NS, col::FLAGS, col::EXEMPLARS];

/// Which stream a read is about: its name, and the fields that narrow the
/// streams of that name. A field left `None` matches any value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamSel<'a> {
    /// Metric name, exact bytes.
    pub name: &'a str,
    /// 5 gauge, 7 sum, 9 histogram, 10 exponential histogram, 11 summary.
    pub kind: Option<u8>,
    /// Unit, exact bytes.
    pub unit: Option<&'a str>,
    /// 1 delta, 2 cumulative; gauges and summaries store 0.
    pub temporality: Option<u8>,
    /// Stored false for every kind but sum.
    pub monotonic: Option<bool>,
}

impl StreamSel<'_> {
    fn matches(&self, name: &str, kind: u8, temporality: u8, monotonic: bool, unit: &str) -> bool {
        name == self.name
            && self.kind.is_none_or(|k| k == kind)
            && self.unit.is_none_or(|u| u == unit)
            && self.temporality.is_none_or(|t| t == temporality)
            && self.monotonic.is_none_or(|m| m == monotonic)
    }
}

/// A series as the group and filter functions see it: its id, origin and
/// point attributes (encoded as in the span table).
#[derive(Debug, Clone, Copy)]
pub struct SeriesView<'a> {
    /// The series id.
    pub series_id: [u8; 16],
    /// Resource and scope of the series.
    pub origin: Origin<'a>,
    /// The point attributes.
    pub attrs: &'a [u8],
}

/// A query: one value per (group, bucket) of a stream.
pub struct MetricQuery<'a> {
    /// The stream.
    pub stream: StreamSel<'a>,
    /// The range `(from_ns, to_ns]` and the step of the buckets. Checked
    /// again here; a range or step the server should have refused is
    /// `InvalidArgument`.
    pub from_ns: i64,
    /// See `from_ns`.
    pub to_ns: i64,
    /// See `from_ns`.
    pub step_ns: i64,
    /// The function.
    pub func: MetricFn,
    /// Maps a series to its group number, or to `None` for a series the
    /// filters leave out. It must give the same answer for the same series
    /// every time. It is called at most once per series per query for a
    /// series it groups, and once per series per cluster of windows for one
    /// it leaves out.
    pub group_of: &'a mut dyn FnMut(&SeriesView<'_>) -> Result<Option<u32>>,
    /// The most listed groups; one more is `InvalidArgument`.
    pub max_groups: u32,
    /// The most bytes of query state; more is `InvalidArgument`.
    pub state_bytes: usize,
}

/// What a read read from the parts: deltas of the parts' read counters
/// ([`nwdb_segment::ReadCounters`]) over the parts it looked at. A read that
/// runs at the same time on the same parts is counted too.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricReadStats {
    /// Parts whose stream directory the read looked in.
    pub parts: u64,
    /// Blocks of `metrics.idx` read.
    pub blocks_read: u64,
    /// Ranges of series rows read.
    pub series_ranges: u64,
    /// Ranges of points read.
    pub point_ranges: u64,
    /// Series rows read.
    pub series_rows_read: u64,
    /// Points read.
    pub point_rows_read: u64,
}

/// The answer to a query.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricAnswer {
    /// The selected stream: its identity, with every count and time 0.
    pub stream: StreamEntry,
    /// Listed groups: those with a valued point in `(from, to]`.
    pub groups: u32,
    /// Listed group k is the one `group_of` numbered `group_ids[k]`, in
    /// ascending order.
    pub group_ids: Vec<u32>,
    /// Group-major, groups x buckets. `None` is null; NaN and the infinities
    /// are values.
    pub cells: Vec<Option<f64>>,
    /// Per listed group, the series with a valued point in `(from, to]`.
    pub series: Vec<u64>,
    /// Per listed group, the buckets made null by incompatible bounds or zero
    /// thresholds.
    pub incompatible: Vec<Vec<u32>>,
    /// Point rows of the series kept by `group_of` with a time in the read
    /// range, from parts and buffer, before de-duplication: each buffered
    /// copy of a point counts, and so does each part's, but a part holds one
    /// copy (a flush or a merge keeps the first). So the number can fall after
    /// a flush or a merge while the answer stays the same.
    pub points_read: u64,
    /// What was read from the parts.
    pub reads: MetricReadStats,
}

/// One stream of [`Snapshot::list_metrics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamInfo {
    /// Metric name.
    pub name: String,
    /// Kind, as in [`StreamSel`].
    pub kind: u8,
    /// Temporality as stored.
    pub temporality: u8,
    /// Monotonic flag as stored.
    pub monotonic: bool,
    /// Unit.
    pub unit: String,
    /// The point counts of the stream's records in the parts whose window
    /// meets the range (whole records), plus the stream's buffered points in
    /// windows that meet the range, before de-duplication: an estimate of
    /// size, of whole windows.
    pub points: u64,
    /// The most series of the stream in one part or in the buffer.
    pub series_max: u64,
}

/// A page of the series of a stream.
pub struct SeriesQuery<'a> {
    /// The stream.
    pub stream: StreamSel<'a>,
    /// The range `(from_ns, to_ns]`.
    pub from_ns: i64,
    /// See `from_ns`.
    pub to_ns: i64,
    /// Start after this series id.
    pub after: Option<[u8; 16]>,
    /// The most series on the page.
    pub limit: usize,
    /// The page stops after the series that takes the bytes of its items
    /// past this.
    pub max_bytes: usize,
    /// Keeps a series (the `attr.` filters).
    pub filter: &'a dyn Fn(&SeriesView<'_>) -> bool,
}

/// One series of a [`SeriesPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesItem {
    /// The series id.
    pub series_id: [u8; 16],
    /// The serialized resource, as received.
    pub resource: Option<Vec<u8>>,
    /// The serialized scope, as received.
    pub scope: Option<Vec<u8>>,
    /// Scope name.
    pub scope_name: Option<String>,
    /// Scope version.
    pub scope_version: Option<String>,
    /// The point attributes.
    pub attrs: Vec<u8>,
}

impl SeriesItem {
    fn of(v: &SeriesView<'_>) -> Self {
        Self {
            series_id: v.series_id,
            resource: v.origin.resource.map(<[u8]>::to_vec),
            scope: v.origin.scope.map(<[u8]>::to_vec),
            scope_name: v.origin.scope_name.map(str::to_string),
            scope_version: v.origin.scope_version.map(str::to_string),
            attrs: v.attrs.to_vec(),
        }
    }

    /// The bytes of the item's values.
    fn bytes(&self) -> usize {
        16 + self.resource.as_ref().map_or(0, Vec::len)
            + self.scope.as_ref().map_or(0, Vec::len)
            + self.scope_name.as_ref().map_or(0, String::len)
            + self.scope_version.as_ref().map_or(0, String::len)
            + self.attrs.len()
    }
}

/// The answer of [`Snapshot::metric_series`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeriesPage {
    /// By series id ascending, each once.
    pub series: Vec<SeriesItem>,
    /// The last id of the page, when another series matches after it.
    pub next: Option<[u8; 16]>,
}

/// The exemplars of a stream.
pub struct ExemplarQuery<'a> {
    /// The stream.
    pub stream: StreamSel<'a>,
    /// The range `(from_ns, to_ns]` of the point times.
    pub from_ns: i64,
    /// See `from_ns`.
    pub to_ns: i64,
    /// The most exemplars.
    pub limit: usize,
    /// The answer stops after the exemplar that takes its bytes past this.
    pub max_bytes: usize,
    /// Keeps a series (the `attr.` filters).
    pub filter: &'a dyn Fn(&SeriesView<'_>) -> bool,
}

/// One exemplar: the OTLP `Exemplar` message as received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExemplarItem {
    /// The series of the point.
    pub series_id: [u8; 16],
    /// The time of the point.
    pub point_time_ns: i64,
    /// The message. When the length prefix of the point's exemplars is
    /// broken, the bytes from the break to the end, as one item.
    pub bytes: Vec<u8>,
}

/// The answer of [`Snapshot::metric_exemplars`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExemplarPage {
    /// By series id, then point time, then stored order.
    pub exemplars: Vec<ExemplarItem>,
    /// More exemplars match after the last.
    pub truncated: bool,
}

/// The identity of a stream, in stream order.
pub(crate) type Identity = (String, u8, u8, bool, String);

pub(crate) fn identity_of(e: &StreamEntry) -> Identity {
    (
        e.name.clone(),
        e.kind,
        e.temporality,
        e.monotonic,
        e.unit.clone(),
    )
}

pub(crate) fn is_stream(r: &MetricRecord<'_>, id: &Identity) -> bool {
    r.name == id.0
        && r.kind == id.1
        && r.temporality == id.2
        && r.monotonic == id.3
        && r.unit == id.4
}

/// Whether the window `[start, start + ns)` holds a time in `(lo, hi]`.
pub(crate) fn window_meets(start: i64, ns: i64, lo: i64, hi: i64) -> bool {
    let start = i128::from(start);
    start <= i128::from(hi) && start + i128::from(ns) - 1 > i128::from(lo)
}

/// Whether the metric window of time `t` holds a time in `(lo, hi]`.
fn in_window_meeting(t: i64, lo: i64, hi: i64) -> bool {
    window_meets(window_start(t, METRIC_WINDOW_NS), METRIC_WINDOW_NS, lo, hi)
}

/// Drops the streams of every name after the first `limit` names.
fn keep_names<V>(found: &mut BTreeMap<Identity, V>, limit: usize) {
    let mut names = 0;
    let mut last: Option<&str> = None;
    let cut = found
        .keys()
        .find(|k| {
            if last != Some(k.0.as_str()) {
                last = Some(&k.0);
                names += 1;
            }
            names > limit
        })
        .cloned();
    if let Some(k) = cut {
        found.split_off(&k);
    }
}

/// Whether `[min, max]` meets `(lo, hi]`.
pub(crate) fn meets(min: i64, max: i64, lo: i64, hi: i64) -> bool {
    min <= hi && max > lo
}

fn kind_name(kind: u8) -> String {
    match kind {
        KIND_GAUGE => "gauge".into(),
        KIND_SUM => "sum".into(),
        KIND_HISTOGRAM => "histogram".into(),
        KIND_EXPONENTIAL_HISTOGRAM => "exponential_histogram".into(),
        KIND_SUMMARY => "summary".into(),
        k => k.to_string(),
    }
}

fn temporality_name(t: u8) -> String {
    match t {
        TEMPORALITY_DELTA => "delta".into(),
        TEMPORALITY_CUMULATIVE => "cumulative".into(),
        t => t.to_string(),
    }
}

/// The error for a name that more than one stream in range has.
fn ambiguous(name: &str, found: &BTreeSet<Identity>) -> Error {
    let shown: Vec<String> = found
        .iter()
        .take(10)
        .map(|(_, kind, temporality, monotonic, unit)| {
            let mut s = format!("kind={}&unit={unit}", kind_name(*kind));
            if *temporality != 0 {
                s += &format!("&temporality={}", temporality_name(*temporality));
            }
            if *kind == KIND_SUM {
                s += &format!("&monotonic={monotonic}");
            }
            s
        })
        .collect();
    let mut msg = format!(
        "`{name}` matches {} streams; add the parameters of one: {}",
        found.len(),
        shown.join(" | ")
    );
    if found.len() > 10 {
        msg += &format!(" | and {} more", found.len() - 10);
    }
    Error::invalid_argument(msg)
}

fn over_budget(bytes: usize) -> Error {
    const MIB: usize = 1 << 20;
    let size = if bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{bytes} bytes")
    };
    Error::invalid_argument(format!(
        "the query needs more than {size} of state; narrow the range, add filters or group by \
         fewer keys"
    ))
}

fn grid_error(e: GridError) -> Error {
    Error::invalid_argument(match e {
        GridError::Range => "`from` must be at least 0 and less than `to`",
        GridError::Step => "`step` must be at least 1",
        GridError::TooManyBuckets => {
            "the query has more than 2000 buckets; use a larger step or a shorter range"
        }
    })
}

/// The read counters of the parts a read looks at, as they were before it.
#[derive(Default)]
struct Touched(Vec<(usize, ReadCounters)>);

impl Touched {
    fn stats(&self, parts: &[Arc<LiveMetricPart>]) -> MetricReadStats {
        let mut s = MetricReadStats {
            parts: self.0.len() as u64,
            ..MetricReadStats::default()
        };
        for (i, b) in &self.0 {
            let a = parts[*i].reader.reads();
            s.blocks_read += a.blocks_read - b.blocks_read;
            s.series_ranges += a.series_ranges - b.series_ranges;
            s.point_ranges += a.point_ranges - b.point_ranges;
            s.series_rows_read += a.series_rows_read - b.series_rows_read;
            s.point_rows_read += a.point_rows_read - b.point_rows_read;
        }
        s
    }
}

/// The stream a selection means, and the parts' records of it.
struct Resolved {
    identity: Identity,
    /// The records of the stream that meet the look range, with the position
    /// of their part in the snapshot's list, in part id order.
    records: Vec<(usize, StreamEntry)>,
}

impl Resolved {
    fn entry(&self) -> StreamEntry {
        let (name, kind, temporality, monotonic, unit) = self.identity.clone();
        StreamEntry {
            name,
            kind,
            temporality,
            monotonic,
            unit,
            first_series: 0,
            series: 0,
            first_point: 0,
            points: 0,
            min_time_ns: 0,
            max_time_ns: 0,
        }
    }
}

/// Where a buffered point of the stream is and what it sorts by: 40 bytes.
#[derive(Clone, Copy)]
pub(crate) struct BufKey {
    pub(crate) window: i64,
    pub(crate) series: [u8; 16],
    pub(crate) time_ns: i64,
    pub(crate) batch: u32,
    pub(crate) row: u32,
}

const _: () = assert!(size_of::<BufKey>() == 40);

/// Calls `f` with the key of each buffered point of the stream with a time
/// in `(lo, hi]`, in snapshot order.
fn buffered(buf: &[MetricColumns<'_>], id: &Identity, lo: i64, hi: i64, f: &mut dyn FnMut(BufKey)) {
    for (batch, c) in buf.iter().enumerate() {
        for row in 0..c.len() {
            let r = c.record(row);
            if r.time_ns > lo && r.time_ns <= hi && is_stream(&r, id) {
                f(BufKey {
                    window: window_start(r.time_ns, METRIC_WINDOW_NS),
                    series: r.series_id,
                    time_ns: r.time_ns,
                    batch: batch as u32,
                    row: row as u32,
                });
            }
        }
    }
}

/// Which point columns a read takes.
#[derive(Clone, Copy)]
pub(crate) enum Proj {
    /// The first n of [`VALUE_COLUMNS`].
    Values(usize),
    /// [`EXEMPLAR_COLUMNS`].
    Exemplars,
    /// Every column of the points table, in the order of its schema.
    All,
    /// `time_ns` alone.
    Time,
}

impl Proj {
    fn for_kind(kind: u8) -> Self {
        Proj::Values(match kind {
            KIND_HISTOGRAM => 8,
            KIND_EXPONENTIAL_HISTOGRAM => 15,
            _ => 5,
        })
    }

    pub(crate) fn columns(self) -> &'static [&'static str] {
        match self {
            Proj::Values(n) => &VALUE_COLUMNS[..n],
            Proj::Exemplars => &EXEMPLAR_COLUMNS,
            Proj::All => &POINT_COLUMNS,
            Proj::Time => &TIME_COLUMNS,
        }
    }
}

fn wrong_column(b: &RecordBatch, i: usize) -> Error {
    Error::corrupt(format!(
        "column `{}` of a metric part has the wrong type",
        b.schema().field(i).name()
    ))
}

fn prim<T: ArrowPrimitiveType>(b: &RecordBatch, i: usize) -> Result<&PrimitiveArray<T>> {
    b.column(i)
        .as_primitive_opt::<T>()
        .ok_or_else(|| wrong_column(b, i))
}

fn opt<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, row: usize) -> Option<T::Native> {
    a.is_valid(row).then(|| a.value(row))
}

fn list_at<T: ArrowPrimitiveType>(
    b: &RecordBatch,
    i: usize,
    row: usize,
) -> Result<Option<&[T::Native]>> {
    let list = b
        .column(i)
        .as_list_opt::<i32>()
        .ok_or_else(|| wrong_column(b, i))?;
    if list.is_null(row) {
        return Ok(None);
    }
    let values = list
        .values()
        .as_primitive_opt::<T>()
        .ok_or_else(|| wrong_column(b, i))?;
    let offsets = list.value_offsets();
    let (from, to) = (offsets[row] as usize, offsets[row + 1] as usize);
    values
        .values()
        .get(from..to)
        .map(Some)
        .ok_or_else(|| wrong_column(b, i))
}

fn binary_at(b: &RecordBatch, i: usize, row: usize) -> Result<Option<&[u8]>> {
    let a: &LargeBinaryArray = b
        .column(i)
        .as_binary_opt()
        .ok_or_else(|| wrong_column(b, i))?;
    Ok(a.is_valid(row).then(|| a.value(row)))
}

fn dict_str(b: &RecordBatch, i: usize, row: usize) -> Result<Option<&str>> {
    let d = b
        .column(i)
        .as_dictionary_opt::<Int32Type>()
        .and_then(|d| d.downcast_dict::<StringArray>())
        .ok_or_else(|| wrong_column(b, i))?;
    Ok(d.is_valid(row).then(|| d.value(row)))
}

fn dict_bytes(b: &RecordBatch, i: usize, row: usize) -> Result<Option<&[u8]>> {
    let d = b
        .column(i)
        .as_dictionary_opt::<Int32Type>()
        .and_then(|d| d.downcast_dict::<LargeBinaryArray>())
        .ok_or_else(|| wrong_column(b, i))?;
    Ok(d.is_valid(row).then(|| d.value(row)))
}

/// A point read from a part, with the columns of `proj`.
fn part_record(b: &RecordBatch, row: usize, proj: Proj) -> Result<MetricRecord<'_>> {
    let mut p = MetricRecord {
        time_ns: prim::<Int64Type>(b, 0)?.value(row),
        ..MetricRecord::default()
    };
    match proj {
        Proj::Time => {}
        Proj::Exemplars => {
            p.flags = prim::<UInt32Type>(b, 1)?.value(row);
            p.exemplars = binary_at(b, 2, row)?;
        }
        Proj::All => {
            p.start_ns = prim::<Int64Type>(b, 1)?.value(row);
            p.flags = prim::<UInt32Type>(b, 2)?.value(row);
            p.int_value = opt(prim::<Int64Type>(b, 3)?, row);
            p.double_value = opt(prim::<Float64Type>(b, 4)?, row);
            p.count = opt(prim::<UInt64Type>(b, 5)?, row);
            p.sum = opt(prim::<Float64Type>(b, 6)?, row);
            p.min = opt(prim::<Float64Type>(b, 7)?, row);
            p.max = opt(prim::<Float64Type>(b, 8)?, row);
            p.bounds = list_at::<Float64Type>(b, 9, row)?;
            p.bucket_counts = list_at::<UInt64Type>(b, 10, row)?;
            p.scale = opt(prim::<Int32Type>(b, 11)?, row);
            p.zero_count = opt(prim::<UInt64Type>(b, 12)?, row);
            p.zero_threshold = opt(prim::<Float64Type>(b, 13)?, row);
            p.positive_offset = opt(prim::<Int32Type>(b, 14)?, row);
            p.negative_offset = opt(prim::<Int32Type>(b, 15)?, row);
            p.positive_counts = list_at::<UInt64Type>(b, 16, row)?;
            p.negative_counts = list_at::<UInt64Type>(b, 17, row)?;
            p.quantiles = list_at::<Float64Type>(b, 18, row)?;
            p.quantile_values = list_at::<Float64Type>(b, 19, row)?;
            p.exemplars = binary_at(b, 20, row)?;
        }
        Proj::Values(n) => {
            p.start_ns = prim::<Int64Type>(b, 1)?.value(row);
            p.flags = prim::<UInt32Type>(b, 2)?.value(row);
            p.int_value = opt(prim::<Int64Type>(b, 3)?, row);
            p.double_value = opt(prim::<Float64Type>(b, 4)?, row);
            if n > 5 {
                p.count = opt(prim::<UInt64Type>(b, 5)?, row);
                p.bounds = list_at::<Float64Type>(b, 6, row)?;
                p.bucket_counts = list_at::<UInt64Type>(b, 7, row)?;
            }
            if n > 8 {
                p.scale = opt(prim::<Int32Type>(b, 8)?, row);
                p.zero_count = opt(prim::<UInt64Type>(b, 9)?, row);
                p.zero_threshold = opt(prim::<Float64Type>(b, 10)?, row);
                p.positive_offset = opt(prim::<Int32Type>(b, 11)?, row);
                p.negative_offset = opt(prim::<Int32Type>(b, 12)?, row);
                p.positive_counts = list_at::<UInt64Type>(b, 13, row)?;
                p.negative_counts = list_at::<UInt64Type>(b, 14, row)?;
            }
        }
    }
    Ok(p)
}

/// `b` with buffers that keep only its rows: a read of a few rows can come
/// back in buffers sized for a whole batch of the file, and a part's chunk is
/// kept while the read goes on.
fn fit(b: RecordBatch) -> RecordBatch {
    let (schema, mut columns, rows) = b.into_parts();
    for c in &mut columns {
        c.shrink_to_fit();
    }
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .expect("the same columns")
}

/// The series rows of one stream in one part, read a chunk at a time and
/// checked as they are read, and the points of the stream, read from the row
/// a series needs on.
pub(crate) struct PartInput {
    part: Arc<LiveMetricPart>,
    entry: StreamEntry,
    rows: Vec<RecordBatch>,
    batch: usize,
    row: usize,
    /// Series rows of the stream read so far.
    loaded: u64,
    last_id: Option<[u8; 16]>,
    /// The `first_point` the next series row must have.
    next_point: u64,
    points: Vec<RecordBatch>,
    /// The point rows `points` holds.
    points_from: u64,
    points_to: u64,
    /// The number of parts of the merge: each reads this share of
    /// [`SERIES_CHUNK`] and [`POINT_CHUNK`] at a time, at least one row.
    share: u64,
    /// Whether the series rows are read with `description` and `metadata`.
    details: bool,
    /// Whether a read of points was made since [`Merge::take_read`].
    read_points: bool,
}

impl PartInput {
    pub(crate) fn new(part: Arc<LiveMetricPart>, entry: StreamEntry) -> Self {
        let next_point = entry.first_point;
        Self {
            part,
            entry,
            rows: Vec::new(),
            batch: 0,
            row: 0,
            loaded: 0,
            last_id: None,
            next_point,
            points: Vec::new(),
            points_from: 0,
            points_to: 0,
            share: 1,
            details: false,
            read_points: false,
        }
    }

    /// Reads `description` and `metadata` of the series rows as well.
    /// The start of the window of the part.
    pub(crate) fn window(&self) -> i64 {
        self.part.meta.window_start_ns
    }

    pub(crate) fn with_details(mut self) -> Self {
        self.details = true;
        self
    }

    /// The bytes of the chunks of series rows and points this input holds.
    fn held_bytes(&self) -> usize {
        self.rows
            .iter()
            .chain(&self.points)
            .map(RecordBatch::get_array_memory_size)
            .sum()
    }

    fn corrupt(&self, what: impl Display) -> Error {
        Error::corrupt(format!(
            "metric part {} ({}), stream {:?}: {what}",
            self.part.meta.part_id,
            part_dir_name(self.part.meta.part_id),
            self.entry.name
        ))
    }

    /// The id of the series at the cursor, reading the next chunk when the
    /// last is used up; `None` after the last series of the stream.
    fn head(&mut self) -> Result<Option<[u8; 16]>> {
        loop {
            if let Some(b) = self.rows.get(self.batch) {
                if self.row < b.num_rows() {
                    return Ok(Some(self.id_at(b, self.row)?));
                }
                self.batch += 1;
                self.row = 0;
                continue;
            }
            if self.loaded == self.entry.series {
                if self.next_point != self.entry.first_point + self.entry.points {
                    return Err(self.corrupt("its series rows do not add up to its points"));
                }
                return Ok(None);
            }
            self.load()?;
        }
    }

    fn id_at(&self, b: &RecordBatch, row: usize) -> Result<[u8; 16]> {
        let ids = b
            .column(0)
            .as_fixed_size_binary_opt()
            .ok_or_else(|| wrong_column(b, 0))?;
        ids.value(row)
            .try_into()
            .map_err(|_| self.corrupt("a series id is not 16 bytes"))
    }

    /// Reads the next chunk of series rows and checks it: ids increase
    /// strictly, each series has points and its first point follows the
    /// points of the series before it, inside the stream.
    fn load(&mut self) -> Result<()> {
        let count = (SERIES_CHUNK / self.share)
            .max(1)
            .min(self.entry.series - self.loaded);
        let columns: &[&str] = if self.details {
            &SERIES_DETAIL_COLUMNS
        } else {
            &SERIES_COLUMNS
        };
        let rows = self.part.reader.series_rows(
            self.entry.first_series + self.loaded,
            count,
            Some(columns),
        )?;
        let end = self.entry.first_point + self.entry.points;
        let mut n = 0u64;
        for b in &rows {
            let (firsts, points) = (prim::<UInt64Type>(b, 1)?, prim::<UInt64Type>(b, 2)?);
            for row in 0..b.num_rows() {
                let id = self.id_at(b, row)?;
                let next = self.next_point.checked_add(points.value(row));
                if self.last_id.is_some_and(|last| last >= id)
                    || firsts.value(row) != self.next_point
                    || points.value(row) == 0
                    || next.is_none_or(|next| next > end)
                {
                    return Err(self.corrupt("a series row is out of order or out of range"));
                }
                self.last_id = Some(id);
                self.next_point = next.expect("checked above");
                n += 1;
            }
        }
        if n != count {
            return Err(self.corrupt("a read of series rows returned another number of rows"));
        }
        self.rows = rows.into_iter().map(fit).collect();
        self.batch = 0;
        self.row = 0;
        self.loaded += count;
        Ok(())
    }

    fn current(&self) -> (&RecordBatch, usize) {
        (&self.rows[self.batch], self.row)
    }

    /// The point rows of the series at the cursor: first and count.
    fn point_range(&self) -> Result<(u64, u64)> {
        let (b, row) = self.current();
        Ok((
            prim::<UInt64Type>(b, 1)?.value(row),
            prim::<UInt64Type>(b, 2)?.value(row),
        ))
    }

    /// `description` and `metadata` of the series at the cursor; the input
    /// must have been made `with_details`.
    fn details(&self) -> Result<(Option<&str>, Option<&[u8]>)> {
        let (b, row) = self.current();
        Ok((dict_str(b, 11, row)?, binary_at(b, 12, row)?))
    }

    fn view(&self, id: [u8; 16]) -> Result<SeriesView<'_>> {
        let (b, row) = self.current();
        Ok(SeriesView {
            series_id: id,
            origin: Origin {
                service_name: dict_str(b, 3, row)?,
                scope_name: dict_str(b, 4, row)?,
                scope_version: dict_str(b, 5, row)?,
                resource_schema_url: dict_str(b, 6, row)?,
                scope_schema_url: dict_str(b, 7, row)?,
                resource: dict_bytes(b, 8, row)?,
                scope: dict_bytes(b, 9, row)?,
            },
            attrs: binary_at(b, 10, row)?.unwrap_or_default(),
        })
    }

    /// Point row `row` of the part: read, with the rows after it up to a
    /// chunk and the end of the stream, unless it is already read.
    fn point(&mut self, row: u64, proj: Proj) -> Result<(&RecordBatch, usize)> {
        if !(self.points_from..self.points_to).contains(&row) {
            let end = self.entry.first_point + self.entry.points;
            let count = (POINT_CHUNK / self.share).max(1).min(end - row);
            let points = self
                .part
                .reader
                .point_rows(row, count, Some(proj.columns()))?;
            if points.iter().map(|b| b.num_rows() as u64).sum::<u64>() != count {
                return Err(self.corrupt("a read of points returned another number of rows"));
            }
            self.points = points.into_iter().map(fit).collect();
            self.read_points = true;
            self.points_from = row;
            self.points_to = row + count;
        }
        let mut at = (row - self.points_from) as usize;
        for b in &self.points {
            if at < b.num_rows() {
                return Ok((b, at));
            }
            at -= b.num_rows();
        }
        Err(self.corrupt("a point row is missing"))
    }
}

/// A merge by series id over parts' series rows and buffered points, in
/// snapshot order: parts by part id, then the buffer.
pub(crate) struct Merge<'a> {
    parts: Vec<PartInput>,
    buf: &'a [MetricColumns<'a>],
    /// The buffered points, sorted by series, time, batch and row.
    keys: &'a [BufKey],
    proj: Proj,
    /// The next key.
    at: usize,
    /// The parts that hold the series at the heads.
    holders: Vec<usize>,
    /// The end of the keys of that series.
    buf_end: usize,
    /// Whether the fields of a series come from the earliest window that
    /// holds it (see [`earliest_window_first`](Self::earliest_window_first)).
    by_window: bool,
}

impl<'a> Merge<'a> {
    pub(crate) fn new(
        mut parts: Vec<PartInput>,
        buf: &'a [MetricColumns<'a>],
        keys: &'a [BufKey],
        proj: Proj,
    ) -> Self {
        let share = parts.len() as u64;
        for p in &mut parts {
            p.share = share;
        }
        Self {
            parts,
            buf,
            keys,
            proj,
            at: 0,
            holders: Vec::new(),
            buf_end: 0,
            by_window: false,
        }
    }

    /// Makes [`view`](Self::view) and [`details`](Self::details) give the
    /// fields of the input of the earliest window that holds the series: the
    /// part inputs must be in the order window, then part id, and the keys
    /// must be the first point of each series in the order window, frozen
    /// buffer, active buffer, each with the real `window` of its point. A
    /// part of the same window as the buffered point comes first.
    pub(crate) fn earliest_window_first(mut self) -> Self {
        self.by_window = true;
        self
    }

    /// The part input whose fields the series at the heads has, or `None`
    /// when they are the buffer's.
    fn source(&self) -> Option<usize> {
        let part = self.holders.first().copied();
        if self.by_window
            && self.buf_end > self.at
            && let Some(i) = part
            && self.keys[self.at].window < self.parts[i].window()
        {
            return None;
        }
        part
    }

    /// The smallest series id at the heads of the inputs, and which inputs
    /// hold it; `None` when every input is used up.
    pub(crate) fn next_series(&mut self) -> Result<Option<[u8; 16]>> {
        let mut min: Option<[u8; 16]> = None;
        for p in &mut self.parts {
            if let Some(id) = p.head()?
                && min.is_none_or(|m| id < m)
            {
                min = Some(id);
            }
        }
        if let Some(k) = self.keys.get(self.at)
            && min.is_none_or(|m| k.series < m)
        {
            min = Some(k.series);
        }
        self.holders.clear();
        let Some(id) = min else {
            return Ok(None);
        };
        for (i, p) in self.parts.iter_mut().enumerate() {
            if p.head()? == Some(id) {
                self.holders.push(i);
            }
        }
        self.buf_end = self.at;
        while self.keys.get(self.buf_end).is_some_and(|k| k.series == id) {
            self.buf_end += 1;
        }
        Ok(Some(id))
    }

    /// The series at the heads, as the first input that holds it has it.
    pub(crate) fn view(&self, id: [u8; 16]) -> Result<SeriesView<'_>> {
        if let Some(i) = self.source() {
            return self.parts[i].view(id);
        }
        let k = self.keys[self.at];
        let c = &self.buf[k.batch as usize];
        Ok(SeriesView {
            series_id: id,
            origin: c.origin(k.row as usize),
            attrs: c.record(k.row as usize).attrs,
        })
    }

    /// `description` and `metadata` of the series at the heads, as the first
    /// input that holds it has them; the part inputs must be `with_details`.
    pub(crate) fn details(&self) -> Result<(Option<&str>, Option<&[u8]>)> {
        if let Some(i) = self.source() {
            return self.parts[i].details();
        }
        let k = self.keys[self.at];
        let r = self.buf[k.batch as usize].record(k.row as usize);
        Ok((r.description, r.metadata))
    }

    /// Takes the inputs back, and where the merge is, so that a scan which
    /// cannot hold borrows of its own snapshot can build the merge again.
    pub(crate) fn suspend(self) -> (Vec<PartInput>, Cursor) {
        let cursor = Cursor {
            at: self.at,
            holders: self.holders,
            buf_end: self.buf_end,
        };
        (self.parts, cursor)
    }

    /// The merge of [`suspend`](Self::suspend) over the same inputs and keys.
    pub(crate) fn resume(mut self, cursor: Cursor) -> Self {
        (self.at, self.holders, self.buf_end) = (cursor.at, cursor.holders, cursor.buf_end);
        self
    }

    /// The bytes of the chunks the part inputs hold.
    pub(crate) fn held_bytes(&self) -> usize {
        self.parts.iter().map(PartInput::held_bytes).sum()
    }

    /// Whether a part read points since the last call, to measure what the
    /// inputs hold after each read.
    pub(crate) fn take_read(&mut self) -> bool {
        self.holders.iter().fold(false, |any, &i| {
            std::mem::take(&mut self.parts[i].read_points) | any
        })
    }

    /// Moves past the series at the heads without reading its points.
    pub(crate) fn skip(&mut self) {
        for &i in &self.holders {
            self.parts[i].row += 1;
        }
        self.at = self.buf_end;
    }

    fn time_at(&mut self, part: Option<usize>, pos: u64) -> Result<i64> {
        match part {
            Some(i) => {
                let (b, row) = self.parts[i].point(pos, self.proj)?;
                Ok(prim::<Int64Type>(b, 0)?.value(row))
            }
            None => Ok(self.keys[pos as usize].time_ns),
        }
    }

    /// Starts a walk of the series at the heads: each source is its part
    /// (none for the buffer), its next row and its end, in snapshot order.
    pub(crate) fn walk_start(&self, lo_inclusive: bool) -> Result<WalkState> {
        let mut srcs: Vec<(Option<usize>, u64, u64)> = Vec::with_capacity(self.holders.len() + 1);
        for &i in &self.holders {
            let (first, n) = self.parts[i].point_range()?;
            srcs.push((Some(i), first, first + n));
        }
        if self.buf_end > self.at {
            srcs.push((None, self.at as u64, self.buf_end as u64));
        }
        Ok(WalkState {
            srcs,
            last: None,
            read: 0,
            advance: None,
            lo_inclusive,
        })
    }

    /// One step of a walk, in time order. Of the points with one time the
    /// first in snapshot order is the one that is kept. A step ends at a
    /// point with a time in `(lo, hi]` (`[lo, hi]` for a walk that is
    /// `lo_inclusive`), at one before it, which is `Skipped`, or at the end
    /// of the walk, `Done`: the series has no point left or the next is after
    /// `hi`, which is not read further. The copies of a point are passed at
    /// the next step.
    pub(crate) fn walk_step(&mut self, st: &mut WalkState, lo: i64, hi: i64) -> Result<Step> {
        if let Some((t, counted)) = st.advance.take() {
            for src in &mut st.srcs {
                while src.1 < src.2 && self.time_at(src.0, src.1)? == t {
                    src.1 += 1;
                    if counted {
                        st.read += 1;
                    }
                }
            }
            st.last = Some(t);
        }
        let mut best: Option<(i64, usize)> = None;
        for (s, &(part, pos, end)) in st.srcs.iter().enumerate() {
            if pos >= end {
                continue;
            }
            let t = self.time_at(part, pos)?;
            if st.last.is_some_and(|l| t <= l) {
                let i = part.expect("buffered times are sorted");
                return Err(self.parts[i].corrupt("the times of a series do not increase"));
            }
            if best.is_none_or(|(b, _)| t < b) {
                best = Some((t, s));
            }
        }
        let Some((t, s)) = best else {
            return Ok(Step::Done);
        };
        if t > hi {
            return Ok(Step::Done);
        }
        let inside = t > lo || (st.lo_inclusive && t == lo);
        st.advance = Some((t, inside));
        Ok(if inside {
            Step::Point(st.srcs[s].0, st.srcs[s].1)
        } else {
            Step::Skipped
        })
    }

    /// The point at row `pos` of part `part` (position in the keys for the
    /// buffer), as a step returned it.
    pub(crate) fn record_at(&mut self, part: Option<usize>, pos: u64) -> Result<MetricRecord<'_>> {
        match part {
            Some(i) => {
                let proj = self.proj;
                let (b, row) = self.parts[i].point(pos, proj)?;
                part_record(b, row, proj)
            }
            None => {
                let k = self.keys[pos as usize];
                Ok(self.buf[k.batch as usize].record(k.row as usize))
            }
        }
    }

    /// Walks the points of the series at the heads in time order. Of the
    /// points with one time the first in snapshot order is kept, and `f` is
    /// called with each kept point whose time is in `(lo, hi]` until it
    /// returns false; no point after `hi` is read. Returns the point rows
    /// with a time in `(lo, hi]` taken from the inputs, copies included, and
    /// whether the walk went to the end. Then moves past the series.
    fn walk(
        &mut self,
        lo: i64,
        hi: i64,
        f: &mut dyn FnMut(&MetricRecord<'_>) -> Result<bool>,
    ) -> Result<(u64, bool)> {
        let mut st = self.walk_start(false)?;
        loop {
            match self.walk_step(&mut st, lo, hi)? {
                Step::Done => break,
                Step::Skipped => {}
                Step::Point(part, pos) => {
                    if !f(&self.record_at(part, pos)?)? {
                        return Ok((st.read, false));
                    }
                }
            }
        }
        self.skip();
        Ok((st.read, true))
    }
}

/// Where a merge is between calls.
#[derive(Default)]
pub(crate) struct Cursor {
    at: usize,
    holders: Vec<usize>,
    buf_end: usize,
}

/// A walk of one series that can stop after any point and go on later.
pub(crate) struct WalkState {
    /// Each source: its part (none for the buffer), its next row and its end.
    srcs: Vec<(Option<usize>, u64, u64)>,
    last: Option<i64>,
    /// The point rows with a time in range passed so far, copies included.
    read: u64,
    /// The time of the point of the last step, whose copies are still to be
    /// passed, and whether it was in range.
    advance: Option<(i64, bool)>,
    lo_inclusive: bool,
}

/// What a step of a walk found.
pub(crate) enum Step {
    /// No point is left in range.
    Done,
    /// A point before the range, passed.
    Skipped,
    /// A point in range: its part (none for the buffer) and row.
    Point(Option<usize>, u64),
}

/// The carried state of a series: its group and its chains.
struct Carry {
    group: u32,
    state: SeriesState,
}

/// What a carried series costs besides the heap its state holds: its entry
/// in the map, counted twice for its share of the map's nodes, which are
/// two-thirds full on average.
const CARRY_BYTES: usize = 2 * (size_of::<[u8; 16]>() + size_of::<Carry>());
/// What a group number costs before the group is listed.
const GROUP_SLOT_BYTES: usize = size_of::<Option<GroupCells>>() + size_of::<u64>();

impl Snapshot {
    /// The columns of the buffered metric batches, frozen then active.
    pub(crate) fn metric_buffer(&self) -> Result<Vec<MetricColumns<'_>>> {
        self.vis
            .metric_frozen
            .iter()
            .flat_map(|b| b.iter())
            .chain(self.vis.metric_active.iter())
            .map(|b| MetricColumns::try_new(b))
            .collect()
    }

    /// [`metric_buffer`](Self::metric_buffer) for a scan that has called it
    /// once already: the batches of a snapshot never change, so their
    /// dictionary keys need no second check, which would read every row.
    pub(crate) fn metric_buffer_after_check(&self) -> Result<Vec<MetricColumns<'_>>> {
        self.vis
            .metric_frozen
            .iter()
            .flat_map(|b| b.iter())
            .chain(self.vis.metric_active.iter())
            .map(|b| MetricColumns::try_new_after_check(b))
            .collect()
    }

    /// Section 2: the one stream `sel` means, and its records that meet its
    /// read range `(read_from(temporality), to]`. A stream resolves when a
    /// part whose window meets its read range has an entry of it, or the
    /// buffer has a point of it in a window that meets that range, whatever
    /// the times of the entry or the point: one rule for parts and buffer, so
    /// whether a stream resolves does not change with flushes and merges.
    fn resolve(
        &self,
        sel: &StreamSel<'_>,
        to: i64,
        read_from: &dyn Fn(u8) -> i64,
        buf: &[MetricColumns<'_>],
        touched: &mut Touched,
    ) -> Result<Resolved> {
        let earliest = read_from(TEMPORALITY_CUMULATIVE).min(read_from(0));
        let mut found: BTreeSet<Identity> = BTreeSet::new();
        let mut records = Vec::new();
        for (i, p) in self.vis.metric_parts.iter().enumerate() {
            let (start, ns) = (p.meta.window_start_ns, p.meta.window_ns);
            if !window_meets(start, ns, earliest, to) {
                continue;
            }
            touched.0.push((i, p.reader.reads()));
            for e in p.reader.find(sel.name)? {
                let lo = read_from(e.temporality);
                if !sel.matches(&e.name, e.kind, e.temporality, e.monotonic, &e.unit)
                    || !window_meets(start, ns, lo, to)
                {
                    continue;
                }
                found.insert(identity_of(&e));
                if meets(e.min_time_ns, e.max_time_ns, lo, to) {
                    records.push((i, e));
                }
            }
        }
        for c in buf {
            for row in 0..c.len() {
                let r = c.record(row);
                if sel.matches(r.name, r.kind, r.temporality, r.monotonic, r.unit)
                    && in_window_meeting(r.time_ns, read_from(r.temporality), to)
                    && !found.iter().any(|id| is_stream(&r, id))
                {
                    found.insert((
                        r.name.to_string(),
                        r.kind,
                        r.temporality,
                        r.monotonic,
                        r.unit.to_string(),
                    ));
                }
            }
        }
        if found.len() > 1 {
            return Err(ambiguous(sel.name, &found));
        }
        let Some(identity) = found.pop_first() else {
            return Err(Error::not_found(format!(
                "no metric stream named `{}` in range",
                sel.name
            )));
        };
        records.retain(|(_, e)| identity_of(e) == identity);
        Ok(Resolved { identity, records })
    }

    /// The streams that resolve over `(from_ns, to_ns]` as in
    /// [`resolve`](Self::resolve) (an entry in a part whose window meets the
    /// range, or a buffered point in a window that meets it) and have a name
    /// after `after`, in stream order, with all the streams of each name, for
    /// at most `limit` names. A caller that asks for one name more learns
    /// whether more follow. Besides the answer it holds the streams of at
    /// most `2 * limit` names at a time, whatever the number of parts.
    pub fn list_metrics(
        &self,
        from_ns: i64,
        to_ns: i64,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StreamInfo>> {
        let mut found: BTreeMap<Identity, (u64, u64)> = BTreeMap::new();
        for p in self.vis.metric_parts.iter() {
            if !window_meets(p.meta.window_start_ns, p.meta.window_ns, from_ns, to_ns) {
                continue;
            }
            // A part's streams after its first `limit` names cannot be on the
            // page.
            let mut names = 0;
            let mut last_name: Option<String> = None;
            p.reader.streams(after, &mut |e| {
                if last_name.as_deref() != Some(e.name.as_str()) {
                    if names == limit {
                        return Ok(false);
                    }
                    names += 1;
                    last_name = Some(e.name.clone());
                }
                let v = found.entry(identity_of(&e)).or_default();
                v.0 += e.points;
                v.1 = v.1.max(e.series);
                Ok(true)
            })?;
            // Nor can those of the others, so what is held does not grow
            // with the number of parts.
            keep_names(&mut found, limit);
        }
        let buf = self.metric_buffer()?;
        type Borrowed<'b> = (&'b str, u8, u8, bool, &'b str);
        let mut buffered: HashMap<Borrowed<'_>, (u64, HashSet<[u8; 16]>)> = HashMap::new();
        for c in &buf {
            for row in 0..c.len() {
                let r = c.record(row);
                if in_window_meeting(r.time_ns, from_ns, to_ns) && after.is_none_or(|a| r.name > a)
                {
                    let v = buffered
                        .entry((r.name, r.kind, r.temporality, r.monotonic, r.unit))
                        .or_default();
                    v.0 += 1;
                    v.1.insert(r.series_id);
                }
            }
        }
        for ((name, kind, temporality, monotonic, unit), (points, series)) in buffered {
            let v = found
                .entry((
                    name.to_string(),
                    kind,
                    temporality,
                    monotonic,
                    unit.to_string(),
                ))
                .or_default();
            v.0 += points;
            v.1 = v.1.max(series.len() as u64);
        }
        keep_names(&mut found, limit);
        Ok(found
            .into_iter()
            .map(
                |((name, kind, temporality, monotonic, unit), (points, series_max))| StreamInfo {
                    name,
                    kind,
                    temporality,
                    monotonic,
                    unit,
                    points,
                    series_max,
                },
            )
            .collect())
    }

    /// The part inputs of a read of the whole range, with every record.
    fn part_inputs(&self, r: &Resolved) -> Vec<PartInput> {
        r.records
            .iter()
            .map(|(i, e)| PartInput::new(Arc::clone(&self.vis.metric_parts[*i]), e.clone()))
            .collect()
    }

    /// The series of a stream with a row in a part whose record of the
    /// stream meets `(from, to]`, or a buffered point in it, that pass the
    /// filter, by series id ascending, each once, after `after`. The page
    /// holds at most `limit` series and stops after the series that takes the
    /// bytes of its items past `max_bytes`.
    pub fn metric_series(&self, q: &SeriesQuery<'_>) -> Result<SeriesPage> {
        let buf = self.metric_buffer()?;
        let r = self.resolve(
            &q.stream,
            q.to_ns,
            &|_| q.from_ns,
            &buf,
            &mut Touched::default(),
        )?;
        let mut keys = Vec::new();
        buffered(&buf, &r.identity, q.from_ns, q.to_ns, &mut |k| keys.push(k));
        keys.sort_unstable_by_key(|k| (k.series, k.time_ns, k.batch, k.row));
        keys.dedup_by_key(|k| k.series);
        let mut merge = Merge::new(self.part_inputs(&r), &buf, &keys, Proj::Exemplars);
        let mut page = SeriesPage::default();
        let mut bytes = 0;
        while let Some(id) = merge.next_series()? {
            if q.after.is_some_and(|a| id <= a) {
                merge.skip();
                continue;
            }
            let view = merge.view(id)?;
            if !(q.filter)(&view) {
                merge.skip();
                continue;
            }
            if page.series.len() >= q.limit || bytes > q.max_bytes {
                page.next = page.series.last().map(|s| s.series_id);
                break;
            }
            let item = SeriesItem::of(&view);
            bytes += item.bytes();
            page.series.push(item);
            merge.skip();
        }
        Ok(page)
    }

    /// Whether the stream `stream` means has a point with a time in
    /// `(from_ns, to_ns]`, in a part or in the buffer, whatever any filter
    /// would leave. It stops at the first such point. A stream that does not
    /// resolve (no stream of that name in range, or more than one) is the
    /// error [`metric_series`](Self::metric_series) gives. A part lists the
    /// series of a record that meets the range even when none of its points
    /// is in it, so this reads the time of the points: for each series of the
    /// stream, the times up to the first one in range, or up to `to_ns` when
    /// there is none. Nothing but the time column is read.
    pub fn metric_has_point(
        &self,
        stream: &StreamSel<'_>,
        from_ns: i64,
        to_ns: i64,
    ) -> Result<bool> {
        let buf = self.metric_buffer()?;
        let r = self.resolve(stream, to_ns, &|_| from_ns, &buf, &mut Touched::default())?;
        let mut keys = Vec::new();
        buffered(&buf, &r.identity, from_ns, to_ns, &mut |k| keys.push(k));
        keys.sort_unstable_by_key(|k| (k.series, k.time_ns, k.batch, k.row));
        let mut merge = Merge::new(self.part_inputs(&r), &buf, &keys, Proj::Time);
        while merge.next_series()?.is_some() {
            let mut st = merge.walk_start(false)?;
            loop {
                match merge.walk_step(&mut st, from_ns, to_ns)? {
                    Step::Point(..) => return Ok(true),
                    Step::Skipped => {}
                    Step::Done => break,
                }
            }
            merge.skip();
        }
        Ok(false)
    }

    /// The exemplars of the kept, unflagged points of a stream with a time in
    /// `(from, to]`, of the series that pass the filter, by series id, then
    /// point time, then stored order. Stops at `limit` exemplars or after the
    /// one that takes their bytes past `max_bytes`.
    pub fn metric_exemplars(&self, q: &ExemplarQuery<'_>) -> Result<ExemplarPage> {
        let buf = self.metric_buffer()?;
        let r = self.resolve(
            &q.stream,
            q.to_ns,
            &|_| q.from_ns,
            &buf,
            &mut Touched::default(),
        )?;
        let mut keys = Vec::new();
        buffered(&buf, &r.identity, q.from_ns, q.to_ns, &mut |k| keys.push(k));
        keys.sort_unstable_by_key(|k| (k.series, k.time_ns, k.batch, k.row));
        let mut merge = Merge::new(self.part_inputs(&r), &buf, &keys, Proj::Exemplars);
        let mut page = ExemplarPage::default();
        let mut bytes = 0;
        while let Some(id) = merge.next_series()? {
            if !(q.filter)(&merge.view(id)?) {
                merge.skip();
                continue;
            }
            let (_, done) = merge.walk(q.from_ns, q.to_ns, &mut |p| {
                if p.flags & NO_RECORDED_VALUE != 0 {
                    return Ok(true);
                }
                let mut rest = p.exemplars.unwrap_or_default();
                while !rest.is_empty() {
                    if page.exemplars.len() >= q.limit || bytes > q.max_bytes {
                        page.truncated = true;
                        return Ok(false);
                    }
                    let (message, after) = match read_varint(rest)
                        .and_then(|(len, n)| Some((usize::try_from(len).ok()?, n)))
                    {
                        Some((len, n)) if len <= rest.len() - n => {
                            (&rest[n..n + len], &rest[n + len..])
                        }
                        _ => (rest, &rest[rest.len()..]),
                    };
                    bytes += message.len();
                    page.exemplars.push(ExemplarItem {
                        series_id: id,
                        point_time_ns: p.time_ns,
                        bytes: message.to_vec(),
                    });
                    rest = after;
                }
                Ok(true)
            })?;
            if !done {
                break;
            }
        }
        Ok(page)
    }

    /// One value per (group, bucket) of a stream: the reads of section 4.2
    /// of the read specification, with the arithmetic of
    /// [`metric_math`](crate::metric_math).
    pub fn metric_query(&self, q: &mut MetricQuery<'_>) -> Result<MetricAnswer> {
        let grid = Grid::new(q.from_ns, q.to_ns, q.step_ns).map_err(grid_error)?;
        let buf = self.metric_buffer()?;
        let mut touched = Touched::default();
        let (func, from, step) = (q.func, q.from_ns, q.step_ns);
        let r = self.resolve(
            &q.stream,
            q.to_ns,
            &|temporality| read_from(temporality, func, from, step),
            &buf,
            &mut touched,
        )?;
        let (kind, temporality, monotonic) = (r.identity.1, r.identity.2, r.identity.3);
        let stream = Stream {
            kind,
            temporality,
            monotonic,
        };
        let plan = Plan::new(stream, q.func, grid).map_err(Error::invalid_argument)?;
        let (lo, hi) = (plan.read_from(), q.to_ns);

        // The buffered points are counted before their keys are made, so the
        // keys never take more than the budget.
        let mut n = 0usize;
        buffered(&buf, &r.identity, lo, hi, &mut |_| n += 1);
        let mut used = n * size_of::<BufKey>();
        if used > q.state_bytes {
            return Err(over_budget(q.state_bytes));
        }
        let mut keys = Vec::with_capacity(n);
        buffered(&buf, &r.identity, lo, hi, &mut |k| keys.push(k));
        let records: Vec<&(usize, StreamEntry)> = r
            .records
            .iter()
            .filter(|(_, e)| meets(e.min_time_ns, e.max_time_ns, lo, hi))
            .collect();

        // The clusters: the windows of the parts and of the buffered points,
        // joined where they overlap, in time order.
        let parts = &self.vis.metric_parts;
        let mut windows: Vec<(i64, i64)> = records
            .iter()
            .map(|(i, _)| (parts[*i].meta.window_start_ns, parts[*i].meta.window_ns))
            .chain(keys.iter().map(|k| (k.window, METRIC_WINDOW_NS)))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        windows.sort_unstable();
        let mut clusters: Vec<(i64, i128)> = Vec::new();
        for (start, ns) in windows {
            let end = i128::from(start) + i128::from(ns);
            match clusters.last_mut() {
                Some(c) if i128::from(start) < c.1 => c.1 = c.1.max(end),
                _ => clusters.push((start, end)),
            }
        }
        let cluster_of = |t: i64| clusters[clusters.partition_point(|c| c.0 <= t) - 1].0;
        for k in &mut keys {
            k.window = cluster_of(k.time_ns);
        }
        keys.sort_unstable_by_key(|k| (k.window, k.series, k.time_ns, k.batch, k.row));

        let mut carry: BTreeMap<[u8; 16], Carry> = BTreeMap::new();
        let mut cells: Vec<Option<GroupCells>> = Vec::new();
        let mut series: Vec<u64> = Vec::new();
        let mut listed = 0u32;
        let mut scratch = Scratch::default();
        let mut points_read = 0u64;
        let budget = q.state_bytes;
        let mut key_at = 0;
        for &(start, _) in &clusters {
            let key_end = key_at + keys[key_at..].partition_point(|k| k.window == start);
            let inputs: Vec<PartInput> = records
                .iter()
                .filter(|(i, _)| cluster_of(parts[*i].meta.window_start_ns) == start)
                .map(|(i, e)| PartInput::new(Arc::clone(&parts[*i]), e.clone()))
                .collect();
            let mut merge = Merge::new(inputs, &buf, &keys[key_at..key_end], Proj::for_kind(kind));
            key_at = key_end;
            while let Some(id) = merge.next_series()? {
                let group = match carry.get(&id) {
                    Some(c) => c.group,
                    None => match (q.group_of)(&merge.view(id)?)? {
                        Some(g) => g,
                        None => {
                            merge.skip();
                            continue;
                        }
                    },
                };
                let g = group as usize;
                if g >= cells.len() {
                    used += (g + 1 - cells.len()) * GROUP_SLOT_BYTES;
                    if used > q.state_bytes {
                        return Err(over_budget(q.state_bytes));
                    }
                    cells.resize_with(g + 1, || None);
                    series.resize(g + 1, 0);
                }
                let c = carry.entry(id).or_insert_with(|| {
                    used += CARRY_BYTES;
                    Carry {
                        group,
                        state: SeriesState::default(),
                    }
                });
                let was_listed = cells[g].is_some();
                // The budget is checked after every point, so one series
                // cannot grow the state far past it before it is looked at.
                let (read, _) = merge.walk(lo, hi, &mut |p| {
                    let (first, grown) =
                        c.state.push_measured(&plan, &mut cells[g], &mut scratch, p);
                    if first {
                        series[g] += 1;
                    }
                    used = used.saturating_add_signed(grown);
                    if used > budget {
                        return Err(over_budget(budget));
                    }
                    Ok(true)
                })?;
                points_read += read;
                if !was_listed && cells[g].is_some() {
                    listed += 1;
                    if listed > q.max_groups {
                        return Err(Error::invalid_argument(format!(
                            "more than {} groups; add filters or group by fewer keys",
                            q.max_groups
                        )));
                    }
                }
                if used > q.state_bytes {
                    return Err(over_budget(q.state_bytes));
                }
            }
        }
        for c in carry.values_mut() {
            c.state.finish(&mut cells[c.group as usize]);
        }
        let mut answer = MetricAnswer {
            stream: r.entry(),
            groups: listed,
            group_ids: Vec::new(),
            cells: Vec::with_capacity(listed as usize * plan.grid().buckets()),
            series: Vec::new(),
            incompatible: Vec::new(),
            points_read,
            reads: MetricReadStats::default(),
        };
        for (g, cell) in cells.iter().enumerate() {
            if let Some(cell) = cell {
                answer.group_ids.push(g as u32);
                answer.series.push(series[g]);
                answer
                    .incompatible
                    .push(cell.finish(&plan, &mut answer.cells));
            }
        }
        answer.reads = touched.stats(parts);
        Ok(answer)
    }
}

/// A protobuf varint at the start of `b`: its value and its length.
fn read_varint(b: &[u8]) -> Option<(u64, usize)> {
    let mut v = 0u64;
    for (i, &byte) in b.iter().enumerate().take(10) {
        v |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Some((v, i + 1));
        }
    }
    None
}
