//! The two profile queries, over the profile parts and the buffer of one
//! snapshot: the list of sample types and the flame graph.
//!
//! Both select rows by `time_ns` in `(from, to]`. With a trace filter a row
//! matches when its collection interval `[profile_start_ns, time_ns]`
//! overlaps that range, and the trace and span ids do the exact selection.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map};
use std::fmt;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt32Type};
use arrow_array::{Array, RecordBatch};
use nwdb_core::{
    Error, Frame, ProfileColumns, SpanId, TraceId, col, frame_key, frame_label, value_is_additive,
};
use nwdb_segment::{
    PROFILE_LABEL_COLUMNS, ProfileEntry, ProfilePartReader, ServiceFilter, profile_col,
    profile_frame_at,
};

use twox_hash::XxHash3_128;

use crate::query::Snapshot;
use crate::scan::ScanLimits;

/// Nodes a flame graph keeps when the caller does not say.
pub const PROFILE_DEFAULT_NODES: usize = 8_192;
/// The most nodes a flame graph keeps.
pub const PROFILE_MAX_NODES: usize = 65_536;

/// Sample rows read between two looks at the stop flag and the deadline.
const CHUNK_ROWS: u64 = 65_536;
/// Stacks, and frames, resolved in one read.
const RESOLVE_ROWS: usize = 4_096;

/// What the walk holds for a tree node: the node, its entry in the map of
/// children and its places in the lists that order and emit the reply.
const NODE_BYTES: usize = 200;
/// What it holds for a distinct frame key, beside its label.
const KEY_BYTES: usize = 160;
/// For each distinct stack of the source being read and its sum.
const SUM_BYTES: usize = 112;
/// For each distinct time of the selection.
const TIME_BYTES: usize = 24;
/// For each entry of the list of sample types, beside its names, and each
/// period of a choice.
const ENTRY_BYTES: usize = 192;
/// For each frame row number of a part and the number of its key.
const FRAME_BYTES: usize = 24;
/// Stacks added to the tree between two looks at the stop flag.
const STOP_EVERY: usize = 64;
/// Nodes folded between two looks at the stop flag.
const FOLD_EVERY: usize = 4_096;
/// The most choices the error of a mixed selection lists.
const MAX_CHOICES: usize = 100;

/// The bounds of one query. `scan.stop` and `scan.state_bytes` are as for a
/// scan; past `deadline` the query fails.
#[derive(Clone)]
pub struct ProfileLimits {
    /// The stop flag and the most bytes of state.
    pub scan: ScanLimits,
    /// When the query gives up.
    pub deadline: Option<Instant>,
    chunk_rows: u64,
    on_chunk: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl ProfileLimits {
    /// Limits of a query.
    pub fn new(scan: ScanLimits, deadline: Option<Instant>) -> Self {
        Self {
            scan,
            deadline,
            chunk_rows: CHUNK_ROWS,
            on_chunk: None,
        }
    }

    /// For tests: rows between two checks, and a call after each chunk of
    /// samples is read.
    #[doc(hidden)]
    pub fn with_chunks(mut self, rows: u64, on_chunk: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.chunk_rows = rows.max(1);
        self.on_chunk = Some(on_chunk);
        self
    }

    fn check(&self) -> Result<(), ProfileError> {
        if self.scan.stop.load(Ordering::SeqCst) {
            return Err(ProfileError::Stopped);
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(ProfileError::Deadline);
        }
        Ok(())
    }

    fn check_state(&self, bytes: usize) -> Result<(), ProfileError> {
        if bytes > self.scan.state_bytes {
            return Err(ProfileError::StateLimit {
                limit: self.scan.state_bytes,
            });
        }
        Ok(())
    }

    fn chunk_read(&self) {
        if let Some(f) = &self.on_chunk {
            f();
        }
    }
}

/// One combination of unit and period that a selection holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileChoice {
    /// Unit of the sample type.
    pub unit: String,
    /// Period type name.
    pub period_type: String,
    /// Period type unit.
    pub period_unit: String,
    /// The period, `None` if the rows of this combination hold several and the
    /// unit does not depend on it.
    pub period: Option<i64>,
}

/// Why a profile query has no answer. There is never a partial one.
#[derive(Debug)]
pub enum ProfileError {
    /// The selection holds values that cannot be added: more than one unit or
    /// period type, or more than one period of a count.
    Choices {
        /// The first 100 combinations.
        choices: Vec<ProfileChoice>,
        /// How many more there are.
        more: u64,
    },
    /// The type is a snapshot, the selection holds more than one time and the
    /// caller did not ask for a sum.
    NotAdditive {
        /// Sample type name.
        sample_type: String,
        /// Sample type unit.
        unit: String,
    },
    /// A span id without a trace id.
    SpanWithoutTrace,
    /// A total does not fit 64 bits.
    TotalTooLarge,
    /// The stop flag was set.
    Stopped,
    /// The deadline passed.
    Deadline,
    /// The query needs more state than it may hold.
    StateLimit {
        /// The limit in bytes.
        limit: usize,
    },
    /// A part or a buffered batch could not be read.
    Read(Error),
}

impl fmt::Display for ProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Choices { choices, more } => {
                write!(f, "the values cannot be added together; choose one of")?;
                for c in choices {
                    write!(
                        f,
                        " (unit={}, period_type={}, period_unit={}",
                        c.unit, c.period_type, c.period_unit
                    )?;
                    if let Some(p) = c.period {
                        write!(f, ", period={p}")?;
                    }
                    write!(f, ")")?;
                }
                if *more > 0 {
                    write!(f, " and {more} more")?;
                }
                Ok(())
            }
            Self::NotAdditive { sample_type, unit } => write!(
                f,
                "{sample_type} in {unit} is a snapshot: adding the snapshots of several times \
                 counts the same thing again; narrow the range to one time or ask for agg=sum"
            ),
            Self::SpanWithoutTrace => write!(f, "span_id needs trace_id"),
            Self::TotalTooLarge => write!(f, "a total does not fit 64 bits; narrow the range"),
            Self::Stopped => write!(f, "the query was stopped"),
            Self::Deadline => write!(f, "the query took too long; narrow the range"),
            Self::StateLimit { limit } => write!(
                f,
                "the query needs more than {limit} bytes of state; narrow the range"
            ),
            Self::Read(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for ProfileError {}

impl From<Error> for ProfileError {
    fn from(e: Error) -> Self {
        Self::Read(e)
    }
}

/// What [`Snapshot::profile_types`] selects.
#[derive(Clone, Debug, Default)]
pub struct ProfileTypesQuery {
    /// Start of the range, exclusive.
    pub from_ns: i64,
    /// End of the range, inclusive.
    pub to_ns: i64,
    /// Only this service.
    pub service: Option<String>,
    /// Only samples taken in this trace.
    pub trace_id: Option<TraceId>,
    /// Only samples taken in this span; needs `trace_id`.
    pub span_id: Option<SpanId>,
}

/// One entry of the list of sample types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileType {
    /// Service name. Rows with equal names share it, here and below.
    pub service: Option<Arc<str>>,
    /// Sample type name.
    pub sample_type: Arc<str>,
    /// Sample type unit.
    pub unit: Arc<str>,
    /// Period type name.
    pub period_type: Arc<str>,
    /// Period type unit.
    pub period_unit: Arc<str>,
    /// Events between two samples.
    pub period: i64,
    /// Samples selected.
    pub rows: u64,
    /// Smallest `time_ns`.
    pub first_ns: i64,
    /// Largest `time_ns`.
    pub last_ns: i64,
    /// Longest collection of a selected sample's profile.
    pub largest_duration_ns: i64,
    /// Whether values may be added over time.
    pub additive: bool,
    /// The sum of the values, only for an additive type; `None` also when
    /// it does not fit 64 bits.
    pub sum: Option<i64>,
}

/// What [`Snapshot::flamegraph`] selects and how it answers.
#[derive(Clone, Debug, Default)]
pub struct FlameQuery {
    /// Start of the range, exclusive.
    pub from_ns: i64,
    /// End of the range, inclusive.
    pub to_ns: i64,
    /// Sample type name.
    pub sample_type: String,
    /// Only this unit.
    pub unit: Option<String>,
    /// Only this period type.
    pub period_type: Option<String>,
    /// Only this period unit.
    pub period_unit: Option<String>,
    /// Only this period.
    pub period: Option<i64>,
    /// Only this service.
    pub service: Option<String>,
    /// Only samples taken in this trace.
    pub trace_id: Option<TraceId>,
    /// Only samples taken in this span; needs `trace_id`.
    pub span_id: Option<SpanId>,
    /// Add snapshots of several times (`agg=sum`).
    pub sum: bool,
    /// Nodes to keep, by default [`PROFILE_DEFAULT_NODES`]; clamped to
    /// `1..=PROFILE_MAX_NODES`.
    pub max_nodes: Option<usize>,
}

/// A node of a flame graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlameNode {
    /// Index of the parent, -1 for the root.
    pub parent: i32,
    /// Index into the names.
    pub name: u32,
    /// Value of the node and everything under it.
    pub total: i64,
    /// Value of the stacks that end here.
    pub self_value: i64,
}

/// A flame graph. Nodes are listed parents before children, the root first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlameGraph {
    /// The names the nodes use.
    pub names: Vec<String>,
    /// The tree.
    pub nodes: Vec<FlameNode>,
    /// The value of the root.
    pub total: i64,
    /// Unit of the values, `None` if nothing was selected.
    pub unit: Option<String>,
    /// Period type name, `None` if nothing was selected.
    pub period_type: Option<String>,
    /// Period type unit, `None` if nothing was selected.
    pub period_unit: Option<String>,
    /// The period, `None` if there are several or nothing was selected.
    pub period: Option<i64>,
    /// Samples selected, those with a negative value included.
    pub rows: u64,
    /// Observations of those samples.
    pub observations: u64,
    /// Distinct `time_ns` of those samples.
    pub profile_times: u64,
    /// `"sum"`, or `"snapshot"` for a type that is not additive, shown at one
    /// time.
    pub aggregation: &'static str,
    /// Longest collection of a selected sample's profile.
    pub largest_duration_ns: i64,
    /// The range asked for.
    pub from_ns: i64,
    /// The range asked for.
    pub to_ns: i64,
    /// Samples left out of the tree because their value is negative.
    pub negative_rows: u64,
    /// The sum of their values.
    pub negative_total: i64,
    /// With a span filter: the total of the whole trace under the same
    /// filters, over its samples of the span's unit, period type and, for a
    /// count, period (of the trace's one such kind when the span has no
    /// sample). `None` without a span filter, when the trace holds several
    /// kinds and the span none, and when the type is a snapshot, no sum was
    /// asked for and the trace holds more than one time.
    pub trace_total: Option<i64>,
}

/// The rows a query is about, without the sample type.
struct Selection<'q> {
    from: i64,
    to: i64,
    service: Option<&'q str>,
    trace: Option<TraceId>,
    span: Option<SpanId>,
}

impl Selection<'_> {
    /// Whether a directory entry may hold a selected row.
    fn meets(&self, e: &ProfileEntry) -> bool {
        let first = if self.trace.is_some() {
            e.min_start_ns
        } else {
            e.min_time_ns
        };
        self.from < self.to
            && self
                .service
                .is_none_or(|s| e.service_name.as_deref() == Some(s))
            && e.max_time_ns > self.from
            && first <= self.to
    }

    /// Whether every row of the entry is selected, so that the directory
    /// answers for them.
    fn holds(&self, e: &ProfileEntry) -> bool {
        self.trace.is_none() && e.min_time_ns > self.from && e.max_time_ns <= self.to
    }

    /// Whether this row and every later one of its run are after the range.
    /// The rows of a run ascend by time; with a trace filter a later row may
    /// still have started inside.
    fn past(&self, time_ns: i64) -> bool {
        self.trace.is_none() && time_ns > self.to
    }

    fn time(&self, time_ns: i64, start_ns: i64) -> bool {
        let first = if self.trace.is_some() {
            start_ns
        } else {
            time_ns
        };
        self.from < self.to && time_ns > self.from && first <= self.to
    }
}

/// The columns a query reads of rows that the directory cannot answer for.
struct PartRows<'a> {
    batch: &'a RecordBatch,
}

impl PartRows<'_> {
    fn int(&self, name: &str, row: usize) -> i64 {
        self.batch
            .column_by_name(name)
            .map_or(0, |c| c.as_primitive::<Int64Type>().value(row))
    }

    fn id(&self, name: &str, row: usize) -> Option<&[u8]> {
        let c = self.batch.column_by_name(name)?.as_fixed_size_binary();
        c.is_valid(row).then(|| c.value(row))
    }

    /// Whether the row was taken in the trace, and whether also in the span.
    fn link(&self, sel: &Selection<'_>, row: usize) -> (bool, bool) {
        let in_trace = sel
            .trace
            .is_none_or(|t| self.id(col::TRACE_ID, row) == Some(&t.0[..]));
        let in_span = in_trace
            && sel
                .span
                .is_none_or(|s| self.id(col::SPAN_ID, row) == Some(&s.0[..]));
        (in_trace, in_span)
    }
}

fn buffer_link(cols: &ProfileColumns<'_>, sel: &Selection<'_>, row: usize) -> (bool, bool) {
    if sel.trace.is_none() {
        return (true, true);
    }
    let link = cols.link(row).unwrap_or_default();
    let in_trace = link.trace_id == sel.trace;
    let in_span = in_trace && sel.span.is_none_or(|s| link.span_id == Some(s));
    (in_trace, in_span)
}

/// The number of observations of a row with lists of these lengths.
fn observations(values: usize, timestamps: usize) -> u64 {
    if timestamps == 0 {
        values as u64
    } else {
        timestamps as u64
    }
}

/// The directory blocks a query of this service has to read.
fn filter(service: Option<&str>) -> ServiceFilter<'_> {
    service.map_or(ServiceFilter::All, ServiceFilter::Named)
}

/// The sample rows of a range of a part, in chunks, with a check before each.
fn chunks<'a>(
    reader: &'a ProfilePartReader,
    e: &ProfileEntry,
    projection: &'a [&'a str],
    limits: &'a ProfileLimits,
) -> impl Iterator<Item = Result<Vec<RecordBatch>, ProfileError>> + 'a {
    let rows = e.first_row..e.first_row + e.rows;
    let mut inner = reader.sample_chunks(rows, limits.chunk_rows, Some(projection));
    std::iter::from_fn(move || {
        if let Err(e) = limits.check() {
            return Some(Err(e));
        }
        let chunk = inner.next()?;
        limits.chunk_read();
        Some(chunk.map_err(ProfileError::Read))
    })
}

/// Service, sample type, unit, period type, period unit, period.
type TypeKey = (
    Option<Arc<str>>,
    Arc<str>,
    Arc<str>,
    Arc<str>,
    Arc<str>,
    i64,
);

/// What a row of the reply takes, with its texts counted at every row that
/// shows them: whoever writes the rows out writes each of them.
fn entry_bytes(k: &TypeKey) -> usize {
    let text = k.0.as_deref().map_or(0, str::len) + k.1.len() + k.2.len() + k.3.len() + k.4.len();
    ENTRY_BYTES + 2 * text
}

/// The texts of a query, each held once.
#[derive(Default)]
struct Names(HashSet<Arc<str>>);

impl Names {
    fn get(&mut self, text: &str) -> Arc<str> {
        if let Some(name) = self.0.get(text) {
            return Arc::clone(name);
        }
        let name: Arc<str> = text.into();
        self.0.insert(Arc::clone(&name));
        name
    }
}

/// The rows of a reply while they are gathered.
#[derive(Default)]
struct Types {
    names: Names,
    rows: BTreeMap<TypeKey, TypeSums>,
    /// What the rows and their names take, here and in the reply.
    held: usize,
}

impl Types {
    fn add(
        &mut self,
        key: TypeKey,
        sums: TypeSums,
        limits: &ProfileLimits,
    ) -> Result<(), ProfileError> {
        if let Some(row) = self.rows.get_mut(&key) {
            row.merge(sums);
            return Ok(());
        }
        self.held += entry_bytes(&key);
        limits.check_state(self.held)?;
        let (service, sample_type, unit, period_type, period_unit, period) = key;
        let names = &mut self.names;
        let key = (
            service.map(|s| names.get(&s)),
            names.get(&sample_type),
            names.get(&unit),
            names.get(&period_type),
            names.get(&period_unit),
            period,
        );
        self.rows.insert(key, sums);
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct TypeSums {
    rows: u64,
    first: i64,
    last: i64,
    duration: i64,
    sum: i128,
}

impl Default for TypeSums {
    fn default() -> Self {
        Self {
            rows: 0,
            first: i64::MAX,
            last: i64::MIN,
            duration: 0,
            sum: 0,
        }
    }
}

impl TypeSums {
    fn add(&mut self, rows: u64, first: i64, last: i64, duration: i64, sum: i128) {
        self.rows += rows;
        self.first = self.first.min(first);
        self.last = self.last.max(last);
        self.duration = self.duration.max(duration);
        self.sum = self.sum.saturating_add(sum);
    }

    fn merge(&mut self, o: Self) {
        self.add(o.rows, o.first, o.last, o.duration, o.sum);
    }
}

/// What a flame graph gathers about the selected rows, beside the tree.
#[derive(Default)]
struct Totals {
    /// The periods of each (unit, period type, period unit).
    choices: BTreeMap<Units, BTreeSet<i64>>,
    periods: usize,
    /// Bytes of the texts of the keys of `choices` and `trace`.
    text: usize,
    /// The trace's rows by (unit, period type, period unit, period of a
    /// count), with a span filter.
    trace: BTreeMap<Kind, TraceKind>,
    /// Their times.
    trace_times: HashSet<i64>,
    times: HashSet<i64>,
    rows: u64,
    observations: u64,
    duration: i64,
    negative_rows: u64,
    negative: i128,
}

/// The trace's rows of one kind.
struct TraceKind {
    total: i128,
    /// The period of the first row, and whether others differ.
    period: i64,
    several: bool,
}

/// Unit, period type and period unit of some rows.
type Units = (Arc<str>, Arc<str>, Arc<str>);

/// Unit, period type, period unit and period of some rows.
type Kind = (Arc<str>, Arc<str>, Arc<str>, i64);

/// The periods tell rows apart only when the value is a count of them.
fn trace_key(k: &Kind) -> Kind {
    let period = if &*k.0 == "count" { k.3 } else { 0 };
    (k.0.clone(), k.1.clone(), k.2.clone(), period)
}

fn text_bytes(k: &Kind) -> usize {
    k.0.len() + k.1.len() + k.2.len()
}

impl Totals {
    fn choose(&mut self, k: &Kind) {
        let periods = match self.choices.entry((k.0.clone(), k.1.clone(), k.2.clone())) {
            btree_map::Entry::Vacant(slot) => {
                self.text += text_bytes(k);
                slot.insert(BTreeSet::new())
            }
            btree_map::Entry::Occupied(slot) => slot.into_mut(),
        };
        self.periods += usize::from(periods.insert(k.3));
    }

    fn bytes(&self) -> usize {
        (self.times.len() + self.trace_times.len()) * TIME_BYTES
            + (self.periods + self.trace.len()) * ENTRY_BYTES
            + self.text
    }

    /// Takes a row of the trace; returns whether it goes into the tree.
    /// `in_span` says that it is selected.
    fn row(&mut self, k: &Kind, in_span: bool, spans: bool, time: i64, value: i64) -> bool {
        if spans {
            self.trace_times.insert(time);
            let kind = match self.trace.entry(trace_key(k)) {
                btree_map::Entry::Vacant(slot) => {
                    self.text += text_bytes(k);
                    slot.insert(TraceKind {
                        total: 0,
                        period: k.3,
                        several: false,
                    })
                }
                btree_map::Entry::Occupied(slot) => slot.into_mut(),
            };
            kind.several |= kind.period != k.3;
            if value >= 0 {
                kind.total += i128::from(value);
            }
        }
        if !in_span {
            return false;
        }
        self.times.insert(time);
        if value < 0 {
            self.negative_rows += 1;
            self.negative += i128::from(value);
            return false;
        }
        true
    }

    /// The combinations of the selected rows, at most [`MAX_CHOICES`] of
    /// them, and how many more there are.
    fn choice_list(&self) -> (Vec<ProfileChoice>, u64) {
        let (mut out, mut more) = (Vec::new(), 0u64);
        for ((unit, ty, per), periods) in &self.choices {
            let mut add = |period| {
                if out.len() < MAX_CHOICES {
                    out.push(ProfileChoice {
                        unit: unit.to_string(),
                        period_type: ty.to_string(),
                        period_unit: per.to_string(),
                        period,
                    });
                } else {
                    more += 1;
                }
            };
            if &**unit == "count" {
                periods.iter().for_each(|&p| add(Some(p)));
            } else {
                add(periods.first().copied().filter(|_| periods.len() == 1));
            }
        }
        (out, more)
    }
}

struct Node {
    parent: u32,
    key: u32,
    total: i128,
    own: i128,
}

/// The merged tree. Node 0 is the root.
struct Tree {
    /// The number of each frame key, by its 128-bit hash: a key holds all the
    /// attributes of a mapping, which may be large.
    keys: HashMap<u128, u32>,
    /// The hash and label of each number.
    hashes: Vec<u128>,
    labels: Vec<String>,
    nodes: Vec<Node>,
    children: HashMap<(u32, u32), u32>,
    bytes: usize,
}

impl Tree {
    fn new() -> Self {
        Self {
            keys: HashMap::new(),
            hashes: Vec::new(),
            labels: Vec::new(),
            nodes: vec![Node {
                parent: 0,
                key: 0,
                total: 0,
                own: 0,
            }],
            children: HashMap::new(),
            bytes: NODE_BYTES,
        }
    }

    /// The number of the frame's key. Frames with equal keys are one node
    /// under one parent.
    fn key(&mut self, frame: &Frame<'_>) -> u32 {
        let key = XxHash3_128::oneshot(&frame_key(frame));
        if let Some(&n) = self.keys.get(&key) {
            return n;
        }
        let label = frame_label(frame);
        self.bytes += KEY_BYTES + label.len();
        let n = self.labels.len() as u32;
        self.labels.push(label);
        self.hashes.push(key);
        self.keys.insert(key, n);
        n
    }

    /// Adds a stack of these keys, root first, with its value.
    fn add(&mut self, path: impl Iterator<Item = u32>, value: i128) {
        let mut at = 0u32;
        self.nodes[0].total += value;
        for key in path {
            let next = self.nodes.len() as u32;
            at = *self
                .children
                .entry((at, key))
                .or_insert_with_key(|&(parent, key)| {
                    self.nodes.push(Node {
                        parent,
                        key,
                        total: 0,
                        own: 0,
                    });
                    self.bytes += NODE_BYTES;
                    next
                });
            self.nodes[at as usize].total += value;
        }
        self.nodes[at as usize].own += value;
    }

    /// The names and nodes of the reply, with at most `max` nodes of the tree
    /// and one `other` node under each kept node that lost children.
    fn fold(
        &self,
        max: usize,
        limits: &ProfileLimits,
    ) -> Result<(Vec<String>, Vec<FlameNode>), ProfileError> {
        let n = self.nodes.len();
        let mut children: Vec<Vec<u32>> = vec![Vec::new(); n];
        for (i, node) in self.nodes.iter().enumerate().skip(1) {
            children[node.parent as usize].push(i as u32);
        }
        let name = |i: u32| {
            let key = self.nodes[i as usize].key;
            &self.labels[key as usize]
        };
        limits.check()?;
        // By name, then by the key's hash: the same order whatever the rows
        // were read from.
        for (at, list) in children.iter_mut().enumerate() {
            if at.is_multiple_of(FOLD_EVERY) {
                limits.check()?;
            }
            list.sort_unstable_by_key(|&i| {
                (name(i), self.hashes[self.nodes[i as usize].key as usize])
            });
        }
        // Parents before children; among nodes of one depth this is the order
        // of their paths.
        let mut order = Vec::with_capacity(n);
        let mut depth = vec![0u32; n];
        let mut pending = vec![0u32];
        while let Some(i) = pending.pop() {
            if order.len().is_multiple_of(FOLD_EVERY) {
                limits.check()?;
            }
            order.push(i);
            for &c in children[i as usize].iter().rev() {
                depth[c as usize] = depth[i as usize] + 1;
                pending.push(c);
            }
        }
        let mut ranked: Vec<(u32, u32)> = order
            .iter()
            .enumerate()
            .map(|(at, &i)| (at as u32, i))
            .collect();
        ranked.sort_unstable_by_key(|&(at, i)| {
            (
                std::cmp::Reverse(self.nodes[i as usize].total),
                depth[i as usize],
                at,
            )
        });
        limits.check()?;
        let mut kept = vec![false; n];
        for &(_, i) in ranked.iter().take(max) {
            kept[i as usize] = true;
        }

        let fit = |v: i128| i64::try_from(v).map_err(|_| ProfileError::TotalTooLarge);
        let mut names = vec!["all".to_string()];
        let mut numbers: HashMap<&str, u32> = HashMap::new();
        let mut other_name = None;
        let mut out: Vec<FlameNode> = Vec::new();
        // The node, where its parent is in `out`; `None` for the `other` node
        // of the parent, with its value.
        let mut pending: Vec<(Option<u32>, i32, i128)> = vec![(Some(0), -1, 0)];
        while let Some((node, parent, other)) = pending.pop() {
            if out.len().is_multiple_of(FOLD_EVERY) {
                limits.check()?;
            }
            let at = out.len() as i32;
            let Some(i) = node else {
                let number = *other_name.get_or_insert_with(|| {
                    names.push("other".to_string());
                    names.len() as u32 - 1
                });
                let value = fit(other)?;
                out.push(FlameNode {
                    parent,
                    name: number,
                    total: value,
                    self_value: value,
                });
                continue;
            };
            let node = &self.nodes[i as usize];
            let number = if i == 0 {
                0
            } else {
                let label = name(i).as_str();
                *numbers.entry(label).or_insert_with(|| {
                    names.push(label.to_string());
                    names.len() as u32 - 1
                })
            };
            out.push(FlameNode {
                parent,
                name: number,
                total: fit(node.total)?,
                self_value: fit(node.own)?,
            });
            let mut dropped = None;
            for &c in &children[i as usize] {
                if !kept[c as usize] {
                    *dropped.get_or_insert(0) += self.nodes[c as usize].total;
                }
            }
            // Pushed first, so that it comes after the kept children.
            if let Some(value) = dropped {
                pending.push((None, at, value));
            }
            for &c in children[i as usize].iter().rev() {
                if kept[c as usize] {
                    pending.push((Some(c), at, 0));
                }
            }
        }
        Ok((names, out))
    }
}

impl Snapshot {
    /// The sample types of the rows that `q` selects, by service, sample type,
    /// unit, period type, period unit and period.
    pub fn profile_types(
        &self,
        q: &ProfileTypesQuery,
        limits: &ProfileLimits,
    ) -> Result<Vec<ProfileType>, ProfileError> {
        if q.span_id.is_some() && q.trace_id.is_none() {
            return Err(ProfileError::SpanWithoutTrace);
        }
        let sel = Selection {
            from: q.from_ns,
            to: q.to_ns,
            service: q.service.as_deref(),
            trace: q.trace_id,
            span: q.span_id,
        };
        let buffers = self.buffered_profile_batches();
        let mut types = Types::default();
        let mut projection = vec![col::TIME_NS, col::VALUE, profile_col::DURATION_NS];
        if sel.trace.is_some() {
            projection.extend([profile_col::PROFILE_START_NS, col::TRACE_ID, col::SPAN_ID]);
        }
        for (_, reader) in self.profile_parts() {
            for (at, e) in reader.entries(filter(sel.service)).enumerate() {
                if at.is_multiple_of(STOP_EVERY) {
                    limits.check()?;
                }
                let e = e?;
                if !sel.meets(&e) {
                    continue;
                }
                let mut sums = TypeSums::default();
                if sel.holds(&e) {
                    sums.add(
                        e.rows,
                        e.min_time_ns,
                        e.max_time_ns,
                        e.max_duration_ns,
                        e.sum,
                    );
                } else {
                    'run: for chunk in chunks(reader, &e, &projection, limits) {
                        for batch in chunk? {
                            let rows = PartRows { batch: &batch };
                            for row in 0..batch.num_rows() {
                                let t = rows.int(col::TIME_NS, row);
                                let start = rows.int(profile_col::PROFILE_START_NS, row);
                                if sel.past(t) {
                                    break 'run;
                                }
                                if !sel.time(t, start) || !rows.link(&sel, row).1 {
                                    continue;
                                }
                                sums.add(
                                    1,
                                    t,
                                    t,
                                    rows.int(profile_col::DURATION_NS, row),
                                    i128::from(rows.int(col::VALUE, row)),
                                );
                            }
                        }
                    }
                }
                if sums.rows > 0 {
                    let key = (
                        e.service_name,
                        e.sample_type,
                        e.sample_unit,
                        e.period_type,
                        e.period_unit,
                        e.period,
                    );
                    types.add(key, sums, limits)?;
                }
            }
        }
        for batch in &buffers {
            limits.check()?;
            let cols = ProfileColumns::try_new(batch)?;
            let records: Vec<_> = (0..cols.profile_count()).map(|k| cols.profile(k)).collect();
            // Borrowed, and no larger than the batch.
            let mut found = BTreeMap::new();
            for row in 0..cols.len() {
                if (row as u64).is_multiple_of(limits.chunk_rows) {
                    limits.check()?;
                }
                let p = &records[cols.profile_key(row)];
                let service = cols.origin(row).service_name;
                let t = cols.time_ns(row);
                if sel.service.is_some_and(|s| service != Some(s))
                    || !sel.time(t, p.profile_start_ns)
                    || !buffer_link(&cols, &sel, row).1
                {
                    continue;
                }
                let key = (
                    service,
                    p.sample_type,
                    p.sample_unit,
                    p.period_type,
                    p.period_unit,
                    p.period,
                );
                found.entry(key).or_insert_with(TypeSums::default).add(
                    1,
                    t,
                    t,
                    p.duration_ns,
                    i128::from(cols.value(row)),
                );
            }
            for ((service, sample_type, unit, period_type, period_unit, period), sums) in found {
                let names = &mut types.names;
                let key = (
                    service.map(|s| names.get(s)),
                    names.get(sample_type),
                    names.get(unit),
                    names.get(period_type),
                    names.get(period_unit),
                    period,
                );
                types.add(key, sums, limits)?;
            }
        }
        Ok(types
            .rows
            .into_iter()
            .map(
                |((service, sample_type, unit, period_type, period_unit, period), s)| {
                    let additive = value_is_additive(&sample_type, &unit);
                    ProfileType {
                        service,
                        sample_type,
                        unit,
                        period_type,
                        period_unit,
                        period,
                        rows: s.rows,
                        first_ns: s.first,
                        last_ns: s.last,
                        largest_duration_ns: s.duration,
                        additive,
                        sum: i64::try_from(s.sum).ok().filter(|_| additive),
                    }
                },
            )
            .collect())
    }

    /// The flame graph of the rows that `q` selects.
    pub fn flamegraph(
        &self,
        q: &FlameQuery,
        limits: &ProfileLimits,
    ) -> Result<FlameGraph, ProfileError> {
        if q.span_id.is_some() && q.trace_id.is_none() {
            return Err(ProfileError::SpanWithoutTrace);
        }
        limits.check()?;
        let sel = Selection {
            from: q.from_ns,
            to: q.to_ns,
            service: q.service.as_deref(),
            trace: q.trace_id,
            span: q.span_id,
        };
        let wanted = |ty: &str, unit: &str, per_ty: &str, per_unit: &str, period: i64| {
            ty == q.sample_type
                && q.unit.as_deref().is_none_or(|v| v == unit)
                && q.period_type.as_deref().is_none_or(|v| v == per_ty)
                && q.period_unit.as_deref().is_none_or(|v| v == per_unit)
                && q.period.is_none_or(|v| v == period)
        };
        let buffers = self.buffered_profile_batches();
        let mut totals = Totals::default();
        let mut tree = Tree::new();
        for (_, reader) in self.profile_parts() {
            let sums = part_sums(reader, &sel, &wanted, &mut totals, &tree, limits)?;
            resolve_part(reader, sums, &mut tree, &totals, limits)?;
        }
        for batch in &buffers {
            limits.check()?;
            let cols = ProfileColumns::try_new(batch)?;
            let records: Vec<_> = (0..cols.profile_count()).map(|k| cols.profile(k)).collect();
            let mut sums: HashMap<usize, i128> = HashMap::new();
            // The kind of each record that a row of it has asked for.
            let mut names = Names::default();
            let mut kinds: Vec<Option<Kind>> = vec![None; records.len()];
            for row in 0..cols.len() {
                if (row as u64).is_multiple_of(limits.chunk_rows) {
                    limits.check()?;
                    limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
                }
                let p = &records[cols.profile_key(row)];
                let t = cols.time_ns(row);
                if !wanted(
                    p.sample_type,
                    p.sample_unit,
                    p.period_type,
                    p.period_unit,
                    p.period,
                ) || sel
                    .service
                    .is_some_and(|s| cols.origin(row).service_name != Some(s))
                    || !sel.time(t, p.profile_start_ns)
                {
                    continue;
                }
                let (in_trace, in_span) = buffer_link(&cols, &sel, row);
                if !in_trace {
                    continue;
                }
                let kind = kinds[cols.profile_key(row)].get_or_insert_with(|| {
                    (
                        names.get(p.sample_unit),
                        names.get(p.period_type),
                        names.get(p.period_unit),
                        p.period,
                    )
                });
                let value = cols.value(row);
                if in_span {
                    totals.choose(kind);
                    totals.rows += 1;
                    totals.observations +=
                        observations(cols.values(row).len(), cols.timestamps(row).len());
                    totals.duration = totals.duration.max(p.duration_ns);
                }
                if totals.row(kind, in_span, sel.span.is_some(), t, value) {
                    *sums.entry(cols.stack_key(row)).or_default() += i128::from(value);
                }
            }
            limits.chunk_read();
            limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
            let mut frames: HashMap<i32, u32> = HashMap::new();
            for (at, (&stack, &value)) in sums.iter().enumerate() {
                if at.is_multiple_of(STOP_EVERY) {
                    limits.check()?;
                }
                let members = cols.stack_frames(stack);
                for &f in members {
                    if let Entry::Vacant(slot) = frames.entry(f) {
                        slot.insert(tree.key(&cols.frame(f as usize)));
                        limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
                    }
                }
                tree.add(members.iter().rev().map(|f| frames[f]), value);
                limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
            }
        }
        finish(q, &sel, totals, &tree, limits)
    }
}

/// Sums the selected values of one part by stack row number.
fn part_sums(
    reader: &ProfilePartReader,
    sel: &Selection<'_>,
    wanted: &dyn Fn(&str, &str, &str, &str, i64) -> bool,
    totals: &mut Totals,
    tree: &Tree,
    limits: &ProfileLimits,
) -> Result<HashMap<u32, i128>, ProfileError> {
    let mut sums: HashMap<u32, i128> = HashMap::new();
    for (at, e) in reader.entries(filter(sel.service)).enumerate() {
        if at.is_multiple_of(STOP_EVERY) {
            limits.check()?;
            limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
        }
        let e = e?;
        if !sel.meets(&e)
            || !wanted(
                &e.sample_type,
                &e.sample_unit,
                &e.period_type,
                &e.period_unit,
                e.period,
            )
        {
            continue;
        }
        let kind: Kind = (
            e.sample_unit.clone(),
            e.period_type.clone(),
            e.period_unit.clone(),
            e.period,
        );
        let whole = sel.holds(&e);
        let mut projection = vec![col::TIME_NS, col::VALUE, col::STACK];
        if whole {
            // The directory has what else is wanted of these rows.
            totals.choose(&kind);
            totals.rows += e.rows;
            totals.observations += e.observations;
            totals.duration = totals.duration.max(e.max_duration_ns);
        } else {
            projection.extend([profile_col::DURATION_NS, profile_col::OBSERVATIONS]);
        }
        if sel.trace.is_some() {
            projection.extend([profile_col::PROFILE_START_NS, col::TRACE_ID, col::SPAN_ID]);
        }
        'run: for chunk in chunks(reader, &e, &projection, limits) {
            for batch in chunk? {
                let rows = PartRows { batch: &batch };
                let stacks = batch
                    .column_by_name(col::STACK)
                    .ok_or_else(|| Error::corrupt("a profile part without a stack column"))?
                    .as_primitive::<UInt32Type>();
                for row in 0..batch.num_rows() {
                    let t = rows.int(col::TIME_NS, row);
                    let value = rows.int(col::VALUE, row);
                    let (mut in_trace, mut in_span) = (true, true);
                    if !whole {
                        if sel.past(t) {
                            break 'run;
                        }
                        if !sel.time(t, rows.int(profile_col::PROFILE_START_NS, row)) {
                            continue;
                        }
                        (in_trace, in_span) = rows.link(sel, row);
                        if in_span {
                            totals.choose(&kind);
                            totals.rows += 1;
                            totals.observations += rows.int(profile_col::OBSERVATIONS, row) as u64;
                            totals.duration =
                                totals.duration.max(rows.int(profile_col::DURATION_NS, row));
                        }
                    }
                    if in_trace && totals.row(&kind, in_span, sel.span.is_some(), t, value) {
                        *sums.entry(stacks.value(row)).or_default() += i128::from(value);
                    }
                }
            }
            limits.check_state(tree.bytes + totals.bytes() + sums.len() * SUM_BYTES)?;
        }
    }
    Ok(sums)
}

fn short_read() -> ProfileError {
    Error::corrupt("a profile part returned another number of rows than was asked for").into()
}

/// Adds the summed stacks of one part to the tree, reading only those stacks
/// and the frames they name, a slice at a time: a frame row may be large.
fn resolve_part(
    reader: &ProfilePartReader,
    sums: HashMap<u32, i128>,
    tree: &mut Tree,
    totals: &Totals,
    limits: &ProfileLimits,
) -> Result<(), ProfileError> {
    let mut sums: Vec<(u32, i128)> = sums.into_iter().collect();
    sums.sort_unstable_by_key(|s| s.0);
    if sums
        .last()
        .is_some_and(|s| u64::from(s.0) >= reader.stack_count())
    {
        return Err(Error::corrupt("a sample names a stack its part does not have").into());
    }
    let rows: Vec<u32> = sums.iter().map(|s| s.0).collect();
    // Frame row number to the number of its key.
    let mut keys: HashMap<u32, u32> = HashMap::new();
    let state = |tree: &Tree, keys: usize, held: usize| {
        limits.check_state(
            tree.bytes + totals.bytes() + rows.len() * SUM_BYTES + keys * FRAME_BYTES + held,
        )
    };
    let mut slices = reader.stack_slices(&rows, Some(&[profile_col::FRAMES]))?;
    let mut done = 0;
    loop {
        // Stacks first, so that their frames are read together.
        let (mut lists, mut held) = (Vec::new(), 0);
        while lists.len() < RESOLVE_ROWS {
            let Some(batch) = slices.next() else { break };
            limits.check()?;
            let batch = batch?;
            held += batch.get_array_memory_size();
            state(tree, keys.len(), held)?;
            let column = batch.column(0).as_list::<i32>();
            lists.extend((0..batch.num_rows()).map(|i| column.value(i)));
        }
        if lists.is_empty() {
            break;
        }
        let Some(values) = sums.get(done..done + lists.len()) else {
            return Err(short_read());
        };
        let mut missing: Vec<u32> = lists
            .iter()
            .flat_map(|l| l.as_primitive::<UInt32Type>().values().iter().copied())
            .filter(|f| !keys.contains_key(f))
            .collect();
        missing.sort_unstable();
        missing.dedup();
        held += missing.len() * size_of::<u32>();
        if missing
            .last()
            .is_some_and(|&f| u64::from(f) >= reader.frame_count())
        {
            return Err(Error::corrupt("a stack names a frame its part does not have").into());
        }
        let mut at = missing.iter();
        for batch in reader.frame_slices(&missing, Some(&PROFILE_LABEL_COLUMNS))? {
            limits.check()?;
            let batch = batch?;
            let slice = batch.get_array_memory_size();
            state(tree, keys.len(), held + slice)?;
            for row in 0..batch.num_rows() {
                let &frame = at.next().ok_or_else(short_read)?;
                keys.insert(frame, tree.key(&profile_frame_at(&batch, row)));
                state(tree, keys.len(), held + slice)?;
            }
        }
        if at.next().is_some() {
            return Err(short_read());
        }
        for (i, (list, &(_, value))) in lists.iter().zip(values).enumerate() {
            if i.is_multiple_of(STOP_EVERY) {
                limits.check()?;
            }
            let frames = list.as_primitive::<UInt32Type>().values();
            tree.add(frames.iter().rev().map(|f| keys[f]), value);
            state(tree, keys.len(), held)?;
        }
        done += lists.len();
    }
    if done != sums.len() {
        return Err(short_read());
    }
    Ok(())
}

/// Applies the rules that need the whole selection and builds the reply.
fn finish(
    q: &FlameQuery,
    sel: &Selection<'_>,
    totals: Totals,
    tree: &Tree,
    limits: &ProfileLimits,
) -> Result<FlameGraph, ProfileError> {
    limits.check()?;
    let (choices, more) = totals.choice_list();
    if choices.len() > 1 {
        return Err(ProfileError::Choices { choices, more });
    }
    let selected = totals.choices.iter().next();
    // The unit and periods of the selected rows. A span without samples takes
    // those of the trace, if the trace holds one kind.
    let chosen = match selected {
        Some(((unit, ty, per), periods)) => Some((
            (&**unit, &**ty, &**per),
            periods.first().copied().filter(|_| periods.len() == 1),
        )),
        None if totals.trace.len() == 1 => totals.trace.iter().next().map(|(k, t)| {
            let kind = (&*k.0, &*k.1, &*k.2);
            (kind, (!t.several).then_some(t.period))
        }),
        None => None,
    };
    let unit = chosen.map(|c| c.0.0);
    let additive = unit.is_none_or(|u| value_is_additive(&q.sample_type, u));
    let times = totals.times.len() as u64;
    if let Some(unit) = unit
        && !additive
        && !q.sum
        && times > 1
    {
        return Err(ProfileError::NotAdditive {
            sample_type: q.sample_type.clone(),
            unit: unit.to_string(),
        });
    }
    let fit = |v: i128| i64::try_from(v).map_err(|_| ProfileError::TotalTooLarge);
    // The trace's total follows the rules of the trace's own query: one kind,
    // and one time for a snapshot unless a sum was asked for.
    let one_kind = selected.is_some() || totals.trace.len() <= 1;
    let trace_total =
        if sel.span.is_some() && one_kind && (additive || q.sum || totals.trace_times.len() <= 1) {
            let of_the_span = |k: &Kind| {
                selected.is_none_or(|(c, periods)| {
                    (&k.0, &k.1, &k.2) == (&c.0, &c.1, &c.2)
                        && (&*k.0 != "count" || periods.contains(&k.3))
                })
            };
            Some(fit(totals
                .trace
                .iter()
                .filter(|(k, _)| of_the_span(k))
                .map(|(_, t)| t.total)
                .sum())?)
        } else {
            None
        };
    let max = q
        .max_nodes
        .unwrap_or(PROFILE_DEFAULT_NODES)
        .clamp(1, PROFILE_MAX_NODES);
    let negative_total = fit(totals.negative)?;
    let total = fit(tree.nodes[0].total)?;
    let (names, nodes) = tree.fold(max, limits)?;
    Ok(FlameGraph {
        names,
        nodes,
        total,
        unit: unit.map(String::from),
        period_type: chosen.map(|c| c.0.1.to_string()),
        period_unit: chosen.map(|c| c.0.2.to_string()),
        period: chosen.and_then(|c| c.1),
        rows: totals.rows,
        observations: totals.observations,
        profile_times: times,
        aggregation: if additive || q.sum { "sum" } else { "snapshot" },
        largest_duration_ns: totals.duration,
        from_ns: q.from_ns,
        to_ns: q.to_ns,
        negative_rows: totals.negative_rows,
        negative_total,
        trace_total,
    })
}
