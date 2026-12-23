use crate::wire::{At, Cur, Fault, R, put_varint, utf8};
use arrow_array::RecordBatch;
use nwdb_core::MetricBatchBuilder;
use nwdb_core::{
    BatchLimits, LogBatchBuilder, LogRecord, Origin, OriginKeys, RecordDecoder, Result,
    SpanBatchBuilder, SpanId, SpanRecord, TraceId,
};
use std::sync::LazyLock;

/// The tag byte stored in front of an OTLP trace request in the write-ahead
/// log. The engine uses it to pick [`TraceDecoder`] on replay.
pub const RECORD_TAG_OTLP_TRACES: u8 = 1;

/// The tag byte stored in front of an OTLP logs request in the write-ahead
/// log. The engine uses it to pick [`LogDecoder`] on replay.
pub const RECORD_TAG_OTLP_LOGS: u8 = 2;

/// The tag byte stored in front of an OTLP metrics request in the write-ahead
/// log: the request exactly as received, after the tag.
pub const RECORD_TAG_OTLP_METRICS: u8 = 3;

/// The tag byte stored in front of an OTLP profiles request in the
/// write-ahead log: the request exactly as received, after the tag.
pub const RECORD_TAG_OTLP_PROFILES: u8 = 4;

/// The default for [`TraceDecoder::with_max_origin_bytes`] and
/// [`LogDecoder::with_max_origin_bytes`]: 64 KiB.
pub const DEFAULT_MAX_ORIGIN_BYTES: usize = 64 * 1024;

/// What one decode did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodeStats {
    /// Rows converted and stored: one per span or log record.
    pub rows: u64,
    /// Bytes of variable-length values (strings and raw columns) written into
    /// the batches, as [`SpanBatchBuilder::value_bytes`] counts them: a
    /// resource or scope value is counted once per batch however many spans
    /// share it, and every row adds a 4-byte key for each of the seven origin
    /// columns. Other fixed-width columns are not counted.
    pub bytes_copied: u64,
    /// `ResourceSpans` or `ResourceLogs` messages seen.
    pub resources: u64,
    /// `ScopeSpans` or `ScopeLogs` messages seen.
    pub scopes: u64,
    /// Spans or log records that were read and not stored: an id of the wrong
    /// length (or all zero, for a span), an origin value over the limit, or a
    /// log record without a time. They are not in `rows`.
    pub rejected: u64,
    /// A short sentence about the first rejected span or record, for the
    /// reply to the sender; `None` if none was rejected.
    pub rejected_reason: Option<String>,
    /// Profiles stored. For a profiles request `rows` counts samples and
    /// `rejected` counts profiles.
    pub profiles: u64,
    /// Function, system and file names cut to 4 KiB, once per dictionary
    /// entry reached.
    pub cut_names: u64,
    /// Stacks cut in the middle, once per stack of the request reached.
    pub cut_stacks: u64,
    /// Units of attributes dropped, once per dictionary entry reached.
    pub dropped_units: u64,
    /// Bytes of `original_payload` of stored profiles, not stored.
    pub dropped_payload_bytes: u64,
    /// Stored profiles without samples.
    pub empty_profiles: u64,
    /// Stored profiles whose id was neither absent nor 16 bytes.
    pub odd_profile_ids: u64,
}

/// Converts serialized OTLP trace requests into batches of the span table.
///
/// The decoder holds only its limits, so one value can serve any number of
/// threads at once.
#[derive(Debug, Clone, Copy)]
pub struct TraceDecoder {
    limits: BatchLimits,
    max_origin_bytes: usize,
}

impl TraceDecoder {
    /// Creates a decoder that closes a batch when `limits` is reached and
    /// refuses origin values over [`DEFAULT_MAX_ORIGIN_BYTES`].
    pub fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            max_origin_bytes: DEFAULT_MAX_ORIGIN_BYTES,
        }
    }

    /// Sets the largest size of one origin value: the serialized resource of
    /// a `ResourceSpans`, its schema URL, the serialized scope of a
    /// `ScopeSpans` and its schema URL. All spans of a message with a larger
    /// value are rejected and counted in [`DecodeStats::rejected`]; the
    /// rest of the request is decoded.
    ///
    /// The span table stores each distinct origin value once per batch, so
    /// this limit together with the size of the request bounds what a
    /// request can make the batches hold.
    pub fn with_max_origin_bytes(mut self, max: usize) -> Self {
        self.max_origin_bytes = max;
        self
    }

    /// Decodes a serialized `ExportTraceServiceRequest`.
    ///
    /// Rows come out in the order the spans appear in the request. A batch is
    /// closed as soon as it reaches either bound of the limits, so a single
    /// span larger than the byte bound is alone in its batch. An empty request
    /// gives no batches. Damaged input is [`nwdb_core::Error::Corrupt`] and
    /// nothing is returned for it.
    ///
    /// A span whose trace or span id is not valid (the wrong length, or all
    /// zero), or whose resource or scope is over the origin limit, is skipped
    /// and the rest is decoded. Replay of the write-ahead log uses this call,
    /// and it skips exactly the spans that
    /// [`decode_with_stats`](Self::decode_with_stats) counts as rejected.
    pub fn decode(&self, request: &[u8]) -> Result<Vec<RecordBatch>> {
        self.decode_with_stats(request).map(|(batches, _)| batches)
    }

    /// Like [`decode`](Self::decode), and also reports what was converted.
    pub fn decode_with_stats(&self, request: &[u8]) -> Result<(Vec<RecordBatch>, DecodeStats)> {
        run::<SpanBatchBuilder>(self.limits, self.max_origin_bytes, request)
    }
}

impl RecordDecoder for TraceDecoder {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        TraceDecoder::decode(self, record)
    }
}

/// Converts serialized OTLP logs requests into batches of the log table.
///
/// Like [`TraceDecoder`] it holds only its limits, and shares its walk over
/// resources and scopes and its rules for origin values.
#[derive(Debug, Clone, Copy)]
pub struct LogDecoder {
    limits: BatchLimits,
    max_origin_bytes: usize,
}

impl LogDecoder {
    /// Creates a decoder that closes a batch when `limits` is reached and
    /// refuses origin values over [`DEFAULT_MAX_ORIGIN_BYTES`].
    pub fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            max_origin_bytes: DEFAULT_MAX_ORIGIN_BYTES,
        }
    }

    /// Sets the largest size of one origin value, as for
    /// [`TraceDecoder::with_max_origin_bytes`]: every record of a message
    /// with a larger value is rejected and counted.
    pub fn with_max_origin_bytes(mut self, max: usize) -> Self {
        self.max_origin_bytes = max;
        self
    }

    /// Decodes a serialized `ExportLogsServiceRequest`.
    ///
    /// Rows come out in the order the records appear in the request, with
    /// `arrival` and `seq` zero for the engine to set. Batches are closed and
    /// damaged input is handled as in [`TraceDecoder::decode`]. A record is
    /// skipped, and the rest decoded, when its trace id is not 16 bytes or
    /// empty, its span id is not 8 bytes or empty, both its times are zero,
    /// the time it is filed under is above `i64::MAX`, or its resource or scope is over the origin limit. Replay of the
    /// write-ahead log uses this call, and it skips exactly the records that
    /// [`decode_with_stats`](Self::decode_with_stats) counts as rejected.
    pub fn decode(&self, request: &[u8]) -> Result<Vec<RecordBatch>> {
        self.decode_with_stats(request).map(|(batches, _)| batches)
    }

    /// Like [`decode`](Self::decode), and also reports what was converted.
    pub fn decode_with_stats(&self, request: &[u8]) -> Result<(Vec<RecordBatch>, DecodeStats)> {
        run::<LogBatchBuilder>(self.limits, self.max_origin_bytes, request)
    }
}

impl RecordDecoder for LogDecoder {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        LogDecoder::decode(self, record)
    }
}

/// Converts serialized OTLP metrics requests into batches of the metric
/// buffer table (`nwdb_core::metric_schema()`), one row per data point.
///
/// Like [`LogDecoder`] it holds only its limits and shares the walk over
/// resources and scopes. See the README for the rows, the series id and the
/// points that are not stored.
#[derive(Debug, Clone, Copy)]
pub struct MetricDecoder {
    limits: BatchLimits,
    max_origin_bytes: usize,
}

impl MetricDecoder {
    /// Creates a decoder that closes a batch when `limits` is reached and
    /// refuses origin values over [`DEFAULT_MAX_ORIGIN_BYTES`].
    pub fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            max_origin_bytes: DEFAULT_MAX_ORIGIN_BYTES,
        }
    }

    /// Sets the largest size of one origin value, as for
    /// [`TraceDecoder::with_max_origin_bytes`]: every data point of a message
    /// with a larger value is rejected and counted.
    pub fn with_max_origin_bytes(mut self, max: usize) -> Self {
        self.max_origin_bytes = max;
        self
    }

    /// Decodes a serialized `ExportMetricsServiceRequest`.
    ///
    /// Rows come out in the order the points appear in the request. Batches
    /// are closed and damaged input is handled as in
    /// [`TraceDecoder::decode`]. A point that cannot be stored is skipped and
    /// the rest decoded; replay of the write-ahead log uses this call, and it
    /// skips exactly the points that
    /// [`decode_with_stats`](Self::decode_with_stats) counts as rejected.
    pub fn decode(&self, request: &[u8]) -> Result<Vec<RecordBatch>> {
        self.decode_with_stats(request).map(|(batches, _)| batches)
    }

    /// Like [`decode`](Self::decode), and also reports what was converted.
    pub fn decode_with_stats(&self, request: &[u8]) -> Result<(Vec<RecordBatch>, DecodeStats)> {
        run::<MetricBatchBuilder>(self.limits, self.max_origin_bytes, request)
    }
}

impl RecordDecoder for MetricDecoder {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        MetricDecoder::decode(self, record)
    }
}

// The promoted attributes. Each row names a column and the attribute keys it
// is copied from: the current semantic-convention name first, then its earlier
// names, nearest first, as the table of the semconv crate gives them. The first
// name whose value has a type the column can use wins, so the newest name with
// a usable value is the one used, and a newer name with an unusable value does
// not hide a usable older one. To promote another attribute, add a variant and
// a row.
#[derive(Clone, Copy)]
enum Col {
    Operation,
    Provider,
    RequestModel,
    ResponseModel,
    InputTokens,
    OutputTokens,
    ConversationId,
    SessionId,
    UserId,
    AgentName,
    ToolName,
    ErrorType,
}

/// Each promoted column and its current attribute key. The older names of a
/// key come from the semantic-convention table, see [`PROMOTED`].
const PROMOTED_KEYS: [(Col, &str); 12] = [
    (Col::Operation, "gen_ai.operation.name"),
    (Col::Provider, "gen_ai.provider.name"),
    (Col::RequestModel, "gen_ai.request.model"),
    (Col::ResponseModel, "gen_ai.response.model"),
    (Col::InputTokens, "gen_ai.usage.input_tokens"),
    (Col::OutputTokens, "gen_ai.usage.output_tokens"),
    (Col::ConversationId, "gen_ai.conversation.id"),
    (Col::SessionId, "session.id"),
    (Col::UserId, "user.id"),
    (Col::AgentName, "gen_ai.agent.name"),
    (Col::ToolName, "gen_ai.tool.name"),
    (Col::ErrorType, "error.type"),
];

/// Most names any one column may have in [`PROMOTED`].
const MAX_NAMES: usize = 3;

/// The names tried for each promoted column, the current key first: the names
/// the semantic-convention table gives for the key, or the key alone when the
/// table does not know it. Built, and checked by `check_names`, the first time
/// a span is decoded, not at start-up: a table that fails the check panics
/// then.
static PROMOTED: LazyLock<[(Col, &'static [&'static str]); 12]> = LazyLock::new(|| {
    PROMOTED_KEYS.map(|(col, key)| {
        let names: &'static [&'static str] = match nwdb_semconv::attr_names(key) {
            Some(names) => names,
            None => Box::leak(Box::new([key])),
        };
        check_names(key, names);
        (col, names)
    })
});

/// Panics when the names of a column do not fit what the decoder keeps per
/// column, or do not start with the current key.
fn check_names(key: &str, names: &[&str]) {
    assert!(
        names.first() == Some(&key),
        "the names of promoted column {key} must start with the key itself; \
         fix PROMOTED_KEYS so that it holds the current key"
    );
    assert!(
        names.len() <= MAX_NAMES,
        "promoted column {key} has {} names, more than MAX_NAMES ({MAX_NAMES}); \
         raise MAX_NAMES in decode.rs or leave the column out of PROMOTED_KEYS",
        names.len()
    );
}

/// An attribute value, reduced to what promotion needs.
#[derive(Clone, Copy)]
enum Val<'a> {
    Str(&'a str),
    Int(i64),
    Other,
}

/// The value seen for each promoted name on the current span, indexed by
/// column then by position in its name list. A later occurrence of the same
/// key replaces an earlier one.
struct Seen<'a>([[Option<Val<'a>>; MAX_NAMES]; PROMOTED_KEYS.len()]);

impl<'a> Seen<'a> {
    fn new() -> Self {
        Seen([[None; MAX_NAMES]; PROMOTED_KEYS.len()])
    }

    fn record(&mut self, key: &str, val: Val<'a>) {
        for (i, (_, names)) in PROMOTED.iter().enumerate() {
            if let Some(rank) = names.iter().position(|n| *n == key) {
                if let Some(slot) = self.0.get_mut(i).and_then(|row| row.get_mut(rank)) {
                    *slot = Some(val);
                }
                return;
            }
        }
    }

    /// The first name, newest first, for which `usable` gives a value.
    fn first<T>(&self, col: Col, usable: impl Fn(Val<'a>) -> Option<T>) -> Option<T> {
        let row = self.0.get(col as usize)?;
        row.iter().flatten().find_map(|v| usable(*v))
    }

    fn text(&self, col: Col) -> Option<&'a str> {
        self.first(col, |v| match v {
            Val::Str(s) => Some(s),
            _ => None,
        })
    }

    /// A token count: a negative number is not a usable value (a count
    /// cannot be below zero, and sums of mixed signs depend on grouping), so
    /// the next older name is tried. The attribute itself stays in `attrs`.
    fn count(&self, col: Col) -> Option<i64> {
        self.first(col, |v| {
            match v {
                Val::Int(n) => Some(n),
                Val::Str(s) => s.parse().ok(),
                Val::Other => None,
            }
            .filter(|n| *n >= 0)
        })
    }
}

/// Reusable buffers that assemble the length-prefixed raw columns. The wire
/// form of a repeated field has a tag byte before each element, so the column
/// bytes are not contiguous in the request and cannot be borrowed from it.
#[derive(Default)]
pub(crate) struct Scratch {
    attrs: Vec<u8>,
    events: Vec<u8>,
    links: Vec<u8>,
    pub(crate) metrics: crate::metrics::MetricScratch,
}

impl Scratch {
    fn clear(&mut self) {
        self.attrs.clear();
        self.events.clear();
        self.links.clear();
    }
}

fn non_empty(v: &[u8]) -> Option<&[u8]> {
    (!v.is_empty()).then_some(v)
}

pub(crate) fn push_prefixed(out: &mut Vec<u8>, msg: &[u8]) {
    put_varint(out, msg.len() as u64);
    out.extend_from_slice(msg);
}

/// What the walk over request, resource and scope needs from a batch builder,
/// and the reader of the record at the bottom. The two tables share the field
/// numbers of the three messages above the records, so one walk, compiled for
/// each builder, serves both.
pub(crate) trait Table: Sized {
    /// What a record is called in the reply to the sender.
    const NOUN: &'static str;
    /// The names of the repeated fields, for the path of a decoding failure.
    const RESOURCES: &'static str;
    const SCOPES: &'static str;
    const RECORDS: &'static str;

    fn new(limits: BatchLimits) -> Self;
    fn intern_origin(&mut self, origin: &Origin<'_>) -> OriginKeys;
    fn is_current(&self, keys: &OriginKeys) -> bool;
    fn is_empty(&self) -> bool;
    fn value_bytes(&self) -> usize;
    fn finish(&mut self) -> RecordBatch;
    /// Reads one record and stores it, or counts it as rejected.
    fn record(
        body: &[u8],
        resource: &mut ResourceCtx<'_>,
        scope: &mut ScopeCtx<'_>,
        sink: &mut Sink<Self>,
    ) -> R<()>;
}

macro_rules! builder_methods {
    ($b:ty) => {
        fn new(limits: BatchLimits) -> Self {
            <$b>::new(limits)
        }
        fn intern_origin(&mut self, origin: &Origin<'_>) -> OriginKeys {
            <$b>::intern_origin(self, origin)
        }
        fn is_current(&self, keys: &OriginKeys) -> bool {
            <$b>::is_current(self, keys)
        }
        fn is_empty(&self) -> bool {
            <$b>::is_empty(self)
        }
        fn value_bytes(&self) -> usize {
            <$b>::value_bytes(self)
        }
        fn finish(&mut self) -> RecordBatch {
            <$b>::finish(self)
        }
    };
}

impl Table for SpanBatchBuilder {
    const NOUN: &'static str = "span";
    const RESOURCES: &'static str = "resource_spans";
    const SCOPES: &'static str = "scope_spans";
    const RECORDS: &'static str = "spans";
    builder_methods!(SpanBatchBuilder);
    fn record(
        body: &[u8],
        resource: &mut ResourceCtx<'_>,
        scope: &mut ScopeCtx<'_>,
        sink: &mut Sink<Self>,
    ) -> R<()> {
        span(body, resource, scope, sink)
    }
}

impl Table for MetricBatchBuilder {
    const NOUN: &'static str = "data point";
    const RESOURCES: &'static str = "resource_metrics";
    const SCOPES: &'static str = "scope_metrics";
    const RECORDS: &'static str = "metrics";
    builder_methods!(MetricBatchBuilder);
    fn record(
        body: &[u8],
        resource: &mut ResourceCtx<'_>,
        scope: &mut ScopeCtx<'_>,
        sink: &mut Sink<Self>,
    ) -> R<()> {
        crate::metrics::metric(body, resource, scope, sink)
    }
}

impl Table for LogBatchBuilder {
    const NOUN: &'static str = "record";
    const RESOURCES: &'static str = "resource_logs";
    const SCOPES: &'static str = "scope_logs";
    const RECORDS: &'static str = "log_records";
    builder_methods!(LogBatchBuilder);
    fn record(
        body: &[u8],
        resource: &mut ResourceCtx<'_>,
        scope: &mut ScopeCtx<'_>,
        sink: &mut Sink<Self>,
    ) -> R<()> {
        log_record(body, resource, scope, sink)
    }
}

fn run<B: Table>(
    limits: BatchLimits,
    max_origin_bytes: usize,
    request: &[u8],
) -> Result<(Vec<RecordBatch>, DecodeStats)> {
    let mut sink = Sink {
        builder: B::new(limits),
        batches: Vec::new(),
        stats: DecodeStats::default(),
        scratch: Scratch::default(),
        max_origin_bytes,
    };
    export_request(request, &mut sink)?;
    sink.flush();
    Ok((sink.batches, sink.stats))
}

pub(crate) struct Sink<B> {
    pub(crate) builder: B,
    pub(crate) batches: Vec<RecordBatch>,
    pub(crate) stats: DecodeStats,
    pub(crate) scratch: Scratch,
    pub(crate) max_origin_bytes: usize,
}

impl<B: Table> Sink<B> {
    fn flush(&mut self) {
        if !self.builder.is_empty() {
            self.stats.bytes_copied += self.builder.value_bytes() as u64;
            self.batches.push(self.builder.finish());
        }
    }
}

impl DecodeStats {
    /// Counts a span or record that was read and not stored. Only the first
    /// reason is kept, with the position among all of the request.
    pub(crate) fn reject(&mut self, noun: &str, why: &str) {
        self.rejected += 1;
        if self.rejected_reason.is_none() {
            let n = self.rows + self.rejected;
            self.rejected_reason = Some(format!("{noun} {n} of the request: {why}"));
        }
    }
}

const TOO_BIG_RESOURCE: &str = "its resource or resource schema URL is over the size limit";
const TOO_BIG_SCOPE: &str = "its scope or scope schema URL is over the size limit";

/// What a span inherits from the `ResourceSpans` that holds it.
#[derive(Clone, Copy)]
pub(crate) struct ResourceCtx<'a> {
    /// The resource-level origin fields; the scope-level ones are unset.
    pub(crate) origin: Origin<'a>,
    /// Set when a value is over the size limit: every span is rejected.
    pub(crate) too_big: Option<&'static str>,
    /// The origin interned in the batch being built. Made when the first
    /// span needs it, so a message without spans stores nothing, and again
    /// after a batch has been finished.
    pub(crate) keys: Option<OriginKeys>,
    /// The digest of the resource attributes in the series identity of a
    /// metric, and the resource prefix of the series id; made when the first
    /// data point needs them.
    pub(crate) digest: Option<(u128, u32)>,
}

/// What a span inherits from its `ScopeSpans`.
#[derive(Clone, Copy, Default)]
pub(crate) struct ScopeCtx<'a> {
    /// The scope-level origin fields; the resource-level ones are unset.
    pub(crate) origin: Origin<'a>,
    pub(crate) too_big: Option<&'static str>,
    pub(crate) keys: Option<OriginKeys>,
    /// The digest of the scope in the series identity of a metric.
    pub(crate) digest: Option<u128>,
}

/// The keys of `origin` in the builder's current batch: `cached` if they are
/// still valid, otherwise interned now.
pub(crate) fn current_keys<B: Table>(
    builder: &mut B,
    cached: &mut Option<OriginKeys>,
    origin: &Origin<'_>,
) -> OriginKeys {
    match *cached {
        Some(keys) if builder.is_current(&keys) => keys,
        _ => *cached.insert(builder.intern_origin(origin)),
    }
}

fn export_request<B: Table>(req: &[u8], sink: &mut Sink<B>) -> R<()> {
    let mut c = Cur::new(req);
    while let Some((f, w)) = c.next_field()? {
        if f == 1 {
            let rs = c.expect_len(w).at(B::RESOURCES)?;
            resource_spans(rs, sink).at(B::RESOURCES)?;
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

fn resource_spans<B: Table>(body: &[u8], sink: &mut Sink<B>) -> R<()> {
    // The resource may come after the scope spans on the wire, and every span
    // needs it, so find it before walking the spans.
    let mut resource = None;
    let mut schema_url = None;
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => resource = Some(c.expect_len(w).at("resource")?),
            3 => schema_url = optional_str(c.expect_len(w).at("schema_url")?).at("schema_url")?,
            _ => c.skip(w)?,
        }
    }
    // A value over the limit is not stored, and neither is any span of the
    // message. Its contents are not read either.
    let max = sink.max_origin_bytes;
    let too_big =
        resource.is_some_and(|r| r.len() > max) || schema_url.is_some_and(|u| u.len() > max);
    let service_name = match resource {
        Some(r) if !too_big => service_name(r).at("resource")?,
        _ => None,
    };
    let mut ctx = ResourceCtx {
        origin: Origin {
            resource,
            service_name,
            resource_schema_url: schema_url,
            ..Origin::default()
        },
        too_big: too_big.then_some(TOO_BIG_RESOURCE),
        keys: None,
        digest: None,
    };
    sink.stats.resources += 1;

    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        if f == 2 {
            let ss = c.expect_len(w).at(B::SCOPES)?;
            scope_spans(ss, &mut ctx, sink).at(B::SCOPES)?;
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

/// The string value of the last `service.name` attribute of a resource.
pub(crate) fn service_name(resource: &[u8]) -> R<Option<&str>> {
    let mut found = None;
    let mut c = Cur::new(resource);
    while let Some((f, w)) = c.next_field()? {
        if f == 1 {
            let (key, value) = key_value(c.expect_len(w).at("attributes")?).at("attributes")?;
            if key == "service.name" {
                found = match value {
                    Some(v) => match any_value(v).at("attributes.value")? {
                        Val::Str(s) => Some(s),
                        _ => None,
                    },
                    None => None,
                };
            }
        } else {
            c.skip(w)?;
        }
    }
    Ok(found)
}

fn scope_spans<B: Table>(body: &[u8], resource: &mut ResourceCtx<'_>, sink: &mut Sink<B>) -> R<()> {
    // As with the resource, the scope may follow its spans.
    let mut scope = Origin::default();
    let mut too_big = false;
    let mut schema_url = None;
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => {
                let raw = c.expect_len(w).at("scope")?;
                // A repeated scope replaces the earlier one, schema URL aside.
                too_big = raw.len() > sink.max_origin_bytes;
                scope = if too_big {
                    Origin {
                        scope: Some(raw),
                        ..Origin::default()
                    }
                } else {
                    instrumentation_scope(raw).at("scope")?
                };
            }
            3 => schema_url = optional_str(c.expect_len(w).at("schema_url")?).at("schema_url")?,
            _ => c.skip(w)?,
        }
    }
    scope.scope_schema_url = schema_url;
    too_big |= schema_url.is_some_and(|u| u.len() > sink.max_origin_bytes);
    let mut ctx = ScopeCtx {
        origin: scope,
        too_big: too_big.then_some(TOO_BIG_SCOPE),
        keys: None,
        digest: None,
    };
    sink.stats.scopes += 1;

    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        if f == 2 {
            let sp = c.expect_len(w).at(B::RECORDS)?;
            B::record(sp, resource, &mut ctx, sink).at(B::RECORDS)?;
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

/// Reads a string field where an empty value means absent, as proto3 does.
pub(crate) fn optional_str(bytes: &[u8]) -> R<Option<&str>> {
    let s = utf8(bytes)?;
    Ok((!s.is_empty()).then_some(s))
}

pub(crate) fn instrumentation_scope(body: &[u8]) -> R<Origin<'_>> {
    let mut scope = Origin {
        scope: Some(body),
        ..Origin::default()
    };
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => scope.scope_name = optional_str(c.expect_len(w).at("name")?).at("name")?,
            2 => {
                scope.scope_version = optional_str(c.expect_len(w).at("version")?).at("version")?
            }
            _ => c.skip(w)?,
        }
    }
    Ok(scope)
}

/// Splits a `KeyValue` into its key and the bytes of its value, without
/// looking inside the value.
fn key_value(kv: &[u8]) -> R<(&str, Option<&[u8]>)> {
    let mut key = "";
    let mut value = None;
    let mut c = Cur::new(kv);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => key = utf8(c.expect_len(w).at("key")?).at("key")?,
            2 => value = Some(c.expect_len(w).at("value")?),
            _ => c.skip(w)?,
        }
    }
    Ok((key, value))
}

/// Reads an `AnyValue`. Of several members on the wire the last one wins, as
/// for any oneof. Only strings and integers are looked into.
fn any_value(body: &[u8]) -> R<Val<'_>> {
    let mut val = Val::Other;
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => val = Val::Str(utf8(c.expect_len(w).at("string_value")?).at("string_value")?),
            3 => val = Val::Int(c.expect_varint(w).at("int_value")? as i64),
            2 => {
                c.expect_varint(w).at("bool_value")?;
                val = Val::Other;
            }
            4 => {
                c.expect_fixed64(w).at("double_value")?;
                val = Val::Other;
            }
            8 => {
                c.expect_varint(w).at("string_value_strindex")?;
                val = Val::Other;
            }
            5..=7 => {
                c.expect_len(w).at("value")?;
                val = Val::Other;
            }
            _ => c.skip(w)?,
        }
    }
    Ok(val)
}

/// Status message and code. A message that is repeated is not merged: the last
/// occurrence replaces the earlier ones.
fn status(body: &[u8]) -> R<(Option<&str>, i32)> {
    let mut message = None;
    let mut code = 0;
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            2 => message = optional_str(c.expect_len(w).at("message")?).at("message")?,
            3 => code = c.expect_varint(w).at("code")? as i32,
            _ => c.skip(w)?,
        }
    }
    Ok((message, code))
}

fn span(
    body: &[u8],
    resource: &mut ResourceCtx<'_>,
    scope: &mut ScopeCtx<'_>,
    sink: &mut Sink<SpanBatchBuilder>,
) -> R<()> {
    let Sink {
        builder,
        batches,
        stats,
        scratch,
        max_origin_bytes: _,
    } = sink;
    scratch.clear();

    let mut trace_id: &[u8] = &[];
    let mut span_id: &[u8] = &[];
    let mut parent: &[u8] = &[];
    let mut name = "";
    let mut trace_state = None;
    let mut kind = 0i32;
    let (mut start_ns, mut end_ns) = (0i64, 0i64);
    let (mut status_message, mut status_code) = (None, 0i32);
    let mut flags = 0u32;
    let (mut dropped_attrs, mut dropped_events, mut dropped_links) = (0u32, 0u32, 0u32);
    let mut seen = Seen::new();

    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => trace_id = c.expect_len(w).at("trace_id")?,
            2 => span_id = c.expect_len(w).at("span_id")?,
            3 => {
                trace_state = optional_str(c.expect_len(w).at("trace_state")?).at("trace_state")?
            }
            4 => parent = c.expect_len(w).at("parent_span_id")?,
            5 => name = utf8(c.expect_len(w).at("name")?).at("name")?,
            6 => kind = c.expect_varint(w).at("kind")? as i32,
            7 => start_ns = c.expect_fixed64(w).at("start_time_unix_nano")? as i64,
            8 => end_ns = c.expect_fixed64(w).at("end_time_unix_nano")? as i64,
            9 => {
                let kv = c.expect_len(w).at("attributes")?;
                push_prefixed(&mut scratch.attrs, kv);
                let (key, value) = key_value(kv).at("attributes")?;
                // Only the attributes that are promoted have their value read.
                if PROMOTED.iter().any(|(_, names)| names.contains(&key)) {
                    let val = match value {
                        Some(v) => any_value(v).at("attributes.value")?,
                        None => Val::Other,
                    };
                    seen.record(key, val);
                }
            }
            10 => dropped_attrs = c.expect_varint(w).at("dropped_attributes_count")? as u32,
            11 => push_prefixed(&mut scratch.events, c.expect_len(w).at("events")?),
            12 => dropped_events = c.expect_varint(w).at("dropped_events_count")? as u32,
            13 => push_prefixed(&mut scratch.links, c.expect_len(w).at("links")?),
            14 => dropped_links = c.expect_varint(w).at("dropped_links_count")? as u32,
            15 => {
                (status_message, status_code) =
                    status(c.expect_len(w).at("status")?).at("status")?;
            }
            16 => flags = c.expect_fixed32(w).at("flags")?,
            _ => c.skip(w)?,
        }
    }

    // An empty or all-zero parent means the span is a root; the span table
    // marks roots with null. A parent of any other length is damage.
    let parent_span_id = if parent.is_empty() {
        None
    } else {
        let p = SpanId::from_slice(parent)
            .map_err(|_| Fault::new("parent_span_id must be 8 bytes or empty"))
            .at("parent_span_id")?;
        (!p.is_zero()).then_some(p)
    };

    // Past this point the span was read whole. One that cannot be stored is
    // counted and skipped, so the rest of the request still is.
    if let Some(why) = resource.too_big.or(scope.too_big) {
        stats.reject(SpanBatchBuilder::NOUN, why);
        return Ok(());
    }
    // OTLP defines an all-zero id as invalid, like an empty one. Two spans
    // with the same zero id would also be taken for duplicates of each other.
    let ids = match (TraceId::from_slice(trace_id), SpanId::from_slice(span_id)) {
        (Ok(t), _) if t.is_zero() => Err("trace_id is all zero"),
        (_, Ok(s)) if s.is_zero() => Err("span_id is all zero"),
        (Ok(t), Ok(s)) => Ok((t, s)),
        (Err(_), _) => Err("trace_id is not 16 bytes"),
        (_, Err(_)) => Err("span_id is not 8 bytes"),
    };
    let Ok((trace_id, span_id)) = ids else {
        if let Err(why) = ids {
            stats.reject(SpanBatchBuilder::NOUN, why);
        }
        return Ok(());
    };

    let keys = OriginKeys::combine(
        &current_keys(builder, &mut resource.keys, &resource.origin),
        &current_keys(builder, &mut scope.keys, &scope.origin),
    );
    builder.append_span(
        &SpanRecord {
            trace_id,
            span_id,
            parent_span_id,
            name,
            kind,
            start_ns,
            end_ns,
            status_code,
            status_message,
            trace_state,
            flags,
            operation: seen.text(Col::Operation),
            provider: seen.text(Col::Provider),
            request_model: seen.text(Col::RequestModel),
            response_model: seen.text(Col::ResponseModel),
            input_tokens: seen.count(Col::InputTokens),
            output_tokens: seen.count(Col::OutputTokens),
            conversation_id: seen.text(Col::ConversationId),
            session_id: seen.text(Col::SessionId),
            user_id: seen.text(Col::UserId),
            agent_name: seen.text(Col::AgentName),
            tool_name: seen.text(Col::ToolName),
            error_type: seen.text(Col::ErrorType),
            attrs: &scratch.attrs,
            events: non_empty(&scratch.events),
            links: non_empty(&scratch.links),
            dropped_attributes_count: dropped_attrs,
            dropped_events_count: dropped_events,
            dropped_links_count: dropped_links,
            // The origin comes from `keys`.
            ..SpanRecord::default()
        },
        &keys,
    );
    stats.rows += 1;
    if builder.is_full() {
        stats.bytes_copied += builder.value_bytes() as u64;
        batches.push(builder.finish());
    }
    Ok(())
}

fn log_record(
    body: &[u8],
    resource: &mut ResourceCtx<'_>,
    scope: &mut ScopeCtx<'_>,
    sink: &mut Sink<LogBatchBuilder>,
) -> R<()> {
    let Sink {
        builder,
        batches,
        stats,
        scratch,
        max_origin_bytes: _,
    } = sink;
    scratch.clear();

    let (mut time, mut observed) = (0u64, 0u64);
    let mut severity = 0i32;
    let mut severity_text = None;
    let mut value = None;
    let (mut trace_id, mut span_id): (&[u8], &[u8]) = (&[], &[]);
    let mut event_name = None;
    let mut flags = 0u32;
    let mut dropped_attrs = 0u32;

    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => time = c.expect_fixed64(w).at("time_unix_nano")?,
            2 => severity = c.expect_varint(w).at("severity_number")? as i32,
            3 => {
                severity_text =
                    optional_str(c.expect_len(w).at("severity_text")?).at("severity_text")?
            }
            5 => value = Some(c.expect_len(w).at("body")?),
            6 => push_prefixed(&mut scratch.attrs, c.expect_len(w).at("attributes")?),
            7 => dropped_attrs = c.expect_varint(w).at("dropped_attributes_count")? as u32,
            8 => flags = c.expect_fixed32(w).at("flags")?,
            9 => trace_id = c.expect_len(w).at("trace_id")?,
            10 => span_id = c.expect_len(w).at("span_id")?,
            11 => observed = c.expect_fixed64(w).at("observed_time_unix_nano")?,
            12 => event_name = optional_str(c.expect_len(w).at("event_name")?).at("event_name")?,
            _ => c.skip(w)?,
        }
    }

    // Past this point the record was read whole; see `span`.
    if let Some(why) = resource.too_big.or(scope.too_big) {
        stats.reject(LogBatchBuilder::NOUN, why);
        return Ok(());
    }
    // An empty id is null, and so is an all-zero one, which OTLP defines as
    // invalid. Any other length is damage.
    let ids: std::result::Result<_, &str> = (|| {
        let t = match trace_id {
            [] => None,
            b => Some(TraceId::from_slice(b).map_err(|_| "trace_id is not 16 bytes")?),
        };
        let s = match span_id {
            [] => None,
            b => Some(SpanId::from_slice(b).map_err(|_| "span_id is not 8 bytes")?),
        };
        Ok((t.filter(|t| !t.is_zero()), s.filter(|s| !s.is_zero())))
    })();
    let (trace_id, span_id) = match ids {
        Ok(ids) => ids,
        Err(why) => {
            stats.reject(LogBatchBuilder::NOUN, why);
            return Ok(());
        }
    };
    // The record is filed by the time the sender gave, else by the time it
    // was observed.
    let filed = if time != 0 { time } else { observed };
    if filed == 0 {
        stats.reject(LogBatchBuilder::NOUN, NO_TIME);
        return Ok(());
    }
    // The time is stored as a signed number: a larger one would be a negative
    // time, in the far past, and retention would delete the record after it
    // was acknowledged.
    if filed > i64::MAX as u64 {
        stats.reject(LogBatchBuilder::NOUN, TIME_TOO_LATE);
        return Ok(());
    }

    let keys = OriginKeys::combine(
        &current_keys(builder, &mut resource.keys, &resource.origin),
        &current_keys(builder, &mut scope.keys, &scope.origin),
    );
    builder.append_record(
        &LogRecord {
            time_ns: filed as i64,
            time_unix_nano: time as i64,
            observed_time_unix_nano: observed as i64,
            severity_number: severity,
            severity_text,
            body: value,
            attrs: &scratch.attrs,
            dropped_attributes_count: dropped_attrs,
            flags,
            trace_id,
            span_id,
            event_name,
            // The engine sets `arrival` and `seq`.
            ..LogRecord::default()
        },
        &keys,
    );
    stats.rows += 1;
    if builder.is_full() {
        stats.bytes_copied += builder.value_bytes() as u64;
        batches.push(builder.finish());
    }
    Ok(())
}

const NO_TIME: &str = "time_unix_nano and observed_time_unix_nano are both zero";
const TIME_TOO_LATE: &str = "its time is past the year 2262";

#[cfg(test)]
mod tests {
    use super::*;

    /// `Seen` indexes its rows by the column's position in `PROMOTED`.
    #[test]
    fn promoted_table_is_indexed_by_column() {
        for (i, (col, names)) in PROMOTED.iter().enumerate() {
            assert_eq!(*col as usize, i);
            assert!(!names.is_empty() && names.len() <= MAX_NAMES);
            assert_eq!(names[0], PROMOTED_KEYS[i].1);
        }
    }

    /// The names tried for each column are exactly these, current key first.
    #[test]
    fn promoted_names_are_exactly_the_expected_lists() {
        let want: [&[&str]; 12] = [
            &["gen_ai.operation.name"],
            &["gen_ai.provider.name", "gen_ai.system"],
            &["gen_ai.request.model"],
            &["gen_ai.response.model"],
            &["gen_ai.usage.input_tokens", "gen_ai.usage.prompt_tokens"],
            &[
                "gen_ai.usage.output_tokens",
                "gen_ai.usage.completion_tokens",
            ],
            &["gen_ai.conversation.id"],
            &["session.id"],
            &["user.id"],
            &["gen_ai.agent.name"],
            &["gen_ai.tool.name"],
            &["error.type"],
        ];
        for (i, (_, names)) in PROMOTED.iter().enumerate() {
            assert_eq!(*names, want[i]);
        }
    }

    /// A list of names that is too long, or that does not start with the key,
    /// stops the table from being built.
    #[test]
    #[should_panic(expected = "MAX_NAMES")]
    fn too_many_names_for_a_column_panic() {
        check_names("a", &["a", "b", "c", "d"]);
    }

    #[test]
    #[should_panic(expected = "start with the key")]
    fn names_not_starting_with_the_key_panic() {
        check_names("a", &["b", "a"]);
    }
}
