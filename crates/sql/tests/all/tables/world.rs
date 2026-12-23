//! A database with rows in parts, in the buffer being flushed and in the active buffer, built through the
//! engine's ingest API, and a SQL engine over it.

use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, LogBatchBuilder, LogRecord, MetricBatchBuilder, MetricRecord, Origin,
    RecordDecoder, SpanBatchBuilder, SpanId, SpanRecord, TraceId,
};
use nwdb_engine::{Annotation, Engine, Stage};
use nwdb_sql::{EngineSource, Limits, ReadStats, Sql};

use super::common::{self, LOG_TAG, METRIC_FULL_TAG, TAG};

/// Blocks a flush right after it froze the buffer, so that the buffer being flushed stays visible.
#[derive(Default)]
pub struct Gate {
    state: Mutex<(bool, bool, bool)>,
    changed: Condvar,
}

impl Gate {
    fn hook(&self, stage: Stage) {
        if stage != Stage::FlushFrozen {
            return;
        }
        let mut s = self.state.lock().unwrap();
        if !s.0 {
            return;
        }
        s.1 = true;
        self.changed.notify_all();
        let (s, timeout) = self
            .changed
            .wait_timeout_while(s, Duration::from_secs(60), |s| !s.2)
            .unwrap();
        drop(s);
        assert!(!timeout.timed_out(), "the flush was never released");
    }
}

/// The log tag of the test profile records. No test reopens a database that holds one, so nothing has
/// to decode them.
const PROFILE_TAG: u8 = 7;

struct NoReplay;

impl RecordDecoder for NoReplay {
    fn decode(&self, _: &[u8]) -> nwdb_core::Result<Vec<RecordBatch>> {
        Ok(Vec::new())
    }
}

pub fn ingest_profiles(e: &Engine, batch: RecordBatch) {
    wait_ingest(e, PROFILE_TAG, vec![batch]);
}

pub struct World {
    pub engine: Engine,
    /// Keeps the directory of the database alive.
    #[allow(dead_code)]
    pub dir: tempfile::TempDir,
    pub sql: Sql,
    pub stats: Arc<ReadStats>,
    gate: Arc<Gate>,
    flusher: Option<JoinHandle<()>>,
}

impl World {
    pub fn open() -> World {
        Self::open_with(Limits::default())
    }

    pub fn open_with(limits: Limits) -> World {
        let dir = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let mut o = common::opts(dir.path());
        let g = gate.clone();
        o.stage_hook = Some(Arc::new(move |stage| {
            g.hook(stage);
            Ok(())
        }));
        let mut decoders = common::decoders();
        decoders.push((PROFILE_TAG, Arc::new(NoReplay)));
        let engine = Engine::open(o, decoders).expect("open");
        let source = Arc::new(EngineSource::new(engine.clone()));
        let stats = source.stats();
        World {
            engine,
            dir,
            sql: Sql::new(source, limits),
            stats,
            gate,
            flusher: None,
        }
    }

    /// Starts a flush and holds it right after it froze the buffer: what was ingested so far is in the
    /// buffer being flushed, what is ingested next is in the active buffer.
    pub fn freeze(&mut self) {
        assert!(self.flusher.is_none());
        {
            let mut s = self.gate.state.lock().unwrap();
            *s = (true, false, false);
        }
        let e = self.engine.clone();
        self.flusher = Some(std::thread::spawn(move || e.flush().unwrap()));
        let s = self.gate.state.lock().unwrap();
        let (_s, t) = self
            .gate
            .changed
            .wait_timeout_while(s, Duration::from_secs(60), |s| !s.1)
            .unwrap();
        assert!(!t.timed_out(), "the flush never froze the buffer");
    }

    /// Lets the held flush finish.
    pub fn thaw(&mut self) {
        {
            let mut s = self.gate.state.lock().unwrap();
            s.2 = true;
            self.gate.changed.notify_all();
        }
        if let Some(f) = self.flusher.take() {
            f.join().unwrap();
        }
    }

    pub fn flush(&self) {
        self.engine.flush().unwrap();
    }
}

impl Drop for World {
    fn drop(&mut self) {
        self.thaw();
    }
}

fn wait_ingest(e: &Engine, tag: u8, batches: Vec<RecordBatch>) {
    let (tx, rx) = mpsc::channel();
    e.ingest(tag, Vec::new(), batches, move |r| {
        let _ = tx.send(r);
    })
    .unwrap();
    rx.recv_timeout(Duration::from_secs(60))
        .expect("acknowledged")
        .unwrap();
}

pub fn tid(t: u128) -> TraceId {
    TraceId(t.to_be_bytes())
}

pub fn sid(s: u64) -> SpanId {
    SpanId(s.to_be_bytes())
}

/// A span with every column that SQL shows given a value, built by the tests from plain fields.
#[derive(Clone, Debug)]
pub struct Sp {
    pub trace: u128,
    pub span: u64,
    pub parent: Option<u64>,
    pub name: String,
    pub start: i64,
    pub end: i64,
    pub service: Option<String>,
    pub model: Option<String>,
    pub input: Option<i64>,
    pub output: Option<i64>,
    pub attrs: Vec<u8>,
    pub events: Option<Vec<u8>>,
    pub links: Option<Vec<u8>>,
    pub resource: Option<Vec<u8>>,
    pub scope: Option<Vec<u8>>,
    pub flags: u32,
    pub dropped: u32,
}

impl Sp {
    pub fn new(trace: u128, span: u64, start: i64) -> Sp {
        Sp {
            trace,
            span,
            parent: (span != 1).then_some(1),
            name: format!("op-{span}"),
            start,
            end: start + 10,
            service: Some("svc".into()),
            model: None,
            input: None,
            output: None,
            attrs: Vec::new(),
            events: None,
            links: None,
            resource: None,
            scope: None,
            flags: 0,
            dropped: 0,
        }
    }
}

pub fn span_batch(spans: &[Sp]) -> RecordBatch {
    let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
    for s in spans {
        b.append(&SpanRecord {
            trace_id: tid(s.trace),
            span_id: sid(s.span),
            parent_span_id: s.parent.map(sid),
            name: &s.name,
            kind: 2,
            start_ns: s.start,
            end_ns: s.end,
            status_code: 1,
            status_message: Some("ok"),
            trace_state: Some("k=v"),
            flags: s.flags,
            service_name: s.service.as_deref(),
            scope_name: Some("scope"),
            scope_version: Some("1.2"),
            resource_schema_url: Some("https://example.test/r"),
            scope_schema_url: Some("https://example.test/s"),
            operation: Some("chat"),
            provider: Some("acme"),
            request_model: s.model.as_deref(),
            response_model: s.model.as_deref(),
            input_tokens: s.input,
            output_tokens: s.output,
            conversation_id: Some("conv"),
            session_id: Some("sess"),
            user_id: Some("user"),
            agent_name: Some("agent"),
            tool_name: Some("tool"),
            error_type: None,
            resource: s.resource.as_deref(),
            scope: s.scope.as_deref(),
            attrs: &s.attrs,
            events: s.events.as_deref(),
            links: s.links.as_deref(),
            dropped_attributes_count: s.dropped,
            dropped_events_count: s.dropped + 1,
            dropped_links_count: s.dropped + 2,
            arrival: 0,
        });
    }
    b.finish()
}

pub fn ingest_spans(e: &Engine, spans: &[Sp]) {
    wait_ingest(e, TAG, vec![span_batch(spans)]);
}

/// One log record's content.
#[derive(Clone, Debug)]
pub struct Lg {
    pub time: i64,
    pub sent: i64,
    pub observed: i64,
    pub trace: Option<u128>,
    pub span: Option<u64>,
    pub body: Option<Vec<u8>>,
    pub attrs: Vec<u8>,
    pub service: Option<String>,
    pub resource: Option<Vec<u8>>,
    pub scope: Option<Vec<u8>>,
}

impl Lg {
    pub fn new(time: i64) -> Lg {
        Lg {
            time,
            sent: time,
            observed: time + 1,
            trace: None,
            span: None,
            body: None,
            attrs: Vec::new(),
            service: Some("svc".into()),
            resource: None,
            scope: None,
        }
    }
}

pub fn log_batch(rows: &[Lg]) -> RecordBatch {
    let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
    for r in rows {
        b.append(
            &LogRecord {
                time_ns: r.time,
                time_unix_nano: r.sent,
                observed_time_unix_nano: r.observed,
                severity_number: 9,
                severity_text: Some("INFO"),
                body: r.body.as_deref(),
                attrs: &r.attrs,
                dropped_attributes_count: 3,
                flags: 1,
                trace_id: r.trace.map(tid),
                span_id: r.span.map(sid),
                event_name: Some("ev"),
                arrival: 0,
                seq: 0,
            },
            &Origin {
                resource: r.resource.as_deref(),
                service_name: r.service.as_deref(),
                resource_schema_url: Some("https://example.test/r"),
                scope: r.scope.as_deref(),
                scope_name: Some("scope"),
                scope_version: Some("1.2"),
                scope_schema_url: None,
            },
        );
    }
    b.finish()
}

pub fn ingest_logs(e: &Engine, rows: &[Lg]) {
    wait_ingest(e, LOG_TAG, vec![log_batch(rows)]);
}

/// One metric point's content.
#[derive(Clone, Debug)]
pub struct Pt {
    pub name: String,
    pub kind: u8,
    pub temporality: u8,
    pub monotonic: bool,
    pub attrs: Vec<u8>,
    pub metadata: Option<Vec<u8>>,
    pub resource: Option<Vec<u8>>,
    pub scope: Option<Vec<u8>>,
    pub series: [u8; 16],
    pub time: i64,
    pub start: i64,
    pub flags: u32,
    pub int: Option<i64>,
    pub double: Option<f64>,
    pub count: Option<u64>,
    pub bounds: Option<Vec<f64>>,
    pub buckets: Option<Vec<u64>>,
    pub exemplars: Option<Vec<u8>>,
}

impl Pt {
    /// An integer gauge point of the series `series` of the metric `name`.
    pub fn gauge(name: &str, series: u8, time: i64, value: i64) -> Pt {
        Pt {
            name: name.into(),
            kind: common::GAUGE,
            temporality: 0,
            monotonic: false,
            attrs: Vec::new(),
            metadata: None,
            resource: None,
            scope: None,
            series: [series; 16],
            time,
            start: 0,
            flags: 0,
            int: Some(value),
            double: None,
            count: None,
            bounds: None,
            buckets: None,
            exemplars: None,
        }
    }
}

pub fn metric_batch(rows: &[Pt]) -> RecordBatch {
    let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
    for r in rows {
        b.append(
            &MetricRecord {
                name: &r.name,
                unit: "1",
                description: Some("a metric"),
                metadata: r.metadata.as_deref(),
                kind: r.kind,
                temporality: r.temporality,
                monotonic: r.monotonic,
                attrs: &r.attrs,
                series_id: r.series,
                time_ns: r.time,
                start_ns: r.start,
                flags: r.flags,
                int_value: r.int,
                double_value: r.double,
                count: r.count,
                bounds: r.bounds.as_deref(),
                bucket_counts: r.buckets.as_deref(),
                exemplars: r.exemplars.as_deref(),
                ..MetricRecord::default()
            },
            &Origin {
                resource: r.resource.as_deref(),
                service_name: Some("svc"),
                resource_schema_url: None,
                scope: r.scope.as_deref(),
                scope_name: Some("scope"),
                scope_version: None,
                scope_schema_url: None,
            },
        );
    }
    b.finish()
}

pub fn ingest_points(e: &Engine, rows: &[Pt]) {
    wait_ingest(e, METRIC_FULL_TAG, vec![metric_batch(rows)]);
}

/// A score on a trace (or a span of it).
pub fn score(trace: u128, span: Option<u64>, name: &str, source: &str, value: f64) -> Annotation {
    common::score(trace, span, name, source, value)
}

pub fn annotate(e: &Engine, items: Vec<Annotation>) {
    common::annotate(e, items);
}
