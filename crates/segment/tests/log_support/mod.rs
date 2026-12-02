//! Helpers for the log part tests, as a module of each test file that uses
//! them: a model of the rows, a generator of them in
//! the order a part needs, a splitter for bodies and attributes, and the
//! generator of queries and the brute-force answer to them.
#![allow(dead_code)]

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, LogBatchBuilder, LogColumns, LogRecord, Origin, PartMeta, PayloadSplitter,
    RawColumn, SpanId, TraceId, part_dir_name,
};
use nwdb_payload::json_search_text;
use nwdb_segment::{LogPartReader, LogPartWriter, WriterOptions};
use nwdb_textindex::{Query, contains_token, phrase_matches, tokens};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, RngCore};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const WINDOW_START: i64 = 1_700_000_000_000_000_000;
pub const WINDOW_NS: i64 = 900_000_000_000;

// ------------------------------------------------------------- splitter ---

/// Appends the protobuf varint of `n`.
pub fn varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push((n & 0x7f) as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn read_varint(b: &[u8]) -> Option<(usize, usize)> {
    let (mut n, mut shift) = (0usize, 0);
    for (i, &byte) in b.iter().enumerate().take(4) {
        n |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((n, i + 1));
        }
        shift += 7;
    }
    None
}

/// The text of a body that is one string value (`AnyValue.string_value`).
pub fn body_text(body: &[u8]) -> Option<Range<usize>> {
    if body.first() != Some(&0x0a) {
        return None;
    }
    let (len, used) = read_varint(&body[1..])?;
    (len > 0 && 1 + used + len == body.len()).then_some(1 + used..body.len())
}

fn lines(value: &[u8]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut at = 0;
    for line in value.split(|&b| b == b'\n') {
        if !line.is_empty() {
            out.push(at..at + line.len());
        }
        at += line.len() + 1;
    }
    out
}

/// Cuts the text of a string body, and the lines of the attributes.
pub struct LogSplitter;

impl PayloadSplitter for LogSplitter {
    fn cuts(&self, column: RawColumn, value: &[u8], cuts: &mut Vec<Range<usize>>) {
        match column {
            RawColumn::Body => cuts.extend(body_text(value)),
            _ => cuts.extend(lines(value)),
        }
    }
}

pub fn options() -> WriterOptions {
    WriterOptions {
        splitter: Some(Arc::new(LogSplitter)),
        ..WriterOptions::default()
    }
}

// ----------------------------------------------------------------- data ---

/// One of the origins the rows are given.
pub struct OriginData {
    resource: Option<Vec<u8>>,
    service: Option<&'static str>,
    resource_url: Option<&'static str>,
    scope: Option<Vec<u8>>,
    scope_name: Option<&'static str>,
    scope_version: Option<&'static str>,
    scope_url: Option<&'static str>,
}

impl OriginData {
    pub fn origin(&self) -> Origin<'_> {
        Origin {
            resource: self.resource.as_deref(),
            service_name: self.service,
            resource_schema_url: self.resource_url,
            scope: self.scope.as_deref(),
            scope_name: self.scope_name,
            scope_version: self.scope_version,
            scope_schema_url: self.scope_url,
        }
    }

    /// Bytes of the origin values, as the measure of a batch counts them.
    pub fn value_bytes(&self) -> u64 {
        let n = |s: Option<&str>| s.map_or(0, str::len) as u64;
        let b = |s: &Option<Vec<u8>>| s.as_ref().map_or(0, Vec::len) as u64;
        b(&self.resource)
            + n(self.service)
            + n(self.resource_url)
            + b(&self.scope)
            + n(self.scope_name)
            + n(self.scope_version)
            + n(self.scope_url)
    }
}

pub fn origins() -> Vec<OriginData> {
    vec![
        OriginData {
            resource: None,
            service: None,
            resource_url: None,
            scope: None,
            scope_name: None,
            scope_version: None,
            scope_url: None,
        },
        OriginData {
            resource: Some(b"\x0a\x05hello".to_vec()),
            service: Some("svc-a"),
            resource_url: Some("https://example.test/1"),
            scope: Some(b"\x0a\x03lib".to_vec()),
            scope_name: Some("lib"),
            scope_version: Some("1.0"),
            scope_url: None,
        },
        OriginData {
            resource: None,
            service: Some("svc-b"),
            resource_url: None,
            scope: None,
            scope_name: None,
            scope_version: None,
            scope_url: None,
        },
        OriginData {
            resource: Some(vec![7u8; 3000]),
            service: Some("svc-c"),
            resource_url: None,
            scope: None,
            scope_name: Some("other"),
            scope_version: None,
            scope_url: Some("https://example.test/2"),
        },
    ]
}

/// A log record as the tests model it.
#[derive(Clone, Debug, PartialEq)]
pub struct Rec {
    pub time_ns: i64,
    pub arrival: u64,
    pub seq: u32,
    pub time_unix_nano: i64,
    pub observed: i64,
    pub severity: i32,
    pub severity_text: Option<String>,
    pub body: Option<Vec<u8>>,
    pub attrs: Vec<u8>,
    pub dropped: u32,
    pub flags: u32,
    pub trace: Option<TraceId>,
    pub span: Option<SpanId>,
    pub event_name: Option<String>,
    /// Index into [`origins`].
    pub origin: usize,
}

impl Rec {
    pub fn key(&self) -> (i64, u64, u32) {
        (self.time_ns, self.arrival, self.seq)
    }

    pub fn record(&self) -> LogRecord<'_> {
        LogRecord {
            time_ns: self.time_ns,
            time_unix_nano: self.time_unix_nano,
            observed_time_unix_nano: self.observed,
            severity_number: self.severity,
            severity_text: self.severity_text.as_deref(),
            body: self.body.as_deref(),
            attrs: &self.attrs,
            dropped_attributes_count: self.dropped,
            flags: self.flags,
            trace_id: self.trace,
            span_id: self.span,
            event_name: self.event_name.as_deref(),
            arrival: self.arrival,
            seq: self.seq,
        }
    }

    /// The pieces the writer stores for the row, as the index has them: the
    /// text of a string body and every line of the attributes.
    pub fn pieces(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if let Some(body) = &self.body
            && let Some(text) = body_text(body)
        {
            out.push(json_search_text(&body[text]).into_owned());
        }
        for line in lines(&self.attrs) {
            out.push(json_search_text(&self.attrs[line]).into_owned());
        }
        out
    }

    /// What a read of the row alone holds, as the byte measure of a batch
    /// counts it: its strings and binaries, 4 bytes for each origin key, and
    /// its origin's values.
    pub fn value_bytes(&self, origins: &[OriginData]) -> u64 {
        let n = |s: &Option<String>| s.as_ref().map_or(0, String::len) as u64;
        n(&self.severity_text)
            + n(&self.event_name)
            + self.body.as_ref().map_or(0, Vec::len) as u64
            + self.attrs.len() as u64
            + 28
            + origins[self.origin].value_bytes()
    }
}

pub fn batch_of(rows: &[Rec]) -> RecordBatch {
    let origins = origins();
    let mut b = LogBatchBuilder::new(BatchLimits {
        max_rows: 1 << 30,
        max_bytes: 1 << 40,
    });
    for r in rows {
        b.append(&r.record(), &origins[r.origin].origin());
    }
    b.finish()
}

/// Every row of a batch as the model has it.
pub fn recs_of(batch: &RecordBatch) -> Vec<Rec> {
    let origins = origins();
    let columns = LogColumns::try_new(batch).unwrap();
    (0..columns.len())
        .map(|i| {
            let r = columns.record(i);
            let origin = columns.origin(i);
            Rec {
                time_ns: r.time_ns,
                arrival: r.arrival,
                seq: r.seq,
                time_unix_nano: r.time_unix_nano,
                observed: r.observed_time_unix_nano,
                severity: r.severity_number,
                severity_text: r.severity_text.map(str::to_string),
                body: r.body.map(<[u8]>::to_vec),
                attrs: r.attrs.to_vec(),
                dropped: r.dropped_attributes_count,
                flags: r.flags,
                trace: r.trace_id,
                span: r.span_id,
                event_name: r.event_name.map(str::to_string),
                origin: origins
                    .iter()
                    .position(|o| o.origin() == origin)
                    .expect("a known origin"),
            }
        })
        .collect()
}

/// Every row of the part.
pub fn read_all(r: &LogPartReader) -> Vec<Rec> {
    r.read_rows(0, r.row_count(), None)
        .unwrap()
        .iter()
        .flat_map(recs_of)
        .collect()
}

pub fn part_dir(parts: &Path, id: u64) -> PathBuf {
    parts.join(part_dir_name(id))
}

/// Writes `rows` in batches of `batch_rows` as part `id` of the standard
/// window and opens it.
pub fn write_part(
    parts: &Path,
    id: u64,
    rows: &[Rec],
    batch_rows: usize,
    options: WriterOptions,
) -> (PartMeta, LogPartReader) {
    let mut w = LogPartWriter::create(parts, id, WINDOW_START, WINDOW_NS, options).unwrap();
    for chunk in rows.chunks(batch_rows.max(1)) {
        w.write(&batch_of(chunk)).unwrap();
    }
    let meta = w.finish(0).unwrap();
    let reader = LogPartReader::open(part_dir(parts, id), &meta).unwrap();
    (meta, reader)
}

pub fn trace_of(n: u64) -> TraceId {
    // Spread over the whole range, so that the order is not the order of `n`.
    TraceId((u128::from(n).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835)).to_be_bytes())
}

// ---------------------------------------------------------------- world ---

pub const COMMON: &[&str] = &[
    "error",
    "Timeout",
    "user",
    "assistant",
    "SYSTEM",
    "tool",
    "weather",
    "paris",
    "london",
    "the",
    "a",
    "of",
    "retry",
    "connection",
    "refused",
    "payment",
    "invoice",
    "prompt",
    "answer",
    "go",
    "now",
    "please",
    "model",
    "token",
    "café",
    "日本語",
];

pub struct World {
    pub words: Vec<String>,
    pub messages: Vec<String>,
}

pub fn world(rng: &mut StdRng) -> World {
    let mut words: Vec<String> = COMMON.iter().map(|w| (*w).to_string()).collect();
    words.extend((0..60).map(|i| format!("zq{i:03}")));
    let mut messages = Vec::new();
    for i in 0..50 {
        let n = rng.random_range(1..14);
        let sentence = (0..n)
            .map(|_| words.choose(rng).unwrap().as_str())
            .collect::<Vec<_>>()
            .join(" ");
        messages.push(match i % 5 {
            0 => ["ok", "yes", "no", "done", "timeout"][rng.random_range(0..5)].to_string(),
            1 => format!(r#"{{"role":"user","content":"{sentence}"}}"#),
            _ => sentence,
        });
    }
    World { words, messages }
}

/// The encoded `AnyValue` of one of the shapes a body can have, or none.
fn body(rng: &mut StdRng, w: &World) -> Option<Vec<u8>> {
    let string = |text: &[u8]| {
        let mut v = vec![0x0a];
        varint(&mut v, text.len());
        v.extend_from_slice(text);
        v
    };
    Some(match rng.random_range(0..14) {
        0 => return None,
        // string_value, short, long (a piece of kilobytes) and empty
        1..=5 => string(w.messages.choose(rng).unwrap().as_bytes()),
        6 => {
            let mut text = String::new();
            while text.len() < 3000 {
                text.push_str(w.messages.choose(rng).unwrap());
                text.push(' ');
            }
            string(text.as_bytes())
        }
        7 => string(b""),
        // bool_value, int_value, double_value
        8 => vec![0x10, rng.random_range(0..2)],
        9 => {
            let mut v = vec![0x18];
            varint(&mut v, rng.random_range(0..1_000_000));
            v
        }
        10 => {
            let mut v = vec![0x21];
            v.extend_from_slice(&rng.random_range(-1e6..1e6f64).to_le_bytes());
            v
        }
        // bytes_value, array_value and kvlist_value (strings inside stay
        // inline), and an AnyValue with no field at all
        11 => {
            let mut v = vec![0x3a];
            let n = rng.random_range(0..40);
            varint(&mut v, n);
            v.extend((0..n).map(|_| rng.random::<u8>()));
            v
        }
        12 => {
            let inner = string(w.messages.choose(rng).unwrap().as_bytes());
            let mut v = vec![if rng.random_bool(0.5) { 0x2a } else { 0x32 }];
            let mut payload = vec![0x0a];
            varint(&mut payload, inner.len());
            payload.extend(inner);
            varint(&mut v, payload.len());
            v.extend(payload);
            v
        }
        _ => Vec::new(),
    })
}

fn attrs(rng: &mut StdRng, w: &World) -> Vec<u8> {
    let n = rng.random_range(0..4);
    (0..n)
        .map(|_| w.messages.choose(rng).unwrap().clone())
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes()
}

/// `n` rows in strictly increasing key order inside the window, equal times
/// common. Some have no trace id; the others are in `traces` traces.
pub fn rows(rng: &mut StdRng, w: &World, n: usize, traces: u64) -> Vec<Rec> {
    let mut out = Vec::with_capacity(n);
    let (mut time, mut arrival, mut seq) = (WINDOW_START + 1000, 1u64, 0u32);
    for i in 0..n {
        if i > 0 {
            match rng.random_range(0..10) {
                0..=3 => seq += 1,
                4..=5 => {
                    arrival += rng.random_range(1..5);
                    seq = rng.random_range(0..3);
                }
                _ => {
                    time += rng.random_range(1..2_000_000);
                    arrival += rng.random_range(1..5);
                    seq = 0;
                }
            }
        }
        out.push(Rec {
            time_ns: time,
            arrival,
            seq,
            time_unix_nano: time - rng.random_range(0..100),
            observed: time + rng.random_range(0..100),
            severity: rng.random_range(0..25),
            severity_text: rng.random_bool(0.5).then(|| "INFO".to_string()),
            body: body(rng, w),
            attrs: attrs(rng, w),
            dropped: rng.random_range(0..3),
            flags: rng.random_range(0..2),
            trace: (traces > 0 && rng.random_bool(0.75))
                .then(|| trace_of(rng.random_range(0..traces))),
            span: rng.random_bool(0.5).then(|| {
                let mut s = [0u8; 8];
                rng.fill_bytes(&mut s);
                SpanId(s)
            }),
            event_name: rng.random_bool(0.2).then(|| "event".to_string()),
            origin: rng.random_range(0..4),
        });
    }
    out
}

// ---------------------------------------------------------------- query ---

fn token_has_prefix(piece: &[u8], prefix: &str) -> bool {
    tokens(piece).any(|t| t.raw().to_ascii_lowercase().starts_with(prefix.as_bytes()))
}

/// Whether a row with these pieces matches: the brute-force definition.
pub fn matches(q: &Query, pieces: &[Vec<u8>]) -> bool {
    match q {
        Query::Term(t) => pieces.iter().any(|p| contains_token(p, t.as_bytes())),
        Query::Prefix(p) => pieces.iter().any(|piece| token_has_prefix(piece, p)),
        Query::Phrase(toks) => pieces.iter().any(|p| phrase_matches(p, toks)),
        Query::And(v) => v.iter().all(|q| matches(q, pieces)),
        Query::Or(v) => v.iter().any(|q| matches(q, pieces)),
        Query::Not(q) => !matches(q, pieces),
    }
}

pub fn brute(q: &Query, rows: &[Rec]) -> Vec<u32> {
    rows.iter()
        .enumerate()
        .filter(|(_, r)| matches(q, &r.pieces()))
        .map(|(i, _)| i as u32)
        .collect()
}

fn some_tokens(rng: &mut StdRng, w: &World) -> Vec<String> {
    loop {
        let m = w.messages.choose(rng).unwrap();
        let t: Vec<String> = tokens(m.as_bytes())
            .map(|t| String::from_utf8_lossy(&t.raw().to_ascii_lowercase()).into_owned())
            .collect();
        if !t.is_empty() {
            return t;
        }
    }
}

fn leaf(rng: &mut StdRng, w: &World) -> Query {
    let t = some_tokens(rng, w);
    match rng.random_range(0..10) {
        0..=3 => Query::Term(t.choose(rng).unwrap().clone()),
        4 => Query::Term(format!("absent{}", rng.random_range(0..5))),
        5 | 6 => {
            let word = t.choose(rng).unwrap();
            let chars: Vec<(usize, char)> = word.char_indices().collect();
            if chars.len() < 2 {
                return Query::Term(word.clone());
            }
            let n = rng.random_range(2..=chars.len().min(5));
            let end = chars.get(n).map_or(word.len(), |&(i, _)| i);
            Query::Prefix(word[..end].to_string())
        }
        7 => Query::Prefix("zq".to_string()),
        _ => {
            let len = rng.random_range(1..=4).min(t.len());
            let at = rng.random_range(0..=t.len() - len);
            Query::Phrase(t[at..at + len].to_vec())
        }
    }
}

pub fn query(rng: &mut StdRng, w: &World, depth: u32) -> Query {
    if depth == 0 || rng.random_bool(0.35) {
        return leaf(rng, w);
    }
    let operands = |rng: &mut StdRng| -> Vec<Query> {
        (0..rng.random_range(2..=3))
            .map(|_| query(rng, w, depth - 1))
            .collect()
    };
    match rng.random_range(0..4) {
        0 => Query::And(operands(rng)),
        1 => Query::Or(operands(rng)),
        2 => Query::Not(Box::new(query(rng, w, depth - 1))),
        _ => {
            let mut v = operands(rng);
            v.push(Query::Not(Box::new(leaf(rng, w))));
            Query::And(v)
        }
    }
}
