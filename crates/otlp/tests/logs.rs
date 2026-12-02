//! The logs decoder against the reference protobuf implementation, its
//! rejections and limits, damaged input, the splitter on
//! bodies and the JSON of a body.

mod common;

use arrow_array::RecordBatch;
use common::*;
use nwdb_core::{BatchLimits, Error, LogColumns, LogRecord, PayloadSplitter, RawColumn};
use nwdb_otlp::{
    DecodeStats, LogDecoder, MIN_BODY_LEAF_BYTES, OtlpSplitter, RECORD_TAG_OTLP_LOGS,
    write_any_value,
};
use nwdb_payload::rope;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord as RefRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use rand::Rng;
use rand::rngs::StdRng;

const CASES: u64 = 150;

fn decoder() -> LogDecoder {
    LogDecoder::new(BatchLimits::DEFAULT)
}

fn rows(batches: &[RecordBatch]) -> Vec<LogRecord<'_>> {
    let mut out = Vec::new();
    for b in batches {
        let cols = LogColumns::try_new(b).expect("log schema");
        out.extend((0..cols.len()).map(|i| cols.record(i)));
    }
    out
}

fn non_empty(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

// ---- random requests ----

fn rand_id(rng: &mut StdRng, len: usize) -> Vec<u8> {
    match rng.random_range(0..6) {
        0 => Vec::new(),
        1 => vec![0; len],
        2 => (0..len + 1).map(|_| rng.random()).collect(),
        3 => (0..len - 1).map(|_| rng.random()).collect(),
        // Never all zero: a random id that is zero has probability 2^-64.
        _ => (0..len).map(|_| rng.random::<u8>() | 1).collect(),
    }
}

fn rand_time(rng: &mut StdRng) -> u64 {
    match rng.random_range(0..4) {
        0 => 0,
        1 => u64::MAX - rng.random_range(0..4),
        2 => 1 << 63,
        _ => rng.random_range(1..=1 << 62),
    }
}

fn rand_record(rng: &mut StdRng) -> RefRecord {
    RefRecord {
        time_unix_nano: rand_time(rng),
        observed_time_unix_nano: rand_time(rng),
        severity_number: rng.random_range(0..25),
        severity_text: rand_string(rng),
        body: match rng.random_range(0..4) {
            0 => None,
            _ => Some(rand_any(rng, 0)),
        },
        attributes: rand_attrs(rng),
        dropped_attributes_count: rng.random_range(0..3),
        flags: if rng.random_bool(0.3) {
            rng.random()
        } else {
            0
        },
        trace_id: rand_id(rng, 16),
        span_id: rand_id(rng, 8),
        event_name: rand_string(rng),
    }
}

fn rand_logs_request(rng: &mut StdRng) -> ExportLogsServiceRequest {
    let resource_logs = (0..rng.random_range(0..4))
        .map(|_| ResourceLogs {
            resource: match rng.random_range(0..5) {
                0 => None,
                1 => Some(Resource::default()),
                _ => Some(rand_resource(rng)),
            },
            scope_logs: (0..rng.random_range(0..4))
                .map(|_| ScopeLogs {
                    scope: match rng.random_range(0..4) {
                        0 => None,
                        1 => Some(InstrumentationScope::default()),
                        _ => Some(InstrumentationScope {
                            name: rand_string(rng),
                            version: rand_string(rng),
                            attributes: rand_attrs(rng),
                            dropped_attributes_count: rng.random_range(0..2),
                        }),
                    },
                    log_records: (0..rng.random_range(0..6))
                        .map(|_| rand_record(rng))
                        .collect(),
                    schema_url: rand_string(rng),
                })
                .collect(),
            schema_url: rand_string(rng),
        })
        .collect();
    ExportLogsServiceRequest { resource_logs }
}

/// What the decoder must keep of a record, or why it must refuse it.
fn refusal(r: &RefRecord) -> Option<&'static str> {
    if ![0, 16].contains(&r.trace_id.len()) {
        Some("trace_id is not 16 bytes")
    } else if ![0, 8].contains(&r.span_id.len()) {
        Some("span_id is not 8 bytes")
    } else if r.time_unix_nano == 0 && r.observed_time_unix_nano == 0 {
        Some("time_unix_nano and observed_time_unix_nano are both zero")
    } else if filing_time(r) > i64::MAX as u64 {
        Some("its time is past the year 2262")
    } else {
        None
    }
}

/// The time a record is filed under: the time it states, else the time it
/// was observed.
fn filing_time(r: &RefRecord) -> u64 {
    if r.time_unix_nano != 0 {
        r.time_unix_nano
    } else {
        r.observed_time_unix_nano
    }
}

fn check_row(
    got: &LogRecord<'_>,
    origin: &nwdb_core::Origin<'_>,
    resource: &Option<Resource>,
    scope: &Option<InstrumentationScope>,
    schema_urls: (&str, &str),
    want: &RefRecord,
) {
    assert_eq!(got.time_ns, filing_time(want) as i64);
    assert_eq!(got.time_unix_nano, want.time_unix_nano as i64);
    assert_eq!(
        got.observed_time_unix_nano,
        want.observed_time_unix_nano as i64
    );
    assert_eq!(got.severity_number, want.severity_number);
    assert_eq!(got.severity_text, non_empty(&want.severity_text));
    match (&want.body, got.body) {
        (None, b) => assert!(b.is_none()),
        (Some(w), Some(b)) => assert_eq!(&AnyValue::decode(b).unwrap(), w),
        (Some(_), None) => panic!("a body that was sent is missing"),
    }
    let attrs: Vec<KeyValue> = split_prefixed(got.attrs)
        .into_iter()
        .map(|b| KeyValue::decode(b).unwrap())
        .collect();
    assert_eq!(attrs, want.attributes);
    assert_eq!(got.dropped_attributes_count, want.dropped_attributes_count);
    assert_eq!(got.flags, want.flags);
    let id = |v: &[u8]| (!v.iter().all(|b| *b == 0)).then(|| v.to_vec());
    assert_eq!(got.trace_id.map(|t| t.0.to_vec()), id(&want.trace_id));
    assert_eq!(got.span_id.map(|s| s.0.to_vec()), id(&want.span_id));
    assert_eq!(got.event_name, non_empty(&want.event_name));
    assert_eq!((got.arrival, got.seq), (0, 0));

    match resource {
        Some(r) => assert_eq!(
            Resource::decode(origin.resource.expect("resource kept")).unwrap(),
            *r
        ),
        None => assert!(origin.resource.is_none()),
    }
    let service = resource.as_ref().and_then(|res| {
        res.attributes
            .iter()
            .rev()
            .find(|kv| kv.key == "service.name")
            .and_then(
                |kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                    Some(Value::StringValue(s)) => Some(s.as_str()),
                    _ => None,
                },
            )
    });
    assert_eq!(origin.service_name, service);
    let scope = scope.as_ref();
    assert_eq!(origin.scope_name, scope.and_then(|s| non_empty(&s.name)));
    assert_eq!(
        origin.scope_version,
        scope.and_then(|s| non_empty(&s.version))
    );
    assert_eq!(origin.resource_schema_url, non_empty(schema_urls.0));
    assert_eq!(origin.scope_schema_url, non_empty(schema_urls.1));
    match scope {
        Some(s) => assert_eq!(origin.scope, Some(s.encode_to_vec().as_slice())),
        None => assert!(origin.scope.is_none()),
    }
}

#[test]
fn random_requests_match_the_reference_types() {
    for seed in 0..CASES {
        let mut rng = rng(seed);
        let req = rand_logs_request(&mut rng);
        let bytes = req.encode_to_vec();
        let (batches, stats) = decoder().decode_with_stats(&bytes).unwrap();
        let got = rows(&batches);
        let mut at = 0;
        let (mut kept, mut refused) = (0u64, 0u64);
        for rl in &req.resource_logs {
            for sl in &rl.scope_logs {
                for r in &sl.log_records {
                    if refusal(r).is_some() {
                        refused += 1;
                        continue;
                    }
                    kept += 1;
                    let cols: Vec<_> = batches
                        .iter()
                        .map(|b| LogColumns::try_new(b).unwrap())
                        .collect();
                    // Find the row in its batch.
                    let (mut b, mut i) = (0, at);
                    while i >= cols[b].len() {
                        i -= cols[b].len();
                        b += 1;
                    }
                    check_row(
                        &got[at],
                        &cols[b].origin(i),
                        &rl.resource,
                        &sl.scope,
                        (&rl.schema_url, &sl.schema_url),
                        r,
                    );
                    at += 1;
                }
            }
        }
        assert_eq!(got.len(), at, "seed {seed}");
        assert_eq!((stats.rows, stats.rejected), (kept, refused), "seed {seed}");
        assert_eq!(
            stats.resources,
            req.resource_logs.len() as u64,
            "seed {seed}"
        );
        assert_eq!(
            stats.scopes,
            req.resource_logs
                .iter()
                .map(|r| r.scope_logs.len() as u64)
                .sum::<u64>()
        );
        // The same rows with and without statistics.
        let plain = decoder().decode(&bytes).unwrap();
        assert_eq!(plain, batches, "seed {seed}");
    }
}

// ---- hand-built requests ----

fn record(fields: &[Vec<u8>]) -> Vec<u8> {
    fields.concat()
}

fn timed(n: u64) -> Vec<u8> {
    f64f(1, n)
}

fn scope_logs(scope: Option<&[u8]>, schema_url: &str, records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(s) = scope {
        out.extend(ld(1, s));
    }
    for r in records {
        out.extend(ld(2, r));
    }
    if !schema_url.is_empty() {
        out.extend(ld(3, schema_url.as_bytes()));
    }
    out
}

fn resource_logs(resource: Option<&[u8]>, schema_url: &str, scopes: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(r) = resource {
        out.extend(ld(1, r));
    }
    for s in scopes {
        out.extend(ld(2, s));
    }
    if !schema_url.is_empty() {
        out.extend(ld(3, schema_url.as_bytes()));
    }
    out
}

fn request(resources: &[Vec<u8>]) -> Vec<u8> {
    resources.iter().flat_map(|r| ld(1, r)).collect()
}

/// One resource with one scope and these records.
fn simple(records: &[Vec<u8>]) -> Vec<u8> {
    request(&[resource_logs(None, "", &[scope_logs(None, "", records)])])
}

fn stats_of(req: &[u8]) -> (Vec<RecordBatch>, DecodeStats) {
    let (b, s) = decoder().decode_with_stats(req).unwrap();
    assert_eq!(decoder().decode(req).unwrap(), b);
    (b, s)
}

#[test]
fn the_tag_is_two() {
    assert_eq!(RECORD_TAG_OTLP_LOGS, 2);
}

#[test]
fn an_empty_request_gives_nothing() {
    let (b, s) = stats_of(&[]);
    assert!(b.is_empty());
    assert_eq!(s, DecodeStats::default());
}

#[test]
fn the_time_rule() {
    let req = simple(&[
        record(&[timed(5), f64f(11, 9)]),
        record(&[f64f(11, 9)]),
        record(&[timed(7)]),
        // Both zero on the wire, spelled out: rejected.
        record(&[timed(0), f64f(11, 0)]),
        record(&[]),
        // The largest time that fits a signed number is filed as it is.
        record(&[timed(i64::MAX as u64)]),
        // A time that is not the filing time is stored as sent, whatever it is.
        record(&[timed(3), f64f(11, u64::MAX)]),
    ]);
    let (b, s) = stats_of(&req);
    assert_eq!((s.rows, s.rejected), (5, 2));
    let r = rows(&b);
    let times: Vec<_> = r
        .iter()
        .map(|r| (r.time_ns, r.time_unix_nano, r.observed_time_unix_nano))
        .collect();
    assert_eq!(
        times,
        [
            (5, 5, 9),
            (9, 0, 9),
            (7, 7, 0),
            (i64::MAX, i64::MAX, 0),
            (3, 3, -1)
        ]
    );
}

#[test]
fn every_rejection_is_counted_with_its_reason_and_the_rest_is_kept() {
    let good = || record(&[timed(1), ld(3, b"INFO")]);
    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "no time",
            record(&[ld(3, b"x")]),
            "record 2 of the request: time_unix_nano and observed_time_unix_nano are both zero",
        ),
        (
            "time past the year 2262",
            record(&[timed(1 << 63)]),
            "record 2 of the request: its time is past the year 2262",
        ),
        (
            "largest time and one more",
            record(&[timed(i64::MAX as u64 + 1), f64f(11, 5)]),
            "record 2 of the request: its time is past the year 2262",
        ),
        (
            "observed time past the year 2262, no time",
            record(&[f64f(11, u64::MAX)]),
            "record 2 of the request: its time is past the year 2262",
        ),
        (
            "short trace id",
            record(&[timed(1), ld(9, &[1; 15])]),
            "record 2 of the request: trace_id is not 16 bytes",
        ),
        (
            "long trace id",
            record(&[timed(1), ld(9, &[1; 17])]),
            "record 2 of the request: trace_id is not 16 bytes",
        ),
        (
            "short span id",
            record(&[timed(1), ld(10, &[1; 7])]),
            "record 2 of the request: span_id is not 8 bytes",
        ),
        (
            "long span id",
            record(&[timed(1), ld(10, &[1; 9])]),
            "record 2 of the request: span_id is not 8 bytes",
        ),
    ];
    for (what, bad, why) in cases {
        let req = simple(&[good(), bad, good()]);
        let (b, s) = stats_of(&req);
        assert_eq!((s.rows, s.rejected), (2, 1), "{what}");
        assert_eq!(s.rejected_reason.as_deref(), Some(why), "{what}");
        assert_eq!(rows(&b).len(), 2, "{what}");
    }
    // Only the first reason is kept, and the position counts all records.
    let req = simple(&[good(), record(&[]), record(&[timed(1), ld(9, &[1])])]);
    let (_, s) = stats_of(&req);
    assert_eq!(s.rejected, 2);
    assert!(
        s.rejected_reason
            .unwrap()
            .starts_with("record 2 of the request: time")
    );
}

#[test]
fn an_origin_over_the_limit_rejects_its_records_only() {
    let big_scope = ld(1, &[b'a'; 100]);
    let req = request(&[
        resource_logs(
            Some(&[b'r'; 101]),
            "",
            &[scope_logs(None, "", &[record(&[timed(1)])])],
        ),
        resource_logs(
            None,
            "",
            &[
                scope_logs(Some(&big_scope), "", &vec![record(&[timed(1)]); 2]),
                scope_logs(Some(&ld(1, b"ok")), "", &[record(&[timed(1)])]),
                scope_logs(None, &"u".repeat(101), &[record(&[timed(1)])]),
            ],
        ),
    ]);
    let d = decoder().with_max_origin_bytes(100);
    let (b, s) = d.decode_with_stats(&req).unwrap();
    assert_eq!((s.rows, s.rejected), (1, 4));
    assert_eq!(
        s.rejected_reason.as_deref(),
        Some("record 1 of the request: its resource or resource schema URL is over the size limit")
    );
    assert_eq!(d.decode(&req).unwrap(), b);
    assert_eq!(rows(&b)[0].time_ns, 1);
}

#[test]
fn a_request_of_only_rejected_records_is_not_an_error() {
    let (b, s) = stats_of(&simple(&[record(&[]), record(&[])]));
    assert!(b.is_empty());
    assert_eq!((s.rows, s.rejected), (0, 2));
}

#[test]
fn unknown_fields_are_skipped_and_the_last_value_wins() {
    let rec = record(&[
        timed(3),
        unknowns(),
        ld(3, b"WARN"),
        ld(3, b"ERROR"),
        vf(2, 9),
        vf(2, 17),
        ld(5, &ld(1, b"first")),
        ld(5, &ld(1, b"second")),
        ld(12, b"ev"),
    ]);
    let (b, _) = stats_of(&simple(&[rec]));
    let r = &rows(&b)[0];
    assert_eq!(r.severity_text, Some("ERROR"));
    assert_eq!(r.severity_number, 17);
    assert_eq!(r.body, Some(ld(1, b"second").as_slice()));
    assert_eq!(r.event_name, Some("ev"));
}

#[test]
fn nothing_a_sender_puts_in_a_record_is_dropped() {
    let bodies: Vec<Option<AnyValue>> = vec![
        None,
        Some(AnyValue { value: None }),
        Some(any(str_val("a line of text"))),
        Some(any(str_val(""))),
        Some(any(Value::BytesValue(vec![0, 255, 7]))),
        Some(any(Value::IntValue(-4))),
        Some(any(Value::DoubleValue(2.5))),
        Some(any(Value::BoolValue(true))),
        Some(any(Value::ArrayValue(
            opentelemetry_proto::tonic::common::v1::ArrayValue {
                values: vec![any(str_val("x")), AnyValue { value: None }],
            },
        ))),
        Some(any(Value::KvlistValue(
            opentelemetry_proto::tonic::common::v1::KeyValueList {
                values: vec![kv("k", str_val("v")), kv("n", Value::IntValue(1))],
            },
        ))),
    ];
    let records: Vec<RefRecord> = bodies
        .into_iter()
        .enumerate()
        .map(|(i, body)| RefRecord {
            time_unix_nano: 10 + i as u64,
            observed_time_unix_nano: 99,
            severity_number: 9,
            severity_text: "INFO".into(),
            body,
            attributes: vec![kv("a", str_val("b")), kv("a", Value::IntValue(2))],
            dropped_attributes_count: 3,
            flags: 1,
            trace_id: vec![5; 16],
            span_id: vec![6; 8],
            event_name: "name".into(),
        })
        .collect();
    let req = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(rand_resource(&mut rng(1))),
            scope_logs: vec![ScopeLogs {
                log_records: records.clone(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    let (b, s) = stats_of(&req);
    assert_eq!(s.rows, records.len() as u64);
    for (got, want) in rows(&b).iter().zip(&records) {
        let origin = LogColumns::try_new(&b[0]).unwrap().origin(0);
        check_row(got, &origin, &req_resource(&req), &None, ("", ""), want);
    }
}

fn req_resource(req: &[u8]) -> Option<Resource> {
    ExportLogsServiceRequest::decode(req).unwrap().resource_logs[0]
        .resource
        .clone()
}

#[test]
fn batches_are_closed_at_the_limit_and_keep_their_own_dictionary() {
    let recs: Vec<Vec<u8>> = (1..=10).map(|n| record(&[timed(n)])).collect();
    let req = request(&[resource_logs(
        Some(&ld(1, &kv_bytes(b"service.name", &ld(1, b"svc")))),
        "",
        &[scope_logs(None, "", &recs)],
    )]);
    let d = LogDecoder::new(BatchLimits {
        max_rows: 4,
        max_bytes: 1 << 20,
    });
    let batches = d.decode(&req).unwrap();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
        [4, 4, 2]
    );
    for b in &batches {
        let c = LogColumns::try_new(b).unwrap();
        assert_eq!(c.origin(0).service_name, Some("svc"));
    }
}

#[test]
fn a_damaged_record_fails_the_whole_request() {
    for bad in [
        // A time with the wrong wire type, a truncated id, bad UTF-8.
        record(&[vf(1, 5)]),
        record(&[timed(1), vec![0x4a, 5, 1]]),
        record(&[timed(1), ld(3, &[0xff, 0xfe])]),
        record(&[timed(1), ld(12, &[0xff])]),
        record(&[timed(1), vf(5, 1)]),
    ] {
        let req = simple(&[bad]);
        match decoder().decode(&req) {
            Err(Error::Corrupt(_)) => {}
            other => panic!("{other:?}"),
        }
        assert!(decoder().decode_with_stats(&req).is_err());
    }
    let e = decoder()
        .decode(&simple(&[record(&[vf(1, 5)])]))
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("resource_logs.scope_logs.log_records.time_unix_nano")
    );
}

// ---- damaged input ----

fn check_never_panics(input: &[u8]) {
    let plain = decoder().decode(input);
    let with = decoder().decode_with_stats(input);
    match (plain, with) {
        (Ok(a), Ok((b, s))) => {
            assert_eq!(a, b);
            rows(&a);
            assert_eq!(
                rows(&a).len() as u64,
                s.rows,
                "rows in the batches and in the stats"
            );
        }
        (Err(Error::Corrupt(_)), Err(Error::Corrupt(_))) => {}
        other => panic!("decode and decode_with_stats disagree: {other:?}"),
    }
}

fn sample_requests() -> Vec<Vec<u8>> {
    (0..6)
        .map(|seed| rand_logs_request(&mut rng(100 + seed)).encode_to_vec())
        .collect()
}

#[test]
fn truncation_at_every_length_is_an_error_or_valid() {
    for req in sample_requests() {
        for n in 0..=req.len() {
            check_never_panics(&req[..n]);
        }
    }
}

#[test]
fn flipped_bits_never_panic() {
    for req in sample_requests().into_iter().filter(|r| r.len() < 1500) {
        for bit in 0..req.len() * 8 {
            let mut v = req.clone();
            v[bit / 8] ^= 1 << (bit % 8);
            check_never_panics(&v);
        }
    }
}

#[test]
fn random_bytes_never_panic() {
    let mut rng = rng(77);
    for _ in 0..4_000 {
        let n = rng.random_range(0..120);
        let v: Vec<u8> = (0..n).map(|_| rng.random()).collect();
        check_never_panics(&v);
    }
    // Random bytes behind a valid frame of each level.
    for _ in 0..2_000 {
        let n = rng.random_range(0..80);
        let v: Vec<u8> = (0..n).map(|_| rng.random()).collect();
        check_never_panics(&ld(1, &v));
        check_never_panics(&ld(1, &ld(2, &v)));
        check_never_panics(&simple(&[v]));
    }
}

#[test]
fn deep_nesting_is_stored_as_sent_and_never_overflows() {
    let deep = nested(5_000);
    let req = simple(&[record(&[
        timed(1),
        ld(5, &deep),
        ld(6, &kv_bytes(b"k", &deep)),
    ])]);
    let (b, s) = stats_of(&req);
    assert_eq!(s.rows, 1);
    assert_eq!(rows(&b)[0].body, Some(deep.as_slice()));
    // Messages nested as resource logs inside themselves are only skipped.
    let mut v = ld(1, &[]);
    for _ in 0..10_000 {
        v = ld(1, &v);
    }
    check_never_panics(&v);
    // The writer shows the deep body as `$unparsed` from the depth bound on.
    let mut out = Vec::new();
    write_any_value(&mut out, &deep).unwrap();
    serde_json::from_slice::<serde_json::Value>(&out).unwrap();
    assert!(String::from_utf8(out).unwrap().contains("$unparsed"));
}

// ---- the splitter on bodies ----

fn body_cuts(s: &OtlpSplitter, value: &[u8]) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    s.cuts(RawColumn::Body, value, &mut out);
    assert!(rope::cuts_are_valid(value.len(), &out), "{out:?}");
    // Applying the cuts and rebuilding gives the value back.
    let ids: Vec<u32> = (0..out.len() as u32).collect();
    let mut r = Vec::new();
    rope::encode_cut(value, &out, &ids, &mut r);
    let mut back = Vec::new();
    rope::decode(
        &r,
        |id, o| {
            o.extend_from_slice(&value[out[id as usize].clone()]);
            Ok(())
        },
        &mut back,
    )
    .unwrap();
    assert_eq!(back, value);
    out
}

#[test]
fn every_string_of_a_body_is_content_whatever_its_length() {
    let s = OtlpSplitter::new(1000);
    let v = ld(1, b"timeout");
    let cuts = body_cuts(&s, &v);
    assert_eq!(cuts.len(), 1);
    assert_eq!(&v[cuts[0].clone()], b"timeout");
    let bytes = any(Value::BytesValue(vec![9; 3])).encode_to_vec();
    assert_eq!(body_cuts(&s, &bytes).len(), 1);
}

#[test]
fn bodies_of_random_bytes_and_random_values_give_valid_cuts() {
    let s = OtlpSplitter::new(4);
    let mut rng = rng(5);
    for _ in 0..3_000 {
        let n = rng.random_range(0..120);
        let v: Vec<u8> = (0..n).map(|_| rng.random()).collect();
        body_cuts(&s, &v);
    }
    for _ in 0..300 {
        let v = rand_any(&mut rng, 0).encode_to_vec();
        body_cuts(&s, &v);
        for n in (0..v.len()).step_by(1 + v.len() / 40) {
            body_cuts(&s, &v[..n]);
        }
        for _ in 0..10 {
            let mut w = v.clone();
            if w.is_empty() {
                continue;
            }
            let at = rng.random_range(0..w.len());
            w[at] ^= 1 << rng.random_range(0..8);
            body_cuts(&s, &w);
        }
    }
    body_cuts(&s, &nested(5_000));
}

fn string_array(items: &[&str]) -> Vec<u8> {
    any(array_value(items)).encode_to_vec()
}

fn array_value(items: &[&str]) -> Value {
    Value::ArrayValue(ArrayValue {
        values: items
            .iter()
            .map(|t| any(Value::StringValue((*t).into())))
            .collect(),
    })
}

fn kvlist(items: &[(&str, &str)]) -> Vec<u8> {
    let values = items
        .iter()
        .map(|(k, v)| kv(k, Value::StringValue((*v).into())))
        .collect();
    any(Value::KvlistValue(KeyValueList { values })).encode_to_vec()
}

/// The bytes of each cut, as strings.
fn cut_strings(s: &OtlpSplitter, value: &[u8]) -> Vec<String> {
    body_cuts(s, value)
        .iter()
        .map(|c| String::from_utf8_lossy(&value[c.clone()]).into_owned())
        .collect()
}

#[test]
fn a_scalar_body_is_cut_however_short() {
    let s = OtlpSplitter::default();
    for text in ["x", "timeout", "12345678"] {
        let v = any(Value::StringValue(text.into())).encode_to_vec();
        assert_eq!(cut_strings(&s, &v), [text]);
    }
    let bytes = any(Value::BytesValue(vec![9; 3])).encode_to_vec();
    assert_eq!(body_cuts(&s, &bytes).len(), 1);
}

#[test]
fn a_leaf_inside_an_array_or_list_is_cut_from_eight_bytes() {
    let s = OtlpSplitter::default();
    let seven = "abcdefg";
    let eight = "abcdefgh";
    assert_eq!(MIN_BODY_LEAF_BYTES, 8);
    assert!(cut_strings(&s, &string_array(&[seven, "x", ""])).is_empty());
    assert_eq!(
        cut_strings(&s, &string_array(&[seven, eight, "x"])),
        [eight]
    );
    assert!(cut_strings(&s, &kvlist(&[("k", seven)])).is_empty());
    assert_eq!(
        cut_strings(&s, &kvlist(&[("k", seven), ("j", eight)])),
        [eight]
    );
    // Bytes values follow the same floor.
    let b = |n| any(Value::BytesValue(vec![b'q'; n]));
    let v = any(Value::ArrayValue(ArrayValue {
        values: vec![b(7), b(8)],
    }))
    .encode_to_vec();
    assert_eq!(body_cuts(&s, &v).len(), 1);
}

#[test]
fn a_long_message_among_short_values_is_the_only_cut_and_nothing_joins_it() {
    let s = OtlpSplitter::default();
    // Lengths whose byte on the wire is a digit (48), a capital (65), a small
    // letter (97) or has the high bit set (128, two bytes).
    for n in [48usize, 65, 97, 128] {
        let message = format!("needle {}", "z".repeat(n - 7));
        assert_eq!(message.len(), n);
        let v = kvlist(&[
            ("code", "5"),
            ("msg", &message),
            ("ok", "true"),
            ("host", "a1"),
        ]);
        let cuts = body_cuts(&s, &v);
        assert_eq!(cuts.len(), 1, "{n}");
        assert_eq!(&v[cuts[0].clone()], message.as_bytes(), "{n}");
        let first = nwdb_segment::textindex::tokens(&v[cuts[0].clone()])
            .next()
            .unwrap();
        assert_eq!(first.raw(), b"needle", "{n}");
    }
}

#[test]
fn nesting_three_deep_and_keys_follow_the_same_rules() {
    let s = OtlpSplitter::default();
    let leaf = |t: &str| any(Value::StringValue(t.into()));
    let array = |v: Vec<AnyValue>| any(Value::ArrayValue(ArrayValue { values: v }));
    let list = |k: &str, v: AnyValue| {
        any(Value::KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: k.into(),
                value: Some(v),
                ..Default::default()
            }],
        }))
    };
    let v = array(vec![
        list(
            "a-key-longer-than-eight",
            array(vec![leaf("short"), leaf("a long enough leaf"), leaf("x")]),
        ),
        leaf("also long enough"),
        leaf("tiny"),
    ])
    .encode_to_vec();
    assert_eq!(
        cut_strings(&s, &v),
        ["a long enough leaf", "also long enough"]
    );
}

#[test]
fn every_cut_of_a_random_body_is_inside_one_leaf() {
    let s = OtlpSplitter::new(4);
    let mut rng = rng(9);
    for _ in 0..500 {
        let v = rand_any(&mut rng, 0).encode_to_vec();
        let leaves = leaf_bytes(&AnyValue::decode(v.as_slice()).unwrap());
        for c in body_cuts(&s, &v) {
            let cut = &v[c];
            assert!(
                cut.is_empty()
                    || leaves
                        .iter()
                        .any(|l| l.windows(cut.len()).any(|w| w == cut)),
                "{cut:?} is not inside a leaf of {leaves:?}"
            );
        }
    }
}

/// Every string and bytes value of a value.
fn leaf_bytes(v: &AnyValue) -> Vec<Vec<u8>> {
    match &v.value {
        Some(Value::StringValue(s)) => vec![s.as_bytes().to_vec()],
        Some(Value::BytesValue(b)) => vec![b.clone()],
        Some(Value::ArrayValue(a)) => a.values.iter().flat_map(leaf_bytes).collect(),
        Some(Value::KvlistValue(l)) => l
            .values
            .iter()
            .filter_map(|kv| kv.value.as_ref())
            .flat_map(leaf_bytes)
            .collect(),
        _ => Vec::new(),
    }
}

// ---- JSON of a body ----

fn json_of(bytes: &[u8]) -> serde_json::Value {
    let mut out = Vec::new();
    write_any_value(&mut out, bytes).unwrap();
    serde_json::from_slice(&out)
        .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&out)))
}

#[test]
fn a_body_is_written_as_the_json_of_its_value() {
    use serde_json::json;
    assert_eq!(json_of(&[]), json!(null));
    assert_eq!(json_of(&any(str_val("hi")).encode_to_vec()), json!("hi"));
    assert_eq!(
        json_of(&any(Value::IntValue(-3)).encode_to_vec()),
        json!(-3)
    );
    assert_eq!(
        json_of(&any(Value::BoolValue(true)).encode_to_vec()),
        json!(true)
    );
    assert_eq!(
        json_of(&any(Value::DoubleValue(1.5)).encode_to_vec()),
        json!(1.5)
    );
    assert_eq!(
        json_of(&any(Value::BytesValue(vec![1, 2, 3])).encode_to_vec()),
        json!("AQID")
    );
    let list = any(Value::ArrayValue(
        opentelemetry_proto::tonic::common::v1::ArrayValue {
            values: vec![any(str_val("a")), any(Value::IntValue(2))],
        },
    ));
    assert_eq!(json_of(&list.encode_to_vec()), json!(["a", 2]));
    let map = any(Value::KvlistValue(
        opentelemetry_proto::tonic::common::v1::KeyValueList {
            values: vec![kv("k", str_val("v"))],
        },
    ));
    assert_eq!(json_of(&map.encode_to_vec()), json!({"k": "v"}));
    // Damaged bytes are shown, not an error.
    let v = json_of(&[0x0a, 0x09, b'x']);
    assert!(v.get("$unparsed").is_some());
}

#[test]
fn the_json_of_any_bytes_parses() {
    let mut rng = rng(9);
    for _ in 0..4_000 {
        let n = rng.random_range(0..100);
        let v: Vec<u8> = (0..n).map(|_| rng.random()).collect();
        json_of(&v);
    }
    for _ in 0..500 {
        let v = rand_any(&mut rng, 0).encode_to_vec();
        json_of(&v);
        for n in 0..v.len().min(200) {
            json_of(&v[..n]);
        }
        for _ in 0..20 {
            let mut w = v.clone();
            if w.is_empty() {
                continue;
            }
            let at = rng.random_range(0..w.len());
            w[at] ^= 1 << rng.random_range(0..8);
            json_of(&w);
        }
    }
    json_of(&nested(5_000));
    // Invalid UTF-8 inside a string.
    json_of(&ld(1, &[0xff, 0xfe, b'a']));
    json_of(&f64f(4, f64::NAN.to_bits()));
    json_of(&f64f(4, f64::INFINITY.to_bits()));
}
