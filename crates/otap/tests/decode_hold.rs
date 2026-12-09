//! What input inside the default `Limits` can make a stream hold or compute,
//! against what the crate reports for it: `measure`, which a caller charges
//! before `decode`, and `held_bytes`, which it charges for what a stream
//! keeps between messages.
//!
//! Heap is counted by a counting allocator for the whole process, so every
//! test of this file takes one lock and they run one at a time. Every test
//! that could run long has a hard time limit.

#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::{Duration, Instant};

use arrow_array::types::{UInt8Type, UInt16Type};
use arrow_array::{
    ArrayRef, BinaryArray, DictionaryArray, Int8Array, RecordBatch, RecordBatchOptions,
    StringArray, StructArray, UInt8Array, UInt16Array,
};
use arrow_ipc::writer::{DictionaryHandling, IpcWriteOptions, StreamWriter};
use arrow_ipc::{MessageHeader, root_as_message};
use arrow_schema::{DataType, Field, Fields, Schema};
use nwdb_otap::{Limits, Signal, Stream};

// ---- counting the heap ----

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

struct Counting;

fn grew(by: isize) {
    let now = LIVE.fetch_add(by, Relaxed) + by;
    PEAK.fetch_max(now, Relaxed);
}

// SAFETY: every call is passed to the system allocator unchanged; the
// counters are only read.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            grew(l.size() as isize);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            grew(l.size() as isize);
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size() as isize, Relaxed);
    }

    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            grew(n as isize - l.size() as isize);
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> isize {
    LIVE.load(Relaxed)
}

fn reset_peak() {
    PEAK.store(live(), Relaxed);
}

fn peak() -> isize {
    PEAK.load(Relaxed)
}

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn one_at_a_time() -> MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
}

/// Runs `f` on its own thread and fails if it takes longer than `limit`.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(limit)
        .unwrap_or_else(|_| panic!("did not finish within {limit:?}"))
}

// ---- building messages ----

const LOGS: i32 = 30;
const LOG_ATTRS: i32 = 31;
const RESOURCE_ATTRS: i32 = 1;

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn ld(out: &mut Vec<u8>, field: u8, b: &[u8]) {
    out.push(field << 3 | 2);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// A `BatchArrowRecords` of (payload type, schema id, IPC bytes).
fn message(batch_id: u64, payloads: &[(i32, &str, &[u8])]) -> Vec<u8> {
    let mut m = vec![1 << 3];
    varint(&mut m, batch_id);
    for (t, id, rec) in payloads {
        let mut p = Vec::new();
        ld(&mut p, 1, id.as_bytes());
        p.push(2 << 3);
        varint(&mut p, *t as u64);
        ld(&mut p, 3, rec);
        ld(&mut m, 2, &p);
    }
    m
}

fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        cols.into_iter().map(|c| c.1).collect(),
    )
    .unwrap()
}

/// The IPC stream of one payload type, written by the Arrow writer with delta
/// dictionaries.
struct Tx(Option<StreamWriter<Vec<u8>>>);

impl Tx {
    fn send(&mut self, b: &RecordBatch) -> Vec<u8> {
        let w = self.0.get_or_insert_with(|| {
            let o = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
            StreamWriter::try_new_with_options(Vec::new(), b.schema().as_ref(), o).unwrap()
        });
        w.write(b).unwrap();
        std::mem::take(w.get_mut())
    }
}

/// The encapsulated IPC messages of a payload, each with its body.
fn frames(mut b: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while b.len() >= 8 {
        let meta = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
        if meta == 0 {
            break;
        }
        let body = root_as_message(&b[8..8 + meta]).unwrap().bodyLength() as usize;
        out.push(b[..8 + meta + body].to_vec());
        b = &b[8 + meta + body..];
    }
    out
}

fn header(frame: &[u8]) -> MessageHeader {
    let meta = u32::from_le_bytes(frame[4..8].try_into().unwrap()) as usize;
    root_as_message(&frame[8..8 + meta]).unwrap().header_type()
}

/// What a frame's header says apart from its body length: rows, nodes and
/// buffers.
fn layout(m: &arrow_ipc::Message<'_>) -> Vec<i64> {
    let rb = match m.header_type() {
        MessageHeader::RecordBatch => m.header_as_record_batch(),
        MessageHeader::DictionaryBatch => m.header_as_dictionary_batch().and_then(|d| d.data()),
        _ => None,
    };
    let Some(rb) = rb else { return Vec::new() };
    let mut v = vec![rb.length()];
    for n in rb.nodes().into_iter().flatten() {
        v.extend([n.length(), n.null_count()]);
    }
    for b in rb.buffers().into_iter().flatten() {
        v.extend([b.offset(), b.length()]);
    }
    v
}

/// The frame with `extra` zero bytes after its body and the body length in
/// its header raised to match: bytes that no buffer points at.
fn pad(frame: &[u8], extra: usize) -> Vec<u8> {
    let meta_len = u32::from_le_bytes(frame[4..8].try_into().unwrap()) as usize;
    let meta = &frame[8..8 + meta_len];
    let m = root_as_message(meta).unwrap();
    let (old, new) = (m.bodyLength(), m.bodyLength() + extra as i64);
    for at in 0..meta_len.saturating_sub(7) {
        if meta[at..at + 8] != old.to_le_bytes() {
            continue;
        }
        let mut patched = meta.to_vec();
        patched[at..at + 8].copy_from_slice(&new.to_le_bytes());
        let Ok(p) = root_as_message(&patched) else {
            continue;
        };
        if p.bodyLength() == new && layout(&p) == layout(&m) {
            let mut out = frame[..8].to_vec();
            out.extend_from_slice(&patched);
            out.extend_from_slice(&frame[8 + meta_len..]);
            out.resize(out.len() + extra, 0);
            return out;
        }
    }
    panic!("the body length was not found in the header");
}

fn strs(v: &[String]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

// ---- what a stream keeps between messages ----

/// After `messages` logs messages that each add one value to a dictionary,
/// with `pad_by` bytes no buffer uses after each dictionary body: the heap
/// the stream holds and what `held_bytes` says it holds.
fn dictionary_hold(messages: usize, pad_by: usize) -> (isize, u64) {
    let mut tx = Tx(None);
    let mut s = Stream::new(Signal::Logs, Limits::default());
    let base = live();
    for k in 0..messages {
        let vals: Vec<String> = (0..=k).map(|i| format!("v{i}")).collect();
        let col = DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vec![k as u16]),
            Arc::new(StringArray::from(vals)),
        )
        .unwrap();
        let ipc = tx.send(&batch(vec![("severity_text", Arc::new(col))]));
        let rec: Vec<u8> = frames(&ipc)
            .iter()
            .flat_map(|f| match header(f) {
                MessageHeader::DictionaryBatch => pad(f, pad_by),
                _ => f.clone(),
            })
            .collect();
        let m = message(k as u64, &[(LOGS, "0", &rec)]);
        let b = s.decode(&m).unwrap();
        assert_eq!(b.rows(), 1);
    }
    let held = live() - base;
    let declared = s.held_bytes();
    drop(s);
    (held, declared)
}

#[test]
fn a_stream_holds_what_its_dictionaries_declare_not_the_bodies_they_came_in() {
    let _one = one_at_a_time();
    // 64 messages, each a one-value delta dictionary whose body has 1 MiB
    // that no buffer uses.
    let (held, declared) = dictionary_hold(64, 1 << 20);
    let (plain_held, plain_declared) = dictionary_hold(64, 0);
    eprintln!(
        "padded: held {held} B, held_bytes {declared}; \
         not padded: held {plain_held} B, held_bytes {plain_declared}"
    );
    assert!(
        held <= 2 * plain_held + 4 * declared as isize,
        "the stream holds {held} bytes between messages while its dictionaries \
         declare {declared}"
    );
}

/// One payload whose dictionaries get `chunks` one-value deltas each, for the
/// string columns `cols`, then one record batch.
fn chunked_payload(cols: &[&str], chunks: usize) -> Vec<u8> {
    let mut tx = Tx(None);
    let mut dicts = Vec::new();
    let mut last = Vec::new();
    for k in 0..chunks {
        let vals: Vec<String> = (0..=k).map(|i| format!("{i}")).collect();
        let cols: Vec<(&str, ArrayRef)> = cols
            .iter()
            .map(|c| {
                let a = DictionaryArray::<UInt16Type>::try_new(
                    UInt16Array::from(vec![k as u16]),
                    strs(&vals),
                )
                .unwrap();
                (*c, Arc::new(a) as ArrayRef)
            })
            .collect();
        for f in frames(&tx.send(&batch(cols))) {
            match header(&f) {
                MessageHeader::RecordBatch => last = f,
                _ => dicts.push(f),
            }
        }
    }
    dicts.push(last);
    dicts.concat()
}

#[test]
fn many_small_dictionary_deltas_cost_what_they_declare() {
    let _one = one_at_a_time();
    let cols = ["severity_text", "event_name", "schema_url"];
    let rec = chunked_payload(&cols, Limits::default().max_dictionary_chunks);
    let m = message(0, &[(LOGS, "0", &rec)]);
    let mut s = Stream::new(Signal::Logs, Limits::default());
    let base = live();
    let measured = s.measure(&m).unwrap();
    drop(s.decode(&m).unwrap());
    let held = live() - base;
    let declared = s.held_bytes();
    let chunks = cols.len() * Limits::default().max_dictionary_chunks;
    eprintln!(
        "{chunks} chunks from a message of {} B: held {held} B, held_bytes {declared}, \
         measure {measured}, {} B held per chunk",
        m.len(),
        held / chunks as isize
    );
    assert!(
        held <= 4 * declared as isize,
        "{chunks} chunks hold {held} bytes while they declare {declared}"
    );
}

#[test]
fn a_schema_is_counted_in_what_a_stream_holds() {
    let _one = one_at_a_time();
    // 100,000 flat columns the model does not know, and no rows.
    let n = 100_000;
    let cols: Vec<(String, ArrayRef)> = (0..n)
        .map(|i| {
            (
                format!("c{i}"),
                Arc::new(Int8Array::from(Vec::<i8>::new())) as ArrayRef,
            )
        })
        .collect();
    let b = batch(cols.iter().map(|(n, a)| (n.as_str(), a.clone())).collect());
    let ipc = Tx(None).send(&b);
    drop((b, cols));
    let m = message(0, &[(LOGS, "0", &ipc)]);
    let mut s = Stream::new(Signal::Logs, Limits::default());
    let base = live();
    let measured = s.measure(&m).unwrap();
    drop(s.decode(&m).unwrap());
    let held = live() - base;
    let declared = s.held_bytes();
    eprintln!(
        "a schema of {n} ignored columns in a message of {} B: the stream holds {held} B \
         afterwards; measure {measured}, held_bytes {declared}",
        m.len()
    );
    assert!(
        held as u64 <= 4 * (measured + declared) + (1 << 20),
        "the stream holds {held} bytes for a schema, reported {measured} + {declared}"
    );
}

// ---- what one message holds while it is decoded ----

#[test]
fn decoding_holds_no_more_than_a_multiple_of_measure() {
    let _one = one_at_a_time();
    // One log record whose IPC body has 32 MiB that no buffer uses.
    let ipc = Tx(None).send(&batch(vec![("severity_text", strs(&["x".to_string()]))]));
    let rec: Vec<u8> = frames(&ipc)
        .iter()
        .flat_map(|f| match header(f) {
            MessageHeader::RecordBatch => pad(f, 32 << 20),
            _ => f.clone(),
        })
        .collect();
    let m = message(0, &[(LOGS, "0", &rec)]);
    drop((ipc, rec));
    let mut s = Stream::new(Signal::Logs, Limits::default());
    let measured = s.measure(&m).unwrap();
    let base = live();
    reset_peak();
    let b = s.decode(&m).unwrap();
    let requests: usize = b
        .requests(usize::MAX)
        .map(|r| r.unwrap().build().unwrap().len())
        .sum();
    let held = peak() - base;
    eprintln!(
        "message {} B, measure {measured}, peak while decoding {held} B, {requests} B of OTLP",
        m.len()
    );
    assert!(
        held as u64 <= 8 * measured + (1 << 20),
        "decoding held {held} bytes for a message that measures {measured}"
    );
}

/// What one message may hold beyond `measure` while it is decoded and its
/// batch held: the message's parse and the stream's fixed state.
const SMALL: u64 = 1 << 20;

/// The most the heap grew while `m` was decoded and its batch held, and
/// what `measure` said before.
fn peak_and_measure(m: &[u8]) -> (u64, u64) {
    let mut s = Stream::new(Signal::Logs, Limits::default());
    let measured = s.measure(m).unwrap();
    let base = live();
    reset_peak();
    let b = s.decode(m).unwrap();
    let held = peak() - base;
    assert!(b.rows() > 0);
    drop(b);
    (held as u64, measured)
}

#[test]
fn a_million_rows_without_columns_hold_no_more_than_measure() {
    let _one = one_at_a_time();
    let n = 1_000_000;
    let b = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(n)),
    )
    .unwrap();
    let m = message(0, &[(LOGS, "0", &Tx(None).send(&b))]);
    let (held, measured) = peak_and_measure(&m);
    eprintln!(
        "{n} log records without columns in {} B: peak {held} B, measure {measured}",
        m.len()
    );
    assert!(
        held <= measured + SMALL,
        "decoding held {held} bytes, measure said {measured}"
    );
}

#[test]
fn a_million_attribute_rows_hold_no_more_than_measure() {
    let _one = one_at_a_time();
    let n = 1_000_000;
    let one = |v: &str| {
        Arc::new(
            DictionaryArray::<UInt8Type>::try_new(
                UInt8Array::from(vec![0; n]),
                strs(&[v.to_string()]),
            )
            .unwrap(),
        ) as ArrayRef
    };
    let attrs = batch(vec![
        ("parent_id", Arc::new(UInt16Array::from(vec![0; n]))),
        ("key", one("k")),
        ("type", Arc::new(UInt8Array::from(vec![1; n]))),
        ("str", one("v")),
    ]);
    let logs = batch(vec![("id", Arc::new(UInt16Array::from(vec![0])))]);
    let (l, a) = (Tx(None).send(&logs), Tx(None).send(&attrs));
    drop(attrs);
    let m = message(0, &[(LOGS, "0", &l), (LOG_ATTRS, "1", &a)]);
    drop((l, a));
    let (held, measured) = peak_and_measure(&m);
    eprintln!(
        "one log record with {n} attributes in {} B: peak {held} B, measure {measured}",
        m.len()
    );
    assert!(
        held <= measured + SMALL,
        "decoding held {held} bytes, measure said {measured}"
    );
}

// ---- time ----

/// A logs message: one log record with id 0 and `rows` attributes whose
/// parent (60000) does not exist, each a slice value shared through one
/// dictionary entry: a CBOR array of `items` - 1 zeros.
fn shared_cbor(rows: usize, items: usize) -> Vec<u8> {
    let mut cbor = vec![0x9f];
    cbor.resize(items, 0);
    cbor.push(0xff);
    let ser = DictionaryArray::<UInt8Type>::try_new(
        UInt8Array::from(vec![0; rows]),
        Arc::new(BinaryArray::from(vec![cbor.as_slice()])),
    )
    .unwrap();
    let key = DictionaryArray::<UInt8Type>::try_new(
        UInt8Array::from(vec![0; rows]),
        strs(&["k".to_string()]),
    )
    .unwrap();
    let attrs = batch(vec![
        ("parent_id", Arc::new(UInt16Array::from(vec![60_000; rows]))),
        ("key", Arc::new(key)),
        ("type", Arc::new(UInt8Array::from(vec![6; rows]))),
        ("ser", Arc::new(ser)),
    ]);
    let logs = batch(vec![("id", Arc::new(UInt16Array::from(vec![0])))]);
    let (a, l) = (Tx(None).send(&attrs), Tx(None).send(&logs));
    message(0, &[(LOGS, "0", &l), (LOG_ATTRS, "1", &a)])
}

/// Seconds to decode a message, and its OTLP length.
fn decode_time(m: Vec<u8>) -> (f64, u64) {
    within(Duration::from_secs(240), move || {
        let mut s = Stream::new(Signal::Logs, Limits::default());
        let t = Instant::now();
        let b = s.decode(&m).unwrap();
        (t.elapsed().as_secs_f64(), b.otlp_len())
    })
}

#[test]
fn decode_time_grows_with_the_input_not_with_rows_times_a_shared_value() {
    let _one = one_at_a_time();
    let items = Limits::default().max_cbor_elements - 1;
    let (small, large) = (shared_cbor(40, items), shared_cbor(400, items));
    let (bs, bl) = (small.len(), large.len());
    let (ts, ls) = decode_time(small);
    let (tl, ll) = decode_time(large);
    eprintln!(
        "a shared CBOR value of {items} items: {bs} B, 40 rows -> {ts:.2} s; \
         {bl} B, 400 rows -> {tl:.2} s (OTLP {ls} and {ll} B)"
    );
    assert!(
        tl / ts <= 2.0 * bl as f64 / bs as f64,
        "input grew {:.2}x and decoding time {:.1}x",
        bl as f64 / bs as f64,
        tl / ts
    );
}

/// A logs message of `rows` log records under one resource whose one
/// attribute is a string of `value` bytes.
fn shared_resource(rows: usize, value: usize) -> Vec<u8> {
    let res = StructArray::new(
        Fields::from(vec![Field::new("id", DataType::UInt16, true)]),
        vec![Arc::new(UInt16Array::from(vec![0; rows])) as ArrayRef],
        None,
    );
    let logs = batch(vec![("resource", Arc::new(res))]);
    let attrs = batch(vec![
        ("parent_id", Arc::new(UInt16Array::from(vec![0]))),
        ("key", strs(&["k".to_string()])),
        ("type", Arc::new(UInt8Array::from(vec![1]))),
        ("str", strs(&["v".repeat(value)])),
    ]);
    let (l, a) = (Tx(None).send(&logs), Tx(None).send(&attrs));
    message(0, &[(LOGS, "0", &l), (RESOURCE_ATTRS, "1", &a)])
}

#[test]
fn split_requests_add_up_to_a_bounded_multiple_of_otlp_len() {
    let _one = one_at_a_time();
    let (rows, value) = (2_000, 256 << 10);
    let m = shared_resource(rows, value);
    let (otlp_len, plan, sum, n, secs) = within(Duration::from_secs(240), move || {
        let mut s = Stream::new(Signal::Logs, Limits::default());
        let b = s.decode(&m).unwrap();
        let (otlp_len, plan) = (b.otlp_len(), b.plan(1));
        let t = Instant::now();
        let (mut sum, mut n) = (0u64, 0u64);
        for r in b.requests(1) {
            sum += r.unwrap().build().unwrap().len() as u64;
            n += 1;
        }
        (otlp_len, plan, sum, n, t.elapsed().as_secs_f64())
    });
    eprintln!(
        "{rows} rows under a resource of {value} B: otlp_len {otlp_len}, requests(1) wrote \
         {n} requests, {sum} B in {secs:.2} s; plan {plan:?}"
    );
    // A request that holds one row carries the row's resource, so with a
    // target under one row the requests add up to as much as one resource per
    // row. No request is larger than all the rows together, and the plan says
    // the sum before any request is built.
    assert_eq!((n, sum), (plan.requests, plan.total_bytes));
    assert!(
        sum <= n * otlp_len,
        "the {n} requests of one batch add up to {sum} bytes, otlp_len is {otlp_len}"
    );
}

// ---- values compared between rows ----

/// A logs message: one log record with id 1 and `rows` attributes with
/// parent 0, so that none is written but every row is compared with the one
/// before (quasi-delta parent ids). Row `i` reads key entry `i % keys.len()`
/// and string value entry `i % vals.len()`.
fn cycling(rows: usize, keys: &[String], vals: &[String]) -> Vec<u8> {
    let col = |e: &[String]| {
        let idx: Vec<u16> = (0..rows).map(|i| (i % e.len()) as u16).collect();
        Arc::new(DictionaryArray::<UInt16Type>::try_new(UInt16Array::from(idx), strs(e)).unwrap())
            as ArrayRef
    };
    let attrs = batch(vec![
        ("parent_id", Arc::new(UInt16Array::from(vec![0; rows]))),
        ("key", col(keys)),
        ("type", Arc::new(UInt8Array::from(vec![1; rows]))),
        ("str", col(vals)),
    ]);
    let logs = batch(vec![("id", Arc::new(UInt16Array::from(vec![1])))]);
    let (l, a) = (Tx(None).send(&logs), Tx(None).send(&attrs));
    message(0, &[(LOGS, "0", &l), (LOG_ATTRS, "1", &a)])
}

#[test]
fn comparing_long_entries_grows_with_the_entries_not_with_rows_times_their_length() {
    let _one = one_at_a_time();
    let long = |last: char| "x".repeat((4 << 20) - 1) + &last.to_string();
    let short = vec!["k".to_string()];
    let shapes: Vec<(&str, Vec<String>, Vec<String>)> = vec![
        (
            "values differ in the last byte",
            short.clone(),
            vec![long('a'), long('b')],
        ),
        (
            "three equal values",
            short.clone(),
            vec![long('a'), long('a'), long('a')],
        ),
        (
            "keys differ in the last byte",
            vec![long('a'), long('b')],
            short,
        ),
    ];
    for (what, keys, vals) in shapes {
        let (small, large) = (cycling(2_000, &keys, &vals), cycling(20_000, &keys, &vals));
        let (bs, bl) = (small.len(), large.len());
        let time = |m: Vec<u8>| {
            within(Duration::from_secs(240), move || {
                let mut s = Stream::new(Signal::Logs, Limits::default());
                let t = Instant::now();
                let b = s.decode(&m).unwrap();
                let t = t.elapsed().as_secs_f64();
                // The log record alone: no attribute is written.
                assert!(b.otlp_len() < 64);
                t
            })
        };
        let (ts, tl) = (time(small), time(large));
        eprintln!("{what}: 2,000 rows in {bs} B -> {ts:.3} s; 20,000 rows in {bl} B -> {tl:.3} s");
        // Nothing is written; the entries are in both messages.
        assert!(
            tl <= 2.0 * ts * bl as f64 / bs as f64 + 0.25,
            "{what}: the input grew {:.2}x and decoding time {:.1}x",
            bl as f64 / bs as f64,
            tl / ts
        );
    }
}

/// `entries` dictionary entries of one CBOR array of 99,999 zeros each, and
/// one attribute row (parent 0, under no log record) for each.
fn shared_slices(tx: &mut Tx, entries: usize) -> Vec<u8> {
    let mut cbor = vec![0x9f];
    cbor.resize(Limits::default().max_cbor_elements, 0);
    cbor.push(0xff);
    let vals: Vec<&[u8]> = vec![&cbor; entries];
    let ser = DictionaryArray::<UInt16Type>::try_new(
        UInt16Array::from((0..entries as u16).collect::<Vec<_>>()),
        Arc::new(BinaryArray::from(vals)),
    )
    .unwrap();
    let attrs = batch(vec![
        ("parent_id", Arc::new(UInt16Array::from(vec![0; entries]))),
        ("key", strs(&vec!["k".to_string(); entries])),
        ("type", Arc::new(UInt8Array::from(vec![6; entries]))),
        ("ser", Arc::new(ser)),
    ]);
    tx.send(&attrs)
}

#[test]
fn a_later_message_does_not_parse_kept_cbor_values_again() {
    let _one = one_at_a_time();
    // 600 values of 100,002 bytes: 60 MB of dictionary, inside the default
    // limit, sent once and referred to again by a message of a few KB.
    let entries = 600;
    let logs = batch(vec![("id", Arc::new(UInt16Array::from(vec![1])))]);
    let (mut tl, mut ta) = (Tx(None), Tx(None));
    let first = message(
        0,
        &[
            (LOGS, "0", &tl.send(&logs)),
            (LOG_ATTRS, "1", &shared_slices(&mut ta, entries)),
        ],
    );
    let later = message(
        1,
        &[
            (LOGS, "0", &tl.send(&logs)),
            (LOG_ATTRS, "1", &shared_slices(&mut ta, entries)),
        ],
    );
    let (n1, n2) = (first.len(), later.len());
    let (t1, t2) = within(Duration::from_secs(240), move || {
        let mut s = Stream::new(Signal::Logs, Limits::default());
        let t = Instant::now();
        s.decode(&first).unwrap();
        let t1 = t.elapsed().as_secs_f64();
        let t = Instant::now();
        s.decode(&later).unwrap();
        (t1, t.elapsed().as_secs_f64())
    });
    eprintln!(
        "{entries} kept CBOR values: first message {n1} B -> {t1:.3} s; later message {n2} B -> {t2:.3} s"
    );
    assert!(n2 < 16 << 10);
    assert!(
        t2 <= t1 / 10.0 + 0.25,
        "a later message of {n2} B took {t2:.3} s"
    );
}

// ---- measure against the peak on reference streams ----

fn signal_of(dir: &std::path::Path) -> Signal {
    let meta = std::fs::read_to_string(dir.join("case.json")).unwrap();
    if meta.contains("\"signal\": \"traces\"") {
        Signal::Traces
    } else if meta.contains("\"signal\": \"logs\"") {
        Signal::Logs
    } else {
        Signal::Metrics
    }
}

#[test]
fn measure_bounds_the_peak_of_every_reference_message() {
    let _one = one_at_a_time();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut ratios: Vec<(f64, String)> = Vec::new();
    let mut under: Vec<String> = Vec::new();
    for set in ["fixtures", "corpus"] {
        let Ok(rd) = std::fs::read_dir(root.join(set)) else {
            continue;
        };
        let mut dirs: Vec<_> = rd
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for dir in dirs {
            let stream = std::fs::read(dir.join("stream.bin")).unwrap();
            let mut s = Stream::new(signal_of(&dir), Limits::default());
            let mut rest = &stream[..];
            let mut n = 0;
            while !rest.is_empty() {
                let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                let m = &rest[4..4 + len];
                rest = &rest[4 + len..];
                let name = format!("{}/{n}", dir.file_name().unwrap().to_string_lossy());
                n += 1;
                let Ok(measured) = s.measure(m) else { break };
                let base = live();
                reset_peak();
                let Ok(b) = s.decode(m) else { break };
                let held = (peak() - base).max(1) as u64;
                drop(b);
                if held > measured + SMALL_MESSAGE {
                    under.push(format!("{name}: peak {held} B, measure {measured}"));
                }
                ratios.push((
                    measured as f64 / held as f64,
                    format!("{name} ({} B: measure {measured}, peak {held})", m.len()),
                ));
            }
        }
    }
    ratios.sort_by(|a, b| a.0.total_cmp(&b.0));
    let at = |q: f64| &ratios[((ratios.len() - 1) as f64 * q) as usize];
    eprintln!(
        "measure / peak over {} messages: lowest {:.2} ({}), median {:.2}, highest {:.2} ({})",
        ratios.len(),
        ratios[0].0,
        ratios[0].1,
        at(0.5).0,
        at(1.0).0,
        at(1.0).1
    );
    for (r, name) in ratios.iter().rev().take(8) {
        eprintln!("  {r:.2} {name}");
    }
    assert!(under.is_empty(), "measure is under the peak: {under:#?}");
}

/// What decoding one small message may hold beyond `measure`: the parse of
/// the message, the maps of one batch and the state of a payload type.
const SMALL_MESSAGE: u64 = 64 << 10;
