//! The worst shape of the rule for a log body, the smallest leaves that still
//! become pieces, once leaves under eight bytes are not cut: an array of strings of exactly eight bytes, each a piece of the part.
//! The cost is that of many small pieces, about 45 bytes of bookkeeping each,
//! the same class as span attributes. This pins what it measures, so that a
//! change in it is seen; it is a bound a little above the measured figure, not
//! a claim that the cost is small.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

use nwdb_core::{BatchLimits, LogBatchBuilder, LogRecord, Origin};
use nwdb_otlp::OtlpSplitter;
use nwdb_segment::{LogPartWriter, WriterOptions};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::common::v1::{AnyValue, ArrayValue, any_value::Value};
use prost::Message;
use std::sync::Arc;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;
const BODY: usize = 16 * MIB;
/// A little above what writing the body measures.
const BOUND_MIB: isize = 110;

fn string(s: String) -> AnyValue {
    AnyValue {
        value: Some(Value::StringValue(s)),
    }
}

/// The heap that writing a log part of one record with `body` grows by.
fn write_cost(dir: &std::path::Path, id: u64, body: &[u8]) -> isize {
    let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
    b.append(
        &LogRecord {
            time_ns: 1,
            time_unix_nano: 1,
            body: Some(body),
            ..LogRecord::default()
        },
        &Origin::default(),
    );
    let batch = b.finish();
    drop(b);
    let base = live();
    reset_peak();
    let options = WriterOptions {
        splitter: Some(Arc::new(OtlpSplitter::default())),
        ..WriterOptions::default()
    };
    let mut w = LogPartWriter::create(dir, id, 0, 900_000_000_000, options).unwrap();
    w.write(&batch).unwrap();
    w.finish(0).unwrap();
    peak() - base
}

#[test]
fn a_body_of_many_eight_byte_strings_costs_what_many_small_pieces_cost() {
    let dir = tempfile::tempdir().unwrap();
    let one = string("x".repeat(BODY)).encode_to_vec();
    // Eight letters, 26 distinct strings, twelve bytes each on the wire.
    let leaves = BODY / 12;
    let many = AnyValue {
        value: Some(Value::ArrayValue(ArrayValue {
            values: (0..leaves)
                .map(|i| string(char::from(b'a' + (i % 26) as u8).to_string().repeat(8)))
                .collect(),
        })),
    }
    .encode_to_vec();
    let single = write_cost(dir.path(), 1, &one);
    let split = write_cost(dir.path(), 2, &many);
    eprintln!(
        "a body of {} bytes as one string: heap +{} MiB; a body of {} bytes as {leaves} \
         eight-byte strings: heap +{} MiB ({:.2} x)",
        one.len(),
        single >> 20,
        many.len(),
        split >> 20,
        split as f64 / single as f64
    );
    assert!(
        split <= BOUND_MIB << 20,
        "writing {leaves} eight-byte strings took {} MiB of heap, the pinned bound is \
         {BOUND_MIB} MiB",
        split >> 20,
    );
}
