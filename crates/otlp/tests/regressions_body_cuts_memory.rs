//! A log body is cut by `OtlpSplitter` at every string and bytes leaf,
//! whatever its length, and a log part takes every cut of one byte or more
//! as a piece. A sender decides how many leaves a body has: an array of
//! one-byte strings is five bytes a leaf on the wire. What writing such a
//! body into a part costs must not follow the number of leaves: writing it
//! may take no more heap than writing a body of the same size that is one
//! string, plus the size of the body.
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
fn a_body_of_many_short_strings_costs_no_more_to_write_than_one_string() {
    let dir = tempfile::tempdir().unwrap();
    let one = string("x".repeat(BODY)).encode_to_vec();
    // Strings of one letter, 26 distinct ones, five bytes each on the wire.
    let leaves = BODY / 5;
    let many = AnyValue {
        value: Some(Value::ArrayValue(ArrayValue {
            values: (0..leaves)
                .map(|i| string(char::from(b'a' + (i % 26) as u8).to_string()))
                .collect(),
        })),
    }
    .encode_to_vec();
    let single = write_cost(dir.path(), 1, &one);
    let split = write_cost(dir.path(), 2, &many);
    eprintln!(
        "a body of {} bytes as one string: heap +{} MiB; a body of {} bytes as {leaves} strings: \
         heap +{} MiB",
        one.len(),
        single >> 20,
        many.len(),
        split >> 20
    );
    assert!(
        split as usize <= single as usize + many.len(),
        "writing a body of {leaves} one-letter strings ({} MiB) took {} MiB of heap, one string \
         of the same size {} MiB",
        many.len() >> 20,
        split >> 20,
        single >> 20
    );
}
