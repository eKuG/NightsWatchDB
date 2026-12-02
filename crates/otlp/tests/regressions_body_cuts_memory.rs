//! What writing a log body of very many short strings costs. A body with no
//! pieces is stored inline, and the writer needs about six times its size
//! while the part is written; a body stored as pieces needs about twice; the
//! old splitter needed about fourteen times for this shape, because every
//! one-letter string became a piece. Leaves of a structured body under
//! `MIN_BODY_LEAF_BYTES` are no longer cut, so such a body costs what a body
//! stored inline costs, and this test asserts exactly that: no more than the
//! same body written with no splitter, plus a tenth. It prints the cost of one
//! string of the same size (a piece) as well.
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

use nwdb_core::{BatchLimits, LogBatchBuilder, LogRecord, Origin, PayloadSplitter};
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
fn write_cost(
    dir: &std::path::Path,
    id: u64,
    body: &[u8],
    splitter: Option<Arc<dyn PayloadSplitter>>,
) -> isize {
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
        splitter,
        ..WriterOptions::default()
    };
    let mut w = LogPartWriter::create(dir, id, 0, 900_000_000_000, options).unwrap();
    w.write(&batch).unwrap();
    w.finish(0).unwrap();
    peak() - base
}

#[test]
fn a_body_of_many_short_strings_costs_no_more_to_write_than_a_body_stored_inline() {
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
    let real = || -> Option<Arc<dyn PayloadSplitter>> { Some(Arc::new(OtlpSplitter::default())) };
    let single = write_cost(dir.path(), 1, &one, real());
    let split = write_cost(dir.path(), 2, &many, real());
    let inline = write_cost(dir.path(), 3, &many, None);
    eprintln!(
        "a body of {} bytes as one string: heap +{} MiB; as {leaves} one-letter strings: heap \
         +{} MiB; the same with no splitter (all inline): heap +{} MiB",
        many.len(),
        single >> 20,
        split >> 20,
        inline >> 20
    );
    assert!(
        split <= inline + inline / 10,
        "writing a body of {leaves} one-letter strings ({} MiB) took {} MiB of heap, the same \
         body stored inline {} MiB",
        many.len() >> 20,
        split >> 20,
        inline >> 20
    );
}
