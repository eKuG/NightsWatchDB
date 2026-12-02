//! Batches built by hand with arrow that are not log batches, or are log
//! batches in an unusual layout: `LogColumns::try_new` and `table_of` refuse
//! the first kind with an error and never panic, and every row of a batch they
//! accept can be read.

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int8Array, Int32Array, RecordBatch, RecordBatchOptions,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use nwdb_core::{
    BatchLimits, Error, LogBatchBuilder, LogColumns, LogRecord, Origin, SpanId, Table, TraceId,
    col, log_schema, table_of,
};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

fn good(n: usize) -> RecordBatch {
    let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
    for i in 0..n {
        let body = format!("body {i}");
        b.append(
            &LogRecord {
                time_ns: i as i64,
                body: (i % 3 != 0).then_some(body.as_bytes()),
                attrs: b"a",
                trace_id: (i % 2 == 0).then_some(TraceId([i as u8; 16])),
                span_id: (i % 4 == 0).then_some(SpanId([1; 8])),
                severity_text: Some("WARN"),
                arrival: i as u64,
                ..LogRecord::default()
            },
            &Origin {
                service_name: (i % 2 == 1).then_some("svc"),
                resource: Some(b"r"),
                ..Origin::default()
            },
        );
    }
    b.finish()
}

fn nullable(schema: &Schema) -> Vec<Field> {
    schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect()
}

fn build(fields: Vec<Field>, columns: Vec<ArrayRef>, rows: usize) -> RecordBatch {
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap()
}

/// What `try_new` and `table_of` make of `batch`: `Ok(true)` if accepted (and
/// then every row was read), `Ok(false)` if refused with `InvalidArgument`,
/// `Err` for a panic or another error.
fn judge(batch: &RecordBatch) -> Result<bool, String> {
    let r = catch_unwind(AssertUnwindSafe(|| {
        let table = table_of(batch);
        let columns = LogColumns::try_new(batch);
        match (&table, &columns) {
            (Ok(Table::Logs), Ok(c)) => {
                for row in 0..c.len() {
                    let _ = c.record(row);
                    let _ = c.origin(row);
                    let _ = c.origin_keys(row);
                }
                Ok(true)
            }
            (Err(Error::InvalidArgument(_)) | Ok(Table::Spans), Err(Error::InvalidArgument(_))) => {
                Ok(false)
            }
            _ => Err(format!(
                "table_of and try_new disagree: {:?} / {:?}",
                table.as_ref().map(|t| format!("{t:?}")),
                columns
                    .as_ref()
                    .map(|_| "accepted")
                    .map_err(|e| e.to_string())
            )),
        }
    }));
    r.unwrap_or_else(|_| Err("panicked".into()))
}

#[test]
fn malformed_batches_are_refused_without_a_panic() {
    let base = good(9);
    let schema = base.schema();
    let fields = nullable(&schema);
    let n = base.num_rows();
    let mut cases: Vec<(String, RecordBatch)> = Vec::new();

    cases.push(("no columns".into(), build(vec![], vec![], n)));
    for i in 0..fields.len() {
        // Without column i.
        let mut f = fields.clone();
        let mut c = base.columns().to_vec();
        f.remove(i);
        c.remove(i);
        cases.push((format!("without {}", fields[i].name()), build(f, c, n)));
        // Column i of another type.
        let mut f = fields.clone();
        let mut c = base.columns().to_vec();
        f[i] = Field::new(fields[i].name(), DataType::Int8, true);
        c[i] = Arc::new(Int8Array::from(vec![Some(1); n]));
        cases.push((format!("{} as Int8", fields[i].name()), build(f, c, n)));
        // Column i full of nulls.
        let mut c = base.columns().to_vec();
        c[i] = arrow_array::new_null_array(fields[i].data_type(), n);
        cases.push((
            format!("{} all null", fields[i].name()),
            build(fields.clone(), c, n),
        ));
        // Column i swapped with the next.
        if i + 1 < fields.len() {
            let mut f = fields.clone();
            let mut c = base.columns().to_vec();
            f.swap(i, i + 1);
            c.swap(i, i + 1);
            cases.push((format!("{} swapped", fields[i].name()), build(f, c, n)));
        }
    }
    // An extra column at the end and at the front.
    let mut f = fields.clone();
    let mut c = base.columns().to_vec();
    f.push(Field::new("extra", DataType::Utf8, true));
    c.push(Arc::new(StringArray::from(vec![Some("x"); n])));
    cases.push(("an extra column".into(), build(f.clone(), c.clone(), n)));
    f.rotate_right(1);
    c.rotate_right(1);
    cases.push(("an extra first column".into(), build(f, c, n)));
    // Dictionaries with a value type the schema does not name.
    let at = schema.index_of(col::SERVICE_NAME).unwrap();
    let mut f = fields.clone();
    let mut c = base.columns().to_vec();
    let keys = Int32Array::from(vec![Some(0); n]);
    let values: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let d = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
    f[at] = Field::new(col::SERVICE_NAME, d.data_type().clone(), true);
    c[at] = Arc::new(d);
    cases.push(("service_name of Int32 values".into(), build(f, c, n)));

    let mut panics = Vec::new();
    for (what, batch) in &cases {
        match judge(batch) {
            Ok(false) => {}
            Ok(true) => {
                // Only a column the schema lets be null may be all null.
                let nullable_column = what
                    .strip_suffix(" all null")
                    .is_some_and(|name| log_schema().field_with_name(name).unwrap().is_nullable());
                if !nullable_column {
                    panics.push(format!("{what}: accepted"));
                }
            }
            Err(e) => panics.push(format!("{what}: {e}")),
        }
    }
    assert!(panics.is_empty(), "{panics:#?}");
}

#[test]
fn unusual_but_valid_layouts_are_accepted_and_every_row_reads() {
    let base = good(12);
    let fields = nullable(&base.schema());
    let n = base.num_rows();
    // A slice, so that every array has an offset.
    assert_eq!(judge(&base.slice(3, 7)), Ok(true));
    assert_eq!(judge(&base.slice(12, 0)), Ok(true));
    // A dictionary whose null keys hold values past its end, and whose values
    // hold a null that a key points at.
    let at = base.schema().index_of(col::SCOPE_NAME).unwrap();
    let keys = Int32Array::from_iter((0..n).map(|i| match i % 3 {
        0 => None,
        1 => Some(0),
        _ => Some(1),
    }));
    let keys = {
        // The null slots hold 1000 in the buffer.
        let values: Vec<i32> = (0..n)
            .map(|i| if i % 3 == 0 { 1000 } else { keys.value(i) })
            .collect();
        Int32Array::new(values.into(), keys.nulls().cloned())
    };
    let values: ArrayRef = Arc::new(StringArray::from(vec![Some("lib"), None]));
    let d = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
    let mut c = base.columns().to_vec();
    c[at] = Arc::new(d);
    let batch = build(fields, c, n);
    assert_eq!(judge(&batch), Ok(true));
    let columns = LogColumns::try_new(&batch).unwrap();
    let names: Vec<Option<&str>> = (0..n).map(|r| columns.origin(r).scope_name).collect();
    assert_eq!(names[..3], [None, Some("lib"), None]);
    // Its rows copy into a new batch, which reads back the same.
    let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
    for r in 0..n {
        b.append_from(&columns, 0, r);
    }
    let copy = b.finish();
    let again = LogColumns::try_new(&copy).unwrap();
    for r in 0..n {
        assert_eq!(again.record(r), columns.record(r));
        assert_eq!(again.origin(r), columns.origin(r));
    }
}

#[test]
fn the_builder_is_full_at_each_of_its_bounds() {
    let rec = LogRecord {
        attrs: b"0123456789",
        ..LogRecord::default()
    };
    let mut b = LogBatchBuilder::new(BatchLimits {
        max_rows: 3,
        max_bytes: 1 << 30,
    });
    for i in 0..3 {
        assert!(!b.is_full(), "{i}");
        b.append(&rec, &Origin::default());
    }
    assert!(b.is_full());
    assert_eq!(b.finish().num_rows(), 3);
    assert!(!b.is_full());
    // Bytes: a body alone fills it; the origin values count once.
    let mut b = LogBatchBuilder::new(BatchLimits {
        max_rows: 100,
        max_bytes: 1000,
    });
    let big = vec![b'x'; 1000];
    b.append(
        &LogRecord {
            body: Some(&big),
            ..LogRecord::default()
        },
        &Origin::default(),
    );
    assert!(b.is_full());
    let mut b = LogBatchBuilder::new(BatchLimits {
        max_rows: 1000,
        max_bytes: 2000,
    });
    let resource = vec![b'r'; 900];
    let origin = Origin {
        resource: Some(&resource),
        ..Origin::default()
    };
    for _ in 0..30 {
        b.append(&LogRecord::default(), &origin);
    }
    // 900 bytes of resource once and 28 bytes of keys per row.
    assert_eq!(b.value_bytes(), 900 + 30 * 28);
    assert!(!b.is_full());
}
