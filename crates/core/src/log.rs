//! The log table: one record, its builder and its reader. The columns are
//! defined by [`log_schema`](crate::log_schema).

use crate::builder::{
    ATTRS_BYTES_PER_ROW, PRESIZED_ROWS, SHORT_STRING_BYTES, STRING_COLUMN_LIMIT, put_bytes, put_str,
};
use crate::columns::{Dict, bytes, dict, get, string};
use crate::origin::{KEY_BYTES, ORIGIN_COLUMNS, OriginBuilder, slot};
use crate::schema::check_batch;
use crate::{BatchLimits, Origin, OriginKeys, Result, SpanId, TraceId, col, log_schema};
use arrow_array::builder::{
    FixedSizeBinaryBuilder, Int32Builder, Int64Builder, LargeBinaryBuilder, StringBuilder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, Int32Array, Int64Array, LargeBinaryArray, RecordBatch,
    StringArray, UInt32Array, UInt64Array,
};
use std::sync::Arc;

/// One log record without its origin, borrowing its variable-length values.
///
/// Field names and meanings match the columns of the log table. The origin
/// (resource and scope) is not part of the record: it is stored once per
/// batch and given to the builder as [`Origin`] or [`OriginKeys`], and read
/// back with [`LogColumns::origin`]. The default is an all-zero, empty
/// record, which is only useful as a base for struct update syntax.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LogRecord<'a> {
    /// `time_ns` column: the time the record is filed and sorted by, Unix
    /// nanoseconds.
    pub time_ns: i64,
    /// `time_unix_nano` column: as sent.
    pub time_unix_nano: i64,
    /// `observed_time_unix_nano` column: as sent.
    pub observed_time_unix_nano: i64,
    /// `severity_number` column: the OTLP `SeverityNumber`, 0 if unset.
    pub severity_number: i32,
    /// `severity_text` column.
    pub severity_text: Option<&'a str>,
    /// `body` column: the serialized OTLP `AnyValue`, as received (no length
    /// prefix); `None` if the record had none.
    pub body: Option<&'a [u8]>,
    /// `attrs` column: length-prefixed OTLP `KeyValue` messages.
    pub attrs: &'a [u8],
    /// `dropped_attributes_count` column.
    pub dropped_attributes_count: u32,
    /// `flags` column: the OTLP log record flags.
    pub flags: u32,
    /// `trace_id` column; `None` when the sender's value was empty or zero.
    pub trace_id: Option<TraceId>,
    /// `span_id` column; `None` when the sender's value was empty or zero.
    pub span_id: Option<SpanId>,
    /// `event_name` column.
    pub event_name: Option<&'a str>,
    /// `arrival` column: the write-ahead-log record the row arrived in. 0
    /// until the engine sets it.
    pub arrival: u64,
    /// `seq` column: the row's position in that record, in decoder order. 0
    /// until the engine sets it.
    pub seq: u32,
}

/// Accumulates [`LogRecord`]s into an Arrow batch with the log schema.
///
/// The limits, the 1 GiB string guard and the way origin values are stored
/// once per batch are those of
/// [`SpanBatchBuilder`](crate::SpanBatchBuilder), which see. The builder
/// never refuses a row: callers check [`is_full`](Self::is_full) after every
/// append and call [`finish`](Self::finish), and must reject a single
/// `severity_text` or `event_name` longer than 1 GiB themselves.
pub struct LogBatchBuilder {
    limits: BatchLimits,
    rows: usize,
    /// Value bytes of the rows, with the keys but without the dictionaries.
    value_bytes: usize,
    /// Bytes held by the fullest string column other than the origin ones.
    max_string_column: usize,
    string_column_limit: usize,
    origin: OriginBuilder,

    time_ns: Int64Builder,
    time_unix_nano: Int64Builder,
    observed_time_unix_nano: Int64Builder,
    severity_number: Int32Builder,
    severity_text: StringBuilder,
    body: LargeBinaryBuilder,
    attrs: LargeBinaryBuilder,
    dropped_attributes_count: UInt32Builder,
    flags: UInt32Builder,
    trace_id: FixedSizeBinaryBuilder,
    span_id: FixedSizeBinaryBuilder,
    event_name: StringBuilder,
    arrival: UInt64Builder,
    seq: UInt32Builder,
}

/// What [`LogBatchBuilder::with_reserve`] makes room for: a number of rows
/// and the bytes of each column whose values vary in length (origin values
/// are not reserved: they are stored once per batch, and how many distinct
/// ones there are is not known from the rows).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogReserve {
    /// Rows; the fixed-width columns hold this many.
    pub rows: usize,
    /// Bytes of `body` over all the rows.
    pub body: usize,
    /// Bytes of `attrs` over all the rows.
    pub attrs: usize,
    /// Bytes of `severity_text` over all the rows.
    pub severity_text: usize,
    /// Bytes of `event_name` over all the rows.
    pub event_name: usize,
}

impl LogBatchBuilder {
    /// Creates an empty builder with the given limits.
    pub fn new(limits: BatchLimits) -> Self {
        let n = limits.max_rows.min(PRESIZED_ROWS);
        Self::with_reserve(
            limits,
            &LogReserve {
                rows: n,
                body: n * ATTRS_BYTES_PER_ROW,
                attrs: n * ATTRS_BYTES_PER_ROW,
                severity_text: n * SHORT_STRING_BYTES,
                event_name: n * SHORT_STRING_BYTES,
            },
        )
    }

    /// Creates an empty builder that holds `reserve.rows` rows (at most
    /// `limits.max_rows`) and exactly the bytes given for each variable-width
    /// column without growing a buffer: for a caller that knows what it is
    /// going to append, so that a large value is not followed by the
    /// doubling of its buffer. Appending more than reserved still works, by
    /// growing. A builder is reserved for one batch: after
    /// [`finish`](Self::finish) its buffers start empty.
    pub fn with_reserve(limits: BatchLimits, reserve: &LogReserve) -> Self {
        let n = reserve.rows.min(limits.max_rows);
        Self {
            limits,
            rows: 0,
            value_bytes: 0,
            max_string_column: 0,
            string_column_limit: STRING_COLUMN_LIMIT,
            origin: OriginBuilder::new(n),
            time_ns: Int64Builder::with_capacity(n),
            time_unix_nano: Int64Builder::with_capacity(n),
            observed_time_unix_nano: Int64Builder::with_capacity(n),
            severity_number: Int32Builder::with_capacity(n),
            severity_text: StringBuilder::with_capacity(n, reserve.severity_text),
            body: LargeBinaryBuilder::with_capacity(n, reserve.body),
            attrs: LargeBinaryBuilder::with_capacity(n, reserve.attrs),
            dropped_attributes_count: UInt32Builder::with_capacity(n),
            flags: UInt32Builder::with_capacity(n),
            trace_id: FixedSizeBinaryBuilder::with_capacity(n, 16),
            span_id: FixedSizeBinaryBuilder::with_capacity(n, 8),
            event_name: StringBuilder::with_capacity(n, reserve.event_name),
            arrival: UInt64Builder::with_capacity(n),
            seq: UInt32Builder::with_capacity(n),
        }
    }

    /// Stores the values of `origin` in the dictionaries of the batch being
    /// built, each distinct value once, and returns their keys. The keys are
    /// valid until the next [`finish`](Self::finish); see
    /// [`SpanBatchBuilder::intern_origin`](crate::SpanBatchBuilder::intern_origin).
    pub fn intern_origin(&mut self, origin: &Origin<'_>) -> OriginKeys {
        self.origin.intern(origin)
    }

    /// True if `keys` were made for the batch being built, that is, no
    /// [`finish`](Self::finish) has happened since.
    pub fn is_current(&self, keys: &OriginKeys) -> bool {
        self.origin.is_current(keys)
    }

    /// Appends one record with the origin given by `origin`, which must be
    /// from [`intern_origin`](Self::intern_origin) on this builder since its
    /// last [`finish`](Self::finish). Its cost does not depend on the size of
    /// the origin values.
    ///
    /// # Panics
    ///
    /// Panics if `origin` is not current, instead of storing keys that point
    /// at the wrong values.
    pub fn append_record(&mut self, r: &LogRecord<'_>, origin: &OriginKeys) {
        self.origin.push(origin);
        // The id types fix the lengths, so these appends cannot fail.
        const LEN: &str = "id length is fixed by its type";
        match r.trace_id {
            Some(t) => self.trace_id.append_value(t.0).expect(LEN),
            None => self.trace_id.append_null(),
        }
        match r.span_id {
            Some(s) => self.span_id.append_value(s.0).expect(LEN),
            None => self.span_id.append_null(),
        }
        self.time_ns.append_value(r.time_ns);
        self.time_unix_nano.append_value(r.time_unix_nano);
        self.observed_time_unix_nano
            .append_value(r.observed_time_unix_nano);
        self.severity_number.append_value(r.severity_number);
        self.attrs.append_value(r.attrs);
        self.dropped_attributes_count
            .append_value(r.dropped_attributes_count);
        self.flags.append_value(r.flags);
        self.arrival.append_value(r.arrival);
        self.seq.append_value(r.seq);

        let mut fullest = self.max_string_column;
        let mut bytes = r.attrs.len() + ORIGIN_COLUMNS * KEY_BYTES;
        bytes += put_str(&mut self.severity_text, r.severity_text, &mut fullest);
        bytes += put_str(&mut self.event_name, r.event_name, &mut fullest);
        bytes += put_bytes(&mut self.body, r.body);

        self.rows += 1;
        self.value_bytes += bytes;
        self.max_string_column = fullest;
    }

    /// Appends one record, interning `origin` first. This hashes the origin
    /// values on every call; see [`append_record`](Self::append_record) and
    /// [`append_from`](Self::append_from) for the cheaper paths.
    pub fn append(&mut self, r: &LogRecord<'_>, origin: &Origin<'_>) {
        let keys = self.intern_origin(origin);
        self.append_record(r, &keys);
    }

    /// Appends row `row` of `columns`, a batch with the log schema.
    ///
    /// `source` is the caller's number for that batch and must stay the same
    /// batch for as long as this builder is used. A distinct origin of a
    /// source batch is hashed once per output batch, not once per row; see
    /// [`SpanBatchBuilder::append_from`](crate::SpanBatchBuilder::append_from).
    ///
    /// # Panics
    ///
    /// Panics if `row` is out of range for `columns`.
    pub fn append_from(&mut self, columns: &LogColumns<'_>, source: usize, row: usize) {
        let record = columns.record(row);
        self.append_record_from(columns, source, row, &record);
    }

    /// Like [`append_from`](Self::append_from), but the row gets the `body`
    /// and `attrs` given here instead of the ones the source row holds, whose
    /// other values are copied as they are. For a caller that carries rows
    /// between parts and has to change how the raw columns are stored.
    ///
    /// # Panics
    ///
    /// Panics if `row` is out of range for `columns`.
    pub fn append_from_with_raw(
        &mut self,
        columns: &LogColumns<'_>,
        source: usize,
        row: usize,
        body: Option<&[u8]>,
        attrs: &[u8],
    ) {
        let record = LogRecord {
            body,
            attrs,
            ..columns.record(row)
        };
        self.append_record_from(columns, source, row, &record);
    }

    fn append_record_from(
        &mut self,
        columns: &LogColumns<'_>,
        source: usize,
        row: usize,
        record: &LogRecord<'_>,
    ) {
        let keys = self
            .origin
            .keys_for(source, columns.origin_keys(row), || columns.origin(row));
        self.append_record(record, &keys);
    }

    /// Number of rows appended since the last [`finish`](Self::finish).
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Sum of the lengths of the variable-length values of the batch being
    /// built: `severity_text`, `event_name`, `body` and `attrs` of every row,
    /// except that each origin value is counted once however many rows use
    /// it, plus the 4-byte key every row holds for each of the seven origin
    /// columns. Fixed-width columns are not counted.
    pub fn value_bytes(&self) -> usize {
        self.value_bytes + self.origin.dictionary_bytes()
    }

    /// True if no row has been appended.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// True once the row bound or the byte bound has been reached, or any
    /// single string column holds 1 GiB. Callers must check this after every
    /// append and [`finish`](Self::finish) when it is true.
    pub fn is_full(&self) -> bool {
        self.is_full_with(0)
    }

    /// Like [`is_full`](Self::is_full) for a builder that would hold
    /// `extra_bytes` more value bytes: for a caller that appends rows without
    /// their `body` and `attrs` to find where a batch ends, and counts those
    /// two itself.
    pub fn is_full_with(&self, extra_bytes: usize) -> bool {
        self.rows >= self.limits.max_rows
            || self.value_bytes().saturating_add(extra_bytes) >= self.limits.max_bytes
            || self
                .max_string_column
                .max(self.origin.longest_string_dictionary())
                >= self.string_column_limit
    }

    /// Returns the rows appended so far as a batch with the log schema and
    /// resets the builder to empty. Every [`OriginKeys`] made before this
    /// call is invalid after it.
    pub fn finish(&mut self) -> RecordBatch {
        self.rows = 0;
        self.value_bytes = 0;
        self.max_string_column = 0;
        let [
            resource,
            service_name,
            resource_schema_url,
            scope,
            scope_name,
            scope_version,
            scope_schema_url,
        ] = self.origin.finish();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.time_ns.finish()),
            Arc::new(self.time_unix_nano.finish()),
            Arc::new(self.observed_time_unix_nano.finish()),
            Arc::new(self.severity_number.finish()),
            Arc::new(self.severity_text.finish()),
            Arc::new(self.body.finish()),
            Arc::new(self.attrs.finish()),
            Arc::new(self.dropped_attributes_count.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.event_name.finish()),
            service_name,
            scope_name,
            scope_version,
            resource_schema_url,
            scope_schema_url,
            resource,
            scope,
            Arc::new(self.arrival.finish()),
            Arc::new(self.seq.finish()),
        ];
        // The column order above is the schema order, which the schema's
        // golden test and the round-trip tests pin.
        RecordBatch::try_new(log_schema(), columns).expect("builders produce the log schema")
    }
}

/// Typed, checked access to the columns of a batch with the log schema.
///
/// [`try_new`](Self::try_new) verifies the batch once, so reading a row
/// afterwards cannot fail. The origin columns are dictionary columns; a row
/// read from them is resolved through the batch's own dictionary.
#[derive(Clone, Copy)]
pub struct LogColumns<'a> {
    time_ns: &'a Int64Array,
    time_unix_nano: &'a Int64Array,
    observed_time_unix_nano: &'a Int64Array,
    severity_number: &'a Int32Array,
    severity_text: &'a StringArray,
    body: &'a LargeBinaryArray,
    attrs: &'a LargeBinaryArray,
    dropped_attributes_count: &'a UInt32Array,
    flags: &'a UInt32Array,
    trace_id: &'a FixedSizeBinaryArray,
    span_id: &'a FixedSizeBinaryArray,
    event_name: &'a StringArray,
    service_name: Dict<'a, StringArray>,
    scope_name: Dict<'a, StringArray>,
    scope_version: Dict<'a, StringArray>,
    resource_schema_url: Dict<'a, StringArray>,
    scope_schema_url: Dict<'a, StringArray>,
    resource: Dict<'a, LargeBinaryArray>,
    scope: Dict<'a, LargeBinaryArray>,
    arrival: &'a UInt64Array,
    seq: &'a UInt32Array,
}

impl<'a> LogColumns<'a> {
    /// Checks that `batch` has the log schema and wraps it.
    ///
    /// The columns must appear in schema order with the schema's names and
    /// data types, a column the schema declares non-nullable must hold no
    /// nulls, and every dictionary key must be inside its dictionary. Whether
    /// the batch's own field metadata says nullable is not checked, because
    /// files read back from storage often mark every column nullable.
    ///
    /// Returns [`Error::InvalidArgument`](crate::Error::InvalidArgument)
    /// naming the first offending column; a span batch is refused.
    pub fn try_new(batch: &'a RecordBatch) -> Result<Self> {
        check_batch("log", &log_schema(), batch)?;
        const W: &str = "log";
        Ok(Self {
            time_ns: get(W, batch, col::TIME_NS)?,
            time_unix_nano: get(W, batch, col::TIME_UNIX_NANO)?,
            observed_time_unix_nano: get(W, batch, col::OBSERVED_TIME_UNIX_NANO)?,
            severity_number: get(W, batch, col::SEVERITY_NUMBER)?,
            severity_text: get(W, batch, col::SEVERITY_TEXT)?,
            body: get(W, batch, col::BODY)?,
            attrs: get(W, batch, col::ATTRS)?,
            dropped_attributes_count: get(W, batch, col::DROPPED_ATTRIBUTES_COUNT)?,
            flags: get(W, batch, col::FLAGS)?,
            trace_id: get(W, batch, col::TRACE_ID)?,
            span_id: get(W, batch, col::SPAN_ID)?,
            event_name: get(W, batch, col::EVENT_NAME)?,
            service_name: dict(W, batch, col::SERVICE_NAME)?,
            scope_name: dict(W, batch, col::SCOPE_NAME)?,
            scope_version: dict(W, batch, col::SCOPE_VERSION)?,
            resource_schema_url: dict(W, batch, col::RESOURCE_SCHEMA_URL)?,
            scope_schema_url: dict(W, batch, col::SCOPE_SCHEMA_URL)?,
            resource: dict(W, batch, col::RESOURCE)?,
            scope: dict(W, batch, col::SCOPE)?,
            arrival: get(W, batch, col::ARRIVAL)?,
            seq: get(W, batch, col::SEQ)?,
        })
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.time_ns.len()
    }

    /// True if the batch has no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The dictionary key of each origin column at `row`, in [`Origin`]
    /// field order, `None` for a null; see
    /// [`SpanColumns::origin_keys`](crate::SpanColumns::origin_keys).
    ///
    /// # Panics
    ///
    /// Panics if `row >= self.len()`.
    pub fn origin_keys(&self, row: usize) -> [Option<u32>; ORIGIN_COLUMNS] {
        let mut out = [None; ORIGIN_COLUMNS];
        let mut put = |i: usize, key: Option<usize>| out[i] = key.map(|k| k as u32);
        put(slot::RESOURCE, self.resource.key(row));
        put(slot::SERVICE_NAME, self.service_name.key(row));
        put(slot::RESOURCE_SCHEMA_URL, self.resource_schema_url.key(row));
        put(slot::SCOPE, self.scope.key(row));
        put(slot::SCOPE_NAME, self.scope_name.key(row));
        put(slot::SCOPE_VERSION, self.scope_version.key(row));
        put(slot::SCOPE_SCHEMA_URL, self.scope_schema_url.key(row));
        out
    }

    /// The origin values of one row, borrowed from the batch.
    ///
    /// # Panics
    ///
    /// Panics if `row >= self.len()`.
    pub fn origin(&self, row: usize) -> Origin<'a> {
        Origin {
            resource: self.resource.get(row),
            service_name: self.service_name.get(row),
            resource_schema_url: self.resource_schema_url.get(row),
            scope: self.scope.get(row),
            scope_name: self.scope_name.get(row),
            scope_version: self.scope_version.get(row),
            scope_schema_url: self.scope_schema_url.get(row),
        }
    }

    /// Reads one row, borrowing its values from the batch.
    ///
    /// # Panics
    ///
    /// Panics if `row >= self.len()`.
    pub fn record(&self, row: usize) -> LogRecord<'a> {
        let id_len = "id column width is checked by its data type";
        LogRecord {
            time_ns: self.time_ns.value(row),
            time_unix_nano: self.time_unix_nano.value(row),
            observed_time_unix_nano: self.observed_time_unix_nano.value(row),
            severity_number: self.severity_number.value(row),
            severity_text: string(self.severity_text, row),
            body: bytes(self.body, row),
            attrs: self.attrs.value(row),
            dropped_attributes_count: self.dropped_attributes_count.value(row),
            flags: self.flags.value(row),
            trace_id: self
                .trace_id
                .is_valid(row)
                .then(|| TraceId::from_slice(self.trace_id.value(row)).expect(id_len)),
            span_id: self
                .span_id
                .is_valid(row)
                .then(|| SpanId::from_slice(self.span_id.value(row)).expect(id_len)),
            event_name: string(self.event_name, row),
            arrival: self.arrival.value(row),
            seq: self.seq.value(row),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Error, SpanBatchBuilder, SpanRecord};
    use arrow_array::cast::AsArray;
    use arrow_schema::{DataType, Field, Schema};

    fn full_record<'a>(attrs: &'a [u8], body: &'a [u8]) -> LogRecord<'a> {
        LogRecord {
            time_ns: 100,
            time_unix_nano: 0,
            observed_time_unix_nano: 100,
            severity_number: 9,
            severity_text: Some("INFO"),
            body: Some(body),
            attrs,
            dropped_attributes_count: 2,
            flags: 1,
            trace_id: Some(TraceId([1; 16])),
            span_id: Some(SpanId([2; 8])),
            event_name: Some("gen_ai.choice"),
            arrival: 7,
            seq: 3,
        }
    }

    fn origin() -> Origin<'static> {
        Origin {
            resource: Some(b"res"),
            service_name: Some("svc"),
            resource_schema_url: Some("ru"),
            scope: Some(b"sc"),
            scope_name: Some("lib"),
            scope_version: Some("1"),
            scope_schema_url: Some("su"),
        }
    }

    fn dictionary_len(batch: &RecordBatch, column: &str) -> usize {
        batch
            .column_by_name(column)
            .unwrap()
            .as_any_dictionary()
            .values()
            .len()
    }

    #[test]
    fn round_trip_with_nulls_and_large_values() {
        let big = vec![0xabu8; 1 << 20];
        let records = [
            full_record(&big, &big),
            LogRecord::default(),
            full_record(&[], b""),
        ];
        let origins = [origin(), Origin::default(), origin()];
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        for (r, o) in records.iter().zip(&origins) {
            b.append(r, o);
        }
        assert_eq!(b.rows(), 3);
        let batch = b.finish();
        assert!(b.is_empty() && b.value_bytes() == 0);
        assert_eq!(batch.schema(), log_schema());
        let cols = LogColumns::try_new(&batch).unwrap();
        assert_eq!(cols.len(), 3);
        for i in 0..3 {
            assert_eq!(cols.record(i), records[i], "row {i}");
            assert_eq!(cols.origin(i), origins[i], "row {i}");
        }
        // An absent body is not an empty one.
        assert_eq!(cols.record(1).body, None);
        assert_eq!(cols.record(2).body, Some(&b""[..]));
        assert_eq!(cols.record(1).trace_id, None);
        // The builder is reusable after finish.
        b.append(&records[1], &origins[1]);
        assert_eq!(LogColumns::try_new(&b.finish()).unwrap().len(), 1);
    }

    #[test]
    fn empty_batch_is_valid() {
        let batch = LogBatchBuilder::new(BatchLimits::DEFAULT).finish();
        assert!(LogColumns::try_new(&batch).unwrap().is_empty());
    }

    #[test]
    fn full_on_row_bound() {
        let mut b = LogBatchBuilder::new(BatchLimits {
            max_rows: 3,
            max_bytes: usize::MAX,
        });
        let r = LogRecord::default();
        assert!(b.is_empty() && !b.is_full());
        b.append(&r, &Origin::default());
        b.append(&r, &Origin::default());
        assert!(!b.is_full());
        b.append(&r, &Origin::default());
        assert!(b.is_full());
        b.finish();
        assert!(!b.is_full());
    }

    #[test]
    fn full_on_byte_bound_counting_origin_once() {
        let mut b = LogBatchBuilder::new(BatchLimits {
            max_rows: 1_000,
            max_bytes: 100,
        });
        let r = LogRecord {
            severity_text: Some("INFO"), // 4
            event_name: Some("ev"),      // 2
            body: Some(&[0; 10]),        // 10
            attrs: &[0; 14],             // 14
            ..LogRecord::default()
        };
        let o = Origin {
            resource: Some(&[0; 10]), // 10, once
            scope_name: Some("lib"),  // 3, once
            ..Origin::default()
        };
        let keys = b.intern_origin(&o);
        b.append_record(&r, &keys);
        // Per row: 30 and seven 4-byte keys. Once: 13 of origin.
        assert_eq!(b.value_bytes(), 30 + 28 + 13);
        assert!(!b.is_full());
        b.append_record(&r, &keys);
        assert_eq!(b.value_bytes(), 2 * (30 + 28) + 13);
        assert!(b.is_full());
        assert_eq!(b.rows(), 2);
    }

    #[test]
    fn full_when_one_string_column_reaches_its_limit() {
        let mut b = LogBatchBuilder::new(BatchLimits {
            max_rows: 1_000,
            max_bytes: usize::MAX,
        });
        b.string_column_limit = 100;
        let r = LogRecord {
            // Spread over two columns: the total passes 100 but no single
            // column does, so the builder is not full.
            severity_text: Some("abcdefghij"),
            event_name: Some("abcdefghij"),
            ..LogRecord::default()
        };
        for _ in 0..9 {
            b.append(&r, &Origin::default());
        }
        assert!(b.value_bytes() > 100 && !b.is_full());
        b.append(&r, &Origin::default());
        assert!(b.is_full());
        b.finish();
        assert!(!b.is_full());
    }

    #[test]
    fn full_when_an_origin_dictionary_reaches_the_string_limit() {
        let mut b = LogBatchBuilder::new(BatchLimits {
            max_rows: 1_000,
            max_bytes: usize::MAX,
        });
        b.string_column_limit = 100;
        let url = "u".repeat(100);
        b.intern_origin(&Origin {
            scope_schema_url: Some(&url),
            ..Origin::default()
        });
        assert!(b.is_full());
    }

    #[test]
    fn a_shared_origin_is_stored_once_per_batch() {
        let resource = vec![9u8; 10_000];
        let o = Origin {
            resource: Some(&resource),
            service_name: Some("svc"),
            ..Origin::default()
        };
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        let keys = b.intern_origin(&o);
        assert_eq!(b.intern_origin(&o), keys);
        for n in 0..1000 {
            b.append_record(
                &LogRecord {
                    seq: n,
                    ..LogRecord::default()
                },
                &keys,
            );
        }
        assert!(b.value_bytes() < 10_100 + 1000 * 28);
        let batch = b.finish();
        assert_eq!(dictionary_len(&batch, "resource"), 1);
        assert_eq!(dictionary_len(&batch, "service_name"), 1);
        assert_eq!(dictionary_len(&batch, "scope"), 0);
        // Copied into every row this would be 10 MB.
        assert!(batch.get_array_memory_size() < 1_000_000);
        let cols = LogColumns::try_new(&batch).unwrap();
        for row in [0, 500, 999] {
            assert_eq!(cols.origin(row), o);
        }
    }

    #[test]
    #[should_panic(expected = "already finished")]
    fn keys_from_before_finish_are_refused() {
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        let keys = b.intern_origin(&origin());
        b.finish();
        assert!(!b.is_current(&keys));
        b.append_record(&LogRecord::default(), &keys);
    }

    /// A batch whose dictionaries are numbered differently from what a plain
    /// copy would give, and which has values nobody uses.
    fn scrambled_source() -> RecordBatch {
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        let names = ["a", "b", "c"];
        let keys: Vec<OriginKeys> = names
            .iter()
            .map(|n| {
                b.intern_origin(&Origin {
                    service_name: Some(n),
                    resource: Some(n.as_bytes()),
                    ..Origin::default()
                })
            })
            .collect();
        let none = b.intern_origin(&Origin::default());
        for k in [keys[2], keys[0], keys[2], none, keys[1], keys[0]] {
            b.append_record(&full_record(b"at", b"bd"), &k);
        }
        b.finish()
    }

    #[test]
    fn append_from_copies_rows_across_different_dictionaries() {
        let one = scrambled_source();
        let mut sb = LogBatchBuilder::new(BatchLimits::DEFAULT);
        for name in ["c", "z", "a"] {
            sb.append(
                &LogRecord {
                    seq: 9,
                    ..LogRecord::default()
                },
                &Origin {
                    service_name: Some(name),
                    resource: Some(name.as_bytes()),
                    ..Origin::default()
                },
            );
        }
        let two = sb.finish();
        let (c1, c2) = (
            LogColumns::try_new(&one).unwrap(),
            LogColumns::try_new(&two).unwrap(),
        );

        let mut out = LogBatchBuilder::new(BatchLimits::DEFAULT);
        let mut want = Vec::new();
        for (source, cols) in [(0usize, &c1), (1, &c2)] {
            for row in (0..cols.len()).rev() {
                out.append_from(cols, source, row);
                want.push((cols.record(row), cols.origin(row)));
            }
        }
        // The copy hashed each distinct origin of a source once.
        assert_eq!(out.origin.copied.len(), 4 + 3);
        let batch = out.finish();
        assert!(out.origin.copied.is_empty());
        let got = LogColumns::try_new(&batch).unwrap();
        for (i, (r, o)) in want.iter().enumerate() {
            assert_eq!(&got.record(i), r, "row {i}");
            assert_eq!(&got.origin(i), o, "row {i}");
        }
        // a, b, c, none from the first source and z from the second.
        assert_eq!(dictionary_len(&batch, "service_name"), 4);
        assert_eq!(dictionary_len(&batch, "resource"), 4);
    }

    #[test]
    fn append_from_with_raw_replaces_only_body_and_attrs() {
        let source = scrambled_source();
        let cols = LogColumns::try_new(&source).unwrap();
        let mut out = LogBatchBuilder::new(BatchLimits::DEFAULT);
        out.append_from_with_raw(&cols, 0, 0, None, b"new");
        let batch = out.finish();
        let got = LogColumns::try_new(&batch).unwrap();
        let want = LogRecord {
            body: None,
            attrs: b"new",
            ..cols.record(0)
        };
        assert_eq!(got.record(0), want);
        assert_eq!(got.origin(0), cols.origin(0));
    }

    fn valid_batch() -> RecordBatch {
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&full_record(&[], b"x"), &origin());
        b.finish()
    }

    fn err_text(batch: &RecordBatch) -> String {
        match LogColumns::try_new(batch) {
            Err(Error::InvalidArgument(m)) => m,
            Err(e) => panic!("wrong error kind: {e:?}"),
            Ok(_) => panic!("batch was accepted"),
        }
    }

    fn fields_of(b: &RecordBatch) -> Vec<Field> {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect()
    }

    #[test]
    fn refuses_a_span_batch() {
        let mut b = SpanBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&SpanRecord::default());
        let m = err_text(&b.finish());
        assert!(m.starts_with("log batch"), "{m}");
        assert!(matches!(
            crate::SpanColumns::try_new(&valid_batch()),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn refuses_a_missing_column() {
        let b = valid_batch();
        let mut idx: Vec<usize> = (0..b.num_columns()).collect();
        idx.remove(5);
        let m = err_text(&b.project(&idx).unwrap());
        assert!(m.contains("columns"), "{m}");
        // The same count with another name in the place of a column.
        let mut fields = fields_of(&b);
        fields[5] = Field::new("message", DataType::LargeBinary, true);
        let bad =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec()).unwrap();
        let m = err_text(&bad);
        assert!(m.contains("`message`") && m.contains("`body`"), "{m}");
    }

    #[test]
    fn refuses_a_wrong_type_naming_the_column() {
        let b = valid_batch();
        let mut fields = fields_of(&b);
        let mut cols: Vec<ArrayRef> = b.columns().to_vec();
        fields[3] = Field::new("severity_number", DataType::Int64, false);
        cols[3] = Arc::new(Int64Array::from(vec![9i64]));
        let bad = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        let m = err_text(&bad);
        assert!(m.contains("`severity_number`"), "{m}");
    }

    #[test]
    fn refuses_nulls_in_a_required_column_and_accepts_all_nullable_fields() {
        let b = valid_batch();
        let loose: Vec<Field> = fields_of(&b)
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect();
        let ok = RecordBatch::try_new(Arc::new(Schema::new(loose.clone())), b.columns().to_vec())
            .unwrap();
        assert!(LogColumns::try_new(&ok).is_ok());
        let mut cols: Vec<ArrayRef> = b.columns().to_vec();
        cols[3] = Arc::new(Int32Array::from(vec![None::<i32>]));
        let bad = RecordBatch::try_new(Arc::new(Schema::new(loose)), cols).unwrap();
        assert!(err_text(&bad).contains("`severity_number`"));
    }
}
