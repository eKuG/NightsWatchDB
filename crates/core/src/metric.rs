//! The metric tables: the schemas, the builder of the buffer table and the
//! reader of it.
//!
//! Three schemas are defined here.
//!
//! - [`metric_schema`] is the buffer: one row per data point, with the
//!   identity of its metric and series in front of the point's values. It is
//!   never written to disk, so it may change at no format cost.
//! - [`series_schema`] is `series.parquet` of a metric part: one row per
//!   series.
//! - [`points_schema`] is `points.parquet` of a metric part: one row per
//!   point, with no series column; the rows follow the series rows.
//!
//! The point columns of [`metric_schema`] are exactly [`points_schema`], in
//! the same order and at the end, so a flush builds point batches from buffer
//! batches by selecting rows, with no conversion.
//!
//! Point columns are typed and nullable: a column that does not belong to the
//! kind of the point is null, and Parquet stores a run of nulls for almost
//! nothing. `kind` is the field number of the data oneof of the OTLP `Metric`:
//! 5 gauge, 7 sum, 9 histogram, 10 exponential histogram, 11 summary.
//! `exemplars` is a concatenation of the OTLP `Exemplar` messages as received,
//! each preceded by its length as a protobuf varint, as `events` is in the
//! span table. Core never parses it.

use crate::builder::{ATTRS_BYTES_PER_ROW, PRESIZED_ROWS, STRING_COLUMN_LIMIT, put_bytes};
use crate::columns::{Dict, bytes, dict_with, get};
use crate::origin::{KEY_BYTES, ORIGIN_COLUMNS, OriginBuilder, OriginColumn, slot};
use crate::schema::check_batch;
use crate::{BatchLimits, Error, Origin, OriginKeys, Result, col};
use arrow_array::builder::{
    BooleanBuilder, FixedSizeBinaryBuilder, Float64Builder, Int32Builder, Int64Builder,
    LargeBinaryBuilder, ListBuilder, UInt8Builder, UInt32Builder, UInt64Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, FixedSizeBinaryArray, Float64Array,
    Int32Array, Int64Array, LargeBinaryArray, ListArray, PrimitiveArray, RecordBatch, StringArray,
    UInt8Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::collections::hash_map::RandomState;
use std::sync::{Arc, OnceLock};

/// Bytes a list element counts for in [`MetricBatchBuilder::value_bytes`].
const LIST_ELEMENT_BYTES: usize = 8;

/// Identity columns that are dictionaries: `name`, `unit`, `description`,
/// `metadata`.
const IDENTITY_DICTIONARIES: usize = 4;

fn dict_of(value: DataType) -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(value))
}

fn list_of(value: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", value, true)))
}

/// The seven origin fields, in the order of the span and log tables.
fn origin_fields() -> Vec<Field> {
    use DataType::*;
    let f = Field::new;
    vec![
        f(col::SERVICE_NAME, dict_of(Utf8), true),
        f(col::SCOPE_NAME, dict_of(Utf8), true),
        f(col::SCOPE_VERSION, dict_of(Utf8), true),
        f(col::RESOURCE_SCHEMA_URL, dict_of(Utf8), true),
        f(col::SCOPE_SCHEMA_URL, dict_of(Utf8), true),
        f(col::RESOURCE, dict_of(LargeBinary), true),
        f(col::SCOPE, dict_of(LargeBinary), true),
    ]
}

fn point_fields() -> Vec<Field> {
    use DataType::*;
    let f = Field::new;
    vec![
        f(col::TIME_NS, Int64, false),
        f(col::START_NS, Int64, false),
        f(col::FLAGS, UInt32, false),
        f(col::INT_VALUE, Int64, true),
        f(col::DOUBLE_VALUE, Float64, true),
        f(col::COUNT, UInt64, true),
        f(col::SUM, Float64, true),
        f(col::MIN, Float64, true),
        f(col::MAX, Float64, true),
        f(col::BOUNDS, list_of(Float64), true),
        f(col::BUCKET_COUNTS, list_of(UInt64), true),
        f(col::SCALE, Int32, true),
        f(col::ZERO_COUNT, UInt64, true),
        f(col::ZERO_THRESHOLD, Float64, true),
        f(col::POSITIVE_OFFSET, Int32, true),
        f(col::NEGATIVE_OFFSET, Int32, true),
        f(col::POSITIVE_COUNTS, list_of(UInt64), true),
        f(col::NEGATIVE_COUNTS, list_of(UInt64), true),
        f(col::QUANTILES, list_of(Float64), true),
        f(col::QUANTILE_VALUES, list_of(Float64), true),
        f(col::EXEMPLARS, LargeBinary, true),
    ]
}

/// The Arrow schema of the metric buffer table. Built once and shared.
///
/// One row per data point. In order: `name`, `unit`, `description` and
/// `metadata` of the metric (dictionary columns; `description` and `metadata`
/// may be null), `kind`, `temporality` (0 for gauge and summary, else 1 delta
/// or 2 cumulative, as sent) and `monotonic`, the seven origin columns as in
/// the span and log tables, `attrs` (the point's attributes as received,
/// encoded as in the span table), `series_id` (the 128-bit identity of the
/// series) and then the columns of [`points_schema`].
pub fn metric_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            use DataType::*;
            let f = Field::new;
            let mut fields = vec![
                f(col::NAME, dict_of(Utf8), false),
                f(col::UNIT, dict_of(Utf8), false),
                f(col::DESCRIPTION, dict_of(Utf8), true),
                f(col::METADATA, dict_of(LargeBinary), true),
                f(col::KIND, UInt8, false),
                f(col::TEMPORALITY, UInt8, false),
                f(col::MONOTONIC, Boolean, false),
            ];
            fields.extend(origin_fields());
            fields.push(f(col::ATTRS, LargeBinary, false));
            fields.push(f(col::SERIES_ID, FixedSizeBinary(16), false));
            fields.extend(point_fields());
            Arc::new(Schema::new(fields))
        })
        .clone()
}

/// The Arrow schema of `series.parquet` of a metric part: one row per series,
/// in strictly increasing order of `(name, kind, temporality, monotonic, unit,
/// series_id)`. `first_point` is the row of the series' first point in
/// `points.parquet` and `points` the number of its points. `description` and
/// `metadata` come from the first point of the series in the part. Built once
/// and shared.
pub fn series_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            use DataType::*;
            let f = Field::new;
            let mut fields = vec![
                f(col::NAME, dict_of(Utf8), false),
                f(col::KIND, UInt8, false),
                f(col::TEMPORALITY, UInt8, false),
                f(col::MONOTONIC, Boolean, false),
                f(col::UNIT, dict_of(Utf8), false),
                f(col::SERIES_ID, FixedSizeBinary(16), false),
                f(col::DESCRIPTION, dict_of(Utf8), true),
                f(col::METADATA, LargeBinary, true),
            ];
            fields.extend(origin_fields());
            fields.push(f(col::ATTRS, LargeBinary, false));
            fields.push(f(col::FIRST_POINT, UInt64, false));
            fields.push(f(col::POINTS, UInt64, false));
            Arc::new(Schema::new(fields))
        })
        .clone()
}

/// The Arrow schema of `points.parquet` of a metric part: one row per point,
/// with no series column. The rows follow the rows of `series.parquet`, and
/// within a series are in strictly increasing order of `time_ns`. These are
/// also the last columns of [`metric_schema`]. Built once and shared.
pub fn points_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| Arc::new(Schema::new(point_fields())))
        .clone()
}

/// One metric data point with the identity of its series, borrowing its
/// variable-length values.
///
/// Field names and meanings match the columns of [`metric_schema`]. The origin
/// is not part of the record; see [`LogRecord`](crate::LogRecord). The default
/// is an all-zero, empty record, which is only useful as a base for struct
/// update syntax.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MetricRecord<'a> {
    /// `name` column.
    pub name: &'a str,
    /// `unit` column.
    pub unit: &'a str,
    /// `description` column.
    pub description: Option<&'a str>,
    /// `metadata` column: the OTLP `Metric.metadata`, as received.
    pub metadata: Option<&'a [u8]>,
    /// `kind` column: the field number of the data oneof.
    pub kind: u8,
    /// `temporality` column.
    pub temporality: u8,
    /// `monotonic` column.
    pub monotonic: bool,
    /// `attrs` column: length-prefixed OTLP `KeyValue` messages.
    pub attrs: &'a [u8],
    /// `series_id` column.
    pub series_id: [u8; 16],
    /// `time_ns` column: `time_unix_nano` as sent.
    pub time_ns: i64,
    /// `start_ns` column: `start_time_unix_nano` as sent, 0 if absent.
    pub start_ns: i64,
    /// `flags` column; bit 1 is "no recorded value".
    pub flags: u32,
    /// `int_value` column.
    pub int_value: Option<i64>,
    /// `double_value` column.
    pub double_value: Option<f64>,
    /// `count` column.
    pub count: Option<u64>,
    /// `sum` column.
    pub sum: Option<f64>,
    /// `min` column.
    pub min: Option<f64>,
    /// `max` column.
    pub max: Option<f64>,
    /// `bounds` column.
    pub bounds: Option<&'a [f64]>,
    /// `bucket_counts` column.
    pub bucket_counts: Option<&'a [u64]>,
    /// `scale` column.
    pub scale: Option<i32>,
    /// `zero_count` column.
    pub zero_count: Option<u64>,
    /// `zero_threshold` column.
    pub zero_threshold: Option<f64>,
    /// `positive_offset` column.
    pub positive_offset: Option<i32>,
    /// `negative_offset` column.
    pub negative_offset: Option<i32>,
    /// `positive_counts` column.
    pub positive_counts: Option<&'a [u64]>,
    /// `negative_counts` column.
    pub negative_counts: Option<&'a [u64]>,
    /// `quantiles` column.
    pub quantiles: Option<&'a [f64]>,
    /// `quantile_values` column.
    pub quantile_values: Option<&'a [f64]>,
    /// `exemplars` column: length-prefixed OTLP `Exemplar` messages.
    pub exemplars: Option<&'a [u8]>,
}

impl MetricRecord<'_> {
    /// Bytes this record adds to a builder's value bytes, not counting its
    /// dictionary values: `attrs`, `exemplars`, 8 bytes for each list element
    /// and the keys of the origin and identity dictionary columns.
    fn row_bytes(&self) -> usize {
        let elements = self.bounds.map_or(0, <[f64]>::len)
            + self.bucket_counts.map_or(0, <[u64]>::len)
            + self.positive_counts.map_or(0, <[u64]>::len)
            + self.negative_counts.map_or(0, <[u64]>::len)
            + self.quantiles.map_or(0, <[f64]>::len)
            + self.quantile_values.map_or(0, <[f64]>::len);
        self.attrs.len()
            + self.exemplars.map_or(0, <[u8]>::len)
            + elements * LIST_ELEMENT_BYTES
            + (ORIGIN_COLUMNS + IDENTITY_DICTIONARIES) * KEY_BYTES
    }
}

/// What [`MetricBatchBuilder::with_reserve`] makes room for: a number of rows
/// and the bytes of the columns whose values vary in length.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricReserve {
    /// Rows; the fixed-width columns hold this many.
    pub rows: usize,
    /// Bytes of `attrs` over all the rows.
    pub attrs: usize,
    /// Bytes of `exemplars` over all the rows.
    pub exemplars: usize,
}

/// Accumulates [`MetricRecord`]s into an Arrow batch with the metric buffer
/// schema.
///
/// The limits, the 1 GiB string guard and the way origin values are stored
/// once per batch are those of
/// [`SpanBatchBuilder`](crate::SpanBatchBuilder), which see; `name`, `unit`,
/// `description` and `metadata` are dictionary columns that are stored once
/// per batch in the same way. [`value_bytes`](Self::value_bytes) counts 8
/// bytes for each element of a list column and the bytes of `exemplars`, so a
/// batch of histograms is bounded by what it holds and not by its rows. The
/// builder never refuses a row: callers check [`is_full`](Self::is_full) after
/// every append.
pub struct MetricBatchBuilder {
    limits: BatchLimits,
    rows: usize,
    /// Value bytes of the rows, with the keys but without the dictionaries.
    value_bytes: usize,
    string_column_limit: usize,
    origin: OriginBuilder,
    hasher: RandomState,
    name: OriginColumn,
    unit: OriginColumn,
    description: OriginColumn,
    metadata: OriginColumn,

    kind: UInt8Builder,
    temporality: UInt8Builder,
    monotonic: BooleanBuilder,
    attrs: LargeBinaryBuilder,
    series_id: FixedSizeBinaryBuilder,
    time_ns: Int64Builder,
    start_ns: Int64Builder,
    flags: UInt32Builder,
    int_value: Int64Builder,
    double_value: Float64Builder,
    count: UInt64Builder,
    sum: Float64Builder,
    min: Float64Builder,
    max: Float64Builder,
    bounds: ListBuilder<Float64Builder>,
    bucket_counts: ListBuilder<UInt64Builder>,
    scale: Int32Builder,
    zero_count: UInt64Builder,
    zero_threshold: Float64Builder,
    positive_offset: Int32Builder,
    negative_offset: Int32Builder,
    positive_counts: ListBuilder<UInt64Builder>,
    negative_counts: ListBuilder<UInt64Builder>,
    quantiles: ListBuilder<Float64Builder>,
    quantile_values: ListBuilder<Float64Builder>,
    exemplars: LargeBinaryBuilder,
}

fn put_f64s(b: &mut ListBuilder<Float64Builder>, v: Option<&[f64]>) {
    if let Some(v) = v {
        b.values().append_slice(v);
    }
    b.append(v.is_some());
}

fn put_u64s(b: &mut ListBuilder<UInt64Builder>, v: Option<&[u64]>) {
    if let Some(v) = v {
        b.values().append_slice(v);
    }
    b.append(v.is_some());
}

impl MetricBatchBuilder {
    /// Creates an empty builder with the given limits.
    pub fn new(limits: BatchLimits) -> Self {
        let n = limits.max_rows.min(PRESIZED_ROWS);
        Self::with_reserve(
            limits,
            &MetricReserve {
                rows: n,
                attrs: n * ATTRS_BYTES_PER_ROW,
                exemplars: 0,
            },
        )
    }

    /// Creates an empty builder that holds `reserve.rows` rows (at most
    /// `limits.max_rows`) and exactly the bytes given for `attrs` and
    /// `exemplars` without growing a buffer. Appending more than reserved
    /// still works, by growing. A builder is reserved for one batch: after
    /// [`finish`](Self::finish) its buffers start empty.
    pub fn with_reserve(limits: BatchLimits, reserve: &MetricReserve) -> Self {
        let n = reserve.rows.min(limits.max_rows);
        Self {
            limits,
            rows: 0,
            value_bytes: 0,
            string_column_limit: STRING_COLUMN_LIMIT,
            origin: OriginBuilder::new(n),
            hasher: RandomState::new(),
            name: OriginColumn::new(n),
            unit: OriginColumn::new(n),
            description: OriginColumn::new(n),
            metadata: OriginColumn::new(n),
            kind: UInt8Builder::with_capacity(n),
            temporality: UInt8Builder::with_capacity(n),
            monotonic: BooleanBuilder::with_capacity(n),
            attrs: LargeBinaryBuilder::with_capacity(n, reserve.attrs),
            series_id: FixedSizeBinaryBuilder::with_capacity(n, 16),
            time_ns: Int64Builder::with_capacity(n),
            start_ns: Int64Builder::with_capacity(n),
            flags: UInt32Builder::with_capacity(n),
            int_value: Int64Builder::with_capacity(n),
            double_value: Float64Builder::with_capacity(n),
            count: UInt64Builder::with_capacity(n),
            sum: Float64Builder::with_capacity(n),
            min: Float64Builder::with_capacity(n),
            max: Float64Builder::with_capacity(n),
            bounds: ListBuilder::new(Float64Builder::new()),
            bucket_counts: ListBuilder::new(UInt64Builder::new()),
            scale: Int32Builder::with_capacity(n),
            zero_count: UInt64Builder::with_capacity(n),
            zero_threshold: Float64Builder::with_capacity(n),
            positive_offset: Int32Builder::with_capacity(n),
            negative_offset: Int32Builder::with_capacity(n),
            positive_counts: ListBuilder::new(UInt64Builder::new()),
            negative_counts: ListBuilder::new(UInt64Builder::new()),
            quantiles: ListBuilder::new(Float64Builder::new()),
            quantile_values: ListBuilder::new(Float64Builder::new()),
            exemplars: LargeBinaryBuilder::with_capacity(n, reserve.exemplars),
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
    /// last [`finish`](Self::finish).
    ///
    /// # Panics
    ///
    /// Panics if `origin` is not current, instead of storing keys that point
    /// at the wrong values.
    pub fn append_record(&mut self, r: &MetricRecord<'_>, origin: &OriginKeys) {
        self.origin.push(origin);
        let h = &self.hasher;
        self.name.push_value(h, Some(r.name.as_bytes()));
        self.unit.push_value(h, Some(r.unit.as_bytes()));
        self.description
            .push_value(h, r.description.map(str::as_bytes));
        self.metadata.push_value(h, r.metadata);
        self.kind.append_value(r.kind);
        self.temporality.append_value(r.temporality);
        self.monotonic.append_value(r.monotonic);
        self.attrs.append_value(r.attrs);
        self.series_id
            .append_value(r.series_id)
            .expect("the id length is fixed by its type");
        self.time_ns.append_value(r.time_ns);
        self.start_ns.append_value(r.start_ns);
        self.flags.append_value(r.flags);
        self.int_value.append_option(r.int_value);
        self.double_value.append_option(r.double_value);
        self.count.append_option(r.count);
        self.sum.append_option(r.sum);
        self.min.append_option(r.min);
        self.max.append_option(r.max);
        put_f64s(&mut self.bounds, r.bounds);
        put_u64s(&mut self.bucket_counts, r.bucket_counts);
        self.scale.append_option(r.scale);
        self.zero_count.append_option(r.zero_count);
        self.zero_threshold.append_option(r.zero_threshold);
        self.positive_offset.append_option(r.positive_offset);
        self.negative_offset.append_option(r.negative_offset);
        put_u64s(&mut self.positive_counts, r.positive_counts);
        put_u64s(&mut self.negative_counts, r.negative_counts);
        put_f64s(&mut self.quantiles, r.quantiles);
        put_f64s(&mut self.quantile_values, r.quantile_values);
        put_bytes(&mut self.exemplars, r.exemplars);

        self.rows += 1;
        self.value_bytes += r.row_bytes();
    }

    /// Appends one record, interning `origin` first. This hashes the origin
    /// values on every call; see [`append_record`](Self::append_record) and
    /// [`append_from`](Self::append_from) for the cheaper paths.
    pub fn append(&mut self, r: &MetricRecord<'_>, origin: &Origin<'_>) {
        let keys = self.intern_origin(origin);
        self.append_record(r, &keys);
    }

    /// Appends row `row` of `columns`, a batch with the metric schema.
    ///
    /// `source` is the caller's number for that batch and must stay the same
    /// batch for as long as this builder is used. A distinct origin of a
    /// source batch is hashed once per output batch, not once per row; see
    /// [`SpanBatchBuilder::append_from`](crate::SpanBatchBuilder::append_from).
    ///
    /// # Panics
    ///
    /// Panics if `row` is out of range for `columns`.
    pub fn append_from(&mut self, columns: &MetricColumns<'_>, source: usize, row: usize) {
        let record = columns.record(row);
        let keys = self
            .origin
            .keys_for(source, columns.origin_keys(row), || columns.origin(row));
        self.append_record(&record, &keys);
    }

    /// Number of rows appended since the last [`finish`](Self::finish).
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Sum of the sizes of the variable-length values of the batch being
    /// built: `attrs` and `exemplars` of every row, 8 bytes for each element of
    /// each list column, and the 4-byte key every row holds for each of the
    /// seven origin and four identity dictionary columns. Each distinct
    /// dictionary value is counted once however many rows use it. Fixed-width
    /// columns are not counted.
    pub fn value_bytes(&self) -> usize {
        self.value_bytes + self.origin.dictionary_bytes() + self.identity_dictionary_bytes()
    }

    fn identity_dictionary_bytes(&self) -> usize {
        [&self.name, &self.unit, &self.description, &self.metadata]
            .iter()
            .map(|c| c.dict.data.len())
            .sum()
    }

    /// True if no row has been appended.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// True once the row bound or the byte bound has been reached, or any
    /// single string dictionary holds 1 GiB. Callers must check this after
    /// every append and [`finish`](Self::finish) when it is true.
    pub fn is_full(&self) -> bool {
        self.is_full_with(0)
    }

    /// Like [`is_full`](Self::is_full) for a builder that would hold
    /// `extra_bytes` more value bytes.
    pub fn is_full_with(&self, extra_bytes: usize) -> bool {
        let longest_string = [&self.name, &self.unit, &self.description]
            .iter()
            .map(|c| c.dict.data.len())
            .max()
            .unwrap_or(0)
            .max(self.origin.longest_string_dictionary());
        self.rows >= self.limits.max_rows
            || self.value_bytes().saturating_add(extra_bytes) >= self.limits.max_bytes
            || longest_string >= self.string_column_limit
    }

    /// Returns the rows appended so far as a batch with the metric schema and
    /// resets the builder to empty. Every [`OriginKeys`] made before this
    /// call is invalid after it.
    pub fn finish(&mut self) -> RecordBatch {
        self.rows = 0;
        self.value_bytes = 0;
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
            self.name.finish_strings(),
            self.unit.finish_strings(),
            self.description.finish_strings(),
            self.metadata.finish_bytes(),
            Arc::new(self.kind.finish()),
            Arc::new(self.temporality.finish()),
            Arc::new(self.monotonic.finish()),
            service_name,
            scope_name,
            scope_version,
            resource_schema_url,
            scope_schema_url,
            resource,
            scope,
            Arc::new(self.attrs.finish()),
            Arc::new(self.series_id.finish()),
            Arc::new(self.time_ns.finish()),
            Arc::new(self.start_ns.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.int_value.finish()),
            Arc::new(self.double_value.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.bounds.finish()),
            Arc::new(self.bucket_counts.finish()),
            Arc::new(self.scale.finish()),
            Arc::new(self.zero_count.finish()),
            Arc::new(self.zero_threshold.finish()),
            Arc::new(self.positive_offset.finish()),
            Arc::new(self.negative_offset.finish()),
            Arc::new(self.positive_counts.finish()),
            Arc::new(self.negative_counts.finish()),
            Arc::new(self.quantiles.finish()),
            Arc::new(self.quantile_values.finish()),
            Arc::new(self.exemplars.finish()),
        ];
        // The column order above is the schema order, which the schema's
        // golden test and the round-trip tests pin.
        RecordBatch::try_new(metric_schema(), columns).expect("builders produce the metric schema")
    }
}

/// A list column and the values its rows point into.
struct List<'a, T> {
    array: &'a ListArray,
    values: &'a [T],
}

impl<T> Clone for List<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for List<'_, T> {}

impl<'a, T> List<'a, T> {
    fn get(&self, row: usize) -> Option<&'a [T]> {
        self.array.is_valid(row).then(|| {
            let offsets = self.array.value_offsets();
            &self.values[offsets[row] as usize..offsets[row + 1] as usize]
        })
    }
}

fn list<'b, P: ArrowPrimitiveType>(
    batch: &'b RecordBatch,
    name: &str,
) -> Result<List<'b, P::Native>> {
    let array: &ListArray = get("metric", batch, name)?;
    let values = array
        .values()
        .as_primitive_opt::<P>()
        .ok_or_else(|| Error::invalid_argument(format!("metric batch column `{name}`")))?;
    Ok(List {
        array,
        values: values.values(),
    })
}

fn opt<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, row: usize) -> Option<T::Native> {
    a.is_valid(row).then(|| a.value(row))
}

/// Typed, checked access to the columns of a batch with the metric buffer
/// schema.
///
/// [`try_new`](Self::try_new) verifies the batch once, so reading a row
/// afterwards cannot fail. The origin and identity columns are dictionary
/// columns; a row read from them is resolved through the batch's own
/// dictionary.
#[derive(Clone, Copy)]
pub struct MetricColumns<'a> {
    name: Dict<'a, StringArray>,
    unit: Dict<'a, StringArray>,
    description: Dict<'a, StringArray>,
    metadata: Dict<'a, LargeBinaryArray>,
    kind: &'a UInt8Array,
    temporality: &'a UInt8Array,
    monotonic: &'a BooleanArray,
    service_name: Dict<'a, StringArray>,
    scope_name: Dict<'a, StringArray>,
    scope_version: Dict<'a, StringArray>,
    resource_schema_url: Dict<'a, StringArray>,
    scope_schema_url: Dict<'a, StringArray>,
    resource: Dict<'a, LargeBinaryArray>,
    scope: Dict<'a, LargeBinaryArray>,
    attrs: &'a LargeBinaryArray,
    series_id: &'a FixedSizeBinaryArray,
    time_ns: &'a Int64Array,
    start_ns: &'a Int64Array,
    flags: &'a UInt32Array,
    int_value: &'a Int64Array,
    double_value: &'a Float64Array,
    count: &'a UInt64Array,
    sum: &'a Float64Array,
    min: &'a Float64Array,
    max: &'a Float64Array,
    bounds: List<'a, f64>,
    bucket_counts: List<'a, u64>,
    scale: &'a Int32Array,
    zero_count: &'a UInt64Array,
    zero_threshold: &'a Float64Array,
    positive_offset: &'a Int32Array,
    negative_offset: &'a Int32Array,
    positive_counts: List<'a, u64>,
    negative_counts: List<'a, u64>,
    quantiles: List<'a, f64>,
    quantile_values: List<'a, f64>,
    exemplars: &'a LargeBinaryArray,
}

impl<'a> MetricColumns<'a> {
    /// Checks that `batch` has the metric buffer schema and wraps it.
    ///
    /// The columns must appear in schema order with the schema's names and
    /// data types, a column the schema declares non-nullable must hold no
    /// nulls, and every dictionary key must be inside its dictionary. Whether
    /// the batch's own field metadata says nullable is not checked.
    ///
    /// Returns [`Error::InvalidArgument`] naming the first offending column;
    /// a span or log batch is refused.
    pub fn try_new(batch: &'a RecordBatch) -> Result<Self> {
        Self::build(batch, true)
    }

    /// [`try_new`](Self::try_new) for a batch that `try_new` has already
    /// accepted: everything is checked but the dictionary keys, the one part
    /// of the check that grows with the rows. A batch never changes, so keys
    /// that were inside their dictionaries still are. On a batch whose keys
    /// were never checked, a key outside its dictionary panics when its row is
    /// read.
    pub fn try_new_after_check(batch: &'a RecordBatch) -> Result<Self> {
        Self::build(batch, false)
    }

    fn build(batch: &'a RecordBatch, keys: bool) -> Result<Self> {
        check_batch("metric", &metric_schema(), batch)?;
        const W: &str = "metric";
        Ok(Self {
            name: dict_with(W, batch, col::NAME, keys)?,
            unit: dict_with(W, batch, col::UNIT, keys)?,
            description: dict_with(W, batch, col::DESCRIPTION, keys)?,
            metadata: dict_with(W, batch, col::METADATA, keys)?,
            kind: get(W, batch, col::KIND)?,
            temporality: get(W, batch, col::TEMPORALITY)?,
            monotonic: get(W, batch, col::MONOTONIC)?,
            service_name: dict_with(W, batch, col::SERVICE_NAME, keys)?,
            scope_name: dict_with(W, batch, col::SCOPE_NAME, keys)?,
            scope_version: dict_with(W, batch, col::SCOPE_VERSION, keys)?,
            resource_schema_url: dict_with(W, batch, col::RESOURCE_SCHEMA_URL, keys)?,
            scope_schema_url: dict_with(W, batch, col::SCOPE_SCHEMA_URL, keys)?,
            resource: dict_with(W, batch, col::RESOURCE, keys)?,
            scope: dict_with(W, batch, col::SCOPE, keys)?,
            attrs: get(W, batch, col::ATTRS)?,
            series_id: get(W, batch, col::SERIES_ID)?,
            time_ns: get(W, batch, col::TIME_NS)?,
            start_ns: get(W, batch, col::START_NS)?,
            flags: get(W, batch, col::FLAGS)?,
            int_value: get(W, batch, col::INT_VALUE)?,
            double_value: get(W, batch, col::DOUBLE_VALUE)?,
            count: get(W, batch, col::COUNT)?,
            sum: get(W, batch, col::SUM)?,
            min: get(W, batch, col::MIN)?,
            max: get(W, batch, col::MAX)?,
            bounds: list::<Float64Type>(batch, col::BOUNDS)?,
            bucket_counts: list::<UInt64Type>(batch, col::BUCKET_COUNTS)?,
            scale: get(W, batch, col::SCALE)?,
            zero_count: get(W, batch, col::ZERO_COUNT)?,
            zero_threshold: get(W, batch, col::ZERO_THRESHOLD)?,
            positive_offset: get(W, batch, col::POSITIVE_OFFSET)?,
            negative_offset: get(W, batch, col::NEGATIVE_OFFSET)?,
            positive_counts: list::<UInt64Type>(batch, col::POSITIVE_COUNTS)?,
            negative_counts: list::<UInt64Type>(batch, col::NEGATIVE_COUNTS)?,
            quantiles: list::<Float64Type>(batch, col::QUANTILES)?,
            quantile_values: list::<Float64Type>(batch, col::QUANTILE_VALUES)?,
            exemplars: get(W, batch, col::EXEMPLARS)?,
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
    pub fn record(&self, row: usize) -> MetricRecord<'a> {
        MetricRecord {
            // A required column holds no nulls, which `try_new` checked.
            name: self.name.get(row).unwrap_or_default(),
            unit: self.unit.get(row).unwrap_or_default(),
            description: self.description.get(row),
            metadata: self.metadata.get(row),
            kind: self.kind.value(row),
            temporality: self.temporality.value(row),
            monotonic: self.monotonic.value(row),
            attrs: self.attrs.value(row),
            series_id: self
                .series_id
                .value(row)
                .try_into()
                .expect("id column width is checked by its data type"),
            time_ns: self.time_ns.value(row),
            start_ns: self.start_ns.value(row),
            flags: self.flags.value(row),
            int_value: opt(self.int_value, row),
            double_value: opt(self.double_value, row),
            count: opt(self.count, row),
            sum: opt(self.sum, row),
            min: opt(self.min, row),
            max: opt(self.max, row),
            bounds: self.bounds.get(row),
            bucket_counts: self.bucket_counts.get(row),
            scale: opt(self.scale, row),
            zero_count: opt(self.zero_count, row),
            zero_threshold: opt(self.zero_threshold, row),
            positive_offset: opt(self.positive_offset, row),
            negative_offset: opt(self.negative_offset, row),
            positive_counts: self.positive_counts.get(row),
            negative_counts: self.negative_counts.get(row),
            quantiles: self.quantiles.get(row),
            quantile_values: self.quantile_values.get(row),
            exemplars: bytes(self.exemplars, row),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn describe(schema: &SchemaRef) -> Vec<String> {
        schema
            .fields()
            .iter()
            .map(|f| {
                format!(
                    "{}:{}:{}",
                    f.name(),
                    f.data_type(),
                    if f.is_nullable() { "null" } else { "required" }
                )
            })
            .collect()
    }

    /// Pins name, type and nullability of every column of the three metric
    /// schemas, in order. If this fails the on-disk format changed (the buffer
    /// schema is not persisted, but the part's tables are built from it).
    #[test]
    fn metric_columns_are_golden() {
        let origin = [
            "service_name:Dictionary(Int32, Utf8):null",
            "scope_name:Dictionary(Int32, Utf8):null",
            "scope_version:Dictionary(Int32, Utf8):null",
            "resource_schema_url:Dictionary(Int32, Utf8):null",
            "scope_schema_url:Dictionary(Int32, Utf8):null",
            "resource:Dictionary(Int32, LargeBinary):null",
            "scope:Dictionary(Int32, LargeBinary):null",
        ];
        let points = [
            "time_ns:Int64:required",
            "start_ns:Int64:required",
            "flags:UInt32:required",
            "int_value:Int64:null",
            "double_value:Float64:null",
            "count:UInt64:null",
            "sum:Float64:null",
            "min:Float64:null",
            "max:Float64:null",
            "bounds:List(Float64):null",
            "bucket_counts:List(UInt64):null",
            "scale:Int32:null",
            "zero_count:UInt64:null",
            "zero_threshold:Float64:null",
            "positive_offset:Int32:null",
            "negative_offset:Int32:null",
            "positive_counts:List(UInt64):null",
            "negative_counts:List(UInt64):null",
            "quantiles:List(Float64):null",
            "quantile_values:List(Float64):null",
            "exemplars:LargeBinary:null",
        ];
        let buffer: Vec<&str> = [
            &[
                "name:Dictionary(Int32, Utf8):required",
                "unit:Dictionary(Int32, Utf8):required",
                "description:Dictionary(Int32, Utf8):null",
                "metadata:Dictionary(Int32, LargeBinary):null",
                "kind:UInt8:required",
                "temporality:UInt8:required",
                "monotonic:Boolean:required",
            ][..],
            &origin,
            &[
                "attrs:LargeBinary:required",
                "series_id:FixedSizeBinary(16):required",
            ],
            &points,
        ]
        .concat();
        assert_eq!(describe(&metric_schema()), buffer);

        let series: Vec<&str> = [
            &[
                "name:Dictionary(Int32, Utf8):required",
                "kind:UInt8:required",
                "temporality:UInt8:required",
                "monotonic:Boolean:required",
                "unit:Dictionary(Int32, Utf8):required",
                "series_id:FixedSizeBinary(16):required",
                "description:Dictionary(Int32, Utf8):null",
                "metadata:LargeBinary:null",
            ][..],
            &origin,
            &[
                "attrs:LargeBinary:required",
                "first_point:UInt64:required",
                "points:UInt64:required",
            ],
        ]
        .concat();
        assert_eq!(describe(&series_schema()), series);
        assert_eq!(describe(&points_schema()), points);
        assert!(Arc::ptr_eq(&metric_schema(), &metric_schema()));
        assert!(Arc::ptr_eq(&series_schema(), &series_schema()));
        assert!(Arc::ptr_eq(&points_schema(), &points_schema()));
    }

    #[test]
    fn buffer_point_columns_equal_points_schema() {
        let buffer = metric_schema();
        let points = points_schema();
        let tail = &buffer.fields()[buffer.fields().len() - points.fields().len()..];
        assert_eq!(tail, points.fields().as_ref());
        // So a flush can take rows of the buffer as point rows.
        let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&full_record(), &origin());
        let batch = b.finish();
        let first = buffer.fields().len() - points.fields().len();
        let idx: Vec<usize> = (first..buffer.fields().len()).collect();
        let projected = batch.project(&idx).unwrap();
        assert_eq!(projected.schema().fields(), points.fields());
        assert_eq!(projected.num_rows(), 1);
    }

    fn full_record() -> MetricRecord<'static> {
        MetricRecord {
            name: "http.server.duration",
            unit: "ms",
            description: Some("latency"),
            metadata: Some(b"meta"),
            kind: 9,
            temporality: 2,
            monotonic: false,
            attrs: b"\x02ab",
            series_id: [7; 16],
            time_ns: 100,
            start_ns: 50,
            flags: 1,
            int_value: Some(-3),
            double_value: Some(1.5),
            count: Some(9),
            sum: Some(2.5),
            min: Some(0.5),
            max: Some(4.0),
            bounds: Some(&[1.0, 2.0]),
            bucket_counts: Some(&[1, 2, 6]),
            scale: Some(-2),
            zero_count: Some(4),
            zero_threshold: Some(0.25),
            positive_offset: Some(-7),
            negative_offset: Some(8),
            positive_counts: Some(&[5, 5]),
            negative_counts: Some(&[]),
            quantiles: Some(&[0.5, 0.99]),
            quantile_values: Some(&[1.0, 3.0]),
            exemplars: Some(b"\x01x"),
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
    fn round_trip_with_nulls_and_empty_lists() {
        let records = [full_record(), MetricRecord::default()];
        let origins = [origin(), Origin::default()];
        let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        for (r, o) in records.iter().zip(&origins) {
            b.append(r, o);
        }
        let batch = b.finish();
        assert!(b.is_empty() && b.value_bytes() == 0);
        assert_eq!(batch.schema(), metric_schema());
        let cols = MetricColumns::try_new(&batch).unwrap();
        assert_eq!(cols.len(), 2);
        for i in 0..2 {
            assert_eq!(cols.record(i), records[i], "row {i}");
            assert_eq!(cols.origin(i), origins[i], "row {i}");
        }
        // An absent list is not an empty one.
        assert_eq!(cols.record(0).negative_counts, Some(&[][..]));
        assert_eq!(cols.record(1).negative_counts, None);
        assert_eq!(cols.record(1).metadata, None);
        // The builder is reusable after finish.
        b.append(&records[0], &origins[0]);
        assert_eq!(MetricColumns::try_new(&b.finish()).unwrap().len(), 1);
        assert!(MetricColumns::try_new(&b.finish()).unwrap().is_empty());
    }

    #[test]
    fn metric_builder_counts_list_values_in_batch_limits() {
        let r = MetricRecord {
            name: "m",
            attrs: &[0; 10],
            exemplars: Some(&[0; 6]),
            bucket_counts: Some(&[0; 5]),
            bounds: Some(&[0.0; 4]),
            quantiles: Some(&[0.0; 1]),
            ..MetricRecord::default()
        };
        let mut b = MetricBatchBuilder::new(BatchLimits {
            max_rows: 1_000,
            max_bytes: 500,
        });
        let keys = b.intern_origin(&Origin::default());
        b.append_record(&r, &keys);
        // Per row: 10 attrs, 6 exemplars, 10 list elements of 8 bytes and
        // eleven 4-byte keys. Once: the 1 byte of `name`, and the empty unit.
        let row = 10 + 6 + 10 * 8 + 11 * 4;
        assert_eq!(b.value_bytes(), row + 1);
        assert!(!b.is_full());
        // Without the 80 bytes of lists a row is 60 and four rows would not
        // reach the bound; with them the fourth row does.
        b.append_record(&r, &keys);
        b.append_record(&r, &keys);
        assert_eq!(b.value_bytes(), 3 * row + 1);
        assert!(!b.is_full());
        assert!(b.is_full_with(500 - b.value_bytes()));
        b.append_record(&r, &keys);
        assert!(b.is_full());
        assert_eq!(b.rows(), 4);
        b.finish();
        assert!(!b.is_full() && b.value_bytes() == 0);
    }

    #[test]
    fn full_on_row_bound() {
        let mut b = MetricBatchBuilder::new(BatchLimits {
            max_rows: 2,
            max_bytes: usize::MAX,
        });
        b.append(&MetricRecord::default(), &Origin::default());
        assert!(!b.is_full());
        b.append(&MetricRecord::default(), &Origin::default());
        assert!(b.is_full());
    }

    #[test]
    fn full_when_an_identity_dictionary_reaches_the_string_limit() {
        let mut b = MetricBatchBuilder::new(BatchLimits {
            max_rows: 1_000,
            max_bytes: usize::MAX,
        });
        b.string_column_limit = 100;
        let long = "n".repeat(100);
        let r = MetricRecord {
            name: &long,
            ..MetricRecord::default()
        };
        assert!(!b.is_full());
        b.append(&r, &Origin::default());
        assert!(b.is_full());
    }

    #[test]
    fn origin_values_are_stored_once_per_metric_batch() {
        let resource = vec![9u8; 10_000];
        let o = Origin {
            resource: Some(&resource),
            service_name: Some("svc"),
            ..Origin::default()
        };
        let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        let keys = b.intern_origin(&o);
        assert_eq!(b.intern_origin(&o), keys);
        for n in 0..1000 {
            b.append_record(
                &MetricRecord {
                    name: "m",
                    unit: "1",
                    time_ns: n,
                    ..MetricRecord::default()
                },
                &keys,
            );
        }
        // The 10,000 bytes of resource are counted once, not 1,000 times.
        assert!(b.value_bytes() < 10_100 + 1000 * 11 * KEY_BYTES);
        let batch = b.finish();
        assert_eq!(dictionary_len(&batch, "resource"), 1);
        assert_eq!(dictionary_len(&batch, "service_name"), 1);
        assert_eq!(dictionary_len(&batch, "scope"), 0);
        // So are the identity values.
        assert_eq!(dictionary_len(&batch, "name"), 1);
        assert_eq!(dictionary_len(&batch, "unit"), 1);
        assert!(batch.get_array_memory_size() < 1_000_000);
        let cols = MetricColumns::try_new(&batch).unwrap();
        for row in [0, 500, 999] {
            assert_eq!(cols.origin(row), o);
            assert_eq!(cols.record(row).name, "m");
        }
    }

    #[test]
    #[should_panic(expected = "already finished")]
    fn keys_from_before_finish_are_refused() {
        let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        let keys = b.intern_origin(&origin());
        b.finish();
        assert!(!b.is_current(&keys));
        b.append_record(&MetricRecord::default(), &keys);
    }

    #[test]
    fn append_from_copies_rows_across_different_dictionaries() {
        let mut sb = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        let names = ["a", "b", "c"];
        for (i, n) in names.iter().enumerate().rev() {
            sb.append(
                &MetricRecord {
                    name: n,
                    time_ns: i as i64,
                    bucket_counts: Some(&[1, 2]),
                    ..full_record()
                },
                &Origin {
                    service_name: Some(n),
                    ..Origin::default()
                },
            );
        }
        let one = sb.finish();
        let cols = MetricColumns::try_new(&one).unwrap();
        let mut out = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        for row in [2, 0, 1, 0] {
            out.append_from(&cols, 0, row);
        }
        // A distinct origin of the source was hashed once.
        assert_eq!(out.origin.copied.len(), 3);
        let batch = out.finish();
        let got = MetricColumns::try_new(&batch).unwrap();
        for (i, row) in [2usize, 0, 1, 0].into_iter().enumerate() {
            assert_eq!(got.record(i), cols.record(row));
            assert_eq!(got.origin(i), cols.origin(row));
        }
    }

    fn valid_batch() -> RecordBatch {
        let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
        b.append(&full_record(), &origin());
        b.finish()
    }

    fn err_text(batch: &RecordBatch) -> String {
        match MetricColumns::try_new(batch) {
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
    fn metric_columns_refuse_a_wrong_type_or_a_missing_column() {
        let b = valid_batch();
        // A column left out.
        let mut idx: Vec<usize> = (0..b.num_columns()).collect();
        idx.remove(4);
        let m = err_text(&b.project(&idx).unwrap());
        assert!(
            m.starts_with("metric batch") && m.contains("columns"),
            "{m}"
        );
        // Another name in the place of a column.
        let mut fields = fields_of(&b);
        fields[4] = Field::new("type", DataType::UInt8, false);
        let bad =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec()).unwrap();
        let m = err_text(&bad);
        assert!(m.contains("`type`") && m.contains("`kind`"), "{m}");
        // A wrong type, naming the column.
        let mut fields = fields_of(&b);
        let mut cols: Vec<ArrayRef> = b.columns().to_vec();
        fields[4] = Field::new("kind", DataType::UInt32, false);
        cols[4] = Arc::new(UInt32Array::from(vec![9u32]));
        let bad = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        assert!(err_text(&bad).contains("`kind`"));
        // A list of the wrong element type.
        let mut fields = fields_of(&b);
        let mut cols: Vec<ArrayRef> = b.columns().to_vec();
        let at = b.schema().index_of("bounds").unwrap();
        let mut lists = ListBuilder::new(UInt64Builder::new());
        lists.values().append_value(1);
        lists.append(true);
        fields[at] = Field::new("bounds", list_of(DataType::UInt64), true);
        cols[at] = Arc::new(lists.finish());
        let bad = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        assert!(err_text(&bad).contains("`bounds`"));
        // A null where the schema says required, and nullable fields accepted.
        let loose: Vec<Field> = fields_of(&b)
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect();
        let ok = RecordBatch::try_new(Arc::new(Schema::new(loose.clone())), b.columns().to_vec())
            .unwrap();
        assert!(MetricColumns::try_new(&ok).is_ok());
        let mut cols: Vec<ArrayRef> = b.columns().to_vec();
        cols[4] = Arc::new(UInt8Array::from(vec![None::<u8>]));
        let bad = RecordBatch::try_new(Arc::new(Schema::new(loose)), cols).unwrap();
        assert!(err_text(&bad).contains("`kind`"));
        // A span batch and a log batch are not metric batches.
        let spans = crate::SpanBatchBuilder::new(BatchLimits::DEFAULT).finish();
        assert!(err_text(&spans).starts_with("metric batch"));
        let logs = crate::LogBatchBuilder::new(BatchLimits::DEFAULT).finish();
        assert!(err_text(&logs).starts_with("metric batch"));
        assert!(matches!(
            crate::LogColumns::try_new(&b),
            Err(Error::InvalidArgument(_))
        ));
    }
}
