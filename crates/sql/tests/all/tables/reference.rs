//! What each SQL column must hold for a batch of engine columns, written again here row by row, with no
//! sharing with the library: the column list is the one in the README.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, RecordBatch, TimestampNanosecondArray};
use arrow_schema::{Field, Schema};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

/// A JSON renderer of the OTLP crate.
#[derive(Clone, Copy)]
pub enum J {
    Attrs,
    Any,
    Resource,
    Scope,
    Events,
    Links,
    Exemplars,
}

/// How a SQL column is made of its engine column.
#[derive(Clone, Copy)]
pub enum K {
    /// Printed as it is stored (also dictionaries and unsigned integers).
    Plain,
    Hex,
    /// Nanoseconds as a timestamp, NULL unless above 0.
    Time,
    Json(J),
}

/// SQL name, how, engine column.
pub type C = (&'static str, K, &'static str);

fn p(n: &'static str) -> C {
    (n, K::Plain, n)
}
fn h(n: &'static str) -> C {
    (n, K::Hex, n)
}
fn t(n: &'static str, src: &'static str) -> C {
    (n, K::Time, src)
}
fn j(n: &'static str, kind: J) -> C {
    (n, K::Json(kind), n)
}

pub fn spans() -> Vec<C> {
    vec![
        h("trace_id"),
        h("span_id"),
        h("parent_span_id"),
        p("start_ns"),
        t("start_time", "start_ns"),
        p("end_ns"),
        t("end_time", "end_ns"),
        p("name"),
        p("kind"),
        p("status_code"),
        p("status_message"),
        p("trace_state"),
        p("flags"),
        p("service_name"),
        p("scope_name"),
        p("scope_version"),
        p("resource_schema_url"),
        p("scope_schema_url"),
        p("operation"),
        p("provider"),
        p("request_model"),
        p("response_model"),
        p("input_tokens"),
        p("output_tokens"),
        p("conversation_id"),
        p("session_id"),
        p("user_id"),
        p("agent_name"),
        p("tool_name"),
        p("error_type"),
        j("resource", J::Resource),
        j("scope", J::Scope),
        j("attrs", J::Attrs),
        j("events", J::Events),
        j("links", J::Links),
        p("dropped_attributes_count"),
        p("dropped_events_count"),
        p("dropped_links_count"),
        p("arrival"),
    ]
}

pub fn traces() -> Vec<C> {
    vec![
        h("trace_id"),
        p("start_ns"),
        t("start_time", "start_ns"),
        p("end_ns"),
        t("end_time", "end_ns"),
        p("root_service"),
        p("root_name"),
        p("span_count"),
        p("error"),
        p("input_tokens"),
        p("output_tokens"),
        p("models"),
        p("session_id"),
        p("user_id"),
    ]
}

pub fn logs() -> Vec<C> {
    vec![
        h("trace_id"),
        h("span_id"),
        p("time_ns"),
        t("time", "time_ns"),
        p("time_unix_nano"),
        p("observed_time_unix_nano"),
        t("observed_time", "observed_time_unix_nano"),
        p("severity_number"),
        p("severity_text"),
        j("body", J::Any),
        j("attrs", J::Attrs),
        p("dropped_attributes_count"),
        p("flags"),
        p("event_name"),
        p("service_name"),
        p("scope_name"),
        p("scope_version"),
        p("resource_schema_url"),
        p("scope_schema_url"),
        j("resource", J::Resource),
        j("scope", J::Scope),
        p("arrival"),
        p("seq"),
    ]
}

pub fn series() -> Vec<C> {
    vec![
        h("series_id"),
        p("name"),
        p("kind"),
        p("temporality"),
        p("monotonic"),
        p("unit"),
        p("description"),
        j("metadata", J::Attrs),
        p("service_name"),
        p("scope_name"),
        p("scope_version"),
        p("resource_schema_url"),
        p("scope_schema_url"),
        j("resource", J::Resource),
        j("scope", J::Scope),
        j("attrs", J::Attrs),
    ]
}

pub fn points() -> Vec<C> {
    vec![
        h("series_id"),
        p("time_ns"),
        t("time", "time_ns"),
        p("start_ns"),
        t("start_time", "start_ns"),
        p("flags"),
        p("int_value"),
        p("double_value"),
        p("count"),
        p("sum"),
        p("min"),
        p("max"),
        p("bounds"),
        p("bucket_counts"),
        p("scale"),
        p("zero_count"),
        p("zero_threshold"),
        p("positive_offset"),
        p("negative_offset"),
        p("positive_counts"),
        p("negative_counts"),
        p("quantiles"),
        p("quantile_values"),
        j("exemplars", J::Exemplars),
    ]
}

pub fn annotations() -> Vec<C> {
    vec![
        h("trace_id"),
        h("span_id"),
        p("time_ns"),
        t("time", "time_ns"),
        p("name"),
        p("source"),
        p("value"),
        p("label"),
        p("comment"),
        p("arrival"),
    ]
}

pub fn profile_samples() -> Vec<C> {
    let mut out = vec![t("time", "time_ns")];
    out.extend(
        [
            "time_ns",
            "value",
            "value_kind",
            "sample_type",
            "sample_unit",
            "period_type",
            "period_unit",
            "period",
        ]
        .map(p),
    );
    out.extend([h("profile_id"), t("profile_start", "profile_start_ns")]);
    out.extend([p("duration_ns"), p("service_name")]);
    out.extend([
        j("resource", J::Resource),
        j("scope", J::Scope),
        j("attrs", J::Attrs),
        j("profile_attrs", J::Attrs),
    ]);
    out.extend([h("trace_id"), h("span_id"), h("stack_id")]);
    out.extend(
        [
            "timestamps",
            "values",
            "function",
            "functions",
            "system_names",
            "files",
            "lines",
            "addresses",
            "mapping_files",
            "build_ids",
            "frame_types",
        ]
        .map(p),
    );
    out
}

/// A cell of a SQL result as text, `None` for NULL. Timestamps keep their nanoseconds.
pub fn cells(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let options = FormatOptions::default()
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.9f%:z"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.9f"));
    let mut rows = vec![];
    for b in batches {
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .zip(&formatters)
                    .map(|(c, f)| (!c.is_null(i)).then(|| f.value(i).to_string()))
                    .collect(),
            );
        }
    }
    rows
}

fn one_column(array: &ArrayRef) -> Vec<Option<String>> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "c",
        array.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![array.clone()]).unwrap();
    cells(&[batch])
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect()
}

/// The stored bytes of a row of a binary column, plain or dictionary.
fn bytes_at(array: &ArrayRef, row: usize) -> Option<Vec<u8>> {
    if let Some(d) = array.as_any_dictionary_opt() {
        let key = d.keys().as_primitive::<Int32Type>();
        if key.is_null(row) {
            return None;
        }
        let values = d.values().as_binary::<i64>();
        let k = key.value(row) as usize;
        return (!values.is_null(k)).then(|| values.value(k).to_vec());
    }
    let a = array.as_binary::<i64>();
    (!a.is_null(row)).then(|| a.value(row).to_vec())
}

/// The text the renderer of the OTLP crate writes for `bytes`.
pub fn rendered(kind: J, bytes: &[u8]) -> String {
    let mut out = Vec::new();
    match kind {
        J::Attrs => nwdb_otlp::write_attrs(&mut out, bytes),
        J::Any => nwdb_otlp::write_any_value(&mut out, bytes),
        J::Resource => nwdb_otlp::write_resource(&mut out, bytes),
        J::Scope => nwdb_otlp::write_scope_attrs(&mut out, bytes),
        J::Events => nwdb_otlp::write_events(&mut out, bytes),
        J::Links => nwdb_otlp::write_links(&mut out, bytes),
        J::Exemplars => nwdb_otlp::write_exemplars(&mut out, bytes),
    }
    .unwrap();
    String::from_utf8(out).unwrap()
}

fn column(kind: K, array: &ArrayRef) -> Vec<Option<String>> {
    match kind {
        K::Plain => one_column(array),
        K::Hex => {
            let a = array.as_fixed_size_binary();
            (0..a.len())
                .map(|i| {
                    (!a.is_null(i)).then(|| a.value(i).iter().map(|b| format!("{b:02x}")).collect())
                })
                .collect()
        }
        K::Time => {
            let a = array.as_primitive::<arrow_array::types::Int64Type>();
            let times: TimestampNanosecondArray = (0..a.len())
                .map(|i| (!a.is_null(i) && a.value(i) > 0).then(|| a.value(i)))
                .collect();
            one_column(&(Arc::new(times.with_timezone("UTC")) as ArrayRef))
        }
        K::Json(r) => (0..array.len())
            .map(|i| bytes_at(array, i).map(|b| rendered(r, &b)))
            .collect(),
    }
}

/// The SQL rows of `raws`, batches of the engine's columns, in the order of `columns`.
pub fn expected(columns: &[C], raws: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for raw in raws {
        let per_column: Vec<Vec<Option<String>>> = columns
            .iter()
            .map(|(_, kind, source)| {
                column(*kind, raw.column_by_name(source).expect("engine column"))
            })
            .collect();
        for i in 0..raw.num_rows() {
            rows.push(per_column.iter().map(|c| c[i].clone()).collect());
        }
    }
    rows
}

pub fn sorted(mut rows: Vec<Vec<Option<String>>>) -> Vec<Vec<Option<String>>> {
    rows.sort();
    rows
}

pub fn names(columns: &[C]) -> Vec<&'static str> {
    columns.iter().map(|c| c.0).collect()
}
