//! The decided writer properties, standalone, to be copied into the database.
//! With env PROPS=final the measurement writes L2 through this function; its
//! file sizes equal those of the configurable path (zstd 3 pages, 2 h windows).

use arrow_schema::Schema;
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{DeltaBinaryPackedEncoderOptions, EnabledStatistics, WriterProperties, WriterPropertiesBuilder};
use parquet::schema::types::ColumnPath;

#[derive(Clone, Copy, PartialEq)]
pub enum MetricTable {
    Series,
    Points,
}

const ROW_GROUP_ROWS: usize = 1 << 20;
const PAGE_ROWS: usize = 65_536;

/// Writer properties of `series.parquet` and `points.parquet` of a metric part.
/// Columns are matched by the name of their top-level field, so list columns
/// (`bucket_counts.list.element`) are covered too.
pub fn metric_parquet_props(table: MetricTable, schema: &Schema) -> WriterProperties {
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).expect("level 3 is valid")))
        // No dictionary unless a column asks for it below.
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(false)
        .set_bloom_filter_enabled(false)
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_data_page_size_limit(1 << 20)
        // A dictionary that outgrows this falls back to PLAIN for the rest of the chunk.
        .set_dictionary_page_size_limit(4 << 20)
        .set_write_batch_size(1024);
    let parquet_schema = ArrowSchemaConverter::new().convert(schema).expect("schema converts");
    for col in parquet_schema.columns() {
        let path: ColumnPath = col.path().clone();
        let name = path.parts()[0].as_str();
        let dict = |b: WriterPropertiesBuilder| b.set_column_dictionary_enabled(path.clone(), true);
        let split = |b: WriterPropertiesBuilder| b.set_column_encoding(path.clone(), Encoding::BYTE_STREAM_SPLIT);
        b = match (table, name) {
            // Times and flags: few distinct values inside a window.
            (_, "time_ns" | "start_ns" | "flags") => dict(b),
            (_, "int_value" | "double_value" | "sum" | "min" | "max") => split(b),
            (_, "bounds" | "scale" | "zero_threshold" | "positive_offset" | "negative_offset") => dict(b),
            // Counts, exemplars and monotonic stay PLAIN; page compression does the rest.
            (_, "count" | "zero_count" | "bucket_counts" | "positive_counts" | "negative_counts" | "exemplars" | "monotonic") => b,
            (MetricTable::Series, "series_id" | "metadata" | "attrs") => b,
            (MetricTable::Series, "first_point") => b
                .set_column_encoding(path.clone(), Encoding::DELTA_BINARY_PACKED)
                .set_column_delta_binary_packed_encoder_options(
                    path.clone(),
                    DeltaBinaryPackedEncoderOptions::try_new(256, 4).expect("valid block layout"),
                ),
            (
                MetricTable::Series,
                "name" | "unit" | "description" | "kind" | "temporality" | "points" | "resource" | "scope" | "service_name"
                | "resource_schema_url" | "scope_name" | "scope_version" | "scope_schema_url",
            ) => dict(b),
            _ => panic!("column {name} has no decided encoding"),
        };
        // Raw binary columns are never pruned by value.
        if matches!(name, "resource" | "scope" | "attrs" | "metadata" | "exemplars") {
            b = b.set_column_statistics_enabled(path.clone(), EnabledStatistics::None);
        }
        // attrs is long, repetitive text, as in the span and log tables.
        if name == "attrs" {
            b = b.set_column_compression(path, Compression::ZSTD(ZstdLevel::try_new(6).expect("level 6 is valid")));
        }
    }
    b.build()
}
