# expE: how to store metric points on disk

Measurement M of the metrics design: which Parquet layout, window and column encodings to use for metric points,
before the part format is built. Synthetic data from `bench/tracegen`, one laptop, no real workload.

## Open question

None. L3 (one row per series with lists) is not 30% smaller than L2 on any data set, so the rule applies and L2 is decided.
One thing is not settled by the rule and is for the owner: **the window depends on the export interval** (60 s: 2 hours;
15 s: 15 minutes, see "Decisions").

## Result in one table

Bytes a point, all 24 h of the stream (14.4 million number points and 34 thousand histogram points; about 1.08 GB of
requests), 2-hour windows, Parquet pages compressed with zstd level 3. "Best L2" is the decided config (below) except
for `m1-delta`, where the data set's own best config is shown (it is 6% smaller, see the column table).

| data set | raw | zstd 3 stream | zstd 19 stream | zstd 3 per request | L1 | best L2 | L3 as written | L3 pages in points | best L2 bytes | L2 / zstd3 stream | L2 / zstd19 stream | L3 vs L2 (as written / pages in points) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| m1-cumulative | 74.754 | 6.913 | 5.017 | 9.236 | 3.930 | 3.893 | 3.325 | 3.916 | 56,189,721 | 0.56 | 0.78 | -14.6% / +0.6% |
| m1-delta | 74.719 | 6.971 | 4.996 | 7.684 | 4.198 | 3.911 | 3.285 | 4.216 | 56,445,757 | 0.56 | 0.78 | -16.0% / +7.8% |
| m1-exp | 74.621 | 6.920 | 5.029 | 9.272 | 3.941 | 3.904 | 3.336 | 3.928 | 56,354,690 | 0.56 | 0.78 | -14.6% / +0.6% |
| m1-cum15 | 77.918 | 6.341 | 5.008 | 9.840 | 3.759 | 3.737 | 3.096 | 3.773 | 54,336,654 | 0.59 | 0.75 | -17.2% / +1.0% |



- **The best L2 is smaller than the zstd-3 stream on every data set** (0.56 to 0.59 of it) **and smaller than the zstd-19
  stream** (0.75 to 0.78 of it). Checkpoint 8's logs came out larger than the stream; these do not. L2 at the 15-minute
  window, which is not chosen, is also smaller than the zstd-3 stream (70.6 MB against 99.8 MB on `m1-cumulative`) and than the zstd-19 stream (72.4 MB).
- "L3 as written" counted row groups and pages in series rows (the config says 1,048,576 rows and 65,536 rows, which for
  L3 means that many series), so its pages held about 120 times more values than L2's. That alone made it 14 to 21%
  smaller. With row groups and pages counted in points (the column "pages in points") L3 is 0.6 to 1.3% **larger** than L2 on the
  same config (the table's 7.8% for `m1-delta` is against its own better config; L3 was run with the shared one; against the shared-config L2, 4.161, it is +1.3% and as written -21.1%).
  Neither is near 30%. I show both because the first number would have been misleading.
- L1 (one wide table, identity as dictionaries) was run with the shared config only; on that config it is within 1% of L2 at 2 hours and 2% at 15 minutes on every 60 s set. The size does not separate L1 from L2; the rule does not ask for it.

## Decisions (rule of Package M, applied literally)

Per column: the smallest wins on the compressed bytes of that column (zstd-3 pages, 2-hour windows); within 5% the simpler
wins (PLAIN, dictionary, byte-stream-split, delta, ALP, in that order); ALP only if at least 20% smaller than the next option.

| Column | Decision | Runner-up and margin (60 s sets, 2 h, zstd 3) |
|---|---|---|
| `time_ns` | RLE_DICTIONARY | byte-stream-split +11.4% (`m1-cumulative`), +12.1% (`m1-delta`); DELTA_BINARY_PACKED 256/4 is 4.1 times larger, 128/4 4.2 times (correction 14 confirmed); PLAIN +84% |
| `start_ns` | RLE_DICTIONARY | DELTA 128/4 +430% (`m1-delta`) to +1500% (`m1-cumulative`) |
| `double_value` | BYTE_STREAM_SPLIT | PLAIN +13% (cumulative and exp). `m1-delta` alone prefers RLE_DICTIONARY (BSS +38.6%, 3.5 MB or 6% of its total); dictionary on the cumulative set would cost +94%, so BSS. ALP never wins: 2.9 times larger on cumulative (see limits) |
| `int_value` | BYTE_STREAM_SPLIT | DELTA 128/4 +24.8% (`m1-cumulative`), +23.0% (`m1-delta`); dictionary +84% |
| `bounds` | one binary value per point, dictionary | List of f64 with dictionary +30%. This is 3 KB out of 56 MB: a tie in practice; the rule picks it |
| counts (`bucket_counts`, `positive_counts`, `negative_counts`) | List of u64, PLAIN | varint blob +11.7% (cumulative), +11.3% (exp); DELTA 2.1 times larger. `m1-delta` alone prefers the varint blob (PLAIN +35%, 45 KB); summed over the four sets PLAIN is smallest |
| row groups | 1,048,576 rows | 16,384 rows +137% |
| pages | 65,536 rows | 4,096 rows +34% |
| `flags`, `scale`, `zero_threshold`, offsets | dictionary | not varied; under 10 KB each |
| `count`, `zero_count`, `exemplars` | PLAIN | not varied |
| `sum`, `min`, `max` | BYTE_STREAM_SPLIT | not varied |

- **Layout: L2** (series table + points table). L3 is not 30% smaller (above).
- **Window: 2 hours** for the 60 s data. 15 minutes, each window at its own best config (`time_ns` is PLAIN at 15
  minutes, dictionary at 2 hours), is larger by 25.6% (`m1-cumulative`, `m1-exp`) and 15.4% (`m1-delta`), not within 10%.
  The cost is the series table, repeated in every part (19 MB of 75 MB at 15 minutes, against 2.6 MB of 56 MB at 2 hours).
- **Which decisions changed between 60 s and 15 s data** (`m1-cum15`: 15 s interval, 50 hosts, four times the points per series):
  1. **The window.** On the 15 s data a 15-minute window is 5.7% *smaller* than 2 hours, so the rule gives 15 minutes.
     The series table is 2524 series, so repeating it costs little, and the points per series per window stay high.
  2. `time_ns` at 2 hours: dictionary and byte-stream-split are a tie (+0.7%); the rule keeps the dictionary. At 15 minutes
     PLAIN wins by 3% over byte-stream-split on 15 s and by 38% on 60 s.
  3. Nothing else changed: `double_value`, `int_value`, `start_ns`, `bounds`, counts, row groups and pages have the same winners.
  The 15 s margins are smaller for `int_value` (delta 128/4 +8.1%) and `double_value` (PLAIN +8.2%).
- **Without page compression** (a column's winner after no compression) several choices change: `double_value` PLAIN
  (equal to BSS, simpler), `int_value` DELTA 128/4 (half of BSS), counts the varint blob. The stored format uses zstd pages,
  so these do not apply; they are in the winners listing below for anyone who later turns compression off.

## `metric_parquet_props`

The function below is `src/props.rs` of this experiment. It was run through the full L2 measurement (`PROPS=final`) and
writes files of exactly the same size as the configurable path (56,189,721 bytes at 2 h, 75,278,077 at 15 min on
`m1-cumulative`, read back with the same checksum). Page compression is zstd level 3 (level 6 for `attrs`, as the span and
log tables do, [code: crates/segment/src/rows.rs:30-34]). The dictionary page limit is 4 MiB, not the 1 MiB of
`rows.rs`: the 2-hour `time_ns` dictionary is up to 0.8 MB (96 thousand distinct times), too close to 1 MiB to be sure
it never falls back to PLAIN. A different window needs the `time_ns` line changed (PLAIN at 15 minutes).

```rust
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
```

## Method

- Data: `bench/tracegen` built from this branch, each `--no-content --traces 20000 --seed 1 --window 24h --metrics
  --metrics-interval 60s --host-metrics 200` plus `--metrics-temporality cumulative` (`m1-cumulative`), `delta`
  (`m1-delta`), cumulative with `--metrics-exp-hist` (`m1-exp`). The robustness set `m1-cum15` is cumulative with
  `--metrics-interval 15s --host-metrics 50`. Run `experiments/expE/all.sh` for everything (gen, build, runs); the stages
  are `gen.sh`, `dock.sh` (Rust only inside the pinned image, source read-only, target volume `nwdb-expe-target`, cargo home `nwdb-cargo`,
  data volume `nwdb-expe-data`), `finals.sh`, `stage3.sh`, `stage4.sh`, `refs.sh`, `pick.py` (the rule), `analyze.py` (tables).
- References per data set: raw request bytes (without the 4-byte frames); zstd 3 and zstd 19 of all requests as one stream;
  zstd 3 of each request alone.
- Layouts, each at 2 h and 15 min windows (aligned to the epoch; a point goes to the part of its own time), each with zstd-3
  pages and with no page compression:
  - **L1** one table, one row per point, identity columns (as Arrow dictionaries; `series_id` plain with a Parquet dictionary),
    sorted (stream, series id, time).
  - **L2** `series.parquet` (section C columns) + `points.parquet` (all kinds in one table, section C columns).
    The base config is the defaults of section C (time and start dictionary, doubles and ints byte-stream-split, bounds
    List of f64 with dictionary, counts PLAIN, 1,048,576-row groups, 65,536-row pages). Then one column at a time: time
    {dict, delta 256/4, delta 128/4, bss, plain}, start {dict, delta 128/4}, double {bss, ALP, plain, dict}, int
    {bss, delta 128/4, dict}, bounds {list, binary}, counts {List PLAIN, List DELTA, varint blob}, row groups {1,048,576, 16,384},
    pages {65,536, 4,096}. Then the best of each together (stage 2 `final`).
  - **L3** one row per series per window; every point column is wrapped in a list over the series' points; same encodings as L2.
- Per run: bytes a point by file and column (Parquet footer, compressed and uncompressed), the footer and page-index overhead,
  write seconds (writer only, batch building apart), seconds to read one stream back.
  The stream is `system.cpu.time`; "1 host" is the 32 series of `host-0025` (a row selection over the part, page index on),
  "all hosts" is all 6400 series of it. A read includes finding the rows (the series table for L2, row-group statistics for
  L1, the identity columns for L3). All parts of the data set are read; seconds are summed.
- **Correctness guard.** Every run (496 in all) reads every file back; the row count, and the sum over all points of a 64-bit hash of
  (128-bit series identity, time, start, flags, every value, bounds, counts, exemplar bytes) must equal that of the input, and
  times must strictly increase in a series. A stream read must return exactly the expected number of rows. All runs passed
  (`check.ok` in every line); a failed run would not be counted. The sum is order-independent, so order is checked separately
  (strictly increasing times inside a series, series rows by their section C order built into the writer input).
  Series identity: two 64-bit hashes of the canonical sorted identity of section C, not XXH3.
- Not measured: `metrics.idx` (about 200 bytes a stream per part, a few KB a part; not in any total), the second
  `metrics.idx` read, summary points (the generator makes none), and anything with several writers.

## Encodings the pinned writer can write

`parquet` 60.2.0, from the source in the cargo registry (`src/encodings/encoding/mod.rs`, `get_encoder_default` and the
`GetEncoder` impls for `f32`/`f64`) and confirmed by writing and reading back 3000 values per cell (`results/probe.jsonl`):
DELTA_BINARY_PACKED INT32 and INT64 (block layout through `set_column_delta_binary_packed_encoder_options`), DELTA_LENGTH_BYTE_ARRAY
BYTE_ARRAY, DELTA_BYTE_ARRAY BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY, BYTE_STREAM_SPLIT INT32, INT64, FLOAT, DOUBLE and FIXED_LEN_BYTE_ARRAY,
ALP FLOAT and DOUBLE only, RLE_DICTIONARY and PLAIN for all.

| physical type | PLAIN | RLE_DICTIONARY | DELTA_BINARY_PACKED | DELTA_LENGTH_BYTE_ARRAY | DELTA_BYTE_ARRAY | BYTE_STREAM_SPLIT | ALP |
|---|---|---|---|---|---|---|---|
| INT32 | yes | yes | yes | no | no | yes | no |
| INT64 | yes | yes | yes | no | no | yes | no |
| FLOAT | yes | yes | no | no | no | yes | yes |
| DOUBLE | yes | yes | no | no | no | yes | yes |
| BYTE_ARRAY | yes | yes | no | yes | yes | no | no |


**Every encoding of the list could be written, ALP included (and read back).** ALP was not dropped. It lost for the reasons below.

## Facts of the data sets

| data set | series | gauge / sum points | histogram / exp. hist. points | exemplars | requests | request bytes | hist. points differing from previous | number points differing from previous |
|---|---|---|---|---|---|---|---|---|
| m1-cumulative | 10024 | 3,456,000 / 10,944,000 | 34,560 / 0 | 65,607 (33,168 points) | 7,236 | 1,079,036,415 | 96.0% | 81.6% |
| m1-delta | 10024 | 3,456,000 / 10,944,000 | 33,168 / 0 | 65,607 (33,168 points) | 7,236 | 1,078,432,144 | 100.0% | 82.3% |
| m1-exp | 10024 | 3,456,000 / 10,944,000 | 23,040 / 11,520 | 65,607 (33,168 points) | 7,236 | 1,077,117,115 | 96.0% | 81.6% |
| m1-cum15 | 2524 | 3,456,000 / 10,944,000 | 138,240 / 0 | 226,632 (121,293 points) | 7,344 | 1,132,792,560 | 87.8% | 81.6% |



- Histogram points are 0.2% (`m1-cumulative`), 0.2% (`m1-exp`) and 0.9% (`m1-cum15`) of the points, so the histogram columns
  decide very little of any total. Exemplars are on 96% of the histogram points and cost 1.07 MB of 56 MB.
- **Histogram points are not repeats of the previous point**: 96% (87.8% for `m1-cum15`) differ from the previous point of their
  series, 100% for delta. So the histogram numbers are not flattered by identical points. The number points differ from the
  previous point 82% of the time (the rest repeat it: gauges and counters that did not move).

## References and layouts (all runs of the decided config)

| data set | points | raw bytes (per point) | zstd 3 one stream | zstd 19 one stream | zstd 3 per request |
|---|---|---|---|---|---|
| m1-cumulative | 14434560 | 1,079,036,415 (74.754) | 99,782,329 (6.913) | 72,424,044 (5.017) | 133,315,570 (9.236) |
| m1-delta | 14433168 | 1,078,432,144 (74.719) | 100,612,723 (6.971) | 72,104,968 (4.996) | 110,900,984 (7.684) |
| m1-exp | 14434560 | 1,077,117,115 (74.621) | 99,884,749 (6.920) | 72,596,592 (5.029) | 133,833,100 (9.272) |
| m1-cum15 | 14538240 | 1,132,792,560 (77.918) | 92,192,382 (6.341) | 72,810,466 (5.008) | 143,053,943 (9.840) |



`bytes/point` in the next table is over all points of the data set. Pages: zstd3 = zstd level 3, none = uncompressed.
Seconds are rough (a container limited to 2 CPUs and 4 GB, several of them running at once next to other jobs).

| data set | window | pages | layout | bytes/point | total bytes | by file | write s | read 1 host s | read all hosts s |
|---|---|---|---|---|---|---|---|---|---|
| m1-cumulative | 2h | zstd3 | l1 | 3.930 | 56,720,885 | wide 56,720,885 | 1.9 | 0.17 | 0.12 |
| m1-cumulative | 2h | zstd3 | l2 | 3.893 | 56,189,721 | points 53,606,544 + series 2,583,177 | 0.7 | 0.06 | 0.07 |
| m1-cumulative | 2h | zstd3 | l3 | 3.325 | 47,991,022 | lists 47,991,022 | 0.9 | 0.08 | 0.14 |
| m1-cumulative | 2h | none | l1 | 11.687 | 168,691,220 | wide 168,691,220 | 1.5 | 0.11 | 0.06 |
| m1-cumulative | 2h | none | l2 | 11.795 | 170,255,304 | points 162,009,808 + series 8,245,496 | 0.4 | 0.02 | 0.03 |
| m1-cumulative | 2h | none | l3 | 12.648 | 182,568,171 | lists 182,568,171 | 0.8 | 0.04 | 0.09 |
| m1-cumulative | 15m | zstd3 | l1 | 5.322 | 76,821,140 | wide 76,821,140 | 2.1 | 0.26 | 0.21 |
| m1-cumulative | 15m | zstd3 | l2 | 5.215 | 75,278,077 | points 55,999,431 + series 19,278,646 | 1.1 | 0.20 | 0.16 |
| m1-cumulative | 15m | zstd3 | l3 | 5.178 | 74,738,639 | lists 74,738,639 | 1.6 | 0.23 | 0.23 |
| m1-cumulative | 15m | none | l1 | 13.100 | 189,085,954 | wide 189,085,954 | 1.6 | 0.18 | 0.14 |
| m1-cumulative | 15m | none | l2 | 15.277 | 220,517,081 | points 158,992,519 + series 61,524,562 | 0.6 | 0.14 | 0.09 |
| m1-cumulative | 15m | none | l3 | 18.754 | 270,704,273 | lists 270,704,273 | 1.1 | 0.15 | 0.15 |
| m1-delta | 2h | zstd3 | l1 | 4.198 | 60,588,254 | wide 60,588,254 | 1.9 | 0.16 | 0.12 |
| m1-delta | 2h | zstd3 | l2 | 4.161 | 60,058,513 | points 57,473,405 + series 2,585,108 | 0.8 | 0.09 | 0.08 |
| m1-delta | 2h | zstd3 | l3 | 3.285 | 47,413,877 | lists 47,413,877 | 1.0 | 0.09 | 0.14 |
| m1-delta | 2h | none | l1 | 13.397 | 193,360,222 | wide 193,360,222 | 1.5 | 0.13 | 0.09 |
| m1-delta | 2h | none | l2 | 13.505 | 194,925,770 | points 186,677,927 + series 8,247,843 | 0.5 | 0.03 | 0.04 |
| m1-delta | 2h | none | l3 | 14.375 | 207,480,235 | lists 207,480,235 | 0.7 | 0.04 | 0.10 |
| m1-delta | 15m | zstd3 | l1 | 5.266 | 76,006,186 | wide 76,006,186 | 2.1 | 0.25 | 0.21 |
| m1-delta | 15m | zstd3 | l2 | 5.159 | 74,467,275 | points 55,176,371 + series 19,290,904 | 1.1 | 0.24 | 0.18 |
| m1-delta | 15m | zstd3 | l3 | 5.181 | 74,783,224 | lists 74,783,224 | 1.6 | 0.26 | 0.26 |
| m1-delta | 15m | none | l1 | 14.452 | 208,581,789 | wide 208,581,789 | 1.5 | 0.19 | 0.14 |
| m1-delta | 15m | none | l2 | 16.629 | 240,015,111 | points 178,482,233 + series 61,532,878 | 0.6 | 0.15 | 0.09 |
| m1-delta | 15m | none | l3 | 20.186 | 291,342,840 | lists 291,342,840 | 1.0 | 0.15 | 0.16 |
| m1-exp | 2h | zstd3 | l1 | 3.941 | 56,885,881 | wide 56,885,881 | 1.8 | 0.16 | 0.11 |
| m1-exp | 2h | zstd3 | l2 | 3.904 | 56,354,690 | points 53,771,448 + series 2,583,242 | 0.8 | 0.06 | 0.07 |
| m1-exp | 2h | zstd3 | l3 | 3.336 | 48,151,648 | lists 48,151,648 | 0.9 | 0.07 | 0.13 |
| m1-exp | 2h | none | l1 | 11.828 | 170,729,550 | wide 170,729,550 | 1.5 | 0.11 | 0.07 |
| m1-exp | 2h | none | l2 | 11.936 | 172,293,622 | points 164,048,048 + series 8,245,574 | 0.5 | 0.02 | 0.03 |
| m1-exp | 2h | none | l3 | 12.789 | 184,606,472 | lists 184,606,472 | 0.8 | 0.04 | 0.16 |
| m1-exp | 15m | zstd3 | l1 | 5.337 | 77,036,006 | wide 77,036,006 | 2.0 | 0.23 | 0.18 |
| m1-exp | 15m | zstd3 | l2 | 5.230 | 75,492,560 | points 56,213,425 + series 19,279,135 | 1.1 | 0.20 | 0.15 |
| m1-exp | 15m | zstd3 | l3 | 5.193 | 74,952,231 | lists 74,952,231 | 1.6 | 0.23 | 0.24 |
| m1-exp | 15m | none | l1 | 13.241 | 191,132,697 | wide 191,132,697 | 1.5 | 0.16 | 0.12 |
| m1-exp | 15m | none | l2 | 15.419 | 222,563,765 | points 161,038,620 + series 61,525,145 | 0.6 | 0.15 | 0.11 |
| m1-exp | 15m | none | l3 | 18.896 | 272,749,575 | lists 272,749,575 | 1.1 | 0.16 | 0.16 |
| m1-cum15 | 2h | zstd3 | l1 | 3.759 | 54,646,661 | wide 54,646,661 | 1.7 | 0.15 | 0.10 |
| m1-cum15 | 2h | zstd3 | l2 | 3.737 | 54,336,654 | points 53,632,082 + series 704,572 | 0.6 | 0.05 | 0.06 |
| m1-cum15 | 2h | zstd3 | l3 | 3.096 | 45,012,706 | lists 45,012,706 | 0.8 | 0.12 | 0.12 |
| m1-cum15 | 2h | none | l1 | 13.063 | 189,915,979 | wide 189,915,979 | 1.4 | 0.12 | 0.08 |
| m1-cum15 | 2h | none | l2 | 12.986 | 188,794,369 | points 186,657,402 + series 2,136,967 | 0.4 | 0.01 | 0.03 |
| m1-cum15 | 2h | none | l3 | 13.188 | 191,731,246 | lists 191,731,246 | 0.6 | 0.09 | 0.09 |
| m1-cum15 | 15m | zstd3 | l1 | 3.594 | 52,247,969 | wide 52,247,969 | 1.9 | 0.22 | 0.18 |
| m1-cum15 | 15m | zstd3 | l2 | 3.559 | 51,739,473 | points 46,478,060 + series 5,261,413 | 0.8 | 0.13 | 0.12 |
| m1-cum15 | 15m | zstd3 | l3 | 3.533 | 51,367,885 | lists 51,367,885 | 1.1 | 0.21 | 0.21 |
| m1-cum15 | 15m | none | l1 | 13.188 | 191,732,104 | wide 191,732,104 | 1.6 | 0.15 | 0.11 |
| m1-cum15 | 15m | none | l2 | 13.612 | 197,896,347 | points 181,948,302 + series 15,948,045 | 0.6 | 0.07 | 0.06 |
| m1-cum15 | 15m | none | l3 | 15.046 | 218,745,423 | lists 218,745,423 | 0.8 | 0.15 | 0.15 |



L3 with row groups and pages counted in points (the comparable one):

| data set | window | pages | layout | bytes/point | total bytes | by file | write s | read 1 host s | read all hosts s |
|---|---|---|---|---|---|---|---|---|---|
| m1-cumulative | 2h | zstd3 | l3 | 3.916 | 56,529,906 | lists 56,529,906 | 1.0 | 0.10 | 0.16 |
| m1-cumulative | 2h | none | l3 | 12.674 | 182,938,797 | lists 182,938,797 | 0.7 | 0.04 | 0.13 |
| m1-cumulative | 15m | zstd3 | l3 | 5.240 | 75,634,400 | lists 75,634,400 | 2.0 | 0.30 | 0.36 |
| m1-cumulative | 15m | none | l3 | 18.662 | 269,371,356 | lists 269,371,356 | 1.4 | 0.26 | 0.23 |
| m1-delta | 2h | zstd3 | l3 | 4.216 | 60,845,515 | lists 60,845,515 | 1.1 | 0.13 | 0.23 |
| m1-delta | 2h | none | l3 | 14.384 | 207,611,634 | lists 207,611,634 | 0.8 | 0.06 | 0.13 |
| m1-delta | 15m | zstd3 | l3 | 5.188 | 74,878,248 | lists 74,878,248 | 2.0 | 0.28 | 0.29 |
| m1-delta | 15m | none | l3 | 20.014 | 288,859,082 | lists 288,859,082 | 2.0 | 0.22 | 0.21 |
| m1-exp | 2h | zstd3 | l3 | 3.928 | 56,694,863 | lists 56,694,863 | 1.2 | 0.11 | 0.18 |
| m1-exp | 2h | none | l3 | 12.815 | 184,977,182 | lists 184,977,182 | 0.8 | 0.06 | 0.14 |
| m1-exp | 15m | zstd3 | l3 | 5.255 | 75,848,122 | lists 75,848,122 | 2.1 | 0.29 | 0.28 |
| m1-exp | 15m | none | l3 | 18.803 | 271,416,944 | lists 271,416,944 | 2.5 | 0.19 | 0.17 |
| m1-cum15 | 2h | zstd3 | l3 | 3.773 | 54,856,224 | lists 54,856,224 | 0.9 | 0.14 | 0.15 |
| m1-cum15 | 2h | none | l3 | 13.225 | 192,271,617 | lists 192,271,617 | 0.6 | 0.10 | 0.10 |
| m1-cum15 | 15m | zstd3 | l3 | 3.572 | 51,934,806 | lists 51,934,806 | 1.1 | 0.21 | 0.20 |
| m1-cum15 | 15m | none | l3 | 14.955 | 217,412,284 | lists 217,412,284 | 0.8 | 0.17 | 0.14 |



Window decision, L2 total bytes with zstd-3 pages (each window at its own best `time_ns`):

| data set | 2 h, time dict (L2 total) | 15 min, time dict | 15 min, time plain | 15 min (best) vs 2 h |
|---|---|---|---|---|
| m1-cumulative | 56,189,721 | 75,278,077 | 70,553,880 | +25.6% |
| m1-delta | 60,058,513 | 74,467,275 | 69,317,355 | +15.4% |
| m1-exp | 56,354,690 | 75,492,560 | 70,768,363 | +25.6% |
| m1-cum15 | 54,336,654 | 51,739,473 | 51,257,656 | -5.7% |



## By column of the decided config

`m1-cumulative`, L2, 2 h, zstd 3 (60 s set; compressed bytes; `encodings` lists the page encodings of the chunks, the dictionary page counts as PLAIN):

| file | column | compressed bytes | B/pt | uncompressed bytes | encodings in file |
|---|---|---|---|---|---|
| points.parquet | double_value | 19,127,302 | 1.3251 | 73,734,851 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | time_ns | 18,902,311 | 1.3095 | 37,678,137 | PLAIN+RLE_DICTIONARY |
| points.parquet | int_value | 13,728,607 | 0.9511 | 41,478,621 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | exemplars | 1,067,336 | 0.0739 | 3,224,171 | PLAIN+RLE |
| points.parquet | start_ns | 190,885 | 0.0132 | 326,273 | PLAIN+RLE_DICTIONARY |
| points.parquet | bucket_counts | 181,300 | 0.0126 | 4,241,716 | PLAIN+RLE |
| points.parquet | sum | 147,778 | 0.0102 | 282,751 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | count | 24,732 | 0.0017 | 282,739 | PLAIN+RLE |
| points.parquet | max | 11,728 | 0.0008 | 282,730 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | min | 11,495 | 0.0008 | 282,730 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | bounds | 10,540 | 0.0007 | 9,918 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | negative_counts | 10,076 | 0.0007 | 8,015 | PLAIN+RLE |
| points.parquet | positive_counts | 10,076 | 0.0007 | 8,015 | PLAIN+RLE |
| points.parquet | negative_offset | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | positive_offset | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | scale | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | zero_threshold | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | zero_count | 8,244 | 0.0006 | 6,183 | PLAIN+RLE |
| points.parquet | flags | 8,003 | 0.0006 | 5,717 | PLAIN+RLE_DICTIONARY |
| series.parquet | series_id | 2,085,486 | 0.1445 | 2,085,291 | PLAIN |
| series.parquet | attrs | 220,714 | 0.0153 | 5,277,441 | PLAIN |
| series.parquet | resource | 212,719 | 0.0147 | 801,749 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | name | 2,145 | 0.0001 | 2,691 | PLAIN+RLE_DICTIONARY |
| series.parquet | description | 1,794 | 0.0001 | 1,560 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope | 1,495 | 0.0001 | 1,313 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_name | 1,235 | 0.0001 | 1,079 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | unit | 1,092 | 0.0001 | 858 | PLAIN+RLE_DICTIONARY |
| series.parquet | service_name | 1,053 | 0.0001 | 819 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | kind | 975 | 0.0001 | 741 | PLAIN+RLE_DICTIONARY |
| series.parquet | scope_version | 936 | 0.0001 | 702 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | temporality | 897 | 0.0001 | 663 | PLAIN+RLE_DICTIONARY |
| series.parquet | points | 819 | 0.0001 | 585 | PLAIN+RLE_DICTIONARY |
| series.parquet | resource_schema_url | 780 | 0.0001 | 546 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_schema_url | 780 | 0.0001 | 546 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | monotonic | 624 | 0.0000 | 16,549 | PLAIN |
| series.parquet | first_point | 610 | 0.0000 | 3,418 | DELTA_BINARY_PACKED |
| series.parquet | metadata | 468 | 0.0000 | 351 | PLAIN+RLE |

footer and page-index overhead: {'points.parquet': 129939, 'series.parquet': 48555}


`m1-delta`, same (its `start_ns` is the previous export time and costs 0.78 byte a point; its sums are in 1/1024 s steps that repeat, so the dictionary wins on doubles):

| file | column | compressed bytes | B/pt | uncompressed bytes | encodings in file |
|---|---|---|---|---|---|
| points.parquet | time_ns | 18,817,743 | 1.3038 | 37,664,469 | PLAIN+RLE_DICTIONARY |
| points.parquet | double_value | 12,787,504 | 0.8860 | 73,734,851 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | int_value | 12,767,309 | 0.8846 | 41,478,621 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | start_ns | 11,260,134 | 0.7802 | 25,224,573 | PLAIN+RLE_DICTIONARY |
| points.parquet | exemplars | 1,048,897 | 0.0727 | 3,222,472 | PLAIN+RLE |
| points.parquet | bucket_counts | 152,985 | 0.0106 | 4,071,199 | PLAIN+RLE |
| points.parquet | sum | 145,440 | 0.0101 | 271,615 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | min | 132,415 | 0.0092 | 271,615 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | max | 115,661 | 0.0080 | 271,615 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | count | 31,979 | 0.0022 | 271,603 | PLAIN+RLE |
| points.parquet | bounds | 10,540 | 0.0007 | 9,918 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | negative_counts | 10,076 | 0.0007 | 8,015 | PLAIN+RLE |
| points.parquet | positive_counts | 10,076 | 0.0007 | 8,015 | PLAIN+RLE |
| points.parquet | negative_offset | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | positive_offset | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | scale | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | zero_threshold | 9,048 | 0.0006 | 6,762 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | zero_count | 8,244 | 0.0006 | 6,183 | PLAIN+RLE |
| points.parquet | flags | 8,003 | 0.0006 | 5,717 | PLAIN+RLE_DICTIONARY |
| series.parquet | series_id | 2,085,486 | 0.1445 | 2,085,291 | PLAIN |
| series.parquet | attrs | 221,598 | 0.0154 | 5,277,441 | PLAIN |
| series.parquet | resource | 213,057 | 0.0148 | 801,749 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | name | 2,145 | 0.0001 | 2,691 | PLAIN+RLE_DICTIONARY |
| series.parquet | description | 1,794 | 0.0001 | 1,560 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope | 1,495 | 0.0001 | 1,313 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_name | 1,235 | 0.0001 | 1,079 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | points | 1,120 | 0.0001 | 1,084 | PLAIN+RLE_DICTIONARY |
| series.parquet | unit | 1,092 | 0.0001 | 858 | PLAIN+RLE_DICTIONARY |
| series.parquet | service_name | 1,053 | 0.0001 | 819 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | kind | 975 | 0.0001 | 741 | PLAIN+RLE_DICTIONARY |
| series.parquet | first_point | 970 | 0.0001 | 5,242 | DELTA_BINARY_PACKED |
| series.parquet | scope_version | 936 | 0.0001 | 702 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | temporality | 897 | 0.0001 | 663 | PLAIN+RLE_DICTIONARY |
| series.parquet | resource_schema_url | 780 | 0.0001 | 546 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_schema_url | 780 | 0.0001 | 546 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | monotonic | 624 | 0.0000 | 16,549 | PLAIN |
| series.parquet | metadata | 468 | 0.0000 | 351 | PLAIN+RLE |

footer and page-index overhead: {'points.parquet': 130207, 'series.parquet': 48603}


`m1-cum15`, L2, 15 min, `time_ns` PLAIN (the 15 s robustness set at the window the rule picks for it):

| file | column | compressed bytes | B/pt | uncompressed bytes | encodings in file |
|---|---|---|---|---|---|
| points.parquet | double_value | 18,364,997 | 1.2632 | 73,737,270 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | int_value | 14,036,334 | 0.9655 | 41,480,981 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | time_ns | 8,222,211 | 0.5656 | 116,312,583 | PLAIN |
| points.parquet | exemplars | 3,392,146 | 0.2333 | 11,157,804 | PLAIN+RLE |
| points.parquet | sum | 525,565 | 0.0362 | 1,114,322 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | bucket_counts | 477,198 | 0.0328 | 16,945,215 | PLAIN+RLE |
| points.parquet | start_ns | 253,475 | 0.0174 | 411,650 | PLAIN+RLE_DICTIONARY |
| points.parquet | count | 71,789 | 0.0049 | 1,114,322 | PLAIN+RLE |
| points.parquet | max | 28,517 | 0.0020 | 1,114,013 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | min | 26,833 | 0.0018 | 1,114,013 | BYTE_STREAM_SPLIT+RLE |
| points.parquet | bounds | 24,128 | 0.0017 | 33,052 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | negative_offset | 12,978 | 0.0009 | 9,486 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | positive_offset | 12,978 | 0.0009 | 9,486 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | scale | 12,978 | 0.0009 | 9,486 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | zero_threshold | 12,978 | 0.0009 | 9,486 | PLAIN+RLE+RLE_DICTIONARY |
| points.parquet | negative_counts | 12,751 | 0.0009 | 10,141 | PLAIN+RLE |
| points.parquet | positive_counts | 12,751 | 0.0009 | 10,141 | PLAIN+RLE |
| points.parquet | flags | 11,920 | 0.0008 | 8,428 | PLAIN+RLE_DICTIONARY |
| points.parquet | zero_count | 10,434 | 0.0007 | 7,824 | PLAIN+RLE |
| series.parquet | series_id | 3,920,381 | 0.2697 | 3,919,401 | PLAIN |
| series.parquet | attrs | 489,084 | 0.0336 | 10,088,504 | PLAIN |
| series.parquet | resource | 374,814 | 0.0258 | 1,446,697 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | name | 15,979 | 0.0011 | 20,015 | PLAIN+RLE_DICTIONARY |
| series.parquet | description | 13,246 | 0.0009 | 11,482 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope | 10,922 | 0.0008 | 9,542 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_name | 8,984 | 0.0006 | 7,796 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | unit | 8,106 | 0.0006 | 6,342 | PLAIN+RLE_DICTIONARY |
| series.parquet | service_name | 7,717 | 0.0005 | 5,953 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | kind | 7,227 | 0.0005 | 5,463 | PLAIN+RLE_DICTIONARY |
| series.parquet | scope_version | 6,759 | 0.0005 | 4,995 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | temporality | 6,651 | 0.0005 | 4,887 | PLAIN+RLE_DICTIONARY |
| series.parquet | points | 5,976 | 0.0004 | 4,212 | PLAIN+RLE_DICTIONARY |
| series.parquet | resource_schema_url | 5,682 | 0.0004 | 3,918 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | scope_schema_url | 5,682 | 0.0004 | 3,918 | PLAIN+RLE+RLE_DICTIONARY |
| series.parquet | monotonic | 4,489 | 0.0003 | 32,512 | PLAIN |
| series.parquet | first_point | 4,207 | 0.0003 | 7,205 | DELTA_BINARY_PACKED |
| series.parquet | metadata | 3,330 | 0.0002 | 2,448 | PLAIN+RLE |

footer and page-index overhead: {'points.parquet': 473282, 'series.parquet': 362177}


Where the bytes are: on number points `time_ns` (1.3 byte a point), `double_value` (1.3 on the cumulative sets, 0.9 on delta) and `int_value` (0.95)
are 95% of the points table; the series table is 4.6% of the total at 2 hours, and `series_id` (16 random bytes a series row) is 80% of it.

## Every variant

Compressed bytes a point. "varied col" is the column or columns the variant changes (the whole table for row groups and pages). `base` is the section C default.

### m1-cumulative, 2h, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 3.893 | 3.714 |  |  | 0.7 | 0.06 | 0.07 |
| time=delta256 | 7.987 | 7.809 | 5.4041 | 5.418 | 0.7 | 0.05 | 0.06 |
| time=delta128 | 8.018 | 7.839 | 5.4350 | 5.461 | 0.9 | 0.07 | 0.10 |
| time=bss | 4.042 | 3.863 | 1.4589 | 8.000 | 0.7 | 0.06 | 0.08 |
| time=plain | 4.988 | 4.809 | 2.4043 | 8.000 | 0.7 | 0.07 | 0.08 |
| start=delta128 | 4.094 | 3.915 | 0.2140 | 3.072 | 0.7 | 0.08 | 0.11 |
| dbl=alp | 6.399 | 6.220 | 3.8308 | 5.413 | 0.9 | 0.06 | 0.07 |
| dbl=plain | 4.065 | 3.886 | 1.4971 | 5.108 | 0.8 | 0.10 | 0.11 |
| dbl=dict | 5.137 | 4.958 | 2.5695 | 5.165 | 1.0 | 0.09 | 0.10 |
| int=delta128 | 4.129 | 3.950 | 1.1870 | 1.473 | 0.7 | 0.06 | 0.07 |
| int=dict | 4.688 | 4.509 | 1.7462 | 3.185 | 0.8 | 0.08 | 0.09 |
| bounds=bin | 3.893 | 3.714 | 0.0007 | 0.001 | 0.7 | 0.06 | 0.07 |
| counts=delta | 3.909 | 3.730 | 0.0295 | 0.066 | 0.7 | 0.06 | 0.08 |
| counts=varint | 3.894 | 3.715 | 0.0156 | 0.057 | 0.7 | 0.06 | 0.07 |
| rg=16384 | 9.242 | 9.063 |  |  | 0.8 | 0.06 | 0.12 |
| page=4096 | 5.217 | 5.036 |  |  | 0.7 | 0.04 | 0.09 |

### m1-cumulative, 2h, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 11.822 | 11.251 |  |  | 0.4 | 0.03 | 0.03 |
| time=delta256 | 14.630 | 14.059 | 5.4181 | 5.418 | 0.4 | 0.03 | 0.04 |
| time=delta128 | 14.673 | 14.101 | 5.4609 | 5.461 | 0.4 | 0.05 | 0.07 |
| time=bss | 17.212 | 16.641 | 8.0004 | 8.000 | 0.4 | 0.03 | 0.04 |
| time=plain | 17.212 | 16.641 | 8.0004 | 8.000 | 0.3 | 0.02 | 0.03 |
| start=delta128 | 14.871 | 14.300 | 3.0716 | 3.072 | 0.4 | 0.04 | 0.06 |
| dbl=alp | 12.127 | 11.556 | 5.4134 | 5.413 | 0.5 | 0.02 | 0.03 |
| dbl=plain | 11.822 | 11.251 | 5.1082 | 5.108 | 0.4 | 0.02 | 0.03 |
| dbl=dict | 11.878 | 11.307 | 5.1645 | 5.165 | 0.6 | 0.03 | 0.04 |
| int=delta128 | 10.421 | 9.850 | 1.4728 | 1.473 | 0.4 | 0.02 | 0.03 |
| int=dict | 12.134 | 11.563 | 3.1854 | 3.185 | 0.5 | 0.03 | 0.04 |
| bounds=bin | 11.795 | 11.224 | 0.0007 | 0.001 | 0.4 | 0.02 | 0.03 |
| counts=delta | 11.593 | 11.022 | 0.0662 | 0.066 | 0.4 | 0.02 | 0.03 |
| counts=varint | 11.583 | 11.012 | 0.0566 | 0.057 | 0.4 | 0.02 | 0.04 |
| rg=16384 | 17.055 | 16.483 |  |  | 0.5 | 0.03 | 0.05 |
| page=4096 | 11.976 | 11.404 |  |  | 0.5 | 0.02 | 0.05 |

### m1-cumulative, 15m, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 5.216 | 3.880 |  |  | 1.1 | 0.21 | 0.16 |
| time=delta256 | 8.824 | 7.488 | 4.6374 | 5.041 | 1.2 | 0.27 | 0.22 |
| time=delta128 | 8.935 | 7.600 | 4.7489 | 5.079 | 1.3 | 0.27 | 0.23 |
| time=bss | 5.158 | 3.822 | 0.9715 | 8.000 | 1.2 | 0.26 | 0.24 |
| time=plain | 4.889 | 3.553 | 0.7026 | 8.000 | 1.2 | 0.23 | 0.17 |
| start=delta128 | 5.949 | 4.614 | 0.8069 | 4.972 | 1.3 | 0.27 | 0.22 |
| dbl=alp | 7.873 | 6.537 | 4.2167 | 5.576 | 1.9 | 0.27 | 0.21 |
| dbl=plain | 5.339 | 4.004 | 1.6830 | 5.108 | 1.3 | 0.27 | 0.20 |
| dbl=dict | 6.411 | 5.076 | 2.7549 | 5.210 | 1.4 | 0.24 | 0.19 |
| int=delta128 | 5.610 | 4.275 | 1.4628 | 1.762 | 1.2 | 0.22 | 0.17 |
| int=dict | 5.927 | 4.591 | 1.7792 | 3.182 | 1.4 | 0.25 | 0.21 |
| bounds=bin | 5.215 | 3.880 | 0.0017 | 0.002 | 1.1 | 0.21 | 0.17 |
| counts=delta | 5.233 | 3.897 | 0.0328 | 0.068 | 1.1 | 0.21 | 0.16 |
| counts=varint | 5.214 | 3.879 | 0.0172 | 0.057 | 1.1 | 0.25 | 0.23 |
| rg=16384 | 6.712 | 5.376 |  |  | 1.2 | 0.22 | 0.19 |
| page=4096 | 6.242 | 4.892 |  |  | 1.2 | 0.20 | 0.18 |

### m1-cumulative, 15m, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 15.304 | 11.042 |  |  | 0.6 | 0.14 | 0.10 |
| time=delta256 | 18.062 | 13.800 | 5.0409 | 5.041 | 0.5 | 0.14 | 0.09 |
| time=delta128 | 18.100 | 13.838 | 5.0789 | 5.079 | 0.5 | 0.17 | 0.12 |
| time=bss | 21.022 | 16.760 | 8.0005 | 8.000 | 0.5 | 0.14 | 0.10 |
| time=plain | 21.022 | 16.760 | 8.0005 | 8.000 | 0.5 | 0.14 | 0.09 |
| start=delta128 | 20.163 | 15.901 | 4.9717 | 4.972 | 0.6 | 0.17 | 0.12 |
| dbl=alp | 15.772 | 11.510 | 5.5764 | 5.576 | 0.7 | 0.15 | 0.09 |
| dbl=plain | 15.304 | 11.042 | 5.1084 | 5.108 | 0.6 | 0.14 | 0.09 |
| dbl=dict | 15.405 | 11.143 | 5.2097 | 5.210 | 0.7 | 0.16 | 0.11 |
| int=delta128 | 14.192 | 9.930 | 1.7616 | 1.762 | 0.6 | 0.15 | 0.10 |
| int=dict | 15.612 | 11.350 | 3.1816 | 3.182 | 0.7 | 0.14 | 0.10 |
| bounds=bin | 15.277 | 11.015 | 0.0023 | 0.002 | 0.5 | 0.14 | 0.09 |
| counts=delta | 15.077 | 10.814 | 0.0681 | 0.068 | 0.6 | 0.14 | 0.09 |
| counts=varint | 15.063 | 10.800 | 0.0570 | 0.057 | 0.5 | 0.13 | 0.09 |
| rg=16384 | 16.577 | 12.314 |  |  | 0.6 | 0.15 | 0.12 |
| page=4096 | 15.406 | 11.135 |  |  | 0.7 | 0.16 | 0.12 |

### m1-delta, 2h, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 4.161 | 3.982 |  |  | 0.8 | 0.07 | 0.08 |
| time=delta256 | 8.264 | 8.085 | 5.4062 | 5.418 | 0.8 | 0.07 | 0.07 |
| time=delta128 | 8.295 | 8.116 | 5.4372 | 5.461 | 1.0 | 0.09 | 0.10 |
| time=bss | 4.319 | 4.140 | 1.4614 | 8.000 | 0.8 | 0.07 | 0.09 |
| time=plain | 5.279 | 5.100 | 2.4213 | 8.000 | 0.8 | 0.09 | 0.09 |
| start=delta128 | 7.512 | 7.333 | 4.1309 | 4.163 | 1.0 | 0.10 | 0.11 |
| dbl=alp | 4.560 | 4.380 | 1.2841 | 3.164 | 0.8 | 0.07 | 0.08 |
| dbl=plain | 4.270 | 4.091 | 0.9945 | 5.109 | 0.8 | 0.09 | 0.10 |
| dbl=dict | 3.915 | 3.736 | 0.6392 | 0.768 | 0.7 | 0.05 | 0.06 |
| int=delta128 | 4.365 | 4.186 | 1.0882 | 1.373 | 0.8 | 0.07 | 0.08 |
| int=dict | 4.994 | 4.815 | 1.7170 | 3.151 | 0.9 | 0.09 | 0.10 |
| bounds=bin | 4.161 | 3.982 | 0.0007 | 0.001 | 0.8 | 0.07 | 0.08 |
| counts=delta | 4.163 | 3.984 | 0.0141 | 0.030 | 0.8 | 0.07 | 0.08 |
| counts=varint | 4.158 | 3.979 | 0.0089 | 0.045 | 0.8 | 0.07 | 0.08 |
| rg=16384 | 13.593 | 13.414 |  |  | 1.0 | 0.10 | 0.19 |
| page=4096 | 6.228 | 6.047 |  |  | 0.8 | 0.04 | 0.12 |

### m1-delta, 2h, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 13.531 | 12.960 |  |  | 0.4 | 0.03 | 0.04 |
| time=delta256 | 16.340 | 15.768 | 5.4180 | 5.418 | 0.4 | 0.03 | 0.04 |
| time=delta128 | 16.383 | 15.811 | 5.4609 | 5.461 | 0.5 | 0.05 | 0.07 |
| time=bss | 18.922 | 18.351 | 8.0004 | 8.000 | 0.4 | 0.03 | 0.04 |
| time=plain | 18.922 | 18.351 | 8.0004 | 8.000 | 0.4 | 0.03 | 0.04 |
| start=delta128 | 15.947 | 15.376 | 4.1635 | 4.163 | 0.5 | 0.05 | 0.07 |
| dbl=alp | 11.587 | 11.015 | 3.1639 | 3.164 | 0.5 | 0.02 | 0.03 |
| dbl=plain | 13.531 | 12.960 | 5.1087 | 5.109 | 0.4 | 0.02 | 0.03 |
| dbl=dict | 9.190 | 8.619 | 0.7676 | 0.768 | 0.4 | 0.02 | 0.03 |
| int=delta128 | 12.031 | 11.460 | 1.3734 | 1.373 | 0.4 | 0.03 | 0.04 |
| int=dict | 13.809 | 13.238 | 3.1514 | 3.151 | 0.5 | 0.03 | 0.04 |
| bounds=bin | 13.505 | 12.934 | 0.0007 | 0.001 | 0.4 | 0.03 | 0.04 |
| counts=delta | 13.278 | 12.707 | 0.0300 | 0.030 | 0.5 | 0.02 | 0.04 |
| counts=varint | 13.293 | 12.721 | 0.0450 | 0.045 | 0.4 | 0.02 | 0.03 |
| rg=16384 | 22.771 | 22.200 |  |  | 0.6 | 0.04 | 0.06 |
| page=4096 | 13.677 | 13.105 |  |  | 0.5 | 0.02 | 0.05 |

### m1-delta, 15m, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 5.160 | 3.824 |  |  | 1.1 | 0.22 | 0.19 |
| time=delta256 | 8.748 | 7.412 | 4.6489 | 5.041 | 1.2 | 0.26 | 0.21 |
| time=delta128 | 8.849 | 7.513 | 4.7498 | 5.079 | 1.3 | 0.34 | 0.28 |
| time=bss | 5.071 | 3.734 | 0.9719 | 8.000 | 1.2 | 0.41 | 0.24 |
| time=plain | 4.803 | 3.467 | 0.7045 | 8.000 | 1.2 | 0.21 | 0.16 |
| start=delta128 | 8.157 | 6.820 | 3.6064 | 3.878 | 1.6 | 0.31 | 0.27 |
| dbl=alp | 5.378 | 4.042 | 1.2159 | 3.178 | 1.3 | 0.22 | 0.17 |
| dbl=plain | 5.190 | 3.854 | 1.0277 | 5.109 | 1.1 | 0.23 | 0.18 |
| dbl=dict | 4.812 | 3.476 | 0.6499 | 0.799 | 1.1 | 0.20 | 0.14 |
| int=delta128 | 5.433 | 4.097 | 1.2662 | 1.565 | 1.2 | 0.23 | 0.17 |
| int=dict | 5.886 | 4.550 | 1.7191 | 3.178 | 1.3 | 0.24 | 0.19 |
| bounds=bin | 5.159 | 3.823 | 0.0017 | 0.002 | 1.1 | 0.20 | 0.16 |
| counts=delta | 5.163 | 3.826 | 0.0161 | 0.031 | 1.1 | 0.21 | 0.16 |
| counts=varint | 5.154 | 3.817 | 0.0097 | 0.045 | 1.1 | 0.22 | 0.16 |
| rg=16384 | 7.530 | 6.193 |  |  | 1.1 | 0.22 | 0.18 |
| page=4096 | 6.732 | 5.382 |  |  | 1.2 | 0.22 | 0.19 |

### m1-delta, 15m, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 16.655 | 12.392 |  |  | 0.6 | 0.13 | 0.08 |
| time=delta256 | 19.414 | 15.150 | 5.0410 | 5.041 | 0.5 | 0.14 | 0.09 |
| time=delta128 | 19.452 | 15.189 | 5.0792 | 5.079 | 0.6 | 0.17 | 0.12 |
| time=bss | 22.373 | 18.110 | 8.0005 | 8.000 | 0.8 | 0.14 | 0.10 |
| time=plain | 22.373 | 18.110 | 8.0005 | 8.000 | 0.5 | 0.14 | 0.09 |
| start=delta128 | 19.055 | 14.792 | 3.8780 | 3.878 | 0.6 | 0.18 | 0.12 |
| dbl=alp | 14.725 | 10.462 | 3.1783 | 3.178 | 0.6 | 0.14 | 0.09 |
| dbl=plain | 16.655 | 12.392 | 5.1089 | 5.109 | 0.6 | 0.13 | 0.08 |
| dbl=dict | 12.345 | 8.082 | 0.7987 | 0.799 | 0.6 | 0.12 | 0.08 |
| int=delta128 | 15.347 | 11.083 | 1.5652 | 1.565 | 0.6 | 0.13 | 0.09 |
| int=dict | 16.959 | 12.696 | 3.1775 | 3.178 | 0.7 | 0.14 | 0.09 |
| bounds=bin | 16.629 | 12.366 | 0.0023 | 0.002 | 0.6 | 0.13 | 0.08 |
| counts=delta | 16.403 | 12.139 | 0.0310 | 0.031 | 0.6 | 0.14 | 0.08 |
| counts=varint | 16.414 | 12.151 | 0.0453 | 0.045 | 0.6 | 0.14 | 0.09 |
| rg=16384 | 18.759 | 14.496 |  |  | 0.6 | 0.14 | 0.10 |
| page=4096 | 16.757 | 12.485 |  |  | 0.7 | 0.16 | 0.12 |

### m1-exp, 2h, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 3.904 | 3.725 |  |  | 0.8 | 0.07 | 0.10 |
| time=delta256 | 7.999 | 7.820 | 5.4041 | 5.418 | 0.8 | 0.05 | 0.07 |
| time=delta128 | 8.030 | 7.851 | 5.4350 | 5.461 | 1.1 | 0.13 | 0.14 |
| time=bss | 4.054 | 3.875 | 1.4589 | 8.000 | 0.9 | 0.06 | 0.08 |
| time=plain | 4.999 | 4.820 | 2.4043 | 8.000 | 0.8 | 0.08 | 0.09 |
| start=delta128 | 4.105 | 3.926 | 0.2140 | 3.072 | 0.8 | 0.08 | 0.10 |
| dbl=alp | 6.410 | 6.231 | 3.8308 | 5.413 | 1.1 | 0.06 | 0.07 |
| dbl=plain | 4.076 | 3.897 | 1.4971 | 5.108 | 0.8 | 0.12 | 0.10 |
| dbl=dict | 5.149 | 4.970 | 2.5695 | 5.165 | 1.2 | 0.11 | 0.12 |
| int=delta128 | 4.140 | 3.961 | 1.1870 | 1.473 | 0.8 | 0.06 | 0.07 |
| int=dict | 4.699 | 4.520 | 1.7462 | 3.185 | 0.9 | 0.08 | 0.09 |
| bounds=bin | 3.904 | 3.725 | 0.0007 | 0.001 | 0.7 | 0.06 | 0.07 |
| counts=delta | 3.926 | 3.747 | 0.0469 | 0.085 | 0.7 | 0.06 | 0.07 |
| counts=varint | 3.907 | 3.728 | 0.0280 | 0.091 | 0.7 | 0.06 | 0.07 |
| rg=16384 | 9.253 | 9.074 |  |  | 0.9 | 0.07 | 0.15 |
| page=4096 | 5.228 | 5.047 |  |  | 0.8 | 0.04 | 0.09 |

### m1-exp, 2h, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 11.952 | 11.380 |  |  | 0.5 | 0.02 | 0.04 |
| time=delta256 | 14.759 | 14.188 | 5.4181 | 5.418 | 0.4 | 0.03 | 0.04 |
| time=delta128 | 14.802 | 14.231 | 5.4609 | 5.461 | 0.4 | 0.05 | 0.07 |
| time=bss | 17.342 | 16.770 | 8.0004 | 8.000 | 0.4 | 0.03 | 0.04 |
| time=plain | 17.342 | 16.770 | 8.0004 | 8.000 | 0.4 | 0.03 | 0.03 |
| start=delta128 | 15.000 | 14.429 | 3.0716 | 3.072 | 0.5 | 0.04 | 0.06 |
| dbl=alp | 12.257 | 11.685 | 5.4134 | 5.413 | 0.5 | 0.03 | 0.03 |
| dbl=plain | 11.952 | 11.380 | 5.1082 | 5.108 | 0.5 | 0.02 | 0.03 |
| dbl=dict | 12.008 | 11.437 | 5.1645 | 5.165 | 0.7 | 0.03 | 0.04 |
| int=delta128 | 10.551 | 9.979 | 1.4728 | 1.473 | 0.5 | 0.03 | 0.03 |
| int=dict | 12.263 | 11.692 | 3.1854 | 3.185 | 0.5 | 0.03 | 0.03 |
| bounds=bin | 11.936 | 11.365 | 0.0006 | 0.001 | 0.5 | 0.02 | 0.03 |
| counts=delta | 11.607 | 11.036 | 0.0851 | 0.085 | 0.5 | 0.02 | 0.04 |
| counts=varint | 11.613 | 11.042 | 0.0915 | 0.091 | 0.4 | 0.02 | 0.03 |
| rg=16384 | 17.184 | 16.613 |  |  | 0.5 | 0.04 | 0.06 |
| page=4096 | 12.106 | 11.533 |  |  | 0.5 | 0.02 | 0.05 |

### m1-exp, 15m, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 5.230 | 3.895 |  |  | 1.3 | 0.21 | 0.17 |
| time=delta256 | 8.838 | 7.503 | 4.6374 | 5.041 | 1.3 | 0.26 | 0.21 |
| time=delta128 | 8.950 | 7.614 | 4.7489 | 5.079 | 1.3 | 0.29 | 0.25 |
| time=bss | 5.172 | 3.836 | 0.9715 | 8.000 | 1.2 | 0.24 | 0.19 |
| time=plain | 4.903 | 3.567 | 0.7026 | 8.000 | 1.1 | 0.21 | 0.16 |
| start=delta128 | 5.964 | 4.628 | 0.8069 | 4.972 | 1.3 | 0.26 | 0.23 |
| dbl=alp | 7.887 | 6.552 | 4.2167 | 5.576 | 1.5 | 0.20 | 0.15 |
| dbl=plain | 5.354 | 4.018 | 1.6830 | 5.108 | 1.2 | 0.23 | 0.19 |
| dbl=dict | 6.426 | 5.090 | 2.7549 | 5.210 | 1.4 | 0.25 | 0.20 |
| int=delta128 | 5.625 | 4.289 | 1.4628 | 1.762 | 1.2 | 0.21 | 0.16 |
| int=dict | 5.941 | 4.606 | 1.7792 | 3.182 | 1.3 | 0.24 | 0.20 |
| bounds=bin | 5.230 | 3.894 | 0.0013 | 0.001 | 1.1 | 0.21 | 0.16 |
| counts=delta | 5.252 | 3.916 | 0.0512 | 0.087 | 1.2 | 0.20 | 0.16 |
| counts=varint | 5.229 | 3.894 | 0.0316 | 0.092 | 1.1 | 0.20 | 0.16 |
| rg=16384 | 6.726 | 5.390 |  |  | 1.1 | 0.23 | 0.19 |
| page=4096 | 6.256 | 4.907 |  |  | 1.2 | 0.19 | 0.17 |

### m1-exp, 15m, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 15.434 | 11.172 |  |  | 0.6 | 0.14 | 0.09 |
| time=delta256 | 18.192 | 13.930 | 5.0409 | 5.041 | 0.6 | 0.15 | 0.11 |
| time=delta128 | 18.230 | 13.968 | 5.0789 | 5.079 | 0.6 | 0.18 | 0.14 |
| time=bss | 21.152 | 16.890 | 8.0005 | 8.000 | 0.6 | 0.15 | 0.11 |
| time=plain | 21.152 | 16.890 | 8.0005 | 8.000 | 0.6 | 0.17 | 0.11 |
| start=delta128 | 20.293 | 16.031 | 4.9717 | 4.972 | 0.6 | 0.18 | 0.13 |
| dbl=alp | 15.902 | 11.640 | 5.5764 | 5.576 | 0.8 | 0.14 | 0.09 |
| dbl=plain | 15.434 | 11.172 | 5.1084 | 5.108 | 0.6 | 0.14 | 0.09 |
| dbl=dict | 15.536 | 11.273 | 5.2097 | 5.210 | 0.8 | 0.13 | 0.09 |
| int=delta128 | 14.322 | 10.060 | 1.7616 | 1.762 | 0.6 | 0.13 | 0.09 |
| int=dict | 15.742 | 11.480 | 3.1816 | 3.182 | 0.7 | 0.13 | 0.09 |
| bounds=bin | 15.419 | 11.156 | 0.0015 | 0.002 | 0.6 | 0.14 | 0.09 |
| counts=delta | 15.091 | 10.829 | 0.0872 | 0.087 | 0.6 | 0.13 | 0.09 |
| counts=varint | 15.093 | 10.830 | 0.0919 | 0.092 | 0.6 | 0.13 | 0.09 |
| rg=16384 | 16.707 | 12.444 |  |  | 0.6 | 0.14 | 0.11 |
| page=4096 | 15.536 | 11.265 |  |  | 0.7 | 0.15 | 0.12 |

### m1-cum15, 2h, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 3.738 | 3.689 |  |  | 0.8 | 0.06 | 0.08 |
| time=delta256 | 6.398 | 6.350 | 3.9761 | 4.355 | 0.7 | 0.04 | 0.06 |
| time=delta128 | 5.266 | 5.217 | 2.8437 | 3.757 | 0.8 | 0.05 | 0.07 |
| time=bss | 3.747 | 3.698 | 1.3248 | 8.000 | 0.6 | 0.04 | 0.07 |
| time=plain | 4.855 | 4.807 | 2.4333 | 8.000 | 0.7 | 0.06 | 0.08 |
| start=delta128 | 3.788 | 3.739 | 0.0543 | 0.805 | 0.7 | 0.06 | 0.08 |
| dbl=alp | 6.232 | 6.183 | 3.6715 | 5.087 | 1.0 | 0.06 | 0.08 |
| dbl=plain | 3.834 | 3.785 | 1.2736 | 5.072 | 0.8 | 0.08 | 0.09 |
| dbl=dict | 4.902 | 4.853 | 2.3415 | 5.114 | 0.9 | 0.09 | 0.11 |
| int=delta128 | 3.809 | 3.760 | 0.9503 | 1.134 | 0.7 | 0.05 | 0.07 |
| int=dict | 4.539 | 4.491 | 1.6811 | 3.181 | 0.8 | 0.07 | 0.08 |
| bounds=bin | 3.737 | 3.689 | 0.0007 | 0.001 | 0.6 | 0.05 | 0.06 |
| counts=delta | 3.801 | 3.752 | 0.0951 | 0.256 | 0.6 | 0.05 | 0.07 |
| counts=varint | 3.742 | 3.693 | 0.0366 | 0.221 | 0.6 | 0.05 | 0.07 |
| rg=16384 | 9.022 | 8.973 |  |  | 0.9 | 0.06 | 0.12 |
| page=4096 | 5.083 | 5.034 |  |  | 0.7 | 0.02 | 0.08 |

### m1-cum15, 2h, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 13.093 | 12.946 |  |  | 0.4 | 0.01 | 0.03 |
| time=delta256 | 14.792 | 14.645 | 4.3551 | 4.355 | 0.4 | 0.02 | 0.03 |
| time=delta128 | 14.194 | 14.047 | 3.7566 | 3.757 | 0.4 | 0.02 | 0.04 |
| time=bss | 18.437 | 18.290 | 8.0004 | 8.000 | 0.4 | 0.02 | 0.04 |
| time=plain | 18.437 | 18.290 | 8.0004 | 8.000 | 0.3 | 0.02 | 0.03 |
| start=delta128 | 13.892 | 13.745 | 0.8047 | 0.805 | 0.4 | 0.02 | 0.04 |
| dbl=alp | 13.109 | 12.962 | 5.0873 | 5.087 | 0.5 | 0.01 | 0.03 |
| dbl=plain | 13.093 | 12.946 | 5.0718 | 5.072 | 0.4 | 0.01 | 0.02 |
| dbl=dict | 13.135 | 12.988 | 5.1138 | 5.114 | 0.6 | 0.02 | 0.03 |
| int=delta128 | 11.375 | 11.228 | 1.1345 | 1.134 | 0.4 | 0.01 | 0.03 |
| int=dict | 13.421 | 13.274 | 3.1810 | 3.181 | 0.5 | 0.02 | 0.04 |
| bounds=bin | 12.986 | 12.839 | 0.0007 | 0.001 | 0.4 | 0.01 | 0.03 |
| counts=delta | 12.183 | 12.036 | 0.2559 | 0.256 | 0.4 | 0.01 | 0.03 |
| counts=varint | 12.147 | 12.000 | 0.2210 | 0.221 | 0.4 | 0.01 | 0.03 |
| rg=16384 | 18.247 | 18.100 |  |  | 0.6 | 0.03 | 0.06 |
| page=4096 | 13.242 | 13.095 |  |  | 0.5 | 0.01 | 0.04 |

### m1-cum15, 15m, pages zstd3: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 3.560 | 3.198 |  |  | 0.8 | 0.11 | 0.11 |
| time=delta256 | 7.295 | 6.933 | 4.3335 | 5.041 | 0.9 | 0.16 | 0.15 |
| time=delta128 | 7.335 | 6.973 | 4.3734 | 5.079 | 1.1 | 0.18 | 0.18 |
| time=bss | 3.543 | 3.182 | 0.5824 | 8.000 | 0.8 | 0.12 | 0.12 |
| time=plain | 3.527 | 3.165 | 0.5656 | 8.000 | 0.8 | 0.11 | 0.11 |
| start=delta128 | 3.948 | 3.586 | 0.4055 | 4.412 | 0.9 | 0.16 | 0.16 |
| dbl=alp | 6.223 | 5.861 | 3.9266 | 5.499 | 1.2 | 0.12 | 0.12 |
| dbl=plain | 3.632 | 3.270 | 1.3356 | 5.072 | 0.9 | 0.15 | 0.15 |
| dbl=dict | 4.676 | 4.314 | 2.3792 | 5.070 | 1.0 | 0.16 | 0.16 |
| int=delta128 | 3.921 | 3.560 | 1.3273 | 1.620 | 0.8 | 0.11 | 0.11 |
| int=dict | 4.236 | 3.874 | 1.6420 | 3.145 | 1.0 | 0.15 | 0.14 |
| bounds=bin | 3.559 | 3.197 | 0.0017 | 0.002 | 0.8 | 0.11 | 0.12 |
| counts=delta | 3.626 | 3.264 | 0.1011 | 0.258 | 0.8 | 0.11 | 0.11 |
| counts=varint | 3.561 | 3.199 | 0.0383 | 0.221 | 0.8 | 0.11 | 0.10 |
| rg=16384 | 5.053 | 4.691 |  |  | 0.8 | 0.12 | 0.12 |
| page=4096 | 4.582 | 4.220 |  |  | 0.9 | 0.11 | 0.12 |

### m1-cum15, 15m, pages none: compressed bytes per point of the whole points table and of the varied column(s)

| variant | total B/pt | points file B/pt | varied col B/pt (compressed) | uncompressed | write s | read host s | read all s |
|---|---|---|---|---|---|---|---|
| base | 13.719 | 12.623 |  |  | 0.5 | 0.06 | 0.06 |
| time=delta256 | 16.479 | 15.382 | 5.0413 | 5.041 | 0.5 | 0.07 | 0.06 |
| time=delta128 | 16.517 | 15.420 | 5.0789 | 5.079 | 0.5 | 0.09 | 0.09 |
| time=bss | 19.439 | 18.342 | 8.0005 | 8.000 | 0.4 | 0.06 | 0.07 |
| time=plain | 19.439 | 18.342 | 8.0005 | 8.000 | 0.4 | 0.06 | 0.06 |
| start=delta128 | 18.103 | 17.006 | 4.4116 | 4.412 | 0.5 | 0.09 | 0.10 |
| dbl=alp | 14.146 | 13.049 | 5.4988 | 5.499 | 0.6 | 0.06 | 0.06 |
| dbl=plain | 13.719 | 12.623 | 5.0720 | 5.072 | 0.5 | 0.06 | 0.05 |
| dbl=dict | 13.717 | 12.620 | 5.0695 | 5.070 | 0.6 | 0.06 | 0.06 |
| int=delta128 | 12.486 | 11.389 | 1.6198 | 1.620 | 0.5 | 0.06 | 0.06 |
| int=dict | 14.011 | 12.914 | 3.1446 | 3.145 | 0.5 | 0.06 | 0.06 |
| bounds=bin | 13.612 | 12.515 | 0.0023 | 0.002 | 0.5 | 0.06 | 0.06 |
| counts=delta | 12.810 | 11.713 | 0.2578 | 0.258 | 0.5 | 0.06 | 0.06 |
| counts=varint | 12.771 | 11.674 | 0.2214 | 0.221 | 0.5 | 0.06 | 0.06 |
| rg=16384 | 14.958 | 13.861 |  |  | 0.5 | 0.08 | 0.08 |
| page=4096 | 13.805 | 12.708 |  |  | 0.6 | 0.07 | 0.08 |



## The rule's winners for every data set, window and page codec

`pick.py DATASET WINDOW CODEC`; `m1-cumulative-dec2` is the sensitivity run below.

```
m1-cumulative 2h zstd3 time    dict=18902311  delta256=78005276  delta128=78451521  bss=21058255  plain=34704715  -> dict (runner-up bss +11.4%)
m1-cumulative 2h zstd3 start   dict=190885  delta128=3089422  -> dict (runner-up delta128 +1518.5%)
m1-cumulative 2h zstd3 dbl     bss=19127302  alp=55295946  plain=21609631  dict=37089263  -> bss (runner-up plain +13.0%)
m1-cumulative 2h zstd3 int     bss=13728607  delta128=17134237  dict=25205742  -> bss (runner-up delta128 +24.8%)
m1-cumulative 2h zstd3 bounds  list=13683  bin=10540  -> bin (runner-up list +29.8%)
m1-cumulative 2h zstd3 counts  plain=201452  delta=426121  varint=224926  -> plain (runner-up varint +11.7%)
m1-cumulative 2h zstd3 rg      1048576=56192878  16384=133403353  -> 1048576 (runner-up 16384 +137.4%)
m1-cumulative 2h zstd3 page    65536=56192878  4096=75305427  -> 65536 (runner-up 4096 +34.0%)
BEST time=dict,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cumulative 2h none time    dict=37678137  delta256=78207635  delta128=78825924  bss=115481747  plain=115481747  -> dict (runner-up delta256 +107.6%)
m1-cumulative 2h none start   dict=326273  delta128=44336576  -> dict (runner-up delta128 +13488.8%)
m1-cumulative 2h none dbl     bss=73734851  alp=78140024  plain=73734851  dict=74547384  -> plain (runner-up bss +0.0%)
m1-cumulative 2h none int     bss=41478621  delta128=21258840  dict=45980418  -> delta128 (runner-up bss +95.1%)
m1-cumulative 2h none bounds  list=401394  bin=9918  -> bin (runner-up list +3947.1%)
m1-cumulative 2h none counts  plain=4257746  delta=955764  varint=817268  -> varint (runner-up delta +16.9%)
m1-cumulative 2h none rg      1048576=170646818  16384=246177419  -> 1048576 (runner-up 16384 +44.3%)
m1-cumulative 2h none page    65536=170646818  4096=172871934  -> 65536 (runner-up 4096 +1.3%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

m1-cumulative 15m zstd3 time    dict=14864451  delta256=66939385  delta128=68548064  bss=14023540  plain=10141523  -> plain (runner-up bss +38.3%)
m1-cumulative 15m zstd3 start   dict=1057187  delta128=11646670  -> dict (runner-up delta128 +1001.7%)
m1-cumulative 15m zstd3 dbl     bss=22514267  alp=60866232  plain=24293899  dict=39765876  -> bss (runner-up plain +7.9%)
m1-cumulative 15m zstd3 int     bss=15421978  delta128=21115068  dict=25681274  -> bss (runner-up delta128 +36.9%)
m1-cumulative 15m zstd3 bounds  list=35943  bin=24130  -> bin (runner-up list +49.0%)
m1-cumulative 15m zstd3 counts  plain=228985  delta=473965  varint=248134  -> plain (runner-up varint +8.4%)
m1-cumulative 15m zstd3 rg      1048576=75289715  16384=96878104  -> 1048576 (runner-up 16384 +28.7%)
m1-cumulative 15m zstd3 page    65536=75289715  4096=90095040  -> 65536 (runner-up 4096 +19.7%)
BEST time=plain,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cumulative 15m none time    dict=32947896  delta256=72763737  delta128=73311909  bss=115483146  plain=115483146  -> dict (runner-up delta256 +120.8%)
m1-cumulative 15m none start   dict=1626234  delta128=71764995  -> dict (runner-up delta128 +4313.0%)
m1-cumulative 15m none dbl     bss=73737272  alp=80492843  plain=73737272  dict=75199589  -> plain (runner-up bss +0.0%)
m1-cumulative 15m none int     bss=41480984  delta128=25428297  dict=45924310  -> delta128 (runner-up bss +63.1%)
m1-cumulative 15m none bounds  list=423971  bin=33054  -> bin (runner-up list +1182.7%)
m1-cumulative 15m none counts  plain=4264706  delta=982828  varint=822759  -> varint (runner-up delta +19.5%)
m1-cumulative 15m none rg      1048576=220907822  16384=239276641  -> 1048576 (runner-up 16384 +8.3%)
m1-cumulative 15m none page    65536=220907822  4096=222382898  -> 65536 (runner-up 4096 +0.7%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

m1-delta 2h zstd3 time    dict=18817743  delta256=78028776  delta128=78476242  bss=21091965  plain=34947493  -> dict (runner-up bss +12.1%)
m1-delta 2h zstd3 start   dict=11260134  delta128=59621502  -> dict (runner-up delta128 +429.5%)
m1-delta 2h zstd3 dbl     bss=12787504  alp=18533764  plain=14353978  dict=9226066  -> dict (runner-up bss +38.6%)
m1-delta 2h zstd3 int     bss=12767309  delta128=15706463  dict=24781990  -> bss (runner-up delta128 +23.0%)
m1-delta 2h zstd3 bounds  list=13741  bin=10540  -> bin (runner-up list +30.4%)
m1-delta 2h zstd3 counts  plain=173137  delta=203349  varint=127847  -> varint (runner-up plain +35.4%)
m1-delta 2h zstd3 rg      1048576=60061728  16384=196196392  -> 1048576 (runner-up 16384 +226.7%)
m1-delta 2h zstd3 page    65536=60061728  4096=89890393  -> 65536 (runner-up 4096 +49.7%)
BEST time=dict,start=dict,dbl=dict,int=bss,bounds=bin,counts=varint,rg=1048576,page=65536

m1-delta 2h none time    dict=37664469  delta256=78199038  delta128=78818366  bss=115470611  plain=115470611  -> dict (runner-up delta256 +107.6%)
m1-delta 2h none start   dict=25224573  delta128=60092168  -> dict (runner-up delta128 +138.2%)
m1-delta 2h none dbl     bss=73734851  alp=45664965  plain=73734851  dict=11079057  -> dict (runner-up alp +312.2%)
m1-delta 2h none int     bss=41478621  delta128=19822176  dict=45484054  -> delta128 (runner-up bss +109.3%)
m1-delta 2h none bounds  list=385721  bin=9918  -> bin (runner-up list +3789.1%)
m1-delta 2h none counts  plain=4087229  delta=432934  varint=648829  -> delta (runner-up varint +49.9%)
m1-delta 2h none rg      1048576=195301611  16384=328660567  -> 1048576 (runner-up 16384 +68.3%)
m1-delta 2h none page    65536=195301611  4096=197406103  -> 65536 (runner-up 4096 +1.1%)
BEST time=dict,start=dict,dbl=dict,int=delta128,bounds=bin,counts=delta,rg=1048576,page=65536

m1-delta 15m zstd3 time    dict=15316474  delta256=67098255  delta128=68554552  bss=14027522  plain=10167823  -> plain (runner-up bss +38.0%)
m1-delta 15m zstd3 start   dict=8805850  delta128=52052222  -> dict (runner-up delta128 +491.1%)
m1-delta 15m zstd3 dbl     bss=14402811  alp=17549231  plain=14832870  dict=9379963  -> dict (runner-up bss +53.5%)
m1-delta 15m zstd3 int     bss=14337963  delta128=18275071  dict=24812681  -> bss (runner-up delta128 +27.5%)
m1-delta 15m zstd3 bounds  list=36602  bin=24130  -> bin (runner-up list +51.7%)
m1-delta 15m zstd3 counts  plain=194538  delta=232815  varint=140713  -> varint (runner-up plain +38.3%)
m1-delta 15m zstd3 rg      1048576=74479572  16384=108681153  -> 1048576 (runner-up 16384 +45.9%)
m1-delta 15m zstd3 page    65536=74479572  4096=97165109  -> 65536 (runner-up 4096 +30.5%)
BEST time=plain,start=dict,dbl=dict,int=bss,bounds=bin,counts=varint,rg=1048576,page=65536

m1-delta 15m none time    dict=32946034  delta256=72757841  delta128=73308661  bss=115472010  plain=115472010  -> dict (runner-up delta256 +120.8%)
m1-delta 15m none start   dict=21334479  delta128=55971789  -> dict (runner-up delta128 +162.4%)
m1-delta 15m none dbl     bss=73737272  alp=45872786  plain=73737272  dict=11527892  -> dict (runner-up alp +297.9%)
m1-delta 15m none int     bss=41480984  delta128=22591434  dict=45861769  -> delta128 (runner-up bss +83.6%)
m1-delta 15m none bounds  list=408508  bin=33054  -> bin (runner-up list +1135.9%)
m1-delta 15m none counts  plain=4094210  delta=447448  varint=654152  -> delta (runner-up varint +46.2%)
m1-delta 15m none rg      1048576=240390389  16384=270749563  -> 1048576 (runner-up 16384 +12.6%)
m1-delta 15m none page    65536=240390389  4096=241855506  -> 65536 (runner-up 4096 +0.6%)
BEST time=dict,start=dict,dbl=dict,int=delta128,bounds=bin,counts=delta,rg=1048576,page=65536

m1-exp 2h zstd3 time    dict=18902311  delta256=78005276  delta128=78451521  bss=21058255  plain=34704715  -> dict (runner-up bss +11.4%)
m1-exp 2h zstd3 start   dict=190885  delta128=3089422  -> dict (runner-up delta128 +1518.5%)
m1-exp 2h zstd3 dbl     bss=19127302  alp=55295946  plain=21609631  dict=37089263  -> bss (runner-up plain +13.0%)
m1-exp 2h zstd3 int     bss=13728607  delta128=17134237  dict=25205742  -> bss (runner-up delta128 +24.8%)
m1-exp 2h zstd3 bounds  list=12177  bin=9838  -> bin (runner-up list +23.8%)
m1-exp 2h zstd3 counts  plain=363929  delta=677538  varint=404876  -> plain (runner-up varint +11.3%)
m1-exp 2h zstd3 rg      1048576=56357043  16384=133567819  -> 1048576 (runner-up 16384 +137.0%)
m1-exp 2h zstd3 page    65536=56357043  4096=75466862  -> 65536 (runner-up 4096 +33.9%)
BEST time=dict,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-exp 2h none time    dict=37678137  delta256=78207635  delta128=78825924  bss=115481747  plain=115481747  -> dict (runner-up delta256 +107.6%)
m1-exp 2h none start   dict=326273  delta128=44336576  -> dict (runner-up delta128 +13488.8%)
m1-exp 2h none dbl     bss=73734851  alp=78140024  plain=73734851  dict=74547384  -> plain (runner-up bss +0.0%)
m1-exp 2h none int     bss=41478621  delta128=21258840  dict=45980418  -> delta128 (runner-up bss +95.1%)
m1-exp 2h none bounds  list=229781  bin=8397  -> bin (runner-up list +2636.5%)
m1-exp 2h none counts  plain=6202874  delta=1228676  varint=1320604  -> delta (runner-up varint +7.5%)
m1-exp 2h none rg      1048576=172515044  16384=248045901  -> 1048576 (runner-up 16384 +43.8%)
m1-exp 2h none page    65536=172515044  4096=174740168  -> 65536 (runner-up 4096 +1.3%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=delta,rg=1048576,page=65536

m1-exp 15m zstd3 time    dict=14864451  delta256=66939385  delta128=68548064  bss=14023540  plain=10141523  -> plain (runner-up bss +38.3%)
m1-exp 15m zstd3 start   dict=1057187  delta128=11646670  -> dict (runner-up delta128 +1001.7%)
m1-exp 15m zstd3 dbl     bss=22514267  alp=60866232  plain=24293899  dict=39765876  -> bss (runner-up plain +7.9%)
m1-exp 15m zstd3 int     bss=15421978  delta128=21115068  dict=25681274  -> bss (runner-up delta128 +36.9%)
m1-exp 15m zstd3 bounds  list=24882  bin=18892  -> bin (runner-up list +31.7%)
m1-exp 15m zstd3 counts  plain=428116  delta=738335  varint=456055  -> plain (runner-up varint +6.5%)
m1-exp 15m zstd3 rg      1048576=75498375  16384=97087559  -> 1048576 (runner-up 16384 +28.6%)
m1-exp 15m zstd3 page    65536=75498375  4096=90303727  -> 65536 (runner-up 4096 +19.6%)
BEST time=plain,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-exp 15m none time    dict=32947896  delta256=72763737  delta128=73311909  bss=115483146  plain=115483146  -> dict (runner-up delta256 +120.8%)
m1-exp 15m none start   dict=1626234  delta128=71764995  -> dict (runner-up delta128 +4313.0%)
m1-exp 15m none dbl     bss=73737272  alp=80492843  plain=73737272  dict=75199589  -> plain (runner-up bss +0.0%)
m1-exp 15m none int     bss=41480984  delta128=25428297  dict=45924310  -> delta128 (runner-up bss +63.1%)
m1-exp 15m none bounds  list=243479  bin=21705  -> bin (runner-up list +1021.8%)
m1-exp 15m none counts  plain=6211166  delta=1258904  varint=1327085  -> delta (runner-up varint +5.4%)
m1-exp 15m none rg      1048576=222785363  16384=241154748  -> 1048576 (runner-up 16384 +8.2%)
m1-exp 15m none page    65536=222785363  4096=224260534  -> 65536 (runner-up 4096 +0.7%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=delta,rg=1048576,page=65536

m1-cum15 2h zstd3 time    dict=19126416  delta256=57804987  delta128=41342426  bss=19259921  plain=35375694  -> dict (runner-up bss +0.7%)
m1-cum15 2h zstd3 start   dict=60398  delta128=789877  -> dict (runner-up delta128 +1207.8%)
m1-cum15 2h zstd3 dbl     bss=17118384  alp=53377236  plain=18516022  dict=34041556  -> bss (runner-up plain +8.2%)
m1-cum15 2h zstd3 int     bss=12783341  delta128=13815749  dict=24439539  -> bss (runner-up delta128 +8.1%)
m1-cum15 2h zstd3 bounds  list=13718  bin=10550  -> bin (runner-up list +30.0%)
m1-cum15 2h zstd3 counts  plain=467416  delta=1383024  varint=532655  -> plain (runner-up varint +14.0%)
m1-cum15 2h zstd3 rg      1048576=54339799  16384=131157867  -> 1048576 (runner-up 16384 +141.4%)
m1-cum15 2h zstd3 page    65536=54339799  4096=73891670  -> 65536 (runner-up 4096 +36.0%)
BEST time=dict,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cum15 2h none time    dict=38617800  delta256=63315547  delta128=54614968  bss=116311186  plain=116311186  -> dict (runner-up delta128 +41.4%)
m1-cum15 2h none start   dict=84738  delta128=11698490  -> dict (runner-up delta128 +13705.5%)
m1-cum15 2h none dbl     bss=73734851  alp=73960496  plain=73734851  dict=74345315  -> plain (runner-up bss +0.0%)
m1-cum15 2h none int     bss=41478607  delta128=16493430  dict=46245906  -> delta128 (runner-up bss +151.5%)
m1-cum15 2h none bounds  list=1570671  bin=9928  -> bin (runner-up list +15720.6%)
m1-cum15 2h none counts  plain=16958993  delta=3721007  varint=3213005  -> varint (runner-up delta +15.8%)
m1-cum15 2h none rg      1048576=190355113  16384=265276259  -> 1048576 (runner-up 16384 +39.4%)
m1-cum15 2h none page    65536=190355113  4096=192516184  -> 65536 (runner-up 4096 +1.1%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

m1-cum15 15m zstd3 time    dict=8702855  delta256=63001575  delta128=63582022  bss=8467425  plain=8222211  -> plain (runner-up bss +3.0%)
m1-cum15 15m zstd3 start   dict=253475  delta128=5895204  -> dict (runner-up delta128 +2225.8%)
m1-cum15 15m zstd3 dbl     bss=18364997  alp=57086147  plain=19416988  dict=34589896  -> bss (runner-up plain +5.7%)
m1-cum15 15m zstd3 int     bss=14036334  delta128=19295989  dict=23872026  -> bss (runner-up delta128 +37.5%)
m1-cum15 15m zstd3 bounds  list=36132  bin=24128  -> bin (runner-up list +49.8%)
m1-cum15 15m zstd3 counts  plain=502700  delta=1469874  varint=557066  -> plain (runner-up varint +10.8%)
m1-cum15 15m zstd3 rg      1048576=51751589  16384=73455336  -> 1048576 (runner-up 16384 +41.9%)
m1-cum15 15m zstd3 page    65536=51751589  4096=66619133  -> 65536 (runner-up 4096 +28.7%)
BEST time=plain,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cum15 15m none time    dict=33167221  delta256=73291965  delta128=73838679  bss=116312585  plain=116312585  -> dict (runner-up delta256 +121.0%)
m1-cum15 15m none start   dict=411650  delta128=64136397  -> dict (runner-up delta128 +15480.3%)
m1-cum15 15m none dbl     bss=73737271  alp=79942163  plain=73737271  dict=73701832  -> plain (runner-up dict +-0.0%)
m1-cum15 15m none int     bss=41480981  delta128=23548601  dict=45716499  -> delta128 (runner-up bss +76.2%)
m1-cum15 15m none bounds  list=1593536  bin=33052  -> bin (runner-up list +4721.3%)
m1-cum15 15m none counts  plain=16965593  delta=3747516  varint=3218508  -> varint (runner-up delta +16.4%)
m1-cum15 15m none rg      1048576=199457134  16384=217467050  -> 1048576 (runner-up 16384 +9.0%)
m1-cum15 15m none page    65536=199457134  4096=200702879  -> 65536 (runner-up 4096 +0.6%)
BEST time=dict,start=dict,dbl=plain,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

m1-cumulative-dec2 2h zstd3 time    dict=18902311  delta256=78005276  delta128=78451521  bss=21058255  plain=34704715  -> dict (runner-up bss +11.4%)
m1-cumulative-dec2 2h zstd3 start   dict=190885  delta128=3089422  -> dict (runner-up delta128 +1518.5%)
m1-cumulative-dec2 2h zstd3 dbl     bss=28384470  alp=29138334  plain=26222529  dict=40972867  -> plain (runner-up bss +8.2%)
m1-cumulative-dec2 2h zstd3 int     bss=13728607  delta128=17134237  dict=25205742  -> bss (runner-up delta128 +24.8%)
m1-cumulative-dec2 2h zstd3 bounds  list=13683  bin=10540  -> bin (runner-up list +29.8%)
m1-cumulative-dec2 2h zstd3 counts  plain=201452  delta=426121  varint=224926  -> plain (runner-up varint +11.7%)
m1-cumulative-dec2 2h zstd3 rg      1048576=65450046  16384=143954286  -> 1048576 (runner-up 16384 +119.9%)
m1-cumulative-dec2 2h zstd3 page    65536=65450046  4096=88049480  -> 65536 (runner-up 4096 +34.5%)
BEST time=dict,start=dict,dbl=plain,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cumulative-dec2 2h none time    dict=37678137  delta256=78207635  delta128=78825924  bss=115481747  plain=115481747  -> dict (runner-up delta256 +107.6%)
m1-cumulative-dec2 2h none start   dict=326273  delta128=44336576  -> dict (runner-up delta128 +13488.8%)
m1-cumulative-dec2 2h none dbl     bss=73734851  alp=39067072  plain=73734851  dict=74060199  -> alp (runner-up bss +88.7%)
m1-cumulative-dec2 2h none int     bss=41478621  delta128=21258840  dict=45980418  -> delta128 (runner-up bss +95.1%)
m1-cumulative-dec2 2h none bounds  list=401394  bin=9918  -> bin (runner-up list +3947.1%)
m1-cumulative-dec2 2h none counts  plain=4257746  delta=955764  varint=817268  -> varint (runner-up delta +16.9%)
m1-cumulative-dec2 2h none rg      1048576=170646818  16384=246177419  -> 1048576 (runner-up 16384 +44.3%)
m1-cumulative-dec2 2h none page    65536=170646818  4096=172871934  -> 65536 (runner-up 4096 +1.3%)
BEST time=dict,start=dict,dbl=alp,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

m1-cumulative-dec2 15m zstd3 time    dict=14864451  delta256=66939385  delta128=68548064  bss=14023540  plain=10141523  -> plain (runner-up bss +38.3%)
m1-cumulative-dec2 15m zstd3 start   dict=1057187  delta128=11646670  -> dict (runner-up delta128 +1001.7%)
m1-cumulative-dec2 15m zstd3 dbl     bss=33068405  alp=30358471  plain=29902437  dict=44129462  -> plain (runner-up alp +1.5%)
m1-cumulative-dec2 15m zstd3 int     bss=15421978  delta128=21115068  dict=25681274  -> bss (runner-up delta128 +36.9%)
m1-cumulative-dec2 15m zstd3 bounds  list=35943  bin=24130  -> bin (runner-up list +49.0%)
m1-cumulative-dec2 15m zstd3 counts  plain=228985  delta=473965  varint=248134  -> plain (runner-up varint +8.4%)
m1-cumulative-dec2 15m zstd3 rg      1048576=85843853  16384=109263778  -> 1048576 (runner-up 16384 +27.3%)
m1-cumulative-dec2 15m zstd3 page    65536=85843853  4096=104069039  -> 65536 (runner-up 4096 +21.2%)
BEST time=plain,start=dict,dbl=plain,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536

m1-cumulative-dec2 15m none time    dict=32947896  delta256=72763737  delta128=73311909  bss=115483146  plain=115483146  -> dict (runner-up delta256 +120.8%)
m1-cumulative-dec2 15m none start   dict=1626234  delta128=71764995  -> dict (runner-up delta128 +4313.0%)
m1-cumulative-dec2 15m none dbl     bss=73737272  alp=40329801  plain=73737272  dict=74675798  -> alp (runner-up bss +82.8%)
m1-cumulative-dec2 15m none int     bss=41480984  delta128=25428297  dict=45924310  -> delta128 (runner-up bss +63.1%)
m1-cumulative-dec2 15m none bounds  list=423971  bin=33054  -> bin (runner-up list +1182.7%)
m1-cumulative-dec2 15m none counts  plain=4264706  delta=982828  varint=822759  -> varint (runner-up delta +19.5%)
m1-cumulative-dec2 15m none rg      1048576=220907822  16384=239276641  -> 1048576 (runner-up 16384 +8.3%)
m1-cumulative-dec2 15m none page    65536=220907822  4096=222382898  -> 65536 (runner-up 4096 +0.7%)
BEST time=dict,start=dict,dbl=alp,int=delta128,bounds=bin,counts=varint,rg=1048576,page=65536

```


## Limits and doubts

- **Synthetic data.** Every number is of one generator. How its models bias the result:
  - *Time.* The four host families of an export share one timestamp (per host, per export, +-5 ms jitter and a 20 to 200 microsecond
    scraper offset). That is what makes `time_ns` dictionary-friendly (96 thousand distinct times in 1.2 million rows at 2 hours) and it is
    close to what one scrape or one SDK export does. A source that stamps every point itself, or an irregular export, has many more
    distinct times: the dictionary would lose and PLAIN or delta would be closer. The window and the interval enter the same way: at 15 minutes the dictionary
    already loses to PLAIN. Every host has its own phase, so the phase spread inside a window is realistic, but all hosts are on the same interval and never skip an export.
  - *Values.* CPU time moves in 1/1024 s steps, so its doubles have mostly zero low mantissa bytes: that is why byte-stream-split is good
    (1.3 byte a point) and **why ALP loses (2.9 times larger)**: ALP scales by powers of ten, and a multiple of 1/1024 is not a short
    decimal. A real kernel counter in 0.01 s ticks is decimal. I ran that sensitivity (`m1-cumulative-dec2`: the same stream with doubles rounded to
    2 decimals at load, `DECIMAL=2`). Result on 2 h, zstd 3: PLAIN 26.2 MB, BSS 28.4 MB, ALP 29.1 MB, dictionary 41.0 MB. So ALP still does not
    reach 20% under the next option, but **the BSS decision for doubles rests on the value model**: with decimal values PLAIN wins over BSS by 8%, which is more than 5%.
    The decimal case is also an artifact (each sum is rounded independently, so it is no longer a monotone counter with small steps).
    The gauges are page-sized random walks, the network counters grow by a random amount; no daily pattern, no correlation between hosts, no real application values.
    Integers are therefore the least certain winner (BSS +24.8% over delta, a margin that depends on the walk size).
  - *Series.* 10,024 series (2,524), nearly all present in every window, none created or dropped during the day. Real churn (pods that
    live an hour) would change the ratio of series rows to points, which is what the window decision turns on.
  - *Histograms.* 24 explicit and 8 exponential series, at most 15 buckets, from the same random generator; real histograms have
    more series and more buckets. The `bounds` and counts decisions rest on at most 1% of the rows and 3 to 150 KB; treat them as ties.
  - *Exemplars* are on almost every histogram point and are kept as received (1.07 MB). Number points have none, so the exemplar bytes of gauges and sums are unmeasured.
- **One machine, no real workload.** Sizes do not depend on the machine; seconds do, and these ran in 2-CPU containers with other jobs running. Read seconds
  are warm-cache reads of small files. The timings are only good to compare layouts roughly (L3 and L1 read more slowly than L2 on one host).
  No query mix, no concurrent writers, no merge: merged parts would have the sizes of a window written at once.
- **Page size confound found and removed.** The first L3 run was 14 to 21% smaller than L2 only because "65,536 rows" meant 65,536
  series. Reported both above. Any further layout comparison must give both layouts pages of the same number of values.
- The dictionary page limit (4 MiB) differs from the span and log tables (1 MiB); the page encodings listed do not tell a dictionary
  fallback from the dictionary page itself (both show PLAIN). Sizes were the same at 2 h and 15 min, and 96 thousand distinct times per window
  is far from the limit, so no fallback is expected; it was not checked directly.
- Several one-column variants only change a column that is a few KB (bounds, counts); the 5% rule is applied to them as written.
- Series identity is a stand-in hash, the exemplars are stored as received, and no run included `metrics.idx`.
- The L1 read is optimistic: it filters host series by a set of series ids held in memory rather than reading the resource column.

## Surprises

- DELTA_BINARY_PACKED on `time_ns` is 4 times larger than a dictionary with zstd, in a series-major table (correction 14 confirmed, and much worse than guessed).
  With no page compression it is the second best of the five; page compression is what the dictionary gains from.
- A wide table with dictionary-encoded identity (L1) is as small as L2 at 2 hours with zstd (within 1%). L2's gain is in the series table being rows of
  series, not in bytes.
- ALP, expected to be missing, exists in 60.2.0 for both FLOAT and DOUBLE and round-trips; on this data it is the worst double encoding after the dictionary.
- The 15-minute window wins on the 15 s data.
- Page row limits count rows, which for a list layout are series.

## Addendum: series order, dictionary fallback, series table

Run by `stage5.sh` (L2, 2 h, zstd 3, the decided config with `bounds` as a List, so the base is 3.893 bytes a point on
`m1-cumulative`). Results in `results/order-{cur,host}-*.jsonl`. Every run passed the read-back guard. The data was regenerated
(same seed, same bytes).

### 1. Series ordered by (resource-and-scope digest, series_id) inside a stream

`cur` = ordered by the hash only (the decided layout). `host` = the series of one resource adjacent (the experiment sorts by the
pair; the series id itself is still one random hash, so the id column is not shrunk here). Bytes a point:

| data set | order | `time_ns` dict | `time_ns` bss | `time_ns` plain | `start_ns` (dict) | `double_value` | `int_value` | series table | **total, best time encoding** |
|---|---|---|---|---|---|---|---|---|---|
| m1-cumulative | cur | 1.310 | 1.459 | 2.404 | 0.013 | 1.325 | 0.951 | 0.179 | 3.893 (dict) |
| m1-cumulative | host | 0.591 | **0.317** | 0.517 | 0.004 | 1.319 | 0.953 | 0.172 | **2.878 (bss)** |
| m1-delta | cur | 1.304 | 1.461 | 2.421 | 0.780 | 0.886 | 0.885 | 0.179 | 4.161 (dict) |
| m1-delta | host | 0.591 | **0.319** | 0.518 | 0.290 | 0.887 | 0.885 | 0.172 | **2.680 (bss)** |
| m1-cum15 | cur | 1.316 | 1.325 | 2.433 | 0.004 | 1.178 | 0.879 | 0.049 | 3.738 (dict) |
| m1-cum15 | host | 0.597 | **0.313** | 0.528 | 0.002 | 1.165 | 0.883 | 0.047 | **2.722 (bss)** |

The total falls by **26.1%** (`m1-cumulative`), **35.6%** (`m1-delta`) and **27.2%** (`m1-cum15`), far above the 3% line, so the
two-half id is worth it. The gain is nearly all `time_ns` (1.31 to 0.32) and, on delta, `start_ns` (0.78 to 0.29, it is the previous
time). Values do not change. **The best `time_ns` encoding changes**: byte-stream-split wins (0.317 against 0.591 for the
dictionary, 46% less) once neighbouring series repeat their time sequences; PLAIN is second. Choose `time_ns` BSS with the
host order. At this order the dictionary's win on `start_ns` is not tested against BSS here (it is 0.004 to 0.29).
Bias: the generator stamps all 50 series of a host's family with one timestamp, so the repeat is exact; a real scraper
does the same per scrape, but series of one host from several scrapers or SDKs would repeat less. Not measured: the id column
with a shared high half (its high 8 bytes would repeat within a host and compress; the series table is already only 4% of the total).

### 2. Dictionary with BYTE_STREAM_SPLIT as the fallback

`time_ns` and `start_ns` get `set_column_dictionary_enabled(true)` and `set_column_encoding(BYTE_STREAM_SPLIT)`. The writer then
uses the dictionary and, when the dictionary page outgrows its limit, switches the rest of the column chunk to BYTE_STREAM_SPLIT instead of PLAIN.
Confirmed from the footer (`encodings` of the column chunk, `results/order-*.jsonl`, `m1-cumulative`, cur):
- Normal 4 MiB limit, fallback set: `PLAIN+RLE_DICTIONARY`, identical file size to the plain dictionary (3.893): no fallback happened,
  the dictionary fits.
- Limit forced down to 64 KiB, fallback set: `BYTE_STREAM_SPLIT+PLAIN+RLE_DICTIONARY` (the BSS data pages appear), 4.130 bytes a
  point, `time_ns` 1.547 (delta: 4.785, `start_ns` also falls back, 1.152).
- Limit 64 KiB without the fallback setting: encodings stay `PLAIN+RLE_DICTIONARY` (PLAIN data pages after the overflow are not
  listed separately), 5.144, `time_ns` 2.561 (delta 6.492).
So a fallback costs +6% (cumulative, here, at 64 KiB) with BSS and +32% with PLAIN, and the setting is worth having. Under the host
order the same forced fallback gives 2.951 (BSS fallback) against 3.120 (PLAIN fallback), 3.153 for the dictionary alone and 2.878 for BSS from the start.

### 3. The series table at the decided config (2 h, zstd 3)

Bytes a point of `series.parquet`: 0.179 (`m1-cumulative`, `m1-delta`, 2.58 MB) and 0.049 (`m1-cum15`, 0.70 MB), 4.6% and 1.3% of the total.
Largest columns (compressed bytes, `m1-cumulative`; the others are the same to 1%):
`series_id` 2,085,486 (81%, 16 random bytes a series row, not compressible), `attrs` 220,714, `resource` 212,719 (105,144 under the host order),
then every other column under 3 KB. On `m1-cum15`: `series_id` 525,408, `attrs` 65,546, `resource` 50,219.
