# Experiment F, run1: ClickHouse metrics baseline on the m1 data set

Official run on fresh volumes. ClickHouse 26.11.7.10 (2 CPUs, 4 GB), Collector contrib 0.166.0 with the ClickHouse exporter, the exporter's own tables unchanged.
Command flags for the generator: `--no-content --traces 20000 --seed 1 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200`.

The machine was busy (other builds ran alongside). Counts, storage and correctness are valid. Every latency, load rate, CPU and memory figure below is "not quotable (machine busy)".

## Counts against the generator

| Check | Generator or wire | ClickHouse | Verdict |
|---|---|---|---|
| metric rows (five tables) | 14,434,560 | 14,434,560 | equal |
| gauge + sum points | 14,400,000 | 14,400,000 | equal |
| histogram points | 34,560 | 34,560 | equal |
| exponential histogram points | 0 | 0 | equal |
| exemplars | 65,619 | 65,619 | equal |
| series | 10,024 | 10,024 | equal |
| spans | 365,207 | 365,207 | equal |
| rejected | 0 | 0 | equal |

Collector accepted = sent = rows; no refused, no failed sends. Per-metric counts (points, series, exemplars) match the decoded request stream for all six metrics (`counts-per-metric.tsv`).

Rows by table: gauge 3,456,000; sum 10,944,000; histogram 34,560; exponential histogram 0; summary 0.

## Storage after OPTIMIZE FINAL

| Table | Rows | Bytes on disk | Data | Skip indexes | Marks | Primary key in memory | B per point (disk) |
|---|---|---|---|---|---|---|---|
| otel_metrics_gauge | 3,456,000 | 27,861,966 | 27,759,740 | 6,854 | 84,865 | 8,824 | 8.06 |
| otel_metrics_sum | 10,944,000 | 82,102,814 | 81,878,848 | 17,120 | 215,669 | 25,598 | 7.50 |
| otel_metrics_histogram | 34,560 | 1,565,773 | 1,540,571 | 585 | 4,642 | 366 | 45.31 |
| all metric tables | 14,434,560 | 111,530,553 | 111,179,159 | 24,559 | 305,176 | 34,788 | 7.73 |

Before OPTIMIZE (after load and background merges): gauge 27,920,680 B in 8 parts, sum 82,217,943 B in 9 parts, histogram 1,601,088 B in 5 parts. The whole data directory (spans and system tables included) is 728,394,196 B. Per-index sizes are in `indices-after-optimize.jsonl`.

## zstd of the same request stream

Raw request stream with framing: 1,079,065,935 B.

| Form | Bytes | B per point |
|---|---|---|
| ClickHouse on disk | 111,530,553 | 7.73 |
| zstd level 3 | 100,397,045 | 6.96 |
| zstd level 19 | 72,786,893 | 5.04 |

## Findings

Whole-second timestamps. The exporter stores point, start and exemplar times as DateTime (whole seconds). All 14,434,560 point times and all 65,619 exemplar times carry a sub-second part. 1,153,440 distinct nanosecond times collapse to 80,641 distinct seconds, so 1,072,799 distinct values are lost. There are no same-second collisions within a series. Start times (201 distinct) are already whole seconds, nothing lost there. Flags are all zero, no exemplar filtered attributes, no integer above 2^53. Effect on answers (`whole-second-effect.txt`): kinds c, e and f are unchanged; kind d differs in 120 of 2,280 cells, because points just after a whole-second edge land in the earlier bucket.

Sort key. The key is `(ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)`. `cityHash64(Attributes)` is not a series key: 12 distinct values for 2,400 gauge series, 38 for 7,600 sum series (24 for 24 histogram series). Series identity needs the resource attributes and scope as well. The series hash over sorted maps equals the one over unsorted maps. The plain SQL and the primary-key-bounded SQL select identical granules for b, c, d, e and f, so the hour bounds add nothing here.

## Correctness against the independent request-stream reference

Ranges drawn with the benchmark contract (first draw), (from, to] semantics, region us-east-1 for kind d.

| Kind | Result |
|---|---|
| a list | equal, 6 metrics |
| b series | equal, 16 series |
| c last value / sum | equal, 60 cells |
| d rate by host | equal, 2,280 cells (38 hosts x 60) |
| e histogram quantile | equal, 480 cells (25 null) |
| f exemplars | equal, 80 of 80 |
| g exponential histogram quantile | not in this run (no exponential data in m1); proved only on the small `exp-mini` run |

Plain and primary-key forms return identical results for b to f.

## Load and latency (not quotable, machine busy)

| Item | Value |
|---|---|
| time to all points | not quotable (machine busy) |
| points per second | not quotable (machine busy) |
| ClickHouse and Collector CPU | not quotable (machine busy) |
| peak memory | not quotable (machine busy) |
| query p50, p95, p99, max for every kind | not quotable (machine busy) |

The timed run on an idle machine is in `../run2/RESULTS.md`. Raw figures are kept in `load.json` and `queries.jsonl` for the record only. Rows read by the last request: a 14,434,560; b 26,368; c 73,131; d 132,321; e 16,384; f 8,192 (counts, not timings).
