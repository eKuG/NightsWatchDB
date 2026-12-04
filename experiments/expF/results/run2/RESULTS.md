# Experiment F, run2: ClickHouse metrics baseline on the m1 data set, timed run

The timed run on an idle machine, on 2026-12-04: nothing else was running in Docker (`docker-ps-before.txt` is empty), ClickHouse 26.11.7.10 limited to 2 CPUs and 4 GB, Collector contrib 0.166.0 with the ClickHouse exporter, the exporter's own tables unchanged, fresh volumes. The data set and the generator flags are those of run1: `--no-content --traces 20000 --seed 1 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200`. The zstd references are not repeated: they are in `../run1/RESULTS.md`. Every latency, load rate, CPU and memory figure of run1 was taken on a busy machine and is superseded by this run.

## Counts against the generator

Equal on every check of `counts.tsv`: 14,434,560 metric rows (3,456,000 gauge, 10,944,000 sum, 34,560 histogram, none exponential or summary), 365,207 spans, 65,619 exemplars, 10,024 series, 0 rejected. The Collector accepted and sent 14,434,560 points, with none refused and none failed.

## Load, with the Collector in the path

| Item | Value |
|---|---|
| Points a second over the load | 246,366 (14,434,560 points, all in ClickHouse 58.59 s after the generator started; generator wall time 51.17 s) |
| ClickHouse CPU during the load | 88.51 s, 6.13 CPU seconds per million points |
| Collector CPU during the load | 70.04 s, 4.85 per million points |
| ClickHouse peak memory during the load | 3,649 MiB (3,826,601,984 bytes) |
| Collector peak memory | 2,138 MiB |
| ClickHouse peak memory since the restart, after the queries | 2,056 MiB |

## Storage after OPTIMIZE FINAL

Gauge 27,813,684 bytes, sum 82,237,978, histogram 1,565,773: 111,617,435 bytes, 7.73 bytes a point (run1: 111,530,553, also 7.73).

## Correctness

The same as run1, against the same independent reference. List, series, last value, quantile and exemplars are equal. The rate query differs in 120 of 2,280 cells from the reference that uses the true nanosecond times, because the tables hold whole seconds (`whole-second-effect.txt`); it is equal to the reference that uses whole seconds.

## Query latency

200 requests of each form after 20 warm-up, one at a time, over HTTP. The plain form is the one compared; the forms bounded by the primary key return identical results and are within noise. No errors.

| Query | p50 ms | p99 ms |
|---|---|---|
| List the metric names (reads all 14,434,560 rows) | 2,370.35 | 2,698.234 |
| Series of the token histogram | 7.505 | 9.247 |
| Last value | 21.112 | 28.154 |
| Rate by host | 23.327 | 24.528 |
| 0.99 quantile by model | 8.642 | 13.786 |
| Exemplars | 3.54 | 4.661 |

Primary-key forms, p50 ms: series 7.799, last 20.834, rate 24.616, quantile 8.816, exemplars 4.261. The list of names reads every row because the exporter's tables have no table of metric names. The full table, with p95 and the rows read, is printed by `summarize.py`.
