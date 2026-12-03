The six metric queries of querybench -metrics, as prose, so that another system can run the equivalent. They are the contract for a comparison.

DATA

tracegen --no-content --traces 20000 --seed 1 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200

Let T0 be the start of the data (the generator's --start). Every host and the GenAI resource export every 60 s from T0 to T0 + 24 h, each with its own phase inside the minute. Times are Unix nanoseconds. All sums are cumulative and monotonic; histograms are cumulative with explicit bounds.

Every range below is half open at the start: a point with time t is in the range (from, to] when from < t <= to. A bucket i of a query with step s is (from + i*s, from + (i+1)*s].

RANGES

A "random hour" is [T0 + 60 s * k, T0 + 60 s * k + 1 h] with k drawn uniformly from the whole numbers 0 to 1380, and a "random 5 minutes" is the same with 5 min and k from 0 to 1435. querybench draws k with a seeded generator, one per request; a comparison should draw k the same way for both systems or use the same list of k. Every random range is inside the 24 hours of data.

1. list
Question: which metric streams have a point in the whole window (T0, T0 + 25 h]?
Rows: one per stream (metric name, kind, unit, temporality and monotonic where they apply). Same metric name with different kind or unit is a different stream. The data has six names: gen_ai.client.token.usage, gen_ai.client.operation.duration, system.cpu.time, system.memory.usage, system.network.io, system.filesystem.usage. Limit 1000 names.

2. series
Question: the series of the stream gen_ai.client.token.usage (histogram, unit {token}, cumulative) that have a point in (T0, T0 + 25 h].
Rows: one per series, with its id, resource attributes and point attributes. A series is one distinct combination of resource, scope and the point attributes gen_ai.operation.name, gen_ai.request.model, gen_ai.response.model and gen_ai.token.type (input or output): twice the number of models. Limit 1000.

3. last
Metric: system.memory.usage, gauge, unit By, int values.
Range: a random hour. Step 60 s, so 60 buckets.
Function: last. For each series, the latest point in the bucket (flagged points have no value); the cell is the sum of these values over all series. One group, no filter, no grouping.
Rows: one group with 60 values. There are 800 series (200 hosts, four states: used, free, cached, buffered), each with exactly one point a minute, so a bucket holds 800 values summed. The result is the total over hosts and states, not a per-host figure.

4. rate
Metric: system.network.io, sum, cumulative, monotonic, unit By.
Range: a random hour. Step 60 s, 60 buckets.
Filter: resource attribute cloud.region = us-east-1 (38 hosts of the 200 for data seed 1; more than 100 hosts would be over the group limit of the API).
Grouping: by resource attribute host.name. Each host has six series (devices eth0, eth1, lo times directions receive, transmit).
Function: rate. For each series, take the points of the bucket; each point adds its increase over its predecessor (the previous point of the same series by time, which may lie in the previous bucket, and is read from the larger of one step and 10 minutes before the range start for bucket 0). A counter that goes down is a reset: the point then adds its own value. The first point of a series ever read adds nothing. The cell is the sum of the increases of all series of the group divided by the step in seconds (60), in bytes a second.
Rows: one group per host (38), each with 60 values; groups ordered by host.name.

5. quantile
Metric: gen_ai.client.operation.duration, histogram, cumulative, unit s, explicit bounds 0.01, 0.02, 0.04 ... 81.92.
Range: a random hour. Step 60 s, 60 buckets.
Grouping: by point attribute gen_ai.request.model. No filter.
Function: quantile 0.99. For each series and bucket, the bucket counts are the increase of each bucket count over the predecessor point (reset: the point's own counts; first point ever read adds nothing). The counts are summed over the series of the group. The value is the 0.99 quantile by rank in the summed counts, with linear interpolation inside the bucket that holds the rank, as in the usual Prometheus histogram_quantile. A cell with no point is null; a cell with points but no observations is NaN.
Rows: one group per request model (at most 8), each with 60 values.

6. exemplars
Metric: gen_ai.client.operation.duration (same stream as 5).
Range: a random 5 minutes.
Question: the exemplars of the points with time in (from, to], any series.
Rows: one per exemplar, ordered by series id, then point time, then stored order, at most 100. Fields: series, point time, exemplar time, value, trace id (32 hex), span id (16 hex), attributes. Each point has up to two exemplars (the first value of its interval and the largest of the later ones).

CHECKS THE BENCHMARK MAKES ON A REPLY

Query kinds (3 to 5): the right number of buckets (60), at most 100 groups, at least one cell that holds a number (`null` and `"NaN"` do not count). Kind 1 and 2: at least one row. Kind 6: at least one exemplar, each with series, point time, time and attributes. A system that answers with fewer rows than these has not run the query.
