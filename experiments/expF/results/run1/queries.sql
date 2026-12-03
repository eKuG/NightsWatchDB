-- a_list
SELECT MetricName AS name, kind, temporality, monotonic, MetricUnit AS unit, count() AS points, uniqExact(sid) AS series
FROM (
SELECT MetricName, MetricUnit, 'gauge' AS kind, '' AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_gauge WHERE TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
UNION ALL
SELECT MetricName, MetricUnit, 'sum' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, if(IsMonotonic, 'true', 'false') AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_sum WHERE TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
UNION ALL
SELECT MetricName, MetricUnit, 'histogram' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_histogram WHERE TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
UNION ALL
SELECT MetricName, MetricUnit, 'exponential_histogram' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_exponential_histogram WHERE TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
UNION ALL
SELECT MetricName, MetricUnit, 'summary' AS kind, '' AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_summary WHERE TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
)
GROUP BY name, kind, temporality, monotonic, unit
ORDER BY name, kind, temporality, monotonic, unit
LIMIT 1000;

-- b_series_plain
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = 'gen_ai.client.token.usage' AND MetricUnit = '{token}' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600)
GROUP BY id ORDER BY id LIMIT 1000;

-- b_series_pk
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = 'gen_ai.client.token.usage' AND MetricUnit = '{token}' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767225600) AND TimeUnix <= toDateTime(1767315600) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767225600)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767315600))
GROUP BY id ORDER BY id LIMIT 1000;

-- c_last_plain (the first of 220 queries, k = 926)
SELECT bucket, sumIf(v, ok) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767281160 - 1, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v, argMax(bitAnd(Flags, 1) = 0, TimeUnix) AS ok
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND MetricUnit = 'By' AND TimeUnix > toDateTime(1767281160) AND TimeUnix <= toDateTime(1767284760)
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
;

-- d_rate_plain (the first of 220 queries, k = 971)
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767283860 - 1, 60) AS bucket, t,
    multiIf(rn = 1, if(t > 1767283860 AND st > 0 AND st < t AND st >= 1767283800, Value, 0), Value < pv, Value, Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = 2 AND ResourceAttributes['cloud.region'] = 'us-east-1' AND TimeUnix > toDateTime(1767283800) AND TimeUnix <= toDateTime(1767287460) AND bitAnd(Flags, 1) = 0 AND isFinite(Value)
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t > 1767283860 GROUP BY host, bucket ORDER BY host, bucket
;

-- e_quantile_plain (the first of 220 queries, k = 530)
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    i > length(bounds), bounds[length(bounds)],
    i = 1, if(bounds[1] > 0, bounds[1] * rank / cnts[1], bounds[1]),
    bounds[i - 1] + (bounds[i] - bounds[i - 1]) * (rank - cum[i - 1]) / cnts[i]) AS v
FROM (
  SELECT model, bucket, nb, bounds, cnts, cum, total, 0.99 * total AS rank,
    arrayFirstIndex((c, x) -> x > 0 AND c >= 0.99 * total, cum, cnts) AS i
  FROM (
    SELECT model, bucket, uniqExact(ExplicitBounds) AS nb, any(ExplicitBounds) AS bounds, sumForEach(inc) AS cnts,
      arrayCumSum(cnts) AS cum, arraySum(cnts) AS total
    FROM (
  SELECT model, intDiv(t - 1767257400 - 1, 60) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(t > 1767257400 AND st > 0 AND st < t AND st >= 1767257340, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            cnt < pcnt OR ExplicitBounds != pb OR arrayExists(i -> BucketCounts[i] < pc[i], arrayEnumerate(BucketCounts)), arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767257340) AND TimeUnix <= toDateTime(1767261000) AND bitAnd(Flags, 1) = 0
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  ) WHERE t > 1767257400
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
;

-- f_exemplars_plain (the first of 220 queries, k = 218)
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs, arrayEnumerate(Exemplars.TraceId) AS ord
WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767238680) AND TimeUnix <= toDateTime(1767238980) AND bitAnd(Flags, 1) = 0
ORDER BY series, point_time, ord LIMIT 100
;

-- c_last_pk (the first of 220 queries, k = 926)
SELECT bucket, sumIf(v, ok) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767281160 - 1, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v, argMax(bitAnd(Flags, 1) = 0, TimeUnix) AS ok
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND MetricUnit = 'By' AND TimeUnix > toDateTime(1767281160) AND TimeUnix <= toDateTime(1767284760) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767281160)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767284760))
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
;

-- d_rate_pk (the first of 220 queries, k = 971)
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767283860 - 1, 60) AS bucket, t,
    multiIf(rn = 1, if(t > 1767283860 AND st > 0 AND st < t AND st >= 1767283800, Value, 0), Value < pv, Value, Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = 2 AND ResourceAttributes['cloud.region'] = 'us-east-1' AND TimeUnix > toDateTime(1767283800) AND TimeUnix <= toDateTime(1767287460) AND bitAnd(Flags, 1) = 0 AND isFinite(Value) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767283800)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767287460))
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t > 1767283860 GROUP BY host, bucket ORDER BY host, bucket
;

-- e_quantile_pk (the first of 220 queries, k = 530)
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    i > length(bounds), bounds[length(bounds)],
    i = 1, if(bounds[1] > 0, bounds[1] * rank / cnts[1], bounds[1]),
    bounds[i - 1] + (bounds[i] - bounds[i - 1]) * (rank - cum[i - 1]) / cnts[i]) AS v
FROM (
  SELECT model, bucket, nb, bounds, cnts, cum, total, 0.99 * total AS rank,
    arrayFirstIndex((c, x) -> x > 0 AND c >= 0.99 * total, cum, cnts) AS i
  FROM (
    SELECT model, bucket, uniqExact(ExplicitBounds) AS nb, any(ExplicitBounds) AS bounds, sumForEach(inc) AS cnts,
      arrayCumSum(cnts) AS cum, arraySum(cnts) AS total
    FROM (
  SELECT model, intDiv(t - 1767257400 - 1, 60) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(t > 1767257400 AND st > 0 AND st < t AND st >= 1767257340, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            cnt < pcnt OR ExplicitBounds != pb OR arrayExists(i -> BucketCounts[i] < pc[i], arrayEnumerate(BucketCounts)), arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767257340) AND TimeUnix <= toDateTime(1767261000) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767257340)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767261000))
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  ) WHERE t > 1767257400
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
;

-- f_exemplars_pk (the first of 220 queries, k = 218)
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs, arrayEnumerate(Exemplars.TraceId) AS ord
WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767238680) AND TimeUnix <= toDateTime(1767238980) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767238680)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767238980))
ORDER BY series, point_time, ord LIMIT 100
;

