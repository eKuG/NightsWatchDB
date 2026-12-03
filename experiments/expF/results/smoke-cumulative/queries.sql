-- a_list
SELECT MetricName AS name, kind, temporality, monotonic, MetricUnit AS unit, count() AS points, uniqExact(sid) AS series
FROM (
SELECT MetricName, MetricUnit, 'gauge' AS kind, '' AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_gauge WHERE TimeUnix >= toDateTime(1767225600) AND TimeUnix < toDateTime(1796316261)
UNION ALL
SELECT MetricName, MetricUnit, 'sum' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, if(IsMonotonic, 'true', 'false') AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_sum WHERE TimeUnix >= toDateTime(1767225600) AND TimeUnix < toDateTime(1796316261)
UNION ALL
SELECT MetricName, MetricUnit, 'histogram' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_histogram WHERE TimeUnix >= toDateTime(1767225600) AND TimeUnix < toDateTime(1796316261)
UNION ALL
SELECT MetricName, MetricUnit, 'exponential_histogram' AS kind, if(AggregationTemporality = 1, 'delta', 'cumulative') AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_exponential_histogram WHERE TimeUnix >= toDateTime(1767225600) AND TimeUnix < toDateTime(1796316261)
UNION ALL
SELECT MetricName, MetricUnit, 'summary' AS kind, '' AS temporality, '' AS monotonic, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid FROM otel.otel_metrics_summary WHERE TimeUnix >= toDateTime(1767225600) AND TimeUnix < toDateTime(1796316261)
)
GROUP BY name, kind, temporality, monotonic, unit
ORDER BY name, kind, temporality, monotonic, unit
LIMIT 100;

-- b_series_plain
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = 'gen_ai.client.token.usage' AND TimeUnix >= toDateTime(1767229141) AND TimeUnix < toDateTime(1767232741)
GROUP BY id ORDER BY id LIMIT 100;

-- b_series_pk
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = 'gen_ai.client.token.usage' AND TimeUnix >= toDateTime(1767229141) AND TimeUnix < toDateTime(1767232741) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229141)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232741 - 1))
GROUP BY id ORDER BY id LIMIT 100;

-- c_last_plain
SELECT bucket, sum(v) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767229141, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND TimeUnix >= toDateTime(1767229141) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket;

-- c_last_pk
SELECT bucket, sum(v) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767229141, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND TimeUnix >= toDateTime(1767229141) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229141)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232741 - 1))
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket;

-- d_rate_plain
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767229141, 60) AS bucket, t,
    multiIf(rn = 1, if(st != 0 AND st >= 1767229081, Value, 0),
            (st != 0 AND st != pst) OR Value < pv, Value,
            Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, toUnixTimestamp(StartTimeUnix) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv, lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND TimeUnix >= toDateTime(1767229081) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0
    WINDOW w AS (PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t >= 1767229141 GROUP BY host, bucket ORDER BY host, bucket;

-- d_rate_pk
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767229141, 60) AS bucket, t,
    multiIf(rn = 1, if(st != 0 AND st >= 1767229081, Value, 0),
            (st != 0 AND st != pst) OR Value < pv, Value,
            Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, toUnixTimestamp(StartTimeUnix) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv, lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND TimeUnix >= toDateTime(1767229081) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229081)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232741 - 1))
    WINDOW w AS (PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t >= 1767229141 GROUP BY host, bucket ORDER BY host, bucket;

-- e_quantile_plain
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
  SELECT model, intDiv(t - 1767229141, 60) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(st != 0 AND st >= 1767229081, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            (st != 0 AND st != pst) OR cnt < pcnt OR ExplicitBounds != pb, arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, toUnixTimestamp(StartTimeUnix) AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt,
      lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = 'gen_ai.client.operation.duration' AND TimeUnix >= toDateTime(1767229081) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0
    WINDOW w AS (PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  ) WHERE t >= 1767229141
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket;

-- e_quantile_pk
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
  SELECT model, intDiv(t - 1767229141, 60) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(st != 0 AND st >= 1767229081, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            (st != 0 AND st != pst) OR cnt < pcnt OR ExplicitBounds != pb, arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, toUnixTimestamp(StartTimeUnix) AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt,
      lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = 'gen_ai.client.operation.duration' AND TimeUnix >= toDateTime(1767229081) AND TimeUnix < toDateTime(1767232741) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229081)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232741 - 1))
    WINDOW w AS (PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  ) WHERE t >= 1767229141
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket;

-- f_exemplars_plain
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs
WHERE MetricName = 'gen_ai.client.operation.duration' AND TimeUnix >= toDateTime(1767232441) AND TimeUnix < toDateTime(1767232741)
ORDER BY series, point_time, time, trace_id LIMIT 100;

-- f_exemplars_pk
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs
WHERE MetricName = 'gen_ai.client.operation.duration' AND TimeUnix >= toDateTime(1767232441) AND TimeUnix < toDateTime(1767232741) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767232441)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232741 - 1))
ORDER BY series, point_time, time, trace_id LIMIT 100;

