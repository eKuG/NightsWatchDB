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

-- c_last_plain (the first of 23 queries, k = 57)
SELECT bucket, sumIf(v, ok) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767229020 - 1, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v, argMax(bitAnd(Flags, 1) = 0, TimeUnix) AS ok
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND MetricUnit = 'By' AND TimeUnix > toDateTime(1767229020) AND TimeUnix <= toDateTime(1767232620)
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
;

-- d_rate_plain (the first of 23 queries, k = 60)
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767229200 - 1, 60) AS bucket, t,
    multiIf(rn = 1, if(t > 1767229200 AND st > 0 AND st < t AND st >= 1767229140, Value, 0), Value < pv, Value, Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767229140) AND TimeUnix <= toDateTime(1767232800) AND bitAnd(Flags, 1) = 0 AND isFinite(Value)
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t > 1767229200 GROUP BY host, bucket ORDER BY host, bucket
;

-- e_quantile_plain (the first of 23 queries, k = 33)
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    idxs[i] = -2147483648, 0.0,
    exp2((idxs[i] + (rank - (cum[i] - cs[i])) / cs[i]) * exp2(-toFloat64(sc)))) AS v
FROM (
  SELECT model, bucket, nb, sc, idxs, cs, cum, total, 0.99 * total AS rank, arrayFirstIndex((c, x) -> x > 0 AND c >= 0.99 * total, cum, cs) AS i
  FROM (
    SELECT model, bucket, if(min(scmin) = max(scmax), 1, 2) AS nb, min(scmin) AS sc,
      arrayMap(x -> x.1, arraySort(x -> x.1, groupArray((idx, c)))) AS idxs,
      arrayMap(x -> x.2, arraySort(x -> x.1, groupArray((idx, c)))) AS cs, arrayCumSum(cs) AS cum, arraySum(cs) AS total
    FROM (
      SELECT model, bucket, idx, sum(c) AS c, min(sc) AS scmin, max(sc) AS scmax
      FROM ( SELECT model, intDiv(t - 1767227580 - 1, 60) AS bucket, sc,
    arrayConcat([-2147483648], arrayMap(j -> po + j - 1, arrayEnumerate(pb))) AS idxs,
    arrayConcat([zinc], incpos) AS cs
  FROM (
    SELECT model, t, st, reset, rn, sc, po, pb, zc, ppb, ppo, pzc,
      multiIf(rn = 1, if(t > 1767227580 AND st > 0 AND st < t AND st >= 1767227520, toInt64(zc), 0), reset, toInt64(zc), toInt64(zc) - toInt64(pzc)) AS zinc,
      multiIf(rn = 1, if(t > 1767227580 AND st > 0 AND st < t AND st >= 1767227520, arrayMap(x -> toInt64(x), pb), arrayMap(x -> toInt64(0), pb)),
              reset, arrayMap(x -> toInt64(x), pb),
              arrayMap(j -> toInt64(pb[j]) - if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb))) AS incpos
    FROM (
      SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Scale AS sc, ZeroCount AS zc, PositiveOffset AS po,
        PositiveBucketCounts AS pb, Count AS cnt,
        row_number() OVER w AS rn, lagInFrame(PositiveBucketCounts) OVER w AS ppb, lagInFrame(PositiveOffset) OVER w AS ppo,
        lagInFrame(ZeroCount) OVER w AS pzc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(Scale) OVER w AS psc,
        lagInFrame(Scale) OVER w AS psc2,
        cnt < pcnt OR zc < pzc OR sc != psc OR arrayExists(j -> toInt64(pb[j]) < if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb)) AS reset
      FROM otel.otel_metrics_exponential_histogram
      WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767227520) AND TimeUnix <= toDateTime(1767231180) AND bitAnd(Flags, 1) = 0
      WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    )
  ) WHERE t > 1767227580 ) ARRAY JOIN idxs AS idx, cs AS c
      GROUP BY model, bucket, idx
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
;

-- f_exemplars_plain (the first of 23 queries, k = 27)
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_exponential_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs, arrayEnumerate(Exemplars.TraceId) AS ord
WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767227220) AND TimeUnix <= toDateTime(1767227520) AND bitAnd(Flags, 1) = 0
ORDER BY series, point_time, ord LIMIT 100
;

-- c_last_pk (the first of 23 queries, k = 57)
SELECT bucket, sumIf(v, ok) AS v FROM (
  SELECT intDiv(toUnixTimestamp(TimeUnix) - 1767229020 - 1, 60) AS bucket, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, argMax(Value, TimeUnix) AS v, argMax(bitAnd(Flags, 1) = 0, TimeUnix) AS ok
  FROM otel.otel_metrics_gauge
  WHERE MetricName = 'system.memory.usage' AND MetricUnit = 'By' AND TimeUnix > toDateTime(1767229020) AND TimeUnix <= toDateTime(1767232620) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229020)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232620))
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
;

-- d_rate_pk (the first of 23 queries, k = 60)
SELECT host, bucket, sum(inc) / 60 AS v FROM (
  SELECT host, intDiv(t - 1767229200 - 1, 60) AS bucket, t,
    multiIf(rn = 1, if(t > 1767229200 AND st > 0 AND st < t AND st >= 1767229140, Value, 0), Value < pv, Value, Value - pv) AS inc
  FROM (
    SELECT if(mapContains(Attributes, 'host.name'), Attributes['host.name'], if(mapContains(ResourceAttributes, 'host.name'), ResourceAttributes['host.name'], NULL)) AS host, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv
    FROM otel.otel_metrics_sum
    WHERE MetricName = 'system.network.io' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767229140) AND TimeUnix <= toDateTime(1767232800) AND bitAnd(Flags, 1) = 0 AND isFinite(Value) AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767229140)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767232800))
    WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  )
) WHERE t > 1767229200 GROUP BY host, bucket ORDER BY host, bucket
;

-- e_quantile_pk (the first of 23 queries, k = 33)
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    idxs[i] = -2147483648, 0.0,
    exp2((idxs[i] + (rank - (cum[i] - cs[i])) / cs[i]) * exp2(-toFloat64(sc)))) AS v
FROM (
  SELECT model, bucket, nb, sc, idxs, cs, cum, total, 0.99 * total AS rank, arrayFirstIndex((c, x) -> x > 0 AND c >= 0.99 * total, cum, cs) AS i
  FROM (
    SELECT model, bucket, if(min(scmin) = max(scmax), 1, 2) AS nb, min(scmin) AS sc,
      arrayMap(x -> x.1, arraySort(x -> x.1, groupArray((idx, c)))) AS idxs,
      arrayMap(x -> x.2, arraySort(x -> x.1, groupArray((idx, c)))) AS cs, arrayCumSum(cs) AS cum, arraySum(cs) AS total
    FROM (
      SELECT model, bucket, idx, sum(c) AS c, min(sc) AS scmin, max(sc) AS scmax
      FROM ( SELECT model, intDiv(t - 1767227580 - 1, 60) AS bucket, sc,
    arrayConcat([-2147483648], arrayMap(j -> po + j - 1, arrayEnumerate(pb))) AS idxs,
    arrayConcat([zinc], incpos) AS cs
  FROM (
    SELECT model, t, st, reset, rn, sc, po, pb, zc, ppb, ppo, pzc,
      multiIf(rn = 1, if(t > 1767227580 AND st > 0 AND st < t AND st >= 1767227520, toInt64(zc), 0), reset, toInt64(zc), toInt64(zc) - toInt64(pzc)) AS zinc,
      multiIf(rn = 1, if(t > 1767227580 AND st > 0 AND st < t AND st >= 1767227520, arrayMap(x -> toInt64(x), pb), arrayMap(x -> toInt64(0), pb)),
              reset, arrayMap(x -> toInt64(x), pb),
              arrayMap(j -> toInt64(pb[j]) - if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb))) AS incpos
    FROM (
      SELECT if(mapContains(Attributes, 'gen_ai.request.model'), Attributes['gen_ai.request.model'], if(mapContains(ResourceAttributes, 'gen_ai.request.model'), ResourceAttributes['gen_ai.request.model'], NULL)) AS model, cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS sid, toUnixTimestamp(TimeUnix) AS t, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) AS st, Scale AS sc, ZeroCount AS zc, PositiveOffset AS po,
        PositiveBucketCounts AS pb, Count AS cnt,
        row_number() OVER w AS rn, lagInFrame(PositiveBucketCounts) OVER w AS ppb, lagInFrame(PositiveOffset) OVER w AS ppo,
        lagInFrame(ZeroCount) OVER w AS pzc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(Scale) OVER w AS psc,
        lagInFrame(Scale) OVER w AS psc2,
        cnt < pcnt OR zc < pzc OR sc != psc OR arrayExists(j -> toInt64(pb[j]) < if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb)) AS reset
      FROM otel.otel_metrics_exponential_histogram
      WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767227520) AND TimeUnix <= toDateTime(1767231180) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767227520)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767231180))
      WINDOW w AS (PARTITION BY sid, if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix)) ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    )
  ) WHERE t > 1767227580 ) ARRAY JOIN idxs AS idx, cs AS c
      GROUP BY model, bucket, idx
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
;

-- f_exemplars_pk (the first of 23 queries, k = 27)
SELECT cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes)) AS series, toUnixTimestamp(TimeUnix) AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_exponential_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs, arrayEnumerate(Exemplars.TraceId) AS ord
WHERE MetricName = 'gen_ai.client.operation.duration' AND MetricUnit = 's' AND AggregationTemporality = 2 AND TimeUnix > toDateTime(1767227220) AND TimeUnix <= toDateTime(1767227520) AND bitAnd(Flags, 1) = 0 AND toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime(1767227220)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime(1767227520))
ORDER BY series, point_time, ord LIMIT 100
;

