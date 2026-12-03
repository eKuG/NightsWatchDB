#!/bin/sh
# Sourced after queries.sh by official-m1.sh (uses its helpers and variables).
#
# g. the 0.99 quantile of the duration metric when it is an exponential histogram, by model over 1 h at 60 s.
# Same chain rules as e (chains per series and start; a point is a reset when its Count fell, its ZeroCount fell, any
# positive bucket fell, or its Scale changed; the first point of a chain is a baseline unless its time is after from,
# 0 < start < time and start >= from - max(step, 600 s)). The API resets on a scale rise only and brings a lower predecessor scale
# down; here any scale change is a reset, so a scale fall is not handled as the API does. ZeroThreshold is not stored by
# the exporter, so a change of it cannot be seen. The range is (from, to] and the buckets (from + i*step, ...]. The positive buckets of a point start at its own
# PositiveOffset, so the predecessor's counts are looked up by absolute bucket index (index = offset + position).
# The zero bucket is one more position, below all others (index -2147483648). The increases of all points of a
# (model, bucket) are added per absolute index (ARRAY JOIN, then GROUP BY), the rank is q x total, and the first
# position with a count above 0 whose running total reaches the rank is taken: the zero bucket gives 0, bucket i
# (b^i, b^(i+1)], b = 2^(2^-scale), gives 2^((i + frac) * 2^-scale), the log-scale interpolation of the design.
# Not expressed: negative buckets (the data has none; a cell with negative counts is not detected), and points of
# one cell with different scales (the cell is NULL; the design brings them to the smallest scale first).
q_g_exp_quantile() { # $1: plain|pk
  LB=$((STEP > 600 ? STEP : 600)); RF=$((E_F - LB)); G=$(grp "$MODELK")
  W="(PARTITION BY sid, $CST ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
  if [ "$TEMP" = delta ]; then
    INNER="SELECT $G AS model, $(bkt "$TS" $E_F) AS bucket, Scale AS sc,
    arrayConcat([-2147483648], arrayMap(j -> PositiveOffset + j - 1, arrayEnumerate(PositiveBucketCounts))) AS idxs,
    arrayConcat([toInt64(ZeroCount)], arrayMap(x -> toInt64(x), PositiveBucketCounts)) AS cs
  FROM otel.otel_metrics_exponential_histogram
  WHERE MetricName = '$DUR' AND MetricUnit = 's' AND AggregationTemporality = $TEMP_CODE AND $(rng $E_F $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $E_F $E_T)"
  else
    INNER="SELECT model, $(bkt t $E_F) AS bucket, sc,
    arrayConcat([-2147483648], arrayMap(j -> po + j - 1, arrayEnumerate(pb))) AS idxs,
    arrayConcat([zinc], incpos) AS cs
  FROM (
    SELECT model, t, st, reset, rn, sc, po, pb, zc, ppb, ppo, pzc,
      multiIf(rn = 1, if(t > $E_F AND st > 0 AND st < t AND st >= $RF, toInt64(zc), 0), reset, toInt64(zc), toInt64(zc) - toInt64(pzc)) AS zinc,
      multiIf(rn = 1, if(t > $E_F AND st > 0 AND st < t AND st >= $RF, arrayMap(x -> toInt64(x), pb), arrayMap(x -> toInt64(0), pb)),
              reset, arrayMap(x -> toInt64(x), pb),
              arrayMap(j -> toInt64(pb[j]) - if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb))) AS incpos
    FROM (
      SELECT $G AS model, $SID AS sid, $TS AS t, $CST AS st, Scale AS sc, ZeroCount AS zc, PositiveOffset AS po,
        PositiveBucketCounts AS pb, Count AS cnt,
        row_number() OVER w AS rn, lagInFrame(PositiveBucketCounts) OVER w AS ppb, lagInFrame(PositiveOffset) OVER w AS ppo,
        lagInFrame(ZeroCount) OVER w AS pzc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(Scale) OVER w AS psc,
        lagInFrame(Scale) OVER w AS psc2,
        cnt < pcnt OR zc < pzc OR sc != psc OR arrayExists(j -> toInt64(pb[j]) < if(po + j - ppo >= 1 AND po + j - ppo <= length(ppb), toInt64(ppb[po + j - ppo]), 0), arrayEnumerate(pb)) AS reset
      FROM otel.otel_metrics_exponential_histogram
      WHERE MetricName = '$DUR' AND MetricUnit = 's' AND AggregationTemporality = $TEMP_CODE AND $(rng $RF $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $RF $E_T)
      WINDOW w AS $W
    )
  ) WHERE t > $E_F"
  fi
  cat <<SQL
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    idxs[i] = -2147483648, 0.0,
    exp2((idxs[i] + (rank - (cum[i] - cs[i])) / cs[i]) * exp2(-toFloat64(sc)))) AS v
FROM (
  SELECT model, bucket, nb, sc, idxs, cs, cum, total, $Q * total AS rank, arrayFirstIndex((c, x) -> x > 0 AND c >= $Q * total, cum, cs) AS i
  FROM (
    SELECT model, bucket, if(min(scmin) = max(scmax), 1, 2) AS nb, min(scmin) AS sc,
      arrayMap(x -> x.1, arraySort(x -> x.1, groupArray((idx, c)))) AS idxs,
      arrayMap(x -> x.2, arraySort(x -> x.1, groupArray((idx, c)))) AS cs, arrayCumSum(cs) AS cum, arraySum(cs) AS total
    FROM (
      SELECT model, bucket, idx, sum(c) AS c, min(sc) AS scmin, max(sc) AS scmax
      FROM ( $INNER ) ARRAY JOIN idxs AS idx, cs AS c
      GROUP BY model, bucket, idx
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
SQL
}
