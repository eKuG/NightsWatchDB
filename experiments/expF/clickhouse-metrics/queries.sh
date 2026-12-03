#!/bin/sh
# The six metric query kinds as ClickHouse SQL over the exporter's own tables. Sourced by official-m1.sh.
# Each function prints one query. The meaning is that of the metrics read API (cp9-read-api.md, rules R1 to R29: buckets
# (from + i*step, from + (i+1)*step], cumulative chains per (series, start), one reset test per point); where the SQL
# cannot mean the same, the note above the function says how it differs. Times are whole seconds (the exporter's columns
# are DateTime), so a point is placed by the second that its time falls in: the read range, the buckets and the baselines
# of the API are applied to those seconds.
#
# Variables (set by the caller): GAUGE COUNTER TOKEN DUR (metric names), HOSTK MODELK (attribute keys), TEMP
# (cumulative|delta), STEP (seconds, 60), Q (0.99), LIM (100), and from/to pairs A_F A_T, B_F B_T, C_F C_T, D_F D_T,
# E_F E_T, X_F X_T (unix seconds, from exclusive, to inclusive: the range is (from, to]).
#
# Series identity: the API hashes resource, scope and point attributes. Here: cityHash64 of the sorted resource
# attribute map, the scope name and the sorted point attribute map. The maps are sorted first because the exporter
# writes a Go map, so the order of keys inside a stored map is not stable and the same series would hash two ways.
# (Scope version and scope attributes are left out.)
SID='cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes))'
TS='toUnixTimestamp(TimeUnix)'
# the key of a group: point attributes first, then resource attributes, else NULL (R23)
grp() { echo "if(mapContains(Attributes, '$1'), Attributes['$1'], if(mapContains(ResourceAttributes, '$1'), ResourceAttributes['$1'], NULL))"; }
# the table's sort key is (ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix). A bound on
# TimeUnix alone cannot use the third key column; the same bound written on toStartOfHour(TimeUnix) can.
hp() { echo "toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime($1)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime($2))"; }
# the primary-key bounds, only for the pk form (never fails, scripts run under set -e)
pkb() { if [ "$1" = pk ]; then echo " AND $(hp $2 $3)"; fi; }
rng() { echo "TimeUnix > toDateTime($1) AND TimeUnix <= toDateTime($2)"; }
# the host filter of kind d: a resource attribute (empty REGION: no filter)
regf() { if [ -n "$REGION" ]; then echo " AND ResourceAttributes['cloud.region'] = '$REGION'"; fi; }
# the bucket of a time in seconds: (from + i*step, from + (i+1)*step] is i = (t - from - 1) div step
bkt() { echo "intDiv($1 - $2 - 1, $STEP)"; }
# the chain of a point: its start, or 0 when the start is 0 or after the point's time (R21)
CST='if(toUnixTimestamp(StartTimeUnix) > toUnixTimestamp(TimeUnix), 0, toUnixTimestamp(StartTimeUnix))'

# a. list the metrics in a time range, with kind, temporality, monotonic, unit, points and series.
# Differs: `series` is the exact number of distinct series in the whole range (the API's series_max is the most in one
# part), and `points` counts the rows in (from, to] (the API counts whole parts). Ordered as the API; no paging by
# `after`; LIMIT counts rows, not names. The sort key cannot help: no leading column is bound. Only the daily partition
# prunes. One form.
q_a_list() {
  one() { # table, kind, temporality expr, monotonic expr
    echo "SELECT MetricName, MetricUnit, '$2' AS kind, $3 AS temporality, $4 AS monotonic, $SID AS sid FROM otel.$1 WHERE $(rng $A_F $A_T)"
  }
  cat <<SQL
SELECT MetricName AS name, kind, temporality, monotonic, MetricUnit AS unit, count() AS points, uniqExact(sid) AS series
FROM (
$(one otel_metrics_gauge gauge "''" "''")
UNION ALL
$(one otel_metrics_sum sum "if(AggregationTemporality = 1, 'delta', 'cumulative')" "if(IsMonotonic, 'true', 'false')")
UNION ALL
$(one otel_metrics_histogram histogram "if(AggregationTemporality = 1, 'delta', 'cumulative')" "''")
UNION ALL
$(one otel_metrics_exponential_histogram exponential_histogram "if(AggregationTemporality = 1, 'delta', 'cumulative')" "''")
UNION ALL
$(one otel_metrics_summary summary "''" "''")
)
GROUP BY name, kind, temporality, monotonic, unit
ORDER BY name, kind, temporality, monotonic, unit
LIMIT $LIMA
SQL
}

# b. the series of the token-usage histogram: id, resource, scope name, attributes, by id ascending, 100 of them.
# Differs: the id is a 64-bit hash, not the API's 128-bit id (so the order differs); no `after` cursor; `scope` is the
# name only; the series are those with a point in (from, to] (the API lists whole parts). Forms: plain, and with the
# hour bounds that the sort key can use.
q_b_series() { # $1: plain|pk
  cat <<SQL
SELECT $SID AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = '$TOKEN' AND MetricUnit = '{token}' AND AggregationTemporality = $TEMP_CODE AND $(rng $B_F $B_T)$(pkb "$1" $B_F $B_T)
GROUP BY id ORDER BY id LIMIT $LIMA
SQL
}

# c. `last` of a gauge over 1 h at a 60 s step (R10): per series its latest point in each bucket, summed over all series.
# A series whose latest point in the bucket is flagged (no recorded value, bit 1 of Flags) adds nothing. Differs: buckets
# with no point are absent (the API gives null); two points of one series in the same second: argMax picks one (the API
# de-duplicates by (series, time) and keeps the first copy).
q_c_last() { # $1: plain|pk
  cat <<SQL
SELECT bucket, sumIf(v, ok) AS v FROM (
  SELECT $(bkt "$TS" $C_F) AS bucket, $SID AS sid, argMax(Value, TimeUnix) AS v, argMax(bitAnd(Flags, 1) = 0, TimeUnix) AS ok
  FROM otel.otel_metrics_gauge
  WHERE MetricName = '$GAUGE' AND MetricUnit = 'By' AND $(rng $C_F $C_T)$(pkb "$1" $C_F $C_T)
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
SQL
}

# d. `rate` of a counter by host over 1 h at 60 s (R13, R14, R20 to R22): the increase of the bucket / bucket width.
# Cumulative: chains of one series and one start (a start of 0 or after the time is 0); inside a chain, p adds p.value
# if p.value < r.value (a reset) else p.value - r.value; the first point of a chain adds itself only if its time is after
# from, 0 < start < time and start >= read_from = from - max(step, 600 s), else it is the baseline. Points in (read_from, from]
# serve only as predecessors. Flagged points and non-finite values are not points of the chain. Done with window
# functions over the chain (lagInFrame, ordered by time). Delta: the sum of the values of the bucket. Differs: absent
# buckets instead of null; whole seconds (a bucket edge falls on a whole second, a point sitting just after an edge in
# true time sits on the edge in stored time and goes to the earlier bucket); values are doubles (the API takes int
# differences in i128, exact above 2^53); group key text of non-string values is not the API's.
q_d_rate() { # $1: plain|pk
  LB=$((STEP > 600 ? STEP : 600)); RF=$((D_F - LB)); G=$(grp "$HOSTK")
  W="(PARTITION BY sid, $CST ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
  if [ "$TEMP" = delta ]; then
    cat <<SQL
SELECT host, bucket, sum(Value) / $STEP AS v FROM (
  SELECT $G AS host, $(bkt "$TS" $D_F) AS bucket, Value
  FROM otel.otel_metrics_sum
  WHERE MetricName = '$COUNTER' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = $TEMP_CODE$(regf) AND $(rng $D_F $D_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $D_F $D_T)
) GROUP BY host, bucket ORDER BY host, bucket
SQL
  else
    cat <<SQL
SELECT host, bucket, sum(inc) / $STEP AS v FROM (
  SELECT host, $(bkt t $D_F) AS bucket, t,
    multiIf(rn = 1, if(t > $D_F AND st > 0 AND st < t AND st >= $RF, Value, 0), Value < pv, Value, Value - pv) AS inc
  FROM (
    SELECT $G AS host, $SID AS sid, $TS AS t, $CST AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv
    FROM otel.otel_metrics_sum
    WHERE MetricName = '$COUNTER' AND MetricUnit = 'By' AND IsMonotonic AND AggregationTemporality = $TEMP_CODE$(regf) AND $(rng $RF $D_T) AND bitAnd(Flags, 1) = 0 AND isFinite(Value)$(pkb "$1" $RF $D_T)
    WINDOW w AS $W
  )
) WHERE t > $D_F GROUP BY host, bucket ORDER BY host, bucket
SQL
  fi
}

# e. the 0.99 quantile of the duration histogram by model over 1 h at 60 s (R15, R16, R20 to R22).
# Cumulative: per chain (series and start) the increase of every bucket count; a point is a reset when its count fell,
# any of its bucket counts fell, or its bounds changed (zero count, scale and zero threshold belong to exponential
# histograms); a reset adds the whole point, else p - r; the first point of a chain as in d. Delta: the counts as they
# are. Then per (model, bucket) the vectors are added with sumForEach; a cell whose points have different bounds is NULL
# (the API also lists it in `incompatible`); rank = q x N where N is the sum of the vector; the first bucket with a count
# above 0 whose running total reaches the rank; linear interpolation inside it; bucket 0 interpolates from 0 if its bound
# is positive, else returns the bound; the overflow bucket returns the last bound. N = 0 gives NULL here, where the API
# gives "NaN" (null only for a cell with no point). Differs as d does.
q_e_quantile() { # $1: plain|pk
  LB=$((STEP > 600 ? STEP : 600)); RF=$((E_F - LB)); G=$(grp "$MODELK")
  W="(PARTITION BY sid, $CST ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
  if [ "$TEMP" = delta ]; then
    INNER="SELECT $G AS model, $(bkt "$TS" $E_F) AS bucket, ExplicitBounds, arrayMap(x -> toInt64(x), BucketCounts) AS inc
  FROM otel.otel_metrics_histogram
  WHERE MetricName = '$DUR' AND MetricUnit = 's' AND AggregationTemporality = $TEMP_CODE AND $(rng $E_F $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $E_F $E_T)"
  else
    INNER="SELECT model, $(bkt t $E_F) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(t > $E_F AND st > 0 AND st < t AND st >= $RF, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            cnt < pcnt OR ExplicitBounds != pb OR arrayExists(i -> BucketCounts[i] < pc[i], arrayEnumerate(BucketCounts)), arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT $G AS model, $SID AS sid, $TS AS t, $CST AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = '$DUR' AND MetricUnit = 's' AND AggregationTemporality = $TEMP_CODE AND $(rng $RF $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $RF $E_T)
    WINDOW w AS $W
  ) WHERE t > $E_F"
  fi
  cat <<SQL
SELECT model, bucket, multiIf(nb > 1 OR total = 0 OR i = 0, NULL,
    i > length(bounds), bounds[length(bounds)],
    i = 1, if(bounds[1] > 0, bounds[1] * rank / cnts[1], bounds[1]),
    bounds[i - 1] + (bounds[i] - bounds[i - 1]) * (rank - cum[i - 1]) / cnts[i]) AS v
FROM (
  SELECT model, bucket, nb, bounds, cnts, cum, total, $Q * total AS rank,
    arrayFirstIndex((c, x) -> x > 0 AND c >= $Q * total, cum, cnts) AS i
  FROM (
    SELECT model, bucket, uniqExact(ExplicitBounds) AS nb, any(ExplicitBounds) AS bounds, sumForEach(inc) AS cnts,
      arrayCumSum(cnts) AS cum, arraySum(cnts) AS total
    FROM (
  $INNER
    ) GROUP BY model, bucket
  )
) ORDER BY model, bucket
SQL
}

# f. the exemplars of 5 minutes of the duration histogram: series, point time, exemplar time, value, trace id,
# span id, attributes, of the points with a time in (from, to], by series, point time, then stored order, 100 at most.
# Differs: the id is the 64-bit hash (so the series order differs); times are whole seconds; there is no `truncated`
# flag (compare the row count with the limit).
q_f_exemplars() { # $1: plain|pk
  cat <<SQL
SELECT $SID AS series, $TS AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.${DURT:-otel_metrics_histogram}
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs, arrayEnumerate(Exemplars.TraceId) AS ord
WHERE MetricName = '$DUR' AND MetricUnit = 's' AND AggregationTemporality = $TEMP_CODE AND $(rng $X_F $X_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $X_F $X_T)
ORDER BY series, point_time, ord LIMIT $LIM
SQL
}
