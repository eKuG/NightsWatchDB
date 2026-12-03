#!/bin/sh
# The six metric query kinds as ClickHouse SQL over the exporter's own tables. Sourced by official-m1.sh.
# Each function prints one query. The meaning is that of section D of the checkpoint 9 design; where it cannot be the
# same, the note above the function says how it differs. Times are whole seconds (the exporter's columns are DateTime).
#
# Variables (set by the caller): GAUGE COUNTER TOKEN DUR (metric names), HOSTK MODELK (attribute keys), TEMP
# (cumulative|delta), STEP (seconds, 60), Q (0.99), LIM (100), and from/to pairs A_F A_T, B_F B_T, C_F C_T, D_F D_T,
# E_F E_T, X_F X_T (unix seconds, from inclusive, to exclusive).
#
# Series identity: the design hashes resource, scope and point attributes. Here: cityHash64 of the sorted resource
# attribute map, the scope name and the sorted point attribute map. The maps are sorted first because the exporter
# writes a Go map, so the order of keys inside a stored map is not stable and the same series would hash two ways.
# (Scope version and scope attributes are left out.)
SID='cityHash64(mapSort(ResourceAttributes), ScopeName, mapSort(Attributes))'
TS='toUnixTimestamp(TimeUnix)'
# the key of a group: point attributes first, then resource attributes, else NULL (as the design)
grp() { echo "if(mapContains(Attributes, '$1'), Attributes['$1'], if(mapContains(ResourceAttributes, '$1'), ResourceAttributes['$1'], NULL))"; }
# the table's sort key is (ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix). A bound on
# TimeUnix alone cannot use the third key column; the same bound written on toStartOfHour(TimeUnix) can.
hp() { echo "toStartOfHour(TimeUnix) >= toStartOfHour(toDateTime($1)) AND toStartOfHour(TimeUnix) <= toStartOfHour(toDateTime($2 - 1))"; }
# the primary-key bounds, only for the pk form (never fails, scripts run under set -e)
pkb() { if [ "$1" = pk ]; then echo " AND $(hp $2 $3)"; fi; }
rng() { echo "TimeUnix >= toDateTime($1) AND TimeUnix < toDateTime($2)"; }

# a. list the metrics in a time range, with kind, temporality, monotonic, unit, points and series.
# Differs: `series` is the exact number of distinct series in the whole range (the design's series_max is the most in one
# part). `points` is rows, as the design counts before de-duplication. Ordered by name; the design's order is
# (name, kind, temporality, monotonic, unit), the same here. No paging by `after`; LIMIT counts rows, not names.
# The sort key cannot help: no leading column is bound. Only the daily partition prunes. One form.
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
LIMIT $LIM
SQL
}

# b. the series of the token-usage histogram: id, resource, scope, attributes, by id ascending, 100 of them.
# Differs: the id is a 64-bit hash, not the design's 128-bit id (so the order differs); no `after` cursor; scope is
# the scope name only. Forms: plain (TimeUnix bounds), and with the hour bounds that use the sort key.
q_b_series() { # $1: plain|pk
  cat <<SQL
SELECT $SID AS id, any(ResourceAttributes) AS resource, any(ScopeName) AS scope, any(Attributes) AS attributes
FROM otel.otel_metrics_histogram
WHERE MetricName = '$TOKEN' AND $(rng $B_F $B_T)$(pkb "$1" $B_F $B_T)
GROUP BY id ORDER BY id LIMIT $LIM
SQL
}

# c. `last` of a gauge over 1 h at a 60 s step: per series the last point in each bucket, summed over all series.
# Differs: buckets with no point are absent (the design gives null); the bucket is counted from `from` in whole
# seconds; the tie between two points of one series in the same second is broken arbitrarily by argMax (the design
# de-duplicates by (series, time)); a point with the no-recorded-value flag (bit 1 of Flags) is skipped, as the design.
q_c_last() { # $1: plain|pk
  cat <<SQL
SELECT bucket, sum(v) AS v FROM (
  SELECT intDiv($TS - $C_F, $STEP) AS bucket, $SID AS sid, argMax(Value, TimeUnix) AS v
  FROM otel.otel_metrics_gauge
  WHERE MetricName = '$GAUGE' AND $(rng $C_F $C_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $C_F $C_T)
  GROUP BY bucket, sid
) GROUP BY bucket ORDER BY bucket
SQL
}

# d. `rate` of a counter by host over 1 h at 60 s: increase of the bucket / bucket width in seconds.
# Cumulative: the design's rule per series in time order, with predecessor r and point p: a reset (p.start != 0 and
# p.start != r.start, or p.value < r.value) adds p.value, else p.value - r.value; the first point read adds p.value
# only if its start is not 0 and not before read_from = from - step, else it is the baseline and adds nothing. The
# points before `from` (back to read_from) serve only as predecessors. The SQL does exactly this with window functions
# (lagInFrame over the series, ordered by time). Delta: the sum of the values of the bucket. Differs: absent
# buckets instead of null; whole seconds; the flag skip is applied; group key from point then resource attributes.
q_d_rate() { # $1: plain|pk
  RF=$((D_F - STEP)); G=$(grp "$HOSTK")
  W="(PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
  if [ "$TEMP" = delta ]; then
    cat <<SQL
SELECT host, bucket, sum(Value) / $STEP AS v FROM (
  SELECT $G AS host, intDiv($TS - $D_F, $STEP) AS bucket, Value
  FROM otel.otel_metrics_sum
  WHERE MetricName = '$COUNTER' AND $(rng $D_F $D_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $D_F $D_T)
) GROUP BY host, bucket ORDER BY host, bucket
SQL
  else
    cat <<SQL
SELECT host, bucket, sum(inc) / $STEP AS v FROM (
  SELECT host, intDiv(t - $D_F, $STEP) AS bucket, t,
    multiIf(rn = 1, if(st != 0 AND st >= $RF, Value, 0),
            (st != 0 AND st != pst) OR Value < pv, Value,
            Value - pv) AS inc
  FROM (
    SELECT $G AS host, $SID AS sid, $TS AS t, toUnixTimestamp(StartTimeUnix) AS st, Value,
      row_number() OVER w AS rn, lagInFrame(Value) OVER w AS pv, lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst
    FROM otel.otel_metrics_sum
    WHERE MetricName = '$COUNTER' AND $(rng $RF $D_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $RF $D_T)
    WINDOW w AS $W
  )
) WHERE t >= $D_F GROUP BY host, bucket ORDER BY host, bucket
SQL
  fi
}

# e. the 0.99 quantile of the duration histogram by model over 1 h at 60 s, from bucket counts.
# Cumulative: per series the increase of every bucket count by the reset rule of d (a point is a reset when its start
# changed, its total Count fell, or its bounds changed; the design says "the reset rules above" for the counts and this
# takes the total count as the value that must not fall). Delta: the sum of the bucket counts. Then per (model, bucket)
# the counts are added; a cell whose points have different bounds is NULL (the design also counts it as `incompatible`,
# here it is just NULL); rank = q x total; the first bucket with count > 0 whose running total reaches the rank; linear
# interpolation inside it; bucket 0 interpolates from 0 if its bound is positive, else returns the bound; the overflow
# bucket returns the highest bound; a total of 0 gives NULL. Differs only as d does (absent buckets, whole seconds).
q_e_quantile() { # $1: plain|pk
  RF=$((E_F - STEP)); G=$(grp "$MODELK")
  W="(PARTITION BY sid ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
  if [ "$TEMP" = delta ]; then
    INNER="SELECT $G AS model, intDiv($TS - $E_F, $STEP) AS bucket, ExplicitBounds, BucketCounts AS inc
  FROM otel.otel_metrics_histogram
  WHERE MetricName = '$DUR' AND $(rng $E_F $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $E_F $E_T)"
  else
    INNER="SELECT model, intDiv(t - $E_F, $STEP) AS bucket, ExplicitBounds,
    multiIf(rn = 1, if(st != 0 AND st >= $RF, arrayMap(x -> toInt64(x), BucketCounts), arrayMap(x -> toInt64(0), BucketCounts)),
            (st != 0 AND st != pst) OR cnt < pcnt OR ExplicitBounds != pb, arrayMap(x -> toInt64(x), BucketCounts),
            arrayMap(i -> toInt64(BucketCounts[i]) - toInt64(pc[i]), arrayEnumerate(BucketCounts))) AS inc
  FROM (
    SELECT $G AS model, $SID AS sid, $TS AS t, toUnixTimestamp(StartTimeUnix) AS st, ExplicitBounds, BucketCounts, Count AS cnt,
      row_number() OVER w AS rn, lagInFrame(BucketCounts) OVER w AS pc, lagInFrame(Count) OVER w AS pcnt,
      lagInFrame(toUnixTimestamp(StartTimeUnix)) OVER w AS pst, lagInFrame(ExplicitBounds) OVER w AS pb
    FROM otel.otel_metrics_histogram
    WHERE MetricName = '$DUR' AND $(rng $RF $E_T) AND bitAnd(Flags, 1) = 0$(pkb "$1" $RF $E_T)
    WINDOW w AS $W
  ) WHERE t >= $E_F"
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
# span id, attributes, ordered by series then point time, 100 at most.
# Differs: the id is the 64-bit hash (so the series order differs); times are whole seconds; the answer has no
# `truncated` flag (compare the row count with the limit); exemplars of the points whose time is in the range, as the design.
q_f_exemplars() { # $1: plain|pk
  cat <<SQL
SELECT $SID AS series, $TS AS point_time, toUnixTimestamp(ex_time) AS time, ex_value AS value, ex_trace AS trace_id, ex_span AS span_id, ex_attrs AS attributes
FROM otel.otel_metrics_histogram
ARRAY JOIN Exemplars.TimeUnix AS ex_time, Exemplars.Value AS ex_value, Exemplars.TraceId AS ex_trace, Exemplars.SpanId AS ex_span, Exemplars.FilteredAttributes AS ex_attrs
WHERE MetricName = '$DUR' AND $(rng $X_F $X_T)$(pkb "$1" $X_F $X_T)
ORDER BY series, point_time, time, trace_id LIMIT $LIM
SQL
}
