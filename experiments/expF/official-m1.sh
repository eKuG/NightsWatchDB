#!/bin/sh
# Baseline for metrics: the m1 data set loaded into ClickHouse through the OpenTelemetry Collector (ClickHouse
# exporter, its own schema), then the six metric query kinds over HTTP.
#
# usage: [SOURCE=generator|standin] [TEMPORALITY=cumulative|delta] [ALLOW_OTHERS=0] [KEEP=0] ./official-m1.sh RUN_LABEL
#   RUN_LABEL names the result directory results/RUN_LABEL (for example run1, run2, smoke).
#   SOURCE=generator (default): the data comes from the tracegen image built from this checkout, with GEN_FLAGS (the
#     flags of the m1 data set) and one GEN_EXPR_<kind> per metric kind: a Python expression over the generator's
#     summary `d` giving the points sent of that kind (gauge sum histogram exponential_histogram summary).
#     Not run yet: it waits for the generator's metrics mode.
#   SOURCE=standin: a one-minute smoke run on stand-in data (the Collector's own host and internal metrics, and a small
#     fixture file read by the otlpjsonfile receiver). It proves that every step works. Its numbers are never results.
#     SMOKE_SECONDS (default 60) is how long the Collector keeps scraping.
# Needs Docker and python3 (JSON, clock, stand-in fixture) on the host. Everything it creates is named nwdb-expf-*;
# containers, network and volume are removed on exit, the images stay. All data stays in a Docker volume. Only small
# result files reach the host.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RUN=${1:?usage: official-m1.sh RUN_LABEL}
SOURCE=${SOURCE:-generator}
TEMPORALITY=${TEMPORALITY:-cumulative}
SMOKE_SECONDS=${SMOKE_SECONDS:-60}
ALLOW_OTHERS=${ALLOW_OTHERS:-0}
KEEP=${KEEP:-0}   # 1: leave the containers and the volume in place at the end (for looking around by hand)
CLIENT_ARGS=${CLIENT_ARGS:-}   # extra flags of the query client (smoke: -n 30 -warmup 5)
OUT=$HERE/results/$RUN

CH_IMAGE=clickhouse/clickhouse-server:26.11.7.10@sha256:307d2af270723594bc712088f1dc752c57701966d3d161e3ef64816db9b7ea3e
OTEL_IMAGE=otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f
GEN_IMAGE=nwdb-expf-tracegen
CLIENT_IMAGE=nwdb-expf-chclient
HELPER_IMAGE=alpine:3.24.3
CH=nwdb-expf-clickhouse
OT=nwdb-expf-collector
GEN=nwdb-expf-tracegen
NET=nwdb-expf-net
VOL=nwdb-expf-data
CPUS=2
MEM=4g
GEN_FLAGS=${GEN_FLAGS:-}
TABLES="otel_metrics_gauge otel_metrics_sum otel_metrics_histogram otel_metrics_exponential_histogram otel_metrics_summary"
# metric names and attribute keys of the six queries (the real names are confirmed against the generator in the run)
GAUGE=${GAUGE:-system.memory.usage}; COUNTER=${COUNTER:-system.network.io}
TOKEN=${TOKEN:-gen_ai.client.token.usage}; DUR=${DUR:-gen_ai.client.operation.duration}
HOSTK=${HOSTK:-host.name}; MODELK=${MODELK:-gen_ai.request.model}
STEP=60; Q=0.99; LIM=100
TEMP=$TEMPORALITY
case $TEMP in cumulative) TEMP_CODE=2 ;; delta) TEMP_CODE=1 ;; *) echo "TEMPORALITY must be cumulative or delta" >&2; exit 2 ;; esac
. "$HERE/clickhouse-metrics/queries.sh"

die() { echo "error: $*" >&2; exit 1; }
chq() { docker exec "$CH" clickhouse-client "$@"; }   # no -i: it must not read the stdin of a loop
now() { python3 -I -c 'import time; print("%.3f" % time.time())'; }
# jget FILE 'python expression over d' (the generator summary)
jget() { python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$1" "$2"; }
cg() { docker exec "$CH" cat "/sys/fs/cgroup/$1"; }
cpu_field() { cg cpu.stat | awk -v k="$1" '$1 == k {print $2}'; }
# a cgroup file of the (shell-less) collector container, as the cgroup of the Docker VM shows it
ot_cg() {
  id=$(docker inspect -f '{{.Id}}' "$OT")
  docker run --rm --privileged --pid=host "$HELPER_IMAGE" nsenter -t 1 -m -- sh -c '
    f=$(find /sys/fs/cgroup -maxdepth 4 -name "'"$1"'" -path "*'"$id"'*" | head -1)
    cat "$f"'
}
# "user_usec system_usec" of the collector
ot_cpu() { ot_cg cpu.stat | awk '$1 == "user_usec" || $1 == "system_usec" {printf "%s ", $2}'; }
metrics() { docker exec "$CH" wget -qO- "http://collector:8888/metrics"; }
msum() { metrics | grep "^$1" | awk '{s+=$NF} END{printf "%d", s}'; }

FX=""
cleanup() {
  docker rm -f "$CH" "$OT" "$GEN" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker volume rm "$VOL" >/dev/null 2>&1 || true
  [ -z "$FX" ] || rm -rf "$FX"
}
[ "$KEEP" = 1 ] || trap cleanup EXIT
trap 'exit 130' INT TERM

command -v docker >/dev/null || die "docker is required"
command -v python3 >/dev/null || die "python3 is required"
case $SOURCE in generator) [ -n "$GEN_FLAGS" ] || die "SOURCE=generator needs GEN_FLAGS (the flags of the m1 data set)" ;; standin) ;; *) die "SOURCE must be generator or standin" ;; esac
mkdir -p "$OUT"
others=$(docker ps --format '{{.Names}}' | grep -v '^nwdb-expf-' || true)
docker ps > "$OUT/docker-ps-before.txt"
if [ -n "$others" ] && [ "$ALLOW_OTHERS" != 1 ]; then die "other containers are running: $others (stop them, or ALLOW_OTHERS=1 for a smoke run)"; fi
cleanup   # nothing of an earlier run may remain
docker image inspect "$CH_IMAGE" >/dev/null 2>&1 || docker pull -q "$CH_IMAGE" >/dev/null
docker image inspect "$OTEL_IMAGE" >/dev/null 2>&1 || docker pull -q "$OTEL_IMAGE" >/dev/null
[ "$SOURCE" = standin ] || docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$CLIENT_IMAGE" "$HERE/clickhouse-metrics/chclient" >/dev/null
{ echo "run $RUN $(date -u +%Y-%m-%dT%H:%M:%SZ) source=$SOURCE temporality=$TEMPORALITY"; docker version --format 'docker {{.Server.Version}}';
  docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes in the VM'; echo "gen flags: $GEN_FLAGS";
  echo "clickhouse: $CH_IMAGE"; echo "collector: $OTEL_IMAGE"; echo "client image: $(docker image inspect -f '{{.Id}}' "$CLIENT_IMAGE")"; } > "$OUT/versions.txt"

echo "== start ClickHouse ($CPUS CPUs, $MEM) and the Collector" >&2
docker network create "$NET" >/dev/null
docker volume create "$VOL" >/dev/null
# CLICKHOUSE_SKIP_USER_SETUP=1 lets the Collector (another container) log in as the passwordless default
# user on the private network. No server setting is changed. --memory-swap equal to --memory as in bench.sh.
docker run -d --name "$CH" --network "$NET" --network-alias clickhouse --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" \
  --ulimit nofile=262144:262144 -e CLICKHOUSE_SKIP_USER_SETUP=1 -v "$VOL":/var/lib/clickhouse "$CH_IMAGE" >/dev/null
i=0; until chq -q 'select 1' >/dev/null 2>&1; do i=$((i + 1)); [ $i -lt 120 ] || die "clickhouse did not start"; sleep 1; done
chq -q 'select version()' > "$OUT/clickhouse-version.txt"

start_collector() {
  if [ "$SOURCE" = standin ]; then
    FX=$(mktemp -d); python3 -I "$HERE/smoke/fixture.py" write "$TEMPORALITY" "$FX/fixture.json"
    docker run -d --name "$OT" --network "$NET" --network-alias collector \
      -v "$HERE/clickhouse-metrics/collector.yaml":/etc/otelcol-contrib/a.yaml:ro -v "$HERE/clickhouse-metrics/smoke-overlay.yaml":/etc/otelcol-contrib/b.yaml:ro \
      -v "$FX":/fixture:ro "$OTEL_IMAGE" --config /etc/otelcol-contrib/a.yaml --config /etc/otelcol-contrib/b.yaml >/dev/null
  else
    docker run -d --name "$OT" --network "$NET" --network-alias collector \
      -v "$HERE/clickhouse-metrics/collector.yaml":/etc/otelcol-contrib/config.yaml:ro "$OTEL_IMAGE" >/dev/null
  fi
}
# the CPU and clock start with the Collector in the standin case (its sources start with it); with the generator
# they start at its docker run, as in expD
CPU0_U=$(cpu_field user_usec); CPU0_S=$(cpu_field system_usec)
T0=$(now)
start_collector
i=0; until docker logs "$OT" 2>&1 | grep -q 'Everything is ready'; do
  i=$((i + 1)); [ $i -lt 120 ] || { docker logs "$OT" 2>&1 | tail -20; die "collector did not start"; }; sleep 1; done
# the exporter creates its tables when it starts; read what it made (names are not assumed)
i=0; until [ "$(chq -q "select count() from system.tables where database='otel' and name like 'otel_metrics%'")" -ge 5 ]; do
  i=$((i + 1)); [ $i -lt 60 ] || break; sleep 1; done
chq -q "select name from system.tables where database='otel' order by name" > "$OUT/tables.txt"
for t in $TABLES; do chq -q "show create table otel.$t" --format TSVRaw > "$OUT/ddl-$t.sql" || true; done
chq --format TSV -q "select name, engine, sorting_key, partition_key, primary_key from system.tables where database='otel' and name like 'otel_metrics%' order by name" > "$OUT/keys.tsv"
set -- $(ot_cpu); OT0_U=$1; OT0_S=$2
SPANS=0

# ---- load ------------------------------------------------------------------------------------------------------------
: > "$OUT/expected.tsv"   # table, metric name or '*', expected rows
if [ "$SOURCE" = standin ]; then
  echo "== load: stand-in sources for $SMOKE_SECONDS s" >&2
  python3 -I "$HERE/smoke/fixture.py" counts > "$OUT/fixture-counts.json"
  python3 -I - "$OUT/fixture-counts.json" >> "$OUT/expected.tsv" <<'PY'
import json, sys
for kind, m in json.load(open(sys.argv[1])).items():
    for name, n in m.items():
        print(f"otel_metrics_{kind}\t{name}\t{n}")
PY
  sleep "$SMOKE_SECONDS"
  T_GEN=$(now)
else
  echo "== load: tracegen $GEN_FLAGS" >&2
  for k in gauge sum histogram exponential_histogram summary; do
    eval "e=\${GEN_EXPR_$k:-}"; [ -n "$e" ] || die "GEN_EXPR_$k is not set (a Python expression over the generator summary d)"
  done
  docker run --rm --name "$GEN" --network "$NET" "$GEN_IMAGE" --otlp-endpoint collector:4317 --compression gzip $GEN_FLAGS \
    > "$OUT/generator-summary.json" 2> "$OUT/generator.stderr" || die "tracegen failed: $(tail -3 "$OUT/generator.stderr")"
  T_GEN=$(now)
  for k in gauge sum histogram exponential_histogram summary; do
    eval "e=\$GEN_EXPR_$k"; printf 'otel_metrics_%s\t*\t%s\n' "$k" "$(jget "$OUT/generator-summary.json" "$e")" >> "$OUT/expected.tsv"
  done
  SPANS=$(jget "$OUT/generator-summary.json" 'd.get("spans", 0)' || echo 0)
fi
# poll once a second until every expected row is in (a metric name given: rows of that name; '*': the whole table)
rows_of() { # table, name or *
  if [ "$2" = '*' ]; then chq -q "select count() from otel.$1"; else chq -q "select count() from otel.$1 where MetricName = '$2'"; fi
}
while :; do
  ok=1
  while IFS="$(printf '\t')" read -r tb nm ex; do
    [ "$(rows_of "$tb" "$nm")" = "$ex" ] || { ok=0; break; }
  done < "$OUT/expected.tsv"
  [ $ok = 1 ] && break
  [ "$(python3 -I -c "import time; print(int(time.time() - $T0 > 3600))")" = 0 ] || die "load did not finish"
  sleep 1
done
T_ALL=$(now)
CPU1_U=$(cpu_field user_usec); CPU1_S=$(cpu_field system_usec)
PEAK_LOAD=$(cg memory.peak)
set -- $(ot_cpu); OT1_U=$1; OT1_S=$2
OT_PEAK=$(ot_cg memory.peak || echo 0)
sleep 3   # the queue and counters are quiescent (generator case); read the collector's own counts
REFUSED=$(msum otelcol_receiver_refused_metric_points); SEND_FAILED=$(msum otelcol_exporter_send_failed_metric_points)
ENQ_FAILED=$(msum otelcol_exporter_enqueue_failed_metric_points); SENT=$(msum otelcol_exporter_sent_metric_points)
ACCEPTED=$(msum otelcol_receiver_accepted_metric_points)
metrics > "$OUT/collector-metrics-after-load.txt"
docker stop "$OT" >/dev/null   # the loader is done; ClickHouse is alone from here on (a stop flushes the queue)
docker logs "$OT" > "$OUT/collector.log" 2>&1
WARNS=$(grep -cE '	(warn|error)	' "$OUT/collector.log" || true)

echo "== settle: no merge for 10 s in a row" >&2
T_S0=$(now); ok=0
while [ $ok -lt 10 ]; do
  if [ "$(chq -q 'select count() from system.merges')" = 0 ]; then ok=$((ok + 1)); else ok=0; fi
  sleep 1
done
T_S1=$(now)
SETTLE_U=$(cpu_field user_usec); SETTLE_S=$(cpu_field system_usec)

sizes() { # label: one JSON line per table, active parts
  for t in $TABLES; do
  chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT '$1' AS state, '$t' AS tbl, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk,
    sum(data_compressed_bytes) AS data_compressed_bytes, sum(data_uncompressed_bytes) AS data_uncompressed_bytes,
    sum(secondary_indices_compressed_bytes) AS indices_compressed_bytes, sum(secondary_indices_uncompressed_bytes) AS indices_uncompressed_bytes,
    sum(marks_bytes) AS marks_bytes, sum(primary_key_bytes_in_memory) AS primary_key_bytes
  FROM system.parts WHERE database = 'otel' AND table = '$t' AND active"
  done
}
indices() {
  chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT table, name, type, data_compressed_bytes, data_uncompressed_bytes, marks_bytes
  FROM system.data_skipping_indices WHERE database = 'otel' AND table LIKE 'otel_metrics%' ORDER BY table, name"
}
columns() {
  chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT table, column, sum(column_data_compressed_bytes) AS compressed, sum(column_data_uncompressed_bytes) AS uncompressed
  FROM system.parts_columns WHERE database = 'otel' AND table LIKE 'otel_metrics%' AND active GROUP BY table, column ORDER BY table, compressed DESC"
}
sizes "after load, merges idle" > "$OUT/sizes.jsonl"
indices > "$OUT/indices.jsonl"
columns > "$OUT/columns-before-optimize.jsonl"

echo "== OPTIMIZE TABLE ... FINAL (as experiment D did)" >&2
T_O0=$(now)
for t in $TABLES; do chq -q "OPTIMIZE TABLE otel.$t FINAL" --receive_timeout=3600 --send_timeout=3600; done
while [ "$(chq -q 'select count() from system.merges')" != 0 ]; do sleep 1; done
T_O1=$(now)
OPT_U=$(cpu_field user_usec); OPT_S=$(cpu_field system_usec)
sizes "after OPTIMIZE FINAL" >> "$OUT/sizes.jsonl"
indices > "$OUT/indices-after-optimize.jsonl"
columns > "$OUT/columns-after-optimize.jsonl"
DIR_ALL=$(docker exec "$CH" du -sb /var/lib/clickhouse | cut -f1)
: > "$OUT/data-dir-bytes.tsv"
for t in $TABLES; do
  p=$(chq -q "select arrayJoin(data_paths) from system.tables where database='otel' and name='$t'")
  printf '%s\t%s\n' "$t" "$(docker exec "$CH" du -sb "$p" | cut -f1)" >> "$OUT/data-dir-bytes.tsv"
done

# ---- parameters: windows taken from the data (to = the last point of the metric + 1 s, from = to - 1 h; 5 min for
# the exemplars; the list covers everything). The real data's windows may be replaced by the benchmark's.
mx() { chq -q "select toUnixTimestamp(max(TimeUnix)) from otel.$1 where MetricName = '$2'"; }
mn_all() { for t in $TABLES; do chq -q "select toUnixTimestamp(min(TimeUnix)) from otel.$t"; done | grep -v '^0$' | sort -n | head -1; }
mx_all() { for t in $TABLES; do chq -q "select toUnixTimestamp(max(TimeUnix)) from otel.$t"; done | sort -n | tail -1; }
A_F=$(mn_all); A_T=$(($(mx_all) + 1))
C_T=$(($(mx otel_metrics_gauge "$GAUGE") + 1)); C_F=$((C_T - 3600))
D_T=$(($(mx otel_metrics_sum "$COUNTER") + 1)); D_F=$((D_T - 3600))
E_T=$(($(mx otel_metrics_histogram "$DUR") + 1)); E_F=$((E_T - 3600))
B_T=$(($(mx otel_metrics_histogram "$TOKEN") + 1)); B_F=$((B_T - 3600))
X_T=$E_T; X_F=$((X_T - 300))
printf '{"temporality":"%s","step_s":%s,"q":%s,"limit":%s,"gauge":"%s","counter":"%s","token":"%s","duration":"%s","host_key":"%s","model_key":"%s","a":[%s,%s],"b":[%s,%s],"c":[%s,%s],"d":[%s,%s],"e":[%s,%s],"f":[%s,%s]}\n' \
  "$TEMP" $STEP $Q $LIM "$GAUGE" "$COUNTER" "$TOKEN" "$DUR" "$HOSTK" "$MODELK" $A_F $A_T $B_F $B_T $C_F $C_T $D_F $D_T $E_F $E_T $X_F $X_T > "$OUT/params.json"
# the temperature of the data must be the one the queries assume
: > "$OUT/temporality-check.tsv"
for p in "otel_metrics_sum $COUNTER" "otel_metrics_histogram $DUR" "otel_metrics_histogram $TOKEN"; do
  set -- $p
  printf '%s\t%s\t%s\n' "$2" "$TEMP_CODE" "$(chq -q "select arrayStringConcat(arraySort(groupUniqArray(toString(AggregationTemporality))), ',') from otel.$1 where MetricName = '$2'")" >> "$OUT/temporality-check.tsv"
done

echo "== counts against what was sent" >&2
: > "$OUT/counts.tsv"
pair() { # name, expected, actual
  [ "$2" = "$3" ] && v=equal || v=DIFFERENT
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$v" >> "$OUT/counts.tsv"
}
while IFS="$(printf '\t')" read -r tb nm ex; do pair "$tb $nm" "$ex" "$(rows_of "$tb" "$nm")"; done < "$OUT/expected.tsv"
TOTAL_ROWS=0; for t in $TABLES; do TOTAL_ROWS=$((TOTAL_ROWS + $(chq -q "select count() from otel.$t"))); done
if [ "$SOURCE" = generator ]; then
  pair "all metric rows (five tables) against points accepted by the Collector" "$ACCEPTED" "$TOTAL_ROWS"
  pair "all metric rows against points the exporter reports sent" "$SENT" "$TOTAL_ROWS"
else
  # the stand-in sources keep running, so only the direction can be checked: the exporter's count was read first
  [ "$TOTAL_ROWS" -ge "$SENT" ] && v=ok || v=DIFFERENT
  printf 'standin: rows (%s) >= exporter sent (%s) read earlier\t\t\t%s\n' "$TOTAL_ROWS" "$SENT" "$v" >> "$OUT/counts.tsv"
fi

# series hashes: distinct series by the hash over the maps as stored, over the sorted maps (used by the queries), and
# by the table key's own cityHash64(Attributes). The first above the second would show the key order of maps varying.
printf 'table\trows\tseries_unsorted_maps\tseries_sorted_maps\tdistinct_key_hash_attributes\n' > "$OUT/series-hash-check.tsv"
for t in $TABLES; do
  chq --format TSV -q "select '$t', count(), uniqExact(cityHash64(ResourceAttributes, ScopeName, Attributes)), uniqExact($SID), uniqExact(cityHash64(Attributes)) from otel.$t" >> "$OUT/series-hash-check.tsv"
done

# explains: which part of the primary key and how many granules each form reads
SEL=$(q_c_last plain); SELK=$(q_c_last pk)
{ echo "-- c plain"; chq -q "EXPLAIN indexes = 1 $SEL"; echo "-- c primary-key bounds"; chq -q "EXPLAIN indexes = 1 $SELK";
  echo "-- d plain"; chq -q "EXPLAIN indexes = 1 $(q_d_rate plain)"; echo "-- d primary-key bounds"; chq -q "EXPLAIN indexes = 1 $(q_d_rate pk)";
  echo "-- e plain"; chq -q "EXPLAIN indexes = 1 $(q_e_quantile plain)"; echo "-- e primary-key bounds"; chq -q "EXPLAIN indexes = 1 $(q_e_quantile pk)"; } > "$OUT/explain.txt" 2>&1 || true

echo "== restart ClickHouse (the server's queries also run on a restarted server)" >&2
docker restart -t 60 "$CH" >/dev/null
i=0; until chq -q 'select 1' >/dev/null 2>&1; do i=$((i + 1)); [ $i -lt 300 ] || die "clickhouse did not restart"; sleep 1; done
NOW_ROWS=0; for t in $TABLES; do NOW_ROWS=$((NOW_ROWS + $(chq -q "select count() from otel.$t"))); done
[ "$NOW_ROWS" = "$TOTAL_ROWS" ] || die "rows missing after the restart"

echo "== queries: 20 warm-up, 200 timed, one at a time" >&2
: > "$OUT/queries.jsonl"; : > "$OUT/queries.sql"
q_run() { # name, query
  { echo "-- $1"; echo "$2;"; echo; } >> "$OUT/queries.sql"
  # shellcheck disable=SC2086
  docker run --rm --network "$NET" "$CLIENT_IMAGE" -addr clickhouse:8123 -kind "$1" $CLIENT_ARGS -sql "$2" >> "$OUT/queries.jsonl"
}
q_run a_list "$(q_a_list)"
q_run b_series_plain "$(q_b_series plain)"; q_run b_series_pk "$(q_b_series pk)"
q_run c_last_plain "$(q_c_last plain)"; q_run c_last_pk "$(q_c_last pk)"
q_run d_rate_plain "$(q_d_rate plain)"; q_run d_rate_pk "$(q_d_rate pk)"
q_run e_quantile_plain "$(q_e_quantile plain)"; q_run e_quantile_pk "$(q_e_quantile pk)"
q_run f_exemplars_plain "$(q_f_exemplars plain)"; q_run f_exemplars_pk "$(q_f_exemplars pk)"
PEAK_QUERY=$(cg memory.peak)

# do the two forms of a query give the same answer? (the whole answer, in the same order)
: > "$OUT/forms-compared.tsv"
mkdir -p "$OUT/answers"
for k in b:q_b_series c:q_c_last d:q_d_rate e:q_e_quantile f:q_f_exemplars; do
  n=${k%%:*}; fn=${k#*:}
  chq --format JSONEachRow -q "$($fn plain)" > "$OUT/answers/$n-plain.jsonl"; chq --format JSONEachRow -q "$($fn pk)" > "$OUT/answers/$n-pk.jsonl"
  cmp -s "$OUT/answers/$n-plain.jsonl" "$OUT/answers/$n-pk.jsonl" && v=identical || v=DIFFERENT
  printf '%s\t%s\t%s rows\n' "$n: plain vs primary-key bounds" "$v" "$(wc -l < "$OUT/answers/$n-pk.jsonl" | tr -d ' ')" >> "$OUT/forms-compared.tsv"
  cp "$OUT/answers/$n-pk.jsonl" "$OUT/answers/$n.jsonl"
done
chq --format JSONEachRow -q "$(q_a_list)" > "$OUT/answers/a.jsonl"

if [ "$SOURCE" = standin ]; then
  # the fixture's answers computed from the design's meaning, apart from the SQL
  python3 -I "$HERE/smoke/fixture.py" check "$TEMPORALITY" "$OUT/answers" | tee "$OUT/fixture-check.txt" >&2 || echo "fixture check FAILED" >&2
fi
rm -f "$OUT"/answers/*-plain.jsonl "$OUT"/answers/*-pk.jsonl
[ "$SOURCE" = standin ] || rm -rf "$OUT/answers"   # only the stand-in answers are small and useful to keep

docker ps > "$OUT/docker-ps-after.txt"
python3 -I - "$OUT" <<PY
import json, sys
out = sys.argv[1]
f = lambda x: float(x)
cpu = lambda u1, s1, u0, s0: {"user": (u1 - u0) / 1e6, "sys": (s1 - s0) / 1e6}
rows = $TOTAL_ROWS
wall = f("$T_ALL") - f("$T0")
ch = cpu($CPU1_U, $CPU1_S, $CPU0_U, $CPU0_S)
res = {
  "run": "$RUN", "source": "$SOURCE", "temporality": "$TEMPORALITY", "gen_flags": "$GEN_FLAGS", "metric_rows_total": rows, "spans": $SPANS,
  "generator_wall_s_from_docker_run_to_exit": f("$T_GEN") - f("$T0"),
  "wall_s_to_all_points_in_clickhouse": wall, "points_per_s_over_the_load": rows / wall,
  "clickhouse_cpu_s_load": ch, "clickhouse_cpu_s_load_total": ch["user"] + ch["sys"],
  "clickhouse_cpu_s_per_million_points": (ch["user"] + ch["sys"]) / rows * 1e6,
  "clickhouse_peak_memory_bytes_load": $PEAK_LOAD,
  "collector_cpu_s_load": cpu($OT1_U, $OT1_S, $OT0_U, $OT0_S), "collector_peak_memory_bytes": $OT_PEAK,
  "settle_wait_s_incl_10s_idle": f("$T_S1") - f("$T_S0"),
  "clickhouse_cpu_s_settle": cpu($SETTLE_U, $SETTLE_S, $CPU1_U, $CPU1_S),
  "optimize_wall_s": f("$T_O1") - f("$T_O0"), "clickhouse_cpu_s_optimize": cpu($OPT_U, $OPT_S, $SETTLE_U, $SETTLE_S),
  "data_dir_bytes_whole": $DIR_ALL,
  "clickhouse_peak_memory_bytes_since_restart_after_queries": $PEAK_QUERY,
  "collector_counts": {"accepted": $ACCEPTED, "refused": $REFUSED, "send_failed": $SEND_FAILED, "enqueue_failed": $ENQ_FAILED, "sent": $SENT, "warn_or_error_log_lines": $WARNS},
}
json.dump(res, open(out + "/load.json", "w"), indent=1)
print(json.dumps(res, indent=1))
PY
echo "== done: $OUT" >&2
