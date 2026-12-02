#!/bin/sh
# Baseline for logs: dataset l1 of scripts/bench.sh loaded into ClickHouse through the OpenTelemetry
# Collector (ClickHouse exporter, its own schema), then the seven log queries over HTTP.
#
# usage: [SERVICE_LOGS=5000000] [ALLOW_OTHERS=0] [KEEP=0] ./official-l1.sh RUN_LABEL
#   RUN_LABEL names the result directory results/RUN_LABEL (for example run1, run2, smoke).
# Needs Docker and python3 (JSON and clock only) on the host. Everything it creates is named
# nwdb-expd-*; containers, network and volume are removed on exit, the images stay.
# All data stays in a Docker volume. Only small result files reach the host.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RUN=${1:?usage: official-l1.sh RUN_LABEL}
SERVICE_LOGS=${SERVICE_LOGS:-5000000}
ALLOW_OTHERS=${ALLOW_OTHERS:-0}
KEEP=${KEEP:-0}   # 1: leave the containers and the volume in place at the end (for looking around by hand)
OUT=$HERE/results/$RUN

CH_IMAGE=clickhouse/clickhouse-server:26.11.7.10@sha256:307d2af270723594bc712088f1dc752c57701966d3d161e3ef64816db9b7ea3e
OTEL_IMAGE=otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f
GEN_IMAGE=nwdb-tracegen:expd
CLIENT_IMAGE=nwdb-expd-chclient
HELPER_IMAGE=alpine:3.24.3
CH=nwdb-expd-clickhouse
OT=nwdb-expd-collector
GEN=nwdb-expd-tracegen
NET=nwdb-expd-net
VOL=nwdb-expd-data
CPUS=2
MEM=4g
GEN_FLAGS="--no-content --spans 30000 --seed 1 --window 24h --logs-per-span 2 --service-logs $SERVICE_LOGS"
# The time range the server's log queries cover: the generator's start and 25 hours later.
FROM_NS=1767225600000000000
TO_NS=1767315600000000000
R="Timestamp >= fromUnixTimestamp64Nano(toInt64($FROM_NS)) AND Timestamp < fromUnixTimestamp64Nano(toInt64($TO_NS))"

die() { echo "error: $*" >&2; exit 1; }
chq() { docker exec -i "$CH" clickhouse-client "$@"; }
now() { python3 -I -c 'import time; print("%.3f" % time.time())'; }
# jget FILE 'python expression over d' (the generator summary)
jget() { python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$1" "$2"; }
cg() { docker exec "$CH" cat "/sys/fs/cgroup/$1"; }
cpu_field() { cg cpu.stat | awk -v k="$1" '$1 == k {print $2}'; }
# "user_usec system_usec" of the (shell-less) collector container, as the cgroup of the Docker VM shows it
ot_cpu() {
  id=$(docker inspect -f '{{.Id}}' "$OT")
  docker run --rm --privileged --pid=host "$HELPER_IMAGE" nsenter -t 1 -m -- sh -c '
    f=$(find /sys/fs/cgroup -maxdepth 4 -name cpu.stat -path "*'"$id"'*" | head -1)
    echo $(grep -E "^(user_usec|system_usec)" "$f" | cut -d" " -f2)'
}
metrics() { docker exec "$CH" wget -qO- "http://collector:8888/metrics"; }
msum() { metrics | grep "^$1" | awk '{s+=$NF} END{printf "%d", s}'; }

cleanup() {
  docker rm -f "$CH" "$OT" "$GEN" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker volume rm "$VOL" >/dev/null 2>&1 || true
}
[ "$KEEP" = 1 ] || trap cleanup EXIT
trap 'exit 130' INT TERM

command -v docker >/dev/null || die "docker is required"
command -v python3 >/dev/null || die "python3 is required"
mkdir -p "$OUT"
others=$(docker ps --format '{{.Names}}' | grep -v '^nwdb-expd-' || true)
docker ps > "$OUT/docker-ps-before.txt"
if [ -n "$others" ] && [ "$ALLOW_OTHERS" != 1 ]; then die "other containers are running: $others (stop them, or ALLOW_OTHERS=1 for a smoke run)"; fi
cleanup   # nothing of an earlier run may remain
docker image inspect "$CH_IMAGE" >/dev/null 2>&1 || docker pull -q "$CH_IMAGE" >/dev/null
docker image inspect "$OTEL_IMAGE" >/dev/null 2>&1 || docker pull -q "$OTEL_IMAGE" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$CLIENT_IMAGE" "$HERE/clickhouse-logs/chclient" >/dev/null
{ echo "run $RUN $(date -u +%Y-%m-%dT%H:%M:%SZ)"; docker version --format 'docker {{.Server.Version}}';
  docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes in the VM'; echo "gen flags: $GEN_FLAGS";
  echo "clickhouse: $CH_IMAGE"; echo "collector: $OTEL_IMAGE"; } > "$OUT/versions.txt"

echo "== start ClickHouse ($CPUS CPUs, $MEM) and the Collector" >&2
docker network create "$NET" >/dev/null
docker volume create "$VOL" >/dev/null
# CLICKHOUSE_SKIP_USER_SETUP=1 lets the Collector (another container) log in as the passwordless default
# user on the private network. No server setting is changed. --memory-swap equal to --memory as in bench.sh.
docker run -d --name "$CH" --network "$NET" --network-alias clickhouse --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" \
  --ulimit nofile=262144:262144 -e CLICKHOUSE_SKIP_USER_SETUP=1 -v "$VOL":/var/lib/clickhouse "$CH_IMAGE" >/dev/null
i=0; until chq -q 'select 1' >/dev/null 2>&1; do i=$((i + 1)); [ $i -lt 120 ] || die "clickhouse did not start"; sleep 1; done
chq -q 'select version()' > "$OUT/clickhouse-version.txt"
docker run -d --name "$OT" --network "$NET" --network-alias collector \
  -v "$HERE/clickhouse-logs/collector.yaml":/etc/otelcol-contrib/config.yaml:ro "$OTEL_IMAGE" >/dev/null
i=0; until docker logs "$OT" 2>&1 | grep -q 'Everything is ready'; do
  i=$((i + 1)); [ $i -lt 120 ] || { docker logs "$OT" 2>&1 | tail -20; die "collector did not start"; }; sleep 1; done
# the exporter has created its tables by now (create_schema); on the first insert at the latest
i=0; until [ "$(chq -q "select count() from system.tables where database='otel' and name in ('otel_logs','otel_traces')")" = 2 ]; do
  i=$((i + 1)); [ $i -lt 60 ] || break; sleep 1; done
chq -q 'show create table otel.otel_logs' --format TSVRaw > "$OUT/ddl-otel_logs.sql" || true

echo "== load: tracegen $GEN_FLAGS" >&2
CPU0_U=$(cpu_field user_usec); CPU0_S=$(cpu_field system_usec)
set -- $(ot_cpu); OT0_U=$1; OT0_S=$2
T0=$(now)
docker run --rm --name "$GEN" --network "$NET" --entrypoint sh "$GEN_IMAGE" -c '
  mkdir /tmp/corpus && base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
  exec tracegen --corpus /tmp/corpus --otlp-endpoint "$0:4317" --compression gzip "$@"
' collector $GEN_FLAGS > "$OUT/generator-summary.json" 2> "$OUT/generator.stderr" || die "tracegen failed: $(tail -3 "$OUT/generator.stderr")"
T_GEN=$(now)
RECORDS=$(jget "$OUT/generator-summary.json" 'd["logs"]["records"]')
REJECTED=$(jget "$OUT/generator-summary.json" 'd["logs"]["rejected"]')
SPANS=$(jget "$OUT/generator-summary.json" 'd["spans"]')
# poll once a second until both tables hold everything that was sent
T_LOGS=""
while :; do
  nl=$(chq -q 'select count() from otel.otel_logs'); ns=$(chq -q 'select count() from otel.otel_traces')
  if [ -z "$T_LOGS" ] && [ "$nl" = "$RECORDS" ]; then T_LOGS=$(now); fi
  [ "$nl" = "$RECORDS" ] && [ "$ns" = "$SPANS" ] && break
  [ "$(python3 -I -c "import time; print(int(time.time() - $T0 > 3600))")" = 0 ] || die "load did not finish: logs $nl of $RECORDS, spans $ns of $SPANS"
  sleep 1
done
T_ALL=$(now)
CPU1_U=$(cpu_field user_usec); CPU1_S=$(cpu_field system_usec)
PEAK_LOAD=$(cg memory.peak)
set -- $(ot_cpu); OT1_U=$1; OT1_S=$2
docker logs "$OT" > "$OUT/collector.log" 2>&1
metrics > "$OUT/collector-metrics-after-load.txt"
sleep 3   # the queue and counters are quiescent; read the collector's own counts
REFUSED=$(msum otelcol_receiver_refused_log_records); SEND_FAILED=$(msum otelcol_exporter_send_failed_log_records)
ENQ_FAILED=$(msum otelcol_exporter_enqueue_failed_log_records); SENT=$(msum otelcol_exporter_sent_log_records)
ACCEPTED=$(msum otelcol_receiver_accepted_log_records)
WARNS=$(grep -cE '	(warn|error)	' "$OUT/collector.log" || true)

echo "== settle: no merge for 10 s in a row" >&2
T_S0=$(now); ok=0
while [ $ok -lt 10 ]; do
  if [ "$(chq -q 'select count() from system.merges')" = 0 ]; then ok=$((ok + 1)); else ok=0; fi
  sleep 1
done
T_S1=$(now)
SETTLE_U=$(cpu_field user_usec); SETTLE_S=$(cpu_field system_usec)
set -- $(ot_cpu); OT2_U=$1; OT2_S=$2
docker stop "$OT" >/dev/null   # the loader is done; ClickHouse is alone from here on

sizes() { # label: one JSON line, active parts of otel_logs
  chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT '$1' AS state, count() AS parts, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk,
    sum(data_compressed_bytes) AS data_compressed_bytes, sum(data_uncompressed_bytes) AS data_uncompressed_bytes,
    sum(secondary_indices_compressed_bytes) AS indices_compressed_bytes, sum(secondary_indices_uncompressed_bytes) AS indices_uncompressed_bytes,
    sum(marks_bytes) AS marks_bytes, sum(primary_key_bytes_in_memory) AS primary_key_bytes
  FROM system.parts WHERE database = 'otel' AND table = 'otel_logs' AND active"
}
sizes "after load, merges idle" > "$OUT/sizes.jsonl"
chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT 'index' AS kind, name, type, data_compressed_bytes, data_uncompressed_bytes, marks_bytes
  FROM system.data_skipping_indices WHERE database = 'otel' AND table = 'otel_logs' ORDER BY name" > "$OUT/indices.jsonl"
chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT column, sum(column_data_compressed_bytes) AS compressed, sum(column_data_uncompressed_bytes) AS uncompressed
  FROM system.parts_columns WHERE database = 'otel' AND table = 'otel_logs' AND active GROUP BY column ORDER BY compressed DESC" > "$OUT/columns-before-optimize.jsonl"

echo "== OPTIMIZE TABLE ... FINAL (as experiment A did)" >&2
T_O0=$(now)
chq -q 'OPTIMIZE TABLE otel.otel_logs FINAL' --receive_timeout=3600 --send_timeout=3600
while [ "$(chq -q 'select count() from system.merges')" != 0 ]; do sleep 1; done
T_O1=$(now)
OPT_U=$(cpu_field user_usec); OPT_S=$(cpu_field system_usec)
sizes "after OPTIMIZE FINAL" >> "$OUT/sizes.jsonl"
chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT 'index' AS kind, name, type, data_compressed_bytes, data_uncompressed_bytes, marks_bytes
  FROM system.data_skipping_indices WHERE database = 'otel' AND table = 'otel_logs' ORDER BY name" > "$OUT/indices-after-optimize.jsonl"
chq --format JSONEachRow --output_format_json_quote_64bit_integers=0 -q "
  SELECT column, sum(column_data_compressed_bytes) AS compressed, sum(column_data_uncompressed_bytes) AS uncompressed
  FROM system.parts_columns WHERE database = 'otel' AND table = 'otel_logs' AND active GROUP BY column ORDER BY compressed DESC" > "$OUT/columns-after-optimize.jsonl"
DIR_ALL=$(docker exec "$CH" du -sb /var/lib/clickhouse | cut -f1)
TBL_PATH=$(chq -q "select arrayJoin(data_paths) from system.tables where database='otel' and name='otel_logs'")
DIR_TBL=$(docker exec "$CH" du -sb "$TBL_PATH" | cut -f1)
DIR_TRACES=$(docker exec "$CH" du -sb "$(chq -q "select arrayJoin(data_paths) from system.tables where database='otel' and name='otel_traces'")" | cut -f1)

# parameters: the same rule as querybench (busiest service among the newest 1000 logs, ties by name),
# trace ids, word and phrase from the generator summary (the word is the middle of the three samples)
SERVICE=$(chq -q "select ServiceName from (select ServiceName, count() c from (select ServiceName from otel.otel_logs where $R order by Timestamp desc limit 1000) group by ServiceName) order by c desc, ServiceName limit 1")
WORD=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_words"][len(d["logs"]["sample_words"])//2]["text"]')
PHRASE=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_phrase"]["text"]')
W1=${PHRASE% *}; W2=${PHRASE#* }
IDS=$(jget "$OUT/generator-summary.json" '" ".join(t["trace_id"] for t in d["logs"]["sample_traces"])')
chq --format TSV -q "select toUnixTimestamp64Nano(Timestamp) from otel.otel_logs where $R order by Timestamp desc limit 1 offset 899" > "$OUT/.t9"
T9=$(cat "$OUT/.t9"); rm -f "$OUT/.t9"
printf '{"service":"%s","word":"%s","phrase":"%s","trace_ids":"%s","from_ns":%s,"to_ns":%s,"page9_last_row_ns":%s}\n' \
  "$SERVICE" "$WORD" "$PHRASE" "$IDS" "$FROM_NS" "$TO_NS" "$T9" > "$OUT/params.json"
if [ "$SERVICE_LOGS" = 5000000 ]; then
  # the values in the server's result file (docs/benchmarks/server/20261202T131827Z-4d067b2d4f-l1-small.md)
  EXP='{"service":"sales-copilot","trace_ids":["e0cb9be709df61cace697560442c007e","1f5800d20d55fe7152d4306c634c564f","09a755120e9baec6d251fdc01c3e12fd","0205d7fef000c597f4af51be452410f5","1fb58cfa5f50848ebf37556bf5221c38"],"word":"get","phrase":"mistral large"}'
  GOT="{\"service\":\"$SERVICE\",\"trace_ids\":[\"$(echo "$IDS" | sed 's/ /","/g')\"],\"word\":\"$WORD\",\"phrase\":\"$PHRASE\"}"
  [ "$EXP" = "$GOT" ] && echo "parameters equal the server's: yes" > "$OUT/params-check.txt" ||
    { echo "parameters equal the server's: NO"; echo "server: $EXP"; echo "here:   $GOT"; } > "$OUT/params-check.txt"
  cat "$OUT/params-check.txt" >&2
fi

echo "== counts against the generator" >&2
: > "$OUT/counts.tsv"
pair() { # name, expected, actual
  [ "$2" = "$3" ] && v=equal || v=DIFFERENT
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$v" >> "$OUT/counts.tsv"
}
cnt() { chq -q "select count() from otel.otel_logs where $1"; }
pair "all records (count())" "$RECORDS" "$(chq -q 'select count() from otel.otel_logs')"
pair "records inside the query time range" "$RECORDS" "$(cnt "$R")"
pair "service $SERVICE" "$(jget "$OUT/generator-summary.json" "d['logs']['by_service']['$SERVICE']")" "$(cnt "ServiceName = '$SERVICE'")"
pair "SeverityNumber >= 17 (error_records)" "$(jget "$OUT/generator-summary.json" 'd["logs"]["error_records"]')" "$(cnt 'SeverityNumber >= 17')"
pair "SeverityText = 'ERROR' (error_records)" "$(jget "$OUT/generator-summary.json" 'd["logs"]["error_records"]')" "$(cnt "SeverityText = 'ERROR'")"
pair "records with a trace id (with_trace_id)" "$(jget "$OUT/generator-summary.json" 'd["logs"]["with_trace_id"]')" "$(cnt "TraceId != ''")"
n=0
for id in $IDS; do
  pair "trace $id" "$(jget "$OUT/generator-summary.json" "d['logs']['sample_traces'][$n]['logs']")" "$(cnt "TraceId = '$id'")"
  n=$((n + 1))
done
WREC=$(jget "$OUT/generator-summary.json" "[w['records'] for w in d['logs']['sample_words'] if w['text']=='$WORD'][0]")
PREC=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_phrase"]["records"]')
WORD_Q="hasToken(lower(Body), '$WORD')"
PH_Q="hasPhrase(lower(Body), '$PHRASE')"
PH_Q2="hasAllTokens(lower(Body), ['$W1', '$W2']) AND match(Body, '(^|[^[:alnum:]])$W1[^[:alnum:]]+$W2(\$|[^[:alnum:]])')"
PH_Q3="hasAllTokens(lower(Body), ['$W1', '$W2']) AND position(Body, '$PHRASE') > 0"
pair "word '$WORD': hasToken(lower(Body), ...)" "$WREC" "$(cnt "$WORD_Q")"
pair "word '$WORD': hasAllTokens(lower(Body), ...)" "$WREC" "$(cnt "hasAllTokens(lower(Body), '$WORD')")"
pair "word '$WORD': Body ILIKE '%$WORD%'" "$WREC" "$(cnt "Body ILIKE '%$WORD%'")"
pair "phrase '$PHRASE': hasPhrase(lower(Body), ...)" "$PREC" "$(cnt "$PH_Q")"
pair "phrase '$PHRASE': hasAllTokens AND match (adjacent, any separator)" "$PREC" "$(cnt "$PH_Q2")"
pair "phrase '$PHRASE': hasAllTokens AND position (one space)" "$PREC" "$(cnt "$PH_Q3")"
pair "phrase '$PHRASE': Body ILIKE '%$PHRASE%'" "$PREC" "$(cnt "Body ILIKE '%$PHRASE%'")"
# explains, to show the indexes are used
{ echo "-- word"; chq -q "EXPLAIN indexes = 1 SELECT * FROM otel.otel_logs WHERE $R AND $WORD_Q ORDER BY Timestamp DESC LIMIT 100";
  echo "-- phrase"; chq -q "EXPLAIN indexes = 1 SELECT * FROM otel.otel_logs WHERE $R AND $PH_Q ORDER BY Timestamp DESC LIMIT 100";
  echo "-- trace"; chq -q "EXPLAIN indexes = 1 SELECT * FROM otel.otel_logs WHERE $R AND TraceId = '$(echo "$IDS" | cut -d' ' -f1)' ORDER BY Timestamp DESC LIMIT 100";
  echo "-- newest, plain order"; chq -q "EXPLAIN SELECT * FROM otel.otel_logs WHERE $R ORDER BY Timestamp DESC LIMIT 100";
  echo "-- newest, primary-key order"; chq -q "EXPLAIN SELECT * FROM otel.otel_logs WHERE $R ORDER BY toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC LIMIT 100"; } > "$OUT/explain.txt" 2>&1 || true

echo "== restart ClickHouse (the server's queries also run on a restarted server)" >&2
docker restart -t 60 "$CH" >/dev/null
i=0; until chq -q 'select 1' >/dev/null 2>&1; do i=$((i + 1)); [ $i -lt 300 ] || die "clickhouse did not restart"; sleep 1; done
[ "$(chq -q 'select count() from otel.otel_logs')" = "$RECORDS" ] || die "records missing after the restart"

echo "== queries: 20 warm-up, 200 timed, one at a time" >&2
: > "$OUT/queries.jsonl"; : > "$OUT/queries.sql"
# one -sql flag per query (POSIX sh has no arrays, so the list is rebuilt in place)
q_run() { # name, queries...
  name=$1; shift
  { echo "-- $name"; for q in "$@"; do echo "$q;"; done; echo; } >> "$OUT/queries.sql"
  for q in "$@"; do set -- "$@" -sql "$q"; shift; done
  docker run --rm --network "$NET" "$CLIENT_IMAGE" -addr clickhouse:8123 -kind "$name" "$@" >> "$OUT/queries.jsonl"
}
SEL="SELECT * FROM otel_logs"
PK="toStartOfFiveMinutes(Timestamp) DESC, Timestamp DESC"
q_run 1_newest_plain "$SEL WHERE $R ORDER BY Timestamp DESC LIMIT 100"
q_run 1_newest_pkorder "$SEL WHERE $R ORDER BY $PK LIMIT 100"
q_run 2_service_plain "$SEL WHERE $R AND ServiceName = '$SERVICE' ORDER BY Timestamp DESC LIMIT 100"
q_run 2_service_pkorder "$SEL WHERE $R AND ServiceName = '$SERVICE' ORDER BY $PK LIMIT 100"
q_run 3_errors_plain "$SEL WHERE $R AND SeverityNumber >= 17 ORDER BY Timestamp DESC LIMIT 100"
q_run 3_errors_pkorder "$SEL WHERE $R AND SeverityNumber >= 17 ORDER BY $PK LIMIT 100"
set --; for id in $IDS; do set -- "$@" "$SEL WHERE $R AND TraceId = '$id' ORDER BY Timestamp DESC LIMIT 100"; done
q_run 4_trace "$@"
q_run 5_word_index "$SEL WHERE $R AND $WORD_Q ORDER BY Timestamp DESC LIMIT 100"
q_run 5_word_ilike "$SEL WHERE $R AND Body ILIKE '%$WORD%' ORDER BY Timestamp DESC LIMIT 100"
q_run 6_phrase_hasphrase "$SEL WHERE $R AND $PH_Q ORDER BY Timestamp DESC LIMIT 100"
q_run 6_phrase_tokens_match "$SEL WHERE $R AND $PH_Q2 ORDER BY Timestamp DESC LIMIT 100"
q_run 6_phrase_ilike "$SEL WHERE $R AND Body ILIKE '%$PHRASE%' ORDER BY Timestamp DESC LIMIT 100"
q_run 7_page10_offset_plain "$SEL WHERE $R ORDER BY Timestamp DESC LIMIT 100 OFFSET 900"
q_run 7_page10_offset_pkorder "$SEL WHERE $R ORDER BY $PK LIMIT 100 OFFSET 900"
q_run 7_page10_keyset "$SEL WHERE $R AND Timestamp < fromUnixTimestamp64Nano(toInt64($T9)) ORDER BY Timestamp DESC LIMIT 100"
PEAK_QUERY=$(cg memory.peak)

# the same answers from the two forms of a query? Compare the timestamps of the rows they return.
same() { # label, query a, query b
  a=$(chq -q "SELECT toUnixTimestamp64Nano(Timestamp) FROM ($2)" --format TSV | cksum); b=$(chq -q "SELECT toUnixTimestamp64Nano(Timestamp) FROM ($3)" --format TSV | cksum)
  [ "$a" = "$b" ] && v=identical || v=DIFFERENT; printf '%s\t%s\n' "$1" "$v" >> "$OUT/forms-compared.tsv"
}
: > "$OUT/forms-compared.tsv"
B="SELECT * FROM otel.otel_logs WHERE $R"
same "newest: plain order vs primary-key order" "$B ORDER BY Timestamp DESC LIMIT 100" "$B ORDER BY $PK LIMIT 100"
same "service: plain order vs primary-key order" "$B AND ServiceName = '$SERVICE' ORDER BY Timestamp DESC LIMIT 100" "$B AND ServiceName = '$SERVICE' ORDER BY $PK LIMIT 100"
same "errors: plain order vs primary-key order" "$B AND SeverityNumber >= 17 ORDER BY Timestamp DESC LIMIT 100" "$B AND SeverityNumber >= 17 ORDER BY $PK LIMIT 100"
same "page 10: OFFSET 900 vs keyset" "$B ORDER BY Timestamp DESC LIMIT 100 OFFSET 900" "$B AND Timestamp < fromUnixTimestamp64Nano(toInt64($T9)) ORDER BY Timestamp DESC LIMIT 100"
same "word: index vs ILIKE" "$B AND $WORD_Q ORDER BY Timestamp DESC LIMIT 100" "$B AND Body ILIKE '%$WORD%' ORDER BY Timestamp DESC LIMIT 100"
same "phrase: hasPhrase vs tokens+match" "$B AND $PH_Q ORDER BY Timestamp DESC LIMIT 100" "$B AND $PH_Q2 ORDER BY Timestamp DESC LIMIT 100"

# ties: the sort key is not unique (records of a burst share one millisecond), so a page boundary can fall inside
# a group of equal timestamps. Rows newer than the last row of page 9 and rows equal to it:
chq --format TSV -q "SELECT countIf(Timestamp > fromUnixTimestamp64Nano(toInt64($T9))), countIf(Timestamp = fromUnixTimestamp64Nano(toInt64($T9))) FROM otel.otel_logs WHERE $R" > "$OUT/page9-ties.tsv"
# does the same query give the same rows twice? (all columns hashed)
repeat() { a=$(chq -q "SELECT * FROM ($2) FORMAT TSV" | cksum); b=$(chq -q "SELECT * FROM ($2) FORMAT TSV" | cksum); [ "$a" = "$b" ] && v=identical || v=DIFFERENT; printf '%s\t%s\n' "$1" "$v" >> "$OUT/repeat.tsv"; }
: > "$OUT/repeat.tsv"
repeat "newest 100, run twice" "$B ORDER BY Timestamp DESC LIMIT 100"
repeat "page 10 OFFSET 900, run twice" "$B ORDER BY Timestamp DESC LIMIT 100 OFFSET 900"
repeat "page 10 keyset, run twice" "$B AND Timestamp < fromUnixTimestamp64Nano(toInt64($T9)) ORDER BY Timestamp DESC LIMIT 100"

docker ps > "$OUT/docker-ps-after.txt"
python3 -I - "$OUT" <<PY
import json, sys
out = sys.argv[1]
f = lambda x: float(x)
cpu = lambda u1, s1, u0, s0: {"user": (u1 - u0) / 1e6, "sys": (s1 - s0) / 1e6}
recs, spans = $RECORDS, $SPANS
wall_all = f("$T_ALL") - f("$T0"); wall_logs = f("$T_LOGS") - f("$T0")
ch = cpu($CPU1_U, $CPU1_S, $CPU0_U, $CPU0_S)
res = {
  "run": "$RUN", "gen_flags": "$GEN_FLAGS", "records": recs, "rejected_by_collector_reported_to_generator": $REJECTED, "spans": spans,
  "generator_elapsed_s": json.load(open(out + "/generator-summary.json")).get("elapsed_seconds"),
  "generator_wall_s_from_docker_run_to_exit": f("$T_GEN") - f("$T0"),
  "wall_s_to_all_logs_and_spans_in_clickhouse": wall_all, "wall_s_to_all_logs_in_clickhouse": wall_logs,
  "records_per_s_over_the_load": recs / wall_all, "records_per_s_logs_only_wall": recs / wall_logs,
  "clickhouse_cpu_s_load": ch, "clickhouse_cpu_s_load_total": ch["user"] + ch["sys"],
  "clickhouse_cpu_s_per_million_records": (ch["user"] + ch["sys"]) / recs * 1e6,
  "clickhouse_peak_memory_bytes_load": $PEAK_LOAD,
  "collector_cpu_s_load": cpu($OT1_U, $OT1_S, $OT0_U, $OT0_S),
  "settle_wait_s_incl_10s_idle": f("$T_S1") - f("$T_S0"),
  "clickhouse_cpu_s_settle": cpu($SETTLE_U, $SETTLE_S, $CPU1_U, $CPU1_S),
  "collector_cpu_s_settle": cpu($OT2_U, $OT2_S, $OT1_U, $OT1_S),
  "optimize_wall_s": f("$T_O1") - f("$T_O0"), "clickhouse_cpu_s_optimize": cpu($OPT_U, $OPT_S, $SETTLE_U, $SETTLE_S),
  "data_dir_bytes_whole": $DIR_ALL, "data_dir_bytes_otel_logs": $DIR_TBL, "data_dir_bytes_otel_traces": $DIR_TRACES,
  "clickhouse_peak_memory_bytes_since_restart_after_queries": $PEAK_QUERY,
  "collector_counts": {"accepted": $ACCEPTED, "refused": $REFUSED, "send_failed": $SEND_FAILED, "enqueue_failed": $ENQ_FAILED, "sent": $SENT, "warn_or_error_log_lines": $WARNS},
}
json.dump(res, open(out + "/load.json", "w"), indent=1)
print(json.dumps(res, indent=1))
PY
echo "== done: $OUT" >&2
