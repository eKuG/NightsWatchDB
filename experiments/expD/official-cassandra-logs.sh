#!/bin/sh
# Part A: what the OpenTelemetry Collector's Cassandra exporter does with logs. A small deterministic
# log set goes through the Collector into one Cassandra node; the script then records the table the
# exporter created, how many rows it holds against how many records were sent, how many distinct
# primary keys the sent records had, and what CQL says to each of the seven log queries. No timing.
#
# usage: ./official-cassandra-logs.sh [RUN_LABEL]      (default label: run1; output results/cassandra-logs/RUN_LABEL)
# Needs Docker and python3 (JSON only) on the host. Everything it creates is named nwdb-expd-cas-*;
# containers, network and volumes are removed on exit, the images stay.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RUN=${1:-run1}
OUT=$HERE/results/cassandra-logs/$RUN

CAS_IMAGE=cassandra@sha256:2f273c245a9252da83fae68a926036c4ed7988c69a847c7b6e73e8f802eada31   # tag 5.0.9
OTEL_IMAGE=otel/opentelemetry-collector-contrib:0.166.0@sha256:3e18fe04181de50bdd72e23ad4a4d6214b54351e63d496f1c58127cc4541ad7f
GEN_IMAGE=nwdb-tracegen:expd
WC_IMAGE=nwdb-expd-cas-wirecount
HELPER_IMAGE=alpine:3.24.3
CAS=nwdb-expd-cas-cassandra
OT=nwdb-expd-cas-collector
GEN=nwdb-expd-cas-tracegen
NET=nwdb-expd-cas-net
VOL=nwdb-expd-cas-logs-data
OUTVOL=nwdb-expd-cas-logs-gen
GEN_FLAGS="--no-content --spans 3000 --seed 1 --window 24h --logs-per-span 2 --service-logs 20000"

die() { echo "error: $*" >&2; exit 1; }
cql() { docker exec -i "$CAS" cqlsh "$@"; }
cleanup() {
  docker rm -f "$CAS" "$OT" "$GEN" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker volume rm "$VOL" "$OUTVOL" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM
jget() { python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$1" "$2"; }
metrics() { docker run --rm --network "$NET" "$HELPER_IMAGE" wget -qO- "http://collector:8888/metrics"; }
msum() { metrics | grep "^$1" | awk '{s+=$NF} END{printf "%d", s}'; }

mkdir -p "$OUT"
others=$(docker ps --format '{{.Names}}' | grep -v '^nwdb-expd-' || true)
docker ps > "$OUT/docker-ps-before.txt"
[ -z "$others" ] || echo "note: other containers are running (no timing in this part): $others" >&2
cleanup
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$WC_IMAGE" "$HERE/cassandra-tools/wirecount" >/dev/null
{ echo "run $RUN $(date -u +%Y-%m-%dT%H:%M:%SZ)"; docker version --format 'docker {{.Server.Version}}';
  echo "gen flags: $GEN_FLAGS"; echo "cassandra: $CAS_IMAGE (5.0.9)"; echo "collector: $OTEL_IMAGE"; } > "$OUT/versions.txt"

echo "== start Cassandra (2 CPUs, 4 GB) and the Collector" >&2
docker network create "$NET" >/dev/null
docker volume create "$VOL" >/dev/null
docker volume create "$OUTVOL" >/dev/null
# Heap 2 GB (half of the container, the documented rule for a 4 GB machine); the image's start script
# otherwise sets the GC thread count from the 14 CPUs of the VM and the direct memory limit from the
# VM's memory, so both are set for the container's 2 CPUs and 4 GB.
docker run -d --name "$CAS" --network "$NET" --network-alias cassandra --cpus 2 --memory 4g --memory-swap 4g \
  -e MAX_HEAP_SIZE=2G -e JVM_EXTRA_OPTS="-XX:ParallelGCThreads=2 -XX:ConcGCThreads=1 -XX:MaxDirectMemorySize=768M" \
  -v "$VOL":/var/lib/cassandra "$CAS_IMAGE" >/dev/null
i=0; until cql -e 'select release_version from system.local' >/dev/null 2>&1; do i=$((i + 1)); [ $i -lt 180 ] || die "cassandra did not start"; sleep 2; done
cql -e 'select release_version from system.local' > "$OUT/cassandra-version.txt"
docker logs "$CAS" 2>&1 | grep -E 'Heap size|JVM Arguments' | sed 's/^.*JVM Arguments/JVM Arguments/' > "$OUT/cassandra-jvm.txt" || true
start_collector() {
  docker rm -f "$OT" >/dev/null 2>&1 || true
  docker run -d --name "$OT" --network "$NET" --network-alias collector \
    -v "$HERE/cassandra-logs/collector.yaml":/etc/otelcol-contrib/config.yaml:ro "$OTEL_IMAGE" >/dev/null
  i=0; until docker logs "$OT" 2>&1 | grep -q 'Everything is ready'; do
    [ "$(docker inspect -f '{{.State.Running}}' "$OT")" = true ] || return 1
    i=$((i + 1)); [ $i -lt 120 ] || return 1; sleep 1; done
}
# First start on an empty cluster, as the exporter's README implies it works. The exporter opens its
# session on the keyspace before it creates the keyspace, so on a cluster without it the start fails.
# That is recorded. The remedy is to create the keyspace with the exporter's own statement
# (createDatabaseSQL in its source, default replication) and start the Collector again.
if start_collector; then
  echo "first start on an empty cluster: ok" > "$OUT/first-start.txt"
else
  { echo "first start on an empty cluster: FAILED"; docker logs "$OT" 2>&1 | grep -E 'error|Error' | cut -c1-400; } > "$OUT/first-start.txt"
  cat "$OUT/first-start.txt" >&2
  cql -e "CREATE KEYSPACE IF NOT EXISTS otel WITH REPLICATION = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 };"
  echo "created the keyspace by hand with the exporter's own statement (SimpleStrategy, replication_factor 1)" >> "$OUT/first-start.txt"
  start_collector || { docker logs "$OT" 2>&1 | tail -20; die "collector did not start after creating the keyspace"; }
  echo "second start: ok" >> "$OUT/first-start.txt"
fi
# the exporter creates its schema when it starts
i=0; until [ "$(cql -e "select count(*) from system_schema.tables where keyspace_name='otel'" | awk 'NR==4{print $1}')" -ge 2 ] 2>/dev/null; do
  i=$((i + 1)); [ $i -lt 60 ] || break; sleep 1; done

echo "== load: tracegen $GEN_FLAGS" >&2
docker run --rm --name "$GEN" --network "$NET" -v "$OUTVOL":/out --entrypoint sh "$GEN_IMAGE" -c '
  mkdir /tmp/corpus && base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
  exec tracegen --corpus /tmp/corpus --otlp-endpoint "$0:4317" --compression gzip --logs-out-file /out/logs.bin "$@"
' collector $GEN_FLAGS > "$OUT/generator-summary.json" 2> "$OUT/generator.stderr" || die "tracegen failed: $(tail -3 "$OUT/generator.stderr")"
RECORDS=$(jget "$OUT/generator-summary.json" 'd["logs"]["records"]')
REJECTED=$(jget "$OUT/generator-summary.json" 'd["logs"]["rejected"]')
# wait until the Collector has exported everything it accepted and the row count has stopped moving
prev=-1; same=0; i=0
while [ $same -lt 5 ]; do
  n=$(cql -e 'select count(*) from otel.otel_logs' | awk 'NR==4{print $1}')
  if [ "$n" = "$prev" ]; then same=$((same + 1)); else same=0; fi
  prev=$n; i=$((i + 1)); [ $i -lt 600 ] || die "row count did not settle"; sleep 2
done
docker logs "$OT" > "$OUT/collector.log" 2>&1
metrics > "$OUT/collector-metrics.txt"
ACCEPTED=$(msum otelcol_receiver_accepted_log_records); REFUSED=$(msum otelcol_receiver_refused_log_records)
SENT=$(msum otelcol_exporter_sent_log_records); SEND_FAILED=$(msum otelcol_exporter_send_failed_log_records)
ENQ_FAILED=$(msum otelcol_exporter_enqueue_failed_log_records)
ERR_LINES=$(grep -cE '	(warn|error)	' "$OUT/collector.log" || true)
docker run --rm -v "$OUTVOL":/out "$WC_IMAGE" -logs /out/logs.bin > "$OUT/generator-keys.json"

echo "== schema, rows" >&2
cql -e 'describe keyspace otel' > "$OUT/describe-keyspace-otel.cql"
cql -e 'describe table otel.otel_logs' > "$OUT/describe-otel_logs.cql"
cql -e 'describe table otel.otel_spans' > "$OUT/describe-otel_spans.cql"
cql -e 'select count(*) from otel.otel_logs' > "$OUT/count-otel_logs.txt"
cql -e 'select count(*) from otel.otel_spans' > "$OUT/count-otel_spans.txt"
ROWS=$(awk 'NR==4{print $1}' "$OUT/count-otel_logs.txt")
cql -e "select spanid, severitynumber, count(*) from otel.otel_logs where spanid = '' group by spanid, severitynumber" > "$OUT/rows-without-span-id.txt" 2>&1 || true
cql -e "select count(*) from otel.otel_logs where spanid = '' allow filtering" > "$OUT/count-spanid-empty.txt" 2>&1 || true
cql -e "select count(*) from otel.otel_logs where severitynumber >= 17 allow filtering" > "$OUT/count-severity-17-up.txt" 2>&1 || true

echo "== the seven queries, as CQL" >&2
SERVICE=$(jget "$OUT/generator-summary.json" 'sorted(d["logs"]["by_service"].items(), key=lambda kv: -kv[1])[0][0]')
WORD=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_words"][len(d["logs"]["sample_words"])//2]["text"]')
PHRASE=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_phrase"]["text"]')
TRACE=$(jget "$OUT/generator-summary.json" 'd["logs"]["sample_traces"][1]["trace_id"]')
Q="$OUT/queries.cql"; : > "$Q"; : > "$OUT/queries-answers.txt"
runq() { # label, statement ; the answer (first lines) or the error goes to queries-answers.txt
  { echo "-- $1"; echo "$2"; } >> "$Q"
  { echo "### $1"; echo "$2"; docker exec -i "$CAS" cqlsh -e "$2" 2>&1 | head -12 | cut -c1-200; echo; } >> "$OUT/queries-answers.txt"
}
T=otel.otel_logs
runq "1 newest 100" "SELECT * FROM $T ORDER BY timestamp DESC LIMIT 100;"
runq "1 newest 100, ALLOW FILTERING" "SELECT * FROM $T ORDER BY timestamp DESC LIMIT 100 ALLOW FILTERING;"
runq "2 one service" "SELECT * FROM $T WHERE resourceattributes['service.name'] = '$SERVICE' ORDER BY timestamp DESC LIMIT 100;"
runq "2 one service, no ORDER BY, ALLOW FILTERING" "SELECT spanid, severitynumber, timestamp FROM $T WHERE resourceattributes['service.name'] = '$SERVICE' LIMIT 100 ALLOW FILTERING;"
runq "3 severity >= 17" "SELECT * FROM $T WHERE severitynumber >= 17 ORDER BY timestamp DESC LIMIT 100;"
runq "3 severity >= 17, no ORDER BY, ALLOW FILTERING" "SELECT spanid, severitynumber, timestamp FROM $T WHERE severitynumber >= 17 LIMIT 100 ALLOW FILTERING;"
runq "4 one trace" "SELECT * FROM $T WHERE traceid = '$TRACE' ORDER BY timestamp DESC LIMIT 100;"
runq "4 one trace, no ORDER BY, ALLOW FILTERING" "SELECT spanid, severitynumber, timestamp FROM $T WHERE traceid = '$TRACE' LIMIT 100 ALLOW FILTERING;"
runq "4 one trace, rows it holds (count)" "SELECT count(*) FROM $T WHERE traceid = '$TRACE' ALLOW FILTERING;"
runq "5 a word" "SELECT * FROM $T WHERE body LIKE '%$WORD%' ORDER BY timestamp DESC LIMIT 100;"
runq "5 a word, no ORDER BY, ALLOW FILTERING" "SELECT * FROM $T WHERE body LIKE '%$WORD%' LIMIT 100 ALLOW FILTERING;"
runq "5 a word, CONTAINS" "SELECT * FROM $T WHERE body CONTAINS '$WORD' LIMIT 100 ALLOW FILTERING;"
runq "6 a phrase" "SELECT * FROM $T WHERE body LIKE '%$PHRASE%' ORDER BY timestamp DESC LIMIT 100;"
runq "6 a phrase, ALLOW FILTERING" "SELECT * FROM $T WHERE body LIKE '%$PHRASE%' LIMIT 100 ALLOW FILTERING;"
runq "7 tenth page (OFFSET)" "SELECT * FROM $T ORDER BY timestamp DESC LIMIT 100 OFFSET 900;"
runq "7 tenth page (OFFSET, no ORDER BY)" "SELECT * FROM $T LIMIT 100 OFFSET 900;"
runq "indexes on the table" "SELECT index_name, kind, options FROM system_schema.indexes WHERE keyspace_name = 'otel';"
docker logs "$CAS" > "$OUT/cassandra.log" 2>&1

python3 -I - "$OUT" "$RECORDS" "$REJECTED" "$ROWS" "$ACCEPTED" "$REFUSED" "$SENT" "$SEND_FAILED" "$ENQ_FAILED" "$ERR_LINES" "$SERVICE" "$WORD" "$PHRASE" "$TRACE" <<'PY'
import json, sys
out, records, rejected, rows, acc, ref, sent, sf, ef, err, service, word, phrase, trace = sys.argv[1:]
k = json.load(open(out + "/generator-keys.json"))
res = {"records_sent_per_generator": int(records), "rejected_reported_to_generator": int(rejected),
       "rows_in_otel_logs": int(rows), "distinct_primary_keys_of_sent_records": k["distinct_primary_keys"],
       "rows_equal_distinct_keys": int(rows) == k["distinct_primary_keys"],
       "collector": {"accepted": int(acc), "refused": int(ref), "exporter_sent": int(sent), "exporter_send_failed": int(sf),
                     "exporter_enqueue_failed": int(ef), "warn_or_error_log_lines": int(err)},
       "wirecount_of_the_generator_output": k, "query_parameters": {"service": service, "word": word, "phrase": phrase, "trace_id": trace}}
json.dump(res, open(out + "/load.json", "w"), indent=1)
print(json.dumps(res, indent=1))
PY
echo "== done: results/cassandra-logs/$RUN" >&2
