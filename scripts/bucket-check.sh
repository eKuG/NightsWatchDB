#!/bin/sh
# End-to-end check of bucket mode: the server keeps its manifest and parts in an
# object store (the Azurite emulator here) and a node with an empty disk can
# take the bucket over. It builds the server and generator images, ingests a
# small hand-written set of spans, logs, metric points and one annotation and a
# small profiles run of the load generator, records
# the answers of fixed queries (HTTP API and psql), and then checks that
#   - the bucket holds exactly the parts the newest manifest names;
#   - a second server on an empty disk is refused without --take-over, and the
#     bucket is not touched by it;
#   - after the first server is stopped and its disk is gone, a server on a new
#     empty disk with --take-over answers every query exactly as recorded and
#     uploads nothing;
#   - a database in bucket mode is not started in local mode;
#   - of two writers the older one stops by itself, and the newer one is whole;
#   - with a tiny --local-bytes the parts leave the local disk, the answers do
#     not change, and the bucket serves the reads;
#   - --discard-local-log has no effect when it comes from the environment.
#   - a server on the local disk only, given the same input, answers the same
#     29 queries as the bucket-mode server does (so bucket mode is compared with
#     the reference too, not only with itself);
#   - a server with compaction on and a short --retention, over a bucket of its
#     own, merges and uploads, deletes the objects of the parts it removed, and
#     leaves the bucket holding exactly the parts its newest manifest names,
#     while the answers about data that did not expire do not change.
# Every recorded answer's HTTP status is checked too: 200, or 404 for the one
# query about a trace that does not exist.
# Negative checks are as many as positive ones. Compaction is off in every
# server but the one of the last phase but one, so that the bucket's contents do
# not change under the other checks.
#
# Azurite does not create the storage container and the database does not
# either: this script does. Its account key is read at run time out of the
# Azurite image (it is a constant in the emulator's own source) and kept in a
# shell variable; it is never written to a file. Everything the script creates
# (containers, network, volumes) is removed on exit; the images stay. See
# scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
GEN_IMAGE=nwdb-tracegen:e2e
PSQL_IMAGE=postgres:17-alpine
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
case $(uname -m) in
  arm64 | aarch64) AZURITE_IMAGE=mcr.microsoft.com/azure-storage/azurite:3.38.0-arm64 ;;
  *) AZURITE_IMAGE=mcr.microsoft.com/azure-storage/azurite:3.38.0-amd64 ;;
esac
NAME=nwdb-bucket-$$
AZ=$NAME-azurite
COLL=$NAME-collector
ACCOUNT=devstoreaccount1
CONT=nwdbcheck
PREFIX=db
DATA=/var/lib/nightswatchdb
OUT=$(mktemp -d)
AZ_KEY=
export AZ_KEY

# Every timestamp is inside one two-hour window: 2026-01-01T00:00:00Z plus a few
# minutes (nanoseconds). Metric points are at T + 60 s and T + 120 s.
T=1767225600000000000
TE=$((T + 3600000000000))
P1=$((T + 60000000000))
P2=$((T + 120000000000))
SPAN_AT=$((T + 1000000000))
TR="from=$T&to=$TE"

cleanup() {
  ids=$(docker ps -aq --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  vols=$(docker volume ls -q --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$vols" ] || docker volume rm $vols >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() {
  echo "FAIL: $*" >&2
  for c in $(docker ps -aq --filter "name=$NAME-server" 2>/dev/null); do
    echo "--- last log lines of $(docker inspect -f '{{.Name}}' "$c")" >&2
    docker logs --tail 8 "$c" >&2 2>&1 || true
  done
  exit 1
}

# --- helpers ---------------------------------------------------------------------

N=0
BAD=0

# check LABEL GOT WANT: one line per check; a wrong answer is counted and the
# script goes on, so that one run shows every wrong answer.
check() {
  N=$((N + 1))
  if [ "$2" = "$3" ]; then
    echo "ok: $1"
  else
    BAD=$((BAD + 1))
    echo "FAIL: $1: got '$2', want '$3'"
  fi
}

# has TEXT NEEDLE: yes or no.
has() {
  case $1 in *"$2"*) echo yes ;; *) echo no ;; esac
}

# jnum TEXT KEY: the first number after "KEY": in TEXT.
jnum() {
  printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | head -n 1 | cut -d: -f2
}

# psql_run SERVER STATEMENT
psql_run() {
  docker run --rm --name "$NAME-psql" --network "$NAME" -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql -h "$1" -p 4322 -U any -d nwdb -X -A -t -v ON_ERROR_STOP=1 -c "$2"
}

# sq SERVER STATEMENT: the rows, joined with commas (NULL is an empty field).
sq() {
  r=$(psql_run "$1" "$2") || fail "psql failed: $2"
  printf '%s' "$r" | tr '\n' ','
}

# up CONTAINER VOLUME ARGS...: a server in bucket mode on the volume. Sets API
# to its published HTTP address. A server that is expected to refuse to start
# is not waited for (see ready).
up() {
  cn=$1
  vol=$2
  shift 2
  docker run -d --name "$cn" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -e AZURE_STORAGE_USE_EMULATOR=true -e "AZURITE_BLOB_STORAGE_URL=http://$AZ:10000" \
    -v "$vol":$DATA -p 127.0.0.1::4320 "$SERVER_IMAGE" \
    $COMPACT_FLAGS "$@" >/dev/null
  API=$(docker port "$cn" 4320/tcp 2>/dev/null | head -n 1)
}
COMPACT_FLAGS=--no-compaction
BUCKET_ARGS="--object-store az://$CONT/$PREFIX"

# ready CONTAINER: waits until the server answers, or fails the run.
ready() {
  i=0
  until curl -fsS "http://$(docker port "$1" 4320/tcp 2>/dev/null | head -n 1)/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "$1 did not become ready"
    [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ] || fail "$1 stopped while it was starting"
    sleep 0.5
  done
  API=$(docker port "$1" 4320/tcp | head -n 1)
}

# wait_exit CONTAINER SECONDS: 0 when the container has exited within the time.
wait_exit() {
  i=0
  while [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ]; do
    i=$((i + 1))
    [ "$i" -le "$2" ] || return 1
    sleep 1
  done
}

exit_code() { docker inspect -f '{{.State.ExitCode}}' "$1"; }

# logs_tail CONTAINER LINES: the last lines of its output on one line.
logs_tail() { docker logs --tail "$2" "$1" 2>&1 | tr '\n' '|'; }

# stats API: the stats document.
stats() { curl -fsS "http://$1/api/v1/stats" || fail "GET stats failed"; }

# wait_flushed [N]: nothing of the ingested data is buffered any more, and at
# least N flushes (default 1) have been made.
wait_flushed() {
  i=0
  while :; do
    st=$(stats "$API")
    z=0
    for k in buffered_bytes metrics_buffered logs_buffered annotations_buffered profiles_buffered; do
      [ "$(jnum "$st" $k)" = 0 ] || z=1
    done
    [ "$z" = 0 ] && [ "$(jnum "$st" flushes)" -ge "${1:-1}" ] && break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "nothing was flushed within 150 s: $st"
    sleep 1
  done
}

# The server takes OTLP over gRPC only. A Collector takes JSON over HTTP from
# curl and forwards it, unchanged and without a queue, to the server.
start_collector() {
  docker rm -f -v "$COLL" >/dev/null 2>&1 || true
  docker run -d --name "$COLL" --network "$NAME" -p 127.0.0.1::4318 "$COLLECTOR_IMAGE" --config "yaml:
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
exporters:
  otlp:
    endpoint: $1:4317
    tls:
      insecure: true
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false
service:
  pipelines:
    traces: {receivers: [otlp], exporters: [otlp]}
    logs: {receivers: [otlp], exporters: [otlp]}
    metrics: {receivers: [otlp], exporters: [otlp]}
" >/dev/null
  COLLECTOR=$(docker port "$COLL" 4318/tcp | head -n 1)
  i=0
  until curl -fsS -o /dev/null -H 'Content-Type: application/json' -d '{}' "http://$COLLECTOR/v1/traces" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -le 120 ] || { docker logs "$COLL" 2>&1 | tail -n 20 >&2; fail "the Collector did not become ready"; }
    sleep 0.5
  done
}

stop_collector() { docker rm -f -v "$COLL" >/dev/null 2>&1 || true; }

# send SIGNAL JSON: the Collector must answer 200 with no partial success, which
# means the server stored the data.
send() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "$2" "http://$COLLECTOR/v1/$1") || fail "sending $1 failed"
  [ "$code" = 200 ] || fail "sending $1: status $code: $(cat "$OUT/reply")"
  [ "$(tr -d ' \n' < "$OUT/reply")" = '{"partialSuccess":{}}' ] || fail "sending $1: $(cat "$OUT/reply")"
}

# --- the data ----------------------------------------------------------------------

sv() { printf '{"key":"%s","value":{"stringValue":"%s"}}' "$1" "$2"; }

# span TRACE SPAN PARENT NAME ATTRIBUTES [STATUS]: the numbers are ids; PARENT 0
# is none; STATUS is a ready-made JSON member such as '"status":{"code":2},'.
span() {
  parent=
  [ "$3" = 0 ] || parent=$(printf '"parentSpanId":"%016x",' "$3")
  printf '{"traceId":"%032x","spanId":"%016x",%s"name":"%s","kind":1,%s"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[%s]}' \
    "$1" "$2" "$parent" "$4" "${6:-}" "$((SPAN_AT + $2 * 1000))" "$((SPAN_AT + $2 * 1000 + 500))" "$5"
}

# resource_spans SERVICE SPANS
resource_spans() {
  printf '{"resource":{"attributes":[%s]},"scopeSpans":[{"scope":{"name":"bucket-check"},"spans":[%s]}]}' "$(sv service.name "$1")" "$2"
}

PROMPT=gen_ai.prompt

# Trace 1 and 3 are of the service checkout, trace 2 of billing. Their
# prompts carry the words the searches look for.
send_set1() {
  A="$(span 1 11 0 checkout-root '')"
  A="$A,$(span 1 12 11 checkout-db "$(sv $PROMPT 'the quick brown fox asks for a refund of the invoice')")"
  B="$(span 2 21 0 billing-root "$(sv $PROMPT 'rate limit exceeded for the lazy dog')")"
  B="$B,$(span 2 22 21 billing-retry "$(sv $PROMPT 'refund denied after the retry')" '"status":{"code":2,"message":"boom"},')"
  C="$(span 3 31 0 checkout-tail '')"
  send traces "{\"resourceSpans\":[$(resource_spans checkout "$A"),$(resource_spans billing "$B"),$(resource_spans checkout "$C")]}"
  L="{\"timeUnixNano\":\"$((SPAN_AT + 1))\",\"severityNumber\":17,\"severityText\":\"ERROR\",\"body\":{\"stringValue\":\"disk full on node alpha\"}}"
  L="$L,{\"timeUnixNano\":\"$((SPAN_AT + 2))\",\"severityNumber\":9,\"severityText\":\"INFO\",\"body\":{\"stringValue\":\"login ok\"}}"
  L="$L,{\"timeUnixNano\":\"$((SPAN_AT + 3))\",\"severityNumber\":13,\"severityText\":\"WARN\",\"body\":{\"stringValue\":\"disk almost full on node beta\"}}"
  send logs "{\"resourceLogs\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeLogs\":[{\"scope\":{\"name\":\"bucket-check\"},\"logRecords\":[$L]}]}]}"
  dp() { printf '{"startTimeUnixNano":"%s","timeUnixNano":"%s","asInt":"%s","attributes":[%s]}' "$T" "$1" "$2" "$3"; }
  M="{\"name\":\"bucket.requests\",\"unit\":\"{request}\",\"sum\":{\"aggregationTemporality\":2,\"isMonotonic\":true,\"dataPoints\":[$(dp "$P1" 3 "$(sv host a)"),$(dp "$P2" 5 "$(sv host a)"),$(dp "$P1" 1 "$(sv host b)"),$(dp "$P2" 2 "$(sv host b)")]}}"
  M="$M,{\"name\":\"bucket.temperature\",\"unit\":\"Cel\",\"gauge\":{\"dataPoints\":[$(dp "$P2" 40 "$(sv host a)")]}}"
  send metrics "{\"resourceMetrics\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeMetrics\":[{\"scope\":{\"name\":\"bucket-check\"},\"metrics\":[$M]}]}]}"
}

# One more trace each: NUMBER is its trace id and the first word of its name.
send_trace() {
  send traces "{\"resourceSpans\":[$(resource_spans checkout "$(span "$1" "$(( $1 * 10 + 1 ))" 0 "$2-root" "$(sv $PROMPT "a late arrival that asks for a refund")")")]}"
}

# with_collector SERVER COMMAND...: runs COMMAND with a Collector in front of SERVER.
with_collector() {
  s=$1
  shift
  start_collector "$s"
  "$@"
  stop_collector
}

# send_profiles SERVER: the generator sends straight to the server. Its times
# start at T and its ids come from its seed, so every server gets the same data.
send_profiles() {
  docker run --rm --name "$NAME-gen" --network "$NAME" "$GEN_IMAGE" --profiles --profiles-requests 1 \
    --profiles-samples 20 --profiles-bad=false --otlp-endpoint "$1:4317" >/dev/null 2>"$OUT/gen.err" ||
    { cat "$OUT/gen.err" >&2; fail "sending profiles failed"; }
}

# The annotation's time is fixed, so that it is the same on every server (the
# default is the time of the request).
annotate() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"annotations\":[{\"trace_id\":\"$(printf '%032x' 1)\",\"name\":\"quality\",\"source\":\"judge\",\"time_ns\":$SPAN_AT,\"value\":0.9,\"label\":\"good\"}]}" \
    "http://$API/api/v1/annotations") || fail "annotating failed"
  [ "$code" = 200 ] || fail "annotating: status $code: $(cat "$OUT/reply")"
  [ "$(has "$(cat "$OUT/reply")" '"accepted":1')" = yes ] || fail "annotating: $(cat "$OUT/reply")"
}

# --- the recorded answers ----------------------------------------------------------

# Each line: label|path. The position in time of the data is fixed, so every
# answer is the same on every server that holds the same data.
queries() {
  cat <<Q
trace 1 by id|/api/v1/traces/$(printf '%032x' 1)
trace 2 by id|/api/v1/traces/$(printf '%032x' 2)
trace list|/api/v1/traces?$TR
trace list of the service billing|/api/v1/traces?$TR&service=billing
trace list of a service nobody has|/api/v1/traces?$TR&service=nobody
trace that does not exist|/api/v1/traces/$(printf '%032x' 99)
text search: refund|/api/v1/search?q=refund&$TR
text search: a phrase|/api/v1/search?q=%22rate+limit%22&$TR
text search: refund and not denied|/api/v1/search?q=refund+-denied&$TR
text search: a word nobody wrote|/api/v1/search?q=zzzznothing&$TR
log list|/api/v1/logs?$TR
log text search: disk|/api/v1/logs?$TR&q=disk
log text search: a word nobody wrote|/api/v1/logs?$TR&q=zzzznothing
metric names|/api/v1/metrics
metric series|/api/v1/metrics/series?name=bucket.requests&$TR
metric query|/api/v1/metrics/query?name=bucket.requests&$TR&step=3600000000000&fn=last
metric query by host|/api/v1/metrics/query?name=bucket.requests&$TR&step=3600000000000&fn=last&by=host
profile types|/api/v1/profiles/types?$TR
profile flame graph: cpu|/api/v1/profiles/flamegraph?$TR&type=cpu
Q
}

sql_queries() {
  cat <<Q
spans|select count(*) from spans
traces|select count(*) from traces
logs|select count(*) from logs
metric series|select count(*) from metric_series
metric points|select count(*) from metric_points
annotations|select count(*) from annotations
span names|select name from spans order by name
profile samples|select count(*) from profile_samples
profile values by type|select sample_type, sample_unit, sum(value) from profile_samples group by 1, 2 order by 1, 2
log severities|select severity_text, count(*) from logs group by 1 order by 1
Q
}

# snapshot DIR: the answers of every query (the status code too) of the server at
# API. A position in the write-ahead log is not part of what the data says, so
# it is cut out.
snapshot() {
  mkdir -p "$1"
  server=${2:-}
  n=0
  ${QFN:-queries} | while IFS='|' read -r label path; do
    n=$((n + 1))
    code=$(curl -sS -o "$1/$n.body" -w '%{http_code}' "http://$API$path") || fail "GET $path failed"
    { sed -E 's/"[a-z_]*lsn":[0-9]+,?//g' "$1/$n.body"; echo; echo "status $code"; } > "$1/$n"
    rm "$1/$n.body"
  done
  n=100
  ${SQFN:-sql_queries} | while IFS='|' read -r label stmt; do
    n=$((n + 1))
    sq "$server" "$stmt" > "$1/$n"
  done
}

# same_answers LABEL RECORDED NOW: one check per query: the status of both
# answers is the expected one (404 for the query about a trace that does not
# exist, 200 for every other) and the answers are the same.
same_answers() {
  qfn=${QFN:-queries}
  sqfn=${SQFN:-sql_queries}
  nq=$($qfn | wc -l | tr -d ' ')
  ($qfn | cut -d'|' -f1; $sqfn | cut -d'|' -f1 | sed 's/^/sql: /') > "$OUT/labels"
  i=0
  while IFS= read -r label; do
    i=$((i + 1))
    f=$i
    r=yes
    if [ "$i" -le "$nq" ]; then
      want=200
      [ "$label" != "trace that does not exist" ] || want=404
      for d in "$2" "$3"; do
        [ "$(tail -n 1 "$d/$f")" = "status $want" ] || r=no
      done
    else
      f=$((100 + i - nq))
    fi
    if ! cmp -s "$2/$f" "$3/$f"; then
      r=no
      echo "  difference in $label (recorded, now):"
      diff "$2/$f" "$3/$f" | cut -c 1-400 | head -n 6
    fi
    check "$1: $label answers as recorded (status included)" "$r" yes
  done < "$OUT/labels"
}

# bucket_whole: the bucket's parts are exactly what the newest manifest names.
# A delete that is queued may take a few seconds, so this retries.
bucket_whole() {
  i=0
  until BUCKET=$(python3 -I "$ROOT/scripts/bucket-check.py" inspect "$AZHOST" $ACCOUNT $CONT "${1:-$PREFIX}" 2>"$OUT/bucket.err"); do
    i=$((i + 1))
    if [ "$i" -gt 15 ]; then
      echo "$BUCKET"
      cat "$OUT/bucket.err"
      return 1
    fi
    sleep 2
  done
  echo "$BUCKET"
}

manifest_version() { printf '%s' "$1" | sed -n 's/^newest=\([0-9]*\) .*/\1/p'; }

# local_part_bytes CONTAINER: the bytes of the part files on its local disk.
local_part_bytes() {
  docker exec "$1" sh -c "find $DATA/parts -type f -printf '%s\n' 2>/dev/null | awk '{s+=\$1} END {print s+0}'"
}

# --- start -------------------------------------------------------------------------

echo "== building the server and generator images"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker network create "$NAME" >/dev/null
docker pull -q "$PSQL_IMAGE" >/dev/null
docker image inspect "$COLLECTOR_IMAGE" >/dev/null 2>&1 || docker pull -q "$COLLECTOR_IMAGE" >/dev/null
docker image inspect "$AZURITE_IMAGE" >/dev/null 2>&1 || docker pull -q "$AZURITE_IMAGE" >/dev/null

echo "== the emulator and its container"
docker run -d --name "$AZ" --network "$NAME" -p 127.0.0.1::10000 "$AZURITE_IMAGE" \
  azurite-blob --blobHost 0.0.0.0 --inMemoryPersistence >/dev/null
AZHOST=$(docker port "$AZ" 10000/tcp | head -n 1)
i=0
until [ "$(curl -s -o /dev/null -w '%{http_code}' "http://$AZHOST/")" != 000 ]; do
  i=$((i + 1))
  [ "$i" -le 60 ] || fail "the emulator did not answer"
  sleep 0.5
done
AZ_KEY=$(docker run --rm --entrypoint grep "$AZURITE_IMAGE" -m 1 'EMULATOR_ACCOUNT_KEY_STR = "' \
  /opt/azurite/dist/src/blob/utils/constants.js | grep -o '"[^"]*"' | tr -d '"') || AZ_KEY=
[ -n "$AZ_KEY" ] || fail "the emulator's account key could not be read from the image $AZURITE_IMAGE"
python3 -I "$ROOT/scripts/bucket-check.py" create "$AZHOST" $ACCOUNT $CONT || fail "the storage container was not created"

echo "== the first server: ingest, flush, record"
S1=$NAME-server1
up "$S1" "$NAME-v1" $BUCKET_ARGS
ready "$S1"
API1=$API
with_collector "$S1" send_set1
send_profiles "$S1"
annotate
wait_flushed
snapshot "$OUT/rec1" "$S1"
check "the recorded trace list holds the three traces" "$(printf '%s' "$(cat "$OUT/rec1/3")" | grep -o '"trace_id"' | wc -l | tr -d ' ')" 3
check "the recorded search for refund finds two spans" "$(grep -o '"span_id"' "$OUT/rec1/7" | wc -l | tr -d ' ')" 2
check "the recorded search for refund and not denied finds one span" "$(grep -o '"span_id"' "$OUT/rec1/9" | wc -l | tr -d ' ')" 1
check "the recorded search for a word nobody wrote finds no span" "$(grep -o '"span_id"' "$OUT/rec1/10" | wc -l | tr -d ' ')" 0
check "the recorded logs are three" "$(sq "$S1" 'select count(*) from logs')" 3
check "the recorded annotation is there" "$(sq "$S1" 'select count(*) from annotations')" 1
check "the recorded profile samples are those of 8 profiles of 20" "$(sq "$S1" 'select count(*) from profile_samples')" 160
check "the recorded flame graph has rows" "$(has "$(cat "$OUT/rec1/19")" '"rows":0,')" no
check "the recorded trace of a service nobody has is empty" "$(has "$(cat "$OUT/rec1/5")" '"traces":[]')" yes
check "the recorded trace that does not exist is a 404" "$(has "$(cat "$OUT/rec1/6")" 'status 404')$(has "$(cat "$OUT/rec1/1")" 'status 200')" yesyes

echo "== the bucket"
check "the bucket holds exactly the parts of the newest manifest, every file at its recorded size" "$(bucket_whole >"$OUT/b1" && echo yes || { cat "$OUT/b1"; echo no; })" yes
BUCKET1=$(cat "$OUT/b1")
V1=$(manifest_version "$BUCKET1")
check "the newest manifest names parts" "$(printf '%s' "$BUCKET1" | grep -c 'parts=[1-9]')" 1
ST1=$(stats "$API1")
check "the first server uploaded parts (stats)" "$([ "$(jnum "$ST1" puts)" -ge 1 ] && echo yes || echo no)" yes
check "the first server's disk is the node-id, the log and the parts it made" "$(docker exec "$S1" sh -c "ls $DATA" | tr '\n' ' ')" "node-id parts wal "
NODE1=$(docker exec "$S1" cat $DATA/node-id)

echo "== a second server on an empty disk, without --take-over (must be refused)"
S2=$NAME-server2
up "$S2" "$NAME-v2" $BUCKET_ARGS
wait_exit "$S2" 90 || fail "the second server is still running"
check "the second server exits with a non-zero code" "$([ "$(exit_code "$S2")" != 0 ] && echo yes || echo no)" yes
L2=$(logs_tail "$S2" 6)
check "its last lines name the writer" "$(has "$L2" "$NODE1")" yes
check "its last lines name the flag" "$(has "$L2" '--take-over')" yes
check "it never said it was listening" "$(has "$(docker logs "$S2" 2>&1)" 'listening:')" no
check "the bucket has the same manifest version as before" "$(manifest_version "$(bucket_whole)")" "$V1"
docker rm -f -v "$S2" >/dev/null
API=$API1
snapshot "$OUT/now1" "$S1"
same_answers "the first server, still running" "$OUT/rec1" "$OUT/now1"

echo "== a server on the local disk only, given the same input"
S12=$NAME-server12
up "$S12" "$NAME-v12"
ready "$S12"
API12=$API
with_collector "$S12" send_set1
send_profiles "$S12"
annotate
wait_flushed
snapshot "$OUT/loc" "$S12"
same_answers "the local-mode server (the reference)" "$OUT/rec1" "$OUT/loc"
docker rm -f -v "$S12" >/dev/null
API=$API1

echo "== stop the first server, remove its disk, take the bucket over on a new disk"
docker stop -t 60 "$S1" >/dev/null
check "the first server stops cleanly" "$(exit_code "$S1")" 0
docker rm "$S1" >/dev/null
docker volume rm "$NAME-v1" >/dev/null
S3=$NAME-server3
up "$S3" "$NAME-v3" $BUCKET_ARGS --take-over
ready "$S3"
API3=$API
snapshot "$OUT/now3" "$S3"
same_answers "after the take-over" "$OUT/rec1" "$OUT/now3"
ST3=$(stats "$API3")
check "the new server uploaded no part" "$(jnum "$ST3" puts)" 0
check "the new server read ranges of parts from the bucket" "$([ $(( $(jnum "$ST3" range_gets) + $(jnum "$ST3" multi_gets) )) -ge 1 ] && echo yes || echo no)" yes
check "the new server's disk holds no part" "$(local_part_bytes "$S3")" 0
check "the bucket is whole after the take-over" "$(bucket_whole >"$OUT/b3" && echo yes || { cat "$OUT/b3"; echo no; })" yes
check "the take-over added a manifest version" "$([ "$(manifest_version "$(cat "$OUT/b3")")" -gt "$V1" ] && echo yes || echo no)" yes
NODE3=$(docker exec "$S3" cat $DATA/node-id)
check "the new server has its own node id" "$([ "$NODE3" != "$NODE1" ] && echo yes || echo no)" yes

echo "== a bucket-mode disk started in local mode (must be refused; needs the node-id refusal in the engine)"
docker volume create "$NAME-v6" >/dev/null
docker run --rm --user 0 --entrypoint sh -v "$NAME-v3":/from:ro -v "$NAME-v6":/to "$SERVER_IMAGE" -c 'cp -a /from/. /to/'
S6=$NAME-server6
docker run -d --name "$S6" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 -v "$NAME-v6":$DATA -p 127.0.0.1::4320 \
  "$SERVER_IMAGE" --no-compaction >/dev/null
if wait_exit "$S6" 30; then
  check "[expects a refusal] the local-mode server exits with a non-zero code" "$([ "$(exit_code "$S6")" != 0 ] && echo yes || echo no)" yes
else
  check "[expects a refusal] the local-mode server exits with a non-zero code" "it kept running" "exit"
fi
check "[expects a refusal] its last lines name the node id" "$(has "$(logs_tail "$S6" 6)" node-id)" yes
echo "  (last lines of the local-mode server: $(logs_tail "$S6" 6))"
docker rm -f -v "$S6" >/dev/null
docker volume rm "$NAME-v6" >/dev/null
check "the bucket is not changed by the local-mode attempt" "$(manifest_version "$(bucket_whole)")" "$(manifest_version "$(cat "$OUT/b3")")"

echo "== two writers: a newer one takes the bucket from the older one"
S7=$NAME-server7
up "$S7" "$NAME-v7" $BUCKET_ARGS --take-over
ready "$S7"
API7=$API
API=$API3
with_collector "$S3" send_trace 5 lost
echo "waiting for the older server to stop"
if wait_exit "$S3" 120; then
  check "the older server exits with a non-zero code by itself" "$([ "$(exit_code "$S3")" != 0 ] && echo yes || echo no)" yes
else
  check "the older server exits with a non-zero code by itself" "it kept running" "exit"
fi
check "its last line says another writer owns the bucket" "$(has "$(logs_tail "$S3" 1)" 'another writer owns the bucket')" yes
API=$API7
snapshot "$OUT/now7" "$S7"
same_answers "the newer server" "$OUT/rec1" "$OUT/now7"
check "the newer server is healthy" "$(curl -fsS "http://$API7/healthz")" ok
check "the data the older server was sent after the take-over is not in the bucket" \
  "$(curl -s -o /dev/null -w '%{http_code}' "http://$API7/api/v1/traces/$(printf '%032x' 5)")" 404
check "no row of the older server's lost trace is on the newer server" "$(sq "$S7" "select count(*) from spans where name = 'lost-root'")" 0
docker rm "$S3" >/dev/null

echo "== the newer server takes more data and is restarted"
with_collector "$S7" send_trace 4 late
wait_flushed
snapshot "$OUT/rec2" "$S7"
check "the new trace is in the answers" "$(sq "$S7" "select count(*) from spans where name = 'late-root'")" 1
check "the answers changed with it" "$(cmp -s "$OUT/rec1/101" "$OUT/rec2/101" && echo same || echo changed)" changed
check "the newer server has the new part on its disk" "$([ "$(local_part_bytes "$S7")" -gt 1 ] && echo yes || echo no)" yes
docker stop -t 60 "$S7" >/dev/null
check "the newer server stops cleanly" "$(exit_code "$S7")" 0
docker start "$S7" >/dev/null
ready "$S7"
check "the bucket is whole after the newer server is restarted" "$(bucket_whole >"$OUT/b7" && echo yes || { cat "$OUT/b7"; echo no; })" yes
snapshot "$OUT/now7b" "$S7"
same_answers "after the restart" "$OUT/rec2" "$OUT/now7b"

echo "== eviction under a tiny --local-bytes"
docker stop -t 60 "$S7" >/dev/null
docker rm "$S7" >/dev/null
S8=$NAME-server8
# The disk of the newer server again, now with a bound that no part fits in.
docker run -d --name "$S8" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
  -e AZURE_STORAGE_USE_EMULATOR=true -e "AZURITE_BLOB_STORAGE_URL=http://$AZ:10000" \
  -v "$NAME-v7":$DATA -p 127.0.0.1::4320 "$SERVER_IMAGE" --no-compaction $BUCKET_ARGS --local-bytes 1 >/dev/null
ready "$S8"
check "the start-up line shows the bound" "$(has "$(docker logs "$S8" 2>&1)" 'bucket mode on az://nwdbcheck/db')" yes
i=0
until [ "$(local_part_bytes "$S8")" -le 1 ]; do
  i=$((i + 1))
  [ "$i" -le 150 ] || break
  sleep 1
done
check "a maintenance pass took the parts off the local disk (bytes left)" "$(local_part_bytes "$S8")" 0
ST8=$(stats "$API")
check "the maintenance ran" "$([ "$(jnum "$ST8" maintenance_passes)" -ge 1 ] && echo yes || echo no)" yes
READS0=$(( $(jnum "$ST8" range_gets) + $(jnum "$ST8" multi_gets) ))
snapshot "$OUT/now8" "$S8"
same_answers "with every part evicted" "$OUT/rec2" "$OUT/now8"
ST8=$(stats "$API")
READS1=$(( $(jnum "$ST8" range_gets) + $(jnum "$ST8" multi_gets) ))
check "the queries made ranged reads of the bucket" "$([ "$READS1" -gt "$READS0" ] && echo yes || echo no)" yes
check "the bucket is whole after the eviction" "$(bucket_whole >"$OUT/b8" && echo yes || { cat "$OUT/b8"; echo no; })" yes

echo "== --discard-local-log from the environment does nothing"
# The disk of the first takeover server (S3, node $NODE3) was replaced by the
# newer server, so its manifest writer is another node.
S9=$NAME-server9
docker run -d --name "$S9" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
  -e AZURE_STORAGE_USE_EMULATOR=true -e "AZURITE_BLOB_STORAGE_URL=http://$AZ:10000" \
  -e NWDB_DISCARD_LOCAL_LOG=1 -e DISCARD_LOCAL_LOG=1 \
  -v "$NAME-v3":$DATA -p 127.0.0.1::4320 "$SERVER_IMAGE" --no-compaction $BUCKET_ARGS >/dev/null
wait_exit "$S9" 90 || fail "the replaced node is still running"
check "the replaced node is refused (non-zero exit)" "$([ "$(exit_code "$S9")" != 0 ] && echo yes || echo no)" yes
check "its last lines name the flag" "$(has "$(logs_tail "$S9" 6)" '--discard-local-log')" yes
check "the bucket is the same as before" "$(manifest_version "$(bucket_whole)")" "$(manifest_version "$(cat "$OUT/b8")")"
docker rm "$S9" >/dev/null
docker stop -t 60 "$S8" >/dev/null
docker rm "$S8" >/dev/null
S10=$NAME-server10
up "$S10" "$NAME-v3" $BUCKET_ARGS --discard-local-log
ready "$S10"
snapshot "$OUT/now10" "$S10"
same_answers "the replaced node with the flag on the command line" "$OUT/rec2" "$OUT/now10"

echo "== compaction on and a short retention, over a bucket of its own"
# The data of the first phases is from January 2026 and expires at once; the
# traces sent here are minutes old and do not. A window is merged after 20 s
# without a new part.
RP=retention
FT=$(( $(date +%s) - 300 ))000000000
fresh_queries() {
  cat <<Q
fresh trace 41 by id|/api/v1/traces/$(printf '%032x' 41)
fresh trace 42 by id|/api/v1/traces/$(printf '%032x' 42)
fresh trace 43 by id|/api/v1/traces/$(printf '%032x' 43)
fresh trace list|/api/v1/traces?from=$FT&to=$((FT + 3600000000000))
fresh text search: refund|/api/v1/search?q=refund&from=$FT&to=$((FT + 3600000000000))
Q
}
no_sql() { :; }
S11=$NAME-server11
COMPACT_FLAGS="--compaction-quiet 20s --retention 1h"
up "$S11" "$NAME-v11" --object-store "az://$CONT/$RP"
ready "$S11"
API11=$API
with_collector "$S11" send_set1
annotate
wait_flushed
F=$(jnum "$(stats "$API11")" flushes)
SPAN_AT=$((FT + 1000000000))
for n in 41 42 43; do
  with_collector "$S11" send_trace "$n" fresh
  F=$((F + 1))
  wait_flushed "$F"
done
QFN=fresh_queries SQFN=no_sql
snapshot "$OUT/fresh0" ""
check "the fresh traces are in the recorded answers" "$(grep -o '"trace_id"' "$OUT/fresh0/4" | wc -l | tr -d ' ')" 3
echo "waiting for a merge and for the removal of the expired parts"
i=0
while :; do
  ST11=$(stats "$API11")
  [ "$(jnum "$ST11" merges_done)" -ge 1 ] && [ "$(jnum "$ST11" retention_parts_removed)" -ge 1 ] && [ "$(jnum "$ST11" deletes)" -ge 1 ] && break
  i=$((i + 1))
  [ "$i" -le 180 ] || break
  sleep 1
done
check "the server merged parts" "$([ "$(jnum "$ST11" merges_done)" -ge 1 ] && echo yes || echo no)" yes
check "retention removed parts" "$([ "$(jnum "$ST11" retention_parts_removed)" -ge 1 ] && echo yes || echo no)" yes
check "the server deleted objects" "$([ "$(jnum "$ST11" deletes)" -ge 1 ] && echo yes || echo no)" yes
snapshot "$OUT/fresh1" ""
same_answers "after merge and retention" "$OUT/fresh0" "$OUT/fresh1"
QFN= SQFN=
check "the expired trace is gone" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API11/api/v1/traces/$(printf '%032x' 1)")" 404
check "the bucket holds exactly the parts of the newest manifest after merges and removals" "$(bucket_whole "$RP" >"$OUT/b11" && echo yes || { cat "$OUT/b11"; echo no; })" yes
docker stop -t 60 "$S11" >/dev/null
check "the server stops cleanly" "$(exit_code "$S11")" 0
check "the bucket is whole after the stop" "$(bucket_whole "$RP" >"$OUT/b11" && echo yes || { cat "$OUT/b11"; echo no; })" yes

echo "== result"
[ "$BAD" = 0 ] || { echo "FAIL: $BAD of $N checks failed" >&2; exit 1; }
echo "OK: $N checks"
