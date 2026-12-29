#!/bin/sh
# Writes the kept directories of a release: a small data directory and a small
# bucket made by the release's own server, with the answers that server gave.
# The test crates/server/tests/compat.rs opens them with every later build.
#
#   sh scripts/compat-fixture.sh VERSION IMAGE
#
# VERSION is the release (0.1.0) and IMAGE a server image of it, which this
# script uses as it is and never builds. The result is the new directory
# crates/server/tests/fixtures/compat/VERSION/:
#   - local/: a data directory. Its first window holds one merged part of each
#     kind (spans, logs, metrics, profiles, annotations) and its second window
#     one unmerged part of each kind. Its log holds five records, one of each
#     kind, that are in no part: the server was killed with SIGKILL;
#   - bucket/: a bucket kept as a directory (store/) and the data directory of
#     its server (data/), which was stopped cleanly after every part had left
#     its local disk;
#   - in each, queries.txt (label|status|class|path, one request a line) and
#     answers/N.json, the body the release sent for the request on line N;
#   - README.md, which says what it was made from.
# Every time that is sent is fixed (January 2026) and every request names its
# range, so an answer does not depend on when the script ran. What the script
# expects of an answer is checked while it is recorded: a search that is to
# find two spans has to find two.
#
# The generator image is built from bench/tracegen. The script needs the
# network only for images that are not there yet. Everything it creates
# (containers, network, volumes, the generator image) is removed on exit, and
# nothing is left in the repository when it fails. It takes about two and a half
# minutes, most of them waiting for the flush interval of 30 s. See
# scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
[ $# = 2 ] || { echo "usage: sh scripts/compat-fixture.sh VERSION IMAGE" >&2; exit 2; }
VERSION=$1
IMAGE=$2
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
KEPT=$ROOT/crates/server/tests/fixtures/compat
# The most bytes a version directory may have. The test asserts the same.
MAX_BYTES=2097152
NAME=nwdb-compat-$$
GEN_IMAGE=$NAME-tracegen
COLL=$NAME-collector
DATA=/var/lib/nightswatchdb
SECOND=1000000000
# 2026-01-01T00:00:00Z: the start of a 15-minute window (spans, logs,
# annotations) and of a 2-hour window (metrics, profiles). The recorded ranges
# are the first five minutes of this window and of the one two hours later.
T=1767225600000000000

case $VERSION in
  '' | *[!0-9A-Za-z.-]* | .*) echo "not a version: '$VERSION'" >&2; exit 2 ;;
esac
[ ! -e "$KEPT/$VERSION" ] || { echo "$KEPT/$VERSION exists: a kept directory is written once" >&2; exit 1; }
OUT=$(mktemp -d)
NEW=$OUT/$VERSION

cleanup() {
  ids=$(docker ps -aq --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  vols=$(docker volume ls -q --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$vols" ] || docker volume rm $vols >/dev/null 2>&1 || true
  docker rmi "$GEN_IMAGE" >/dev/null 2>&1 || true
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

# must LABEL GOT WANT: a state that is not the wanted one ends the run, because
# a directory written after it would not hold what its README says.
must() {
  [ "$2" = "$3" ] || fail "$1: got '$2', want '$3'"
  echo "ok: $1"
}

# has TEXT NEEDLE: yes or no.
has() {
  case $1 in *"$2"*) echo yes ;; *) echo no ;; esac
}

# jnum TEXT KEY: the first number after "KEY": in TEXT.
jnum() {
  printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | head -n 1 | cut -d: -f2
}

# up CONTAINER MOUNTS ARGS...: a server of the release. Sets API to its
# published HTTP address. A build that refuses to listen on every interface
# without credentials is told that this is wanted; 0.1.0 does not know the
# variable and ignores it.
up() {
  cn=$1
  mounts=$2
  shift 2
  docker run -d --name "$cn" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    $mounts -p 127.0.0.1::4320 "$IMAGE" "$@" >/dev/null
  i=0
  until curl -fsS "http://$(docker port "$cn" 4320/tcp 2>/dev/null | head -n 1)/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "$cn did not become ready"
    [ "$(docker inspect -f '{{.State.Running}}' "$cn")" = true ] || fail "$cn stopped while it was starting"
    sleep 0.5
  done
  API=$(docker port "$cn" 4320/tcp | head -n 1)
}

exit_code() { docker inspect -f '{{.State.ExitCode}}' "$1"; }

# stop CONTAINER: a clean stop, which flushes.
stop() {
  docker stop -t 60 "$1" >/dev/null
  must "$1 stops cleanly" "$(exit_code "$1")" 0
  docker rm "$1" >/dev/null
}

stats() { curl -fsS "http://$API/api/v1/stats" || fail "GET stats failed"; }

# wait_flushed N: nothing of the sent data is buffered any more, and the server
# has made at least N flushes. Sets ST to the statistics.
wait_flushed() {
  i=0
  while :; do
    ST=$(stats)
    z=0
    for k in buffered_bytes metrics_buffered logs_buffered annotations_buffered profiles_buffered; do
      [ "$(jnum "$ST" $k)" = 0 ] || z=1
    done
    [ "$z" = 0 ] && [ "$(jnum "$ST" flushes)" -ge "$1" ] && break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "nothing was flushed within 150 s: $ST"
    sleep 1
  done
}

# parts: the live parts of the five kinds in ST.
parts() {
  for k in parts log_parts metric_parts profile_parts annotation_parts; do
    printf '%s ' "$(jnum "$ST" $k)"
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
iv() { printf '{"key":"%s","value":{"intValue":"%s"}}' "$1" "$2"; }

# span TRACE SPAN PARENT NAME ATTRIBUTES [MEMBERS]: the numbers are ids; PARENT 0
# is none; MEMBERS are ready-made JSON members, each with its comma. The span
# starts SPAN microseconds after AT.
span() {
  parent=
  [ "$3" = 0 ] || parent=$(printf '"parentSpanId":"%016x",' "$3")
  printf '{"traceId":"%032x","spanId":"%016x",%s"name":"%s","kind":1,%s"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[%s]}' \
    "$1" "$2" "$parent" "$4" "${6:-}" "$((AT + $2 * 1000))" "$((AT + $2 * 1000 + 500))" "$5"
}

# resource_spans SERVICE SPANS
resource_spans() {
  printf '{"resource":{"attributes":[%s]},"scopeSpans":[{"scope":{"name":"compat"},"spans":[%s]}]}' "$(sv service.name "$1")" "$2"
}

# record_at NANOSECONDS SEVERITY TEXT BODY [MEMBERS]: a log record.
record_at() {
  printf '{"timeUnixNano":"%s",%s"severityNumber":%s,"severityText":"%s","body":{"stringValue":"%s"}}' "$1" "${5:-}" "$2" "$3" "$4"
}

send_logs() {
  send logs "{\"resourceLogs\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeLogs\":[{\"scope\":{\"name\":\"compat\"},\"logRecords\":[$1]}]}]}"
}

# point NANOSECONDS VALUE HOST: a point of a series that began at SINCE.
point() {
  printf '{"startTimeUnixNano":"%s","timeUnixNano":"%s","asInt":"%s","attributes":[%s]}' "$SINCE" "$1" "$2" "$(sv host "$3")"
}

send_requests_metric() {
  M="{\"name\":\"compat.requests\",\"unit\":\"{request}\",\"sum\":{\"aggregationTemporality\":2,\"isMonotonic\":true,\"dataPoints\":[$1]}}"
  [ -z "${2:-}" ] || M="$M,{\"name\":\"compat.temperature\",\"unit\":\"Cel\",\"gauge\":{\"dataPoints\":[$2]}}"
  send metrics "{\"resourceMetrics\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeMetrics\":[{\"scope\":{\"name\":\"compat\"},\"metrics\":[$M]}]}]}"
}

# send_profiles SERVER SECONDS SEED: the generator sends one request straight to
# the server. Its times start SECONDS after T.
send_profiles() {
  docker run --rm --name "$NAME-gen" --network "$NAME" "$GEN_IMAGE" --profiles --profiles-requests 1 \
    --profiles-samples 20 --profiles-bad=false --seed "$3" \
    --start "$(printf '2026-01-01T%02d:%02d:%02dZ' $(($2 / 3600)) $(($2 % 3600 / 60)) $(($2 % 60)))" \
    --otlp-endpoint "$1:4317" >/dev/null 2>"$OUT/gen.err" ||
    { cat "$OUT/gen.err" >&2; fail "sending profiles failed"; }
}

# annotate TRACE LABEL: the time of the annotation is fixed too (the default is
# the time of the request).
annotate() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"annotations\":[{\"trace_id\":\"$(printf '%032x' "$1")\",\"name\":\"quality\",\"source\":\"judge\",\"time_ns\":$AT,\"value\":0.9,\"label\":\"$2\"}]}" \
    "http://$API/api/v1/annotations") || fail "annotating failed"
  [ "$code" = 200 ] || fail "annotating: status $code: $(cat "$OUT/reply")"
  [ "$(has "$(cat "$OUT/reply")" '"accepted":1')" = yes ] || fail "annotating: $(cat "$OUT/reply")"
}

PROMPT=gen_ai.prompt

# send_set SERVER NUMBER SECONDS WORD: five requests, one of each kind, whose
# times start SECONDS after T. The traces are NUMBER1 and NUMBER3 of the service
# checkout and NUMBER2 of billing. The answer about trace NUMBER1 is recorded
# whole, so that one has a status, an event and a link. One prompt is a JSON
# text with an escaped line end between "rate" and "limit", which a search
# reads as a space.
send_set() {
  AT=$((T + $3 * SECOND))
  A="$(span "${2}1" "${2}11" 0 checkout-root '')"
  A="$A,$(span "${2}1" "${2}12" "${2}11" checkout-chat "$(sv $PROMPT "the quick brown fox asks for a refund of the $4 invoice"),$(sv gen_ai.operation.name chat),$(sv gen_ai.request.model "model-$4"),$(iv gen_ai.usage.input_tokens "${2}0")" \
    "\"status\":{\"code\":1,\"message\":\"paid by $4\"},\"events\":[{\"timeUnixNano\":\"$((AT + 1))\",\"name\":\"retry\",\"attributes\":[$(iv attempt 2)]}],\"links\":[{\"traceId\":\"$(printf '%032x' "${2}2")\",\"spanId\":\"$(printf '%016x' "${2}21")\"}],")"
  B="$(span "${2}2" "${2}21" 0 billing-root "$(sv $PROMPT '[{\"role\":\"user\",\"content\":\"the rate\\nlimit was exceeded for '"$4"'\"}]')")"
  B="$B,$(span "${2}2" "${2}22" "${2}21" billing-retry "$(sv $PROMPT "refund denied after the retry of $4")" '"status":{"code":2},')"
  C="$(span "${2}3" "${2}31" 0 checkout-tail '')"
  send traces "{\"resourceSpans\":[$(resource_spans checkout "$A"),$(resource_spans billing "$B"),$(resource_spans checkout "$C")]}"
  send_logs "$(record_at $((AT + 1)) 17 ERROR "disk full on node $4" "\"traceId\":\"$(printf '%032x' "${2}1")\",\"spanId\":\"$(printf '%016x' "${2}12")\","),$(record_at $((AT + 2)) 9 INFO "login ok for $4"),$(record_at $((AT + 3)) 13 WARN "disk almost full on node $4")"
  P1=$((AT + 10 * SECOND))
  P2=$((AT + 20 * SECOND))
  send_requests_metric "$(point $P1 "${2}3" a),$(point $P2 "${2}5" a),$(point $P1 "${2}1" b),$(point $P2 "${2}2" b)" "$(point $P2 "4$2" a)"
  send_profiles "$1" "$3" "$2"
  annotate "${2}1" "$4"
}

# send_last SERVER NUMBER SECONDS: five more requests, which stay in the log.
# None of their words is asked for by a recorded search: a search reads parts
# only, so it would find them once a later build has flushed them. The metric
# point is of a series that the set before sent too.
send_last() {
  AT=$((T + $3 * SECOND))
  send traces "{\"resourceSpans\":[$(resource_spans checkout "$(span "${2}1" "${2}11" 0 harbour-root "$(sv $PROMPT 'a quiet evening by the harbour')")")]}"
  send_logs "$(record_at $((AT + 1)) 9 INFO "worker is warm")"
  send_requests_metric "$(point "$AT" "${2}5" a)"
  send_profiles "$1" "$3" "$2"
  annotate "${2}1" harbour
}

# --- the recorded requests -----------------------------------------------------------

# range_queries NAME SECONDS SETS MORE: the requests about the five minutes that
# start SECONDS after T, which hold SETS sets and MORE requests of send_last.
# Each line: label|status|class|needle|count|path, where the answer must hold
# the needle (an extended regular expression) count times, or at least once for
# "+". The class is written into queries.txt: an answer of the class window is
# about the whole 2-hour windows the range meets, so data sent later into the
# same window changes it; every other request is exact.
range_queries() {
  R="from=$((T + $2 * SECOND))&to=$((T + ($2 + 300) * SECOND))"
  cat <<Q
$1: trace list|200|exact|"trace_id"|$((3 * $3 + $4))|/api/v1/traces?$R
$1: trace list of the service billing|200|exact|"trace_id"|$3|/api/v1/traces?$R&service=billing
$1: trace list of a service nobody has|200|exact|"trace_id"|0|/api/v1/traces?$R&service=nobody
$1: text search: refund|200|exact|"span_id"|$((2 * $3))|/api/v1/search?q=refund&$R
$1: text search: a phrase over a line end|200|exact|"span_id"|$3|/api/v1/search?q=%22rate+limit%22&$R
$1: text search: refund and not denied|200|exact|"span_id"|$3|/api/v1/search?q=refund+-denied&$R
$1: text search: a word nobody wrote|200|exact|"span_id"|0|/api/v1/search?q=zzzznothing&$R
$1: log list|200|exact|"severity_text"|$((3 * $3 + $4))|/api/v1/logs?$R
$1: log text search: disk|200|exact|"severity_text"|$((2 * $3))|/api/v1/logs?$R&q=disk
$1: log text search: a word nobody wrote|200|exact|"severity_text"|0|/api/v1/logs?$R&q=zzzznothing
$1: metric names|200|window|"name"|2|/api/v1/metrics?$R
$1: metric series|200|window|"id"|2|/api/v1/metrics/series?name=compat.requests&$R
$1: metric query|200|exact|"series":2|1|/api/v1/metrics/query?name=compat.requests&$R&step=$((300 * SECOND))&fn=last
$1: metric query by host|200|exact|"series":1|2|/api/v1/metrics/query?name=compat.requests&$R&step=$((300 * SECOND))&fn=last&by=host
$1: profile types|200|exact|"largest_duration_ns"|+|/api/v1/profiles/types?$R
$1: profile flame graph: cpu|200|exact|"rows":[1-9]|1|/api/v1/profiles/flamegraph?$R&type=cpu
Q
}

# trace_query NUMBER SET
trace_query() {
  echo "trace $1 by id, of $2|200|exact|\"annotations\"|1|/api/v1/traces/$(printf '%032x' "$1")"
}

# Trace ids from 1000 on are the test's.
missing_query() {
  echo "trace that does not exist|404|exact|\"error\"|1|/api/v1/traces/$(printf '%032x' 999)"
}

# record DIR: asks the server at API the requests on standard input and writes
# DIR/queries.txt and DIR/answers/N.json.
record() {
  mkdir -p "$1/answers"
  n=0
  while IFS='|' read -r label status class needle count path; do
    n=$((n + 1))
    f=$1/answers/$n.json
    code=$(curl -sS -o "$f" -w '%{http_code}' "http://$API$path") || fail "GET $path failed"
    [ "$code" = "$status" ] || fail "$label: status $code, want $status: $(head -c 300 "$f")"
    got=$({ grep -oE "$needle" "$f" || true; } | wc -l | tr -d ' ')
    if [ "$count" = + ]; then
      [ "$got" -ge 1 ] || fail "$label: the answer has no $needle"
    else
      [ "$got" = "$count" ] || fail "$label: $needle is $got times in the answer, want $count: $(head -c 300 "$f")"
    fi
    echo "$label|$code|$class|$path" >> "$1/queries.txt"
  done
  echo "ok: recorded $n answers"
}

# copy_out VOLUME DIR: every file of the volume, as files of the user who runs
# the script. Git keeps no empty directory, so none is kept here either: what
# is tested before a commit is what a checkout holds.
copy_out() {
  mkdir -p "$2"
  docker run --rm --name "$NAME-copy" --user 0 --entrypoint tar -v "$1":/from:ro "$IMAGE" -C /from -cf - . > "$OUT/copy.tar"
  tar -xof "$OUT/copy.tar" -C "$2"
  rm "$OUT/copy.tar"
  find "$2" -type d -empty -delete
}

bytes() { find "$1" -type f -exec cat {} + | wc -c | tr -d ' '; }

# --- start -------------------------------------------------------------------------

PRINTED=$(docker run --rm --name "$NAME-version" "$IMAGE" --version) || fail "$IMAGE does not start"
must "$IMAGE is of this version" "$PRINTED" "nightswatchdb $VERSION"
IMAGE_ID=$(docker image inspect -f '{{.Id}}' "$IMAGE")
echo "== building the generator image"
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker image inspect "$COLLECTOR_IMAGE" >/dev/null 2>&1 || docker pull -q "$COLLECTOR_IMAGE" >/dev/null
docker network create "$NAME" >/dev/null

echo "== local: two sets of data, flushed one after the other, and merged"
S=$NAME-server1
up "$S" "-v $NAME-data:$DATA" --compaction-quiet 10s
start_collector "$S"
SINCE=$((T + SECOND))
send_set "$S" 1 1 maple
wait_flushed 1
send_set "$S" 2 31 cedar
wait_flushed 2
i=0
until [ "$(jnum "$ST" windows_with_many_parts)" = 0 ] && [ "$(jnum "$ST" merges_done)" -ge 5 ]; do
  i=$((i + 1))
  [ "$i" -le 120 ] || fail "the parts were not merged within 120 s: $ST"
  sleep 1
  ST=$(stats)
done
must "the first window holds one merged part of each kind" "$(parts)" "1 1 1 1 1 "
must "text is stored in pieces" "$([ "$(jnum "$ST" payload_stored_bytes)" -gt 0 ] && echo yes || echo no)" yes
stop "$S"

echo "== local: a third set in the next window, flushed and not merged"
S=$NAME-server2
up "$S" "-v $NAME-data:$DATA" --no-compaction
start_collector "$S"
SINCE=$((T + 7201 * SECOND))
send_set "$S" 3 7201 birch
wait_flushed 1
must "the second server has made one flush" "$(jnum "$ST" flushes)" 1
must "each window holds one part of each kind" "$(parts)" "2 2 2 2 2 "

echo "== local: five requests that stay in the log, the answers, and a kill"
# The flush timer of 30 s starts with the first of these requests: they and the
# answers have to be done before it ends.
send_last "$S" 4 7320
{
  range_queries "first window" 0 2 0
  range_queries "second window" 7200 1 1
  trace_query 11 "the first set"
  trace_query 21 "the second set"
  trace_query 31 "the third set"
  trace_query 41 "the log"
  missing_query
} > "$OUT/list"
record "$NEW/local" < "$OUT/list"
ST=$(stats)
[ "$(jnum "$ST" flushes)" = 1 ] || fail "the flush timer ended before the answers were recorded: run the script again"
must "five log records are in no part" "$(($(jnum "$ST" acked_lsn) - $(jnum "$ST" flushed_lsn)))" 5
docker kill -s KILL "$S" >/dev/null
must "the server was killed" "$(docker wait "$S")" 137
docker rm "$S" >/dev/null
copy_out "$NAME-data" "$NEW/local/data"

echo "== bucket: one set of data, every part off the local disk"
S=$NAME-server3
# A new volume belongs to root, and the server runs as another user.
docker run --rm --name "$NAME-chown" --user 0 --entrypoint chown -v "$NAME-store":/store "$IMAGE" 10001 /store
up "$S" "-v $NAME-bdata:$DATA -v $NAME-store:/store" --object-store file:///store --local-bytes 1 --no-compaction
start_collector "$S"
SINCE=$((T + SECOND))
send_set "$S" 1 1 maple
wait_flushed 1
must "the bucket holds one part of each kind" "$(parts)" "1 1 1 1 1 "
i=0
until [ "$(docker exec "$S" find $DATA/parts -type f | wc -l | tr -d ' ')" = 0 ]; do
  i=$((i + 1))
  [ "$i" -le 120 ] || fail "the parts did not leave the local disk within 120 s"
  sleep 1
done
{
  range_queries "first window" 0 1 0
  trace_query 11 "the set"
  missing_query
} > "$OUT/list"
record "$NEW/bucket" < "$OUT/list"
stop "$S"
copy_out "$NAME-store" "$NEW/bucket/store"
copy_out "$NAME-bdata" "$NEW/bucket/data"

echo "== the version directory"
cat > "$NEW/README.md" <<README
# What release $VERSION wrote

A data directory and a bucket written by the server of release $VERSION, with
the answers that server gave. \`crates/server/tests/compat.rs\` opens copies of
them with the build under test. They are never written again: a build that
cannot read them breaks the promise that stored data stays readable.

Made by, from the repository root:

    sh scripts/compat-fixture.sh $VERSION $IMAGE

\`$IMAGE --version\` printed \`$PRINTED\`. The image id was
\`$IMAGE_ID\`.

- \`local/data/\`: a data directory. The window at 2026-01-01T00:00:00Z holds
  one merged part of each kind (spans, logs, metrics, profiles, annotations),
  made of two flushes. The window two hours later holds one unmerged part of
  each kind. The log holds five records, one of each kind, that are in no part:
  the server was killed with SIGKILL.
- \`bucket/store/\` and \`bucket/data/\`: a bucket kept as a directory
  (\`--object-store file:///store --local-bytes 1\`) with one part of each kind,
  and the data directory of its server, which was stopped cleanly after every
  part had left its local disk.
- \`queries.txt\` beside each: one request a line,
  \`label|status|class|path\`. The answers of the class \`window\` count whole
  2-hour windows and are compared only until the test writes data of its own;
  those of the class \`exact\` are compared at every step.
- \`answers/N.json\`: the body the release sent for the request on line N, byte
  for byte.

An answer is changed by hand only for a fault of the release that wrote it, in
the commit that corrects the fault, with the reason written here.
README
SIZE=$(bytes "$NEW")
echo "$SIZE bytes in all"
for d in local/data/manifest local/data/parts local/data/wal local/answers \
  bucket/store/manifest bucket/store/parts bucket/data bucket/answers; do
  echo "$(bytes "$NEW/$d") bytes in $d"
done
for d in "$NEW"/local/data/parts/* "$NEW"/bucket/store/parts/*; do
  echo "$(bytes "$d") bytes in ${d#"$NEW"/}: $(ls "$d" | tr '\n' ' ')"
done
[ "$SIZE" -le "$MAX_BYTES" ] || fail "the version directory has $SIZE bytes, more than $MAX_BYTES"
mkdir -p "$KEPT"
mv "$NEW" "$KEPT/$VERSION"
echo "OK: $KEPT/$VERSION. Add to its README.md the commit or tag that $IMAGE was built from."
