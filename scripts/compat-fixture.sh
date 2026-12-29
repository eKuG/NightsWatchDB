#!/bin/sh
# Writes the kept directories of a release: small data directories and small
# buckets made by the release's own server, with the answers that server gave.
# The test crates/server/tests/compat.rs opens them with every later build.
#
#   sh scripts/compat-fixture.sh VERSION IMAGE
#
# VERSION is the release (0.1.0) and IMAGE a server image of it, which this
# script uses as it is and never builds: the published one, so that the
# directories are written by what users run. The result is the new directory
# crates/server/tests/fixtures/compat/VERSION/:
#   - local/: a data directory. Its first window holds one merged part of each
#     kind (spans, logs, metrics, profiles, annotations) and its second window
#     one unmerged part of each kind. Its log holds records of each kind that
#     are in no part, and ends in the middle of a record: the server died while
#     it wrote it;
#   - bucket/: a bucket kept as a directory (store/) with one merged part of each
#     kind, and the data directory of its server (data/), which still has these
#     parts on its local disk and has records of each kind in its log: the server
#     was killed with SIGKILL;
#   - local-plain/ and bucket-plain/: the same two for an installation that never
#     received a profile, whose manifest is of an older version. Both servers were
#     stopped cleanly, and no part is left on the local disk of the second;
#   - in each, queries.txt (label|status|class|path, one request a line) with
#     answers/N.json, the body the release sent for the request on line N, and
#     sql.txt (label|statement) with sql/N.txt, the rows it sent for the statement
#     on line N;
#   - README.md, which says what it was made from and what it holds.
# Every time that is sent is fixed (January 2026) and every request names its
# range, so an answer does not depend on when the script ran. What the script
# expects of an answer is checked while it is recorded: a search that is to
# find two spans has to find two.
#
# The requests in compat-fixture/ hold what the load generator does not make:
# every type of attribute value, every kind of metric point, exemplars, bodies
# that are not text, every field of a profile, annotations on spans and deletes.
# In them @n@ is the number of the set, @word@ its word, @s@ its time in seconds,
# @s10@ and @s20@ that time and 10 and 20 seconds, @since@ the start of its
# cumulative series and @all@ the list in attributes.json.
#
# The generator image is built from bench/tracegen. The script needs the
# network only for images that are not there yet. Everything it creates
# (containers, network, volumes, the generator image) is removed on exit, and
# nothing is left in the repository when it fails. It takes about five minutes,
# most of them waiting for the flush interval of 30 s.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
[ $# = 2 ] || { echo "usage: sh scripts/compat-fixture.sh VERSION IMAGE" >&2; exit 2; }
VERSION=$1
IMAGE=$2
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
PSQL_IMAGE=postgres:17-alpine
REQUESTS=$ROOT/scripts/compat-fixture
KEPT=$ROOT/crates/server/tests/fixtures/compat
# The most bytes a version directory may have. The test asserts the same.
MAX_BYTES=2097152
NAME=nwdb-compat-$$
GEN_IMAGE=$NAME-tracegen
COLL=$NAME-collector
DATA=/var/lib/nightswatchdb
SECOND=1000000000
# The largest file the server of local/ may write while its last records arrive.
# A record that would pass it is written up to this byte, and the next byte ends
# the process: a log that stops in the middle of a record, on purpose.
LOG_BYTES=65536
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
  rm -rf "$OUT" "$KEPT"/.new.$$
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

# up CONTAINER DOCKERARGS ARGS...: a server of the release. DOCKERARGS are its
# volumes and what else docker run needs. Sets API to its published HTTP address.
# A build that refuses to listen on every interface without credentials is told
# that this is wanted; 0.1.0 does not know the variable and ignores it.
up() {
  cn=$1
  dockerargs=$2
  shift 2
  docker run -d --name "$cn" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    $dockerargs -p 127.0.0.1::4320 "$IMAGE" "$@" >/dev/null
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
  docker run -d --name "$COLL" --network "$NAME" -p 127.0.0.1::4318 "$COLLECTOR_IMAGE" \
    --feature-gates=service.profilesSupport --config "yaml:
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
    profiles: {receivers: [otlp], exporters: [otlp]}
" >/dev/null
  COLLECTOR=$(docker port "$COLL" 4318/tcp | head -n 1)
  i=0
  until curl -fsS -o /dev/null -H 'Content-Type: application/json' -d '{}' "http://$COLLECTOR/v1/traces" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -le 120 ] || { docker logs "$COLL" 2>&1 | tail -n 20 >&2; fail "the Collector did not become ready"; }
    sleep 0.5
  done
}

# OTLP profiles are still a development version, and so is their path.
signal_path() { [ "$1" = profiles ] && echo v1development/profiles || echo "v1/$1"; }

# send SIGNAL [JSON]: sends JSON, or without it the file $OUT/request. The
# Collector must answer 200 with no partial success, which means the server stored
# the data.
send() {
  [ -z "${2:-}" ] || printf '%s' "$2" > "$OUT/request"
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    --data-binary @"$OUT/request" "http://$COLLECTOR/$(signal_path "$1")") || fail "sending $1 failed"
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

# annotate COUNT JSON: COUNT annotations. Their times are fixed too (the default
# is the time of the request).
annotate() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "$2" "http://$API/api/v1/annotations") || fail "annotating failed"
  [ "$code" = 200 ] || fail "annotating: status $code: $(cat "$OUT/reply")"
  [ "$(cat "$OUT/reply")" = "{\"accepted\":$1,\"rejected\":[]}" ] || fail "annotating: $(cat "$OUT/reply")"
}

# score TRACE LABEL: an annotation as JSON.
score() {
  printf '{"annotations":[{"trace_id":"%032x","name":"quality","source":"judge","time_ns":%s,"value":0.9,"label":"%s"}]}' "$1" "$AT" "$2"
}

PROMPT=gen_ai.prompt

# send_set SERVER NUMBER SECONDS WORD [plain]: five requests, one of each kind,
# or four without profiles when plain is given, whose times start SECONDS after T. The traces are NUMBER1 and NUMBER3 of the service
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
  [ -n "${5:-}" ] || send_profiles "$1" "$3" "$2"
  annotate 1 "$(score "${2}1" "$4")"
}

# fill FILE NUMBER SECONDS WORD: a request of compat-fixture/ with its marks filled.
fill() {
  s=$((T / SECOND + $3))
  sed -e "s|@all@|$(tr '\n' ' ' < "$REQUESTS/attributes.json")|g" -e "s/@n@/$2/g" -e "s/@word@/$4/g" \
    -e "s/@s@/$s/g" -e "s/@s10@/$((s + 10))/g" -e "s/@s20@/$((s + 20))/g" -e "s/@since@/$((SINCE / SECOND))/g" \
    "$REQUESTS/$1"
}

# send_shapes NUMBER SECONDS WORD: five requests that hold every type of value,
# every kind of point and every field of a profile. Their trace is c<NUMBER>00.
send_shapes() {
  for signal in traces logs metrics profiles; do
    fill $signal.json "$@" > "$OUT/request"
    send $signal
  done
  annotate 5 "$(fill annotations.json "$@")"
}

# library_span TRACE SPAN KEY FILE: a request of one span of the service library
# whose attribute KEY is the text in FILE, which is ready for a JSON string.
library_span() {
  {
    printf '{"resourceSpans":[{"resource":{"attributes":[%s]},"scopeSpans":[{"scope":{"name":"compat"},"spans":[' "$(sv service.name library)"
    printf '{"traceId":"%032x","spanId":"%016x","name":"library","kind":1,"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[{"key":"%s","value":{"stringValue":"' \
      "$1" "$2" "$((AT + $2 * 1000))" "$((AT + $2 * 1000 + 500))" "$3"
    cat "$4"
    printf '"}}]}]}]}]}'
  } > "$OUT/request"
  send traces
}

# send_long NUMBER SECONDS: trace NUMBER5, two spans with one text of 1.1 MiB,
# which is more than a block of the piece store holds. It is stored once in a
# part, whatever part of it repeats, and compresses to nearly nothing.
send_long() {
  AT=$((T + $2 * SECOND))
  awk 'BEGIN { for (i = 0; i < 29000; i++) printf "the tide comes in and the tide goes out "; printf "while the lighthouse keeper sleeps" }' > "$OUT/text"
  library_span "${1}5" "${1}51" $PROMPT "$OUT/text"
  library_span "${1}5" "${1}52" $PROMPT "$OUT/text"
}

# send_many NUMBER SECONDS: trace NUMBER6, four spans with 1,040 messages each.
# Every message is a piece of its own: the same 1,030 words, and two of them again
# that tell it from the others. The text index closes a group of words when the
# lists of the open group take 32 MiB of memory, which happens in message 4,097,
# so the index of the part has two groups. The lists are runs of consecutive
# numbers, which take little on the disk.
send_many() {
  AT=$((T + $2 * SECOND))
  for i in 1 2 3 4; do
    awk -v first=$((1040 * (i - 1))) 'BEGIN {
      s = "abcdefghijklmnopqrstuvwxyz0123456789"
      for (w = 0; w < 1030; w++) {
        word[w] = substr(s, int(w / 36) + 1, 1) substr(s, w % 36 + 1, 1)
        all = all word[w] " "
      }
      for (m = first; m < first + 1040; m++) {
        mark = (m == 0) ? "firstmessage " : (m == 4159) ? "lastmessage " : ""
        printf "%s\\\"%s%s%s %s\\\"", (m == first) ? "[" : ",", all, mark, word[int(m / 1030)], word[m % 1030]
      }
      printf "]"
    }' > "$OUT/text"
    library_span "${1}6" "${1}6$i" gen_ai.input.messages "$OUT/text"
  done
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
  annotate 1 "$(score "${2}1" harbour)"
}

# --- the recorded requests -----------------------------------------------------------

# range SECONDS: the five minutes that start SECONDS after T, as parameters.
range() { echo "from=$((T + $1 * SECOND))&to=$((T + ($1 + 300) * SECOND))"; }

# range_queries NAME SECONDS SETS MORE SHAPES BIG [plain]: the requests about the
# five minutes that start SECONDS after T, which hold SETS sets, MORE requests of
# send_last, SHAPES requests of send_shapes and BIG traces of the service library.
# Each line: label|status|class|needle|count|path, where the answer must hold
# the needle (an extended regular expression) count times, or at least once for
# "+". The class is written into queries.txt: an answer of the class window is
# about the whole 2-hour windows the range meets, so a metric that is sent later
# into the same window is in it too; every other request is exact.
range_queries() {
  R=$(range "$2")
  cat <<Q
$1: trace list|200|exact|"root_name"|$((3 * $3 + $4 + $5 + $6))|/api/v1/traces?$R&limit=1000
$1: trace list of the service billing|200|exact|"trace_id"|$3|/api/v1/traces?$R&service=billing
$1: trace list of a service nobody has|200|exact|"trace_id"|0|/api/v1/traces?$R&service=nobody
$1: tokens by model|200|exact|"model"|+|/api/v1/tokens?$R
$1: entity graph|200|exact|"src"|+|/api/v1/graph?$R
$1: entities|200|exact|"type":"service"|$((2 + ($5 > 0) + ($6 > 0)))|/api/v1/entities?$R
$1: text search: refund|200|exact|"span_id"|$((2 * $3))|/api/v1/search?q=refund&$R
$1: text search: a phrase over a line end|200|exact|"span_id"|$3|/api/v1/search?q=%22rate+limit%22&$R
$1: text search: refund and not denied|200|exact|"span_id"|$3|/api/v1/search?q=refund+-denied&$R
$1: text search: a word nobody wrote|200|exact|"span_id"|0|/api/v1/search?q=zzzznothing&$R
$1: log list|200|exact|"key"|$((3 * $3 + $4 + 8 * $5))|/api/v1/logs?$R&limit=1000
$1: log text search: disk|200|exact|"severity_text"|$((2 * $3))|/api/v1/logs?$R&q=disk
$1: log text search: a word nobody wrote|200|exact|"severity_text"|0|/api/v1/logs?$R&q=zzzznothing
$1: metric names|200|window|"name"|$((2 + 6 * ($5 > 0)))|/api/v1/metrics?$R
$1: metric series|200|exact|"id"|2|/api/v1/metrics/series?name=compat.requests&$R
$1: metric query|200|exact|"series":2|1|/api/v1/metrics/query?name=compat.requests&$R&step=$((300 * SECOND))&fn=last
$1: metric query by host|200|exact|"series":1|2|/api/v1/metrics/query?name=compat.requests&$R&step=$((300 * SECOND))&fn=last&by=host
Q
  [ -n "${7:-}" ] || cat <<Q
$1: profile types|200|exact|"largest_duration_ns"|+|/api/v1/profiles/types?$R
$1: profile flame graph: cpu|200|exact|"rows":[1-9]|1|/api/v1/profiles/flamegraph?$R&type=cpu
Q
}

# shape_queries NAME SECONDS SETS MORE: the requests about SETS requests of
# send_shapes in parts and MORE in the log.
shape_queries() {
  R=$(range "$2")
  Q="$R&step=$((300 * SECOND))"
  cat <<Q
$1: text search: a word of an event|200|exact|"span_id"|$3|/api/v1/search?q=lantern&$R
$1: text search: a word of a link|200|exact|"span_id"|$3|/api/v1/search?q=anchor&$R
$1: text search: a phrase of a message that two spans share|200|exact|"span_id"|$((2 * $3))|/api/v1/search?q=%22harbour+gate%22&$R
$1: text search: a word that was sent escaped|200|exact|"span_id"|$3|/api/v1/search?q=caf%C3%A9&$R
$1: log text search: a word inside a map|200|exact|"key"|$3|/api/v1/logs?$R&q=compass
$1: log text search: a word inside a list|200|exact|"key"|$3|/api/v1/logs?$R&q=sextant
$1: series with every type of attribute|200|exact|"id"|1|/api/v1/metrics/series?name=compat.latency&$R
$1: series of a gauge|200|exact|"id"|2|/api/v1/metrics/series?name=compat.load&$R
$1: series of a summary|200|exact|"id"|1|/api/v1/metrics/series?name=compat.duration&$R
$1: histogram quantile|200|exact|"series":1|1|/api/v1/metrics/query?name=compat.latency&$Q&fn=quantile&q=0.9
$1: histogram increase|200|exact|"series":1|1|/api/v1/metrics/query?name=compat.latency&$Q&fn=increase
$1: exponential histogram, end of the lowest bucket|200|exact|"values":\[-8|1|/api/v1/metrics/query?name=compat.size&$Q&fn=quantile&q=0
$1: exponential histogram, end of the highest bucket|200|exact|"values":\[2|1|/api/v1/metrics/query?name=compat.size&$Q&fn=quantile&q=1
$1: gauge of doubles by a double attribute|200|exact|"of.double":"0.1"|1|/api/v1/metrics/query?name=compat.load&$Q&fn=max&by=of.double
$1: delta sum of doubles|200|exact|"series":1|1|/api/v1/metrics/query?name=compat.sent&$Q&fn=sum
$1: sum that goes down|200|exact|"series":1|1|/api/v1/metrics/query?name=compat.queue&$Q&fn=min
$1: exemplars of a histogram|200|exact|"point_time"|$((2 * ($3 + $4)))|/api/v1/metrics/exemplars?name=compat.latency&$R
$1: exemplars of a gauge|200|exact|"exemplar.word"|$(($3 + $4))|/api/v1/metrics/exemplars?name=compat.load&$R
$1: profile flame graph with inlined, unnamed and no frames|200|exact|"rows":$((3 * ($3 + $4))),|1|/api/v1/profiles/flamegraph?$R&type=shapes&agg=sum
Q
}

# span_flame_query NUMBER SECONDS SET
span_flame_query() {
  echo "profile flame graph of one span, of $3|200|exact|\"rows\":1,|1|/api/v1/profiles/flamegraph?$(range "$2")&type=shapes&trace_id=0000000000000000000000000000c${1}00&span_id=000000000000c${1}01"
}

# trace_query NUMBER SET
trace_query() {
  echo "trace $1 by id, of $2|200|exact|\"annotations\"|1|/api/v1/traces/$(printf '%032x' "$1")"
}

# shape_trace_query NUMBER SET ANNOTATIONS
shape_trace_query() {
  echo "trace c${1}00 by id, of $2|200|exact|\"source\":\"human\"|$3|/api/v1/traces/0000000000000000000000000000c${1}00"
}

# Trace ids from 1000 to 1999 are the test's.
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

# record_flushed DIR: asks the requests of DIR/queries.txt again, now that what
# was in the log is in parts, and keeps an answer that is not the same as before
# in DIR/answers/N.flushed.json. Text search reads parts only. How far the log
# reaches (a key that ends in lsn) is not compared.
no_lsn() { sed 's/"[a-z_]*lsn":[0-9]*//g' "$1"; }
record_flushed() {
  n=0
  changed=0
  while IFS='|' read -r label status class path; do
    n=$((n + 1))
    f=$1/answers/$n.flushed.json
    code=$(curl -sS -o "$f" -w '%{http_code}' "http://$API$path") || fail "GET $path failed"
    [ "$code" = "$status" ] || fail "$label: status $code after the flush, want $status: $(head -c 300 "$f")"
    if [ "$(no_lsn "$f")" = "$(no_lsn "$1/answers/$n.json")" ]; then
      rm "$f"
    else
      changed=$((changed + 1))
      case $path in
        *"?q="* | *"&q="*) ;;
        *) fail "$label: this answer is not to change with a flush: $(head -c 300 "$f")" ;;
      esac
    fi
  done < "$1/queries.txt"
}

# statements NAME SECONDS SPANS LOGS POINTS ANNOTATIONS [PROFILES [SHAPES]]: SQL
# about the same five minutes, label|rows|statement. Of a text too long to keep,
# its length and both ends are recorded.
statements() {
  W="between $((T + $2 * SECOND)) and $((T + ($2 + 300) * SECOND - 1))"
  cat <<Q
$1: spans|$3|select trace_id, span_id, parent_span_id, start_ns, end_ns, name, kind, status_code, status_message, trace_state, flags, service_name, scope_name, scope_version, resource_schema_url, scope_schema_url, operation, provider, request_model, response_model, input_tokens, output_tokens, conversation_id, session_id, user_id, agent_name, tool_name, error_type, dropped_attributes_count, dropped_events_count, dropped_links_count, arrival from spans where start_ns $W order by trace_id, span_id
$1: attributes, events and links of spans|$3|select trace_id, span_id, length(attrs), case when length(attrs) < 10000 then attrs else left(attrs, 100) end, right(attrs, 100), events, links from spans where start_ns $W order by trace_id, span_id
$1: resources and scopes of spans|+|select distinct resource, scope from spans where start_ns $W order by resource, scope
$1: traces|+|select trace_id, start_ns, end_ns, root_service, root_name, span_count, error, input_tokens, output_tokens, models, session_id, user_id from traces where start_ns $W order by trace_id
$1: logs|$4|select time_ns, time_unix_nano, observed_time_unix_nano, trace_id, span_id, severity_number, severity_text, body, attrs, dropped_attributes_count, flags, event_name, service_name, scope_name, scope_version, resource_schema_url, scope_schema_url, arrival, seq from logs where time_ns $W order by time_ns, arrival, seq
$1: resources and scopes of logs|+|select distinct resource, scope from logs where time_ns $W order by resource, scope
$1: metric points|$5|select series_id, time_ns, start_ns, flags, int_value, double_value, count, sum, min, max, bounds, bucket_counts, scale, zero_count, zero_threshold, positive_offset, negative_offset, positive_counts, negative_counts, quantiles, quantile_values, exemplars from metric_points where time_ns $W order by series_id, time_ns
$1: annotations|$6|select trace_id, span_id, time_ns, name, source, value, label, replace(comment, chr(10), '/'), arrival from annotations where time_ns $W order by trace_id, span_id, name, source
Q
  [ -z "${7:-}" ] || cat <<Q
$1: profile samples by type|+|select service_name, sample_type, sample_unit, value_kind, period_type, period_unit, period, count(*), sum(value) from profile_samples where time_ns $W group by 1, 2, 3, 4, 5, 6, 7 order by 1, 2, 3, 7
$1: profile samples|$7|select time_ns, value, profile_id, profile_start, duration_ns, trace_id, span_id, stack_id, function, cardinality(functions), left(array_to_string(functions, ','), 200), left(array_to_string(files, ','), 200), left(array_to_string(lines, ','), 100), left(array_to_string(build_ids, ','), 200), timestamps, values, attrs, profile_attrs, resource from profile_samples where time_ns $W and sample_type = 'cpu' order by profile_id, stack_id, value, timestamps limit $7
Q
  [ -z "${8:-}" ] || cat <<Q
$1: profile samples of every shape|$8|select time_ns, value, value_kind, sample_type, sample_unit, period_type, period_unit, period, profile_id, profile_start, duration_ns, trace_id, span_id, stack_id, function, functions, system_names, files, lines, addresses, mapping_files, build_ids, frame_types, timestamps, values, attrs, profile_attrs, scope, resource from profile_samples where time_ns $W and service_name = 'shapes' order by sample_type, time_ns, value, stack_id
Q
}

# series_statement SERIES: the table of series has no time.
series_statement() {
  echo "metric series|$1|select series_id, name, kind, temporality, monotonic, unit, description, metadata, service_name, scope_name, scope_version, resource_schema_url, scope_schema_url, resource, scope, attrs from metric_series where name like 'compat.%' order by series_id"
}

# record_sql DIR SERVER: runs the statements on standard input in one session and
# writes DIR/sql.txt and DIR/sql/N.txt: a row a line, its columns separated by a
# tab, NULL for a null.
record_sql() {
  mkdir -p "$1/sql"
  n=0
  : > "$OUT/statements"
  : > "$OUT/counts"
  while IFS='|' read -r label count statement; do
    n=$((n + 1))
    echo "$label|$statement" >> "$1/sql.txt"
    echo "$n|$count|$label" >> "$OUT/counts"
    printf '\\echo @@ %s\n%s;\n' "$n" "$statement" >> "$OUT/statements"
  done
  docker run --rm -i --name "$NAME-psql" --network "$NAME" -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql -h "$2" -p 4322 -U any -d nwdb -X -q -A -t -F "$(printf '\t')" -P null=NULL -v ON_ERROR_STOP=1 \
    < "$OUT/statements" > "$OUT/rows" || fail "psql failed"
  awk -v dir="$1/sql" '/^@@ / { if (f) close(f); f = dir "/" $2 ".txt"; printf "" > f; next } { print > f }' "$OUT/rows"
  while IFS='|' read -r i count label; do
    got=$(wc -l < "$1/sql/$i.txt" | tr -d ' ')
    if [ "$count" = + ]; then
      [ "$got" -ge 1 ] || fail "$label: the statement gave no row"
    else
      [ "$got" = "$count" ] || fail "$label: the statement gave $got rows, want $count: $(head -c 300 "$1/sql/$i.txt")"
    fi
  done < "$OUT/counts"
  echo "ok: recorded the rows of $n statements"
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

# --- what a directory has to hold ------------------------------------------------------

# newest DIR: the format version of the newest manifest in DIR, which is the only
# one a start reads.
newest() {
  jnum "$(cat "$(ls "$1"/manifest/*.json | tail -n 1)")" format_version
}

# word_groups FILE: the groups of words a text index has, from its footer.
word_groups() { tail -c 60 "$1" | od -An -tu4 -N4 | tr -d ' '; }

# wait_merged N: no window holds two parts of a kind any more, after N merges.
wait_merged() {
  i=0
  until [ "$(jnum "$ST" windows_with_many_parts)" = 0 ] && [ "$(jnum "$ST" merges_done)" -ge "$1" ]; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "the parts were not merged within 120 s: $ST"
    sleep 1
    ST=$(stats)
  done
}

# in_the_log N: the last N records are in no part, and the server has not flushed.
in_the_log() {
  ST=$(stats)
  [ "$(jnum "$ST" flushes)" = 0 ] || fail "the flush timer ended before the answers were recorded: run the script again"
  must "$1 log records are in no part" "$(($(jnum "$ST" acked_lsn) - $(jnum "$ST" flushed_lsn)))" "$1"
}

# own_store: a new volume belongs to root, and the server runs as another user.
own_store() {
  docker run --rm --name "$NAME-chown" --user 0 --entrypoint chown -v "$1":/store "$IMAGE" 10001 /store
}

# --- start -------------------------------------------------------------------------

PRINTED=$(docker run --rm --name "$NAME-version" "$IMAGE" --version) || fail "$IMAGE does not start"
must "$IMAGE is of this version" "$PRINTED" "nightswatchdb $VERSION"
echo "== building the generator image"
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker image inspect "$COLLECTOR_IMAGE" >/dev/null 2>&1 || docker pull -q "$COLLECTOR_IMAGE" >/dev/null
docker image inspect "$PSQL_IMAGE" >/dev/null 2>&1 || docker pull -q "$PSQL_IMAGE" >/dev/null
docker network create "$NAME" >/dev/null

echo "== local: two sets of data, flushed one after the other, and merged"
S=$NAME-server1
up "$S" "-v $NAME-data:$DATA" --compaction-quiet 10s
start_collector "$S"
SINCE=$((T + SECOND))
send_set "$S" 1 1 maple
send_shapes 1 1 maple
send_long 1 1
wait_flushed 1
send_set "$S" 2 31 cedar
send_shapes 2 31 cedar
annotate 1 "$(fill delete.json 1 31 maple)"
send_long 2 31
wait_flushed 2
wait_merged 5
must "the first window holds one merged part of each kind" "$(parts)" "1 1 1 1 1 "
stop "$S"

echo "== local: a third set in the next window, flushed and not merged"
S=$NAME-server2
up "$S" "-v $NAME-data:$DATA" --no-compaction
start_collector "$S"
SINCE=$((T + 7201 * SECOND))
send_set "$S" 3 7201 birch
send_shapes 3 7201 birch
send_long 3 7201
send_many 3 7201
wait_flushed 1
must "the second server has made one flush" "$(jnum "$ST" flushes)" 1
must "each window holds one part of each kind" "$(parts)" "2 2 2 2 2 "
stop "$S"

echo "== local: requests that stay in the log, the answers, and a death while writing"
S=$NAME-server3
# Without a process of its own as the first one the server would not die of the
# signal that passing the limit sends.
up "$S" "-v $NAME-data:$DATA --init --ulimit fsize=$LOG_BYTES:$LOG_BYTES" --no-compaction
start_collector "$S"
# The flush timer of 30 s starts with the first of these requests: they and the
# answers have to be done before it ends.
send_last "$S" 4 7320
send_shapes 4 7320 aspen
annotate 1 "$(fill delete.json 3 7320 birch)"
{
  range_queries "first window" 0 2 0 2 2
  shape_queries "first window" 0 2 0
  range_queries "second window" 7200 1 1 2 2
  shape_queries "second window" 7200 1 1
  echo "text search: a phrase at the end of a text of 1.1 MiB|200|exact|\"span_id\"|2|/api/v1/search?q=%22lighthouse+keeper+sleeps%22&$(range 7200)"
  echo "text search: a word in both groups of the index|200|exact|\"span_id\"|4|/api/v1/search?q=aa&$(range 7200)"
  echo "text search: a word in the first group|200|exact|\"span_id\"|1|/api/v1/search?q=firstmessage&$(range 7200)"
  echo "text search: a word in the second group|200|exact|\"span_id\"|1|/api/v1/search?q=lastmessage&$(range 7200)"
  echo "text search: a prefix in both groups|200|exact|\"span_id\"|2|/api/v1/search?q=(firstmess*+OR+lastmess*)&$(range 7200)"
  trace_query 11 "the first set"
  trace_query 21 "the second set"
  trace_query 31 "the third set"
  trace_query 41 "the log"
  span_flame_query 1 0 "the first set"
  span_flame_query 3 7200 "the third set"
  span_flame_query 4 7200 "the log"
  shape_trace_query 1 "the first set" 1
  shape_trace_query 2 "the second set" 2
  shape_trace_query 3 "the third set" 1
  shape_trace_query 4 "the log" 2
  missing_query
} > "$OUT/list"
record "$NEW/local" < "$OUT/list"
{
  statements "first window" 0 22 22 30 9 12 8
  statements "second window" 7200 20 20 26 9 12 8
  series_statement 10
} > "$OUT/list"
record_sql "$NEW/local" "$S" < "$OUT/list"
in_the_log 11
{
  printf '{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"%s","body":{"stringValue":"' "$AT"
  awk 'BEGIN { for (i = 0; i < 9000; i++) printf "cut short " }'
  printf '"}}]}]}]}'
} > "$OUT/request"
curl -sS -o /dev/null --max-time 20 -H 'Content-Type: application/json' --data-binary @"$OUT/request" "http://$COLLECTOR/v1/logs" 2>/dev/null || true
must "the server ended while it wrote a record" "$(docker wait "$S")" 153
docker rm "$S" >/dev/null
copy_out "$NAME-data" "$NEW/local/data"
must "the log ends at the byte the limit allows" "$(bytes "$NEW/local/data/wal")" "$LOG_BYTES"
must "a text index has two groups" "$(word_groups "$NEW/local/data/parts/$(basename "$(ls -S "$NEW"/local/data/parts/*/text.idx | head -n 1 | xargs dirname)")/text.idx")" 2

echo "== local: the answers when the log is in parts, from the server started again"
up "$S" "-v $NAME-data:$DATA" --no-compaction
stop "$S"
up "$S" "-v $NAME-data:$DATA" --no-compaction
record_flushed "$NEW/local"
must "the answers of the six searches that find words of the log changed" "$changed" 6
docker rm -f "$S" >/dev/null

echo "== bucket: two sets of data, merged, and requests that stay in the log"
S=$NAME-server4
own_store "$NAME-store"
up "$S" "-v $NAME-bdata:$DATA -v $NAME-store:/store" --object-store file:///store --compaction-quiet 10s
start_collector "$S"
SINCE=$((T + SECOND))
send_set "$S" 1 1 maple
wait_flushed 1
send_set "$S" 2 31 cedar
wait_flushed 2
wait_merged 5
must "the bucket holds one merged part of each kind" "$(parts)" "1 1 1 1 1 "
stop "$S"
S=$NAME-server5
up "$S" "-v $NAME-bdata:$DATA -v $NAME-store:/store" --object-store file:///store --no-compaction
start_collector "$S"
send_last "$S" 4 120
{
  range_queries "first window" 0 2 1 0 0
  trace_query 11 "the first set"
  trace_query 21 "the second set"
  trace_query 41 "the log"
  missing_query
} > "$OUT/list"
record "$NEW/bucket" < "$OUT/list"
{
  statements "first window" 0 11 7 11 3 12
  series_statement 3
} > "$OUT/list"
record_sql "$NEW/bucket" "$S" < "$OUT/list"
in_the_log 5
docker kill -s KILL "$S" >/dev/null
must "the server was killed" "$(docker wait "$S")" 137
docker rm "$S" >/dev/null
copy_out "$NAME-store" "$NEW/bucket/store"
copy_out "$NAME-bdata" "$NEW/bucket/data"
must "every part is on the local disk too" "$(ls "$NEW/bucket/data/parts")" "$(ls "$NEW/bucket/store/parts")"

echo "== local-plain and bucket-plain: one set of data without profiles"
own_store "$NAME-pstore"
for d in local-plain bucket-plain; do
  S=$NAME-server-$d
  if [ $d = local-plain ]; then
    up "$S" "-v $NAME-pdata:$DATA" --no-compaction
  else
    up "$S" "-v $NAME-pbdata:$DATA -v $NAME-pstore:/store" --object-store file:///store --local-bytes 1 --no-compaction
  fi
  start_collector "$S"
  send_set "$S" 1 1 maple plain
  wait_flushed 1
  must "$d holds one part of each kind but profiles" "$(parts)" "1 1 1 0 1 "
  if [ $d = bucket-plain ]; then
    i=0
    until [ "$(docker exec "$S" find $DATA/parts -type f | wc -l | tr -d ' ')" = 0 ]; do
      i=$((i + 1))
      [ "$i" -le 120 ] || fail "the parts did not leave the local disk within 120 s"
      sleep 1
    done
  fi
  {
    range_queries "first window" 0 1 0 0 0 plain
    trace_query 11 "the set"
    missing_query
  } > "$OUT/list"
  record "$NEW/$d" < "$OUT/list"
  {
    statements "first window" 0 5 3 5 1
    series_statement 3
  } > "$OUT/list"
  record_sql "$NEW/$d" "$S" < "$OUT/list"
  stop "$S"
done
copy_out "$NAME-pdata" "$NEW/local-plain/data"
copy_out "$NAME-pstore" "$NEW/bucket-plain/store"
copy_out "$NAME-pbdata" "$NEW/bucket-plain/data"
must "no part is on the local disk" "$([ -e "$NEW/bucket-plain/data/parts" ] && echo some || echo none)" none
echo "== the version directory"
# The published image is named by its digest in the registry and its label gives
# the commit. An image that was built here has neither: its README says so.
DIGEST=$(docker image inspect -f '{{range .RepoDigests}}{{println .}}{{end}}' "$IMAGE" | head -n 1)
COMMIT=$(docker image inspect -f '{{json .Config.Labels}}' "$IMAGE" | sed -n 's/.*"org.opencontainers.image.revision":"\([0-9a-f]*\)".*/\1/p')
if [ -n "$DIGEST" ]; then
  FROM="the published image \`$DIGEST\`"
else
  FROM="an image that was not published yet"
fi
cat > "$NEW/README.md" <<README
# What release $VERSION wrote

Data directories and buckets written by the server of release $VERSION, with
the answers that server gave. \`crates/server/tests/compat.rs\` opens copies of
them with the build under test. They are never written again: a build that
cannot read them breaks the promise that stored data stays readable.

Made by \`scripts/compat-fixture.sh\` from $FROM,
which prints \`$PRINTED\` and was built from the tag \`v$VERSION\`, commit
\`${COMMIT:-unknown}\`.

| Directory | What it holds | Newest manifest |
|---|---|---|
| \`local/data/\` | A data directory. The window at 2026-01-01T00:00:00Z holds one merged part of each kind (spans, logs, metrics, profiles, annotations), made of two flushes; the window two hours later one unmerged part of each kind. The log holds eleven records, of all kinds, that are in no part, and then the beginning of one more: the server died while it wrote it (it had reached the file size it was allowed). | version $(newest "$NEW/local/data") |
| \`bucket/store/\`, \`bucket/data/\` | A bucket kept as a directory (\`--object-store file:///store\`) with one merged part of each kind, and the data directory of its server, which has these parts on its local disk too and five records in its log, one of each kind. The server was killed with SIGKILL. | version $(newest "$NEW/bucket/store") |
| \`local-plain/data/\` | A data directory that never received a profile: one part of each other kind. The server was stopped cleanly. | version $(newest "$NEW/local-plain/data") |
| \`bucket-plain/store/\`, \`bucket-plain/data/\` | The same for a bucket. No part was left on the local disk (\`--local-bytes 1\`) when the server was stopped cleanly. | version $(newest "$NEW/bucket-plain/store") |

Beside each:

- \`queries.txt\`: one request a line, \`label|status|class|path\`, and
  \`answers/N.json\`, the body the release sent for the request on line N, byte
  for byte. An answer of the class \`window\` is about whole 2-hour windows, so
  it gains a metric that is written into them later; those of the class \`exact\`
  stay as they are.
- \`answers/N.flushed.json\`, only for the requests whose answer changed when the
  release was started again and had written its log to parts: text search reads
  parts only.
- \`sql.txt\`: one statement a line, \`label|statement\`, and \`sql/N.txt\`, the
  rows the release sent for the statement on line N: a row a line, a tab
  between columns, \`NULL\` for a null.

What the data has, in \`local/\` in a merged part, in an unmerged part and in the
log:

- attribute values of every type (text, bool, integer, double, bytes, array, list
  of key and value, none) on resources, scopes, spans, events, links, log
  records, metric points, exemplars, profiles and their samples; log bodies of
  every type;
- sums and gauges of integers and doubles, cumulative and delta, explicit and
  exponential histograms, summaries, exemplars, and a point without a value;
- profiles with every field of a mapping, a location and a function, inlined and
  unnamed frames, an empty stack, a link, timestamps with and without values, and
  one with neither an id nor a time of its own;
- annotations with a value, a label and a comment, on traces and on spans, and
  deletes: of an annotation in the same part, of one in another part before the
  merge, and in the log of one that is in a part;
- in the parts, a text of 1.1 MiB, more than a block of the piece store, and
  texts that several spans share;
- in the unmerged part of spans, a text index of two groups of words, over 4,160
  messages.

What they do not have:

- a log of more than one file: a file ends at 256 MiB;
- a real cloud bucket: both buckets are directories behind \`file://\`;
- anything written on a big-endian machine;
- a Parquet file of more than one row group: a group holds 16,384 rows;
- a manifest of version 1, 2 or 3: this release reads them and does not write
  them.

Stored here but in no answer of this release, over HTTP or SQL, so a wrong
reading of them is not noticed: of a frame the address as sent and the start,
limit and file offset of its mapping; of a profile the count of dropped
attributes, the name and version of its scope and the schema URLs.

An answer is changed by hand only for a fault of the release that wrote it, in
the commit that corrects the fault, with the reason written here.
README
SIZE=$(bytes "$NEW")
echo "$SIZE bytes in all"
for d in "$NEW"/*/*/ "$NEW"/*/data/*/ "$NEW"/*/store/*/; do
  echo "$(bytes "$d") bytes in ${d#"$NEW"/}"
done
for d in "$NEW"/*/data/parts/* "$NEW"/bucket-plain/store/parts/*; do
  echo "$(bytes "$d") bytes in ${d#"$NEW"/}: $(ls "$d" | tr '\n' ' ')"
done
[ "$SIZE" -le "$MAX_BYTES" ] || fail "the version directory has $SIZE bytes, more than $MAX_BYTES"
# The copy may cross file systems and take a moment; the rename is one step, so
# an interrupt leaves no half of a version directory.
mkdir -p "$KEPT"
cp -R "$NEW" "$KEPT/.new.$$"
mv "$KEPT/.new.$$" "$KEPT/$VERSION"
echo "OK: $KEPT/$VERSION. Run scripts/test.sh --test compat now, before it is committed."
[ -n "$COMMIT" ] || echo "Write the commit $IMAGE was built from into its README.md."
