#!/bin/sh
# End-to-end check of "names that mean the same": attribute keys and metric
# names that upstream OpenTelemetry renamed. It builds the server image, sends
# a small hand-written set of spans, logs and metrics (so it controls every
# name) and asks for them by the name they were stored under, by the other
# names of it, and by names that must NOT find them. A wrong match is the worst
# fault of the feature, so there are as many negative checks as positive ones.
# Every check runs twice: with the data in the memory buffer, and after it is
# flushed to parts. Everything it creates (containers, network, volume) is
# removed on exit; the images stay. See scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
PSQL_IMAGE=postgres:17-alpine
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
NAME=nwdb-semconv-$$
SERVER=$NAME-server
COLL=$NAME-collector
OUT=$(mktemp -d)
# Every timestamp is inside one two-hour window: 2026-01-01T00:00:00Z plus
# a few minutes (nanoseconds). Metric points are at T + 60 s and T + 120 s.
T=1767225600000000000
P1=$((T + 60000000000))
P2=$((T + 120000000000))
SPAN_AT=$((T + 1000000000))
# The metric range (from, to] and one bucket for the whole of it.
MQ="from=$T&to=$((T + 300000000000))"
MQ_STEP="$MQ&step=300000000000"

cleanup() {
  docker rm -f "$SERVER" "$COLL" "$NAME-psql" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  docker volume rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() {
  echo "FAIL: $*" >&2
  docker logs "$SERVER" 2>&1 | tail -n 20 >&2 || true
  exit 1
}

# --- helpers ---------------------------------------------------------------------

N=0
BAD=0
STATE=buffer

# check LABEL GOT WANT: one line per check; a wrong answer is counted, and the
# script goes on, so that one run shows every wrong answer.
check() {
  N=$((N + 1))
  if [ "$2" = "$3" ]; then
    echo "ok: [$STATE] $1"
  else
    BAD=$((BAD + 1))
    echo "FAIL: [$STATE] $1: got '$2', want '$3'"
  fi
}

# has TEXT NEEDLE: yes or no.
has() {
  case $1 in *"$2"*) echo yes ;; *) echo no ;; esac
}

# get PATH: sets CODE and BODY (the body without white space).
get() {
  CODE=$(curl -sS -o "$OUT/body" -w '%{http_code}' "http://$API$1") || fail "GET $1 failed"
  BODY=$(tr -d ' \n\r\t' < "$OUT/body")
}

# same_body PATH_A PATH_B: yes when both answers are byte for byte equal.
same_body() {
  curl -sS "http://$API$1" > "$OUT/a" || fail "GET $1 failed"
  curl -sS "http://$API$2" > "$OUT/b" || fail "GET $2 failed"
  [ -s "$OUT/a" ] || fail "empty answer for $1"
  if cmp -s "$OUT/a" "$OUT/b"; then echo yes; else echo no; fi
}

# values BODY: the "values" array of a query reply.
values() {
  printf '%s' "$1" | grep -o '"values":\[[^]]*\]' | tr '\n' ' ' | sed 's/ $//'
}

# nseries BODY: the number of series in a series reply.
nseries() {
  printf '%s' "$1" | grep -o '"id":"' | wc -l | tr -d ' '
}

# psql_run STATEMENT: as in scripts/e2e.sh.
psql_run() {
  docker run --rm --name "$NAME-psql" --network "$NAME" -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql -h "$SERVER" -p 4322 -U any -d nwdb -X -A -t -v ON_ERROR_STOP=1 -c "$1"
}

# sq STATEMENT: the rows, joined with commas (NULL is an empty field).
sq() {
  r=$(psql_run "$1") || fail "psql failed: $1"
  printf '%s' "$r" | tr '\n' ','
}

start_server() {
  docker run -d --name "$SERVER" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -v "$NAME":/var/lib/nightswatchdb -p 127.0.0.1::4320 "$SERVER_IMAGE" >/dev/null
  API=$(docker port "$SERVER" 4320/tcp | head -n 1)
  i=0
  until curl -fsS "http://$API/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "the server did not become ready"
    sleep 0.5
  done
}

# The server takes OTLP over gRPC only. A Collector takes JSON over HTTP from
# curl and forwards it, unchanged and without a queue, to the server.
start_collector() {
  docker run -d --name "$COLL" --network "$NAME" -p 127.0.0.1::4318 "$COLLECTOR_IMAGE" --config "yaml:
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
exporters:
  otlp:
    endpoint: $SERVER:4317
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

wait_flushed() {
  i=0
  while :; do
    st=$(curl -fsS "http://$API/api/v1/stats") || fail "GET stats failed"
    b=$(printf '%s' "$st" | grep -o '"buffered_bytes":[0-9]*' | cut -d: -f2)
    m=$(printf '%s' "$st" | grep -o '"metrics_buffered":[0-9]*' | cut -d: -f2)
    l=$(printf '%s' "$st" | grep -o '"logs_buffered":[0-9]*' | cut -d: -f2)
    [ "${b:-x}" != 0 ] || [ "${m:-x}" != 0 ] || [ "${l:-x}" != 0 ] || break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "nothing was flushed within 150 s: $st"
    sleep 1
  done
}

# --- the data ----------------------------------------------------------------------

# JSON builders. sv KEY VALUE: a string attribute; iv KEY VALUE: an integer one.
sv() { printf '{"key":"%s","value":{"stringValue":"%s"}}' "$1" "$2"; }
iv() { printf '{"key":"%s","value":{"intValue":"%s"}}' "$1" "$2"; }

# numof NAME: a number of the name, for ids and times (the builders run in
# subshells, so a counter could not be kept).
numof() { printf '%s' "$1" | cksum | cut -d' ' -f1; }

# span NAME ATTRIBUTES: a span with its own trace id and span id.
span() {
  SEQ=$(numof "$1")
  printf '{"traceId":"%032x","spanId":"%016x","name":"%s","kind":1,"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[%s]}' \
    "$SEQ" "$SEQ" "$1" "$((SPAN_AT + SEQ))" "$((SPAN_AT + SEQ + 1000))" "$2"
}

# resource_spans RESOURCE_ATTRIBUTES SPANS
resource_spans() {
  printf '{"resource":{"attributes":[%s]},"scopeSpans":[{"scope":{"name":"semconv-check"},"spans":[%s]}]}' "$1" "$2"
}

# log SEVERITY_TEXT ATTRIBUTES
log() {
  SEQ=$(numof "$1")
  printf '{"timeUnixNano":"%s","severityNumber":9,"severityText":"%s","body":{"stringValue":"b"},"attributes":[%s]}' \
    "$((SPAN_AT + SEQ))" "$1" "$2"
}

# dp TIME VALUE ATTRIBUTES: a number point; start time T.
dp() {
  printf '{"startTimeUnixNano":"%s","timeUnixNano":"%s","asInt":"%s","attributes":[%s]}' "$T" "$1" "$2" "$3"
}
# sum_metric NAME UNIT MONOTONIC POINTS: a cumulative sum.
sum_metric() {
  printf '{"name":"%s","unit":"%s","sum":{"aggregationTemporality":2,"isMonotonic":%s,"dataPoints":[%s]}}' "$1" "$2" "$3" "$4"
}
gauge_metric() {
  printf '{"name":"%s","unit":"%s","gauge":{"dataPoints":[%s]}}' "$1" "$2" "$3"
}
# hist_metric NAME UNIT ATTRIBUTES: a delta histogram with 3 observations.
hist_metric() {
  printf '{"name":"%s","unit":"%s","histogram":{"aggregationTemporality":1,"dataPoints":[{"startTimeUnixNano":"%s","timeUnixNano":"%s","count":"3","sum":1.5,"bucketCounts":["1","2"],"explicitBounds":[1],"attributes":[%s]}]}}' \
  "$1" "$2" "$P1" "$P2" "$3"
}

send_traces() {
  PLAIN=$(sv service.name semconv-check)
  S=$(span s-http-old "$(sv http.method VOLD)")
  S="$S,$(span s-http-new "$(sv http.request.method VNEW)")"
  S="$S,$(span s-grp-old "$(sv http.method GRP)")"
  S="$S,$(span s-grp-new "$(sv http.request.method GRP)")"
  S="$S,$(span s-db-old "$(sv db.statement QOLD)")"
  S="$S,$(span s-db-new "$(sv db.query.text QNEW)")"
  S="$S,$(span s-cass "$(sv db.cassandra.table TC)")"
  S="$S,$(span s-coll "$(sv db.collection.name TN)")"
  S="$S,$(span s-mongo "$(sv db.mongodb.collection TM)")"
  S="$S,$(span s-prov "$(sv gen_ai.system provx)")"
  S="$S,$(span s-tok "$(iv gen_ai.usage.prompt_tokens 11),$(iv gen_ai.usage.completion_tokens 7)")"
  S="$S,$(span s-enduser "$(sv enduser.id u1)")"
  send traces "{\"resourceSpans\":[
    $(resource_spans "$PLAIN" "$S"),
    $(resource_spans "$PLAIN,$(sv deployment.environment ENVOLD)" "$(span s-res-old "$(sv k v)")"),
    $(resource_spans "$PLAIN,$(sv deployment.environment.name ENVNEW)" "$(span s-res-new "$(sv k v)")")]}"
}

send_logs() {
  L="$(log L-OLD "$(sv code.filepath /old)"),$(log L-NEW "$(sv code.file.path /new)")"
  send logs "{\"resourceLogs\":[{\"resource\":{\"attributes\":[$(sv service.name semconv-check)]},\"scopeLogs\":[{\"scope\":{\"name\":\"semconv-check\"},\"logRecords\":[$L]}]}]}"
}

send_metrics() {
  PG=$(sv db.system postgresql)
  M=$(sum_metric db.client.connections.usage '{connection}' false \
    "$(dp "$P1" 3 "$PG,$(sv state idle)"),$(dp "$P2" 4 "$PG,$(sv state idle)"),$(dp "$P1" 6 "$(sv db.system mysql),$(sv state used)"),$(dp "$P2" 6 "$(sv db.system mysql),$(sv state used)")")
  # Stored under the new names, asked by the old.
  M="$M,$(sum_metric db.client.connection.timeouts '{timeout}' true "$(dp "$P1" 4 "$(sv db.system.name pg2)"),$(dp "$P2" 5 "$(sv db.system.name pg2)")")"
  # One metric sent under both of its names, with different values.
  M="$M,$(sum_metric db.client.connection.idle.max '{connection}' false "$(dp "$P2" 100 '')")"
  M="$M,$(sum_metric db.client.connections.idle.max '{connection}' false "$(dp "$P2" 7 '')")"
  M="$M,$(hist_metric gen_ai.client.operation.time_to_first_chunk s "$(sv gen_ai.system prov1)")"
  M="$M,$(hist_metric http.server.duration ms '')"
  M="$M,$(gauge_metric k8s.replication_controller.available_pods '{pod}' "$(dp "$P2" 1 '')")"
  M="$M,$(gauge_metric k8s.replicationcontroller.available_pods '{pod}' "$(dp "$P2" 2 '')")"
  send metrics "{\"resourceMetrics\":[{\"resource\":{\"attributes\":[$(sv service.name semconv-check)]},\"scopeMetrics\":[{\"scope\":{\"name\":\"semconv-check\"},\"metrics\":[$M]}]}]}"
}

# --- the checks --------------------------------------------------------------------

# Q URL: the path of a query for NAME with extra parameters; S likewise for series.
mq() { echo "/api/v1/metrics/query?name=$1&$MQ_STEP&fn=${3:-last}${2:+&$2}"; }
ms() { echo "/api/v1/metrics/series?name=$1&$MQ${2:+&$2}"; }

check_http() {
  # Positive, spans: the old key finds the new one and the reverse.
  check "span stored http.method found by http.request.method" \
    "$(sq "select name from spans where attr(attrs,'http.request.method')='VOLD'")" s-http-old
  check "span stored http.request.method found by http.method" \
    "$(sq "select name from spans where attr(attrs,'http.method')='VNEW'")" s-http-new
  # A resource attribute and a log record attribute.
  check "resource deployment.environment found by deployment.environment.name" \
    "$(sq "select name from spans where attr(resource,'deployment.environment.name')='ENVOLD'")" s-res-old
  check "resource deployment.environment.name found by deployment.environment" \
    "$(sq "select name from spans where attr(resource,'deployment.environment')='ENVNEW'")" s-res-new
  check "log code.filepath found by code.file.path" \
    "$(sq "select severity_text from logs where attr(attrs,'code.file.path')='/old'")" L-OLD
  check "log code.file.path found by code.filepath" \
    "$(sq "select severity_text from logs where attr(attrs,'code.filepath')='/new'")" L-NEW
  # Names.
  check "canonical_attr(http.method)" "$(sq "select canonical_attr('http.method')")" http.request.method
  check "canonical_attr(http.request.method)" "$(sq "select canonical_attr('http.request.method')")" http.request.method
  check "canonical_attr of an unknown key is the key" "$(sq "select canonical_attr('my.own.key')")" my.own.key
  check "rows written under both names of a key form one group" \
    "$(sq "select attr(attrs,'http.request.method'), count(*) from spans where name like 's-grp-%' group by 1")" GRP\|2
  # Negative.
  check "attr_exact(http.request.method) is NULL on a span stored http.method" \
    "$(sq "select count(*) from spans where name='s-http-old' and attr_exact(attrs,'http.request.method') is null")" 1
  check "attr_exact(http.method) is not NULL on that span (the row is there)" \
    "$(sq "select attr_exact(attrs,'http.method') from spans where name='s-http-old'")" VOLD
  check "the old key finds nothing it was not stored under (value of the other span)" \
    "$(sq "select count(*) from spans where attr(attrs,'http.method')='VOLD' and name <> 's-http-old'")" 0
  get "$(mq http.server.duration '' increase)"
  check "stream http.server.duration is found by its own name" "$CODE" 200
  get "$(mq http.server.request.duration '' increase)"
  check "query: http.server.request.duration does not find http.server.duration (404)" "$CODE" 404
  get "$(ms http.server.request.duration)"
  check "series: http.server.request.duration does not find http.server.duration (404)" "$CODE" 404
  get "$(mq http.server.duration 'semconv=bogus')"
  check "query: semconv=bogus is 400" "$CODE" 400
  get "$(ms http.server.duration 'semconv=bogus')"
  check "series: semconv=bogus is 400" "$CODE" 400
}

check_database() {
  check "span stored db.statement found by db.query.text" \
    "$(sq "select name from spans where attr(attrs,'db.query.text')='QOLD'")" s-db-old
  check "span stored db.query.text found by db.statement" \
    "$(sq "select name from spans where attr(attrs,'db.statement')='QNEW'")" s-db-new
  # One way: the generic new name reads the specific old one.
  check "db.collection.name finds db.cassandra.table" \
    "$(sq "select name from spans where attr(attrs,'db.collection.name')='TC'")" s-cass
  check "db.collection.name finds db.mongodb.collection" \
    "$(sq "select name from spans where attr(attrs,'db.collection.name')='TM'")" s-mongo
  check "db.collection.name finds itself" \
    "$(sq "select name from spans where attr(attrs,'db.collection.name')='TN'")" s-coll
  check "db.cassandra.table does not find db.collection.name" \
    "$(sq "select count(*) from spans where attr(attrs,'db.cassandra.table')='TN'")" 0
  check "db.cassandra.table is NULL on a span with only db.collection.name" \
    "$(sq "select count(*) from spans where name='s-coll' and attr(attrs,'db.cassandra.table') is null")" 1
  check "db.cassandra.table does not find db.mongodb.collection" \
    "$(sq "select count(*) from spans where attr(attrs,'db.cassandra.table')='TM'")" 0
  check "db.mongodb.collection does not find db.cassandra.table" \
    "$(sq "select count(*) from spans where attr(attrs,'db.mongodb.collection')='TC'")" 0
  check "canonical_metric(db.client.connections.usage)" \
    "$(sq "select canonical_metric('db.client.connections.usage')")" db.client.connection.count
  check "streams stored under both names of a metric form one group" \
    "$(sq "select canonical_metric(name), count(*) from metric_series where name in ('db.client.connection.idle.max','db.client.connections.idle.max') group by 1")" db.client.connection.idle.max\|2

  # Metrics, old name stored, new name asked.
  get "$(mq db.client.connection.count 'attr.db.system.name=postgresql')"
  check "query by the new name reads the stream stored under the old name" "$CODE" 200
  check "  the reply has name (stored) and name_asked" \
    "$(has "$BODY" '"name":"db.client.connections.usage","name_asked":"db.client.connection.count"')" yes
  check "  attr.db.system.name=postgresql matches db.system and gives 4" "$(values "$BODY")" '"values":[4]'
  get "$(ms db.client.connection.count 'attr.db.system.name=postgresql')"
  check "series by the new name: stored name and name_asked" \
    "$(has "$BODY" '"name":"db.client.connections.usage","name_asked":"db.client.connection.count"')" yes
  check "  one series matches attr.db.system.name=postgresql" "$(nseries "$BODY")" 1
  check "  and it is the postgresql one" "$(has "$BODY" '"db.system":"postgresql"')" yes
  get "$(mq db.client.connection.count 'by=db.system.name')"
  check "by=db.system.name groups series stored with db.system (mysql)" \
    "$(has "$BODY" '"key":{"db.system.name":"mysql"},"series":1,"values":[6]')" yes
  check "by=db.system.name groups series stored with db.system (postgresql)" \
    "$(has "$BODY" '"key":{"db.system.name":"postgresql"},"series":1,"values":[4]')" yes
  # Negative: a bare key renamed only for some metrics is not followed.
  get "$(ms db.client.connection.count 'attr.db.client.connection.state=idle')"
  check "series: attr.db.client.connection.state=idle does not match state=idle" "$(nseries "$BODY")" 0
  get "$(mq db.client.connection.count 'attr.db.client.connection.state=idle')"
  check "query: attr.db.client.connection.state=idle does not match state=idle" "$(has "$BODY" '"groups":[]')" yes
  get "$(ms db.client.connection.count 'attr.state=idle')"
  check "control: attr.state=idle (the stored key) matches one series" "$(nseries "$BODY")" 1

  # Metrics, new name stored, old name asked (a two-way pair).
  get "$(mq db.client.connections.timeouts 'attr.db.system=pg2')"
  check "query by the old name reads the stream stored under the new name" "$CODE" 200
  check "  the reply has name (stored) and name_asked" \
    "$(has "$BODY" '"name":"db.client.connection.timeouts","name_asked":"db.client.connections.timeouts"')" yes
  check "  attr.db.system=pg2 matches db.system.name and gives 5" "$(values "$BODY")" '"values":[5]'
  get "$(ms db.client.connections.timeouts 'attr.db.system=pg2')"
  check "series by the old name: name_asked" "$(has "$BODY" '"name_asked":"db.client.connections.timeouts"')" yes
  check "  one series matches attr.db.system=pg2" "$(nseries "$BODY")" 1

  # Negative: a name stored as asked is answered exactly as without the rule.
  check "query of a name stored as asked is the same with semconv=off" \
    "$(same_body "$(mq db.client.connection.idle.max)" "$(mq db.client.connection.idle.max semconv=off)")" yes
  check "series of a name stored as asked is the same with semconv=off" \
    "$(same_body "$(ms db.client.connection.idle.max)" "$(ms db.client.connection.idle.max semconv=off)")" yes
  check "query of an old name stored as asked is the same with semconv=off" \
    "$(same_body "$(mq db.client.connections.usage)" "$(mq db.client.connections.usage semconv=off)")" yes
  check "series of an old name stored as asked is the same with semconv=off" \
    "$(same_body "$(ms db.client.connections.usage)" "$(ms db.client.connections.usage semconv=off)")" yes
  # Negative: the counter sent under both names is not added.
  get "$(mq db.client.connection.idle.max)"
  check "new name of a counter sent under both names gives its own value" "$(values "$BODY")" '"values":[100]'
  check "  and says no name_asked" "$(has "$BODY" name_asked)" no
  get "$(mq db.client.connections.idle.max)"
  check "old name of a counter sent under both names gives its own value" "$(values "$BODY")" '"values":[7]'
  check "  and says no name_asked" "$(has "$BODY" name_asked)" no
}

check_genai() {
  check "a span with only gen_ai.system has provider filled" \
    "$(sq "select provider from spans where name='s-prov'")" provx
  check "a span with only gen_ai.usage.prompt_tokens and completion_tokens has the token columns filled" \
    "$(sq "select input_tokens, output_tokens from spans where name='s-tok'")" 11\|7
  check "a span with only enduser.id has a NULL user_id" \
    "$(sq "select count(*) from spans where name='s-enduser' and user_id is null")" 1
  check "attr(attrs,'user.id') is NULL on that span" \
    "$(sq "select count(*) from spans where name='s-enduser' and attr(attrs,'user.id') is null")" 1
  check "control: attr(attrs,'enduser.id') finds it" \
    "$(sq "select attr(attrs,'enduser.id') from spans where name='s-enduser'")" u1
  check "canonical_attr(gen_ai.system)" "$(sq "select canonical_attr('gen_ai.system')")" gen_ai.provider.name

  get "$(mq gen_ai.client.inference.time_to_first_chunk 'attr.gen_ai.provider.name=prov1' increase)"
  check "query: inference.time_to_first_chunk reads operation.time_to_first_chunk" "$CODE" 200
  check "  the reply has name (stored) and name_asked" \
    "$(has "$BODY" '"name":"gen_ai.client.operation.time_to_first_chunk","name_asked":"gen_ai.client.inference.time_to_first_chunk"')" yes
  check "  attr.gen_ai.provider.name matches gen_ai.system; the count is 3" "$(values "$BODY")" '"values":[3]'
  get "$(ms gen_ai.client.inference.time_to_first_chunk 'attr.gen_ai.provider.name=prov1')"
  check "series: inference.time_to_first_chunk reads operation.time_to_first_chunk" \
    "$(has "$BODY" '"name":"gen_ai.client.operation.time_to_first_chunk","name_asked":"gen_ai.client.inference.time_to_first_chunk"')" yes
  check "  one series matches attr.gen_ai.provider.name=prov1" "$(nseries "$BODY")" 1
  get "$(ms gen_ai.client.inference.time_to_first_chunk 'attr.gen_ai.provider.name=other')"
  check "  a provider that was not stored matches no series" "$(nseries "$BODY")" 0
}

check_k8s() {
  get "$(mq k8s.replicationcontroller.pod.available)"
  check "two earlier names of a chain stored, the newest absent: query is 400" "$CODE" 400
  check "  and the message names both" \
    "$(has "$BODY" 'k8s.replication_controller.available_pods')$(has "$BODY" 'k8s.replicationcontroller.available_pods')" yesyes
  get "$(ms k8s.replicationcontroller.pod.available)"
  check "two earlier names of a chain stored, the newest absent: series is 400" "$CODE" 400
  get "$(mq k8s.replicationcontroller.pod.available semconv=off)"
  check "the same with semconv=off is 404" "$CODE" 404
  get "$(ms k8s.replicationcontroller.pod.available semconv=off)"
  check "the same with semconv=off, series, is 404" "$CODE" 404
  get "$(mq k8s.replicationcontroller.available_pods)"
  check "control: one earlier name asked by itself is read as stored" "$(values "$BODY")" '"values":[2]'
}

run_checks() {
  STATE=$1
  echo "== checks, data $1"
  check_http
  check_database
  check_genai
  check_k8s
}

echo "== building image"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker network create "$NAME" >/dev/null
docker pull -q "$PSQL_IMAGE" >/dev/null
docker image inspect "$COLLECTOR_IMAGE" >/dev/null 2>&1 || docker pull -q "$COLLECTOR_IMAGE" >/dev/null
docker volume create "$NAME" >/dev/null

echo "== start, send spans, logs and metrics"
start_server
start_collector
send_traces
send_logs
send_metrics

run_checks "in the buffer"
wait_flushed
run_checks "flushed"

[ "$BAD" = 0 ] || { echo "FAIL: $BAD of $N checks failed" >&2; exit 1; }
echo "OK: $N checks"
