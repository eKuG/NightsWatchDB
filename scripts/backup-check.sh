#!/bin/sh
# End-to-end check of backup and restore. It runs the command blocks of
# docs/BACKUP.md, which it takes from the page, so the page and what is tested
# are one text: only the names of the container, the volumes and the image are
# replaced, and the container that a block makes gets a name. It builds the
# server and generator images, ingests a small hand-written set of spans, logs,
# metric points and one annotation and a small profiles run of the load
# generator, records the answers of fixed queries (HTTP API and psql), and then
# checks that
#   - the page's block for a container stops the server cleanly, copies its volume
#     into a directory of the host and starts the server again; the page's block
#     for the restore fills a new volume, and a server on it starts with no flag,
#     replays nothing and answers every query as recorded, and so does the
#     original;
#   - the page's two blocks for a host do the same in a container that plays the
#     host, where pidof stands in for pgrep, which the image does not have;
#   - a stop that fails, or another container on the volume, ends the block with
#     nothing copied;
#   - a copy of a server that was killed with an acknowledged trace in its log
#     starts with no flag, replays the log and answers as recorded before the
#     kill;
#   - a copy without wal/, without one part directory, with one Parquet file a
#     byte short and without manifest/ is refused with exit code 1, a message
#     that says why, and no change to the copy; the one without wal/ starts with
#     --accept-lost-log and answers as recorded; a copy whose log ends too early
#     is refused with no change outside wal/;
#   - an empty directory, and an empty bucket, start as a new database whose
#     statistics say so; a start deletes a part directory that the manifest does
#     not name;
#   - in bucket mode (a bucket that is a directory) copies of the bucket and of
#     the data directory start with no flag and answer as recorded; a copy of the
#     bucket with an empty data directory is refused without --take-over and
#     answers as recorded with it.
# Every recorded answer's HTTP status is checked too: 200, or 404 for the one
# query about a trace that does not exist. Compaction is off in every server, so
# that the parts do not change under the checks.
#
# Everything the script creates (containers, network, volumes, directory) is
# removed on exit; the images stay. See scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
GEN_IMAGE=nwdb-tracegen:e2e
PSQL_IMAGE=postgres:17-alpine
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
NAME=nwdb-backup-$$
COLL=$NAME-collector
HOST=$NAME-host
PAGE=$ROOT/docs/BACKUP.md
DATA=/var/lib/nightswatchdb
OUT=$(mktemp -d)

# Every timestamp is inside one two-hour window: 2026-01-01T00:00:00Z plus a few
# minutes (nanoseconds). Metric points are at T + 60 s and T + 120 s.
T=1767225600000000000
TE=$((T + 3600000000000))
P1=$((T + 60000000000))
P2=$((T + 120000000000))
SPAN_AT=$((T + 1000000000))
TR="from=$T&to=$TE"

# remove: the containers, volumes and network of this name; fails without a
# network.
remove() {
  ids=$(docker ps -aq --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1 || true
  vols=$(docker volume ls -q --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$vols" ] || docker volume rm $vols >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1
}
cleanup() {
  trap '' INT TERM HUP
  remove || true
  # On Linux the files of the backup belong to root and to the server's user.
  [ ! -e "$OUT/backup" ] || docker run --rm --name "$NAME-rm" -v "$OUT":/out --entrypoint rm "$PSQL_IMAGE" \
    -rf /out/backup >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT

# named NAME: the full name of a container that is about to be created. The file
# keeps it for settled.
named() { echo "$NAME-$1" | tee "$OUT/last"; }

# settled: removes what there is, and succeeds when nothing more will come. Docker
# goes on creating a container or a network when its command is stopped. It lists
# a container only when that is done but takes the name at the start, so once the
# name of the last one can be had, none is on its way. A network has no such sign:
# it has to have been there.
settled() {
  last=$(cat "$OUT/last" 2>/dev/null || true)
  if remove; then net=0; else net=1; fi
  case $last in
    '') return 0 ;;
    "$NAME") return "$net" ;;
    *) docker create --name "$last" "$PSQL_IMAGE" >/dev/null 2>&1 ;;
  esac
}
interrupted() {
  trap '' INT TERM HUP
  i=0
  until settled || [ "$i" -ge 30 ]; do
    i=$((i + 1))
    sleep 1
  done
  exit 130
}
trap interrupted INT TERM HUP

fail() {
  echo "FAIL: $*" >&2
  for c in $(docker ps -aq --filter "name=$NAME-server" 2>/dev/null); do
    echo "--- last log lines of $(docker inspect -f '{{.Name}}' "$c")" >&2
    docker logs --tail 8 "$c" >&2 2>&1 || true
  done
  docker exec "$HOST" sh -c 'tail -n 8 /tmp/*.log' >&2 2>/dev/null || true
  exit 1
}

# --- helpers ---------------------------------------------------------------------

# A server that accepts a request and never answers must not hold the run.
curl() { command curl -m 60 "$@"; }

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

# sq SERVER STATEMENT: the rows, joined with commas (NULL is an empty field).
sq() {
  r=$(docker run --rm --name "$(named psql)" --network "$NAME" -e PGCONNECT_TIMEOUT=10 "$PSQL_IMAGE" \
    psql -h "$1" -p 4322 -U any -d nwdb -X -A -t -v ON_ERROR_STOP=1 -c "$2") || fail "psql failed: $2"
  printf '%s' "$r" | tr '\n' ','
}

# up CONTAINER VOLUME ARGS...: a server on the volume, in bucket mode when STORE
# names a volume that holds the bucket. CONTAINER begins with NAME. A server that is expected to refuse to
# start is not waited for (see ready).
STORE=
up() {
  cn=$1
  vol=$2
  shift 2
  docker run -d --name "$(named "${cn#"$NAME-"}")" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -v "$vol":$DATA ${STORE:+-v "$STORE":/store} -p 127.0.0.1::4320 "$SERVER_ID" \
    --no-compaction ${STORE:+--object-store file:///store} "$@" >/dev/null
}

# ready CONTAINER: waits until the server answers, or fails the run. Sets API to
# its published HTTP address.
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

# state CONTAINER: for example "exited 1".
state() { docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$1"; }

# logs_tail CONTAINER LINES: the last lines of its output on one line.
logs_tail() { docker logs --tail "$2" "$1" 2>&1 | tr '\n' '|'; }

# replayed CONTAINER: the log records its last start replayed, from the line
# "recovered: N parts, M log records replayed, B bytes buffered".
replayed() {
  docker logs "$1" 2>&1 | sed -n 's/^recovered: [0-9]* parts, \([0-9]*\) log records replayed, .*/\1/p' | tail -n 1
}

# stats: the stats document of the server at API.
stats() { curl -fsS "http://$API/api/v1/stats" || fail "GET stats failed"; }

# wait_flushed: nothing of the ingested data is buffered any more.
wait_flushed() {
  i=0
  while :; do
    st=$(stats)
    z=0
    for k in buffered_bytes metrics_buffered logs_buffered annotations_buffered profiles_buffered; do
      [ "$(jnum "$st" $k)" = 0 ] || z=1
    done
    [ "$z" = 0 ] && [ "$(jnum "$st" flushes)" -ge 1 ] && break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "nothing was flushed within 150 s: $st"
    sleep 1
  done
}

# in_volume VOLUME COMMAND: runs a shell command as root, inside the volume.
in_volume() {
  docker run --rm --name "$(named helper)" --user 0 --entrypoint sh -v "$1":/v -w /v "$SERVER_ID" -ec "$2"
}

# copy FROM TO: every file of one volume into another, which must be empty: the
# files of two databases in one directory are not the backup of either.
copy() {
  docker run --rm --name "$(named helper)" --user 0 --entrypoint sh -v "$1":/from:ro -v "$2":/to "$SERVER_ID" \
    -ec '[ -z "$(ls -A /to)" ]; cp -a /from/. /to/' || fail "copying $1 to $2 failed, or $2 is not empty"
}

# sums VOLUME: the checksum of every file, sorted by name.
sums() { in_volume "$1" 'find . -type f -exec sha256sum {} + | sort -k 2'; }

# tree VOLUME: those, and the type, mode, owner and link target of everything.
tree() {
  sums "$1"
  in_volume "$1" 'find . -printf "%y %m %U:%G %p %l\n" | sort'
}

# --- the data ----------------------------------------------------------------------

# The server takes OTLP over gRPC only. A Collector takes JSON over HTTP from
# curl and forwards it, unchanged and without a queue, to the server.
start_collector() {
  docker run -d --name "$(named collector)" --network "$NAME" -p 127.0.0.1::4318 "$COLLECTOR_IMAGE" --config "yaml:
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

# with_collector SERVER COMMAND...: runs COMMAND with a Collector in front of SERVER.
with_collector() {
  start_collector "$1"
  shift
  "$@"
  docker rm -f -v "$COLL" >/dev/null
}

# send SIGNAL JSON: the Collector must answer 200 with no partial success, which
# means the server stored the data.
send() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "$2" "http://$COLLECTOR/v1/$1") || fail "sending $1 failed"
  [ "$code" = 200 ] || fail "sending $1: status $code: $(cat "$OUT/reply")"
  [ "$(tr -d ' \n' < "$OUT/reply")" = '{"partialSuccess":{}}' ] || fail "sending $1: $(cat "$OUT/reply")"
}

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
  printf '{"resource":{"attributes":[%s]},"scopeSpans":[{"scope":{"name":"backup-check"},"spans":[%s]}]}' "$(sv service.name "$1")" "$2"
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
  send logs "{\"resourceLogs\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeLogs\":[{\"scope\":{\"name\":\"backup-check\"},\"logRecords\":[$L]}]}]}"
  dp() { printf '{"startTimeUnixNano":"%s","timeUnixNano":"%s","asInt":"%s","attributes":[%s]}' "$T" "$1" "$2" "$3"; }
  M="{\"name\":\"backup.requests\",\"unit\":\"{request}\",\"sum\":{\"aggregationTemporality\":2,\"isMonotonic\":true,\"dataPoints\":[$(dp "$P1" 3 "$(sv host a)"),$(dp "$P2" 5 "$(sv host a)"),$(dp "$P1" 1 "$(sv host b)"),$(dp "$P2" 2 "$(sv host b)")]}}"
  M="$M,{\"name\":\"backup.temperature\",\"unit\":\"Cel\",\"gauge\":{\"dataPoints\":[$(dp "$P2" 40 "$(sv host a)")]}}"
  send metrics "{\"resourceMetrics\":[{\"resource\":{\"attributes\":[$(sv service.name checkout)]},\"scopeMetrics\":[{\"scope\":{\"name\":\"backup-check\"},\"metrics\":[$M]}]}]}"
}

# late_trace NUMBER: one more trace of one span. Text search reads parts only, so
# a span that is in the buffer when the answers are recorded and in a part
# afterwards becomes a new hit: its text has no word that a search asks for.
late_trace() {
  send traces "{\"resourceSpans\":[$(resource_spans checkout "$(span "$1" "$(($1 * 10 + 1))" 0 "late-$1" "$(sv $PROMPT 'one more prompt that arrives late')")")]}"
}
late_traces() { for t in "$@"; do late_trace "$t"; done; }

# annotate NAME: an annotation of trace 1 in the server at API. Its time is fixed,
# so that it is the same on every server (the default is the time of the request).
annotate() {
  code=$(curl -sS -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"annotations\":[{\"trace_id\":\"$(printf '%032x' 1)\",\"name\":\"$1\",\"source\":\"judge\",\"time_ns\":$SPAN_AT,\"value\":0.9,\"label\":\"good\"}]}" \
    "http://$API/api/v1/annotations") || fail "annotating failed"
  [ "$code" = 200 ] || fail "annotating: status $code: $(cat "$OUT/reply")"
  [ "$(has "$(cat "$OUT/reply")" '"accepted":1')" = yes ] || fail "annotating: $(cat "$OUT/reply")"
}

# load SERVER: all kinds of data in parts, and two more traces. Those are in the
# buffer when load returns.
load() {
  with_collector "$1" send_set1
  # The generator sends straight to the server. Its times start at T and its ids
  # come from its seed, so every server gets the same data.
  docker run --rm --name "$(named gen)" --network "$NAME" "$GEN_ID" --profiles --profiles-requests 1 \
    --profiles-samples 20 --profiles-bad=false --start 2026-01-01T00:00:00Z --seed 1 \
    --otlp-endpoint "$1:4317" >/dev/null 2>"$OUT/gen.err" ||
    { cat "$OUT/gen.err" >&2; fail "sending profiles failed"; }
  annotate quality
  wait_flushed
  with_collector "$1" late_traces 4 5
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
metric names|/api/v1/metrics?$TR
metric series|/api/v1/metrics/series?name=backup.requests&$TR
metric query|/api/v1/metrics/query?name=backup.requests&$TR&step=3600000000000&fn=last
metric query by host|/api/v1/metrics/query?name=backup.requests&$TR&step=3600000000000&fn=last&by=host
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

# snapshot DIR [SERVER]: the answers of every query (the status code too) of the
# server at API, and of every SQL statement when SERVER is given. A position in
# the write-ahead log is not part of what the data says, so it is cut out.
snapshot() {
  mkdir -p "$1"
  n=0
  queries | while IFS='|' read -r label path; do
    n=$((n + 1))
    code=$(curl -sS -o "$1/body" -w '%{http_code}' "http://$API$path") || fail "GET $path failed"
    { echo "$label"; echo "status $code"; sed -E 's/"[a-z_]*lsn":[0-9]+,?//g' "$1/body"; echo; } > "$1/$n"
  done
  rm "$1/body"
  [ -n "${2:-}" ] || return 0
  n=100
  sql_queries | while IFS='|' read -r label stmt; do
    n=$((n + 1))
    { echo "sql: $label"; sq "$2" "$stmt"; echo; } > "$1/$n"
  done
}

# same_answers LABEL RECORDED NOW: one check per recorded answer: its status is
# the expected one (404 for the query about a trace that does not exist, 200 for
# every other) and the answer is the same now.
same_answers() {
  for f in $(ls "$2" | sort -n); do
    label=$(head -n 1 "$2/$f")
    want='status 200'
    [ "$label" != "trace that does not exist" ] || want='status 404'
    r=yes
    [ "$f" -gt 100 ] || [ "$(sed -n 2p "$2/$f")" = "$want" ] || r="$(sed -n 2p "$2/$f")"
    if ! cmp -s "$2/$f" "$3/$f"; then
      r=no
      echo "  difference in $label (recorded, now):"
      diff "$2/$f" "$3/$f" | cut -c 1-400 | head -n 6
    fi
    check "$1: $label answers as recorded (status included)" "$r" yes
  done
}

# full LABEL DIR TRACES: the recorded answers are about all the data that was
# sent, so that equal answers are not equal because they are empty.
full() {
  check "$1: the recorded trace list holds every trace" "$(grep -o '"trace_id"' "$2/3" | wc -l | tr -d ' ')" "$3"
  check "$1: the recorded search for refund finds two spans" "$(grep -o '"span_id"' "$2/7" | wc -l | tr -d ' ')" 2
  check "$1: the recorded log list holds three records" "$(grep -o '"severity_text"' "$2/11" | wc -l | tr -d ' ')" 3
  check "$1: the recorded metric names are two" "$(grep -o '"name"' "$2/14" | wc -l | tr -d ' ')" 2
  check "$1: the recorded flame graph has rows" "$(grep -c '"rows":[1-9]' "$2/19")" 1
  [ -e "$2/101" ] || return 0
  check "$1: the recorded counts of spans, logs, points, annotations and profile samples" \
    "$(for f in 101 103 105 106 108; do tail -n 1 "$2/$f"; done | tr '\n' ' ')" '7 3 5 1 160 '
}

# --- starts on a copy ----------------------------------------------------------------

# starts LABEL CONTAINER VOLUME RECORDED ARGS...: a server on the volume starts
# and gives every recorded answer. It is left running.
starts() {
  what=$1
  srv=$2
  rec=$4
  sql=
  [ ! -e "$rec/101" ] || sql=$srv
  vol=$3
  shift 4
  up "$srv" "$vol" "$@"
  ready "$srv"
  echo "  ($what: $(docker logs "$srv" 2>&1 | grep '^recovered:'))"
  rm -rf "$OUT/now"
  snapshot "$OUT/now" $sql
  same_answers "$what" "$rec" "$OUT/now"
  check "$what: the statistics say that this is no new database" "$([ "$(jnum "$(stats)" acked_lsn)" -gt 0 ] && echo yes || echo no)" yes
}

# refused LABEL VOLUME NEEDLE [DIR]: a server on the volume says why it does not
# start, exits, and leaves the volume as it is, except for the files of DIR.
refused() {
  srv=$NAME-server-refused
  tree "$2" | grep -v " \./${4:-nothing}/" > "$OUT/before"
  up "$srv" "$2"
  i=0
  while [ "$(docker inspect -f '{{.State.Running}}' "$srv")" = true ] &&
    [ "$(has "$(docker logs "$srv" 2>&1)" 'listening:')" = no ]; do
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "$1: the server neither exits nor listens"
    sleep 0.5
  done
  echo "  (last lines, $1: $(logs_tail "$srv" 3))"
  check "$1: the server exits by itself with code 1" "$(state "$srv")" 'exited 1'
  check "$1: its last lines have: $3" "$(has "$(logs_tail "$srv" 3)" "$3")" yes
  check "$1: it never said it was listening" "$(has "$(docker logs "$srv" 2>&1)" 'listening:')" no
  docker rm -f -v "$srv" >/dev/null
  tree "$2" | grep -v " \./${4:-nothing}/" > "$OUT/after"
  same=same
  cmp -s "$OUT/before" "$OUT/after" || { same=changed; diff "$OUT/before" "$OUT/after" | head -n 6; }
  check "$1: the refused start changed nothing${4:+ outside $4/}" "$same" same
}

# stopped LABEL CONTAINER VOLUME: a clean stop, and what it leaves.
stopped() {
  docker stop -t 60 "$2" >/dev/null
  check "$1: the server exits with code 0" "$(state "$2")" 'exited 0'
  check "$1: its last line" "$(logs_tail "$2" 1)" 'shut down cleanly|'
  check "$1: the log is one file of 20 bytes, which is no record" "$(in_volume "$3" "find wal -type f -printf '%s '")" '20 '
}

# copied LABEL FROM TO: copies a volume and compares the checksums of every file.
copied() {
  copy "$2" "$3"
  sums "$2" > "$OUT/from"
  sums "$3" > "$OUT/to"
  check "$1: the checksums of the copy are those of the original ($(wc -l < "$OUT/from" | tr -d ' ') files)" \
    "$(cmp -s "$OUT/from" "$OUT/to" && [ -s "$OUT/to" ] && echo equal || echo different)" equal
}

# --- the command blocks of the page ------------------------------------------------

# block NAME [CONTAINER]: writes the block that follows the line
# "<!-- block: NAME -->" of the page to a file. Its names, which are whole words,
# become those of this run, and the container it makes gets a name, so that it can
# be removed after an interrupt.
block() {
  w='[^-_./[:alnum:]]'
  awk -v mark="<!-- block: $1 -->" '
    $0 == mark { on = 1; next }
    on == 1 && $0 == "```sh" { on = 2; next }
    on == 2 && $0 == "```" { exit }
    on == 2' "$PAGE" > "$OUT/page"
  [ -s "$OUT/page" ] || fail "docs/BACKUP.md has no block \"$1\""
  [ -n "${2:-}" ] || return 0
  sed -E "s,(^|$w)nwdb($w|\$),\\1$2\\2,g; s,(^|$w)nwdb-data($w|\$),\\1$VA\\2,g
    s,(^|$w)nwdb-restored($w|\$),\\1$VB\\2,g; s,(^|$w)nightswatchdb($w|\$),\\1$SERVER_ID\\2,g
    s,docker run --rm ,&--name $(named page) ," "$OUT/page" > "$OUT/block"
  # A name of the page that is still there would be a container or a volume of
  # somebody else.
  ! sed "s,$NAME,,g" "$OUT/block" | grep -E 'nwdb|nightswatchdb' || fail "a name in the block \"$1\" was not replaced"
}

# run_block NAME CONTAINER: runs such a block in the directory of this run and
# keeps what it says.
run_block() {
  block "$1" "$2"
  (cd "$OUT" && sh ./block) > "$OUT/said" 2>&1 || true
  sed 's/^/  | /' "$OUT/said"
}

# on_host USER NAME: the same for a block for a host, as it is on the page.
on_host() {
  block "$2"
  { echo 'pgrep() { pidof "$2"; }'; cat "$OUT/page"; } | docker exec -i -u "$1" "$HOST" sh > "$OUT/said" 2>&1 || true
  sed 's/^/  | /' "$OUT/said"
}

# said TEXT: whether the block said that; said_line TEXT: as a whole line.
said() { has "$(cat "$OUT/said")" "$1"; }
said_line() { grep -q -x -e "$1" "$OUT/said" && echo yes || echo no; }

# host_server DIR LOG: a server on the container that plays the host, as a process
# of the server's user.
host_server() {
  docker exec -d -u 10001 "$HOST" sh -c 'exec nightswatchdb --data-dir "$1" --api-addr 0.0.0.0:4320 \
    --no-compaction > "/tmp/$2" 2>&1' sh "$1" "$2"
  ready "$HOST"
}

# --- start -------------------------------------------------------------------------

echo "== building the server and generator images"
for i in "$PSQL_IMAGE" "$COLLECTOR_IMAGE"; do
  docker image inspect "$i" >/dev/null 2>&1 || docker pull -q "$i" >/dev/null
done
# The images are run by id, so every container of a run comes from one build.
# A build of another tree under the same tag during the run can still remove the
# image (the containerd image store does that): run one tree's checks at a time.
SERVER_ID=$(docker build -q -t "$SERVER_IMAGE" "$ROOT")
GEN_ID=$(docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen")
# A run that was killed could not remove its things, and its process id comes
# back some day.
remove || true
echo "$NAME" > "$OUT/last"
docker network create "$NAME" >/dev/null
for b in "host backup" "host restore" "container backup" "container restore"; do block "$b"; done
check "the page has no command block beside the four that are run here" "$(grep -c '^ *```' "$PAGE")" 8

echo "== the original: ingest, flush, record"
S1=$NAME-server1
VA=$NAME-a
VB=$NAME-b
up "$S1" "$VA"
ready "$S1"
load "$S1"
snapshot "$OUT/rec1" "$S1"
full "the original" "$OUT/rec1" 5

echo "== the page's backup of a container that cannot be stopped, and of a volume that another one has"
docker run -d --init --name "$(named other)" --entrypoint sleep "$SERVER_ID" 600 >/dev/null
for c in nobody other; do
  run_block "container backup" "$NAME-$c"
  check "the container $c: the block says that nothing was copied" "$(said 'nothing was copied')" yes
  check "the container $c: it does not say that it copied" "$(said_line copied)" no
  rmdir "$OUT/backup" || fail "the block copied something"
done
check "the original was running all the time" "$(state "$S1")" 'running 0'

echo "== the page's backup and restore of a container"
run_block "container backup" "$S1"
check "the backup: the block says that it copied" "$(said_line copied)" yes
check "the backup: the stop was clean" "$(said 'not a clean stop')" no
check "the backup: the server said that it shut down cleanly" "$(docker logs "$S1" 2>&1 | grep -c -x 'shut down cleanly')" 1
run_block "container restore" "$S1"
check "the restore: the block says that it restored" "$(said_line restored)" yes
sums "$VB" > "$OUT/to"
LC_ALL=C sort -k 2 "$OUT/backup/SHA256SUMS" > "$OUT/from"
check "the restore: the volume holds the files of the list and no other ($(wc -l < "$OUT/from" | tr -d ' ') files)" \
  "$(cmp -s "$OUT/from" "$OUT/to" && [ -s "$OUT/to" ] && echo equal || echo different)" equal
check "the restore: the log is one file of 20 bytes, which is no record" "$(in_volume "$VB" "find wal -type f -printf '%s '")" '20 '
run_block "container restore" "$S1"
check "the restore into a volume that is not empty: the block refuses" "$(said_line 'the volume is not empty')" yes
check "the restore into a volume that is not empty: it does not say that it restored" "$(said_line restored)" no

echo "== the damaged copies made from it"
VH=$NAME-h
for v in "$VH" "$NAME-no-wal" "$NAME-no-part" "$NAME-short" "$NAME-no-manifest" "$NAME-stranger"; do
  copy "$VB" "$v"
done
in_volume "$NAME-no-wal" 'rm -r wal'
in_volume "$NAME-no-part" 'rm -r "parts/$(ls parts | head -n 1)"'
in_volume "$NAME-short" 'truncate -s -1 "$(find parts -name "*.parquet" | sort | head -n 1)"'
in_volume "$NAME-no-manifest" 'rm -r manifest'
in_volume "$NAME-stranger" 'cp -a "parts/$(ls parts | head -n 1)" parts/00000000000000009999'

echo "== the restore"
check "the restore: files that do not belong to the server's user" "$(in_volume "$VB" 'find . ! -uid 10001 | wc -l')" 0
S2=$NAME-server2
starts "the restore" "$S2" "$VB" "$OUT/rec1"
check "the restore: the log records replayed" "$(replayed "$S2")" 0
docker rm -f -v "$S2" >/dev/null

echo "== the page's backup and restore on a host"
docker run -d --name "$(named host)" --network "$NAME" --cpus 2 --memory 1g --user 0 -e NWDB_NO_AUTH=1 \
  -v "$VH":$DATA -p 127.0.0.1::4320 --entrypoint sleep "$SERVER_ID" infinity >/dev/null
docker exec "$HOST" mkdir -m 1777 /backup
host_server $DATA first.log
# One record that is only in the log and in memory: a copy made before the server
# has ended would hold it in its log.
annotate late
snapshot "$OUT/rec-host"
full "the host" "$OUT/rec-host" 5
on_host 65534 "host backup"
check "a user who may not stop the server: the block says that nothing was copied" "$(said 'nothing was copied')" yes
check "a user who may not stop the server: it does not say that it copied" "$(said_line copied)" no
docker exec "$HOST" rmdir /backup/nwdb-1 || fail "the block copied something"
ready "$HOST"
on_host 0 "host backup"
check "the backup on a host: the block says that it copied" "$(said_line copied)" yes
check "the backup on a host: the server's last line" "$(docker exec "$HOST" tail -n 1 /tmp/first.log)" 'shut down cleanly'
on_host 0 "host restore"
check "the restore on a host: the block says that it restored" "$(said_line restored)" yes
check "the restore on a host: files that do not belong to the server's user" \
  "$(docker exec "$HOST" sh -c "find $DATA-restored ! -uid 10001 | wc -l")" 0
host_server $DATA-restored second.log
echo "  ($(docker exec "$HOST" grep '^recovered:' /tmp/second.log))"
check "the restore on a host: no log record is replayed" \
  "$(has "$(docker exec "$HOST" cat /tmp/second.log)" ' parts, 0 log records replayed')" yes
snapshot "$OUT/now-host"
same_answers "the restore on a host" "$OUT/rec-host" "$OUT/now-host"
docker rm -f -v "$HOST" >/dev/null

echo "== the original, which the block started again"
ready "$S1"
snapshot "$OUT/now1" "$S1"
same_answers "the original, started again" "$OUT/rec1" "$OUT/now1"

echo "== a server that is killed with a record in its log"
# No SQL here: every statement takes a container of its own, and the flush timer
# of 30 s, which starts with this trace, must not get there first.
with_collector "$S1" late_trace 6
snapshot "$OUT/rec2"
st=$(stats)
docker kill -s KILL "$S1" >/dev/null
docker wait "$S1" >/dev/null
[ "$(jnum "$st" acked_lsn)" -gt "$(jnum "$st" flushed_lsn)" ] ||
  fail "the last trace was flushed before the kill, so this run cannot check a copy with a log; run it again: $st"
full "the kill" "$OUT/rec2" 6
check "the kill: the server did not stop by itself" "$(state "$S1")" 'exited 137'
copied "the copy after the kill" "$VA" "$NAME-killed"
S3=$NAME-server3
starts "the copy after the kill" "$S3" "$NAME-killed" "$OUT/rec2"
[ "$(replayed "$S3")" -ge 1 ] || echo "  (if the flush timer fired just before the kill, this run cannot check it; run it again)"
check "the copy after the kill: at least one log record is replayed" "$([ "$(replayed "$S3")" -ge 1 ] && echo yes || echo no)" yes
# The state after the next flush with the log from before it, whose last record is
# cut: the log ends before what is in parts.
docker stop -t 60 "$S3" >/dev/null
copy "$NAME-killed" "$NAME-old-log"
docker run --rm --name "$(named helper)" --user 0 --entrypoint sh -v "$VA":/from:ro -v "$NAME-old-log":/v -w /v "$SERVER_ID" \
  -ec 'rm -r wal; cp -a /from/wal .; truncate -s -1 "$(find wal -type f | sort | tail -n 1)"'
docker rm -f -v "$S3" "$S1" >/dev/null

echo "== copies that must be refused"
refused "a copy without wal/" "$NAME-no-wal" --accept-lost-log
S4=$NAME-server4
starts "a copy without wal/, with --accept-lost-log" "$S4" "$NAME-no-wal" "$OUT/rec1" --accept-lost-log
docker rm -f -v "$S4" >/dev/null
refused "a copy without one part directory" "$NAME-no-part" 'file is missing from the part'
refused "a copy with a Parquet file one byte short" "$NAME-short" 'spans.parquet: file has'
refused "a copy without manifest/" "$NAME-no-manifest" 'holds part directories but no manifest'
log_bytes() { in_volume "$NAME-old-log" 'cat wal/* | wc -c'; }
was=$(log_bytes)
refused "a copy whose log ends too early" "$NAME-old-log" --accept-lost-log wal
check "a copy whose log ends too early: the refused start cut the log, as the page says" \
  "$([ "$(log_bytes)" -lt "$was" ] && echo yes || echo no)" yes

echo "== starts that lose data and do not say so"
S8=$NAME-server8
up "$S8" "$NAME-stranger"
ready "$S8"
check "a part directory that the manifest does not name is deleted" "$(in_volume "$NAME-stranger" 'ls parts | grep -c 9999 || true')" 0
docker rm -f -v "$S8" >/dev/null
in_volume "$NAME-empty-store" 'chown 10001 .'
for STORE in '' "$NAME-empty-store"; do
  up "$S8" "$NAME-empty${STORE:+-node}" ${STORE:+--take-over}
  ready "$S8"
  what="an empty directory${STORE:+ and an empty bucket, with --take-over}"
  check "$what: it starts and has recovered nothing" "$(docker logs "$S8" 2>&1 | grep '^recovered:')" \
    'recovered: 0 parts, 0 log records replayed, 0 bytes buffered'
  check "$what: the statistics say that nothing was ever stored" "$(jnum "$(stats)" acked_lsn)" 0
  docker rm -f -v "$S8" >/dev/null
done

echo "== bucket mode, with a directory as the bucket"
STORE=$NAME-store
in_volume "$STORE" 'chown 10001:10001 .'
S5=$NAME-server5
up "$S5" "$NAME-node"
ready "$S5"
load "$S5"
snapshot "$OUT/rec3" "$S5"
full "bucket mode" "$OUT/rec3" 5
stopped "bucket mode, the clean stop" "$S5" "$NAME-node"
copied "the backup of the bucket" "$STORE" "$NAME-store2"
copied "a second one" "$STORE" "$NAME-store3"
copied "the backup of the data directory" "$NAME-node" "$NAME-node2"
docker rm "$S5" >/dev/null

STORE=$NAME-store2
S6=$NAME-server6
starts "bucket mode, the restore of both" "$S6" "$NAME-node2" "$OUT/rec3"
docker rm -f -v "$S6" >/dev/null

STORE=$NAME-store3
tree "$STORE" > "$OUT/store"
docker volume create "$NAME-node3" >/dev/null
refused "the bucket alone" "$NAME-node3" --take-over
tree "$STORE" > "$OUT/store-after"
check "the bucket alone: the refused start changed nothing in the bucket" "$(cmp -s "$OUT/store" "$OUT/store-after" && echo same || echo changed)" same
S7=$NAME-server7
starts "the bucket alone, with --take-over" "$S7" "$NAME-node3" "$OUT/rec3" --take-over

echo "== result"
[ "$BAD" = 0 ] || { echo "FAIL: $BAD of $N checks failed" >&2; exit 1; }
echo "OK: $N checks"
