#!/bin/sh
# End-to-end check of a disk that fills up. It builds the server image and runs
# the server on a memory file system of 256 MiB, under a shell loop that starts
# it again when it exits, so that it can be stopped and started on the same
# files. One trace at a time goes through a Collector without queue and retry;
# it is acknowledged when the Collector answers 200. The three parts:
#   1  the floor (--min-free-bytes at 128 MiB). The server's own data brings the
#      disk near the floor: ingest is refused before it is reached. The refusal
#      starts a flush, and the server takes data again. Then another file takes
#      the disk below the floor. What is buffered is still written into a part.
#      Every trace is refused, an annotation gets 503, /healthz stays 200, a
#      stored trace is read, and the statistics and a line on standard error say
#      why. When there is space again, traces are acknowledged without a restart.
#      After a clean stop and a start every acknowledged trace is there and no
#      refused one.
#   2  filled from outside, with the floor off. Another file takes the last
#      byte: the server exits with code 1 and names the cause, and nothing sent
#      after that is acknowledged. When there is space again, the next start
#      needs no flag, and every trace that was acknowledged is there.
#   3  text that does not compress. The buffer is filled until a trace is
#      refused, which flushes it: the floor is still free, also while the log
#      has the same data as the new parts.
#
# The sizes. One request takes 1,048,700 bytes in the log and 510,000 in a part
# (du, 40 requests in one flush). With random text, which does not compress, it is
# 1,745,000 in a part, more than in the log: the index of such text is larger than
# the text. The server refuses a request when less is free than the floor and
# twice what is buffered. So of the 64 MiB that parts 1 and 3 leave above the
# floor, each request takes 1 MiB in the log and asks for about 2 more, and the
# first refusal comes after 21. In part 3 their parts take 35 MiB, and 136 MiB are
# free when the parts are complete and the log is not trimmed yet. If the server
# asked for what is buffered once and not twice, it would take 32 requests: 107
# MiB would be free then, less than the floor, and 139 MiB after the trim.
#
# Everything the script creates (containers, network) is removed on exit; the
# images stay. See scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
NAME=nwdb-diskfull-$$
COLL=$NAME-collector
OUT=$(mktemp -d)

MIB=1048576
DISK=$((256 * MIB))
FLOOR=$((128 * MIB))
BALLAST=$((64 * MIB))
# The time of every span: 2026-01-01T00:00:01Z.
SPAN_AT=1767225601000000000

# remove: the containers and the network of this name.
remove() {
  ids=$(docker ps -aq --filter "name=$NAME-" 2>/dev/null || true)
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
}
cleanup() {
  remove
  rm -rf "$OUT"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP

fail() {
  echo "FAIL: $*" >&2
  for c in $(docker ps -aq --filter "name=$NAME-server" 2>/dev/null); do
    echo "--- last log lines of $(docker inspect -f '{{.Name}}' "$c")" >&2
    docker logs --tail 12 "$c" >&2 2>&1 || true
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

# holds TEST...: yes or no, for a condition of `test`.
holds() { if [ "$@" ]; then echo yes; else echo no; fi; }

# has TEXT NEEDLE: yes or no.
has() {
  case $1 in *"$2"*) echo yes ;; *) echo no ;; esac
}

# jnum TEXT KEY: the first number after "KEY": in TEXT.
jnum() {
  printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | head -n 1 | cut -d: -f2
}

# up CONTAINER FLOOR: the loop with a server on a new memory file system. The
# data directory is beside the files that take space away, not above them. The
# lines of the loop go where those of the server go, so that they keep their
# order. Merging is off, so that only flushes move the free space.
up() {
  SERVER=$1
  docker run -d --name "$SERVER" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    --tmpfs "/disk:rw,size=$DISK,uid=10001,gid=10001,mode=0700" -p 127.0.0.1::4320 \
    --entrypoint sh "$SERVER_ID" -c '
      while :; do
        nightswatchdb --data-dir /disk/data --otlp-grpc-addr 0.0.0.0:4317 --api-addr 0.0.0.0:4320 \
          --pg-addr= --no-compaction --min-free-bytes "$1" &
        echo $! >/tmp/server.pid
        code=0
        wait $! || code=$?
        echo "server exited with code $code" >&2
        sleep 1
      done' loop "$2" >/dev/null
  API=$(docker port "$SERVER" 4320/tcp | head -n 1)
  ready
}

# ready: waits until the server answers, or fails the run.
ready() {
  i=0
  until curl -fsS "http://$API/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "$SERVER did not become ready"
    sleep 0.5
  done
}

inside() { docker exec "$SERVER" sh -ec "$1"; }

# said: what the server and its loop wrote to standard error.
said() { docker logs "$SERVER" 2>&1 >/dev/null; }

# exits: how often the server has exited.
exits() { said | grep -c '^server exited with code' || true; }

# wait_exit SECONDS: waits until the server has exited once.
wait_exit() {
  i=0
  while [ "$(exits)" = 0 ]; do
    i=$((i + 1))
    [ "$i" -le "$1" ] || fail "the server did not exit within $1 s"
    sleep 1
  done
}

# free: the bytes a process may still write, as the container sees them.
free() { inside 'df -B1 --output=avail /disk | tail -n 1 | tr -d " "'; }

# space_line: the last line that says that ingest stopped or came back.
space_line() { said | grep -e '^low on disk space' -e '^disk space is back' | tail -n 1; }

# numbers: its input with every number as #.
numbers() { tr '0-9' '#' | tr -s '#'; }

stats() { curl -fsS "http://$API/api/v1/stats" || fail "GET stats failed"; }

# wait_flushed: nothing is buffered any more, and the log is trimmed, which
# comes a moment later: it is one file with a header of 20 bytes. From then on
# the server moves the free space no more. A flush is due when a request is
# refused for the disk, or 30 s after the first buffered record.
wait_flushed() {
  i=0
  while :; do
    st=$(stats)
    [ "$(jnum "$st" buffered_bytes)" = 0 ] &&
      [ "$(inside 'cat /disk/data/wal/* 2>/dev/null | wc -c')" -eq 20 ] && break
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
" >/dev/null
  COLLECTOR=$(docker port "$COLL" 4318/tcp | head -n 1)
  i=0
  until curl -fsS -o /dev/null -H 'Content-Type: application/json' -d '{}' "http://$COLLECTOR/v1/traces" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -le 120 ] || { docker logs "$COLL" 2>&1 | tail -n 20 >&2; fail "the Collector did not become ready"; }
    sleep 0.5
  done
}

# text: 1 MiB that no other request has (the same text twice is stored once).
# With TEXT=words it is words of five digits, with TEXT=random it does not
# compress.
TEXT=words
text() {
  if [ "$TEXT" = random ]; then
    head -c 786432 /dev/urandom | base64 | tr -d '\n'
  else
    awk -v seed="$LAST" 'BEGIN {
      srand(seed)
      while (n < 1048576) { word = sprintf("w%05d ", rand() * 100000); n += length(word); printf "%s", word }
    }'
  fi
}

# request: one trace of one span with that text. Its trace id is the number of
# the request. It is acknowledged when the Collector answers 200 with no partial
# success; the numbers are kept in two lists.
LAST=0
ACKED=
REFUSED=
request() {
  LAST=$((LAST + 1))
  {
    printf '{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"%032x","spanId":"%016x","name":"request","kind":1,"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"' \
      "$LAST" "$LAST" "$SPAN_AT" "$SPAN_AT"
    text
    printf '"}}]}]}]}]}'
  } >"$OUT/body"
  code=$(curl -s -o "$OUT/reply" -w '%{http_code}' -m 60 -H 'Content-Type: application/json' \
    --data-binary "@$OUT/body" "http://$COLLECTOR/v1/traces") || true
  if [ "$code" = 200 ] && [ "$(tr -d ' \n' <"$OUT/reply")" = '{"partialSuccess":{}}' ]; then
    ACKED="$ACKED $LAST"
  else
    REFUSED="$REFUSED $LAST"
    return 1
  fi
}

# requests NUMBER: sends as many and prints nothing; TAKEN is how many were
# acknowledged.
requests() {
  TAKEN=0
  i=0
  while [ "$i" -lt "$1" ]; do
    i=$((i + 1))
    if request; then TAKEN=$((TAKEN + 1)); fi
  done
}

# fill: sends requests until one is refused, which starts the flush of those
# before it, and waits for that. If a timed flush came in between there is room
# for more: then once more, so that one flush has them all. FILLED is how many
# were acknowledged, ANSWER what the last one was told, START_FREE the free bytes
# before them, and WAITED the seconds from the refusal to the end of the flush.
fill() {
  while :; do
    START_FREE=$(free)
    FLUSHES=$(jnum "$(stats)" flushes)
    FILLED=0
    while [ "$LAST" -lt 400 ] && request; do
      FILLED=$((FILLED + 1))
      # The server uses a reading of the free space for 100 ms.
      sleep 0.1
    done
    [ "$LAST" -lt 400 ] || fail "400 requests were sent, and no flush had all that came before a refusal"
    ANSWER="$code $(cat "$OUT/reply")"
    WAITED=$(date +%s)
    wait_flushed
    WAITED=$(($(date +%s) - WAITED))
    [ "$(jnum "$st" flushes)" != $((FLUSHES + 1)) ] || break
  done
}

# code PATH: the status of a GET.
code() { curl -s -o /dev/null -w '%{http_code}' -m 60 "http://$API$1" || true; }

trace() { printf '/api/v1/traces/%032x' "$1"; }

# answers WANT NUMBER...: the traces with these numbers that do not give the
# status WANT, or "none".
answers() {
  want=$1
  shift
  wrong=
  for t in "$@"; do
    [ "$(code "$(trace "$t")")" = "$want" ] || wrong="$wrong $t"
  done
  echo "${wrong:-none}"
}

echo "== building the image"
docker image inspect "$COLLECTOR_IMAGE" >/dev/null 2>&1 || docker pull -q "$COLLECTOR_IMAGE" >/dev/null
# The image is run by id, so every container of a run comes from one build.
# A build of another tree under the same tag during the run can still remove the
# image (the containerd image store does that): run one tree's checks at a time.
SERVER_ID=$(docker build -q -t "$SERVER_IMAGE" "$ROOT")
# A run that was killed could not remove its things, and its process id comes
# back some day.
remove
docker network create "$NAME" >/dev/null
START=$(date +%s)

# --- 1: the floor ------------------------------------------------------------------

echo "== 1: the floor"
up "$NAME-server-1" "$FLOOR"
start_collector
inside "head -c $BALLAST /dev/zero >/disk/ballast"
echo "free at the start: $(free) bytes, the floor is $FLOOR"

fill
set -- $ACKED
echo "$# requests were acknowledged, then one was answered: $ANSWER"
AVAIL=$(printf '%s' "$ANSWER" | grep -o '[0-9]* bytes are free' | cut -d' ' -f1)
check "at least 15 requests are acknowledged before a refusal" "$(holds $# -ge 15)" yes
check "it comes before the disk is at the floor" "$(holds "${AVAIL:-0}" -gt "$FLOOR")" yes
echo "the flush was over $WAITED s after the refusal"
check "it starts a flush, which is over within 10 s" "$(holds "$WAITED" -le 10)" yes

# The second file takes the disk below the floor while requests are buffered. A
# timed flush can come before that: then once more.
while :; do
  requests 5
  AVAIL=$(free)
  inside "head -c $((AVAIL - FLOOR + 32 * MIB)) /dev/zero >/disk/ballast2"
  BELOW=$(free)
  st=$(stats)
  [ "$(jnum "$st" buffered_bytes)" = 0 ] || [ "$(has "$st" '"flushing":false')" = no ] || break
  inside 'rm -f /disk/ballast2'
done
FLUSHES=$(jnum "$st" flushes)
check "acknowledged of 5 requests after that flush" "$TAKEN" 5
check "the server has not exited" "$(exits)" 0

# Below the floor nothing is taken, so one flush writes everything. Its parts are
# smaller than its log was, by less than the 32 MiB.
sleep 0.1
requests 5
wait_flushed
AVAIL=$(free)
echo "free after the flush: $AVAIL bytes"
check "acknowledged of 5 requests below the floor" "$TAKEN" 0
check "the disk is below the floor before the flush" "$(holds "$BELOW" -lt "$FLOOR")" yes
check "and after it" "$(holds "$AVAIL" -lt "$FLOOR")" yes
check "what was buffered is flushed there, in one flush" "$(jnum "$st" flushes)" $((FLUSHES + 1))
check "no flush failed" "$(jnum "$st" flush_failures)" 0

i=0
while :; do
  st=$(stats)
  now=$(jnum "$st" disk_free_bytes)
  apart=$((${now:-0} - $(free)))
  [ "${apart#-}" -gt "$MIB" ] || break
  i=$((i + 1))
  [ "$i" -lt 15 ] || break
  sleep 1
done
check "disk_free_bytes is what df says, within 1 MiB" "$(holds "${apart#-}" -le "$MIB")" yes
check "disk_free_bytes is below min_free_bytes" "$(holds "${now:-0}" -lt "$(jnum "$st" min_free_bytes)")" yes
check "min_free_bytes is the floor" "$(jnum "$st" min_free_bytes)" "$FLOOR"
# The Collector does not send a refused request again.
set -- $REFUSED
check "ingest_refused_disk counts every request that was refused" "$(jnum "$st" ingest_refused_disk)" $#
check "the engine is not in its fatal state" "$(has "$st" '"fatal":false')" yes

check "/healthz" "$(curl -s -w ' %{http_code}' "http://$API/healthz")" "ok 200"
check "a trace acknowledged earlier" "$(code "$(trace 1)")" 200
code=$(curl -s -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
  -d "{\"annotations\":[{\"trace_id\":\"$(printf '%032x' 1)\",\"name\":\"quality\",\"value\":1}]}" \
  "http://$API/api/v1/annotations") || true
check "an annotation of that trace" "$code" 503
check "its error text has the numbers" "$(numbers <"$OUT/reply")" \
  '{"error":"unavailable: # bytes are free in the data directory, # are needed: the floor of # and # times the # that are buffered"}'
echo "the line: $(space_line)"
check "standard error says that ingest stopped" "$(space_line | numbers)" \
  "low on disk space: # bytes are free in /disk/data, the floor is #; new data is refused while less than the floor is free"

inside 'rm -f /disk/ballast /disk/ballast2'
back=$(($(date +%s) + 20))
until request; do
  [ "$(date +%s)" -lt "$back" ] || break
  sleep 1
done
check "a request is acknowledged within 20 s when there is space again" "$(has "$ACKED " " $LAST ")" yes
check "standard error says that ingest is back" "$(space_line | numbers)" \
  "disk space is back: # bytes are free in /disk/data, the floor is #; new data is accepted again"
check "without a restart" "$(exits)" 0

inside 'kill -TERM "$(cat /tmp/server.pid)"'
wait_exit 60
check "a clean stop" "$(said | grep '^server exited with code')" "server exited with code 0"
ready
check "acknowledged traces that are missing after the start" "$(answers 200 $ACKED)" none
check "refused traces that are there" "$(answers 404 $REFUSED)" none
docker rm -f -v "$SERVER" >/dev/null

# --- 2: filled from outside, with the floor off ------------------------------------

echo "== 2: filled from outside, with the floor off ($(($(date +%s) - START)) s)"
ACKED=
up "$NAME-server-2" 0
start_collector
# The disk has to be full before a timed flush begins, 30 s after the first
# request: one that is under way would trim the log and give space back. After
# that a flush finds no space and gives none. On a slow machine, once more.
tries=0
while :; do
  tries=$((tries + 1))
  first=$(date +%s)
  requests 5
  inside 'cat /dev/zero >/disk/fill 2>/dev/null || true'
  [ $(($(date +%s) - first)) -ge 28 ] || break
  [ "$tries" -lt 5 ] || fail "5 requests and the file that fills the disk took 28 s or more"
  inside 'rm -f /disk/fill'
  wait_flushed
done
check "acknowledged of 5 requests" "$TAKEN" 5
BEFORE=$ACKED
check "free bytes on the disk that was filled" "$(free)" 0
# After the failed write the server needs up to a second to notice it and up to
# five to close its listeners.
i=0
while [ "$(exits)" = 0 ] && [ "$i" -lt 20 ]; do
  i=$((i + 1))
  request || true
  sleep 1
done
wait_exit 10
check "acknowledged on a full disk" "${ACKED#"$BEFORE"}" ""
said | sed '/^server exited with code/q' >"$OUT/stopped"
echo "--- the last lines of the server that stopped"
tail -n 10 "$OUT/stopped"
echo "---"
check "the server exits" "$(tail -n 1 "$OUT/stopped")" "server exited with code 1"
cause=$(tail -n 2 "$OUT/stopped" | head -n 1)
check "its last line says that it cannot go on" "$(has "$cause" "nightswatchdb: stopped on a fatal engine error: ")" yes
check "and names the cause" "$(has "$cause" "No space left on device")" yes

inside 'rm -f /disk/fill'
ready
check "/healthz when there is space again" "$(curl -s -w ' %{http_code}' "http://$API/healthz")" "ok 200"
check "acknowledged traces that are missing" "$(answers 200 $BEFORE)" none
# A new Collector: the old one waits longer and longer before it connects again.
start_collector
requests 1
check "acknowledged of 1 request" "$TAKEN" 1
docker rm -f -v "$SERVER" >/dev/null

# --- 3: text that does not compress ------------------------------------------------

echo "== 3: text that does not compress ($(($(date +%s) - START)) s)"
TEXT=random
up "$NAME-server-3" "$FLOOR"
start_collector
inside "head -c $BALLAST /dev/zero >/disk/ballast"
fill
AVAIL=$(free)
# When the parts were complete the log still had the same requests, 1 MiB each.
LEAST=$((AVAIL - FILLED * MIB))
echo "$FILLED requests were acknowledged, then one was answered: $ANSWER"
echo "free before the requests: $START_FREE bytes, after their flush: $AVAIL, before the log was trimmed: $LEAST"
check "requests are acknowledged before a refusal" "$(holds "$FILLED" -ge 1)" yes
check "the parts take more than the text" "$(holds $((START_FREE - AVAIL)) -gt $((FILLED * MIB)))" yes
check "the floor was free before the log was trimmed" "$(holds "$LEAST" -ge "$FLOOR")" yes
check "the floor is free after the flush" "$(holds "$AVAIL" -ge "$FLOOR")" yes
check "no flush failed" "$(jnum "$st" flush_failures)" 0
requests 1
check "acknowledged of 1 request after the flush" "$TAKEN" 1

echo "$(($(date +%s) - START)) s without the build"
[ "$BAD" = 0 ] || {
  echo "FAIL: $BAD of $N checks failed" >&2
  exit 1
}
echo "OK: $N checks"
