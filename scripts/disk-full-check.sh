#!/bin/sh
# End-to-end check of a disk that fills up. It builds the server image and runs
# the server on a memory file system of 256 MiB, under a shell loop that starts
# it again when it exits, so that it can be stopped and started on the same
# files. One trace at a time goes through a Collector without queue and retry;
# it is acknowledged when the Collector answers 200. The two parts:
#   1  the floor (--min-free-bytes at 128 MiB). The server's own log brings the
#      disk to the floor: ingest is refused and the server goes on. What is
#      buffered is still written into a part. Below the floor every trace is
#      refused, an annotation gets 503, /healthz stays 200, a stored trace is
#      read, and the statistics and a line on standard error say why. When there
#      is space again, traces are acknowledged without a restart. After a clean
#      stop and a start every acknowledged trace is there and no refused one.
#   2  filled from outside, with the floor off. Another file takes the last
#      byte: the server exits with code 1 and names the cause, and nothing sent
#      after that is acknowledged. When there is space again, the next start
#      needs no flag, and every trace that was acknowledged is there.
#
# The sizes of part 1. What is taken before the first refusal is the free space
# at the start minus the floor, about 64 MiB, and the flush that follows writes
# it a second time, as parts, before the log is trimmed. So its parts must fit
# into the floor. One request takes 1,048,700 bytes in the log and 510,000 in a
# part (du, 40 requests in one flush), so the parts take about 32 MiB of the 128.
# With random text, which does not compress, it is 1,745,000 in a part, more than
# in the log: the index of such text is larger than the text.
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

stats() { curl -fsS "http://$API/api/v1/stats" || fail "GET stats failed"; }

# wait_flushed: nothing is buffered any more. There is no way to ask the server
# for a flush: it is due 30 s after the first buffered record.
wait_flushed() {
  i=0
  while :; do
    st=$(stats)
    [ "$(jnum "$st" buffered_bytes)" = 0 ] && break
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

# request: one trace of one span with 1 MiB of text that no other request has
# (the same text twice is stored once), words of five digits. Its trace id is the
# number of the request. It is acknowledged when the Collector answers 200 with
# no partial success; the numbers are kept in two lists.
LAST=0
ACKED=
REFUSED=
request() {
  LAST=$((LAST + 1))
  {
    printf '{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"%032x","spanId":"%016x","name":"request","kind":1,"startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"' \
      "$LAST" "$LAST" "$SPAN_AT" "$SPAN_AT"
    awk -v seed="$LAST" 'BEGIN {
      srand(seed)
      while (n < 1048576) { word = sprintf("w%05d ", rand() * 100000); n += length(word); printf "%s", word }
    }'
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
inside "head -c $((64 * MIB)) /dev/zero >/disk/ballast"
echo "free at the start: $(free) bytes, the floor is $FLOOR"

while request; do
  [ "$LAST" -lt 200 ] || fail "200 requests were acknowledged and none was refused"
done
TAKEN=$((LAST - 1))
echo "$TAKEN requests were acknowledged, then one was answered: $code $(cat "$OUT/reply")"
check "at least 30 requests are acknowledged before the first refusal" "$(holds "$TAKEN" -ge 30)" yes
check "the server has not exited" "$(exits)" 0

wait_flushed
check "what was buffered is flushed below the floor" "$(holds "$(jnum "$st" flushes)" -ge 1)" yes
check "no flush failed" "$(jnum "$st" flush_failures)" 0

# The parts are smaller than the log was, so there is more free than the floor
# again. Nothing is buffered now, so nothing but this file moves the free space.
LOW=$((FLOOR - 16 * MIB))
AVAIL=$(free)
echo "free after the flush: $AVAIL bytes"
[ "$AVAIL" -le "$LOW" ] || inside "head -c $((AVAIL - LOW)) /dev/zero >/disk/ballast2"
# A reading of the free space is used for 100 ms.
sleep 1
requests 5
check "acknowledged of 5 requests below the floor" "$TAKEN" 0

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
check "ingest_refused_disk counts the first refusal and the 5" "$(jnum "$st" ingest_refused_disk) of $#" "6 of 6"
check "the engine is not in its fatal state" "$(has "$st" '"fatal":false')" yes

check "/healthz" "$(curl -s -w ' %{http_code}' "http://$API/healthz")" "ok 200"
check "a trace acknowledged earlier" "$(code "$(trace 1)")" 200
code=$(curl -s -o "$OUT/reply" -w '%{http_code}' -H 'Content-Type: application/json' \
  -d "{\"annotations\":[{\"trace_id\":\"$(printf '%032x' 1)\",\"name\":\"quality\",\"value\":1}]}" \
  "http://$API/api/v1/annotations") || true
check "an annotation of that trace" "$code" 503
check "its error text has both numbers" \
  "$(tr '0-9' '#' <"$OUT/reply" | tr -s '#')" \
  '{"error":"unavailable: # bytes are free in the data directory, the floor is #"}'
check "standard error says that ingest stopped" "$(has "$(space_line)" "low on disk space: ")" yes
echo "the line: $(space_line)"

inside 'rm -f /disk/ballast /disk/ballast2'
back=$(($(date +%s) + 20))
until request; do
  [ "$(date +%s)" -lt "$back" ] || break
  sleep 1
done
check "a request is acknowledged within 20 s when there is space again" "$(has "$ACKED " " $LAST ")" yes
check "standard error says that ingest is back" "$(has "$(space_line)" "disk space is back: ")" yes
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
requests 5
check "acknowledged of 5 requests" "$TAKEN" 5
BEFORE=$ACKED
inside 'cat /dev/zero >/disk/fill 2>/dev/null || true'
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
check "it names the cause" "$(has "$(cat "$OUT/stopped")" "No space left on device")" yes
check "and that it cannot go on" "$(has "$(cat "$OUT/stopped")" "stopped on a fatal engine error")" yes

inside 'rm -f /disk/fill'
ready
check "/healthz when there is space again" "$(curl -s -w ' %{http_code}' "http://$API/healthz")" "ok 200"
check "acknowledged traces that are missing" "$(answers 200 $BEFORE)" none
# A new Collector: the old one waits longer and longer before it connects again.
start_collector
requests 1
check "acknowledged of 1 request" "$TAKEN" 1

echo "$(($(date +%s) - START)) s without the build"
[ "$BAD" = 0 ] || {
  echo "FAIL: $BAD of $N checks failed" >&2
  exit 1
}
echo "OK: $N checks"
