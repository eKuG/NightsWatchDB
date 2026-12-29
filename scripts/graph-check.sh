#!/bin/sh
# End-to-end check of the entity graph routes (GET /api/v1/graph and
# GET /api/v1/entities) against what the load generator's topology profile says
# it sent. It builds the server, generator and comparison images and then:
#   - paced, local: a server with compaction off takes a paced topology run (about
#     60 s of trace starts at 3 traces a second, then until the longest agent run
#     has ended, so traces are spread over many flushes and parts). The graph is
#     compared with the generator's truth file (the comparison program in
#     bench/compare, the same mapping as the server's test graph_api.rs) (1) at
#     once, with spans still in the memory buffer, (2) after kill -9 and a
#     restart on the same volume, still without compaction (many parts and a
#     replayed log), and (3) after a clean stop and a restart with compaction on,
#     once the window is merged. All three must be equal, and in (1) and (2) the
#     answer must report at least SPLIT_MIN split traces (traces read from
#     several parts or the buffer), else the run did not exercise that;
#   - bucket: the same run against a server in bucket mode on the Azurite
#     emulator with --local-bytes 1, so that parts leave the disk: equal again,
#     and the answer must report evicted reads; the bucket requests one graph
#     query makes are printed;
#   - limits: with --graph-max-spans set below the size of the data, a query
#     starts at a later minute boundary and the cap counter goes up; a burst of
#     parallel queries is answered 200 or 503 and every 503 says Retry-After: 1;
#     an unknown parameter is 400 and an unknown root 404;
#   - negative checks: the comparison fails for the truth file of another seed,
#     for truth files with one number changed, for a range that holds no trace
#     and for a missing file; a range before the data gives an empty graph.
# The server has no flag for the flush interval (30 s) or the window (15
# minutes), so the run lasts about as long as the longest agent run, and it
# crosses a window boundary only when the clock does.
# Everything the script creates (containers, network, volumes) is removed on
# exit; the images stay. The emulator's account key is read at run time out of
# its image and kept in a shell variable; it is never written to a file. See
# scripts/README.md.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:e2e
GEN_IMAGE=nwdb-tracegen:e2e
CMP_IMAGE=nwdb-cmp-compare:cmp
case $(uname -m) in
  arm64 | aarch64) AZURITE_IMAGE=mcr.microsoft.com/azure-storage/azurite:3.38.0-arm64 ;;
  *) AZURITE_IMAGE=mcr.microsoft.com/azure-storage/azurite:3.38.0-amd64 ;;
esac
NAME=nwdb-graph-$$
AZ=$NAME-azurite
ACCOUNT=devstoreaccount1
CONT=nwdbgraph
PREFIX=db
DATA=/var/lib/nightswatchdb
WORK=$NAME-work
OUT=$(mktemp -d)
AZ_KEY=
export AZ_KEY
START=$(date +%s)
# Trace starts of the paced runs: RATE traces a second for SECS seconds.
RATE=${GRAPH_RATE:-3}
SECS=${GRAPH_SECONDS:-60}
WINDOW=900000000000
MINUTE=60000000000
# The least split traces the first two local comparisons must report.
SPLIT_MIN=${GRAPH_SPLIT_MIN:-20}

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

has() {
  case $1 in *"$2"*) echo yes ;; *) echo no ;; esac
}

# jnum TEXT KEY: the first number after "KEY": in TEXT.
jnum() {
  printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | head -n 1 | cut -d: -f2
}

# gnum FILE KEY: the number of a member of the generator's indented summary.
gnum() { sed -n "s/^  \"$2\": *\([0-9]*\).*/\1/p" "$1" | head -n 1; }

stats() { curl -fsS "http://$1/api/v1/stats" || fail "GET stats failed"; }

# up CONTAINER VOLUME ARGS...: a server; sets API to its published HTTP address.
up() {
  cn=$1
  vol=$2
  shift 2
  docker run -d --name "$cn" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -e AZURE_STORAGE_USE_EMULATOR=true -e "AZURITE_BLOB_STORAGE_URL=http://$AZ:10000" \
    -v "$vol":$DATA -p 127.0.0.1::4320 "$SERVER_IMAGE" "$@" >/dev/null
}

# ready CONTAINER: waits until the server answers; sets API.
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

# ip_of CONTAINER: its address on the private network (an address is always an
# allowed Host of the API).
ip_of() { docker inspect -f "{{(index .NetworkSettings.Networks \"$NAME\").IPAddress}}" "$1"; }

# start_gen CONTAINER SERVER TRUTH SEED ARGS...: the generator in the background.
start_gen() {
  g=$1
  s=$2
  t=$3
  seed=$4
  shift 4
  docker run -d --name "$g" --network "$NAME" -v "$WORK":/work "$GEN_IMAGE" \
    --topology --seed "$seed" --otlp-endpoint "$s:4317" --truth-file "/work/$t" "$@" >/dev/null
}

# wait_gen CONTAINER OUTFILE: waits for the generator to stop (it ends when the
# longest agent run has), then fails unless it exited 0; its summary goes to OUTFILE.
wait_gen() {
  i=0
  while [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ]; do
    i=$((i + 1))
    [ "$i" -le 900 ] || fail "$1 ran for 15 minutes"
    [ $((i % 60)) != 0 ] || echo "  $1 is still sending ($i s)"
    sleep 1
  done
  [ "$(docker inspect -f '{{.State.ExitCode}}' "$1")" = 0 ] || { docker logs --tail 10 "$1" >&2; fail "$1 did not exit 0"; }
  docker logs "$1" 2>/dev/null > "$2"
}

# wait_ingested API REQUESTS: the server has stored every request the generator sent.
wait_ingested() {
  i=0
  until [ "$(jnum "$(stats "$1")" records_ingested)" -ge "$2" ]; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "the server ingested $(jnum "$(stats "$1")" records_ingested) of $2 requests"
    sleep 1
  done
}

# wait_flushed API: nothing is buffered any more.
wait_flushed() {
  i=0
  while :; do
    st=$(stats "$1")
    [ "$(jnum "$st" buffered_bytes)" = 0 ] && [ "$(jnum "$st" flushes)" -ge 1 ] && break
    i=$((i + 1))
    [ "$i" -le 150 ] || fail "nothing was flushed within 150 s: $st"
    sleep 1
  done
}

# wait_settled API: every window is one part and no merge is running, and
# at least one merge was made.
wait_settled() {
  i=0
  while :; do
    st=$(stats "$1")
    if [ "$(jnum "$st" windows_with_many_parts)" = 0 ] && [ "$(jnum "$st" merges_done)" -ge 1 ] &&
      [ "$(has "$st" '"merging":false')" = yes ]; then
      sleep 5
      st=$(stats "$1")
      [ "$(jnum "$st" windows_with_many_parts)" = 0 ] && break
    fi
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "the parts were not merged within 240 s: $st"
    sleep 2
  done
}

# workcat FILE: a file of the work volume.
workcat() { docker run --rm -v "$WORK":/work:ro --entrypoint cat "$CMP_IMAGE" "/work/$1"; }

# range TRUTH: sets FROM and TO as the comparison program does.
range() {
  r=$(workcat "$1" | tr -d ' \n' |
    sed -n 's/.*"time_range":{"first_span_start_unix_nano":\([0-9]*\),"last_span_end_unix_nano":\([0-9]*\)}.*/\1 \2/p')
  [ -n "$r" ] || fail "the truth file $1 has no time range"
  set -- $r
  FROM=$(($1 - 1000000000))
  TO=$(($2 + 1000000000))
}

# cmp_run SERVER_ADDRESS TRUTH ARGS...: the comparison; output in $OUT/cmp.txt,
# exit code in CMP_RC.
cmp_run() {
  a=$1
  t=$2
  shift 2
  CMP_RC=0
  docker run --rm --name "$NAME-compare" --network "$NAME" -v "$WORK":/work:ro "$CMP_IMAGE" \
    --graph-api "$a:4320" --truth "/work/$t" "$@" > "$OUT/cmp.txt" 2>&1 || CMP_RC=$?
}

# equal LABEL CONTAINER TRUTH: the graph of the server equals the truth.
equal() {
  cmp_run "$(ip_of "$2")" "$3"
  sed 's/^/    /' "$OUT/cmp.txt" | cut -c1-220
  check "$1: the graph equals the truth" "$CMP_RC" 0
  check "$1: the last line of the output is EQUAL" "$(tail -n 1 "$OUT/cmp.txt")" EQUAL
  SPLIT=$(sed -n 's/^counts:.* split_traces \([0-9]*\) .*/\1/p' "$OUT/cmp.txt")
  EVICTED=$(sed -n 's/^counts:.* evicted_reads \([0-9]*\) .*/\1/p' "$OUT/cmp.txt")
}

# differs LABEL CONTAINER TRUTH [ARGS]: the comparison must fail with exit code 1.
differs() {
  l=$1
  c=$2
  t=$3
  shift 3
  cmp_run "$(ip_of "$c")" "$t" "$@"
  echo "    $(grep -c 'DIFFERS' "$OUT/cmp.txt") groups differ; first: $(grep 'DIFFERS' "$OUT/cmp.txt" | head -n 1 | cut -c1-120)"
  check "$l: the comparison exits 1" "$CMP_RC" 1
  check "$l: the last line of the output is NOT EQUAL" "$(tail -n 1 "$OUT/cmp.txt")" "NOT EQUAL"
}

# doctor FILE OUT KEY: a copy of a truth file in which the first number after
# "KEY": has a 9 put in front of it.
doctor() {
  docker run --rm -v "$WORK":/work --entrypoint sh "$CMP_IMAGE" \
    -c 'sed "0,/\"$2\": /s//\"$2\": 9/" "/work/$0" > "/work/$1"' "$1" "$2" "$3"
}

# --- build -------------------------------------------------------------------------

echo "== building images"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$CMP_IMAGE" "$ROOT/bench/compare" >/dev/null
docker image inspect "$AZURITE_IMAGE" >/dev/null 2>&1 || docker pull -q "$AZURITE_IMAGE" >/dev/null
docker network create "$NAME" >/dev/null
docker volume create "$WORK" >/dev/null

# --- the paced runs start together -------------------------------------------------

echo "== start a local server and a bucket-mode server, and send a paced run to each"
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

S1=$NAME-server1
S2=$NAME-server2
up "$S1" "$NAME-v1" --no-compaction
ready "$S1"
API1=$API
up "$S2" "$NAME-v2" --compaction-quiet 10s --object-store "az://$CONT/$PREFIX" --local-bytes 1 --store-cache-bytes 1048576
ready "$S2"
API2=$API
start_gen "$NAME-gen1" "$S1" truth-local.json 7 --paced --duration "${SECS}s" --trace-rate "$RATE"
start_gen "$NAME-gen2" "$S2" truth-bucket.json 9 --paced --duration "${SECS}s" --trace-rate "$RATE"

echo "== paced, local: waiting for the generator"
wait_gen "$NAME-gen1" "$OUT/gen1.json"
REQ1=$(gnum "$OUT/gen1.json" requests)
[ -n "$REQ1" ] && [ "$REQ1" -gt 0 ] || fail "the generator summary has no request count: $(head -c 600 "$OUT/gen1.json")"
echo "generator: $(gnum "$OUT/gen1.json" traces) traces, $(gnum "$OUT/gen1.json" spans) spans, $REQ1 requests, $(sed -n 's/^  "elapsed_seconds": *\([0-9.]*\).*/\1/p' "$OUT/gen1.json") s"
wait_ingested "$API1" "$REQ1"
range truth-local.json
echo "the range covers $(((TO / WINDOW) - (FROM / WINDOW) + 1)) window(s) of 15 minutes"

echo "== (1) at once, compaction off, with spans in the buffer"
ST=$(stats "$API1")
echo "buffered bytes: $(jnum "$ST" buffered_bytes), parts: $(jnum "$ST" parts)"
equal "buffer and parts" "$S1" truth-local.json
echo "split traces: $SPLIT, parts: $(jnum "$ST" parts)"
check "the first answer reports at least $SPLIT_MIN split traces" "$([ "${SPLIT:-0}" -ge "$SPLIT_MIN" ] && echo yes || echo no)" yes

echo "== (2) after kill -9 and a restart on the same volume, compaction still off"
docker kill -s KILL "$S1" >/dev/null
docker rm -v "$S1" >/dev/null
up "$S1" "$NAME-v1" --no-compaction
ready "$S1"
API1=$API
ST=$(stats "$API1")
equal "after kill -9" "$S1" truth-local.json
echo "split traces: $SPLIT, parts: $(jnum "$ST" parts), buffered bytes: $(jnum "$ST" buffered_bytes)"
check "the answer after the restart reports at least $SPLIT_MIN split traces" "$([ "${SPLIT:-0}" -ge "$SPLIT_MIN" ] && echo yes || echo no)" yes

echo "== (3) after a clean stop and a restart with compaction, once merged"
docker stop -t 60 "$S1" >/dev/null
docker rm -v "$S1" >/dev/null
up "$S1" "$NAME-v1" --compaction-quiet 10s
ready "$S1"
API1=$API
wait_settled "$API1"
ST=$(stats "$API1")
PARTS=$(jnum "$ST" parts)
echo "parts $PARTS, merges $(jnum "$ST" merges_done), spans dropped as duplicates $(jnum "$ST" duplicate_spans_dropped)"
equal "flushed and merged" "$S1" truth-local.json
echo "split traces after the merge: $SPLIT"
# One part holds every trace whole; with more parts a trace can still be split.
if [ "$PARTS" = 1 ]; then
  check "with one part left no trace is split" "$SPLIT" 0
fi

# --- negative checks on the same server --------------------------------------------

echo "== negative checks"
docker run --rm --name "$NAME-gen-other" --network "$NAME" -v "$WORK":/work "$GEN_IMAGE" --topology --traces $((RATE * SECS)) \
  --trace-rate "$RATE" --seed 2 --out-file /work/other.bin --truth-file /work/truth-other.json >/dev/null
differs "the truth file of another seed" "$S1" truth-other.json --from "$FROM" --to "$TO"
doctor truth-local.json doctored-calls.json calls
differs "a truth file with one calls number changed" "$S1" doctored-calls.json
doctor truth-local.json doctored-max.json duration_max_ns
differs "a truth file with one duration changed" "$S1" doctored-max.json
doctor truth-local.json doctored-parent.json missing_parent_spans
differs "a truth file with missing_parent_spans changed" "$S1" doctored-parent.json
differs "a range after the last span" "$S1" truth-local.json --from $((TO + MINUTE)) --to $((TO + 2 * MINUTE))
cmp_run "$(ip_of "$S1")" no-such-file.json
check "a truth file that does not exist: exit 2" "$CMP_RC" 2
EMPTY=$(curl -fsS "http://$API1/api/v1/graph?from=1000000000&to=2000000000&limit=10000")
check "a range before the data: no entities" "$(has "$EMPTY" '"entities":[]')" yes
check "a range before the data: no edges" "$(has "$EMPTY" '"edges":[]')" yes
check "a range before the data: no traces" "$(jnum "$EMPTY" traces)" 0
check "a range before the data: complete" "$(has "$EMPTY" '"complete":true')" yes
EMPTY=$(curl -fsS "http://$API1/api/v1/entities?from=1000000000&to=2000000000&limit=10000")
check "the entities of a range before the data: none" "$(has "$EMPTY" '"entities":[]')" yes
docker stop -t 60 "$S1" >/dev/null
docker rm -v "$S1" >/dev/null

# --- bucket ------------------------------------------------------------------------

echo "== bucket: waiting for the generator"
wait_gen "$NAME-gen2" "$OUT/gen2.json"
REQ2=$(gnum "$OUT/gen2.json" requests)
[ -n "$REQ2" ] && [ "$REQ2" -gt 0 ] || fail "the generator summary has no request count: $(head -c 600 "$OUT/gen2.json")"
echo "generator: $(gnum "$OUT/gen2.json" traces) traces, $(gnum "$OUT/gen2.json" spans) spans, $REQ2 requests"
wait_ingested "$API2" "$REQ2"
wait_flushed "$API2"
# With --local-bytes 1 every part is evicted before the merges of its pass are
# chosen, so nothing is merged here: the windows keep their many parts.
i=0
until [ "$(docker exec "$S2" sh -c "find $DATA/parts -type f -printf '%s\n' 2>/dev/null | awk '{s+=\$1} END {print s+0}'")" -le 1 ]; do
  i=$((i + 1))
  [ "$i" -le 150 ] || break
  sleep 1
done
LOCAL=$(docker exec "$S2" sh -c "find $DATA/parts -type f -printf '%s\n' 2>/dev/null | awk '{s+=\$1} END {print s+0}'")
check "the parts left the local disk (bytes left)" "$LOCAL" 0
range truth-bucket.json
equal "bucket mode, parts evicted" "$S2" truth-bucket.json
echo "evicted reads: $EVICTED"
check "the answer reports evicted reads (the parts were read from the bucket)" "$([ "${EVICTED:-0}" -gt 0 ] && echo yes || echo no)" yes
B0=$(stats "$API2")
curl -fsS -o /dev/null "http://$API2/api/v1/graph?from=$FROM&to=$TO&limit=10000" || fail "the graph query in bucket mode failed"
B1=$(stats "$API2")
for k in gets range_gets multi_gets ranges bytes_down; do
  echo "bucket requests, $k: $(jnum "$B0" $k) before one graph query, $(jnum "$B1" $k) after"
done
docker stop -t 60 "$S2" >/dev/null
docker rm -v "$S2" >/dev/null

# --- limits ------------------------------------------------------------------------

echo "== limits: load an unpaced run of 600 traces over five minutes of trace starts"
S3=$NAME-server3
up "$S3" "$NAME-v3" --no-compaction
ready "$S3"
API3=$API
docker run --rm --name "$NAME-gen3" --network "$NAME" -v "$WORK":/work "$GEN_IMAGE" --topology --seed 5 --traces 600 --trace-rate 2 \
  --otlp-endpoint "$S3:4317" --truth-file /work/truth-limits.json > "$OUT/gen3.json" || fail "the generator of the limits run failed"
wait_ingested "$API3" "$(gnum "$OUT/gen3.json" requests)"
range truth-limits.json
FULL=$(curl -fsS "http://$API3/api/v1/graph?from=$FROM&to=$TO&limit=10000") || fail "the graph query without a cap failed"
SPANS=$(jnum "$FULL" spans)
check "without a cap the covered range is the asked one" "$([ "$(jnum "$FULL" covered_from_ns)" = "$FROM" ] && echo yes || echo no)" yes
CAP=$((SPANS / 2))
echo "the data has $SPANS spans: --graph-max-spans $CAP"
docker stop -t 60 "$S3" >/dev/null
docker rm -v "$S3" >/dev/null
up "$S3" "$NAME-v3" --no-compaction --graph-max-spans "$CAP"
ready "$S3"
API3=$API
C0=$(jnum "$(stats "$API3")" graph_cut_by_cap)
CAPPED=$(curl -fsS "http://$API3/api/v1/graph?from=$FROM&to=$TO&limit=10000") || fail "the capped graph query failed"
COVER=$(jnum "$CAPPED" covered_from_ns)
echo "covered_from_ns $COVER, from_ns $FROM, spans walked $(jnum "$CAPPED" spans)"
check "a capped query covers a later range than the one asked" "$([ "$COVER" -gt "$FROM" ] && echo yes || echo no)" yes
check "  and it starts at a minute boundary" "$((COVER % MINUTE))" 0
check "  and the answer is still complete" "$(has "$CAPPED" '"complete":true')" yes
check "  and holds no more spans than the cap" "$([ "$(jnum "$CAPPED" spans)" -le "$CAP" ] && echo yes || echo no)" yes
check "the cap counter went up" "$([ "$(jnum "$(stats "$API3")" graph_cut_by_cap)" -gt "$C0" ] && echo yes || echo no)" yes
ENT=$(curl -fsS "http://$API3/api/v1/entities?from=$FROM&to=$TO&limit=10000") || fail "the capped entities query failed"
check "the entities route covers the same later range" "$(jnum "$ENT" covered_from_ns)" "$COVER"

echo "== limits: 24 queries at once"
i=0
while [ "$i" -lt 24 ]; do
  case $((i % 3)) in
    0) route="graph?from=$FROM&to=$TO&limit=10000" ;;
    1) route="entities?from=$FROM&to=$TO&limit=10000" ;;
    *) route="graph?from=$FROM&to=$TO&limit=10" ;;
  esac
  (curl -s -o /dev/null -D "$OUT/burst.$i" -w '%{http_code}' "http://$API3/api/v1/$route" > "$OUT/burst.$i.code") &
  i=$((i + 1))
done
wait
OK200=0
BUSY=0
RETRY=0
OTHER=0
i=0
while [ "$i" -lt 24 ]; do
  case $(cat "$OUT/burst.$i.code") in
    200) OK200=$((OK200 + 1)) ;;
    503)
      BUSY=$((BUSY + 1))
      if grep -qi '^retry-after: 1' "$OUT/burst.$i"; then RETRY=$((RETRY + 1)); fi
      ;;
    *) OTHER=$((OTHER + 1)) ;;
  esac
  i=$((i + 1))
done
echo "24 queries at once: $OK200 answered 200, $BUSY answered 503 ($RETRY with Retry-After: 1), $OTHER answered otherwise"
check "every answer of the burst is 200 or 503" "$OTHER" 0
check "every 503 of the burst says Retry-After: 1" "$RETRY" "$BUSY"
check "the gate is free after the burst" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API3/api/v1/entities?limit=1")" 200

echo "== limits: parameters and roots"
check "an unknown parameter of the graph route is 400" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API3/api/v1/graph?nope=1")" 400
check "an unknown parameter of the entities route is 400" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API3/api/v1/entities?nope=1")" 400
check "a root that is no entity is 404" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API3/api/v1/graph?from=$FROM&to=$TO&root=0123456789abcdef0123456789abcdef")" 404
check "a limit of 0 is 400" "$(curl -s -o /dev/null -w '%{http_code}' "http://$API3/api/v1/graph?limit=0")" 400

echo "== result"
echo "run time $(($(date +%s) - START)) s"
[ "$BAD" = 0 ] || { echo "FAIL: $BAD of $N checks failed" >&2; exit 1; }
echo "OK: $N checks"
