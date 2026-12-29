#!/bin/sh
# End-to-end check of profiles: what comes back equals what was sent. It builds
# the server, generator and comparison images and then:
#   - door: a version header of 2 is refused and nothing is stored; no header
#     and 1 are accepted;
#   - local: a server with compaction off takes a small topology run and then a
#     profiles run whose samples name the spans of it, paced over about 40 s so
#     that a flush falls inside it. The comparison program in bench/compare
#     checks the types route, the flame graph route (every key, every trace and
#     span, max_nodes) and the SQL table profile_samples against the generator's
#     truth file (1) at once, with samples still in the memory buffer, (2) after
#     kill -9 and a restart on the same volume, and (3) after a clean stop and a
#     restart with compaction on, once the profile parts are merged;
#   - bucket: the same data on a server in bucket mode on the Azurite emulator
#     with --local-bytes 1, so that parts leave the disk: equal again;
#   - negative checks: the comparison fails for the truth file of another seed,
#     for truth files with one number changed and for a missing file; a range
#     before the data gives empty answers.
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
NAME=nwdb-prof-$$
AZ=$NAME-azurite
ACCOUNT=devstoreaccount1
CONT=nwdbprofiles
DATA=/var/lib/nightswatchdb
WORK=$NAME-work
OUT=$(mktemp -d)
AZ_KEY=
export AZ_KEY
START=$(date +%s)
# Samples a second of the local run: 16,000 samples take about 40 s, more than
# the flush interval of 30 s.
RATE=400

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

# up CONTAINER VOLUME ARGS...: a server, started and ready; sets API to its
# published HTTP address.
up() {
  cn=$1
  vol=$2
  shift 2
  docker run -d --name "$cn" --network "$NAME" --cpus 2 --memory 1g -e NWDB_NO_AUTH=1 \
    -e AZURE_STORAGE_USE_EMULATOR=true -e "AZURITE_BLOB_STORAGE_URL=http://$AZ:10000" \
    -v "$vol":$DATA -p 127.0.0.1::4320 "$SERVER_IMAGE" "$@" >/dev/null
  i=0
  until curl -fsS "http://$(docker port "$cn" 4320/tcp 2>/dev/null | head -n 1)/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 240 ] || fail "$cn did not become ready"
    [ "$(docker inspect -f '{{.State.Running}}' "$cn")" = true ] || fail "$cn stopped while it was starting"
    sleep 0.5
  done
  API=$(docker port "$cn" 4320/tcp | head -n 1)
}

down() {
  docker stop -t 60 "$1" >/dev/null
  docker rm -v "$1" >/dev/null
}

# ip_of CONTAINER: its address on the private network (an address is always an
# allowed Host of the API).
ip_of() { docker inspect -f "{{(index .NetworkSettings.Networks \"$NAME\").IPAddress}}" "$1"; }

# gen SERVER OUTFILE ARGS...: one run of the generator; its summary goes to
# OUTFILE, what it says to OUTFILE.err; the exit code to GEN_RC.
gen() {
  s=$1
  o=$2
  shift 2
  GEN_RC=0
  docker run --rm --name "$NAME-gen" --network "$NAME" -v "$WORK":/work "$GEN_IMAGE" \
    --otlp-endpoint "$s:4317" "$@" > "$o" 2> "$o.err" || GEN_RC=$?
}

# workcat FILE: a file of the work volume.
workcat() { docker run --rm -v "$WORK":/work:ro --entrypoint cat "$CMP_IMAGE" "/work/$1" 2>/dev/null; }

# load SERVER API SUFFIX ARGS...: the topology run, then the profiles run linked
# to it, with ARGS; the truth file is truthSUFFIX.json.
load() {
  s=$1
  api=$2
  x=$3
  shift 3
  gen "$s" "$OUT/topo$x.json" --topology --seed 11 --traces 20 --truth-file "/work/topo$x.json"
  [ "$GEN_RC" = 0 ] || { cat "$OUT/topo$x.json.err" >&2; fail "the topology run failed"; }
  gen "$s" "$OUT/prof$x.json" --profiles --seed 7 --profiles-link-truth "/work/topo$x.json" \
    --profiles-truth-file "/work/truth$x.json" "$@"
  [ "$GEN_RC" = 0 ] || { cat "$OUT/prof$x.json.err" >&2; fail "the profiles run failed"; }
  REQUESTS=$(($(gnum "$OUT/topo$x.json" requests) + $(gnum "$OUT/prof$x.json" requests)))
  i=0
  until [ "$(jnum "$(stats "$api")" records_ingested)" -ge "$REQUESTS" ]; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "the server did not ingest $REQUESTS requests"
    sleep 1
  done
  # the counts are the first member of the truth file
  TRUTH_HEAD=$(workcat "truth$x.json" | head -c 600 2>/dev/null)
  SAMPLES=$(jnum "$TRUTH_HEAD" samples)
  [ -n "$SAMPLES" ] || fail "the truth file has no sample count"
  check "the sender was told of as many rejected profiles as the truth file counts" \
    "$(gnum "$OUT/prof$x.json" rejected_profiles)" "$(jnum "$TRUTH_HEAD" rejected_profiles)"
  check "  and there is one for each request" "$(jnum "$TRUTH_HEAD" rejected_profiles)" "$(gnum "$OUT/prof$x.json" requests)"
}

# held API: the samples the server holds, in HELD, and the two parts of that in
# HELD_PARTS and HELD_BUFFER.
held() {
  st=$(stats "$1")
  HELD_PARTS=$(jnum "$st" profile_samples)
  HELD_BUFFER=$(jnum "$st" profiles_buffered)
  HELD=$((HELD_PARTS + HELD_BUFFER))
}

# cmp_run CONTAINER TRUTH: the comparison; output in $OUT/cmp.txt, exit code in
# CMP_RC.
cmp_run() {
  a=$(ip_of "$1")
  CMP_RC=0
  docker run --rm --name "$NAME-compare" --network "$NAME" -v "$WORK":/work:ro "$CMP_IMAGE" \
    --profiles-api "$a:4320" --sql "$a:4322" --truth "/work/$2" > "$OUT/cmp.txt" 2>&1 || CMP_RC=$?
}

# equal LABEL CONTAINER TRUTH: the server's answers equal the truth.
equal() {
  cmp_run "$2" "$3"
  sed 's/^/    /' "$OUT/cmp.txt" | cut -c1-600
  check "$1: routes and SQL equal the truth" "$CMP_RC" 0
  check "$1: the last line of the output is EQUAL" "$(tail -n 1 "$OUT/cmp.txt")" EQUAL
}

# differs LABEL CONTAINER TRUTH: the comparison must fail with exit code 1.
differs() {
  cmp_run "$2" "$3"
  echo "    $(sed -n 's/^counts:.* differences //p' "$OUT/cmp.txt") differences; first: $(grep -m 1 '^DIFFERS' "$OUT/cmp.txt" | cut -c1-160)"
  check "$1: the comparison exits 1" "$CMP_RC" 1
  check "$1: the last line of the output is NOT EQUAL" "$(tail -n 1 "$OUT/cmp.txt")" "NOT EQUAL"
}

# doctor OUT PATTERN: a copy of truth.json in which the number after the first
# match of PATTERN has a 9 put in front of it.
doctor() {
  docker run --rm -v "$WORK":/work --entrypoint sh "$CMP_IMAGE" -c \
    'sed "s/$1/&9/" /work/truth.json > "/work/$0" && ! cmp -s /work/truth.json "/work/$0"' "$1" "$2" ||
    fail "the truth file was not changed by $2"
}

# --- build -------------------------------------------------------------------------

echo "== building images"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$CMP_IMAGE" "$ROOT/bench/compare" >/dev/null
docker image inspect "$AZURITE_IMAGE" >/dev/null 2>&1 || docker pull -q "$AZURITE_IMAGE" >/dev/null
docker network create "$NAME" >/dev/null
docker volume create "$WORK" >/dev/null

# --- the door ----------------------------------------------------------------------

echo "== door: the version header"
S4=$NAME-server4
up "$S4" "$NAME-v4"
SMALL="--profiles --profiles-requests 1 --profiles-samples 10"
gen "$S4" "$OUT/h.json" $SMALL --profiles-version-header 2
check "a version header of 2: the sender fails" "$([ "$GEN_RC" != 0 ] && echo yes || echo no)" yes
check "  with invalid argument" "$(has "$(cat "$OUT/h.json.err")" InvalidArgument)" yes
held "$API"
check "  and nothing is stored (samples, requests)" "$HELD $(jnum "$(stats "$API")" records_ingested)" "0 0"
gen "$S4" "$OUT/h.json" $SMALL --profiles-version-header absent
check "no version header: accepted" "$GEN_RC" 0
held "$API"
ONE=$HELD
check "  and stored" "$([ "$ONE" -gt 0 ] && echo yes || echo no)" yes
gen "$S4" "$OUT/h.json" $SMALL --profiles-version-header 1
check "a version header of 1: accepted" "$GEN_RC" 0
held "$API"
check "  and stored" "$HELD" $((2 * ONE))
down "$S4"

# --- local -------------------------------------------------------------------------

echo "== local, compaction off: topology, then profiles at $RATE samples a second"
S1=$NAME-server1
up "$S1" "$NAME-v1" --no-compaction
load "$S1" "$API" "" --rate $RATE

echo "== (1) at once, with samples in the buffer"
held "$API"
echo "samples in parts: $HELD_PARTS, in the buffer: $HELD_BUFFER"
check "samples are still buffered" "$([ "$HELD_BUFFER" -gt 0 ] && echo yes || echo no)" yes
check "and some are in a part" "$([ "$HELD_PARTS" -gt 0 ] && echo yes || echo no)" yes
check "the server holds the samples the truth file counts" "$HELD" "$SAMPLES"
equal "buffer and parts" "$S1" truth.json

echo "== (2) after kill -9 and a restart on the same volume, compaction still off"
docker kill -s KILL "$S1" >/dev/null
docker rm -v "$S1" >/dev/null
up "$S1" "$NAME-v1" --no-compaction
held "$API"
check "after kill -9 the server holds the same samples" "$HELD" "$SAMPLES"
equal "after kill -9" "$S1" truth.json

echo "== (3) after a clean stop and a restart with compaction, once merged"
down "$S1"
up "$S1" "$NAME-v1" --compaction-quiet 10s
BEFORE=$(jnum "$(stats "$API")" profile_parts)
i=0
while :; do
  st=$(stats "$API")
  if [ "$(jnum "$st" windows_with_many_parts)" = 0 ] && [ "$(jnum "$st" merges_done)" -ge 1 ] &&
    [ "$(has "$st" '"merging":false')" = yes ]; then
    sleep 5
    st=$(stats "$API")
    [ "$(jnum "$st" windows_with_many_parts)" = 0 ] && break
  fi
  i=$((i + 1))
  [ "$i" -le 120 ] || fail "the parts were not merged within 240 s: $st"
  sleep 2
done
AFTER=$(jnum "$st" profile_parts)
echo "profile parts: $BEFORE before the merge, $AFTER after; merges $(jnum "$st" merges_done)"
check "profile parts were merged" "$([ "$BEFORE" -gt "$AFTER" ] && echo yes || echo no)" yes
held "$API"
check "the merged parts hold every sample" "$HELD_PARTS $HELD_BUFFER" "$SAMPLES 0"
equal "merged" "$S1" truth.json

# --- negative checks on the same server --------------------------------------------

echo "== negative checks"
docker run --rm --name "$NAME-gen" --network "$NAME" -v "$WORK":/work "$GEN_IMAGE" --profiles --seed 2 \
  --profiles-link-truth /work/topo.json --out-file /work/other.bin --profiles-truth-file /work/truth-other.json >/dev/null 2>&1 ||
  fail "the generator of the other seed failed"
differs "the truth file of another seed" "$S1" truth-other.json
doctor doctored-sum.json '"sum":'
differs "a truth file with one sum changed" "$S1" doctored-sum.json
doctor doctored-tree.json '\[-1,"",'
differs "a truth file with one total of a tree changed" "$S1" doctored-tree.json
doctor doctored-span.json '"spans":\[{"trace_id":"[0-9a-f]*","span_id":"[0-9a-f]*","key":[0-9]*,"rows":[0-9]*,"sum":'
differs "a truth file with one span total changed" "$S1" doctored-span.json
cmp_run "$S1" no-such-file.json
check "a truth file that does not exist: exit 2" "$CMP_RC" 2
# The data is of 2026; this range ends in 2001.
RANGE="from=1000000000&to=1000000000000000000"
EMPTY=$(curl -fsS "http://$API/api/v1/profiles/types?$RANGE")
check "a range before the data: no types" "$(has "$EMPTY" '"types":[]')" yes
EMPTY=$(curl -fsS "http://$API/api/v1/profiles/flamegraph?$RANGE&type=cpu")
check "a range before the data: no rows" "$(jnum "$EMPTY" rows)" 0
check "a range before the data: a total of 0" "$(jnum "$EMPTY" total)" 0
check "a range before the data: the root alone" "$(has "$EMPTY" '"nodes":[[-1,0,0,0]]')" yes
down "$S1"

# --- bucket ------------------------------------------------------------------------

echo "== bucket mode on the emulator, --local-bytes 1"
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
S2=$NAME-server2
up "$S2" "$NAME-v2" --object-store "az://$CONT/db" --local-bytes 1 --store-cache-bytes 1048576
load "$S2" "$API" -bucket
i=0
while :; do
  st=$(stats "$API")
  LOCAL=$(docker exec "$S2" sh -c "find $DATA/parts -type f -printf '%s\n' 2>/dev/null | awk '{s+=\$1} END {print s+0}'")
  [ "$(jnum "$st" buffered_bytes)" = 0 ] && [ "$(jnum "$st" profiles_buffered)" = 0 ] && [ "$LOCAL" = 0 ] && break
  i=$((i + 1))
  [ "$i" -le 150 ] || break
  sleep 1
done
check "the parts left the local disk (bytes left)" "$LOCAL" 0
held "$API"
check "every sample is in a part of the bucket" "$HELD_PARTS $HELD_BUFFER" "$SAMPLES 0"
DOWN0=$(jnum "$(stats "$API")" bytes_down)
equal "bucket mode, parts evicted" "$S2" truth-bucket.json
DOWN1=$(jnum "$(stats "$API")" bytes_down)
echo "bytes read from the bucket: $DOWN0 before the comparison, $DOWN1 after"
check "the answers were read from the bucket" "$([ "$DOWN1" -gt "$DOWN0" ] && echo yes || echo no)" yes
down "$S2"

echo "== result"
echo "run time $(($(date +%s) - START)) s"
[ "$BAD" = 0 ] || { echo "FAIL: $BAD of $N checks failed" >&2; exit 1; }
echo "OK: $N checks"
