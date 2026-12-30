#!/bin/sh
# One store, one data set: generate the data once, load it, wait until the store
# has settled, measure, restart, run and check the queries. See SPEC.md.
#
# usage: official-g1.sh <nwdb|greptimedb|openobserve> <traces|narrow|logs|metrics|all>
#
#   SIZE=small|full   small proves the harness; full is the measured run (default small)
#   RUN=default       as each store is set up by default
#       indexed       with the store's text index on the message columns of spans
#                     (the set traces of the two other stores)
#       sync          with a sync of the store's log before it acknowledges (the two
#                     other stores); ends when the load is counted
#   REP=1             which repetition: results go to <results>/run<REP>/<store>/<set>/<RUN>/
#   N=50              timed requests a kind, fewer when a kind has fewer different ones
#   INFLIGHT=1        requests in flight while loading, the same for every store
#   QUIET=60          seconds without work or change that end the settling
#   LATER=0           measure the disk a second time after so many more seconds
#   LOAD_ONLY=0       end when the load is counted (1 for RUN=sync)
#   CORPUS_DIR        the text corpus of the generator (default <repo>/.data/corpus)
#   ALLOW_OTHERS=1    run beside other containers (never for measured numbers)
#   KEEP=1            leave the containers and the store's volume at the end
#   NWDB_IMAGE        the name of the image of this database (default nwdb-xg-nwdb:test)
#
# Results of full runs go to results/, of small ones to results-small/, which git
# ignores. Needs Docker, Go and python3 on the host. The image of this database is
# built from the checkout: always for a full run, and for a small one when there is no
# image of that name. Everything else created is named nwdb-xg-*. The generated data
# stays in the volume nwdb-xg-data.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
STORE=${1:?usage: official-g1.sh STORE SET}
SET=${2:?usage: official-g1.sh STORE SET}
SIZE=${SIZE:-small}; RUN=${RUN:-default}; REP=${REP:-1}; N=${N:-50}; INFLIGHT=${INFLIGHT:-1}
QUIET=${QUIET:-60}; LATER=${LATER:-0}
CORPUS_DIR=${CORPUS_DIR:-$ROOT/.data/corpus}

die() { echo "error: $*" >&2; exit 1; }

case $STORE in nwdb|greptimedb|openobserve) ;; *) die "unknown store $STORE" ;; esac
case $STORE/$RUN in
  */default) SETS="traces narrow logs metrics" ;;
  greptimedb/indexed|openobserve/indexed) SETS=traces ;;   # the other sets have no message columns
  greptimedb/sync) SETS="traces narrow logs metrics" ;;
  openobserve/sync) SETS="traces narrow logs" ;;   # it has no setting that syncs the log of metrics
  *) die "no run $RUN for $STORE" ;;
esac
if [ "$SET" = all ]; then
  status=0
  for s in $SETS; do "$0" "$STORE" "$s" || status=1; done
  exit $status
fi
case " $SETS " in *" $SET "*) ;; *) die "no run $RUN of $SET for $STORE" ;; esac
LOAD_ONLY=${LOAD_ONLY:-$([ "$RUN" = sync ] && echo 1 || echo 0)}

GREPTIME_IMAGE=greptime/greptimedb:v1.3.3@sha256:efabd0fb50c5986afb2b17a16e8fc96b5fc2236ce2d8886217377696f4cd665e
OPENOBSERVE_IMAGE=public.ecr.aws/zinclabs/openobserve:v1.3.0@sha256:8a7a4e2ea1b7e5ca8b38291e16921ac6c141c2f7370ce45b00e0eb8225c048b9
NWDB_IMAGE=${NWDB_IMAGE:-nwdb-xg-nwdb:test}
HELPER_IMAGE=postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325   # sh, awk, du, psql
NET=nwdb-xg-net; DB=nwdb-xg-store; HELPER=nwdb-xg-helper; SINK=nwdb-xg-sink
VOL=nwdb-xg-store-data; DATA=nwdb-xg-data

case $SIZE in
  small) RESULTS=$HERE/results-small; CAP="--corpus-max-bytes 100MB"
    case $SET in
      traces) GEN="--bytes 150MB" ;;
      narrow) GEN="--no-content --spans 100000" ;;
      logs) GEN="--no-content --spans 3000 --window 24h --logs-per-span 2 --service-logs 100000" ;;
      metrics) GEN="--no-content --traces 2000 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 8" ;;
    esac ;;
  full) RESULTS=$HERE/results; CAP=""
    case $SET in
      traces) GEN="--bytes 8GB" ;;
      narrow) GEN="--no-content --spans 10000000" ;;
      logs) GEN="--no-content --spans 30000 --window 24h --logs-per-span 2 --service-logs 5000000" ;;
      metrics) GEN="--no-content --traces 20000 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200" ;;
    esac ;;
  *) die "SIZE must be small or full" ;;
esac
GEN="--seed 1 $CAP $GEN"
case $SET in traces|narrow) SIGNAL=traces; COUNT=spans ;; logs) SIGNAL=logs; COUNT=logs ;; metrics) SIGNAL=metrics; COUNT=points ;; esac

command -v docker >/dev/null || die "docker is required"
command -v go >/dev/null || die "go is required"
[ "$SIZE" = small ] || [ -z "$(git -C "$ROOT" status --porcelain -- crates Cargo.toml Cargo.lock Dockerfile)" ] ||
  die "crates, Cargo.toml, Cargo.lock or Dockerfile have uncommitted changes: a full run measures a commit"
others() { docker ps --format '{{.Names}}' | grep -vc '^nwdb-xg-' || true; }
[ "$(others)" = 0 ] || [ "${ALLOW_OTHERS:-0}" = 1 ] || die "$(others) other containers are running"
[ -z "$(docker ps -q --filter name=nwdb-xg-)" ] || die "an nwdb-xg- container is running: one store at a time"
OUT=$RESULTS/run$REP/$STORE/$SET/$RUN
rm -rf "$OUT"; mkdir -p "$OUT"

BIN=$(mktemp -d /tmp/nwdb-xg-bin.XXXXXX)
STEP="preparation"
keep_log() { docker logs "$DB" >> "$BIN/store.log" 2>&1 || true; }
cleanup() {
  status=$?
  trap - EXIT
  if [ "$status" != 0 ]; then echo "$STEP (exit $status)" > "$OUT/FAILED"; keep_log; fi
  # the store's whole log, and on their own the lines that report a fault
  if [ -s "$BIN/store.log" ]; then
    grep -iE '(^|[^a-z])(error|panic)' "$BIN/store.log" | cut -c1-1000 > "$OUT/store-error-lines.txt" || true
    gzip -9 -c "$BIN/store.log" > "$OUT/store.log.gz"
  fi
  if [ "${KEEP:-0}" != 1 ]; then
    docker rm -f -v "$SINK" "$HELPER" "$DB" >/dev/null 2>&1 || true
    docker volume rm "$VOL" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\texit %s\n' "$STARTED" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "run$REP" "$STORE" "$SET" "$RUN" "$status" >> "$RESULTS/order.tsv"
  rm -rf "$BIN"
  exit $status
}
STARTED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
trap cleanup EXIT
trap 'exit 130' INT TERM

ARCH=$(docker version --format '{{.Server.Arch}}')
(cd "$HERE/tools" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$BIN/expg" .)
(cd "$ROOT/bench/tracegen" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$BIN/tracegen" .)
if [ "$STORE" = nwdb ]; then
  [ "$SIZE" = small ] && docker image inspect "$NWDB_IMAGE" >/dev/null 2>&1 || docker build -t "$NWDB_IMAGE" "$ROOT"
fi

# one line of the store's cgroup: CPU microseconds, throttled periods and
# microseconds, kills for lack of memory, bytes and requests written, peak memory
cat > "$BIN/stat.awk" <<'AWK'
FILENAME ~ /cpu.stat$/ && $1 == "usage_usec" { u = $2 }
FILENAME ~ /cpu.stat$/ && $1 == "nr_throttled" { n = $2 }
FILENAME ~ /cpu.stat$/ && $1 == "throttled_usec" { t = $2 }
FILENAME ~ /memory.events$/ && $1 == "oom_kill" { o = $2 }
FILENAME ~ /io.stat$/ { for (i = 2; i <= NF; i++) { split($i, a, "="); if (a[1] == "wbytes") w += a[2]; if (a[1] == "wios") c += a[2] } }
FILENAME ~ /memory.peak$/ { p = $1 }
END { printf "%.0f %.0f %.0f %.0f %.0f %.0f %.0f\n", u, n, t, o, w, c, p }
AWK
# each second: time, phase, and the process's own memory, file cache and kernel memory
cat > "$BIN/sample.sh" <<'SH'
while sleep 1; do
  read -r cg < /tmp/cg; read -r phase < /tmp/phase
  awk -v p="$phase" -v t="$(date +%s)" '$1 == "anon" || $1 == "file" || $1 == "kernel" { v[$1] = $2 }
    END { if ("anon" in v) printf "%s\t%s\t%.0f\t%.0f\t%.0f\n", t, p, v["anon"], v["file"], v["kernel"] }' "$cg/memory.stat" 2>/dev/null
done >> /tmp/memory.tsv
SH

docker rm -f -v "$SINK" "$DB" "$HELPER" >/dev/null 2>&1 || true
docker volume rm "$VOL" >/dev/null 2>&1 || true
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
docker volume create "$VOL" >/dev/null
docker volume create "$DATA" >/dev/null
[ -d "$CORPUS_DIR" ] || die "no text corpus in the directory of CORPUS_DIR (see bench/corpusprep/README.md)"
# The helper is not limited: it generates, loads, asks and reads the cgroups.
docker run -d --name "$HELPER" --network "$NET" --cgroupns=host -v /sys/fs/cgroup:/cg:ro \
  -v "$BIN":/xg:ro -v "$DATA":/data -v "$CORPUS_DIR":/corpus:ro -v "$VOL":/store:ro "$HELPER_IMAGE" sleep 86400 >/dev/null
h() { docker exec "$HELPER" "$@"; }
hsh() { docker exec "$HELPER" sh -c "$1"; }
now() { h cut -d' ' -f1 /proc/uptime; }                          # seconds, to a hundredth
minus() { awk "BEGIN { printf \"%.2f\", $1 - $2 }"; }

# ---- data, generated once for these flags and this generator ----
STEP="generating the data"
D=/data/$SIZE/$SET
MADE="$GEN; generator $(cat "$ROOT"/bench/tracegen/*.go | cksum)"
if [ "$(hsh "cat $D.done 2>/dev/null")" != "$MADE" ]; then
  echo "== generate $SET ($SIZE): $GEN" >&2
  case $SET in
    logs) FILES="--out-file /dev/null --logs-out-file $D.bin" ;;
    metrics) FILES="--out-file /dev/null --metrics-out-file $D.bin" ;;
    *) FILES="--out-file $D.bin" ;;
  esac
  hsh "mkdir -p /data/$SIZE && rm -f $D.* && /xg/tracegen --corpus /corpus $GEN $FILES > $D.json && cksum < $D.bin > $D.bin.cksum"
  hsh "echo '$MADE' > $D.done"
fi
if [ "$(hsh "cat $D.ref.tool 2>/dev/null")" != "$(cksum < "$HERE/tools/ref.go")" ]; then
  echo "== expected answers from the request file" >&2
  hsh "/xg/expg ref -set $SET -file $D.bin > $D.ref.json"
  hsh "echo '$(cksum < "$HERE/tools/ref.go")' > $D.ref.tool"
fi
# kept once for all runs of the set, which name it by its checksum
EXPECTED_SHA=$(hsh "sha256sum < $D.ref.json | cut -d' ' -f1")
mkdir -p "$RESULTS/expected"
h cat "$D.ref.json" | gzip -n -9 > "$RESULTS/expected/$SET.json.gz"
docker cp "$HELPER:$D.json" "$OUT/generator-summary.json" 2>/dev/null

# ---- the client alone: the same replay into a sink that answers at once ----
STEP="replay into the sink"
[ "$STORE" = greptimedb ] && TRANSPORT=http || TRANSPORT=grpc
ALONE=$D.sink-$TRANSPORT-$INFLIGHT.json
if ! h test -s "$ALONE"; then
  docker run -d --name "$SINK" --network "$NET" -v "$BIN":/xg:ro "$HELPER_IMAGE" /xg/expg sink >/dev/null
  until hsh "nc -z $SINK 4317"; do sleep 0.2; done
  [ $TRANSPORT = http ] && TO="-http http://$SINK:4317/v1/$SIGNAL" || TO="-grpc $SINK:4317"
  hsh "/xg/expg replay -file $D.bin -signal $SIGNAL -inflight $INFLIGHT $TO > /tmp/sink.json && mv /tmp/sink.json $ALONE"
  docker rm -f -v "$SINK" >/dev/null
fi
docker cp "$HELPER:$ALONE" "$OUT/sink-replay.json" 2>/dev/null

# ---- the store ----
LIMITS="--cpus 2 --memory 4g --memory-swap 4g"
OO_USER=root@example.com
OO_PASSWORD="Xg-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')-9a!"   # local, thrown away with the volume
case $STORE in
  nwdb) HEALTH=http://$DB:4320/healthz; HTTP=http://$DB:4320; PG=$DB:4322; IMAGE=$NWDB_IMAGE ;;
  greptimedb) HEALTH=http://$DB:4000/health; HTTP=http://$DB:4000; PG=$DB:4003; IMAGE=$GREPTIME_IMAGE ;;
  openobserve) HEALTH=http://$DB:5080/healthz; HTTP=http://$DB:5080; PG=; IMAGE=$OPENOBSERVE_IMAGE ;;
esac
# the settings of the kind of run, for every start of the store
SETTINGS=
case $STORE/$RUN in
  greptimedb/sync) SETTINGS="-e GREPTIMEDB_STANDALONE__WAL__SYNC_WRITE=true" ;;
  openobserve/sync) SETTINGS="-e ZO_WAL_FSYNC_DISABLED=false" ;;
  openobserve/indexed) SETTINGS="-e ZO_FEATURE_FULLTEXT_EXTRA_FIELDS=gen_ai_input_messages,gen_ai_output_messages,gen_ai_system_instructions,gen_ai_tool_definitions,gen_ai_tool_call_arguments,gen_ai_tool_call_result" ;;
esac

# start_store NAME [-e SETTING=VALUE ...]: a new container on the store's volume.
# Its CPU until it is ready goes into a line of its own.
start_store() {
  phase=start-$1; shift
  A=$(now)
  case $STORE in
    nwdb) docker run -d --name "$DB" --network "$NET" $LIMITS -v "$VOL":/var/lib/nightswatchdb \
        -e NWDB_API_ALLOWED_HOSTS="$DB" -e NWDB_NO_AUTH=1 $SETTINGS "$@" "$IMAGE" >/dev/null ;;
    greptimedb) docker run -d --name "$DB" --network "$NET" $LIMITS -v "$VOL":/greptimedb_data \
        -e GREPTIMEDB_STANDALONE__ENABLE_TELEMETRY=false $SETTINGS "$@" "$IMAGE" standalone start \
        --http-addr 0.0.0.0:4000 --grpc-bind-addr 0.0.0.0:4001 --mysql-addr 0.0.0.0:4002 --postgres-addr 0.0.0.0:4003 >/dev/null ;;
    openobserve) docker run -d --name "$DB" --network "$NET" $LIMITS -v "$VOL":/data \
        -e ZO_DATA_DIR=/data -e ZO_ROOT_USER_EMAIL="$OO_USER" -e ZO_ROOT_USER_PASSWORD="$OO_PASSWORD" \
        -e ZO_INGEST_ALLOWED_UPTO=87600 -e ZO_TELEMETRY=false $SETTINGS "$@" "$IMAGE" >/dev/null ;;
  esac
  i=0; until hsh "wget -q -O /dev/null $HEALTH" 2>/dev/null; do i=$((i + 1)); [ $i -lt 3000 ] || die "$STORE did not become ready"; sleep 0.1; done
  CG=$(hsh "find /cg -type d -name '*$(docker inspect -f '{{.Id}}' "$DB")*' | head -n 1")
  [ -n "$CG" ] || die "no cgroup found for the store"
  LAST="0 0 0 0 0 0 0"
  end_phase
  # the settings it was started with, but not the password; and what it says itself
  { echo "== $phase"; docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}{{json .Config.Cmd}}' "$DB" | grep -E '^(NWDB|GREPTIMEDB|ZO)_|^\[' | grep -v PASSWORD; } >> "$OUT/settings.txt"
  if [ "$STORE" = greptimedb ]; then hsh "wget -q -O - $HTTP/config" > "$OUT/config-as-run.toml"; fi
}
stop_store() { docker stop -t 180 "$DB" >/dev/null; keep_log; docker rm -v "$DB" >/dev/null; }

# A phase runs from the end of the one before it. begin_phase names it for the
# memory samples, end_phase writes its line.
begin_phase() { phase=$1; A=$(now); hsh "echo '$CG' > /tmp/cg; echo '$phase' > /tmp/phase"; }
end_phase() {
  B=$(now); NEW=$(h awk -f /xg/stat.awk "$CG/cpu.stat" "$CG/memory.events" "$CG/io.stat" "$CG/memory.peak")
  echo "$LAST $NEW" | awk -v p="$phase" -v a="$A" -v b="$B" -v o="$(others)" -v l="$(sysctl -n vm.loadavg 2>/dev/null || cat /proc/loadavg)" '{
    printf "{\"phase\":\"%s\",\"wall_s\":%.2f,\"cpu_us\":%.0f,\"nr_throttled\":%d,\"throttled_us\":%.0f,\"oom_kill\":%d,\"written_bytes\":%.0f,\"write_requests\":%.0f,\"cgroup_peak_so_far\":%.0f,\"other_containers\":%d,\"host_load\":\"%s\"}\n",
      p, b - a, $8 - $1, $9 - $2, $10 - $3, $11 - $4, $12 - $5, $13 - $6, $14, o, l }' >> "$OUT/phases.jsonl"
  LAST=$NEW
}
wait_for() { # SECONDS COMMAND...: until the command succeeds
  limit=$1; shift; w=$(date +%s)
  until "$@"; do [ $(($(date +%s) - w)) -le "$limit" ] || return 1; sleep 2; done
}
cpu_us() { hsh "awk '\$1 == \"usage_usec\" { print \$2 }' $CG/cpu.stat"; }
# What a store does by itself after a start must not run into what is timed.
# OpenObserve says that it is ready while it still downloads its address databases (on
# an empty volume) or loads them; a line of its log tells when that is over. The CPU
# for such work goes into a line of its own.
start_work() {
  begin_phase "start-work-$1"
  wait_for 600 start_work_over || die "$STORE did not come to rest after its start"
  end_phase
}
start_work_over() {
  [ "$STORE" != openobserve ] || docker logs "$DB" 2>&1 | grep -q 'Maxmind client initialized' || return 1
  before=$(cpu_us); sleep 3; [ $(($(cpu_us) - before)) -lt 150000 ]
}
expg_query() { docker exec -e OO_USER="$OO_USER" -e OO_PASSWORD="$OO_PASSWORD" "$HELPER" /xg/expg query -store "$STORE" -run "$RUN" -ref "$D.ref.json" -http "$HTTP" -pg "$PG" "$@"; }
psql_() { h psql -h "$DB" -p "${PG#*:}" -d public "$@"; }

STEP="starting the store"
# OpenObserve's hourly merge walks once over the hours of a stream; it waits here
# until the files of the load are in storage (see SPEC.md, "Done loading").
HOLD=; [ "$STORE" != openobserve ] || HOLD="-e ZO_COMPACT_INTERVAL=86400"
start_store load $HOLD; start_work load
{ echo "run $STARTED store=$STORE set=$SET run=$RUN size=$SIZE inflight=$INFLIGHT n=$N quiet=$QUIET"
  echo "generator flags: $GEN"; echo "image: $IMAGE $(docker image inspect -f '{{.Id}}' "$IMAGE")"; echo "helper image: $HELPER_IMAGE"
  docker version --format 'docker {{.Server.Version}} {{.Server.Arch}}'; docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes in the VM'
  echo "commit: $(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
  echo "host: $(uname -sm), $(sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize 2>/dev/null | tr '\n' ' ')$(sw_vers -productVersion 2>/dev/null || true)"
  echo "power: $(pmset -g batt 2>/dev/null | sed -n 1p || true)"
  echo "host load at the start: $(uptime | sed 's/.*load/load/')"
  echo "request file: $(h cat "$D.bin.cksum") (cksum, bytes)"
  echo "expected answers: $EXPECTED_SHA (sha256)"; } > "$OUT/versions.txt"

# ---- load: the same requests for every store ----
STEP="load"
echo "== load $SET into $STORE ($RUN)" >&2
AUTH="authorization: Basic $(printf '%s:%s' "$OO_USER" "$OO_PASSWORD" | base64)"
begin_phase load
docker exec -d "$HELPER" sh /xg/sample.sh
sleep 1
set -- -file "$D.bin" -signal "$SIGNAL" -inflight "$INFLIGHT"
case $STORE in
  nwdb) set -- "$@" -grpc "$DB:4317" ;;
  greptimedb) # no OTLP over gRPC: the same requests over OTLP HTTP/protobuf, gzip as for the others
    set -- "$@" -http "$HTTP/v1/otlp/v1/$SIGNAL"
    case $SIGNAL in
      traces) set -- "$@" -H 'X-Greptime-Pipeline-Name: greptime_trace_v1' ;;
      metrics) set -- "$@" -H 'x-greptime-otlp-metric-promote-all-resource-attrs: true' ;;
    esac ;;
  openobserve) set -- "$@" -grpc "$DB:5081" -H "$AUTH" -H 'organization: default'
    [ "$SIGNAL" = metrics ] || set -- "$@" -H 'stream-name: default' ;;
esac
h /xg/expg replay "$@" > "$OUT/replay.json" || { cat "$OUT/replay.json" >&2; die "the load had refused requests"; }

# every request is acknowledged; now the store's own count must be the generator's
EXPECT=$(hsh "sed -n 's/.*\"counts\":{\([^}]*\)}.*/\1/p' $D.ref.json" | tr ',' '\n' | awk -F: -v s="$SET" '
  { gsub(/"/, "", $1) }
  s == "metrics" && ($1 == "number_points" || $1 == "histogram_points") { n += $2 }
  s == "logs" && $1 == "logs" { n = $2 }
  (s == "traces" || s == "narrow") && $1 == "spans" { n = $2 }
  END { print n }')
count() { expg_query -counts 2>>"$OUT/count.stderr" | sed -n "s/.*\"$COUNT\":\([0-9]*\).*/\1/p"; }
wait_count() { # sets POLLS and COUNT_S: how often it asked, and how long it took
  c=$(now); POLLS=0
  while :; do
    got=$(count || true); POLLS=$((POLLS + 1))
    [ "$got" = "$EXPECT" ] && break
    [ -z "$got" ] || [ "$got" -le "$EXPECT" ] || die "the store counts $got $COUNT, the generator sent $EXPECT"
    [ $POLLS -le 900 ] || die "the store counts ${got:-nothing} $COUNT after $POLLS polls, the generator sent $EXPECT"
    sleep 1
  done
  COUNT_S=$(minus "$(now)" "$c")
}
wait_count
LOAD_POLLS=$POLLS; LOAD_COUNT_S=$COUNT_S; LOADED=$(date +%s)
end_phase
echo "$COUNT: $got of $EXPECT" > "$OUT/counts.txt"
load_json() {
  cat > "$OUT/load.json" <<JSON
{"store":"$STORE","set":"$SET","run":"$RUN","size":"$SIZE","n":$N,"inflight":$INFLIGHT,"items":$EXPECT,
 "expected_sha256":"$EXPECTED_SHA","request_file_cksum":"$(h cat "$D.bin.cksum")",
 "load_only":$LOAD_ONLY,"count_polls":$LOAD_POLLS,"count_s":$LOAD_COUNT_S,
 "restart_ready_s":${READY_S:-null},"restart_count_s":${RESTART_COUNT_S:-null},"restart_count_polls":${RESTART_POLLS:-null},
 "note":"${NOTE:-}"}
JSON
  docker cp "$HELPER:/tmp/memory.tsv" "$OUT/memory.tsv" 2>/dev/null || true
}
if [ "$LOAD_ONLY" = 1 ]; then
  load_json; keep_log
  echo "== done, load only: $OUT" >&2
  exit 0
fi

# ---- settle ----
STEP="settling"
echo "== settle" >&2
begin_phase settle
case $STORE in
  greptimedb)
    greptime_files() { psql_ -c "SELECT t.table_name, s.region_id, s.level, count(*) AS files, sum(s.file_size) AS bytes, sum(s.index_file_size) AS index_bytes, sum(s.num_rows) AS rows FROM information_schema.ssts_manifest s JOIN information_schema.tables t ON s.table_id = t.table_id GROUP BY t.table_name, s.region_id, s.level ORDER BY 1, 2, 3"; }
    greptime_files > "$OUT/files-loaded.txt" 2>&1 || true
    if [ "$SIGNAL" = metrics ]; then echo greptime_physical_table > "$OUT/tables.txt"; else
      psql_ -Atc "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND engine = 'mito'" > "$OUT/tables.txt"
    fi
    if [ "$RUN" = indexed ]; then
      # its documented statement, with its default options, for each message column
      for c in input.messages output.messages system_instructions tool.definitions tool.call.arguments tool.call.result; do
        psql_ -v ON_ERROR_STOP=1 -qc "ALTER TABLE opentelemetry_traces MODIFY COLUMN \"span_attributes.gen_ai.$c\" SET FULLTEXT INDEX" || die "text index on $c"
      done
    fi
    # A memtable is otherwise written out by size or after ten minutes.
    while read -r table; do psql_ -v ON_ERROR_STOP=1 -qc "ADMIN flush_table('$table')" >/dev/null || die "flush of $table"; done < "$OUT/tables.txt"
    if [ "$RUN" = indexed ]; then # the files that the load already wrote
      psql_ -v ON_ERROR_STOP=1 -qc "ADMIN build_index('opentelemetry_traces')" >/dev/null || die "building the text index"
    fi ;;
  openobserve)
    oo_wal() { hsh "cd /store/wal && find files pack -type f 2>/dev/null | wc -l"; }
    oo_wal_empty() { [ "$(oo_wal)" -eq 0 ]; }
    # number and bytes of the files that lie in storage by stream, and of their indexes
    oo_files() { hsh "cd /store/stream && find . -type f -exec stat -c '%s %n' {} + | awk '{ split(\$2, p, \"/\"); k = p[2] \"/\" p[3] \"/\" p[4] \"/\" p[5]; n[k]++; b[k] += \$1 } END { for (k in n) print k \"\t\" n[k] \" files\t\" b[k] \" bytes\" }' | sort"; }
    # what the store's own tables say of the merge: copied out and read here
    cat > "$BIN/merge_state.py" <<'PY'
import sqlite3, sys
db = sqlite3.connect(sys.argv[1] + "/metadata.sqlite")
rows = lambda q: db.execute(q).fetchall()
HOUR = 3600 * 1000000
# The store's own helper streams (type metadata: the times of the traces) begin in the
# hour of the load, so its merge never meets the older hours of their files.
WALKED = "org = 'default' AND stream NOT LIKE 'default/metadata/%'"
last = {s: t - t % HOUR for s, t in rows(f"SELECT stream, max(max_ts) FROM file_list WHERE {WALKED} GROUP BY stream")}
seen, open_, done = {}, 0, 0
for s, t, status in rows(f"SELECT stream, offsets, status FROM file_list_jobs WHERE {WALKED}"):
    if t <= last.get(s, 0):
        seen[s] = max(seen.get(s, 0), t)
        open_, done = open_ + (status != 2), done + (status == 2)
behind = sum(seen.get(s, 0) < t for s, t in last.items())
many = len(rows(f"SELECT 1 FROM file_list WHERE {WALKED} GROUP BY stream, date HAVING count(*) > 1"))
waiting = rows("SELECT count(*) FROM file_list_deleted WHERE org = 'default'")[0][0]
print("streams %d, not walked to their last hour %d, merge jobs open %d, done %d, hours with more than one file %d, replaced files waiting for deletion %d"
      % (len(last), behind, open_, done, many, waiting))
if len(sys.argv) > 2:
    # merged files of metrics are named indexed-*: they hold the store's index for them
    for r in rows("SELECT stream, count(*), sum(file LIKE 'indexed-%'), sum(records), sum(original_size), sum(compressed_size), sum(index_size), sum(mindex_size) FROM file_list WHERE org = 'default' GROUP BY stream ORDER BY 1"):
        print("%s\t%d files, %d of them indexed metrics\t%d records\t%d bytes of text\t%d bytes stored\t%d bytes of text index\t%d bytes of metric index" % r)
PY
    merge_state() { rm -rf "$BIN/db"; docker cp "$DB:/data/db" "$BIN/db" >/dev/null 2>&1; python3 -I "$BIN/merge_state.py" "$BIN/db" "$@" 2>/dev/null || echo unknown; }
    merged() { case $(merge_state) in "streams "[1-9]*"last hour 0, merge jobs open 0,"*"waiting for deletion 0") return 0 ;; esac; return 1; }
    # The memtables become files under wal/ (its own flush request; a memtable is
    # otherwise written by size or after ten minutes).
    { echo "files under wal/ after the load: $(oo_wal)"
      echo "flush request: $(expg_query -ask "PUT /node/flush")"
      sleep 5
      echo "files under wal/ after the flush request: $(oo_wal)"; } > "$OUT/merge.txt" 2>&1
    end_phase
    # Those files go to storage at once and not when they are ten minutes old; the
    # merge still waits.
    stop_store; start_store move $HOLD -e ZO_MAX_FILE_RETENTION_TIME=10; begin_phase move
    wait_for 3600 oo_wal_empty || die "files stay under wal/"
    { echo "== all files in storage, before any merge"; merge_state files; } >> "$OUT/merge.txt"
    end_phase
    # The hourly merge, with short pauses between the hours, and replaced files
    # deleted after one minute and not two hours. It begins at the first data of a
    # stream, but for a metric that is a plain number at the hour in which the store
    # first saw it. Those older hours are left to its job for late data, which starts
    # when the hour of the load is over (the store is off until then), and which here
    # looks back at every hour and not only at 7 days and hours of 10 files.
    stop_store; LATE=
    if [ "$SIGNAL" = metrics ]; then
      LATE="-e ZO_MAX_FILE_RETENTION_TIME=10 -e ZO_COMPACT_OLD_DATA_INTERVAL=120 -e ZO_COMPACT_OLD_DATA_MAX_DAYS=3650 -e ZO_COMPACT_OLD_DATA_MIN_FILES=1"
      echo "== wait until the hour of the load is over" >&2
      while [ "$(date +%s)" -lt $((LOADED - LOADED % 3600 + 3600 + 35)) ]; do sleep 5; done
    fi
    start_store merge -e ZO_COMPACT_INTERVAL=2 -e ZO_COMPACT_DELETE_FILES_DELAY_MINUTES=1 $LATE; begin_phase merge
    wait_for 3600 merged || NOTE="OpenObserve had not merged its files within an hour: measured unmerged"
    { echo "== after the merge"; merge_state files; } >> "$OUT/merge.txt"
    end_phase
    # All that is left to it is to walk over the empty hours from the data to the
    # present, which fresh data does not have, and to note each of them. That is held
    # while the harness waits for quiet and measures the disk.
    stop_store; start_store rest $HOLD; begin_phase rest ;;
esac
# the store's own condition
settled() {
  case $STORE in
    nwdb) hsh "wget -q -O - $HTTP/api/v1/stats" > "$OUT/stats.json"
      for want in '"merging":false' '"windows_with_many_parts":0[,}]' '"buffered_bytes":0[,}]' '"logs_buffered":0[,}]' '"metrics_buffered":0[,}]'; do
        grep -q "$want" "$OUT/stats.json" || return 1
      done ;;
    greptimedb) hsh "wget -q -O - $HTTP/metrics" | awk '$1 == "greptime_mito_inflight_compaction_count" { exit $2 != 0 }' ;;
    openobserve) oo_wal_empty ;;
  esac
}
# and in every store: the data directory unchanged and the CPU idle for a while
last_bytes=; last_cpu=; quiet=0; t=$(date +%s)
while [ $quiet -lt $((QUIET / 5)) ]; do
  sleep 5
  bytes=$(hsh 'du -sk /store 2>/dev/null | cut -f1'); cpu=$(cpu_us)
  if settled && [ "$bytes" = "$last_bytes" ] && [ $((cpu - ${last_cpu:-0})) -lt 250000 ]; then quiet=$((quiet + 1)); else quiet=0; fi
  last_bytes=$bytes; last_cpu=$cpu
  [ $(($(date +%s) - t)) -le 3600 ] || die "$STORE did not settle within an hour"
done
end_phase

# ---- the state that is measured ----
STEP="measuring the disk"
# bytes on disk (allocated, KiB), by directory to two levels
disk() { hsh 'cd /store && du -k -d 2 . 2>/dev/null | sort -k2'; }
disk > "$OUT/disk.tsv"
case $STORE in
  greptimedb)
    greptime_files > "$OUT/files-settled.txt" 2>&1 || true
    hsh "wget -q -O - $HTTP/metrics" | grep -E '^greptime_mito_(compaction|inflight_compaction|flush)|^raft_engine_(sync|write)' | grep -v '_bucket{' > "$OUT/store-counters.txt" || true
    [ "$SIGNAL" = metrics ] || while read -r table; do psql_ -c "SHOW INDEX FROM $table"; done < "$OUT/tables.txt" > "$OUT/indexes.txt" 2>&1 || true
    psql_ -c "SELECT t.table_name, i.index_type, i.target_json, count(*) AS files, sum(i.blob_size) AS bytes FROM information_schema.ssts_index_meta i JOIN information_schema.tables t ON i.table_id = t.table_id GROUP BY t.table_name, i.index_type, i.target_json ORDER BY 1, 2, 3" >> "$OUT/indexes.txt" 2>&1 || true ;;
  openobserve)
    { echo "== when the disk was measured"; merge_state files; echo "files under wal/: $(oo_wal)"
      echo "files on the disk:"; oo_files; } >> "$OUT/merge.txt"
    # columns, full-text fields, files and sizes of every stream, as the store tells them
    expg_query -ask "GET /api/default/streams?type=$SIGNAL&fetchSchema=true" > "$OUT/streams.json" || true ;;
esac

# ---- restart, then the queries ----
STEP="restart"
echo "== restart and query" >&2
stop_store; start_store query
READY_S=$(minus "$B" "$A")
begin_phase restart-count
wait_count
RESTART_POLLS=$POLLS; RESTART_COUNT_S=$COUNT_S
end_phase
start_work query
STEP="queries"
begin_phase query
status=0
expg_query -n "$N" -out /tmp > "$OUT/queries.jsonl" 2> "$OUT/queries.stderr" || status=$?
end_phase
for f in queries.txt replies.jsonl plans.txt; do docker cp "$HELPER:/tmp/$f" "$OUT/$f" 2>/dev/null || true; done
gzip -9 -f "$OUT/replies.jsonl" "$OUT/plans.txt"
cat "$OUT/queries.stderr" >&2
keep_log
load_json
echo "host load at the end: $(uptime | sed 's/.*load/load/')" >> "$OUT/versions.txt"
if [ "$LATER" != 0 ]; then
  echo "== the disk again after $LATER s" >&2
  sleep "$LATER"; disk > "$OUT/disk-later.tsv"
fi
[ "$status" = 0 ] || die "a query failed or gave a different answer: queries.stderr of the run"
echo "== done: $OUT" >&2
