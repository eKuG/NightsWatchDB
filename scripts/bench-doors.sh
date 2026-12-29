#!/bin/sh
# Measures what the server pays to receive the same data through the OTLP door
# and through the OpenTelemetry Arrow door. One dataset, N runs per door, doors
# alternating (otlp first, then arrow first, ...). Every run is a fresh server
# in a container, one Collector in front of it with one exporter, and the
# generator feeding the Collector over OTLP. Writes one .json and one .md.
# Everything it creates (containers, networks, volumes, all named nwdb-bd-*) is
# removed on exit; the images stay. See scripts/README.md.
set -eu

usage() {
  cat <<'EOF'
usage: scripts/bench-doors.sh --dataset d1|d2|l1|m1|smoke [--runs N] [--rate N]
                              [--doors otlp,arrow] [--otlp-compression gzip|zstd]
                              [--batch N] [--out DIR]
EOF
}

DATASET=
RUNS=3
RATE=0
DOORS=otlp,arrow
OTLP_COMPRESSION=gzip
BATCH=
OUT=
while [ $# -gt 0 ]; do
  case $1 in
    --dataset) DATASET=${2:?}; shift 2 ;;
    --runs) RUNS=${2:?}; shift 2 ;;
    --rate) RATE=${2:?}; shift 2 ;;
    --doors) DOORS=${2:?}; shift 2 ;;
    --otlp-compression) OTLP_COMPRESSION=${2:?}; shift 2 ;;
    --batch) BATCH=${2:?}; shift 2 ;;
    --out) OUT=${2:?}; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

# The datasets are those of scripts/bench.sh, profile small.
LOGS_FLAGS= METRICS_FLAGS= NEEDS_CORPUS=0
case $DATASET in
  d1) GEN_FLAGS="--bytes 8GB --seed 1"; NEEDS_CORPUS=1; : "${BATCH:=32}" ;;
  d2) GEN_FLAGS="--no-content --spans 10000000 --seed 1"; NEEDS_CORPUS=1 ;;
  smoke) GEN_FLAGS="--no-content --spans 30000 --seed 1" ;;
  l1) GEN_FLAGS="--no-content --spans 30000 --seed 1 --window 24h --logs-per-span 2 --service-logs 5000000" ;;
  m1) GEN_FLAGS="--no-content --traces 20000 --seed 1 --window 24h --metrics --metrics-interval 60s --metrics-temporality cumulative --host-metrics 200" ;;
  *) usage >&2; exit 2 ;;
esac
BATCH=${BATCH:-512}
case $OTLP_COMPRESSION in gzip|zstd) ;; *) usage >&2; exit 2 ;; esac
case $RUNS in ''|*[!0-9]*) usage >&2; exit 2 ;; esac
[ "$RATE" = 0 ] || GEN_FLAGS="$GEN_FLAGS --rate $RATE"

ROOT=$(cd "$(dirname "$0")/.." && pwd)
COMMIT=$(git -C "$ROOT" rev-parse --short=10 HEAD 2>/dev/null || echo unknown)
DIRTY=
[ -z "$(git -C "$ROOT" status --porcelain 2>/dev/null)" ] || DIRTY=-dirty
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
[ -n "$OUT" ] || OUT="$ROOT/.data/bench-doors"
BASE="$STAMP-$COMMIT$DIRTY-$DATASET-small-doors"
[ "$OTLP_COMPRESSION" = gzip ] || BASE="$BASE-otlp-$OTLP_COMPRESSION"

CPUS=2 MEM=4g                     # the small profile of scripts/bench.sh
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
SERVER_IMG=nightswatchdb:bd
GEN_IMG=nwdb-bd-tracegen:bd
TOOLS=alpine:3.24.3
CORPUS_VOL=nwdb-bd-corpus-$$
CORPUS_DIR=${BENCH_CORPUS_DIR:-$ROOT/.data/corpus}
QUIET=${BENCH_COMPACTION_QUIET:-5s}
TIMEOUT=${BD_TIMEOUT:-1800}      # longest wait for the server to store everything

command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }
[ -z "$(docker ps -q --filter name=nwdb-bd- --filter name=nwdb-bench-)" ] ||
  { echo "another nwdb-bd-* or nwdb-bench-* container is running" >&2; exit 1; }

mkdir -p "$OUT"
TMP=$(mktemp -d)
P=            # name prefix of the run in progress
cleanup() {
  [ -z "$P" ] || { docker rm -f "$P-server" "$P-coll" "$P-gen" >/dev/null 2>&1 || true
    docker network rm "$P-net" >/dev/null 2>&1 || true
    docker volume rm "$P-data" >/dev/null 2>&1 || true; }
  docker volume rm "$CORPUS_VOL" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

free_gb() { df -g /System/Volumes/Data 2>/dev/null | awk 'NR == 2 {print $4}'; }
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }

echo "== building images" >&2
docker build -q -t "$SERVER_IMG" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMG" "$ROOT/bench/tracegen" >/dev/null
docker pull -q "$COLLECTOR_IMAGE" >/dev/null

if [ "$NEEDS_CORPUS" = 1 ]; then
  [ -d "$CORPUS_DIR" ] || { echo "dataset $DATASET needs the text corpus in $CORPUS_DIR (see bench/corpusprep)" >&2; exit 1; }
  docker volume create "$CORPUS_VOL" >/dev/null
  # the one read-only host mount, to fill the corpus volume
  docker run --rm -v "$CORPUS_VOL":/corpus -v "$CORPUS_DIR":/src:ro "$TOOLS" sh -c 'cp -a /src/. /corpus/'
fi

# ---- helpers of one run (P is set) -----------------------------------------

cgread() { docker exec "$P-server" cat "/sys/fs/cgroup/$1" 2>/dev/null; }
cpu_usec() { cgread cpu.stat | awk '$1 == "usage_usec" {print $2}'; }
rx_bytes() { docker exec "$P-server" awk '/eth0:/ {sub(/.*:/, ""); print $1}' /proc/net/dev; }
# a Collector counter summed over its labels
cmetric() {
  curl -fsS "http://$CAPI/metrics" 2>/dev/null |
    awk -v n="$1" '$0 ~ "^" n "(_total)?[{ ]" {s += $NF} END {printf "%.0f\n", s + 0}'
}
cmetric_f() {
  curl -fsS "http://$CAPI/metrics" 2>/dev/null |
    awk -v n="$1" '$0 ~ "^" n "(_total)?[{ ]" {s += $NF} END {printf "%.2f\n", s + 0}'
}
stat_field() { curl -fsS "http://$API/api/v1/stats" | grep -o "\"$1\":[0-9]*" | cut -d: -f2; }
server_spans() {
  curl -fsS "http://$API/api/v1/tokens?from=0&to=9000000000000000000&limit=10000" |
    grep -o '"count":[0-9]*' | cut -d: -f2 | awk '{s += $1} END {print s + 0}'
}
# generator summary numbers: top level, or the logs / metrics object
num() { grep "^  \"$2\":" "$1" | head -n 1 | tr -dc '0-9\n'; }
sec() { awk -v s="\"$2\":" -v k="\"$3\":" '
  $1 == s {on = 1; next}
  on && /^  }/ {on = 0}
  on && $1 == k {gsub(/[^0-9]/, "", $2); print $2; exit}' "$1"; }

# the work of one run; a failure ends the subshell with a reason on stderr
run_body() { # DOOR REP
  door=$1 rep=$2
  [ "$(free_gb)" -ge 45 ] || { echo "only $(free_gb) GB free, need 45" >&2; exit 3; }
  docker network create "$P-net" >/dev/null
  docker volume create "$P-data" >/dev/null
  docker run -d --name "$P-server" --network "$P-net" --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" \
    -e NWDB_COMPACTION_QUIET="$QUIET" -e NWDB_API_ALLOWED_HOSTS="$P-server" -e NWDB_NO_AUTH=1 \
    -v "$P-data":/var/lib/nightswatchdb -p 127.0.0.1::4320 "$SERVER_IMG" >/dev/null
  API=$(docker port "$P-server" 4320/tcp | head -n 1)
  i=0
  until curl -fsS "http://$API/healthz" >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -le 120 ] || { echo "the server did not become ready" >&2; exit 1; }
    sleep 0.5
  done
  cfg=collector-otlp.yaml; [ "$door" = otlp ] || cfg=collector-arrow.yaml
  docker run -d --name "$P-coll" --network "$P-net" --cpus 4 --memory 6g -p 127.0.0.1::8888 \
    -e BD_BATCH="$BATCH" -e BD_COMPRESSION="$OTLP_COMPRESSION" -e BD_SERVER="$P-server" \
    -v "$ROOT/scripts/bench-doors/$cfg":/etc/collector.yaml:ro \
    "$COLLECTOR_IMAGE" --config /etc/collector.yaml >/dev/null
  CAPI=$(docker port "$P-coll" 8888/tcp | head -n 1)
  i=0
  until curl -fsS "http://$CAPI/metrics" >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -le 60 ] || { docker logs "$P-coll" 2>&1 | tail -n 20 >&2; echo "the Collector did not become ready" >&2; exit 1; }
    sleep 0.5
  done
  sleep 3
  { echo "--- $door run $rep, docker stats before the load"; docker stats --no-stream --format '{{.Name}} cpu {{.CPUPerc}} mem {{.MemUsage}}'; } >> "$OUT/$BASE-machine.txt"

  CPU0=$(cpu_usec); RX0=$(rx_bytes); CC0=$(cmetric_f otelcol_process_cpu_seconds)
  T0=$(now)
  if [ "$NEEDS_CORPUS" = 1 ]; then
    # shellcheck disable=SC2086
    docker run --rm --name "$P-gen" --network "$P-net" -v "$CORPUS_VOL":/corpus:ro "$GEN_IMG" \
      --corpus /corpus --otlp-endpoint "$P-coll:4317" --compression none $GEN_FLAGS > "$TMP/gen.json" 2> "$TMP/gen.err" ||
      { tail -n 5 "$TMP/gen.err" >&2; echo "the generator failed" >&2; exit 1; }
  else
    # shellcheck disable=SC2086
    docker run --rm --name "$P-gen" --network "$P-net" --entrypoint sh "$GEN_IMG" -c '
      mkdir /tmp/corpus && base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
      exec tracegen --corpus /tmp/corpus --otlp-endpoint "$0:4317" --compression none "$@"
    ' "$P-coll" $GEN_FLAGS > "$TMP/gen.json" 2> "$TMP/gen.err" ||
      { tail -n 5 "$TMP/gen.err" >&2; echo "the generator failed" >&2; exit 1; }
  fi
  T1=$(now)
  SPANS=$(num "$TMP/gen.json" spans)
  LOGS=$(sec "$TMP/gen.json" logs records); LOGS=${LOGS:-0}
  LOGS_REJ=$(sec "$TMP/gen.json" logs rejected); LOGS_REJ=${LOGS_REJ:-0}
  PN=$(sec "$TMP/gen.json" metrics number); PH=$(sec "$TMP/gen.json" metrics histogram)
  PE=$(sec "$TMP/gen.json" metrics exponential_histogram); PR=$(sec "$TMP/gen.json" metrics rejected)
  POINTS=$(( ${PN:-0} + ${PH:-0} + ${PE:-0} )); PR=${PR:-0}
  LOGS_KEPT=$((LOGS - LOGS_REJ)); POINTS_KEPT=$((POINTS - PR))
  ITEMS=$((SPANS + LOGS_KEPT + POINTS_KEPT))
  [ "$ITEMS" -gt 0 ] || { echo "the generator sent nothing" >&2; exit 1; }

  # wait until the server holds everything; fail after TIMEOUT seconds, or 180
  # seconds without a change in what it holds
  tw=$(now); last=-1; lastchange=$tw
  while :; do
    got=$(( $(server_spans) + $(stat_field log_rows) + $(stat_field logs_buffered) + $(stat_field metric_points) + $(stat_field metrics_buffered) ))
    q=$(cmetric otelcol_exporter_queue_size)
    [ "$got" != "$ITEMS" ] || [ "$q" != 0 ] || break
    t=$(now)
    [ "$got" = "$last" ] || { last=$got; lastchange=$t; }
    awk -v a="$t" -v b="$tw" -v lim="$TIMEOUT" 'BEGIN {exit !(a - b > lim)}' && { echo "not stored within $TIMEOUT s: $got of $ITEMS" >&2; exit 1; }
    awk -v a="$t" -v b="$lastchange" 'BEGIN {exit !(a - b > 180)}' && { echo "no progress for 180 s: $got of $ITEMS" >&2; exit 1; }
    sleep 0.5
  done
  T2=$(now)
  CPU1=$(cpu_usec); RX1=$(rx_bytes); CC1=$(cmetric_f otelcol_process_cpu_seconds)
  PEAK=$(cgread memory.peak)
  SENT_WIRE=$(cmetric otelcol_exporter_sent_wire)
  F=$(( $(cmetric otelcol_exporter_send_failed_spans) + $(cmetric otelcol_exporter_send_failed_log_records) + $(cmetric otelcol_exporter_send_failed_metric_points) ))
  RETRIES=$(docker logs "$P-coll" 2>&1 | grep -c 'Will retry' || true)
  [ "$RETRIES" = 0 ] || { echo "--- $door run $rep, first retry lines of the Collector"; docker logs "$P-coll" 2>&1 | grep 'Will retry' | head -n 3 | sed 's/{"resource[^}]*}//' | cut -c1-600; } >> "$OUT/$BASE-machine.txt"

  # compaction runs on its own, as in production; wait for it as bench.sh does
  # and record what it cost
  ts=$(now); ok=0
  while :; do
    st=$(curl -fsS "http://$API/api/v1/stats")
    if echo "$st" | grep -q '"merging":false' && echo "$st" | grep -q '"windows_with_many_parts":0[,}]' &&
      echo "$st" | grep -q '"buffered_bytes":0[,}]' && echo "$st" | grep -q '"logs_buffered":0[,}]' &&
      echo "$st" | grep -q '"metrics_buffered":0[,}]'; then
      ok=$((ok + 1)); [ "$ok" -lt 2 ] || break
    else ok=0; fi
    awk -v a="$(now)" -v b="$ts" 'BEGIN {exit !(a - b > 900)}' && { echo "compaction did not settle in 900 s" >&2; exit 1; }
    sleep 0.5
  done
  CPU2=$(cpu_usec); PEAK2=$(cgread memory.peak)
  STATS=$(curl -fsS "http://$API/api/v1/stats")
  DUP=$(echo "$STATS" | grep -o '"duplicate_spans_dropped":[0-9]*' | cut -d: -f2); DUP=${DUP:-0}
  LASTERR=$(echo "$STATS" | grep -o '"last_error":[^,}]*' | cut -d: -f2-)
  ARROW=$(echo "$STATS" | grep -o '"arrow_[a-z_]*":[0-9]*' | tr -d '"' | paste -sd' ' -)
  VOL=$(docker run --rm -v "$P-data":/data:ro "$TOOLS" du -sb /data | cut -f1)

  status=ok
  [ "$F" = 0 ] || status="failed_items=$F"
  [ "$RETRIES" = 0 ] || status="$status retries=$RETRIES"
  [ "$DUP" = 0 ] || status="$status duplicates_dropped=$DUP"
  case $LASTERR in ''|null) ;; *) status="$status last_error=$LASTERR" ;; esac
  [ "$status" = ok ] || echo "run $door $rep: $status" >&2
  r() { awk -v a="$1" -v b="$2" -v d="$3" 'BEGIN {printf "%.2f", (a - b) / d}'; }
  SCPU=$(r "$CPU1" "$CPU0" 1000000); SETTLE=$(r "$CPU2" "$CPU1" 1000000)
  CCPU=$(awk -v a="$CC1" -v b="$CC0" 'BEGIN {printf "%.2f", a - b}')
  LOAD_S=$(awk -v a="$T1" -v b="$T0" 'BEGIN {printf "%.1f", a - b}')
  DRAIN_S=$(awk -v a="$T2" -v b="$T1" 'BEGIN {printf "%.1f", a - b}')
  WALL_S=$(awk -v a="$T2" -v b="$T0" 'BEGIN {printf "%.1f", a - b}')
  WIRE=$((RX1 - RX0))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$door" "$rep" "$ITEMS" "$WIRE" "$SCPU" "$PEAK" "$CCPU" "$WALL_S" "$status" "$SETTLE" "$LOAD_S" "$DRAIN_S" >> "$TMP/runs.tsv"
  printf '{"door":"%s","run":%s,"status":"%s","items":%s,"spans":%s,"log_records":%s,"metric_points":%s,"wire_bytes_rx_server":%s,"collector_exporter_sent_wire":%s,"server_cpu_s":%s,"server_settle_cpu_s":%s,"server_peak_memory_bytes_at_stored":%s,"server_peak_memory_bytes_after_settle":%s,"collector_cpu_s":%s,"load_s":%s,"drain_s":%s,"wall_s":%s,"collector_failed_items":%s,"collector_retries":%s,"duplicate_spans_dropped":%s,"volume_bytes":%s,"arrow_counters":"%s"}\n' \
    "$door" "$rep" "$status" "$ITEMS" "$SPANS" "$LOGS_KEPT" "$POINTS_KEPT" "$WIRE" "$SENT_WIRE" "$SCPU" "$SETTLE" "$PEAK" "$PEAK2" "$CCPU" "$LOAD_S" "$DRAIN_S" "$WALL_S" "$F" "$RETRIES" "$DUP" "$VOL" "$ARROW" >> "$TMP/runs.jsonl"
  cp "$TMP/gen.json" "$TMP/gen-keep.json"
}

# ---- the runs --------------------------------------------------------------

: > "$TMP/runs.tsv"; : > "$TMP/runs.jsonl"
d1=${DOORS%%,*}; d2=${DOORS#*,}
[ "$d1" != "$d2" ] || d2=
rep=1
while [ "$rep" -le "$RUNS" ]; do
  # odd runs: first door first; even runs: the other way round
  if [ $((rep % 2)) = 1 ] || [ -z "$d2" ]; then order="$d1 $d2"; else order="$d2 $d1"; fi
  for door in $order; do
    P=nwdb-bd-$$-$door-$rep
    echo "== $DATASET: $door run $rep of $RUNS ($(date +%T), $(free_gb) GB free)" >&2
    set +e
    ( run_body "$door" "$rep" )
    rc=$?
    set -e
    if [ "$rc" != 0 ]; then
      echo "RUN FAILED: $door $rep" >&2
      printf '%s\t%s\t0\t0\t0\t0\t0\t0\tFAILED\t0\t0\t0\n' "$door" "$rep" >> "$TMP/runs.tsv"
    fi
    docker rm -f "$P-server" "$P-coll" "$P-gen" >/dev/null 2>&1 || true
    docker network rm "$P-net" >/dev/null 2>&1 || true
    docker volume rm "$P-data" >/dev/null 2>&1 || true
    P=
    sleep 5
  done
  rep=$((rep + 1))
done

# ---- the report ------------------------------------------------------------

cat "$TMP/runs.tsv" | awk -F'\t' '
function med(a, n,   i, j, t, b) {
  for (i = 1; i <= n; i++) b[i] = a[i]
  for (i = 2; i <= n; i++) { t = b[i]; for (j = i - 1; j >= 1 && b[j] > t; j--) b[j + 1] = b[j]; b[j + 1] = t }
  return n % 2 ? b[(n + 1) / 2] : (b[n / 2] + b[n / 2 + 1]) / 2
}
function mn(a, n,   i, m) { m = a[1]; for (i = 2; i <= n; i++) if (a[i] < m) m = a[i]; return m }
function mx(a, n,   i, m) { m = a[1]; for (i = 2; i <= n; i++) if (a[i] > m) m = a[i]; return m }
BEGIN {split("items wire cpu peak ccpu wall settle load drain", K, " ")}
$9 == "ok" {n[$1]++; c = n[$1]
  V["items", $1, c] = $3; V["wire", $1, c] = $4; V["cpu", $1, c] = $5; V["peak", $1, c] = $6
  V["ccpu", $1, c] = $7; V["wall", $1, c] = $8; V["settle", $1, c] = $10; V["load", $1, c] = $11; V["drain", $1, c] = $12}
$9 != "ok" {bad[$1]++}
END {
  printf "| Measure (median of N ok runs; range) | OTLP | Arrow | Arrow / OTLP |\n|---|---|---|---|\n"
  printf "| Runs used (discarded) | %d (%d) | %d (%d) |  |\n", n["otlp"], bad["otlp"], n["arrow"], bad["arrow"]
  split("items|Items stored|%d|1;wire|Wire bytes to the server|%d|1;cpu|Server CPU s, load|%.2f|1;settle|Server CPU s, settling|%.2f|1;peak|Server peak memory, MiB|%.1f|1048576;ccpu|Collector CPU s|%.2f|1;load|Generator send s|%.1f|1;drain|Drain after the last send s|%.1f|1;wall|Wall s|%.1f|1", L, ";")
  for (l = 1; l <= 9; l++) {
    split(L[l], f, "|"); k = f[1]; label = f[2]; fmt = f[3]; div = f[4]
    for (d = 1; d <= 2; d++) {
      door = d == 1 ? "otlp" : "arrow"
      if (n[door] == 0) { cell[d] = "n/a"; m[d] = 0; continue }
      for (i = 1; i <= n[door]; i++) T[i] = V[k, door, i] / div
      m[d] = med(T, n[door])
      cell[d] = sprintf(fmt " (" fmt " to " fmt ")", m[d], mn(T, n[door]), mx(T, n[door]))
    }
    ratio = (m[1] > 0 && m[2] > 0) ? sprintf("%.2f", m[2] / m[1]) : "n/a"
    printf "| %s | %s | %s | %s |\n", label, cell[1], cell[2], ratio
  }
}' > "$TMP/table.md"

{
  echo "# Doors: $DATASET, profile small, commit $COMMIT${DIRTY:+ (tree had uncommitted changes)}"
  echo
  echo "Collector 0.166.0 in front of one server container ($CPUS CPUs, $MEM), batch processor of $BATCH items, 200 ms; OTLP door compression $OTLP_COMPRESSION; rate flag: ${RATE} (0 is unlimited). Items are spans, log records and metric points the server stored."
  echo
  cat "$TMP/table.md"
  echo
  echo "Runs, one line each (door, run, items, wire bytes, server CPU s, peak memory bytes, Collector CPU s, wall s, status, settle CPU s, send s, drain s):"
  echo
  echo '```'
  cat "$TMP/runs.tsv"
  echo '```'
} > "$OUT/$BASE.md"
{
  printf '{"dataset":"%s","commit":"%s","tree_dirty":%s,"batch":%s,"otlp_compression":"%s","rate":%s,"runs":[\n' "$DATASET" "$COMMIT" "$([ -n "$DIRTY" ] && echo true || echo false)" "$BATCH" "$OTLP_COMPRESSION" "$RATE"
  paste -sd, "$TMP/runs.jsonl" | sed 's/},{/},\n{/g'
  printf '],\n"generator":'
  cat "${TMP}/gen-keep.json" 2>/dev/null || echo null
  printf '}\n'
} > "$OUT/$BASE.json"
cat "$OUT/$BASE.md"
echo "wrote $OUT/$BASE.md and .json"
