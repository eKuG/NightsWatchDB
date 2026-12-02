#!/bin/sh
# Baseline for logs: dataset l1 of scripts/bench.sh converted by a Python loader into an Apache Iceberg table
# (Parquet files, SQLite catalog, local warehouse), then the seven log queries through DuckDB's iceberg extension
# in one long-lived process limited to 2 CPUs and 4 GB.
#
# usage: [SERVICE_LOGS=5000000] [ALLOW_OTHERS=0] [KEEP=0] ./official-l1-iceberg.sh RUN_LABEL
#   RUN_LABEL names the result directory results/RUN_LABEL (for example iceberg-run1, iceberg-run2, iceberg-smoke).
# Needs Docker and python3 (JSON and clock only) on the host. Everything it creates is named nwdb-expd-ice-*;
# containers and volumes are removed on exit, the images stay. All data stays in Docker volumes.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
RUN=${1:?usage: official-l1-iceberg.sh RUN_LABEL}
SERVICE_LOGS=${SERVICE_LOGS:-5000000}
ALLOW_OTHERS=${ALLOW_OTHERS:-0}
KEEP=${KEEP:-0}   # 1: leave the volumes in place at the end (for looking around by hand)
OUT=$HERE/results/$RUN

GEN_IMAGE=nwdb-tracegen:expd
LOADER_IMAGE=nwdb-expd-ice-loader
QUERY_IMAGE=nwdb-expd-ice-query
HELPER_IMAGE=alpine:3.24.3
DATA=nwdb-expd-ice-data     # the generator's output: logs.bin (framed ExportLogsServiceRequest) and spans.bin
WH=nwdb-expd-ice-wh         # the warehouses: /wh/headline and /wh/default, each with its own catalog file
CPUS=2
MEM=4g
GEN_FLAGS="--no-content --spans 30000 --seed 1 --window 24h --logs-per-span 2 --service-logs $SERVICE_LOGS"

die() { echo "error: $*" >&2; exit 1; }
now() { python3 -I -c 'import time; print("%.3f" % time.time())'; }
jget() { python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$1" "$2"; }

cleanup() {
  docker rm -f nwdb-expd-ice-gen nwdb-expd-ice-loader-run nwdb-expd-ice-query-run >/dev/null 2>&1 || true
  docker volume rm "$DATA" "$WH" >/dev/null 2>&1 || true
}
[ "$KEEP" = 1 ] || trap cleanup EXIT
trap 'exit 130' INT TERM

command -v docker >/dev/null || die "docker is required"
command -v python3 >/dev/null || die "python3 is required"
mkdir -p "$OUT"
others=$(docker ps --format '{{.Names}}' | grep -v '^nwdb-expd-' || true)
docker ps > "$OUT/docker-ps-before.txt"
if [ -n "$others" ] && [ "$ALLOW_OTHERS" != 1 ]; then die "other containers are running: $others (stop them, or ALLOW_OTHERS=1 for a smoke run)"; fi
cleanup   # nothing of an earlier run may remain
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -f "$HERE/iceberg-logs/Dockerfile.loader" -t "$LOADER_IMAGE" "$HERE/iceberg-logs" >/dev/null
docker build -q -f "$HERE/iceberg-logs/Dockerfile.query" -t "$QUERY_IMAGE" "$HERE/iceberg-logs" >/dev/null
{ echo "run $RUN $(date -u +%Y-%m-%dT%H:%M:%SZ)"; docker version --format 'docker {{.Server.Version}}';
  docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes in the VM, {{.OSType}}/{{.Architecture}}'; echo "gen flags: $GEN_FLAGS";
  echo "loader image: $(docker image inspect -f '{{.Id}}' "$LOADER_IMAGE")"; echo "query image: $(docker image inspect -f '{{.Id}}' "$QUERY_IMAGE")";
  echo "python base: $(grep '^FROM' "$HERE/iceberg-logs/Dockerfile.loader")"; } > "$OUT/versions.txt"
docker run --rm --entrypoint pip "$LOADER_IMAGE" freeze > "$OUT/pip-freeze-loader.txt"
docker run --rm --entrypoint pip "$QUERY_IMAGE" freeze > "$OUT/pip-freeze-query.txt"

echo "== generate: tracegen $GEN_FLAGS (to a volume, nothing is sent)" >&2
docker volume create "$DATA" >/dev/null
docker volume create "$WH" >/dev/null
T0=$(now)
docker run --rm --name nwdb-expd-ice-gen -v "$DATA":/data --entrypoint sh "$GEN_IMAGE" -c '
  mkdir /tmp/corpus && base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
  exec tracegen --corpus /tmp/corpus --out-file /data/spans.bin --logs-out-file /data/logs.bin "$@"
' x $GEN_FLAGS > "$OUT/generator-summary.json" 2> "$OUT/generator.stderr" || die "tracegen failed: $(tail -3 "$OUT/generator.stderr")"
T_GEN=$(now)
RECORDS=$(jget "$OUT/generator-summary.json" 'd["logs"]["records"]')
docker run --rm -v "$DATA":/data:ro "$HELPER_IMAGE" ls -l /data | sed 's/^/  /' > "$OUT/data-files.txt"
if [ "$SERVICE_LOGS" = 5000000 ]; then
  # the values in the server's result file (docs/benchmarks/server/20261202T131827Z-4d067b2d4f-l1-small.md) and RESULTS.md
  python3 -I - "$OUT/generator-summary.json" > "$OUT/params-check.txt" <<'PY'
import json, sys
l = json.load(open(sys.argv[1]))["logs"]
exp = {"records": 5060388, "error_records": 203641, "with_trace_id": 60388, "word": "get", "phrase": "mistral large", "phrase_records": 1722,
       "trace_ids": ["e0cb9be709df61cace697560442c007e", "1f5800d20d55fe7152d4306c634c564f", "09a755120e9baec6d251fdc01c3e12fd", "0205d7fef000c597f4af51be452410f5", "1fb58cfa5f50848ebf37556bf5221c38"],
       "service_sales_copilot": 6640}
got = {"records": l["records"], "error_records": l["error_records"], "with_trace_id": l["with_trace_id"], "word": l["sample_words"][len(l["sample_words"]) // 2]["text"],
       "phrase": l["sample_phrase"]["text"], "phrase_records": l["sample_phrase"]["records"], "trace_ids": [t["trace_id"] for t in l["sample_traces"]],
       "service_sales_copilot": l["by_service"]["sales-copilot"]}
print("parameters equal the server's:", "yes" if exp == got else "NO")
if exp != got:
    print("server:", exp); print("here:  ", got)
PY
  cat "$OUT/params-check.txt" >&2
fi

# one loader run per configuration; the loader's container has no limit (it is ours, like the Collector in the
# ClickHouse baseline); its CPU and peak memory come from its own cgroup, read by load.py
# headline-level1: the headline table with the zstd level left to the library (its default), storage only
for CFG in headline default headline-level1; do
  case "$CFG" in headline-level1) CFGARGS="--config headline --level 0" ;; *) CFGARGS="--config $CFG" ;; esac
  echo "== load ($CFG): decode, convert, append in batches$( [ "$CFG" = headline ] && echo ', compact')" >&2
  mkdir -p "$OUT/$CFG"
  TL0=$(now)
  docker run --rm --name nwdb-expd-ice-loader-run -v "$DATA":/data:ro -v "$WH":/wh -v "$OUT/$CFG":/out \
    "$LOADER_IMAGE" $CFGARGS --logs /data/logs.bin --warehouse "/wh/$CFG" --out /out > "$OUT/$CFG/load.stdout" 2> "$OUT/$CFG/load.stderr" || die "loader ($CFG) failed: $(tail -5 "$OUT/$CFG/load.stderr")"
  TL1=$(now)
  python3 -I -c "print('docker run wall s: %.3f' % ($TL1 - $TL0))" > "$OUT/$CFG/docker-run-wall.txt"
  cat "$OUT/$CFG/load.stdout" >&2
  docker run --rm -v "$WH":/wh:ro "$HELPER_IMAGE" sh -c "cd /wh/$CFG && find . -type f -exec stat -c '%s %n' {} + | sort -k2" > "$OUT/$CFG/files.txt"
done

echo "== queries: DuckDB, $CPUS CPUs, $MEM, 20 warm-up, 200 timed, one at a time" >&2
META=$(cat "$OUT/headline/metadata-location.txt")
docker run --rm --name nwdb-expd-ice-query-run --cpus "$CPUS" --memory "$MEM" --memory-swap "$MEM" \
  -v "$WH":/wh:ro -v "$OUT":/results "$QUERY_IMAGE" --metadata "$META" --summary /results/generator-summary.json --out /results/queries \
  --threads "$CPUS" --memory 4GB --parquet-glob "/wh/headline/wh/logs/otel_logs/data/*/*.parquet" > "$OUT/queries.stdout" 2> "$OUT/queries.stderr" || die "queries failed: $(tail -5 "$OUT/queries.stderr")"
cat "$OUT/queries.stdout" >&2
docker ps > "$OUT/docker-ps-after.txt"
echo "== done: $OUT" >&2
