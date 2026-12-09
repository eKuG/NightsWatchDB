#!/bin/sh
# Sends the same generated data to two servers through one OpenTelemetry
# Collector, door A always OTLP gRPC and door B OTLP or OpenTelemetry Arrow,
# then reads both servers back through SQL and checks that the data is equal.
# Everything it creates (containers, network, volumes, all named nwdb-cmp-*) is
# removed on exit; the images stay. See scripts/README.md.
set -eu

usage() {
  cat <<'EOF'
usage: scripts/compare-doors.sh [--door-b otlp|otelarrow] [--off STEPS] [--plant]

  --door-b   how the Collector sends to server B (default otelarrow)
  --off      comma separated normalisations of the comparison to switch off,
             to see what each one does (names are printed at the end of a run)
  --plant    self-test: pipeline B changes some spans, drops some logs and
             alters a metric unit; the run must then fail with those rows
EOF
}

DOOR=otelarrow
PLANT=0
OFF=
while [ $# -gt 0 ]; do
  case $1 in
    --door-b) DOOR=${2:?}; shift 2 ;;
    --off) OFF=${2:?}; shift 2 ;;
    --plant) PLANT=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
case $DOOR in otlp|otelarrow) ;; *) usage >&2; exit 2 ;; esac

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SERVER_IMAGE=nightswatchdb:cmp
GEN_IMAGE=nwdb-cmp-tracegen:cmp
CMP_IMAGE=nwdb-cmp-compare:cmp
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.166.0
NET=nwdb-cmp-net
A=nwdb-cmp-a
B=nwdb-cmp-b
COLL=nwdb-cmp-collector
TRACES=${CMP_TRACES:-1500}
SERVICE_LOGS=${CMP_SERVICE_LOGS:-20000}
HOSTS=${CMP_METRIC_HOSTS:-4}
OUT=$(mktemp -d)
START=$(date +%s)

cleanup() {
  docker rm -f "$A" "$B" "$COLL" nwdb-cmp-gen nwdb-cmp-compare >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  docker volume rm "$A" "$B" >/dev/null 2>&1 || true
  rm -rf "$OUT"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

df_free=$(df -g /System/Volumes/Data 2>/dev/null | awk 'NR == 2 {print $4}' || true)
if [ -n "$df_free" ] && [ "$df_free" -lt 60 ]; then
  fail "only $df_free GB free, need 60 for the image build"
fi

# start_server NAME: a server on the network with its own volume; sets the
# published HTTP address in the variable API_<name>.
start_server() {
  docker run -d --name "$1" --network "$NET" --cpus 2 --memory 2g \
    -v "$1":/var/lib/nightswatchdb -p 127.0.0.1::4320 "$SERVER_IMAGE" >/dev/null
  addr=$(docker port "$1" 4320/tcp | head -n 1)
  i=0
  until curl -fsS "http://$addr/healthz" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -le 120 ] || fail "server $1 did not become ready"
    sleep 0.5
  done
  echo "$addr"
}

# metric NAME EXPORTER: the sum of a Collector counter over its labels, for one
# exporter (0 when there is none yet).
metric() {
  curl -fsS "http://$COLLECTOR/metrics" 2>/dev/null |
    awk -v n="$1" -v e="exporter=\"$2\"" '$0 ~ "^" n "(_total)?[{ ]" && index($0, e) {s += $NF} END {printf "%d\n", s + 0}'
}

# delivered EXPORTER: spans, log records and metric points the exporter sent.
delivered() {
  echo "$(metric otelcol_exporter_sent_spans "$1") $(metric otelcol_exporter_sent_log_records "$1") $(metric otelcol_exporter_sent_metric_points "$1")"
}

# Prints the Collector's counters and the last exporter error lines.
collector_state() {
  for e in otlp/a "$EXPORTER_B"; do
    echo "exporter $e: sent $(delivered "$e") (spans logs points), failed $(metric otelcol_exporter_send_failed_spans "$e") $(metric otelcol_exporter_send_failed_log_records "$e") $(metric otelcol_exporter_send_failed_metric_points "$e"), queue $(metric otelcol_exporter_queue_size "$e")"
  done
}

collector_errors() {
  docker logs "$COLL" 2>&1 | grep -i 'exporter' | grep -i 'error\|fail\|unimplemented' |
    sed 's/.*"otelcol.component.id"/exporter/' | tail -n 4 | cut -c 1-500
}

# gen SEED EXTRA...: one run of the generator through the Collector; its JSON
# summary is kept in $OUT/gen-SEED.json. The generator needs some text to
# slice; a small one is made inside its container.
gen() {
  seed=$1; shift
  docker run --rm --name nwdb-cmp-gen --network "$NET" --entrypoint sh "$GEN_IMAGE" -c "
    mkdir /tmp/corpus
    base64 /dev/urandom | head -c 400000 > /tmp/corpus/text.txt
    tracegen --corpus /tmp/corpus --seed $seed --window 1h --max-payload-bytes 16KiB \
      --otlp-endpoint $COLL:4317 \"\$@\"" sh "$@" > "$OUT/gen-$seed.json" || fail "the generator failed (seed $seed)"
}

# jnum FILE KEY [SECTION]: a number of the generator summary, from its top
# level or from the logs or metrics object (the layout of scripts/e2e.sh).
jnum() {
  awk -v k="\"$2\":" -v sec="\"${3:-}\":" '
    sec != "\"\":" && $1 == sec {on = 1; next}
    on && /^  }/ {on = 0}
    (sec == "\"\":" ? /^  "/ : on) && $1 == k {gsub(/[^0-9]/, "", $2); print $2; found = 1; exit}
    END {if (!found) print 0}' "$1"
}

echo "== building images"
docker build -q -t "$SERVER_IMAGE" "$ROOT" >/dev/null
docker build -q -t "$GEN_IMAGE" "$ROOT/bench/tracegen" >/dev/null
docker build -q -t "$CMP_IMAGE" "$ROOT/bench/compare" >/dev/null
docker pull -q "$COLLECTOR_IMAGE" >/dev/null

echo "== starting two servers and the Collector (door B: $DOOR$([ "$PLANT" = 1 ] && echo ', planted differences'))"
docker network create "$NET" >/dev/null
docker volume create "$A" >/dev/null
docker volume create "$B" >/dev/null
API_A=$(start_server "$A")
API_B=$(start_server "$B")
if [ "$PLANT" = 1 ]; then
  PT='[transform/plant]'; PL='[filter/plant]'; PM='[transform/plant]'
else
  PT='[]'; PL='[]'; PM='[]'
fi
EXPORTER_B=otlp/b
[ "$DOOR" = otlp ] || EXPORTER_B=otelarrow/b
docker run -d --name "$COLL" --network "$NET" -p 127.0.0.1::8888 \
  -e B_TRACES="$PT" -e B_LOGS="$PL" -e B_METRICS="$PM" \
  -v "$ROOT/scripts/compare-doors/collector-$DOOR.yaml":/etc/collector.yaml:ro \
  "$COLLECTOR_IMAGE" --config /etc/collector.yaml >/dev/null
COLLECTOR=$(docker port "$COLL" 8888/tcp | head -n 1)
i=0
until curl -fsS "http://$COLLECTOR/metrics" >/dev/null 2>&1; do
  i=$((i + 1))
  [ "$i" -le 60 ] || { docker logs "$COLL" 2>&1 | tail -n 20 >&2; fail "the Collector did not become ready"; }
  sleep 0.5
done

# A probe of one trace with logs: if door B does not deliver it, nothing will,
# and the run stops here instead of waiting for a load that cannot arrive.
echo "== probe: one trace through both doors"
gen 99 --traces 1 --logs-per-span 1
i=0
until [ "$(metric otelcol_exporter_sent_spans "$EXPORTER_B")" -gt 0 ]; do
  i=$((i + 1))
  if [ "$i" -gt 20 ]; then
    collector_state >&2
    echo "Collector error lines:" >&2
    collector_errors >&2
    got=$(curl -fsS "http://$API_B/api/v1/tokens?from=0&to=9000000000000000000" | grep -o '"count":[0-9]*' | cut -d: -f2 | awk '{s += $1} END {print s + 0}')
    fail "server B received nothing through $EXPORTER_B within 20 s (its API counts $got spans); server A got $(metric otelcol_exporter_sent_spans otlp/a) spans"
  fi
  sleep 1
done
echo "probe delivered to both doors"

# Two runs with different seeds, so that no trace is sent twice. The first has
# cumulative sums and explicit histograms; the second delta sums and an
# exponential histogram for the duration.
echo "== load: $TRACES traces, logs and metrics, twice"
half=$((TRACES / 2))
gen 1 --traces "$half" --logs-per-span 1 --service-logs "$SERVICE_LOGS" --metrics --metrics-interval 60s --host-metrics "$HOSTS"
gen 2 --traces "$half" --logs-per-span 1 --service-logs "$SERVICE_LOGS" --metrics --metrics-interval 60s --host-metrics "$HOSTS" \
  --metrics-temporality delta --metrics-exp-hist
SPANS=0 LOGS=0 POINTS=0
for s in 99 1 2; do
  [ "$(jnum "$OUT/gen-$s.json" rejected logs)" = 0 ] && [ "$(jnum "$OUT/gen-$s.json" rejected metrics)" = 0 ] ||
    fail "the generator reports rejected records"
  SPANS=$((SPANS + $(jnum "$OUT/gen-$s.json" spans)))
  LOGS=$((LOGS + $(jnum "$OUT/gen-$s.json" records logs)))
  POINTS=$((POINTS + $(jnum "$OUT/gen-$s.json" number metrics) + $(jnum "$OUT/gen-$s.json" histogram metrics) + $(jnum "$OUT/gen-$s.json" exponential_histogram metrics)))
done
echo "generator sent $SPANS spans, $LOGS log records, $POINTS metric points"

echo "== waiting for the Collector to deliver everything"
i=0
last=
stuck=0
while :; do
  da=$(delivered otlp/a); db=$(delivered "$EXPORTER_B")
  q=$(($(metric otelcol_exporter_queue_size otlp/a) + $(metric otelcol_exporter_queue_size "$EXPORTER_B")))
  if [ "$da $db" = "$last" ]; then stuck=$((stuck + 1)); else stuck=0; fi
  last="$da $db"
  if [ "$da" = "$SPANS $LOGS $POINTS" ] && [ "$q" = 0 ]; then
    [ "$db" != "$SPANS $LOGS $POINTS" ] || break
    # with planted drops B delivers less: done when it has not moved for 10 s
    [ "$PLANT" = 1 ] && [ "$stuck" -ge 10 ] && break
  fi
  # no progress on either door for 60 s: stop
  i=$((i + 1))
  if [ "$stuck" -gt 60 ] || [ "$i" -gt 600 ]; then
    collector_state >&2
    collector_errors >&2
    fail "the Collector did not deliver $SPANS spans, $LOGS logs, $POINTS points to both servers (A: $da, B: $db)"
  fi
  sleep 1
done
collector_state
failed=$(($(metric otelcol_exporter_send_failed_spans "$EXPORTER_B") + $(metric otelcol_exporter_send_failed_log_records "$EXPORTER_B") + $(metric otelcol_exporter_send_failed_metric_points "$EXPORTER_B")))
[ "$failed" = 0 ] || echo "note: $failed items failed on a first try at B and were retried"

echo "== comparing the two servers through SQL"
rc=0
docker run --rm --name nwdb-cmp-compare --network "$NET" "$CMP_IMAGE" \
  --a "$A:4322" --b "$B:4322" --off "$OFF" || rc=$?
echo "wall time: $(($(date +%s) - START)) s"
[ "$rc" = 0 ] || fail "the servers do not read back equal (door B: $DOOR)"
echo "OK: door B ($DOOR) reads back equal to door A"
