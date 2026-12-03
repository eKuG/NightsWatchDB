#!/bin/sh
# Builds the generator image and writes the four request streams into the
# volume nwdb-expe-data (nothing generated reaches the host).
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
mkdir -p "$HERE/results"
docker build -q -t nwdb-expe-tracegen -f "$ROOT/bench/tracegen/Dockerfile" "$ROOT/bench/tracegen" >/dev/null
docker volume create nwdb-expe-data >/dev/null
docker run --rm -v nwdb-expe-data:/data alpine:3.24.3 sh -c 'mkdir -p /data/corpus /data/req && yes "the quick brown fox jumps over the lazy dog while agents call tools and write replies about weather" | head -c 3000000 > /data/corpus/a.txt'
G="--corpus /data/corpus --no-content --traces 20000 --seed 1 --window 24h --metrics"
run() { n=$1; shift
  docker run --rm --name "nwdb-expe-gen-$n" --cpus 2 --memory 4g -v nwdb-expe-data:/data nwdb-expe-tracegen \
    $G "$@" --out-file "/data/req/$n.traces" --metrics-out-file "/data/req/$n.bin" > "$HERE/results/gen-$n.json" 2>/dev/null
  docker run --rm -v nwdb-expe-data:/data alpine:3.24.3 rm -f "/data/req/$n.traces"
  echo "generated $n"
}
run m1-cumulative --metrics-interval 60s --host-metrics 200 --metrics-temporality cumulative &
run m1-delta --metrics-interval 60s --host-metrics 200 --metrics-temporality delta &
wait
run m1-exp --metrics-interval 60s --host-metrics 200 --metrics-temporality cumulative --metrics-exp-hist &
run m1-cum15 --metrics-interval 15s --host-metrics 50 --metrics-temporality cumulative &
wait
