#!/bin/sh
# Reference sizes (raw, zstd 3 and 19 as one stream, zstd 3 per request) of the four streams.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
for n in m1-cumulative m1-delta m1-exp m1-cum15; do
  "$HERE/dock.sh" "refs-$n" 2 /target/release/expe refs "/data/req/$n.bin" "$n" > "$HERE/results/refs-$n.jsonl"
done
