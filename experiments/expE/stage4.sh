#!/bin/sh
# Fourth stage: the decided config with time_ns PLAIN, which wins at 15-minute windows,
# so that the window decision compares each window at its own best config.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
R="$HERE/results"
CFG="time=plain,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536"
for n in m1-cumulative m1-delta m1-exp m1-cum15; do
  "$HERE/dock.sh" "run-t4-$n" 2 /target/release/expe layouts "/data/req/$n.bin" "$n" final "$CFG" > "$R/timeplain-$n.jsonl" &
done
wait
