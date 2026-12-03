#!/bin/sh
# Third stage: L3 with row groups and pages counted in points (not series rows), and a
# check that the standalone metric_parquet_props writes the same L2 sizes as the
# configurable path.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
R="$HERE/results"
FINAL="time=dict,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536"
run() { # name dataset cfg out
  "$HERE/dock.sh" "run-$1" 2 /target/release/expe layouts "/data/req/$2.bin" "$2" final "$3" > "$R/$4.jsonl"
}
run l3-cum m1-cumulative "$FINAL,l3eq=1" l3eq-m1-cumulative &
run l3-delta m1-delta "$FINAL,l3eq=1" l3eq-m1-delta &
run l3-exp m1-exp "$FINAL,l3eq=1" l3eq-m1-exp &
wait
run l3-cum15 m1-cum15 "$FINAL,l3eq=1" l3eq-m1-cum15 &
(export PROPS=final; run props m1-cumulative "$FINAL" props-m1-cumulative) &
wait
