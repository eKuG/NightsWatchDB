#!/bin/sh
# Second stage: the decided config on every data set (L1, L2, L3), the delta set's own
# best config, and the sensitivity run with doubles rounded to 2 decimals.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
R="$HERE/results"
FINAL="time=dict,start=dict,dbl=bss,int=bss,bounds=bin,counts=plain,rg=1048576,page=65536"
run() { # name file dataset plan cfg out
  "$HERE/dock.sh" "run-$1" 2 /target/release/expe layouts "/data/req/$2.bin" "$3" "$4" "$5" > "$R/$6.jsonl"
}
run fin-cum m1-cumulative m1-cumulative final "$FINAL" final-m1-cumulative &
run fin-delta m1-delta m1-delta final "$FINAL" final-m1-delta &
run fin-exp m1-exp m1-exp final "$FINAL" final-m1-exp &
wait
run fin-cum15 m1-cum15 m1-cum15 final "$FINAL" final-m1-cum15 &
run best-delta m1-delta m1-delta final "time=dict,start=dict,dbl=dict,int=bss,bounds=bin,counts=varint,rg=1048576,page=65536" best-m1-delta &
(export DECIMAL=2; run dec2 m1-cumulative m1-cumulative-dec2 variants "" layouts-m1-cumulative-dec2) &
wait
