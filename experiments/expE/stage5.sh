#!/bin/sh
# Fifth stage: series order (hash only, or resource-and-scope digest first), time_ns encodings
# under both orders, and the dictionary fallback to byte-stream-split (normal and forced).
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
R="$HERE/results"
B="start=dict,dbl=bss,int=bss,bounds=list,counts=plain,rg=1048576,page=65536"
LIST="time=dict,$B;time=bss,$B;time=plain,$B;time=dict,fb=1,$B;time=dict,fb=1,dlimit=65536,$B;time=dict,dlimit=65536,$B"
for o in cur host; do
  for n in m1-cumulative m1-delta m1-cum15; do
    (if [ $o = host ]; then export ORDER=host; fi
     "$HERE/dock.sh" "run-o-$o-$n" 2 /target/release/expe layouts "/data/req/$n.bin" "$n" list "$LIST" > "$R/order-$o-$n.jsonl") &
  done
  wait
done
