#!/bin/sh
# The whole measurement, from nothing, with one command:  experiments/expE/all.sh
# Needs Docker and about 10 GB free. Everything generated stays in the volume
# nwdb-expe-data; only small result files reach results/. Takes about an hour.
# Afterwards remove what it made:
#   docker volume rm nwdb-expe-data nwdb-expe-target; docker rmi nwdb-expe-tracegen
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
R="$HERE/results"
FREE=$(df -g /System/Volumes/Data 2>/dev/null | awk 'NR==2 {print $4}' || echo 99)
[ "${FREE:-99}" -ge 45 ] || { echo "under 45 GB free, stop"; exit 1; }

"$HERE/gen.sh"                                                    # four request streams
"$HERE/dock.sh" build 4 cargo build --release --locked            # the measurement program
"$HERE/dock.sh" probe 2 /target/release/expe probe > "$R/probe.jsonl"

# stage 1: every layout and every one-column variant, per data set
for n in m1-cumulative m1-delta m1-exp m1-cum15; do
  "$HERE/dock.sh" "run-$n" 2 /target/release/expe layouts "/data/req/$n.bin" "$n" variants > "$R/layouts-$n.jsonl" &
done
wait
for n in m1-cumulative m1-delta m1-exp m1-cum15; do
  "$HERE/dock.sh" "refs-$n" 2 /target/release/expe refs "/data/req/$n.bin" "$n" > "$R/refs-$n.jsonl" &
done
wait
python3 "$HERE/pick.py" m1-cumulative   # shows the rule's winners; the config used next is in finals.sh
"$HERE/finals.sh"    # decided config on all sets, the delta set's own best, the 2-decimal sensitivity run
"$HERE/stage3.sh"    # L3 with pages in points, standalone-props check
"$HERE/stage4.sh"    # decided config with time_ns PLAIN (15-minute windows)
