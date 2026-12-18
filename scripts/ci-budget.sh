#!/bin/sh
# ci-budget.sh <job> <start> <end> [<restored cache key>]: fails the job when it has taken longer from <start> to
# <end> (epoch seconds) than scripts/ci-budgets.txt allows. Without a restored build cache everything compiles from
# nothing, so the job is only reported then. BUDGETS names another budget file.
set -eu
[ "$#" -ge 3 ] || { echo "usage: $0 <job> <start> <end> [<restored cache key>]" >&2; exit 1; }
job=$1 start=$2 end=$3
for t in "$start" "$end"; do
  case $t in '' | *[!0-9]*) echo "$job: '$t' is not a time in epoch seconds" >&2; exit 1 ;; esac
done
[ "$end" -ge "$start" ] || { echo "$job ends before it starts: $start to $end" >&2; exit 1; }
budgets=${BUDGETS:-$(dirname "$0")/ci-budgets.txt}
budget=$(awk -v job="$job" '$1 == job { print $2 }' "$budgets")
[ -n "$budget" ] || { echo "$job has no budget in $budgets" >&2; exit 1; }
took=$((end - start))
echo "$job: ${took}s of a ${budget}s budget"
# How well the job used its runner: a hosted runner is a VM of its own, booted for the job, so the kernel's counters
# since boot are the job's. busy: the cores' busy share (engines included); waiting: the share of the time some task
# was ready but had no core (PSI). A job mostly idle is one to merge with another; one always waiting is CPU bound.
if [ -r /proc/stat ] && [ -r /proc/uptime ]; then
  waited=$(sed -n 's/^some .*total=\([0-9]*\)$/\1/p' /proc/pressure/cpu 2>/dev/null || true)
  awk -v up="$(cut -d' ' -f1 /proc/uptime)" -v cores="$(nproc)" -v waited="${waited:-}" '/^cpu / {
    busy = $2 + $3 + $4 + $7 + $8 + $9
    printf "runner: up %ds, %d cores %d%% busy", up, cores, 100 * busy / (busy + $5 + $6)
    if (waited != "") printf ", tasks waiting for a core %d%% of the time", waited / 1e4 / up
    print ""
  }' /proc/stat
fi
[ "$took" -gt "$budget" ] || exit 0
if [ "$#" -ge 4 ] && [ -z "$4" ]; then
  echo "::warning::$job took ${took}s, over its ${budget}s budget, building from an empty cache"
  exit 0
fi
echo "::error::$job took ${took}s, over its ${budget}s budget: find what got slower, or record the new duration in scripts/ci-budgets.txt and say why" >&2
exit 1
