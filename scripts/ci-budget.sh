#!/bin/sh
# ci-budget.sh clock | stop: starts or stops a job's clock: prints, for $GITHUB_ENV, the time (CI_STARTED, CI_ENDED)
# and the runner's CPU counters (CI_CPU, CI_CPU_ENDED).
# ci-budget.sh <job> <start> <end> [<restored cache key>]: fails the job when it has taken longer from <start> to
# <end> (epoch seconds) than scripts/ci-budgets.txt allows. Without a restored build cache everything compiles from
# nothing, so the job is only reported then. BUDGETS names another budget file. With CI_CPU and CI_CPU_ENDED set, it
# also reports how busy the job kept its runner over the same time (the engines' containers included), and how long
# tasks waited for a core (PSI): a job mostly idle could share its runner with another, one always waiting is CPU bound.
set -eu

# cpu prints the CPU time of all cores in jiffies, busy and in all, and the time tasks waited for a core in µs (0
# where the kernel has no PSI); nothing without /proc.
cpu() {
  [ -r /proc/stat ] || return 0
  waited=$(sed -n 's/^some .*total=\([0-9]*\)$/\1/p' /proc/pressure/cpu 2>/dev/null || true)
  awk -v waited="${waited:-0}" '/^cpu / { busy = $2 + $3 + $4 + $7 + $8 + $9; print busy, busy + $5 + $6, waited }' /proc/stat
}

case "${1:-}" in
clock) echo "CI_STARTED=$(date +%s)" && echo "CI_CPU=$(cpu)" && exit 0 ;;
stop) echo "CI_ENDED=$(date +%s)" && echo "CI_CPU_ENDED=$(cpu)" && exit 0 ;;
esac

[ "$#" -ge 3 ] || { echo "usage: $0 clock | stop | <job> <start> <end> [<restored cache key>]" >&2; exit 1; }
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
if [ -n "${CI_CPU:-}" ] && [ -n "${CI_CPU_ENDED:-}" ]; then
  echo "$CI_CPU $CI_CPU_ENDED $took $(nproc)" | awk 'NF == 8 && $5 > $2 && $7 > 0 {
    printf "runner: %d cores %d%% busy, tasks waiting for a core %d%% of the time, over %ds\n",
      $8, 100 * ($4 - $1) / ($5 - $2), ($6 - $3) / 1e4 / $7, $7
  }'
fi
[ "$took" -gt "$budget" ] || exit 0
if [ "$#" -ge 4 ] && [ -z "$4" ]; then
  echo "::warning::$job took ${took}s, over its ${budget}s budget, building from an empty cache"
  exit 0
fi
echo "::error::$job took ${took}s, over its ${budget}s budget: find what got slower, or record the new duration in scripts/ci-budgets.txt and say why" >&2
exit 1
