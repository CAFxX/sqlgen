#!/bin/sh
# ci-budget.sh <job> <start> [<restored cache key>]: fails the job when it has taken longer since <start> (epoch
# seconds) than scripts/ci-budgets.txt allows. Without a restored build cache everything compiles from nothing, so
# the job is only reported then. BUDGETS names another budget file.
set -eu
job=$1 start=$2
budgets=${BUDGETS:-$(dirname "$0")/ci-budgets.txt}
budget=$(awk -v job="$job" '$1 == job { print $2 }' "$budgets")
[ -n "$budget" ] || { echo "$job has no budget in $budgets" >&2; exit 1; }
took=$(($(date +%s) - start))
echo "$job: ${took}s of a ${budget}s budget"
[ "$took" -gt "$budget" ] || exit 0
if [ "$#" -ge 3 ] && [ -z "$3" ]; then
  echo "::warning::$job took ${took}s, over its ${budget}s budget, building from an empty cache"
  exit 0
fi
echo "::error::$job took ${took}s, over its ${budget}s budget: find what got slower, or record the new duration in scripts/ci-budgets.txt and say why" >&2
exit 1
