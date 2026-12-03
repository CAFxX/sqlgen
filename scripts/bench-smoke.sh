#!/usr/bin/env bash
# bench-smoke.sh [benchtime]: run every benchmark of the root module briefly. The packages are discovered from the
# sources (not named here), and every declared func BenchmarkXxx must report a result: `go test -bench` exits 0
# when it matches nothing. The benchmarks of the nested modules need database servers and are not covered.
set -euo pipefail
cd "$(dirname "$0")/.."
benchtime=${1:-100ms}

nested=()
while read -r m; do nested+=(":(exclude)$(dirname "$m")"); done < <(git ls-files -- '*/go.mod')

# "<dir> <benchmark>" per declaration
declared=$(git grep --untracked -E '^func Benchmark[A-Za-z0-9_]*\([A-Za-z0-9_]+ \*testing\.B\)' -- '*_test.go' "${nested[@]}" |
	sed -E 's/^([^:]*):func (Benchmark[A-Za-z0-9_]*).*/\1 \2/' |
	while read -r file name; do echo "$(dirname "$file") $name"; done) ||
	{ echo "bench-smoke: no benchmark found in the root module" >&2; exit 1; }

log=$(mktemp)
# shellcheck disable=SC2064
trap "rm -f '$log'" EXIT
failed=0
for dir in $(cut -d' ' -f1 <<<"$declared" | sort -u); do
	go test -run '^$' -bench . -benchmem -benchtime "$benchtime" "./$dir" 2>&1 | tee "$log"
	for name in $(awk -v d="$dir" '$1 == d { print $2 }' <<<"$declared"); do
		grep -qE "^$name(/[^[:space:]]*)?(-[0-9]+)?[[:space:]].* ns/op" "$log" ||
			{ echo "BENCH FAILURE: $dir $name reported no result" >&2; failed=1; }
	done
done
[ "$failed" = 0 ] || exit 1
echo "bench smoke: $(wc -l <<<"$declared") benchmarks ran"
