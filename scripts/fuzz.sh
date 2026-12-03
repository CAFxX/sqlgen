#!/usr/bin/env bash
# fuzz.sh check            fail unless scripts/fuzz-targets.txt and the repository's native fuzz targets match
#                          (part of `make check`; the seed corpora themselves replay in every `go test`)
# fuzz.sh run <fuzztime>   check, then fuzz every listed target for <fuzztime> (.github/workflows/fuzz.yml); every
#                          target must be known to the go tool and must really fuzz: `go test -fuzz` exits 0 when
#                          its pattern matches nothing
set -euo pipefail
cd "$(dirname "$0")/.."

listed() {
	awk '{ sub(/#.*/, "") } NF == 2 { print $1, $2; next } NF { print "fuzz-targets.txt: bad line: " $0 > "/dev/stderr"; exit 1 }' \
		scripts/fuzz-targets.txt | LC_ALL=C sort
}

declared() {
	git grep --untracked -E '^func Fuzz[A-Za-z0-9_]*\([A-Za-z0-9_]+ \*testing\.F\)' -- '*_test.go' |
		sed -E 's/^([^:]*):func (Fuzz[A-Za-z0-9_]*).*/\1 \2/' |
		while read -r file target; do echo "$(dirname "$file") $target"; done | LC_ALL=C sort
}

check() {
	local want have
	want=$(listed)
	have=$(declared)
	[ -n "$want" ] || { echo "scripts/fuzz-targets.txt lists no fuzz target" >&2; exit 1; }
	if [ "$want" != "$have" ]; then
		echo "scripts/fuzz-targets.txt does not match the declared fuzz targets" >&2
		echo "(< listed but not declared: moved, renamed or removed; > declared but not listed: add it):" >&2
		diff <(echo "$want") <(echo "$have") >&2 || true
		exit 1
	fi
	echo "fuzz targets: $(echo "$want" | wc -l) listed, all declared"
}

run() {
	local fuzztime=$1 log dir target found failed=()
	check
	log=$(mktemp)
	# shellcheck disable=SC2064
	trap "rm -f '$log'" EXIT
	while read -r dir target <&3; do
		echo "=== $dir $target ($fuzztime)"
		found=$(go test -list "^$target\$" "./$dir")
		if ! grep -qx "$target" <<<"$found"; then
			failed+=("$dir $target: go test -list does not find it")
			continue
		fi
		if ! go test -run '^$' -fuzz "^$target\$" -fuzztime "$fuzztime" "./$dir" 2>&1 | tee "$log"; then
			failed+=("$dir $target: failed")
			# the failing input go test wrote: print it, it is lost with the runner otherwise
			git ls-files --others --exclude-standard -- "$dir/testdata/fuzz/$target" |
				while read -r f; do echo "--- $f"; cat "$f"; done
		elif ! grep -q '^fuzz: elapsed:.* now fuzzing with ' "$log"; then
			# nothing matched, or replaying the corpus took the whole time: no input was mutated
			failed+=("$dir $target: go test exited 0 without fuzzing")
		fi
	done 3< <(listed)
	if [ ${#failed[@]} -gt 0 ]; then
		printf 'FUZZ FAILURE: %s\n' "${failed[@]}" >&2
		exit 1
	fi
}

case "${1:-}" in
check) check ;;
run) run "${2:?usage: fuzz.sh run <fuzztime>}" ;;
*) echo "usage: fuzz.sh check | run <fuzztime>" >&2; exit 2 ;;
esac
