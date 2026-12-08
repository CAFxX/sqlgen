#!/bin/sh
# Run sqlgen over every example and test fixture config; extra arguments (for example -check) are
# passed through. Used by `make gen`, `make check` and CI. The generator is built once: `go run` per config
# re-linked it every time.
set -e
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -f "$tmp/sqlgen"; rmdir "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
go build -o "$tmp/sqlgen" ./cmd/sqlgen
for c in examples/*/sqlgen.yaml internal/integration/*/sqlgen.yaml internal/integration/xpkg/*/sqlgen.yaml internal/*/testdata/*/sqlgen.yaml internal/testfixtures/*/sqlgen.yaml examples/marketplace/internal/*/sqlgen.yaml; do
	"$tmp/sqlgen" -config "$c" "$@" || { echo "sqlgen failed for $c" >&2; exit 1; }
done
