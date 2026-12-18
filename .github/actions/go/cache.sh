#!/bin/sh
# cache.sh mark | trim: keeps the Go caches that a job saves (action.yml) down to what the next run needs. Every job
# of that run downloads and unpacks them, and a stall of GitHub's cache backend or of the runner's disk costs time in
# proportion to their size.
#
# mark, right after the restore: dates every build cache entry (GOCACHE/xx/<hash>-a or -d: a file, or the directory
# of a `go run` executable) two hours back, then notes the time. Go dates an entry it uses to the present, but only
# one dated over an hour back, so from then on every entry the job uses or writes is newer than the note.
# trim, before the save: drops the entries older than the note (those of earlier commits that this one did not use)
# and the modules' zips: Go builds from the unpacked module, which it checks against go.sum by its .ziphash (a
# corrupt .ziphash could then no longer be rebuilt from the zip, and fails the build). An output that the run wrote
# again unchanged but never read keeps its old date (Go skips rewriting it), so it goes while its -a stays: a miss
# next time, as for any missing output, never a wrong result.
set -eu
gocache=$(go env GOCACHE) modcache=$(go env GOMODCACHE) note=${RUNNER_TEMP:?}/go-cache-restored

case ${1:-} in
mark)
  if [ -d "$gocache" ]; then
    find "$gocache" -mindepth 2 -maxdepth 2 -exec touch -m -d '2 hours ago' {} +
  fi
  touch "$note"
  ;;
trim)
  [ -e "$note" ] || { echo "$0 trim: $note is missing: run $0 mark right after the restore" >&2; exit 1; }
  if [ -d "$gocache" ]; then
    find "$gocache" -mindepth 2 -maxdepth 2 ! -newer "$note" -exec rm -rf {} +
  fi
  if [ -d "$modcache/cache/download" ]; then
    find "$modcache/cache/download" -name '*.zip' -delete
  fi
  ;;
*)
  echo "usage: $0 mark | trim" >&2
  exit 1
  ;;
esac
