#!/bin/sh
# Starts the engines of a CI job in the background (`start ENGINES`, right after the checkout) so that pulling the
# images and the engines' own start-up overlap the Go setup and the compilation, and waits for them. `make engines-up`
# runs detached; its output and exit status land in $RUNNER_TEMP/engines/. `wait` (a step of its own, before the
# tests) replays the output and fails with the status of `engines-up`. `wait COMMAND...` is for `go test -exec`: it
# runs COMMAND once the engines are up (quietly: its output is the test's), so that compiling a test overlaps the
# start-up too, and fails like `wait` when they did not come up. Needs the engines' ports (ci-engine-ports.sh) in the
# environment of `start`.
set -eu
dir="${RUNNER_TEMP:?}/engines"
case "${1:-}" in
start)
  rm -rf "$dir" && mkdir -p "$dir"
  # setsid and closed descriptors: the job must not wait for it, and the runner must not reap it at the step's end
  setsid sh -c 'make engines-up ENGINES="$1" >"$2/log" 2>&1; echo $? >"$2/status.tmp"; mv "$2/status.tmp" "$2/status"' \
    sh "${2:?usage: ci-engines.sh start ENGINES}" "$dir" </dev/null >/dev/null 2>&1 &
  ;;
wait)
  # engines-up is bounded by the healthchecks of docker-compose.yml (YugabyteDB's, the longest, gives up after 400 s);
  # 10 minutes is the ceiling.
  i=0
  while [ ! -f "$dir/status" ]; do
    [ "$i" -lt 1200 ] || { echo "engines: not up after 10 minutes" >&2; cat "$dir/log" >&2; exit 1; }
    i=$((i + 1))
    sleep 0.5
  done
  shift
  status=$(cat "$dir/status")
  if [ "$status" -eq 0 ] && [ "$#" -gt 0 ]; then
    exec "$@"
  fi
  cat "$dir/log"
  exit "$status"
  ;;
*)
  echo "usage: ci-engines.sh start ENGINES | wait [COMMAND...]" >&2
  exit 2
  ;;
esac
