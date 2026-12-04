#!/bin/sh
# Prints SQLGEN_<NAME>_PORT=<port> for every engine of docker-compose.yml, for CI (>> "$GITHUB_ENV"). The default
# ports, which local stacks keep, lie in Linux's ephemeral range (32768-60999): on a runner an outgoing
# connection may hold one of them when the engine starts ("address already in use"). Shifted down by 30000 they
# are below that range.
set -eu
cd "$(dirname "$0")/.."
ports=$(sed -n 's/.*\${\(SQLGEN_[A-Z0-9]*_PORT\):-\([0-9]*\)}:.*/\1 \2/p' docker-compose.yml)
[ -n "$ports" ] || { echo "no engine ports found in docker-compose.yml" >&2; exit 1; }
echo "$ports" | while read -r name port; do
  [ "$port" -lt 32768 ] || port=$((port - 30000))
  [ "$port" -lt 32768 ] || { echo "$name: port $port is not below the ephemeral range" >&2; exit 1; }
  echo "$name=$port"
done
