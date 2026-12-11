#!/usr/bin/env bash
# Wait for an orchestration marker file, then exec the given client command.
# Used by the writer/reader containers so they only start once the runner has
# provisioned the subscription and published the opening cursor.
set -euo pipefail

MARKER="${1:?marker path required}"
shift

TIMEOUT="${WAIT_MARKER_TIMEOUT:-600}"
waited=0
while [ ! -f "$MARKER" ]; do
  if [ "$waited" -ge "$TIMEOUT" ]; then
    echo "wait_client: timed out waiting for marker $MARKER" >&2
    exit 3
  fi
  sleep 0.5
  waited=$((waited + 1))
done
echo "wait_client: marker $MARKER present; starting: $*"
exec "$@"
