#!/usr/bin/env bash
# Wait for an orchestration marker file, then exec the given client command.
# Used by the independent client containers so they start only when the
# runner has published the corresponding gate marker on the shared volume.
set -euo pipefail

MARKER="${1:?marker path required}"
shift

TIMEOUT="${WAIT_MARKER_TIMEOUT:-900}"
waited=0
while [ ! -f "$MARKER" ]; do
  if [ "$waited" -ge "$TIMEOUT" ]; then
    echo "wait_marker: timed out waiting for marker $MARKER" >&2
    exit 3
  fi
  sleep 0.5
  waited=$((waited + 1))
done
echo "wait_marker: marker $MARKER present; starting: $*"
exec "$@"
