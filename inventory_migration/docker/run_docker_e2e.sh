#!/usr/bin/env bash
# Build the image and run the containerized inventory shop-migration E2E.
# Requires a working Docker daemon with Compose v2.  The agent sandbox that
# produced the executed evidence has no Docker daemon; the process-isolated
# local run (../run_local.sh) is the executed verification and uses the same
# code, topology and assertions.
set -euo pipefail
cd "$(dirname "$0")"

COMPOSE="docker compose -f docker-compose.inv.yml"
mkdir -p ../evidence

cleanup() {
  $COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

$COMPOSE build
# Data plane + marker-gated client containers first; the runner drives the
# scenario and writes ../evidence/docker-report.json.
$COMPOSE up -d \
  etcd-a etcd-b \
  a-primary a-replica b-primary b-replica \
  state-init \
  entry-1 entry-2 fault-proxy \
  client-w1 client-w2 client-q client-oa client-ob \
  client-special-lost client-special-retry

set +e
$COMPOSE up --abort-on-container-exit --exit-code-from runner runner
RC=$?
set -e

echo "---- runner logs ----"
$COMPOSE logs --no-color runner | tail -250 || true
echo "---- report ----"
cat ../evidence/docker-report.json 2>/dev/null || true

if [ "$RC" -eq 0 ] && grep -q '"result": "PASS"' ../evidence/docker-report.json 2>/dev/null; then
  echo "DOCKER E2E PASS"
  exit 0
fi
echo "DOCKER E2E FAILED (rc=$RC; see ../evidence/docker-report.json)" >&2
exit 1
