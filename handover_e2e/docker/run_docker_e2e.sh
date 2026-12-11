#!/usr/bin/env bash
# Build the image and run the two-cluster containerized handover E2E.
# Requires a working Docker daemon and Compose v2.
set -euo pipefail
cd "$(dirname "$0")"

COMPOSE="docker compose -f docker-compose.handover.yml"
mkdir -p ../evidence

cleanup() {
  $COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

$COMPOSE build
# Bring up the data-plane services first; the runner performs all assertions.
$COMPOSE up -d etcd-a etcd-b \
  a-primary a-source a-target a-newsource \
  b-primary b-source b-target b-newsource
$COMPOSE up --abort-on-container-exit --exit-code-from runner runner

echo "---- runner logs ----"
$COMPOSE logs --no-color runner | tail -200 || true
echo "---- report ----"
cat ../evidence/docker-report.json 2>/dev/null || true

# Fail the host script when the scenario reported failure.
if grep -q '"result": "PASS"' ../evidence/docker-report.json 2>/dev/null; then
  echo "DOCKER E2E PASS"
  exit 0
fi
echo "DOCKER E2E FAILED (see ../evidence/docker-report.json)" >&2
exit 1
