#!/usr/bin/env bash
# Build the image and run the full containerized order-subscription E2E.
# Requires a working Docker daemon with Compose v2.
set -euo pipefail
cd "$(dirname "$0")"

COMPOSE="docker compose -f docker-compose.yml"
mkdir -p ../evidence

cleanup() {
  $COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== building image (PostgreSQL 16 + etcd + Patroni + subscription) =="
$COMPOSE build

echo "== starting infrastructure and client containers (clients wait on markers) =="
$COMPOSE up -d \
  etcd-a etcd-b \
  a-primary a-replica b-primary b-replica \
  decode-proxy-a subscription-api \
  order-writer-a reader-online-a reader-laggy-a reader-laggy-resume-a \
  order-writer-b reader-b

echo "== running scenario runner =="
set +e
$COMPOSE run --rm runner
RC=$?
set -e

echo "---- runner logs (tail) ----"
$COMPOSE logs --no-color runner 2>/dev/null | tail -250 || true
echo "---- report ----"
cat ../evidence/docker-report.json 2>/dev/null || true

if [ "$RC" -eq 0 ] && grep -q '"result": "PASS"' ../evidence/docker-report.json 2>/dev/null; then
  echo "DOCKER E2E PASS"
  exit 0
fi
echo "DOCKER E2E FAILED (rc=$RC; see ../evidence/docker-report.json)" >&2
exit 1
