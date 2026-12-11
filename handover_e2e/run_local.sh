#!/usr/bin/env bash
# Run the cascade-handover E2E against local process-isolated binaries
# (user-local PostgreSQL and etcd, no Docker/root required).
set -euo pipefail
export PYTHONPATH="/home/node/ho-pylibs:/workspace${PYTHONPATH:+:$PYTHONPATH}"
export HO_PGBIN="${HO_PGBIN:-/home/node/ho-runtime/pg15/usr/lib/postgresql/15/bin}"
export HO_ETCD="${HO_ETCD:-/home/node/ho-runtime/etcd/etcd}"
export HO_PGUSER="${HO_PGUSER:-node}"
export HO_RUN_ROOT="${HO_RUN_ROOT:-/home/node/ho-runs}"
exec python3 /workspace/handover_e2e/run_e2e.py "$@"
