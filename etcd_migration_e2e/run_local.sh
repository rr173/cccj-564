#!/usr/bin/env bash
# Run the etcd->etcd online migration E2E against local process-isolated
# binaries (user-local PostgreSQL 15 + etcd 3.5, no Docker/root required).
set -euo pipefail
export EM_REPO="${EM_REPO:-/workspace}"
export EM_RUN_ROOT="${EM_RUN_ROOT:-/home/node/mig/runs}"
export EM_PGBIN="${EM_PGBIN:-/home/node/ho-runtime/pg15/usr/lib/postgresql/15/bin}"
export EM_ETCD="${EM_ETCD:-/home/node/ho-runtime/etcd/etcd}"
export EM_ETCDCTL="${EM_ETCDCTL:-/home/node/ho-runtime/etcd/etcdctl}"
export EM_PYTHONPATH="${EM_PYTHONPATH:-/home/node/ho-pylibs:/workspace}"
export PYTHONPATH="${EM_PYTHONPATH}${PYTHONPATH:+:$PYTHONPATH}"
export EM_PGUSER="${EM_PGUSER:-node}"
exec python3 /workspace/etcd_migration_e2e/run_e2e.py "$@"
