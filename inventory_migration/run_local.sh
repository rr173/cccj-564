#!/usr/bin/env bash
# One-command verification of the inventory shop-migration task.
# Bootstraps a user-local PostgreSQL 16 + etcd 3.4 + Python deps on first use
# (no root / Docker required), then runs the full process-isolated E2E.
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export INV_RUNTIME_DIR="${INV_RUNTIME_DIR:-$HOME/inv-runtime}"
export INV_PYLIBS="${INV_PYLIBS:-$HOME/inv-pylibs}"
export INV_PGBIN="${INV_PGBIN:-$INV_RUNTIME_DIR/pg16/usr/lib/postgresql/16/bin}"
export INV_ETCD="${INV_ETCD:-$INV_RUNTIME_DIR/etcd/etcd}"
export LD_LIBRARY_PATH="$INV_RUNTIME_DIR/pg16/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PYTHONPATH="$INV_PYLIBS:$DIR:/workspace${PYTHONPATH:+:$PYTHONPATH}"

if [ ! -x "$INV_PGBIN/postgres" ] || [ ! -x "$INV_ETCD" ] || [ ! -f "$INV_PYLIBS/yaml/__init__.py" ]; then
  echo "[run_local] bootstrapping runtime into $INV_RUNTIME_DIR / $INV_PYLIBS"
  bash "$DIR/bootstrap_runtime.sh"
fi

cd "$DIR"
exec python3 "$DIR/run_e2e.py" "$@"
