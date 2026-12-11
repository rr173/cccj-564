#!/usr/bin/env bash
# Run the order-subscription E2E against local process-isolated PostgreSQL 16,
# etcd and Patroni (no Docker/root required). Bootstraps the user-local runtime
# on first use.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ ! -x "$HOME/os-runtime/pg16/usr/lib/postgresql/16/bin/postgres" ] \
   || [ ! -f "$HOME/os-pylibs/yaml/__init__.py" ]; then
  bash "$HERE/bootstrap_runtime.sh"
fi

export OS_PGBIN="${OS_PGBIN:-$HOME/os-runtime/pg16/usr/lib/postgresql/16/bin}"
export OS_ETCD="${OS_ETCD:-$HOME/os-runtime/etcd/etcd}"
export OS_PYTHONPATH="${OS_PYTHONPATH:-$HOME/os-pylibs:$HERE:/workspace}"
export LD_LIBRARY_PATH="$HOME/os-runtime/pg16/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LC_ALL=C.UTF-8 LANG=C.UTF-8
exec /usr/bin/python3 "$HERE/verify_e2e.py" "$@"
