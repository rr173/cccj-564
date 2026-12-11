#!/usr/bin/env bash
# Reproduce the user-local runtime for run_local.sh without root/Docker:
#   - PostgreSQL 15 server+client extracted from Debian 12 packages (TUNA mirror)
#   - etcd 3.5.x server+client extracted from Debian packages (TUNA mirror)
#   - Python dependencies installed into /home/node/ho-pylibs from the local
#     PyPI mirror served by the task gateway (fallback: official PyPI)
set -euo pipefail

RUNTIME="${EM_RUNTIME_DIR:-$HOME/ho-runtime}"
PYLIBS="${EM_PYLIBS:-$HOME/ho-pylibs}"
DL="$HOME/ho-downloads"
MIRROR="${DEBIAN_MIRROR:-https://mirrors.tuna.tsinghua.edu.cn/debian}"
PIP_INDEX="${PIP_INDEX:-http://172.17.0.1:18796/pypi/simple/}"
PIP_HOST="${PIP_HOST:-172.17.0.1}"

mkdir -p "$RUNTIME/pg15" "$RUNTIME/etcd" "$DL/pg15" "$DL/etcd" "$PYLIBS"

# --- PostgreSQL 15 ---------------------------------------------------------
if [ ! -x "$RUNTIME/pg15/usr/lib/postgresql/15/bin/postgres" ]; then
  POOL="$MIRROR/pool/main/p/postgresql-15"
  SRV_DEB="$(curl -fsSL --retry 3 "$POOL/" | grep -oE 'postgresql-15_[0-9.]+-[^"]+_amd64\.deb' | sort -uV | tail -1)"
  CLI_DEB="$(curl -fsSL --retry 3 "$POOL/" | grep -oE 'postgresql-client-15_[0-9.]+-[^"]+_amd64\.deb' | sort -uV | tail -1)"
  echo "downloading $SRV_DEB / $CLI_DEB"
  curl -fsSL --retry 3 -o "$DL/pg15/server.deb" "$POOL/$SRV_DEB"
  curl -fsSL --retry 3 -o "$DL/pg15/client.deb" "$POOL/$CLI_DEB"
  dpkg-deb -x "$DL/pg15/server.deb" "$RUNTIME/pg15"
  dpkg-deb -x "$DL/pg15/client.deb" "$RUNTIME/pg15"
fi

# --- etcd 3.5 (Debian etcd-server / etcd-client packages) ------------------
if [ ! -x "$RUNTIME/etcd/etcd" ]; then
  curl -fsSL --retry 3 -o "$DL/etcd/etcd-server.deb" \
    "$MIRROR/pool/main/e/etcd/etcd-server_3.5.16-4_amd64.deb"
  curl -fsSL --retry 3 -o "$DL/etcd/etcd-client.deb" \
    "$MIRROR/pool/main/e/etcd/etcd-client_3.5.16-4_amd64.deb"
  mkdir -p "$RUNTIME/etcd-deb" "$RUNTIME/etcd-client-deb"
  dpkg-deb -x "$DL/etcd/etcd-server.deb" "$RUNTIME/etcd-deb"
  dpkg-deb -x "$DL/etcd/etcd-client.deb" "$RUNTIME/etcd-client-deb"
  cp -a "$RUNTIME/etcd-deb/usr/bin/etcd" "$RUNTIME/etcd/etcd"
  cp -a "$RUNTIME/etcd-client-deb/usr/bin/etcdctl" "$RUNTIME/etcd/etcdctl" 2>/dev/null || true
  chmod +x "$RUNTIME/etcd/etcd" "$RUNTIME/etcd/etcdctl" 2>/dev/null || true
fi
"$RUNTIME/etcd/etcd" --version | head -1

# --- Python dependencies ----------------------------------------------------
if [ ! -f "$PYLIBS/yaml/__init__.py" ]; then
  python3 -m pip --version >/dev/null 2>&1 || {
    PIP_WHL="$DL/pip.whl"
    mkdir -p "$DL"
    curl -fsSL --retry 3 -o "$PIP_WHL" \
      "http://$PIP_HOST:18796/pypi-files/packages/81/58/267b69da183283de67d6f1567dca30b7725f556a5a96451a096e426097e4/pip-26.3.1-py3-none-any.whl"
    PIP_BOOT="python3 $PIP_WHL/pip"
  }
  ${PIP_BOOT:-python3 -m pip} install --target="$PYLIBS" \
    --index-url "$PIP_INDEX" --trusted-host "$PIP_HOST" \
    "PyYAML" "click>=8" "prettytable>=0.7" "python-dateutil" "psutil>=2" \
    "ydiff>=1.2,<1.5,!=1.4.0,!=1.4.1" "python-json-logger>=2" \
    "psycopg2-binary" "python-etcd>=0.4.3,<0.5"
fi

echo "Runtime ready: PGBIN=$RUNTIME/pg15/usr/lib/postgresql/15/bin ETCD=$RUNTIME/etcd/etcd PYLIBS=$PYLIBS"
echo "Run: /workspace/etcd_migration_e2e/run_local.sh"
