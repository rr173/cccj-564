#!/usr/bin/env bash
# Reproduce the user-local runtime used by run_local.sh without root or Docker:
#   - PostgreSQL 15 server+client binaries extracted from Debian packages
#   - etcd 3.5.x static binary (v2 API enabled by the harness)
#   - Python dependencies installed into a target directory
#
# Adjust paths via environment variables:
#   HO_RUNTIME_DIR=/home/node/ho-runtime  HO_PYLIBS=/home/node/ho-pylibs
set -euo pipefail

RUNTIME="${HO_RUNTIME_DIR:-$HOME/ho-runtime}"
PYLIBS="${HO_PYLIBS:-$HOME/ho-pylibs}"
DL="$HOME/ho-downloads"
MIRROR="${DEBIAN_MIRROR:-https://mirrors.tuna.tsinghua.edu.cn/debian}"
ETCD_VERSION="${ETCD_VERSION:-v3.5.21}"

mkdir -p "$RUNTIME" "$DL/pg15" "$DL/etcd" "$DL/pip"

# --- PostgreSQL 15 (server + client), extracted locally -------------------
if [ ! -x "$RUNTIME/pg15/usr/lib/postgresql/15/bin/postgres" ]; then
  POOL="$MIRROR/pool/main/p/postgresql-15"
  SRV_DEB="$(curl -fsSL "$POOL/" | grep -oE 'postgresql-15_[0-9.]+-[^"]+_amd64\.deb' | sort -u | tail -1)"
  CLI_DEB="$(curl -fsSL "$POOL/" | grep -oE 'postgresql-client-15_[0-9.]+-[^"]+_amd64\.deb' | sort -u | tail -1)"
  echo "downloading $SRV_DEB / $CLI_DEB"
  curl -fsSL -o "$DL/pg15/server.deb" "$POOL/$SRV_DEB"
  curl -fsSL -o "$DL/pg15/client.deb" "$POOL/$CLI_DEB"
  mkdir -p "$RUNTIME/pg15"
  dpkg-deb -x "$DL/pg15/server.deb" "$RUNTIME/pg15"
  dpkg-deb -x "$DL/pg15/client.deb" "$RUNTIME/pg15"
fi

# --- etcd ------------------------------------------------------------------
if [ ! -x "$RUNTIME/etcd/etcd" ]; then
  ARCH="$(dpkg --print-architecture 2>/dev/null || uname -m)"
  case "$ARCH" in amd64) ARCH=amd64 ;; arm64) ARCH=arm64 ;; *) echo "unsupported arch $ARCH" >&2; exit 1 ;; esac
  URL="https://github.com/etcd-io/etcd/releases/download/${ETCD_VERSION}/etcd-${ETCD_VERSION}-linux-${ARCH}.tar.gz"
  curl -fsSL -o "$DL/etcd/etcd.tar.gz" "$URL"
  mkdir -p "$RUNTIME/etcd"
  tar xzf "$DL/etcd/etcd.tar.gz" -C "$RUNTIME/etcd" --strip-components=1
fi

# --- Python dependencies (pip wheel bootstrap, no system pip needed) ------
if [ ! -f "$PYLIBS/yaml/__init__.py" ]; then
  PIP_WHL="$(curl -fsSL https://pypi.org/pypi/pip/json | python3 -c \
    "import json,sys; d=json.load(sys.stdin); print(next(u['url'] for u in d['urls'] if u['filename'].endswith('py3-none-any.whl')))")"
  curl -fsSL -o "$DL/pip/pip.whl" "$PIP_WHL"
  python3 "$DL/pip/pip.whl/pip" install --target="$PYLIBS" \
    "PyYAML" "click>=8" "prettytable>=0.7" "python-dateutil" "psutil>=2" \
    "ydiff>=1.2,<1.5,!=1.4.0,!=1.4.1" "python-json-logger>=2" \
    "psycopg2-binary" "python-etcd>=0.4.3,<0.5" pytest flake8
fi

cat <<EOF
Runtime ready:
  HO_PGBIN=$RUNTIME/pg15/usr/lib/postgresql/15/bin
  HO_ETCD=$RUNTIME/etcd/etcd
  HO_PYTHONPATH=$PYLIBS:/workspace
Run: /workspace/handover_e2e/run_local.sh
EOF
