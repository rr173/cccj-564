#!/usr/bin/env bash
# Bootstrap a user-local runtime for the inventory shop-migration E2E:
#   - PostgreSQL 16 server + client binaries extracted from PGDG (bookworm/pgdg12) debs
#   - etcd server binary extracted from the Debian pool (v2 API for Patroni's etcd DCS)
#   - Python dependencies into a target directory (psycopg2 + Patroni deps)
# No root / Docker required. Idempotent.
set -euo pipefail

RUNTIME="${INV_RUNTIME_DIR:-$HOME/inv-runtime}"
PYLIBS="${INV_PYLIBS:-$HOME/inv-pylibs}"
DL="$HOME/inv-downloads"
PGDG_MIRROR="${PGDG_MIRROR:-https://mirrors.aliyun.com/postgresql/repos/apt}"
DEB_MIRROR="${DEB_MIRROR:-https://mirrors.tuna.tsinghua.edu.cn/debian}"
PIP_INDEX="${PIP_INDEX:-https://pypi.tuna.tsinghua.edu.cn/simple}"
PG_VER="${PG_VER:-16.16-1.pgdg12+1}"

mkdir -p "$RUNTIME" "$DL/pg16" "$DL/etcd" "$DL/pip"

fetch() { # url out
  if [ -s "$2" ]; then echo "have $2"; return 0; fi
  echo "downloading $1"
  curl -fL --retry 3 --retry-delay 2 --connect-timeout 20 --max-time 500 -o "$2" "$1"
}

# --- PostgreSQL 16 ---------------------------------------------------------
PG_BASE="$PGDG_MIRROR/pool/main/p/postgresql-16"
SRV_DEB="postgresql-16_${PG_VER}_amd64.deb"
CLI_DEB="postgresql-client-16_${PG_VER}_amd64.deb"
if [ ! -x "$RUNTIME/pg16/usr/lib/postgresql/16/bin/postgres" ]; then
  fetch "$PG_BASE/$SRV_DEB" "$DL/pg16/server.deb"
  fetch "$PG_BASE/$CLI_DEB" "$DL/pg16/client.deb"
  LIBPQ_VER="${LIBPQ_VER:-18.7-1.pgdg12+2}"
  fetch "$PGDG_MIRROR/pool/main/p/postgresql-18/libpq5_${LIBPQ_VER}_amd64.deb" "$DL/pg16/libpq5.deb" || true
  mkdir -p "$RUNTIME/pg16"
  dpkg-deb -x "$DL/pg16/server.deb" "$RUNTIME/pg16"
  dpkg-deb -x "$DL/pg16/client.deb" "$RUNTIME/pg16"
  if [ -s "$DL/pg16/libpq5.deb" ]; then
    dpkg-deb -x "$DL/pg16/libpq5.deb" "$RUNTIME/pg16"
  fi
fi

# --- etcd (Debian pool, etcd-server 3.4.x ships the etcd daemon + v2 API) -
if [ ! -x "$RUNTIME/etcd/usr/bin/etcd" ] && [ ! -x "$RUNTIME/etcd/etcd" ]; then
  ETCD_DEB="${ETCD_DEB:-etcd-server_3.4.23-4+b4_amd64.deb}"
  fetch "$DEB_MIRROR/pool/main/e/etcd/$ETCD_DEB" "$DL/etcd/etcd-server.deb"
  mkdir -p "$RUNTIME/etcd"
  dpkg-deb -x "$DL/etcd/etcd-server.deb" "$RUNTIME/etcd"
  if [ -x "$RUNTIME/etcd/usr/bin/etcd" ]; then
    ln -sf "$RUNTIME/etcd/usr/bin/etcd" "$RUNTIME/etcd/etcd"
  fi
fi

# --- Python dependencies ----------------------------------------------------
if [ ! -f "$PYLIBS/yaml/__init__.py" ] || [ ! -d "$PYLIBS/psycopg2" ]; then
  PIP_WHL="$DL/pip/pip.whl"
  if [ ! -s "$PIP_WHL" ]; then
    PIP_URL="$(python3 -I - <<'PY'
import re, urllib.request
idx = 'https://pypi.tuna.tsinghua.edu.cn/simple/pip/'
html = urllib.request.urlopen(idx, timeout=30).read().decode('utf-8', 'replace')
hrefs = re.findall(r'href="([^"]+pip-[\d.]+-py3-none-any\.whl)[^"]*"', html)
if not hrefs:
    raise SystemExit('no pip wheel found')
href = hrefs[-1].split('#', 1)[0]
import urllib.parse
print(urllib.parse.urljoin(idx, href))
PY
)"
    echo "pip wheel: $PIP_URL"
    fetch "$PIP_URL" "$PIP_WHL"
  fi
  python3 -I "$PIP_WHL/pip" install --target="$PYLIBS" \
    -i "$PIP_INDEX" \
    "psycopg2-binary>=2.9" "PyYAML>=6" "python-etcd>=0.4.3,<0.5" "urllib3<2" \
    "click>=8" "prettytable>=0.7" "python-dateutil" "psutil>=2" \
    "python-json-logger>=2" "ydiff>=1.2,<1.5,!=1.4.0,!=1.4.1" \
    "cryptography"
fi

cat <<EOF

Runtime ready:
  INV_PGBIN=$RUNTIME/pg16/usr/lib/postgresql/16/bin
  INV_ETCD=$RUNTIME/etcd/etcd
  INV_PYLIBS=$PYLIBS
  LD_LIBRARY_PATH=$RUNTIME/pg16/usr/lib/x86_64-linux-gnu
EOF
