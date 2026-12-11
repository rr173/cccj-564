#!/usr/bin/env python3
"""Render a Patroni YAML config from container environment and exec Patroni.

Used by every Patroni/PostgreSQL 16 node container in docker-compose.yml.
The topology mirrors the process-isolated local E2E: etcd DCS, wal_level=logical
(required for logical decoding on the PG16 standby), trust pg_hba on the
isolated compose network.
"""
import os
import sys
from pathlib import Path

import yaml


def main() -> int:
    scope = os.environ["CLUSTER_SCOPE"]
    name = os.environ["NODE_NAME"]
    etcd_host = os.environ.get("ETCD_HOST", "etcd:2379")
    pg_connect = os.environ.get("PG_CONNECT_ADDRESS", "{0}:5432".format(name))
    rest_connect = os.environ.get("REST_CONNECT_ADDRESS", "{0}:8008".format(name))
    data_dir = os.environ.get("PG_DATA_DIR", "/var/lib/postgresql/data")
    bin_dir = os.environ.get("PG_BIN_DIR", "/usr/lib/postgresql/16/bin")
    pguser = os.environ.get("PGUSER", "postgres")
    replicatefrom = os.environ.get("REPLICATEFROM") or None

    pg_port = int(pg_connect.rsplit(":", 1)[1]) if ":" in pg_connect else 5432
    api_port = int(rest_connect.rsplit(":", 1)[1]) if ":" in rest_connect else 8008

    hba = [
        "local   all             all                                     trust",
        "local   replication     all                                     trust",
        "host    all             all             127.0.0.1/32            trust",
        "host    replication     all             127.0.0.1/32            trust",
        "host    all             all             0.0.0.0/0               trust",
        "host    replication     all             0.0.0.0/0               trust",
    ]
    parameters = {
        "wal_level": "logical",
        "max_wal_senders": 24,
        "max_replication_slots": 24,
        "max_logical_replication_workers": 8,
        "wal_keep_size": 512,
        "hot_standby": "on",
        "hot_standby_feedback": "off",
        "log_min_messages": "warning",
        "max_connections": 120,
    }
    cfg = {
        "scope": scope,
        "name": name,
        "restapi": {"listen": "0.0.0.0:{0}".format(api_port),
                    "connect_address": rest_connect},
        "etcd": {"host": etcd_host},
        "bootstrap": {
            "dcs": {
                "ttl": 30, "loop_wait": 2, "retry_timeout": 5,
                "maximum_lag_on_failover": 67108864,
                "postgresql": {"use_pg_rewind": False, "pg_hba": hba,
                               "parameters": parameters},
            },
            "initdb": [{"encoding": "UTF8"}, "data-checksums"],
        },
        "postgresql": {
            "listen": "0.0.0.0:{0}".format(pg_port),
            "connect_address": pg_connect,
            "data_dir": data_dir,
            "bin_dir": bin_dir,
            "pg_hba": hba,
            "authentication": {"superuser": {"username": pguser},
                                 "replication": {"username": pguser}},
            "parameters": {"unix_socket_directories": "/var/run/postgresql",
                           **parameters},
        },
        "tags": {"noloadbalance": False, "clonefrom": False, "nostream": False},
    }
    if replicatefrom:
        cfg["tags"]["replicatefrom"] = replicatefrom

    out = Path("/tmp/patroni-{0}.yml".format(name))
    out.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    print("rendered Patroni config {0} for scope={1} name={2} etcd={3}".format(
        out, scope, name, etcd_host), flush=True)

    patroni_py = os.environ.get("PATRONI_PY", "/opt/patroni-src/patroni.py")
    os.execv(sys.executable, [sys.executable, patroni_py, str(out)])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
