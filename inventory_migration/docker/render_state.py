#!/usr/bin/env python3
"""One-shot init container: render clusters.json + initial routing.json into
the shared state volume mounted by the two inventory entry instances and the
runner.  Container DNS names are used instead of loopback ports."""
import json
import os
from pathlib import Path

from invmig.config import atomic_write_json


def cluster(cid: str, scope: str, etcd: str, nodes):
    host_ports = ",".join("{0}:5432".format(n) for n in nodes)
    return {
        "id": cid,
        "scope": scope,
        "etcd_host": etcd,
        "dbname": "inventory",
        "pguser": "postgres",
        "dsn": ("postgresql://postgres@{hosts}/inventory"
                "?sslmode=disable&target_session_attrs=read-write"
                "&connect_timeout=5").format(hosts=host_ports),
        "nodes": [{"name": n, "pg_port": 5432, "api_port": 8008,
                   "api_host": n} for n in nodes],
    }


def main() -> int:
    state = Path(os.environ.get("INVM_STATE_DIR", "/var/lib/invm/state"))
    state.mkdir(parents=True, exist_ok=True)
    registry = {"clusters": [
        cluster("cluster-a", "inv-a-docker", "etcd-a:2379",
                ["a-primary", "a-replica"]),
        cluster("cluster-b", "inv-b-docker", "etcd-b:2379",
                ["b-primary", "b-replica"]),
    ]}
    atomic_write_json(state / "clusters.json", registry)
    atomic_write_json(state / "routing.json", {
        "epoch": 1,
        "updated_at": "docker-init",
        "routes": {
            "shop-move": {"cluster_id": "cluster-a", "phase": "active"},
            "shop-a-other": {"cluster_id": "cluster-a", "phase": "active"},
            "shop-b-other": {"cluster_id": "cluster-b", "phase": "active"},
        },
    })
    (state / "migrations").mkdir(exist_ok=True)
    print("rendered state into {0}: {1}".format(
        state, sorted(p.name for p in state.iterdir())), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
