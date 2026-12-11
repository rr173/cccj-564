"""Topology, cluster registry and durable state helpers.

The two inventory entry instances are identical processes.  They boot with a
cluster registry (``clusters.json``) that describes every Patroni cluster they
may route a shop to, and a routing table (``routing.json``) that maps each
shop to the cluster currently serving its writes.  The migration orchestrator
updates the routing file atomically at the cutover point; the entry instances
pick it up only when an operator asks them to reload (``POST /admin/v1/reload``
or SIGHUP), which lets the E2E (and a real operator) reload the two entries
one after another.

All state files live in one directory.  In the container deployment both entry
containers mount the same shared volume there; in the local process E2E it is
a directory under the run root.
"""
from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

# ---------------------------------------------------------------------------
# Paths / environment
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def state_dir() -> Path:
    return Path(os.environ.get("INVM_STATE_DIR", "/tmp/invm-state")).resolve()


def clusters_file() -> Path:
    return Path(os.environ.get("INVM_CLUSTERS_FILE",
                                str(state_dir() / "clusters.json"))).resolve()


def routing_file() -> Path:
    return Path(os.environ.get("INVM_ROUTING_FILE",
                               str(state_dir() / "routing.json"))).resolve()


def migrations_dir() -> Path:
    d = state_dir() / "migrations"
    d.mkdir(parents=True, exist_ok=True)
    return d


def runtime_paths() -> Dict[str, str]:
    runtime = os.environ.get("INV_RUNTIME_DIR", str(Path.home() / "inv-runtime"))
    pylibs = os.environ.get("INV_PYLIBS", str(Path.home() / "inv-pylibs"))
    pgbin = os.environ.get("INV_PGBIN",
                            str(Path(runtime) / "pg16/usr/lib/postgresql/16/bin"))
    etcd = os.environ.get("INV_ETCD", str(Path(runtime) / "etcd/etcd"))
    libdir = str(Path(runtime) / "pg16/usr/lib/x86_64-linux-gnu")
    return {"pgbin": pgbin, "etcd": etcd, "pylibs": pylibs, "libdir": libdir}


# ---------------------------------------------------------------------------
# Topology model
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NodeEndpoint:
    name: str
    pg_port: int
    api_port: int

    @property
    def pg_host_port(self) -> str:
        return "127.0.0.1:{0}".format(self.pg_port)


@dataclass(frozen=True)
class ClusterTopology:
    cid: str
    scope: str
    etcd_port: int
    etcd_peer_port: int
    nodes: List[NodeEndpoint] = field(default_factory=list)
    dbname: str = "inventory"
    pguser: str = "node"

    def dsn(self, dbname: Optional[str] = None) -> str:
        """Libpq URI that follows the current Patroni primary.

        Every node's PostgreSQL port is offered; ``target_session_attrs=
        read-write`` makes libpq pick the node Patroni currently has as
        primary (including after a Patroni switchover).
        """
        hosts = ",".join(n.pg_host_port for n in self.nodes)
        db = dbname or self.dbname
        return ("postgresql://{user}@{hosts}/{db}"
                "?sslmode=disable&target_session_attrs=read-write"
                "&connect_timeout=5".format(
                    user=self.pguser, hosts=hosts, db=db))

    def node_api(self, name: str) -> str:
        n = next(n for n in self.nodes if n.name == name)
        return "http://127.0.0.1:{0}".format(n.api_port)

    def api_urls(self) -> List[str]:
        return ["http://127.0.0.1:{0}".format(n.api_port) for n in self.nodes]

    def to_registry(self) -> Dict[str, Any]:
        return {
            "id": self.cid,
            "scope": self.scope,
            "etcd_port": self.etcd_port,
            "etcd_peer_port": self.etcd_peer_port,
            "dbname": self.dbname,
            "pguser": self.pguser,
            "dsn": self.dsn(),
            "nodes": [{"name": n.name, "pg_port": n.pg_port,
                       "api_port": n.api_port} for n in self.nodes],
        }


def default_topology() -> Dict[str, ClusterTopology]:
    """Port plan used by the local process E2E and the Docker twin."""
    return {
        "cluster-a": ClusterTopology(
            cid="cluster-a", scope="inv-a",
            etcd_port=int(os.environ.get("INV_A_ETCD_PORT", "23791")),
            etcd_peer_port=int(os.environ.get("INV_A_ETCD_PEER", "23801")),
            nodes=[NodeEndpoint("a1", 15431, 18011),
                   NodeEndpoint("a2", 15432, 18012)]),
        "cluster-b": ClusterTopology(
            cid="cluster-b", scope="inv-b",
            etcd_port=int(os.environ.get("INV_B_ETCD_PORT", "23792")),
            etcd_peer_port=int(os.environ.get("INV_B_ETCD_PEER", "23802")),
            nodes=[NodeEndpoint("b1", 15441, 18021),
                   NodeEndpoint("b2", 15442, 18022)]),
    }


# ---------------------------------------------------------------------------
# Atomic JSON state
# ---------------------------------------------------------------------------

def atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".{0}.".format(path.name),
                               dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, indent=2, sort_keys=False)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    except BaseException:
        with _suppress():
            os.unlink(tmp)
        raise


def read_json(path: Path, default: Any = None) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return default


def _fsync_dir(d: Path) -> None:
    try:
        flags = os.O_RDONLY
        fd = os.open(str(d), flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True


# ---------------------------------------------------------------------------
# Cluster registry (loaded by entry processes)
# ---------------------------------------------------------------------------

class ClusterRegistry:
    def __init__(self, data: Dict[str, Any]):
        self._data = data
        self._clusters: Dict[str, Dict[str, Any]] = {
            c["id"]: c for c in data.get("clusters", [])}

    @classmethod
    def load(cls, path: Optional[Path] = None) -> "ClusterRegistry":
        path = path or clusters_file()
        data = read_json(path, {"clusters": []})
        return cls(data)

    def reload(self, path: Optional[Path] = None) -> "ClusterRegistry":
        fresh = ClusterRegistry.load(path)
        self._data = fresh._data
        self._clusters = fresh._clusters
        return self

    def ids(self) -> List[str]:
        return sorted(self._clusters)

    def get(self, cid: str) -> Dict[str, Any]:
        try:
            return self._clusters[cid]
        except KeyError:
            raise KeyError("unknown cluster {0!r}; known: {1}".format(
                cid, self.ids()))

    def dsn(self, cid: str) -> str:
        return self.get(cid)["dsn"]

    def node_api_urls(self, cid: str) -> List[str]:
        return ["http://127.0.0.1:{0}".format(n["api_port"])
                for n in self.get(cid)["nodes"]]

    def public(self) -> Dict[str, Any]:
        return {"clusters": [{"id": c["id"], "scope": c.get("scope"),
                              "nodes": c.get("nodes", [])}
                             for c in self._clusters.values()]}


# ---------------------------------------------------------------------------
# Routing table
# ---------------------------------------------------------------------------

def initial_routing(routes: Dict[str, Dict[str, Any]], epoch: int = 1) -> Dict[str, Any]:
    return {"epoch": epoch,
            "updated_at": _now_iso(),
            "routes": routes}


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def migration_state_path(migration_id: str) -> Path:
    return migrations_dir() / "{0}.json".format(migration_id)
