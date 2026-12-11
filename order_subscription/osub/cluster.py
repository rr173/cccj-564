"""Process-isolated Patroni + PostgreSQL 16 + etcd supervisor.

Mirrors the containerized Compose topology one-to-one, but runs every node as
a real local process with its own port/data dir/socket (used by the in-environment
E2E verification where no Docker daemon is available).  The same configuration
shape is rendered by docker/ for the container deployment.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

DEFAULT_PGBIN = os.environ.get(
    "OS_PGBIN", "/home/node/os-runtime/pg16/usr/lib/postgresql/16/bin")
DEFAULT_ETCD = os.environ.get("OS_ETCD", "/home/node/os-runtime/etcd/etcd")
DEFAULT_PYTHONPATH = os.environ.get(
    "OS_PYTHONPATH", "/home/node/os-pylibs:/workspace/order_subscription:/workspace")
PGUSER = os.environ.get("OS_PGUSER", "node")


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, port)) == 0


def wait_port(host: str, port: int, timeout: float = 60, desc: str = "port") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_open(host, port):
            return
        time.sleep(0.25)
    raise TimeoutError("timed out waiting for {0} {1}:{2}".format(desc, host, port))


def http_json(url: str, timeout: float = 5, data: Optional[bytes] = None,
              method: Optional[str] = None) -> Any:
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        raw = resp.read().decode("utf-8")
        return json.loads(raw or "{}")


def env_for_subprocess() -> Dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = DEFAULT_PYTHONPATH + (
        ":" + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    libdir = "/home/node/os-runtime/pg16/usr/lib/x86_64-linux-gnu"
    env["LD_LIBRARY_PATH"] = libdir + (
        ":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
    env.setdefault("LC_ALL", "C.UTF-8")
    env.setdefault("LANG", "C.UTF-8")
    return env


@dataclass
class NodeSpec:
    name: str
    pg_port: int
    api_port: int
    replicatefrom: Optional[str] = None

    def pg_dsn(self, dbname: str = "postgres") -> str:
        return ("host=127.0.0.1 port={0} user={1} dbname={2} "
                "sslmode=disable connect_timeout=5".format(
                    self.pg_port, PGUSER, dbname))


@dataclass
class ClusterPlan:
    cid: str
    scope: str
    root: Path
    etcd_port: int
    etcd_peer_port: int
    primary: NodeSpec
    replicas: List[NodeSpec] = field(default_factory=list)

    def node(self, name: str) -> NodeSpec:
        if self.primary.name == name:
            return self.primary
        return next(n for n in self.replicas if n.name == name)

    @property
    def nodes(self) -> List[NodeSpec]:
        return [self.primary] + self.replicas


class Cluster:
    def __init__(self, plan: ClusterPlan):
        self.plan = plan
        self.root = plan.root / plan.cid
        self.configs = self.root / "configs"
        self.logs = self.root / "logs"
        self.pgdata = self.root / "pgdata"
        self.socks = self.root / "socks"
        self.etcd_data = self.root / "etcd-data"
        self.ctl_config = self.configs / "patronictl.yml"
        self.procs: Dict[str, subprocess.Popen] = {}
        self.etcd_proc: Optional[subprocess.Popen] = None
        for d in (self.configs, self.logs, self.pgdata, self.socks,
                  self.etcd_data):
            d.mkdir(parents=True, exist_ok=True)
        ctl = {"scope": plan.scope,
               "etcd": {"host": "127.0.0.1:{0}".format(plan.etcd_port)}}
        self.ctl_config.write_text(yaml.safe_dump(ctl), encoding="utf-8")

    # -- config -------------------------------------------------------------
    def write_patroni_config(self, m: NodeSpec) -> Path:
        hba = [
            "local   all             all                                     trust",
            "local   replication     all                                     trust",
            "host    all             all             127.0.0.1/32            trust",
            "host    replication     all             127.0.0.1/32            trust",
        ]
        params = {
            # PG16 logical decoding on standby requires logical WAL on every node.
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
        cfg: Dict[str, Any] = {
            "scope": self.plan.scope,
            "name": m.name,
            "restapi": {
                "listen": "127.0.0.1:{0}".format(m.api_port),
                "connect_address": "127.0.0.1:{0}".format(m.api_port),
            },
            "etcd": {"host": "127.0.0.1:{0}".format(self.plan.etcd_port)},
            "bootstrap": {
                "dcs": {
                    "ttl": 30,
                    "loop_wait": 2,
                    "retry_timeout": 5,
                    "maximum_lag_on_failover": 67108864,
                    "postgresql": {
                        "use_pg_rewind": False,
                        "pg_hba": hba,
                        "parameters": params,
                    },
                },
                "initdb": [{"encoding": "UTF8"}, "data-checksums"],
            },
            "postgresql": {
                "listen": "127.0.0.1:{0}".format(m.pg_port),
                "connect_address": "127.0.0.1:{0}".format(m.pg_port),
                "data_dir": str(self.pgdata / m.name),
                "bin_dir": DEFAULT_PGBIN,
                "pg_hba": hba,
                "authentication": {
                    "superuser": {"username": PGUSER},
                    "replication": {"username": PGUSER},
                },
                "parameters": {
                    "unix_socket_directories": str(self.socks),
                    **params,
                },
            },
            "tags": {"noloadbalance": False, "clonefrom": False,
                     "nostream": False},
        }
        if m.replicatefrom:
            cfg["tags"]["replicatefrom"] = m.replicatefrom
        path = self.configs / "{0}.yml".format(m.name)
        path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
        return path

    # -- lifecycle ----------------------------------------------------------
    def start_etcd(self) -> None:
        log = open(self.logs / "etcd.log", "wb")
        args = [
            DEFAULT_ETCD, "--name", "etcd-{0}".format(self.plan.cid),
            "--enable-v2=true",
            "--data-dir", str(self.etcd_data),
            "--listen-client-urls",
            "http://127.0.0.1:{0}".format(self.plan.etcd_port),
            "--advertise-client-urls",
            "http://127.0.0.1:{0}".format(self.plan.etcd_port),
            "--listen-peer-urls",
            "http://127.0.0.1:{0}".format(self.plan.etcd_peer_port),
            "--initial-advertise-peer-urls",
            "http://127.0.0.1:{0}".format(self.plan.etcd_peer_port),
            "--initial-cluster",
            "etcd-{0}=http://127.0.0.1:{1}".format(self.plan.cid,
                                                   self.plan.etcd_peer_port),
            "--auto-compaction-retention", "1",
        ]
        self.etcd_proc = subprocess.Popen(args, stdout=log,
                                          stderr=subprocess.STDOUT,
                                          env=env_for_subprocess(),
                                          cwd=str(self.root))
        wait_port("127.0.0.1", self.plan.etcd_port, timeout=30, desc="etcd")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                        "http://127.0.0.1:{0}/v2/keys/".format(self.plan.etcd_port),
                        timeout=2) as r:
                    if r.status in (200, 404):
                        return
            except Exception:  # noqa: BLE001
                time.sleep(0.5)
        raise RuntimeError("etcd v2 API not ready for {0}".format(self.plan.cid))

    def start_node(self, m: NodeSpec) -> subprocess.Popen:
        config = self.write_patroni_config(m)
        log = open(self.logs / "patroni-{0}.log".format(m.name), "wb")
        proc = subprocess.Popen(
            [sys_executable(), "/workspace/patroni.py", str(config)],
            stdout=log, stderr=subprocess.STDOUT, env=env_for_subprocess(),
            cwd=str(self.root))
        self.procs[m.name] = proc
        return proc

    def wait_pg(self, m: NodeSpec, timeout: float = 180) -> None:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(m.pg_dsn("postgres"), connect_timeout=3)
                cur = conn.cursor()
                cur.execute("SELECT 1")
                conn.close()
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
                proc = self.procs.get(m.name)
                if proc and proc.poll() is not None:
                    raise RuntimeError(
                        "Patroni {0} exited; see {1}".format(
                            m.name, self.logs / ("patroni-{0}.log".format(m.name))))
                time.sleep(0.5)
        raise TimeoutError("PG on {0}:{1} not ready: {2}".format(
            m.name, m.pg_port, last))

    def wait_role(self, m: NodeSpec, role: str, timeout: float = 180) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: Dict[str, Any] = {}
        while time.monotonic() < deadline:
            try:
                last = http_json("http://127.0.0.1:{0}/patroni".format(m.api_port),
                                  timeout=5)
                if last.get("state") == "running" and last.get("role") == role:
                    return last
            except Exception:  # noqa: BLE001
                pass
            proc = self.procs.get(m.name)
            if proc and proc.poll() is not None:
                raise RuntimeError("Patroni {0} exited early".format(m.name))
            time.sleep(0.7)
        raise TimeoutError("member {0} did not reach role={1}; last={2}".format(
            m.name, role, last))

    def wait_replica_streaming(self, m: NodeSpec, timeout: float = 120) -> Dict[str, Any]:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(m.pg_dsn("postgres"), connect_timeout=3)
                cur = conn.cursor()
                cur.execute("SELECT pg_is_in_recovery()")
                in_rec = cur.fetchone()[0]
                cur.execute("SELECT status FROM pg_stat_wal_receiver")
                row = cur.fetchone()
                conn.close()
                if in_rec and row and row[0] == "streaming":
                    return {"in_recovery": True, "walreceiver": row[0]}
                last = {"in_recovery": in_rec, "walreceiver": row and row[0]}
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
            time.sleep(0.5)
        raise TimeoutError("replica {0} not streaming: {1}".format(m.name, last))

    def api(self, m: NodeSpec, endpoint: str = "", method: Optional[str] = None,
            data: Optional[bytes] = None, timeout: float = 5) -> Any:
        url = "http://127.0.0.1:{0}/{1}".format(m.api_port, endpoint.strip("/"))
        return http_json(url, timeout=timeout, data=data, method=method)

    # -- SQL helpers --------------------------------------------------------
    def connect(self, m: NodeSpec, dbname: str = "postgres"):
        import psycopg2
        return psycopg2.connect(m.pg_dsn(dbname), connect_timeout=5)

    def execute(self, m: NodeSpec, sql: str, dbname: str = "postgres",
                params: Any = None, fetch: bool = False) -> List[Any]:
        conn = self.connect(m, dbname)
        try:
            cur = conn.cursor()
            cur.execute(sql, params or ())
            rows = cur.fetchall() if fetch and cur.description else []
            conn.commit()
            return rows
        finally:
            conn.close()

    def create_database(self, name: str) -> None:
        exists = self.execute(self.plan.primary,
                              "SELECT 1 FROM pg_database WHERE datname=%s",
                              params=(name,), fetch=True)
        if not exists:
            # CREATE DATABASE cannot run inside a transaction block; psycopg2
            # autocommit handles that.
            conn = self.connect(self.plan.primary, "postgres")
            conn.autocommit = True
            try:
                conn.cursor().execute('CREATE DATABASE "{0}"'.format(name))
            finally:
                conn.close()

    def ctl(self, args: List[str], timeout: float = 120) -> subprocess.CompletedProcess:
        cmd = [sys_executable(), "/workspace/patronictl.py", "-c",
               str(self.ctl_config)] + args
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=env_for_subprocess(), cwd=str(self.root),
                              timeout=timeout, text=True)

    # -- teardown -----------------------------------------------------------
    def stop_node(self, name: str, timeout: float = 30) -> None:
        proc = self.procs.get(name)
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)

    def stop(self) -> None:
        for m in self.plan.nodes:
            with _suppress():
                self.stop_node(m.name)
        if self.etcd_proc is not None:
            with _suppress():
                self.etcd_proc.terminate()
                try:
                    self.etcd_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.etcd_proc.kill()
        for m in self.plan.nodes:
            with _suppress():
                if port_open("127.0.0.1", m.pg_port, 0.2):
                    subprocess.call(
                        [os.path.join(DEFAULT_PGBIN, "pg_ctl"), "stop",
                         "-D", str(self.pgdata / m.name), "-m", "immediate",
                         "-w", "-t", "20"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                        env=env_for_subprocess())


def sys_executable() -> str:
    return os.environ.get("OS_PYTHON", "/usr/bin/python3")


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True
