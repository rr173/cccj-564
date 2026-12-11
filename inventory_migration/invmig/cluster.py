"""Process-isolated Patroni + PostgreSQL 16 + etcd 3.4 supervisor.

Every cluster node is a real local process with its own port, data directory
and Unix socket under the run root.  This is the execution path used by the
in-environment E2E (the agent sandbox has no Docker daemon); the Docker
compose variant renders the same Patroni configuration shape per container.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .config import ClusterTopology, runtime_paths


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, port)) == 0


def wait_port(host: str, port: int, timeout: float = 60,
              desc: str = "port") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_open(host, port):
            return
        time.sleep(0.25)
    raise TimeoutError("timed out waiting for {0} {1}:{2}".format(
        desc, host, port))


def http_json(url: str, timeout: float = 5, data: Optional[bytes] = None,
              method: Optional[str] = None) -> Any:
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        raw = resp.read().decode("utf-8")
        return json.loads(raw or "{}")


def http_text(url: str, timeout: float = 120, data: Optional[bytes] = None,
              method: Optional[str] = None) -> tuple[int, str]:
    """POST/GET returning (status, text); Patroni's /switchover replies plain
    text rather than JSON."""
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:  # noqa: no:B? - surface body
        return exc.code, exc.read().decode("utf-8", "replace")


def project_python() -> str:
    return os.environ.get("INV_PYTHON", "/usr/bin/python3")


def subprocess_env() -> Dict[str, str]:
    rp = runtime_paths()
    env = dict(os.environ)
    pp = "{0}:/workspace/inventory_migration:/workspace".format(rp["pylibs"])
    env["PYTHONPATH"] = pp + (":" + env["PYTHONPATH"] if env.get("PYTHONPATH")
                               else "")
    env["LD_LIBRARY_PATH"] = rp["libdir"] + (
        ":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
    env.setdefault("LC_ALL", "C.UTF-8")
    env.setdefault("LANG", "C.UTF-8")
    return env


class PatroniCluster:
    def __init__(self, topo: ClusterTopology, root: Path):
        self.topo = topo
        self.root = Path(root) / topo.cid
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
        ctl = {"scope": topo.scope,
               "etcd": {"host": "127.0.0.1:{0}".format(topo.etcd_port)}}
        self.ctl_config.write_text(yaml.safe_dump(ctl), encoding="utf-8")

    # -- configuration ------------------------------------------------------
    def write_patroni_config(self, node) -> Path:
        rp = runtime_paths()
        hba = [
            "local   all             all                                     trust",
            "local   replication     all                                     trust",
            "host    all             all             127.0.0.1/32            trust",
            "host    replication     all             127.0.0.1/32            trust",
        ]
        params = {
            "wal_level": "replica",
            "max_wal_senders": 24,
            "max_replication_slots": 24,
            "wal_keep_size": 512,
            "hot_standby": "on",
            "log_min_messages": "warning",
            "max_connections": 200,
        }
        cfg: Dict[str, Any] = {
            "scope": self.topo.scope,
            "name": node.name,
            "restapi": {
                "listen": "127.0.0.1:{0}".format(node.api_port),
                "connect_address": "127.0.0.1:{0}".format(node.api_port),
            },
            "etcd": {"host": "127.0.0.1:{0}".format(self.topo.etcd_port)},
            "bootstrap": {
                "dcs": {
                    "ttl": 30,
                    "loop_wait": 1,
                    "retry_timeout": 5,
                    "maximum_lag_on_failover": 67108864,
                    # Synchronous replication gives the planned switchover and
                    # the offline proof a zero-RPO boundary.
                    "synchronous_mode": True,
                    "synchronous_mode_strict": False,
                    "postgresql": {
                        "use_pg_rewind": False,
                        "pg_hba": hba,
                        "parameters": params,
                    },
                },
                "initdb": [{"encoding": "UTF8"}, "data-checksums"],
            },
            "postgresql": {
                "listen": "127.0.0.1:{0}".format(node.pg_port),
                "connect_address": "127.0.0.1:{0}".format(node.pg_port),
                "data_dir": str(self.pgdata / node.name),
                "bin_dir": rp["pgbin"],
                "pg_hba": hba,
                "authentication": {
                    "superuser": {"username": self.topo.pguser},
                    "replication": {"username": self.topo.pguser},
                },
                "parameters": {
                    "unix_socket_directories": str(self.socks),
                    **params,
                },
            },
            "tags": {"noloadbalance": False, "clonefrom": False,
                     "nostream": False},
        }
        path = self.configs / "{0}.yml".format(node.name)
        path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
        return path

    # -- lifecycle ----------------------------------------------------------
    def start_etcd(self) -> None:
        if self.etcd_proc is not None and self.etcd_proc.poll() is None:
            return
        rp = runtime_paths()
        log = open(self.logs / "etcd.log", "wb")
        args = [
            rp["etcd"], "--name", "etcd-{0}".format(self.topo.cid),
            "--enable-v2=true",
            "--data-dir", str(self.etcd_data),
            "--listen-client-urls",
            "http://127.0.0.1:{0}".format(self.topo.etcd_port),
            "--advertise-client-urls",
            "http://127.0.0.1:{0}".format(self.topo.etcd_port),
            "--listen-peer-urls",
            "http://127.0.0.1:{0}".format(self.topo.etcd_peer_port),
            "--initial-advertise-peer-urls",
            "http://127.0.0.1:{0}".format(self.topo.etcd_peer_port),
            "--initial-cluster",
            "etcd-{0}=http://127.0.0.1:{1}".format(self.topo.cid,
                                                   self.topo.etcd_peer_port),
            "--auto-compaction-retention", "1",
        ]
        self.etcd_proc = subprocess.Popen(args, stdout=log,
                                          stderr=subprocess.STDOUT,
                                          env=subprocess_env(), cwd=str(self.root))
        wait_port("127.0.0.1", self.topo.etcd_port, timeout=30, desc="etcd")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                        "http://127.0.0.1:{0}/v2/keys/".format(
                            self.topo.etcd_port), timeout=2) as r:
                    if r.status in (200, 404):
                        return
            except Exception:  # noqa: BLE001
                time.sleep(0.5)
        raise RuntimeError("etcd v2 API not ready for {0}".format(self.topo.cid))

    def start_node(self, node) -> subprocess.Popen:
        config = self.write_patroni_config(node)
        log = open(self.logs / "patroni-{0}.log".format(node.name), "wb")
        proc = subprocess.Popen(
            [project_python(), "/workspace/patroni.py", str(config)],
            stdout=log, stderr=subprocess.STDOUT, env=subprocess_env(),
            cwd=str(self.root))
        self.procs[node.name] = proc
        return proc

    def start(self) -> None:
        self.start_etcd()
        for node in self.topo.nodes:
            self.start_node(node)

    def wait_pg(self, node, timeout: float = 180) -> None:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(
                    "host=127.0.0.1 port={0} user={1} dbname=postgres "
                    "sslmode=disable connect_timeout=3".format(
                        node.pg_port, self.topo.pguser))
                cur = conn.cursor()
                cur.execute("SELECT 1")
                conn.close()
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
                proc = self.procs.get(node.name)
                if proc and proc.poll() is not None:
                    raise RuntimeError(
                        "Patroni {0} exited; see {1}".format(
                            node.name, self.logs / ("patroni-{0}.log".format(
                                node.name))))
                time.sleep(0.5)
        raise TimeoutError("PG on {0}:{1} not ready: {2}".format(
            node.name, node.pg_port, last))

    def wait_role(self, node, role: str, timeout: float = 180) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: Dict[str, Any] = {}
        while time.monotonic() < deadline:
            try:
                last = http_json(
                    "http://127.0.0.1:{0}/patroni".format(node.api_port),
                    timeout=5)
                if last.get("state") == "running" and last.get("role") == role:
                    return last
            except Exception:  # noqa: BLE001
                pass
            proc = self.procs.get(node.name)
            if proc and proc.poll() is not None:
                raise RuntimeError("Patroni {0} exited early".format(node.name))
            time.sleep(0.7)
        raise TimeoutError("member {0} did not reach role={1}; last={2}".format(
            node.name, role, last))

    def wait_replica_streaming(self, node, timeout: float = 120) -> Dict[str, Any]:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(
                    "host=127.0.0.1 port={0} user={1} dbname=postgres "
                    "sslmode=disable connect_timeout=3".format(
                        node.pg_port, self.topo.pguser))
                cur = conn.cursor()
                cur.execute("SELECT pg_is_in_recovery()")
                in_rec = cur.fetchone()[0]
                cur.execute("SELECT status FROM pg_stat_wal_receiver")
                row = cur.fetchone()
                conn.close()
                if in_rec and row and row[0] == "streaming":
                    return {"in_recovery": True, "walreceiver": row[0]}
                last = {"in_recovery": in_rec,
                        "walreceiver": row and row[0]}
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
            time.sleep(0.5)
        raise TimeoutError("replica {0} not streaming: {1}".format(node.name, last))

    def wait_healthy(self) -> Dict[str, Any]:
        primary = self.topo.nodes[0]
        for n in self.topo.nodes:
            self.wait_pg(n)
        roles = {}
        for n in self.topo.nodes:
            roles[n.name] = self.wait_role(n, "primary" if n == self._initial_primary()
                                           else "replica")
        for n in self.topo.nodes[1:]:
            self.wait_replica_streaming(n)
        return roles

    def _initial_primary(self):
        return self.topo.nodes[0]

    def api(self, node, endpoint: str = "", method: Optional[str] = None,
            data: Optional[bytes] = None, timeout: float = 10) -> Any:
        url = "http://127.0.0.1:{0}/{1}".format(node.api_port,
                                                 endpoint.strip("/"))
        return http_json(url, timeout=timeout, data=data, method=method)

    def switchover(self, leader_name: str, candidate_name: str,
                   timeout: float = 120) -> Dict[str, Any]:
        """Trigger a planned Patroni switchover via the REST API.

        Patroni's POST /switchover requires both ``leader`` (the current
        primary) and ``candidate``; the request is sent to the leader's API
        and the handler polls until the handover completes.
        """
        leader = next(n for n in self.topo.nodes if n.name == leader_name)
        payload = json.dumps({"leader": leader_name,
                              "candidate": candidate_name}).encode("utf-8")
        status, text = http_text(
            "http://127.0.0.1:{0}/switchover".format(leader.api_port),
            timeout=timeout, data=payload, method="POST")
        if status != 200:
            raise RuntimeError("switchover HTTP {0}: {1}".format(
                status, text[:500]))
        return {"status": status, "text": text.strip()}

    def reload_patroni(self, node) -> Any:
        return self.api(node, "reload", method="POST", data=b"{}", timeout=10)

    # -- SQL helpers --------------------------------------------------------
    def connect(self, node, dbname: str = "postgres"):
        import psycopg2
        return psycopg2.connect(
            "host=127.0.0.1 port={0} user={1} dbname={2} sslmode=disable "
            "connect_timeout=5".format(node.pg_port, self.topo.pguser, dbname))

    def execute(self, node, sql: str, dbname: str = "postgres",
                params: Any = None, fetch: bool = False) -> List[Any]:
        conn = self.connect(node, dbname)
        try:
            cur = conn.cursor()
            cur.execute(sql, params or ())
            rows = cur.fetchall() if fetch and cur.description else []
            conn.commit()
            return rows
        finally:
            conn.close()

    def create_database(self, name: str) -> None:
        exists = self.execute(self.topo.nodes[0],
                              "SELECT 1 FROM pg_database WHERE datname=%s",
                              params=(name,), fetch=True)
        if not exists:
            conn = self.connect(self.topo.nodes[0], "postgres")
            conn.autocommit = True
            try:
                conn.cursor().execute('CREATE DATABASE "{0}"'.format(name))
            finally:
                conn.close()

    def ctl(self, args: List[str], timeout: float = 120) -> subprocess.CompletedProcess:
        cmd = [project_python(), "/workspace/patronictl.py", "-c",
               str(self.ctl_config)] + args
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=subprocess_env(), cwd=str(self.root),
                              timeout=timeout, text=True)

    # -- teardown / restart -------------------------------------------------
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

    def stop_etcd(self) -> None:
        if self.etcd_proc is not None and self.etcd_proc.poll() is None:
            self.etcd_proc.terminate()
            try:
                self.etcd_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.etcd_proc.kill()
                self.etcd_proc.wait(timeout=10)

    def stop_all(self) -> None:
        for n in self.topo.nodes:
            with _suppress():
                self.stop_node(n.name)
        self.stop_etcd()
        for n in self.topo.nodes:
            with _suppress():
                if port_open("127.0.0.1", n.pg_port, 0.2):
                    subprocess.call(
                        [runtime_paths()["pgbin"] + "/pg_ctl", "stop",
                         "-D", str(self.pgdata / n.name), "-m", "immediate",
                         "-w", "-t", "20"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                        env=subprocess_env())

    def start_again(self) -> None:
        """Restart etcd + Patroni nodes against the persisted data dirs."""
        self.start_etcd()
        for n in self.topo.nodes:
            self.procs.pop(n.name, None)
            self.start_node(n)


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True
