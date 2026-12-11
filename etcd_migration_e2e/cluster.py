"""Process-isolated supervision for the etcd-migration E2E scenario.

Mirrors the containerized topology of the task:

* ``old-etcd`` serves the selected Patroni cluster under ``source-ns/main``;
* ``new-etcd`` serves an initially empty ``target-ns/main`` (the migration
  destination) AND an already-existing decoy cluster under ``decoy-ns/main``
  with the same scope and member names;
* the selected cluster has three members (``primary``, ``replica1``,
  ``replica2``) with PostgreSQL + Patroni on distinct loopback ports.

No Docker/root is required; every node is a real local process.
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

from env import (DECOY_API_PORTS, DECOY_PG_PORTS, DECOY_NS, ETCD_BIN,
                 MEMBER_NAMES, PGBIN, PGUSER, PYTHON, REPO,
                 SELECTED_API_PORTS, SELECTED_PG_PORTS, SOURCE_NS, TARGET_NS,
                 env_for_subprocess)


def port_open(host: str, port: int, timeout: float = 0.4) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, port)) == 0


def wait_port(host: str, port: int, timeout: float = 60, desc: str = 'port') -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_open(host, port):
            return
        time.sleep(0.25)
    raise TimeoutError('timed out waiting for {0} {1}:{2}'.format(desc, host, port))


def http_json(url: str, timeout: float = 5) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # loopback test only
        return json.loads(resp.read().decode('utf-8') or '{}')


def wait_http(url: str, predicate, timeout: float = 120, interval: float = 0.7) -> Any:
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        try:
            last = http_json(url)
            if predicate(last):
                return last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise TimeoutError('condition not met for {0}; last={1}'.format(url, last))


class EtcdProcess:
    def __init__(self, name: str, port: int, peer_port: int, data_dir: Path, log_path: Path):
        self.name = name
        self.port = port
        self.peer_port = peer_port
        self.data_dir = data_dir
        self.log_path = log_path
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        log = open(self.log_path, 'wb')
        args = [
            ETCD_BIN, '--name', self.name,
            '--data-dir', str(self.data_dir),
            '--listen-client-urls', 'http://127.0.0.1:{0}'.format(self.port),
            '--advertise-client-urls', 'http://127.0.0.1:{0}'.format(self.port),
            '--listen-peer-urls', 'http://127.0.0.1:{0}'.format(self.peer_port),
            '--initial-advertise-peer-urls', 'http://127.0.0.1:{0}'.format(self.peer_port),
            '--initial-cluster', '{0}=http://127.0.0.1:{1}'.format(self.name, self.peer_port),
            '--auto-compaction-retention', '24',
            '--heartbeat-interval', '100',
            '--election-timeout', '1000',
        ]
        self.proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                                     env=env_for_subprocess(), cwd=str(self.data_dir.parent))
        wait_port('127.0.0.1', self.port, timeout=30, desc='etcd client')
        wait_http('http://127.0.0.1:{0}/version'.format(self.port),
                  lambda v: bool(v.get('etcdserver')), timeout=20)

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)

    def kill(self) -> None:
        """Hard stop to simulate disconnecting the old etcd."""
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass


@dataclass
class ClusterSpec:
    cid: str
    scope: str
    namespace: str
    etcd_port: int
    root: Path
    pg_ports: Dict[str, int]
    api_ports: Dict[str, int]
    member_names: List[str] = field(default_factory=lambda: list(MEMBER_NAMES))
    ttl: int = 30
    loop_wait: int = 2


class PatroniCluster:
    """A 3-member etcd3 Patroni/PostgreSQL cluster."""

    def __init__(self, spec: ClusterSpec):
        self.spec = spec
        self.root = spec.root / spec.cid
        self.configs_dir = self.root / 'configs'
        self.logs_dir = self.root / 'logs'
        self.pgdata_dir = self.root / 'pgdata'
        self.socks_dir = self.root / 'socks'
        for d in (self.configs_dir, self.logs_dir, self.pgdata_dir, self.socks_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.procs: Dict[str, subprocess.Popen] = {}
        self._log_files: Dict[str, Any] = {}

    def config_path(self, name: str) -> Path:
        return self.configs_dir / '{0}.yml'.format(name)

    def write_config(self, name: str, namespace: Optional[str] = None,
                     etcd_port: Optional[int] = None) -> Path:
        s = self.spec
        ns = namespace or s.namespace
        ep = etcd_port or s.etcd_port
        hba = [
            'local all all trust',
            'local replication all trust',
            'host all all 127.0.0.1/32 trust',
            'host replication all 127.0.0.1/32 trust',
        ]
        cfg: Dict[str, Any] = {
            'scope': s.scope,
            'name': name,
            'namespace': ns,
            'restapi': {
                'listen': '127.0.0.1:{0}'.format(s.api_ports[name]),
                'connect_address': '127.0.0.1:{0}'.format(s.api_ports[name]),
            },
            'etcd3': {'hosts': ['127.0.0.1:{0}'.format(ep)]},
            'bootstrap': {
                'dcs': {
                    'ttl': s.ttl,
                    'loop_wait': s.loop_wait,
                    'retry_timeout': 5,
                    'maximum_lag_on_failover': 1048576,
                    'postgresql': {
                        'use_pg_rewind': False,
                        'pg_hba': hba,
                        'parameters': {
                            'wal_level': 'replica',
                            'max_wal_senders': 16,
                            'max_replication_slots': 16,
                            'wal_keep_size': 64,
                            'hot_standby': 'on',
                            'log_min_messages': 'warning',
                        },
                    },
                },
                'initdb': [{'encoding': 'UTF8'}, 'data-checksums'],
            },
            'postgresql': {
                'listen': '127.0.0.1:{0}'.format(s.pg_ports[name]),
                'connect_address': '127.0.0.1:{0}'.format(s.pg_ports[name]),
                'data_dir': str(self.pgdata_dir / name),
                'bin_dir': PGBIN,
                'pg_hba': hba,
                'authentication': {'superuser': {'username': PGUSER},
                                   'replication': {'username': PGUSER}},
                'parameters': {
                    'unix_socket_directories': str(self.socks_dir),
                    'max_wal_senders': 16,
                    'max_replication_slots': 16,
                    'wal_keep_size': 64,
                },
            },
            'tags': {'noloadbalance': False, 'clonefrom': False, 'nostream': False},
        }
        path = self.config_path(name)
        with open(path, 'w', encoding='utf-8') as f:
            yaml.safe_dump(cfg, f, sort_keys=False)
        return path

    def start_member(self, name: str) -> subprocess.Popen:
        self.write_config(name)
        log_f = open(self.logs_dir / 'patroni-{0}.log'.format(name), 'wb')
        self._log_files[name] = log_f
        proc = subprocess.Popen([PYTHON, os.path.join(REPO, 'patroni.py'),
                                  str(self.config_path(name))],
                                 stdout=log_f, stderr=subprocess.STDOUT,
                                 env=env_for_subprocess(), cwd=str(self.root))
        self.procs[name] = proc
        return proc

    def api_url(self, name: str, path: str = '') -> str:
        return 'http://127.0.0.1:{0}/{1}'.format(self.spec.api_ports[name], path.strip('/'))

    def pg_dsn(self, name: str, dbname: str = 'postgres') -> str:
        return 'host=127.0.0.1 port={0} user={1} dbname={2} connect_timeout=10'.format(
            self.spec.pg_ports[name], PGUSER, dbname)

    def wait_api(self, name: str, timeout: float = 120) -> Dict[str, Any]:
        return wait_http(self.api_url(name, 'patroni'),
                         lambda v: isinstance(v, dict) and v.get('state') == 'running',
                         timeout=timeout)

    def wait_role(self, name: str, role: str, timeout: float = 180) -> Dict[str, Any]:
        return wait_http(self.api_url(name, 'patroni'),
                         lambda v: isinstance(v, dict) and v.get('state') == 'running'
                         and v.get('role') == role, timeout=timeout)

    def wait_streaming(self, name: str, timeout: float = 120) -> None:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(self.pg_dsn(name))
                cur = conn.cursor()
                cur.execute('SELECT pg_is_in_recovery(), status FROM pg_stat_wal_receiver')
                row = cur.fetchone()
                conn.close()
                if row and row[0] is True and row[1] == 'streaming':
                    return
                last = row
            except Exception as e:  # noqa: BLE001
                last = e
                proc = self.procs.get(name)
                if proc and proc.poll() is not None:
                    raise RuntimeError('Patroni {0} exited; see {1}'.format(
                        name, self.logs_dir / 'patroni-{0}.log'.format(name))) from e
            time.sleep(0.8)
        raise TimeoutError('member {0} not streaming: {1}'.format(name, last))

    def stop_member(self, name: str, timeout: float = 40) -> None:
        proc = self.procs.get(name)
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)

    def stop_all(self) -> None:
        for name in list(self.procs):
            with _suppress():
                self.stop_member(name, timeout=25)
        for f in self._log_files.values():
            with _suppress():
                f.close()
        # Safety net: stop any postgres still listening on the cluster ports.
        for name, port in self.spec.pg_ports.items():
            if port_open('127.0.0.1', port, 0.2):
                with _suppress():
                    subprocess.call([os.path.join(PGBIN, 'pg_ctl'), 'stop',
                                     '-D', str(self.pgdata_dir / name), '-m', 'immediate',
                                     '-w', '-t', '20'],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def REPO_ROOT() -> str:
    return os.environ.get('EM_REPO', '/workspace')


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True


def build_topology(run_path: Path) -> Dict[str, Any]:
    """Create (but do not start) the full two-etcd / two-cluster topology."""
    old_etcd = EtcdProcess('old-etcd', 24001, 24002, run_path / 'old-etcd-data',
                           run_path / 'logs' / 'old-etcd.log')
    new_etcd = EtcdProcess('new-etcd', 24101, 24102, run_path / 'new-etcd-data',
                           run_path / 'logs' / 'new-etcd.log')
    selected = PatroniCluster(ClusterSpec(
        cid='selected', scope='main', namespace=SOURCE_NS, etcd_port=24001,
        root=run_path, pg_ports=dict(SELECTED_PG_PORTS), api_ports=dict(SELECTED_API_PORTS)))
    decoy = PatroniCluster(ClusterSpec(
        cid='decoy', scope='main', namespace=DECOY_NS, etcd_port=24101,
        root=run_path, pg_ports=dict(DECOY_PG_PORTS), api_ports=dict(DECOY_API_PORTS)))
    return {'old_etcd': old_etcd, 'new_etcd': new_etcd,
            'selected': selected, 'decoy': decoy}
