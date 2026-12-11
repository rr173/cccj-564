"""Process-isolated Patroni/PostgreSQL/etcd cluster supervisor for the E2E.

Each "cluster" is a fully isolated set of local processes on loopback with
distinct ports, data directories and an etcd instance.  This mirrors the
containerized deployment used by the Docker Compose harness, but runs without a
container runtime in the evaluation environment.
"""
import json
import os
import signal
import socket
import subprocess
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from env import ETCD_BIN, PGBIN, PATRONICTL_PY, PATRONI_PY, PGUSER, PYTHON, env_for_subprocess


@dataclass
class MemberSpec:
    name: str
    pg_port: int
    api_port: int
    replicatefrom: Optional[str] = None
    #: Published REST endpoint port.  Differs from api_port when a fault proxy
    #: sits in front of this member's Patroni API.
    api_publish_port: Optional[int] = None

    @property
    def published_api_port(self) -> int:
        return self.api_publish_port or self.api_port


@dataclass
class ClusterSpec:
    cid: str
    scope: str
    base_dir: Path
    etcd_port: int
    etcd_peer_port: int
    members: List[MemberSpec] = field(default_factory=list)

    @property
    def root(self) -> Path:
        return self.base_dir / self.cid

    def member(self, name: str) -> MemberSpec:
        return next(m for m in self.members if m.name == name)


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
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
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 (loopback test)
        return json.loads(resp.read().decode('utf-8') or '{}')


class ClusterHarness:
    def __init__(self, spec: ClusterSpec):
        self.spec = spec
        self.root = spec.root
        self.configs_dir = self.root / 'configs'
        self.logs_dir = self.root / 'logs'
        self.pgdata_dir = self.root / 'pgdata'
        self.socks_dir = self.root / 'socks'
        self.etcd_data = self.root / 'etcd-data'
        self.ctl_config = self.configs_dir / 'patronictl.yml'
        self.procs: Dict[str, subprocess.Popen] = {}
        self.etcd_proc: Optional[subprocess.Popen] = None
        self.proxy_procs: List[subprocess.Popen] = []
        for d in (self.configs_dir, self.logs_dir, self.pgdata_dir, self.socks_dir,
                  self.etcd_data):
            d.mkdir(parents=True, exist_ok=True)
        self._write_ctl_config()

    # -- configuration -----------------------------------------------------
    def _write_ctl_config(self) -> None:
        cfg = {'scope': self.spec.scope,
               'etcd': {'host': '127.0.0.1:{0}'.format(self.spec.etcd_port)}}
        with open(self.ctl_config, 'w', encoding='utf-8') as f:
            yaml.safe_dump(cfg, f)

    def patroni_config_path(self, m: MemberSpec) -> Path:
        return self.configs_dir / '{0}.yml'.format(m.name)

    def write_patroni_config(self, m: MemberSpec) -> Path:
        hba = [
            'local all all trust',
            'local replication all trust',
            'host all all 127.0.0.1/32 trust',
            'host replication all 127.0.0.1/32 trust',
        ]
        cfg: Dict[str, Any] = {
            'scope': self.spec.scope,
            'name': m.name,
            'restapi': {
                'listen': '127.0.0.1:{0}'.format(m.api_port),
                'connect_address': '127.0.0.1:{0}'.format(m.published_api_port),
            },
            'etcd': {'host': '127.0.0.1:{0}'.format(self.spec.etcd_port)},
            'bootstrap': {
                'dcs': {
                    'ttl': 30,
                    'loop_wait': 2,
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
                'listen': '127.0.0.1:{0}'.format(m.pg_port),
                'connect_address': '127.0.0.1:{0}'.format(m.pg_port),
                'data_dir': str(self.pgdata_dir / m.name),
                'bin_dir': PGBIN,
                'pg_hba': hba,
                'authentication': {
                    'superuser': {'username': PGUSER},
                    'replication': {'username': PGUSER},
                },
                'parameters': {
                    'unix_socket_directories': str(self.socks_dir),
                    'max_wal_senders': 16,
                    'max_replication_slots': 16,
                    'wal_keep_size': 64,
                },
            },
            'tags': {'noloadbalance': False, 'clonefrom': False, 'nostream': False},
        }
        if m.replicatefrom:
            cfg['tags']['replicatefrom'] = m.replicatefrom
        path = self.patroni_config_path(m)
        with open(path, 'w', encoding='utf-8') as f:
            yaml.safe_dump(cfg, f, sort_keys=False)
        return path

    def pg_dsn(self, m: MemberSpec) -> str:
        return ('host=127.0.0.1 port={0} user={1} dbname=postgres connect_timeout=5'
                .format(m.pg_port, PGUSER))

    def api_url(self, m: MemberSpec, endpoint: str = '', real: bool = False) -> str:
        port = m.api_port if real else m.published_api_port
        return 'http://127.0.0.1:{0}/{1}'.format(port, endpoint.strip('/'))

    # -- process lifecycle -------------------------------------------------
    def _log_handle(self, name: str):
        return open(self.logs_dir / name, 'wb')

    def start_etcd(self) -> None:
        log = self._log_handle('etcd.log')
        args = [
            ETCD_BIN, '--name', 'etcd-{0}'.format(self.spec.cid),
            '--enable-v2=true',
            '--data-dir', str(self.etcd_data),
            '--listen-client-urls', 'http://127.0.0.1:{0}'.format(self.spec.etcd_port),
            '--advertise-client-urls', 'http://127.0.0.1:{0}'.format(self.spec.etcd_port),
            '--listen-peer-urls', 'http://127.0.0.1:{0}'.format(self.spec.etcd_peer_port),
            '--initial-advertise-peer-urls',
            'http://127.0.0.1:{0}'.format(self.spec.etcd_peer_port),
            '--initial-cluster',
            'etcd-{0}=http://127.0.0.1:{1}'.format(self.spec.cid, self.spec.etcd_peer_port),
            '--auto-compaction-retention', '1',
        ]
        self.etcd_proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                                           env=env_for_subprocess(), cwd=str(self.root))
        wait_port('127.0.0.1', self.spec.etcd_port, timeout=30, desc='etcd client')
        # Confirm the v2 API is serving.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                        'http://127.0.0.1:{0}/v2/keys/'.format(self.spec.etcd_port),
                        timeout=2) as r:
                    if r.status in (200, 404):
                        return
            except Exception:
                time.sleep(0.5)
        raise RuntimeError('etcd v2 API did not become ready for cluster {0}'.format(self.spec.cid))

    def start_patroni(self, m: MemberSpec) -> subprocess.Popen:
        config = self.write_patroni_config(m)
        log = self._log_handle('patroni-{0}.log'.format(m.name))
        proc = subprocess.Popen([PYTHON, PATRONI_PY, str(config)],
                                stdout=log, stderr=subprocess.STDOUT,
                                env=env_for_subprocess(), cwd=str(self.root))
        self.procs[m.name] = proc
        return proc

    def stop_patroni(self, name: str, timeout: float = 40) -> None:
        proc = self.procs.get(name)
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
        self.procs[name] = proc

    def restart_patroni(self, m: MemberSpec) -> None:
        """Restart the Patroni daemon (and therefore PostgreSQL) on a member."""
        self.stop_patroni(m.name)
        # Give the port a moment to be released.
        deadline = time.monotonic() + 10
        while port_open('127.0.0.1', m.api_port, 0.2) and time.monotonic() < deadline:
            time.sleep(0.2)
        self.start_patroni(m)

    def start_proxy(self, m: MemberSpec, listen_port: int, fault_id: Optional[str] = None,
                     log_name: Optional[str] = None) -> subprocess.Popen:
        log = self._log_handle(log_name or 'fault-proxy-{0}.log'.format(m.name))
        script = Path(__file__).parent / 'fault_proxy.py'
        args = [PYTHON, str(script), '--listen-host', '127.0.0.1',
                '--listen-port', str(listen_port), '--target-host', '127.0.0.1',
                '--target-port', str(m.api_port)]
        if fault_id:
            args += ['--fault-id', fault_id,
                     '--log', str(self.logs_dir / 'fault-proxy-events.jsonl')]
        proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                               env=env_for_subprocess(), cwd=str(self.root))
        self.proxy_procs.append(proc)
        wait_port('127.0.0.1', listen_port, timeout=10, desc='fault proxy')
        return proc

    def wait_pg(self, m: MemberSpec, timeout: float = 120) -> None:
        import psycopg2
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(self.pg_dsn(m), connect_timeout=3)
                conn.cursor().execute('SELECT 1')
                conn.close()
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
                if self.procs.get(m.name) and self.procs[m.name].poll() is not None:
                    raise RuntimeError('Patroni {0} exited prematurely; see {1}'.format(
                        m.name, self.logs_dir / 'patroni-{0}.log'.format(m.name))) from exc
                time.sleep(0.5)
        raise TimeoutError('PostgreSQL on {0}:{1} not ready: {2}'.format(m.name, m.pg_port, last))

    def wait_api_health(self, m: MemberSpec, timeout: float = 120, real: bool = True,
                        path: str = 'health') -> None:
        url = self.api_url(m, path, real=real)
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=3) as resp:
                    if resp.status == 200:
                        return
            except Exception as exc:  # noqa: BLE001
                last = exc
                time.sleep(0.5)
        raise TimeoutError('Patroni API {0} not healthy: {1}'.format(url, last))

    def wait_member_state(self, m: MemberSpec, role: Optional[str] = None,
                          timeout: float = 120) -> Dict[str, Any]:
        """Poll the live ``/patroni`` API until state=running and optional role."""
        deadline = time.monotonic() + timeout
        last = {}
        while time.monotonic() < deadline:
            try:
                last = http_json(self.api_url(m, 'patroni', real=True), timeout=5)
                if last.get('state') == 'running' and (role is None or last.get('role') == role):
                    return last
            except Exception:
                pass
            time.sleep(0.7)
        raise TimeoutError('member {0} did not reach role={1}; last={2}'.format(m.name, role, last))

    def ctl(self, args: List[str], timeout: float = 240) -> subprocess.CompletedProcess:
        cmd = [PYTHON, PATRONICTL_PY, '-c', str(self.ctl_config)] + args
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=env_for_subprocess(), cwd=str(self.root),
                              timeout=timeout, text=True)

    def ctl_handover(self, target: str, new_upstream: str, *extra: str,
                     timeout: float = 240) -> subprocess.CompletedProcess:
        args = ['handover', self.spec.scope, '--target', target,
                '--new-upstream', new_upstream, '--json',
                '--poll-interval', '0.5', '--timeout', str(timeout - 20)]
        args += list(extra)
        return self.ctl(args, timeout=timeout)

    def pg_execute(self, m: MemberSpec, sql: str, params: Any = None, timeout: float = 15,
                   fetch: bool = True) -> List[Any]:
        import psycopg2
        conn = psycopg2.connect(self.pg_dsn(m), connect_timeout=timeout)
        try:
            cur = conn.cursor()
            cur.execute(sql, params or ())
            conn.commit()
            return cur.fetchall() if fetch and cur.description else []
        finally:
            conn.close()

    def cleanup(self) -> None:
        for name in list(self.procs):
            with _suppress():
                self.stop_patroni(name, timeout=20)
        for proc in self.proxy_procs:
            with _suppress():
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
        if self.etcd_proc is not None:
            with _suppress():
                self.etcd_proc.terminate()
                try:
                    self.etcd_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.etcd_proc.kill()
        # Safety net: stop any postgres still listening via pg_ctl.
        for m in self.spec.members:
            with _suppress():
                if port_open('127.0.0.1', m.pg_port, 0.2):
                    subprocess.call([os.path.join(PGBIN, 'pg_ctl'), 'stop',
                                     '-D', str(self.pgdata_dir / m.name), '-m', 'immediate',
                                     '-w', '-t', '20'],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True
