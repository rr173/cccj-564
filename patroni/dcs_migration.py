"""Runtime DCS backend migration for a running Patroni member.

Changing ``etcd3.hosts`` (or the DCS ``namespace``) in the configuration
file and issuing ``POST /reload`` is not sufficient to move a live member to
another etcd cluster: the :class:`~patroni.dcs.AbstractDCS` object (and the
etcd client inside it) is constructed once in ``Patroni.__init__`` and the
reload path only refreshes timing/retry settings.  A process restart would
also restart PostgreSQL and take the REST API down, which is unacceptable
while clients keep issuing ``PATCH /config`` and the primary keeps accepting
writes.

``DcsMigrationManager`` performs the switch *inside the running process*:

1. the migration orchestrator has already copied the whole
   ``<namespace>/<scope>`` keyspace from the old etcd to the destination;
2. the manager builds a brand-new DCS client for the destination and verifies
   that the copied cluster identity (``initialize``/system identifier) matches
   the one this member currently knows;
3. all long-lived references to the DCS (the daemon, the HA loop and the
   failsafe helper) are atomically repointed at the new client;
4. the old client's watch stream is interrupted and the HA loop is woken so
   the member immediately re-registers and renews its locks in the new store.

PostgreSQL is never touched and the REST server keeps serving on the same
socket throughout.  The operation is idempotent on ``id`` and safe to drive
member by member (replicas first, primary last).
"""
from __future__ import annotations

import copy
import json
import logging
import os
import tempfile
import threading
import time
import uuid
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger(__name__)

#: DCS configuration section names understood by Patroni.  Only the target
#: section is retained in the temporary config used to build the new client.
_DCS_SECTIONS = ('etcd3', 'etcd', 'consul', 'zookeeper', 'kubernetes', 'raft')

_STATE_IDLE = 'idle'
_STATE_SWITCHING = 'switching'
_STATE_COMPLETED = 'completed'
_STATE_FAILED = 'failed'


class DcsMigrationError(Exception):
    """Deterministic migration rejection with an HTTP-ish status."""

    def __init__(self, reason: str, message: str, status: int = 400, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.reason = reason
        self.status = status
        self.details = details or {}


class DcsMigrationManager:
    """Per-member runtime switch of the DCS backend."""

    def __init__(self, patroni: Any):
        self.patroni = patroni
        self._lock = threading.RLock()
        self._state: str = _STATE_IDLE
        self._record: Dict[str, Any] = {}
        self._active: Dict[str, Any] = self._describe_dcs(getattr(patroni, 'dcs', None))

    # ------------------------------------------------------------------ status
    def _describe_dcs(self, dcs: Any, *, namespace: Optional[str] = None,
                      endpoints: Optional[list] = None) -> Dict[str, Any]:
        if dcs is None:
            return {}
        section_name = self._section_name_for(dcs)
        info: Dict[str, Any] = {
            'dcs_class': type(dcs).__name__,
            'prefix': getattr(dcs, '_base_path', None),
            'namespace': namespace,
            'scope': self.patroni.config.get('scope'),
            'endpoints': endpoints or self._client_endpoints(dcs),
            'dcs': section_name,
        }
        if info['namespace'] is None:
            info['namespace'] = self.patroni.config.get('namespace')
        if not info['endpoints'] and section_name:
            section = self.patroni.config.get(section_name)
            if isinstance(section, dict):
                info['endpoints'] = section.get('hosts') or ([section['host']] if section.get('host') else None)
        return info

    @staticmethod
    def _client_endpoints(dcs: Any) -> Optional[list]:
        """Best-effort read of the endpoints the DCS client is configured with."""
        client = getattr(dcs, '_client', None)
        if client is None:
            return None
        for attr in ('_machines_cache', '_machines'):
            machines = getattr(client, attr, None)
            if machines:
                eps: list = []
                for machine in machines:
                    if isinstance(machine, str):
                        eps.append(machine)
                    elif isinstance(machine, dict):
                        eps.append(machine.get('url') or machine.get('clientURL') or machine.get('host'))
                    elif machine is not None:
                        eps.append(str(machine))
                eps = [e for e in eps if e]
                if eps:
                    return eps
        base_uri = getattr(client, '_base_uri', None)
        return [base_uri] if base_uri else None

    @staticmethod
    def _section_name_for(dcs: Any) -> Optional[str]:
        name = type(dcs).__name__
        if name == 'Etcd3':
            return 'etcd3'
        if name == 'Etcd':
            return 'etcd'
        if name == 'Consul':
            return 'consul'
        if name == 'ZooKeeper':
            return 'zookeeper'
        if name == 'Kubernetes':
            return 'kubernetes'
        return None

    def status_dict(self) -> Dict[str, Any]:
        with self._lock:
            return {
                'state': self._state,
                'record': copy.deepcopy(self._record),
                'active_dcs': copy.deepcopy(self._active),
                'member': self.patroni.config.get('name'),
                'scope': self.patroni.config.get('scope'),
                'namespace': self.patroni.config.get('namespace'),
                'ts': time.time(),
            }

    # ----------------------------------------------------------------- switch
    def migrate(self, request: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        """Validate and perform the runtime DCS switch.

        :returns: ``(http_status, payload)`` ready for the REST handler.
        """
        if not isinstance(request, dict):
            raise DcsMigrationError('bad_request', 'request body must be a JSON object')

        mid = str(request.get('id') or ('dcs-migrate-' + uuid.uuid4().hex[:12]))

        with self._lock:
            # Idempotent replay of the same migration request.
            if self._record.get('id') == mid and self._state == _STATE_COMPLETED:
                return 200, self.status_dict()
            if self._state == _STATE_SWITCHING:
                if self._record.get('id') == mid:
                    return 202, self.status_dict()
                raise DcsMigrationError('migration_in_progress',
                                        'another DCS migration is active on this member', status=409,
                                        details={'active_id': self._record.get('id')})

            self._state = _STATE_SWITCHING
            self._record = {
                'id': mid,
                'started_at': time.time(),
                'request': self._redact(request),
                'steps': [],
            }

        try:
            result = self._do_switch(request, mid)
        except DcsMigrationError as e:
            self._fail(mid, e.reason, str(e), e.details)
            return e.status, {'ok': False, 'id': mid, 'reason': e.reason, 'error': str(e),
                              'details': e.details, **self.status_dict()}
        except Exception as e:  # noqa: BLE001 - report any failure to the caller
            logger.exception('DCS migration failed on member %s', self.patroni.config.get('name'))
            self._fail(mid, 'switch_failed', '{0}: {1}'.format(type(e).__name__, e))
            return 500, {'ok': False, 'id': mid, 'reason': 'switch_failed',
                         'error': '{0}: {1}'.format(type(e).__name__, e), **self.status_dict()}

        with self._lock:
            self._state = _STATE_COMPLETED
            self._record['completed_at'] = time.time()
            self._record['result'] = result
            self._active = self._describe_dcs(self.patroni.dcs)
            payload = self.status_dict()
        payload['ok'] = True
        payload['id'] = mid
        payload['switch'] = result
        logger.info('DCS migration completed on member %s: %s -> %s',
                    self.patroni.config.get('name'), result.get('from'), result.get('to'))
        return 200, payload

    def _fail(self, mid: str, reason: str, message: str, details: Optional[Dict[str, Any]] = None) -> None:
        with self._lock:
            self._state = _STATE_FAILED
            self._record['failed_at'] = time.time()
            self._record['reason'] = reason
            self._record['error'] = message
            if details:
                self._record['details'] = details

    # ------------------------------------------------------------- internals
    def _build_target_config(self, request: Dict[str, Any]) -> Tuple[Dict[str, Any], str, str]:
        patroni_config = self.patroni.config
        current_dcs = getattr(self.patroni, 'dcs', None)
        current_section = self._section_name_for(current_dcs) or 'etcd3'
        section_name = str(request.get('dcs') or current_section)
        if section_name not in _DCS_SECTIONS:
            raise DcsMigrationError('unsupported_dcs', 'unsupported DCS type: {0}'.format(section_name))

        namespace = str(request.get('namespace') or patroni_config.get('namespace') or 'service')
        scope = str(request.get('scope') or patroni_config['scope'])
        name = str(patroni_config['name'])

        # Config is a ConfigHandler (not a plain dict); Config.copy() returns
        # a deep copy of the effective configuration mapping.
        new_config = patroni_config.copy()
        # Never let get_dcs pick a different (e.g. v2 etcd) section.
        for key in list(new_config.keys()):
            if key in _DCS_SECTIONS and key != section_name:
                new_config.pop(key, None)

        section = new_config.get(section_name)
        if not isinstance(section, dict):
            section = {}
            new_config[section_name] = section

        # Endpoint selection: explicit hosts list wins, then endpoint/host.
        hosts = request.get('hosts') or request.get('endpoints')
        if hosts is not None:
            if isinstance(hosts, str):
                hosts = [hosts]
            if not isinstance(hosts, list) or not hosts:
                raise DcsMigrationError('bad_request', 'hosts must be a non-empty list')
            section['hosts'] = [str(h) for h in hosts]
            section.pop('host', None)
        elif request.get('host'):
            section['host'] = str(request['host'])
            if request.get('port'):
                section['port'] = int(request['port'])
            section.pop('hosts', None)
        elif not section.get('hosts') and not section.get('host'):
            raise DcsMigrationError('bad_request',
                                   'destination etcd addresses are required (hosts/host)')

        # Credentials/TLS passthrough for the destination when provided.
        for key in ('username', 'password', 'cacert', 'cert', 'key', 'token'):
            if key in request:
                section[key] = request[key]

        new_config['namespace'] = namespace
        new_config['scope'] = scope
        new_config['name'] = name
        # Timing/lock settings stay consistent with the running cluster.
        for key in ('ttl', 'loop_wait', 'retry_timeout'):
            if key in patroni_config:
                new_config[key] = patroni_config[key]
        return new_config, section_name, namespace

    def _persist_config_file(self, request: Dict[str, Any], section_name: str,
                             namespace: str, section: Dict[str, Any]) -> Optional[str]:
        if not request.get('persist_config'):
            return None
        config_file = getattr(self.patroni.config, 'config_file', None)
        if not config_file or not os.path.exists(config_file):
            raise DcsMigrationError('config_file_unavailable',
                                    'cannot persist new DCS config: config file {0} not found'.format(config_file),
                                    status=500)
        try:
            import yaml  # Patroni already depends on PyYAML
            with open(config_file, 'r', encoding='utf-8') as f:
                on_disk = yaml.safe_load(f) or {}
            if not isinstance(on_disk, dict):
                raise ValueError('configuration file is not a mapping')
            on_disk['namespace'] = namespace
            disk_section = on_disk.get(section_name)
            if not isinstance(disk_section, dict):
                disk_section = {}
                on_disk[section_name] = disk_section
            # Persist only connection-relevant keys, preserving any other
            # (TLS/auth) keys already present in the file.
            for key in ('hosts', 'host', 'port', 'protocol', 'username', 'password',
                        'cacert', 'cert', 'key'):
                if key in section:
                    disk_section[key] = section[key]
            directory = os.path.dirname(os.path.abspath(config_file))
            fd, tmp_path = tempfile.mkstemp(prefix='.patroni-config-', dir=directory)
            try:
                with os.fdopen(fd, 'w', encoding='utf-8') as f:
                    yaml.safe_dump(on_disk, f, default_flow_style=False, sort_keys=False)
                try:
                    mode = os.stat(config_file).st_mode
                    os.chmod(tmp_path, mode)
                except OSError:
                    pass
                os.replace(tmp_path, config_file)
            except BaseException:
                with __import__('contextlib').suppress(OSError):
                    os.unlink(tmp_path)
                raise
            logger.info('Persisted new %s endpoints/namespace to %s', section_name, config_file)
            return config_file
        except DcsMigrationError:
            raise
        except Exception as e:  # noqa: BLE001
            raise DcsMigrationError('config_persist_failed',
                                     'failed to rewrite {0}: {1}'.format(config_file, e), status=500) from e

    def _do_switch(self, request: Dict[str, Any], mid: str) -> Dict[str, Any]:
        from patroni.dcs import get_dcs

        new_config, section_name, namespace = self._build_target_config(request)
        target_section = new_config[section_name]
        old_dcs = self.patroni.dcs
        old_info = self._describe_dcs(old_dcs)

        # Build and verify the destination client BEFORE touching live refs.
        try:
            new_dcs = get_dcs(new_config)
        except Exception as e:  # noqa: BLE001
            raise DcsMigrationError('dcs_build_failed',
                                    'cannot build destination DCS client: {0}: {1}'.format(
                                        type(e).__name__, e), status=502) from e

        try:
            new_cluster = new_dcs.get_cluster()
        except Exception as e:  # noqa: BLE001
            self._retire_dcs(new_dcs)
            raise DcsMigrationError('destination_unreachable',
                                    'cannot read cluster state from destination: {0}: {1}'.format(
                                        type(e).__name__, e), status=502) from e

        old_cluster = None
        try:
            old_cluster = old_dcs.get_cluster()
        except Exception:  # noqa: BLE001 - cached cluster is enough for the gate
            old_cluster = getattr(old_dcs, 'cluster', None)

        old_sysid = getattr(old_cluster, 'initialize', None) if old_cluster else None
        new_sysid = getattr(new_cluster, 'initialize', None) if new_cluster else None
        if not new_sysid:
            self._retire_dcs(new_dcs)
            raise DcsMigrationError(
                'destination_cluster_absent',
                'destination namespace/prefix has no Patroni cluster identity (initialize key); '
                'copy the source keyspace before switching members', status=409,
                details={'prefix': getattr(new_dcs, '_base_path', None)})
        if old_sysid and new_sysid and str(old_sysid) != str(new_sysid):
            self._retire_dcs(new_dcs)
            raise DcsMigrationError(
                'identity_mismatch',
                'destination cluster identity {0!r} does not match source {1!r}; refusing to switch'.format(
                    new_sysid, old_sysid), status=409,
                details={'source_sysid': old_sysid, 'destination_sysid': new_sysid})

        member_names = sorted(m.name for m in (new_cluster.members or []))
        leader_name = new_cluster.leader.name if new_cluster.leader else None

        # Durable local configuration first (best effort, requested by operator).
        config_file = self._persist_config_file(request, section_name, namespace, target_section)

        # Atomic repoint of every long-lived DCS reference.  The Config
        # object is not mutable via item assignment; its in-memory effective
        # mapping keeps the old connection section, but every DCS operation
        # goes through the swapped object above.  When the config file was
        # persisted, a later SIGHUP/restart picks up the new endpoints; for
        # good measure refresh the effective configuration from disk here.
        ha = getattr(self.patroni, 'ha', None)
        with self._lock:
            self.patroni.dcs = new_dcs
            if ha is not None:
                ha.dcs = new_dcs
                failsafe = getattr(ha, '_failsafe', None)
                if failsafe is not None:
                    failsafe._dcs = new_dcs
        if config_file:
            with __import__('contextlib').suppress(Exception):
                self.patroni.config.reload_local_configuration()

        # The old client is no longer referenced by the HA loop or the API.
        self._retire_dcs(old_dcs)

        # Wake the HA loop so the member publishes itself in the new store now.
        try:
            if ha is not None:
                ha.wakeup()
        except Exception:  # noqa: BLE001
            logger.debug('HA wakeup after DCS switch failed', exc_info=True)
        try:
            new_dcs.event.set()
        except Exception:  # noqa: BLE001
            pass

        return {
            'id': mid,
            'from': old_info,
            'to': self._describe_dcs(new_dcs),
            'sysid': str(new_sysid),
            'leader': leader_name,
            'members': member_names,
            'config_file': config_file,
            'switched_at': time.time(),
        }

    @staticmethod
    def _retire_dcs(dcs: Any) -> None:
        """Best-effort shutdown of a replaced DCS client's background watcher."""
        if dcs is None:
            return
        try:
            client = getattr(dcs, '_client', None)
            kv_cache = getattr(client, '_kv_cache', None)
            if kv_cache is not None and hasattr(kv_cache, 'kill_stream'):
                kv_cache.kill_stream()
            close = getattr(client, 'close', None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001
                    pass
        except Exception:  # noqa: BLE001
            logger.debug('error while retiring old DCS client', exc_info=True)

    @staticmethod
    def _redact(request: Dict[str, Any]) -> Dict[str, Any]:
        safe = dict(request)
        for key in ('password', 'token', 'key'):
            if key in safe:
                safe[key] = '***redacted***'
        return safe
