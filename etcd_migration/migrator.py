"""Online Patroni DCS (etcd3) migration orchestration.

The migration moves one healthy Patroni cluster from one etcd cluster (and
namespace prefix) to an independent destination etcd without restarting
PostgreSQL or changing member roles:

* the complete ``<namespace>/<scope>`` keyspace is copied to the destination
  prefix (values only; lease attachments are deliberately not carried over);
* members are switched one at a time (replicas first, the primary last) through
  the Patroni runtime endpoint ``POST /dcs_migrate`` added by this task, which
  repoints the live DCS client in-process (no REST/PostgreSQL downtime);
* every switch is confirmed against ``GET /dcs_status`` and the destination
  keyspace;
* a final verification reports which etcd each member is managed by and whether
  identity, leader, members and configuration are present on the destination.

The class is transport-only: workload clients keep running against the
cluster during the whole procedure and are never asked to retry.
"""
from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .etcd_v3 import EtcdV3Client, EtcdV3Error, KeyValue, prefix_for

logger = logging.getLogger('etcd_migration')

MIGRATE_PATH = '/dcs_migrate'
STATUS_PATH = '/dcs_status'
PATRONI_PATH = '/patroni'
CONFIG_PATH = '/config'

#: Patroni roles as published by GET /patroni.
ROLE_PRIMARY = 'primary'
ROLE_REPLICA = 'replica'


class MigrationError(RuntimeError):
    def __init__(self, reason: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.reason = reason
        self.details = details or {}


def http_json(method: str, url: str, body: Optional[Dict[str, Any]] = None,
              timeout: float = 20.0) -> Tuple[int, Any]:
    """Small stdlib JSON HTTP helper returning ``(status, parsed)``."""
    data = None
    headers = {'User-Agent': 'patroni-etcd-migration/1.0'}
    if body is not None:
        data = json.dumps(body, separators=(',', ':')).encode('utf-8')
        headers['Content-Type'] = 'application/json'
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode('utf-8') or '{}'
            return resp.status, json.loads(raw)
    except urllib.error.HTTPError as e:
        raw = e.read().decode('utf-8', errors='replace')
        try:
            parsed = json.loads(raw or '{}')
        except ValueError:
            parsed = {'error': raw}
        return e.code, parsed
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        raise MigrationError('member_api_unreachable',
                             'cannot reach {0}: {1}'.format(url, e)) from e


def _rest_base(url: str) -> str:
    """Normalize a Patroni member URL to its REST base.

    Patroni publishes ``api_url`` in the DCS member record as the URL of the
    ``/patroni`` status endpoint (``RestApiServer.connection_string`` appends
    ``patroni``), e.g. ``http://host:8008/patroni``.  Management endpoints
    (``/config``, ``/dcs_migrate`` ...) live at the REST root, so strip that
    trailing status path.
    """
    base = (url or '').strip().rstrip('/')
    if base.endswith('/patroni'):
        base = base[: -len('/patroni')]
    return base


@dataclass
class MemberView:
    name: str
    api_url: str
    role: Optional[str] = None
    state: Optional[str] = None
    patroni: Dict[str, Any] = field(default_factory=dict)
    dcs_status: Dict[str, Any] = field(default_factory=dict)

    @property
    def is_primary(self) -> bool:
        return (self.role or '').lower() in (ROLE_PRIMARY, 'master', 'standby_leader')


@dataclass
class KeyManifest:
    prefix: str
    keys: List[KeyValue]

    def by_rel(self, rel: str) -> Optional[KeyValue]:
        for kv in self.keys:
            if kv.key == self.prefix + '/' + rel:
                return kv
        return None

    def rel(self, kv: KeyValue) -> str:
        return kv.key[len(self.prefix) + 1:]


class EtcdMigration:
    """The parameterized online migration operation."""

    def __init__(self, *,
                 source_endpoints: Sequence[str],
                 source_namespace: str,
                 scope: str,
                 dest_endpoints: Sequence[str],
                 dest_namespace: str,
                 member_apis: Optional[Sequence[str]] = None,
                 migration_id: Optional[str] = None,
                 timeout: float = 15.0,
                 dcs_type: str = 'etcd3'):
        self.src_eps = list(source_endpoints)
        self.dst_eps = list(dest_endpoints)
        self.source_namespace = source_namespace
        self.dest_namespace = dest_namespace
        self.scope = scope
        self.dcs_type = dcs_type
        self.timeout = timeout
        self.migration_id = migration_id or ('etcd-mig-' + uuid.uuid4().hex[:12])
        self.src = EtcdV3Client(self.src_eps, timeout=timeout)
        self.dst = EtcdV3Client(self.dst_eps, timeout=timeout)
        self.src_prefix = prefix_for(source_namespace, scope)
        self.dst_prefix = prefix_for(dest_namespace, scope)
        self._member_api_overrides = list(member_apis or [])
        self.members: List[MemberView] = []
        self.source_manifest: Optional[KeyManifest] = None
        self.copied: List[Dict[str, Any]] = []

    # ----------------------------------------------------------- discovery
    def preflight(self) -> Dict[str, Any]:
        """Check connectivity, locate the cluster and build the copy manifest."""
        src_ver = self.src.version()
        dst_ver = self.dst.version()
        logger.info('source etcd %s (%s); destination etcd %s (%s)',
                    src_ver.get('etcdserver'), self.src_eps, dst_ver.get('etcdserver'), self.dst_eps)

        src_keys = self.src.range_prefix(self.src_prefix + '/')
        if not src_keys:
            raise MigrationError('source_cluster_empty',
                                 'no Patroni keys found under source prefix {0}/'.format(self.src_prefix))
        self.source_manifest = KeyManifest(self.src_prefix, src_keys)

        initialize = self.source_manifest.by_rel('initialize')
        if initialize is None:
            raise MigrationError('source_cluster_invalid',
                                  'source prefix {0} has no initialize (cluster identity) key'.format(self.src_prefix))
        sysid = initialize.value_text.strip()

        leader_kv = self.source_manifest.by_rel('leader')
        leader_name = leader_kv.value_text.strip() if leader_kv else None

        config_kv = self.source_manifest.by_rel('config')
        config_data: Dict[str, Any] = {}
        if config_kv:
            try:
                config_data = json.loads(config_kv.value_text)
            except ValueError as e:
                raise MigrationError('source_config_invalid', 'source /config is not JSON: {0}'.format(e))

        member_names: List[str] = []
        member_api_from_dcs: Dict[str, str] = {}
        for kv in src_keys:
            rel = self.source_manifest.rel(kv)
            if rel.startswith('members/'):
                name = rel.split('/', 1)[1]
                member_names.append(name)
                try:
                    data = json.loads(kv.value_text)
                    if data.get('api_url'):
                        member_api_from_dcs[name] = data['api_url']
                except ValueError:
                    pass

        # Destination must not already contain this cluster.
        dst_keys = self.dst.range_prefix(self.dst_prefix + '/')
        dst_initialize = any(k.key == self.dst_prefix + '/initialize' for k in dst_keys)
        if dst_initialize:
            raise MigrationError('destination_cluster_exists',
                                 'destination prefix {0} already contains a Patroni cluster; '
                                 'refusing to overwrite'.format(self.dst_prefix))

        self._discover_members(member_api_from_dcs)

        primary = [m for m in self.members if m.is_primary]
        if not primary:
            # Fall back to the DCS leader key when REST role is unavailable.
            if leader_name and any(m.name == leader_name for m in self.members):
                for m in self.members:
                    if m.name == leader_name:
                        m.role = ROLE_PRIMARY
                        primary = [m]
        if len(primary) != 1:
            raise MigrationError('topology_unexpected',
                                 'expected exactly one primary member, found {0} ({1})'.format(
                                     len(primary), [m.name for m in self.members]))

        return {
            'migration_id': self.migration_id,
            'source_prefix': self.src_prefix,
            'dest_prefix': self.dst_prefix,
            'source_etcd': self.src_eps,
            'dest_etcd': self.dst_eps,
            'etcd_versions': {'source': src_ver.get('etcdserver'), 'dest': dst_ver.get('etcdserver')},
            'sysid': sysid,
            'leader': leader_name,
            'member_names': sorted(member_names),
            'members': [self._member_summary(m) for m in self.members],
            'config_keys': sorted(config_data.keys()),
            'source_key_count': len(src_keys),
            'destination_existing_key_count': len(dst_keys),
        }

    def _discover_members(self, api_from_dcs: Dict[str, str]) -> None:
        apis: List[Tuple[str, str]] = []  # (name-hint, rest-base-url)
        for url in self._member_api_overrides:
            apis.append(('', _rest_base(url)))
        for name, url in api_from_dcs.items():
            base = _rest_base(url)
            if not any(u == base for _, u in apis):
                apis.append((name, base))

        views: List[MemberView] = []
        for hint, url in apis:
            status, patroni = http_json('GET', url + PATRONI_PATH, timeout=self.timeout)
            if status != 200 or not isinstance(patroni, dict):
                logger.warning('member API %s returned status %s', url, status)
                continue
            name = str(patroni.get('name') or hint or url)
            views.append(MemberView(name=name, api_url=url, role=patroni.get('role'),
                                    state=patroni.get('state'), patroni=patroni))
        if not views:
            raise MigrationError('member_apis_unavailable',
                                 'could not reach any Patroni member REST API '
                                 '(pass --member-api or ensure DCS api_url is reachable)')
        # De-duplicate by member name.
        seen: Dict[str, MemberView] = {}
        for v in views:
            seen[v.name] = v
        self.members = list(seen.values())

    @staticmethod
    def _member_summary(m: MemberView) -> Dict[str, Any]:
        return {'name': m.name, 'api_url': m.api_url, 'role': m.role, 'state': m.state,
                'dcs_state': m.dcs_status.get('state'), 'active_dcs': m.dcs_status.get('active_dcs')}

    # ------------------------------------------------------------- data copy
    def copy_keyspace(self) -> Dict[str, Any]:
        """Copy every source key to the destination prefix (values only)."""
        if self.source_manifest is None:
            self.preflight()
        assert self.source_manifest is not None
        copied: List[Dict[str, Any]] = []
        # Copy identity/config first, then members and leader last.
        def order(kv: KeyValue) -> Tuple[int, str]:
            rel = self.source_manifest.rel(kv)  # type: ignore[union-attr]
            priority = 0 if rel in ('initialize', 'config', 'history', 'failsafe', 'sync') else (
                1 if rel.startswith('members/') else 2)
            return priority, rel

        for kv in sorted(self.source_manifest.keys, key=order):
            rel = self.source_manifest.rel(kv)
            dst_key = self.dst_prefix + '/' + rel
            self.dst.put(dst_key, kv.value)  # persistent key, no lease
            copied.append({'rel': rel, 'dst_key': dst_key, 'bytes': len(kv.value),
                           'source_mod_revision': kv.mod_revision})
        self.copied = copied

        # Verify value-for-value.
        src_value_by_rel = {self.source_manifest.rel(kv): kv.value for kv in self.source_manifest.keys}
        dst_keys = self.dst.range_prefix(self.dst_prefix + '/')
        dst_map = {k.key: k.value for k in dst_keys}
        mismatches: List[str] = []
        for item in copied:
            expected = src_value_by_rel[item['rel']]
            if dst_map.get(item['dst_key']) != expected:
                mismatches.append(item['rel'])
        if mismatches:
            raise MigrationError('copy_verification_failed',
                                 'destination values differ after copy for: {0}'.format(', '.join(mismatches[:10])))
        return {'copied_keys': len(copied), 'mismatches': 0, 'keys': copied}

    # ------------------------------------------------------------ switching
    def _member_switch_order(self) -> List[MemberView]:
        replicas = sorted((m for m in self.members if not m.is_primary), key=lambda m: m.name)
        primaries = [m for m in self.members if m.is_primary]
        return replicas + primaries

    def refresh_member_status(self, m: MemberView) -> None:
        try:
            status, payload = http_json('GET', m.api_url + STATUS_PATH, timeout=self.timeout)
            if status == 200 and isinstance(payload, dict):
                m.dcs_status = payload
        except MigrationError:
            pass

    def _already_on_destination(self, m: MemberView) -> bool:
        self.refresh_member_status(m)
        active = (m.dcs_status or {}).get('active_dcs') or {}
        if active.get('prefix') != self.dst_prefix:
            return False
        endpoints = active.get('endpoints') or []
        wanted = {e.split('//')[-1] for e in self.dst_eps}
        have = {str(e).split('//')[-1] for e in endpoints}
        return bool(wanted & have) or not endpoints

    def switch_member(self, m: MemberView, persist_config: bool = True) -> Dict[str, Any]:
        """Switch one member's live DCS client to the destination etcd."""
        if self._already_on_destination(m):
            logger.info('member %s already managed by destination %s', m.name, self.dst_prefix)
            return {'member': m.name, 'skipped': True, 'status': m.dcs_status}

        body = {
            'id': '{0}:{1}'.format(self.migration_id, m.name),
            'dcs': self.dcs_type,
            'namespace': self.dest_namespace,
            'scope': self.scope,
            'hosts': self.dst_eps,
            'persist_config': bool(persist_config),
        }
        status, payload = http_json('POST', m.api_url + MIGRATE_PATH, body=body, timeout=40.0)
        if status not in (200, 202) or not isinstance(payload, dict) or not payload.get('ok', status == 202):
            reason = payload.get('reason') if isinstance(payload, dict) else 'http_{0}'.format(status)
            raise MigrationError('member_switch_failed',
                                  'member {0} rejected migration (HTTP {1}): {2}'.format(
                                      m.name, status, json.dumps(payload, ensure_ascii=False)[:500]),
                                  details={'member': m.name, 'status': status, 'payload': payload})

        # Wait for the manager to reach a terminal state.
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            self.refresh_member_status(m)
            state = m.dcs_status.get('state')
            if state == 'completed':
                break
            if state == 'failed':
                raise MigrationError('member_switch_failed',
                                     'member {0} migration failed: {1}'.format(
                                         m.name, m.dcs_status.get('record', {}).get('error')))
            time.sleep(0.5)
        else:
            raise MigrationError('member_switch_timeout',
                                 'member {0} did not complete DCS switch'.format(m.name))

        # Confirm the member is healthy and its active prefix is the destination.
        _, patroni = http_json('GET', m.api_url + PATRONI_PATH, timeout=self.timeout)
        m.patroni = patroni if isinstance(patroni, dict) else {}
        m.role = m.patroni.get('role', m.role)
        m.state = m.patroni.get('state', m.state)
        active = m.dcs_status.get('active_dcs') or {}
        if active.get('prefix') != self.dst_prefix:
            raise MigrationError('switch_verification_failed',
                                 'member {0} reports active prefix {1}, expected {2}'.format(
                                     m.name, active.get('prefix'), self.dst_prefix))
        logger.info('member %s switched to %s (%s)', m.name, self.dst_eps, self.dst_prefix)
        return {'member': m.name, 'skipped': False, 'active': active,
                'switch': (m.dcs_status.get('record') or {}).get('result')}

    def switch_all_members(self, persist_config: bool = True) -> List[Dict[str, Any]]:
        results = []
        for m in self._member_switch_order():
            results.append(self.switch_member(m, persist_config=persist_config))
        return results

    # ------------------------------------------------------------- verification
    def etcd_side_status(self) -> Dict[str, Any]:
        def summary(client: EtcdV3Client, prefix: str) -> Dict[str, Any]:
            keys = client.range_prefix(prefix + '/')
            members = sorted(k.key[len(prefix) + 1:].split('/')[1]
                             for k in keys if k.key.startswith(prefix + '/members/'))
            leader = next((k.value_text.strip() for k in keys if k.key == prefix + '/leader'), None)
            initialize = next((k.value_text.strip() for k in keys if k.key == prefix + '/initialize'), None)
            config = next((k.value_text for k in keys if k.key == prefix + '/config'), None)
            return {'reachable': True, 'prefix': prefix, 'key_count': len(keys),
                    'sysid': initialize, 'leader': leader, 'members': members,
                    'config_present': config is not None,
                    'config_revision': next((k.mod_revision for k in keys if k.key == prefix + '/config'), None)}
        out: Dict[str, Any] = {}
        try:
            out['source'] = summary(self.src, self.src_prefix)
        except EtcdV3Error as e:
            out['source'] = {'reachable': False, 'error': str(e)}
        try:
            out['destination'] = summary(self.dst, self.dst_prefix)
        except EtcdV3Error as e:
            out['destination'] = {'reachable': False, 'error': str(e)}
        return out

    def member_statuses(self) -> List[Dict[str, Any]]:
        for m in self.members:
            self.refresh_member_status(m)
            try:
                status, patroni = http_json('GET', m.api_url + PATRONI_PATH, timeout=self.timeout)
                if status == 200 and isinstance(patroni, dict):
                    m.patroni = patroni
                    m.role = patroni.get('role', m.role)
                    m.state = patroni.get('state', m.state)
            except MigrationError:
                pass
        return [self._member_summary(m) for m in self.members]

    def verify(self, expected_config: Optional[Dict[str, Any]] = None,
               expected_leader: Optional[str] = None) -> Dict[str, Any]:
        """Run the completion verdict. Returns a report with ``ok`` and checks."""
        report: Dict[str, Any] = {'migration_id': self.migration_id, 'checks': [], 'ok': True}

        def check(name: str, ok: bool, detail: Any = None) -> None:
            report['checks'].append({'name': name, 'ok': bool(ok), 'detail': detail})
            if not ok:
                report['ok'] = False

        # 1. Every member reports the destination as its active DCS.
        self.member_statuses()
        for m in self.members:
            active = (m.dcs_status or {}).get('active_dcs') or {}
            ok = active.get('prefix') == self.dst_prefix
            check('member:{0}:uses-destination-etcd'.format(m.name), ok,
                  {'api_url': m.api_url, 'active': active})

        # 2. Destination keyspace carries identity / leader / members / config.
        side = self.etcd_side_status()
        dst = side.get('destination') or {}
        src = side.get('source') or {}
        check('destination:reachable', dst.get('reachable'), dst)
        check('destination:identity', bool(dst.get('sysid')), {'sysid': dst.get('sysid')})
        check('destination:leader', bool(dst.get('leader')), {'leader': dst.get('leader')})
        check('destination:members', len(dst.get('members') or []) >= 1, {'members': dst.get('members')})
        check('destination:config', bool(dst.get('config_present')), None)

        if src.get('sysid') and dst.get('sysid'):
            check('identity:matches-source', str(src['sysid']) == str(dst['sysid']),
                  {'source': src['sysid'], 'destination': dst['sysid']})
        if expected_leader:
            check('leader:unchanged', dst.get('leader') == expected_leader,
                  {'expected': expected_leader, 'actual': dst.get('leader')})
        elif src.get('leader'):
            check('leader:unchanged', dst.get('leader') == src.get('leader'),
                  {'source': src.get('leader'), 'destination': dst.get('leader')})

        src_members = set(src.get('members') or [])
        dst_members = set(dst.get('members') or [])
        check('members:set-preserved', src_members <= dst_members or src_members == dst_members,
              {'source': sorted(src_members), 'destination': sorted(dst_members)})

        # 3. Roles are still the original topology.
        roles = {m.name: m.role for m in self.members}
        check('roles:one-primary', sum(1 for r in roles.values() if r == ROLE_PRIMARY) == 1, roles)

        # 4. Every member can read the effective config from the destination.
        for m in self.members:
            status, cfg = http_json('GET', m.api_url + CONFIG_PATH, timeout=self.timeout)
            ok = status == 200 and isinstance(cfg, dict) and bool(cfg)
            check('member:{0}:read-config'.format(m.name), ok,
                  {'status': status, 'keys': sorted(cfg.keys()) if isinstance(cfg, dict) else None})
            if ok and expected_config:
                for dotted, expected in expected_config.items():
                    actual = _dig(cfg, dotted)
                    check('config:{0}:{1}'.format(m.name, dotted), _values_equal(actual, expected),
                          {'expected': expected, 'actual': actual})

        report['etcd'] = side
        report['members'] = self.member_statuses()
        return report


def _dig(data: Dict[str, Any], dotted: str) -> Any:
    cur: Any = data
    for part in dotted.split('.'):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def _values_equal(a: Any, b: Any) -> bool:
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    try:
        return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)
    except (TypeError, ValueError):
        return a == b
