"""Controlled upstream handover for cascading replicas.

A cascading replica follows another member (the *current source*) through the
``tags.replicatefrom`` tag.  Changing that tag by hand and reloading the member
does not prove that the *new upstream* still retains the WAL the target needs:
the target can then fail to start recovery and repeatedly reconnect.

This module implements the safe handover protocol used by
``patronictl handover`` and by the Patroni REST API / HA loop:

1. The operator asks for a handover ``target`` -> ``new_upstream`` (the current
   source is resolved from the target topology and can be supplied explicitly).
2. A *preflight* gathers Patroni member state and PostgreSQL replication state
   from all three nodes and proves that the new upstream is at least as far as
   the target's applied LSN, on the same timeline, and still has the WAL segment
   containing the target's barrier LSN.  Any impossibility is reported as an
   explicit, explainable ``blocked`` / ``incomplete`` result -- the target is
   never switched.
3. The request is handed to the target Patroni daemon together with a
   client-generated ``id``.  The target persists the record in its data
   directory (so a Patroni/PostgreSQL restart during the operation re-adopts
   it), runs the same gate against the new upstream and creates/advances the
   member replication slot on the new upstream to the barrier LSN.
4. Only after the gate passes does the target expose the new upstream as the
   effective ``replicatefrom`` tag.  The regular HA follow path then rewrites
   ``primary_conninfo``/``primary_slot_name`` and restarts the replica exactly
   as for any other upstream change.
5. Completion is decided jointly from the three Patroni member states and the
   PostgreSQL replication state (wal receiver on the target, walsenders/slots
   on both sources), not from the target's self-report alone.

The protocol is idempotent on ``id``: a lost response or a retry attaches to the
same record instead of performing a second switch.
"""

import json
import logging
import os
import threading
import time
import uuid

from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING

from . import psycopg
from .dcs import slot_name_from_member_name
from .postgresql.misc import format_lsn, parse_lsn

if TYPE_CHECKING:  # pragma: no cover
    from .dcs import Cluster, Member

logger = logging.getLogger(__name__)

#: HTTP endpoint served by every Patroni node; only the named target acts on it.
HANDOVER_ENDPOINT = 'handover'

#: File in the PostgreSQL data directory holding the active/last handover record.
RECORD_FILENAME = 'patroni-handover.json'

# Record lifecycle states.
STATE_IDLE = 'idle'
STATE_ACCEPTED = 'accepted'      # request accepted, safety gate not yet passed
STATE_SWITCHING = 'switching'    # gate passed, effective tag switched, HA reconfiguring
STATE_COMPLETED = 'completed'    # joint replication checks pass
STATE_BLOCKED = 'blocked'        # non-lossless; explicit reason, safe to retry

#: States in which the target keeps the new upstream as effective tag.
ACTIVE_STATES = (STATE_ACCEPTED, STATE_SWITCHING, STATE_COMPLETED)

# CLI result / exit codes (click exits with these codes).
EXIT_COMPLETED = 0
EXIT_INCOMPLETE = 3
EXIT_UNCERTAIN = 4

OUTCOME_COMPLETED = 'completed'
OUTCOME_PREFLIGHT_FAILED = 'preflight_failed'
OUTCOME_TARGET_BLOCKED = 'target_blocked'
OUTCOME_TIMEOUT = 'timeout'
OUTCOME_CONFLICT = 'conflict'
OUTCOME_TRANSPORT_ERROR = 'request_transport_error'
OUTCOME_SUBMITTED = 'submitted'
OUTCOME_BAD_REQUEST = 'bad_request'

# Reason codes -- stable strings consumed by operators and verification scripts.
REASON_UNKNOWN = 'unknown'
REASON_MEMBER_NOT_FOUND = 'member_not_found'
REASON_TARGET_IS_LEADER = 'target_is_leader'
REASON_SAME_UPSTREAM = 'target_and_new_upstream_same'
REASON_MEMBER_NOT_RUNNING = 'member_not_running'
REASON_TARGET_NOT_STREAMING = 'target_not_streaming'
REASON_WRONG_OLD_UPSTREAM = 'target_attached_to_other_upstream'
REASON_NEW_UPSTREAM_LAGGING = 'new_upstream_lagging'
REASON_TIMELINE_DIVERGED = 'timeline_diverged'
REASON_WAL_SEGMENT_MISSING = 'new_upstream_missing_wal_segment'
REASON_PG_UNREACHABLE = 'postgresql_unreachable'
REASON_SLOT_ERROR = 'replication_slot_error'
REASON_COMPLETION_TIMEOUT = 'completion_timeout'
REASON_ACTIVE_HANDOVER = 'active_handover_exists'
REASON_BAD_REQUEST = 'bad_handover_request'


class HandoverError(Exception):
    """Base class for handover protocol errors."""


class HandoverIncomplete(HandoverError):
    """The handover cannot be completed losslessly right now.

    Carries the full structured result so the CLI can emit it as JSON and exit
    with :data:`EXIT_INCOMPLETE`.
    """

    def __init__(self, result: Dict[str, Any]) -> None:
        self.result = result
        super().__init__(result.get('reason', REASON_UNKNOWN))


class HandoverTransportUncertain(HandoverError):
    """The request may have reached the target but no response was received."""

    def __init__(self, handover_id: str, detail: str) -> None:
        self.handover_id = handover_id
        self.detail = detail
        super().__init__(detail)


def new_handover_id() -> str:
    """Generate a client-side idempotency identifier for a handover request."""
    return 'ho-{0}'.format(uuid.uuid4().hex[:16])


def lsn_to_int(value: Any) -> int:
    """Convert an LSN (``"0/1234ABCD"`` or integer) to an absolute byte LSN."""
    if value is None:
        return 0
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if '/' in text:
        return parse_lsn(text)
    try:
        return int(text)
    except ValueError:
        return parse_lsn(text)


def int_to_lsn(value: int) -> str:
    """Format an absolute LSN integer as ``%X/%X``."""
    return format_lsn(max(0, int(value)))


def parse_host_port(conninfo: Optional[str]) -> Tuple[Optional[str], Optional[int]]:
    """Best-effort extraction of ``host``/``port`` from a libpq conninfo string."""
    if not conninfo:
        return None, None
    host: Optional[str] = None
    port: Optional[int] = None
    # pg_stat_wal_receiver.conninfo is a whitespace-separated key=value string,
    # values may be single-quoted.
    for token in conninfo.split():
        if '=' not in token:
            continue
        key, _, raw = token.partition('=')
        raw = raw.strip("'\"")
        if key == 'host':
            # comma-separated host lists are possible in standby clusters; the
            # active connection is reported separately via sender_host.
            host = raw.split(',')[0]
        elif key == 'port':
            with _suppress(ValueError):
                port = int(raw.split(',')[0])
    return host, port


class _suppress:
    """Tiny context manager avoiding an import of contextlib in hot code paths."""

    def __init__(self, *exceptions: Any) -> None:
        self.exceptions = exceptions or (Exception,)

    def __enter__(self) -> None:
        return None

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return exc_type is not None and issubclass(exc_type, self.exceptions)


# ---------------------------------------------------------------------------
# PostgreSQL state collection
# ---------------------------------------------------------------------------

def _rows_as_dicts(cur: Any) -> List[Dict[str, Any]]:
    """Fetch all rows from *cur* and zip them with column names."""
    if cur.description is None:
        return []
    columns = [d.name for d in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def _connect_params(member_or_kwargs: Any, timeout: float = 5.0) -> Dict[str, Any]:
    """Build psycopg connect kwargs from a :class:`~patroni.dcs.Member` or dict."""
    if hasattr(member_or_kwargs, 'conn_kwargs'):
        params = member_or_kwargs.conn_kwargs()
    elif isinstance(member_or_kwargs, dict):
        params = dict(member_or_kwargs)
    else:
        raise HandoverError('unsupported connection target: {0!r}'.format(member_or_kwargs))
    params = {k: v for k, v in params.items() if v is not None}
    params.setdefault('connect_timeout', int(max(1, timeout)))
    return params


def connect_pg(member_or_kwargs: Any, timeout: float = 5.0) -> Any:
    """Open an autocommit connection to a Patroni member's PostgreSQL."""
    return psycopg.connect(fallback_application_name='Patroni handover',
                           **_connect_params(member_or_kwargs, timeout))


def collect_snapshot(member_or_kwargs: Any, timeout: float = 5.0) -> Dict[str, Any]:
    """Collect the PostgreSQL replication state of one member.

    The returned dictionary is JSON-serializable and contains:

    * ``reachable`` / ``error``;
    * ``in_recovery``;
    * ``position`` -- current WAL LSN on a primary, replay LSN on a replica;
    * ``receive_lsn`` / ``replay_lsn`` (replicas);
    * ``wal_receiver`` -- row from ``pg_stat_wal_receiver`` (if any);
    * ``replication`` -- rows from ``pg_stat_replication``;
    * ``slots`` -- rows from ``pg_replication_slots``;
    * ``wal_files`` -- names in ``pg_wal``.
    """
    snapshot: Dict[str, Any] = {'reachable': False}
    conn = None
    try:
        conn = connect_pg(member_or_kwargs, timeout)
        cur = conn.cursor()
        cur.execute('SELECT pg_catalog.pg_is_in_recovery() AS in_recovery')
        in_recovery = bool(cur.fetchone()[0])
        snapshot['in_recovery'] = in_recovery

        if in_recovery:
            cur.execute('SELECT pg_catalog.pg_last_wal_receive_lsn(), '
                        'pg_catalog.pg_last_wal_replay_lsn()')
            receive, replay = cur.fetchone()
            snapshot['receive_lsn'] = lsn_to_int(receive)
            snapshot['replay_lsn'] = lsn_to_int(replay)
            snapshot['position'] = snapshot['replay_lsn']
        else:
            cur.execute('SELECT pg_catalog.pg_current_wal_lsn()')
            position = lsn_to_int(cur.fetchone()[0])
            snapshot['position'] = position
            snapshot['receive_lsn'] = position
            snapshot['replay_lsn'] = position

        with _suppress(Exception):
            cur.execute('SELECT * FROM pg_catalog.pg_stat_wal_receiver')
            receivers = _rows_as_dicts(cur)
            snapshot['wal_receiver'] = receivers[0] if receivers else None

        with _suppress(Exception):
            cur.execute('SELECT * FROM pg_catalog.pg_stat_replication')
            snapshot['replication'] = _rows_as_dicts(cur)

        with _suppress(Exception):
            cur.execute('SELECT slot_name, slot_type, active, restart_lsn, '
                        'confirmed_flush_lsn, wal_status FROM pg_catalog.pg_replication_slots')
            slots = _rows_as_dicts(cur)
            for slot in slots:
                for key in ('restart_lsn', 'confirmed_flush_lsn'):
                    if key in slot:
                        slot[key] = lsn_to_int(slot[key]) if slot[key] is not None else None
            snapshot['slots'] = slots

        with _suppress(Exception):
            cur.execute("SELECT name FROM pg_catalog.pg_ls_dir('pg_wal')")
            snapshot['wal_files'] = [row[0] for row in cur.fetchall()]

        snapshot['reachable'] = True
    except Exception as exc:  # noqa: BLE001 - reported to caller as structured check
        snapshot['error'] = '{0}: {1}'.format(type(exc).__name__, exc)
        logger.debug('handover snapshot failed: %r', exc)
    finally:
        with _suppress(Exception):
            if conn is not None:
                conn.close()
    return snapshot


def wal_segment_name(cur: Any, lsn: int, timeline: Optional[int] = None) -> Optional[str]:
    """Return the WAL segment file name containing *lsn*.

    On a primary this uses :func:`pg_catalog.pg_walfile_name`.  On a standby
    that function rejects execution during recovery, so the name is derived from
    the LSN, the current timeline and the configured segment size using the
    standard PostgreSQL file naming formula.
    """
    try:
        cur.execute('SELECT pg_catalog.pg_walfile_name(%s::pg_lsn)', (int_to_lsn(lsn),))
        row = cur.fetchone()
        if row and row[0]:
            return row[0]
    except psycopg.Error as exc:
        if 'cannot be executed during recovery' not in str(exc).lower():
            raise
    # Recovery path: derive the file name.  wal_segment_size is reported in
    # 8 kB blocks (2048 blocks == 16 MB, the default).
    seg_bytes = 16 * 1024 * 1024
    with _suppress(Exception):
        cur.execute("SELECT setting FROM pg_catalog.pg_settings WHERE name = 'wal_segment_size'")
        row = cur.fetchone()
        if row and row[0]:
            seg_bytes = int(row[0]) * 8192
    if not timeline:
        timeline = 1
    seg_no = lsn // max(1, seg_bytes)
    return '{0:08X}{1:08X}{2:08X}'.format(int(timeline), seg_no // 256, seg_no % 256)


def ensure_member_slot(member_or_kwargs: Any, slot_name: str, pin_lsn: Optional[int] = None,
                       timeout: float = 10.0) -> Dict[str, Any]:
    """Create (if missing) and optionally pin *slot_name* at *pin_lsn*.

    The slot name is the conventional Patroni member slot name
    (``slot_name_from_member_name(target)``), i.e. exactly the
    ``primary_slot_name`` the target will use after the switch.  Pinning the
    slot at the target barrier guarantees that the new upstream retains every
    WAL record the target still needs.

    :returns: dictionary with ``created``, ``slot_name`` and ``restart_lsn``.
    """
    conn = connect_pg(member_or_kwargs, timeout)
    try:
        cur = conn.cursor()
        cur.execute('SELECT active, restart_lsn FROM pg_catalog.pg_replication_slots '
                    'WHERE slot_name = %s AND slot_type = %s', (slot_name, 'physical'))
        row = cur.fetchone()
        created = False
        if row is None:
            # Create without immediate reserve so we can advance it exactly to
            # the barrier LSN (a freshly reserved slot starts at current WAL).
            cur.execute('SELECT pg_catalog.pg_create_physical_replication_slot(%s)', (slot_name,))
            cur.fetchone()
            created = True
            row = (False, None)
        active, restart_lsn = row[0], lsn_to_int(row[1]) if row[1] is not None else 0
        if pin_lsn and pin_lsn > restart_lsn:
            cur.execute('SELECT pg_catalog.pg_replication_slot_advance(%s, %s)',
                        (slot_name, int_to_lsn(pin_lsn)))
            cur.fetchone()
            restart_lsn = pin_lsn
        return {'created': created, 'slot_name': slot_name, 'active': bool(active),
                'restart_lsn': restart_lsn}
    finally:
        with _suppress(Exception):
            conn.close()


def receiver_matches_member(receiver: Optional[Dict[str, Any]], member: 'Member') -> bool:
    """Check whether a ``pg_stat_wal_receiver`` row points at *member*."""
    if not receiver:
        return False
    target_host = (member.conn_kwargs().get('host') if hasattr(member, 'conn_kwargs') else None)
    target_port = (member.conn_kwargs().get('port') if hasattr(member, 'conn_kwargs') else None)
    sender_host = receiver.get('sender_host')
    sender_port = receiver.get('sender_port')
    if sender_host and sender_port:
        host_ok = not target_host or str(sender_host) == str(target_host) \
            or str(sender_host).endswith(str(target_host))
        port_ok = not target_port or int(sender_port) == int(target_port)
        return host_ok and port_ok
    host, port = parse_host_port(receiver.get('conninfo'))
    if host and target_host and host != target_host:
        return False
    if port and target_port and int(port) != int(target_port):
        return False
    return bool(host or receiver.get('conninfo'))


def replication_entry_for(snapshot: Dict[str, Any], application_name: str) -> Optional[Dict[str, Any]]:
    """Find a ``pg_stat_replication`` row for *application_name*."""
    for entry in snapshot.get('replication') or []:
        if entry.get('application_name') == application_name:
            return entry
    return None


# ---------------------------------------------------------------------------
# Pure protocol evaluation (used by both CLI and target manager / unit tests)
# ---------------------------------------------------------------------------

def resolve_topology(cluster: 'Cluster', target_name: str, new_name: str,
                     old_name: Optional[str] = None) -> Dict[str, 'Member']:
    """Resolve and validate the three topology members.

    :raises HandoverIncomplete: with a structured result when references are invalid.
    """
    target = cluster.get_member(target_name, False)
    new_upstream = cluster.get_member(new_name, False)
    result: Dict[str, Any] = {'target': target, 'new_upstream': new_upstream}

    def fail(reason: str, detail: str, **extra: Any) -> None:
        payload = {'status': 'incomplete', 'outcome': OUTCOME_PREFLIGHT_FAILED,
                   'target': target_name, 'new_upstream': new_name,
                   'old_upstream': old_name, 'reason': reason, 'detail': detail,
                   'checks': extra.pop('checks', {})}
        payload.update(extra)
        raise HandoverIncomplete(payload)

    if target is None:
        fail(REASON_MEMBER_NOT_FOUND, 'target member {0!r} is not known to the DCS cluster'.format(target_name))
    if new_upstream is None:
        fail(REASON_MEMBER_NOT_FOUND, 'new upstream {0!r} is not known to the DCS cluster'.format(new_name))
    if target_name == new_name:
        fail(REASON_SAME_UPSTREAM, 'target and new upstream must be different members')

    if cluster.leader and cluster.leader.name == target_name:
        fail(REASON_TARGET_IS_LEADER, 'the cluster leader cannot be a handover target')

    if old_name is None:
        tag_parent = (target.tags or {}).get('replicatefrom') if target is not None else None
        old_name = tag_parent or (cluster.leader.name if cluster.leader else None)
    if not old_name:
        fail(REASON_MEMBER_NOT_FOUND, 'could not resolve the current upstream of {0!r}'.format(target_name))
    old_upstream = cluster.get_member(old_name, False)
    if old_upstream is None:
        # The current upstream may be the leader key object even if the member
        # lookup with fallback disabled failed; retry with fallback.
        old_upstream = cluster.get_member(old_name, True)
    if old_upstream is None:
        fail(REASON_MEMBER_NOT_FOUND, 'current source {0!r} is not known to the DCS cluster'.format(old_name))

    for role_name, member in (('target', target), ('new_upstream', new_upstream),
                              ('old_upstream', old_upstream)):
        if member is None or not member.is_running:
            fail(REASON_MEMBER_NOT_RUNNING,
                 '{0} member {1!r} is not running (state={2!r})'.format(
                     role_name, getattr(member, 'name', None),
                     getattr(member, 'state', None) if member else None))

    result['old_upstream'] = old_upstream
    result['old_name'] = old_name
    return result


def evaluate_preflight(cluster: 'Cluster', target: 'Member', old_upstream: 'Member',
                       new_upstream: 'Member',
                       snapshots: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Prove that the handover can be done without losing WAL.

    ``snapshots`` maps member name to :func:`collect_snapshot` results; when
    omitted the function collects them itself (CLI path).  The target-side gate
    passes its own freshly collected snapshots.

    :returns: a plan dictionary containing ``barrier`` and ``checks``.

    :raises HandoverIncomplete: on the first unsatisfied safety condition.
    """
    names = {'target': target.name, 'old_upstream': old_upstream.name,
             'new_upstream': new_upstream.name}
    snaps: Dict[str, Dict[str, Any]] = snapshots or {}
    for key, member in (('target', target), ('old_upstream', old_upstream),
                        ('new_upstream', new_upstream)):
        if key not in snaps:
            snaps[key] = collect_snapshot(member)

    t_snap = snaps['target']
    s_snap = snaps['old_upstream']
    n_snap = snaps['new_upstream']
    checks: Dict[str, Any] = {}

    def fail(reason: str, detail: str, **extra: Any) -> None:
        payload = {'status': 'incomplete', 'outcome': OUTCOME_PREFLIGHT_FAILED,
                   'target': target.name, 'new_upstream': new_upstream.name,
                   'old_upstream': old_upstream.name, 'reason': reason,
                   'detail': detail, 'checks': checks}
        payload.update(extra)
        raise HandoverIncomplete(payload)

    for key, snap in (('target', t_snap), ('old_upstream', s_snap),
                      ('new_upstream', n_snap)):
        if not snap.get('reachable'):
            fail(REASON_PG_UNREACHABLE,
                 'PostgreSQL of {0} ({1}) is not reachable: {2}'.format(
                     key, names[key], snap.get('error')),
                 snapshots=snaps)

    checks['all_postgresql_reachable'] = True

    # The target must currently be streaming from the declared old source.
    receiver = t_snap.get('wal_receiver')
    if not receiver or receiver.get('status') != 'streaming':
        fail(REASON_TARGET_NOT_STREAMING,
             'target {0} is not streaming (wal_receiver={1!r})'.format(
                 target.name, receiver and receiver.get('status')),
             snapshots=snaps)
    if not receiver_matches_member(receiver, old_upstream):
        rh, rp = parse_host_port(receiver.get('conninfo'))
        fail(REASON_WRONG_OLD_UPSTREAM,
             'target {0} is attached to {1}:{2}, expected current source {3} ({4}:{5})'.format(
                 target.name, rh, rp, old_upstream.name,
                 old_upstream.conn_kwargs().get('host'), old_upstream.conn_kwargs().get('port')),
             snapshots=snaps)
    checks['target_attached_to_old_source'] = True

    barrier = int(t_snap.get('replay_lsn') or t_snap.get('position') or 0)
    if barrier <= 0:
        fail(REASON_TARGET_NOT_STREAMING,
             'target {0} has no applied replay LSN yet'.format(target.name), snapshots=snaps)

    # Timeline must match (no divergence / promotion on the new source).
    t_timeline = target.data.get('timeline')
    n_timeline = new_upstream.data.get('timeline')
    if t_timeline and n_timeline and int(t_timeline) != int(n_timeline):
        fail(REASON_TIMELINE_DIVERGED,
             'target {0} timeline {1} != new upstream {2} timeline {3}'.format(
                 target.name, t_timeline, new_upstream.name, n_timeline),
             barrier={'lsn': barrier, 'lsn_text': int_to_lsn(barrier)}, snapshots=snaps)
    checks['timeline_matches'] = {'target': t_timeline, 'new_upstream': n_timeline}

    # New upstream must have applied at least everything the target applied.
    n_position = int(n_snap.get('position') or 0)
    if n_position < barrier:
        fail(REASON_NEW_UPSTREAM_LAGGING,
             'new upstream {0} replay LSN {1} is behind target {2} applied LSN {3} '
             '(lag {4} bytes); let it catch up and retry'.format(
                 new_upstream.name, int_to_lsn(n_position), target.name,
                 int_to_lsn(barrier), barrier - n_position),
             barrier={'lsn': barrier, 'lsn_text': int_to_lsn(barrier)}, snapshots=snaps)
    checks['new_upstream_caught_up'] = {
        'new_upstream_lsn': n_position, 'barrier_lsn': barrier,
        'lag_bytes': n_position - barrier}

    # The exact WAL segment containing the barrier must still be present on N.
    conn = None
    segment = None
    try:
        conn = connect_pg(new_upstream)
        segment = wal_segment_name(
            conn.cursor(), barrier, timeline=int(t_timeline or n_timeline or 1))
    except Exception as exc:  # noqa: BLE001
        fail(REASON_PG_UNREACHABLE,
             'could not resolve WAL segment on {0}: {1}'.format(new_upstream.name, exc),
             snapshots=snaps)
    finally:
        with _suppress(Exception):
            if conn is not None:
                conn.close()
    wal_files = set(n_snap.get('wal_files') or [])
    if segment and wal_files and segment not in wal_files:
        # A slot on N retaining an older restart point would also be safe; check.
        retained = any((s.get('slot_type') == 'physical' and s.get('restart_lsn')
                        and int(s['restart_lsn']) <= barrier) for s in n_snap.get('slots') or [])
        if not retained:
            fail(REASON_WAL_SEGMENT_MISSING,
                 'WAL segment {0} needed by target barrier {1} is no longer present on '
                 'new upstream {2}'.format(segment, int_to_lsn(barrier), new_upstream.name),
                 barrier={'lsn': barrier, 'lsn_text': int_to_lsn(barrier), 'wal_file': segment},
                 snapshots=snaps)
    checks['wal_segment_available'] = {'segment': segment, 'present': not segment or segment in wal_files}

    plan = {
        'target': target.name,
        'old_upstream': old_upstream.name,
        'new_upstream': new_upstream.name,
        'barrier': {'lsn': barrier, 'lsn_text': int_to_lsn(barrier),
                    'timeline': t_timeline or n_timeline, 'wal_file': segment},
        'slot_name': slot_name_from_member_name(target.name),
        'checks': checks,
        'snapshots': snapshots,
    }
    return plan


def evaluate_completion(cluster: 'Cluster', target_name: str, old_name: str, new_name: str,
                        barrier_lsn: int,
                        snapshots: Optional[Dict[str, Dict[str, Any]]] = None,
                        api_status: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Joint completion verdict from all three Patroni + PostgreSQL states.

    Every condition must hold; the returned ``checks`` map explains each one.
    ``api_status`` optionally maps member name to the ``GET /patroni`` JSON of
    that member's REST API (live Patroni state in addition to DCS member data).
    """
    checks: Dict[str, Dict[str, Any]] = {}
    evidence: Dict[str, Any] = {'members': {}, 'postgresql': {}}

    target = cluster.get_member(target_name, False)
    old_upstream = cluster.get_member(old_name, False) or cluster.get_member(old_name, True)
    new_upstream = cluster.get_member(new_name, False) or cluster.get_member(new_name, True)

    def mark(name: str, ok: bool, detail: Any) -> bool:
        checks[name] = {'ok': bool(ok), 'detail': detail}
        return bool(ok)

    # --- Patroni / DCS state of all three members -------------------------
    patroni_state_ok = True
    for label, member in (('target', target), ('old_upstream', old_upstream),
                          ('new_upstream', new_upstream)):
        if member is None:
            mark('patroni_{0}_present'.format(label), False, 'member missing from DCS')
            patroni_state_ok = False
            continue
        entry = {'name': member.name, 'state': member.state, 'role': member.data.get('role'),
                 'tags': member.tags, 'timeline': member.data.get('timeline'),
                 'replay_lsn': member.data.get('replay_lsn'),
                 'receive_lsn': member.data.get('receive_lsn'),
                 'replication_state': member.data.get('replication_state')}
        if api_status and member.name in api_status:
            entry['api'] = api_status[member.name]
        evidence['members'][label] = entry
        running = member.is_running and member.data.get('role') not in (None, '')
        mark('patroni_{0}_running'.format(label), running,
             {'state': member.state, 'role': member.data.get('role')})
        patroni_state_ok &= running

    if target is not None:
        tag_parent = (target.tags or {}).get('replicatefrom')
        mark('patroni_target_tag_points_to_new', tag_parent == new_name,
             {'tags_replicatefrom': tag_parent, 'expected': new_name})

    snaps = snapshots or {}
    for key, member in (('target', target), ('old_upstream', old_upstream),
                        ('new_upstream', new_upstream)):
        if member is not None and key not in snaps:
            snaps[key] = collect_snapshot(member)
        evidence['postgresql'][key] = {k: v for k, v in (snaps.get(key) or {}).items()
                                       if k != 'wal_files'}

    t_snap = snaps.get('target') or {}
    n_snap = snaps.get('new_upstream') or {}
    s_snap = snaps.get('old_upstream') or {}

    # --- Target PostgreSQL replication state ------------------------------
    receiver = t_snap.get('wal_receiver')
    receiver_streaming = bool(receiver and receiver.get('status') == 'streaming')
    mark('target_wal_receiver_streaming', receiver_streaming,
         receiver and {'status': receiver.get('status'), 'conninfo': receiver.get('conninfo'),
                       'sender_host': receiver.get('sender_host'),
                       'sender_port': receiver.get('sender_port')})

    points_to_new = bool(new_upstream and receiver_matches_member(receiver, new_upstream))
    mark('target_wal_receiver_points_to_new', points_to_new,
         {'conninfo': receiver and receiver.get('conninfo'),
          'expected': new_upstream and new_upstream.conn_kwargs()})

    target_replay = int(t_snap.get('replay_lsn') or 0)
    mark('target_replayed_to_barrier', target_replay >= barrier_lsn,
         {'target_replay_lsn': target_replay, 'barrier_lsn': barrier_lsn,
          'target_replay_text': int_to_lsn(target_replay),
          'barrier_text': int_to_lsn(barrier_lsn)})

    # --- New upstream sees the target as a streaming walsender client ------
    new_entry = replication_entry_for(n_snap, target_name) if target else None
    mark('new_upstream_walsender_for_target', bool(new_entry and new_entry.get('state') == 'streaming'),
         new_entry and {k: new_entry.get(k) for k in ('application_name', 'state', 'slot_name',
                                                      'replay_lsn', 'sync_state')})

    slot_name = slot_name_from_member_name(target_name)
    new_slot = next((s for s in n_snap.get('slots') or [] if s.get('slot_name') == slot_name), None)
    mark('new_upstream_target_slot_active', bool(new_slot and new_slot.get('active')),
         new_slot and {k: new_slot.get(k) for k in ('slot_name', 'active', 'restart_lsn', 'wal_status')})

    # --- Old source no longer serves the target ---------------------------
    old_entry = replication_entry_for(s_snap, target_name)
    mark('old_upstream_no_longer_serves_target', old_entry is None,
         old_entry and {k: old_entry.get(k) for k in ('application_name', 'state')})

    completed = all(check['ok'] for check in checks.values())
    return {'completed': completed, 'checks': checks, 'evidence': evidence}


# ---------------------------------------------------------------------------
# Target-side durable manager (runs inside the Patroni daemon)
# ---------------------------------------------------------------------------

class HandoverManager:
    """Owns the target node's handover record and drives the local state machine.

    The record is persisted as JSON in the PostgreSQL data directory so that
    restarting the Patroni process (and with it PostgreSQL) during a handover
    re-adopts the same operation.  The manager is deliberately defensive: any
    unexpected error is recorded as ``blocked``/logged and never propagates
    into the HA loop.
    """

    def __init__(self, patroni: Any) -> None:
        self._patroni = patroni
        self._lock = threading.RLock()
        self._record: Optional[Dict[str, Any]] = None
        self._loaded = False
        self._last_progress_check = 0.0
        self._progress_interval = 1.5

    @property
    def record_path(self) -> str:
        data_dir = self._patroni.postgresql.data_dir
        return os.path.join(data_dir, RECORD_FILENAME)

    # -- persistence -------------------------------------------------------
    def _load(self) -> Optional[Dict[str, Any]]:
        if self._loaded:
            return self._record
        self._loaded = True
        try:
            with open(self.record_path, 'r', encoding='utf-8') as f:
                record = json.load(f)
            if isinstance(record, dict) and record.get('id') and record.get('target'):
                self._record = record
                logger.info('Handover record %s restored from %s (state=%s)',
                            record.get('id'), self.record_path, record.get('state'))
        except FileNotFoundError:
            self._record = None
        except Exception:
            logger.exception('Failed to load handover record from %s', self.record_path)
            self._record = None
        return self._record

    def _save(self) -> None:
        record = self._record
        if record is None:
            return
        path = self.record_path
        directory = os.path.dirname(path)
        try:
            os.makedirs(directory, exist_ok=True)
            tmp = '{0}.tmp.{1}'.format(path, os.getpid())
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(record, f, indent=2, sort_keys=True, default=str)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except Exception:
            logger.exception('Failed to persist handover record to %s', path)

    @staticmethod
    def _now() -> str:
        return time.strftime('%Y-%m-%dT%H:%M:%S%z')

    def _event(self, state: str, message: str) -> None:
        assert self._record is not None
        self._record.setdefault('events', []).append(
            {'at': self._now(), 'state': state, 'message': message})
        # Keep the event log bounded.
        self._record['events'] = self._record['events'][-50:]

    def _transition(self, state: str, reason: Optional[str] = None,
                    detail: Optional[str] = None, **extra: Any) -> None:
        assert self._record is not None
        self._record['state'] = state
        self._record['updated_at'] = self._now()
        if reason is not None:
            self._record['reason'] = reason
        if detail is not None:
            self._record['detail'] = detail
        self._record.update(extra)
        self._event(state, detail or reason or state)
        self._save()
        self._refresh_tags()

    # -- API ---------------------------------------------------------------
    def accept(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        """Accept a handover request (idempotent on ``id``).

        :returns: ``(http_status, response_body)``.
        """
        with self._lock:
            record = self._load()
            handover_id = str(payload.get('id') or '').strip()
            target = str(payload.get('target') or '').strip()
            new_upstream = str(payload.get('new_upstream') or payload.get('new-upstream') or '').strip()
            old_upstream = str(payload.get('old_upstream') or payload.get('old-upstream') or '').strip() or None

            if not handover_id or not target or not new_upstream:
                return 400, {'status': 'incomplete', 'outcome': OUTCOME_BAD_REQUEST,
                             'reason': REASON_BAD_REQUEST,
                             'detail': "request must contain 'id', 'target' and 'new_upstream'"}

            local_name = self._patroni.postgresql.name
            if target != local_name:
                return 409, {'status': 'incomplete', 'reason': 'wrong_target',
                             'detail': 'this node is {0!r}, request targets {1!r}'.format(local_name, target)}

            if record is not None:
                if record.get('id') == handover_id:
                    if record.get('target') == target and record.get('new_upstream') == new_upstream:
                        # A blocked record can be re-driven by an explicit retry.
                        if record.get('state') == STATE_BLOCKED and payload.get('retry'):
                            record['state'] = STATE_ACCEPTED
                            record['reason'] = None
                            record['detail'] = 'retry requested after blocked state'
                            self._event(STATE_ACCEPTED, 'retrying blocked handover')
                            self._save()
                            self._refresh_tags()
                            with _suppress(Exception):
                                self._patroni.ha.wakeup()
                            return 202, {
                                'accepted': True,
                                'idempotent': True,
                                'retried': True,
                                'record': dict(record),
                            }
                        return 200, {'accepted': True, 'idempotent': True,
                                     'record': dict(record)}
                    return 409, {'status': 'incomplete', 'outcome': OUTCOME_CONFLICT,
                                 'reason': REASON_ACTIVE_HANDOVER,
                                 'detail': 'handover id {0} was already used for '
                                           '{1} -> {2}'.format(handover_id, record.get('target'),
                                                               record.get('new_upstream')),
                                 'record': dict(record)}
                # Only an operation still in progress conflicts with a new id;
                # a completed or blocked record is history and may be superseded.
                if record.get('state') in (STATE_ACCEPTED, STATE_SWITCHING) \
                        and record.get('target') == target:
                    return 409, {'status': 'incomplete', 'outcome': OUTCOME_CONFLICT,
                                 'reason': REASON_ACTIVE_HANDOVER,
                                 'detail': 'a handover {0} -> {1} (id={2}, state={3}) is already active; '
                                           'retry it with its id'.format(
                                               record.get('old_upstream'), record.get('new_upstream'),
                                               record.get('id'), record.get('state')),
                                 'record': dict(record)}

            barrier = payload.get('barrier') or {}
            self._record = {
                'id': handover_id,
                'scope': self._patroni.postgresql.scope,
                'target': target,
                'old_upstream': old_upstream,
                'new_upstream': new_upstream,
                'state': STATE_ACCEPTED,
                'reason': None,
                'detail': 'request accepted; waiting for the HA cycle safety gate',
                'barrier': barrier,
                'slot_name': slot_name_from_member_name(target),
                'created_at': self._now(),
                'updated_at': self._now(),
                'attempts': 0,
                'checks': {},
                'events': [],
            }
            self._event(STATE_ACCEPTED,
                        'accepted handover {0} -> {1} (id={2})'.format(
                            old_upstream or '?', new_upstream, handover_id))
            self._save()
            self._refresh_tags()
            logger.info('Handover %s accepted on target %s: %s -> %s',
                        handover_id, target, old_upstream, new_upstream)
            # Wake the HA loop so the gate runs immediately.
            with _suppress(Exception):
                self._patroni.ha.wakeup()
            return 202, {
                'accepted': True,
                'idempotent': False,
                'state': STATE_ACCEPTED,
                'record': dict(self._record),
            }

    def status_dict(self) -> Dict[str, Any]:
        """Return the current record for ``GET /handover`` and ``/patroni``."""
        with self._lock:
            record = self._load()
            if record is None:
                return {'state': STATE_IDLE, 'target': self._patroni.postgresql.name}
            return dict(record)

    def upstream_override(self) -> Optional[str]:
        """Effective ``replicatefrom`` override for the local Patroni tags.

        Returns the new upstream once the safety gate has passed
        (``switching``/``completed``).  In ``accepted`` state the target keeps
        its configured upstream until the gate runs in the next HA cycle;
        ``blocked``/idle remove the override so the node stays on the old
        source.
        """
        with self._lock:
            record = self._load()
            if not record or record.get('target') != self._patroni.postgresql.name:
                return None
            if record.get('state') in (STATE_SWITCHING, STATE_COMPLETED):
                return record.get('new_upstream')
            return None

    def _refresh_tags(self) -> None:
        """Ask the Patroni daemon to merge the current override into its tags."""
        refresh = getattr(self._patroni, 'refresh_handover_tags', None)
        if callable(refresh):
            with _suppress(Exception):
                refresh()

    # -- HA cycle driver --------------------------------------------------
    def before_cycle(self, cluster: 'Cluster') -> None:
        """Drive the state machine from the HA loop; never raises."""
        try:
            with self._lock:
                record = self._load()
                if not record or record.get('target') != self._patroni.postgresql.name:
                    return
                state = record.get('state')
                if state == STATE_ACCEPTED:
                    self._run_gate(cluster)
                elif state == STATE_SWITCHING:
                    now = time.monotonic()
                    if now - self._last_progress_check >= self._progress_interval:
                        self._last_progress_check = now
                        self._check_progress(cluster)
                # completed/blocked are terminal for this record.
        except Exception:  # noqa: BLE001
            logger.exception('Handover manager cycle failed')

    def _run_gate(self, cluster: 'Cluster') -> None:
        assert self._record is not None
        record = self._record
        new_name = record['new_upstream']
        target_name = record['target']
        barrier_info = record.get('barrier') or {}
        barrier = lsn_to_int(barrier_info.get('lsn') or barrier_info.get('lsn_text') or 0)

        new_member = cluster.get_member(new_name, False)
        if new_member is None:
            new_member = cluster.get_member(new_name, True)
        if new_member is None or not new_member.is_running:
            self._transition(STATE_BLOCKED, REASON_MEMBER_NOT_RUNNING,
                             'new upstream {0!r} is missing or not running'.format(new_name))
            return

        plan = None
        try:
            target_member = cluster.get_member(target_name, False)
            old_name = record.get('old_upstream')
            old_member = cluster.get_member(old_name, False) if old_name else None
            if old_member is None and old_name:
                old_member = cluster.get_member(old_name, True)
            if target_member is None:
                # The local node itself is the target; build a member-like view
                # from the DCS cluster if present, otherwise use local state.
                target_member = cluster.get_member(self._patroni.postgresql.name, False)
            snapshots = {new_name: collect_snapshot(new_member)}
            if old_member is not None:
                snapshots[old_name] = collect_snapshot(old_member)
            if target_member is not None:
                snapshots[target_name] = collect_snapshot(target_member)
            elif barrier:
                # We at least need the new-upstream position check; synthesize
                # the preflight against the barrier stored in the record.
                n_snap = snapshots[new_name]
                if not n_snap.get('reachable'):
                    raise HandoverIncomplete({'reason': REASON_PG_UNREACHABLE,
                                              'detail': n_snap.get('error')})
                if int(n_snap.get('position') or 0) < barrier:
                    self._transition(STATE_BLOCKED, REASON_NEW_UPSTREAM_LAGGING,
                                     'new upstream {0} behind barrier {1}'.format(
                                         new_name, int_to_lsn(barrier)))
                    return
            if target_member is not None and old_member is not None:
                plan = evaluate_preflight(cluster, target_member, old_member,
                                          new_member, snapshots=snapshots)
                barrier = plan['barrier']['lsn']
                record['barrier'] = plan['barrier']
                record['slot_name'] = plan['slot_name']
                record['checks'] = plan['checks']

            slot = ensure_member_slot(new_member, record['slot_name'], pin_lsn=barrier or None)
            record['slot'] = slot
            record['attempts'] = int(record.get('attempts') or 0) + 1
            self._transition(STATE_SWITCHING,
                             detail='safety gate passed; effective upstream switched to {0}'.format(new_name),
                             checks=record.get('checks') or {'gate': 'passed'})
            logger.info(
                'Handover %s gate passed, slot %s pinned at %s; HA will follow %s',
                record['id'], record['slot_name'], int_to_lsn(barrier), new_name)
        except HandoverIncomplete as exc:
            result = exc.result
            self._transition(STATE_BLOCKED, result.get('reason', REASON_UNKNOWN),
                             result.get('detail', str(exc)), checks=result.get('checks', {}))
            logger.warning(
                'Handover %s blocked at gate: %s', record.get('id'), result.get('reason'))
        except Exception as exc:  # noqa: BLE001
            self._transition(STATE_BLOCKED, REASON_UNKNOWN,
                             'gate error: {0}: {1}'.format(type(exc).__name__, exc))
            logger.exception('Handover gate failed')

    def _check_progress(self, cluster: 'Cluster') -> None:
        assert self._record is not None
        record = self._record
        barrier = lsn_to_int((record.get('barrier') or {}).get('lsn') or 0)
        verdict = evaluate_completion(
            cluster, record['target'], record.get('old_upstream') or '',
            record['new_upstream'], barrier)
        record['last_verdict'] = {k: v for k, v in verdict['checks'].items()}
        if verdict['completed']:
            self._transition(STATE_COMPLETED,
                             detail='target is streaming from {0} and has passed barrier {1}'.format(
                                 record['new_upstream'], int_to_lsn(barrier)),
                             completed_at=self._now())
            logger.info('Handover %s completed: %s -> %s', record['id'],
                        record.get('old_upstream'), record['new_upstream'])
        # While not complete we simply keep waiting; the CLI owns the deadline.


# ---------------------------------------------------------------------------
# CLI-side orchestration helpers
# ---------------------------------------------------------------------------

def build_result(status: str, outcome: str, handover_id: Optional[str], **extra: Any) -> Dict[str, Any]:
    result: Dict[str, Any] = {'status': status, 'outcome': outcome, 'handover_id': handover_id}
    result.update(extra)
    return result
