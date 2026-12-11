"""Unit tests for the controlled cascade upstream handover protocol."""

import json
import os
from unittest import mock

import pytest
from click.testing import CliRunner

from patroni import handover as ho
from patroni.ctl import ctl

patch = mock.patch


class FakeMember:
    """Minimal Member stand-in implementing the surface used by handover."""

    def __init__(self, name, state='running', role='replica', tags=None,
                 host='127.0.0.1', port=5432, timeline=1, api_port=None):
        self.name = name
        self.data = {
            'state': state,
            'role': role,
            'tags': tags or {},
            'timeline': timeline,
            'conn_url': 'postgres://postgres@{0}:{1}/postgres'.format(host, port),
            'api_url': 'http://{0}:{1}'.format(host, api_port or (port + 10000)),
        }

    @property
    def state(self):
        return self.data['state']

    @property
    def is_running(self):
        return self.data['state'] == 'running'

    @property
    def tags(self):
        return self.data['tags']

    @property
    def api_url(self):
        return self.data['api_url']

    def conn_kwargs(self, auth=None):
        from urllib.parse import urlparse
        parsed = urlparse(self.data['conn_url'])
        return {'host': parsed.hostname, 'port': parsed.port or 5432, 'dbname': 'postgres'}

    def get_endpoint_url(self, endpoint=None):
        return (self.data['api_url'].rstrip('/') + '/' + (endpoint or '')).rstrip('/')


class FakeCluster:
    def __init__(self, members, leader_name='primary'):
        self.members = members
        self.leader = mock.Mock() if leader_name else None
        if self.leader is not None:
            self.leader.name = leader_name
            self.leader.member = next((m for m in members if m.name == leader_name), None)

    def get_member(self, name, fallback=True):
        member = next((m for m in self.members if m.name == name), None)
        if member is None and fallback and self.leader is not None and self.leader.name == name:
            return self.leader.member or self.leader
        return member


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows
        self.description = [('col',)] if rows else None

    def execute(self, sql, params=None):
        pass

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, segment='00000001000000000000000A'):
        self.segment = segment
        self.closed = False

    def cursor(self):
        return FakeCursor([(self.segment,)])

    def close(self):
        self.closed = True


def snapshot(replay=1000, receive=None, in_recovery=True, receiver_status='streaming',
             receiver_conninfo="host=127.0.0.1 port=5433", sender_host='127.0.0.1',
             sender_port=5433, replication=None, slots=None, wal_files=None, reachable=True):
    return {
        'reachable': reachable,
        'in_recovery': in_recovery,
        'position': replay if in_recovery else replay,
        'receive_lsn': receive if receive is not None else replay,
        'replay_lsn': replay,
        'wal_receiver': ({'status': receiver_status, 'conninfo': receiver_conninfo,
                          'sender_host': sender_host, 'sender_port': sender_port}
                         if receiver_status else None),
        'replication': replication or [],
        'slots': slots or [],
        'wal_files': wal_files if wal_files is not None else [
            '00000001000000000000000A', '00000001000000000000000B'],
        'error': None if reachable else 'boom',
    }


def test_lsn_helpers_roundtrip():
    assert ho.lsn_to_int('0/10') == 16
    assert ho.int_to_lsn(16) == '0/10'
    assert ho.lsn_to_int(0x100000000 + 42) == 0x100000000 + 42
    assert ho.int_to_lsn(ho.lsn_to_int('A/12345678')) == 'A/12345678'


def test_parse_host_port():
    assert ho.parse_host_port("host=db.example port=5432 user=postgres") == ('db.example', 5432)
    assert ho.parse_host_port("host='127.0.0.1' port='5433'") == ('127.0.0.1', 5433)
    assert ho.parse_host_port(None) == (None, None)


def test_resolve_topology_happy_and_default_old_source():
    primary = FakeMember('primary', role='primary', port=5432)
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([primary, source, target, newsource])
    topo = ho.resolve_topology(cluster, 'target', 'newsource')
    assert topo['old_name'] == 'source'
    assert topo['target'].name == 'target'
    assert topo['old_upstream'].name == 'source'
    assert topo['new_upstream'].name == 'newsource'


@pytest.mark.parametrize('target,new,old,reason', [
    ('ghost', 'newsource', None, ho.REASON_MEMBER_NOT_FOUND),
    ('target', 'target', None, ho.REASON_SAME_UPSTREAM),
    ('primary', 'newsource', None, ho.REASON_TARGET_IS_LEADER),
])
def test_resolve_topology_rejects_invalid_references(target, new, old, reason):
    primary = FakeMember('primary', role='primary', port=5432)
    source = FakeMember('source', port=5433)
    t = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    n = FakeMember('newsource', port=5435)
    cluster = FakeCluster([primary, source, t, n])
    with pytest.raises(ho.HandoverIncomplete) as exc:
        ho.resolve_topology(cluster, target, new, old)
    assert exc.value.result['reason'] == reason


def test_preflight_happy_path_with_snapshots():
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([FakeMember('primary', role='primary', port=5432),
                          source, target, newsource])
    snaps = {
        'target': snapshot(replay=1000, sender_port=5433, receiver_conninfo='host=127.0.0.1 port=5433'),
        'old_upstream': snapshot(
            replay=1200, in_recovery=True, receiver_status=None,
            replication=[{'application_name': 'target', 'state': 'streaming'}]),
        'new_upstream': snapshot(replay=2000, sender_port=5435,
                                 wal_files=['00000001000000000000000A']),
    }
    with mock.patch.object(ho, 'connect_pg', return_value=FakeConn('00000001000000000000000A')):
        plan = ho.evaluate_preflight(cluster, target, source, newsource, snapshots=snaps)
    assert plan['barrier']['lsn'] == 1000
    assert plan['slot_name'] == 'target'
    assert plan['checks']['new_upstream_caught_up']['lag_bytes'] == 1000


def test_preflight_new_upstream_lagging_is_explicit_incomplete():
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([FakeMember('primary', role='primary', port=5432),
                          source, target, newsource])
    snaps = {
        'target': snapshot(replay=5000, sender_port=5433),
        'old_upstream': snapshot(replay=5100, receiver_status=None),
        'new_upstream': snapshot(replay=1000),
    }
    with pytest.raises(ho.HandoverIncomplete) as exc:
        ho.evaluate_preflight(cluster, target, source, newsource, snapshots=snaps)
    assert exc.value.result['reason'] == ho.REASON_NEW_UPSTREAM_LAGGING
    assert 'behind target' in exc.value.result['detail']


def test_preflight_detects_wrong_old_upstream():
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([FakeMember('primary', role='primary', port=5432),
                          source, target, newsource])
    snaps = {
        'target': snapshot(replay=1000, sender_port=5499,
                           receiver_conninfo='host=127.0.0.1 port=5499'),
        'old_upstream': snapshot(replay=1200, receiver_status=None),
        'new_upstream': snapshot(replay=2000),
    }
    with pytest.raises(ho.HandoverIncomplete) as exc:
        ho.evaluate_preflight(cluster, target, source, newsource, snapshots=snaps)
    assert exc.value.result['reason'] == ho.REASON_WRONG_OLD_UPSTREAM


def test_preflight_missing_wal_segment_blocks():
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([FakeMember('primary', role='primary', port=5432),
                          source, target, newsource])
    snaps = {
        'target': snapshot(replay=1000, sender_port=5433),
        'old_upstream': snapshot(replay=1200, receiver_status=None),
        'new_upstream': snapshot(replay=5000, wal_files=['00000001000000000000000F']),
    }
    with mock.patch.object(ho, 'connect_pg', return_value=FakeConn('00000001000000000000000A')):
        with pytest.raises(ho.HandoverIncomplete) as exc:
            ho.evaluate_preflight(cluster, target, source, newsource, snapshots=snaps)
    assert exc.value.result['reason'] == ho.REASON_WAL_SEGMENT_MISSING


def test_completion_verdict_requires_all_signals():
    primary = FakeMember('primary', role='primary', port=5432)
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'newsource'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([primary, source, target, newsource])
    snaps = {
        'target': snapshot(replay=2000, sender_port=5435,
                           receiver_conninfo='host=127.0.0.1 port=5435'),
        'old_upstream': snapshot(replay=2100, receiver_status=None, replication=[]),
        'new_upstream': snapshot(
            replay=2100, receiver_status=None,
            replication=[{'application_name': 'target', 'state': 'streaming'}],
            slots=[{'slot_name': 'target', 'slot_type': 'physical',
                    'active': True, 'restart_lsn': 1000}]),
    }
    verdict = ho.evaluate_completion(cluster, 'target', 'source', 'newsource', 1000,
                                     snapshots=snaps)
    assert verdict['completed'] is True
    assert all(c['ok'] for c in verdict['checks'].values())

    # Tag not yet propagated -> not complete.
    target_bad = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    cluster_bad = FakeCluster([primary, source, target_bad, newsource])
    verdict_bad = ho.evaluate_completion(cluster_bad, 'target', 'source', 'newsource', 1000,
                                         snapshots=snaps)
    assert verdict_bad['completed'] is False
    assert verdict_bad['checks']['patroni_target_tag_points_to_new']['ok'] is False


class FakePatroni:
    def __init__(self, data_dir):
        self.postgresql = mock.Mock()
        self.postgresql.data_dir = data_dir
        self.postgresql.name = 'target'
        self.postgresql.scope = 'cluster-a'
        self.ha = mock.Mock()


def test_manager_accept_idempotent_conflict_and_override(tmp_path):
    manager = ho.HandoverManager(FakePatroni(str(tmp_path)))
    payload = {'id': 'ho-1', 'target': 'target', 'new_upstream': 'newsource',
               'old_upstream': 'source', 'barrier': {'lsn': 1000}}
    status, body = manager.accept(payload)
    assert status == 202 and body['state'] == ho.STATE_ACCEPTED
    # The override is only applied after the safety gate passes (switching).
    assert manager.upstream_override() is None
    assert os.path.exists(os.path.join(str(tmp_path), ho.RECORD_FILENAME))

    # Once the gate transitions the record to switching the override applies.
    manager._transition(ho.STATE_SWITCHING, detail='gate passed')
    assert manager.upstream_override() == 'newsource'

    # Same id replays the same record.
    status2, body2 = manager.accept(dict(payload))
    assert status2 == 200 and body2['idempotent'] is True

    # Different id while active conflicts.
    status3, body3 = manager.accept({**payload, 'id': 'ho-2'})
    assert status3 == 409 and body3['reason'] == ho.REASON_ACTIVE_HANDOVER

    # Malformed request.
    status4, _ = manager.accept({'id': 'x'})
    assert status4 == 400

    # Request for another node.
    status5, body5 = manager.accept({**payload, 'id': 'ho-3', 'target': 'other'})
    assert status5 == 409 and body5['reason'] == 'wrong_target'


def test_manager_gate_transitions_to_switching_and_completes(tmp_path):
    patroni = FakePatroni(str(tmp_path))
    manager = ho.HandoverManager(patroni)
    manager.accept({'id': 'ho-gate', 'target': 'target', 'new_upstream': 'newsource',
                    'old_upstream': 'source', 'barrier': {'lsn': 1000}})

    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([FakeMember('primary', role='primary', port=5432),
                          source, target, newsource])

    target_snap = snapshot(replay=1000, sender_port=5433)
    source_snap = snapshot(replay=1200, receiver_status=None)
    new_snap = snapshot(replay=2000, wal_files=['00000001000000000000000A'])

    with mock.patch.object(ho, 'collect_snapshot', side_effect=lambda m, timeout=5: {
            'source': source_snap, 'target': target_snap, 'newsource': new_snap}[m.name]), \
            mock.patch.object(ho, 'connect_pg', return_value=FakeConn()), \
            mock.patch.object(ho, 'ensure_member_slot', return_value={
                'created': True, 'slot_name': 'target', 'active': False, 'restart_lsn': 1000}):
        manager.before_cycle(cluster)
        assert manager.status_dict()['state'] == ho.STATE_SWITCHING
        assert manager.upstream_override() == 'newsource'

        # Progress check sees the joint completion conditions.
        with mock.patch.object(ho, 'evaluate_completion', return_value={
                'completed': True, 'checks': {'x': {'ok': True}}}) as ev:
            manager._last_progress_check = 0.0
            manager._check_progress(cluster)
        assert manager.status_dict()['state'] == ho.STATE_COMPLETED
        assert manager.upstream_override() == 'newsource'  # stays as effective topology
        assert ev.called


def test_manager_gate_blocks_on_lagging_new_upstream(tmp_path):
    patroni = FakePatroni(str(tmp_path))
    manager = ho.HandoverManager(patroni)
    manager.accept({'id': 'ho-block', 'target': 'target', 'new_upstream': 'newsource',
                    'old_upstream': 'source', 'barrier': {'lsn': 5000}})
    source = FakeMember('source', port=5433)
    target = FakeMember('target', port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([source, target, newsource])
    snaps = {'source': snapshot(replay=5100, receiver_status=None),
             'target': snapshot(replay=5000, sender_port=5433),
             'newsource': snapshot(replay=1000)}
    with mock.patch.object(ho, 'collect_snapshot', side_effect=lambda m, timeout=5: snaps[m.name]):
        manager.before_cycle(cluster)
    record = manager.status_dict()
    assert record['state'] == ho.STATE_BLOCKED
    assert record['reason'] == ho.REASON_NEW_UPSTREAM_LAGGING
    # Blocked handover must not override the configured old upstream.
    assert manager.upstream_override() is None


class RecoveryCursor:
    """Cursor whose pg_walfile_name query fails during recovery, like a standby."""
    description = [('?',)]

    def execute(self, sql, params=None):
        if 'pg_walfile_name' in sql:
            import psycopg2
            raise psycopg2.errors.ObjectNotInPrerequisiteState(
                'recovery is in progress\nHINT:  pg_walfile_name() cannot be executed during recovery.')
        if 'wal_segment_size' in sql:
            self._settings = True

    def fetchone(self):
        if getattr(self, '_settings', False):
            return (2048,)
        return None


def test_wal_segment_name_fallback_on_standby():
    # LSN 0/502F3A8 (84079528) lives in segment 5 of timeline 1 (16MB segments).
    name = ho.wal_segment_name(RecoveryCursor(), 84079528, timeline=1)
    assert name == '000000010000000000000005'
    assert ho.wal_segment_name(FakeCursor([('00000001000000000000000A',)]), 1000) == \
        '00000001000000000000000A'


def test_completed_record_can_be_superseded_by_new_id(tmp_path):
    patroni = FakePatroni(str(tmp_path))
    manager = ho.HandoverManager(patroni)
    manager.accept({'id': 'ho-done', 'target': 'target', 'new_upstream': 'newsource',
                    'old_upstream': 'source', 'barrier': {'lsn': 1}})
    manager._transition(ho.STATE_COMPLETED)
    assert manager.upstream_override() == 'newsource'
    # A brand-new handover id must be accepted despite the completed record.
    status, body = manager.accept({
        'id': 'ho-next', 'target': 'target',
        'new_upstream': 'source', 'old_upstream': 'newsource',
        'barrier': {'lsn': 2}})
    assert status == 202 and body['record']['id'] == 'ho-next'
    assert manager.status_dict()['state'] == ho.STATE_ACCEPTED
    # A second in-progress request with another id still conflicts.
    manager._transition(ho.STATE_SWITCHING)
    status3, body3 = manager.accept({'id': 'ho-busy', 'target': 'target',
                                     'new_upstream': 'newsource'})
    assert status3 == 409 and body3['reason'] == ho.REASON_ACTIVE_HANDOVER


@patch('patroni.ctl.load_config', return_value={})
def test_cli_help_lists_handover(_):
    runner = CliRunner()
    result = runner.invoke(ctl, ['handover', '--help'])
    assert result.exit_code == 0
    assert 'Safely hand a cascading replica' in result.output


@patch('patroni.ctl.load_config', return_value={})
@patch('patroni.ctl.get_dcs')
def test_cli_preflight_only_success(mock_get_dcs, _):
    primary = FakeMember('primary', role='primary')
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([primary, source, target, newsource])
    mock_get_dcs.return_value.get_cluster.return_value = cluster
    plan = {'target': 'target', 'old_upstream': 'source', 'new_upstream': 'newsource',
            'barrier': {'lsn': 1000, 'lsn_text': '0/3E8'}, 'slot_name': 'target',
            'checks': {}}
    with mock.patch.object(ho, 'resolve_topology', return_value={
            'target': target, 'old_upstream': source, 'new_upstream': newsource,
            'old_name': 'source'}), \
            mock.patch.object(ho, 'evaluate_preflight', return_value=plan), \
            mock.patch('patroni.ctl._probe_handover_record', return_value=None):
        result = CliRunner().invoke(
            ctl, ['handover', 'alpha', '--target', 'target', '--new-upstream', 'newsource',
                  '--preflight-only', '--json'])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload['status'] == 'ready'
    assert payload['plan']['barrier']['lsn'] == 1000


@patch('patroni.ctl.load_config', return_value={})
@patch('patroni.ctl.get_dcs')
def test_cli_preflight_failure_exits_incomplete(mock_get_dcs, _):
    mock_get_dcs.return_value.get_cluster.return_value = FakeCluster([])
    incomplete = ho.HandoverIncomplete({
        'status': 'incomplete', 'outcome': 'preflight_failed',
        'reason': ho.REASON_NEW_UPSTREAM_LAGGING, 'detail': 'too far behind', 'checks': {}})
    with mock.patch.object(ho, 'resolve_topology', side_effect=incomplete):
        result = CliRunner().invoke(
            ctl, ['handover', 'alpha', '--target', 'target', '--new-upstream', 'n', '--json'])
    assert result.exit_code == ho.EXIT_INCOMPLETE
    payload = json.loads(result.output)
    assert payload['status'] == 'incomplete'
    assert payload['reason'] == ho.REASON_NEW_UPSTREAM_LAGGING


class FakeHttpResponse:
    def __init__(self, status=200, data=b'{}'):
        self.status = status
        self.data = data


class FakeHttp:
    def __init__(self, responses):
        self._responses = responses
        self.calls = []

    def request(self, method, url, body=None, **kwargs):
        self.calls.append((method, url, body, kwargs))
        return self._responses.pop(0)


@patch('patroni.ctl.load_config', return_value={})
@patch('patroni.ctl.get_dcs')
def test_cli_full_handover_completes(mock_get_dcs, _):
    primary = FakeMember('primary', role='primary')
    source = FakeMember('source', port=5433)
    target = FakeMember('target', tags={'replicatefrom': 'source'}, port=5434)
    newsource = FakeMember('newsource', port=5435)
    cluster = FakeCluster([primary, source, target, newsource])
    mock_get_dcs.return_value.get_cluster.return_value = cluster
    plan = {'target': 'target', 'old_upstream': 'source', 'new_upstream': 'newsource',
            'barrier': {'lsn': 1000, 'lsn_text': '0/3E8'}, 'slot_name': 'target', 'checks': {}}
    http = FakeHttp([
        FakeHttpResponse(200, b'{"state":"idle"}'),                       # resume probe
        FakeHttpResponse(202, json.dumps({'accepted': True, 'state': 'switching'}).encode()),
        FakeHttpResponse(200, json.dumps({'state': 'switching'}).encode()),   # wait GET /handover
        FakeHttpResponse(200, b'{}'),                                          # wait GET /handover
        FakeHttpResponse(200, b'{}'),                                          # GET /patroni x3
        FakeHttpResponse(200, b'{}'),
        FakeHttpResponse(200, b'{}'),
    ])
    with mock.patch.object(ho, 'resolve_topology', return_value={
            'target': target, 'old_upstream': source, 'new_upstream': newsource,
            'old_name': 'source'}), \
            mock.patch.object(ho, 'evaluate_preflight', return_value=plan), \
            mock.patch('patroni.ctl.PatroniRequest', return_value=http), \
            mock.patch.object(ho, 'evaluate_completion',
                              side_effect=[{'completed': False, 'checks': {}, 'evidence': {}},
                                           {'completed': True, 'checks': {'ok': {'ok': True}},
                                            'evidence': {}}]):
        result = CliRunner().invoke(
            ctl, ['handover', 'alpha', '--target', 'target', '--new-upstream', 'newsource',
                  '--id', 'ho-cli-1', '--poll-interval', '0.01', '--timeout', '5', '--json'])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload['status'] == 'completed'
    assert payload['handover_id'] == 'ho-cli-1'
    post_calls = [c for c in http.calls if c[0] == 'POST']
    assert post_calls and post_calls[0][2]['id'] == 'ho-cli-1'


@patch('patroni.ctl.load_config', return_value={})
@patch('patroni.ctl.get_dcs')
def test_cli_transport_error_exits_uncertain(mock_get_dcs, _):
    target = FakeMember('target')
    source = FakeMember('source')
    newsource = FakeMember('newsource')
    cluster = FakeCluster([FakeMember('primary', role='primary'), source, target, newsource])
    mock_get_dcs.return_value.get_cluster.return_value = cluster
    plan = {'target': 'target', 'old_upstream': 'source', 'new_upstream': 'newsource',
            'barrier': {'lsn': 1}, 'slot_name': 'target', 'checks': {}}

    class BrokenHttp(FakeHttp):
        def request(self, *args, **kwargs):
            raise ConnectionError('response lost')

    with mock.patch.object(ho, 'resolve_topology', return_value={
            'target': target, 'old_upstream': source, 'new_upstream': newsource,
            'old_name': 'source'}), \
            mock.patch.object(ho, 'evaluate_preflight', return_value=plan), \
            mock.patch('patroni.ctl.PatroniRequest', return_value=BrokenHttp([])):
        result = CliRunner().invoke(
            ctl, ['handover', 'alpha', '--target', 'target', '--new-upstream', 'newsource',
                  '--id', 'ho-lost', '--json'])
    assert result.exit_code == ho.EXIT_UNCERTAIN
    payload = json.loads(result.output)
    assert payload['status'] == 'uncertain'
    assert 'ho-lost' in payload['retry']
