#!/usr/bin/env python3
"""Containerized twin of run_e2e.py for the Docker Compose harness.

Runs inside the ``runner`` container on the compose network and drives the same
scenario against two isolated clusters (ho-a / ho-b) whose nodes are separate
containers with identical member local names (primary/source/target/newsource).
Container-level injections use the mounted Docker socket (restart target,
stop old source); response loss uses fault_proxy.py on the runner.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime
from pathlib import Path

import psycopg2

sys.path.insert(0, '/opt/handover_e2e')
from checks import reconcile_ledger  # noqa: E402

REPORT_DIR = Path('/opt/handover_e2e/evidence')
REPORT_DIR.mkdir(parents=True, exist_ok=True)
RUN_ID = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + os.urandom(3).hex()

CLUSTERS = {
    'a': {
        'scope': 'ho-a', 'etcd': 'etcd-a:2379',
        'pg': {'primary': 'ho-a-primary:5432', 'source': 'ho-a-source:5432',
               'target': 'ho-a-target:5432', 'newsource': 'ho-a-newsource:5432'},
        'api': {'primary': 'ho-a-primary:8008', 'source': 'ho-a-source:8008',
                'target': 'ho-a-target:8008', 'newsource': 'ho-a-newsource:8008'},
        'target_published_api': 'runner:18083',
        'container': {'target': 'ho-a-target', 'source': 'ho-a-source'},
    },
    'b': {
        'scope': 'ho-b', 'etcd': 'etcd-b:2379',
        'pg': {'primary': 'ho-b-primary:5432', 'source': 'ho-b-source:5432',
               'target': 'ho-b-target:5432', 'newsource': 'ho-b-newsource:5432'},
        'api': {'primary': 'ho-b-primary:8008', 'source': 'ho-b-source:8008',
                'target': 'ho-b-target:8008', 'newsource': 'ho-b-newsource:8008'},
        'target_published_api': 'ho-b-target:8008',
        'container': {},
    },
}

report = {'run_id': RUN_ID, 'mode': 'docker', 'phases': [], 'started_at': datetime.now().isoformat()}
workloads = {}
proxy = None
reload_stop = threading.Event()
reload_stats = {'requests': 0, 'errors': 0}


def reload_worker(c='a', interval=2.0):
    while not reload_stop.is_set():
        for hp in CLUSTERS[c]['api'].values():
            try:
                req = urllib.request.Request('http://{0}/reload'.format(hp), data=b'', method='POST')
                with urllib.request.urlopen(req, timeout=3) as resp:
                    resp.read()
                reload_stats['requests'] += 1
            except Exception:
                reload_stats['errors'] += 1
        reload_stop.wait(interval)


def log(msg):
    print('[docker-e2e {0}] {1}'.format(datetime.now().strftime('%H:%M:%S'), msg), flush=True)


def phase(name, fn):
    log('PHASE {0}'.format(name))
    try:
        detail = fn() or {}
        report['phases'].append({'name': name, 'status': 'passed', 'detail': detail})
        write_report()
        log('PASS {0}'.format(name))
        return detail
    except Exception as exc:  # noqa: BLE001
        report['phases'].append({'name': name, 'status': 'failed',
                                 'error': '{0}: {1}'.format(type(exc).__name__, exc)})
        report['result'] = 'FAIL'
        write_report()
        log('FAIL {0}: {1}'.format(name, exc))
        raise


def write_report():
    report['finished_at'] = datetime.now().isoformat()
    with open(REPORT_DIR / 'docker-report.json', 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2, default=str)


def dsn(host, user='postgres'):
    return 'host={0} port=5432 user={1} dbname=postgres connect_timeout=5'.format(host, user)


def http_json(host_port, endpoint, timeout=5):
    url = 'http://{0}/{1}'.format(host_port, endpoint.strip('/'))
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode() or '{}')


def wait_member(c, member, role=None, timeout=180):
    hp = CLUSTERS[c]['api'][member]
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            st = http_json(hp, 'patroni')
            last = st
            if st.get('state') == 'running' and (role is None or st.get('role') == role):
                return st
        except Exception:
            pass
        time.sleep(1)
    raise TimeoutError('{0}/{1} not ready: {2}'.format(c, member, last))


def pg_exec(c, member, sql, fetch=True):
    conn = psycopg2.connect(dsn(CLUSTERS[c]['pg'][member]), connect_timeout=5)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()
        return cur.fetchall() if fetch and cur.description else []
    finally:
        conn.close()


def ctl_raw(c, args, timeout=120):
    cl = CLUSTERS[c]
    cmd = [sys.executable, '/opt/patroni-src/patronictl.py',
           '-d', 'etcd://{0}'.format(cl['etcd'])] + args
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return p


def ctl_handover(c, target, new, hid, extra=None, timeout=240):
    cl = CLUSTERS[c]
    cmd = [sys.executable, '/opt/patroni-src/patronictl.py',
           '-d', 'etcd://{0}'.format(cl['etcd']),
           'handover', cl['scope'], '--target', target, '--new-upstream', new,
           '--id', hid, '--json', '--poll-interval', '0.5', '--timeout', str(timeout - 20)]
    cmd += extra or []
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    try:
        payload = json.loads(p.stdout or '{}')
    except Exception:  # noqa: BLE001
        payload = {'_parse_error': p.stdout[-2000:]}
    return p.returncode, payload, p.stderr[-1500:]


def start_workload(c):
    ledger = '/tmp/ledger-{0}.jsonl'.format(c)
    log_f = open('/tmp/workload-{0}.log'.format(c), 'wb')
    p = subprocess.Popen([sys.executable, '/opt/handover_e2e/workload_client.py',
                          '--dsn', dsn(CLUSTERS[c]['pg']['primary']),
                          '--target-dsn', dsn(CLUSTERS[c]['pg']['target']),
                          '--cluster-id', 'ho-{0}'.format(c), '--writer-name', 'writer-local',
                          '--ledger', ledger, '--seq-start', '1', '--duration', '1500',
                          '--interval', '0.05'], stdout=log_f, stderr=subprocess.STDOUT)
    workloads[c] = p
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if os.path.exists(ledger) and sum(1 for _ in open(ledger, 'rb')) >= 5:
            return ledger
        time.sleep(0.5)
    raise RuntimeError('workload {0} did not produce records'.format(c))


def reconcile(c, wait=120, strict=False):
    return reconcile_ledger('/tmp/ledger-{0}.jsonl'.format(c),
                            dsn(CLUSTERS[c]['pg']['target']), 'ho-{0}'.format(c),
                            wait_seconds=wait, poll_interval=1, strict_extras=strict)


def _final_drain():
    reload_stop.set()
    for p in workloads.values():
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
    for p in workloads.values():
        try:
            p.wait(timeout=20)
        except subprocess.TimeoutExpired:
            p.kill()
    time.sleep(3)
    result = {'a': reconcile('a', wait=180, strict=True),
              'b': reconcile('b', wait=180, strict=True), 'reload_worker': dict(reload_stats)}
    for c in ('a', 'b'):
        sp = Path('/tmp/ledger-{0}.jsonl.stats.json'.format(c))
        if sp.exists():
            wstats = json.loads(sp.read_text())
            if wstats.get('write_errors', 0) != 0:
                raise AssertionError('workload {0} write errors: {1}'.format(
                    c, wstats['write_errors']))
            result['writer_{0}'.format(c)] = wstats
    return result


def docker(*args, timeout=60):
    return subprocess.run(['docker'] + list(args), capture_output=True, text=True, timeout=timeout)


def wait_topology(c, parent, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            st = http_json(CLUSTERS[c]['api']['target'], 'patroni')
            rec = pg_exec(c, 'target', 'SELECT status, sender_port FROM pg_catalog.pg_stat_wal_receiver')
            if st.get('tags', {}).get('replicatefrom') == parent and rec and rec[0][0] == 'streaming':
                return {'tags': st.get('tags'), 'receiver': rec[0]}
        except Exception:
            pass
        time.sleep(1)
    raise AssertionError('topology target->{0} not established'.format(parent))


def main():
    threading.Thread(target=reload_worker, args=('a',), daemon=True).start()
    try:
        phase('wait-clusters', lambda: {
            c: {m: wait_member(c, m, 'primary' if m == 'primary' else 'replica')
                for m in ('primary', 'source', 'target', 'newsource')} for c in ('a', 'b')})
        phase('initial-topology', lambda: {'a': wait_topology('a', 'source'),
                                            'b': wait_topology('b', 'source')})
        phase('start-workloads', lambda: {c: start_workload(c) for c in ('a', 'b')})
        phase('initial-reconcile', lambda: {'a': reconcile('a'), 'b': reconcile('b')})

        phase('cluster-b-handover', lambda: _b_handover())
        phase('a-lag-and-retry', lambda: _a_lag())
        phase('a-response-loss', lambda: _a_loss())
        phase('a-restart-during-handover', lambda: _a_restart())
        phase('a-stop-old-source', lambda: _a_stop_source())
        phase('cross-cluster-identity', lambda: _identity())
        phase('final-drain-strict-reconcile', _final_drain)
        report['result'] = 'PASS'
        log('ALL DOCKER PHASES PASSED')
        write_report()
        return 0
    except Exception:
        report['result'] = 'FAIL'
        write_report()
        return 1
    finally:
        reload_stop.set()
        for p in workloads.values():
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        if proxy is not None and proxy.poll() is None:
            proxy.terminate()


def _b_handover():
    rc, payload, stderr = ctl_handover('b', 'target', 'newsource', 'b-' + RUN_ID)
    if rc != 0 or payload.get('status') != 'completed':
        raise AssertionError('B handover rc={0} {1} {2}'.format(rc, json.dumps(payload)[:1500], stderr))
    return {'reconcile': reconcile('b')}


def _a_lag():
    n, t = CLUSTERS['a']['pg']['newsource'], CLUSTERS['a']['pg']['target']
    ctl_raw('a', ['pause', CLUSTERS['a']['scope']])
    time.sleep(2)
    try:
        pg_exec('a', 'newsource', 'SELECT pg_catalog.pg_wal_replay_pause()')
        from patroni.handover import lsn_to_int
        gap = 0
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            tr = lsn_to_int(pg_exec('a', 'target', 'SELECT pg_last_wal_replay_lsn()')[0][0])
            nr = lsn_to_int(pg_exec('a', 'newsource', 'SELECT pg_last_wal_replay_lsn()')[0][0])
            gap = tr - nr
            if gap > 0:
                break
            time.sleep(1)
        if gap <= 0:
            raise AssertionError('lag not induced')
        hid = 'lag-' + RUN_ID
        rc, payload, _ = ctl_handover('a', 'target', 'newsource', hid)
        if rc != 3 or payload.get('reason') != 'new_upstream_lagging':
            raise AssertionError('expected lagging incomplete, got rc={0} {1}'.format(
                rc, json.dumps(payload)[:1500]))
    finally:
        with __import__('contextlib').suppress(Exception):
            pg_exec('a', 'newsource', 'SELECT pg_catalog.pg_wal_replay_resume()')
        ctl_raw('a', ['resume', CLUSTERS['a']['scope']])
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        tr = lsn_to_int(pg_exec('a', 'target', 'SELECT pg_last_wal_replay_lsn()')[0][0])
        nr = lsn_to_int(pg_exec('a', 'newsource', 'SELECT pg_last_wal_replay_lsn()')[0][0])
        if nr >= tr:
            break
        time.sleep(1)
    rc2, payload2, stderr2 = ctl_handover('a', 'target', 'newsource', hid)
    if rc2 != 0 or payload2.get('status') != 'completed':
        raise AssertionError('lag retry failed rc={0} {1} {2}'.format(rc2, json.dumps(payload2)[:1500], stderr2))
    return {'gap': gap, 'reconcile': reconcile('a')}


def _a_loss():
    global proxy
    hid = 'loss-' + RUN_ID
    log_f = open('/tmp/fault-proxy.log', 'wb')
    proxy = subprocess.Popen([sys.executable, '/opt/handover_e2e/fault_proxy.py',
                              '--listen-host', '0.0.0.0', '--listen-port', '18083',
                              '--target-host', 'ho-a-target', '--target-port', '8008',
                              '--fault-id', hid, '--log', '/tmp/fault-events.jsonl'],
                             stdout=log_f, stderr=subprocess.STDOUT)
    time.sleep(2)
    rc, payload, _ = ctl_handover('a', 'target', 'source', hid, timeout=120)
    if rc != 4 or payload.get('status') != 'uncertain':
        raise AssertionError('expected uncertain rc=4, got rc={0} {1}'.format(rc, json.dumps(payload)[:1200]))
    time.sleep(4)
    rc2, payload2, stderr2 = ctl_handover('a', 'target', 'source', hid, timeout=200)
    if rc2 != 0 or payload2.get('status') != 'completed':
        raise AssertionError('loss retry failed rc={0} {1} {2}'.format(rc2, json.dumps(payload2)[:1500], stderr2))
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        try:
            rec = http_json(CLUSTERS['a']['api']['target'], 'handover')
            if rec.get('id') == hid and rec.get('state') == 'completed':
                break
        except Exception:
            pass
        time.sleep(0.5)
    return {'reconcile': reconcile('a')}


def _a_restart():
    hid = 'restart-' + RUN_ID
    cmd = [sys.executable, '/opt/patroni-src/patronictl.py', '-d', 'etcd://etcd-a:2379',
           'handover', 'ho-a', '--target', 'target', '--new-upstream', 'newsource',
           '--id', hid, '--json', '--poll-interval', '0.5', '--timeout', '120']
    out = open('/tmp/restart-handover.json', 'wb')
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 90
    state = None
    while time.monotonic() < deadline:
        try:
            rec = http_json(CLUSTERS['a']['api']['target'], 'handover')
            state = rec.get('state')
            if rec.get('id') == hid and state in ('switching', 'completed'):
                break
        except Exception:
            pass
        time.sleep(0.5)
    if state not in ('switching', 'completed'):
        raise AssertionError('restart record did not reach switching: {0}'.format(state))
    time.sleep(1.0)
    r = docker('restart', 'ho-a-target')
    if r.returncode != 0:
        raise AssertionError('docker restart failed: {0}'.format(r.stderr))
    wait_member('a', 'target', timeout=180)
    try:
        proc.wait(timeout=170)
    except subprocess.TimeoutExpired:
        proc.kill()
        raise AssertionError('handover CLI did not finish after container restart')
    payload = json.loads(Path('/tmp/restart-handover.json').read_text() or '{}')
    if proc.returncode != 0 or payload.get('status') != 'completed':
        rc2, payload2, _ = ctl_handover('a', 'target', 'newsource', hid, timeout=200)
        if rc2 != 0 or payload2.get('status') != 'completed':
            raise AssertionError('post-restart convergence failed: {0}'.format(json.dumps(payload2)[:1500]))
    return {'reconcile': reconcile('a', wait=150)}


def _a_stop_source():
    r = docker('stop', 'ho-a-source')
    if r.returncode != 0:
        raise AssertionError('docker stop source failed: {0}'.format(r.stderr))
    time.sleep(6)
    rec = pg_exec('a', 'target', 'SELECT status, sender_port FROM pg_catalog.pg_stat_wal_receiver')
    entry = pg_exec('a', 'newsource',
                    "SELECT state FROM pg_catalog.pg_stat_replication WHERE application_name='target'")
    if not rec or rec[0][0] != 'streaming' or int(rec[0][1]) != 5432:
        # sender_port is the peer (newsource) container's PG port (5432); host is not compared.
        raise AssertionError('target receiver after source stop: {0}'.format(rec))
    if not entry or entry[0][0] != 'streaming':
        raise AssertionError('newsource walsender for target missing: {0}'.format(entry))
    return {'reconcile_final': reconcile('a', wait=150)}


def _identity():
    data = {}
    for c in ('a', 'b'):
        rows = [json.loads(line) for line in Path('/tmp/ledger-{0}.jsonl'.format(c)).read_text().splitlines() if line]
        data[c] = rows
    seqs_a = sorted(r['seq'] for r in data['a'])
    seqs_b = sorted(r['seq'] for r in data['b'])
    overlap = set(seqs_a) & set(seqs_b)
    if not overlap:
        raise AssertionError('no shared sequence numbers')
    names_a = sorted(CLUSTERS['a']['pg'])
    names_b = sorted(CLUSTERS['b']['pg'])
    if names_a != names_b or names_a != ['newsource', 'primary', 'source', 'target']:
        raise AssertionError('member names differ: {0} vs {1}'.format(names_a, names_b))
    counts = {}
    for c in ('a', 'b'):
        rows = pg_exec(c, 'target', 'SELECT cluster_id, count(*) FROM ho_logical_records GROUP BY cluster_id')
        counts[c] = {r[0]: r[1] for r in rows}
    if set(counts['a']) != {'ho-a'} or set(counts['b']) != {'ho-b'}:
        raise AssertionError('cross-cluster leakage {0}'.format(counts))
    return {'shared_names': names_a, 'reused_seq_count': len(overlap), 'counts': counts}


if __name__ == '__main__':
    sys.exit(main())
