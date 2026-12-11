#!/usr/bin/env python3
"""End-to-end verification of controlled cascade upstream handover.

Runs TWO isolated Patroni clusters (each with etcd, a PostgreSQL primary and
three replicas named identically across clusters: primary/source/target/
newsource) plus continuous writers and ledger checkers, and exercises:

  * happy-path controlled handover with continuous legal writes;
  * new-upstream-lagging precondition -> explicit incomplete result, then a
    safe retry after the new upstream catches up;
  * lost handover response -> uncertain result + idempotent retry with --id;
  * target Patroni/PostgreSQL restart during the handover -> convergence;
  * stopping the old upstream after completion -> target keeps replicating
    from the new upstream and every confirmed record is present;
  * a second isolated cluster reusing the same member local names and record
    sequence numbers, with records distinguished by cluster identity.

Outputs a structured report (report.json) and exits non-zero on any failed
assertion.  Process-isolated mode uses local PostgreSQL/etcd binaries; the
Docker Compose harness drives the same scenario logic over container network.
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cluster import ClusterHarness, ClusterSpec, MemberSpec, http_json, wait_port  # noqa: E402
from checks import reconcile_ledger  # noqa: E402
from env import PGBIN, PYTHON, REPO, RUN_ROOT, env_for_subprocess  # noqa: E402

EVIDENCE_DIR = Path(REPO) / 'handover_e2e' / 'evidence'


def log(msg):
    print('[e2e {0}] {1}'.format(datetime.now().strftime('%H:%M:%S'), msg), flush=True)


def _text(value):
    if value is None:
        return ''
    return value if isinstance(value, str) else value.decode('utf-8', 'replace')


def parse_ctl_json(completed):
    stdout = _text(completed.stdout)
    stderr = _text(completed.stderr)
    try:
        return completed.returncode, json.loads(stdout or '{}'), stderr
    except Exception as exc:  # noqa: BLE001
        return completed.returncode, {'_parse_error': str(exc),
                                      'stdout': stdout[-2000:]}, stderr[-2000:]


class Scenario:
    def __init__(self, args):
        self.args = args
        self.run_id = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + os.urandom(3).hex()
        self.run_dir = Path(args.run_root) / ('run-' + self.run_id)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.report = {'run_id': self.run_id, 'run_dir': str(self.run_dir),
                       'started_at': datetime.now().isoformat(), 'phases': [], 'clusters': {}}
        self.harnesses = {}
        self.workloads = {}
        self.results = {}
        self.reload_stop = threading.Event()
        self.reload_thread = None
        self.reload_stats = {'requests': 0, 'errors': 0}

    def phase(self, name, fn):
        log('PHASE START: {0}'.format(name))
        started = time.monotonic()
        entry = {'name': name, 'started_at': datetime.now().isoformat()}
        try:
            detail = fn() or {}
            entry.update({'status': 'passed', 'elapsed': round(time.monotonic() - started, 2),
                          'detail': detail})
            log('PHASE PASS: {0} ({1}s)'.format(name, entry['elapsed']))
        except AssertionError as exc:
            entry.update({'status': 'failed', 'elapsed': round(time.monotonic() - started, 2),
                          'error': 'AssertionError: {0}'.format(exc)})
            log('PHASE FAIL: {0}: {1}'.format(name, exc))
            self.report['phases'].append(entry)
            self.write_report()
            raise
        except Exception as exc:  # noqa: BLE001
            entry.update({'status': 'error', 'elapsed': round(time.monotonic() - started, 2),
                          'error': '{0}: {1}'.format(type(exc).__name__, exc)})
            log('PHASE ERROR: {0}: {1}'.format(name, exc))
            self.report['phases'].append(entry)
            self.write_report()
            raise
        self.report['phases'].append(entry)
        self.write_report()
        return entry.get('detail', {})

    def write_report(self):
        self.report['finished_at'] = datetime.now().isoformat()
        path = self.run_dir / 'report.json'
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(self.report, f, indent=2, default=str)
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        latest = EVIDENCE_DIR / 'latest-report.json'
        with open(latest, 'w', encoding='utf-8') as f:
            json.dump(self.report, f, indent=2, default=str)
        shutil.copyfile(path, EVIDENCE_DIR / ('report-{0}.json'.format(self.run_id)))

    # -- topology construction --------------------------------------------
    def build_specs(self):
        common = [
            MemberSpec('primary', 25401, 28001),
            MemberSpec('source', 25402, 28002, replicatefrom=None),
            MemberSpec('target', 25403, 28003, replicatefrom='source',
                       api_publish_port=28103),
            MemberSpec('newsource', 25404, 28004),
        ]
        spec_a = ClusterSpec('a', 'ho-a', self.run_dir, etcd_port=23701, etcd_peer_port=23801,
                             members=common)
        common_b = [
            MemberSpec('primary', 25411, 28011),
            MemberSpec('source', 25412, 28012),
            MemberSpec('target', 25413, 28013, replicatefrom='source'),
            MemberSpec('newsource', 25414, 28014),
        ]
        spec_b = ClusterSpec('b', 'ho-b', self.run_dir, etcd_port=23702, etcd_peer_port=23802,
                             members=common_b)
        return {'a': ClusterHarness(spec_a), 'b': ClusterHarness(spec_b)}

    def start_cluster(self, h: ClusterHarness, with_loss_proxy=False, loss_id=None):
        cid = h.spec.cid
        h.start_etcd()
        if with_loss_proxy:
            target = h.spec.member('target')
            h.start_proxy(target, target.published_api_port, fault_id=loss_id,
                           log_name='fault-proxy-target.log')
        # Primary first, wait for it to become leader/running.
        primary = h.spec.member('primary')
        h.start_patroni(primary)
        h.wait_pg(primary, timeout=180)
        h.wait_member_state(primary, role='primary', timeout=180)
        for name in ('source', 'target', 'newsource'):
            m = h.spec.member(name)
            h.start_patroni(m)
            h.wait_pg(m, timeout=180)
        for name in ('source', 'target', 'newsource'):
            h.wait_member_state(h.spec.member(name), role='replica', timeout=180)
        # Wait for the initial cascade topology: target streaming from source.
        self._wait_topology(h, expected_target_parent='source', timeout=180)
        self.report['clusters'][cid] = {
            'scope': h.spec.scope, 'ports': {m.name: {'pg': m.pg_port, 'api': m.api_port,
                                                       'api_published': m.published_api_port}
                                              for m in h.spec.members}}

    def _wait_topology(self, h: ClusterHarness, expected_target_parent: str, timeout=120):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                t_status = http_json(h.api_url(h.spec.member('target'), 'patroni', real=True))
                tags = t_status.get('tags', {})
                receiver = None
                # /patroni status does not include wal receiver conninfo; query PG.
                import psycopg2
                conn = psycopg2.connect(h.pg_dsn(h.spec.member('target')), connect_timeout=3)
                try:
                    cur = conn.cursor()
                    cur.execute('SELECT status, sender_port FROM pg_catalog.pg_stat_wal_receiver')
                    receiver = cur.fetchone()
                finally:
                    conn.close()
                if tags.get('replicatefrom') == expected_target_parent and receiver and \
                        receiver[0] == 'streaming':
                    return {'tags': tags, 'receiver_status': receiver[0],
                            'sender_port': receiver[1]}
                last = {'tags': tags, 'receiver': receiver}
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
            time.sleep(1)
        raise AssertionError('topology target->{0} not established: {1}'.format(
            expected_target_parent, last))

    # -- workloads ---------------------------------------------------------
    def start_workload(self, h: ClusterHarness, cid: str):
        ledger = self.run_dir / 'ledger-{0}.jsonl'.format(cid)
        primary = h.spec.member('primary')
        target = h.spec.member('target')
        cmd = [PYTHON, str(Path(__file__).parent / 'workload_client.py'),
               '--dsn', h.pg_dsn(primary), '--target-dsn', h.pg_dsn(target),
               '--cluster-id', 'ho-{0}'.format(cid), '--writer-name', 'writer-local',
               '--ledger', str(ledger), '--seq-start', '1',
               '--duration', str(self.args.workload_duration), '--interval', '0.05']
        log = open(self.run_dir / 'workload-{0}.log'.format(cid), 'wb')
        proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                               env=env_for_subprocess(), cwd=str(self.run_dir))
        self.workloads[cid] = proc
        # Wait for the first committed records.
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if ledger.exists() and sum(1 for _ in open(ledger, 'rb')) >= 5:
                break
            if proc.poll() is not None:
                raise RuntimeError('workload {0} exited early'.format(cid))
            time.sleep(0.5)
        return ledger

    def stop_workloads(self):
        for cid, proc in self.workloads.items():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()

    def reconcile(self, cid: str, wait=120, strict=False):
        h = self.harnesses[cid]
        ledger = self.run_dir / 'ledger-{0}.jsonl'.format(cid)
        return reconcile_ledger(str(ledger), h.pg_dsn(h.spec.member('target')),
                                'ho-{0}'.format(cid), wait_seconds=wait, poll_interval=1,
                                strict_extras=strict)

    def phase_final_drain(self):
        # Reload activity covered all handover phases; stop it before the drain.
        self.stop_reload_worker()
        # Gracefully stop the continuous writers so the ledgers are final, then
        # require exact ledger == target row sets (no transient extra rows).
        self.stop_workloads()
        for cid in ('a', 'b'):
            proc = self.workloads.get(cid)
            if proc is not None:
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
        time.sleep(3)  # let the last commits and replication settle
        stats = {'a': self.reconcile('a', wait=180, strict=True),
                 'b': self.reconcile('b', wait=180, strict=True)}
        writer_stats = {}
        for cid in ('a', 'b'):
            sp = self.run_dir / 'ledger-{0}.jsonl.stats.json'.format(cid)
            if sp.exists():
                writer_stats[cid] = json.loads(sp.read_text())
                if writer_stats[cid].get('write_errors', 0) != 0:
                    raise AssertionError(
                        'workload {0} reported {1} write errors during the run'.format(
                            cid, writer_stats[cid]['write_errors']))
        stats['writer_stats'] = writer_stats
        stats['reload_worker'] = dict(self.reload_stats)
        return stats

    # -- handover invocation ----------------------------------------------
    def handover(self, cid, target, new, handover_id, extra=None, timeout=200):
        h = self.harnesses[cid]
        completed = h.ctl_handover(target, new, '--id', handover_id,
                                   *(extra or []), timeout=timeout)
        rc, payload, stderr = parse_ctl_json(completed)
        return rc, payload, stderr

    def wait_record_id(self, h: ClusterHarness, handover_id: str, states, timeout: float = 60):
        """Poll the target's real ``GET /handover`` until *id* is in *states*."""
        url = h.api_url(h.spec.member('target'), 'handover', real=True)
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                rec = http_json(url, timeout=3)
                last = rec
                if rec.get('id') == handover_id and rec.get('state') in states:
                    return rec
            except Exception:
                pass
            time.sleep(0.25)
        raise AssertionError('handover record {0} did not reach {1}; last={2}'.format(
            handover_id, states, last))

    def wait_record_state(self, h: ClusterHarness, state: str, timeout=60,
                          use_proxy=False):
        url = h.api_url(h.spec.member('target'), 'handover', real=not use_proxy)
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                rec = http_json(url, timeout=3)
                last = rec
                if rec.get('state') == state or (isinstance(state, tuple) and rec.get('state') in state):
                    return rec
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
            time.sleep(0.5)
        raise AssertionError('handover record did not reach {0}: {1}'.format(state, last))

    # -- phases ------------------------------------------------------------
    def phase_setup(self):
        self.harnesses = self.build_specs()
        a, b = self.harnesses['a'], self.harnesses['b']
        loss_id = 'loss-{0}'.format(self.run_id)
        self.loss_id = loss_id
        self.phase('start-cluster-a', lambda: self.start_cluster(a, with_loss_proxy=True,
                                                                 loss_id=loss_id))
        self.phase('start-cluster-b', lambda: self.start_cluster(b))
        ledgers = {}
        ledgers['a'] = self.phase('start-workload-a', lambda: self.start_workload(a, 'a'))
        ledgers['b'] = self.phase('start-workload-b', lambda: self.start_workload(b, 'b'))
        self.ledgers = ledgers
        self.phase('initial-reconcile-a', lambda: self.reconcile('a', wait=90))
        self.phase('initial-reconcile-b', lambda: self.reconcile('b', wait=90))
        # Continuously reload cluster A member configuration (POST /reload)
        # throughout the handover window to prove reloads do not cause
        # handover-induced failures of legitimate traffic.
        self.start_reload_worker('a')
        return {'loss_id': loss_id}

    def start_reload_worker(self, cid='a', interval=2.0):
        def worker():
            h = self.harnesses[cid]
            while not self.reload_stop.is_set():
                for m in h.spec.members:
                    url = 'http://127.0.0.1:{0}/reload'.format(m.api_port)
                    try:
                        req = urllib.request.Request(url, data=b'', method='POST')
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            resp.read()
                        self.reload_stats['requests'] += 1
                    except Exception:
                        # The deliberate target restart can briefly refuse the
                        # reload; that is recorded but does not fail the run.
                        self.reload_stats['errors'] += 1
                self.reload_stop.wait(interval)
        self.reload_thread = threading.Thread(target=worker, daemon=True)
        self.reload_thread.start()

    def stop_reload_worker(self):
        self.reload_stop.set()
        if self.reload_thread is not None:
            self.reload_thread.join(timeout=10)

    def phase_cluster_b_handover(self):
        rc, payload, stderr = self.handover('b', 'target', 'newsource',
                                             'b-handover-{0}'.format(self.run_id))
        log('cluster B handover rc={0} status={1}'.format(rc, payload.get('status')))
        if rc != 0 or payload.get('status') != 'completed':
            raise AssertionError('cluster B handover failed: rc={0} payload={1} stderr={2}'.format(
                rc, json.dumps(payload, default=str)[:2000], stderr[-1000:]))
        stats = self.reconcile('b', wait=120)
        topo = self.harnesses['b'].ctl(['topology', self.harnesses['b'].spec.scope, '--format', 'json'])
        return {'handover': {k: payload.get(k) for k in ('status', 'handover_id', 'elapsed_seconds',
                                                          'barrier')},
                'reconcile': stats, 'topology_rc': topo.returncode,
                'topology_stdout': _text(topo.stdout)[:4000]}

    def phase_a_lag_and_retry(self):
        h = self.harnesses['a']
        n = h.spec.member('newsource')
        t = h.spec.member('target')
        # Patroni's HA loop automatically resumes a manually paused replay on
        # PG14+ (handle_parameter_change).  Put the cluster in maintenance mode
        # so the injected stall on the new upstream persists deterministically.
        pause_rc = h.ctl(['pause', h.spec.scope]).returncode
        log('cluster pause rc={0}'.format(pause_rc))
        time.sleep(2)
        try:
            # Pause apply on the new upstream so its replay LSN stalls.
            h.pg_execute(n, 'SELECT pg_catalog.pg_wal_replay_pause()')
            log('paused replay on newsource A; waiting for target to move ahead')

            def lsn(m, fn):
                row = h.pg_execute(m, 'SELECT {0}()'.format(fn), fetch=True)
                from patroni.handover import lsn_to_int
                return lsn_to_int(row[0][0])
            deadline = time.monotonic() + 60
            gap = None
            while time.monotonic() < deadline:
                try:
                    t_replay = lsn(t, 'pg_last_wal_replay_lsn')
                    n_replay = lsn(n, 'pg_last_wal_replay_lsn')
                    gap = t_replay - n_replay
                    if gap > 0:
                        break
                except Exception:
                    pass
                time.sleep(1)
            if not gap or gap <= 0:
                raise AssertionError('could not induce new-upstream lag (gap={0})'.format(gap))
            log('induced lag gap={0} bytes'.format(gap))

            # First handover attempt must be an explicit incomplete result.
            lag_id = 'lag-{0}'.format(self.run_id)
            rc, payload, stderr = self.handover('a', 'target', 'newsource', lag_id)
            log('lag handover attempt rc={0} reason={1}'.format(rc, payload.get('reason')))
            if rc != 3 or payload.get('status') != 'incomplete' \
                    or payload.get('reason') != 'new_upstream_lagging':
                raise AssertionError('expected explicit lagging incomplete (rc=3), got rc={0} {1} {2}'.format(
                    rc, json.dumps(payload, default=str)[:1500], stderr[-800:]))
            # Target must still be on the old source.
            t_status = http_json(h.api_url(t, 'patroni', real=True))
            if t_status.get('tags', {}).get('replicatefrom') != 'source':
                raise AssertionError('target switched despite failed preflight: {0}'.format(t_status.get('tags')))
        finally:
            # Release the injected stall and leave maintenance mode.
            with __import__('contextlib').suppress(Exception):
                h.pg_execute(n, 'SELECT pg_catalog.pg_wal_replay_resume()')
            h.ctl(['resume', h.spec.scope])
            log('resumed newsource replay and cluster maintenance mode')

        # Let the new upstream catch up and retry with the same id.
        def lsn2(m, fn):
            row = h.pg_execute(m, 'SELECT {0}()'.format(fn), fetch=True)
            from patroni.handover import lsn_to_int
            return lsn_to_int(row[0][0])
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            t_replay = lsn2(t, 'pg_last_wal_replay_lsn')
            n_replay = lsn2(n, 'pg_last_wal_replay_lsn')
            if n_replay >= t_replay:
                break
            time.sleep(1)
        else:
            raise AssertionError('new upstream did not catch up after resume')
        log('new upstream caught up; retrying handover {0}'.format(lag_id))

        rc2, payload2, stderr2 = self.handover('a', 'target', 'newsource', lag_id)
        if rc2 != 0 or payload2.get('status') != 'completed':
            raise AssertionError('lag-retry handover failed rc={0}: {1} {2}'.format(
                rc2, json.dumps(payload2, default=str)[:2000], stderr2[-1200:]))
        stats = self.reconcile('a', wait=120)
        verdict_checks = payload2.get('verdict', {}).get('checks', {})
        return {'induced_lag_bytes': gap, 'failed_attempt': {'rc': rc, 'reason': payload.get('reason'),
                                                             'detail': payload.get('detail')},
                'retry': {'rc': rc2, 'elapsed': payload2.get('elapsed_seconds'),
                          'barrier': payload2.get('barrier')},
                'completion_checks': {k: v.get('ok') for k, v in verdict_checks.items()},
                'reconcile': stats}

    def phase_a_response_loss_retry(self):
        h = self.harnesses['a']
        loss_id = self.loss_id
        # First call goes through the lossy proxy; expect uncertain exit 4.
        rc, payload, stderr = self.handover('a', 'target', 'source', loss_id, timeout=120)
        log('lossy first attempt rc={0} status={1}'.format(rc, payload.get('status')))
        if rc != 4 or payload.get('status') != 'uncertain':
            raise AssertionError('expected uncertain (rc=4) after response loss, got rc={0} {1}'.format(
                rc, json.dumps(payload, default=str)[:1500]))
        # Proxy must have recorded the dropped response.
        events_log = h.logs_dir / 'fault-proxy-events.jsonl'
        deadline = time.monotonic() + 15
        dropped = False
        while time.monotonic() < deadline:
            if events_log.exists() and loss_id in events_log.read_text():
                dropped = True
                break
            time.sleep(0.5)
        if not dropped:
            raise AssertionError('fault proxy did not record a dropped response for {0}'.format(loss_id))
        # Give the target a moment to finish accepting/executing the request.
        time.sleep(3)
        # Retry with the same id through the now-passthrough proxy.
        rc2, payload2, stderr2 = self.handover('a', 'target', 'source', loss_id, timeout=200)
        if rc2 != 0 or payload2.get('status') != 'completed':
            raise AssertionError('retry after lost response failed rc={0}: {1} {2}'.format(
                rc2, json.dumps(payload2, default=str)[:2000], stderr2[-1200:]))
        # Let the target-side durable record reach terminal state so the next
        # phase cannot mistake it for the new operation's record.
        self.wait_record_id(h, loss_id, ('completed',), timeout=40)
        stats = self.reconcile('a', wait=120)
        return {'loss_id': loss_id, 'first': {'rc': rc, 'outcome': payload.get('outcome'),
                                               'retry_hint': payload.get('retry')},
                'proxy_dropped': True,
                'retry': {'rc': rc2, 'handover_id': payload2.get('handover_id'),
                          'elapsed': payload2.get('elapsed_seconds')},
                'reconcile': stats}

    def phase_a_restart_during_handover(self):
        h = self.harnesses['a']
        restart_id = 'restart-{0}'.format(self.run_id)
        result_file = self.run_dir / 'restart-handover-result.json'
        cmd = [PYTHON, '/workspace/patronictl.py', '-c', str(h.ctl_config),
               'handover', h.spec.scope, '--target', 'target', '--new-upstream', 'newsource',
               '--id', restart_id, '--json', '--poll-interval', '0.5', '--timeout', '120']
        log_f = open(self.run_dir / 'restart-handover.log', 'wb')
        proc = subprocess.Popen(cmd, stdout=open(result_file, 'wb'), stderr=log_f,
                               env=env_for_subprocess(), cwd=str(h.root))
        target = h.spec.member('target')
        # Wait for THIS operation's record (matched by id) to reach switching;
        # the previous loss record was already awaited to completed.  This avoids
        # restarting the target against a stale record from an earlier phase.
        try:
            rec = self.wait_record_id(
                h, restart_id, ('switching', 'completed'), timeout=90)
        except AssertionError:
            if proc.poll() is not None:
                # The CLI exited before the record was observed; its JSON result
                # and the resume path below decide the outcome.
                rec = {'state': 'unknown'}
            else:
                raise
        log('target record state before restart: {0} (cli alive={1})'.format(
            rec.get('state'), proc.poll() is None))
        # Restart the target Patroni daemon (and PostgreSQL) mid-operation.
        h.restart_patroni(target)
        h.wait_pg(target, timeout=120)
        h.wait_api_health(target, timeout=120, real=True)
        try:
            proc.wait(timeout=170)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise AssertionError('background handover CLI did not finish after target restart')
        rc = proc.returncode
        payload = {}
        try:
            payload = json.loads(result_file.read_text() or '{}')
        except Exception:
            pass
        log('post-restart handover CLI rc={0} status={1}'.format(rc, payload.get('status')))
        if rc != 0 or payload.get('status') != 'completed':
            # One safe resume with the same id is allowed by the spec.
            log('first post-restart invocation incomplete; resuming with same id')
            rc2, payload2, stderr2 = self.handover('a', 'target', 'newsource', restart_id, timeout=200)
            if rc2 != 0 or payload2.get('status') != 'completed':
                raise AssertionError('handover after target restart did not converge: '
                                      'first rc={0} {1}; resume rc={2} {3}'.format(
                                          rc, json.dumps(payload, default=str)[:1200], rc2,
                                          json.dumps(payload2, default=str)[:2000]))
            payload = payload2
        stats = self.reconcile('a', wait=150)
        rec_after = http_json(h.api_url(target, 'handover', real=True))
        # The restarted target must be streaming from the new upstream.
        import psycopg2
        conn = psycopg2.connect(h.pg_dsn(target), connect_timeout=5)
        try:
            cur = conn.cursor()
            cur.execute('SELECT status, sender_port FROM pg_catalog.pg_stat_wal_receiver')
            receiver = cur.fetchone()
        finally:
            conn.close()
        if not receiver or receiver[0] != 'streaming' or int(receiver[1]) != h.spec.member('newsource').pg_port:
            raise AssertionError('target not streaming from newsource after restart: {0}'.format(receiver))
        return {'handover_id': restart_id, 'cli_rc': rc,
                'status': payload.get('status'), 'elapsed': payload.get('elapsed_seconds'),
                'injected_during_state': (rec or {}).get('state'),
                'record_after_restart': {'state': rec_after.get('state'),
                                          'new_upstream': rec_after.get('new_upstream')},
                'receiver_after_restart': {'status': receiver[0], 'sender_port': receiver[1]},
                'reconcile': stats}

    def phase_a_stop_old_source(self):
        h = self.harnesses['a']
        source = h.spec.member('source')
        target = h.spec.member('target')
        newsource = h.spec.member('newsource')
        # Let writes flow a bit, then stop the old upstream.
        time.sleep(8)
        h.stop_patroni('source', timeout=40)
        deadline = time.monotonic() + 30
        while port_open_local(source.pg_port) and time.monotonic() < deadline:
            time.sleep(0.5)
        log('old source stopped; verifying target follows newsource')
        time.sleep(5)

        import psycopg2
        conn = psycopg2.connect(h.pg_dsn(target), connect_timeout=5)
        try:
            cur = conn.cursor()
            cur.execute('SELECT status, sender_host, sender_port, slot_name FROM '
                        'pg_catalog.pg_stat_wal_receiver')
            receiver = cur.fetchone()
            cur.execute('SELECT application_name, state FROM pg_catalog.pg_stat_replication')
            target_on_n = cur.fetchall()
        finally:
            conn.close()
        n_conn = psycopg2.connect(h.pg_dsn(newsource), connect_timeout=5)
        try:
            cur = n_conn.cursor()
            cur.execute("SELECT application_name, state FROM pg_catalog.pg_stat_replication "
                        "WHERE application_name='target'")
            n_entry = cur.fetchone()
            cur.execute("SELECT active, restart_lsn FROM pg_catalog.pg_replication_slots "
                        "WHERE slot_name=%s AND slot_type='physical'", ('target',))
            n_slot = cur.fetchone()
        finally:
            n_conn.close()
        if not receiver or receiver[0] != 'streaming' or int(receiver[2]) != newsource.pg_port:
            raise AssertionError('target not streaming from newsource after old source stop: {0}'.format(receiver))
        if not n_entry or n_entry[1] != 'streaming':
            raise AssertionError('newsource does not see target streaming: {0}'.format(n_entry))
        # Final full reconciliation including records written after the stop.
        stats = self.reconcile('a', wait=150)
        topo = h.ctl(['topology', h.spec.scope, '--format', 'json'])
        topology = _text(topo.stdout)
        return {'target_receiver': {'status': receiver[0], 'sender_host': receiver[1],
                                     'sender_port': receiver[2], 'slot': receiver[3]},
                'newsource_walsender': {'application': n_entry[0], 'state': n_entry[1]},
                'newsource_slot': {'active': n_slot[0] if n_slot else None,
                                    'restart_lsn': str(n_slot[1]) if n_slot else None},
                'reconcile_final': stats,
                'topology': topology[:4000]}

    def phase_identity_cross_check(self):
        ledgers = {}
        for cid in ('a', 'b'):
            path = self.run_dir / 'ledger-{0}.jsonl'.format(cid)
            records = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
            ledgers[cid] = records
        ids_a = {(r['cluster_id'], r['seq']): r['rid'] for r in ledgers['a']}
        ids_b = {(r['cluster_id'], r['seq']): r['rid'] for r in ledgers['b']}
        seqs_a = sorted(r['seq'] for r in ledgers['a'])
        seqs_b = sorted(r['seq'] for r in ledgers['b'])
        overlap = sorted(set(seqs_a) & set(seqs_b))
        if not overlap:
            raise AssertionError('expected reused sequence numbers across clusters')
        # Same local member names in both clusters.
        names_a = sorted(m.name for m in self.harnesses['a'].spec.members)
        names_b = sorted(m.name for m in self.harnesses['b'].spec.members)
        if names_a != names_b or names_a != ['newsource', 'primary', 'source', 'target']:
            raise AssertionError('member local names differ or unexpected: {0} vs {1}'.format(names_a, names_b))
        # Identical (cluster, seq) pairs must carry distinct client identities.
        for seq in overlap[:50]:
            if ids_a[('ho-a', seq)] == ids_b[('ho-b', seq)]:
                raise AssertionError('record identity collided across clusters at seq {0}'.format(seq))
            if 'ho-a' not in ids_a[('ho-a', seq)] or 'ho-b' not in ids_b[('ho-b', seq)]:
                raise AssertionError('cluster identity missing from rid')
        # Each target database must contain only its own cluster identity.
        import psycopg2
        counts = {}
        for cid in ('a', 'b'):
            h = self.harnesses[cid]
            conn = psycopg2.connect(h.pg_dsn(h.spec.member('target')), connect_timeout=5)
            try:
                cur = conn.cursor()
                cur.execute('SELECT cluster_id, count(*) FROM ho_logical_records GROUP BY cluster_id')
                counts[cid] = {row[0]: row[1] for row in cur.fetchall()}
            finally:
                conn.close()
        if set(counts['a']) != {'ho-a'} or set(counts['b']) != {'ho-b'}:
            raise AssertionError('cross-cluster data leakage: {0} {1}'.format(counts, counts))
        return {'shared_member_names': names_a, 'seq_ranges': {'a': [seqs_a[0], seqs_a[-1]],
                                                               'b': [seqs_b[0], seqs_b[-1]]},
                'reused_seq_count': len(overlap), 'identity_samples': {
                    'a_seq1': ids_a[('ho-a', 1)], 'b_seq1': ids_b[('ho-b', 1)]},
                'target_row_counts': counts}

    def run(self):
        try:
            self.phase_setup()
            self.phase('cluster-b-handover', self.phase_cluster_b_handover)
            self.phase('a-lag-precondition-and-retry', self.phase_a_lag_and_retry)
            self.phase('a-response-loss-retry', self.phase_a_response_loss_retry)
            self.phase('a-target-restart-during-handover', self.phase_a_restart_during_handover)
            self.phase('a-stop-old-source-verify', self.phase_a_stop_old_source)
            self.phase('cross-cluster-identity', self.phase_identity_cross_check)
            self.phase('final-drain-strict-reconcile', self.phase_final_drain)
            self.report['result'] = 'PASS'
            log('ALL PHASES PASSED')
            return 0
        except Exception as exc:  # noqa: BLE001
            self.report['result'] = 'FAIL'
            self.report['fatal'] = '{0}: {1}'.format(type(exc).__name__, exc)
            log('E2E FAILED: {0}: {1}'.format(type(exc).__name__, exc))
            return 1
        finally:
            log('Stopping workloads and clusters (run dir retained: {0})'.format(self.run_dir))
            self.stop_reload_worker()
            with __import__('contextlib').suppress(Exception):
                self.stop_workloads()
            for cid, h in list(self.harnesses.items()):
                with __import__('contextlib').suppress(Exception):
                    h.cleanup()
            self.write_report()
            log('Report: {0}'.format(self.run_dir / 'report.json'))


def port_open_local(port):
    import socket
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(('127.0.0.1', port)) == 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-root', default=RUN_ROOT)
    parser.add_argument('--workload-duration', type=float, default=900)
    args = parser.parse_args()
    scenario = Scenario(args)
    sys.exit(scenario.run())


if __name__ == '__main__':
    main()
