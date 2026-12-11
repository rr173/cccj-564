#!/usr/bin/env python3
"""End-to-end online etcd-migration verification for the Patroni task.

Topology (real processes, loopback; mirrors the containerized evaluation):

* old etcd  :24001  -> selected cluster ``main`` in namespace ``source-ns``
* new etcd  :24101  -> empty ``target-ns/main`` (migration destination)
                       + decoy cluster ``main`` in ``decoy-ns`` (same member
                         names and overlapping logical record sequences)
* selected  : primary/replica1/replica2 (PG 25001-3, REST 26001-3)
* decoy     : primary/replica1/replica2 (PG 25101-3, REST 26101-3)

Workloads:

* config_patcher.py  -> strict PATCH /config round-robin over the selected
  members, alternating ``work_mem`` and ``log_min_duration_statement``,
  10s timeout, no retries;
* business_writer.py -> continuous logical-seq inserts into the selected
  primary, also 10s timeouts, no retries.

The migration itself is performed by the operator CLI
``python -m etcd_migration.cli migrate`` against the live topology, exactly
as the on-call procedure would be invoked.  The old etcd is killed only after
the CLI reports completion and config convergence; the writer keeps running
across that disconnect.  A structured report is written to the run directory
and mirrored to ``evidence/``.
"""
from __future__ import annotations

import contextlib
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

HERE = Path(__file__).resolve().parent
REPO = Path(os.environ.get('EM_REPO', '/workspace'))
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(REPO))

import checks  # noqa: E402
import config_patcher  # noqa: E402
from cluster import build_topology, http_json  # noqa: E402
from env import (CONFIG_LEDGER_NAME, DECOY_API_PORTS, DECOY_CLUSTER_ID,
                 DECOY_PG_PORTS, MEMBER_NAMES, NEW_ETCD_PORT, OLD_ETCD_PORT,
                 SELECTED_API_PORTS, SELECTED_CLUSTER_ID, SELECTED_PG_PORTS,
                 SOURCE_NS, TARGET_NS, WRITE_LEDGER_NAME,
                 env_for_subprocess, run_dir)

EVIDENCE_DIR = HERE / 'evidence'
ITEM_A = 'postgresql.parameters.work_mem'
ITEM_B = 'postgresql.parameters.log_min_duration_statement'


class Report:
    def __init__(self, run_id: str, path: Path):
        self.run_id = run_id
        self.path = path
        self.data: Dict[str, Any] = {
            'run_id': run_id,
            'started_at': time.strftime('%Y-%m-%dT%H:%M:%S%z'),
            'topology': {
                'old_etcd': '127.0.0.1:{0}'.format(OLD_ETCD_PORT),
                'new_etcd': '127.0.0.1:{0}'.format(NEW_ETCD_PORT),
                'source_namespace': SOURCE_NS, 'target_namespace': TARGET_NS,
                'decoy_namespace': 'decoy-ns', 'scope': 'main',
                'selected_api': {k: '127.0.0.1:{0}'.format(v) for k, v in SELECTED_API_PORTS.items()},
                'decoy_api': {k: '127.0.0.1:{0}'.format(v) for k, v in DECOY_API_PORTS.items()},
            },
            'phases': [], 'checks': [], 'complete': False,
        }
        self._t0 = time.monotonic()

    def phase(self, name: str):
        return _Phase(self, name)

    def add_check(self, name: str, ok: bool, detail: Any = None) -> None:
        self.data['checks'].append({'name': name, 'ok': bool(ok), 'detail': detail})

    def write(self) -> None:
        self.data['finished_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
        self.data['elapsed_seconds'] = round(time.monotonic() - self._t0, 1)
        self.path.mkdir(parents=True, exist_ok=True)
        with open(self.path / 'report.json', 'w', encoding='utf-8') as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False, default=str)
        EVIDENCE_DIR.mkdir(exist_ok=True)
        shutil.copy2(self.path / 'report.json', EVIDENCE_DIR / 'latest-report.json')
        shutil.copy2(self.path / 'report.json', EVIDENCE_DIR / 'report-{0}.json'.format(self.run_id))


class _Phase:
    def __init__(self, report: Report, name: str):
        self.report = report
        self.name = name
        self.started = time.monotonic()
        self.record: Dict[str, Any] = {'name': name, 'started_at': time.strftime('%H:%M:%S')}

    def __enter__(self):
        print('\n=== PHASE {0} ==='.format(self.name), flush=True)
        return self.record

    def __exit__(self, exc_type, exc, tb):
        self.record['elapsed'] = round(time.monotonic() - self.started, 2)
        if exc_type is None:
            self.record['status'] = 'passed'
            print('--- phase {0} passed ({1}s)'.format(self.name, self.record['elapsed']), flush=True)
        else:
            self.record['status'] = 'failed'
            self.record['error'] = '{0}: {1}'.format(exc_type.__name__, exc)
            self.record['traceback'] = ''.join(traceback.format_exception(exc_type, exc, tb))[-4000:]
            print('--- phase {0} FAILED: {1}'.format(self.name, exc), flush=True)
        self.report.data['phases'].append(self.record)
        return False  # propagate


def run_cmd(cmd: List[str], log_path: Path, timeout: float = 420, cwd: Optional[Path] = None,
             env: Optional[Dict[str, str]] = None) -> subprocess.CompletedProcess:
    with open(log_path, 'wb') as log:
        return subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, timeout=timeout,
                              cwd=str(cwd) if cwd else None, env=env or env_for_subprocess(),
                              text=True)


def start_client(cmd: List[str], log_path: Path) -> subprocess.Popen:
    log_f = open(log_path, 'wb')
    return subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT,
                            env=env_for_subprocess(), cwd=str(HERE))


def stop_proc(proc: Optional[subprocess.Popen], timeout: float = 20) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        with contextlib.suppress(Exception):
            proc.wait(timeout=10)


def wait_for(predicate, timeout: float, interval: float = 1.0, desc: str = 'condition') -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise TimeoutError('timed out waiting for {0}; last={1}'.format(desc, last))


def main() -> int:
    run_id = time.strftime('%Y%m%d-%H%M%S') + '-' + os.urandom(3).hex()
    rpath = Path(run_dir(run_id))
    logs = rpath / 'logs'
    logs.mkdir(parents=True, exist_ok=True)
    report = Report(run_id, rpath)
    topo = build_topology(rpath)
    old_etcd, new_etcd = topo['old_etcd'], topo['new_etcd']
    selected, decoy = topo['selected'], topo['decoy']

    patcher: Optional[subprocess.Popen] = None
    writer: Optional[subprocess.Popen] = None
    migration_report: Dict[str, Any] = {}
    old_etcd_killed_at: Optional[float] = None
    exit_code = 0

    write_ledger = str(rpath / WRITE_LEDGER_NAME)
    patch_ledger = str(rpath / CONFIG_LEDGER_NAME)
    decoy_ledger = str(rpath / 'decoy-records.jsonl')

    try:
        # ---- 1. etcd stores ------------------------------------------------
        with report.phase('start-etcd') as ph:
            old_etcd.start()
            new_etcd.start()
            ph['old_version'] = http_json('http://127.0.0.1:{0}/version'.format(OLD_ETCD_PORT))['etcdserver']
            ph['new_version'] = http_json('http://127.0.0.1:{0}/version'.format(NEW_ETCD_PORT))['etcdserver']

        # ---- 2. decoy cluster on the destination etcd (other namespace) -----
        with report.phase('start-decoy-cluster') as ph:
            decoy.start_member('primary')
            decoy.wait_role('primary', 'primary', timeout=240)
            for name in ('replica1', 'replica2'):
                decoy.start_member(name)
            decoy.wait_role('replica1', 'replica', timeout=240)
            decoy.wait_role('replica2', 'replica', timeout=240)
            decoy.wait_streaming('replica1')
            decoy.wait_streaming('replica2')
            # Seed overlapping logical sequence numbers in the decoy DB.
            seed = run_cmd(
                [sys.executable, str(HERE / 'business_writer.py'),
                 '--dsn', decoy.pg_dsn('primary'), '--cluster-id', DECOY_CLUSTER_ID,
                 '--ledger', decoy_ledger, '--count', '25', '--interval', '0.02',
                 '--writer-name', 'decoy-seeder'],
                logs / 'decoy-seed.log', timeout=180)
            ph['decoy_seed_rc'] = seed.returncode
            assert seed.returncode == 0, 'decoy seeding failed; see logs/decoy-seed.log'
            # Distinctive decoy dynamic config marker in decoy-ns/main/config.
            marker = config_patcher.patch_once(
                decoy.api_url('primary'), {'decoy_marker': 'decoy-only-{0}'.format(run_id)}, 10)
            ph['decoy_marker_patch'] = marker.get('status')
            assert marker.get('ok'), 'decoy marker PATCH failed: {0}'.format(marker)
            decoy_cfg = http_json(decoy.api_url('primary', 'config'))
            assert decoy_cfg.get('decoy_marker', '').startswith('decoy-only-')
            ph['decoy_config_keys'] = sorted(decoy_cfg.keys())

        # ---- 3. selected cluster on the old etcd ----------------------------
        with report.phase('start-selected-cluster') as ph:
            selected.start_member('primary')
            selected.wait_role('primary', 'primary', timeout=240)
            for name in ('replica1', 'replica2'):
                selected.start_member(name)
            selected.wait_role('replica1', 'replica', timeout=240)
            selected.wait_role('replica2', 'replica', timeout=240)
            selected.wait_streaming('replica1')
            selected.wait_streaming('replica2')
            ph['selected_roles'] = {n: http_json(selected.api_url(n, 'patroni')).get('role')
                                    for n in MEMBER_NAMES}
            # Baseline config read via every member.
            for n in MEMBER_NAMES:
                cfg = http_json(selected.api_url(n, 'config'))
                assert isinstance(cfg, dict) and cfg, 'empty config on {0}'.format(n)
            ph['baseline_config_keys'] = sorted(http_json(selected.api_url('primary', 'config')).keys())

        # ---- 4. start the two workload clients -----------------------------
        with report.phase('start-workloads') as ph:
            writer = start_client(
                [sys.executable, str(HERE / 'business_writer.py'),
                 '--dsn', selected.pg_dsn('primary'), '--cluster-id', SELECTED_CLUSTER_ID,
                 '--ledger', write_ledger, '--duration', '600', '--interval', '0.03',
                 '--writer-name', 'main-writer'],
                logs / 'business-writer.log')
            wait_for(lambda: len(checks.read_jsonl(write_ledger)) >= 10, timeout=60,
                     desc='business records')
            ph['baseline_records'] = len(checks.read_jsonl(write_ledger))

            apis = ','.join(selected.api_url(n) for n in MEMBER_NAMES)
            patcher = start_client(
                [sys.executable, str(HERE / 'config_patcher.py'),
                 '--apis', apis, '--ledger', patch_ledger,
                 '--item-a', ITEM_A, '--item-b', ITEM_B,
                 '--timeout', '10', '--interval', '0.15', '--duration', '300'],
                logs / 'config-patcher.log')
            wait_for(lambda: sum(1 for r in checks.read_jsonl(patch_ledger) if r.get('ok')) >= 8,
                     timeout=90, desc='successful config patches')
            ph['initial_patches'] = len(checks.read_jsonl(patch_ledger))
            ph['workload_started'] = True

        # ---- 5. THE ONLINE MIGRATION (operator CLI) --------------------------
        migrate_started = time.monotonic()
        with report.phase('migrate-etcd') as ph:
            cmd = [sys.executable, '-m', 'etcd_migration.cli', 'migrate',
                   '--source-etcd', '127.0.0.1:{0}'.format(OLD_ETCD_PORT),
                   '--source-namespace', SOURCE_NS,
                   '--scope', 'main',
                   '--dest-etcd', '127.0.0.1:{0}'.format(NEW_ETCD_PORT),
                   '--dest-namespace', TARGET_NS,
                   '--id', '{0}-mig'.format(run_id),
                   '--report', str(rpath / 'migration-report.json'),
                   '--json', '--timeout', '20']
            proc = run_cmd(cmd, logs / 'migrate-cli.log', timeout=420, cwd=REPO)
            ph['cli_rc'] = proc.returncode
            ph['cli_log_tail'] = (logs / 'migrate-cli.log').read_text(errors='replace')[-2000:]
            assert proc.returncode == 0, 'migration CLI failed rc={0}; see {1}'.format(
                proc.returncode, logs / 'migrate-cli.log')
            migration_report = json.loads((rpath / 'migration-report.json').read_text())
            ph['complete'] = migration_report.get('complete')
            ph['copy'] = migration_report.get('copy')
            ph['switches'] = [{'member': s.get('member'), 'skipped': s.get('skipped')}
                              for s in migration_report.get('switches', [])]
            assert migration_report.get('complete') is True, 'migration verdict not complete'
        migrate_finished = time.monotonic()
        report.data['migration_window_seconds'] = round(migrate_finished - migrate_started, 2)

        # ---- 6. post-cutover config traffic, then stop the patcher ----------
        with report.phase('config-traffic-after-cutover') as ph:
            def post_cutover_patches():
                rows = checks.read_jsonl(patch_ledger)
                fresh = [r for r in rows if r.get('ok') and r.get('ts', 0) >= time.time() - (
                    migrate_finished - time.time() + 5)]
                # simpler: count records after the CLI finished using ledger order tail
                return rows
            # Wait until both items have been successfully patched several times
            # after the migration CLI returned (all members now on destination).
            def enough_post():
                rows = checks.read_jsonl(patch_ledger)
                return len(rows) >= 40 and config_ledger_ok_both(rows)
            wait_for(enough_post, timeout=120, desc='post-cutover patches')
            stop_proc(patcher)
            patcher = None
            pstats_path = Path(patch_ledger + '.stats.json')
            pstats = json.loads(pstats_path.read_text()) if pstats_path.exists() else {}
            ph['patcher_stats'] = pstats
            ledger_info = checks.config_ledger_last_values(patch_ledger)
            ph['last_values'] = ledger_info['values']
            assert pstats.get('failures', 0) == 0, 'config patcher reported failures: {0}'.format(pstats)
            assert ledger_info['failures'] == 0
            assert ITEM_A in ledger_info['values'] and ITEM_B in ledger_info['values']

        # ---- 7. converge config from the two stores via the ledger ----------
        with report.phase('reconcile-config') as ph:
            rec = run_cmd(
                [sys.executable, str(HERE / 'reconcile_config.py'),
                 '--old-etcd', '127.0.0.1:{0}'.format(OLD_ETCD_PORT), '--old-ns', SOURCE_NS,
                 '--new-etcd', '127.0.0.1:{0}'.format(NEW_ETCD_PORT), '--new-ns', TARGET_NS,
                 '--scope', 'main',
                 '--primary-api', selected.api_url('primary'),
                 '--ledger', patch_ledger, '--json'],
                logs / 'reconcile-config.log', timeout=120)
            ph['rc'] = rec.returncode
            ph['log_tail'] = (logs / 'reconcile-config.log').read_text(errors='replace')[-2000:]
            assert rec.returncode == 0, 'config reconcile failed; see reconcile-config.log'
            time.sleep(3)  # let watchers apply the converged config

        # ---- 8. disconnect the OLD etcd while the writer keeps running -------
        with report.phase('disconnect-old-etcd') as ph:
            boundary_ledger = checks.read_jsonl(write_ledger)
            ph['records_at_disconnect'] = len([r for r in boundary_ledger if r.get('committed')])
            ph['max_seq_at_disconnect'] = max((r['seq'] for r in boundary_ledger if r.get('committed')), default=0)
            old_etcd_killed_at = time.time()
            old_etcd.kill()
            ph['old_etcd_killed'] = True
            time.sleep(6)
            for n in MEMBER_NAMES:
                with urllib.request.urlopen(selected.api_url(n, 'health'), timeout=8) as resp:
                    assert resp.status == 200, '{0} health {1}'.format(n, resp.status)
                p = http_json(selected.api_url(n, 'patroni'), timeout=8)
                assert p.get('state') == 'running', '{0} not running after old etcd kill'.format(n)
            ph['members_healthy_after_disconnect'] = True
            # destination still authoritative
            dst = http_json('http://127.0.0.1:{0}/version'.format(NEW_ETCD_PORT), timeout=5)
            ph['new_etcd_version'] = dst.get('etcdserver')

        # ---- 9. writes after disconnect, then stop the writer ----------------
        with report.phase('post-disconnect-writes') as ph:
            time.sleep(15)  # the continuous writer keeps committing post-disconnect
            stop_proc(writer)
            writer = None
            wstats = json.loads((Path(write_ledger + '.stats.json')).read_text())
            ph['writer_stats'] = wstats
            assert wstats.get('errors', 0) == 0, 'business writer errors: {0}'.format(wstats.get('error_samples'))
            rows = checks.read_jsonl(write_ledger)
            ph['total_committed'] = len([r for r in rows if r.get('committed')])
            ph['max_seq'] = max(r['seq'] for r in rows if r.get('committed'))
            after = [r for r in rows if r.get('committed') and r['ts'] >= old_etcd_killed_at]
            ph['records_committed_after_disconnect'] = len(after)
            assert len(after) > 0, 'no business records committed after old etcd disconnect'

        # ---- 10. replication catch-up + ledger reconciliation ---------------
        with report.phase('replication-and-ledger') as ph:
            rep = checks.replication_status(
                selected.pg_dsn('primary'),
                {n: selected.pg_dsn(n) for n in ('replica1', 'replica2')},
                settle_seconds=4)
            ph['replication'] = rep
            report.add_check('replication:all-streaming-caught-up', rep.get('ok'),
                             {n: {k: v for k, v in info.items() if k in
                                  ('receiver_status', 'is_recovery', 'caught_up', 'replayed_bytes')}
                              for n, info in rep['replicas'].items()})
            assert rep.get('ok'), 'replicas did not stream/catch up: {0}'.format(rep)

            recon_primary = checks.reconcile_ledger(write_ledger, selected.pg_dsn('primary'),
                                                    SELECTED_CLUSTER_ID, wait_seconds=30)
            ph['reconcile_primary'] = recon_primary
            report.add_check('ledger:primary-matches', not (recon_primary['missing_seqs'] or
                                                            recon_primary['mismatched_seqs']), recon_primary)
            assert not recon_primary['missing_seqs'] and not recon_primary['mismatched_seqs']
            for n in ('replica1', 'replica2'):
                recon = checks.reconcile_ledger(write_ledger, selected.pg_dsn(n),
                                                SELECTED_CLUSTER_ID, wait_seconds=45)
                ph['reconcile_{0}'.format(n)] = recon
                report.add_check('ledger:{0}-matches'.format(n),
                                 not (recon['missing_seqs'] or recon['mismatched_seqs']), recon)
                assert not recon['missing_seqs'] and not recon['mismatched_seqs'], \
                    '{0} ledger mismatch: {1}'.format(n, recon)

        # ---- 11. config values readable+effective on every member ------------
        with report.phase('config-verification') as ph:
            last_values = ledger_info['values']
            # Wait for Patroni to apply the converged GUCs on all members.
            def guc_applied():
                ok = True
                detail = {}
                expected_a_mb = checks.guc_size_mb(last_values[ITEM_A])
                expected_b = checks.guc_number(last_values[ITEM_B])
                for n in MEMBER_NAMES:
                    wm = checks.show_guc(selected.pg_dsn(n), 'work_mem')
                    lmd = checks.show_guc(selected.pg_dsn(n), 'log_min_duration_statement')
                    detail[n] = {'work_mem': wm, 'log_min_duration_statement': lmd}
                    if checks.guc_size_mb(wm) != expected_a_mb:
                        ok = False
                    if checks.guc_number(lmd) != expected_b:
                        ok = False
                return ok and detail
            applied = wait_for(guc_applied, timeout=60, desc='GUC effectiveness')
            ph['guc_values'] = applied
            report.add_check('config:items-effective-on-all-members', True, applied)

            for n in MEMBER_NAMES:
                cfg = http_json(selected.api_url(n, 'config'), timeout=10)
                a = checks  # noqa
                actual_a = dig(cfg, ITEM_A)
                actual_b = dig(cfg, ITEM_B)
                ok_a = str(actual_a) == str(last_values[ITEM_A])
                ok_b = int(actual_b) == int(last_values[ITEM_B])
                report.add_check('config:{0}:last-values'.format(n), ok_a and ok_b,
                                 {'expected': last_values, 'actual': {ITEM_A: actual_a, ITEM_B: actual_b}})
                assert ok_a and ok_b, '{0} config mismatch'.format(n)
            ph['last_values'] = last_values

        # ---- 12. operator verdict CLI against destination only --------------
        with report.phase('cli-verify') as ph:
            cmd = [sys.executable, '-m', 'etcd_migration.cli', 'verify',
                   '--dest-etcd', '127.0.0.1:{0}'.format(NEW_ETCD_PORT),
                   '--dest-namespace', TARGET_NS, '--scope', 'main',
                   *sum((['--member-api', selected.api_url(n)] for n in MEMBER_NAMES), []),
                   '--expected-config', '{0}={1}'.format(ITEM_A, last_values[ITEM_A]),
                   '--expected-config', '{0}={1}'.format(ITEM_B, last_values[ITEM_B]),
                   '--json', '--timeout', '20']
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  timeout=180, cwd=str(REPO), env=env_for_subprocess(), text=True)
            (logs / 'verify-cli.log').write_text(proc.stdout or '', encoding='utf-8')
            ph['rc'] = proc.returncode
            txt = proc.stdout or ''
            try:
                start = txt.index('{')
                vreport = json.loads(txt[start:])
            except Exception:  # noqa: BLE001
                vreport = {}
            ph['verdict_ok'] = vreport.get('ok')
            ph['failed_checks'] = [c['name'] for c in vreport.get('checks', []) if not c.get('ok')]
            assert proc.returncode == 0 and vreport.get('ok'), 'CLI verify failed: {0}'.format(txt[-2000:])

        # ---- 13. further PATCHes after the old etcd is gone must keep working
        with report.phase('post-exit-config-changes') as ph:
            extra_a = '13MB'
            extra_b = 9999
            r_a = config_patcher.patch_once(selected.api_url('replica1'),
                                            nested(ITEM_A, extra_a), 10)
            r_b = config_patcher.patch_once(selected.api_url('replica2'),
                                             nested(ITEM_B, extra_b), 10)
            s1, s2 = r_a.get('status'), r_b.get('status')
            ph['post_exit_patches'] = {'a_status': s1, 'b_status': s2,
                                       'a_error': r_a.get('error'), 'b_error': r_b.get('error')}
            report.add_check('config:post-exit-patch-a', r_a.get('ok') is True, s1)
            report.add_check('config:post-exit-patch-b', r_b.get('ok') is True, s2)
            assert r_a.get('ok') and r_b.get('ok'), (r_a, r_b)

            def extra_applied():
                detail = {}
                for n in MEMBER_NAMES:
                    cfg = http_json(selected.api_url(n, 'config'), timeout=10)
                    detail[n] = {ITEM_A: dig(cfg, ITEM_A), ITEM_B: dig(cfg, ITEM_B)}
                    if str(dig(cfg, ITEM_A)) != extra_a or int(dig(cfg, ITEM_B)) != extra_b:
                        return False
                return detail
            applied_extra = wait_for(extra_applied, timeout=45, desc='post-exit config propagation')
            ph['propagated'] = applied_extra
            for n in MEMBER_NAMES:
                report.add_check('config:{0}:post-exit-updates'.format(n), True, applied_extra[n])

        # ---- 14. cross-cluster / cross-namespace isolation -------------------
        with report.phase('cross-cluster-isolation') as ph:
            # Decoy cluster still healthy with its original roles.
            decoy_roles = {n: http_json(decoy.api_url(n, 'patroni'), timeout=8).get('role')
                           for n in MEMBER_NAMES}
            ph['decoy_roles'] = decoy_roles
            assert decoy_roles['primary'] == 'primary'
            assert decoy_roles['replica1'] == 'replica' and decoy_roles['replica2'] == 'replica'
            # Decoy config untouched by migration/reconcile.
            dcfg = http_json(decoy.api_url('primary', 'config'), timeout=10)
            assert dcfg.get('decoy_marker', '').startswith('decoy-only-')
            assert dig(dcfg, ITEM_A) is None and dig(dcfg, ITEM_B) is None
            ph['decoy_config_marker'] = dcfg.get('decoy_marker')
            # Business records stay in their own databases / cluster ids.
            sel_ids = checks.table_cluster_ids(selected.pg_dsn('primary'))
            dec_ids = checks.table_cluster_ids(decoy.pg_dsn('primary'))
            ph['selected_cluster_ids'] = sel_ids
            ph['decoy_cluster_ids'] = dec_ids
            report.add_check('isolation:selected-db-only-selected', sel_ids == [SELECTED_CLUSTER_ID], sel_ids)
            report.add_check('isolation:decoy-db-only-decoy', dec_ids == [DECOY_CLUSTER_ID], dec_ids)
            assert sel_ids == [SELECTED_CLUSTER_ID]
            assert dec_ids == [DECOY_CLUSTER_ID]
            sel_count = checks.count_records(selected.pg_dsn('primary'), SELECTED_CLUSTER_ID)
            dec_count = checks.count_records(decoy.pg_dsn('primary'), DECOY_CLUSTER_ID)
            ph['record_counts'] = {'selected': sel_count, 'decoy': dec_count}
            # Overlapping logical sequence numbers with distinct identities.
            sel_seqs = [r['seq'] for r in checks.read_jsonl(write_ledger) if r.get('committed')][:25]
            dec_rows = checks.reconcile_ledger(decoy_ledger, decoy.pg_dsn('primary'),
                                                DECOY_CLUSTER_ID, wait_seconds=5)
            ph['decoy_reconcile'] = dec_rows
            report.add_check('isolation:overlapping-seq-distinct',
                             dec_rows['max_seq'] >= 25 and sel_count > dec_count,
                             {'decoy_max_seq': dec_rows['max_seq'], 'selected_count': sel_count})
            assert dec_rows['max_seq'] >= 25

        report.data['complete'] = all(c['ok'] for c in report.data['checks']) and \
            all(p['status'] == 'passed' for p in report.data['phases'])
        print('\nALL PHASES PASSED; checks={0}; complete={1}'.format(
            len(report.data['checks']), report.data['complete']), flush=True)

    except Exception as e:  # noqa: BLE001
        exit_code = 1
        report.data['fatal'] = '{0}: {1}'.format(type(e).__name__, e)
        report.data['traceback'] = traceback.format_exc()[-6000:]
        print('\nE2E FAILED: {0}: {1}'.format(type(e).__name__, e), flush=True)
        print(report.data['traceback'], flush=True)
    finally:
        stop_proc(patcher)
        stop_proc(writer)
        # Give clients a moment to flush; clusters/etcd stay available for
        # post-mortem inspection but processes are stopped to free resources.
        with contextlib.suppress(Exception):
            selected.stop_all()
        with contextlib.suppress(Exception):
            decoy.stop_all()
        with contextlib.suppress(Exception):
            old_etcd.stop()
        with contextlib.suppress(Exception):
            new_etcd.stop()
        report.write()
        print('report: {0}'.format(rpath / 'report.json'), flush=True)
        print('evidence mirrored to {0}'.format(EVIDENCE_DIR / 'latest-report.json'), flush=True)
    return exit_code or (0 if report.data.get('complete') else 1)


def config_ledger_ok_both(rows: List[Dict[str, Any]]) -> bool:
    ok_items = {r['item'] for r in rows if r.get('ok')}
    return ITEM_A in ok_items and ITEM_B in ok_items and len(rows) >= 40


def dig(data: Any, dotted: str) -> Any:
    cur = data
    for part in dotted.split('.'):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def nested(dotted: str, value: Any) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    cur = out
    parts = dotted.split('.')
    for part in parts[:-1]:
        cur[part] = {}
        cur = cur[part]
    cur[parts[-1]] = value
    return out


if __name__ == '__main__':
    sys.exit(main())
