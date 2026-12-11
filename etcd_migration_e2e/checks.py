"""Deterministic acceptance checks for the etcd-migration E2E."""
from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional, Tuple

import psycopg2

from env import PGUSER, WORKLOAD_TABLE


def read_jsonl(path: str) -> List[Dict[str, Any]]:
    rows = []
    try:
        with open(path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    except FileNotFoundError:
        return []
    return rows


def connect(dsn: str, timeout: float = 10.0):
    return psycopg2.connect(dsn + ' connect_timeout={0}'.format(int(timeout)), user=PGUSER)


def reconcile_ledger(ledger_path: str, dsn: str, cluster_id: str,
                     wait_seconds: float = 0.0, poll_interval: float = 1.0) -> Dict[str, Any]:
    """Compare committed ledger records against the rows in the cluster DB."""
    records = [r for r in read_jsonl(ledger_path) if r.get('committed')]
    expected = {int(r['seq']): r for r in records}
    deadline = time.monotonic() + wait_seconds
    last: Dict[str, Any] = {}
    while True:
        conn = connect(dsn)
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT seq, rid, payload FROM {0} WHERE cluster_id=%s ORDER BY seq'.format(
                    WORKLOAD_TABLE), (cluster_id,))
                rows = cur.fetchall()
        finally:
            conn.close()
        db = {int(seq): (rid, payload) for seq, rid, payload in rows}
        missing = sorted(set(expected) - set(db))
        mismatched = []
        for seq, rec in expected.items():
            if seq in db:
                rid, payload = db[seq]
                if rid != rec['rid'] or payload != rec['payload']:
                    mismatched.append(seq)
        extra = sorted(set(db) - set(expected))
        last = {'cluster_id': cluster_id, 'confirmed': len(expected), 'db_rows': len(db),
                'missing_seqs': missing, 'mismatched_seqs': mismatched, 'extra_seqs': extra,
                'max_seq': max(expected) if expected else 0}
        if not missing and not mismatched and time.monotonic() >= deadline:
            return last
        if time.monotonic() >= deadline:
            return last
        time.sleep(poll_interval)


def replication_status(primary_dsn: str, replica_dsns: Dict[str, str],
                       settle_seconds: float = 0.0) -> Dict[str, Any]:
    """Verify every replica is streaming and has replayed to the primary LSN."""
    if settle_seconds:
        time.sleep(settle_seconds)
    out: Dict[str, Any] = {'replicas': {}}
    conn = connect(primary_dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')")
            primary_lsn = int(cur.fetchone()[0])
            cur.execute('''SELECT application_name, state, sync_state,
                                  pg_wal_lsn_diff(replay_lsn, '0/0')
                           FROM pg_stat_replication''')
            senders = {r[0]: {'state': r[1], 'sync_state': r[2], 'replay_bytes': int(r[3] or 0)}
                       for r in cur.fetchall()}
    finally:
        conn.close()
    out['primary_lsn_bytes'] = primary_lsn
    for name, dsn in replica_dsns.items():
        info: Dict[str, Any] = {}
        conn = connect(dsn)
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT pg_is_in_recovery()')
                info['is_recovery'] = bool(cur.fetchone()[0])
                # PG15's pg_stat_wal_receiver exposes written/flushed/latest_end
                # LSN (received_lsn only arrived in PG16); replay LSN comes from
                # pg_last_wal_replay_lsn() (there is no replay_lsn column).
                cur.execute("""SELECT status,
                                      pg_wal_lsn_diff(latest_end_lsn, '0/0'),
                                      pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0')
                               FROM pg_stat_wal_receiver""")
                row = cur.fetchone()
                if row:
                    info['receiver_status'] = row[0]
                    info['received_bytes'] = int(row[1] or 0)
                    info['replayed_bytes'] = int(row[2] or 0)
                cur.execute('SHOW work_mem')
                info['work_mem'] = cur.fetchone()[0]
                cur.execute('SHOW log_min_duration_statement')
                info['log_min_duration_statement_raw'] = cur.fetchone()[0]
                info['log_min_duration_statement'] = guc_number(
                    info['log_min_duration_statement_raw'])
        finally:
            conn.close()
        info['caught_up'] = info.get('replayed_bytes', 0) >= primary_lsn
        out['replicas'][name] = info
    out['senders'] = senders
    out['ok'] = all(r.get('receiver_status') == 'streaming' and r.get('is_recovery')
                    and r.get('caught_up') for r in out['replicas'].values())
    return out


def show_guc(dsn: str, guc: str) -> Any:
    conn = connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute('SHOW {0}'.format(guc))
            return cur.fetchone()[0]
    finally:
        conn.close()


def guc_number(value: Any) -> Optional[float]:
    """Parse a GUC value possibly carrying a unit suffix, e.g. ``'110ms'`` -> 110."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    import re
    m = re.match(r'\s*(-?\d+(?:\.\d+)?)', str(value))
    return float(m.group(1)) if m else None


def guc_size_mb(value: Any) -> Optional[float]:
    """Normalize a size GUC (``'7MB'``/``'7168kB'``/int kB) to megabytes."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) / 1024.0  # pg_settings size values are in kB
    import re
    m = re.match(r'\s*(-?\d+(?:\.\d+)?)\s*([kKmMgG]?[bB]?)?', str(value))
    if not m:
        return None
    num = float(m.group(1))
    unit = (m.group(2) or '').lower()
    if unit in ('kb', 'k'):
        return num / 1024.0
    if unit in ('gb', 'g'):
        return num * 1024.0
    return num  # MB / plain


def table_cluster_ids(dsn: str) -> List[str]:
    conn = connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT DISTINCT cluster_id FROM {0} ORDER BY 1'.format(WORKLOAD_TABLE))
            return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()


def count_records(dsn: str, cluster_id: str) -> int:
    conn = connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM {0} WHERE cluster_id=%s'.format(WORKLOAD_TABLE),
                        (cluster_id,))
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def config_ledger_last_values(ledger_path: str) -> Dict[str, Any]:
    """Last successful sent value per dotted item from the patcher ledger."""
    last: Dict[str, Any] = {}
    last_record: Dict[str, Any] = {}
    for rec in read_jsonl(ledger_path):
        if rec.get('ok'):
            last[rec['item']] = rec['sent_value']
            last_record[rec['item']] = rec
    return {'values': last, 'records': last_record,
            'attempts': len(read_jsonl(ledger_path)),
            'failures': sum(1 for r in read_jsonl(ledger_path) if not r.get('ok'))}
