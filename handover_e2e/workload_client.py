#!/usr/bin/env python3
"""Continuous logical-record writer + best-effort verifier for the handover E2E.

Every confirmed commit gets a client-generated logical identity
``rid = <cluster_id>:<seq>`` and is appended to a JSONL ledger.  The sequence
starts at ``--seq-start`` (the two isolated clusters intentionally reuse the same
member local names and sequence numbers; ``cluster_id`` keeps records apart).

The writer runs for ``--duration`` seconds or until SIGTERM/SIGINT.  An optional
verifier thread periodically reconciles the ledger against a target replica.
"""
import argparse
import json
import os
import signal
import sys
import threading
import time
import uuid

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from checks import reconcile_ledger  # noqa: E402
from env import WORKLOAD_TABLE, PGUSER  # noqa: E402

STOP = threading.Event()


def _handle_signal(signum, frame):
    STOP.set()


def ensure_schema(conn, cluster_id):
    with conn.cursor() as cur:
        cur.execute(
            '''CREATE TABLE IF NOT EXISTS {0} (
                   cluster_id text NOT NULL,
                   seq bigint NOT NULL,
                   rid text NOT NULL,
                   writer_name text NOT NULL,
                   payload text NOT NULL,
                   created_at timestamptz NOT NULL DEFAULT now(),
                   PRIMARY KEY (cluster_id, seq)
               )'''.format(WORKLOAD_TABLE))
        conn.commit()


def write_one(conn, cluster_id, writer_name, run_id, seq):
    rid = '{0}:{1}'.format(cluster_id, seq)
    payload = json.dumps({'run': run_id, 'cluster': cluster_id, 'seq': seq,
                          'writer': writer_name, 'nonce': uuid.uuid4().hex},
                         separators=(',', ':'), sort_keys=True)
    sql = ('INSERT INTO {0} (cluster_id, seq, rid, writer_name, payload) '
           'VALUES (%s, %s, %s, %s, %s)').format(WORKLOAD_TABLE)
    for attempt in range(6):
        try:
            with conn.cursor() as cur:
                cur.execute(sql, (cluster_id, seq, rid, writer_name, payload))
            conn.commit()
            return {'cluster_id': cluster_id, 'seq': seq, 'rid': rid,
                    'writer_name': writer_name, 'payload': payload,
                    'committed_at': time.strftime('%Y-%m-%dT%H:%M:%S%z')}
        except psycopg2.errors.UniqueViolation:
            conn.rollback()
            # Commit may have succeeded before the response was lost; verify.
            with conn.cursor() as cur:
                cur.execute('SELECT rid, writer_name, payload FROM {0} '
                             'WHERE cluster_id=%%s AND seq=%%s'.format(WORKLOAD_TABLE),
                             (cluster_id, seq))
                row = cur.fetchone()
            if row and row[0] == rid and row[2] == payload:
                return {'cluster_id': cluster_id, 'seq': seq, 'rid': rid,
                        'writer_name': writer_name, 'payload': payload,
                        'committed_at': time.strftime('%Y-%m-%dT%H:%M:%S%z'),
                        'deduped': True}
            raise
        except psycopg2.Error:
            conn.rollback()
            if attempt == 5:
                raise
            time.sleep(0.2 * (attempt + 1))


def verify_loop(ledger_path, target_dsn, cluster_id, interval, verify_log, stats):
    while not STOP.is_set():
        try:
            result = reconcile_ledger(ledger_path, target_dsn, cluster_id,
                                       wait_seconds=8, poll_interval=1, logger=None)
            stats['last_verify'] = result
            with open(verify_log, 'a', encoding='utf-8') as f:
                f.write(json.dumps({'at': time.time(), 'ok': True, **result}) + '\n')
        except Exception as exc:  # noqa: BLE001
            stats['verify_errors'] = stats.get('verify_errors', 0) + 1
            with open(verify_log, 'a', encoding='utf-8') as f:
                f.write(json.dumps({'at': time.time(), 'ok': False, 'error': str(exc)}) + '\n')
        STOP.wait(interval)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dsn', required=True, help='Primary PostgreSQL DSN')
    parser.add_argument('--target-dsn', default=None, help='Target replica DSN for background verification')
    parser.add_argument('--cluster-id', required=True)
    parser.add_argument('--writer-name', default='writer-local')
    parser.add_argument('--ledger', required=True)
    parser.add_argument('--seq-start', type=int, default=1)
    parser.add_argument('--duration', type=float, default=900)
    parser.add_argument('--interval', type=float, default=0.05)
    parser.add_argument('--verify-interval', type=float, default=5)
    parser.add_argument('--run-id', default=uuid.uuid4().hex[:12])
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    os.makedirs(os.path.dirname(os.path.abspath(args.ledger)), exist_ok=True)
    verify_log = args.ledger + '.verify.jsonl'

    conn = psycopg2.connect(args.dsn, connect_timeout=5, user=PGUSER)
    conn.autocommit = False
    ensure_schema(conn, args.cluster_id)

    stats = {'written': 0, 'write_errors': 0, 'deduped': 0}
    ledger_f = open(args.ledger, 'a', encoding='utf-8')
    verifier = None
    if args.target_dsn:
        verifier = threading.Thread(target=verify_loop,
                                   args=(args.ledger, args.target_dsn, args.cluster_id,
                                         args.verify_interval, verify_log, stats),
                                   daemon=True)
        verifier.start()

    seq = args.seq_start
    deadline = time.monotonic() + args.duration
    last_report = time.monotonic()
    print('WORKLOAD start cluster={0} run={1} dsn={2} seq={3}'.format(
        args.cluster_id, args.run_id, args.dsn, seq), flush=True)
    try:
        while not STOP.is_set() and time.monotonic() < deadline:
            try:
                record = write_one(conn, args.cluster_id, args.writer_name, args.run_id, seq)
                ledger_f.write(json.dumps(record, separators=(',', ':'), sort_keys=True) + '\n')
                ledger_f.flush()
                os.fsync(ledger_f.fileno())
                stats['written'] += 1
                if record.get('deduped'):
                    stats['deduped'] += 1
                seq += 1
            except Exception as exc:  # noqa: BLE001
                stats['write_errors'] += 1
                print('WORKLOAD write error seq={0}: {1}: {2}'.format(
                    seq, type(exc).__name__, exc), flush=True)
                time.sleep(0.5)
            now = time.monotonic()
            if now - last_report >= 10:
                print('WORKLOAD progress cluster={0} written={1} next_seq={2} errors={3} '
                      'verify={4}'.format(args.cluster_id, stats['written'], seq,
                                          stats['write_errors'],
                                          stats.get('last_verify', {}).get('target_rows')),
                      flush=True)
                last_report = now
            if args.interval:
                STOP.wait(args.interval)
    finally:
        STOP.set()
        ledger_f.close()
        with open(args.ledger + '.stats.json', 'w', encoding='utf-8') as f:
            json.dump({'cluster_id': args.cluster_id, 'run_id': args.run_id,
                       'next_seq': seq, **stats}, f, indent=2, default=str)
        try:
            conn.close()
        except Exception:
            pass
        print('WORKLOAD stop cluster={0} stats={1}'.format(args.cluster_id, stats), flush=True)
    # Non-zero exit only on unresolved write errors; the orchestrator reconciles.
    return 0 if stats['write_errors'] == 0 else 2


if __name__ == '__main__':
    sys.exit(main())
