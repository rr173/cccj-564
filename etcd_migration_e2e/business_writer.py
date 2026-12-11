#!/usr/bin/env python3
"""Continuous logical-record writer for the etcd-migration E2E.

Mirrors the task's second client: it continuously commits records with
logical sequence numbers to the PRIMARY.  Each record carries
``(cluster_id, seq)`` and a client-generated ``rid = <cluster_id>:<seq>`` so
two clusters reusing the same sequence space stay distinguishable.

The client uses a 10-second connect/statement timeout and performs **no
application-level retry**; every commit is appended to a JSONL ledger.  A
single failed request is counted and makes the process exit non-zero.
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time
import uuid
from typing import Any, Dict

import psycopg2

from env import PGUSER, WORKLOAD_TABLE

STOP = threading.Event()


def _signal_handler(signum, frame):  # noqa: ANN001
    STOP.set()


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute('''CREATE TABLE IF NOT EXISTS {0} (
                       cluster_id text NOT NULL,
                       seq bigint NOT NULL,
                       rid text NOT NULL,
                       writer_name text NOT NULL,
                       payload text NOT NULL,
                       created_at timestamptz NOT NULL DEFAULT now(),
                       PRIMARY KEY (cluster_id, seq)
                   )'''.format(WORKLOAD_TABLE))
    conn.commit()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--dsn', required=True)
    ap.add_argument('--cluster-id', required=True)
    ap.add_argument('--writer-name', default='business-writer')
    ap.add_argument('--ledger', required=True)
    ap.add_argument('--seq-start', type=int, default=1)
    ap.add_argument('--duration', type=float, default=120.0)
    ap.add_argument('--count', type=int, default=0, help='insert exactly N records then exit')
    ap.add_argument('--interval', type=float, default=0.05)
    ap.add_argument('--timeout', type=float, default=10.0)
    ap.add_argument('--run-id', default=uuid.uuid4().hex[:12])
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _signal_handler)
    signal.signal(signal.SIGINT, _signal_handler)

    # statement_timeout is enforced server-side; connect_timeout bounds setup.
    dsn = args.dsn + ' connect_timeout={0} options=-cstatement_timeout={1}'.format(
        int(args.timeout), int(args.timeout * 1000))
    conn = psycopg2.connect(dsn, user=PGUSER)
    conn.autocommit = False
    ensure_schema(conn)

    ledger_f = open(args.ledger, 'a', encoding='utf-8')
    stats: Dict[str, Any] = {'written': 0, 'errors': 0, 'error_samples': []}
    seq = args.seq_start
    deadline = time.monotonic() + args.duration
    print('BUSINESS-WRITER start cluster={0} run={1} seq={2}'.format(
        args.cluster_id, args.run_id, seq), flush=True)
    try:
        while not STOP.is_set():
            if args.count and stats['written'] >= args.count:
                break
            if not args.count and time.monotonic() >= deadline:
                break
            rid = '{0}:{1}'.format(args.cluster_id, seq)
            payload = json.dumps({'run': args.run_id, 'cluster': args.cluster_id, 'seq': seq,
                                 'writer': args.writer_name, 'nonce': uuid.uuid4().hex},
                                separators=(',', ':'), sort_keys=True)
            started = time.monotonic()
            rec: Dict[str, Any] = {'ts': time.time(), 'cluster_id': args.cluster_id, 'seq': seq,
                                   'rid': rid, 'writer_name': args.writer_name, 'payload': payload}
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        'INSERT INTO {0} (cluster_id, seq, rid, writer_name, payload) '
                        'VALUES (%s,%s,%s,%s,%s)'.format(WORKLOAD_TABLE),
                        (args.cluster_id, seq, rid, args.writer_name, payload))
                conn.commit()
                rec['committed'] = True
                rec['latency_ms'] = round((time.monotonic() - started) * 1000, 1)
                stats['written'] += 1
                seq += 1
            except Exception as e:  # noqa: BLE001 - no retry; record and fail the run
                conn.rollback()
                stats['errors'] += 1
                rec['committed'] = False
                rec['error'] = '{0}: {1}'.format(type(e).__name__, e)
                if len(stats['error_samples']) < 10:
                    stats['error_samples'].append(rec['error'])
                print('BUSINESS-WRITER error seq={0}: {1}'.format(seq, rec['error']), flush=True)
            ledger_f.write(json.dumps(rec, separators=(',', ':'), sort_keys=True) + '\n')
            ledger_f.flush()
            if args.interval:
                STOP.wait(args.interval)
    finally:
        stats['next_seq'] = seq
        with open(args.ledger + '.stats.json', 'w', encoding='utf-8') as f:
            json.dump(stats, f, indent=2, sort_keys=True)
        ledger_f.close()
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        print('BUSINESS-WRITER stop stats={0}'.format(json.dumps(stats, sort_keys=True)), flush=True)
    return 0 if stats['errors'] == 0 else 2


if __name__ == '__main__':
    sys.exit(main())
