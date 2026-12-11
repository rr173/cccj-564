#!/usr/bin/env python3
"""Order-service write client for the subscription E2E.

Writes append-only ``orders`` rows via ordinary SQL transactions against the
Patroni primary.  Each committed transaction is appended (with every row and a
client-side transaction sequence) to a JSONL ledger that serves as the expected
sequence oracle.  Rolled-back transactions are recorded in a separate abort
ledger and must never reach any subscription reader.

Runs for ``--duration`` seconds, until ``--target-commits`` committed txns, or
SIGTERM/SIGINT.  Every statement uses an 8s statement timeout; the process exits
non-zero if it accumulated unresolved write errors.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import signal
import sys
import threading
import time
import uuid
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2  # noqa: E402

STOP = threading.Event()

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    id bigint PRIMARY KEY,
    order_no text NOT NULL UNIQUE,
    customer_id bigint NOT NULL,
    amount numeric(12,2) NOT NULL,
    item_count int NOT NULL DEFAULT 1,
    note text,
    payload jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION {table}_append_only_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'orders table {table} is append-only: % forbidden', TG_OP;
END;
$$;
DROP TRIGGER IF EXISTS trg_{table}_append_only_row ON {table};
CREATE TRIGGER trg_{table}_append_only_row
    BEFORE UPDATE OR DELETE ON {table}
    FOR EACH ROW EXECUTE FUNCTION {table}_append_only_guard();
DROP TRIGGER IF EXISTS trg_{table}_append_only_stmt ON {table};
CREATE TRIGGER trg_{table}_append_only_stmt
    BEFORE TRUNCATE ON {table}
    FOR EACH STATEMENT EXECUTE FUNCTION {table}_append_only_guard();
"""


def _signal(signum, frame):  # noqa: ARG001
    STOP.set()


def ensure_schema(conn, table: str) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL.format(table=table))
    conn.commit()


def make_order(order_id: int, rng: random.Random, run_id: str) -> dict:
    amount = Decimal(str(round(rng.uniform(1.0, 999.0), 2)))
    return {
        "id": order_id,
        "order_no": "O-{0:06d}".format(order_id),
        "customer_id": rng.randint(1, 500),
        "amount": str(amount),
        "item_count": rng.randint(1, 5),
        "note": "run={0}".format(run_id),
        "payload": {"run": run_id, "nonce": uuid.uuid4().hex,
                    "source": "order-service"},
    }


INSERT_SQL = """
INSERT INTO {table} (id, order_no, customer_id, amount, item_count, note, payload)
VALUES {values}
"""


def insert_transaction(conn, table: str, orders: list[dict]) -> None:
    values = ",".join(
        "(%s,%s,%s,%s,%s,%s,%s::jsonb)" for _ in orders)
    params: list = []
    for o in orders:
        params.extend([o["id"], o["order_no"], o["customer_id"],
                       Decimal(o["amount"]), o["item_count"], o["note"],
                       json.dumps(o["payload"], separators=(",", ":"))])
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = 8000")
        cur.execute(INSERT_SQL.format(table=table, values=values), params)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--abort-ledger", default=None)
    ap.add_argument("--cluster-id", required=True)
    ap.add_argument("--table", default="orders")
    ap.add_argument("--order-start", type=int, default=1)
    ap.add_argument("--duration", type=float, default=180)
    ap.add_argument("--target-commits", type=int, default=0)
    ap.add_argument("--interval", type=float, default=0.08)
    ap.add_argument("--abort-every", type=int, default=13,
                    help="attempt a rolled-back tx every N committed tx")
    ap.add_argument("--seed", type=int, default=20261211)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--stop-marker", default=None,
                    help="stop cleanly once this file appears (orchestration)")
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _signal)
    signal.signal(signal.SIGINT, _signal)
    os.makedirs(os.path.dirname(os.path.abspath(args.ledger)), exist_ok=True)
    abort_path = args.abort_ledger or (args.ledger + ".aborts.jsonl")
    run_id = args.run_id or uuid.uuid4().hex[:12]
    rng = random.Random(args.seed + hash(args.cluster_id) % 100000)

    conn = psycopg2.connect(args.dsn, connect_timeout=5)
    ensure_schema(conn, args.table)

    ledger_f = open(args.ledger, "a", encoding="utf-8")
    abort_f = open(abort_path, "a", encoding="utf-8")
    stats = {"committed": 0, "aborted": 0, "write_errors": 0,
             "retries": 0, "first_error": None}
    next_id = args.order_start
    tx_seq = 0
    deadline = time.monotonic() + args.duration
    last_progress = time.monotonic()
    print("WRITER start cluster={0} run={1} dsn={2} table={3}".format(
        args.cluster_id, run_id, args.dsn, args.table), flush=True)

    try:
        while not STOP.is_set() and time.monotonic() < deadline:
            if args.target_commits and stats["committed"] >= args.target_commits:
                break
            if args.stop_marker and os.path.exists(args.stop_marker):
                print("WRITER stop marker seen: {0}".format(args.stop_marker), flush=True)
                break
            tx_seq += 1
            n_rows = rng.choices([1, 2, 3, 4], weights=[5, 4, 2, 1])[0]
            orders = [make_order(next_id + i, rng, run_id) for i in range(n_rows)]
            next_id += n_rows
            want_abort = args.abort_every > 0 and tx_seq % args.abort_every == 0
            try:
                if want_abort:
                    conn.rollback()  # ensure clean state
                    # psycopg2 opens a transaction implicitly; the inserts are
                    # rolled back so the transaction never commits.
                    insert_transaction(conn, args.table, orders)
                    conn.rollback()
                    stats["aborted"] += 1
                    abort_f.write(json.dumps(
                        {"kind": "abort", "cluster_id": args.cluster_id,
                         "tx_seq": tx_seq, "order_ids": [o["id"] for o in orders],
                         "order_nos": [o["order_no"] for o in orders],
                         "at": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                        ensure_ascii=False) + "\n")
                    abort_f.flush()
                else:
                    insert_transaction(conn, args.table, orders)
                    conn.commit()
                    stats["committed"] += 1
                    ledger_f.write(json.dumps(
                        {"kind": "commit", "cluster_id": args.cluster_id,
                         "tx_seq": tx_seq, "order_ids": [o["id"] for o in orders],
                         "orders": orders,
                         "committed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                        ensure_ascii=False, sort_keys=True) + "\n")
                    ledger_f.flush()
                    os.fsync(ledger_f.fileno())
            except Exception as exc:  # noqa: BLE001
                stats["write_errors"] += 1
                if not stats["first_error"]:
                    stats["first_error"] = "{0}: {1}".format(type(exc).__name__, exc)
                print("WRITER error tx={0}: {1}: {2}".format(
                    tx_seq, type(exc).__name__, exc), flush=True)
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    try:
                        conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                    conn = psycopg2.connect(args.dsn, connect_timeout=5)
                    ensure_schema(conn, args.table)
                time.sleep(0.3)
            now = time.monotonic()
            if now - last_progress >= 10:
                print("WRITER progress cluster={0} committed={1} aborted={2} "
                      "errors={3} next_id={4}".format(
                          args.cluster_id, stats["committed"], stats["aborted"],
                          stats["write_errors"], next_id), flush=True)
                last_progress = now
            STOP.wait(args.interval)
    finally:
        STOP.set()
        for f in (ledger_f, abort_f):
            try:
                f.close()
            except Exception:  # noqa: BLE001
                pass
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        stats_path = args.ledger + ".stats.json"
        with open(stats_path, "w", encoding="utf-8") as f:
            json.dump({"cluster_id": args.cluster_id, "run_id": run_id,
                       "next_id": next_id, **stats}, f, indent=2)
        print("WRITER stop cluster={0} stats={1}".format(args.cluster_id, stats),
              flush=True)
    return 0 if stats["write_errors"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
