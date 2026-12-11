#!/usr/bin/env python3
"""Audit reader client for an order-change subscription.

Reads the next transaction from the stable subscription entry using the cursor
saved in ``--cursor-file``.  Every delivered transaction is appended to a JSONL
ledger and the new cursor is persisted atomically *before* the next read, so a
process killed at any point can resume from its last saved cursor.  The client
uses a fixed 10s HTTP timeout per legal request and records latency/errors.

Modes:
  * default: follow until SIGTERM/SIGINT or --duration seconds.
  * --stop-after N: exit 0 after delivering exactly N transactions
    (used to model the early-disconnected lagging reader).
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

STOP = threading.Event()


def _signal(signum, frame):  # noqa: ARG001
    STOP.set()


def atomic_write(path: str, text: str) -> None:
    d = os.path.dirname(os.path.abspath(path))
    os.makedirs(d, exist_ok=True)
    tmp = path + ".tmp.{0}".format(os.getpid())
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_cursor(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


def http_next(api_base: str, sub_id: str, cursor: str, timeout: float):
    url = "{0}/api/v1/subscriptions/{1}/next?cursor={2}".format(
        api_base.rstrip("/"), sub_id, urllib.parse.quote(cursor, safe=""))
    req = urllib.request.Request(url, method="GET")
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body, (time.monotonic() - t0) * 1000.0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api-base", default="http://127.0.0.1:18080")
    ap.add_argument("--sub-id", default="")
    ap.add_argument("--sub-id-file", default=None,
                    help="read subscription id from this file (container orchestration)")
    ap.add_argument("--cursor-file", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--name", default="reader")
    ap.add_argument("--duration", type=float, default=0)
    ap.add_argument("--stop-after", type=int, default=0)
    ap.add_argument("--poll-interval", type=float, default=0.05)
    ap.add_argument("--timeout", type=float, default=10.0)
    ap.add_argument("--start-cursor", default="")
    ap.add_argument("--stop-marker", default=None,
                    help="stop cleanly once this file appears (orchestration)")
    args = ap.parse_args()

    if not args.sub_id and args.sub_id_file:
        with open(args.sub_id_file, "r", encoding="utf-8") as f:
            args.sub_id = f.read().strip()
    if not args.sub_id:
        raise SystemExit("reader requires --sub-id or --sub-id-file")

    signal.signal(signal.SIGTERM, _signal)
    signal.signal(signal.SIGINT, _signal)
    os.makedirs(os.path.dirname(os.path.abspath(args.ledger)), exist_ok=True)

    cursor = read_cursor(args.cursor_file) or args.start_cursor or "start"
    if not read_cursor(args.cursor_file) and args.start_cursor:
        atomic_write(args.cursor_file, args.start_cursor)
        cursor = args.start_cursor

    stats = {"name": args.name, "requests": 0, "transactions": 0,
             "empty_polls": 0, "http_errors": 0, "timeouts": 0,
             "retries": 0, "max_latency_ms": 0.0,
             "sum_latency_ms": 0.0, "last_error": None, "final_cursor": cursor,
             "max_seq": 0}
    deadline = time.monotonic() + args.duration if args.duration else None
    ledger_f = open(args.ledger, "a", encoding="utf-8")
    print("READER start name={0} sub={1} cursor={2:.20}...".format(
        args.name, args.sub_id, cursor), flush=True)

    try:
        while not STOP.is_set():
            if deadline and time.monotonic() >= deadline:
                break
            if args.stop_marker and os.path.exists(args.stop_marker):
                print("READER {0} stop marker seen".format(args.name), flush=True)
                break
            if args.stop_after and stats["transactions"] >= args.stop_after:
                break
            try:
                body, latency_ms = http_next(args.api_base, args.sub_id,
                                             cursor, args.timeout)
            except urllib.error.HTTPError as exc:
                # A 4xx with a JSON error is a contract violation worth recording
                # loudly; retry the same cursor only for transient 5xx/network.
                stats["http_errors"] += 1
                stats["last_error"] = "HTTP {0}: {1}".format(
                    exc.code, exc.read()[:300])
                print("READER {0} HTTP error: {1}".format(args.name, stats["last_error"]),
                      flush=True)
                if exc.code in (400, 404):
                    break
                STOP.wait(0.2)
                continue
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                stats["http_errors"] += 1
                if isinstance(exc, TimeoutError) or "timed out" in str(exc):
                    stats["timeouts"] += 1
                stats["last_error"] = "{0}: {1}".format(type(exc).__name__, exc)
                stats["retries"] += 1
                print("READER {0} transport error (same cursor retry): {1}".format(
                    args.name, stats["last_error"]), flush=True)
                STOP.wait(0.2)
                continue

            stats["requests"] += 1
            stats["max_latency_ms"] = max(stats["max_latency_ms"], latency_ms)
            stats["sum_latency_ms"] += latency_ms
            tx = body.get("transaction")
            if tx is None:
                stats["empty_polls"] += 1
                # Cursor must remain exactly in place.
                if body.get("next_cursor") and body["next_cursor"] != cursor \
                        and cursor != "start":
                    stats["last_error"] = "empty response advanced cursor"
                    print("READER {0} ERROR: empty result changed cursor".format(
                        args.name), flush=True)
                STOP.wait(args.poll_interval)
                continue

            next_cursor = body["next_cursor"]
            record = {
                "reader": args.name,
                "subscription_id": args.sub_id,
                "seq": tx["seq"],
                "commit_lsn": tx["commit_lsn"],
                "xid": tx.get("xid"),
                "orders": tx["orders"],
                "order_ids": [o["id"] for o in tx["orders"]],
                "cursor_in": cursor,
                "cursor_out": next_cursor,
                "latency_ms": round(latency_ms, 3),
                "source": body.get("source"),
                "received_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            }
            ledger_f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
            ledger_f.flush()
            os.fsync(ledger_f.fileno())
            atomic_write(args.cursor_file, next_cursor)
            cursor = next_cursor
            stats["transactions"] += 1
            stats["max_seq"] = max(stats["max_seq"], tx["seq"])
            stats["final_cursor"] = cursor
            if stats["transactions"] % 25 == 0:
                print("READER {0} delivered={1} max_seq={2} max_lat={3:.1f}ms".format(
                    args.name, stats["transactions"], stats["max_seq"],
                    stats["max_latency_ms"]), flush=True)
    finally:
        STOP.set()
        ledger_f.close()
        stats["avg_latency_ms"] = (stats["sum_latency_ms"] / stats["requests"]
                                   if stats["requests"] else 0.0)
        stats["final_cursor"] = cursor
        with open(args.ledger + ".stats.json", "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2, default=str)
        atomic_write(args.cursor_file, cursor)
        print("READER {0} stop stats={1}".format(args.name,
                                                 {k: stats[k] for k in
                                                  ("transactions", "requests",
                                                   "http_errors", "timeouts",
                                                   "retries", "max_seq")}),
              flush=True)
    return 0 if stats["http_errors"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
