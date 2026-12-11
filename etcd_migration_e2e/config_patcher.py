#!/usr/bin/env python3
"""Strict dynamic-config PATCH client for the etcd-migration E2E.

The task describes a client that sequentially sends legal
``PATCH /config`` requests to *different* members, alternating two
independently effective configuration items.  Every request must succeed
inside its 10-second client timeout; the client does **not** retry.

Every attempt is appended (one JSON object per line) to a ledger with the
requested dotted path/value and the value echoed by the member in the PATCH
response.  The orchestrator uses the last successful value per item as the
oracle for the post-migration checks.
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

STOP = threading.Event()


def _signal_handler(signum, frame):  # noqa: ANN001
    STOP.set()


def set_dotted(data: Dict[str, Any], dotted: str, value: Any) -> Dict[str, Any]:
    """Build a nested JSON-patch body for a dotted path."""
    parts = dotted.split('.')
    root: Dict[str, Any] = {}
    cur = root
    for part in parts[:-1]:
        cur[part] = {}
        cur = cur[part]
    cur[parts[-1]] = value
    return root


def dig(data: Any, dotted: str) -> Any:
    cur = data
    for part in dotted.split('.'):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def patch_once(api: str, body: Dict[str, Any], timeout: float) -> Dict[str, Any]:
    url = api.rstrip('/') + '/config'
    raw = json.dumps(body, separators=(',', ':')).encode('utf-8')
    req = urllib.request.Request(url, data=raw, method='PATCH',
                                 headers={'Content-Type': 'application/json',
                                          'User-Agent': 'em-config-patcher/1.0'})
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            payload = json.loads(resp.read().decode('utf-8') or '{}')
        return {'ok': status == 200, 'status': status, 'latency_ms': round((time.monotonic() - started) * 1000, 1),
                'response': payload, 'error': None}
    except urllib.error.HTTPError as e:
        detail = e.read().decode('utf-8', errors='replace')[:300]
        return {'ok': False, 'status': e.code, 'latency_ms': round((time.monotonic() - started) * 1000, 1),
                'response': None, 'error': 'HTTP {0}: {1}'.format(e.code, detail)}
    except Exception as e:  # noqa: BLE001 - recorded as a failed attempt, never retried
        return {'ok': False, 'status': 0, 'latency_ms': round((time.monotonic() - started) * 1000, 1),
                'response': None, 'error': '{0}: {1}'.format(type(e).__name__, e)}


def value_for(item: str, counter: int, mode: str) -> Any:
    """Deterministic, legal, monotonic-ish values for the two items."""
    leaf = item.split('.')[-1]
    if leaf == 'work_mem':
        # work_mem accepts size strings; cycle 4..11 MB.
        return '{0}MB'.format(4 + (counter % 8))
    if leaf == 'log_min_duration_statement':
        # Integer milliseconds (SIGHUP GUC), strictly increasing.
        return 100 + counter
    if mode == 'int':
        return 2 + (counter % 5)
    return 'v{0}'.format(counter)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--apis', required=True, help='comma-separated member REST base URLs')
    ap.add_argument('--ledger', required=True)
    ap.add_argument('--item-a', default='postgresql.parameters.work_mem')
    ap.add_argument('--item-b', default='postgresql.parameters.log_min_duration_statement')
    ap.add_argument('--timeout', type=float, default=10.0, help='per-request client timeout (seconds)')
    ap.add_argument('--interval', type=float, default=0.2)
    ap.add_argument('--duration', type=float, default=90.0)
    ap.add_argument('--count', type=int, default=0, help='stop after N patches (0 = duration)')
    ap.add_argument('--start-counter', type=int, default=1)
    args = ap.parse_args()

    apis = [a.strip() for a in args.apis.split(',') if a.strip()]
    if len(apis) < 1:
        print('no apis', file=sys.stderr)
        return 2
    signal.signal(signal.SIGTERM, _signal_handler)
    signal.signal(signal.SIGINT, _signal_handler)

    ledger_f = open(args.ledger, 'a', encoding='utf-8')
    stats = {'attempts': 0, 'success': 0, 'failures': 0, 'timeouts': 0,
             'last_value': {args.item_a: None, args.item_b: None},
             'last_success_at': {args.item_a: None, args.item_b: None}}
    deadline = time.monotonic() + args.duration
    seq = args.start_counter
    i = 0
    print('CONFIG-PATCH start apis={0} items={1},{2} timeout={3}s'.format(
        apis, args.item_a, args.item_b, args.timeout), flush=True)
    try:
        while not STOP.is_set():
            if args.count and stats['attempts'] >= args.count:
                break
            if not args.count and time.monotonic() >= deadline:
                break
            item = args.item_a if (i % 2 == 0) else args.item_b
            value = value_for(item, seq, 'int')
            api = apis[i % len(apis)]  # round-robin => consecutive requests hit different members
            body = set_dotted({}, item, value)
            result = patch_once(api, body, args.timeout)
            stats['attempts'] += 1
            rec = {'ts': time.time(), 'seq': seq, 'round': i, 'member_api': api,
                   'item': item, 'sent_value': value, **result}
            if result['ok']:
                stats['success'] += 1
                echoed = dig(result.get('response'), item)
                rec['echoed_value'] = echoed
                stats['last_value'][item] = value
                stats['last_success_at'][item] = rec['ts']
            else:
                stats['failures'] += 1
                if 'timeout' in (result.get('error') or '').lower() or result['status'] == 0:
                    stats['timeouts'] += 1
            ledger_f.write(json.dumps(rec, separators=(',', ':'), sort_keys=True) + '\n')
            ledger_f.flush()
            i += 1
            seq += 1
            if args.interval:
                STOP.wait(args.interval)
    finally:
        stats['stopped_at'] = time.time()
        with open(args.ledger + '.stats.json', 'w', encoding='utf-8') as f:
            json.dump(stats, f, indent=2, sort_keys=True)
        ledger_f.close()
        print('CONFIG-PATCH stop stats={0}'.format(json.dumps(stats, sort_keys=True)), flush=True)
    return 0 if stats['failures'] == 0 else 3


if __name__ == '__main__':
    sys.exit(main())
