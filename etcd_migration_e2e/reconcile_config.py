#!/usr/bin/env python3
"""Final dynamic-config convergence for an etcd migration.

During the staggered member switch, PATCH /config requests can land on either
the old or the new etcd depending on which member the client targeted.  Once
the config client has stopped, this helper:

1. reads the final ``/config`` blob from both etcd prefixes;
2. deep-merges them (destination wins for conflicts, source-only keys are
   preserved);
3. overlays the last *successful* value of every item recorded in the
   config-patcher ledger (the authoritative "last value in the migration
   window" oracle);
4. applies the result through the standard ``PATCH /config`` path on the
   selected primary (Patroni performs the read-merge-CAS write and wakes the
   HA loop), retrying only on CAS contention.

It is an operator-side reconciliation step; the workload clients themselves
never retry.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict

sys.path.insert(0, '/workspace')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from etcd_migration.etcd_v3 import EtcdV3Client, prefix_for  # noqa: E402
from checks import config_ledger_last_values, read_jsonl  # noqa: E402


def deep_merge(base: Dict[str, Any], overlay: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(base)
    for k, v in (overlay or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def set_dotted(data: Dict[str, Any], dotted: str, value: Any) -> None:
    parts = dotted.split('.')
    cur = data
    for part in parts[:-1]:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[part] = nxt
        cur = nxt
    cur[parts[-1]] = value


def get_config(client: EtcdV3Client, prefix: str) -> Dict[str, Any]:
    kv = client.get(prefix + '/config')
    if kv is None:
        return {}
    return json.loads(kv.value_text or '{}')


def patch_config(primary_api: str, body: Dict[str, Any, ], timeout: float = 15.0,
                 attempts: int = 6) -> Dict[str, Any]:
    url = primary_api.rstrip('/') + '/config'
    raw = json.dumps(body, separators=(',', ':')).encode('utf-8')
    last = None
    for attempt in range(attempts):
        req = urllib.request.Request(url, data=raw, method='PATCH',
                                     headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return {'status': resp.status, 'config': json.loads(resp.read().decode('utf-8') or '{}')}
        except urllib.error.HTTPError as e:
            detail = e.read().decode('utf-8', errors='replace')
            last = {'status': e.code, 'error': detail[:500]}
            if e.code == 409:
                time.sleep(0.2 * (attempt + 1))
                continue
            return last
        except Exception as e:  # noqa: BLE001
            last = {'status': 0, 'error': '{0}: {1}'.format(type(e).__name__, e)}
            time.sleep(0.2 * (attempt + 1))
    return last or {'status': 0, 'error': 'unknown'}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--old-etcd', required=True)
    ap.add_argument('--old-ns', required=True)
    ap.add_argument('--new-etcd', required=True)
    ap.add_argument('--new-ns', required=True)
    ap.add_argument('--scope', required=True)
    ap.add_argument('--primary-api', required=True)
    ap.add_argument('--ledger', default=None)
    ap.add_argument('--json', action='store_true')
    args = ap.parse_args()

    old = EtcdV3Client([args.old_etcd])
    new = EtcdV3Client([args.new_etcd])
    old_prefix = prefix_for(args.old_ns, args.scope)
    new_prefix = prefix_for(args.new_ns, args.scope)

    src_cfg = get_config(old, old_prefix)
    dst_cfg = get_config(new, new_prefix)
    merged = deep_merge(src_cfg, dst_cfg)

    ledger_info = {'values': {}, 'failures': 0}
    if args.ledger and os.path.exists(args.ledger):
        ledger_info = config_ledger_last_values(args.ledger)
        for item, value in ledger_info['values'].items():
            set_dotted(merged, item, value)

    result = patch_config(args.primary_api, merged)
    out = {'old_prefix': old_prefix, 'new_prefix': new_prefix,
           'ledger_last_values': ledger_info.get('values'),
           'ledger_failures': ledger_info.get('failures'),
           'patch_result': {k: v for k, v in result.items() if k != 'config'},
           'applied_config': result.get('config') if isinstance(result, dict) else None}
    if args.json:
        print(json.dumps(out, indent=2, ensure_ascii=False, default=str))
    else:
        print('reconcile status={0}'.format(result.get('status')))
        print('ledger last values: {0}'.format(json.dumps(ledger_info.get('values'), ensure_ascii=False)))
    return 0 if result.get('status') == 200 else 3


if __name__ == '__main__':
    sys.exit(main())
