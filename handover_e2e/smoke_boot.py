#!/usr/bin/env python3
"""Quick boot smoke: start one etcd + one Patroni primary and print status."""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from cluster import ClusterHarness, ClusterSpec, MemberSpec, http_json  # noqa: E402
from env import RUN_ROOT  # noqa: E402


def main():
    run_dir = Path(RUN_ROOT) / 'smoke-boot'
    spec = ClusterSpec('smoke', 'ho-smoke', run_dir, etcd_port=23799, etcd_peer_port=23899,
                       members=[MemberSpec('primary', 25499, 28099)])
    h = ClusterHarness(spec)
    try:
        h.start_etcd()
        m = spec.member('primary')
        h.write_patroni_config(m)
        print('--- config ---')
        print(h.patroni_config_path(m).read_text())
        h.start_patroni(m)
        h.wait_pg(m, timeout=180)
        status = h.wait_member_state(m, role='primary', timeout=180)
        print('--- /patroni ---')
        print(json_dumps(status))
        cluster = http_json(h.api_url(m, 'cluster', real=True))
        print('--- /cluster members ---')
        for mem in cluster.get('members', []):
            print(mem.get('name'), mem.get('role'), mem.get('state'), mem.get('tags'))
        print('SMOKE OK')
    finally:
        time.sleep(2)
        h.cleanup()


def json_dumps(obj):
    import json
    return json.dumps(obj, indent=2, default=str)[:4000]


if __name__ == '__main__':
    main()
