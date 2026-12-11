"""Environment and port layout for the etcd-migration E2E scenario.

Everything runs as real local processes on loopback (process isolation),
mirroring the separate containers described in the task: two independent
etcd instances, a selected 3-member Patroni/PostgreSQL cluster on the old
etcd, and a decoy cluster (same scope/member names) living in another
namespace of the destination etcd.
"""
import os
import sys

REPO = os.environ.get('EM_REPO', '/workspace')
RUN_ROOT = os.environ.get('EM_RUN_ROOT', '/home/node/mig/runs')
PGBIN = os.environ.get('EM_PGBIN', '/home/node/ho-runtime/pg15/usr/lib/postgresql/15/bin')
ETCD_BIN = os.environ.get('EM_ETCD', '/home/node/ho-runtime/etcd/etcd')
ETCDCTL_BIN = os.environ.get('EM_ETCDCTL', '/home/node/ho-runtime/etcd/etcdctl')
PYTHON = os.environ.get('EM_PYTHON', sys.executable)
PYTHONPATH = os.environ.get('EM_PYTHONPATH', '/home/node/ho-pylibs:/workspace')
PGUSER = os.environ.get('EM_PGUSER', 'node')

# -- topology names ---------------------------------------------------------
SELECTED_SCOPE = 'main'
SOURCE_NS = 'source-ns'        # namespace of the cluster being retired
TARGET_NS = 'target-ns'         # empty destination namespace for the selected cluster
DECOY_NS = 'decoy-ns'           # another namespace on the destination etcd
MEMBER_NAMES = ['primary', 'replica1', 'replica2']

SELECTED_CLUSTER_ID = 'selected'
DECOY_CLUSTER_ID = 'decoy'
WORKLOAD_TABLE = 'etcd_mig_records'
CONFIG_LEDGER_NAME = 'config-patches.jsonl'
WRITE_LEDGER_NAME = 'business-records.jsonl'

# -- ports ------------------------------------------------------------------
OLD_ETCD_PORT = int(os.environ.get('EM_OLD_ETCD_PORT', '24001'))
OLD_ETCD_PEER_PORT = OLD_ETCD_PORT + 1          # 24002
NEW_ETCD_PORT = int(os.environ.get('EM_NEW_ETCD_PORT', '24101'))
NEW_ETCD_PEER_PORT = NEW_ETCD_PORT + 1          # 24102

# selected cluster: PG 25001..25003, Patroni REST 26001..26003
SELECTED_PG_PORTS = {'primary': 25001, 'replica1': 25002, 'replica2': 25003}
SELECTED_API_PORTS = {'primary': 26001, 'replica1': 26002, 'replica2': 26003}

# decoy cluster on the destination etcd: PG 25101..25103, REST 26101..26103
DECOY_PG_PORTS = {'primary': 25101, 'replica1': 25102, 'replica2': 25103}
DECOY_API_PORTS = {'primary': 26101, 'replica1': 26102, 'replica2': 26103}


def env_for_subprocess(extra=None):
    env = dict(os.environ)
    env['PYTHONPATH'] = PYTHONPATH
    env.setdefault('LC_ALL', 'C.UTF-8')
    env.setdefault('LANG', 'C.UTF-8')
    if extra:
        env.update(extra)
    return env


def run_dir(run_id: str) -> str:
    path = os.path.join(RUN_ROOT, 'run-' + run_id)
    os.makedirs(path, exist_ok=True)
    return path
