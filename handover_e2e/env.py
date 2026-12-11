"""Shared environment/path helpers for the cascade handover E2E harness."""
import os
import sys

REPO = os.environ.get('HO_REPO', '/workspace')
RUN_ROOT = os.environ.get('HO_RUN_ROOT', '/home/node/ho-runs')
PGBIN = os.environ.get('HO_PGBIN', '/home/node/ho-runtime/pg15/usr/lib/postgresql/15/bin')
ETCD_BIN = os.environ.get('HO_ETCD', '/home/node/ho-runtime/etcd/etcd')
PYTHON = os.environ.get('HO_PYTHON', sys.executable)
PATRONI_PY = os.path.join(REPO, 'patroni.py')
PATRONICTL_PY = os.path.join(REPO, 'patronictl.py')
PYTHONPATH = os.environ.get('HO_PYTHONPATH', '/home/node/ho-pylibs:' + REPO)
# The PostgreSQL superuser name aligned with the OS user running the harness
# (the published member conn_url has no credentials, so libpq uses the OS user).
PGUSER = os.environ.get('HO_PGUSER', 'node')

WORKLOAD_TABLE = 'ho_logical_records'


def env_for_subprocess(extra=None):
    env = dict(os.environ)
    env['PYTHONPATH'] = PYTHONPATH
    env.setdefault('LC_ALL', 'C.UTF-8')
    env.setdefault('LANG', 'C.UTF-8')
    if extra:
        env.update(extra)
    return env
