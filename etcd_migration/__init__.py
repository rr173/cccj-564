"""Online migration of a Patroni etcd3 DCS from one etcd cluster to another.

Public entry points:

* :class:`etcd_migration.migrator.EtcdMigration` -- the orchestration library;
* ``python3 -m etcd_migration.cli migrate|status|verify`` -- the operator CLI.

The runtime member switch is provided by the Patroni endpoint
``POST /dcs_migrate`` implemented in :mod:`patroni.dcs_migration`.
"""
from .etcd_v3 import EtcdV3Client, EtcdV3Error, KeyValue, prefix_for
from .migrator import EtcdMigration, MigrationError

__version__ = '1.0.0'
__all__ = ['EtcdV3Client', 'EtcdV3Error', 'KeyValue', 'prefix_for',
           'EtcdMigration', 'MigrationError', '__version__']
