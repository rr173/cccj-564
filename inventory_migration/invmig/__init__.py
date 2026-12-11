"""Inventory shop migration for Patroni-managed PostgreSQL clusters.

The package provides:

* a transactional, idempotent inventory transfer domain (``invmig.db``);
* a stable HTTP inventory entry with business + admin APIs (``invmig.server``);
* an online per-shop migration protocol between two live Patroni clusters
  (``invmig.migrator``);
* process-isolated Patroni/PostgreSQL/etcd supervision (``invmig.cluster``);
* workload clients, a response-loss fault proxy and E2E reconciliation.
"""

__version__ = "1.0.0"
