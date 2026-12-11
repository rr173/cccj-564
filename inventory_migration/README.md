# Inventory Shop Migration across Patroni clusters

A complete, runnable implementation of the task in the prompt: a **stable
inventory entry** (two online-reloadable HTTP instances) for shop-level
stock and transfers, plus an **online per-shop migration operation** that moves
one shop's locations, opening stock and the full idempotent transfer history
from one live Patroni-managed PostgreSQL cluster to another live cluster
while two concurrent client streams keep transferring that shop before,
during and after the cutover — with exactly-once semantics, a injected
lost-response retry after the switch, sequential entry reloads, and a final
source-cluster offline proof.

Everything is verified end-to-end by `run_e2e.py` against real
PostgreSQL 16.16 + Patroni 4.1.5 + etcd 3.4.23, run as isolated local
processes (no Docker/root needed); the containerized topology from the prompt
(two Patroni clusters, two entry instances, fault proxy and independent
client containers) is delivered under `docker/`.

## The problem with the naive operation

Patroni's switchover moves the **primary of a whole cluster**; it has no
notion of moving one tenant (one shop) whose rows share the database with
other shops.  A shop migration therefore needs its own protocol that:

* keeps the shop's transfer ledger as a gap-free, shop-scoped transaction
  history;
* copies that history into the already-running target cluster (which hosts
  its own shops with identical location names / request numbers);
* linearizes the cut against the ongoing write stream so no committed
  transfer is lost and no transfer is applied twice;
* makes the two entry instances, which reload one after another, safe during
  the split window — including a request whose response was lost on the source
  and is retried through the other entry after the switch.

## Design

### Data model (identical schema in each cluster's `inventory` database)

All keys are scoped by `shop_id`, so different shops may reuse the same
location codes (`L1`, `L2`) and the same request numbers (`XFER-000001`):

```
inv_shops(shop_id PK, name)
inv_locations(shop_id, location, opening_qty, PK(shop_id,location))
inv_stock(shop_id, location, qty >= 0, PK(shop_id,location))
inv_transfers(shop_id, request_id, seq, from_location, to_location, qty,
              status, reason, result JSONB, created_at,
              PK(shop_id,request_id), UNIQUE(shop_id,seq))
inv_movements(identity id, shop_id, seq, request_id, location, delta)
inv_shop_seq(shop_id PK, last_seq)          -- gap-free per-shop sequence
inv_shop_route(shop_id PK, phase active|cut, redirect_cluster,
               migration_id, barrier_seq)   -- migration fence
```

Every processed request (successful transfer **and** insufficient-stock
rejection) consumes exactly one per-shop `seq` inside its committing
transaction, so the ledger is one continuous ordered history.

### Atomic, idempotent transfer

`invmig/db.py::process_transfer` runs one transaction:

1. `SELECT ... FROM inv_shop_route WHERE shop_id=%s FOR UPDATE` — this is the
   per-shop serialization point **and** the migration fence;
2. look up `(shop_id, request_id) FOR UPDATE`: a replay returns the stored
   first `result` (original `seq` and the balances as they were then); same
   key with different content is `409 REQUEST_CONTENT_MISMATCH`;
3. validate both locations belong to the shop and differ;
4. allocate the next per-shop `seq`;
5. lock the source stock row; if `qty < quantity` persist a
   `rejected_insufficient` outcome with unchanged balances and return it
   (HTTP 200 with `status` so retries uniformly recover the first result);
6. otherwise apply both legs (`source -= qty`, `dest += qty`), insert the two
   movement rows and the committed transfer with the canonical result JSON.

A concurrent duplicate key loses the PK race and re-reads the winner's stored
result; the entry additionally retries once on a transport error with the same
request id, which is safe because the operation is idempotent.

### Online migration protocol (`invmig/migrator.py`)

The admin API starts a durable FSM (record in
`<state>/migrations/<id>.json`, readable from **either** entry):

1. **preflight** — source is the shop's current route in `routing.json`;
   target differs and is a reachable Patroni primary; schema exists; the
   target has no conflicting copy of the shop.
2. **syncing** — create the shop master data on the target and seed its stock
   at opening balances; continuously replay the source's `inv_transfers`
   ledger in `seq` order.  Each row is inserted **verbatim** (original `seq`
   and the original first `result` JSONB) with
   `ON CONFLICT (shop_id,request_id) DO NOTHING`; committed rows replay their
   two stock legs and movements.  Watermark/progress is persisted.
3. **ready gate** — the first catch-up converged.  With `auto_cut=false` the
   loop keeps tailing while waiting for `POST .../cut`; the E2E uses this
   window to inject the lost-response transfer so it is deterministically
   committed on the source before the fence.  (A single `POST /migrations`
   with `auto_cut=true` runs straight through.)
4. **cutting/fence** — `fence_cut_source` takes the source `inv_shop_route`
   row lock — the same lock every source transfer holds first — reads the
   barrier seq and flips the source row to `phase='cut'`,
   `redirect_cluster=<target>`.  Transfer transactions that held the lock
   before the fence are inside the barrier; transfers arriving afterwards
   roll back at the fence check and the entry transparently re-executes the
   same request on the target (response carries
   `rerouted_from=cluster-a`).
5. **verifying** — final drain through the barrier plus a **prefix-scoped**
   comparison of source and target `seq <= barrier`: row-count/max-seq/
   ledger-checksum equality and equality of the source's frozen current
   balances with the target's prefix balances recomputed from opening stock
   plus the copied committed legs.  The scope matters: the fence is taken
   before the routing file flips and entries reload, so once the source row
   is `cut` the entries may already redirect new writes to the target; those
   post-barrier rows are legitimate and are excluded from the migrated-prefix
   verdict (the final ledger reconciliation covers them).
6. **completed** — `routing.json` is atomically rewritten (epoch bumped) so
   the shop maps to the target.  Entry processes adopt it only on an explicit
   online reload (`POST /admin/v1/reload` or SIGHUP), which lets an operator
   reload the two instances one after another.  A not-yet-reloaded entry is
   still safe: its source route hits the cut fence and redirects.

The injected lost-response transfer is copied by the final drain; the
post-switch retry through the stale second entry is fenced at the source and
served from the target's copied row — same `seq`, same original result, one
stock effect.

### Routing and topology

* `clusters.json` is the static registry of both Patroni clusters; each DSN
  is a libpq URI listing every node's port with
  `target_session_attrs=read-write`, so the entry follows the current Patroni
  primary across planned switchovers.
* `routing.json` maps each shop to its serving cluster; the two entry
  instances keep their own in-memory snapshot and reload it online.
* The local E2E runs two Patroni clusters (each etcd + primary + replica,
  synchronous replication) on loopback ports; the Docker compose file gives
  every role its own container and a shared state volume.

## HTTP contract

Both entry instances expose the same API (local E2E: `:18181` entry-1,
`:18182` entry-2; Docker: `entry-1:18181`, `entry-2:18182`).

Business:

* `GET /healthz`
* `GET /api/v1/shops/{shop}/inventory` → locations with `opening_qty`/`qty`,
  `as_of_seq`, `serving_cluster`.
* `POST /api/v1/shops/{shop}/transfers`
  ```json
  {"request_id":"REQ-1","from_location":"L1","to_location":"L2","quantity":5}
  ```
  → `200` with `status` (`committed` / `rejected_insufficient`), `seq`,
  `balances` (the authoritative first result), `idempotent_replay`,
  `serving_cluster`, optional `rerouted_from`.  Validation errors are
  `400 VALIDATION_ERROR`; unknown shop/location `404`; same id different
  content `409 REQUEST_CONTENT_MISMATCH`.
* `GET /api/v1/shops/{shop}/transfers/{request_id}` — the stored first result
  from whichever cluster currently serves the shop.
* `GET /api/v1/shops/{shop}/transfers?after_seq=&limit=`

Administration:

* `POST /admin/v1/clusters/{cid}/shops` — idempotent provisioning
  `{shop_id,name,locations:[{location,opening_qty}]}`.
* `POST /admin/v1/migrations` `{shop_id,target_cluster_id,auto_cut?}` →
  `202 {migration_id,state}`.
* `GET /admin/v1/migrations` / `GET /admin/v1/migrations/{id}` — durable
  progress (phase, counts, watermark/barrier, verification, events).
* `POST /admin/v1/migrations/{id}/cut` — release the cut gate.
* `GET /admin/v1/shops/{shop}/routing` — this instance's **effective** route,
  the file route, and the migration state (answers "which PostgreSQL is
  writing this shop").
* `GET /admin/v1/clusters`, `GET /admin/v1/state`
* `POST /admin/v1/reload` — re-read `routing.json`/`clusters.json` without
  dropping the listener; SIGHUP does the same.

## What the E2E proves (`run_e2e.py`)

1. Boots two real Patroni 4.1.5 clusters (etcd v2, PG16, primary+replica each,
   synchronous replication) and creates the `inventory` database.
2. Seeds three shops: `shop-move` (the migrant, `L1/L2`, 2,000,000 opening
   each), `shop-a-other` on cluster-a and `shop-b-other` on cluster-b (same
   `L1/L2` codes, 500,000 each).
3. Starts the two entry instances and a response-loss fault proxy in front
   of entry-1; a routing sampler records the effective cluster of the migrant
   on both entries every 0.5 s.
4. Runs a HA writer through entry-1 while performing planned Patroni
   switchovers **a1→a2 and b1→b2** via the REST API; asserts zero client
   errors and that the entry keeps following the new primaries.
5. Starts independent client processes: **w1** (continuous migrant transfers
   via the proxy→entry-1), **w2** (via entry-2), **q** (continuous inventory
   polls alternating both entries), **oa** (shop-a-other on A) and **ob**
   (shop-b-other on B).  OA and OB use the identical request-id counter space
   `XFER-000001…` and identical location names.  Streams include a controlled
   fraction of oversized quantities that deterministically produce
   insufficient-stock rejections.
6. Starts the gated migration, waits for catch-up, fires the special transfer
   `SPECIAL-LOST-…` through the drop proxy (request commits on A; the client
   sees the connection closed with no response), confirms the row/seq on
   cluster-a, releases the cut, and waits for `completed` with matching
   checksums/balances.
7. Retries the special id **through entry-2 before it is reloaded**; the
   stale entry hits A's cut fence and redirects to B; asserts the original
   `seq`/result, `idempotent_replay=true`, `serving_cluster=cluster-b`,
   `rerouted_from=cluster-a`.  Reads the special via both entries before and
   after reload and compares the business result verbatim with the source.
8. Reloads entry-1 with **SIGHUP**, asserts effective routing flips to B and
   new batches land on B; reloads entry-2 via `POST /admin/v1/reload` and
   does the same.  The sampler records the ordered A→B transition.
9. Runs a post-cut load window, then **stops all of cluster-a** (etcd + both
   Patroni/PG nodes).  While A is offline: 16 fresh transfers via both
   entries succeed on B under the 10 s budget; eight old pre-migration request
   ids are retried and return the original results as replays; inventory
   queries work on both entries.
10. Restores cluster-a, waits for health/streaming, and proves `shop-a-other`
    resumes on A (new `OAR-…` traffic) while `shop-move` remains on B.
11. Drains clients and reconciles:
    - every ledger request id has exactly one target row and vice versa;
    - per-shop `seq` is gap-free `1..N`; stored results/balances match the
      first client responses;
    - stock equals opening + all committed legs (non-negative);
    - every query poll matches the history snapshot at its `as_of_seq`;
    - the source prefix `seq<=barrier` is verbatim equal to the target and
      the source seq is frozen at the barrier;
    - `XFER-000001` is independent in the two other shops; the special
      transfer exists exactly once in B with exactly two stock legs (`-7`/`+7`);
    - no unexpected client network errors; all measured latencies < 10 s;
    - the routing timeline shows entry-1 switching before entry-2.

The structured report is `<run-dir>/report.json` and a copy is mirrored to
`evidence/latest-report.json`; a `--run-id final` passing run additionally
writes `evidence/report-final-pass.json`.  The runner exits non-zero if any
check fails.

## Run it

```bash
cd /workspace/inventory_migration
./run_local.sh                 # first run bootstraps ~/inv-runtime + ~/inv-pylibs
# curated full verification (writes evidence/report-final-pass.json):
./run_local.sh --run-id final
# quick smoke with short windows:
./run_local.sh --quick --run-id debug
```

Runtime artifacts (PG data dirs, logs, ledgers, state, report) live under
`$INVM_RUN_ROOT` (default `~/inv-runs/run-<id>/`).  The bootstrap installs
user-local PostgreSQL 16.16 debs, etcd 3.4.23 and Python wheels (psycopg2,
PyYAML, python-etcd, …) — no root or Docker required.  A full run takes
roughly 4–8 minutes on a contended shared host (cluster bootstrap and the
per-row replay commit dominate).

Containerized topology (Docker + Compose v2 on a Docker host):

```bash
cd /workspace/inventory_migration/docker
./run_docker_e2e.sh            # builds inventory-migration-e2e:latest,
                               # brings up 18 services, runs docker_scenario.py,
                               # writes ../evidence/docker-report.json
```

## Executed evidence (this environment)

`./run_local.sh --run-id final` was executed in the agent sandbox (no Docker
daemon; real processes): PostgreSQL **16.16** PGDG binaries, etcd **3.4.23**
(v2 API), Patroni **4.1.5** from `/workspace`, Python 3.11 + psycopg2 2.9.13,
16 cores / shared host with intermittent slow overlay I/O.  Result:
**`result=PASS`, 72/72 checks passed, exit 0, duration 310 s**; report mirrored
to `evidence/latest-report.json`, `evidence/report-final.json` and
`evidence/report-final-pass.json` (full artifact under
`~/inv-runs/final/`).

Highlights of that run:

* Two Patroni clusters booted with primary+replica each and synchronous
  replication; planned switchovers `a1→a2` and `b1→b2` were driven through
  the Patroni REST API while a 144-request HA writer kept hitting entry-1.
  The entry's bounded idempotent retry absorbed the ~2 s read-only window
  (worst observed client latency **2469 ms**, well under the 10 s timeout);
  the HA ledger had **0** non-200/network-error records.
* Continuous load before/during/after migration: **w1 481** transfers via the
  fault proxy→entry-1, **w2 427** via entry-2, **q 359** inventory polls
  alternating both entries, **oa 199 + oa-resume 86** for shop-a-other on A,
  **ob 387** for shop-b-other on B (OA/OB share the `XFER-000001…` numbering
  and the `L1/L2` codes).
* Migration `mig-2026121107…` for `shop-move` → `cluster-b`: gate → injected
  special `SPECIAL-LOST-final` (seq **307**, qty 7, committed on cluster-a;
  the proxy closed the client connection with `RemoteDisconnected`) → cut at
  barrier **334** → prefix checksum
  `af894999…d7dcc` identical on both clusters and prefix balances identical
  (`L1=1999735, L2=2000265`) → routing epoch **2**.
* The retry through **entry-2 before its reload** returned seq 307 with
  `idempotent_replay=true`, `serving_cluster=cluster-b`,
  `rerouted_from=cluster-a` in **21 ms**; reads of the special via both
  entries before and after reload matched the source result exactly; the
  target held exactly one special row with two legs `-7/+7`.
* Sequential online reloads were observed by the 0.5 s routing sampler:
  entry-1 (SIGHUP) last `cluster-a` sample `07:30:34.850Z` / first
  `cluster-b` `07:30:35.354Z`; entry-2 (HTTP `/admin/v1/reload`) transitioned
  `07:30:35.356Z → 07:30:35.859Z`.
* Cluster-a (etcd + both Patroni/PG nodes) was then fully stopped; 16 fresh
  transfers via both entries and 8 old-id replays succeeded on B (all
  `serving_cluster=cluster-b`, replay=true, <10 s), inventory queries worked;
  after restoring A, `shop-a-other` resumed on A while `shop-move` stayed on B.
* Final reconciliation against the databases: `shop-move` **1079** transfer
  rows (970 committed / 109 insufficient-stock rejections), seq gap-free
  `1..1079`, ledger request-id set exactly equal to the DB set, every stored
  first result/balance matched the client record, stock equalled opening +
  all committed legs, and all **359** query polls matched the history
  snapshot at their `as_of_seq`; `shop-a-other` 285 rows and
  `shop-b-other` 387 rows reconciled independently; the source prefix
  `seq 1..334` was verbatim-equal to the target with zero mismatches and the
  source seq stayed frozen at 334.  All measured request latencies were
  < 10 s and there were no unexpected network errors.

The containerized twin (`docker/`) is delivered with the same code and
assertions for a Docker host; the sandbox that produced this evidence has no
Docker daemon, so the executed verification above is the process-isolated run
(one real process per role, same configuration shape and scenario).

## Components

```
inventory_migration/
├── run_e2e.py                 # full process-isolated scenario + checks + report
├── run_local.sh               # bootstrap + run wrapper
├── bootstrap_runtime.sh        # user-local PG16 + etcd3.4 + pylibs
├── invmig/
│   ├── config.py              # topology, cluster registry, atomic JSON state
│   ├── routing.py             # in-memory routing table + reload/file swap
│   ├── db.py                  # schema, atomic idempotent transfer, fence,
│   │                          #   verbatim replay + checksum verification
│   ├── migrator.py           # durable migration FSM + gate + cut protocol
│   ├── server.py              # stdlib ThreadingHTTPServer business+admin API
│   ├── fault_proxy.py         # reverse proxy with one-shot response-drop rule
│   ├── workload.py           # stream/query/lost/retry/post client CLIs
│   ├── cluster.py             # Patroni+PG+etcd process supervisor
│   └── reconcile.py           # ledger↔database reconciliation + Checks
├── docker/
│   ├── Dockerfile.inv
│   ├── docker-compose.inv.yml # 2 Patroni clusters + 2 entries + proxy +
│   │                          #   marker-gated clients + runner (18 services)
│   ├── render_and_run.py      # renders Patroni YAML in node containers
│   ├── render_state.py        # renders clusters.json/routing.json volume
│   ├── wait_marker.sh
│   ├── docker_scenario.py     # container twin of run_e2e.py
│   └── run_docker_e2e.sh
└── evidence/                  # latest-report.json + curated pass reports
```

## Correctness argument summary

* **No loss at cutover:** the cut is the `inv_shop_route` row lock that every
  source transfer holds for its whole transaction; the barrier seq is read
  under that lock, and a final idempotent drain copies every row through the
  barrier before verification.
* **No double effect:** target replay and the post-switch retry both key on
  `(shop_id, request_id)`; replay inserts verbatim rows and applies legs once
  per newly inserted row; a retry is a stored-result read.
* **Continuous history:** per-shop gap-free `seq` is preserved across the
  move (source `1..barrier` copied verbatim; target continues at
  `barrier+1…`), and balances are exactly opening plus committed legs.
* **Split-brain safe reloads:** the routing file flip is the intended config
  change; stale entries still route to the source, whose cut marker redirects
  writes to the target; reads from the source remain valid through the
  barrier.  Both entries are reloaded online with no listener restart.
* **Other shops unaffected:** routing for non-migrant shops never changes;
  their rows are shop-scoped in the same databases and their streams run on
  their original clusters throughout; stopping source cluster-a only removes
  cluster-a's own shops, while the migrant is already served by B.
