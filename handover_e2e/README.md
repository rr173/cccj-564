# Controlled cascade upstream handover — feature verification

This directory contains the end-to-end verification for the new **controlled
upstream handover** capability added to Patroni in
[`patroni/handover.py`](../patroni/handover.py) and the
`patronictl handover` command.

## The feature

A cascading replica follows another member through the local
`tags.replicatefrom` tag.  Simply changing that tag (or rewriting member
configuration) cannot prove that the new upstream still retains the WAL the
target needs; the target can fail recovery and repeatedly reconnect.

The new operation implements a safe, durable, idempotent protocol:

1. **Planner / preflight** (`patroni.handover.evaluate_preflight`) collects
   Patroni member state and PostgreSQL replication state from the target, the
   current source and the new upstream, and verifies that:
   - all three members are known and running;
   - the target is currently streaming from the declared current source;
   - timelines match;
   - the new upstream has replayed at least the target's applied barrier LSN;
   - the WAL segment containing the barrier is still present on the new
     upstream (with a standby-safe LSN→segment name fallback).
   Any failure produces an explicit `incomplete` result with a stable `reason`
   code and the full check evidence; the target is never switched.
2. **Durable request** — `patronictl handover --target T --new-upstream N
   [--old-upstream S] [--id ID]` POSTs to the target's
   `POST /handover` endpoint.  The target (`HandoverManager`) persists the
   record to `<data_dir>/patroni-handover.json`, so a Patroni/PostgreSQL
   restart during the operation re-adopts it.  Requests are idempotent on
   `id`; a lost response is retried with the same `--id` and attaches to the
   existing record.
3. **Target-side gate** — the target HA cycle (`Ha._run_cycle` calls
   `HandoverManager.before_cycle`) re-runs the safety gate against the new
   upstream and creates/advances the conventional member replication slot
   (`slot_name_from_member_name(target)`, the same `primary_slot_name` the
   target will use) pinned at the barrier.
4. **Cutover through the standard path** — only after the gate passes does the
   manager expose the new upstream as the effective `replicatefrom` tag
   (`Patroni.refresh_handover_tags`).  The normal HA `follow()` path rewrites
   `primary_conninfo`/`primary_slot_name` and restarts the replica exactly as
   for any other upstream change.  While the gate is blocked/accepted the
   configured old upstream remains in effect.
5. **Joint completion verdict** (`patroni.handover.evaluate_completion`)
   requires *all* of the following, from the three Patroni states and the
   PostgreSQL replication state:
   - all three Patroni members are present/running and the target's published
     `tags.replicatefrom` equals the new upstream;
   - the target's `pg_stat_wal_receiver` is `streaming` and points at the new
     upstream;
   - the target has replayed to the barrier;
   - the new upstream's `pg_stat_replication` shows the target streaming and
     its member slot active;
   - the old upstream no longer has the target as a walsender.

`GET /handover` returns the target record; `GET /patroni` includes the active
handover record.  CLI exit codes: `0` completed, `3` explicit incomplete
(precondition/blocked/timeout — safe to retry), `4` request outcome uncertain
(transport loss — retry with `--id`).

## What the E2E covers

`run_e2e.py` runs **two isolated clusters** (`ho-a`, `ho-b`), each with an
etcd v2-enabled instance, a PostgreSQL primary and three replicas named
identically in both clusters: `primary`, `source` (old cascade source),
`target` (the cascading replica), `newsource` (new upstream candidate).  Each
node is a real process with its own port/data directory/socket under the run
directory (process isolation; the Docker Compose variant provides container
isolation).

A continuous writer per cluster inserts logical records
`(cluster_id, seq, rid, writer_name, payload)` and appends every committed
record to a JSONL ledger; a background reconciler and phase-boundary checks
verify the target.  A reload worker also issues `POST /reload` to every
cluster-A Patroni API every 2 seconds throughout the handover window (a
member restart briefly rejects a reload and is counted but not treated as a
failure); the run asserts the writer reports **zero write errors** and the
final strict drain matches the ledgers exactly.  The scenario covers:

- initial baseline reconciliation;
- a complete handover on cluster B with the same member names/sequence space;
- **new upstream lagging**: replay on `newsource` is stalled with
  `pg_wal_replay_pause()` while the cluster is in Patroni maintenance mode
  (Patroni otherwise auto-resumes replay); the handover returns
  `rc=3 / new_upstream_lagging` and the target stays on the old source; after
  resume/catch-up the same id retries to `completed`;
- **lost response + retry**: a stdlib HTTP proxy (`fault_proxy.py`) in front of
  cluster A's target API drops the first `POST /handover` response for a fixed
  id; the CLI returns `rc=4 / uncertain`; the same command+id retries
  idempotently and completes;
- **target restart during handover**: the handover CLI runs in the background;
  once the target record reaches `switching`, the target Patroni process is
  SIGTERM'd and relaunched (PostgreSQL restarts with it); the durable record
  is re-adopted and the CLI converges to `completed` (with one same-id resume
  fallback if needed);
- **stop the old upstream**: after completion, `source` is stopped; the target
  is verified streaming from `newsource` and the full ledger (including writes
  after the stop) reconciles;
- **cross-cluster identity**: both clusters reuse member local names and
  sequence numbers starting at 1; records are keyed by `(cluster_id, seq)`
  with client-generated `rid = <cluster_id>:<seq>`; each target database
  contains only its own cluster identity and overlapping sequence numbers
  carry distinct identities/payloads.

The structured report is written to `<run-dir>/report.json` and copied to
`evidence/latest-report.json` plus `evidence/report-<run-id>.json`.

## Running locally (process-isolated, no Docker/root)

The environment used to develop and verify this change has user-local
PostgreSQL 15 binaries and an etcd 3.5 binary under `/home/node/ho-runtime`.
The wrapper points at them and at a Python package directory with the
runtime dependencies:

```bash
/workspace/handover_e2e/run_local.sh
# optional overrides:
HO_PGBIN=/path/to/pg15/bin HO_ETCD=/path/to/etcd \
HO_PYTHONPATH=/path/to/pylibs:/workspace \
HO_RUN_ROOT=/path/to/runs \
  /workspace/handover_e2e/run_local.sh
```

The script exits non-zero if any phase assertion fails.  Runtime data, logs and
the report live under `/home/node/ho-runs/run-<timestamp>/`; the latest report
is mirrored to `evidence/`.

Unit tests for the protocol and the CLI:

```bash
PYTHONPATH=/home/node/ho-pylibs:/workspace \
  python3 -m pytest tests/test_handover.py -q
# full suite (866 tests):
PYTHONPATH=/home/node/ho-pylibs:/workspace python3 -m pytest tests/ -q
```

## Running in Docker (isolated containers)

```bash
cd /workspace/handover_e2e/docker
./run_docker_e2e.sh
```

This builds `patroni-handover-e2e:latest` (PostgreSQL 15 + etcd + the patched
Patroni + harness), brings up the two compose clusters and a `runner`
container that executes `docker_scenario.py` (same phase matrix; container
restart/stop via the mounted Docker socket; response-loss proxy inside the
runner).  The report lands in `../evidence/docker-report.json`.

## Manual smoke of the new CLI

Against any Patroni cluster whose cascade target `target` currently has
`tags.replicatefrom=source`:

```bash
patronictl -c /path/to/patronictl.yaml handover ho-cluster \
  --target target --new-upstream newsource --json
# machine result includes verdict.checks for all three members; exit 0/3/4.
patronictl handover ho-cluster --target target --new-upstream newsource \
  --id ho-<same-id> --json     # retry/resume
curl -s http://target:8008/handover
```
