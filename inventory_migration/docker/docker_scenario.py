#!/usr/bin/env python3
"""Container twin of run_e2e.py for docker-compose.inv.yml.

Runs inside the `inv-runner` container on the invnet network.  The five
long-lived client containers and the two one-shot special clients are
marker-gated on the shared /runs volume; this script performs provisioning,
the migration choreography, the sequential entry reloads, the source-cluster
offline/restore via the mounted Docker socket, and the final ledger
reconciliation.  Writes /opt/inventory_migration/evidence/docker-report.json.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, "/opt/inventory_migration")

import psycopg2  # noqa: E402

from invmig import db  # noqa: E402
from invmig.config import ClusterRegistry  # noqa: E402
from invmig.reconcile import (Checks, compare_history_prefix,  # noqa: E402
                              load_jsonl, reconcile_shop, write_report)
from invmig.workload import Ledger, http_request, post_transfer  # noqa: E402

RUNS = Path(os.environ.get("INVM_RUNS", "/runs"))
LEDGERS = RUNS / "ledgers"
MARKERS = RUNS / "markers"
STOP = RUNS / "stop"
EVIDENCE = Path(os.environ.get("INVM_EVIDENCE_DIR",
                                "/opt/inventory_migration/evidence"))
STATE = Path(os.environ.get("INVM_STATE_DIR", "/var/lib/invm/state"))
for d in (LEDGERS, MARKERS, STOP, EVIDENCE):
    d.mkdir(parents=True, exist_ok=True)

E1 = "http://entry-1:18181"
E2 = "http://entry-2:18182"
PROXY = "http://fault-proxy:18281"
CONTROL = "http://fault-proxy:18282"
SPECIAL_ID = "SPECIAL-LOST-DOCKER"
SOURCE_CONTAINERS = ["inv-etcd-a", "inv-a-primary", "inv-a-replica"]

SHOPS = {
    "shop-move": {"cluster": "cluster-a",
                  "locations": [{"location": "L1", "opening_qty": 2_000_000},
                                {"location": "L2", "opening_qty": 2_000_000}]},
    "shop-a-other": {"cluster": "cluster-a",
                     "locations": [{"location": "L1", "opening_qty": 500_000},
                                   {"location": "L2", "opening_qty": 500_000}]},
    "shop-b-other": {"cluster": "cluster-b",
                     "locations": [{"location": "L1", "opening_qty": 500_000},
                                   {"location": "L2", "opening_qty": 500_000}]},
}


def now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def marker(name: str) -> None:
    p = MARKERS / name
    p.write_text(now() + "\n", encoding="utf-8")
    print("[marker] {0}".format(name), flush=True)


def touch_stop(name: str) -> None:
    (STOP / (name + ".stop")).write_text(now() + "\n", encoding="utf-8")


def api(method: str, url: str, body: Optional[Dict[str, Any]] = None,
        timeout: float = 20):
    status, _h, raw, _lat = http_request(method, url, body, timeout)
    try:
        data = json.loads(raw.decode()) if raw else {}
    except json.JSONDecodeError:
        data = {"_raw": raw.decode("utf-8", "replace")}
    return status, data


def wait_http(url: str, timeout: float = 180, desc: str = "") -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            st, data = api("GET", url, timeout=4)
            if st == 200:
                return data
            last = "status {0}".format(st)
        except Exception as exc:  # noqa: BLE001
            last = "{0}: {1}".format(type(exc).__name__, exc)
        time.sleep(1.0)
    raise TimeoutError("waiting for {0} failed: {1}".format(desc or url, last))


def wait_until(pred, timeout: float, interval: float, desc: str):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            res = pred()
            if res:
                return res
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise TimeoutError("wait_until {0} timed out (last={1})".format(desc, last))


def docker(*args: str, timeout: float = 120) -> str:
    cp = subprocess.run(["docker", *args], capture_output=True, text=True,
                       timeout=timeout)
    if cp.returncode != 0:
        raise RuntimeError("docker {0} failed rc={1}: {2}".format(
            " ".join(args), cp.returncode, cp.stderr.strip() or cp.stdout))
    return cp.stdout.strip()


def patroni_role(host: str, port: int = 8008) -> Optional[Dict[str, Any]]:
    try:
        import urllib.request
        with urllib.request.urlopen(
                "http://{0}:{1}/patroni".format(host, port), timeout=4) as r:
            return json.loads(r.read().decode() or "{}")
    except Exception:  # noqa: BLE001
        return None


def wait_clusters_healthy(checks: Checks) -> ClusterRegistry:
    reg = ClusterRegistry.load(STATE / "clusters.json")
    expected = {"a-primary": "primary", "a-replica": "replica",
                "b-primary": "primary", "b-replica": "replica"}
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        ok = True
        for host, role in expected.items():
            d = patroni_role(host)
            if not d or d.get("role") != role or d.get("state") != "running":
                ok = False
        if ok:
            break
        time.sleep(2)
    else:
        raise TimeoutError("Patroni clusters did not become healthy: " +
                           json.dumps({h: patroni_role(h) for h in expected}))
    # Replica WAL streaming over the wire.
    for host in ("a-replica", "b-replica"):
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                conn = psycopg2.connect(
                    "host={0} port=5432 user=postgres dbname=postgres "
                    "sslmode=disable connect_timeout=4".format(host))
                cur = conn.cursor()
                cur.execute("SELECT status FROM pg_stat_wal_receiver")
                row = cur.fetchone()
                conn.close()
                if row and row[0] == "streaming":
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(1.0)
        else:
            raise TimeoutError("replica {0} not streaming".format(host))
    checks.check("docker.boot.clusters", "both Patroni clusters healthy and "
                 "streaming in containers", True)
    return reg


def batch(checks: Checks, name: str, url: str,
          specs: List[tuple], ledger_name: str) -> List[Dict[str, Any]]:
    ledger = Ledger(str(LEDGERS / ledger_name))
    recs = []
    for rid, frm, to, qty in specs:
        rec: Dict[str, Any] = {"client": name, "kind": "transfer",
                                "shop_id": "shop-move", "request_id": rid,
                                "from_location": frm, "to_location": to,
                                "quantity": qty, "attempt": 1, "url": url}
        try:
            res = post_transfer(url, "shop-move", rid, frm, to, qty)
            d = res["data"]
            rec.update({"http_status": res["http_status"],
                         "latency_ms": res["latency_ms"],
                         "instance_id": d.get("instance_id"),
                         "serving_cluster": d.get("serving_cluster"),
                         "rerouted_from": d.get("rerouted_from"),
                         "idempotent_replay": d.get("idempotent_replay"),
                         "seq": d.get("seq"), "status": d.get("status"),
                         "reason": d.get("reason"),
                         "balances": d.get("balances"),
                         "outcome": d.get("status")})
        except Exception as exc:  # noqa: BLE001
            rec.update({"outcome": "network_error",
                         "error": "{0}: {1}".format(type(exc).__name__, exc)})
        ledger.write(rec)
        recs.append(rec)
        time.sleep(0.03)
    ledger.close()
    return recs


def routing(port_url: str, shop: str = "shop-move") -> Dict[str, Any]:
    st, data = api("GET", "{0}/admin/v1/shops/{1}/routing".format(
        port_url, shop), timeout=10)
    assert st == 200, (st, data)
    return data


def main() -> int:
    checks = Checks()
    error: Optional[str] = None
    stats: Dict[str, Any] = {}
    migration_rec: Optional[Dict[str, Any]] = None
    special_id = SPECIAL_ID
    special_src: Optional[Dict[str, Any]] = None
    started = time.monotonic()
    try:
        wait_http(E1 + "/healthz", desc="entry-1")
        wait_http(E2 + "/healthz", desc="entry-2")
        checks.check("docker.entries.health", "both inventory entries online",
                     True)
        reg = wait_clusters_healthy(checks)

        # Provision all shops through the stable admin API on entry-1.
        for sid, spec in SHOPS.items():
            st, data = api("POST",
                            "{0}/admin/v1/clusters/{1}/shops".format(
                                E1, spec["cluster"]),
                            {"shop_id": sid, "name": sid,
                             "locations": spec["locations"]}, timeout=30)
            checks.check("docker.seed.{0}".format(sid),
                         "provision {0} via entry admin API".format(sid),
                         st == 201 and data.get("provisioned") is True,
                         {"status": st, "data": str(data)[:300]})

        marker("load-started")
        time.sleep(8)  # pre-migration load window

        for iid, base in (("entry-1", E1), ("entry-2", E2)):
            snap = routing(base)
            checks.check("docker.routing.pre.{0}".format(iid),
                          "before migration {0} routes shop-move to A".format(
                              iid),
                          snap.get("effective_cluster_id") == "cluster-a",
                          {"effective": snap.get("effective_cluster_id")})

        st, resp = api("POST", E1 + "/admin/v1/migrations",
                       {"shop_id": "shop-move", "target_cluster_id":
                        "cluster-b", "auto_cut": False}, timeout=15)
        mid = resp.get("migration_id")
        checks.check("docker.migration.start", "migration accepted",
                     st == 202 and bool(mid), {"status": st})

        def ready():
            _s, d = api("GET", E2 + "/admin/v1/migrations/" + str(mid))
            rec = d.get("migration") or {}
            return rec if rec.get("state") == "ready" else None

        rec = wait_until(ready, 120, 0.5, "migration ready")
        checks.check("docker.migration.ready", "migration reached ready gate",
                     bool(rec))

        # Lost-response special via the dedicated client container.
        marker("fire-special-lost")
        lost = wait_until(
            lambda: (load_jsonl(LEDGERS / "special-lost.jsonl") or [{}])[-1],
            90, 1.0, "special-lost ledger")
        checks.check("docker.special.lost-response",
                     "special response lost (client container recorded it)",
                     lost.get("outcome") == "response_lost", lost)
        special_src = wait_until(
            lambda: db.get_transfer(reg.dsn("cluster-a"), "shop-move",
                                    special_id),
            30, 0.5, "special committed on A")
        checks.check("docker.special.committed-a",
                     "special committed on source cluster-a",
                     special_src is not None and
                     special_src["status"] == "committed",
                     {"seq": special_src and special_src["seq"]})
        time.sleep(2)

        st, _cut = api("POST",
                       "{0}/admin/v1/migrations/{1}/cut".format(E1, mid),
                       {}, timeout=15)
        checks.check("docker.migration.cut", "cut released", st == 202)

        def terminal():
            _s, d = api("GET", E1 + "/admin/v1/migrations/" + str(mid))
            rec = d.get("migration") or {}
            return rec if rec.get("state") in ("completed", "failed") else None

        migration_rec = wait_until(terminal, 150, 0.7, "migration terminal")
        checks.check("docker.migration.completed", "migration completed",
                     migration_rec.get("state") == "completed",
                     {"state": migration_rec.get("state"),
                      "error": migration_rec.get("error"),
                      "verification": migration_rec.get("verification")})

        for iid, base in (("entry-1", E1), ("entry-2", E2)):
            snap = routing(base)
            checks.check("docker.routing.pregen.{0}".format(iid),
                         "before reload {0} still effective-A / file-B".format(
                             iid),
                         snap.get("effective_cluster_id") == "cluster-a" and
                         (snap.get("file_route") or {}).get("cluster_id")
                         == "cluster-b",
                         {"effective": snap.get("effective_cluster_id"),
                          "file": snap.get("file_route")})

        # Post-switch retry through the OTHER entry's client container.
        marker("fire-special-retry")
        retry_rec = wait_until(
            lambda: (load_jsonl(LEDGERS / "special-retry.jsonl") or [{}])[-1],
            90, 1.0, "special-retry ledger")
        checks.check("docker.special.retry-original",
                     "retry via entry-2 returns original seq/replay",
                     retry_rec.get("outcome") == "committed" and
                     retry_rec.get("seq") == special_src["seq"] and
                     retry_rec.get("idempotent_replay") is True, retry_rec)
        checks.check("docker.special.retry-redirect-b",
                     "stale entry-2 fenced at A and served by B",
                     retry_rec.get("serving_cluster") == "cluster-b" and
                     retry_rec.get("rerouted_from") == "cluster-a", retry_rec)

        # Sequential online reloads via the admin HTTP endpoint.
        st, rd = api("POST", E1 + "/admin/v1/reload", {}, timeout=10)
        wait_until(lambda: routing(E1).get("effective_cluster_id") ==
                   "cluster-b", 15, 0.3, "entry-1 reload")
        checks.check("docker.reload.entry1", "entry-1 reloaded -> B",
                     st == 200 and routing(E1)["effective_cluster_id"]
                     == "cluster-b", rd)
        b1 = batch(checks, "checks-e1", E1,
                   [("CHK-E1-{0:03d}".format(i), "L1", "L2", 3 + i % 5)
                    for i in range(1, 6)], "checks-e1.jsonl")
        checks.check("docker.reload.entry1-writes-b",
                     "entry-1 new transfers land on B",
                     all(r.get("serving_cluster") == "cluster-b" and
                         r.get("outcome") == "committed" for r in b1)
                     and len(b1) == 5)

        time.sleep(2)  # visibly sequential, one instance after the other
        st, rd = api("POST", E2 + "/admin/v1/reload", {}, timeout=10)
        wait_until(lambda: routing(E2).get("effective_cluster_id") ==
                   "cluster-b", 15, 0.3, "entry-2 reload")
        checks.check("docker.reload.entry2", "entry-2 reloaded -> B",
                     st == 200 and routing(E2)["effective_cluster_id"]
                     == "cluster-b", rd)
        b2 = batch(checks, "checks-e2", E2,
                   [("CHK-E2-{0:03d}".format(i), "L2", "L1", 4 + i % 6)
                    for i in range(1, 6)], "checks-e2.jsonl")
        checks.check("docker.reload.entry2-writes-b",
                     "entry-2 new transfers land on B",
                     all(r.get("serving_cluster") == "cluster-b" and
                         r.get("outcome") == "committed" for r in b2)
                     and len(b2) == 5)

        # Special read from B through both entries equals the source result.
        for iid, base in (("entry-1", E1), ("entry-2", E2)):
            st, data = api("GET", "{0}/api/v1/shops/shop-move/transfers/"
                           .format(base) + special_id, timeout=10)
            checks.check("docker.special.read.{0}".format(iid),
                         "special read via {0} equals original result".format(iid),
                         st == 200 and data.get("transfer") ==
                         special_src["result"])

        time.sleep(18)  # post-cut continuous load window

        # ---- Source cluster offline (container-level) --------------------
        for cname in SOURCE_CONTAINERS:
            docker("stop", cname, timeout=120)
        checks.check("docker.source.offline",
                     "cluster-a containers (etcd + primary + replica) stopped",
                     True)
        off1 = batch(checks, "offline-e1", E1,
                     [("OFF-E1-{0:03d}".format(i),
                       "L1" if i % 2 else "L2",
                       "L2" if i % 2 else "L1", 2 + i % 7)
                      for i in range(1, 9)], "offline-e1.jsonl")
        off2 = batch(checks, "offline-e2", E2,
                     [("OFF-E2-{0:03d}".format(i),
                       "L2" if i % 2 else "L1",
                       "L1" if i % 2 else "L2", 2 + i % 7)
                      for i in range(1, 9)], "offline-e2.jsonl")
        checks.check("docker.offline.batches",
                     "16 post-offline transfers via both entries succeed on B "
                     "within 10s",
                     len(off1) == 8 and len(off2) == 8 and
                     all(r.get("outcome") == "committed" and
                         r.get("serving_cluster") == "cluster-b" and
                         r.get("latency_ms", 0) < 10000
                         for r in off1 + off2))

        w1 = load_jsonl(LEDGERS / "w1.jsonl")
        w2 = load_jsonl(LEDGERS / "w2.jsonl")
        chosen = []
        for recs in (w1, w2):
            for r in recs:
                if r.get("outcome") == "committed" and not r.get(
                        "idempotent_replay"):
                    chosen.append(r)
            if len(chosen) >= 8:
                break
        chosen = chosen[:8]
        specs = [(r["request_id"], r["from_location"], r["to_location"],
                  r["quantity"]) for r in chosen]
        half = len(specs) // 2
        ro1 = batch(checks, "replay-old-e1", E1, specs[:half],
                    "replay-old-e1.jsonl")
        ro2 = batch(checks, "replay-old-e2", E2, specs[half:],
                    "replay-old-e2.jsonl")
        checks.check("docker.offline.old-retry",
                     "old request ids replay idempotently on B while A down",
                     len(ro1) + len(ro2) == len(specs) and
                     all(r.get("idempotent_replay") is True and
                         r.get("serving_cluster") == "cluster-b"
                         for r in ro1 + ro2))
        for iid, base in (("entry-1", E1), ("entry-2", E2)):
            st, data = api("GET", base +
                           "/api/v1/shops/shop-move/inventory", timeout=10)
            inv = data.get("inventory", {})
            checks.check("docker.offline.inventory.{0}".format(iid),
                         "inventory query via {0} works with A offline".format(
                             iid),
                         st == 200 and inv.get("serving_cluster") ==
                         "cluster-b")

        time.sleep(8)

        # ---- Restore cluster A and its other shop -----------------------
        for cname in SOURCE_CONTAINERS:
            docker("start", cname, timeout=120)
        # Re-wait health using the registry/Patroni probes.
        wait_clusters_healthy(checks)
        oar = batch(checks, "oa-resume", E1,
                    [("OAR-{0:03d}".format(i), "L1" if i % 2 else "L2",
                      "L2" if i % 2 else "L1", 1 + i % 5)
                     for i in range(1, 13)], "oa-resume.jsonl")
        checks.check("docker.restore.oa",
                     "shop-a-other resumes on restored cluster-a",
                     all(r.get("outcome") == "committed" and
                         r.get("serving_cluster") == "cluster-a" for r in oar)
                     and len(oar) == 12)
        snap = routing(E1)
        checks.check("docker.restore.m-still-b",
                     "shop-move stays on B after A restore",
                     snap.get("effective_cluster_id") == "cluster-b")

        # ---- Drain marker-gated stream clients --------------------------
        for name in ("w1", "w2", "q", "oa", "ob"):
            touch_stop(name)
        time.sleep(6)

        # ---- Reconcile ---------------------------------------------------
        m_ledgers = ["w1.jsonl", "w2.jsonl", "special-retry.jsonl",
                      "checks-e1.jsonl", "checks-e2.jsonl",
                      "offline-e1.jsonl", "offline-e2.jsonl",
                      "replay-old-e1.jsonl", "replay-old-e2.jsonl"]
        m_stats = reconcile_shop(
            checks, "shop-move", reg.dsn("cluster-b"),
            [str(LEDGERS / p) for p in m_ledgers], label="D-M/B",
            query_ledger_paths=[str(LEDGERS / "query.jsonl")])
        barrier = (migration_rec or {}).get("progress", {}).get("barrier_seq")
        prefix = compare_history_prefix(checks, "shop-move",
                                          reg.dsn("cluster-a"),
                                          reg.dsn("cluster-b"), int(barrier),
                                          label="D-prefix")
        oa_stats = reconcile_shop(
            checks, "shop-a-other", reg.dsn("cluster-a"),
            [str(LEDGERS / "oa.jsonl"), str(LEDGERS / "oa-resume.jsonl")],
            label="D-OA/A")
        ob_stats = reconcile_shop(
            checks, "shop-b-other", reg.dsn("cluster-b"),
            [str(LEDGERS / "ob.jsonl")], label="D-OB/B")
        oa_x = db.get_transfer(reg.dsn("cluster-a"), "shop-a-other",
                               "XFER-000001")
        ob_x = db.get_transfer(reg.dsn("cluster-b"), "shop-b-other",
                               "XFER-000001")
        checks.check("docker.identity.xfer",
                     "XFER-000001 independent across the two other shops",
                     oa_x is not None and ob_x is not None)
        dup = [r for r in db.fetch_transfer_rows(
            reg.dsn("cluster-b"), "shop-move", 0, 1000000)
            if r["request_id"] == SPECIAL_ID]
        checks.check("docker.special.once",
                     "special transfer exactly once in target", len(dup) == 1,
                     {"rows": len(dup)})
        stats = {"shop-move": m_stats, "shop-a-other": oa_stats,
                 "shop-b-other": ob_stats, "prefix": prefix}
    except Exception as exc:  # noqa: BLE001
        error = "{0}: {1}".format(type(exc).__name__, exc)
        traceback.print_exc()
        checks.check("docker.runner.exception", "scenario completed", False,
                     {"error": error,
                      "traceback": traceback.format_exc(limit=8)})

    report = {
        "task": "inventory-shop-migration-docker",
        "run_id": "docker",
        "finished_at": now(),
        "duration_s": round(time.monotonic() - started, 1),
        "result": "PASS" if checks.passed and error is None else "FAIL",
        "error": error,
        "checks_summary": checks.summary(),
        "checks": checks.checks,
        "migration": migration_rec,
        "reconciliation": stats,
        "topology": {"entries": {"entry-1": E1, "entry-2": E2},
                     "proxy": PROXY, "source_containers": SOURCE_CONTAINERS},
    }
    out = EVIDENCE / "docker-report.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2,
                              default=str) + "\n", encoding="utf-8")
    (RUNS / "docker-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8")
    print("=== DOCKER REPORT {0} result={1} checks={2} ===".format(
        out, report["result"], report["checks_summary"]), flush=True)
    return 0 if report["result"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
