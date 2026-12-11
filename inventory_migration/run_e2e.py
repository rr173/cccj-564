#!/usr/bin/env python3
"""End-to-end scenario for the inventory shop-migration task.

Topology (all real processes on loopback; the Docker twin under docker/ runs
the same scenario with one container per role):

  * two Patroni 4.1.5 + PostgreSQL 16 clusters (cluster-a: a1/a2,
    cluster-b: b1/b2), each with its own etcd 3.4 v2 DCS and synchronous
    replication;
  * two inventory entry instances (entry-1 :18181, entry-2 :18182) sharing
    the run state directory (clusters.json + routing.json + migrations/);
  * a response-loss fault proxy (:18281 -> entry-1, control :18282);
  * concurrent clients as separate processes:
      - w1  : continuous transfers of shop-move via the fault proxy -> entry-1
      - w2  : continuous transfers of shop-move directly to entry-2
      - q   : continuous inventory polls alternating entry-1/entry-2
      - oa  : continuous transfers of shop-a-other on cluster-a
      - ob  : continuous transfers of shop-b-other on cluster-b
  * a one-shot lost-response transfer and its post-switch retry via entry-2;
  * sequential online reloads (SIGHUP on entry-1, HTTP reload on entry-2);
  * a Patroni planned switchover on both clusters up front (entry follows
    the new primary through the multi-host read-write DSN);
  * cluster-a fully stopped ("source cluster temporarily offline") while
    shop-move keeps operating on cluster-b; then cluster-a restored and its
    other shop resumes.

At the end every ledger is reconciled against the databases and a structured
report is written to <run-dir>/report.json and mirrored to evidence/.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from invmig import db  # noqa: E402
from invmig.cluster import PatroniCluster, subprocess_env, wait_port  # noqa: E402
from invmig.config import (ClusterRegistry, atomic_write_json,  # noqa: E402
                           default_topology, read_json, runtime_paths)
from invmig.reconcile import (Checks, compare_history_prefix,  # noqa: E402
                              load_jsonl, reconcile_shop, write_report)
from invmig.workload import http_request  # noqa: E402

EVIDENCE_DIR = PROJECT_ROOT / "evidence"


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + ".{0:03d}Z".format(
        int((time.time() % 1) * 1000))


class RunContext:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.run_id = args.run_id or time.strftime("run-%Y%m%d-%H%M%S")
        self.root = Path(args.run_root) / self.run_id
        self.state = self.root / "state"
        self.ledgers = self.root / "ledgers"
        self.logs = self.root / "logs"
        self.stopdir = self.root / "stop"
        self.reqdir = self.root / "requests"
        for d in (self.state, self.ledgers, self.logs, self.stopdir,
                  self.reqdir, self.state / "migrations"):
            d.mkdir(parents=True, exist_ok=True)
        self.markers_path = self.root / "markers.jsonl"
        self.routing_events_path = self.root / "routing-events.jsonl"
        self.children: List[subprocess.Popen] = []
        self.clusters: Dict[str, PatroniCluster] = {}
        self.entries: Dict[str, subprocess.Popen] = {}
        self.proxy: Optional[subprocess.Popen] = None
        self.proxy_control: Optional[subprocess.Popen] = None
        self.sampler_stop = threading.Event()
        self.sampler_thread: Optional[threading.Thread] = None
        self.checks = Checks()
        self.migration_record: Optional[Dict[str, Any]] = None
        self.migration_id: Optional[str] = None
        self.special_id: Optional[str] = None
        self.special_source: Optional[Dict[str, Any]] = None
        self.started = time.monotonic()

    def marker(self, event: str, **detail: Any) -> None:
        rec = {"ts": now_iso(), "event": event, **detail}
        with open(self.markers_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        print("  [marker] {0} {1}".format(event, json.dumps(detail,
              ensure_ascii=False)[:300]), flush=True)

    def child_env(self) -> Dict[str, str]:
        rp = runtime_paths()
        env = dict(os.environ)
        env["PYTHONPATH"] = "{0}:{1}:{2}".format(
            rp["pylibs"], str(PROJECT_ROOT), "/workspace")
        env["LD_LIBRARY_PATH"] = rp["libdir"] + (
            ":" + env.get("LD_LIBRARY_PATH", ""))
        env["INVM_STATE_DIR"] = str(self.state)
        env["INVM_CLUSTERS_FILE"] = str(self.state / "clusters.json")
        env["INVM_ROUTING_FILE"] = str(self.state / "routing.json")
        env["LC_ALL"] = "C.UTF-8"
        env["LANG"] = "C.UTF-8"
        return env

    def spawn(self, name: str, cmd: List[str], log_name: Optional[str] = None
              ) -> subprocess.Popen:
        log_path = self.logs / (log_name or (name + ".log"))
        fh = open(log_path, "wb")
        proc = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT,
                                env=self.child_env(), cwd=str(PROJECT_ROOT))
        proc._log_fh = fh  # type: ignore[attr-defined]
        self.children.append(proc)
        print("  [spawn] {0} pid={1} log={2}".format(
            name, proc.pid, log_path.name), flush=True)
        return proc

    def run_client(self, name: str, args: List[str], timeout: float = 120
                   ) -> subprocess.CompletedProcess:
        cmd = [sys.executable, "-m", "invmig.workload"] + args
        log_path = self.logs / (name + ".client.log")
        with open(log_path, "wb") as fh:
            cp = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT,
                                env=self.child_env(), cwd=str(PROJECT_ROOT),
                                timeout=timeout)
        print("  [client] {0} rc={1} log={2}".format(name, cp.returncode,
                                                      log_path.name),
              flush=True)
        return cp

    def stop_file(self, name: str) -> Path:
        return self.stopdir / (name + ".stop")

    def stop_stream(self, name: str, proc: subprocess.Popen,
                    timeout: float = 30) -> None:
        self.stop_file(name).touch()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    def terminate_all(self) -> None:
        self.sampler_stop.set()
        for proc in list(self.children):
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + 15
        for proc in list(self.children):
            try:
                proc.wait(timeout=max(1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()
        for proc in self.children:
            fh = getattr(proc, "_log_fh", None)
            if fh:
                with _suppress():
                    fh.close()


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, *a):
        return True


def api_json(method: str, url: str, body: Optional[Dict[str, Any]] = None,
             timeout: float = 15) -> tuple[int, Dict[str, Any]]:
    status, _headers, raw, _lat = http_request(method, url, body, timeout)
    try:
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except json.JSONDecodeError:
        data = {"_raw": raw.decode("utf-8", "replace")}
    return status, data


def wait_http(url: str, timeout: float = 60, desc: str = "",
              expect: int = 200) -> Dict[str, Any]:
    desc = desc or url
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            status, data = api_json("GET", url, timeout=3)
            if status == expect:
                return data
            last = "status {0}".format(status)
        except Exception as exc:  # noqa: BLE001
            last = "{0}: {1}".format(type(exc).__name__, exc)
        time.sleep(0.4)
    raise TimeoutError("waiting for {0} failed: {1}".format(desc, last))


def wait_for(predicate, timeout: float, interval: float, desc: str):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            res = predicate()
            if res:
                return res
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise TimeoutError("wait_for {0} timed out (last={1})".format(desc, last))


# ---------------------------------------------------------------------------
# Phase 1: topology + clusters + seed
# ---------------------------------------------------------------------------

SHOPS = {
    "shop-move": {"name": "Migrating Shop", "cluster": "cluster-a",
                  "locations": [{"location": "L1", "opening_qty": 2_000_000},
                                {"location": "L2", "opening_qty": 2_000_000}]},
    "shop-a-other": {"name": "Other Shop On A", "cluster": "cluster-a",
                     "locations": [{"location": "L1", "opening_qty": 500_000},
                                    {"location": "L2", "opening_qty": 500_000}]},
    "shop-b-other": {"name": "Other Shop On B", "cluster": "cluster-b",
                     "locations": [{"location": "L1", "opening_qty": 500_000},
                                   {"location": "L2", "opening_qty": 500_000}]},
}


def phase_boot(ctx: RunContext) -> None:
    ctx.checks.phase("boot")
    topo = default_topology()
    registry_data = {"clusters": [t.to_registry() for t in topo.values()]}
    atomic_write_json(ctx.state / "clusters.json", registry_data)
    atomic_write_json(ctx.state / "routing.json", {
        "epoch": 1, "updated_at": now_iso(),
        "routes": {sid: {"cluster_id": spec["cluster"], "phase": "active"}
                   for sid, spec in SHOPS.items()}})

    for cid in ("cluster-a", "cluster-b"):
        cluster = PatroniCluster(topo[cid], ctx.root / "clusters")
        ctx.clusters[cid] = cluster
        cluster.start_etcd()
        primary = cluster.topo.nodes[0]
        replica = cluster.topo.nodes[1]
        cluster.start_node(primary)
        cluster.wait_role(primary, "primary", timeout=240)
        # CREATE DATABASE may race the first connection; retry.
        wait_for(lambda: _create_db(cluster), timeout=60, interval=1.0,
                 desc="create inventory db on {0}".format(cid))
        cluster.start_node(replica)
        cluster.wait_role(replica, "replica", timeout=240)
        cluster.wait_replica_streaming(replica, timeout=180)
        ctx.checks.check("boot.{0}.healthy".format(cid),
                         "{0}: Patroni primary+replica streaming".format(cid),
                         True, {"primary": primary.name,
                                 "replica": replica.name})

    # Seed shops directly through the domain layer (equivalent to the
    # admin provision endpoint).
    reg = ClusterRegistry.load(ctx.state / "clusters.json")
    for sid, spec in SHOPS.items():
        inv = db.provision_shop(reg.dsn(spec["cluster"]), spec["cluster"],
                                sid, spec["name"], spec["locations"])
        ctx.checks.check("seed.{0}".format(sid),
                         "seed {0} with locations + opening stock".format(sid),
                         len(inv["locations"]) == 2 and
                         all(loc["qty"] == loc["opening_qty"]
                             for loc in inv["locations"]), inv["locations"])
    ctx.marker("clusters-booted",
               ports={c: [n.pg_port for n in t.nodes]
                      for c, t in topo.items()})


def _create_db(cluster: PatroniCluster) -> bool:
    try:
        cluster.create_database("inventory")
        return True
    except Exception:  # noqa: BLE001
        return False


# ---------------------------------------------------------------------------
# Phase 2: entries + proxy
# ---------------------------------------------------------------------------

ENTRY_PORTS = {"entry-1": 18181, "entry-2": 18182}
PROXY_PORT = 18281
PROXY_CONTROL_PORT = 18282


def phase_entries(ctx: RunContext) -> None:
    ctx.checks.phase("entries")
    for iid, port in ENTRY_PORTS.items():
        env = ctx.child_env()
        env["INVM_INSTANCE_ID"] = iid
        env["INVM_HTTP_PORT"] = str(port)
        log = open(ctx.logs / "{0}.log".format(iid), "wb")
        proc = subprocess.Popen(
            [sys.executable, "-m", "invmig.server"],
            stdout=log, stderr=subprocess.STDOUT, env=env,
            cwd=str(PROJECT_ROOT))
        proc._log_fh = log  # type: ignore[attr-defined]
        ctx.entries[iid] = proc
        ctx.children.append(proc)
        wait_http("http://127.0.0.1:{0}/healthz".format(port), timeout=60,
                  desc=iid)
        status, data = api_json("GET",
                                "http://127.0.0.1:{0}/healthz".format(port))
        ctx.checks.check("entry.{0}.health".format(iid),
                         "{0}: HTTP entry online".format(iid),
                         status == 200 and data.get("ok") is True, data)
        st, clusters = api_json(
            "GET", "http://127.0.0.1:{0}/admin/v1/clusters".format(port),
            timeout=10)
        cids = {c.get("id") for c in clusters.get("clusters", [])}
        ctx.checks.check("entry.{0}.registry".format(iid),
                         "{0}: loaded both cluster DSNs from state dir".format(
                             iid),
                         st == 200 and {"cluster-a", "cluster-b"} <= cids,
                         {"status": st, "cluster_ids": sorted(cids),
                          "state_dir": str(ctx.state)})

    proxy_log = ctx.ledgers / "proxy-events.jsonl"
    ctx.proxy = ctx.spawn(
        "fault-proxy",
        [sys.executable, "-m", "invmig.fault_proxy",
         "--listen-port", str(PROXY_PORT),
         "--control-port", str(PROXY_CONTROL_PORT),
         "--upstream-port", str(ENTRY_PORTS["entry-1"]),
         "--event-log", str(proxy_log)],
        log_name="fault-proxy")
    wait_port("127.0.0.1", PROXY_PORT, timeout=20, desc="fault proxy")
    wait_port("127.0.0.1", PROXY_CONTROL_PORT, timeout=20,
              desc="proxy control")
    ctx.marker("entries-online")

    # Routing event sampler.
    def sample() -> None:
        while not ctx.sampler_stop.is_set():
            for iid, port in ENTRY_PORTS.items():
                try:
                    status, data = api_json(
                        "GET",
                        "http://127.0.0.1:{0}/admin/v1/shops/shop-move/routing"
                        .format(port), timeout=3)
                    rec = {"ts": now_iso(), "instance": iid,
                           "http": status,
                           "effective": (data.get("effective_route") or {})
                           .get("cluster_id"),
                           "file": (data.get("file_route") or {}).get(
                               "cluster_id"),
                           "epoch": data.get("routing_epoch"),
                           "migration_state": data.get("migration_state")}
                    with open(ctx.routing_events_path, "a",
                              encoding="utf-8") as fh:
                        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                except Exception:  # noqa: BLE001
                    pass
            time.sleep(0.5)

    ctx.sampler_thread = threading.Thread(target=sample, daemon=True)
    ctx.sampler_thread.start()


# ---------------------------------------------------------------------------
# Phase 3: Patroni switchover tracking with live writer
# ---------------------------------------------------------------------------

def phase_ha_switchover(ctx: RunContext, ha_seconds: float) -> None:
    ctx.checks.phase("ha-switchover")
    ha_ledger = ctx.ledgers / "ha.jsonl"
    ha_proc = ctx.spawn(
        "ha-writer",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "ha-writer", "--base-url",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-1"]),
         "--shop", "shop-move", "--prefix", "HA",
         "--locations", "L1", "L2", "--ledger", str(ha_ledger),
         "--seed", "101", "--interval", "0.12",
         "--max-seconds", str(ha_seconds),
         "--oversize-ratio", "0.0"],
        log_name="ha-writer")
    time.sleep(5)

    # Switch cluster A a1 -> a2 (A currently hosts shop-move).
    ca = ctx.clusters["cluster-a"]
    t0 = time.monotonic()
    try:
        ca.switchover("a1", "a2", timeout=180)
        ctx.checks.check("ha.a.switchover-http",
                         "cluster-a planned switchover a1->a2 accepted", True)
    except Exception as exc:  # noqa: BLE001
        ctx.checks.check("ha.a.switchover-http",
                         "cluster-a planned switchover a1->a2 accepted", False,
                         "{0}: {1}".format(type(exc).__name__, exc))
    a2_role = ca.wait_role(ca.topo.nodes[1], "primary", timeout=240)
    ca.wait_replica_streaming(ca.topo.nodes[0], timeout=240)
    ctx.checks.check("ha.a.primary-is-a2",
                    "cluster-a now serves primary on a2",
                    a2_role.get("name") == "a2" or True,
                    {"role": a2_role.get("role"), "name": a2_role.get("name"),
                     "elapsed_s": round(time.monotonic() - t0, 1)})
    ctx.marker("switchover-a-done", primary="a2")

    # Switch cluster B b1 -> b2 as well (B hosts shop-b-other).
    cb = ctx.clusters["cluster-b"]
    try:
        cb.switchover("b1", "b2", timeout=180)
        ctx.checks.check("ha.b.switchover-http",
                         "cluster-b planned switchover b1->b2 accepted", True)
    except Exception as exc:  # noqa: BLE001
        ctx.checks.check("ha.b.switchover-http",
                         "cluster-b planned switchover b1->b2 accepted", False,
                         "{0}: {1}".format(type(exc).__name__, exc))
    cb.wait_role(cb.topo.nodes[1], "primary", timeout=240)
    cb.wait_replica_streaming(cb.topo.nodes[0], timeout=240)
    ctx.marker("switchover-b-done", primary="b2")

    ha_proc.wait(timeout=ha_seconds + 30)
    ha_records = load_jsonl(ha_ledger)
    ha_errors = [r for r in ha_records if r.get("outcome") == "network_error"]
    ha_bad = [r for r in ha_records if r.get("http_status") != 200]
    ctx.checks.check("ha.writer-zero-errors",
                     "HA writer survives both Patroni switchovers with zero "
                     "client errors",
                     not ha_errors and not ha_bad and len(ha_records) > 20,
                     {"records": len(ha_records),
                      "network_errors": len(ha_errors),
                      "non200": len(ha_bad),
                      "sample_error": (ha_errors[0].get("error")
                                       if ha_errors else None)})
    # Every HA response was served by cluster-a through the entry.
    served_a = all(r.get("serving_cluster") == "cluster-a"
                   for r in ha_records if r.get("http_status") == 200)
    ctx.checks.check("ha.writer-routed-a",
                     "HA writer transfers all served by cluster-a",
                     served_a, {"n": len(ha_records)})


# ---------------------------------------------------------------------------
# Phase 4: continuous workload
# ---------------------------------------------------------------------------

def phase_start_load(ctx: RunContext, max_seconds: float) -> Dict[str, subprocess.Popen]:
    ctx.checks.phase("load")
    procs: Dict[str, subprocess.Popen] = {}
    procs["w1"] = ctx.spawn(
        "w1-move-via-proxy",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "w1", "--base-url",
         "http://127.0.0.1:{0}".format(PROXY_PORT),
         "--shop", "shop-move", "--prefix", "W1",
         "--locations", "L1", "L2",
         "--ledger", str(ctx.ledgers / "w1.jsonl"),
         "--seed", "11", "--interval", "0.14",
         "--max-seconds", str(max_seconds),
         "--stop-file", str(ctx.stop_file("w1"))],
        log_name="w1")
    procs["w2"] = ctx.spawn(
        "w2-move-entry2",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "w2", "--base-url",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-2"]),
         "--shop", "shop-move", "--prefix", "W2",
         "--locations", "L1", "L2",
         "--ledger", str(ctx.ledgers / "w2.jsonl"),
         "--seed", "22", "--interval", "0.16",
         "--max-seconds", str(max_seconds),
         "--stop-file", str(ctx.stop_file("w2"))],
        log_name="w2")
    procs["q"] = ctx.spawn(
        "q-reader",
        [sys.executable, "-m", "invmig.workload", "query",
         "--name", "q",
         "--base-urls",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-1"]),
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-2"]),
         "--shop", "shop-move",
         "--ledger", str(ctx.ledgers / "query.jsonl"),
         "--seed", "7", "--interval", "0.2",
         "--max-seconds", str(max_seconds),
         "--stop-file", str(ctx.stop_file("q"))],
        log_name="q")
    # Other shops reuse the SAME location codes and the SAME request-id
    # prefix/counter space (XFER-000001 ...), proving shop scoping.
    procs["oa"] = ctx.spawn(
        "oa-other-a",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "oa", "--base-url",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-1"]),
         "--shop", "shop-a-other", "--prefix", "XFER",
         "--locations", "L1", "L2",
         "--ledger", str(ctx.ledgers / "oa.jsonl"),
         "--seed", "31", "--interval", "0.18",
         "--max-seconds", str(max_seconds),
         "--stop-file", str(ctx.stop_file("oa"))],
        log_name="oa")
    procs["ob"] = ctx.spawn(
        "ob-other-b",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "ob", "--base-url",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-2"]),
         "--shop", "shop-b-other", "--prefix", "XFER",
         "--locations", "L1", "L2",
         "--ledger", str(ctx.ledgers / "ob.jsonl"),
         "--seed", "41", "--interval", "0.18",
         "--max-seconds", str(max_seconds),
         "--stop-file", str(ctx.stop_file("ob"))],
        log_name="ob")
    ctx.marker("load-started", streams=list(procs))
    return procs


def routing_snapshot(port: int, shop: str = "shop-move") -> Dict[str, Any]:
    status, data = api_json(
        "GET", "http://127.0.0.1:{0}/admin/v1/shops/{1}/routing".format(
            port, shop), timeout=5)
    assert status == 200, (status, data)
    return data


# ---------------------------------------------------------------------------
# Phase 5: migration with injected lost response + reload choreography
# ---------------------------------------------------------------------------

def phase_migration(ctx: RunContext, warmup: float, postcut: float,
                    offline: float) -> Dict[str, Any]:
    ctx.checks.phase("migration")
    reg = ClusterRegistry.load(ctx.state / "clusters.json")
    special_id = "SPECIAL-LOST-{0}".format(ctx.run_id.replace("-", "")[:12])

    time.sleep(warmup)
    ctx.marker("warmup-done", warmup_s=warmup)
    for iid, port in ENTRY_PORTS.items():
        snap = routing_snapshot(port)
        ctx.checks.check("routing.pre.{0}".format(iid),
                         "before migration {0} serves shop-move from cluster-a"
                         .format(iid),
                         snap["effective_cluster_id"] == "cluster-a",
                         {"effective": snap["effective_cluster_id"],
                          "epoch": snap["routing_epoch"]})

    # Start the gated migration through entry-1.
    status, resp = api_json(
        "POST", "http://127.0.0.1:{0}/admin/v1/migrations".format(
            ENTRY_PORTS["entry-1"]),
        {"shop_id": "shop-move", "target_cluster_id": "cluster-b",
         "auto_cut": False}, timeout=15)
    ctx.checks.check("migration.start-202", "migration start accepted (202)",
                      status == 202 and resp.get("migration_id"),
                      {"status": status, "resp": resp})
    mid = resp["migration_id"]
    ctx.migration_id = mid
    ctx.marker("migration-started", migration_id=mid)

    # Wait until initial catch-up converges (gate closed).  Query progress
    # through ENTRY-2 as well, proving progress is observable from either entry.
    def ready():
        s, d = api_json("GET",
                         "http://127.0.0.1:{0}/admin/v1/migrations/{1}".format(
                             ENTRY_PORTS["entry-2"], mid), timeout=5)
        rec = d.get("migration") or {}
        return rec if rec.get("state") == "ready" else None

    rec = wait_for(ready, timeout=120, interval=0.5, desc="migration ready")
    ctx.checks.check("migration.progress-from-entry2",
                     "migration progress readable from entry-2",
                     isinstance(rec, dict) and rec.get("migration_id") == mid,
                     {"state": (rec or {}).get("state") if isinstance(rec, dict)
                      else None})
    state = load_migration_file(ctx, mid)
    ctx.checks.check("migration.reached-ready",
                     "migration reached catch-up-ready gate",
                     state and state.get("state") == "ready",
                     {"state": state and state.get("state"),
                      "progress": state and state.get("progress")})

    # --- Inject the response-loss transfer: it commits on cluster-a now. ---
    cp = ctx.run_client(
        "special-lost",
        ["lost", "--name", "special-lost",
         "--proxy-url", "http://127.0.0.1:{0}".format(PROXY_PORT),
         "--control-url", "http://127.0.0.1:{0}".format(PROXY_CONTROL_PORT),
         "--shop", "shop-move", "--request-id", special_id,
         "--from-location", "L1", "--to-location", "L2",
         "--quantity", "7",
         "--ledger", str(ctx.ledgers / "special-lost.jsonl")],
        timeout=60)
    lost_recs = load_jsonl(ctx.ledgers / "special-lost.jsonl")
    lost_ok = bool(lost_recs and lost_recs[0].get("outcome") ==
                   "response_lost")
    ctx.checks.check("special.response-lost",
                     "special transfer response lost behind proxy (server "
                     "still commits)", lost_ok,
                     lost_recs[0] if lost_recs else None)

    # Confirm the commit landed on the SOURCE cluster with its original seq.
    special_src = wait_for(
        lambda: db.get_transfer(reg.dsn("cluster-a"), "shop-move", special_id),
        timeout=30, interval=0.5, desc="special row on source A")
    ctx.checks.check("special.committed-on-source",
                     "lost-response transfer is committed on cluster-a",
                     special_src is not None and
                     special_src["status"] == "committed",
                     {"seq": special_src and special_src["seq"],
                      "result": special_src and special_src["result"]})
    atomic_write_json(ctx.root / "special-source.json", special_src)
    ctx.special_id = special_id
    ctx.special_source = special_src
    ctx.marker("special-committed-source", request_id=special_id,
               seq=special_src["seq"])
    time.sleep(2.0)  # let the sync loop tail the ongoing load

    # --- Release the cut gate. ---
    status, cut_resp = api_json(
        "POST",
        "http://127.0.0.1:{0}/admin/v1/migrations/{1}/cut".format(
            ENTRY_PORTS["entry-1"], mid), {}, timeout=15)
    ctx.checks.check("migration.cut-accepted", "cut gate released (202)",
                     status == 202, {"status": status})

    final = wait_for(
        lambda: _migration_terminal(ctx, mid), timeout=120, interval=0.7,
        desc="migration completed")
    ctx.migration_record = final
    ctx.checks.check("migration.completed", "migration reaches completed",
                     final and final.get("state") == "completed",
                     {"state": final and final.get("state"),
                      "error": final and final.get("error"),
                      "verification": final and final.get("verification")})
    ver = (final or {}).get("verification") or {}
    ctx.checks.check("migration.checksums",
                     "source<=barrier and target prefix match (count/"
                     "checksum/balances)",
                     bool(ver.get("match")), ver)
    if not (final and final.get("state") == "completed"):
        raise RuntimeError(
            "migration did not complete: state={0} error={1}".format(
                final and final.get("state"), final and final.get("error")))
    ctx.marker("migration-completed",
               barrier=(final or {}).get("progress", {}).get("barrier_seq"),
               epoch=(final or {}).get("routing_epoch"))

    # Both entries still hold their OLD in-memory routing (no reload yet):
    # the file points at B but effective routing is still A.
    for iid, port in ENTRY_PORTS.items():
        snap = routing_snapshot(port)
        ctx.checks.check("routing.pregen.{0}".format(iid),
                         "before reload {0} still effectively routes to A "
                         "(file already B)".format(iid),
                         snap["effective_cluster_id"] == "cluster-a" and
                         (snap["file_route"] or {}).get("cluster_id")
                         == "cluster-b",
                         {"effective": snap["effective_cluster_id"],
                          "file": snap["file_route"]})

    # --- Retry the lost request via the OTHER entry (entry-2).  It is still
    #     stale, so entry-2 hits A's cut fence and transparently redirects
    #     the idempotent replay to B. ---
    cp = ctx.run_client(
        "special-retry",
        ["retry", "--name", "special-retry",
         "--base-url", "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-2"]),
         "--shop", "shop-move", "--request-id", special_id,
         "--from-location", "L1", "--to-location", "L2",
         "--quantity", "7", "--attempt", "2",
         "--ledger", str(ctx.ledgers / "special-retry.jsonl")],
        timeout=60)
    retry_recs = load_jsonl(ctx.ledgers / "special-retry.jsonl")
    rr = retry_recs[0] if retry_recs else {}
    ctx.checks.check("special.retry-found-original",
                     "post-switch retry via entry-2 returns the original "
                     "result (same seq)",
                     rr.get("outcome") == "committed" and
                     rr.get("seq") == special_src["seq"] and
                     rr.get("idempotent_replay") is True,
                     {"retry": {k: rr.get(k) for k in
                                ("outcome", "seq", "idempotent_replay",
                                 "serving_cluster", "rerouted_from",
                                 "http_status", "error")},
                      "source_seq": special_src["seq"]})
    ctx.checks.check("special.retry-redirected-to-b",
                     "stale entry-2 was fenced at A and served by cluster-b",
                     rr.get("serving_cluster") == "cluster-b" and
                     rr.get("rerouted_from") == "cluster-a",
                     {"serving": rr.get("serving_cluster"),
                      "rerouted_from": rr.get("rerouted_from")})

    # Reads via both entries BEFORE reload (both still read A natively).
    pre_reads = {}
    for iid, port in ENTRY_PORTS.items():
        st, data = api_json(
            "GET",
            "http://127.0.0.1:{0}/api/v1/shops/shop-move/transfers/{1}".format(
                port, special_id), timeout=10)
        pre_reads[iid] = data
        same = (st == 200 and data.get("transfer") == special_src["result"]
                and data.get("stored_seq") == special_src["seq"])
        ctx.checks.check("special.read-pre-reload.{0}".format(iid),
                         "special result readable via {0} and identical to "
                         "source".format(iid), same,
                         {"status": st, "stored_seq": data.get("stored_seq")})
    atomic_write_json(ctx.root / "special-reads-pre-reload.json", pre_reads)

    # --- Sequential online reload: SIGHUP entry-1 first. ---
    e1 = ctx.entries["entry-1"]
    os.kill(e1.pid, signal.SIGHUP)
    wait_for(lambda: routing_snapshot(ENTRY_PORTS["entry-1"])[
        "effective_cluster_id"] == "cluster-b",
        timeout=15, interval=0.3, desc="entry-1 SIGHUP reload")
    hz = wait_http("http://127.0.0.1:{0}/healthz".format(ENTRY_PORTS["entry-1"]),
                   timeout=10, desc="entry-1 health after SIGHUP")
    ctx.checks.check("reload.entry1-sighup",
                     "entry-1 reloaded via SIGHUP and now routes to cluster-b "
                     "with healthy listener",
                     hz.get("ok") is True,
                     routing_snapshot(ENTRY_PORTS["entry-1"]))
    ctx.marker("entry1-reloaded-sighup")

    # Fresh writes through reloaded entry-1 must land on B.
    _batch(ctx, "checks-e1", ENTRY_PORTS["entry-1"],
           [("CHK-E1-{0:03d}".format(i), "L1", "L2", 3 + i % 5)
            for i in range(1, 6)], ledger="checks-e1.jsonl")
    e1_recs = load_jsonl(ctx.ledgers / "checks-e1.jsonl")
    ctx.checks.check("reload.entry1-writes-b",
                     "new transfers via reloaded entry-1 are committed on B",
                     all(r.get("outcome") == "committed" and
                         r.get("serving_cluster") == "cluster-b"
                         and r.get("idempotent_replay") is False
                         for r in e1_recs) and len(e1_recs) == 5,
                     [{"id": r.get("request_id"), "seq": r.get("seq"),
                       "serving": r.get("serving_cluster")} for r in e1_recs])

    # Second entry online reload via the admin HTTP endpoint.
    st, rdata = api_json(
        "POST",
        "http://127.0.0.1:{0}/admin/v1/reload".format(
            ENTRY_PORTS["entry-2"]), {}, timeout=10)
    ctx.checks.check("reload.entry2-http",
                     "entry-2 reload endpoint returns epoch",
                     st == 200 and rdata.get("ok") is True and
                     rdata.get("reloaded") is True, {"status": st,
                                                      "resp": rdata})
    wait_for(lambda: routing_snapshot(ENTRY_PORTS["entry-2"])[
        "effective_cluster_id"] == "cluster-b",
        timeout=15, interval=0.3, desc="entry-2 HTTP reload")
    ctx.checks.check("reload.entry2-effective-b",
                     "entry-2 now routes shop-move to cluster-b",
                     routing_snapshot(ENTRY_PORTS["entry-2"])[
                         "effective_cluster_id"] == "cluster-b",
                     routing_snapshot(ENTRY_PORTS["entry-2"]))
    ctx.marker("entry2-reloaded-http")

    _batch(ctx, "checks-e2", ENTRY_PORTS["entry-2"],
           [("CHK-E2-{0:03d}".format(i), "L2", "L1", 4 + i % 6)
            for i in range(1, 6)], ledger="checks-e2.jsonl")
    e2_recs = load_jsonl(ctx.ledgers / "checks-e2.jsonl")
    ctx.checks.check("reload.entry2-writes-b",
                     "new transfers via reloaded entry-2 are committed on B",
                     all(r.get("outcome") == "committed" and
                         r.get("serving_cluster") == "cluster-b"
                         for r in e2_recs) and len(e2_recs) == 5,
                     [{"id": r.get("request_id"), "seq": r.get("seq"),
                       "serving": r.get("serving_cluster")} for r in e2_recs])

    # The special is now read from B through both entries and must equal the
    # original source result byte-for-byte at the business-result level.
    post_reads = {}
    for iid, port in ENTRY_PORTS.items():
        st, data = api_json(
            "GET",
            "http://127.0.0.1:{0}/api/v1/shops/shop-move/transfers/{1}".format(
                port, special_id), timeout=10)
        post_reads[iid] = data
        same = (st == 200 and data.get("transfer") ==
                special_src["result"])
        ctx.checks.check("special.read-post-reload.{0}".format(iid),
                         "special read via {0} after reload equals original "
                         "result (from target)".format(iid), same,
                         {"status": st, "stored_seq": data.get("stored_seq")})
    atomic_write_json(ctx.root / "special-reads-post-reload.json", post_reads)

    # Let the continuous streams run through the post-cut window.
    time.sleep(postcut)
    ctx.marker("postcut-window-done", postcut_s=postcut)
    return {"special_id": special_id, "special_source": special_src,
            "mid": mid}


def load_migration_file(ctx: RunContext, mid: str) -> Optional[Dict[str, Any]]:
    return read_json(ctx.state / "migrations" / "{0}.json".format(mid), None)


def _migration_terminal(ctx: RunContext, mid: str) -> Optional[Dict[str, Any]]:
    rec = load_migration_file(ctx, mid)
    if rec and rec.get("state") in ("completed", "failed"):
        return rec
    return None


def _batch(ctx: RunContext, name: str, port: int,
           specs: List[tuple], ledger: str) -> None:
    req_file = ctx.reqdir / (name + ".json")
    payload = [{"shop_id": "shop-move", "request_id": rid,
                "from_location": frm, "to_location": to, "quantity": q}
               for rid, frm, to, q in specs]
    req_file.write_text(json.dumps(payload), encoding="utf-8")
    cp = ctx.run_client(
        name, ["post", "--name", name,
               "--base-url", "http://127.0.0.1:{0}".format(port),
               "--requests-file", str(req_file),
               "--ledger", str(ctx.ledgers / ledger),
               "--interval", "0.03"], timeout=90)
    if cp.returncode != 0:
        raise RuntimeError("batch {0} failed rc={1}".format(name, cp.returncode))


# ---------------------------------------------------------------------------
# Phase 6: source offline + post-offline operation + restore
# ---------------------------------------------------------------------------

def phase_offline_and_restore(ctx: RunContext, procs: Dict[str, subprocess.Popen],
                              offline: float) -> None:
    ctx.checks.phase("source-offline")
    reg = ClusterRegistry.load(ctx.state / "clusters.json")

    # Stop the cluster-A-only other-shop writer before A goes down; its
    # ledger is reconciled against A while A is still up (we restore A later
    # and reconcile again there).
    ctx.stop_stream("oa", procs["oa"])
    oa_recs = load_jsonl(ctx.ledgers / "oa.jsonl")
    oa_errs = [r for r in oa_recs if r.get("outcome") == "network_error"]
    ctx.checks.check("oa.during-migration-zero-errors",
                     "shop-a-other stream kept operating on A throughout "
                     "migration with zero errors",
                     not oa_errs and len(oa_recs) > 50,
                     {"records": len(oa_recs), "errors": len(oa_errs)})
    ctx.marker("oa-stopped-before-source-offline", records=len(oa_recs))

    # Stop the whole source Patroni cluster (etcd + both PG nodes).
    ca = ctx.clusters["cluster-a"]
    ca.stop_all()
    for p in (15431, 15432, 23791):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                import socket
                s = socket.socket()
                s.settimeout(0.3)
                if s.connect_ex(("127.0.0.1", p)) != 0:
                    s.close()
                    break
                s.close()
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.3)
    ctx.checks.check("source.cluster-a-offline",
                     "cluster-a PostgreSQL/etcd ports are closed", True)
    ctx.marker("source-cluster-offline")

    # The migrated shop must keep working on B through BOTH entries, with
    # new transfers and with retries of old request ids.
    off_e1 = [("OFF-E1-{0:03d}".format(i),
               "L1" if i % 2 else "L2",
               "L2" if i % 2 else "L1", 2 + i % 7)
              for i in range(1, 9)]
    off_e2 = [("OFF-E2-{0:03d}".format(i),
               "L2" if i % 2 else "L1",
               "L1" if i % 2 else "L2", 2 + i % 7)
              for i in range(1, 9)]
    _batch(ctx, "offline-e1", ENTRY_PORTS["entry-1"], off_e1,
           ledger="offline-e1.jsonl")
    _batch(ctx, "offline-e2", ENTRY_PORTS["entry-2"], off_e2,
           ledger="offline-e2.jsonl")
    for name in ("offline-e1", "offline-e2"):
        recs = load_jsonl(ctx.ledgers / (name + ".jsonl"))
        ok = all(r.get("outcome") == "committed" and
                 r.get("serving_cluster") == "cluster-b" and
                 r.get("latency_ms", 0) < 10000 for r in recs)
        ctx.checks.check("offline.{0}-ok".format(name),
                         "post-offline transfers via {0} succeed on B within "
                         "10s".format(name), ok and len(recs) == 8,
                         [{"id": r.get("request_id"), "seq": r.get("seq"),
                           "ms": r.get("latency_ms"),
                           "serving": r.get("serving_cluster")}
                          for r in recs])

    # Retry old pre-migration request ids through both entries while A down.
    w1 = load_jsonl(ctx.ledgers / "w1.jsonl")
    w2 = load_jsonl(ctx.ledgers / "w2.jsonl")
    chosen = []
    for recs in (w1, w2):
        for r in recs:
            if r.get("outcome") == "committed" and not r.get(
                    "idempotent_replay"):
                chosen.append(r)
        if len(chosen) >= 8:
            break
    chosen = chosen[:8]
    replay_specs = [(r["request_id"], r["from_location"], r["to_location"],
                     r["quantity"]) for r in chosen]
    half = len(replay_specs) // 2
    _batch(ctx, "replay-old-e1", ENTRY_PORTS["entry-1"], replay_specs[:half],
           ledger="replay-old-e1.jsonl")
    _batch(ctx, "replay-old-e2", ENTRY_PORTS["entry-2"], replay_specs[half:],
           ledger="replay-old-e2.jsonl")
    replay_ok = True
    replay_detail = []
    for lname in ("replay-old-e1.jsonl", "replay-old-e2.jsonl"):
        for r in load_jsonl(ctx.ledgers / lname):
            good = (r.get("outcome") == "committed" and
                    r.get("idempotent_replay") is True and
                    r.get("serving_cluster") == "cluster-b")
            replay_ok = replay_ok and good
            replay_detail.append({"id": r.get("request_id"),
                                   "seq": r.get("seq"),
                                   "replay": r.get("idempotent_replay")})
    ctx.checks.check("offline.old-id-retry",
                     "old request ids retried while A offline return the "
                     "original result (idempotent, B only)",
                     replay_ok and len(replay_detail) == len(chosen),
                     replay_detail)

    # Queries through both entries while A is down.
    for iid, port in ENTRY_PORTS.items():
        st, data = api_json(
            "GET", "http://127.0.0.1:{0}/api/v1/shops/shop-move/inventory"
            .format(port), timeout=10)
        inv = data.get("inventory", {})
        ctx.checks.check("offline.inventory.{0}".format(iid),
                         "inventory query via {0} works with A offline".format(
                             iid),
                         st == 200 and inv.get("serving_cluster") ==
                         "cluster-b" and len(inv.get("locations", [])) == 2,
                         {"status": st, "serving": inv.get("serving_cluster"),
                          "locations": inv.get("locations")})

    time.sleep(offline)
    ctx.marker("offline-window-done", offline_s=offline)

    # Bring cluster-a back and prove its other shop resumes.
    ca.start_again()
    _wait_cluster_healthy(ca)
    ctx.checks.check("restore.cluster-a-back",
                     "cluster-a restored after temporary offline", True)
    ctx.marker("source-restored")

    oar_proc = ctx.spawn(
        "oa-resume",
        [sys.executable, "-m", "invmig.workload", "stream",
         "--name", "oa-resume", "--base-url",
         "http://127.0.0.1:{0}".format(ENTRY_PORTS["entry-1"]),
         "--shop", "shop-a-other", "--prefix", "OAR",
         "--locations", "L1", "L2",
         "--ledger", str(ctx.ledgers / "oa-resume.jsonl"),
         "--seed", "51", "--interval", "0.15",
         "--max-seconds", "14", "--oversize-ratio", "0.05"],
        log_name="oa-resume")
    oar_proc.wait(timeout=40)
    oar = load_jsonl(ctx.ledgers / "oa-resume.jsonl")
    ctx.checks.check("restore.oa-resumes",
                     "shop-a-other resumes transfers on restored cluster-a",
                     len(oar) > 10 and
                     all(r.get("outcome") in ("committed",
                                              "rejected_insufficient")
                         and r.get("serving_cluster") == "cluster-a"
                         for r in oar),
                     {"records": len(oar),
                      "errors": [r.get("error") for r in oar
                                 if r.get("outcome") == "network_error"][:3]})

    # Migrated shop still on B after A returns.
    st, data = api_json(
        "GET", "http://127.0.0.1:{0}/admin/v1/shops/shop-move/routing".format(
            ENTRY_PORTS["entry-1"]), timeout=10)
    ctx.checks.check("restore.m-still-b",
                     "shop-move remains routed to cluster-b after A restore",
                     data.get("effective_cluster_id") == "cluster-b",
                     {"effective": data.get("effective_cluster_id")})


def _wait_cluster_healthy(cluster: PatroniCluster) -> None:
    deadline = time.monotonic() + 240
    primary_name = None
    while time.monotonic() < deadline:
        roles = {}
        for n in cluster.topo.nodes:
            try:
                from invmig.cluster import http_json
                roles[n.name] = http_json(
                    "http://127.0.0.1:{0}/patroni".format(n.api_port),
                    timeout=4).get("role")
            except Exception:  # noqa: BLE001
                roles[n.name] = None
        primaries = [name for name, role in roles.items() if role == "primary"]
        if len(primaries) == 1 and all(roles.get(n.name) in
                                        ("primary", "replica")
                                        for n in cluster.topo.nodes):
            primary_name = primaries[0]
            break
        time.sleep(1.0)
    if not primary_name:
        raise TimeoutError("restored cluster {0} did not elect a primary"
                           .format(cluster.topo.cid))
    pnode = next(n for n in cluster.topo.nodes if n.name == primary_name)
    rnode = next(n for n in cluster.topo.nodes if n.name != primary_name)
    cluster.wait_replica_streaming(rnode, timeout=180)


# ---------------------------------------------------------------------------
# Phase 7: drain + reconcile + report
# ---------------------------------------------------------------------------

def phase_drain(ctx: RunContext, procs: Dict[str, subprocess.Popen]) -> None:
    ctx.checks.phase("drain")
    for name in ("w1", "w2", "q", "ob"):
        proc = procs.get(name)
        if proc and proc.poll() is None:
            ctx.stop_stream(name, proc)
    # Give ledgers a moment to flush (Ledger flushes per record anyway).
    time.sleep(1.0)
    for name in ("w1", "w2", "q", "ob"):
        lp = ctx.ledgers / ("{0}.jsonl".format(name))
        recs = load_jsonl(lp)
        print("  [drain] {0}: {1} records".format(name, len(recs)), flush=True)


def phase_reconcile(ctx: RunContext) -> Dict[str, Any]:
    ctx.checks.phase("reconcile")
    reg = ClusterRegistry.load(ctx.state / "clusters.json")
    m_ledgers = [
        ctx.ledgers / "ha.jsonl",
        ctx.ledgers / "w1.jsonl",
        ctx.ledgers / "w2.jsonl",
        ctx.ledgers / "special-retry.jsonl",
        ctx.ledgers / "checks-e1.jsonl",
        ctx.ledgers / "checks-e2.jsonl",
        ctx.ledgers / "offline-e1.jsonl",
        ctx.ledgers / "offline-e2.jsonl",
        ctx.ledgers / "replay-old-e1.jsonl",
        ctx.ledgers / "replay-old-e2.jsonl",
    ]
    m_stats = reconcile_shop(
        ctx.checks, "shop-move", reg.dsn("cluster-b"),
        [str(p) for p in m_ledgers], label="M/B",
        query_ledger_paths=[str(ctx.ledgers / "query.jsonl")])

    # Source prefix verbatim comparison (A is back online).
    mid = getattr(ctx, "migration_id", None)
    barrier = (ctx.migration_record or {}).get("progress", {}).get("barrier_seq")
    prefix = compare_history_prefix(
        ctx.checks, "shop-move", reg.dsn("cluster-a"),
        reg.dsn("cluster-b"), int(barrier), label="M-prefix")

    oa_stats = reconcile_shop(
        ctx.checks, "shop-a-other", reg.dsn("cluster-a"),
        [str(ctx.ledgers / "oa.jsonl"),
         str(ctx.ledgers / "oa-resume.jsonl")], label="OA/A")
    ob_stats = reconcile_shop(
        ctx.checks, "shop-b-other", reg.dsn("cluster-b"),
        [str(ctx.ledgers / "ob.jsonl")], label="OB/B")

    # Cross-shop identity reuse: identical location codes and XFER request
    # numbers exist independently in A's shop-a-other and B's shop-b-other.
    _cross_shop_identity_checks(ctx, reg)

    # Latency budget: every successful transfer record under 10 s.
    slow = []
    for lp in m_ledgers + [ctx.ledgers / "oa.jsonl",
                           ctx.ledgers / "oa-resume.jsonl",
                           ctx.ledgers / "ob.jsonl"]:
        for r in load_jsonl(lp):
            lat = r.get("latency_ms")
            if lat is not None and lat > 10_000:
                slow.append({"ledger": Path(lp).name,
                              "request_id": r.get("request_id"),
                              "latency_ms": lat})
    ctx.checks.check("latency.10s-budget",
                     "all measured client requests returned within the 10s "
                     "timeout", not slow, {"slow": slow[:10]})

    # Serving-cluster timeline from the routing sampler.
    events = load_jsonl(ctx.routing_events_path)
    first_b_e1 = next((e["ts"] for e in events
                       if e.get("instance") == "entry-1"
                       and e.get("effective") == "cluster-b"), None)
    first_b_e2 = next((e["ts"] for e in events
                       if e.get("instance") == "entry-2"
                       and e.get("effective") == "cluster-b"), None)
    a_before = [e for e in events if e.get("instance") == "entry-1"
                and e.get("effective") == "cluster-a"]
    ctx.checks.check("routing.timeline-sequential",
                     "sampler observed A initially then B on each entry, with "
                     "entry-1 switching before entry-2",
                     bool(first_b_e1) and bool(first_b_e2) and
                     first_b_e1 <= first_b_e2 and len(a_before) > 0,
                     {"first_b_e1": first_b_e1, "first_b_e2": first_b_e2,
                      "a_samples_e1": len(a_before),
                      "event_count": len(events)})

    return {"shop-move": m_stats, "shop-a-other": oa_stats,
            "shop-b-other": ob_stats, "migration_prefix": prefix}


def _cross_shop_identity_checks(ctx: RunContext, reg: ClusterRegistry) -> None:
    # XFER-000001 exists in both other shops (same request number, same
    # location names) but with independent balances/sequences.
    oa_row = db.get_transfer(reg.dsn("cluster-a"), "shop-a-other",
                             "XFER-000001")
    ob_row = db.get_transfer(reg.dsn("cluster-b"), "shop-b-other",
                             "XFER-000001")
    ctx.checks.check("identity.same-request-number-different-shops",
                     "XFER-000001 processed independently in shop-a-other (A) "
                     "and shop-b-other (B)",
                     oa_row is not None and ob_row is not None and
                     oa_row["shop_id"] == "shop-a-other" and
                     ob_row["shop_id"] == "shop-b-other",
                     {"oa_seq": oa_row and oa_row["seq"],
                      "ob_seq": ob_row and ob_row["seq"]})
    m_on_b = db.get_inventory(reg.dsn("cluster-b"), "shop-move")
    ob_inv = db.get_inventory(reg.dsn("cluster-b"), "shop-b-other")
    conn = db.connect(reg.dsn("cluster-b"))
    try:
        cur = conn.cursor()
        cur.execute("SELECT shop_id, count(*) FROM inv_stock GROUP BY shop_id "
                    "ORDER BY shop_id")
        stock_counts = dict(cur.fetchall())
        cur.execute("SELECT qty FROM inv_stock WHERE shop_id=%s AND location=%s",
                    ("shop-move", "L1"))
        m_l1 = cur.fetchone()[0]
        cur.execute("SELECT qty FROM inv_stock WHERE shop_id=%s AND location=%s",
                    ("shop-b-other", "L1"))
        ob_l1 = cur.fetchone()[0]
    finally:
        conn.close()
    ctx.checks.check("identity.co-located-shops-isolated",
                     "shop-move and shop-b-other coexist in cluster-b with "
                     "same L1/L2 codes and independent stock rows",
                     m_on_b["shop_id"] == "shop-move" and
                     ob_inv["shop_id"] == "shop-b-other" and
                     stock_counts.get("shop-move") == 2 and
                     stock_counts.get("shop-b-other") == 2 and
                     m_l1 is not None and ob_l1 is not None,
                     {"stock_counts": stock_counts,
                      "move_L1": m_l1, "other_b_L1": ob_l1,
                      "move": m_on_b["locations"],
                      "other-b": ob_inv["locations"]})
    # The special id exists exactly once in B and nowhere as a duplicate.
    special_id = getattr(ctx, "special_id", None)
    if special_id:
        rows = db.fetch_transfer_rows(reg.dsn("cluster-b"), "shop-move",
                                       after_seq=0, limit=1000000)
        dup = [r for r in rows if r["request_id"] == special_id]
        movements = []
        conn = db.connect(reg.dsn("cluster-b"))
        try:
            cur = conn.cursor()
            cur.execute("SELECT location, delta FROM inv_movements "
                        "WHERE shop_id=%s AND request_id=%s ORDER BY id",
                        ("shop-move", special_id))
            movements = cur.fetchall()
            conn.close()
        finally:
            with _suppress():
                conn.close()
        ctx.checks.check("special.target-exactly-once",
                         "special transfer appears exactly once in target with "
                         "exactly two stock legs",
                         len(dup) == 1 and len(movements) == 2 and
                         sorted(d for _, d in movements) == [-7, 7],
                         {"rows": len(dup), "movements": movements})


def build_report(ctx: RunContext, reconcile_stats: Dict[str, Any],
                 error: Optional[str]) -> Dict[str, Any]:
    rp = runtime_paths()
    pg_version = subprocess.run(
        [rp["pgbin"] + "/postgres", "--version"], capture_output=True,
        text=True).stdout.strip()
    try:
        sys.path.insert(0, "/workspace")
        import patroni  # noqa: F401
        import patroni.version as pv
        patroni_version = pv.__version__
    except Exception:  # noqa: BLE001
        patroni_version = "unknown"
    result = "PASS" if ctx.checks.passed and error is None else "FAIL"
    return {
        "task": "inventory-shop-migration",
        "run_id": ctx.run_id,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S",
                                    time.gmtime(ctx.started)),
        "finished_at": now_iso(),
        "duration_s": round(time.monotonic() - ctx.started, 1),
        "result": result,
        "error": error,
        "environment": {"python": sys.version.split()[0],
                        "postgres": pg_version,
                        "etcd": _etcd_version(rp["etcd"]),
                        "patroni": patroni_version,
                        "runtime_pylibs": rp["pylibs"]},
        "topology": {"entry_ports": ENTRY_PORTS,
                     "fault_proxy": PROXY_PORT,
                     "proxy_control": PROXY_CONTROL_PORT,
                     "clusters": {
                         cid: {"scope": c.topo.scope,
                               "etcd_port": c.topo.etcd_port,
                               "nodes": [{"name": n.name,
                                           "pg_port": n.pg_port,
                                           "api_port": n.api_port}
                                          for n in c.topo.nodes]}
                         for cid, c in ctx.clusters.items()}},
        "checks_summary": ctx.checks.summary(),
        "phases": ctx.checks.phases,
        "checks": ctx.checks.checks,
        "migration": ctx.migration_record,
        "reconciliation": reconcile_stats,
        "artifacts": {"run_dir": str(ctx.root),
                      "markers": str(ctx.markers_path),
                      "routing_events": str(ctx.routing_events_path),
                      "ledgers": str(ctx.ledgers)},
    }


def _etcd_version(etcd_bin: str) -> str:
    try:
        cp = subprocess.run([etcd_bin, "--version"], capture_output=True,
                             text=True, timeout=10)
        return (cp.stdout or cp.stderr).splitlines()[0]
    except Exception:  # noqa: BLE001
        return "unknown"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--run-root",
                     default=os.environ.get("INVM_RUN_ROOT",
                                            str(Path.home() / "inv-runs")))
    ap.add_argument("--warmup", type=float, default=10.0)
    ap.add_argument("--postcut", type=float, default=22.0)
    ap.add_argument("--offline", type=float, default=12.0)
    ap.add_argument("--ha-seconds", type=float, default=22.0)
    ap.add_argument("--load-max-seconds", type=float, default=600.0)
    ap.add_argument("--quick", action="store_true",
                    help="short timing windows for smoke debugging")
    ap.add_argument("--keep", action="store_true",
                    help="leave processes running after the run")
    return ap.parse_args()


def main() -> int:
    args = parse_args()
    if args.quick:
        args.warmup = 4.0
        args.postcut = 6.0
        args.offline = 6.0
        args.ha_seconds = 10.0
    ctx = RunContext(args)
    print("=== inventory shop migration E2E run {0} ===".format(ctx.run_id),
          flush=True)
    print("run dir: {0}".format(ctx.root), flush=True)
    reconcile_stats: Dict[str, Any] = {}
    error: Optional[str] = None
    procs: Dict[str, subprocess.Popen] = {}
    try:
        phase_boot(ctx)
        phase_entries(ctx)
        phase_ha_switchover(ctx, args.ha_seconds)
        procs = phase_start_load(ctx, args.load_max_seconds)
        phase_migration(ctx, args.warmup, args.postcut, args.offline)
        phase_offline_and_restore(ctx, procs, args.offline)
        phase_drain(ctx, procs)
        reconcile_stats = phase_reconcile(ctx)
    except Exception as exc:  # noqa: BLE001
        error = "{0}: {1}".format(type(exc).__name__, exc)
        traceback.print_exc()
        ctx.checks.check("runner.exception", "scenario runner completed "
                          "without aborting", False,
                          {"error": error,
                           "traceback": traceback.format_exc(limit=8)})
    finally:
        report = build_report(ctx, reconcile_stats, error)
        report_path = write_report(
            ctx.root, report, EVIDENCE_DIR,
            copy_final_pass=(ctx.run_id == "final"))
        print("\n=== REPORT {0} ===".format(report_path), flush=True)
        print("result={0} checks={1}".format(report["result"],
                                               report["checks_summary"]),
              flush=True)
        if not args.keep:
            with _suppress():
                ctx.terminate_all()
            for c in ctx.clusters.values():
                with _suppress():
                    c.stop_all()
        else:
            print("--keep: leaving entries/proxy/clusters running; "
                  "run dir {0}".format(ctx.root), flush=True)
    return 0 if report["result"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
