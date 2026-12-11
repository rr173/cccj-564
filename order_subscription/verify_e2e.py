#!/usr/bin/env python3
"""End-to-end verification for the Patroni order-change subscription handover.

Runs (process-isolated, real PostgreSQL 16 + Patroni 4.1 + etcd):
  * TWO independent Patroni clusters (cluster-a, cluster-b), each with an
    etcd DCS, a PG16 primary and a streaming PG16 replica;
  * the order-subscription API service (stable read entry + decode pumps);
  * a continuous order writer on each primary (normal SQL txns, multi-row
    transactions, occasional rolled-back txns);
  * an online reader and an early-disconnected lagging reader with durable
    cursors, plus a latency/reload load window around the handover;
  * a decode-path TCP proxy used to sever the primary decode path after cutover.

Verifies every requirement from the task statement and writes a structured
report to <run-dir>/report.json and evidence/latest-report.json.

Usage:
  python3 verify_e2e.py [--run-root DIR] [--keep] [--quick]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from decimal import Decimal

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
for p in ("/home/node/os-pylibs",):
    if os.path.isdir(p) and p not in sys.path:
        sys.path.insert(0, p)

import psycopg2  # noqa: E402
from osub.cluster import Cluster, ClusterPlan, NodeSpec, env_for_subprocess  # noqa: E402

EVIDENCE_DIR = HERE / "evidence"

# ---- fixed local port plan -------------------------------------------------
API_PORT = int(os.environ.get("OSUB_API_PORT", "18080"))
API_BASE = os.environ.get("OSUB_API_BASE", "http://127.0.0.1:{0}".format(API_PORT))

A_ETCD, A_ETCD_PEER = 24001, 24002
A_PG_P, A_PG_R = 15431, 15432
A_API_P, A_API_R = 18181, 18182
PROXY_DATA, PROXY_CTL = 15491, 18201

B_ETCD, B_ETCD_PEER = 24101, 24102
B_PG_P, B_PG_R = 15441, 15442
B_API_P, B_API_R = 18191, 18192

DB_NAME = "orders"
TABLE = "orders"

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS orders (
    id bigint PRIMARY KEY,
    order_no text NOT NULL UNIQUE,
    customer_id bigint NOT NULL,
    amount numeric(12,2) NOT NULL,
    item_count int NOT NULL DEFAULT 1,
    note text,
    payload jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION orders_append_only_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'orders table is append-only: % forbidden', TG_OP;
END;
$$;
DROP TRIGGER IF EXISTS trg_orders_append_only_row ON orders;
CREATE TRIGGER trg_orders_append_only_row
    BEFORE UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_append_only_guard();
DROP TRIGGER IF EXISTS trg_orders_append_only_stmt ON orders;
CREATE TRIGGER trg_orders_append_only_stmt
    BEFORE TRUNCATE ON orders
    FOR EACH STATEMENT EXECUTE FUNCTION orders_append_only_guard();
"""


# ---- reporting -------------------------------------------------------------
class Report:
    def __init__(self, run_id: str, run_dir: Path):
        self.run_id = run_id
        self.run_dir = run_dir
        self.started = datetime.now(timezone.utc).isoformat()
        self.phases: list[dict] = []
        self.checks: list[dict] = []
        self.fatal: str | None = None

    def phase(self, name: str, fn):
        t0 = time.monotonic()
        rec = {"name": name, "started_at": datetime.now(timezone.utc).isoformat()}
        try:
            detail = fn() or {}
            rec.update(status="passed", elapsed=round(time.monotonic() - t0, 2),
                       detail=detail if isinstance(detail, dict) else {"result": str(detail)})
            self.phases.append(rec)
            print("PHASE PASS {0} ({1}s)".format(name, rec["elapsed"]), flush=True)
            return detail
        except Exception as exc:  # noqa: BLE001
            rec.update(status="failed", elapsed=round(time.monotonic() - t0, 2),
                       error="{0}: {1}".format(type(exc).__name__, exc),
                       traceback=traceback.format_exc())
            self.phases.append(rec)
            print("PHASE FAIL {0}: {1}".format(name, exc), flush=True)
            raise

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        rec = {"name": name, "ok": bool(ok),
               "detail": detail if isinstance(detail, (dict, list, str, int, float, type(None))) else str(detail),
               "at": datetime.now(timezone.utc).isoformat()}
        self.checks.append(rec)
        print("CHECK {0} {1} {2}".format("PASS" if ok else "FAIL", name,
                                          json.dumps(detail, ensure_ascii=False, default=str)[:400] if detail is not None else ""),
              flush=True)
        return bool(ok)

    def write(self, extra: dict | None = None) -> Path:
        passed = sum(1 for c in self.checks if c["ok"])
        failed = len(self.checks) - passed
        doc = {"run_id": self.run_id, "run_dir": str(self.run_dir),
               "started_at": self.started,
               "finished_at": datetime.now(timezone.utc).isoformat(),
               "summary": {"checks_total": len(self.checks), "checks_passed": passed,
                           "checks_failed": failed,
                           "phases_failed": sum(1 for p in self.phases if p["status"] == "failed")},
               "phases": self.phases, "checks": self.checks}
        if extra:
            doc.update(extra)
        path = self.run_dir / "report.json"
        path.write_text(json.dumps(doc, ensure_ascii=False, indent=2, default=str),
                        encoding="utf-8")
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, EVIDENCE_DIR / "latest-report.json")
        shutil.copy2(path, EVIDENCE_DIR / "report-{0}.json".format(self.run_id))
        return path


# ---- http helpers ----------------------------------------------------------
class ApiError(Exception):
    def __init__(self, status: int, body: dict):
        self.status = status
        self.body = body
        super().__init__("HTTP {0}: {1}".format(status, json.dumps(body, ensure_ascii=False)[:500]))


def api_call(method: str, path: str, body: dict | None = None,
             base: str = API_BASE, timeout: float = 10.0) -> dict:
    url = base.rstrip("/") + path
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw or "{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            payload = json.loads(raw)
        except Exception:  # noqa: BLE001
            payload = {"error": {"code": "HTTP_{0}".format(exc.code), "message": raw[:500]}}
        raise ApiError(exc.code, payload) from exc


def wait_http_ok(url: str, timeout: float = 40.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                if r.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.4)
    raise TimeoutError("service not ready {0}: {1}".format(url, last))


def wait_status(sub_id: str, wanted: set[str], timeout: float = 90.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        st = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_id))
        last = st
        if st.get("handover_state") in wanted:
            return st
        time.sleep(0.25)
    raise TimeoutError("status {0} did not reach {1}; last={2}".format(
        sub_id, wanted, json.dumps(last, default=str)[:800]))


# ---- process helpers -------------------------------------------------------
class Proc:
    def __init__(self, name: str, args: list[str], log_path: Path,
                 cwd: Path | None = None, env: dict | None = None):
        self.name = name
        self.log_f = open(log_path, "wb")
        self.proc = subprocess.Popen(
            args, stdout=self.log_f, stderr=subprocess.STDOUT,
            cwd=str(cwd) if cwd else None, env=env or env_for_subprocess())

    def alive(self) -> bool:
        return self.proc.poll() is None

    def wait_exit(self, timeout: float = 90.0) -> int | None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            rc = self.proc.poll()
            if rc is not None:
                self.log_f.close()
                return rc
            time.sleep(0.2)
        return None

    def stop(self, timeout: float = 25.0) -> int | None:
        if self.proc.poll() is not None:
            self.log_f.close()
            return self.proc.returncode
        self.proc.send_signal(signal.SIGTERM)
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            rc = self.proc.wait(timeout=10)
        self.log_f.close()
        return rc


def py_script(name: str) -> str:
    return str(HERE / "osub" / name)


def count_jsonl(path: Path) -> int:
    if not path.exists():
        return 0
    n = 0
    with open(path, "rb") as f:
        for line in f:
            if line.strip():
                n += 1
    return n


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def wait_ledger_count(path: Path, n: int, timeout: float = 60.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        c = count_jsonl(path)
        if c >= n:
            return c
        time.sleep(0.2)
    raise TimeoutError("ledger {0} did not reach {1} (now {2})".format(
        path, n, count_jsonl(path)))


def wait_reader_drained(ledger: Path, expected: int, timeout: float = 60.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if count_jsonl(ledger) >= expected:
            return count_jsonl(ledger)
        time.sleep(0.25)
    raise TimeoutError("reader ledger {0} stuck at {1}/{2}".format(
        ledger, count_jsonl(ledger), expected))


def wait_store_seq(sub_id: str, expected_seq: int, timeout: float = 120.0) -> int:
    """Poll the subscription status until its durable store reached expected_seq."""
    deadline = time.monotonic() + timeout
    last = -1
    while time.monotonic() < deadline:
        try:
            st = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_id), timeout=10)
            last = int(st.get("max_seq", 0))
            if last >= expected_seq:
                return last
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    raise TimeoutError("subscription {0} store seq stuck at {1}/{2}".format(
        sub_id, last, expected_seq))


def tcp_closed(port: int, host: str = "127.0.0.1", timeout: float = 2.0) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, port)) != 0


def proxy_control(port: int, action: str, method: str = "POST") -> dict:
    return api_call(method, "/control/{0}".format(action),
                    base="http://127.0.0.1:{0}".format(port), timeout=5)


# ---- schema / direct SQL helpers ------------------------------------------
def setup_schema(cluster: Cluster) -> None:
    cluster.create_database(DB_NAME)
    conn = cluster.connect(cluster.plan.primary, DB_NAME)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute(SCHEMA_DDL)
    finally:
        conn.close()


def one_shot_orders(cluster: Cluster, ids: list[int], run_tag: str) -> None:
    conn = cluster.connect(cluster.plan.primary, DB_NAME)
    try:
        cur = conn.cursor()
        values = ",".join("(%s,%s,%s,%s,%s,%s,%s::jsonb)" for _ in ids)
        params: list = []
        for i, oid in enumerate(ids):
            params.extend([oid, "O-{0:06d}".format(oid), 700 + i,
                           Decimal("123.45"), 2, "tail-{0}".format(run_tag),
                           json.dumps({"tail": run_tag, "id": oid})])
        cur.execute("INSERT INTO orders (id,order_no,customer_id,amount,item_count,note,payload)"
                    " VALUES {0}".format(values), params)
        conn.commit()
    finally:
        conn.close()


def termination_and_drop_primary_slot(cluster: Cluster, slot: str) -> dict:
    rows = cluster.execute(
        cluster.plan.primary,
        "SELECT active_pid FROM pg_replication_slots WHERE slot_name=%s",
        dbname=DB_NAME, params=(slot,), fetch=True)
    killed = []
    for (pid,) in rows:
        if pid:
            cluster.execute(cluster.plan.primary,
                            "SELECT pg_terminate_backend(%s)", dbname=DB_NAME,
                            params=(pid,), fetch=True)
            killed.append(pid)
    # Any residual osub decoder/control backends on the primary.
    extra = cluster.execute(
        cluster.plan.primary,
        "SELECT pid, application_name FROM pg_stat_activity "
        "WHERE application_name LIKE 'osub-%%' AND pid <> pg_backend_pid()",
        dbname=DB_NAME, fetch=True)
    for pid, app in extra:
        cluster.execute(cluster.plan.primary,
                         "SELECT pg_terminate_backend(%s)", dbname=DB_NAME,
                         params=(pid,), fetch=True)
    # Slot may still be active momentarily; retry drop.
    dropped = False
    for _ in range(10):
        try:
            cluster.execute(cluster.plan.primary,
                            "SELECT pg_drop_replication_slot(%s)", dbname=DB_NAME,
                            params=(slot,), fetch=True)
            dropped = True
            break
        except psycopg2.Error as exc:
            if "active" in str(exc).lower():
                time.sleep(0.5)
            else:
                raise
    residual = cluster.execute(
        cluster.plan.primary,
        "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'osub-%%'",
        dbname=DB_NAME, fetch=True)[0][0]
    return {"slot": slot, "killed_pids": killed, "extra_terminated": [list(r) for r in extra],
            "slot_dropped": dropped, "residual_osub_backends": residual}


# ---- reconciliation --------------------------------------------------------
def expected_commits(ledger_a: Path) -> list[dict]:
    return [r for r in read_jsonl(ledger_a) if r.get("kind") == "commit"]


def compare_reader_to_writer(report: Report, check_prefix: str,
                             reader_ledgers: list[Path], commits: list[dict],
                             expect_seq_start: int = 1,
                             expect_seq_end: int | None = None) -> dict:
    """Concatenate reader ledger segments and compare to writer commit groups."""
    got: list[dict] = []
    for p in reader_ledgers:
        got.extend(read_jsonl(p))
    got.sort(key=lambda r: r["seq"])
    end = expect_seq_end if expect_seq_end is not None else len(commits)
    expected = commits[expect_seq_start - 1:end]
    detail: dict = {"reader_txns": len(got), "expected_txns": len(expected)}
    ok = True
    seqs = [r["seq"] for r in got]
    want_seqs = list(range(expect_seq_start, expect_seq_start + len(expected)))
    detail["seq_match"] = seqs == want_seqs
    ok &= detail["seq_match"]
    groups_ok = [tuple(r["order_ids"]) for r in got] == \
                [tuple(c["order_ids"]) for c in expected]
    detail["grouping_match"] = groups_ok
    ok &= groups_ok
    # Field-level comparison of every order row.
    exp_by_id: dict[int, dict] = {}
    for c in expected:
        for o in c["orders"]:
            exp_by_id[o["id"]] = o
    field_mismatches = []
    for r in got:
        for o in r["orders"]:
            e = exp_by_id.get(o["id"])
            if e is None:
                field_mismatches.append({"id": o["id"], "problem": "unexpected order"})
                continue
            for key in ("order_no", "customer_id", "item_count"):
                if o.get(key) != e[key]:
                    field_mismatches.append({"id": o["id"], "key": key,
                                             "got": o.get(key), "exp": e[key]})
            if f"{float(o['amount']):.2f}" != str(Decimal(e["amount"]).quantize(Decimal("0.01"))):
                field_mismatches.append({"id": o["id"], "key": "amount",
                                         "got": o.get("amount"), "exp": e["amount"]})
            if o.get("payload") != e["payload"]:
                field_mismatches.append({"id": o["id"], "key": "payload",
                                         "got": o.get("payload"), "exp": e["payload"]})
    detail["field_mismatches"] = field_mismatches[:10]
    ok &= not field_mismatches
    # Same-transaction grouping: each reader tx must carry exactly its writer rows.
    report.check(check_prefix + "-sequence-and-grouping", ok, detail)
    return detail


# ---- main scenario ---------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-root", default=os.environ.get("OS_RUN_ROOT", "/home/node/os-runs"))
    ap.add_argument("--run-id", default=datetime.now().strftime("%Y%m%d-%H%M%S") + "-" +
                    os.urandom(3).hex())
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--quick", action="store_true", help="shorter writer windows")
    args = ap.parse_args()

    run_dir = Path(args.run_root) / ("run-" + args.run_id)
    for sub in ("logs", "ledgers", "cursors", "data"):
        (run_dir / sub).mkdir(parents=True, exist_ok=True)
    report = Report(args.run_id, run_dir)
    print("RUN {0} dir={1}".format(args.run_id, run_dir), flush=True)

    clusters: list[Cluster] = []
    procs: list[Proc] = []
    threads: list[threading.Thread] = []
    cleanup_done = threading.Event()

    def cleanup():
        if cleanup_done.is_set():
            return
        cleanup_done.set()
        for p in reversed(procs):
            with _suppress():
                p.stop(timeout=8)
        for c in reversed(clusters):
            with _suppress():
                c.stop()
        print("CLEANUP done", flush=True)

    import atexit
    atexit.register(cleanup)

    try:
        # ---- 1. boot cluster A -------------------------------------------
        def boot_a():
            plan = ClusterPlan("cluster-a", "osub-a", run_dir / "clusters",
                               A_ETCD, A_ETCD_PEER,
                               NodeSpec("primary", A_PG_P, A_API_P),
                               [NodeSpec("replica", A_PG_R, A_API_R)])
            c = Cluster(plan)
            clusters.append(c)
            c.start_etcd()
            c.start_node(plan.primary)
            c.wait_pg(plan.primary, timeout=240)
            c.wait_role(plan.primary, "primary", timeout=240)
            c.start_node(plan.replicas[0])
            c.wait_pg(plan.replicas[0], timeout=240)
            c.wait_role(plan.replicas[0], "replica", timeout=240)
            c.wait_replica_streaming(plan.replicas[0], timeout=180)
            wal = c.execute(plan.replicas[0], "SHOW wal_level", fetch=True)[0][0]
            report.check("cluster-a-wal-level-logical-on-replica", wal == "logical",
                         {"wal_level": wal})
            setup_schema(c)
            # Patroni topology evidence.
            topo = c.api(plan.primary, "patroni")
            report.check("cluster-a-primary-role", topo.get("role") == "primary",
                         {"role": topo.get("role"), "state": topo.get("state")})
            return {"etcd_port": A_ETCD, "primary_pg": A_PG_P, "replica_pg": A_PG_R,
                    "wal_level_replica": wal}
        report.phase("boot-cluster-a", boot_a)

        # ---- 2. boot cluster B (independent, same names/numbers) ----------
        def boot_b():
            plan = ClusterPlan("cluster-b", "osub-b", run_dir / "clusters",
                               B_ETCD, B_ETCD_PEER,
                               NodeSpec("primary", B_PG_P, B_API_P),
                               [NodeSpec("replica", B_PG_R, B_API_R)])
            c = Cluster(plan)
            clusters.append(c)
            c.start_etcd()
            c.start_node(plan.primary)
            c.wait_pg(plan.primary, timeout=240)
            c.wait_role(plan.primary, "primary", timeout=240)
            c.start_node(plan.replicas[0])
            c.wait_pg(plan.replicas[0], timeout=240)
            c.wait_role(plan.replicas[0], "replica", timeout=240)
            c.wait_replica_streaming(plan.replicas[0], timeout=180)
            setup_schema(c)
            return {"etcd_port": B_ETCD, "primary_pg": B_PG_P, "replica_pg": B_PG_R}
        report.phase("boot-cluster-b", boot_b)
        cluster_a = clusters[0]
        cluster_b = clusters[1]

        # ---- 3. decode-path proxy for A primary --------------------------
        def start_proxy():
            p = Proc("decode-proxy-a",
                     [sys.executable, py_script("proxy.py"),
                      "--listen-host", "127.0.0.1", "--listen-port", str(PROXY_DATA),
                      "--target-host", "127.0.0.1", "--target-port", str(A_PG_P),
                      "--control-port", str(PROXY_CTL),
                      "--log", str(run_dir / "logs" / "proxy-events.jsonl")],
                     run_dir / "logs" / "proxy.log")
            procs.append(p)
            wait_port_local(PROXY_CTL)
            st = proxy_control(PROXY_CTL, "status", method="GET")
            report.check("decode-proxy-up", st.get("open") is True, st)
            return st
        report.phase("start-decode-proxy", start_proxy)

        # ---- 4. subscription API service ----------------------------------
        def start_api():
            p = Proc("subscription-api",
                     [sys.executable, "-m", "osub.server", "--host", "127.0.0.1",
                      "--port", str(API_PORT), "--data-dir", str(run_dir / "data")],
                     run_dir / "logs" / "subscription-api.log",
                     cwd=HERE)
            procs.append(p)
            wait_http_ok(API_BASE + "/healthz", timeout=40)
            return {"port": API_PORT}
        report.phase("start-subscription-api", start_api)

        # ---- 5. provision both subscriptions -----------------------------
        prov_a = report.phase("provision-subscription-a", lambda: api_call(
            "POST", "/api/v1/subscriptions", {
                "name": "orders-audit-main", "cluster_id": "cluster-a",
                "database": DB_NAME, "schema": "public", "table": TABLE,
                "primary": {"id": "p-a", "host": "127.0.0.1", "port": PROXY_DATA,
                            "user": "node"},
                "replica": {"id": "r-a-1", "host": "127.0.0.1", "port": A_PG_R,
                            "user": "node"},
                "replicas": [{"id": "r-a-1", "host": "127.0.0.1",
                              "port": A_PG_R, "user": "node"}],
            }, timeout=30))
        sub_a = prov_a["subscription"]["id"]
        c0_a = prov_a["opening_cursor"]
        report.check("provision-a-returns-cursor-and-url",
                     bool(sub_a) and c0_a.startswith("osc1_") and
                     prov_a["read_url"].endswith("/next"),
                     {"sub_id": sub_a, "read_url": prov_a["read_url"]})

        prov_b = report.phase("provision-subscription-b", lambda: api_call(
            "POST", "/api/v1/subscriptions", {
                "name": "orders-audit-other-cluster", "cluster_id": "cluster-b",
                "database": DB_NAME, "schema": "public", "table": TABLE,
                "primary": {"id": "p-b", "host": "127.0.0.1", "port": B_PG_P,
                            "user": "node"},
                "replica": {"id": "r-b-1", "host": "127.0.0.1", "port": B_PG_R,
                            "user": "node"},
            }, timeout=30))
        sub_b = prov_b["subscription"]["id"]
        c0_b = prov_b["opening_cursor"]
        report.check("provision-b-returns-cursor", bool(sub_b) and c0_b.startswith("osc1_"),
                     {"sub_id": sub_b})

        # Wait for both primary pumps to connect.
        def wait_pump(sub_id, source="primary", timeout=40):
            dl = time.monotonic() + timeout
            while time.monotonic() < dl:
                st = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_id))
                d = st.get("decode", {}).get(source, {})
                if d.get("connected"):
                    return st
                time.sleep(0.3)
            raise TimeoutError("pump {0}/{1} never connected".format(sub_id, source))
        st_a0 = report.phase("primary-pumps-connected", lambda: wait_pump(sub_a))
        wait_pump(sub_b)
        report.check("a-primary-decoding-slot-active",
                     st_a0["decode"]["primary"]["slot"].startswith("os_"),
                     st_a0["decode"]["primary"])

        # ---- 6. start writer A -------------------------------------------
        ledger_a = run_dir / "ledgers" / "ledger-a.jsonl"
        writer_a = report.phase("start-writer-a", lambda: Proc(
            "writer-a",
            [sys.executable, py_script("writer_client.py"),
             "--dsn", "host=127.0.0.1 port={0} user=node dbname={1} sslmode=disable connect_timeout=5".format(A_PG_P, DB_NAME),
             "--ledger", str(ledger_a), "--cluster-id", "cluster-a",
             "--interval", "0.12", "--duration", "600", "--abort-every", "11",
             "--seed", "424242"],
            run_dir / "logs" / "writer-a.log"))
        procs.append(writer_a)
        wait_ledger_count(ledger_a, 12, timeout=60)
        report.check("writer-a-committing", count_jsonl(ledger_a) >= 12,
                     {"commits": count_jsonl(ledger_a)})

        # ---- 7. online reader + early laggy reader -----------------------
        online_cursor = run_dir / "cursors" / "online.cursor"
        laggy_cursor = run_dir / "cursors" / "laggy.cursor"
        online_ledger = run_dir / "ledgers" / "reader-online.jsonl"
        laggy_pre_ledger = run_dir / "ledgers" / "reader-laggy-pre.jsonl"
        online_cursor.write_text(c0_a)
        laggy_cursor.write_text(c0_a)

        reader_online = Proc(
            "reader-online",
            [sys.executable, py_script("reader_client.py"),
             "--api-base", API_BASE, "--sub-id", sub_a,
             "--cursor-file", str(online_cursor), "--ledger", str(online_ledger),
             "--name", "online", "--poll-interval", "0.02", "--duration", "900"],
            run_dir / "logs" / "reader-online.log")
        procs.append(reader_online)
        # Give the online reader a head start, then launch the laggy one which
        # stops after 16 transactions (its "early disconnect").
        wait_reader_drained(online_ledger, 8, timeout=40)
        laggy_pre = Proc(
            "reader-laggy-pre",
            [sys.executable, py_script("reader_client.py"),
             "--api-base", API_BASE, "--sub-id", sub_a,
             "--cursor-file", str(laggy_cursor), "--ledger", str(laggy_pre_ledger),
             "--name", "laggy-pre", "--poll-interval", "0.02", "--stop-after", "16"],
            run_dir / "logs" / "reader-laggy-pre.log")
        procs.append(laggy_pre)
        rc_lag = laggy_pre.wait_exit(timeout=90)  # exits itself after 16 tx
        if rc_lag is None:
            rc_lag = laggy_pre.stop(timeout=30)
        laggy_lines = read_jsonl(laggy_pre_ledger)
        c_lag = laggy_cursor.read_text().strip()
        online_at_disconnect = count_jsonl(online_ledger)
        report.check("laggy-reader-read-16-then-disconnected",
                     rc_lag == 0 and len(laggy_lines) == 16 and
                     [r["seq"] for r in laggy_lines] == list(range(1, 17)),
                     {"rc": rc_lag, "lines": len(laggy_lines),
                      "final_seq": laggy_lines[-1]["seq"] if laggy_lines else None,
                      "online_seq_at_disconnect": online_at_disconnect})
        report.check("online-reader-ahead-of-laggy", online_at_disconnect >= 20,
                     {"online_seq": online_at_disconnect, "laggy_seq": 16})
        # Determinism on the opening cursor before handover.
        r1 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c0_a))
        r2 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c0_a))
        report.check("reread-opening-cursor-deterministic",
                     r1["transaction"] == r2["transaction"] and
                     r1["next_cursor"] == r2["next_cursor"] and
                     r1["transaction"]["seq"] == 1,
                     {"seq": r1["transaction"]["seq"],
                      "next_cursor": r1["next_cursor"][:24] + "..."})

        # ---- 8. negative handover preflight (dead port + primary) --------
        neg = report.phase("negative-handover-preflight", lambda: _negative_handovers(sub_a))
        report.check("handover-dead-replica-explicit-incomplete",
                      neg["dead"]["handover_state"] == "failed" and
                      neg["dead"]["handover_error"] == "replica_unreachable",
                      neg["dead"].get("handover_detail"))
        report.check("handover-primary-as-replica-rejected",
                      neg["primaryish"]["handover_state"] == "failed" and
                      neg["primaryish"]["handover_error"] == "replica_not_in_recovery",
                      neg["primaryish"].get("handover_detail"))
        st_after_neg = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        report.check("source-still-primary-after-rejected-handovers",
                      st_after_neg["source"] == "primary" and
                      st_after_neg["decode"]["primary"]["connected"] is True,
                      {"source": st_after_neg["source"],
                       "primary_connected": st_after_neg["decode"]["primary"]["connected"]})

        # ---- 9. reload worker + latency probe around the handover ---------
        reload_stats = {"requests": 0, "errors": 0, "last_error": None}
        reload_stop = threading.Event()

        def reload_worker():
            while not reload_stop.is_set():
                for port in (A_API_P, A_API_R):
                    try:
                        req = urllib.request.Request(
                            "http://127.0.0.1:{0}/reload".format(port), data=b"",
                            method="POST")
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            resp.read()
                        reload_stats["requests"] += 1
                    except Exception as exc:  # noqa: BLE001
                        reload_stats["errors"] += 1
                        reload_stats["last_error"] = str(exc)
                reload_stop.wait(1.0)
        rt = threading.Thread(target=reload_worker, daemon=True)
        rt.start(); threads.append(rt)

        probe_stats = {"requests": 0, "errors": 0, "timeouts": 0,
                       "max_ms": 0.0, "sum_ms": 0.0}
        probe_stop = threading.Event()

        def latency_probe():
            while not probe_stop.is_set():
                t0 = time.monotonic()
                try:
                    api_call("GET",
                             "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c0_a),
                             timeout=10)
                    ms = (time.monotonic() - t0) * 1000
                    probe_stats["requests"] += 1
                    probe_stats["max_ms"] = max(probe_stats["max_ms"], ms)
                    probe_stats["sum_ms"] += ms
                except Exception as exc:  # noqa: BLE001
                    probe_stats["errors"] += 1
                    if "timed out" in str(exc).lower():
                        probe_stats["timeouts"] += 1
                probe_stop.wait(0.05)
        pt = threading.Thread(target=latency_probe, daemon=True)
        pt.start(); threads.append(pt)

        # ---- 10. the handover --------------------------------------------
        n_before = count_jsonl(ledger_a)
        online_at_window_start = count_jsonl(online_ledger)
        ho = report.phase("handover-a-primary-to-replica", lambda: api_call(
            "POST", "/api/v1/subscriptions/{0}/handover".format(sub_a),
            {"replica_id": "r-a-1"}, timeout=15))
        ho_id = ho["handover_id"]
        st_ho = wait_status(sub_a, {"completed", "failed"}, timeout=120)
        handover_ok = st_ho.get("handover_state") == "completed" and st_ho.get("source") == "replica"
        report.check("handover-completed-source-replica", handover_ok,
                     {"handover_id": ho_id, "state": st_ho.get("handover_state"),
                      "source": st_ho.get("source"),
                      "error": st_ho.get("handover_error"),
                      "detail": st_ho.get("handover_detail")})
        report.check("replica-decoder-connected",
                     st_ho.get("decode", {}).get("replica", {}).get("connected") is True and
                     st_ho.get("decode", {}).get("replica", {}).get("transactions", 0) > 0,
                     st_ho.get("decode", {}).get("replica"))
        report.check("primary-decoder-stopped-after-cut",
                     st_ho.get("decode", {}).get("primary", {}).get("connected") is False,
                     st_ho.get("decode", {}).get("primary"))
        # Let the load window run a few seconds after completion.
        time.sleep(6)
        reload_stop.set(); probe_stop.set()
        rt.join(timeout=5); pt.join(timeout=5)
        report.check("reload-worker-no-errors", reload_stats["errors"] == 0 and
                     reload_stats["requests"] > 10, reload_stats)
        report.check("read-probe-within-10s-no-errors",
                     probe_stats["errors"] == 0 and probe_stats["timeouts"] == 0 and
                     probe_stats["max_ms"] < 10000 and probe_stats["requests"] > 20,
                     {**probe_stats, "avg_ms": round(probe_stats["sum_ms"] / max(1, probe_stats["requests"]), 2)})
        # The online reader must keep advancing through the handover window.
        # Full sequence equality is asserted after the final drain below.
        online_at_window_end = count_jsonl(online_ledger)
        report.check("online-reader-advanced-through-handover",
                     online_at_window_end > online_at_window_start,
                     {"online_at_start": online_at_window_start,
                      "online_at_end": online_at_window_end,
                      "writer_commits": n_before})

        # ---- 11. chaos: sever primary decode path ------------------------
        rep_slot = st_ho["decode"]["replica"]["slot"]
        chaos = report.phase("chaos-sever-primary-decode-path", lambda: _chaos(
            cluster_a, sub_a, rep_slot, PROXY_CTL))
        report.check("proxy-closed-and-port-dead",
                     chaos["proxy"]["open"] is False and tcp_closed(PROXY_DATA),
                     chaos["proxy"])
        report.check("primary-slot-dropped-no-osub-backends",
                     chaos["pg"]["slot_dropped"] is True and
                     chaos["pg"]["residual_osub_backends"] == 0, chaos["pg"])
        # Writer keeps committing directly to the primary; the replica decode
        # store must keep advancing after the primary path is gone.
        n_chaos = count_jsonl(ledger_a)
        wait_ledger_count(ledger_a, n_chaos + 14, timeout=90)
        # Wait for the replica store to catch the writer's count sampled now;
        # max_seq is monotonic, so the check against this sampled N is race-free.
        n_catch = count_jsonl(ledger_a)
        wait_store_seq(sub_a, n_catch, timeout=180)
        st_after_chaos = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        report.check("replica-still-delivering-after-primary-severed",
                     st_after_chaos["source"] == "replica" and
                     st_after_chaos.get("decode", {}).get("replica", {}).get("connected") is True and
                     st_after_chaos["max_seq"] >= n_catch,
                     {"max_seq": st_after_chaos["max_seq"],
                      "writer_commits_sampled": n_catch,
                      "writer_commits_now": count_jsonl(ledger_a),
                      "replica_txns": st_after_chaos.get("decode", {}).get("replica", {}).get("transactions")})
        # Primary still accepts SQL writes (writer errors stay zero until stop).
        wlog = (run_dir / "logs" / "writer-a.log").read_text(errors="replace")
        report.check("primary-continues-accepting-writes",
                      "WRITER error" not in wlog and writer_a.alive(),
                      {"writer_alive": writer_a.alive()})

        # ---- 12. resume the laggy reader from its old cursor -------------
        laggy_post_ledger = run_dir / "ledgers" / "reader-laggy-post.jsonl"
        laggy_post = Proc(
            "reader-laggy-post",
            [sys.executable, py_script("reader_client.py"),
             "--api-base", API_BASE, "--sub-id", sub_a,
             "--cursor-file", str(laggy_cursor), "--ledger", str(laggy_post_ledger),
             "--name", "laggy-post", "--poll-interval", "0.02", "--duration", "900"],
            run_dir / "logs" / "reader-laggy-post.log")
        procs.append(laggy_post)

        # ---- 13. finish writer A and drain both readers -----------------
        target_n = count_jsonl(ledger_a) + (6 if args.quick else 18)
        wait_ledger_count(ledger_a, target_n, timeout=120)
        rc_w = writer_a.stop(timeout=30)
        writer_stats = json.loads((run_dir / "ledgers" / "ledger-a.jsonl.stats.json").read_text())
        n_a = count_jsonl(ledger_a)
        report.check("writer-a-zero-errors", rc_w == 0 and writer_stats["write_errors"] == 0,
                     writer_stats)
        wait_reader_drained(online_ledger, n_a, timeout=300)
        wait_reader_drained(laggy_post_ledger, n_a - 16, timeout=300)
        rc_on = reader_online.stop(timeout=30)
        rc_lp = laggy_post.stop(timeout=30)
        on_stats = json.loads((run_dir / "ledgers" / "reader-online.jsonl.stats.json").read_text())
        lp_stats = json.loads((laggy_post_ledger.with_suffix(".jsonl.stats.json")).read_text())
        report.check("readers-zero-http-errors",
                     rc_on == 0 and rc_lp == 0 and
                     on_stats["http_errors"] == 0 and lp_stats["http_errors"] == 0 and
                     on_stats["timeouts"] == 0 and lp_stats["timeouts"] == 0,
                     {"online": {k: on_stats[k] for k in ("transactions", "http_errors", "timeouts", "max_latency_ms")},
                      "laggy": {k: lp_stats[k] for k in ("transactions", "http_errors", "timeouts", "max_latency_ms")}})
        c_on_final = online_cursor.read_text().strip()
        c_lag_final = laggy_cursor.read_text().strip()
        report.check("both-readers-reach-same-final-cursor", c_on_final == c_lag_final,
                     {"online": c_on_final[:28], "laggy": c_lag_final[:28]})

        commits_a = expected_commits(ledger_a)
        compare_reader_to_writer(report, "online-a", [online_ledger], commits_a)
        compare_reader_to_writer(report, "laggy-a", [laggy_pre_ledger, laggy_post_ledger],
                                 commits_a)
        # Laggy segment boundary correctness.
        post_lines = read_jsonl(laggy_post_ledger)
        report.check("laggy-resume-starts-at-seq-17",
                     bool(post_lines) and post_lines[0]["seq"] == 17 and
                     [r["seq"] for r in post_lines] == list(range(17, n_a + 1)),
                     {"post_first": post_lines[0]["seq"] if post_lines else None,
                      "post_last": post_lines[-1]["seq"] if post_lines else None,
                      "n_a": n_a})

        # ---- 14. cross-cluster cursor isolation --------------------------
        cross = report.phase("cross-cluster-and-b-writer", lambda: _cross_cluster(
            report, sub_a, cluster_b, sub_b, c0_b, run_dir, procs))
        report.check("cross-subscription-cursor-explicit-error",
                     cross["a_token_on_b"] == 400 and
                     cross["b_token_on_a"] == 400 and
                     cross["codes"].count("CURSOR_SCOPE_MISMATCH") == 2, cross)
        report.check("tampered-cursor-rejected", cross["tampered_status"] == 400 and
                     cross["tampered_code"] == "INVALID_CURSOR", cross)
        # Cluster B's own sequence matches its own ledger despite identical ids.
        commits_b = expected_commits(run_dir / "ledgers" / "ledger-b.jsonl")
        compare_reader_to_writer(report, "online-b",
                                 [run_dir / "ledgers" / "reader-b.jsonl"], commits_b)
        report.check("clusters-reuse-order-numbers-but-isolated",
                     any(c["order_ids"] and c["order_ids"][0] == 1 for c in commits_a) and
                     any(c["order_ids"] and c["order_ids"][0] == 1 for c in commits_b) and
                     sub_a != sub_b,
                     {"a_first_ids": commits_a[0]["order_ids"] if commits_a else None,
                      "b_first_ids": commits_b[0]["order_ids"] if commits_b else None})

        # ---- 15. determinism / empty cursor / post-tail delivery ---------
        det = report.phase("determinism-empty-and-tail", lambda: _determinism_tail(
            report, cluster_a, sub_a, c0_a, online_ledger, c_on_final, run_dir))
        report.check("historical-cursor-reread-stable", det["hist_ok"], det["hist"])
        report.check("empty-result-keeps-cursor", det["empty_ok"], det["empty"])
        report.check("post-chaos-tail-tx-delivered-via-replica",
                     det["tail_ok"], det["tail"])
        final_status = api_call("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        report.check("final-status-replica-completed",
                     final_status["source"] == "replica" and
                     final_status["handover_state"] == "completed",
                     {"source": final_status["source"],
                      "state": final_status["handover_state"],
                      "max_seq": final_status["max_seq"]})

        # ---- done ---------------------------------------------------------
        doc_path = report.write({"topology": {
            "api_base": API_BASE, "ports": {
                "A_etcd": A_ETCD, "A_primary_pg": A_PG_P, "A_replica_pg": A_PG_R,
                "A_primary_api": A_API_P, "A_replica_api": A_API_R,
                "proxy_data": PROXY_DATA, "proxy_control": PROXY_CTL,
                "B_etcd": B_ETCD, "B_primary_pg": B_PG_P, "B_replica_pg": B_PG_R,
                "B_primary_api": B_API_P, "B_replica_api": B_API_R,
                "api": API_PORT}}})
        print("REPORT {0}".format(doc_path), flush=True)
        failed_checks = [c for c in report.checks if not c["ok"]]
        print("SUMMARY checks={0} passed={1} failed={2}".format(
            len(report.checks), len(report.checks) - len(failed_checks),
            len(failed_checks)), flush=True)
        if failed_checks:
            for c in failed_checks:
                print("FAILED CHECK: {0} :: {1}".format(c["name"],
                      json.dumps(c["detail"], ensure_ascii=False, default=str)[:600]),
                      flush=True)
            return 1
        return 0
    except Exception as exc:  # noqa: BLE001
        report.fatal = "{0}: {1}\n{2}".format(type(exc).__name__, exc, traceback.format_exc())
        print("FATAL {0}".format(report.fatal), flush=True)
        try:
            report.write({"fatal": report.fatal})
        except Exception:  # noqa: BLE001
            pass
        return 2
    finally:
        if args.keep:
            print("--keep: leaving processes running; run dir {0}".format(run_dir), flush=True)
        else:
            cleanup()


# ---- phase sub-routines ----------------------------------------------------
def wait_port_local(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_open("127.0.0.1", port, 0.5):
            return
        time.sleep(0.3)
    raise TimeoutError("control port {0} not open".format(port))


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, port)) == 0


def _negative_handovers(sub_id: str) -> dict:
    # Dead replica endpoint.
    api_call("POST", "/api/v1/subscriptions/{0}/handover".format(sub_id),
             {"replica": {"host": "127.0.0.1", "port": 19999, "user": "node"}}, timeout=15)
    dead = wait_status(sub_id, {"failed", "completed"}, timeout=30)
    # Point the "replica" at the real primary -> must be rejected.
    api_call("POST", "/api/v1/subscriptions/{0}/handover".format(sub_id),
             {"replica": {"host": "127.0.0.1", "port": A_PG_P, "user": "node"}}, timeout=15)
    primaryish = wait_status(sub_id, {"failed", "completed"}, timeout=30)
    return {"dead": dead, "primaryish": primaryish}


def _chaos(cluster_a: Cluster, sub_a: str, rep_slot: str, ctl_port: int) -> dict:
    pg = termination_and_drop_primary_slot(cluster_a, "os_" + sub_a[4:].replace("-", "") + "_p")
    proxy = proxy_control(ctl_port, "close")
    time.sleep(1.0)
    return {"pg": pg, "proxy": proxy}


def _cross_cluster(report: Report, sub_a: str, cluster_b: Cluster, sub_b: str,
                   c0_b: str, run_dir: Path, procs: list) -> dict:
    ledger_b = run_dir / "ledgers" / "ledger-b.jsonl"
    writer_b = Proc(
        "writer-b",
        [sys.executable, py_script("writer_client.py"),
         "--dsn", "host=127.0.0.1 port={0} user=node dbname={1} sslmode=disable connect_timeout=5".format(B_PG_P, DB_NAME),
         "--ledger", str(ledger_b), "--cluster-id", "cluster-b",
         "--interval", "0.05", "--target-commits", "24", "--abort-every", "13",
         "--seed", "777777"],
        run_dir / "logs" / "writer-b.log")
    procs.append(writer_b)
    rc_wb = writer_b.wait_exit(timeout=120)
    if rc_wb is None:
        rc_wb = writer_b.stop(timeout=30)
    wait_ledger_count(ledger_b, 24, timeout=90)
    b_cursor_file = run_dir / "cursors" / "b-online.cursor"
    b_ledger = run_dir / "ledgers" / "reader-b.jsonl"
    b_cursor_file.write_text(c0_b)
    reader_b = Proc(
        "reader-b",
        [sys.executable, py_script("reader_client.py"),
         "--api-base", API_BASE, "--sub-id", sub_b,
         "--cursor-file", str(b_cursor_file), "--ledger", str(b_ledger),
         "--name", "online-b", "--poll-interval", "0.02", "--stop-after", "24"],
        run_dir / "logs" / "reader-b.log")
    procs.append(reader_b)
    wait_reader_drained(b_ledger, 24, timeout=90)
    rc_r = reader_b.wait_exit(timeout=60)
    if rc_r is None:
        rc_r = reader_b.stop(timeout=30)
    b_final = b_cursor_file.read_text().strip()
    a_final = (run_dir / "cursors" / "online.cursor").read_text().strip()

    def expect_scope_error(target_sub: str, token: str):
        try:
            api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
                target_sub, urllib.parse.quote(token, safe="")), timeout=10)
            return 200, None
        except ApiError as exc:
            return exc.status, exc.body.get("error", {}).get("code")

    a_on_b_status, a_on_b_code = expect_scope_error(sub_b, a_final)
    b_on_a_status, b_on_a_code = expect_scope_error(sub_a, b_final)
    codes = [a_on_b_code, b_on_a_code]
    # Tampered cursor.
    tampered = a_final[:-4] + ("aaaa" if not a_final.endswith("aaaa") else "bbbb")
    t_status, t_code = expect_scope_error(sub_a, tampered)
    return {"writer_b_rc": rc_wb, "reader_b_rc": rc_r,
            "a_token_on_b": a_on_b_status, "b_token_on_a": b_on_a_status,
            "codes": codes, "tampered_status": t_status, "tampered_code": t_code}


def _determinism_tail(report: Report, cluster_a: Cluster, sub_a: str, c0_a: str,
                      online_ledger: Path, c_final: str, run_dir: Path) -> dict:
    out: dict = {}
    # Historical cursor q=5: use cursor_out of seq 5 from the online ledger.
    lines = read_jsonl(online_ledger)
    by_seq = {r["seq"]: r for r in lines}
    c_q5 = by_seq[5]["cursor_out"]
    d1 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_q5))
    d2 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_q5))
    hist_ok = (d1["transaction"] == d2["transaction"] and
               d1["next_cursor"] == d2["next_cursor"] and
               d1["transaction"]["seq"] == 6 and
               d1["next_cursor"] == by_seq[6]["cursor_out"])
    out["hist"] = {"seq": d1["transaction"]["seq"], "stable": hist_ok}
    out["hist_ok"] = hist_ok

    # Empty tail with the final cursor.
    e1 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_final))
    e2 = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_final))
    empty_ok = (e1["empty"] is True and e1["transaction"] is None and
                e1["next_cursor"] == c_final and
                e2["empty"] is True and e2["next_cursor"] == c_final)
    out["empty"] = {"next_cursor_unchanged": e1["next_cursor"] == c_final}
    out["empty_ok"] = empty_ok

    # One fresh committed transaction directly on the primary; the replica
    # decoder (primary path severed) must deliver it.
    tag = "tail-" + os.urandom(3).hex()
    one_shot_orders(cluster_a, [900001, 900002], tag)
    deadline = time.monotonic() + 60
    tail = None
    while time.monotonic() < deadline:
        tail = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_final))
        if tail["transaction"] is not None:
            break
        time.sleep(0.3)
    tail_ok = bool(tail and tail["transaction"] and
                    [o["id"] for o in tail["transaction"]["orders"]] == [900001, 900002] and
                    tail["transaction"]["row_count"] == 2)
    # Re-read the same final cursor -> same tail tx and same next cursor.
    reread = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, c_final))
    tail_stable = (reread["transaction"] == tail["transaction"] and
                   reread["next_cursor"] == tail["next_cursor"])
    # Advance to the new cursor -> empty again and stays.
    adv = api_call("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
        sub_a, tail["next_cursor"]))
    tail_advances_empty = adv["empty"] is True and adv["next_cursor"] == tail["next_cursor"]
    out["tail"] = {"seq": tail["transaction"]["seq"] if tail and tail.get("transaction") else None,
                   "orders": [o["id"] for o in tail["transaction"]["orders"]] if tail and tail.get("transaction") else None,
                   "reread_stable": tail_stable, "advance_empty": tail_advances_empty}
    out["tail_ok"] = tail_ok and tail_stable and tail_advances_empty
    return out


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, *a):
        return True


if __name__ == "__main__":
    sys.exit(main())
