#!/usr/bin/env python3
"""Containerized twin of verify_e2e.py for the Docker Compose topology.

Runs inside the ``runner`` container on the ``osubnet`` bridge.  All other roles
are separate containers (etcd, Patroni primary/replica x2 clusters, decode
proxy, subscription API, writer and reader clients).  Client containers block on
marker files on the shared ``osub-runs`` volume; this driver provisions the
subscription, publishes opening cursors/markers, drives the handover and chaos,
and reconciles every reader ledger against the writer ledgers.

Writes /opt/order_subscription/evidence/docker-report.json and exits 0/1.
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg2

RUN = Path("/runs")
LED = RUN / "ledgers"
CUR = RUN / "cursors"
MK = RUN / "markers"
EVIDENCE = Path("/opt/order_subscription/evidence")
for d in (LED, CUR, MK, EVIDENCE):
    d.mkdir(parents=True, exist_ok=True)

API = os.environ.get("OSUB_API_BASE", "http://subscription-api:18080")
PROXY_CTL = "http://decode-proxy-a:18201"
PG_A_P = "a-primary:5432"
PG_A_R = "a-replica:5432"
PG_B_P = "b-primary:5432"
PG_B_R = "b-replica:5432"
API_A_P = "http://a-primary:8008"
API_A_R = "http://a-replica:8008"
API_B_P = "http://b-primary:8008"
API_B_R = "http://b-replica:8008"
PGUSER = "postgres"
DB = "orders"
TABLE = "orders"

RUN_ID = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + os.urandom(3).hex()
report = {"run_id": RUN_ID, "mode": "docker", "started_at": datetime.now(timezone.utc).isoformat(),
         "phases": [], "checks": [], "result": "FAIL"}


def log(msg):
    print("[docker-e2e {0}] {1}".format(datetime.now().strftime("%H:%M:%S"), msg), flush=True)


def check(name, ok, detail=None):
    rec = {"name": name, "ok": bool(ok),
           "detail": detail if isinstance(detail, (dict, list, str, int, float, type(None))) else str(detail)}
    report["checks"].append(rec)
    log("CHECK {0} {1} {2}".format("PASS" if ok else "FAIL", name,
                                  json.dumps(detail, ensure_ascii=False, default=str)[:300] if detail is not None else ""))
    write_report()
    return bool(ok)


def phase(name, fn):
    t0 = time.monotonic()
    log("PHASE {0}".format(name))
    try:
        detail = fn() or {}
        rec = {"name": name, "status": "passed", "elapsed": round(time.monotonic() - t0, 2), "detail": detail}
        report["phases"].append(rec)
        write_report()
        log("PASS {0} ({1}s)".format(name, rec["elapsed"]))
        return detail
    except Exception as exc:  # noqa: BLE001
        import traceback
        rec = {"name": name, "status": "failed", "error": "{0}: {1}".format(type(exc).__name__, exc),
               "traceback": traceback.format_exc()}
        report["phases"].append(rec)
        write_report()
        log("FAIL {0}: {1}".format(name, exc))
        raise


def write_report():
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    passed = sum(1 for c in report["checks"] if c["ok"])
    failed = len(report["checks"]) - passed
    report["summary"] = {"checks_total": len(report["checks"]), "checks_passed": passed,
                          "checks_failed": failed}
    (EVIDENCE / "docker-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    (RUN / "docker-report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


class ApiError(Exception):
    def __init__(self, status, body):
        self.status = status
        self.body = body
        super().__init__("HTTP {0}: {1}".format(status, json.dumps(body, ensure_ascii=False)[:400]))


def api(method, path, body=None, base=API, timeout=15.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base.rstrip("/") + path, data=data,
                                 headers={"Content-Type": "application/json"} if data else {},
                                 method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            payload = json.loads(raw)
        except Exception:  # noqa: BLE001
            payload = {"error": {"code": "HTTP_{0}".format(exc.code), "message": raw[:400]}}
        raise ApiError(exc.code, payload) from exc


def wait_url(url, timeout=180, want=200):
    dl = time.monotonic() + timeout
    last = None
    while time.monotonic() < dl:
        try:
            with urllib.request.urlopen(url, timeout=4) as r:
                if r.status == want:
                    return json.loads(r.read().decode() or "{}")
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(1)
    raise TimeoutError("url not ready {0}: {1}".format(url, last))


def pg_connect(host, dbname="postgres"):
    return psycopg2.connect("host={0} port=5432 user={1} dbname={2} sslmode=disable connect_timeout=8".format(
        host.split(":")[0], PGUSER, dbname))


def pg_exec(host, sql, dbname="postgres", params=None, fetch=False, autocommit=False):
    conn = pg_connect(host, dbname)
    try:
        if autocommit:
            conn.autocommit = True
        cur = conn.cursor()
        cur.execute(sql, params or ())
        rows = cur.fetchall() if fetch and cur.description else []
        conn.commit()
        return rows
    finally:
        conn.close()


def count_lines(p: Path) -> int:
    return sum(1 for _ in p.open("rb")) if p.exists() else 0


def read_jsonl(p: Path):
    if not p.exists():
        return []
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]


def wait_count(p: Path, n: int, timeout: float = 180) -> int:
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
        c = count_lines(p)
        if c >= n:
            return c
        time.sleep(0.5)
    raise TimeoutError("ledger {0} at {1}/{2}".format(p, count_lines(p), n))


def wait_status(sub_id, states, timeout=120):
    dl = time.monotonic() + timeout
    last = {}
    while time.monotonic() < dl:
        last = api("GET", "/api/v1/subscriptions/{0}/status".format(sub_id))
        if last.get("handover_state") in states:
            return last
        time.sleep(0.3)
    raise TimeoutError("status {0} never {1}: {2}".format(sub_id, states, json.dumps(last)[:600]))


def wait_store_seq(sub_id, n, timeout=240):
    dl = time.monotonic() + timeout
    last = 0
    while time.monotonic() < dl:
        try:
            st = api("GET", "/api/v1/subscriptions/{0}/status".format(sub_id))
            last = int(st.get("max_seq", 0))
            if last >= n:
                return last
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    raise TimeoutError("store seq {0}/{1}".format(last, n))


def tcp_dead(host_port: str, timeout=3.0) -> bool:
    host, port = host_port.split(":")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        return s.connect_ex((host, int(port))) != 0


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
CREATE OR REPLACE FUNCTION orders_append_only_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'orders table is append-only: % forbidden', TG_OP; END; $$;
DROP TRIGGER IF EXISTS trg_orders_append_only_row ON orders;
CREATE TRIGGER trg_orders_append_only_row BEFORE UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_append_only_guard();
DROP TRIGGER IF EXISTS trg_orders_append_only_stmt ON orders;
CREATE TRIGGER trg_orders_append_only_stmt BEFORE TRUNCATE ON orders
    FOR EACH STATEMENT EXECUTE FUNCTION orders_append_only_guard();
"""


def setup_cluster(pg_primary, api_primary, api_replica):
    st = wait_url("http://{0}/patroni".format(api_primary), timeout=240)
    if st.get("role") != "primary":
        raise RuntimeError("{0} role={1}".format(api_primary, st.get("role")))
    st2 = wait_url("http://{0}/patroni".format(api_replica), timeout=240)
    if st2.get("role") != "replica":
        raise RuntimeError("{0} role={1}".format(api_replica, st2.get("role")))
    dl = time.monotonic() + 180
    while time.monotonic() < dl:
        try:
            rec = pg_exec(api_replica.replace(":8008", ":5432"),
                          "SELECT status FROM pg_stat_wal_receiver",
                          dbname="postgres", fetch=True)
            if rec and rec[0][0] == "streaming":
                break
        except Exception:  # noqa: BLE001
            time.sleep(1)
    else:
        raise TimeoutError("replica walreceiver not streaming")
    pg_exec(pg_primary, "CREATE DATABASE {0}".format(DB), dbname="postgres", autocommit=True)
    conn = pg_connect(pg_primary, DB)
    conn.autocommit = True
    try:
        conn.cursor().execute(SCHEMA_DDL)
    finally:
        conn.close()
    return {"primary": st.get("state"), "replica": st2.get("state")}


def reconcile(prefix_name, reader_paths, commits, start=1, end=None):
    got = []
    for p in reader_paths:
        got.extend(read_jsonl(p))
    got.sort(key=lambda r: r["seq"])
    end = end or len(commits)
    expected = commits[start - 1:end]
    ok = True
    seqs = [r["seq"] for r in got]
    want = list(range(start, start + len(expected)))
    ok &= seqs == want
    groups = [tuple(r["order_ids"]) for r in got] == [tuple(c["order_ids"]) for c in expected]
    ok &= groups
    exp_by_id = {o["id"]: o for c in expected for o in c["orders"]}
    mismatches = []
    for r in got:
        for o in r["orders"]:
            e = exp_by_id.get(o["id"])
            if e is None:
                mismatches.append({"id": o["id"], "problem": "unexpected"})
                continue
            for k in ("order_no", "customer_id", "item_count"):
                if o.get(k) != e[k]:
                    mismatches.append({"id": o["id"], "key": k})
            if f"{float(o['amount']):.2f}" != str(Decimal(e["amount"]).quantize(Decimal("0.01"))):
                mismatches.append({"id": o["id"], "key": "amount"})
            if o.get("payload") != e["payload"]:
                mismatches.append({"id": o["id"], "key": "payload"})
    ok &= not mismatches
    check(prefix_name + "-sequence-grouping-fields", ok,
          {"reader_txns": len(got), "expected": len(expected), "seq_ok": seqs == want,
           "grouping_ok": groups, "mismatches": mismatches[:10]})
    return ok


def main():
    try:
        phase("wait-topology-and-schema", lambda: {
            "a": setup_cluster(PG_A_P, API_A_P, API_A_R),
            "b": setup_cluster(PG_B_P, API_B_P, API_B_R)})
        phase("wait-api-health", lambda: wait_url(API + "/healthz", timeout=60))

        # ---- provision both subscriptions --------------------------------
        prov_a = phase("provision-a", lambda: api("POST", "/api/v1/subscriptions", {
            "name": "orders-audit-main", "cluster_id": "cluster-a", "database": DB,
            "schema": "public", "table": TABLE,
            "primary": {"id": "p-a", "host": "decode-proxy-a", "port": 5432, "user": PGUSER},
            "replica": {"id": "r-a-1", "host": "a-replica", "port": 5432, "user": PGUSER},
            "replicas": [{"id": "r-a-1", "host": "a-replica", "port": 5432, "user": PGUSER}],
        }, timeout=60))
        sub_a = prov_a["subscription"]["id"]; c0_a = prov_a["opening_cursor"]
        prov_b = phase("provision-b", lambda: api("POST", "/api/v1/subscriptions", {
            "name": "orders-audit-other", "cluster_id": "cluster-b", "database": DB,
            "schema": "public", "table": TABLE,
            "primary": {"id": "p-b", "host": "b-primary", "port": 5432, "user": PGUSER},
            "replica": {"id": "r-b-1", "host": "b-replica", "port": 5432, "user": PGUSER},
        }, timeout=60))
        sub_b = prov_b["subscription"]["id"]; c0_b = prov_b["opening_cursor"]
        check("provision-both", bool(sub_a and sub_b and c0_a.startswith("osc1_") and c0_b.startswith("osc1_")),
              {"sub_a": sub_a, "sub_b": sub_b})

        (CUR / "online-a.subid").write_text(sub_a)
        (CUR / "laggy-a.subid").write_text(sub_a)
        (CUR / "b.subid").write_text(sub_b)
        (CUR / "online-a.cursor").write_text(c0_a)
        (CUR / "laggy-a.cursor").write_text(c0_a)
        (CUR / "b.cursor").write_text(c0_b)
        (MK / "provisioned-a").touch()
        (MK / "provisioned-b").touch()

        ledger_a = LED / "ledger-a.jsonl"
        online_a = LED / "reader-online-a.jsonl"
        laggy_pre = LED / "reader-laggy-pre-a.jsonl"
        laggy_post = LED / "reader-laggy-post-a.jsonl"
        ledger_b = LED / "ledger-b.jsonl"
        reader_b = LED / "reader-b.jsonl"

        # ---- baseline readers --------------------------------------------
        phase("baseline-readers", lambda: (
            wait_count(ledger_a, 12, 180),
            wait_count(online_a, 8, 180),
            wait_count(laggy_pre, 16, 180)))
        laggy_lines = read_jsonl(laggy_pre)
        check("laggy-read-16-disconnected", [r["seq"] for r in laggy_lines] == list(range(1, 17)),
              {"lines": len(laggy_lines)})
        check("online-ahead-of-laggy", count_lines(online_a) >= 20,
              {"online": count_lines(online_a), "laggy": 16})
        r1 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(c0_a, safe="")))
        r2 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(c0_a, safe="")))
        check("reread-opening-deterministic",
              r1["transaction"] == r2["transaction"] and r1["next_cursor"] == r2["next_cursor"]
              and r1["transaction"]["seq"] == 1, {"seq": r1["transaction"]["seq"]})

        # ---- negative preflight ------------------------------------------
        def negatives():
            api("POST", "/api/v1/subscriptions/{0}/handover".format(sub_a),
                {"replica": {"host": "a-replica", "port": 19999, "user": PGUSER}})
            dead = wait_status(sub_a, {"failed", "completed"}, 60)
            api("POST", "/api/v1/subscriptions/{0}/handover".format(sub_a),
                {"replica": {"host": "a-primary", "port": 5432, "user": PGUSER}})
            prim = wait_status(sub_a, {"failed", "completed"}, 60)
            return {"dead": dead, "prim": prim}
        neg = phase("negative-preflight", negatives)
        check("dead-replica-rejected", neg["dead"].get("handover_error") == "replica_unreachable",
              neg["dead"].get("handover_detail"))
        check("primary-as-replica-rejected", neg["prim"].get("handover_error") == "replica_not_in_recovery",
              neg["prim"].get("handover_detail"))
        st = api("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        check("source-still-primary", st["source"] == "primary" and
              st["decode"]["primary"]["connected"] is True, {"source": st["source"]})

        # ---- load window + handover --------------------------------------
        reload_stats = {"requests": 0, "errors": 0}
        reload_stop = threading.Event()

        def reload_worker():
            while not reload_stop.is_set():
                for url in (API_A_P + "/reload", API_A_R + "/reload"):
                    try:
                        req = urllib.request.Request(url, data=b"", method="POST")
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            resp.read()
                        reload_stats["requests"] += 1
                    except Exception:  # noqa: BLE001
                        reload_stats["errors"] += 1
                reload_stop.wait(1.0)
        threading.Thread(target=reload_worker, daemon=True).start()

        probe_stats = {"requests": 0, "errors": 0, "max_ms": 0.0}
        probe_stop = threading.Event()

        def probe():
            while not probe_stop.is_set():
                t0 = time.monotonic()
                try:
                    api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
                        sub_a, urllib.parse.quote(c0_a, safe="")), timeout=10)
                    probe_stats["requests"] += 1
                    probe_stats["max_ms"] = max(probe_stats["max_ms"], (time.monotonic() - t0) * 1000)
                except Exception:  # noqa: BLE001
                    probe_stats["errors"] += 1
                probe_stop.wait(0.05)
        threading.Thread(target=probe, daemon=True).start()

        online_t0 = count_lines(online_a)
        ho = phase("handover-a", lambda: api(
            "POST", "/api/v1/subscriptions/{0}/handover".format(sub_a),
            {"replica_id": "r-a-1"}, timeout=15))
        st_ho = wait_status(sub_a, {"completed", "failed"}, 120)
        check("handover-completed-replica",
              st_ho.get("handover_state") == "completed" and st_ho.get("source") == "replica",
              {"state": st_ho.get("handover_state"), "source": st_ho.get("source"),
               "error": st_ho.get("handover_error"), "detail": st_ho.get("handover_detail")})
        check("replica-decoder-connected",
              st_ho.get("decode", {}).get("replica", {}).get("connected") is True and
              st_ho["decode"]["replica"].get("transactions", 0) > 0, st_ho.get("decode", {}).get("replica"))
        check("primary-decoder-stopped", st_ho.get("decode", {}).get("primary", {}).get("connected") is False,
              st_ho.get("decode", {}).get("primary"))
        time.sleep(6)
        reload_stop.set(); probe_stop.set()
        check("reload-no-errors", reload_stats["errors"] == 0 and reload_stats["requests"] > 10, reload_stats)
        check("probe-within-10s", probe_stats["errors"] == 0 and probe_stats["max_ms"] < 10000
              and probe_stats["requests"] > 20, probe_stats)
        check("online-advanced-through-handover", count_lines(online_a) > online_t0,
              {"t0": online_t0, "t1": count_lines(online_a)})

        # ---- chaos --------------------------------------------------------
        sub_a_hex = sub_a[4:]
        primary_slot = "os_{0}_p".format(sub_a_hex)
        chaos = phase("chaos-sever-primary", lambda: _chaos(pg_exec, PG_A_P, primary_slot))
        try:
            pr = api("POST", "/control/close", base=PROXY_CTL, timeout=10)
        except Exception as exc:  # noqa: BLE001
            pr = {"error": str(exc)}
        chaos["proxy_close"] = pr
        time.sleep(1)
        check("proxy-closed-port-dead", pr.get("open") is False and tcp_dead("decode-proxy-a:5432"), pr)
        check("primary-slot-dropped", chaos["dropped"] is True and chaos["residual"] == 0, chaos)

        n_chaos = count_lines(ledger_a)
        wait_count(ledger_a, n_chaos + 14, 120)
        wait_store_seq(sub_a, count_lines(ledger_a), 240)
        stc = api("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        check("replica-delivers-after-sever",
              stc["source"] == "replica" and stc["decode"]["replica"]["connected"] is True and
              stc["max_seq"] >= count_lines(ledger_a),
              {"max_seq": stc["max_seq"], "commits": count_lines(ledger_a)})

        # ---- resume laggy reader; bound writer A and drain ---------------
        (MK / "resume-a").touch()
        wait_count(ledger_a, 80, 240)
        (MK / "stop-writer-a").touch()
        stats_w = LED / "ledger-a.jsonl.stats.json"
        dl = time.monotonic() + 60
        while time.monotonic() < dl and not stats_w.exists():
            time.sleep(0.5)
        wstats = json.loads(stats_w.read_text()) if stats_w.exists() else {}
        n_a = count_lines(ledger_a)
        check("writer-a-zero-errors", wstats.get("write_errors", -1) == 0, wstats)

        wait_count(online_a, n_a, 300)
        wait_count(laggy_post, n_a - 16, 300)
        (MK / "stop-readers-a").touch()
        for sf in (LED / "reader-online-a.jsonl.stats.json",
                   LED / "reader-laggy-post-a.jsonl.stats.json"):
            dl = time.monotonic() + 60
            while time.monotonic() < dl and not sf.exists():
                time.sleep(0.5)
        on_stats = json.loads((LED / "reader-online-a.jsonl.stats.json").read_text()) \
            if (LED / "reader-online-a.jsonl.stats.json").exists() else {}
        lp_stats = json.loads((LED / "reader-laggy-post-a.jsonl.stats.json").read_text()) \
            if (LED / "reader-laggy-post-a.jsonl.stats.json").exists() else {}
        check("readers-zero-errors", on_stats.get("http_errors", 1) == 0 and
              lp_stats.get("http_errors", 1) == 0 and on_stats.get("timeouts", 1) == 0 and
              lp_stats.get("timeouts", 1) == 0,
              {"online": {k: on_stats.get(k) for k in ("transactions", "http_errors", "max_latency_ms")},
               "laggy": {k: lp_stats.get(k) for k in ("transactions", "http_errors", "max_latency_ms")}})
        check("final-cursors-equal",
              (CUR / "online-a.cursor").read_text().strip() == (CUR / "laggy-a.cursor").read_text().strip(),
              {"online": (CUR / "online-a.cursor").read_text()[:28]})

        commits_a = [r for r in read_jsonl(ledger_a) if r.get("kind") == "commit"]
        reconcile("online-a", [online_a], commits_a)
        reconcile("laggy-a", [laggy_pre, laggy_post], commits_a)
        post = read_jsonl(laggy_post)
        check("laggy-resume-boundary", bool(post) and post[0]["seq"] == 17 and
              [r["seq"] for r in post] == list(range(17, n_a + 1)),
              {"first": post[0]["seq"] if post else None, "last": post[-1]["seq"] if post else None, "n": n_a})

        # ---- cluster B + cross cursor isolation --------------------------
        wait_count(ledger_b, 24, 180)
        wait_count(reader_b, 24, 180)
        commits_b = [r for r in read_jsonl(ledger_b) if r.get("kind") == "commit"]
        reconcile("online-b", [reader_b], commits_b)
        a_final = (CUR / "online-a.cursor").read_text().strip()
        b_final = (CUR / "b.cursor").read_text().strip()

        def scope_error(target, token):
            try:
                api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
                    target, urllib.parse.quote(token, safe="")))
                return 200, None
            except ApiError as exc:
                return exc.status, exc.body.get("error", {}).get("code")
        a_on_b = scope_error(sub_b, a_final)
        b_on_a = scope_error(sub_a, b_final)
        tampered = a_final[:-4] + ("aaaa" if not a_final.endswith("aaaa") else "bbbb")
        tam = scope_error(sub_a, tampered)
        check("cross-subscription-cursor-error", a_on_b == (400, "CURSOR_SCOPE_MISMATCH") and
              b_on_a == (400, "CURSOR_SCOPE_MISMATCH"), {"a_on_b": a_on_b, "b_on_a": b_on_a})
        check("tampered-cursor-rejected", tam == (400, "INVALID_CURSOR"), {"tampered": tam})
        check("shared-order-numbers-isolated",
              commits_a and commits_b and commits_a[0]["order_ids"][0] == 1 and
              commits_b[0]["order_ids"][0] == 1 and sub_a != sub_b,
              {"a_first": commits_a[0]["order_ids"], "b_first": commits_b[0]["order_ids"]})

        # ---- determinism / empty / tail ----------------------------------
        online_rows = read_jsonl(online_a)
        by_seq = {r["seq"]: r for r in online_rows}
        c_q5 = by_seq[5]["cursor_out"]
        d1 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(c_q5, safe="")))
        d2 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(c_q5, safe="")))
        check("historical-reread-stable",
              d1["transaction"] == d2["transaction"] and d1["next_cursor"] == d2["next_cursor"] and
              d1["transaction"]["seq"] == 6 and d1["next_cursor"] == by_seq[6]["cursor_out"],
              {"seq": d1["transaction"]["seq"]})
        e1 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(a_final, safe="")))
        e2 = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(sub_a, urllib.parse.quote(a_final, safe="")))
        check("empty-keeps-cursor", e1["empty"] and e1["transaction"] is None and
              e1["next_cursor"] == a_final and e2["next_cursor"] == a_final, {})
        # Tail transaction directly on primary; replica path must deliver it.
        conn = pg_connect(PG_A_P, DB)
        try:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO orders (id,order_no,customer_id,amount,item_count,note,payload)"
                " VALUES (900001,'O-900001',701,%s,2,'tail-docker',%s::jsonb),"
                "(900002,'O-900002',702,%s,2,'tail-docker',%s::jsonb)",
                (Decimal("123.45"), json.dumps({"tail": "docker", "id": 900001}),
                 Decimal("123.45"), json.dumps({"tail": "docker", "id": 900002})))
            conn.commit()
        finally:
            conn.close()
        tail = None
        dl = time.monotonic() + 90
        while time.monotonic() < dl:
            tail = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
                sub_a, urllib.parse.quote(a_final, safe="")))
            if tail["transaction"] is not None:
                break
            time.sleep(0.5)
        tail_ok = bool(tail and tail["transaction"] and
                       [o["id"] for o in tail["transaction"]["orders"]] == [900001, 900002])
        rr = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
            sub_a, urllib.parse.quote(a_final, safe="")))
        adv = api("GET", "/api/v1/subscriptions/{0}/next?cursor={1}".format(
            sub_a, urllib.parse.quote(tail["next_cursor"], safe=""))) if tail and tail.get("next_cursor") else {}
        check("tail-delivered-via-replica-and-stable",
              tail_ok and rr["transaction"] == tail["transaction"] and
              rr["next_cursor"] == tail["next_cursor"] and adv.get("empty") is True and
              adv.get("next_cursor") == tail["next_cursor"],
              {"tail_seq": tail["transaction"]["seq"] if tail and tail.get("transaction") else None})
        fs = api("GET", "/api/v1/subscriptions/{0}/status".format(sub_a))
        check("final-status-replica-completed",
              fs["source"] == "replica" and fs["handover_state"] == "completed",
              {"source": fs["source"], "state": fs["handover_state"], "max_seq": fs["max_seq"]})

        failed = [c for c in report["checks"] if not c["ok"]]
        report["result"] = "PASS" if not failed else "FAIL"
        write_report()
        log("DOCKER SCENARIO {0} checks={1} failed={2}".format(
            report["result"], len(report["checks"]), len(failed)))
        return 0 if not failed else 1
    except Exception as exc:  # noqa: BLE001
        import traceback
        report["result"] = "FAIL"
        report["fatal"] = "{0}: {1}\n{2}".format(type(exc).__name__, exc, traceback.format_exc())
        write_report()
        log("FATAL {0}".format(report["fatal"]))
        return 2


def _chaos(pg_exec_fn, pg_primary_host, slot):
    rows = pg_exec_fn(pg_primary_host,
                      "SELECT active_pid FROM pg_replication_slots WHERE slot_name=%s",
                      dbname=DB, params=(slot,), fetch=True)
    killed = []
    for (pid,) in rows:
        if pid:
            pg_exec_fn(pg_primary_host, "SELECT pg_terminate_backend(%s)", dbname=DB,
                       params=(pid,), fetch=True)
            killed.append(pid)
    extra = pg_exec_fn(pg_primary_host,
                       "SELECT pid FROM pg_stat_activity WHERE application_name LIKE 'osub-%%' "
                       "AND pid <> pg_backend_pid()", dbname=DB, fetch=True)
    for (pid,) in extra:
        pg_exec_fn(pg_primary_host, "SELECT pg_terminate_backend(%s)", dbname=DB,
                   params=(pid,), fetch=True)
    dropped = False
    for _ in range(10):
        try:
            pg_exec_fn(pg_primary_host, "SELECT pg_drop_replication_slot(%s)", dbname=DB,
                       params=(slot,), fetch=True)
            dropped = True
            break
        except psycopg2.Error as exc:
            if "active" in str(exc).lower():
                time.sleep(0.5)
            else:
                raise
    residual = pg_exec_fn(pg_primary_host,
                           "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'osub-%%'",
                           dbname=DB, fetch=True)[0][0]
    return {"killed": killed, "extra": len(extra), "dropped": dropped, "residual": residual}


if __name__ == "__main__":
    sys.exit(main())
