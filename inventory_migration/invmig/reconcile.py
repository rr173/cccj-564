"""Ledger-to-database reconciliation and structured reporting."""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import db


class Checks:
    def __init__(self) -> None:
        self.checks: List[Dict[str, Any]] = []
        self.phases: List[Dict[str, Any]] = []

    def phase(self, name: str, ok: bool = True, **detail: Any) -> None:
        self.phases.append({"name": name, "ok": ok, "at": _now(),
                            "detail": detail})

    def check(self, cid: str, name: str, ok: bool,
              detail: Any = None) -> bool:
        rec = {"id": cid, "name": name, "ok": bool(ok),
               "detail": detail, "at": _now()}
        self.checks.append(rec)
        flag = "PASS" if ok else "FAIL"
        print("  [{0}] {1} {2}".format(flag, cid, name), flush=True)
        if not ok and detail is not None:
            print("        detail: {0}".format(
                json.dumps(detail, ensure_ascii=False)[:1200]), flush=True)
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(c["ok"] for c in self.checks)

    def summary(self) -> Dict[str, int]:
        return {"total": len(self.checks),
                "passed": sum(1 for c in self.checks if c["ok"]),
                "failed": sum(1 for c in self.checks if not c["ok"])}


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"


def load_jsonl(path: str | Path) -> List[Dict[str, Any]]:
    p = Path(path)
    if not p.exists():
        return []
    out = []
    with open(p, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def load_markers(path: str | Path) -> List[Dict[str, Any]]:
    return load_jsonl(path)


def definitive_outcomes(records: List[Dict[str, Any]]
                        ) -> Dict[str, Dict[str, Any]]:
    """First definitive business response per request id.

    A definitive record is an HTTP 200 transfer response carrying the stored
    ``status`` (committed / rejected_insufficient).  Retries/replays carry the
    same result and are ignored for the authoritative mapping.
    """
    out: Dict[str, Dict[str, Any]] = {}
    for rec in records:
        if rec.get("kind") != "transfer":
            continue
        rid = rec.get("request_id")
        if not rid:
            continue
        if rec.get("http_status") == 200 and rec.get("status") in (
                "committed", "rejected_insufficient"):
            if rid not in out:
                out[rid] = rec
    return out


def all_db_transfers(dsn: str, shop_id: str) -> List[Dict[str, Any]]:
    return db.fetch_transfer_rows(dsn, shop_id, after_seq=0, limit=1000000)


def reconcile_shop(checks: Checks, shop_id: str, dsn: str,
                   ledger_paths: List[str | Path], label: str,
                   query_ledger_paths: Optional[List[str | Path]] = None
                   ) -> Dict[str, Any]:
    """Reconcile every client request and observed query for one shop."""
    records: List[Dict[str, Any]] = []
    for lp in ledger_paths:
        records.extend(load_jsonl(lp))
    outcomes = definitive_outcomes(records)
    rows = all_db_transfers(dsn, shop_id)
    by_id = {r["request_id"]: r for r in rows}
    by_seq = {r["seq"]: r for r in rows}

    ledger_ids = set(outcomes)
    db_ids = set(by_id)
    checks.check("{0}.id-set".format(label),
                 "{0}: every client request has exactly one DB transfer".format(
                     label),
                 ledger_ids == db_ids,
                 {"ledger_only": sorted(ledger_ids - db_ids)[:20],
                  "db_only": sorted(db_ids - ledger_ids)[:20],
                  "ledger_count": len(ledger_ids), "db_count": len(db_ids)})

    seqs = sorted(r["seq"] for r in rows)
    contiguous = seqs == list(range(1, len(seqs) + 1))
    checks.check("{0}.seq-contiguous".format(label),
                 "{0}: per-shop seq is gap-free 1..N".format(label),
                 contiguous, {"first": seqs[:3], "last": seqs[-3:] if seqs
                              else [], "n": len(seqs)})

    # Content + first-result agreement.
    mismatches = []
    for rid, rec in outcomes.items():
        row = by_id.get(rid)
        if row is None:
            continue
        if (row["from_location"], row["to_location"], row["qty"]) != (
                rec.get("from_location"), rec.get("to_location"),
                rec.get("quantity")):
            mismatches.append({"request_id": rid, "kind": "content"})
            continue
        expected_status = rec.get("status")
        if row["status"] != expected_status:
            mismatches.append({"request_id": rid, "kind": "status",
                               "ledger": expected_status,
                               "db": row["status"]})
            continue
        result = row["result"]
        if result.get("seq") != row["seq"]:
            mismatches.append({"request_id": rid, "kind": "result-seq"})
        ledger_balances = rec.get("balances")
        if ledger_balances is not None and \
                ledger_balances != result.get("balances"):
            mismatches.append({"request_id": rid, "kind": "balances",
                               "ledger": ledger_balances,
                               "db": result.get("balances")})
    checks.check("{0}.results-match".format(label),
                 "{0}: stored first results match client outcomes".format(label),
                 not mismatches, {"mismatches": mismatches[:10],
                                   "checked": len(outcomes)})

    # Stock conservation from the continuous history.
    inv = db.get_inventory(dsn, shop_id)
    opening = {loc["location"]: loc["opening_qty"] for loc in inv["locations"]}
    expected_qty: Dict[str, int] = dict(opening)
    for r in rows:
        if r["status"] == "committed":
            expected_qty[r["from_location"]] = expected_qty.get(
                r["from_location"], 0) - r["qty"]
            expected_qty[r["to_location"]] = expected_qty.get(
                r["to_location"], 0) + r["qty"]
    stock_mismatch = []
    for loc in inv["locations"]:
        if loc["qty"] != expected_qty.get(loc["location"]):
            stock_mismatch.append({"location": loc["location"],
                                    "db_qty": loc["qty"],
                                    "expected": expected_qty.get(
                                        loc["location"])})
    checks.check("{0}.stock-conservation".format(label),
                 "{0}: balances equal opening + all committed legs".format(label),
                 not stock_mismatch and all(q >= 0 for q in expected_qty.values()),
                 {"mismatches": stock_mismatch,
                  "final_stock": inv["locations"]})

    # Query stream observations must match the history snapshot at as_of_seq.
    query_records: List[Dict[str, Any]] = []
    for qp in (query_ledger_paths or []):
        query_records.extend(load_jsonl(qp))
    q_bad: List[Dict[str, Any]] = []
    q_ok = 0
    for q in query_records:
        if q.get("kind") != "inventory" or q.get("http_status") != 200:
            continue
        as_of = q.get("as_of_seq")
        qlocs = q.get("locations") or []
        if as_of is None or not qlocs:
            continue
        if as_of == 0:
            expected = {l["location"]: l["opening_qty"] for l in qlocs}
        else:
            row = by_seq.get(int(as_of))
            if row is None:
                q_bad.append({"as_of_seq": as_of, "reason": "seq missing"})
                continue
            expected = {b["location"]: b["qty"]
                        for b in row["result"].get("balances", [])}
        for loc in qlocs:
            if loc.get("qty") != expected.get(loc["location"]):
                q_bad.append({"as_of_seq": as_of,
                              "location": loc.get("location"),
                              "observed": loc.get("qty"),
                              "expected": expected.get(loc["location"])})
                break
        else:
            q_ok += 1
    checks.check("{0}.query-history".format(label),
                 "{0}: every poll matches the history snapshot at its seq".format(
                     label),
                 not q_bad, {"checked_polls": q_ok, "bad": q_bad[:10],
                              "total_query_records": len(query_records)})

    transfer_records = [r for r in records if r.get("kind") == "transfer"]
    network_errors = [r for r in transfer_records
                     if r.get("outcome") == "network_error"
                     and r.get("injected") != "response_loss"]
    checks.check("{0}.no-unexpected-network-errors".format(label),
                 "{0}: no unexpected client network errors".format(label),
                 not network_errors,
                 {"errors": [{"request_id": r.get("request_id"),
                               "error": r.get("error")}
                              for r in network_errors[:10]]})

    committed = sum(1 for r in rows if r["status"] == "committed")
    rejected = sum(1 for r in rows if r["status"] == "rejected_insufficient")
    return {"shop_id": shop_id, "total": len(rows), "committed": committed,
            "rejected": rejected, "seq_last": len(seqs),
            "final_stock": inv["locations"],
            "ledger_requests": len(outcomes), "query_polls": len(query_records)}


def compare_history_prefix(checks: Checks, shop_id: str, dsn_a: str,
                           dsn_b: str, barrier: int,
                           label: str = "migration-prefix") -> Dict[str, Any]:
    """Row-by-row equality of the source history through the barrier."""
    a_rows = [r for r in all_db_transfers(dsn_a, shop_id)
              if r["seq"] <= barrier]
    b_rows = {r["seq"]: r for r in all_db_transfers(dsn_b, shop_id)}
    mismatches = []
    for a in a_rows:
        b = b_rows.get(a["seq"])
        if b is None:
            mismatches.append({"seq": a["seq"], "problem": "missing on target"})
            continue
        if (a["request_id"], a["status"], a["qty"], a["from_location"],
                a["to_location"], a["result"]) != (
                b["request_id"], b["status"], b["qty"], b["from_location"],
                b["to_location"], b["result"]):
            mismatches.append({"seq": a["seq"], "problem": "content/result drift"})
    checks.check(label + ".verbatim",
                 "source seq 1..{0} copied verbatim to target".format(barrier),
                 not mismatches and len(a_rows) == barrier,
                 {"source_rows": len(a_rows), "barrier": barrier,
                  "mismatches": mismatches[:10]})
    # Source must be frozen at the barrier after the cut.
    from . import db as _db
    a_inv = _db.get_inventory(dsn_a, shop_id)
    a_last = a_inv["as_of_seq"]
    checks.check(label + ".source-frozen",
                 "source shop seq stays at barrier {0} after cut".format(barrier),
                 a_last == barrier, {"source_last_seq": a_last,
                                      "barrier": barrier})
    return {"source_prefix_rows": len(a_rows), "mismatches": mismatches,
            "source_last_seq": a_last}


def write_report(run_dir: Path, report: Dict[str, Any],
                 evidence_dir: Optional[Path] = None,
                 copy_final_pass: bool = True) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "report.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2,
                                default=str) + "\n", encoding="utf-8")
    if evidence_dir is not None:
        evidence_dir.mkdir(parents=True, exist_ok=True)
        (evidence_dir / "latest-report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8")
        run_id = report.get("run_id", "run")
        (evidence_dir / "report-{0}.json".format(run_id)).write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8")
        if copy_final_pass and report.get("result") == "PASS":
            (evidence_dir / "report-final-pass.json").write_text(
                json.dumps(report, ensure_ascii=False, indent=2,
                           default=str) + "\n", encoding="utf-8")
    return path
