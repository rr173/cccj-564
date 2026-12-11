"""Online per-shop migration between two live Patroni clusters.

Protocol (all steps are idempotent and the durable record is mirrored to
``migrations/<id>.json`` so progress can be queried from either entry):

``preflight``
    Both clusters are reachable primaries; the source routing for the shop
    exists; the target has no conflicting copy of the shop (or is resuming
    this same migration).

``syncing``
    Ensure the schema and shop master data on the target, seed its stock at
    the opening balances, then continuously replay the source's gap-free
    ``inv_transfers`` ledger (verbatim ``seq``/result, stock legs applied in
    order) keyed by ``(shop_id, request_id)``.  A request with the same
    number/content retried after the cut therefore finds the copied first
    result and never moves stock twice.

``ready`` (optional operator gate)
    The first catch-up has converged.  With ``auto_cut=false`` the loop keeps
    tailing while waiting for ``POST .../cut``; this is the window used by the
    E2E to inject the lost-response transfer so it is guaranteed to commit on
    the source before the fence.

``cutting``
    ``fence_cut_source`` takes the source shop's route row lock -- the same
    lock every source transfer transaction holds first -- reads the barrier
    seq and flips the source control row to ``cut`` pointing at the target.
    Every transfer that committed before the fence is inside the barrier;
    every transfer that reaches the source afterwards is rolled back at the
    fence check and transparently re-executed on the target by the entry.

``verifying``
    Final drain through the barrier plus count/max-seq/per-location-balance/
    ledger-checksum comparison of source (``seq <= barrier``) and target.

``completed``
    The shared routing file is atomically rewritten: the shop now routes to
    the target cluster with a bumped epoch.  Entry instances adopt it only on
    an explicit online reload (SIGHUP or ``POST /admin/v1/reload``), so the
    two entries can be reloaded one after another; a not-yet-reloaded entry
    still talking to the source is safe because the source fence redirects it.
"""
from __future__ import annotations

import fcntl
import os
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import db
from .config import (ClusterRegistry, atomic_write_json, migration_state_path,
                     read_json)
from .routing import RoutingTable

ACTIVE_STATES = ("created", "preflight", "syncing", "ready", "cutting",
                 "verifying")
TERMINAL_STATES = ("completed", "failed")


class MigrationManager:
    """Runs migrations in daemon threads inside one entry process."""

    def __init__(self, registry: Optional[ClusterRegistry] = None,
                 routing: Optional[RoutingTable] = None):
        self.registry = registry or ClusterRegistry.load()
        self.routing = routing or RoutingTable()
        self._threads: Dict[str, threading.Thread] = {}
        self._cut_events: Dict[str, threading.Event] = {}
        self._shop_to_mid: Dict[str, str] = {}
        self._lock = threading.Lock()

    # -- public API ---------------------------------------------------------
    def start(self, shop_id: str, target_cluster_id: str,
              auto_cut: bool = True) -> Dict[str, Any]:
        with self._lock:
            existing_mid = self._shop_to_mid.get(shop_id)
            if existing_mid:
                state = load_migration(existing_mid)
                if state and state.get("state") in ACTIVE_STATES:
                    return state
            mid = "mig-{0}-{1}".format(
                time.strftime("%Y%m%d%H%M%S"), uuid.uuid4().hex[:8])
            state = {
                "migration_id": mid,
                "shop_id": shop_id,
                "source_cluster_id": None,
                "target_cluster_id": target_cluster_id,
                "state": "created",
                "auto_cut": bool(auto_cut),
                "created_at": _now(),
                "updated_at": _now(),
                "events": [],
                "progress": {"baseline_locations": 0,
                             "copied_transfers": 0,
                             "newly_applied": 0,
                             "watermark_seq": 0,
                             "source_max_seq": 0,
                             "barrier_seq": None},
                "verification": None,
                "routing_epoch": None,
                "error": None,
            }
            save_migration(state)
            self._cut_events[mid] = threading.Event()
            t = threading.Thread(target=self._run_safe, args=(mid,),
                                 name="migration-{0}".format(mid),
                                 daemon=True)
            self._threads[mid] = t
            self._shop_to_mid[shop_id] = mid
            t.start()
            return state

    def request_cut(self, mid: str) -> Dict[str, Any]:
        ev = self._cut_events.get(mid)
        state = load_migration(mid)
        if state is None:
            raise KeyError(mid)
        if state["state"] in ("completed", "failed"):
            return state
        if ev is not None:
            ev.set()
        else:
            # Manager lives in another entry process; the cut is driven by the
            # gate file as a fallback coordination mechanism.
            Path(str(migration_state_path(mid)) + ".cut").touch()
        state["cut_requested_at"] = _now()
        save_migration(state)
        return state

    def state_for_shop(self, shop_id: str) -> Optional[Dict[str, Any]]:
        mid = self._shop_to_mid.get(shop_id)
        if mid:
            return load_migration(mid)
        # Fall back to scanning durable records (e.g. after a process restart).
        best = None
        for p in sorted(Path(migration_state_path("x")).parent.glob("mig-*.json")):
            rec = read_json(p, None)
            if rec and rec.get("shop_id") == shop_id:
                if best is None or rec.get("created_at", "") >= best.get(
                        "created_at", ""):
                    best = rec
        return best

    # -- internals ----------------------------------------------------------
    def _run_safe(self, mid: str) -> None:
        try:
            self._run(mid)
        except Exception as exc:  # noqa: BLE001 - record and persist
            state = load_migration(mid) or {}
            state["state"] = "failed"
            state["error"] = "{0}: {1}".format(type(exc).__name__, exc)
            state["updated_at"] = _now()
            state.setdefault("events", []).append(
                {"ts": _now(), "phase": "failed",
                 "msg": state["error"],
                 "traceback": traceback.format_exc(limit=6)})
            save_migration(state)

    def _log(self, state: Dict[str, Any], phase: str, msg: str,
             **detail: Any) -> None:
        ev = {"ts": _now(), "phase": phase, "msg": msg}
        if detail:
            ev["detail"] = detail
        state.setdefault("events", []).append(ev)
        if len(state["events"]) > 300:
            state["events"] = state["events"][-300:]
        state["state"] = phase if phase in ACTIVE_STATES + ("completed",
                                                            "failed") \
            else state["state"]
        state["updated_at"] = _now()
        save_migration(state)

    def _run(self, mid: str) -> None:
        state = load_migration(mid)
        assert state is not None
        shop_id = state["shop_id"]
        target_cid = state["target_cluster_id"]
        auto_cut = state.get("auto_cut", True)

        lock_path = Path(str(migration_state_path(mid)) + ".lock")
        with open(lock_path, "w") as lf:
            fcntl.flock(lf, fcntl.LOCK_EX)
            self._run_locked(state, mid, shop_id, target_cid, auto_cut)

    def _run_locked(self, state: Dict[str, Any], mid: str, shop_id: str,
                    target_cid: str, auto_cut: bool) -> None:
        # Source is the cluster the routing file currently assigns to shop.
        routing_data = read_json(self.routing.path, {"routes": {}})
        src_route = routing_data.get("routes", {}).get(shop_id)
        if not src_route:
            raise RuntimeError("shop {0!r} has no routing entry; cannot "
                               "determine source cluster".format(shop_id))
        source_cid = src_route["cluster_id"]
        if source_cid == target_cid:
            raise RuntimeError("target cluster {0} equals current source".format(
                source_cid))
        state["source_cluster_id"] = source_cid
        self._log(state, "preflight",
                  "migration {0}: {1} -> {2} for shop {3}".format(
                      mid, source_cid, target_cid, shop_id))

        src_reg = self.registry.get(source_cid)
        tgt_reg = self.registry.get(target_cid)
        src_dsn, tgt_dsn = src_reg["dsn"], tgt_reg["dsn"]

        db.ensure_schema(src_dsn)
        db.ensure_schema(tgt_dsn)
        if not db.cluster_is_primary(src_dsn):
            raise RuntimeError("source {0} DSN does not resolve to a primary".format(
                source_cid))
        if not db.cluster_is_primary(tgt_dsn):
            raise RuntimeError("target {0} DSN does not resolve to a primary".format(
                target_cid))

        master = db.fetch_shop_master(src_dsn, shop_id)
        state["progress"]["baseline_locations"] = len(master["locations"])
        # Conflict guard: target may only already hold this shop for a resume
        # of this very migration.
        existing_target = db.get_inventory(tgt_dsn, shop_id) \
            if _shop_exists(tgt_dsn, shop_id) else None
        if existing_target is not None:
            tr = existing_target.get("route") or {}
            if tr.get("migration_id") not in (None, mid):
                raise RuntimeError(
                    "target cluster {0} already hosts shop {1} under another "
                    "migration {2}".format(target_cid, shop_id,
                                           tr.get("migration_id")))
        db.ensure_target_shop(tgt_dsn, master, target_cid, mid)
        self._log(state, "syncing",
                  "target master data ready ({0} locations, source seq {1})".format(
                      len(master["locations"]), master["last_seq"]))

        watermark = int(state["progress"].get("watermark_seq") or 0)
        copied = int(state["progress"].get("copied_transfers") or 0)
        newly = int(state["progress"].get("newly_applied") or 0)
        cut_event = self._cut_events.get(mid)
        cut_gate_file = Path(str(migration_state_path(mid)) + ".cut")
        announced_ready = False

        while True:
            rows = db.fetch_transfer_rows(src_dsn, shop_id,
                                           after_seq=watermark, limit=500)
            for row in rows:
                inserted = db.replay_transfer_row(tgt_dsn, row)
                watermark = max(watermark, row["seq"])
                copied += 1
                if inserted:
                    newly += 1
            if rows:
                state["progress"].update(
                    copied_transfers=copied, newly_applied=newly,
                    watermark_seq=watermark,
                    source_max_seq=max(watermark, master["last_seq"]))
                save_migration(state)
                continue

            # Caught up with the source at this instant.
            src_max = _max_seq(src_dsn, shop_id)
            state["progress"]["source_max_seq"] = src_max
            state["progress"]["watermark_seq"] = watermark
            if not announced_ready:
                announced_ready = True
                self._log(state, "ready",
                          "initial catch-up converged at seq {0}; "
                          "auto_cut={1}".format(watermark, auto_cut))
            if auto_cut or (cut_event is not None and cut_event.is_set()) \
                    or cut_gate_file.exists():
                break
            # Gate closed: keep tailing so the final cut drains only the
            # newest committed rows.
            time.sleep(0.25)

        # ---- Cut / fence ----------------------------------------------------
        self._log(state, "cutting", "acquiring source fence at shop route lock")
        barrier = db.fence_cut_source(src_dsn, shop_id, mid, target_cid)
        state["progress"]["barrier_seq"] = barrier
        save_migration(state)

        # Final drain through the barrier (covers a transfer that committed
        # after the last empty poll, e.g. the lost-response special).
        while True:
            rows = db.fetch_transfer_rows(src_dsn, shop_id,
                                           after_seq=watermark, limit=1000)
            if not rows:
                break
            for row in rows:
                inserted = db.replay_transfer_row(tgt_dsn, row)
                watermark = max(watermark, row["seq"])
                copied += 1
                if inserted:
                    newly += 1
            state["progress"].update(copied_transfers=copied,
                                     newly_applied=newly,
                                     watermark_seq=watermark)
            save_migration(state)
        if watermark < barrier:
            # Defensive: copy everything up to the barrier explicitly.
            rows = db.fetch_transfer_rows(src_dsn, shop_id, after_seq=0,
                                          limit=100000)
            for row in rows:
                if row["seq"] <= barrier:
                    db.replay_transfer_row(tgt_dsn, row)
                    watermark = max(watermark, row["seq"])

        # ---- Verify ----------------------------------------------------------
        self._log(state, "verifying",
                  "comparing source<=barrier ({0}) with target".format(barrier))
        verification = db.migration_checksums(src_dsn, tgt_dsn, shop_id,
                                              barrier)
        state["verification"] = verification
        save_migration(state)
        if not verification["match"]:
            raise RuntimeError(
                "post-copy verification failed: {0}".format(
                    {k: verification[k] for k in
                     ("balance_match", "checksum_match",
                      "source_self_consistent")}))

        # ---- Flip routing file (entries reload later, one by one) ----------
        route = {"cluster_id": target_cid, "phase": "target",
                 "migration_id": mid, "barrier_seq": barrier,
                 "cut_at": _now()}
        epoch = self.routing.update_route_file(shop_id, route)
        state["routing_epoch"] = epoch
        state["state"] = "completed"
        state["updated_at"] = _now()
        state["result"] = {
            "shop_id": shop_id,
            "source_cluster_id": source_cid,
            "target_cluster_id": target_cid,
            "barrier_seq": barrier,
            "routing_epoch": epoch,
            "copied_transfers": copied,
            "newly_applied": newly,
            "verification": {
                "barrier_seq": barrier,
                "source_prefix_count": verification["source"]["prefix_count"],
                "target_prefix_count": verification["target"]["prefix_count"],
                "checksum_match": verification["checksum_match"],
                "balance_match": verification["balance_match"]},
        }
        self._log(state, "completed",
                  "shop {0} now routed to {1} (epoch {2}, barrier seq {3})".format(
                      shop_id, target_cid, epoch, barrier))
        # Clean up the gate file if it was used.
        with _suppress():
            cut_gate_file.unlink()


# ---------------------------------------------------------------------------
# Durable record helpers
# ---------------------------------------------------------------------------

def save_migration(state: Dict[str, Any]) -> None:
    mid = state["migration_id"]
    atomic_write_json(migration_state_path(mid), state)


def load_migration(mid: str) -> Optional[Dict[str, Any]]:
    return read_json(migration_state_path(mid), None)


def list_migrations() -> List[Dict[str, Any]]:
    out = []
    for p in sorted(Path(migration_state_path("x")).parent.glob("mig-*.json")):
        rec = read_json(p, None)
        if rec:
            out.append(rec)
    return out


def _shop_exists(dsn: str, shop_id: str) -> bool:
    import psycopg2
    try:
        conn = db.connect(dsn)
        try:
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM inv_shops WHERE shop_id=%s", (shop_id,))
            return cur.fetchone() is not None
        finally:
            conn.close()
    except psycopg2.Error:
        return False


def _max_seq(dsn: str, shop_id: str) -> int:
    conn = db.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(max(seq),0) FROM inv_transfers "
                    "WHERE shop_id=%s", (shop_id,))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"


class _suppress:
    def __enter__(self):
        return None

    def __exit__(self, exc_type, exc, tb):
        return True
