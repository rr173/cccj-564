"""Decode pumps and the controlled primary -> replica handover manager.

One subscription has exactly one durable transaction store (``Store``) and one
active decode source at a time.  During a handover a second decoder is started
against a logical slot created *on the PG16 standby*; both feed the same
idempotent store (dedup by commit LSN).  The cut waits until the replica
decoder has reached the primary decoder's position, then stops the primary
decoder.  After the cut the subscription never touches the primary again.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
import traceback
import uuid
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2.extras import LogicalReplicationConnection, ReplicationCursor

from .pgwire import PgOutputDecoder, timestamp_us_to_iso
from .store import Store, new_handover_id, new_subscription_id

log = logging.getLogger("osub.engine")

REASON_CODES = {
    "OK": "ok",
    "replica_unreachable": "the target replica endpoint could not be connected",
    "replica_not_in_recovery": "the target endpoint is a primary, not a standby",
    "replica_not_streaming": "pg_stat_wal_receiver is not streaming",
    "pg_version_unsupported": "PostgreSQL 16 is required for logical decoding on standby",
    "new_upstream_lagging": "the replica replay LSN is behind the primary barrier",
    "slot_create_failed": "could not create the logical slot on the replica",
    "overlap_did_not_converge": "replica decoder did not reach the primary position in time",
    "handover_already_running": "a handover is already in progress",
    "subscription_not_found": "unknown subscription",
    "bad_replica_ref": "replica reference does not match any registered replica",
}


def kv_quote(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def endpoint_dsn(endpoint: Dict[str, Any], dbname: str, *,
                 replication: bool = False, appname: Optional[str] = None,
                 connect_timeout: int = 5) -> str:
    host = endpoint.get("host", "127.0.0.1")
    port = int(endpoint.get("port", 5432))
    user = endpoint.get("user", os.environ.get("OSUB_PGUSER", "node"))
    parts = [f"host={host}", f"port={port}", f"user={user}",
             f"dbname={dbname}", "sslmode=disable",
             f"connect_timeout={connect_timeout}"]
    if endpoint.get("password"):
        parts.append("password=" + kv_quote(endpoint["password"]))
    if appname:
        parts.append("application_name=" + appname)
    if replication:
        parts.append("replication=database")
    return " ".join(parts)


def connect_normal(dsn: str, timeout: float = 8.0):
    return psycopg2.connect(dsn, connect_timeout=int(timeout))


def query_one(dsn: str, sql: str, params: Tuple[Any, ...] = ()) -> Optional[Dict[str, Any]]:
    conn = connect_normal(dsn)
    try:
        cur = conn.cursor()
        cur.execute(sql, params)
        if cur.description is None:
            conn.commit()
            return None
        cols = [d[0] for d in cur.description]
        row = cur.fetchone()
        conn.commit()
        return dict(zip(cols, row)) if row else None
    finally:
        conn.close()


def execute(dsn: str, sql: str, params: Tuple[Any, ...] = ()) -> None:
    conn = connect_normal(dsn)
    try:
        cur = conn.cursor()
        cur.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


class DecoderThread(threading.Thread):
    """One continuous pgoutput decode loop against one node/slot."""

    def __init__(self, manager: "PumpManager", sub: Dict[str, Any], source: str,
                 slot_name: str, dsn: str):
        super().__init__(name="decoder-{0}-{1}".format(sub["id"][-8:], source),
                         daemon=True)
        self.manager = manager
        self.sub_id = sub["id"]
        self.schema = sub["schema_name"]
        self.table = sub["table_name"]
        self.publication = sub["publication"]
        self.source = source  # 'primary' | 'replica'
        self.slot_name = slot_name
        self.dsn = dsn
        self.stop_event = threading.Event()
        self.connected = False
        self.last_lsn = 0
        self.last_lsn_text = None
        self.last_seq = 0
        self.messages = 0
        self.transactions = 0
        self.reconnects = 0
        self.errors = 0
        self.last_error: Optional[str] = None
        self.started_at = time.time()
        self._conn = None
        self._cursor = None

    def stop(self, timeout: float = 12.0) -> None:
        self.stop_event.set()
        conn = self._conn
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
        if self.is_alive():
            self.join(timeout=timeout)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "source": self.source,
            "slot": self.slot_name,
            "connected": self.connected,
            "last_commit_lsn": self.last_lsn_text,
            "last_seq": self.last_seq,
            "messages": self.messages,
            "transactions": self.transactions,
            "reconnects": self.reconnects,
            "errors": self.errors,
            "last_error": self.last_error,
            "uptime_seconds": round(time.time() - self.started_at, 1),
        }

    def run(self) -> None:
        backoff = 0.2
        while not self.stop_event.is_set():
            conn = None
            try:
                # Replication connections must carry replication=database and
                # a distinct application name for operational visibility.
                rep_dsn = self.dsn
                rep_dsn = re.sub(r"application_name=[^ ]+",
                                 "application_name=osub-decoder-{0}".format(self.source),
                                 rep_dsn)
                if "replication=" not in rep_dsn:
                    rep_dsn += " replication=database"
                conn = LogicalReplicationConnection(rep_dsn)
                self._conn = conn
                cur = conn.cursor(cursor_factory=ReplicationCursor)
                self._cursor = cur
                cur.start_replication(
                    slot_name=self.slot_name,
                    options={"proto_version": "2",
                             "publication_names": self.publication})
                self.connected = True
                self.last_error = None
                backoff = 0.2
                decoder = PgOutputDecoder(self.schema, self.table)
                while not self.stop_event.is_set():
                    try:
                        msg = cur.read_message()
                    except Exception as exc:  # noqa: BLE001
                        if self.stop_event.is_set():
                            break
                        raise
                    if msg is None:
                        continue
                    self.messages += 1
                    payload = msg.payload
                    try:
                        tx = decoder.feed(payload)
                    except Exception as exc:  # noqa: BLE001
                        # A parser error on one message must not kill the pump;
                        # log and continue (framing is per-message).
                        self.errors += 1
                        self.last_error = "parse: {0}".format(exc)
                        log.warning("decode parse error on %s: %s",
                                    self.source, exc)
                        continue
                    if tx is None:
                        continue
                    tx_dict = {
                        "commit_lsn": tx.commit_lsn,
                        "commit_lsn_text": tx.commit_lsn_text,
                        "xid": tx.xid,
                        "commit_time": timestamp_us_to_iso(tx.commit_time_us),
                        "rows": tx.rows,
                    }
                    row = self.manager.store.ingest_transaction(self.sub_id, tx_dict)
                    self.last_lsn = tx.commit_lsn
                    self.last_lsn_text = tx.commit_lsn_text
                    self.last_seq = int(row["seq"])
                    self.transactions += 1
                    try:
                        cur.send_feedback(write_lsn=tx.commit_lsn,
                                          flush_lsn=tx.commit_lsn,
                                          apply_lsn=tx.commit_lsn)
                    except Exception as exc:  # noqa: BLE001
                        log.debug("feedback failed: %s", exc)
            except Exception as exc:  # noqa: BLE001
                if self.stop_event.is_set():
                    break
                self.connected = False
                self.errors += 1
                self.reconnects += 1
                self.last_error = "{0}: {1}".format(type(exc).__name__, exc)
                log.warning("decoder %s/%s reconnecting after error: %s",
                            self.sub_id, self.source, self.last_error)
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                self.stop_event.wait(backoff)
                backoff = min(backoff * 2, 5.0)
            finally:
                self.connected = False
                self._cursor = None
                if self._conn is not None:
                    try:
                        self._conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                self._conn = None


class PumpManager:
    def __init__(self, store: Store):
        self.store = store
        self.threads: Dict[Tuple[str, str], DecoderThread] = {}
        self._threads_lock = threading.RLock()
        self.handover_threads: Dict[str, threading.Thread] = {}
        self._switch_lock = threading.RLock()

    # -- provisioning ------------------------------------------------------
    def provision(self, spec_in: Dict[str, Any], secret: str) -> Dict[str, Any]:
        sub_id = spec_in.get("id") or new_subscription_id()
        name = spec_in.get("name") or "orders-{0}".format(sub_id[-6:])
        cluster_id = str(spec_in["cluster_id"])
        dbname = str(spec_in["database"])
        schema = str(spec_in.get("schema") or "public")
        table = str(spec_in["table"])
        primary_ep = dict(spec_in["primary"])
        replica_ep = dict(spec_in["replica"])
        replicas = [dict(r) for r in spec_in.get("replicas") or [replica_ep]]
        # Make sure the declared replica is present in the registered list.
        if not any(r.get("host") == replica_ep.get("host")
                   and int(r.get("port", 5432)) == int(replica_ep.get("port", 5432))
                   for r in replicas):
            replicas.insert(0, replica_ep)
        for i, r in enumerate(replicas):
            r.setdefault("id", "r-{0}".format(i + 1))

        primary_dsn = endpoint_dsn(primary_ep, dbname, appname="osub-ctl")
        replica_dsn = endpoint_dsn(replica_ep, dbname, appname="osub-ctl")

        primary_slot = "os_{0}_p".format(sub_id[4:].replace("-", ""))[:63]
        replica_slot = "os_{0}_r".format(sub_id[4:].replace("-", ""))[:63]
        publication = "os_pub_{0}".format(sub_id[4:].replace("-", ""))[:63]

        # Validate + create cluster-side objects on the primary.
        self._prepare_primary_objects(primary_dsn, schema, table, publication,
                                     primary_slot)
        # The declared replica must be healthy and streaming (provisioning gate).
        pre = self.preflight_replica(replica_dsn, primary_dsn)
        if not pre["ok"]:
            raise ProvisioningError(pre["reason"], pre["message"], pre["evidence"])

        spec = {
            "id": sub_id, "name": name, "cluster_id": cluster_id,
            "dbname": dbname, "schema": schema, "table": table,
            "primary_dsn": primary_dsn, "replica_dsn": replica_dsn,
            "replicas": replicas, "primary_slot": primary_slot,
            "replica_slot": replica_slot, "publication": publication,
        }
        existing = self.store.get_subscription(sub_id)
        if existing is None:
            self.store.create_subscription(spec, secret)
        sub = self.store.get_subscription(sub_id)
        assert sub is not None
        self._start_decoder(sub, "primary", primary_slot, primary_dsn)
        self.store.add_handover_event(sub_id, None, "provision", "completed",
                                      {"source": "primary",
                                       "replica": self._ep_label(replica_ep)})
        return sub

    def _prepare_primary_objects(self, primary_dsn: str, schema: str, table: str,
                                 publication: str, slot: str) -> None:
        info = query_one(primary_dsn, "SELECT version() AS v, pg_is_in_recovery() AS rec")
        if info is None:
            raise ProvisioningError("primary_unreachable",
                                    "cannot connect to primary", {})
        if info["rec"]:
            raise ProvisioningError("primary_is_replica",
                                    "declared primary endpoint is in recovery",
                                    {"version": info["v"]})
        ver = info["v"] or ""
        if "PostgreSQL 16" not in ver:
            raise ProvisioningError("pg_version_unsupported",
                                    "subscription requires PostgreSQL 16, got {0}".format(ver),
                                    {"version": ver})
        reg = query_one(primary_dsn,
                        "SELECT to_regclass(%s) AS rel",
                        ("{0}.{1}".format(schema, table),))
        if not reg or not reg["rel"]:
            raise ProvisioningError("table_not_found",
                                    "table {0}.{1} does not exist".format(schema, table), {})
        pub = query_one(primary_dsn,
                        "SELECT 1 AS x FROM pg_publication WHERE pubname=%s",
                        (publication,))
        if not pub:
            execute(primary_dsn,
                    "CREATE PUBLICATION {0} FOR TABLE {1}.{2} WITH (publish = 'insert')"
                    .format(_ident(publication), _ident(schema), _ident(table)))
        slot_row = query_one(primary_dsn,
                             "SELECT 1 AS x FROM pg_replication_slots WHERE slot_name=%s",
                             (slot,))
        if not slot_row:
            row = query_one(primary_dsn,
                            "SELECT slot_name, lsn FROM pg_create_logical_replication_slot(%s,'pgoutput')",
                            (slot,))
            log.info("created primary slot %s at %s", slot,
                     row and row.get("lsn"))

    @staticmethod
    def _ep_label(ep: Dict[str, Any]) -> str:
        return "{0}:{1}/{2}".format(ep.get("host"), ep.get("port"),
                                    ep.get("id", ""))

    def _start_decoder(self, sub: Dict[str, Any], source: str,
                       slot: str, dsn: str) -> DecoderThread:
        key = (sub["id"], source)
        with self._threads_lock:
            old = self.threads.get(key)
            if old is not None and old.is_alive():
                return old
            t = DecoderThread(self, sub, source, slot, dsn)
            self.threads[key] = t
            t.start()
            return t

    def _decoder(self, sub_id: str, source: str) -> Optional[DecoderThread]:
        with self._threads_lock:
            return self.threads.get((sub_id, source))

    # -- reads --------------------------------------------------------------
    def read_next(self, sub_id: str, after_seq: int) -> Dict[str, Any]:
        row = self.store.get_next(sub_id, after_seq)
        if row is None:
            sub = self.store.get_subscription(sub_id)
            return {"transaction": None, "after_seq": after_seq,
                    "source": sub["source"] if sub else None}
        payload = json.loads(row["payload"])
        tx_view = {
            "seq": row["seq"],
            "commit_lsn": row["commit_lsn_text"],
            "xid": row["xid"],
            "commit_time": payload.get("commit_time"),
            "row_count": row["row_count"],
            "orders": payload["orders"],
        }
        return {"transaction": tx_view, "after_seq": int(row["seq"]),
                "source": self.store.get_subscription(sub_id)["source"]}

    def status(self, sub_id: str) -> Dict[str, Any]:
        sub = self.store.get_subscription(sub_id)
        if sub is None:
            raise SubscriptionNotFound(sub_id)
        out = dict(sub)
        out["replicas"] = json.loads(sub["replicas_json"] or "[]")
        out["decode"] = {}
        for source in ("primary", "replica"):
            t = self._decoder(sub_id, source)
            out["decode"][source] = t.snapshot() if t else {"running": False}
        out["max_seq"] = self.store.max_seq(sub_id)
        out["events"] = self.store.handover_events(sub_id)[-12:]
        return out

    # -- handover -----------------------------------------------------------
    def resolve_replica_dsn(self, sub: Dict[str, Any], ref: Any) -> Tuple[str, Dict[str, Any]]:
        replicas = json.loads(sub["replicas_json"] or "[]")
        if ref is None or ref == "" or ref == "default" or ref == "provisioned":
            return sub["replica_dsn"], replicas[0] if replicas else {}
        if isinstance(ref, str):
            if ":" in ref:
                host, port = ref.rsplit(":", 1)
                ep = {"id": ref, "host": host, "port": int(port),
                      "user": sub and "node"}
            else:
                match = next((r for r in replicas if r.get("id") == ref), None)
                if match is None:
                    raise HandoverError("bad_replica_ref",
                                        "unknown replica id {0!r}".format(ref))
                return endpoint_dsn(match, sub["dbname"], appname="osub-ctl"), match
        if isinstance(ref, dict):
            ep = dict(ref)
            ep.setdefault("user", "node")
            return endpoint_dsn(ep, sub["dbname"], appname="osub-ctl"), ep
        raise HandoverError("bad_replica_ref", "unsupported replica reference")

    def start_handover(self, sub_id: str, ref: Any) -> Dict[str, Any]:
        sub = self.store.get_subscription(sub_id)
        if sub is None:
            raise SubscriptionNotFound(sub_id)
        if sub["handover_state"] in ("preparing", "overlap", "cutting"):
            return {"handover_id": sub["handover_id"], "state": sub["handover_state"],
                    "idempotent": True}
        if sub["source"] == "replica" and sub["handover_state"] == "completed" and ref in (None, "", "default", "provisioned"):
            return {"handover_id": sub["handover_id"], "state": "completed",
                    "idempotent": True}
        handover_id = new_handover_id()
        dsn, ep = self.resolve_replica_dsn(sub, ref)
        self.store.update_handover(sub_id, state="preparing", handover_id=handover_id,
                                   clear_error=True,
                                   detail={"replica": self._ep_label(ep) if ep else str(ref)})
        self.store.add_handover_event(sub_id, handover_id, "request", "accepted",
                                      {"replica": self._ep_label(ep) if ep else str(ref)})
        t = threading.Thread(target=self._run_handover,
                             args=(sub_id, handover_id, dsn, ep),
                             name="handover-" + handover_id[-8:], daemon=True)
        self.handover_threads[handover_id] = t
        t.start()
        return {"handover_id": handover_id, "state": "preparing"}

    def preflight_replica(self, replica_dsn: str, primary_dsn: str) -> Dict[str, Any]:
        evidence: Dict[str, Any] = {}
        try:
            info = query_one(replica_dsn,
                             "SELECT version() AS v, pg_is_in_recovery() AS rec, "
                             "pg_last_wal_receive_lsn() AS recv_lsn, "
                             "pg_last_wal_replay_lsn() AS replay_lsn")
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "reason": "replica_unreachable",
                    "message": REASON_CODES["replica_unreachable"] + ": {0}".format(exc),
                    "evidence": {"error": str(exc)}}
        if info is None:
            return {"ok": False, "reason": "replica_unreachable",
                    "message": "no response from replica", "evidence": {}}
        evidence["replica_version"] = info["v"]
        evidence["replica_in_recovery"] = bool(info["rec"])
        evidence["received_lsn"] = str(info["recv_lsn"]) if info["recv_lsn"] else None
        evidence["replayed_lsn"] = str(info["replay_lsn"]) if info["replay_lsn"] else None
        if "PostgreSQL 16" not in (info["v"] or ""):
            return {"ok": False, "reason": "pg_version_unsupported",
                    "message": REASON_CODES["pg_version_unsupported"], "evidence": evidence}
        if not info["rec"]:
            return {"ok": False, "reason": "replica_not_in_recovery",
                    "message": REASON_CODES["replica_not_in_recovery"], "evidence": evidence}
        try:
            wr = query_one(replica_dsn,
                           "SELECT status, conninfo, latest_end_lsn FROM pg_stat_wal_receiver")
        except Exception as exc:  # noqa: BLE001
            wr = None
            evidence["walreceiver_error"] = str(exc)
        if not wr or wr.get("status") != "streaming":
            return {"ok": False, "reason": "replica_not_streaming",
                    "message": REASON_CODES["replica_not_streaming"],
                    "evidence": {**evidence, "wal_receiver": wr}}
        evidence["wal_receiver"] = {"status": wr["status"],
                                    "latest_end_lsn": str(wr["latest_end_lsn"])
                                    if wr["latest_end_lsn"] else None}
        # Lag gate against the primary current WAL position.
        try:
            p = query_one(primary_dsn, "SELECT pg_current_wal_lsn() AS lsn, "
                                       "pg_is_in_recovery() AS rec")
            barrier = self._lsn_int(p["lsn"]) if p and p["lsn"] is not None else None
            replay = self._lsn_int(info["replay_lsn"])
            evidence["primary_barrier_lsn"] = lsn_text(barrier) if barrier else None
            evidence["replayed_lsn_int"] = replay
            if barrier is not None and replay is not None:
                lag = barrier - replay
                evidence["replay_lag_bytes"] = lag
                if lag > 32 * 1024 * 1024:
                    return {"ok": False, "reason": "new_upstream_lagging",
                            "message": "{0} (lag {1} bytes)".format(
                                REASON_CODES["new_upstream_lagging"], lag),
                            "evidence": evidence}
        except Exception as exc:  # noqa: BLE001
            evidence["primary_check_error"] = str(exc)
            # Primary check is best-effort for provisioning; handover re-checks.
        return {"ok": True, "reason": "OK", "message": REASON_CODES["OK"],
                "evidence": evidence}

    @staticmethod
    def _lsn_int(value: Any) -> Optional[int]:
        if value is None:
            return None
        if isinstance(value, int):
            return value
        text = str(value)
        if "/" in text:
            hi, lo = text.split("/")
            return (int(hi, 16) << 32) | int(lo, 16)
        return int(text)

    def _run_handover(self, sub_id: str, handover_id: str, replica_dsn: str,
                      ep: Dict[str, Any]) -> None:
        sub = self.store.get_subscription(sub_id)
        assert sub is not None
        try:
            self.store.add_handover_event(sub_id, handover_id, "preflight", "start")
            pf = self.preflight_replica(replica_dsn, sub["primary_dsn"])
            self.store.add_handover_event(sub_id, handover_id, "preflight",
                                          "passed" if pf["ok"] else "failed", pf)
            if not pf["ok"]:
                self.store.update_handover(
                    sub_id, state="failed", error=pf["reason"],
                    detail={"reason": pf["reason"], "message": pf["message"],
                            "evidence": pf["evidence"]})
                return

            # Barrier on the primary (taken before creating the replica slot).
            barrier_row = query_one(sub["primary_dsn"],
                                    "SELECT pg_current_wal_lsn() AS lsn")
            barrier = self._lsn_int(barrier_row["lsn"]) if barrier_row and barrier_row["lsn"] is not None else 0

            # Create / verify the logical slot ON the standby (PG16 feature).
            slot_name = sub["replica_slot"]
            existing = query_one(replica_dsn,
                                 "SELECT 1 AS x FROM pg_replication_slots WHERE slot_name=%s",
                                 (slot_name,))
            if not existing:
                try:
                    created = query_one(
                        replica_dsn,
                        "SELECT slot_name, lsn FROM pg_create_logical_replication_slot(%s,'pgoutput')",
                        (slot_name,))
                except Exception as exc:  # noqa: BLE001
                    self._handover_fail(sub_id, handover_id, "slot_create_failed",
                                        str(exc))
                    return
                self.store.add_handover_event(
                    sub_id, handover_id, "create-replica-slot", "completed",
                    {"slot": slot_name, "lsn": str(created and created.get("lsn"))})

            # Start the replica decoder (overlap phase).
            self.store.update_handover(sub_id, state="overlap",
                                       detail={"barrier_lsn": lsn_text(barrier),
                                               "replica": self._ep_label(ep)})
            rep = self._start_decoder(sub, "replica", slot_name, replica_dsn)
            pri = self._decoder(sub_id, "primary")

            # Wait for the replica decoder to converge to the primary position.
            deadline = time.monotonic() + 45
            converged = False
            last_evidence: Dict[str, Any] = {}
            while time.monotonic() < deadline:
                if rep.errors and not rep.connected and rep.last_lsn == 0 and rep.reconnects > 3:
                    pass  # keep waiting; reconnect loop handles transient errors
                p_lsn = pri.last_lsn if pri else 0
                r_lsn = rep.last_lsn
                last_evidence = {"primary_last_lsn": lsn_text(p_lsn),
                                 "replica_last_lsn": lsn_text(r_lsn),
                                 "replica_connected": rep.connected,
                                 "replica_errors": rep.errors}
                if rep.connected and r_lsn >= p_lsn and p_lsn > 0:
                    converged = True
                    break
                time.sleep(0.2)
            if not converged:
                # Give the replica a little extra time if it is connected and
                # advancing but the primary keeps moving under heavy writes.
                deadline2 = time.monotonic() + 20
                while time.monotonic() < deadline2:
                    p_lsn = pri.last_lsn if pri else 0
                    r_lsn = rep.last_lsn
                    if rep.connected and r_lsn >= p_lsn and r_lsn > 0:
                        converged = True
                        break
                    last_evidence = {"primary_last_lsn": lsn_text(p_lsn),
                                     "replica_last_lsn": lsn_text(r_lsn),
                                     "replica_connected": rep.connected}
                    time.sleep(0.2)
            if not converged:
                rep.stop()
                self._handover_fail(sub_id, handover_id, "overlap_did_not_converge",
                                    "replica decoder lagged behind primary",
                                    last_evidence)
                return

            # Cutover under the switch lock: re-check equality at the boundary,
            # then stop the primary decoder.  The store is idempotent so any
            # tiny overlap is harmless.
            with self._switch_lock:
                self.store.update_handover(sub_id, state="cutting")
                p_lsn = pri.last_lsn if pri else 0
                r_lsn = rep.last_lsn
                cut_evidence = {"primary_last_lsn": lsn_text(p_lsn),
                                 "replica_last_lsn": lsn_text(r_lsn),
                                 "barrier_lsn": lsn_text(barrier)}
                if r_lsn < p_lsn:
                    # One more bounded catch-up inside the lock.
                    end = time.monotonic() + 10
                    while time.monotonic() < end and rep.last_lsn < (pri.last_lsn if pri else 0):
                        time.sleep(0.1)
                    cut_evidence["final_primary_lsn"] = lsn_text(pri.last_lsn if pri else 0)
                    cut_evidence["final_replica_lsn"] = lsn_text(rep.last_lsn)
                if pri is not None:
                    pri.stop(timeout=12)
                self.store.update_handover(
                    sub_id, source="replica", state="completed",
                    clear_error=True,
                    detail={**cut_evidence, "completed_at": time.time()})
            self.store.add_handover_event(sub_id, handover_id, "cutover", "completed",
                                          cut_evidence)
            self.store.add_handover_event(sub_id, handover_id, "handover", "completed",
                                          {"source": "replica", **cut_evidence})
            log.info("handover %s for %s completed at %s", handover_id, sub_id,
                     cut_evidence.get("final_replica_lsn") or cut_evidence.get("replica_last_lsn"))
        except Exception as exc:  # noqa: BLE001
            log.error("handover %s crashed: %s\n%s", handover_id, exc,
                      traceback.format_exc())
            self._handover_fail(sub_id, handover_id, "handover_crashed",
                                "{0}: {1}".format(type(exc).__name__, exc))

    def _handover_fail(self, sub_id: str, handover_id: str, reason: str,
                       message: str, evidence: Optional[Dict[str, Any]] = None) -> None:
        self.store.update_handover(sub_id, state="failed", error=reason,
                                   detail={"reason": reason, "message": message,
                                           "evidence": evidence or {}})
        self.store.add_handover_event(sub_id, handover_id, "handover", "failed",
                                      {"reason": reason, "message": message,
                                       "evidence": evidence or {}})

    def stop_all(self) -> None:
        with self._threads_lock:
            threads = list(self.threads.values())
        for t in threads:
            t.stop(timeout=8)


class ProvisioningError(Exception):
    def __init__(self, code: str, message: str, evidence: Dict[str, Any]):
        super().__init__(message)
        self.code = code
        self.message = message
        self.evidence = evidence


class HandoverError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class SubscriptionNotFound(Exception):
    def __init__(self, sub_id: str):
        self.sub_id = sub_id
        super().__init__("subscription {0} not found".format(sub_id))


def _ident(name: str) -> str:
    # Minimal safe quoting for identifiers we generate ourselves.
    return '"' + str(name).replace('"', '""') + '"'


def lsn_text(lsn: Optional[int]) -> Optional[str]:
    if lsn is None:
        return None
    return "{0:X}/{1:08X}".format((lsn >> 32) & 0xFFFFFFFF, lsn & 0xFFFFFFFF)
