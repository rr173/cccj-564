"""Durable per-subscription transaction store.

The decode pump is the single writer: every committed transaction that touched
the subscribed table is appended exactly once, keyed by the subscription-local
monotonic ``seq`` and de-duplicated by global commit LSN.  The HTTP read path
is a pure keyed lookup, which makes cursor re-reads deterministic and lets any
number of readers (including a long-disconnected one) advance independently.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS subscriptions (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    cluster_id TEXT NOT NULL,
    dbname TEXT NOT NULL,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    primary_dsn TEXT NOT NULL,
    replica_dsn TEXT NOT NULL,
    replicas_json TEXT NOT NULL DEFAULT '[]',
    primary_slot TEXT NOT NULL,
    replica_slot TEXT NOT NULL,
    publication TEXT NOT NULL,
    secret TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'primary',
    handover_state TEXT NOT NULL DEFAULT 'idle',
    handover_id TEXT,
    handover_error TEXT,
    handover_detail TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS txns (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sub_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    commit_lsn INTEGER NOT NULL,
    commit_lsn_text TEXT NOT NULL,
    xid INTEGER,
    commit_time TEXT,
    row_count INTEGER NOT NULL,
    payload TEXT NOT NULL,
    ingested_at REAL NOT NULL,
    UNIQUE(sub_id, seq),
    UNIQUE(sub_id, commit_lsn)
);
CREATE INDEX IF NOT EXISTS idx_txns_sub_seq ON txns(sub_id, seq);
CREATE TABLE IF NOT EXISTS handover_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sub_id TEXT NOT NULL,
    handover_id TEXT,
    phase TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT,
    at REAL NOT NULL
);
"""


def new_subscription_id() -> str:
    return "sub_" + uuid.uuid4().hex[:12]


def new_handover_id() -> str:
    return "ho_" + uuid.uuid4().hex[:12]


class Store:
    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "subscription.db"
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- subscriptions -----------------------------------------------------
    def create_subscription(self, spec: Dict[str, Any], secret: str) -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """INSERT INTO subscriptions (
                   id, name, cluster_id, dbname, schema_name, table_name,
                   primary_dsn, replica_dsn, replicas_json,
                   primary_slot, replica_slot, publication, secret,
                   created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (spec["id"], spec["name"], spec["cluster_id"], spec["dbname"],
                 spec["schema"], spec["table"], spec["primary_dsn"],
                 spec["replica_dsn"], json.dumps(spec.get("replicas", []),
                                                 ensure_ascii=False),
                 spec["primary_slot"], spec["replica_slot"],
                 spec["publication"], secret, now, now))
            self._conn.commit()
        return self.get_subscription(spec["id"])  # type: ignore[return-value]

    def get_subscription(self, sub_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM subscriptions WHERE id=?", (sub_id,)).fetchone()
        return dict(row) if row else None

    def list_subscriptions(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM subscriptions ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]

    def update_handover(self, sub_id: str, *, source: Optional[str] = None,
                        state: Optional[str] = None, handover_id: Optional[str] = None,
                        error: Optional[str] = None, detail: Optional[Dict[str, Any]] = None,
                        clear_error: bool = False) -> Dict[str, Any]:
        sets = ["updated_at=?"]
        params: List[Any] = [time.time()]
        if source is not None:
            sets.append("source=?"); params.append(source)
        if state is not None:
            sets.append("handover_state=?"); params.append(state)
        if handover_id is not None:
            sets.append("handover_id=?"); params.append(handover_id)
        if clear_error:
            sets.append("handover_error=NULL")
        elif error is not None:
            sets.append("handover_error=?"); params.append(error)
        if detail is not None:
            sets.append("handover_detail=?")
            params.append(json.dumps(detail, ensure_ascii=False))
        params.append(sub_id)
        with self._lock:
            self._conn.execute(
                "UPDATE subscriptions SET {0} WHERE id=?".format(", ".join(sets)),
                params)
            self._conn.commit()
        return self.get_subscription(sub_id)  # type: ignore[return-value]

    def add_handover_event(self, sub_id: str, handover_id: Optional[str],
                           phase: str, status: str, detail: Any = None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO handover_events (sub_id, handover_id, phase, status, detail, at)"
                " VALUES (?,?,?,?,?,?)",
                (sub_id, handover_id, phase, status,
                 json.dumps(detail, ensure_ascii=False, default=str) if detail is not None else None,
                 time.time()))
            self._conn.commit()

    def handover_events(self, sub_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM handover_events WHERE sub_id=? ORDER BY id",
                (sub_id,)).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if d.get("detail"):
                try:
                    d["detail"] = json.loads(d["detail"])
                except Exception:  # noqa: BLE001
                    pass
            out.append(d)
        return out

    # -- transactions -------------------------------------------------------
    def ingest_transaction(self, sub_id: str, tx: Dict[str, Any]) -> Dict[str, Any]:
        """Insert a decoded transaction.  Idempotent on commit LSN.

        Returns the stored transaction row (with its assigned ``seq``).
        """
        payload = json.dumps(
            {"commit_lsn": tx["commit_lsn_text"], "xid": tx.get("xid"),
             "commit_time": tx.get("commit_time"), "orders": tx["rows"]},
            ensure_ascii=False, default=str)
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM txns WHERE sub_id=? AND commit_lsn=?",
                (sub_id, tx["commit_lsn"])).fetchone()
            if existing is not None:
                return dict(existing)
            cur = self._conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM txns WHERE sub_id=?",
                (sub_id,))
            seq = int(cur.fetchone()["next_seq"])
            try:
                self._conn.execute(
                    """INSERT INTO txns (sub_id, seq, commit_lsn, commit_lsn_text,
                       xid, commit_time, row_count, payload, ingested_at)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    (sub_id, seq, tx["commit_lsn"], tx["commit_lsn_text"],
                     tx.get("xid"), tx.get("commit_time"), len(tx["rows"]),
                     payload, time.time()))
                self._conn.commit()
            except sqlite3.IntegrityError:
                self._conn.rollback()
                row = self._conn.execute(
                    "SELECT * FROM txns WHERE sub_id=? AND commit_lsn=?",
                    (sub_id, tx["commit_lsn"])).fetchone()
                return dict(row)  # type: ignore[return-value]
            row = self._conn.execute(
                "SELECT * FROM txns WHERE sub_id=? AND seq=?",
                (sub_id, seq)).fetchone()
            return dict(row)  # type: ignore[return-value]

    def get_next(self, sub_id: str, after_seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM txns WHERE sub_id=? AND seq=?",
                (sub_id, after_seq + 1)).fetchone()
        return dict(row) if row else None

    def get_by_seq(self, sub_id: str, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM txns WHERE sub_id=? AND seq=?",
                (sub_id, seq)).fetchone()
        return dict(row) if row else None

    def max_seq(self, sub_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(seq),0) AS m FROM txns WHERE sub_id=?",
                (sub_id,)).fetchone()
        return int(row["m"])

    def max_commit_lsn(self, sub_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(commit_lsn),0) AS m FROM txns WHERE sub_id=?",
                (sub_id,)).fetchone()
        return int(row["m"])

    def all_seq_lsns(self, sub_id: str) -> List[Tuple[int, int]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, commit_lsn FROM txns WHERE sub_id=? ORDER BY seq",
                (sub_id,)).fetchall()
        return [(int(r["seq"]), int(r["commit_lsn"])) for r in rows]
