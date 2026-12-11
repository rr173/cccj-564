"""PostgreSQL-backed inventory domain.

Every cluster (source and target) owns an ``inventory`` database with the same
schema.  All business keys are scoped by ``shop_id``: different shops may reuse
the same location codes and request numbers without colliding.

A transfer is one short transaction that:

1. locks the shop's routing-control row (this serializes all transfer
   transactions of one shop and is also the migration fence point);
2. returns the stored first result when ``(shop_id, request_id)`` was already
   processed (idempotent retry);
3. allocates a gap-free per-shop ``seq`` for every *processed* request
   (including business rejections);
4. locks the source location stock row and applies both balance changes
   atomically; insufficient stock is persisted as a rejected outcome with
   unchanged balances.

The migration replays the verbatim transfer ledger of the source shop onto the
target (preserving original ``seq`` and the stored first ``result``), then
flips the source control row to ``cut`` under the same lock the transfer
transactions take.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2.extras import Json

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS inv_shops (
    shop_id    TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS inv_locations (
    shop_id      TEXT NOT NULL REFERENCES inv_shops(shop_id),
    location     TEXT NOT NULL,
    opening_qty  BIGINT NOT NULL CHECK (opening_qty >= 0),
    PRIMARY KEY (shop_id, location)
);
CREATE TABLE IF NOT EXISTS inv_stock (
    shop_id  TEXT NOT NULL,
    location TEXT NOT NULL,
    qty      BIGINT NOT NULL CHECK (qty >= 0),
    PRIMARY KEY (shop_id, location)
);
CREATE TABLE IF NOT EXISTS inv_transfers (
    shop_id      TEXT NOT NULL,
    request_id   TEXT NOT NULL,
    seq          BIGINT NOT NULL,
    from_location TEXT NOT NULL,
    to_location  TEXT NOT NULL,
    qty          BIGINT NOT NULL CHECK (qty > 0),
    status       TEXT NOT NULL CHECK (status IN ('committed',
                                                 'rejected_insufficient')),
    reason       TEXT,
    result       JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (shop_id, request_id),
    UNIQUE (shop_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_inv_transfers_shop_seq
    ON inv_transfers(shop_id, seq);
CREATE TABLE IF NOT EXISTS inv_movements (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    shop_id    TEXT NOT NULL,
    seq        BIGINT NOT NULL,
    request_id TEXT NOT NULL,
    location   TEXT NOT NULL,
    delta      BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inv_movements_shop_seq
    ON inv_movements(shop_id, seq);
CREATE TABLE IF NOT EXISTS inv_shop_seq (
    shop_id   TEXT PRIMARY KEY,
    last_seq  BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0)
);
CREATE TABLE IF NOT EXISTS inv_shop_route (
    shop_id          TEXT PRIMARY KEY,
    phase            TEXT NOT NULL DEFAULT 'active'
                     CHECK (phase IN ('active', 'cut')),
    redirect_cluster TEXT,
    migration_id     TEXT,
    barrier_seq      BIGINT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class InventoryError(Exception):
    code = "INVENTORY_ERROR"
    http_status = 400

    def __init__(self, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class ValidationError(InventoryError):
    code = "VALIDATION_ERROR"
    http_status = 400


class ShopNotFound(InventoryError):
    code = "SHOP_NOT_FOUND"
    http_status = 404


class LocationNotFound(InventoryError):
    code = "LOCATION_NOT_FOUND"
    http_status = 404


class RequestContentMismatch(InventoryError):
    code = "REQUEST_CONTENT_MISMATCH"
    http_status = 409


class ClusterUnavailable(InventoryError):
    code = "CLUSTER_UNAVAILABLE"
    http_status = 503


@dataclass(frozen=True)
class TransferRequest:
    shop_id: str
    request_id: str
    from_location: str
    to_location: str
    quantity: int

    def content_tuple(self) -> Tuple[str, str, int]:
        return (self.from_location, self.to_location, self.quantity)


def validate_request(body: Dict[str, Any], shop_id_from_path: str) -> TransferRequest:
    if not isinstance(body, dict):
        raise ValidationError("request body must be a JSON object")
    shop_id = body.get("shop_id", shop_id_from_path)
    if not isinstance(shop_id, str) or not shop_id:
        raise ValidationError("shop_id is required")
    if shop_id != shop_id_from_path:
        raise ValidationError("shop_id in body and path differ",
                               {"path_shop": shop_id_from_path,
                                "body_shop": shop_id})
    request_id = body.get("request_id")
    if not isinstance(request_id, str) or not request_id.strip():
        raise ValidationError("request_id must be a non-empty string")
    request_id = request_id.strip()
    if len(request_id) > 128:
        raise ValidationError("request_id too long (max 128)")
    frm = body.get("from_location")
    to = body.get("to_location")
    if not isinstance(frm, str) or not frm.strip():
        raise ValidationError("from_location must be a non-empty string")
    if not isinstance(to, str) or not to.strip():
        raise ValidationError("to_location must be a non-empty string")
    frm, to = frm.strip(), to.strip()
    if len(frm) > 64 or len(to) > 64:
        raise ValidationError("location codes too long (max 64)")
    if frm == to:
        raise ValidationError("from_location and to_location must differ",
                              {"from_location": frm, "to_location": to})
    qty = body.get("quantity")
    if isinstance(qty, bool) or not isinstance(qty, int):
        raise ValidationError("quantity must be a positive integer")
    if qty <= 0:
        raise ValidationError("quantity must be a positive integer",
                              {"quantity": qty})
    if qty > 10**15:
        raise ValidationError("quantity out of supported range",
                              {"quantity": qty})
    return TransferRequest(shop_id, request_id, frm, to, qty)


# ---------------------------------------------------------------------------
# Connection / schema
# ---------------------------------------------------------------------------

def connect(dsn: str, timeout: int = 8) -> psycopg2.extensions.connection:
    # The registry DSN already carries connect_timeout and target_session_attrs;
    # passing extra conninfo keywords risks duplicate options on URI DSNs.
    try:
        return psycopg2.connect(dsn)
    except psycopg2.OperationalError as exc:
        raise ClusterUnavailable("cannot connect to cluster: {0}".format(exc)) from exc


def ensure_schema(dsn: str) -> None:
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(SCHEMA_SQL)
        conn.commit()
    finally:
        conn.close()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _jsonb(value: Any) -> Json:
    return Json(value)


def _as_dict(value: Any) -> Dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        return json.loads(value)
    return dict(value)


# ---------------------------------------------------------------------------
# Provisioning
# ---------------------------------------------------------------------------

def provision_shop(dsn: str, cluster_id: str, shop_id: str, name: str,
                  locations: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Idempotently create a shop with its locations and opening stock.

    Existing shops/balances are never reset, so re-running setup is safe.
    """
    ensure_schema(dsn)
    if not locations:
        raise ValidationError("at least one location is required")
    clean: List[Tuple[str, int]] = []
    seen = set()
    for loc in locations:
        code = loc.get("location") if isinstance(loc, dict) else None
        opening = loc.get("opening_qty", 0) if isinstance(loc, dict) else None
        if not isinstance(code, str) or not code.strip():
            raise ValidationError("each location needs a string 'location'")
        code = code.strip()
        if code in seen:
            raise ValidationError("duplicate location {0!r}".format(code))
        seen.add(code)
        if isinstance(opening, bool) or not isinstance(opening, int) or opening < 0:
            raise ValidationError("opening_qty must be a non-negative integer",
                                  {"location": code, "opening_qty": opening})
        clean.append((code, opening))

    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO inv_shops(shop_id,name) VALUES(%s,%s) "
                    "ON CONFLICT (shop_id) DO NOTHING", (shop_id, name or shop_id))
        for code, opening in clean:
            cur.execute("""INSERT INTO inv_locations(shop_id,location,opening_qty)
                           VALUES (%s,%s,%s)
                           ON CONFLICT (shop_id,location) DO NOTHING""",
                        (shop_id, code, opening))
            cur.execute("""INSERT INTO inv_stock(shop_id,location,qty)
                           VALUES (%s,%s,%s)
                           ON CONFLICT (shop_id,location) DO NOTHING""",
                        (shop_id, code, opening))
        cur.execute("""INSERT INTO inv_shop_seq(shop_id,last_seq) VALUES(%s,0)
                       ON CONFLICT (shop_id) DO NOTHING""", (shop_id,))
        cur.execute("""INSERT INTO inv_shop_route(shop_id,phase) VALUES(%s,'active')
                       ON CONFLICT (shop_id) DO NOTHING""", (shop_id,))
        conn.commit()
    finally:
        conn.close()
    return get_inventory(dsn, shop_id)


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------

def get_inventory(dsn: str, shop_id: str) -> Dict[str, Any]:
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("SELECT name FROM inv_shops WHERE shop_id=%s", (shop_id,))
        shop = cur.fetchone()
        if shop is None:
            raise ShopNotFound("unknown shop {0!r}".format(shop_id),
                                {"shop_id": shop_id})
        cur.execute("""SELECT l.location, l.opening_qty,
                              COALESCE(s.qty, l.opening_qty)
                       FROM inv_locations l
                       LEFT JOIN inv_stock s
                         ON s.shop_id=l.shop_id AND s.location=l.location
                       WHERE l.shop_id=%s ORDER BY l.location""", (shop_id,))
        locations = [{"location": code, "opening_qty": opening, "qty": qty}
                     for code, opening, qty in cur.fetchall()]
        cur.execute("SELECT last_seq FROM inv_shop_seq WHERE shop_id=%s",
                    (shop_id,))
        row = cur.fetchone()
        as_of_seq = row[0] if row else 0
        cur.execute("SELECT phase, redirect_cluster, migration_id, barrier_seq "
                    "FROM inv_shop_route WHERE shop_id=%s", (shop_id,))
        route = cur.fetchone()
        conn.commit()
        return {"shop_id": shop_id, "name": shop[0],
                "locations": locations, "as_of_seq": as_of_seq,
                "route": ({"phase": route[0],
                           "redirect_cluster": route[1],
                           "migration_id": route[2],
                           "barrier_seq": route[3]} if route else None)}
    finally:
        conn.close()


def _row_to_transfer(row: Tuple[Any, ...]) -> Dict[str, Any]:
    (seq, request_id, frm, to, qty, status, reason, result,
     created_at, shop_id) = row
    result = _as_dict(result)
    return {"shop_id": shop_id, "request_id": request_id, "seq": seq,
            "from_location": frm, "to_location": to, "quantity": qty,
            "status": status, "reason": reason, "result": result,
            "created_at": created_at.isoformat() if hasattr(created_at, "isoformat")
            else str(created_at)}


def get_transfer(dsn: str, shop_id: str, request_id: str) -> Optional[Dict[str, Any]]:
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("""SELECT seq,request_id,from_location,to_location,qty,
                              status,reason,result,created_at,shop_id
                       FROM inv_transfers
                       WHERE shop_id=%s AND request_id=%s""",
                    (shop_id, request_id))
        row = cur.fetchone()
        return _row_to_transfer(row) if row else None
    finally:
        conn.close()


def list_transfers(dsn: str, shop_id: str, after_seq: int = 0,
                   limit: int = 100) -> List[Dict[str, Any]]:
    limit = max(1, min(int(limit), 1000))
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("""SELECT seq,request_id,from_location,to_location,qty,
                              status,reason,result,created_at,shop_id
                       FROM inv_transfers
                       WHERE shop_id=%s AND seq > %s
                       ORDER BY seq LIMIT %s""",
                    (shop_id, int(after_seq), limit))
        return [_row_to_transfer(r) for r in cur.fetchall()]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# The atomic transfer operation
# ---------------------------------------------------------------------------

def _balances(cur, shop_id: str) -> List[Dict[str, Any]]:
    cur.execute("""SELECT l.location, l.opening_qty, COALESCE(s.qty,l.opening_qty)
                   FROM inv_locations l
                   LEFT JOIN inv_stock s
                     ON s.shop_id=l.shop_id AND s.location=l.location
                   WHERE l.shop_id=%s ORDER BY l.location""", (shop_id,))
    return [{"location": code, "opening_qty": opening, "qty": qty}
            for code, opening, qty in cur.fetchall()]


def _canonical_result(req: TransferRequest, seq: int, status: str,
                      reason: Optional[str], balances: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {
        "shop_id": req.shop_id,
        "request_id": req.request_id,
        "seq": seq,
        "status": status,
        "reason": reason,
        "transfer": {"from_location": req.from_location,
                     "to_location": req.to_location,
                     "quantity": req.quantity},
        "balances": balances,
        "committed_at": _now_iso(),
    }


def _stored_result(row: Tuple[Any, ...]) -> Dict[str, Any]:
    return _as_dict(row[3])


def process_transfer(dsn: str, cluster_id: str,
                     req: TransferRequest) -> Dict[str, Any]:
    """Execute one transfer.

    Returns ``{"kind": "result", "replay": bool, "result": ...}`` or
    ``{"kind": "fenced", "redirect_cluster": ..., "migration_id": ...}``.
    Domain problems raise :class:`InventoryError`.
    """
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SET lock_timeout = '5s'")
        cur.execute("SET statement_timeout = '9s'")

        # 1) Migration fence / per-shop serialization point.  Every transfer
        #    takes this row lock first, so the migrator's cut transaction
        #    linearizes against the whole shop's write stream.
        cur.execute("""SELECT phase, redirect_cluster, migration_id
                       FROM inv_shop_route WHERE shop_id=%s FOR UPDATE""",
                    (req.shop_id,))
        fence = cur.fetchone()
        if fence is not None and fence[0] == "cut":
            conn.rollback()
            return {"kind": "fenced", "cluster_id": cluster_id,
                    "redirect_cluster": fence[1],
                    "migration_id": fence[2]}

        # 2) Idempotency: the first processed outcome is authoritative.
        cur.execute("""SELECT seq, status, reason, result,
                              from_location, to_location, qty
                       FROM inv_transfers
                       WHERE shop_id=%s AND request_id=%s FOR UPDATE""",
                    (req.shop_id, req.request_id))
        existing = cur.fetchone()
        if existing is not None:
            seq, status, reason, result, frm, to, qty = existing
            if (frm, to, qty) != req.content_tuple():
                conn.rollback()
                raise RequestContentMismatch(
                    "request_id {0!r} was already processed with different "
                    "content".format(req.request_id),
                    {"request_id": req.request_id,
                     "first": {"from_location": frm, "to_location": to,
                               "quantity": qty, "seq": seq, "status": status},
                     "new": {"from_location": req.from_location,
                             "to_location": req.to_location,
                             "quantity": req.quantity}})
            conn.commit()
            return {"kind": "result", "cluster_id": cluster_id,
                    "replay": True, "result": _as_dict(result)}

        # 3) Location validation (codes belong to this shop).
        cur.execute("SELECT location FROM inv_locations WHERE shop_id=%s",
                    (req.shop_id,))
        known = {r[0] for r in cur.fetchall()}
        if not known:
            conn.rollback()
            raise ShopNotFound("unknown shop {0!r}".format(req.shop_id),
                               {"shop_id": req.shop_id})
        missing = [c for c in (req.from_location, req.to_location)
                   if c not in known]
        if missing:
            conn.rollback()
            raise LocationNotFound("unknown location(s) for shop",
                                   {"shop_id": req.shop_id,
                                    "unknown_locations": missing,
                                    "known_locations": sorted(known)})

        # 4) Gap-free per-shop sequence (consumed by every processed request,
        #    successes and business rejections alike).
        cur.execute("""INSERT INTO inv_shop_seq(shop_id,last_seq) VALUES(%s,1)
                       ON CONFLICT (shop_id) DO UPDATE
                         SET last_seq = inv_shop_seq.last_seq + 1
                       RETURNING last_seq""", (req.shop_id,))
        seq = int(cur.fetchone()[0])

        # 5) Lock the source balance and decide.
        cur.execute("""SELECT qty FROM inv_stock
                       WHERE shop_id=%s AND location=%s FOR UPDATE""",
                    (req.shop_id, req.from_location))
        srow = cur.fetchone()
        source_qty = int(srow[0]) if srow is not None else 0

        if source_qty < req.quantity:
            balances = _balances(cur, req.shop_id)
            result = _canonical_result(
                req, seq, "rejected_insufficient", "insufficient_stock",
                balances)
            cur.execute("""INSERT INTO inv_transfers
                (shop_id,request_id,seq,from_location,to_location,qty,
                 status,reason,result)
                VALUES (%s,%s,%s,%s,%s,%s,'rejected_insufficient',
                        'insufficient_stock',%s)""",
                (req.shop_id, req.request_id, seq, req.from_location,
                 req.to_location, req.quantity, _jsonb(result)))
            conn.commit()
            return {"kind": "result", "cluster_id": cluster_id,
                    "replay": False, "result": result}

        # 6) Apply both legs atomically.
        cur.execute("""UPDATE inv_stock SET qty = qty - %s
                       WHERE shop_id=%s AND location=%s""",
                    (req.quantity, req.shop_id, req.from_location))
        cur.execute("""UPDATE inv_stock SET qty = qty + %s
                       WHERE shop_id=%s AND location=%s""",
                    (req.quantity, req.shop_id, req.to_location))
        cur.execute("""INSERT INTO inv_movements
                        (shop_id,seq,request_id,location,delta)
                        VALUES (%s,%s,%s,%s,%s), (%s,%s,%s,%s,%s)""",
                    (req.shop_id, seq, req.request_id, req.from_location,
                     -req.quantity,
                     req.shop_id, seq, req.request_id, req.to_location,
                     req.quantity))
        balances = _balances(cur, req.shop_id)
        result = _canonical_result(req, seq, "committed", None, balances)
        cur.execute("""INSERT INTO inv_transfers
            (shop_id,request_id,seq,from_location,to_location,qty,
             status,reason,result)
            VALUES (%s,%s,%s,%s,%s,%s,'committed',NULL,%s)""",
            (req.shop_id, req.request_id, seq, req.from_location,
             req.to_location, req.quantity, _jsonb(result)))
        conn.commit()
        return {"kind": "result", "cluster_id": cluster_id,
                "replay": False, "result": result}
    except psycopg2.errors.UniqueViolation:
        # A concurrent request with the same (shop, request_id) won the race;
        # its transaction is the authoritative first processing.
        conn.rollback()
        existing = get_transfer(dsn, req.shop_id, req.request_id)
        if existing is None:
            raise
        return {"kind": "result", "cluster_id": cluster_id,
                "replay": True, "result": existing["result"]}
    finally:
        conn.close()


def read_existing_result(dsn: str, shop_id: str,
                         request_id: str) -> Optional[Dict[str, Any]]:
    row = get_transfer(dsn, shop_id, request_id)
    return row["result"] if row else None


# ---------------------------------------------------------------------------
# Migration support
# ---------------------------------------------------------------------------

def fetch_transfer_rows(dsn: str, shop_id: str, after_seq: int = 0,
                        limit: int = 1000) -> List[Dict[str, Any]]:
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("""SELECT seq, request_id, from_location, to_location,
                              qty, status, reason, result, created_at
                       FROM inv_transfers
                       WHERE shop_id=%s AND seq > %s
                       ORDER BY seq LIMIT %s""",
                    (shop_id, int(after_seq), int(limit)))
        rows = []
        for seq, rid, frm, to, qty, status, reason, result, created_at in cur.fetchall():
            rows.append({"shop_id": shop_id, "seq": int(seq),
                         "request_id": rid, "from_location": frm,
                         "to_location": to, "qty": int(qty),
                         "status": status, "reason": reason,
                         "result": _as_dict(result),
                         "created_at": created_at})
        return rows
    finally:
        conn.close()


def fetch_shop_master(dsn: str, shop_id: str) -> Dict[str, Any]:
    """Read shop + locations + current stock + seq from the source."""
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("SELECT shop_id,name,created_at FROM inv_shops WHERE shop_id=%s",
                    (shop_id,))
        shop = cur.fetchone()
        if shop is None:
            raise ShopNotFound("source shop {0!r} not found".format(shop_id))
        cur.execute("""SELECT location, opening_qty FROM inv_locations
                       WHERE shop_id=%s ORDER BY location""", (shop_id,))
        locations = [{"location": c, "opening_qty": int(o)}
                     for c, o in cur.fetchall()]
        cur.execute("SELECT last_seq FROM inv_shop_seq WHERE shop_id=%s",
                    (shop_id,))
        r = cur.fetchone()
        last_seq = int(r[0]) if r else 0
        conn.commit()
        return {"shop_id": shop[0], "name": shop[1],
                "created_at": shop[2], "locations": locations,
                "last_seq": last_seq}
    finally:
        conn.close()


def ensure_target_shop(dsn_target: str, master: Dict[str, Any],
                      target_cluster_id: str, migration_id: str) -> None:
    """Create the shop master data on the target and seed opening stock."""
    ensure_schema(dsn_target)
    conn = connect(dsn_target)
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO inv_shops(shop_id,name,created_at) "
                    "VALUES (%s,%s,%s) ON CONFLICT (shop_id) DO NOTHING",
                    (master["shop_id"], master["name"], master["created_at"]))
        for loc in master["locations"]:
            cur.execute("""INSERT INTO inv_locations(shop_id,location,opening_qty)
                           VALUES (%s,%s,%s)
                           ON CONFLICT (shop_id,location) DO NOTHING""",
                        (master["shop_id"], loc["location"], loc["opening_qty"]))
            cur.execute("""INSERT INTO inv_stock(shop_id,location,qty)
                           VALUES (%s,%s,%s)
                           ON CONFLICT (shop_id,location) DO NOTHING""",
                        (master["shop_id"], loc["location"],
                         loc["opening_qty"]))
        cur.execute("""INSERT INTO inv_shop_seq(shop_id,last_seq) VALUES(%s,0)
                       ON CONFLICT (shop_id) DO NOTHING""",
                    (master["shop_id"],))
        cur.execute("""INSERT INTO inv_shop_route(shop_id,phase,migration_id)
                       VALUES(%s,'active',%s)
                       ON CONFLICT (shop_id) DO UPDATE
                         SET phase='active', migration_id=EXCLUDED.migration_id""",
                    (master["shop_id"], migration_id))
        conn.commit()
    finally:
        conn.close()


def replay_transfer_row(dsn_target: str, row: Dict[str, Any]) -> bool:
    """Apply one verbatim source row to the target.

    The transfer row (with its original seq and stored first result) is
    inserted idempotently; committed rows additionally replay their two
    stock legs and movement audit rows.  Returns True if the transfer row
    was newly inserted.
    """
    conn = connect(dsn_target)
    try:
        cur = conn.cursor()
        cur.execute("""INSERT INTO inv_transfers
            (shop_id,request_id,seq,from_location,to_location,qty,status,
             reason,result,created_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (shop_id,request_id) DO NOTHING""",
            (row["shop_id"], row["request_id"], row["seq"],
             row["from_location"], row["to_location"], row["qty"],
             row["status"], row["reason"], json.dumps(row["result"],
                                                       ensure_ascii=False),
             row["created_at"]))
        inserted = cur.rowcount == 1
        if inserted and row["status"] == "committed":
            cur.execute("""UPDATE inv_stock SET qty = qty - %s
                           WHERE shop_id=%s AND location=%s""",
                        (row["qty"], row["shop_id"], row["from_location"]))
            cur.execute("""UPDATE inv_stock SET qty = qty + %s
                           WHERE shop_id=%s AND location=%s""",
                        (row["qty"], row["shop_id"], row["to_location"]))
            cur.execute("""INSERT INTO inv_movements
                            (shop_id,seq,request_id,location,delta)
                            VALUES (%s,%s,%s,%s,%s),(%s,%s,%s,%s,%s)""",
                        (row["shop_id"], row["seq"], row["request_id"],
                         row["from_location"], -row["qty"],
                         row["shop_id"], row["seq"], row["request_id"],
                         row["to_location"], row["qty"]))
        cur.execute("""INSERT INTO inv_shop_seq(shop_id,last_seq) VALUES(%s,%s)
                       ON CONFLICT (shop_id) DO UPDATE
                         SET last_seq=GREATEST(inv_shop_seq.last_seq,
                                               EXCLUDED.last_seq)""",
                    (row["shop_id"], row["seq"]))
        conn.commit()
        return inserted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def fence_cut_source(dsn_source: str, shop_id: str, migration_id: str,
                     target_cluster_id: str) -> int:
    """Linearize the cut against the source write stream.

    Takes the shop route row lock (which every transfer transaction holds
    first), records the barrier sequence (all committed/processed seq up to
    this instant), and marks the source shop ``cut`` so stale entry instances
    redirect to the target.  Returns the barrier seq.
    """
    conn = connect(dsn_source)
    try:
        cur = conn.cursor()
        cur.execute("SET lock_timeout = '10s'")
        cur.execute("""SELECT phase FROM inv_shop_route
                       WHERE shop_id=%s FOR UPDATE""", (shop_id,))
        if cur.fetchone() is None:
            cur.execute("""INSERT INTO inv_shop_route(shop_id,phase)
                           VALUES(%s,'active') ON CONFLICT DO NOTHING""",
                        (shop_id,))
            cur.execute("""SELECT phase FROM inv_shop_route
                           WHERE shop_id=%s FOR UPDATE""", (shop_id,))
        cur.execute("SELECT last_seq FROM inv_shop_seq WHERE shop_id=%s FOR UPDATE",
                    (shop_id,))
        seq_row = cur.fetchone()
        barrier = int(seq_row[0]) if seq_row else 0
        cur.execute("""UPDATE inv_shop_route
                       SET phase='cut', redirect_cluster=%s,
                           migration_id=%s, barrier_seq=%s, updated_at=now()
                       WHERE shop_id=%s""",
                    (target_cluster_id, migration_id, barrier, shop_id))
        conn.commit()
        return barrier
    finally:
        conn.close()


def route_state(dsn: str, shop_id: str) -> Optional[Dict[str, Any]]:
    conn = connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("""SELECT phase, redirect_cluster, migration_id, barrier_seq
                       FROM inv_shop_route WHERE shop_id=%s""", (shop_id,))
        r = cur.fetchone()
        if not r:
            return None
        return {"phase": r[0], "redirect_cluster": r[1],
                "migration_id": r[2], "barrier_seq": r[3]}
    finally:
        conn.close()


def cluster_is_primary(dsn: str) -> bool:
    conn = connect(dsn, timeout=5)
    try:
        cur = conn.cursor()
        cur.execute("SELECT pg_is_in_recovery()")
        return not bool(cur.fetchone()[0])
    finally:
        conn.close()


def migration_checksums(dsn_source: str, dsn_target: str, shop_id: str,
                        barrier: int) -> Dict[str, Any]:
    """Verify the copied prefix ``seq <= barrier`` on both clusters.

    The cut fence is taken before the routing file is flipped and the entry
    reloads, so once the source control row is ``cut`` the two entries may
    already transparently redirect new writes to the target (the fence
    redirect).  Those post-barrier target rows are legitimate and are not
    part of the migrated prefix; therefore the comparison is always scoped to
    ``seq <= barrier`` on BOTH sides.  Prefix balances on the target are
    computed from opening stock plus the copied committed legs (the target's
    current stock may already include post-barrier writes).
    """
    sig_sql = """
        SELECT md5(string_agg(sig, '|' ORDER BY seq)) FROM (
            SELECT seq,
                   seq::text||':'||request_id||':'||status||':'||
                   COALESCE(reason,'')||':'||qty::text||':'||
                   from_location||'->'||to_location AS sig
            FROM inv_transfers
            WHERE shop_id = %s AND seq <= %s) t"""
    prefix_balance_sql = """
        SELECT l.location,
               l.opening_qty + COALESCE(SUM(
                   CASE WHEN t.status = 'committed' THEN
                       CASE WHEN t.from_location = l.location THEN -t.qty
                            WHEN t.to_location = l.location THEN t.qty END
                   END), 0) AS prefix_qty
        FROM inv_locations l
        LEFT JOIN inv_transfers t
          ON t.shop_id = l.shop_id AND t.seq <= %s
        WHERE l.shop_id = %s
        GROUP BY l.location, l.opening_qty
        ORDER BY l.location"""

    def prefix_stats(dsn: str) -> Dict[str, Any]:
        conn = connect(dsn)
        try:
            cur = conn.cursor()
            cur.execute("SELECT count(*), COALESCE(max(seq),0) "
                        "FROM inv_transfers WHERE shop_id=%s AND seq<=%s",
                        (shop_id, barrier))
            count, max_seq = cur.fetchone()
            cur.execute(sig_sql, (shop_id, barrier))
            checksum = cur.fetchone()[0]
            cur.execute(prefix_balance_sql, (barrier, shop_id))
            prefix_balances = [{"location": c, "qty": int(q)}
                               for c, q in cur.fetchall()]
            cur.execute("""SELECT location, qty FROM inv_stock
                           WHERE shop_id=%s ORDER BY location""", (shop_id,))
            current_balances = [{"location": c, "qty": int(q)}
                                for c, q in cur.fetchall()]
            return {"prefix_count": int(count), "prefix_max_seq": int(max_seq),
                    "checksum": checksum,
                    "prefix_balances": prefix_balances,
                    "current_balances": current_balances}
        finally:
            conn.close()

    src = prefix_stats(dsn_source)
    tgt = prefix_stats(dsn_target)
    checksum_match = (src["checksum"] == tgt["checksum"] and
                      src["prefix_count"] == tgt["prefix_count"] and
                      src["prefix_max_seq"] == barrier)
    # The source is frozen at the barrier, so its current stock must equal its
    # prefix-computed stock; the target's copied prefix must reproduce exactly
    # that stock (its live stock may already include redirected post-cut writes).
    source_self_consistent = src["current_balances"] == src["prefix_balances"]
    balance_match = (source_self_consistent and
                     src["current_balances"] == tgt["prefix_balances"])
    return {"source": src, "target": tgt,
            "balance_match": balance_match,
            "checksum_match": checksum_match,
            "source_self_consistent": source_self_consistent,
            "match": checksum_match and balance_match}
