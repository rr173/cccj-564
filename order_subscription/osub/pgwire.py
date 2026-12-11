"""Minimal, dependency-free parser for the PostgreSQL ``pgoutput`` logical
replication stream as consumed through a psycopg2 replication cursor.

Only the message kinds emitted by a publication with ``publish = 'insert'`` are
needed for the order subscription (``R`` relation, ``B`` begin, ``I`` insert,
``C`` commit).  Other message kinds are skipped defensively.

The parser is deliberately strict about framing but tolerant about unknown
future message variants: each pgoutput message is delivered as one replication
message, so a parse failure on an unexpected payload is reported to the pump
instead of corrupting the stream position.
"""
from __future__ import annotations

import datetime as _dt
import struct
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

# PostgreSQL OIDs we know how to render as JSON-native values.
OID_BOOL = 16
OID_INT8 = 20
OID_INT2 = 21
OID_INT4 = 23
OID_OID = 26
OID_FLOAT4 = 700
OID_FLOAT8 = 701
OID_NUMERIC = 1700
OID_JSON = 114
OID_JSONB = 3802
OID_UUID = 2950
OID_TIMESTAMP = 1114
OID_TIMESTAMPTZ = 1184
OID_DATE = 1082
OID_TIME = 1266
OID_TIMETZ = 1276
OID_BYTEA = 17

_PG_EPOCH = _dt.datetime(2000, 1, 1, tzinfo=_dt.timezone.utc)

UNCHANGED_TOAST = object()


class PgWireError(ValueError):
    pass


class Buffer:
    __slots__ = ("data", "pos")

    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def remaining(self) -> int:
        return len(self.data) - self.pos

    def u8(self) -> int:
        if self.pos + 1 > len(self.data):
            raise PgWireError("truncated u8 at {0}".format(self.pos))
        v = self.data[self.pos]
        self.pos += 1
        return v

    def i16(self) -> int:
        if self.pos + 2 > len(self.data):
            raise PgWireError("truncated i16")
        v = struct.unpack_from(">h", self.data, self.pos)[0]
        self.pos += 2
        return v

    def i32(self) -> int:
        if self.pos + 4 > len(self.data):
            raise PgWireError("truncated i32")
        v = struct.unpack_from(">i", self.data, self.pos)[0]
        self.pos += 4
        return v

    def i64(self) -> int:
        if self.pos + 8 > len(self.data):
            raise PgWireError("truncated i64")
        v = struct.unpack_from(">q", self.data, self.pos)[0]
        self.pos += 8
        return v

    def cstring(self) -> str:
        end = self.data.find(b"\x00", self.pos)
        if end < 0:
            raise PgWireError("unterminated cstring")
        try:
            s = self.data[self.pos:end].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PgWireError("bad utf8 cstring: {0}".format(exc)) from exc
        self.pos = end + 1
        return s

    def bytes(self, n: int) -> bytes:
        if n < 0 or self.pos + n > len(self.data):
            raise PgWireError("truncated bytes want {0}".format(n))
        v = self.data[self.pos:self.pos + n]
        self.pos += n
        return v


@dataclass
class Column:
    name: str
    oid: int
    typmod: int
    key: bool = False


@dataclass
class Relation:
    relid: int
    namespace: str
    name: str
    replica_identity: int
    columns: List[Column] = field(default_factory=list)


@dataclass
class DecodedTransaction:
    xid: int
    commit_lsn: int
    commit_lsn_text: str
    commit_time_us: Optional[int]  # microseconds since 2000-01-01 UTC (from Begin)
    end_lsn: Optional[int]
    rows: List[Dict[str, Any]]


def lsn_to_text(lsn: int) -> str:
    return "{0:X}/{1:08X}".format((lsn >> 32) & 0xFFFFFFFF, lsn & 0xFFFFFFFF)


def timestamp_us_to_iso(us: Optional[int]) -> Optional[str]:
    if us is None:
        return None
    try:
        return (_PG_EPOCH + _dt.timedelta(microseconds=us))\
            .isoformat().replace("+00:00", "Z")
    except (OverflowError, ValueError):
        return None


def decode_text_value(oid: int, text: str) -> Any:
    if oid in (OID_INT2, OID_INT4, OID_INT8, OID_OID):
        return int(text)
    if oid == OID_BOOL:
        return text == "t"
    if oid in (OID_FLOAT4, OID_FLOAT8):
        return float(text)
    if oid == OID_NUMERIC:
        # Return as float for JSON-native consumption; order amounts in the
        # workload are small two-decimal values.  Exact comparison is done on
        # the writer ledger's canonical string where needed.
        return float(text)
    if oid in (OID_JSON, OID_JSONB):
        import json
        return json.loads(text)
    # Date/time/string/uuid/bytea and everything else: keep the canonical text.
    return text


def _read_tuple(buf: Buffer, columns: List[Column]) -> Dict[str, Any]:
    n = buf.i16()
    if n != len(columns):
        # pgoutput always sends the relation's column count; a mismatch means
        # we mis-parsed or the relation definition changed mid-stream.
        raise PgWireError("tuple column count {0} != relation {1}".format(
            n, len(columns)))
    row: Dict[str, Any] = {}
    for col in columns:
        kind = buf.u8()
        if kind == ord("n"):
            row[col.name] = None
        elif kind == ord("u"):
            row[col.name] = UNCHANGED_TOAST
        elif kind in (ord("t"), ord("b")):
            length = buf.i32()
            raw = buf.bytes(length)
            if kind == ord("b"):
                # Binary mode is not requested by the pump; if a server ever
                # sends it, surface the bytes as hex rather than mis-decode.
                row[col.name] = {"__binary__": raw.hex(), "oid": col.oid}
            else:
                text = raw.decode("utf-8", errors="replace")
                row[col.name] = decode_text_value(col.oid, text)
        else:
            raise PgWireError("unknown tuple column kind {0!r}".format(chr(kind)))
    return row


class PgOutputDecoder:
    """Stateful decoder for one replication stream.

    Feed it one raw pgoutput message per call (the ``payload`` of a psycopg2
    ``ReplicationMessage``).  ``feed`` returns a :class:`DecodedTransaction`
    exactly when a ``C`` (commit) message completes a transaction that touched
    the subscribed relation; otherwise ``None``.
    """

    def __init__(self, schema: str, table: str):
        self.schema = schema
        self.table = table
        self.relations: Dict[int, Relation] = {}
        self._reset_tx()

    def _reset_tx(self) -> None:
        self.xid: Optional[int] = None
        self.begin_lsn: Optional[int] = None
        self.commit_time_us: Optional[int] = None
        self.rows: List[Dict[str, Any]] = []
        self.tx_relid: Optional[int] = None

    def _is_target(self, rel: Relation) -> bool:
        return rel.namespace == self.schema and rel.name == self.table

    def feed(self, payload: bytes) -> Optional[DecodedTransaction]:
        if not payload:
            return None
        # Defensive unwrap of a possibly-present XLogData wrapper ('w').
        if payload[0] == ord("w") and len(payload) > 25:
            payload = payload[25:]
        kind = payload[0]
        buf = Buffer(payload[1:])
        if kind == ord("R"):
            self._handle_relation(buf)
            return None
        if kind == ord("B"):
            self.begin_lsn = buf.i64()
            self.commit_time_us = buf.i64()
            self.xid = buf.i32()
            self.rows = []
            self.tx_relid = None
            return None
        if kind == ord("I"):
            self._handle_insert(buf)
            return None
        if kind == ord("C"):
            return self._handle_commit(buf)
        # U/D/T/M/S/E and any future message kinds are not used by an
        # insert-only publication; ignoring the whole framed payload is safe.
        return None

    def _handle_relation(self, buf: Buffer) -> None:
        relid = buf.i32()
        namespace = buf.cstring()
        name = buf.cstring()
        replica_identity = buf.u8()
        ncols = buf.i16()
        cols: List[Column] = []
        for _ in range(ncols):
            flags = buf.u8()
            cname = buf.cstring()
            oid = buf.i32()
            typmod = buf.i32()
            cols.append(Column(name=cname, oid=oid, typmod=typmod,
                               key=bool(flags & 0x01)))
        self.relations[relid] = Relation(relid, namespace, name,
                                         replica_identity, cols)

    def _handle_insert(self, buf: Buffer) -> None:
        relid = buf.i32()
        tuple_type = buf.u8()
        if tuple_type != ord("N"):
            raise PgWireError("unexpected insert tuple type {0}".format(
                chr(tuple_type)))
        rel = self.relations.get(relid)
        if rel is None:
            raise PgWireError("insert for unknown relation oid {0}".format(relid))
        row = _read_tuple(buf, rel.columns)
        if self._is_target(rel):
            self.tx_relid = relid
            self.rows.append(row)
        # Inserts into other relations in the same publication cannot happen
        # for a FOR TABLE publication; if they do, they are simply not kept.

    def _handle_commit(self, buf: Buffer) -> Optional[DecodedTransaction]:
        flags = buf.u8()  # noqa: F841 (commit flags, currently unused)
        commit_lsn = buf.i64()
        end_lsn = buf.i64()  # transaction end LSN
        xid = self.xid if self.xid is not None else -1
        commit_time_us = self.commit_time_us
        rows = self.rows
        was_target = bool(rows)
        self._reset_tx()
        if not was_target:
            return None
        return DecodedTransaction(
            xid=xid,
            commit_lsn=commit_lsn,
            commit_lsn_text=lsn_to_text(commit_lsn),
            commit_time_us=commit_time_us,
            end_lsn=end_lsn,
            rows=rows,
        )


def parse_lsn_text(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)
