"""Opaque, subscription-bound cursor tokens.

A cursor encodes the subscription id and the durable store sequence ``q`` of the
last processed transaction (``q=0`` is the provisioning position, before the
first transaction).  It is signed with a service-wide secret so it cannot be
tampered with.  The embedded subscription id is what makes a cursor from one
subscription unusable against another one -- the read endpoint rejects such a
token with ``CURSOR_SCOPE_MISMATCH``.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass

PREFIX = "osc1"
START_TOKEN = "start"


class CursorError(ValueError):
    code = "INVALID_CURSOR"


class CursorScopeMismatch(CursorError):
    code = "CURSOR_SCOPE_MISMATCH"

    def __init__(self, token_subscription: str, target_subscription: str):
        self.token_subscription = token_subscription
        self.target_subscription = target_subscription
        super().__init__(
            "cursor belongs to subscription {0!r} but was presented to "
            "subscription {1!r}; cursors are scoped to one subscription and "
            "cannot be used across subscriptions/clusters".format(
                token_subscription, target_subscription))


@dataclass(frozen=True)
class Cursor:
    subscription_id: str
    seq: int  # last processed sequence; 0 == provisioning cursor

    def encode(self, secret: str) -> str:
        body = json.dumps({"v": 1, "s": self.subscription_id, "q": self.seq},
                          separators=(",", ":"), sort_keys=True).encode("utf-8")
        payload = base64.urlsafe_b64encode(body).decode("ascii").rstrip("=")
        sig = hmac.new(secret.encode("utf-8"), payload.encode("ascii"),
                       hashlib.sha256).hexdigest()[:24]
        return "{0}_{1}_{2}".format(PREFIX, payload, sig)


def opening_cursor(subscription_id: str, secret: str) -> str:
    return Cursor(subscription_id, 0).encode(secret)


def _b64decode(payload: str) -> bytes:
    pad = "=" * (-len(payload) % 4)
    return base64.urlsafe_b64decode(payload + pad)


def decode_cursor(token: str, secret: str,
                  expected_subscription: str | None = None) -> Cursor:
    """Decode and verify a cursor.

    If ``expected_subscription`` is given, a token bound to another subscription
    raises :class:`CursorScopeMismatch` (a clear cross-subscription error).
    """
    if token is None:
        token = ""
    token = token.strip()
    if token == "" or token == START_TOKEN or token.upper() == "OPEN":
        if expected_subscription is None:
            raise CursorError("an explicit subscription id is required for the "
                              "start cursor")
        return Cursor(expected_subscription, 0)

    parts = token.split("_")
    # osc1_<payload>_<sig>  (payload is urlsafe-base64 and contains no '_')
    if len(parts) != 3 or parts[0] != PREFIX:
        raise CursorError("malformed cursor token")
    _, payload, sig = parts
    expected_sig = hmac.new(secret.encode("utf-8"), payload.encode("ascii"),
                            hashlib.sha256).hexdigest()[:24]
    if not hmac.compare_digest(sig, expected_sig):
        raise CursorError("cursor signature verification failed")
    try:
        body = json.loads(_b64decode(payload).decode("utf-8"))
        sub_id = body["s"]
        seq = int(body["q"])
        if body.get("v") != 1 or seq < 0:
            raise ValueError("bad cursor body")
    except Exception as exc:  # noqa: BLE001
        raise CursorError("cursor payload is unreadable: {0}".format(exc)) from exc
    if expected_subscription is not None and sub_id != expected_subscription:
        raise CursorScopeMismatch(sub_id, expected_subscription)
    return Cursor(sub_id, seq)
