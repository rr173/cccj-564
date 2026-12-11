"""Concurrent workload clients for the inventory E2E.

Subcommands:

* ``stream``  -- continuous idempotent transfer generator for one shop;
* ``query``   -- continuous inventory reader alternating entry URLs;
* ``lost``    -- arm the proxy drop rule and fire one transfer (response lost);
* ``retry``   -- retry one request id directly against an entry;
* ``post``    -- run a JSON file of requests (post-cut checks / old-id replays).

Every HTTP attempt is appended as one JSON line to the ledger.  Normal stream
requests use the mandated 10 s timeout and are never retried by the client:
the entry itself is idempotent and the only cross-switch retry is the explicit
``lost``/``retry`` pair for the injected response-loss transfer.
"""
from __future__ import annotations

import argparse
import http.client
import json
import random
import socket
import time
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

CLIENT_TIMEOUT_S = 10.0


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def http_request(method: str, url: str, body: Optional[Dict[str, Any]] = None,
                  timeout: float = CLIENT_TIMEOUT_S
                  ) -> Tuple[int, Dict[str, str], bytes, float]:
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    payload = None
    headers = {"Accept": "application/json", "Connection": "close"}
    if body is not None:
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(payload))
    t0 = time.monotonic()
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        latency = (time.monotonic() - t0) * 1000.0
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, raw, latency
    finally:
        conn.close()


def post_transfer(url: str, shop: str, request_id: str, frm: str, to: str,
                   qty: int, timeout: float = CLIENT_TIMEOUT_S
                   ) -> Dict[str, Any]:
    body = {"shop_id": shop, "request_id": request_id,
            "from_location": frm, "to_location": to, "quantity": qty}
    status, headers, raw, latency = http_request("POST",
                                                 url.rstrip("/") +
                                                 "/api/v1/shops/{0}/transfers".format(
                                                     urllib.parse.quote(shop)),
                                                 body, timeout=timeout)
    try:
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except json.JSONDecodeError:
        data = {"_raw": raw.decode("utf-8", "replace")}
    return {"http_status": status, "headers": headers, "data": data,
            "latency_ms": round(latency, 2)}


def get_inventory(url: str, shop: str,
                  timeout: float = CLIENT_TIMEOUT_S) -> Dict[str, Any]:
    status, headers, raw, latency = http_request(
        "GET", url.rstrip("/") + "/api/v1/shops/{0}/inventory".format(
            urllib.parse.quote(shop)), timeout=timeout)
    try:
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except json.JSONDecodeError:
        data = {"_raw": raw.decode("utf-8", "replace")}
    return {"http_status": status, "headers": headers, "data": data,
            "latency_ms": round(latency, 2)}


class Ledger:
    def __init__(self, path: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.path, "a", encoding="utf-8")

    def write(self, record: Dict[str, Any]) -> None:
        record["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S",
                                     time.gmtime()) + ".{0:03d}Z".format(
            int((time.time() % 1) * 1000))
        self._fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        self._fh.flush()

    def close(self) -> None:
        self._fh.close()


def stop_requested(stop_file: Optional[str], deadline: float) -> bool:
    if stop_file and Path(stop_file).exists():
        return True
    return time.monotonic() >= deadline


# ---------------------------------------------------------------------------
# Workload commands
# ---------------------------------------------------------------------------

def choose_quantity(rng: random.Random, oversize_ratio: float,
                    oversize_min: int, oversize_max: int) -> int:
    if rng.random() < oversize_ratio:
        return rng.randint(oversize_min, oversize_max)
    return rng.randint(1, 30)


def cmd_stream(args: argparse.Namespace) -> int:
    rng = random.Random(args.seed)
    ledger = Ledger(args.ledger)
    deadline = time.monotonic() + args.max_seconds if args.max_seconds else \
        float("inf")
    n = 0
    errors = 0
    try:
        while not stop_requested(args.stop_file, deadline):
            n += 1
            rid = "{0}-{1:06d}".format(args.prefix, n)
            if len(args.locations) >= 2 and rng.random() < 0.5:
                frm, to = args.locations[0], args.locations[1]
            elif len(args.locations) >= 2:
                frm, to = args.locations[1], args.locations[0]
            else:
                frm, to = args.locations[0], args.locations[0]  # invalid guard
            qty = choose_quantity(rng, args.oversize_ratio,
                                  args.oversize_min, args.oversize_max)
            rec: Dict[str, Any] = {"client": args.name, "kind": "transfer",
                                   "shop_id": args.shop, "request_id": rid,
                                   "from_location": frm, "to_location": to,
                                   "quantity": qty, "attempt": 1,
                                   "url": args.base_url}
            try:
                res = post_transfer(args.base_url, args.shop, rid, frm, to,
                                    qty)
                d = res["data"]
                rec.update({"http_status": res["http_status"],
                            "latency_ms": res["latency_ms"],
                            "instance_id": d.get("instance_id"),
                            "serving_cluster": d.get("serving_cluster"),
                            "rerouted_from": d.get("rerouted_from"),
                            "idempotent_replay": d.get("idempotent_replay"),
                            "seq": d.get("seq"),
                            "status": d.get("status"),
                            "reason": d.get("reason"),
                            "balances": (d.get("balances")
                                         if isinstance(d, dict) else None),
                            "error": None})
                if res["http_status"] != 200 or not d.get("ok", False):
                    rec["outcome"] = "http_error"
                    rec["error"] = json.dumps(d, ensure_ascii=False)[:500]
                    errors += 1
                else:
                    rec["outcome"] = d.get("status", "unknown")
            except (http.client.HTTPException, socket.timeout, OSError,
                    ConnectionError) as exc:
                rec.update({"http_status": None, "outcome": "network_error",
                             "latency_ms": None,
                             "error": "{0}: {1}".format(type(exc).__name__, exc)})
                errors += 1
            ledger.write(rec)
            time.sleep(max(0.0, args.interval * (0.6 + rng.random() * 0.8)))
    finally:
        ledger.close()
    print(json.dumps({"client": args.name, "requests": n, "errors": errors,
                      "ledger": str(ledger.path)}), flush=True)
    return 0 if errors == 0 else 2


def cmd_query(args: argparse.Namespace) -> int:
    rng = random.Random(args.seed)
    ledger = Ledger(args.ledger)
    urls = args.base_urls
    deadline = time.monotonic() + args.max_seconds if args.max_seconds else \
        float("inf")
    n = 0
    errors = 0
    try:
        while not stop_requested(args.stop_file, deadline):
            n += 1
            url = urls[n % len(urls)]
            rec: Dict[str, Any] = {"client": args.name, "kind": "inventory",
                                   "shop_id": args.shop, "url": url,
                                   "request_seq": n}
            try:
                res = get_inventory(url, args.shop)
                inv = res["data"].get("inventory", {})
                rec.update({"http_status": res["http_status"],
                             "latency_ms": res["latency_ms"],
                             "instance_id": res["data"].get("instance_id"),
                             "serving_cluster": inv.get("serving_cluster"),
                             "as_of_seq": inv.get("as_of_seq"),
                             "locations": inv.get("locations"),
                             "route": inv.get("route"),
                             "error": None})
                if res["http_status"] != 200:
                    rec["outcome"] = "http_error"
                    errors += 1
                else:
                    rec["outcome"] = "ok"
            except (http.client.HTTPException, socket.timeout, OSError,
                    ConnectionError) as exc:
                rec.update({"http_status": None, "outcome": "network_error",
                             "error": "{0}: {1}".format(type(exc).__name__, exc)})
                errors += 1
            ledger.write(rec)
            time.sleep(args.interval * (0.7 + rng.random() * 0.6))
    finally:
        ledger.close()
    print(json.dumps({"client": args.name, "queries": n, "errors": errors,
                      "ledger": str(ledger.path)}), flush=True)
    return 0 if errors == 0 else 2


def _arm_drop(control_url: str, request_id: str) -> None:
    body = json.dumps({"request_id": request_id}).encode()
    parsed = urllib.parse.urlparse(control_url)
    conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1",
                                        parsed.port or 18282, timeout=5)
    try:
        conn.request("POST", "/control/drop-request-id", body=body,
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        resp.read()
    finally:
        conn.close()


def cmd_lost(args: argparse.Namespace) -> int:
    """Arm the proxy drop and fire one transfer whose response is lost."""
    ledger = Ledger(args.ledger)
    rid = args.request_id
    _arm_drop(args.control_url, rid)
    rec: Dict[str, Any] = {"client": args.name, "kind": "transfer",
                           "shop_id": args.shop, "request_id": rid,
                           "from_location": args.from_location,
                           "to_location": args.to_location,
                           "quantity": args.quantity, "attempt": 1,
                           "url": args.proxy_url, "injected": "response_loss"}
    t0 = time.monotonic()
    try:
        res = post_transfer(args.proxy_url, args.shop, rid,
                            args.from_location, args.to_location,
                            args.quantity, timeout=args.timeout)
        rec.update({"http_status": res["http_status"],
                    "latency_ms": res["latency_ms"],
                    "data": res["data"],
                    "outcome": "unexpected_response"})
    except (http.client.HTTPException, socket.timeout, OSError,
            ConnectionError) as exc:
        rec.update({"http_status": None, "latency_ms":
                    round((time.monotonic() - t0) * 1000, 2),
                    "outcome": "response_lost",
                    "error": "{0}: {1}".format(type(exc).__name__, exc)})
    ledger.write(rec)
    ledger.close()
    print(json.dumps({"request_id": rid, "outcome": rec["outcome"],
                      "error": rec.get("error")}), flush=True)
    # The expected outcome is the lost response; the server-side commit is
    # verified by the runner against PostgreSQL.
    return 0


def cmd_retry(args: argparse.Namespace) -> int:
    ledger = Ledger(args.ledger)
    rec: Dict[str, Any] = {"client": args.name, "kind": "transfer",
                           "shop_id": args.shop, "request_id": args.request_id,
                           "from_location": args.from_location,
                           "to_location": args.to_location,
                           "quantity": args.quantity, "attempt": args.attempt,
                           "url": args.base_url, "injected": args.note}
    try:
        res = post_transfer(args.base_url, args.shop, args.request_id,
                            args.from_location, args.to_location,
                            args.quantity, timeout=args.timeout)
        d = res["data"]
        rec.update({"http_status": res["http_status"],
                    "latency_ms": res["latency_ms"],
                    "instance_id": d.get("instance_id"),
                    "serving_cluster": d.get("serving_cluster"),
                    "rerouted_from": d.get("rerouted_from"),
                    "idempotent_replay": d.get("idempotent_replay"),
                    "seq": d.get("seq"), "status": d.get("status"),
                    "reason": d.get("reason"),
                    "balances": d.get("balances"), "outcome": d.get("status"),
                    "error": None})
    except (http.client.HTTPException, socket.timeout, OSError,
            ConnectionError) as exc:
        rec.update({"http_status": None, "outcome": "network_error",
                    "error": "{0}: {1}".format(type(exc).__name__, exc)})
    ledger.write(rec)
    ledger.close()
    print(json.dumps({"request_id": args.request_id,
                      "outcome": rec.get("outcome"),
                      "serving_cluster": rec.get("serving_cluster"),
                      "seq": rec.get("seq"), "replay": rec.get(
                          "idempotent_replay")}, ensure_ascii=False),
          flush=True)
    return 0 if rec.get("outcome") in ("committed",
                                        "rejected_insufficient") else 2


def cmd_post_batch(args: argparse.Namespace) -> int:
    """Replay a JSON list of request specs (post-cut checks)."""
    specs = json.loads(Path(args.requests_file).read_text(encoding="utf-8"))
    ledger = Ledger(args.ledger)
    errors = 0
    for i, spec in enumerate(specs):
        rec = {"client": args.name, "kind": "transfer", "batch_index": i,
               "url": args.base_url, "attempt": 1, **spec}
        try:
            res = post_transfer(args.base_url, spec["shop_id"],
                                spec["request_id"], spec["from_location"],
                                spec["to_location"], spec["quantity"])
            d = res["data"]
            rec.update({"http_status": res["http_status"],
                        "latency_ms": res["latency_ms"],
                        "instance_id": d.get("instance_id"),
                        "serving_cluster": d.get("serving_cluster"),
                        "rerouted_from": d.get("rerouted_from"),
                        "idempotent_replay": d.get("idempotent_replay"),
                        "seq": d.get("seq"), "status": d.get("status"),
                        "reason": d.get("reason"),
                        "balances": d.get("balances"),
                        "outcome": d.get("status")})
            if res["http_status"] != 200:
                errors += 1
        except (http.client.HTTPException, socket.timeout, OSError,
                ConnectionError) as exc:
            rec.update({"outcome": "network_error",
                        "error": "{0}: {1}".format(type(exc).__name__, exc)})
            errors += 1
        ledger.write(rec)
        time.sleep(args.interval)
    ledger.close()
    print(json.dumps({"batch": args.name, "sent": len(specs),
                      "errors": errors}), flush=True)
    return 0 if errors == 0 else 2


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="invmig.workload")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("stream")
    s.add_argument("--name", required=True)
    s.add_argument("--base-url", required=True)
    s.add_argument("--shop", required=True)
    s.add_argument("--prefix", required=True)
    s.add_argument("--locations", nargs="+", default=["L1", "L2"])
    s.add_argument("--ledger", required=True)
    s.add_argument("--seed", type=int, default=1)
    s.add_argument("--interval", type=float, default=0.15)
    s.add_argument("--max-seconds", type=float, default=0)
    s.add_argument("--stop-file", default=None)
    s.add_argument("--oversize-ratio", type=float, default=0.12)
    s.add_argument("--oversize-min", type=int, default=10_000_000)
    s.add_argument("--oversize-max", type=int, default=50_000_000)
    s.set_defaults(func=cmd_stream)

    q = sub.add_parser("query")
    q.add_argument("--name", required=True)
    q.add_argument("--base-urls", nargs="+", required=True)
    q.add_argument("--shop", required=True)
    q.add_argument("--ledger", required=True)
    q.add_argument("--seed", type=int, default=7)
    q.add_argument("--interval", type=float, default=0.2)
    q.add_argument("--max-seconds", type=float, default=0)
    q.add_argument("--stop-file", default=None)
    q.set_defaults(func=cmd_query)

    l = sub.add_parser("lost")
    l.add_argument("--name", default="special-lost")
    l.add_argument("--proxy-url", required=True)
    l.add_argument("--control-url", required=True)
    l.add_argument("--shop", required=True)
    l.add_argument("--request-id", required=True)
    l.add_argument("--from-location", required=True)
    l.add_argument("--to-location", required=True)
    l.add_argument("--quantity", type=int, required=True)
    l.add_argument("--ledger", required=True)
    l.add_argument("--timeout", type=float, default=10.0)
    l.set_defaults(func=cmd_lost)

    r = sub.add_parser("retry")
    r.add_argument("--name", default="special-retry")
    r.add_argument("--base-url", required=True)
    r.add_argument("--shop", required=True)
    r.add_argument("--request-id", required=True)
    r.add_argument("--from-location", required=True)
    r.add_argument("--to-location", required=True)
    r.add_argument("--quantity", type=int, required=True)
    r.add_argument("--ledger", required=True)
    r.add_argument("--attempt", type=int, default=2)
    r.add_argument("--note", default="post-switch retry via other entry")
    r.add_argument("--timeout", type=float, default=10.0)
    r.set_defaults(func=cmd_retry)

    p = sub.add_parser("post")
    p.add_argument("--name", required=True)
    p.add_argument("--base-url", required=True)
    p.add_argument("--requests-file", required=True)
    p.add_argument("--ledger", required=True)
    p.add_argument("--interval", type=float, default=0.05)
    p.set_defaults(func=cmd_post_batch)
    return ap


def main() -> int:
    args = build_parser().parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
