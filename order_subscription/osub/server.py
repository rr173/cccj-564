#!/usr/bin/env python3
"""Stable HTTP read entry point for order-change subscriptions.

Endpoints (all JSON, client timeouts are expected to be ~10s; this server answers
from the local durable store so reads never touch the upstream decode node):

  GET  /healthz
  GET  /api/v1/subscriptions
  POST /api/v1/subscriptions                 provision a subscription
  GET  /api/v1/subscriptions/{id}
  GET  /api/v1/subscriptions/{id}/status     decode source + handover verdict
  POST /api/v1/subscriptions/{id}/handover    switch to a registered replica (202)
  GET  /api/v1/subscriptions/{id}/handover    latest handover record/events
  GET  /api/v1/subscriptions/{id}/next?cursor=...
  POST /api/v1/subscriptions/{id}/next      {"cursor": "..."}
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import secrets
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from osub.cursor import (  # noqa: E402
    CursorError, CursorScopeMismatch, decode_cursor, opening_cursor)
from osub.engine import (  # noqa: E402
    HandoverError, ProvisioningError, PumpManager, SubscriptionNotFound)
from osub.store import Store  # noqa: E402

log = logging.getLogger("osub.server")


def load_secret(data_dir: str) -> str:
    path = os.path.join(data_dir, "service.secret")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            secret = f.read().strip()
        if secret:
            return secret
    secret = secrets.token_hex(32)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(secret + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return secret


def make_handler(manager: PumpManager, secret: str):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            log.info("%s - %s", self.address_string(), fmt % args)

        # -- helpers --------------------------------------------------------
        def _send_json(self, status: int, obj: dict, headers=None):
            body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _send_error_json(self, status: int, code: str, message: str,
                             extra: dict | None = None):
            err = {"code": code, "message": message}
            if extra:
                err.update(extra)
            self._send_json(status, {"error": err})

        def _read_json_body(self) -> dict:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            if length > 1 << 20:
                raise ValueError("request body too large")
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def _path_parts(self):
            parsed = urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            return parsed, parts

        # -- routing --------------------------------------------------------
        def do_GET(self):  # noqa: N802
            try:
                parsed, parts = self._path_parts()
                qs = parse_qs(parsed.query)
                if parts == ["healthz"]:
                    return self._send_json(200, {"ok": True,
                                                 "service": "order-subscription"})
                if parts == ["api", "v1", "subscriptions"]:
                    return self._send_json(200, {"subscriptions":
                                                 manager.store.list_subscriptions()})
                if len(parts) >= 4 and parts[0] == "api" and parts[1] == "v1" \
                        and parts[2] == "subscriptions":
                    sub_id = parts[3]
                    if len(parts) == 4:
                        sub = manager.store.get_subscription(sub_id)
                        if not sub:
                            return self._send_error_json(404,
                                                          "SUBSCRIPTION_NOT_FOUND",
                                                          "unknown subscription {0}".format(sub_id))
                        return self._send_json(200, self._subscription_view(sub))
                    if parts[4] == "status" and len(parts) == 5:
                        return self._send_json(200, manager.status(sub_id))
                    if parts[4] == "handover" and len(parts) == 5:
                        return self._send_json(200, manager.status(sub_id))
                    if parts[4] == "next" and len(parts) == 5:
                        cursor = qs.get("cursor", [""])[0]
                        return self._handle_next(sub_id, cursor)
                return self._send_error_json(404, "NOT_FOUND",
                                             "unknown route {0}".format(parsed.path))
            except CursorScopeMismatch as exc:
                return self._send_error_json(400, exc.code, str(exc),
                                             {"token_subscription": exc.token_subscription,
                                              "target_subscription": exc.target_subscription})
            except CursorError as exc:
                return self._send_error_json(400, exc.code, str(exc))
            except SubscriptionNotFound as exc:
                return self._send_error_json(404, "SUBSCRIPTION_NOT_FOUND", str(exc))
            except Exception as exc:  # noqa: BLE001
                log.exception("GET handler error")
                return self._send_error_json(500, "INTERNAL",
                                             "{0}: {1}".format(type(exc).__name__, exc))

        def do_POST(self):  # noqa: N802
            try:
                _, parts = self._path_parts()
                try:
                    body = self._read_json_body()
                except (ValueError, json.JSONDecodeError) as exc:
                    return self._send_error_json(400, "BAD_REQUEST",
                                                 "invalid JSON body: {0}".format(exc))
                if parts == ["api", "v1", "subscriptions"]:
                    return self._provision(body)
                if len(parts) == 5 and parts[0:3] == ["api", "v1", "subscriptions"]:
                    sub_id = parts[3]
                    action = parts[4]
                    if action == "handover":
                        return self._handover(sub_id, body)
                    if action == "next":
                        return self._handle_next(sub_id, body.get("cursor", ""))
                return self._send_error_json(404, "NOT_FOUND", "unknown route")
            except CursorScopeMismatch as exc:
                return self._send_error_json(400, exc.code, str(exc),
                                             {"token_subscription": exc.token_subscription,
                                              "target_subscription": exc.target_subscription})
            except CursorError as exc:
                return self._send_error_json(400, exc.code, str(exc))
            except ProvisioningError as exc:
                return self._send_error_json(400, exc.code.upper(), exc.message,
                                             {"evidence": exc.evidence})
            except HandoverError as exc:
                return self._send_error_json(400, exc.code.upper(), exc.message)
            except SubscriptionNotFound as exc:
                return self._send_error_json(404, "SUBSCRIPTION_NOT_FOUND", str(exc))
            except Exception as exc:  # noqa: BLE001
                log.exception("POST handler error")
                return self._send_error_json(500, "INTERNAL",
                                             "{0}: {1}".format(type(exc).__name__, exc))

        # -- operations -----------------------------------------------------
        def _subscription_view(self, sub: dict) -> dict:
            return {
                "id": sub["id"],
                "name": sub["name"],
                "cluster_id": sub["cluster_id"],
                "database": sub["dbname"],
                "schema": sub["schema_name"],
                "table": sub["table_name"],
                "source": sub["source"],
                "handover_state": sub["handover_state"],
                "handover_id": sub["handover_id"],
                "handover_error": sub["handover_error"],
                "replicas": json.loads(sub["replicas_json"] or "[]"),
                "opening_cursor": opening_cursor(sub["id"], secret),
                "read_url": "/api/v1/subscriptions/{0}/next".format(sub["id"]),
                "status_url": "/api/v1/subscriptions/{0}/status".format(sub["id"]),
                "created_at": sub["created_at"],
            }

        def _provision(self, body: dict):
            required = ["cluster_id", "database", "table", "primary", "replica"]
            missing = [k for k in required if not body.get(k)]
            if missing:
                return self._send_error_json(400, "MISSING_PARAMETER",
                                             "missing required fields: {0}".format(
                                                 ", ".join(missing)))
            sub = manager.provision(body, secret)
            view = self._subscription_view(sub)
            self._send_json(201, {"subscription": view,
                                 "opening_cursor": view["opening_cursor"],
                                 "read_url": view["read_url"]})

        def _handover(self, sub_id: str, body: dict):
            ref = body.get("replica_id", body.get("replica", body.get("target")))
            result = manager.start_handover(sub_id, ref)
            status = 200 if result.get("state") == "completed" and result.get("idempotent") else 202
            self._send_json(status, {"subscription_id": sub_id, **result})

        def _handle_next(self, sub_id: str, cursor_token: str):
            if manager.store.get_subscription(sub_id) is None:
                raise SubscriptionNotFound(sub_id)
            cursor = decode_cursor(cursor_token, secret, expected_subscription=sub_id)
            result = manager.read_next(sub_id, cursor.seq)
            next_seq = result["after_seq"]  # new tx seq, or unchanged q when empty
            from osub.cursor import Cursor
            next_cursor = Cursor(sub_id, next_seq).encode(secret)
            tx = result["transaction"]
            echo_cursor = cursor_token.strip() if cursor_token and cursor_token.strip() \
                else opening_cursor(sub_id, secret)
            self._send_json(200, {
                "subscription_id": sub_id,
                "cursor": echo_cursor,
                "requested_seq": cursor.seq,
                "transaction": tx,
                "next_cursor": next_cursor,
                "empty": tx is None,
                "source": result.get("source"),
            })

    return Handler


def _cursor_for_seq(sub_id: str, secret: str, seq: int) -> str:
    from osub.cursor import Cursor
    return Cursor(sub_id, seq).encode(secret)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Order change subscription API")
    parser.add_argument("--host", default=os.environ.get("OSUB_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("OSUB_PORT", "18080")))
    parser.add_argument("--data-dir", default=os.environ.get("OSUB_DATA_DIR", "/var/lib/osub"))
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr)

    store = Store(args.data_dir)
    secret = load_secret(args.data_dir)
    manager = PumpManager(store)
    handler = make_handler(manager, secret)
    httpd = ThreadingHTTPServer((args.host, args.port), handler)
    httpd.daemon_threads = True

    stop_event = threading.Event()

    def _shutdown(signum, frame):  # noqa: ARG001
        log.info("received signal %s, shutting down", signum)
        stop_event.set()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    log.info("order-subscription API listening on %s:%s data_dir=%s",
             args.host, args.port, args.data_dir)
    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        manager.stop_all()
        httpd.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
