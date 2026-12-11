"""Small reverse HTTP proxy with a controlled response-loss rule.

Used by the E2E to inject the exact failure from the scenario: a transfer
request is forwarded to an inventory entry and fully processed/committed,
but the HTTP response is discarded and the client connection is closed
without any response (``Remote end closed connection without response``).
The client then retries the same request id after the cutover through the
other entry.

A tiny control server (separate port) arms one-shot request-id drop rules.
"""
from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.request
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional, Set

HOP_BY_HOP = {"connection", "keep-alive", "proxy-authenticate",
              "proxy-authorization", "te", "trailers", "transfer-encoding",
              "upgrade", "content-length", "host"}


class FaultProxy:
    def __init__(self, upstream_host: str, upstream_port: int,
                 event_log: Optional[Path] = None):
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.event_log = event_log
        self._drop_ids: Set[str] = set()
        self._lock = threading.Lock()
        self.stats = {"forwarded": 0, "dropped": 0, "errors": 0}

    def arm(self, request_id: str) -> None:
        with self._lock:
            self._drop_ids.add(request_id)

    def _take_drop(self, request_id: Optional[str]) -> bool:
        if not request_id:
            return False
        with self._lock:
            if request_id in self._drop_ids:
                self._drop_ids.discard(request_id)
                return True
        return False

    def log_event(self, event: Dict[str, Any]) -> None:
        event["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"
        line = json.dumps(event, ensure_ascii=False)
        print("[fault-proxy] " + line, flush=True)
        if self.event_log:
            with open(self.event_log, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")

    def forward(self, method: str, path: str, headers, body: bytes,
                drop_request_id: Optional[str]):
        conn = HTTPConnection(self.upstream_host, self.upstream_port,
                               timeout=15)
        fwd_headers = {}
        for k, v in headers.items():
            if k.lower() in HOP_BY_HOP:
                continue
            fwd_headers[k] = v
        fwd_headers["Host"] = "{0}:{1}".format(self.upstream_host,
                                               self.upstream_port)
        fwd_headers["Connection"] = "close"
        try:
            conn.request(method, path, body=body, headers=fwd_headers)
            resp = conn.getresponse()
            upstream_body = resp.read()
            upstream_status = resp.status
            upstream_headers = [(k, v) for k, v in resp.getheaders()
                                if k.lower() not in HOP_BY_HOP]
        finally:
            conn.close()
        return upstream_status, upstream_headers, upstream_body


def make_proxy_handler(proxy: FaultProxy):
    class ProxyHandler(BaseHTTPRequestHandler):
        server_version = "inv-fault-proxy/1.0"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # quiet
            pass

        def _handle(self, method: str) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            request_id = None
            if body:
                try:
                    parsed = json.loads(body.decode("utf-8"))
                    if isinstance(parsed, dict):
                        request_id = parsed.get("request_id")
                except Exception:  # noqa: BLE001
                    request_id = None
            drop = proxy._take_drop(request_id)
            try:
                status, headers, resp_body = proxy.forward(
                    method, self.path, self.headers, body,
                    drop_request_id=request_id)
                proxy.stats["forwarded"] += 1
                if drop:
                    # The upstream has committed the transfer; destroy the
                    # client connection without returning any response.
                    proxy.stats["dropped"] += 1
                    proxy.log_event({"event": "response_dropped",
                                     "request_id": request_id,
                                     "upstream_status": status,
                                     "path": self.path})
                    try:
                        self.close_connection = True
                        self.connection.shutdown(2)  # SHUT_RDWR
                    except OSError:
                        pass
                    try:
                        self.connection.close()
                    except OSError:
                        pass
                    return
                self.send_response(status)
                for k, v in headers:
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(resp_body)
                self.close_connection = True
            except Exception as exc:  # noqa: BLE001
                proxy.stats["errors"] += 1
                proxy.log_event({"event": "proxy_error",
                                  "request_id": request_id,
                                  "error": "{0}: {1}".format(
                                      type(exc).__name__, exc)})
                try:
                    self.send_error(502, "proxy upstream error")
                except Exception:  # noqa: BLE001
                    pass

        def do_GET(self):  # noqa: N802
            self._handle("GET")

        def do_POST(self):  # noqa: N802
            self._handle("POST")

        def do_PUT(self):  # noqa: N802
            self._handle("PUT")

    return ProxyHandler


def make_control_server(proxy: FaultProxy, port: int) -> ThreadingHTTPServer:
    class ControlHandler(BaseHTTPRequestHandler):
        server_version = "inv-fault-control/1.0"

        def log_message(self, fmt, *args):
            pass

        def _json(self, status: int, obj: Dict[str, Any]) -> None:
            body = json.dumps(obj).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):  # noqa: N802
            if self.path == "/control/drop-request-id":
                length = int(self.headers.get("Content-Length") or 0)
                data = json.loads(self.rfile.read(length) or b"{}")
                rid = data.get("request_id")
                if not rid:
                    self._json(400, {"ok": False, "error": "request_id required"})
                    return
                proxy.arm(rid)
                proxy.log_event({"event": "drop_armed", "request_id": rid})
                self._json(200, {"ok": True, "armed": rid})
            elif self.path == "/control/reset":
                with proxy._lock:
                    proxy._drop_ids.clear()
                self._json(200, {"ok": True})
            else:
                self._json(404, {"ok": False})

        def do_GET(self):  # noqa: N802
            if self.path == "/control/stats":
                with proxy._lock:
                    armed = sorted(proxy._drop_ids)
                self._json(200, {"ok": True, "stats": proxy.stats,
                                 "armed": armed})
            else:
                self._json(404, {"ok": False})

    return ThreadingHTTPServer(("127.0.0.1", port), ControlHandler)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen-host", default="127.0.0.1")
    ap.add_argument("--listen-port", type=int, default=18281)
    ap.add_argument("--control-port", type=int, default=18282)
    ap.add_argument("--upstream-host", default="127.0.0.1")
    ap.add_argument("--upstream-port", type=int, default=18181)
    ap.add_argument("--event-log", default=None)
    args = ap.parse_args()

    event_log = Path(args.event_log) if args.event_log else None
    proxy = FaultProxy(args.upstream_host, args.upstream_port, event_log)
    proxy_http = ThreadingHTTPServer((args.listen_host, args.listen_port),
                                     make_proxy_handler(proxy))
    proxy_http.daemon_threads = True
    control = make_control_server(proxy, args.control_port)
    threading.Thread(target=control.serve_forever, daemon=True).start()
    print("fault proxy on {0}:{1} -> {2}:{3}; control on {4}".format(
        args.listen_host, args.listen_port, args.upstream_host,
        args.upstream_port, args.control_port), flush=True)
    try:
        proxy_http.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
