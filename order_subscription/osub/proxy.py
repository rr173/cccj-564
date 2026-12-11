#!/usr/bin/env python3
"""TCP proxy for the subscription's PRIMARY decode path with a control API.

The subscription is provisioned with the primary endpoint pointing at this
proxy; the real Patroni primary (and the Patroni streaming replication between
primary and replica, and the order writer) are reached directly.  The chaos
step calls ``POST /control/close``: the proxy stops accepting and tears down
every relayed connection, exactly reproducing "all decode connections on the
primary are gone and the primary decode path cannot be re-established".

Control endpoints (loopback only):
  GET  /control/status
  POST /control/close
  POST /control/open
"""
from __future__ import annotations

import argparse
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Set


class DecodeProxy:
    def __init__(self, listen_host: str, listen_port: int,
                 target_host: str, target_port: int, log_path: str | None = None):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port
        self.log_path = log_path
        self.lock = threading.Lock()
        self.open = True
        self.listen_sock: socket.socket | None = None
        self.client_socks: Set[socket.socket] = set()
        self.active = 0
        self.total = 0
        self.events: list[dict] = []
        self._accept_thread: threading.Thread | None = None
        self._stop = threading.Event()

    def _event(self, kind: str, **extra) -> None:
        ev = {"at": time.time(), "event": kind, **extra}
        self.events.append(ev)
        line = json.dumps(ev, ensure_ascii=False)
        print("DECODE_PROXY " + line, flush=True)
        if self.log_path:
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(line + "\n")

    def _make_listen(self) -> socket.socket:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.listen_host, self.listen_port))
        s.listen(64)
        s.settimeout(0.5)
        return s

    def start(self) -> None:
        self.listen_sock = self._make_listen()
        self._stop.clear()
        self._accept_thread = threading.Thread(target=self._accept_loop,
                                               name="proxy-accept", daemon=True)
        self._accept_thread.start()
        self._event("proxy_listening",
                    listen="{0}:{1}".format(self.listen_host, self.listen_port),
                    target="{0}:{1}".format(self.target_host, self.target_port))

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            if not self.open or self.listen_sock is None:
                time.sleep(0.2)
                continue
            try:
                client, addr = self.listen_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    return
                time.sleep(0.2)
                continue
            with self.lock:
                self.client_socks.add(client)
                self.active += 1
                self.total += 1
            self._event("connect", peer="{0}:{1}".format(*addr), active=self.active)
            threading.Thread(target=self._relay, args=(client,),
                             name="proxy-relay", daemon=True).start()

    def _pump(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    return
                dst.sendall(data)
        except OSError:
            return
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    def _relay(self, client: socket.socket) -> None:
        upstream = None
        try:
            upstream = socket.create_connection(
                (self.target_host, self.target_port), timeout=10)
            t1 = threading.Thread(target=self._pump, args=(client, upstream),
                                  daemon=True)
            t2 = threading.Thread(target=self._pump, args=(upstream, client),
                                  daemon=True)
            t1.start(); t2.start()
            t1.join(); t2.join()
        except OSError as exc:
            self._event("upstream_error", error=str(exc))
        finally:
            for s in (client, upstream):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass
            with self.lock:
                self.client_socks.discard(client)
                self.active = max(0, self.active - 1)
            self._event("disconnect", active=self.active)

    def close_path(self) -> dict:
        with self.lock:
            self.open = False
            ls = self.listen_sock
            self.listen_sock = None
            clients = list(self.client_socks)
        if ls is not None:
            try:
                ls.close()
            except OSError:
                pass
        for c in clients:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.close()
            except OSError:
                pass
        self._event("path_closed", torn_down=len(clients), active=self.active)
        return self.status()

    def open_path(self) -> dict:
        with self.lock:
            if self.open:
                return self.status()
            try:
                self.listen_sock = self._make_listen()
                self.open = True
            except OSError as exc:
                return {"open": False, "error": str(exc)}
        self._event("path_opened")
        return self.status()

    def status(self) -> dict:
        with self.lock:
            return {"open": self.open, "active_connections": self.active,
                    "total_connections": self.total,
                    "tracked": len(self.client_socks)}

    def stop(self) -> None:
        self._stop.set()
        self.close_path()


def build_control_server(proxy: DecodeProxy, control_port: int,
                         control_host: str = "127.0.0.1") -> ThreadingHTTPServer:
    class ControlHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _reply(self, code: int, obj: dict):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            if self.path.split("?")[0] == "/control/status":
                return self._reply(200, proxy.status())
            self._reply(404, {"error": "not found"})

        def do_POST(self):  # noqa: N802
            path = self.path.split("?")[0]
            if path == "/control/close":
                return self._reply(200, proxy.close_path())
            if path == "/control/open":
                return self._reply(200, proxy.open_path())
            self._reply(404, {"error": "not found"})

    srv = ThreadingHTTPServer((control_host, control_port), ControlHandler)
    srv.daemon_threads = True
    return srv


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen-host", default="127.0.0.1")
    ap.add_argument("--listen-port", type=int, required=True)
    ap.add_argument("--target-host", default="127.0.0.1")
    ap.add_argument("--target-port", type=int, required=True)
    ap.add_argument("--control-host", default="127.0.0.1")
    ap.add_argument("--control-port", type=int, required=True)
    ap.add_argument("--log", default=None)
    args = ap.parse_args()

    proxy = DecodeProxy(args.listen_host, args.listen_port,
                        args.target_host, args.target_port, args.log)
    proxy.start()
    ctl = build_control_server(proxy, args.control_port, args.control_host)
    threading.Thread(target=ctl.serve_forever, daemon=True).start()
    print("DECODE_PROXY control on {0}:{1}".format(args.control_host,
                                                   args.control_port),
          flush=True)

    stop = threading.Event()

    def _term(*_):
        stop.set()

    import signal
    signal.signal(signal.SIGTERM, _term)
    signal.signal(signal.SIGINT, _term)
    while not stop.wait(0.5):
        pass
    proxy.stop()
    ctl.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
