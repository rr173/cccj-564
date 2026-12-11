#!/usr/bin/env python3
"""Minimal HTTP-aware TCP proxy used to simulate a lost handover response.

The proxy forwards every request to a Patroni REST API.  For the first
``POST /handover`` whose JSON body contains the configured ``--fault-id`` it
forwards the request, waits for the backend response (so the operation is
actually executed), and then closes the client connection *without* sending
the response.  This reproduces "the handover request response was lost" at the
transport layer.  All other traffic is relayed transparently.

The proxy is intentionally dependency-free (stdlib only).
"""
import argparse
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FaultState:
    def __init__(self, fault_id=None, log_path=None):
        self.fault_id = fault_id
        self.consumed = False
        self.lock = threading.Lock()
        self.log_path = log_path
        self.events = []

    def maybe_drop(self, method, path, body):
        if not self.fault_id or self.consumed:
            return False
        if method != 'POST' or not path.split('?')[0].rstrip('/').endswith('/handover'):
            return False
        try:
            data = json.loads(body.decode('utf-8') or '{}')
        except Exception:
            return False
        if data.get('id') != self.fault_id:
            return False
        with self.lock:
            if self.consumed:
                return False
            self.consumed = True
        event = {'at': time.time(), 'event': 'response_dropped', 'id': self.fault_id}
        self.events.append(event)
        line = json.dumps(event)
        print('FAULT_PROXY ' + line, flush=True)
        if self.log_path:
            with open(self.log_path, 'a', encoding='utf-8') as f:
                f.write(line + '\n')
        return True


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):
        pass

    def _handle(self):
        length = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(length) if length else b''
        raw_headers = []
        for key, value in self.headers.items():
            if key.lower() in ('connection', 'proxy-connection', 'keep-alive',
                               'transfer-encoding', 'content-length'):
                continue
            raw_headers.append((key, value))
        # Always ask the backend to close so we can read the full response.
        head = '{0} {1} HTTP/1.1\r\n'.format(self.command, self.path)
        for key, value in raw_headers:
            head += '{0}: {1}\r\n'.format(key, value)
        head += 'Content-Length: {0}\r\n'.format(len(body))
        head += 'Connection: close\r\n\r\n'
        request_bytes = head.encode('latin-1') + body

        drop = self.server.fault.maybe_drop(self.command, self.path, body)  # type: ignore[attr-defined]

        backend = socket.create_connection((self.server.target_host,  # type: ignore[attr-defined]
                                           self.server.target_port), timeout=15)
        try:
            backend.sendall(request_bytes)
            chunks = []
            while True:
                chunk = backend.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
            response_bytes = b''.join(chunks)
        finally:
            backend.close()

        if drop:
            # Simulate a lost response: tear down the client side immediately.
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.close_connection = True
            return

        try:
            self.wfile.write(response_bytes)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.close_connection = True

    do_GET = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle


class ProxyServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, listen_host, listen_port, target_host, target_port, fault):
        super().__init__((listen_host, listen_port), ProxyHandler)
        self.target_host = target_host
        self.target_port = target_port
        self.fault = fault


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--listen-host', default='127.0.0.1')
    parser.add_argument('--listen-port', type=int, required=True)
    parser.add_argument('--target-host', default='127.0.0.1')
    parser.add_argument('--target-port', type=int, required=True)
    parser.add_argument('--fault-id', default=None)
    parser.add_argument('--log', default=None)
    args = parser.parse_args()

    fault = FaultState(args.fault_id, args.log)
    server = ProxyServer(args.listen_host, args.listen_port,
                         args.target_host, args.target_port, fault)
    print('FAULT_PROXY listening on {0}:{1} -> {2}:{3} fault_id={4}'.format(
        args.listen_host, args.listen_port, args.target_host, args.target_port,
        args.fault_id), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
