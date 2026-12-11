"""Stable HTTP inventory entry (two identical instances in the topology).

The same process serves:

* the business entry used by applications/clients:
    GET  /healthz
    GET  /api/v1/shops/{shop}/inventory
    POST /api/v1/shops/{shop}/transfers
    GET  /api/v1/shops/{shop}/transfers/{request_id}
    GET  /api/v1/shops/{shop}/transfers?after_seq=&limit=
* the administrator / migration surface:
    GET  /admin/v1/clusters
    POST /admin/v1/clusters/{cid}/shops                 (provision seed data)
    POST /admin/v1/migrations                            (start online move)
    GET  /admin/v1/migrations[/{mid}]
    POST /admin/v1/migrations/{mid}/cut                 (release cut gate)
    GET  /admin/v1/shops/{shop}/routing
    GET  /admin/v1/state
    POST /admin/v1/reload                                (online config reload)

Configuration is read from the shared state directory via environment
variables (see invmig.config).  Reloading re-reads routing.json without
restarting the listening socket; SIGHUP does the same.
"""
from __future__ import annotations

import json
import os
import signal
import threading
import time
import traceback
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Optional
from urllib.parse import parse_qs, urlparse

import psycopg2

from . import db
from .config import ClusterRegistry, read_json, state_dir
from .migrator import MigrationManager, list_migrations, load_migration
from .routing import RoutingTable

# Errors that are safe to retry because every transfer is idempotent on
# (shop_id, request_id) and the per-shop fence/ledger make a repeated
# application return the stored first result instead of moving stock twice.
TRANSPORT_ERRORS = (psycopg2.OperationalError, psycopg2.InterfaceError,
                    psycopg2.errors.OperationalError, db.ClusterUnavailable)


def call_with_transport_retry(fn: Callable[[], Any], budget_s: float = 7.0,
                              max_attempts: int = 12) -> Any:
    """Run a DB-backed call, backing off through a primary transition.

    A Patroni switchover/failover leaves a short window where every offered
    node is either shutting down, refusing connections or still read-only.
    Retry the same idempotent call with capped exponential backoff inside a
    budget comfortably below the clients' 10 s timeout.
    """
    deadline = time.monotonic() + budget_s
    attempt = 0
    while True:
        try:
            return fn()
        except TRANSPORT_ERRORS as exc:
            attempt += 1
            remaining = deadline - time.monotonic()
            if attempt >= max_attempts or remaining <= 0:
                raise
            delay = min(0.2 * (2 ** (attempt - 1)), 1.0, max(0.0, remaining))
            time.sleep(delay)


class ServiceContext:
    def __init__(self, instance_id: str, registry: ClusterRegistry,
                 routing: RoutingTable):
        self.instance_id = instance_id
        self.registry = registry
        self.routing = routing
        self.manager = MigrationManager(registry, routing)
        self.started_at = time.time()


def _process_with_retry(registry: ClusterRegistry, cid: str,
                        req: db.TransferRequest) -> Dict[str, Any]:
    """Run one transfer against a cluster, retrying through a failover window.

    The retry is safe because the operation is idempotent on
    (shop_id, request_id): if an earlier attempt committed but its connection
    died, the retry returns the stored first result.
    """
    dsn = registry.dsn(cid)
    return call_with_transport_retry(
        lambda: db.process_transfer(dsn, cid, req))


def execute_transfer_via_routing(ctx: ServiceContext,
                                 req: db.TransferRequest) -> Dict[str, Any]:
    route = ctx.routing.route_for(req.shop_id)
    if route is None:
        raise db.ShopNotFound(
            "shop {0!r} has no routing entry on this instance".format(
                req.shop_id),
            {"shop_id": req.shop_id,
             "hint": "provision the shop and write routing.json"})
    cid = route["cluster_id"]
    out = _process_with_retry(ctx.registry, cid, req)
    rerouted_from: Optional[str] = None
    if out.get("kind") == "fenced":
        target = out.get("redirect_cluster")
        if not target:
            raise db.ClusterUnavailable(
                "source fenced shop {0} but did not name a redirect cluster"
                .format(req.shop_id))
        rerouted_from = cid
        cid = target
        out = _process_with_retry(ctx.registry, cid, req)
    out["_serving_cluster"] = cid
    out["_rerouted_from"] = rerouted_from
    return out


class InventoryHandler(BaseHTTPRequestHandler):
    server_version = "invmig/1.0"
    ctx: ServiceContext = None  # type: ignore[assignment]

    # -- plumbing -----------------------------------------------------------
    def log_message(self, fmt: str, *args: Any) -> None:
        try:
            print("[{0}] {1} {2}".format(
                self.ctx.instance_id if self.ctx else "entry",
                self.log_date_time_string(), fmt % args), flush=True)
        except Exception:
            pass

    def _send_json(self, status: int, payload: Dict[str, Any],
                   extra_headers: Optional[Dict[str, str]] = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Inv-Instance",
                         self.ctx.instance_id if self.ctx else "?")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def _send_error(self, exc: Exception) -> None:
        if isinstance(exc, db.InventoryError):
            status = exc.http_status
            code = exc.code
            message = exc.message
            details = exc.details
        elif isinstance(exc, (KeyError,)):
            status, code, message, details = 404, "NOT_FOUND", str(exc), {}
        elif isinstance(exc, (ValueError, json.JSONDecodeError)):
            status, code, message, details = 400, "BAD_REQUEST", str(exc), {}
        else:
            status, code = 500, "INTERNAL_ERROR"
            message = "{0}: {1}".format(type(exc).__name__, exc)
            details = {"traceback": traceback.format_exc(limit=4)}
            self.log_message("unhandled: %s", traceback.format_exc())
        self._send_json(status, {"ok": False, "error": {
            "code": code, "message": message, "details": details}})

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 1_000_000:
            raise db.ValidationError("request body too large")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise db.ValidationError("invalid JSON: {0}".format(exc))
        if not isinstance(data, dict):
            raise db.ValidationError("JSON body must be an object")
        return data

    def _path(self) -> str:
        return urlparse(self.path).path.rstrip("/") or "/"

    # -- GET routes ---------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        try:
            path = self._path()
            query = parse_qs(urlparse(self.path).query)
            if path == "/healthz":
                self._send_json(200, {"ok": True,
                                      "instance_id": self.ctx.instance_id,
                                      "epoch": self.ctx.routing.epoch,
                                      "uptime_s": round(
                                          time.time() - self.ctx.started_at, 1),
                                      "state_dir": str(state_dir())})
                return
            if path == "/" or path == "/api/v1/info":
                self._send_json(200, {"ok": True,
                                      "service": "invmig-inventory-entry",
                                      "instance_id": self.ctx.instance_id,
                                      "routes": sorted(
                                          self.ctx.routing.all_routes().keys())})
                return
            if path == "/admin/v1/clusters":
                self._handle_admin_clusters()
                return
            if path == "/admin/v1/state":
                self._send_json(200, {"ok": True,
                                      "instance_id": self.ctx.instance_id,
                                      "routing_epoch": self.ctx.routing.epoch,
                                      "routing": self.ctx.routing.snapshot(),
                                      "migrations": list_migrations()})
                return
            if path == "/admin/v1/migrations":
                self._send_json(200, {"ok": True,
                                      "migrations": list_migrations()})
                return
            if path.startswith("/admin/v1/migrations/"):
                mid = path.split("/")[4]
                rec = load_migration(mid)
                if rec is None:
                    raise db.ShopNotFound("migration {0} not found".format(mid))
                self._send_json(200, {"ok": True, "migration": rec})
                return
            if path.startswith("/admin/v1/shops/") and path.endswith("/routing"):
                shop = path.split("/")[4]
                self._handle_routing(shop)
                return
            if path.startswith("/api/v1/shops/"):
                self._handle_business_get(path, query)
                return
            self._send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": "unknown path {0}".format(path)}})
        except Exception as exc:  # noqa: BLE001
            self._send_error(exc)

    # -- POST/PUT routes ----------------------------------------------------
    def do_POST(self) -> None:  # noqa: N802
        try:
            path = self._path()
            body = self._read_json_body()
            if path == "/admin/v1/reload":
                epoch = self.ctx.routing.reload()
                self.ctx.registry.reload()
                self._send_json(200, {"ok": True, "reloaded": True,
                                      "instance_id": self.ctx.instance_id,
                                      "epoch": epoch,
                                      "routes": self.ctx.routing.all_routes()})
                return
            if path == "/admin/v1/migrations":
                self._handle_start_migration(body)
                return
            if path.startswith("/admin/v1/migrations/") and path.endswith("/cut"):
                parts = path.split("/")
                mid = parts[4]
                rec = self.ctx.manager.request_cut(mid)
                self._send_json(202, {"ok": True, "migration": rec})
                return
            if path.startswith("/admin/v1/clusters/") and path.endswith("/shops"):
                parts = path.split("/")
                cid = parts[4]
                self._handle_provision(cid, body)
                return
            if path.startswith("/api/v1/shops/") and path.endswith("/transfers"):
                shop = path.split("/")[4]
                self._handle_transfer_post(shop, body)
                return
            self._send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": "unknown path {0}".format(path)}})
        except Exception as exc:  # noqa: BLE001
            self._send_error(exc)

    def do_PUT(self) -> None:  # noqa: N802
        try:
            path = self._path()
            body = self._read_json_body()
            if path.startswith("/api/v1/shops/"):
                # Convenience provisioning through the business prefix; the
                # target cluster must be given explicitly via ?cluster_id=
                # because routing for a brand-new shop does not exist yet.
                shop = path.split("/")[4]
                q = parse_qs(urlparse(self.path).query)
                cid = (q.get("cluster_id") or [None])[0]
                if not cid:
                    raise db.ValidationError(
                        "PUT /api/v1/shops/{shop} requires ?cluster_id=<id> "
                        "for initial provisioning".format(shop=shop))
                self._handle_provision(cid, body, shop_override=shop)
                return
            self._send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": "unknown path {0}".format(path)}})
        except Exception as exc:  # noqa: BLE001
            self._send_error(exc)

    # -- handlers -----------------------------------------------------------
    def _handle_admin_clusters(self) -> None:
        clusters = []
        for cid in self.ctx.registry.ids():
            reg = self.ctx.registry.get(cid)
            nodes = []
            for n in reg.get("nodes", []):
                api_host = n.get("api_host") or "127.0.0.1"
                info = {"name": n["name"], "pg_port": n["pg_port"],
                        "api_port": n["api_port"], "api_host": api_host,
                        "patroni": None}
                try:
                    url = "http://{0}:{1}/patroni".format(
                        api_host, n["api_port"])
                    with urllib.request.urlopen(url, timeout=2) as resp:
                        info["patroni"] = json.loads(
                            resp.read().decode("utf-8") or "{}")
                except Exception as exc:  # noqa: BLE001
                    info["patroni_error"] = "{0}: {1}".format(
                        type(exc).__name__, exc)
                nodes.append(info)
            clusters.append({"id": cid, "scope": reg.get("scope"),
                             "dsn": reg.get("dsn"), "nodes": nodes})
        self._send_json(200, {"ok": True, "clusters": clusters})

    def _handle_provision(self, cid: str, body: Dict[str, Any],
                          shop_override: Optional[str] = None) -> None:
        reg = self.ctx.registry.get(cid)  # raises KeyError -> 404
        shop_id = shop_override or body.get("shop_id")
        if not isinstance(shop_id, str) or not shop_id:
            raise db.ValidationError("shop_id is required")
        name = body.get("name") or shop_id
        locations = body.get("locations")
        if not isinstance(locations, list) or not locations:
            raise db.ValidationError("locations must be a non-empty list of "
                                     "{location, opening_qty}")
        inventory = db.provision_shop(reg["dsn"], cid, shop_id, name,
                                      locations)
        self._send_json(201, {"ok": True, "provisioned": True,
                              "cluster_id": cid, "inventory": inventory})

    def _handle_start_migration(self, body: Dict[str, Any]) -> None:
        shop_id = body.get("shop_id")
        target = body.get("target_cluster_id") or body.get("target")
        if not isinstance(shop_id, str) or not shop_id:
            raise db.ValidationError("shop_id is required")
        if not isinstance(target, str) or not target:
            raise db.ValidationError("target_cluster_id is required")
        self.ctx.registry.get(target)  # validate
        auto_cut = bool(body.get("auto_cut", True))
        rec = self.ctx.manager.start(shop_id, target, auto_cut=auto_cut)
        self._send_json(202, {"ok": True, "accepted": True,
                              "migration_id": rec["migration_id"],
                              "state": rec["state"], "migration": rec})

    def _handle_routing(self, shop_id: str) -> None:
        effective = self.ctx.routing.route_for(shop_id)
        # Read the routing file fresh so the endpoint can distinguish the
        # on-disk target (written by the migrator) from this instance's
        # in-memory effective route (until an online reload).
        file_data = read_json(self.ctx.routing.path, {"routes": {}})
        file_route = (file_data.get("routes") or {}).get(shop_id)
        mig = self.ctx.manager.state_for_shop(shop_id)
        self._send_json(200, {
            "ok": True, "shop_id": shop_id,
            "instance_id": self.ctx.instance_id,
            "routing_epoch": self.ctx.routing.epoch,
            "effective_cluster_id": (effective or {}).get("cluster_id"),
            "effective_route": effective,
            "file_route": file_route,
            "migration_state": (mig or {}).get("state") if mig else None,
            "migration_id": (mig or {}).get("migration_id") if mig else None,
            "migration": mig})

    def _handle_business_get(self, path: str, query: Dict[str, list]) -> None:
        parts = path.split("/")
        # /api/v1/shops/{shop}/inventory
        if len(parts) == 6 and parts[5] == "inventory":
            shop = parts[4]
            route = self.ctx.routing.route_for(shop)
            if route is None:
                raise db.ShopNotFound("shop {0!r} has no routing".format(shop))
            inv = call_with_transport_retry(lambda: db.get_inventory(
                self.ctx.registry.dsn(route["cluster_id"]), shop))
            inv["serving_cluster"] = route["cluster_id"]
            inv["instance_id"] = self.ctx.instance_id
            self._send_json(200, {"ok": True, "inventory": inv})
            return
        # /api/v1/shops/{shop}/transfers/{request_id}
        if len(parts) == 7 and parts[5] == "transfers":
            shop, request_id = parts[4], parts[6]
            route = self.ctx.routing.route_for(shop)
            if route is None:
                raise db.ShopNotFound("shop {0!r} has no routing".format(shop))
            row = call_with_transport_retry(lambda: db.get_transfer(
                self.ctx.registry.dsn(route["cluster_id"]), shop, request_id))
            if row is None:
                raise db.ShopNotFound(
                    "transfer {0!r} not found for shop {1}".format(
                        request_id, shop),
                    {"shop_id": shop, "request_id": request_id})
            self._send_json(200, {"ok": True,
                                  "serving_cluster": route["cluster_id"],
                                  "instance_id": self.ctx.instance_id,
                                  "transfer": row["result"],
                                  "stored_seq": row["seq"],
                                  "created_at": row["created_at"]})
            return
        # /api/v1/shops/{shop}/transfers
        if len(parts) == 6 and parts[5] == "transfers":
            shop = parts[4]
            route = self.ctx.routing.route_for(shop)
            if route is None:
                raise db.ShopNotFound("shop {0!r} has no routing".format(shop))
            after = int((query.get("after_seq") or ["0"])[0])
            limit = int((query.get("limit") or ["100"])[0])
            rows = call_with_transport_retry(lambda: db.list_transfers(
                self.ctx.registry.dsn(route["cluster_id"]), shop, after, limit))
            self._send_json(200, {"ok": True,
                                  "serving_cluster": route["cluster_id"],
                                  "shop_id": shop, "transfers": rows})
            return
        self._send_json(404, {"ok": False, "error": {
            "code": "NOT_FOUND", "message": "unknown business path {0}".format(path)}})

    def _handle_transfer_post(self, shop: str, body: Dict[str, Any]) -> None:
        req = db.validate_request(body, shop)
        out = execute_transfer_via_routing(self.ctx, req)
        result = out["result"]
        cid = out["_serving_cluster"]
        payload = {"ok": True,
                   "instance_id": self.ctx.instance_id,
                   "routing_epoch": self.ctx.routing.epoch,
                   "serving_cluster": cid,
                   "rerouted_from": out.get("_rerouted_from"),
                   "idempotent_replay": bool(out.get("replay")),
                   **result}
        # Business rejection is a fully processed result and is returned with
        # HTTP 200 so retries uniformly recover the first outcome.
        self._send_json(200, payload)


def build_server(host: str, port: int, instance_id: str,
                 registry: Optional[ClusterRegistry] = None,
                 routing: Optional[RoutingTable] = None) -> ThreadingHTTPServer:
    registry = registry or ClusterRegistry.load()
    routing = routing or RoutingTable()
    ctx = ServiceContext(instance_id, registry, routing)

    handler = type("BoundInventoryHandler", (InventoryHandler,), {"ctx": ctx})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True

    def _sighup(signum, frame):  # noqa: ANN001
        try:
            epoch = routing.reload()
            registry.reload()
            print("[{0}] SIGHUP: routing reloaded epoch={1}".format(
                instance_id, epoch), flush=True)
        except Exception as exc:  # noqa: BLE001
            print("[{0}] SIGHUP reload failed: {1}".format(instance_id, exc),
                  flush=True)

    signal.signal(signal.SIGHUP, _sighup)
    return httpd


def main() -> None:
    host = os.environ.get("INVM_HTTP_HOST", "127.0.0.1")
    port = int(os.environ.get("INVM_HTTP_PORT", "18181"))
    instance_id = os.environ.get("INVM_INSTANCE_ID", "entry-1")
    httpd = build_server(host, port, instance_id)
    print("[{0}] inventory entry listening on http://{1}:{2} "
          "state_dir={3}".format(instance_id, host, port, state_dir()),
          flush=True)
    try:
        httpd.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
