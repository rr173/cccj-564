"""In-process routing table loaded from ``routing.json``.

Each entry instance keeps its own snapshot in memory.  Reloading (HTTP admin
endpoint or SIGHUP) re-reads the file atomically swapped by the migrator.
"""
from __future__ import annotations

import threading
from copy import deepcopy
from typing import Any, Dict, Optional

from .config import atomic_write_json, read_json, routing_file


class RoutingTable:
    def __init__(self, path=None):
        self.path = path or routing_file()
        self._lock = threading.RLock()
        self._data: Dict[str, Any] = {"epoch": 0, "routes": {}}
        self.reload()

    def reload(self) -> int:
        with self._lock:
            data = read_json(self.path, {"epoch": 0, "routes": {}})
            if not isinstance(data, dict) or "routes" not in data:
                data = {"epoch": 0, "routes": {}}
            self._data = data
            return int(data.get("epoch", 0))

    @property
    def epoch(self) -> int:
        with self._lock:
            return int(self._data.get("epoch", 0))

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return deepcopy(self._data)

    def route_for(self, shop_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            route = self._data.get("routes", {}).get(shop_id)
            return deepcopy(route) if route else None

    def all_routes(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return deepcopy(self._data.get("routes", {}))

    def write_routes(self, routes: Dict[str, Dict[str, Any]],
                     epoch: Optional[int] = None) -> int:
        """Atomically replace the whole routing file (used by the migrator)."""
        with self._lock:
            if epoch is None:
                epoch = int(self._data.get("epoch", 0)) + 1
            payload = {"epoch": epoch,
                       "updated_at": _now(),
                       "routes": deepcopy(routes)}
            atomic_write_json(self.path, payload)
            self._data = payload
            return epoch

    def update_route_file(self, shop_id: str, route: Dict[str, Any]) -> int:
        """Read-modify-write the routing file without touching in-memory state."""
        with self._lock:
            data = read_json(self.path, {"epoch": 0, "routes": {}})
            routes = data.get("routes", {})
            routes[shop_id] = route
            epoch = int(data.get("epoch", 0)) + 1
            payload = {"epoch": epoch, "updated_at": _now(), "routes": routes}
            atomic_write_json(self.path, payload)
            return epoch


def _now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
