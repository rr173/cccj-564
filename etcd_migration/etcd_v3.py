"""Minimal etcd v3 HTTP/JSON client used by the Patroni DCS migration tool.

Only the small slice of the etcd v3 API needed to copy and inspect a Patroni
keyspace is implemented (KV range/put, lease grant).  The wire format is the
same JSON-over-HTTP/POST gateway that Patroni's own ``etcd3`` DCS uses:
keys and values are base64 encoded.

The module depends only on the Python standard library so the migration
operation can run from a bare operator container.
"""
from __future__ import annotations

import base64
import json
import socket
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


def b64encode(data: bytes) -> str:
    return base64.b64encode(data).decode('ascii')


def b64decode(data: Optional[str]) -> bytes:
    if not data:
        return b''
    return base64.b64decode(data.encode('ascii'))


def normalize_endpoint(endpoint: str) -> str:
    """Normalize ``host:port`` / ``http://host:port`` to ``http://host:port``."""
    endpoint = endpoint.strip().rstrip('/')
    if not endpoint.startswith(('http://', 'https://')):
        endpoint = 'http://' + endpoint
    return endpoint


def increment_last_byte(key: bytes) -> bytes:
    """Return the prefix range-end for *key* (key with its last byte + 1).

    etcd prefix scans use ``[key, range_end)``; for a prefix that ends with
    ``/`` this is the standard way to enumerate every key under it.
    """
    if not key:
        raise ValueError('cannot compute range end for empty key')
    out = bytearray(key)
    for i in range(len(out) - 1, -1, -1):
        if out[i] < 0xFF:
            out[i] += 1
            del out[i + 1:]
            return bytes(out)
    raise ValueError('key cannot be incremented (all bytes are 0xff)')


class EtcdV3Error(RuntimeError):
    """Raised when an etcd v3 request fails."""

    def __init__(self, message: str, status: Optional[int] = None, code: Optional[int] = None,
                 payload: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.payload = payload or {}


@dataclass(frozen=True)
class KeyValue:
    key: str
    value: bytes
    create_revision: int = 0
    mod_revision: int = 0
    version: int = 0
    lease: int = 0

    @property
    def value_text(self) -> str:
        return self.value.decode('utf-8', errors='replace')


class EtcdV3Client:
    """A tiny failover-capable etcd v3 client."""

    def __init__(self, endpoints: Sequence[str], timeout: float = 10.0,
                 retries: int = 3, retry_delay: float = 0.4):
        if isinstance(endpoints, str):
            endpoints = [endpoints]
        self.endpoints = [normalize_endpoint(e) for e in endpoints]
        if not self.endpoints:
            raise ValueError('at least one etcd endpoint is required')
        self.timeout = timeout
        self.retries = max(0, retries)
        self.retry_delay = retry_delay
        self._cluster_id: Optional[str] = None

    # -- low level ---------------------------------------------------------
    def _post(self, path: str, body: Optional[Dict[str, Any]] = None,
              timeout: Optional[float] = None) -> Dict[str, Any]:
        data = json.dumps(body or {}, separators=(',', ':')).encode('utf-8')
        last_exc: Optional[BaseException] = None
        for attempt in range(self.retries + 1):
            base = self.endpoints[attempt % len(self.endpoints)]
            req = urllib.request.Request(
                base + path, data=data, method='POST',
                headers={'Content-Type': 'application/json', 'User-Agent': 'patroni-etcd-migration/1.0'})
            try:
                with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                    raw = resp.read()
                    status = resp.status
                payload = json.loads(raw.decode('utf-8') or '{}')
                header = payload.get('header') or {}
                if header.get('cluster_id'):
                    self._cluster_id = str(header['cluster_id'])
                if status >= 400 or payload.get('error'):
                    raise EtcdV3Error(
                        str(payload.get('error') or payload), status=status,
                        code=payload.get('code'), payload=payload)
                return payload
            except urllib.error.HTTPError as e:
                raw = e.read().decode('utf-8', errors='replace')
                try:
                    payload = json.loads(raw or '{}')
                except ValueError:
                    payload = {'error': raw}
                # 4xx (other than 408/429) are deterministic: do not retry.
                if e.code in (408, 429) and attempt < self.retries:
                    last_exc = EtcdV3Error(raw, status=e.code, payload=payload)
                    time.sleep(self.retry_delay * (attempt + 1))
                    continue
                raise EtcdV3Error(str(payload.get('error') or raw), status=e.code,
                                  code=payload.get('code'), payload=payload) from e
            except (urllib.error.URLError, socket.timeout, ConnectionError, OSError) as e:
                last_exc = e
                if attempt >= self.retries:
                    break
                time.sleep(self.retry_delay * (attempt + 1))
        raise EtcdV3Error('cannot reach etcd endpoints {0}: {1}'.format(
            ', '.join(self.endpoints), last_exc))

    def _get(self, path: str, timeout: Optional[float] = None) -> Dict[str, Any]:
        last_exc: Optional[BaseException] = None
        for attempt in range(self.retries + 1):
            base = self.endpoints[attempt % len(self.endpoints)]
            req = urllib.request.Request(base + path, headers={'User-Agent': 'patroni-etcd-migration/1.0'})
            try:
                with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                    return json.loads(resp.read().decode('utf-8') or '{}')
            except (urllib.error.URLError, socket.timeout, ConnectionError, OSError) as e:
                last_exc = e
                if attempt >= self.retries:
                    break
                time.sleep(self.retry_delay * (attempt + 1))
        raise EtcdV3Error('cannot reach etcd endpoints {0}: {1}'.format(
            ', '.join(self.endpoints), last_exc))

    # -- cluster metadata ---------------------------------------------------
    def version(self) -> Dict[str, str]:
        return self._get('/version', timeout=5.0)

    def cluster_id(self) -> Optional[str]:
        if self._cluster_id is None:
            self.version()
        return self._cluster_id

    def ping(self) -> bool:
        try:
            self.version()
            return True
        except EtcdV3Error:
            return False

    # -- KV -----------------------------------------------------------------
    def get(self, key: str) -> Optional[KeyValue]:
        body = {'key': b64encode(key.encode('utf-8'))}
        resp = self._post('/v3/kv/range', body)
        kvs = resp.get('kvs') or []
        if not kvs:
            return None
        return self._to_kv(kvs[0])

    def range_prefix(self, prefix: str) -> List[KeyValue]:
        """Return every key whose absolute key starts with *prefix*."""
        pbytes = prefix.encode('utf-8')
        body = {
            'key': b64encode(pbytes),
            'range_end': b64encode(increment_last_byte(pbytes)),
            'sort_order': 'NONE',
            'sort_target': 'KEY',
            'limit': 0,
        }
        out: List[KeyValue] = []
        # etcd returns up to a default limit; page through with revision/key
        # cursor just in case a Patroni prefix ever holds many keys.
        while True:
            resp = self._post('/v3/kv/range', body)
            for node in resp.get('kvs') or []:
                out.append(self._to_kv(node))
            count = int(resp.get('count') or len(out))
            if len(out) >= count or not resp.get('kvs'):
                break
            last_key = b64encode(out[-1].key.encode('utf-8'))
            body = {'key': last_key, 'range_end': body['range_end'],
                    'sort_order': 'NONE', 'sort_target': 'KEY'}
        return out

    def put(self, key: str, value: Any, lease: Optional[int] = None,
            mod_revision: Optional[int] = None) -> Dict[str, Any]:
        """Put a key.

        :param value: ``str``/``bytes``/JSON-serialisable object (dumped compactly).
        :param lease: attach an existing lease id (omit for a persistent key).
        :param mod_revision: when given, perform a compare-and-swap on
            ``mod_revision`` (Patroni-style optimistic concurrency).
        """
        if isinstance(value, bytes):
            value_b = value
        elif isinstance(value, str):
            value_b = value.encode('utf-8')
        else:
            value_b = json.dumps(value, separators=(',', ':'), sort_keys=True).encode('utf-8')
        body: Dict[str, Any] = {'key': b64encode(key.encode('utf-8')),
                               'value': b64encode(value_b)}
        if lease is not None:
            body['lease'] = int(lease)
        if mod_revision is not None:
            # Transaction with a single put success path.
            txn = {
                'compare': [{'key': body['key'], 'target': 'MOD',
                             'mod_revision': str(mod_revision)}],
                'success': [{'request_put': body}],
                'failure': [],
            }
            resp = self._post('/v3/kv/txn', txn)
            if not resp.get('succeeded'):
                raise EtcdV3Error('compare-and-swap failed for key {0}'.format(key), code=12)
            return resp
        return self._post('/v3/kv/put', body)

    def put_if_absent(self, key: str, value: Any) -> bool:
        """Create *key* only if it does not exist. Returns True when created."""
        key_b = b64encode(key.encode('utf-8'))
        value_b = value if isinstance(value, bytes) else (
            value.encode('utf-8') if isinstance(value, str)
            else json.dumps(value, separators=(',', ':')).encode('utf-8'))
        txn = {
            'compare': [{'key': key_b, 'target': 'CREATE', 'create_revision': '0'}],
            'success': [{'request_put': {'key': key_b, 'value': b64encode(value_b)}}],
            'failure': [],
        }
        resp = self._post('/v3/kv/txn', txn)
        return bool(resp.get('succeeded'))

    def delete_prefix(self, prefix: str) -> int:
        pbytes = prefix.encode('utf-8')
        body = {'key': b64encode(pbytes), 'range_end': b64encode(increment_last_byte(pbytes))}
        resp = self._post('/v3/kv/deleterange', body)
        return int((resp.get('header') or {}).get('revision', 0) and resp.get('deleted', 0) or 0)

    # -- leases -------------------------------------------------------------
    def lease_grant(self, ttl: int) -> int:
        resp = self._post('/v3/lease/grant', {'TTL': int(ttl), 'ID': '0'})
        return int(resp['ID'])

    def lease_revoke(self, lease_id: int) -> None:
        with __import__('contextlib').suppress(EtcdV3Error):
            self._post('/v3/lease/revoke', {'ID': str(lease_id)})

    # -- helpers ------------------------------------------------------------
    @staticmethod
    def _to_kv(node: Dict[str, Any]) -> KeyValue:
        return KeyValue(
            key=b64decode(node.get('key')).decode('utf-8'),
            value=b64decode(node.get('value')),
            create_revision=int(node.get('create_revision') or 0),
            mod_revision=int(node.get('mod_revision') or 0),
            version=int(node.get('version') or 0),
            lease=int(node.get('lease') or 0),
        )


def prefix_for(namespace: str, scope: str) -> str:
    """Compute the Patroni ``_base_path`` (no trailing slash).

    Mirrors ``patroni.dcs.AbstractDCS.__init__``:
    ``re.sub('/+', '/', '/'.join(['', namespace or 'service', scope]))``.
    """
    ns = (namespace or 'service').strip()
    scope = (scope or '').strip('/')
    joined = '/'.join(['', ns, scope])
    while '//' in joined:
        joined = joined.replace('//', '/')
    return joined.rstrip('/') or '/'
