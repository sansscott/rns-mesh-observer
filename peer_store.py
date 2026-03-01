"""
peer_store.py — Thread-safe in-memory peer model for rns-mesh-observer.

Stores all known RNS peers observed via announce packets. Peers expire after
a configurable timeout if no new announce is received.
"""

import threading
import time
from dataclasses import dataclass, field, asdict
from typing import Optional


@dataclass
class PeerRecord:
    hash: str
    hops: int
    interface: str
    next_hop: str        # For topology edge derivation
    last_seen: float     # Unix timestamp
    expires: float       # Unix timestamp (last_seen + expiry window)
    name: Optional[str] = None   # Display name from LXMF announce app_data
    lat: Optional[float] = None  # GPS from Sideband announce app_data
    lon: Optional[float] = None

    def to_dict(self) -> dict:
        d = asdict(self)
        d["last_seen_ago"] = round(time.time() - self.last_seen, 1)
        d["expired"] = time.time() > self.expires
        return d


class PeerStore:
    """Thread-safe dict of {hash -> PeerRecord} with expiry support."""

    def __init__(self, expiry_minutes: int = 10):
        self._lock = threading.Lock()
        self._peers: dict[str, PeerRecord] = {}
        self._expiry_sec = expiry_minutes * 60
        # Callbacks called on the calling thread with (event_type, peer_dict)
        self._listeners: list = []

    def add_listener(self, callback):
        """Register a callback(event_type: str, peer: dict) for peer changes."""
        self._listeners.append(callback)

    def _notify(self, event_type: str, peer: PeerRecord):
        for cb in self._listeners:
            try:
                cb(event_type, peer.to_dict())
            except Exception:
                pass

    def upsert(self, hash: str, hops: int, interface: str, next_hop: str,
               name: Optional[str] = None, lat: Optional[float] = None,
               lon: Optional[float] = None) -> str:
        """
        Add or update a peer. Returns 'new' or 'updated'.
        Preserves existing GPS/name if new announce has none.
        """
        now = time.time()
        expires = now + self._expiry_sec

        with self._lock:
            existing = self._peers.get(hash)
            if existing:
                # Preserve GPS/name from earlier announce if not in this one
                existing.hops = hops
                existing.interface = interface
                existing.next_hop = next_hop
                existing.last_seen = now
                existing.expires = expires
                if name is not None:
                    existing.name = name
                if lat is not None:
                    existing.lat = lat
                if lon is not None:
                    existing.lon = lon
                self._notify("peer_update", existing)
                return "updated"
            else:
                peer = PeerRecord(
                    hash=hash, hops=hops, interface=interface, next_hop=next_hop,
                    last_seen=now, expires=expires, name=name, lat=lat, lon=lon,
                )
                self._peers[hash] = peer
                self._notify("peer_new", peer)
                return "new"

    def expire_stale(self) -> list[str]:
        """Remove peers past their expiry time. Returns list of expired hashes."""
        now = time.time()
        expired = []
        with self._lock:
            for h, peer in list(self._peers.items()):
                if now > peer.expires:
                    del self._peers[h]
                    expired.append(h)
        for h in expired:
            for cb in self._listeners:
                try:
                    cb("peer_expire", {"hash": h})
                except Exception:
                    pass
        return expired

    def get(self, hash: str) -> Optional[dict]:
        with self._lock:
            peer = self._peers.get(hash)
            return peer.to_dict() if peer else None

    def all(self) -> list[dict]:
        with self._lock:
            return [p.to_dict() for p in self._peers.values()]

    def count(self) -> int:
        with self._lock:
            return len(self._peers)

    def raw(self) -> dict[str, PeerRecord]:
        """Return a shallow copy of the internal peer dict (for topology)."""
        with self._lock:
            return dict(self._peers)
