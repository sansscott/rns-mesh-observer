"""
announce_handler.py — RNS announce handler for rns-mesh-observer.

Registers with RNS.Transport to receive all announce packets. Parses
optional msgpack app_data for display name and GPS (Sideband format).
Upserts peers into PeerStore and triggers WebSocket broadcasts.
"""

import logging
import time

from peer_store import PeerStore

log = logging.getLogger(__name__)


def _parse_app_data(app_data: bytes | None) -> tuple[str | None, float | None, float | None]:
    """
    Attempt to extract (name, lat, lon) from LXMF/Sideband announce app_data.

    App data format varies by client:
      - Sideband: msgpack dict {"name": str, "lat": float, "lon": float, ...}
      - NomadNet: msgpack list [display_name, ...]
      - Other: raw bytes (ignored)

    Returns (None, None, None) if parsing fails or data is absent.
    """
    if not app_data:
        return None, None, None

    try:
        import msgpack
        data = msgpack.unpackb(app_data, raw=False)
        name = None
        lat = None
        lon = None

        if isinstance(data, dict):
            name = data.get("name") or data.get("display_name")
            lat = data.get("lat") or data.get("latitude")
            lon = data.get("lon") or data.get("longitude")
            # Sideband sometimes nests under "locator"
            if lat is None and "locator" in data:
                locator = data["locator"]
                if isinstance(locator, dict):
                    lat = locator.get("lat")
                    lon = locator.get("lon")
        elif isinstance(data, (list, tuple)) and len(data) >= 1:
            # NomadNet format: [display_name, ...]
            name = str(data[0]) if data[0] else None

        return name, lat, lon
    except Exception:
        return None, None, None


class MeshAnnounceHandler:
    """
    Registered with RNS.Transport to handle all incoming announces.
    No aspect_filter set → receives announces from all aspects.
    """

    def __init__(self, store: PeerStore):
        self.store = store

    def received_announce(self, destination_hash, announced_identity, app_data):
        import RNS

        hash_hex = destination_hash.hex()
        name, lat, lon = _parse_app_data(app_data)

        # Pull hop/interface info from the path table for this destination
        path_table = RNS.Transport.path_table
        entry = path_table.get(destination_hash)

        hops = 0
        interface = "unknown"
        next_hop = ""

        if entry:
            try:
                hops = entry[2] if len(entry) > 2 else 0
                iface_obj = entry[5] if len(entry) > 5 else None
                interface = str(iface_obj.name) if iface_obj and hasattr(iface_obj, "name") else "unknown"
                next_hop_bytes = entry[1] if len(entry) > 1 else None
                next_hop = next_hop_bytes.hex() if isinstance(next_hop_bytes, bytes) else str(next_hop_bytes or "")
            except Exception as e:
                log.debug(f"Path table parse error for {hash_hex[:16]}: {e}")

        event = self.store.upsert(
            hash=hash_hex,
            hops=hops,
            interface=interface,
            next_hop=next_hop,
            name=name,
            lat=lat,
            lon=lon,
        )
        log.debug(f"Announce [{event}]: {hash_hex[:16]}... hops={hops} iface={interface} name={name}")
