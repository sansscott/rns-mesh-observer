"""
topology.py — Derive mesh topology graph from RNS path table.

Reads RNS.Transport.path_table directly and builds a D3-compatible
{nodes, links} graph. Peers sharing the same next_hop are siblings
at the same network cluster — that shared hop becomes the edge endpoint.
"""

import logging
from typing import Optional

from peer_store import PeerStore, PeerRecord

log = logging.getLogger(__name__)


def build_topology(store: PeerStore) -> dict:
    """
    Build a D3-compatible topology graph from the current peer store.

    Returns:
        {
            "nodes": [{"id": hash, "hops": int, "name": str|None, "lat": float|None, "lon": float|None}],
            "links": [{"source": hash, "target": hash, "interface": str, "hops": int}]
        }

    Edge semantics:
      - A peer at hops=1 is directly connected: edge from "local" → peer
      - A peer at hops=N shares a next_hop with other peers at hops=N:
        edge from next_hop → peer (if next_hop is a known peer, else from "local")
    """
    peers = store.raw()

    nodes = []
    links = []
    seen_links: set[tuple] = set()

    # Always include the local node as the root
    nodes.append({"id": "local", "hops": 0, "name": "This Node", "lat": None, "lon": None})

    for hash_hex, peer in peers.items():
        nodes.append({
            "id": hash_hex,
            "hops": peer.hops,
            "name": peer.name,
            "lat": peer.lat,
            "lon": peer.lon,
            "interface": peer.interface,
            "last_seen": peer.last_seen,
        })

        # Determine edge source
        if peer.hops <= 1 or not peer.next_hop or peer.next_hop not in peers:
            # Direct link or unknown intermediate → connect to local
            edge_key = ("local", hash_hex)
        else:
            # Connect through known next_hop
            edge_key = (peer.next_hop, hash_hex)

        if edge_key not in seen_links:
            seen_links.add(edge_key)
            links.append({
                "source": edge_key[0],
                "target": edge_key[1],
                "interface": peer.interface,
                "hops": peer.hops,
            })

    return {"nodes": nodes, "links": links}


def build_from_rns_path_table(store: PeerStore) -> dict:
    """
    Alternative: read path_table directly from RNS.Transport (if RNS is running).
    Supplements the announce-based store with any entries the store may have missed.
    """
    try:
        import RNS
        path_table = RNS.Transport.path_table
    except Exception as e:
        log.debug(f"Could not read RNS path_table: {e}")
        return build_topology(store)

    for dest_hash_bytes, entry in path_table.items():
        try:
            hash_hex = dest_hash_bytes.hex()
            hops = entry[2] if len(entry) > 2 else 0
            iface_obj = entry[5] if len(entry) > 5 else None
            interface = str(iface_obj.name) if iface_obj and hasattr(iface_obj, "name") else "unknown"
            next_hop_bytes = entry[1] if len(entry) > 1 else None
            next_hop = next_hop_bytes.hex() if isinstance(next_hop_bytes, bytes) else ""

            # Only upsert if not already known (don't overwrite GPS from announces)
            existing = store.get(hash_hex)
            if not existing:
                store.upsert(hash=hash_hex, hops=hops, interface=interface, next_hop=next_hop)
        except Exception as e:
            log.debug(f"path_table parse error: {e}")

    return build_topology(store)
