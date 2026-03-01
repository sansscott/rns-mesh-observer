#!/usr/bin/env python3
"""
observer.py — rns-mesh-observer entry point.

Runs two things concurrently:
  1. RNS (in a background thread) — registers announce handler, watches path table
  2. FastAPI/uvicorn (asyncio, main thread) — REST + WebSocket API on port 8024

Usage:
    python observer.py [--config config.yaml] [--debug]
"""

import argparse
import asyncio
import logging
import os
import signal
import sys
import threading
import time

import yaml
import uvicorn

from peer_store import PeerStore
from announce_handler import MeshAnnounceHandler
import api as api_module

log = logging.getLogger("rns-mesh-observer")


def load_config(path: str) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)

    cfg["rns"].setdefault("peer_host", "127.0.0.1")
    cfg["rns"].setdefault("peer_port", 4242)
    cfg["rns"].setdefault("config_dir", "/tmp/rns-mesh-observer")
    cfg.setdefault("observer", {})
    cfg["observer"].setdefault("port", 8024)
    cfg["observer"].setdefault("peer_expiry_minutes", 10)
    cfg["observer"].setdefault("announce_buffer_size", 100)

    return cfg


def init_rns(cfg: dict, store: PeerStore):
    """
    Initialize RNS in the calling thread. Peers with the configured rnsd TCP server.
    Registers the announce handler and starts the path-table polling loop.
    """
    import RNS

    peer_host = cfg["rns"]["peer_host"]
    peer_port = cfg["rns"]["peer_port"]
    config_dir = cfg["rns"].get("config_dir", "/tmp/rns-mesh-observer")

    os.makedirs(config_dir, exist_ok=True)

    rns_config_path = os.path.join(config_dir, "config")
    config_content = f"""[main]
  share_instance = No
  enable_transport = No

[interfaces]

  [[TCPClientInterface]]
    type = TCPClientInterface
    interface_enabled = True
    target_host = {peer_host}
    target_port = {peer_port}
"""
    with open(rns_config_path, "w") as f:
        f.write(config_content)

    log.info(f"Initializing RNS, peering with {peer_host}:{peer_port}")
    RNS.Reticulum(configdir=config_dir)
    time.sleep(2)
    log.info("RNS initialized")

    # Register announce handler
    handler = MeshAnnounceHandler(store)
    RNS.Transport.register_announce_handler(handler)
    log.info("Announce handler registered")

    # Do an initial path table scan so REST is populated immediately
    _scan_path_table(store)

    # Periodic path-table sweep + peer expiry in a background thread
    expiry_minutes = cfg["observer"]["peer_expiry_minutes"]

    def _background_loop():
        while True:
            time.sleep(30)
            _scan_path_table(store)
            expired = store.expire_stale()
            if expired:
                log.info(f"Expired {len(expired)} stale peers")

    t = threading.Thread(target=_background_loop, daemon=True)
    t.start()


def _scan_path_table(store: PeerStore):
    """Scan RNS.Transport.path_table and upsert any new entries."""
    try:
        import RNS
        path_table = RNS.Transport.path_table
        count = 0
        for dest_hash_bytes, entry in path_table.items():
            try:
                hash_hex = dest_hash_bytes.hex()
                hops = entry[2] if len(entry) > 2 else 0
                iface_obj = entry[5] if len(entry) > 5 else None
                interface = str(iface_obj.name) if iface_obj and hasattr(iface_obj, "name") else "unknown"
                next_hop_bytes = entry[1] if len(entry) > 1 else None
                next_hop = next_hop_bytes.hex() if isinstance(next_hop_bytes, bytes) else ""

                existing = store.get(hash_hex)
                if not existing:
                    store.upsert(hash=hash_hex, hops=hops, interface=interface, next_hop=next_hop)
                    count += 1
            except Exception:
                pass
        if count:
            log.info(f"Path table scan: added {count} new peers ({store.count()} total)")
    except Exception as e:
        log.warning(f"Path table scan failed: {e}")


def main():
    parser = argparse.ArgumentParser(description="Reticulum mesh observer — REST + WebSocket API")
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    args = parser.parse_args()

    level = logging.DEBUG if args.debug else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    cfg = load_config(args.config)
    expiry_minutes = cfg["observer"]["peer_expiry_minutes"]
    buffer_size = cfg["observer"]["announce_buffer_size"]
    port = cfg["observer"]["port"]

    store = PeerStore(expiry_minutes=expiry_minutes)
    api_module.init(store, announce_buffer_size=buffer_size)

    def _shutdown(sig, frame):
        log.info("Shutting down...")
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Start RNS in a background thread so asyncio can run in the main thread
    rns_thread = threading.Thread(
        target=init_rns,
        args=(cfg, store),
        daemon=True,
        name="rns-thread",
    )
    rns_thread.start()

    # Run FastAPI in the main thread (asyncio event loop)
    log.info(f"Starting API server on port {port}")

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    api_module.set_loop(loop)

    config = uvicorn.Config(
        app=api_module.app,
        host="0.0.0.0",
        port=port,
        loop="none",       # We manage the loop ourselves
        log_level="warning" if not args.debug else "debug",
    )
    server = uvicorn.Server(config)

    try:
        loop.run_until_complete(server.serve())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
