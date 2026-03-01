"""
api.py — FastAPI REST + WebSocket API for rns-mesh-observer.

Endpoints:
  GET  /health           → {status, peer_count, uptime_s}
  GET  /peers            → [{hash, hops, interface, last_seen, name?, lat?, lon?}]
  GET  /peers/{hash}     → single peer or 404
  GET  /topology         → {nodes:[...], links:[...]}  (D3-compatible)
  GET  /announces        → last N announce events (ring buffer)
  WS   /ws               → real-time event stream

WebSocket event types:
  {"type": "peer_new",    "data": {peer}}
  {"type": "peer_update", "data": {peer}}
  {"type": "peer_expire", "data": {"hash": "..."}}
  {"type": "announce",    "data": {hash, app_data_parsed, timestamp}}
"""

import asyncio
import json
import logging
import time
from collections import deque
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from peer_store import PeerStore
from topology import build_from_rns_path_table

log = logging.getLogger(__name__)

# Shared state — set by observer.py before starting uvicorn
_store: Optional[PeerStore] = None
_start_time: float = time.time()
_announce_buffer: deque = deque(maxlen=100)
_ws_clients: list[WebSocket] = []
_ws_lock = asyncio.Lock()

app = FastAPI(
    title="rns-mesh-observer",
    description="Real-time Reticulum network observer REST + WebSocket API",
    version="1.0.0",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def init(store: PeerStore, announce_buffer_size: int = 100):
    """Called by observer.py to inject shared state before serving."""
    global _store, _announce_buffer
    _store = store
    _announce_buffer = deque(maxlen=announce_buffer_size)

    # Wire store events → WebSocket broadcast
    store.add_listener(_on_store_event)


def _on_store_event(event_type: str, peer_data: dict):
    """Called by PeerStore on peer_new / peer_update / peer_expire."""
    msg = json.dumps({"type": event_type, "data": peer_data})
    asyncio.run_coroutine_threadsafe(_broadcast(msg), _get_loop())


def push_announce(announce_data: dict):
    """Called by announce_handler to push raw announce events to WS clients."""
    _announce_buffer.appendleft(announce_data)
    msg = json.dumps({"type": "announce", "data": announce_data})
    asyncio.run_coroutine_threadsafe(_broadcast(msg), _get_loop())


_loop: Optional[asyncio.AbstractEventLoop] = None


def set_loop(loop: asyncio.AbstractEventLoop):
    """Register the asyncio event loop (called from observer.py)."""
    global _loop
    _loop = loop


def _get_loop() -> asyncio.AbstractEventLoop:
    return _loop or asyncio.get_event_loop()


async def _broadcast(msg: str):
    """Send a message to all connected WebSocket clients."""
    async with _ws_lock:
        dead = []
        for ws in _ws_clients:
            try:
                await ws.send_text(msg)
            except Exception:
                dead.append(ws)
        for ws in dead:
            _ws_clients.remove(ws)


# ---------------------------------------------------------------------------
# REST endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    store = _store
    return {
        "status": "ok",
        "peer_count": store.count() if store else 0,
        "uptime_s": round(time.time() - _start_time, 1),
    }


@app.get("/peers")
def list_peers():
    if not _store:
        return []
    return _store.all()


@app.get("/peers/{hash}")
def get_peer(hash: str):
    if not _store:
        raise HTTPException(status_code=503, detail="Observer not initialized")
    peer = _store.get(hash)
    if not peer:
        raise HTTPException(status_code=404, detail=f"Peer {hash} not found")
    return peer


@app.get("/topology")
def topology():
    if not _store:
        return {"nodes": [], "links": []}
    return build_from_rns_path_table(_store)


@app.get("/announces")
def announces():
    return list(_announce_buffer)


# ---------------------------------------------------------------------------
# WebSocket endpoint
# ---------------------------------------------------------------------------

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    async with _ws_lock:
        _ws_clients.append(websocket)

    log.info(f"WebSocket client connected ({len(_ws_clients)} total)")

    # Send current peer snapshot on connect
    if _store:
        try:
            snapshot = json.dumps({"type": "snapshot", "data": _store.all()})
            await websocket.send_text(snapshot)
        except Exception:
            pass

    try:
        while True:
            # Keep connection alive; clients send nothing
            await asyncio.wait_for(websocket.receive_text(), timeout=30)
    except (WebSocketDisconnect, asyncio.TimeoutError):
        pass
    except Exception as e:
        log.debug(f"WebSocket error: {e}")
    finally:
        async with _ws_lock:
            if websocket in _ws_clients:
                _ws_clients.remove(websocket)
        log.info(f"WebSocket client disconnected ({len(_ws_clients)} remaining)")
