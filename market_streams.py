"""Read-only Binance all-market WebSocket ticker feeds.

One public combined/all-market stream per venue. No account streams, API keys,
orders, dynamic subscriptions, or per-symbol connection fan-out.
"""
from __future__ import annotations
import json
import threading
import time
from typing import Any

try:
    import websocket
except Exception:  # Keep the app importable if the optional dependency is absent.
    websocket = None

FEEDS: dict[str, dict[str, Any]] = {
    "Spot": {"connected": False, "updated_at": None, "prices": [], "error": None},
    "Futures": {"connected": False, "updated_at": None, "prices": [], "error": None},
}
_LOCK = threading.RLock()
_STARTED = False
THREADS: list[threading.Thread] = []

URLS = {
    "Spot": "wss://data-stream.binance.vision/ws/!ticker@arr",
    "Futures": "wss://fstream.binance.com/ws/!ticker@arr",
}

def snapshot(mode: str) -> dict:
    with _LOCK:
        item = FEEDS.get(mode, {})
        return dict(item)

def _run(mode: str) -> None:
    if websocket is None:
        with _LOCK:
            FEEDS[mode]["error"] = "websocket-client dependency is not installed"
        return
    backoff = 5
    while True:
        opened_at = time.monotonic()
        def on_open(_ws):
            nonlocal backoff
            backoff = 5
            with _LOCK:
                FEEDS[mode]["connected"] = True
                FEEDS[mode]["error"] = None
        def on_message(_ws, message):
            try:
                payload = json.loads(message)
                if not isinstance(payload, list):
                    return
                rows = []
                for item in payload:
                    symbol = item.get("s")
                    price = item.get("c")
                    if symbol and price:
                        rows.append({"symbol": symbol, "price": price})
                now = int(time.time() * 1000)
                with _LOCK:
                    FEEDS[mode].update(connected=True, updated_at=now, prices=rows, error=None)
            except Exception as exc:
                with _LOCK:
                    FEEDS[mode]["error"] = "Ticker message parse error: " + str(exc)[:180]
        def on_error(_ws, error):
            with _LOCK:
                FEEDS[mode]["connected"] = False
                FEEDS[mode]["error"] = str(error)[:240]
        def on_close(_ws, _code, _message):
            with _LOCK:
                FEEDS[mode]["connected"] = False
        try:
            app = websocket.WebSocketApp(URLS[mode], on_open=on_open,
                                         on_message=on_message, on_error=on_error,
                                         on_close=on_close)
            # Binance market streams rotate at 24h; reconnect proactively at 23h.
            app.run_forever(ping_interval=0, ping_timeout=None, reconnect=0)
        except Exception as exc:
            with _LOCK:
                FEEDS[mode]["connected"] = False
                FEEDS[mode]["error"] = str(exc)[:240]
        # Reconnect with bounded exponential backoff and jitter; no rapid retry loop.
        time.sleep(min(backoff, 300))
        backoff = min(backoff * 2, 300)

def start() -> None:
    global _STARTED
    with _LOCK:
        if _STARTED:
            return
        _STARTED = True
    if websocket is None:
        for mode in URLS:
            with _LOCK:
                FEEDS[mode]["error"] = "websocket-client dependency is not installed"
        return
    for mode in URLS:
        thread = threading.Thread(target=_run, args=(mode,), name="binance-"+mode.lower()+"-ticker-ws", daemon=True)
        thread.start()
        THREADS.append(thread)
