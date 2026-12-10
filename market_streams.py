"""Read-only Binance all-market WebSocket ticker feeds.

Spot uses the supported all-market mini-ticker stream (the Spot !ticker@arr
stream is deprecated). USD-M Futures uses the routed /market endpoint.
Array streams contain only symbols that changed, so updates are merged into
a per-venue cache rather than replacing the whole market snapshot.
"""
from __future__ import annotations

import json
import random
import threading
import time
from typing import Any

try:
    import websocket
except Exception:  # Keep the app importable if the optional dependency is absent.
    websocket = None

FEEDS: dict[str, dict[str, Any]] = {
    "Spot": {"connected": False, "updated_at": None, "prices": [], "error": None, "symbols": 0},
    "Futures": {"connected": False, "updated_at": None, "prices": [], "error": None, "symbols": 0},
}
_LOCK = threading.RLock()
_STARTED = False
THREADS: list[threading.Thread] = []
_PRICE_MAP: dict[str, dict[str, dict[str, Any]]] = {"Spot": {}, "Futures": {}}

# Spot !ticker@arr was deprecated by Binance. Mini-ticker is the supported
# all-market alternative. Futures ticker array belongs on the /market route.
URLS = {
    "Spot": "wss://data-stream.binance.vision/ws/!miniTicker@arr",
    "Futures": "wss://fstream.binance.com/market/ws/!ticker@arr",
}
ROTATE_AFTER_SECONDS = 23 * 60 * 60


def snapshot(mode: str) -> dict:
    with _LOCK:
        item = FEEDS.get(mode, {})
        result = dict(item)
        result["prices"] = list(_PRICE_MAP.get(mode, {}).values())
        result["symbols"] = len(_PRICE_MAP.get(mode, {}))
        return result


def _run(mode: str) -> None:
    if websocket is None:
        with _LOCK:
            FEEDS[mode]["error"] = "websocket-client dependency is not installed"
        return

    backoff = 5
    while True:
        rotate_timer = None

        def on_open(ws):
            nonlocal backoff, rotate_timer
            backoff = 5
            with _LOCK:
                FEEDS[mode]["connected"] = True
                FEEDS[mode]["error"] = None
            # Binance connections are valid for 24h. Rotate proactively at 23h.
            rotate_timer = threading.Timer(ROTATE_AFTER_SECONDS, ws.close)
            rotate_timer.daemon = True
            rotate_timer.start()

        def on_message(_ws, message):
            try:
                payload = json.loads(message)
                if not isinstance(payload, list):
                    return
                now = int(time.time() * 1000)
                with _LOCK:
                    cache = _PRICE_MAP[mode]
                    for item in payload:
                        symbol = item.get("s")
                        price = item.get("c")
                        if symbol and price:
                            cache[symbol] = {
                                "symbol": symbol,
                                "price": price,
                                "open_price": item.get("o"),
                                "price_change_percent": item.get("P"),
                                "quote_volume_24h": item.get("q"),
                                "event_time": item.get("E"),
                                "received_at": now,
                            }
                    FEEDS[mode].update(
                        connected=True,
                        updated_at=now,
                        symbols=len(cache),
                        error=None,
                    )
            except Exception as exc:
                with _LOCK:
                    FEEDS[mode]["error"] = "Ticker message parse error: " + str(exc)[:180]

        def on_error(_ws, error):
            with _LOCK:
                FEEDS[mode]["connected"] = False
                FEEDS[mode]["error"] = str(error)[:240]

        def on_close(_ws, _code, _message):
            if rotate_timer is not None:
                rotate_timer.cancel()
            with _LOCK:
                FEEDS[mode]["connected"] = False

        try:
            app = websocket.WebSocketApp(
                URLS[mode],
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            # websocket-client automatically answers Binance ping frames.
            app.run_forever(ping_interval=0, ping_timeout=None, reconnect=0)
        except Exception as exc:
            with _LOCK:
                FEEDS[mode]["connected"] = False
                FEEDS[mode]["error"] = str(exc)[:240]

        # Bounded exponential backoff with jitter; never spin on failed connects.
        delay = min(backoff, 300) * random.uniform(0.8, 1.2)
        time.sleep(delay)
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
        thread = threading.Thread(
            target=_run,
            args=(mode,),
            name="binance-" + mode.lower() + "-ticker-ws",
            daemon=True,
        )
        thread.start()
        THREADS.append(thread)
