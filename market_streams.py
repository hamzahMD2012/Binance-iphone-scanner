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
_BOOK_MAP: dict[str, dict[str, dict[str, Any]]] = {"Spot": {}, "Futures": {}}
_PREMIUM_MAP: dict[str, dict[str, dict[str, Any]]] = {"Spot": {}, "Futures": {}}

# Spot !ticker@arr was deprecated by Binance. Mini-ticker is the supported
# all-market alternative. Futures ticker array belongs on the /market route.
URLS = {
    "Spot": "wss://data-stream.binance.vision/ws/!miniTicker@arr",
    "Futures": "wss://fstream.binance.com/market/stream",
}
ROTATE_AFTER_SECONDS = 23 * 60 * 60


def snapshot(mode: str) -> dict:
    with _LOCK:
        item = FEEDS.get(mode, {})
        result = dict(item)
        result["prices"] = list(_PRICE_MAP.get(mode, {}).values())
        result["symbols"] = len(_PRICE_MAP.get(mode, {}))
        now = int(time.time() * 1000)
        result["books"] = {
            symbol: {k: v for k, v in item.items() if k != "received_at"}
            for symbol, item in _BOOK_MAP.get(mode, {}).items()
            if now - int(item.get("received_at") or 0) <= 60_000
        }
        result["premiums"] = {
            symbol: {k: v for k, v in item.items() if k != "received_at"}
            for symbol, item in _PREMIUM_MAP.get(mode, {}).items()
            if now - int(item.get("received_at") or 0) <= 10_000
        }
        result["book_symbols"] = len(result["books"])
        result["premium_symbols"] = len(result["premiums"])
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
            if mode == "Futures":
                # One public market connection carries the full ticker, all-book,
                # and all-symbol mark/funding streams. No REST ticker fan-out.
                ws.send(json.dumps({
                    "method": "SUBSCRIBE",
                    "params": ["!ticker@arr", "!markPrice@arr@1s"],
                    "id": 1,
                }))
            # Binance connections are valid for 24h. Rotate proactively at 23h.
            rotate_timer = threading.Timer(ROTATE_AFTER_SECONDS, ws.close)
            rotate_timer.daemon = True
            rotate_timer.start()

        def on_message(_ws, message):
            try:
                payload = json.loads(message)
                if isinstance(payload, dict) and ("result" in payload or payload.get("id") is not None and "data" not in payload):
                    return
                data = payload.get("data", payload) if isinstance(payload, dict) else payload
                items = data if isinstance(data, list) else [data] if isinstance(data, dict) else []
                if not items:
                    return
                now = int(time.time() * 1000)
                with _LOCK:
                    cache = _PRICE_MAP[mode]
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        symbol = str(item.get("s") or "").upper()
                        event = item.get("e")
                        if not symbol:
                            continue
                        if event in ("24hrTicker", "24hrMiniTicker") or ("c" in item and "o" in item and "q" in item):
                            price = item.get("c")
                            if price:
                                cache[symbol] = {
                                    "symbol": symbol,
                                    "price": price,
                                    "open_price": item.get("o"),
                                    "price_change_percent": item.get("P"),
                                    "quote_volume_24h": item.get("q"),
                                    "event_time": item.get("E"),
                                    "received_at": now,
                                }
                        elif event == "markPriceUpdate" or ("r" in item and "p" in item and "i" in item):
                            _PREMIUM_MAP[mode][symbol] = {
                                "symbol": symbol,
                                "lastFundingRate": item.get("r"),
                                "markPrice": item.get("p"),
                                "indexPrice": item.get("i"),
                                "nextFundingTime": item.get("T"),
                                "received_at": now,
                            }
                        elif "b" in item and "a" in item and ("u" in item or event == "bookTicker"):
                            _BOOK_MAP[mode][symbol] = {
                                "symbol": symbol,
                                "bidPrice": item.get("b"),
                                "bidQty": item.get("B"),
                                "askPrice": item.get("a"),
                                "askQty": item.get("A"),
                                "received_at": now,
                            }
                    if cache:
                        FEEDS[mode].update(
                            connected=True,
                            updated_at=now,
                            symbols=len(cache),
                            error=None,
                        )
            except Exception as exc:
                with _LOCK:
                    FEEDS[mode]["error"] = "Market stream parse error: " + str(exc)[:180]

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



def _run_futures_public_book() -> None:
    """Separate Futures /public connection for the all-market book ticker stream."""
    if websocket is None:
        return
    backoff = 5
    url = "wss://fstream.binance.com/public/ws/!bookTicker"
    while True:
        timer = None
        def on_open(ws):
            nonlocal backoff, timer
            backoff = 5
            with _LOCK:
                FEEDS["Futures"]["book_connected"] = True
                FEEDS["Futures"]["book_error"] = None
            timer = threading.Timer(ROTATE_AFTER_SECONDS, ws.close)
            timer.daemon = True
            timer.start()

        def on_message(_ws, message):
            try:
                payload = json.loads(message)
                data = payload.get("data", payload) if isinstance(payload, dict) else payload
                items = data if isinstance(data, list) else [data] if isinstance(data, dict) else []
                now = int(time.time() * 1000)
                with _LOCK:
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        symbol = str(item.get("s") or "").upper()
                        if symbol and "b" in item and "a" in item:
                            _BOOK_MAP["Futures"][symbol] = {
                                "symbol": symbol,
                                "bidPrice": item.get("b"),
                                "bidQty": item.get("B"),
                                "askPrice": item.get("a"),
                                "askQty": item.get("A"),
                                "received_at": now,
                            }
            except Exception as exc:
                with _LOCK:
                    FEEDS["Futures"]["book_error"] = str(exc)[:180]

        def on_error(_ws, error):
            with _LOCK:
                FEEDS["Futures"]["book_connected"] = False
                FEEDS["Futures"]["book_error"] = str(error)[:180]

        def on_close(_ws, _code, _message):
            if timer is not None:
                timer.cancel()
            with _LOCK:
                FEEDS["Futures"]["book_connected"] = False

        try:
            app = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message,
                                         on_error=on_error, on_close=on_close)
            with _LOCK:
                FEEDS["Futures"]["book_connected"] = False
            app.run_forever(ping_interval=0, ping_timeout=None, reconnect=0)
        except Exception as exc:
            with _LOCK:
                FEEDS["Futures"]["book_connected"] = False
                FEEDS["Futures"]["book_error"] = str(exc)[:180]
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
    # USD-M book tickers are routed to /public, unlike ticker and mark-price
    # streams which belong on /market.
    book_thread = threading.Thread(
        target=_run_futures_public_book,
        name="binance-futures-book-ws",
        daemon=True,
    )
    book_thread.start()
    THREADS.append(book_thread)
