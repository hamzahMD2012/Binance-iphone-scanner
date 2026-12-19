"""Bounded public WebSocket microstructure feeds; no REST calls or trading actions."""
from __future__ import annotations
import json, threading, time, random
from collections import deque
from typing import Any

try:
    import websocket
except Exception:
    websocket = None

MAX_SYMBOLS = 24
UNSUPPORTED_QUOTE_SUFFIXES = ("FDUSD", "BUSD", "TUSD", "USDP", "EUR", "TRY", "BRL", "AUD", "GBP", "BIDR", "UAH", "RUB", "ZAR", "PLN", "NGN", "IDRT", "DAI", "USTC", "USDS", "AEUR", "JPY", "MXN", "ARS", "COP", "RON", "VAI")
TRADE_RETENTION_MS = 60 * 60 * 1000
LOCK = threading.RLock()
STATE = {
    "Spot": {"connected": False, "channels": {}, "channel_health": {}, "symbols": [], "depth": {}, "trades": {}, "updated_at": None, "started_at": None, "error": None},
    "Futures": {"connected": False, "channels": {}, "channel_health": {}, "symbols": [], "depth": {}, "trades": {}, "updated_at": None, "started_at": None, "liquidations": deque(maxlen=5000), "error": None},
}
CONFIG: dict[str, dict[str, Any]] = {}
THREADS: dict[tuple[str, str], threading.Thread] = {}
SOCKETS: dict[tuple[str, str], Any] = {}

def _now_ms():
    return int(time.time() * 1000)

def _process(mode: str, data: Any):
    if isinstance(data, list):
        for item in data:
            _process(mode, item)
        return
    if not isinstance(data, dict):
        return
    event = data.get("e")
    symbol = str(data.get("s") or "").upper()
    now = _now_ms()
    with LOCK:
        state = STATE[mode]
        if state.get("started_at") is None:
            state["started_at"] = now
        if event == "depthUpdate" and symbol:
            bids = data.get("b") or data.get("bids") or []
            asks = data.get("a") or data.get("asks") or []
            try:
                bid_levels = [[float(x[0]), float(x[1])] for x in bids if len(x) >= 2 and float(x[1]) > 0]
                ask_levels = [[float(x[0]), float(x[1])] for x in asks if len(x) >= 2 and float(x[1]) > 0]
                if bid_levels and ask_levels:
                    state["depth"][symbol] = {"bids": bid_levels, "asks": ask_levels, "updated_at": now}
            except (TypeError, ValueError, IndexError):
                pass
        elif event == "aggTrade" and symbol:
            try:
                price, qty = float(data["p"]), float(data["q"])
                signed_qty = -qty if bool(data.get("m")) else qty
                rows = state["trades"].setdefault(symbol, deque(maxlen=30000))
                rows.append((int(data.get("T") or data.get("E") or now), price, qty, signed_qty))
                cutoff = now - TRADE_RETENTION_MS
                while rows and rows[0][0] < cutoff:
                    rows.popleft()
            except (KeyError, TypeError, ValueError):
                pass
        elif mode == "Futures" and event == "forceOrder":
            order = data.get("o") or {}
            try:
                liq_symbol = str(order.get("s") or symbol).upper()
                price = float(order.get("ap") or order.get("p") or 0)
                qty = float(order.get("q") or 0)
                if liq_symbol and price > 0 and qty > 0:
                    STATE["Futures"]["liquidations"].append({
                        "ts": int(order.get("T") or data.get("T") or now),
                        "symbol": liq_symbol, "side": str(order.get("S") or "UNKNOWN").upper(),
                        "price": price, "qty": qty, "notional": price * qty,
                    })
            except (TypeError, ValueError):
                pass
        state["updated_at"] = now

def _next_reconnect_backoff(backoff: int, uptime_seconds: float) -> int:
    """Reset only after a stable session; short flaps must back off exponentially."""
    if uptime_seconds >= 60:
        return 5
    return min(max(5, int(backoff) * 2), 120)


def _refresh_connected(mode: str) -> None:
    state = STATE[mode]
    required = list(CONFIG.get(mode, {}).get("channels", {}).keys())
    state["connected"] = bool(required) and all(state["channels"].get(x, False) for x in required)


def _worker(mode: str, channel: str):
    if mode == "Spot":
        base = "wss://data-stream.binance.vision/stream"
    elif channel == "public":
        base = "wss://fstream.binance.com/public/stream"
    else:
        base = "wss://fstream.binance.com/market/stream"
    backoff = 5
    key = (mode, channel)
    while True:
        with LOCK:
            cfg = CONFIG.get(mode)
            streams = list(cfg["channels"].get(channel, [])) if cfg else []
            version = cfg["version"] if cfg else 0
            health = STATE[mode]["channel_health"].setdefault(channel, {})
            health["last_attempt_at"] = _now_ms()
            health["attempts"] = int(health.get("attempts", 0)) + 1
        if not streams or websocket is None:
            time.sleep(3)
            continue
        app = None
        opened_at = None
        close_callback_called = False

        def on_open(ws):
            nonlocal opened_at
            opened_at = time.monotonic()
            now = _now_ms()
            with LOCK:
                state = STATE[mode]
                state["channels"][channel] = True
                channel_health = state["channel_health"].setdefault(channel, {})
                channel_health.update({
                    "connected": True,
                    "connected_at": now,
                    "last_open_at": now,
                    "last_message_at": None,
                    "last_close_at": None,
                    "last_close_code": None,
                    "last_close_reason": None,
                    "last_error": None,
                    "reconnect_delay_seconds": None,
                })
                _refresh_connected(mode)
                state["error"] = None
            ws.send(json.dumps({"method": "SUBSCRIBE", "params": streams, "id": 8101}))

        def on_message(_ws, message):
            try:
                now = _now_ms()
                with LOCK:
                    channel_health = STATE[mode]["channel_health"].setdefault(channel, {})
                    channel_health["last_message_at"] = now
                    channel_health["last_error"] = None
                obj = json.loads(message)
                stream = obj.get("stream") if isinstance(obj, dict) else None
                payload = obj.get("data", obj) if isinstance(obj, dict) else obj
                if isinstance(payload, dict) and stream and "@depth" in stream and not payload.get("e"):
                    payload = dict(payload)
                    payload["e"] = "depthUpdate"
                    payload["s"] = stream.split("@", 1)[0].upper()
                _process(mode, payload)
            except Exception as exc:
                with LOCK:
                    STATE[mode]["channel_health"].setdefault(channel, {})["last_error"] = str(exc)[:200]

        def on_error(_ws, error):
            message = str(error)[:200]
            with LOCK:
                state = STATE[mode]
                state["error"] = message
                channel_health = state["channel_health"].setdefault(channel, {})
                channel_health["last_error"] = message
                channel_health["connected"] = False
                state["channels"][channel] = False
                _refresh_connected(mode)

        def on_close(_ws, code, message):
            nonlocal backoff, close_callback_called
            close_callback_called = True
            now = _now_ms()
            uptime = max(0.0, time.monotonic() - opened_at) if opened_at is not None else 0.0
            with LOCK:
                state = STATE[mode]
                state["channels"][channel] = False
                channel_health = state["channel_health"].setdefault(channel, {})
                channel_health.update({
                    "connected": False,
                    "last_close_at": now,
                    "last_close_code": code,
                    "last_close_reason": str(message or "")[:180],
                    "last_uptime_seconds": round(uptime, 1),
                })
                if code is not None or message:
                    reason = f"WebSocket closed ({code}): {str(message or '')[:160]}"
                    channel_health["last_error"] = reason
                    state["error"] = reason
                _refresh_connected(mode)
            backoff = _next_reconnect_backoff(backoff, uptime)

        try:
            app = websocket.WebSocketApp(base, on_open=on_open, on_message=on_message,
                                         on_error=on_error, on_close=on_close)
            with LOCK:
                SOCKETS[key] = app
            # Shorter keepalive detects half-open remote connections sooner.
            app.run_forever(ping_interval=30, ping_timeout=10, ping_payload="microstructure-keepalive",
                            reconnect=0)
            if not close_callback_called:
                uptime = max(0.0, time.monotonic() - opened_at) if opened_at is not None else 0.0
                backoff = _next_reconnect_backoff(backoff, uptime)
        except Exception as exc:
            if not close_callback_called:
                uptime = max(0.0, time.monotonic() - opened_at) if opened_at is not None else 0.0
                backoff = _next_reconnect_backoff(backoff, uptime)
            message = str(exc)[:200]
            with LOCK:
                state = STATE[mode]
                state["error"] = message
                state["channel_health"].setdefault(channel, {})["last_error"] = message
        with LOCK:
            if SOCKETS.get(key) is app:
                SOCKETS.pop(key, None)
            state = STATE[mode]
            state["channels"][channel] = False
            channel_health = state["channel_health"].setdefault(channel, {})
            channel_health["connected"] = False
            _refresh_connected(mode)
            changed = bool(CONFIG.get(mode) and CONFIG[mode]["version"] != version)
            channel_health["reconnect_delay_seconds"] = 1 if changed else backoff
        if changed:
            backoff = 1
            continue
        time.sleep(min(backoff, 120) * random.uniform(0.8, 1.2))

def subscribe_from_feed(mode: str, feed: dict, max_symbols: int = MAX_SYMBOLS):
    """Subscribe only to top quote-volume symbols already present in public ticker WS cache."""
    if mode not in ("Spot", "Futures") or websocket is None:
        return {"started": False, "reason": "invalid_mode_or_websocket_dependency"}
    if not feed.get("connected") or not feed.get("updated_at") or _now_ms() - int(feed["updated_at"]) > 20000:
        return {"started": False, "reason": "ticker_feed_not_fresh"}
    ranked = []
    for item in feed.get("prices", []):
        symbol = str(item.get("symbol") or "").upper()
        try:
            volume = float(item.get("quote_volume_24h") or 0)
        except (TypeError, ValueError):
            volume = 0
        allowed_quotes = ("USDT", "USDC", "USD") if mode == "Spot" else ("USDT", "USDC")
        quote = next((q for q in allowed_quotes if symbol.endswith(q)), None)
        base_asset = symbol[:-len(quote)] if quote else ""
        leveraged_token = any(base_asset.endswith(x) for x in ("UP", "DOWN", "BULL", "BEAR"))
        if symbol and quote and base_asset and not symbol.endswith(UNSUPPORTED_QUOTE_SUFFIXES) and not leveraged_token and volume > 0:
            ranked.append((volume, symbol))
    symbols = [s for _, s in sorted(ranked, reverse=True)[:max(1, min(int(max_symbols), MAX_SYMBOLS))]]
    if not symbols:
        return {"started": False, "reason": "no_recent_supported_quote_symbols"}
    depth_streams = [f"{s.lower()}@depth20@100ms" for s in symbols]
    trade_streams = [f"{s.lower()}@aggTrade" for s in symbols]
    if mode == "Spot":
        channels = {"default": depth_streams + trade_streams}
    else:
        # USD-M Futures separates depth onto /public and trades/liquidations onto /market.
        channels = {"public": depth_streams, "market": trade_streams + ["!forceOrder@arr"]}
    signature = tuple((name, tuple(values)) for name, values in sorted(channels.items()))
    with LOCK:
        old = CONFIG.get(mode)
        if old and old["signature"] == signature:
            return {"started": True, "symbols": len(symbols), "streams": sum(map(len, channels.values())), "unchanged": True}
        version = old["version"] + 1 if old else 1
        CONFIG[mode] = {"channels": channels, "signature": signature, "version": version}
        STATE[mode]["symbols"] = symbols
        STATE[mode]["channels"] = {name: False for name in channels}
        for name in channels:
            STATE[mode]["channel_health"].setdefault(name, {}).update({"connected": False})
        for channel in channels:
            key = (mode, channel)
            thread = THREADS.get(key)
            if thread is None or not thread.is_alive():
                thread = threading.Thread(target=_worker, args=(mode, channel),
                                          name=f"microstructure-{mode.lower()}-{channel}", daemon=True)
                THREADS[key] = thread
                thread.start()
            else:
                sock = SOCKETS.get(key)
                if sock is not None:
                    try:
                        sock.close()
                    except Exception:
                        pass
        for key, sock in list(SOCKETS.items()):
            if key[0] == mode and key[1] not in channels and sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
    return {"started": True, "symbols": len(symbols), "streams": sum(map(len, channels.values())),
            "channels": list(channels), "source": "public_websocket", "rest_requests": 0}

def _profile(rows, window_ms: int):
    now = _now_ms()
    selected = [(ts, price, qty, signed) for ts, price, qty, signed in rows if ts >= now - window_ms]
    if not selected:
        return {"trades": 0, "volume": 0, "buy_volume": 0, "sell_volume": 0, "delta": 0,
                "delta_pct": 0, "poc": None, "vah": None, "val": None, "bins": [],
                "window_ms": window_ms, "coverage_ms": 0, "observed_window_pct": 0,
                "latest_trade_age_ms": None, "sample_complete": False}
    low = min(x[1] for x in selected)
    high = max(x[1] for x in selected)
    width = max((high - low) / 48, max(high, 1) * 1e-8)
    buckets = {}
    buy = sell = 0.0
    for _, price, qty, signed in selected:
        key = int((price - low) / width)
        bucket = buckets.setdefault(key, {"price": low + (key + 0.5) * width, "volume": 0.0})
        bucket["volume"] += qty
        if signed > 0:
            buy += qty
        else:
            sell += qty
    ordered = sorted(buckets.values(), key=lambda x: x["volume"], reverse=True)
    total = sum(x["volume"] for x in ordered)
    target = total * 0.70
    included, accumulated = [], 0.0
    for item in ordered:
        included.append(item)
        accumulated += item["volume"]
        if accumulated >= target:
            break
    value_prices = [x["price"] for x in included]
    poc = ordered[0]["price"] if ordered else None
    coverage_ms=max(0,selected[-1][0]-selected[0][0])
    observed_pct=min(100.0,coverage_ms/window_ms*100) if window_ms else 0.0
    return {"trades": len(selected), "volume": total, "buy_volume": buy, "sell_volume": sell,
            "delta": buy - sell, "delta_pct": ((buy - sell) / total * 100) if total else 0,
            "poc": poc, "vah": max(value_prices) if value_prices else None,
            "val": min(value_prices) if value_prices else None,
            "bins": sorted([{"price": x["price"], "volume": x["volume"]} for x in ordered[:12]], key=lambda x: x["price"]),
            "window_ms": window_ms, "coverage_ms": coverage_ms, "observed_window_pct": round(observed_pct,1),
            "latest_trade_age_ms": max(0,now-selected[-1][0]), "sample_complete": observed_pct >= 95.0}

def snapshot(mode: str, symbol: str):
    if mode not in ("Spot", "Futures"):
        return {"status": "invalid_mode"}
    symbol = str(symbol or "").upper().strip()
    now = _now_ms()
    with LOCK:
        state = STATE[mode]
        depth = state["depth"].get(symbol)
        rows = list(state["trades"].get(symbol, []))
        liquidations = list(state.get("liquidations", [])) if mode == "Futures" else []
        feed_started_at = state.get("started_at")
        connected = bool(state["connected"])
        error = state["error"]
        symbols = list(state["symbols"])
    if not symbol:
        return {"status": "symbol_required"}
    if not depth:
        return {"status": "waiting_for_depth", "mode": mode, "symbol": symbol, "connected": connected,
                "subscribed_symbols": symbols, "error": error, "read_only": True}
    bids, asks = depth["bids"], depth["asks"]
    bid_qty = sum(x[1] for x in bids[:20])
    ask_qty = sum(x[1] for x in asks[:20])
    total = bid_qty + ask_qty
    weighted_bid = sum(q / (i + 1) for i, (_, q) in enumerate(bids[:20]))
    weighted_ask = sum(q / (i + 1) for i, (_, q) in enumerate(asks[:20]))
    weighted_total = weighted_bid + weighted_ask
    best_bid = bids[0][0] if bids else None
    best_ask = asks[0][0] if asks else None
    spread_bps = ((best_ask - best_bid) / ((best_ask + best_bid) / 2) * 10000) if best_bid and best_ask and best_ask >= best_bid else None
    wall_bid = max(bids, key=lambda x: x[1]) if bids else None
    wall_ask = max(asks, key=lambda x: x[1]) if asks else None
    profile15 = _profile(rows, 15 * 60 * 1000)
    profile60 = _profile(rows, 60 * 60 * 1000)
    liq_cutoff=now-15*60*1000
    liq15 = [x for x in liquidations if x["symbol"] == symbol and x["ts"] >= liq_cutoff]
    liq_buy = sum(x["notional"] for x in liq15 if x["side"] == "BUY")
    liq_sell = sum(x["notional"] for x in liq15 if x["side"] == "SELL")
    liq_coverage_ms=max(0,now-max(liq_cutoff,int(feed_started_at or now)))
    liq_buffer_capped=(mode=="Futures" and len(liquidations)>=5000)
    return {
        "status": "ok", "mode": mode, "symbol": symbol, "connected": connected,
        "depth_age_ms": now - int(depth["updated_at"]), "trade_count_60m": profile60["trades"],
        "trade_buffer_capped": len(rows)>=30000, "trade_buffer_capacity":30000,
        "trade_coverage_15m_pct":profile15["observed_window_pct"],
        "trade_coverage_60m_pct":profile60["observed_window_pct"],
        "book": {"bid_qty_top20": bid_qty, "ask_qty_top20": ask_qty,
                 "imbalance_pct": ((bid_qty - ask_qty) / total * 100) if total else 0,
                 "weighted_imbalance_pct": ((weighted_bid - weighted_ask) / weighted_total * 100) if weighted_total else 0,
                 "spread_bps": spread_bps, "best_bid": best_bid, "best_ask": best_ask,
                 "largest_bid_wall": {"price": wall_bid[0], "qty": wall_bid[1]} if wall_bid else None,
                 "largest_ask_wall": {"price": wall_ask[0], "qty": wall_ask[1]} if wall_ask else None},
        "volume_profile_15m": profile15, "volume_profile_60m": profile60,
        "liquidations_15m": {"buy_side_notional": liq_buy, "sell_side_notional": liq_sell,
                             "events": len(liq15), "total_notional": liq_buy + liq_sell,
                             "observed_feed_coverage_ms":liq_coverage_ms,
                             "buffer_capped":liq_buffer_capped,
                             "sample_complete":liq_coverage_ms>=15*60*1000 and not liq_buffer_capped,
                             "note":"Force-order events are Binance liquidation snapshots, not a complete liquidation tape."} if mode == "Futures" else None,
        "source": "Binance public WebSocket", "read_only": True, "error": error,
    }

def health(mode: str):
    with LOCK:
        state = STATE[mode]
        return {"connected": bool(state["connected"]), "channels": dict(state["channels"]),
                "channel_health": {name: dict(details) for name, details in state.get("channel_health", {}).items()},
                "symbols": len(state["symbols"]), "subscribed_symbols": list(state["symbols"]),
                "updated_at": state["updated_at"], "error": state["error"],
                "stream_count": sum(len(x) for x in CONFIG.get(mode, {}).get("channels", {}).values()),
                "source": "public_websocket", "rest_requests": 0}
