"""Dynamic Binance Spot/Futures symbol discovery; public read-only endpoints only."""
from __future__ import annotations
import threading, time
from typing import Any
import requests
import scanner_engine

SPOT = "https://api.binance.com"
FUTURES = "https://fapi.binance.com"
SESSION = requests.Session()
SESSION.headers["User-Agent"] = "ReadOnly-Binance-Mobile-Scanner/1.1"
CACHE: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}
LOCK = threading.Lock()
CACHE_SECONDS = 300
ALLOWED_QUOTES = {"USDT", "USDC", "USD"}

def _json(url: str):
    # Symbol discovery must use the same process-wide circuit breaker and
    # weighted scheduler as every other Binance REST caller.
    return scanner_engine.get_json(url, timeout=15, cache_ttl=CACHE_SECONDS)

def discover_symbols(mode: str = "Futures", quote_asset: str = "USDT"):
    mode, quote_asset = mode.strip().title(), quote_asset.strip().upper()
    if mode not in {"Spot", "Futures"}:
        raise ValueError("mode must be Spot or Futures")
    if quote_asset not in ALLOWED_QUOTES:
        raise ValueError("quote_asset must be USDT, USDC, or USD")
    key, now = (mode, quote_asset), time.time()
    with LOCK:
        cached = CACHE.get(key)
        if cached and now - cached[0] < CACHE_SECONDS:
            return list(cached[1])
    if mode == "Spot":
        data = _json(SPOT + "/api/v3/exchangeInfo")
        items = []
        for x in data.get("symbols", []):
            if x.get("status") != "TRADING" or x.get("quoteAsset") != quote_asset:
                continue
            if x.get("isSpotTradingAllowed") is False:
                continue
            # Binance's legacy permissions field may be empty/deprecated.
            # isSpotTradingAllowed is the explicit Spot eligibility flag and
            # matches the main scanner universe filter.
            base = x.get("baseAsset", "")
            if any(base.endswith(s) for s in ("UP", "DOWN", "BULL", "BEAR")):
                continue
            items.append({"symbol": x["symbol"], "base_asset": base,
                          "quote_asset": quote_asset, "market": "Spot"})
    else:
        data = _json(FUTURES + "/fapi/v1/exchangeInfo")
        items = []
        for x in data.get("symbols", []):
            if (x.get("status") != "TRADING" or x.get("contractType") != "PERPETUAL"
                    or x.get("quoteAsset") != quote_asset):
                continue
            items.append({"symbol": x["symbol"], "base_asset": x.get("baseAsset", ""),
                          "quote_asset": quote_asset, "market": "Futures",
                          "contract_type": "PERPETUAL"})
    items.sort(key=lambda x: x["symbol"])
    with LOCK:
        CACHE[key] = (now, items)
    return list(items)

def validate_requested_symbols(mode: str, quote_asset: str, requested: list[str]):
    universe = {x["symbol"] for x in discover_symbols(mode, quote_asset)}
    cleaned = list(dict.fromkeys(str(s).strip().upper() for s in requested if str(s).strip()))
    return [s for s in cleaned if s in universe], [s for s in cleaned if s not in universe]

def supported_timeframes():
    return [
        {"value":"1m","label":"1 minute","source":"native Binance kline"},
        {"value":"5m","label":"5 minutes","source":"native Binance kline"},
        {"value":"15m","label":"15 minutes","source":"native Binance kline"},
        {"value":"30m","label":"30 minutes","source":"native Binance kline"},
        {"value":"1h","label":"1 hour","source":"native Binance kline"},
        {"value":"2h","label":"2 hours","source":"native Binance kline"},
        {"value":"4h","label":"4 hours","source":"native Binance kline"},
        {"value":"1s","label":"1 second (derived live data)","source":"derived, not native kline"},
    ]
