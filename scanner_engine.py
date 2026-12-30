"""Intraday all-market scanner. Public Binance market data only; never submits orders."""
from __future__ import annotations
import threading, time, re, os, json, fcntl
from pathlib import Path
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from collections import deque
from typing import Any
import numpy as np
import pandas as pd
import requests

SPOT = "https://api.binance.com"
FUT = "https://fapi.binance.com"
QUOTES = {"USDT", "USDC", "USD"}
TIMEFRAMES = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "1d", "1w"}
STRATEGIES = {"macd_momentum", "money_flow_confirmation", "donchian_breakout", "trend_strength_adx", "trend_pullback", "vwap_reclaim", "breakout_volume", "liquidity_fvg", "fib_retest", "momentum_flow", "vwap_pullback", "breakout_retest", "range_expansion", "failed_breakout", "ema_continuation", "range_reversion", "anchored_vwap", "oi_price_confirmation", "funding_extreme_reversal", "opening_range_breakout", "rsi_reset_continuation", "bollinger_squeeze", "support_rejection", "volume_climax_reversal", "relative_volume_trend", "turtle_soup", "equal_level_sweep", "cvd_divergence", "breaker_block", "mitigation_block", "premium_discount", "absorption_exhaustion", "oi_acceleration", "oi_flush_reversal"}

# Per-playbook candle requirements. Strategies with long rolling windows are not
# falsely scored from short buffers; independent short-lookback strategies can start sooner.
STRATEGY_MIN_BARS = {
 "trend_pullback":50,"vwap_reclaim":20,"breakout_volume":21,"liquidity_fvg":6,
 "fib_retest":50,"momentum_flow":20,"vwap_pullback":20,"breakout_retest":24,
 "range_expansion":26,"failed_breakout":25,"ema_continuation":50,"range_reversion":20,
 "anchored_vwap":50,"oi_price_confirmation":20,"funding_extreme_reversal":20,
 "opening_range_breakout":20,"rsi_reset_continuation":21,"bollinger_squeeze":50,
 "support_rejection":21,"volume_climax_reversal":21,"relative_volume_trend":20,
 "turtle_soup":21,"equal_level_sweep":31,"cvd_divergence":21,"breaker_block":35,
 "mitigation_block":35,"premium_discount":50,"absorption_exhaustion":21,
 "macd_momentum":35,"money_flow_confirmation":21,"donchian_breakout":21,"trend_strength_adx":35,
}
OI_STRATEGIES={"oi_price_confirmation","oi_acceleration","oi_flush_reversal"}
def strategy_min_bars(strategies):
    """Return the largest warm-up needed by any selected candle strategy."""
    usable=[k for k in strategies if k in STRATEGIES and k not in OI_STRATEGIES]
    return max((STRATEGY_MIN_BARS.get(k,50) for k in usable),default=None)

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Binance-Intraday-Scanner/2.1"})
CACHE: dict[tuple[str,str], tuple[float,list[str]]] = {}
CACHE_LOCK = threading.Lock()
REQUEST_LOCK = threading.Lock()
HTTP_SEND_LOCK = threading.Lock()
REQUEST_AUDIT_LOCK = threading.Lock()
REQUEST_AUDIT = deque(maxlen=250)
REQUEST_METRICS = {"sent": 0, "cache_hits": 0, "blocked_before_send": 0, "network_errors": 0}
NEXT_REQUEST_AT = 0.0
RATE_LIMIT_UNTIL = 0.0
LAST_WEIGHT_HEADERS = {}
TARGET_WEIGHT_PER_MINUTE = 120  # hard conservative combined Spot + USD-M budget per Render instance; shared egress may include other services
HTTP_CACHE: dict[tuple[str,str], tuple[float,Any]] = {}
HTTP_CACHE_LOCK = threading.Lock()
HTTP_CACHE_MAX = 6000
LIVE_CONTEXT = {}
LIVE_CONTEXT_LOCK = threading.Lock()
LIVE_LAST_CALC = {}

# Instance-wide REST circuit breaker: all app workers and the backtest child
# on this Render instance must stop after a Binance restriction.
REST_BLOCKED_UNTIL = 0.0
REST_BLOCK_STATUS = None
REST_BLOCK_REASON = None
REST_BLOCKED_AT = None
REST_LAST_ENDPOINT = None
REST_LAST_STATUS = None
REST_LAST_REQUEST_AT = None
REST_RECOVERY_VERIFIED = False
REST_CIRCUIT_LOCK = threading.Lock()

# Persist the circuit-breaker expiry to the local filesystem so an ordinary
# process restart does not immediately resume REST traffic. Render Free has an
# ephemeral filesystem: this is restart protection, NOT durable protection
# across instance replacement/redeploy. An explicit environment expiry remains
# available as an operator-supplied fallback.
REST_STATE_PATH = Path(os.getenv(
    "BINANCE_REST_STATE_FILE",
    str(Path(__file__).resolve().parent / "data" / "binance_rest_circuit.json")
))
REST_STATE_LOCK_PATH = REST_STATE_PATH.with_suffix(REST_STATE_PATH.suffix + ".lock")
REST_SEND_LOCK_PATH = REST_STATE_PATH.with_suffix(REST_STATE_PATH.suffix + ".send.lock")
REST_AUDIT_PATH = Path(os.getenv(
    "BINANCE_REST_AUDIT_FILE",
    str(Path(__file__).resolve().parent / "data" / "binance_rest_audit.jsonl")
))
REST_AUDIT_LOCK_PATH = REST_AUDIT_PATH.with_suffix(REST_AUDIT_PATH.suffix + ".lock")

def _load_rest_block():
    global REST_BLOCKED_UNTIL, REST_BLOCK_STATUS, REST_BLOCK_REASON, REST_BLOCKED_AT
    global REST_LAST_ENDPOINT, REST_LAST_STATUS, REST_LAST_REQUEST_AT, REST_RECOVERY_VERIFIED
    now_ms = int(time.time() * 1000)
    saved = {}
    state_unreadable = False
    try:
        if REST_STATE_PATH.exists():
            candidate = json.loads(REST_STATE_PATH.read_text(encoding="utf-8"))
            if isinstance(candidate, dict):
                saved = candidate
            else:
                state_unreadable = True
    except FileNotFoundError:
        pass
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        state_unreadable = True
    if state_unreadable:
        # A damaged state file is not permission to resume REST automatically.
        saved = {
            "blocked_until_ms": now_ms, "status": 418,
            "reason": "REST circuit state is unreadable; manual recovery probe required",
            "blocked_at_ms": now_ms, "recovery_verified": False,
        }
    saved_until = int(saved.get("blocked_until_ms", 0) or 0)
    env_ms = 0
    try:
        env_ms = int(os.getenv("BINANCE_REST_BLOCKED_UNTIL_MS", "0") or 0)
    except (TypeError, ValueError):
        pass
    if env_ms > saved_until:
        saved = {
            "blocked_until_ms": env_ms,
            "status": 418,
            "reason": "Operator-supplied Binance REST ban expiry",
            "blocked_at_ms": min(env_ms, now_ms),
            "recovery_verified": False,
        }
    if int(saved.get("blocked_until_ms", 0) or 0) > 0:
        REST_BLOCKED_UNTIL = int(saved["blocked_until_ms"]) / 1000.0
        REST_BLOCK_STATUS = saved.get("status", 418)
        REST_BLOCK_REASON = str(saved.get("reason") or "Persisted Binance REST restriction")
        REST_BLOCKED_AT = saved.get("blocked_at_ms") or now_ms
        REST_LAST_ENDPOINT = saved.get("last_endpoint")
        REST_LAST_STATUS = saved.get("last_status", REST_BLOCK_STATUS)
        REST_LAST_REQUEST_AT = saved.get("last_request_at_ms", REST_BLOCKED_AT)
        REST_RECOVERY_VERIFIED = bool(saved.get("recovery_verified", False))


def _persist_rest_block():
    """Atomically persist the longest active block for sibling worker processes."""
    payload = {
        "blocked_until_ms": int(REST_BLOCKED_UNTIL * 1000),
        "status": REST_BLOCK_STATUS,
        "reason": REST_BLOCK_REASON,
        "blocked_at_ms": REST_BLOCKED_AT,
        "last_endpoint": REST_LAST_ENDPOINT,
        "last_status": REST_LAST_STATUS,
        "last_request_at_ms": REST_LAST_REQUEST_AT,
        "recovery_verified": bool(REST_RECOVERY_VERIFIED),
    }
    try:
        REST_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REST_STATE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                try:
                    saved = json.loads(REST_STATE_PATH.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    saved = {}
                if int(saved.get("blocked_until_ms", 0) or 0) > payload["blocked_until_ms"]:
                    # Preserve the longest expiry without overwriting the current
                    # restriction status or its unverified-recovery flag.
                    payload["blocked_until_ms"] = int(saved["blocked_until_ms"])
                for key in ("scheduler_next_request_at_ms", "scheduler_rate_limit_until_ms"):
                    payload[key] = max(int(payload.get(key, 0) or 0),
                                       int(saved.get(key, 0) or 0))
                temporary = REST_STATE_PATH.with_suffix(REST_STATE_PATH.suffix + ".tmp")
                temporary.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
                os.replace(temporary, REST_STATE_PATH)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


def _refresh_rest_block_from_disk():
    """Refresh ban expiry and recovery verification across workers on this instance."""
    try:
        REST_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REST_STATE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_SH)
            try:
                saved = json.loads(REST_STATE_PATH.read_text(encoding="utf-8"))
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        if not isinstance(saved, dict):
            return
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return
    saved_until = int(saved.get("blocked_until_ms", 0) or 0) / 1000.0
    saved_at = int(saved.get("blocked_at_ms", 0) or 0)
    with REST_CIRCUIT_LOCK:
        current_at = int(REST_BLOCKED_AT or 0)
        if saved_at and (not current_at or saved_at >= current_at):
            globals()["REST_BLOCKED_UNTIL"] = max(REST_BLOCKED_UNTIL, saved_until)
            globals()["REST_BLOCK_STATUS"] = saved.get("status", 418)
            globals()["REST_BLOCK_REASON"] = str(saved.get("reason") or "Persisted Binance REST restriction")
            globals()["REST_BLOCKED_AT"] = saved.get("blocked_at_ms")
            globals()["REST_LAST_ENDPOINT"] = saved.get("last_endpoint")
            globals()["REST_LAST_STATUS"] = saved.get("last_status", REST_BLOCK_STATUS)
            globals()["REST_LAST_REQUEST_AT"] = saved.get("last_request_at_ms", REST_BLOCKED_AT)
            globals()["REST_RECOVERY_VERIFIED"] = bool(saved.get("recovery_verified", False))
        elif saved_until > REST_BLOCKED_UNTIL:
            globals()["REST_BLOCKED_UNTIL"] = saved_until
            globals()["REST_BLOCK_STATUS"] = saved.get("status", 418)
            globals()["REST_BLOCK_REASON"] = str(saved.get("reason") or "Persisted Binance REST restriction")
            globals()["REST_BLOCKED_AT"] = saved.get("blocked_at_ms")
            globals()["REST_LAST_ENDPOINT"] = saved.get("last_endpoint")
            globals()["REST_LAST_STATUS"] = saved.get("last_status", REST_BLOCK_STATUS)
            globals()["REST_LAST_REQUEST_AT"] = saved.get("last_request_at_ms", REST_BLOCKED_AT)
            globals()["REST_RECOVERY_VERIFIED"] = bool(saved.get("recovery_verified", False))


_load_rest_block()

class BinanceRestBlocked(RuntimeError):
    pass

def rest_health():
    _refresh_rest_block_from_disk()
    now = time.time()
    with REST_CIRCUIT_LOCK:
        until = REST_BLOCKED_UNTIL
        return {"blocked": now < until, "blocked_until": int(until * 1000) if until else None,
                "retry_in_seconds": max(0, int(until - now)), "status": REST_BLOCK_STATUS,
                "reason": REST_BLOCK_REASON, "blocked_at": REST_BLOCKED_AT,
                "last_endpoint": REST_LAST_ENDPOINT, "last_status": REST_LAST_STATUS,
                "last_request_at": REST_LAST_REQUEST_AT,
                "recovery_verified": bool(REST_RECOVERY_VERIFIED),
                "recovery_required": bool(REST_BLOCKED_AT is not None and not REST_RECOVERY_VERIFIED),
                "rest_available": (now >= until) and (REST_BLOCKED_AT is None or bool(REST_RECOVERY_VERIFIED)),
                "policy": "All Binance REST requests pause after HTTP 403/418/429; cached data and WebSocket feeds remain available.",
                "request_weight_budget_per_minute": TARGET_WEIGHT_PER_MINUTE,
                "coordination_scope": "Processes sharing this Render instance filesystem; not separate Render services or hosts"}

def _assert_rest_available():
    health = rest_health()
    reason = None
    if health["blocked"]:
        reason = (f"Binance REST circuit breaker is OPEN (HTTP {health['status']}); "
                  f"{health['retry_in_seconds']} seconds remain.")
    else:
        with REST_CIRCUIT_LOCK:
            prior_restriction = REST_BLOCKED_AT is not None
            recovery_verified = bool(REST_RECOVERY_VERIFIED)
        if prior_restriction and not recovery_verified:
            reason = ("The ban timer has elapsed, but REST remains fail-closed until an "
                      "operator-triggered low-weight recovery probe succeeds.")
    if reason:
        with REQUEST_AUDIT_LOCK:
            REQUEST_METRICS["blocked_before_send"] += 1
        raise BinanceRestBlocked(reason + " Public WebSocket feeds remain available.")


def verify_rest_recovery():
    """One explicit low-weight Spot server-time probe; never called automatically."""
    global REST_BLOCKED_UNTIL, REST_BLOCK_STATUS, REST_BLOCK_REASON
    global REST_BLOCKED_AT, REST_LAST_ENDPOINT, REST_LAST_STATUS, REST_LAST_REQUEST_AT, REST_RECOVERY_VERIFIED
    health = rest_health()
    if health["blocked"]:
        raise BinanceRestBlocked(
            f"Ban timer has not elapsed; retry in {health['retry_in_seconds']} seconds."
        )
    with REST_CIRCUIT_LOCK:
        if REST_BLOCKED_AT is None or REST_RECOVERY_VERIFIED:
            return {"verified": True, "probe_sent": False, "reason": "No pending recovery probe."}
    endpoint = SPOT + "/api/v3/time"
    started = time.monotonic()
    try:
        response = SESSION.get(endpoint, timeout=5)
        elapsed_ms = (time.monotonic() - started) * 1000
        if response.status_code in (403, 418, 429):
            retry_after = response.headers.get("Retry-After")
            try:
                wait_seconds = max(1, int(float(retry_after))) if retry_after else 900
            except (TypeError, ValueError):
                wait_seconds = 900
            with REST_CIRCUIT_LOCK:
                REST_BLOCKED_UNTIL = max(REST_BLOCKED_UNTIL, time.time() + wait_seconds)
                REST_BLOCK_STATUS = response.status_code
                REST_BLOCK_REASON = "Recovery probe rejected by Binance; REST remains paused."
                REST_BLOCKED_AT = int(time.time() * 1000)
                REST_LAST_ENDPOINT = "/api/v3/time"
                REST_LAST_STATUS = response.status_code
                REST_LAST_REQUEST_AT = int(time.time() * 1000)
                REST_RECOVERY_VERIFIED = False
                _persist_rest_block()
            _audit_request("/api/v3/time", response.status_code, elapsed_ms,
                           error="Recovery probe rejected", estimated_weight=1)
            raise BinanceRestBlocked(
                f"Binance rejected the single recovery probe with HTTP {response.status_code}; "
                f"REST paused for at least {wait_seconds} seconds."
            )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("serverTime"), (int, float)):
            raise RuntimeError("Recovery probe returned an unexpected server-time payload.")
        with REST_CIRCUIT_LOCK:
            REST_RECOVERY_VERIFIED = True
            REST_LAST_ENDPOINT = "/api/v3/time"
            REST_LAST_STATUS = 200
            REST_LAST_REQUEST_AT = int(time.time() * 1000)
            REST_BLOCK_REASON = "Low-weight Binance server-time recovery probe succeeded."
            _persist_rest_block()
        _audit_request("/api/v3/time", 200, elapsed_ms,
                       request_params=None, estimated_weight=1)
        return {"verified": True, "probe_sent": True, "endpoint": "/api/v3/time"}
    except requests.RequestException as exc:
        _audit_request("/api/v3/time", "NETWORK_ERROR", (time.monotonic() - started) * 1000,
                       error=exc, estimated_weight=1)
        raise

def _reserve_global_request_slot(interval_seconds: float) -> int:
    """Reserve the next weighted request slot across processes on this container."""
    REST_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    blocked = False
    scheduled_ms = 0
    with open(REST_STATE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            try:
                raw_state = REST_STATE_PATH.read_text(encoding="utf-8")
            except FileNotFoundError:
                state = {}
            else:
                try:
                    state = json.loads(raw_state)
                    if not isinstance(state, dict):
                        raise ValueError("REST state must be a JSON object")
                except (ValueError, TypeError, json.JSONDecodeError) as exc:
                    raise RuntimeError(
                        "Binance REST state is unreadable; refusing to send REST requests"
                    ) from exc
            now_ms = int(time.time() * 1000)
            blocked = int(state.get("blocked_until_ms", 0) or 0) > now_ms
            if not blocked:
                scheduled_ms = max(
                    now_ms,
                    int(state.get("scheduler_next_request_at_ms", 0) or 0),
                    int(state.get("scheduler_rate_limit_until_ms", 0) or 0),
                )
                state["scheduler_next_request_at_ms"] = scheduled_ms + max(1, int(interval_seconds * 1000))
                temporary = REST_STATE_PATH.with_suffix(REST_STATE_PATH.suffix + ".tmp")
                temporary.write_text(json.dumps(state, separators=(",", ":")), encoding="utf-8")
                os.replace(temporary, REST_STATE_PATH)
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    if blocked:
        _refresh_rest_block_from_disk()
        _assert_rest_available()
    delay = scheduled_ms / 1000.0 - time.time()
    if delay > 0:
        time.sleep(delay)
    return scheduled_ms


def _persist_scheduler_pause(until_epoch_ms: int):
    """Persist a response-header cooldown so sibling processes also pause."""
    try:
        REST_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REST_STATE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                try:
                    state = json.loads(REST_STATE_PATH.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    state = {}
                state["scheduler_rate_limit_until_ms"] = max(
                    int(state.get("scheduler_rate_limit_until_ms", 0) or 0), int(until_epoch_ms))
                temporary = REST_STATE_PATH.with_suffix(REST_STATE_PATH.suffix + ".tmp")
                temporary.write_text(json.dumps(state, separators=(",", ":")), encoding="utf-8")
                os.replace(temporary, REST_STATE_PATH)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


def _audit_request(endpoint, status, elapsed_ms, weight_headers=None, error=None,
                   request_params=None, estimated_weight=None):
    from urllib.parse import urlparse
    parsed = urlparse(endpoint)
    market = "Futures" if parsed.netloc.startswith("fapi.") else "Spot" if parsed.netloc.startswith("api.") else "Unknown"
    safe_keys = {"symbol", "symbols", "interval", "limit", "startTime", "endTime", "period", "pair"}
    safe_params = {k: v for k, v in (request_params or {}).items() if k in safe_keys}
    item = {"at_ms": int(time.time()*1000), "market": market, "endpoint": parsed.path,
            "params": safe_params, "estimated_weight": estimated_weight,
            "status": status, "elapsed_ms": round(float(elapsed_ms), 1),
            "weight_headers": dict(weight_headers or {}),
            "error": str(error)[:180] if error else None,
            "thread": threading.current_thread().name, "pid": os.getpid()}
    with REQUEST_AUDIT_LOCK:
        REQUEST_AUDIT.append(item)
        REQUEST_METRICS["network_errors" if status == "NETWORK_ERROR" else "sent"] += 1
    try:
        REST_AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REST_AUDIT_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                with open(REST_AUDIT_PATH, "a", encoding="utf-8") as audit_file:
                    audit_file.write(json.dumps(item, separators=(",", ":"), default=str) + "\n")
                if REST_AUDIT_PATH.stat().st_size > 5 * 1024 * 1024:
                    lines = REST_AUDIT_PATH.read_text(encoding="utf-8").splitlines()
                    temporary = REST_AUDIT_PATH.with_suffix(REST_AUDIT_PATH.suffix + ".tmp")
                    temporary.write_text("\n".join(lines[-10000:]) + "\n", encoding="utf-8")
                    os.replace(temporary, REST_AUDIT_PATH)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


def rest_diagnostics(limit=50):
    count = max(1, min(int(limit), 250))
    try:
        lines = REST_AUDIT_PATH.read_text(encoding="utf-8").splitlines()[-count:]
        recent = [json.loads(line) for line in lines if line.strip()]
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        with REQUEST_AUDIT_LOCK:
            recent = list(REQUEST_AUDIT)[-count:]
    with REQUEST_AUDIT_LOCK:
        metrics = dict(REQUEST_METRICS)
        headers = dict(LAST_WEIGHT_HEADERS)
    return {"metrics": metrics, "metrics_scope": "current process only",
            "last_weight_headers": headers, "recent_requests": recent,
            "audit_capacity": 10000,
            "audit_storage": "shared local JSONL across processes on this instance; ephemeral across instance replacement"}

def _request_weight(url: str, params: dict | None = None) -> int:
    """Endpoint-specific conservative IP weights for the public Spot and USD-M APIs."""
    from urllib.parse import urlparse
    path = urlparse(url).path
    p = params or {}
    symbol = bool(p.get("symbol"))
    symbols = p.get("symbols")
    if isinstance(symbols, str):
        try:
            symbols = json.loads(symbols)
        except (TypeError, ValueError):
            symbols = [symbols] if symbols else []
    symbol_count = len(symbols) if isinstance(symbols, (list, tuple)) else 0

    if path.endswith("/exchangeInfo"):
        return 20 if "/api/v3/" in path else 1
    if path.endswith("/time") or path.endswith("/ping"):
        return 1
    if path.endswith("/ticker/24hr"):
        if "/api/v3/" in path:
            if symbol or 0 < symbol_count <= 20:
                return 2
            if 20 < symbol_count <= 100:
                return 40
            return 80
        return 1 if symbol else 40
    if path.endswith("/ticker/bookTicker"):
        if "/api/v3/" in path:
            return 2 if symbol else 4
        return 2 if symbol else 5
    if path.endswith("/premiumIndex"):
        return 1 if symbol else 10
    if path.endswith("/klines"):
        if "/api/v3/" in path:
            return 2
        limit = int(p.get("limit", 500) or 500)
        if limit < 100:
            return 1
        if limit < 500:
            return 2
        if limit <= 1000:
            return 5
        return 10
    if path.endswith("/openInterestHist"):
        return 1
    if path.endswith("/openInterest") or path.endswith("/fundingRate"):
        return 1
    if path.endswith("/ticker/price"):
        if "/api/v3/" in path:
            return 2 if symbol else 4
        return 1 if symbol else 2
    # Unknown endpoints fail closed with a deliberately high estimated weight.
    return 200


def get_json(url: str, params: dict | None = None, timeout: int = 8, cache_ttl: float = 0):
    global NEXT_REQUEST_AT, RATE_LIMIT_UNTIL, LAST_WEIGHT_HEADERS
    global REST_BLOCKED_UNTIL, REST_BLOCK_STATUS, REST_BLOCK_REASON
    global REST_BLOCKED_AT, REST_LAST_ENDPOINT, REST_LAST_STATUS, REST_LAST_REQUEST_AT, REST_RECOVERY_VERIFIED
    key = (url, repr(sorted((params or {}).items())))
    now = time.monotonic()
    if cache_ttl > 0:
        with HTTP_CACHE_LOCK:
            hit = HTTP_CACHE.get(key)
            if hit and now - hit[0] < cache_ttl:
                with REQUEST_AUDIT_LOCK:
                    REQUEST_METRICS["cache_hits"] += 1
                return hit[1]

    weight = _request_weight(url, params)
    interval = 60.0 * weight / TARGET_WEIGHT_PER_MINUTE
    endpoint = url.split("?", 1)[0]
    send_started = time.monotonic()
    blocked_error = None
    response = None
    try:
        # Both the Python lock and OS lock serialize every REST send across
        # app workers and the separate backtest process on this Render instance.
        with HTTP_SEND_LOCK:
            REST_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
            with open(REST_SEND_LOCK_PATH, "a+", encoding="utf-8") as send_lock_file:
                fcntl.flock(send_lock_file.fileno(), fcntl.LOCK_EX)
                try:
                    _assert_rest_available()
                    _reserve_global_request_slot(interval)
                    _assert_rest_available()
                    response = SESSION.get(url, params=params, timeout=timeout)
                    elapsed_ms = (time.monotonic() - send_started) * 1000
                    with REQUEST_LOCK:
                        LAST_WEIGHT_HEADERS = {
                            k: v for k, v in response.headers.items()
                            if k.lower().startswith("x-mbx-used-weight")
                        }
                        for header, value in LAST_WEIGHT_HEADERS.items():
                            if header.lower().endswith("1m"):
                                try:
                                    if int(value) >= 1800:
                                        RATE_LIMIT_UNTIL = max(RATE_LIMIT_UNTIL, time.monotonic() + 60)
                                        NEXT_REQUEST_AT = max(NEXT_REQUEST_AT, RATE_LIMIT_UNTIL)
                                        _persist_scheduler_pause(int((time.time() + 60) * 1000))
                                except (TypeError, ValueError):
                                    pass

                    if response.status_code in (403, 418, 429):
                        detail = ""
                        try:
                            payload = response.json()
                            detail = str(payload.get("msg") or payload.get("message") or "")
                        except Exception:
                            detail = (response.text or "")[:300]

                        banned_match = re.search(r"banned\s+until\s+(\d{13})", detail, re.I)
                        if response.status_code == 418 and banned_match:
                            wait_seconds = max(1, int(int(banned_match.group(1)) / 1000 - time.time()))
                        else:
                            retry_after = response.headers.get("Retry-After")
                            wait_seconds = 900 if response.status_code in (403, 418) else 60
                            if retry_after:
                                try:
                                    wait_seconds = max(1, int(float(retry_after)))
                                except (TypeError, ValueError):
                                    try:
                                        retry_at = parsedate_to_datetime(retry_after).timestamp()
                                        wait_seconds = max(1, int(retry_at - time.time()))
                                    except Exception:
                                        pass

                        kind = ("WAF BLOCK (403)" if response.status_code == 403
                                else "IP BAN (418)" if response.status_code == 418
                                else "RATE LIMIT (429)")
                        reason = f"Binance {kind}: {detail}".strip()
                        with REST_CIRCUIT_LOCK:
                            REST_BLOCKED_UNTIL = max(REST_BLOCKED_UNTIL, time.time() + wait_seconds)
                            REST_BLOCK_STATUS = response.status_code
                            REST_BLOCK_REASON = reason
                            REST_BLOCKED_AT = int(time.time() * 1000)
                            REST_LAST_ENDPOINT = endpoint
                            REST_LAST_STATUS = response.status_code
                            REST_LAST_REQUEST_AT = int(time.time() * 1000)
                            REST_RECOVERY_VERIFIED = False
                            _persist_rest_block()
                        with REQUEST_LOCK:
                            RATE_LIMIT_UNTIL = max(RATE_LIMIT_UNTIL, time.monotonic() + wait_seconds)
                            NEXT_REQUEST_AT = max(NEXT_REQUEST_AT, RATE_LIMIT_UNTIL)
                        _audit_request(endpoint, response.status_code, elapsed_ms, LAST_WEIGHT_HEADERS,
                                       response.text[:180] if response.text else None, params, weight)
                        blocked_error = BinanceRestBlocked(
                            f"{reason}. All scanner REST requests are paused for at least {wait_seconds}s; "
                            "no automatic retries will be sent."
                        )
                    else:
                        with REST_CIRCUIT_LOCK:
                            REST_LAST_ENDPOINT = endpoint
                            REST_LAST_STATUS = response.status_code
                            REST_LAST_REQUEST_AT = int(time.time() * 1000)
                        _audit_request(endpoint, response.status_code, elapsed_ms, LAST_WEIGHT_HEADERS,
                                       request_params=params, estimated_weight=weight)
                finally:
                    fcntl.flock(send_lock_file.fileno(), fcntl.LOCK_UN)
    except requests.RequestException as exc:
        _audit_request(endpoint, "NETWORK_ERROR", (time.monotonic() - send_started) * 1000,
                       error=exc, request_params=params, estimated_weight=weight)
        raise

    if blocked_error is not None:
        raise blocked_error
    response.raise_for_status()
    data = response.json()
    if cache_ttl > 0:
        with HTTP_CACHE_LOCK:
            if len(HTTP_CACHE) > HTTP_CACHE_MAX:
                HTTP_CACHE.clear()
            HTTP_CACHE[key] = (time.monotonic(), data)
    return data

def universe(mode: str, quote: str):
    """Discover currently active symbols from the public ticker WebSocket cache only."""
    mode, quote = mode.title(), quote.upper()
    if mode not in ("Spot", "Futures") or (quote not in QUOTES and quote != "ALL"):
        raise ValueError("Choose Spot or Isolated Perpetual Futures and USDT, USDC, or USD.")
    import market_streams
    import candle_streams
    feed = market_streams.snapshot(mode)
    now_ms = int(time.time() * 1000)
    if not feed.get("connected") or not feed.get("updated_at") or now_ms - int(feed["updated_at"]) > 15000:
        raise RuntimeError(f"{mode} public ticker WebSocket is disconnected or stale; Binance REST is not used as a fallback.")
    symbols, _priorities = candle_streams.symbols_from_live_feed(feed, mode=mode)
    if quote != "ALL":
        symbols = [symbol for symbol in symbols if symbol.endswith(quote)]
    return symbols



def seed_candle_history(mode: str, symbols: list[str], timeframes: list[str], required_rows: int, max_symbols: int = 20, progress_callback=None) -> dict:
    """Seed a bounded high-volume subset through the shared REST limiter."""
    import candle_streams
    mode=mode.title(); base=FUT if mode=="Futures" else SPOT
    path="/fapi/v1/klines" if mode=="Futures" else "/api/v3/klines"
    frames=list(dict.fromkeys(tf for tf in timeframes if tf in TIMEFRAMES and tf!="1s"))
    if not frames or not symbols: return {"attempted":0,"seeded":0,"skipped":0,"errors":[],"blocked":False}
    limit=max(22,min(100,int(required_rows or 50)+2))
    ordered=list(dict.fromkeys(symbols))[:max(1,min(int(max_symbols),30))]
    attempted=seeded=skipped=0; errors=[]; blocked=False; total=len(ordered)*len(frames)
    for symbol in ordered:
        for tf in frames:
            cached=candle_streams.get_rows(mode,symbol,tf)
            if cached and len(cached)>=limit-1 and candle_streams.is_fresh(mode,symbol,tf): skipped+=1; continue
            attempted+=1
            try:
                rows=get_json(base+path,{"symbol":symbol,"interval":tf,"limit":limit},timeout=10,cache_ttl=30)
                if not isinstance(rows,list) or len(rows)<min(7,limit): errors.append({"symbol":symbol,"timeframe":tf,"error":"Binance returned insufficient kline rows"})
                else: candle_streams.seed(mode,symbol,tf,rows); candle_streams.mark_seeded(mode,symbol,tf); seeded+=1
            except BinanceRestBlocked as exc:
                blocked=True; errors.append({"symbol":symbol,"timeframe":tf,"error":str(exc)[:180]}); break
            except Exception as exc: errors.append({"symbol":symbol,"timeframe":tf,"error":str(exc)[:180]})
            if progress_callback: progress_callback({"attempted":attempted,"seeded":seeded,"skipped":skipped,"total":total,"symbol":symbol,"timeframe":tf,"blocked":blocked})
        if blocked: break
    return {"attempted":attempted,"seeded":seeded,"skipped":skipped,"total":total,"errors":errors[:20],"blocked":blocked,"symbols_targeted":len(ordered),"timeframes":frames,"rows_per_timeframe":limit,"source":"Binance public REST klines via shared limiter"}


def snapshot(mode: str):
    """Normalize public WebSocket caches; never query REST ticker/book endpoints."""
    import market_streams
    feed = market_streams.snapshot(mode)
    now_ms = int(time.time() * 1000)
    if not feed.get("connected") or not feed.get("updated_at") or now_ms - int(feed["updated_at"]) > 15000:
        raise RuntimeError(f"{mode} public ticker WebSocket is disconnected or stale; Binance REST is not used as a fallback.")
    ticks = {}
    for item in feed.get("prices", []):
        symbol = str(item.get("symbol") or "").upper()
        try:
            price = float(item.get("price") or 0)
            opened = float(item.get("open_price") or 0)
            volume = float(item.get("quote_volume_24h") or 0)
        except (TypeError, ValueError):
            continue
        if not symbol or price <= 0:
            continue
        change = ((price / opened) - 1.0) * 100.0 if opened > 0 else 0.0
        ticks[symbol] = {
            "symbol": symbol, "lastPrice": price, "priceChangePercent": change,
            "quoteVolume": volume, "received_at": item.get("received_at"),
        }
    books = dict(feed.get("books") or {})
    premiums = dict(feed.get("premiums") or {})
    return ticks, books, premiums


def candles(mode: str, symbol: str, tf: str, need_avwap: bool = False, allow_rest: bool = False, include_forming: bool = False):
    # Direct scoring consumes the seeded cache and subsequent live WebSocket updates.
    import candle_streams
    raw = candle_streams.get_rows(mode, symbol, tf)
    fresh = candle_streams.is_fresh(mode, symbol, tf)
    if allow_rest: raise RuntimeError("Direct REST candle fallback is disabled; use bounded candle bootstrap.")
    if not raw or len(raw) < 6 or not fresh: return None
    cols = ["time","open","high","low","close","volume","close_time","quote_volume","trades","taker_base","taker_quote","ignore"]
    f = pd.DataFrame(raw, columns=cols)
    for c in ("open","high","low","close","volume","quote_volume","taker_base"):
        f[c] = pd.to_numeric(f[c], errors="coerce")
    # Normal scans use completed candles; live refresh may include the forming candle provisionally.
    if not include_forming:
        f = f.iloc[:-1].reset_index(drop=True)
    else:
        f = f.reset_index(drop=True)
    if len(f) < 6: return None
    c = f.close
    for n in (9,20,50): f[f"ema{n}"] = c.ewm(span=n, adjust=False).mean()
    # Professional technical-analysis context derived from public OHLCV (not order-book/footprint data).
    e12=c.ewm(span=12,adjust=False).mean(); e26=c.ewm(span=26,adjust=False).mean()
    f["macd"]=e12-e26; f["macd_signal"]=f["macd"].ewm(span=9,adjust=False).mean(); f["macd_hist"]=f["macd"]-f["macd_signal"]
    bb_mid=c.rolling(20).mean(); bb_sd=c.rolling(20).std()
    f["bb_mid"]=bb_mid; f["bb_upper"]=bb_mid+2*bb_sd; f["bb_lower"]=bb_mid-2*bb_sd
    f["bb_width_pct"]=(f["bb_upper"]-f["bb_lower"])/bb_mid.replace(0,np.nan)*100
    lo14=f.low.rolling(14).min(); hi14=f.high.rolling(14).max()
    f["stoch_k"]=(c-lo14)/(hi14-lo14).replace(0,np.nan)*100; f["stoch_d"]=f["stoch_k"].rolling(3).mean()
    typical=(f.high+f.low+c)/3; raw_money=typical*f.volume; flow=typical.diff()
    positive=raw_money.where(flow>0,0).rolling(14).sum(); negative=raw_money.where(flow<0,0).rolling(14).sum()
    f["mfi"]=100-100/(1+positive/negative.replace(0,np.nan))
    f["obv"]=(np.sign(c.diff()).fillna(0)*f.volume).cumsum()
    mf_multiplier=((2*c-f.high-f.low)/(f.high-f.low).replace(0,np.nan)).fillna(0)
    f["cmf20"]=(mf_multiplier*f.volume).rolling(20).sum()/f.volume.rolling(20).sum().replace(0,np.nan)
    f["donchian_high"]=f.high.rolling(20).max().shift(1); f["donchian_low"]=f.low.rolling(20).min().shift(1)
    d = c.diff(); up=d.clip(lower=0).ewm(alpha=1/14,adjust=False).mean()
    dn=(-d.clip(upper=0)).ewm(alpha=1/14,adjust=False).mean()
    f["rsi"] = 100-100/(1+up/dn.replace(0,np.nan))
    tr = pd.concat([f.high-f.low,(f.high-c.shift()).abs(),(f.low-c.shift()).abs()],axis=1).max(axis=1)
    f["atr"] = tr.ewm(alpha=1/14,adjust=False).mean()
    f["volx"] = f.volume/f.volume.rolling(20).mean().shift(1).replace(0,np.nan)
    f["buyratio"] = f.taker_base/f.volume.replace(0,np.nan)
    # Approximate candle-level cumulative volume delta from taker-buy base volume.
    f["delta_base"] = 2*f.taker_base-f.volume
    f["cvd"] = f.delta_base.fillna(0).rolling(30,min_periods=1).sum()
    day = pd.to_datetime(f.time,unit="ms",utc=True).dt.strftime("%Y-%m-%d")
    typ = (f.high+f.low+c)/3
    f["vwap"] = (typ*f.volume).groupby(day).cumsum()/f.volume.groupby(day).cumsum().replace(0,np.nan)
    f["avwap_swing_low"]=np.nan; f["avwap_swing_high"]=np.nan
    if need_avwap:
        # Calculate costly swing-anchor series only when the strategy is selected.
        low_anchor=f.low.rolling(50,min_periods=10).apply(lambda x: int(np.argmin(x)),raw=True)
        high_anchor=f.high.rolling(50,min_periods=10).apply(lambda x: int(np.argmax(x)),raw=True)
        for i in range(len(f)):
            if pd.notna(low_anchor.iloc[i]) and pd.notna(high_anchor.iloc[i]):
                li=max(0,i-49)+int(low_anchor.iloc[i]); hi=max(0,i-49)+int(high_anchor.iloc[i])
                vl=f.volume.iloc[li:i+1]; vh=f.volume.iloc[hi:i+1]
                f.loc[i,"avwap_swing_low"]=float((typ.iloc[li:i+1]*vl).sum()/vl.sum()) if vl.sum()>0 else np.nan
                f.loc[i,"avwap_swing_high"]=float((typ.iloc[hi:i+1]*vh).sum()/vh.sum()) if vh.sum()>0 else np.nan
    up_move=f.high.diff(); down_move=-f.low.diff(); pdm=up_move.where((up_move>down_move)&(up_move>0),0.0); mdm=down_move.where((down_move>up_move)&(down_move>0),0.0)
    atr_safe=tr.ewm(alpha=1/14,adjust=False).mean().replace(0,np.nan)
    pdi=100*pdm.ewm(alpha=1/14,adjust=False).mean()/atr_safe; mdi=100*mdm.ewm(alpha=1/14,adjust=False).mean()/atr_safe
    dx=100*(pdi-mdi).abs()/(pdi+mdi).replace(0,np.nan); f["adx"]=dx.ewm(alpha=1/14,adjust=False).mean()
    f["prior_hi"] = f.high.rolling(20).max().shift(1)
    f["prior_lo"] = f.low.rolling(20).min().shift(1)
    f["swing_hi"] = f.high.rolling(5).max().shift(1)
    f["swing_lo"] = f.low.rolling(5).min().shift(1)
    return f

def technical_level_map(f: pd.DataFrame, price: float | None = None) -> dict:
    """Local OHLCV-only support/resistance clusters and retracement/extension levels."""
    if f is None or len(f) < 35:
        return {"available": False, "reason": "Insufficient candle history"}
    x=f.tail(240).reset_index(drop=True)
    current=float(price if price and price>0 else x.close.iloc[-1])
    atr=float(x.atr.iloc[-1]) if "atr" in x and pd.notna(x.atr.iloc[-1]) else current*.005
    tol=max(current*.0025,atr*.35)
    candidates=[]
    for i in range(3,len(x)-3):
        hi=float(x.high.iloc[i]); lo=float(x.low.iloc[i])
        wh=x.high.iloc[i-3:i+4]; wl=x.low.iloc[i-3:i+4]
        if hi>=float(wh.max()) and int((wh==hi).sum())==1:
            candidates.append({"price":hi,"kind":"resistance","source":"swing pivot","weight":2.0,"index":i})
        if lo<=float(wl.min()) and int((wl==lo).sum())==1:
            candidates.append({"price":lo,"kind":"support","source":"swing pivot","weight":2.0,"index":i})
    for n,label in ((20,"20-bar range"),(50,"50-bar range"),(100,"100-bar range")):
        z=x.iloc[-n-1:-1] if len(x)>n else x.iloc[:-1]
        if len(z):
            candidates.extend([
                {"price":float(z.low.min()),"kind":"support","source":label,"weight":1.5,"index":len(x)-1},
                {"price":float(z.high.max()),"kind":"resistance","source":label,"weight":1.5,"index":len(x)-1}])
    def cluster(kind):
        raw=sorted((c for c in candidates if c["kind"]==kind),key=lambda q:q["price"])
        groups=[]
        for c in raw:
            if groups and abs(c["price"]-np.mean([v["price"] for v in groups[-1]]))<=tol: groups[-1].append(c)
            else: groups.append([c])
        levels=[]
        for g in groups:
            p=float(np.average([v["price"] for v in g],weights=[v["weight"] for v in g]))
            if (kind=="support" and p>current+tol) or (kind=="resistance" and p<current-tol): continue
            touches=len(g); recency=max(v["index"] for v in g)
            strength=min(100,round(24+touches*12+max(0,recency-(len(x)-80))*.25))
            levels.append({"price":p,"strength":strength,"touches":touches,
                           "sources":sorted(set(v["source"] for v in g)),
                           "distance_pct":(p/current-1)*100 if current else None})
        levels.sort(key=lambda q:abs(q["distance_pct"] or 0))
        return levels[:4]
    impulse=x.iloc[-101:-1] if len(x)>101 else x.iloc[:-1]
    lo_i=int(np.argmin(impulse.low.to_numpy())); hi_i=int(np.argmax(impulse.high.to_numpy()))
    swing_low=float(impulse.low.iloc[lo_i]); swing_high=float(impulse.high.iloc[hi_i])
    span=max(swing_high-swing_low,1e-12); bullish_impulse=lo_i<hi_i
    ratios=(("23.6%",.236),("38.2%",.382),("50.0%",.5),("61.8%",.618),("78.6%",.786))
    fib=[]
    for label,r in ratios:
        p=swing_high-span*r if bullish_impulse else swing_low+span*r
        fib.append({"ratio":label,"price":float(p),"distance_pct":(float(p)/current-1)*100 if current else None,
                    "zone":"discount retracement" if bullish_impulse else "premium retracement"})
    extensions=[]
    for label,r in (("127.2%",1.272),("161.8%",1.618)):
        p=swing_low+span*r if bullish_impulse else swing_high-span*r
        extensions.append({"ratio":label,"price":float(p)})
    return {"available":True,"current_price":current,"atr_tolerance":tol,
            "support":cluster("support"),"resistance":cluster("resistance"),
            "fibonacci":{"impulse":"low-to-high" if bullish_impulse else "high-to-low",
                         "swing_low":swing_low,"swing_high":swing_high,
                         "retracements":fib,"extensions":extensions},
            "method":"Confirmed 3+3 fractal pivots clustered with completed 20/50/100-bar extremes; 100-bar range Fibonacci. OHLCV-derived, not order-book liquidity."}


def clip(v): return max(0, min(25, float(v)))


def normalize_strategy_score(active_scores):
    """Normalize top-three playbook confluence so score scale is selection-count invariant."""
    values=[float(v) for v in active_scores if float(v)>0][:3]
    if not values:
        return 0
    weights=[0.70,0.20,0.10][:len(values)]
    return round((sum(w*v for w,v in zip(weights,values))/sum(weights))/25*100)


def score_side(f: pd.DataFrame, side: str):
    c, p = f.iloc[-1], f.iloc[-2]
    long = side in ("BUY", "LONG")
    direction = 1 if long else -1
    trend = bool(c.close > c.ema9 > c.ema20 > c.ema50) if long else bool(c.close < c.ema9 < c.ema20 < c.ema50)
    pull = bool(c.low <= c.ema20*1.004 and c.close > c.ema20) if long else bool(c.high >= c.ema20*.996 and c.close < c.ema20)
    trend_pts = (15 if trend else 0) + (10 if pull else 0)

    vwap_cross = bool(p.close <= p.vwap and c.close > c.vwap) if long else bool(p.close >= p.vwap and c.close < c.vwap)
    vwap_pts = (16 if vwap_cross else 0) + (5 if (c.close > c.vwap if long else c.close < c.vwap) else 0) + (4 if trend else 0)

    breakout = bool(c.close > c.prior_hi) if long else bool(c.close < c.prior_lo)
    vol = float(c.volx) if pd.notna(c.volx) else 0
    breakout_pts = (14 if breakout else 0) + (7 if vol >= 1.5 else 4 if vol >= 1.2 else 0) + (4 if float(c.atr)/float(c.close) > .001 else 0)

    # Liquidity sweep -> displacement / market-structure shift -> OB/FVG retracement.
    sweep_window=f.iloc[-6:]
    swept = bool(((sweep_window.low < sweep_window.prior_lo) & (sweep_window.close > sweep_window.prior_lo)).any()) if long else bool(((sweep_window.high > sweep_window.prior_hi) & (sweep_window.close < sweep_window.prior_hi)).any())
    mss = bool(c.close > p.swing_hi) if long else bool(c.close < p.swing_lo)
    body = abs(float(c.close)-float(c.open))
    atr = max(float(c.atr), 1e-12)
    displacement = body >= 1.15*atr and (c.close > c.open if long else c.close < c.open) and vol >= 1.25
    # Three-candle imbalance; midpoint proximity is a possible retracement zone.
    fvg = bool(f.high.iloc[-3] < f.low.iloc[-1]) if long else bool(f.low.iloc[-3] > f.high.iloc[-1])
    fvg_mid = (float(f.high.iloc[-3])+float(f.low.iloc[-1]))/2 if long else (float(f.low.iloc[-3])+float(f.high.iloc[-1]))/2
    fvg_near = fvg and abs(float(c.close)-fvg_mid) <= .65*atr
    # Last opposite candle before a displacement is a mechanical order-block proxy.
    ob = False
    for j in range(len(f)-2, max(0,len(f)-7), -1):
        row=f.iloc[j]
        opposite = row.close < row.open if long else row.close > row.open
        if opposite and displacement: ob=True; break
    inflection = bool(c.close > p.swing_hi and c.low <= p.swing_hi*1.003) if long else bool(c.close < p.swing_lo and c.high >= p.swing_lo*.997)
    liq_pts = (5 if swept else 0)+(5 if mss else 0)+(4 if displacement else 0)+(4 if fvg_near else 0)+(3 if ob else 0)+(4 if inflection else 0)
    # A full high-confluence reading requires the sweep -> structure shift -> displacement/FVG sequence.
    if not (swept and mss and displacement and fvg_near): liq_pts=min(liq_pts,12)

    # Fibonacci retracement confluence of the recent 50-bar impulse.
    recent=f.iloc[-51:-1]
    hi=float(recent.high.max()); lo=float(recent.low.min()); span=max(hi-lo,1e-12)
    levels=[hi-span*x for x in (.382,.5,.618)] if long else [lo+span*x for x in (.382,.5,.618)]
    fib_near=min(abs(float(c.close)-x) for x in levels) <= .35*atr
    fib_pts=(12 if fib_near else 0)+(8 if trend else 0)+(5 if (mss or pull) else 0)

    rsi=float(c.rsi) if pd.notna(c.rsi) else 50
    momentum = 6 if (52 <= rsi <= 72 if long else 28 <= rsi <= 48) else 0
    flow = float(c.buyratio) if pd.notna(c.buyratio) else .5
    flow_pts=(10 if (flow>=.55 if long else flow<=.45) else 0)+(5 if vol>=1.2 else 0)+(5 if (rsi>=50 if long else rsi<=50) else 0)+(5 if pd.notna(c.adx) and float(c.adx)>=18 else 0)
    # Distinct futures-oriented playbooks: VWAP retest, breakout retest,
    # volatility expansion, failed-breakout reversal, EMA continuation, range fade.
    vwap_pullback = bool(
        (c.low <= c.vwap*1.003 and c.close > c.vwap and c.close > c.open)
        if long else
        (c.high >= c.vwap*.997 and c.close < c.vwap and c.close < c.open)
    )
    vwap_pullback_pts = (15 if vwap_pullback else 0) + (5 if trend else 0) + (5 if vol >= 1.1 else 0)

    level = float(c.prior_hi) if long and pd.notna(c.prior_hi) else float(c.prior_lo) if (not long and pd.notna(c.prior_lo)) else np.nan
    recent_retest = f.iloc[-4:-1]
    if np.isfinite(level):
        broke = bool((recent_retest.close > level).any()) if long else bool((recent_retest.close < level).any())
        retested = bool((recent_retest.low <= level*1.003).any() and c.close > level) if long else bool((recent_retest.high >= level*.997).any() and c.close < level)
    else:
        broke = retested = False
    breakout_retest_pts = (15 if broke and retested else 0) + (5 if vol >= 1.25 else 0) + (5 if (c.close > c.ema9 if long else c.close < c.ema9) else 0)

    atr_pct = float(c.atr)/max(float(c.close),1e-12)
    prior_atr = f.atr.iloc[-21:-1].median()
    compressed = pd.notna(prior_atr) and float(f.atr.iloc[-6:-1].median()) < float(prior_atr)*.85
    expansion = pd.notna(prior_atr) and float(c.atr) > float(prior_atr)*1.15
    directional = c.close > c.open if long else c.close < c.open
    range_expansion_pts = (12 if compressed and expansion and directional else 0) + (8 if vol >= 1.5 else 0) + (5 if trend else 0)

    # Directionally correct failed-breakout/reclaim: bullish failed breakdown for LONG,
    # bearish failed breakout for SHORT. The prior implementation scored the opposite.
    failed = bool(
        ((f.low.iloc[-5:-1] < f.prior_lo.iloc[-5:-1]) & (f.close.iloc[-5:-1] > f.prior_lo.iloc[-5:-1])).any()
        if long else
        ((f.high.iloc[-5:-1] > f.prior_hi.iloc[-5:-1]) & (f.close.iloc[-5:-1] < f.prior_hi.iloc[-5:-1])).any()
    )
    failed_breakout_pts = (15 if failed else 0) + (5 if (c.close > c.open if long else c.close < c.open) else 0) + (5 if vol >= 1.1 else 0)

    ema_cont = bool(c.close > c.ema20 > c.ema50 and c.ema20 > p.ema20 and 48 <= rsi <= 70) if long else bool(c.close < c.ema20 < c.ema50 and c.ema20 < p.ema20 and 30 <= rsi <= 52)
    ema_continuation_pts = 25 if ema_cont else 0

    # Range fades are deliberately capped unless ADX is low and price rejects an outer band.
    mid = f.close.rolling(20).mean().iloc[-1]
    sd = f.close.rolling(20).std().iloc[-1]
    upper, lower = mid+2*sd, mid-2*sd
    range_fade = bool(c.high >= upper and c.close < upper and c.close < c.open) if not long else bool(c.low <= lower and c.close > lower and c.close > c.open)
    range_reversion_pts = (15 if range_fade and pd.notna(c.adx) and c.adx < 20 else 0) + (5 if pd.notna(c.adx) and c.adx < 18 else 0) + (5 if vol >= 1.1 else 0)

    # Anchored-VWAP columns are populated only when that strategy is selected.
    # Unit tests and scans without it must remain valid and score it as unavailable.
    avwap_low=c.get("avwap_swing_low", np.nan)
    avwap_high=c.get("avwap_swing_high", np.nan)
    avwap=float(avwap_low) if long and pd.notna(avwap_low) else float(avwap_high) if pd.notna(avwap_high) else np.nan
    anchored_vwap_pts=((15 if ((c.low<=avwap*1.003 and c.close>avwap) if long else (c.high>=avwap*.997 and c.close<avwap)) else 0)+(5 if trend else 0)+(5 if vol>=1.1 else 0)) if np.isfinite(avwap) else 0

    # True 30-minute UTC opening range: scale the number of bars to the chart interval.
    # Disable on daily/weekly candles, where an intraday opening range is not meaningful.
    utc_day=pd.to_datetime(f.time,unit="ms",utc=True).dt.floor("D")
    day_rows=f.loc[utc_day==utc_day.iloc[-1]]
    tf_ms={"1m":60_000,"3m":180_000,"5m":300_000,"15m":900_000,"30m":1_800_000,
           "1h":3_600_000,"2h":7_200_000,"4h":14_400_000,"1d":86_400_000,"1w":604_800_000}
    interval_ms=int(f.time.iloc[-1]-f.time.iloc[-2]) if len(f)>1 else 60_000
    opening_bars=max(1,int(np.ceil(1_800_000/max(interval_ms,1))))
    day_start=int(pd.Timestamp(utc_day.iloc[-1]).timestamp()*1000)
    range_formed=(interval_ms<86_400_000 and int(f.time.iloc[-1])>=day_start+1_800_000 and len(day_rows)>=opening_bars)
    opening=day_rows.iloc[:opening_bars] if range_formed else day_rows.iloc[:0]
    or_high=float(opening.high.max()) if len(opening) else np.nan
    or_low=float(opening.low.min()) if len(opening) else np.nan
    opening_breakout_pts=(15 if np.isfinite(or_high) and ((c.close>or_high and long) or (c.close<or_low and not long)) else 0)+(5 if vol>=1.25 else 0)+(5 if trend else 0)

    # Spot-oriented intraday playbooks; directional SELL-side scores are bearish bias only.
    rsi_reset = (42 <= rsi <= 58 and c.close > c.ema20 and c.ema20 > p.ema20) if long else (42 <= rsi <= 58 and c.close < c.ema20 and c.ema20 < p.ema20)
    rsi_reset_pts=(15 if rsi_reset else 0)+(5 if trend else 0)+(5 if vol>=1.15 else 0)

    bb_mid=f.close.rolling(20).mean(); bb_std=f.close.rolling(20).std()
    bb_width=(4*bb_std/bb_mid.replace(0,np.nan))
    squeeze=bb_width.iloc[-2] <= bb_width.rolling(50).quantile(.2).iloc[-2] if pd.notna(bb_width.rolling(50).quantile(.2).iloc[-2]) else False
    bb_upper=bb_mid.iloc[-1]+2*bb_std.iloc[-1]; bb_lower=bb_mid.iloc[-1]-2*bb_std.iloc[-1]
    bb_break=(c.close>bb_upper if long else c.close<bb_lower)
    bollinger_squeeze_pts=(15 if squeeze and bb_break else 0)+(5 if vol>=1.3 else 0)+(5 if trend else 0)

    support_reject=(c.low<=c.prior_lo*1.004 and c.close>c.prior_lo and c.close>c.open) if long else (c.high>=c.prior_hi*.996 and c.close<c.prior_hi and c.close<c.open)
    support_rejection_pts=(15 if support_reject else 0)+(5 if vol>=1.1 else 0)+(5 if (c.close>c.ema20 if long else c.close<c.ema20) else 0)

    body=abs(float(c.close)-float(c.open)); candle_range=max(float(c.high-c.low),1e-12)
    climax=(vol>=2.0 and body/candle_range<.35 and ((c.close<c.open) if long else (c.close>c.open)))
    volume_climax_reversal_pts=(15 if climax else 0)+(5 if (c.close>c.ema20 if long else c.close<c.ema20) else 0)+(5 if pd.notna(c.adx) and c.adx<25 else 0)

    relative_volume_trend_pts=(10 if vol>=1.5 else 0)+(5 if trend else 0)+(5 if (c.close>c.vwap if long else c.close<c.vwap) else 0)+(5 if pd.notna(c.adx) and c.adx>=18 else 0)
    macd=float(c.get("macd",0)) if pd.notna(c.get("macd",0)) else 0.0
    macd_signal=float(c.get("macd_signal",0)) if pd.notna(c.get("macd_signal",0)) else 0.0
    macd_hist=float(c.get("macd_hist",0)) if pd.notna(c.get("macd_hist",0)) else 0.0
    prior_macd_hist=float(p.get("macd_hist",0)) if pd.notna(p.get("macd_hist",0)) else 0.0
    mfi=float(c.get("mfi",50)) if pd.notna(c.get("mfi",50)) else 50.0
    cmf=float(c.get("cmf20",0)) if pd.notna(c.get("cmf20",0)) else 0.0
    obv_now=float(c.get("obv",0)) if pd.notna(c.get("obv",0)) else 0.0
    obv_prior=float(f.obv.iloc[-6]) if "obv" in f.columns and pd.notna(f.obv.iloc[-6]) else obv_now
    donch_high=c.get("donchian_high",np.nan); donch_low=c.get("donchian_low",np.nan)
    macd_momentum_pts=(15 if ((macd>macd_signal and macd_hist>0) if long else (macd<macd_signal and macd_hist<0)) else 0)+(5 if (macd_hist>prior_macd_hist if long else macd_hist<prior_macd_hist) else 0)+(5 if trend else 0)
    money_flow_confirmation_pts=(10 if ((mfi>=55 and cmf>0) if long else (mfi<=45 and cmf<0)) else 0)+(8 if ((obv_now>obv_prior if long else obv_now<obv_prior)) else 0)+(7 if (c.close>c.vwap if long else c.close<c.vwap) else 0)
    donchian_breakout_pts=(15 if ((pd.notna(donch_high) and c.close>donch_high) if long else (pd.notna(donch_low) and c.close<donch_low)) else 0)+(5 if vol>=1.25 else 0)+(5 if trend else 0)
    trend_strength_adx_pts=(10 if pd.notna(c.adx) and c.adx>=20 else 0)+(8 if trend else 0)+(7 if (c.ema20>p.ema20 if long else c.ema20<p.ema20) else 0)

    # Turtle Soup: sweep a prior 20-bar extreme and close back inside it.
    turtle_soup = bool((c.low < c.prior_lo and c.close > c.prior_lo and c.close > c.open) if long else (c.high > c.prior_hi and c.close < c.prior_hi and c.close < c.open))
    turtle_soup_pts=(15 if turtle_soup else 0)+(5 if vol>=1.2 else 0)+(5 if (c.close>c.ema9 if long else c.close<c.ema9) else 0)

    # Equal-high/low sweep: recent swing levels cluster within 0.15%, then get swept/reclaimed.
    prior=f.iloc[-31:-1]
    tol=max(float(c.close)*.0015, float(c.atr)*.12)
    eq_low=bool((prior.low.sub(float(prior.low.min())).abs()<=tol).sum()>=2)
    eq_high=bool((prior.high.sub(float(prior.high.max())).abs()<=tol).sum()>=2)
    equal_sweep=bool((eq_low and c.low<prior.low.min() and c.close>prior.low.min()) if long else (eq_high and c.high>prior.high.max() and c.close<prior.high.max()))
    equal_level_sweep_pts=(15 if equal_sweep else 0)+(5 if vol>=1.15 else 0)+(5 if displacement else 0)

    # Rolling CVD divergence: price makes a fresh 20-bar extreme without confirming CVD.
    cvd=f["cvd"] if "cvd" in f.columns else pd.Series(np.zeros(len(f)),index=f.index)
    cvd_div=bool((c.low<=f.low.iloc[-21:-1].min() and float(c.get("cvd",0))>cvd.iloc[-21:-1].min()) if long else (c.high>=f.high.iloc[-21:-1].max() and float(c.get("cvd",0))<cvd.iloc[-21:-1].max()))
    cvd_divergence_pts=(15 if cvd_div else 0)+(5 if vol>=1.1 else 0)+(5 if (c.close>c.open if long else c.close<c.open) else 0)

    # Breaker/mitigation are deliberately mechanical OHLCV proxies, not exchange order-block data.
    bos=bool(c.close>p.swing_hi if long else c.close<p.swing_lo)
    opposing=None
    for j in range(len(f)-3,max(0,len(f)-9),-1):
        row=f.iloc[j]
        if (row.close<row.open if long else row.close>row.open):
            opposing=row
            break
    breaker_touch=bool(opposing is not None and ((c.low<=max(opposing.open,opposing.close) and c.close>opposing.high) if long else (c.high>=min(opposing.open,opposing.close) and c.close<opposing.low)))
    breaker_block_pts=(15 if breaker_touch and bos else 0)+(5 if trend else 0)+(5 if vol>=1.1 else 0)
    mitigation_touch=bool(opposing is not None and ((c.low<=max(opposing.open,opposing.close) and c.close>c.open) if long else (c.high>=min(opposing.open,opposing.close) and c.close<c.open)))
    mitigation_block_pts=(12 if mitigation_touch else 0)+(8 if bos else 0)+(5 if vol>=1.1 else 0)

    # Premium/discount relative to the prior 50 completed candles' dealing range.
    dealing= f.iloc[-51:-1]
    dealing_low=float(dealing.low.min()); dealing_high=float(dealing.high.max()); equilibrium=(dealing_low+dealing_high)/2
    pd_zone=bool(c.close<=equilibrium if long else c.close>=equilibrium)
    premium_discount_pts=(15 if pd_zone else 0)+(5 if mss else 0)+(5 if trend else 0)

    # Absorption/exhaustion proxy: high relative volume, small real body, wick rejection and opposing delta.
    body_ratio=abs(float(c.close-c.open))/max(float(c.high-c.low),1e-12)
    delta=float(c.get("delta_base",0)) if pd.notna(c.get("delta_base",0)) else 0
    absorption=bool(vol>=1.5 and body_ratio<=.35 and ((c.close>c.open and delta<0) if long else (c.close<c.open and delta>0)))
    absorption_exhaustion_pts=(15 if absorption else 0)+(5 if (c.close>c.ema20 if long else c.close<c.ema20) else 0)+(5 if pd.notna(c.adx) and c.adx<30 else 0)

    return {
        "macd_momentum": clip(macd_momentum_pts),
        "money_flow_confirmation": clip(money_flow_confirmation_pts),
        "donchian_breakout": clip(donchian_breakout_pts),
        "trend_strength_adx": clip(trend_strength_adx_pts),
        "trend_pullback": clip(trend_pts),
        "vwap_reclaim": clip(vwap_pts),
        "breakout_volume": clip(breakout_pts),
        "liquidity_fvg": clip(liq_pts),
        "fib_retest": clip(fib_pts),
        "momentum_flow": clip(momentum+flow_pts),
        "vwap_pullback": clip(vwap_pullback_pts),
        "breakout_retest": clip(breakout_retest_pts),
        "range_expansion": clip(range_expansion_pts),
        "failed_breakout": clip(failed_breakout_pts),
        "ema_continuation": clip(ema_continuation_pts),
        "range_reversion": clip(range_reversion_pts),
        "anchored_vwap": clip(anchored_vwap_pts),
        "opening_range_breakout": clip(opening_breakout_pts),
        "oi_price_confirmation": 0.0,
        "funding_extreme_reversal": 0.0,
        "oi_acceleration": 0.0,
        "oi_flush_reversal": 0.0,
        "rsi_reset_continuation": clip(rsi_reset_pts),
        "bollinger_squeeze": clip(bollinger_squeeze_pts),
        "support_rejection": clip(support_rejection_pts),
        "volume_climax_reversal": clip(volume_climax_reversal_pts),
        "relative_volume_trend": clip(relative_volume_trend_pts),
        "turtle_soup": clip(turtle_soup_pts),
        "equal_level_sweep": clip(equal_level_sweep_pts),
        "cvd_divergence": clip(cvd_divergence_pts),
        "breaker_block": clip(breaker_block_pts),
        "mitigation_block": clip(mitigation_block_pts),
        "premium_discount": clip(premium_discount_pts),
        "absorption_exhaustion": clip(absorption_exhaustion_pts),
    }

def entry_trigger(f: pd.DataFrame, side: str, strategy: str):
    """Require a strategy-specific closed-candle trigger before a score becomes actionable."""
    c, p = f.iloc[-1], f.iloc[-2]
    long = side in ("BUY", "LONG")
    bullish = bool(c.close > c.open)
    bearish = bool(c.close < c.open)
    directional = bullish if long else bearish
    vol = float(c.volx) if pd.notna(c.volx) else 0.0
    close_above = bool(c.close > c.ema9 > c.ema20) if long else bool(c.close < c.ema9 < c.ema20)
    vwap_reclaim = bool(p.close <= p.vwap and c.close > c.vwap and bullish) if long else bool(p.close >= p.vwap and c.close < c.vwap and bearish)
    ema_pullback = bool(c.low <= c.ema20 * 1.004 and c.close > c.ema20 and bullish) if long else bool(c.high >= c.ema20 * .996 and c.close < c.ema20 and bearish)
    breakout = bool(c.close > c.prior_hi and vol >= 1.15 and bullish) if long else bool(c.close < c.prior_lo and vol >= 1.15 and bearish)
    sweep_reclaim = bool(c.low < c.prior_lo and c.close > c.prior_lo and bullish) if long else bool(c.high > c.prior_hi and c.close < c.prior_hi and bearish)
    failed_reclaim = bool(((f.low.iloc[-5:-1] < f.prior_lo.iloc[-5:-1]) & (f.close.iloc[-5:-1] > f.prior_lo.iloc[-5:-1])).any()) if long else bool(((f.high.iloc[-5:-1] > f.prior_hi.iloc[-5:-1]) & (f.close.iloc[-5:-1] < f.prior_hi.iloc[-5:-1])).any())
    if strategy in ("breakout_volume", "donchian_breakout", "range_expansion"):
        return (breakout, "confirmed_breakout" if breakout else None)
    if strategy == "opening_range_breakout":
        day=pd.to_datetime(f.time,unit="ms",utc=True).dt.floor("D")
        day_rows=f.loc[day==day.iloc[-1]]
        interval_ms=max(1,int(f.time.iloc[-1]-f.time.iloc[-2]))
        bars=max(1,int(np.ceil(1_800_000/interval_ms)))
        day_start=int(pd.Timestamp(day.iloc[-1]).timestamp()*1000)
        formed=interval_ms<86_400_000 and int(f.time.iloc[-1])>=day_start+1_800_000 and len(day_rows)>=bars
        opening=day_rows.iloc[:bars] if formed else day_rows.iloc[:0]
        level=float(opening.high.max()) if long and len(opening) else float(opening.low.min()) if len(opening) else np.nan
        ok=bool(np.isfinite(level) and (c.close>level if long else c.close<level) and directional and vol>=1.15)
        return (ok, "30m_opening_range_breakout" if ok else None)
    if strategy == "bollinger_squeeze":
        width=4*f.close.rolling(20).std()/f.close.rolling(20).mean().replace(0,np.nan)
        threshold=width.rolling(50).quantile(.2).iloc[-2] if len(width)>=51 else np.nan
        squeeze=bool(pd.notna(threshold) and width.iloc[-2]<=threshold)
        upper=f.close.rolling(20).mean().iloc[-1]+2*f.close.rolling(20).std().iloc[-1]
        lower=f.close.rolling(20).mean().iloc[-1]-2*f.close.rolling(20).std().iloc[-1]
        ok=bool(squeeze and (c.close>upper if long else c.close<lower) and directional and vol>=1.15)
        return (ok, "bollinger_squeeze_expansion" if ok else None)
    if strategy == "breakout_retest":
        level=float(c.prior_hi) if long else float(c.prior_lo)
        recent=f.iloc[-4:-1]
        broke=bool((recent.close>level).any()) if long else bool((recent.close<level).any())
        held=bool(c.low<=level*1.003 and c.close>level) if long else bool(c.high>=level*.997 and c.close<level)
        ok=broke and held and directional and vol>=1.0
        return (ok, "breakout_retest_held" if ok else None)
    if strategy in ("trend_pullback", "vwap_reclaim", "vwap_pullback", "ema_continuation",
                    "anchored_vwap", "rsi_reset_continuation", "support_rejection", "fib_retest"):
        ok = ema_pullback or vwap_reclaim
        if strategy=="support_rejection":
            ok=bool(c.low<=c.prior_lo*1.004 and c.close>c.prior_lo and bullish) if long else bool(c.high>=c.prior_hi*.996 and c.close<c.prior_hi and bearish)
        elif strategy=="anchored_vwap":
            anchor=c.get("avwap_swing_low",np.nan) if long else c.get("avwap_swing_high",np.nan)
            ok=bool(pd.notna(anchor) and (c.low<=anchor*1.003 and c.close>anchor and bullish if long else c.high>=anchor*.997 and c.close<anchor and bearish))
        elif strategy=="fib_retest":
            prior=f.iloc[-51:-1]
            hi=float(prior.high.max()); lo=float(prior.low.min()); span=max(hi-lo,1e-12)
            levels=[hi-span*x for x in (.382,.5,.618)] if long else [lo+span*x for x in (.382,.5,.618)]
            ok=min(abs(float(c.close)-x) for x in levels)<=.35*float(c.atr) and directional and close_above
        return (ok, "confirmed_pullback_or_reclaim" if ok else None)
    if strategy in ("liquidity_fvg", "turtle_soup", "equal_level_sweep", "breaker_block",
                    "mitigation_block", "premium_discount", "absorption_exhaustion", "cvd_divergence"):
        structure = bool(c.close > p.swing_hi and bullish) if long else bool(c.close < p.swing_lo and bearish)
        ok = sweep_reclaim or (structure and vol >= 1.0)
        return (ok, "liquidity_reclaim_or_structure_shift" if ok else None)
    if strategy == "failed_breakout":
        return (failed_reclaim and directional, "failed_breakout_reclaim" if failed_reclaim and directional else None)
    if strategy == "range_reversion":
        mid=f.close.rolling(20).mean().iloc[-1]; sd=f.close.rolling(20).std().iloc[-1]
        lower, upper=mid-2*sd, mid+2*sd
        ok=bool(c.low<=lower and c.close>lower and bullish) if long else bool(c.high>=upper and c.close<upper and bearish)
        return (ok, "range_edge_rejection" if ok else None)
    if strategy in ("oi_price_confirmation", "oi_acceleration", "oi_flush_reversal", "funding_extreme_reversal"):
        ok=directional and close_above and vol >= 1.0
        return (bool(ok), "derivatives_confirmed_reversal_or_continuation" if ok else None)
    # Momentum/flow/ADX playbooks still require directional price confirmation.
    flow=float(c.buyratio) if pd.notna(c.buyratio) else .5
    flow_ok=flow >= .50 if long else flow <= .50
    ok=directional and close_above and flow_ok and vol >= 1.0
    return (bool(ok), "directional_momentum_confirmation" if ok else None)


def scan_pair(mode: str, quote: str, symbol: str, timeframes: list[str], strategies: list[str],
              tick: dict, book: dict, premium: dict, capital: float, risk_pct: float, leverage: int, min_score: int, oi_change: float | None = None, allow_rest: bool = False, include_forming: bool = False):
    # Always calculate the requested frame and the 1h/4h change fields.
    needed=list(dict.fromkeys(timeframes+["1h","4h"]))
    frames={}
    for tf in needed:
        if tf == "1s": continue
        frames[tf]=candles(mode,symbol,tf,"anchored_vwap" in strategies,allow_rest=allow_rest,include_forming=include_forming)
    sides=["BUY","SELL"] if mode=="Spot" else ["LONG","SHORT"]
    try:
        bid=float(book.get("bidPrice",0)); ask=float(book.get("askPrice",0))
        spread=(ask-bid)/((ask+bid)/2)*10000 if bid>0 and ask>0 else None
    except Exception: spread=None
    price=float(tick.get("lastPrice",0) or 0)
    ch24=float(tick.get("priceChangePercent",0) or 0)
    qvol=float(tick.get("quoteVolume",0) or 0)
    premium_rate=float(premium.get("lastFundingRate",0))*100 if premium else None
    mark=float(premium.get("markPrice",price) or price) if premium else price
    index=float(premium.get("indexPrice",mark) or mark) if premium else mark
    basis=(mark/index-1)*100 if index else None
    micro={}
    try:
        import microstructure_streams
        micro=microstructure_streams.snapshot(mode,symbol)
    except Exception:
        micro={}
    out=[]
    for tf in [x for x in timeframes if x != "1s"]:
        f=frames.get(tf)
        if f is None or len(f)<6: continue
        last=f.iloc[-1]
        # Use executable-side top-of-book as the entry estimate; candle close remains
        # the signal reference. This avoids presenting a stale candle close as a fill.
        try:
            bid=float(book.get("bidPrice",0)); ask=float(book.get("askPrice",0))
        except (TypeError,ValueError):
            bid=ask=0.0
        signal_close=float(last.close)
        from pattern_detector import detect_patterns
        from smc_detector import detect_smc
        # Pattern and SMC classifications must use completed candles only.
        # Provisional scoring may include the active candle, but labels must not.
        completed_f=f.iloc[:-1].reset_index(drop=True) if include_forming else f
        pattern_data=detect_patterns(completed_f)
        smc_data=detect_smc(completed_f) if len(completed_f)>=35 else {"available": False, "note": "At least 35 completed candles are required."}
        for side in sides:
            entry=(ask if side in ("BUY","LONG") and ask>0 else bid if side in ("SELL","SHORT") and bid>0 else signal_close)
            atr=max(float(last.atr),entry*.0005)
            parts=score_side(f,side)
            if mode=="Futures":
                candle_move=(float(last.close)/float(f.iloc[-2].close)-1)*100 if float(f.iloc[-2].close) else 0
                oi_ok=oi_change is not None and oi_change>=0.75 and ((candle_move>0 and side=="LONG") or (candle_move<0 and side=="SHORT"))
                crowded=(premium_rate is not None and ((premium_rate>=0.04 and side=="SHORT") or (premium_rate<=-0.04 and side=="LONG")))
                parts["oi_price_confirmation"]=25.0 if oi_ok else 0.0
                parts["funding_extreme_reversal"]=25.0 if crowded else 0.0
                oi_accel=oi_change is not None and oi_change>=1.0 and ((candle_move>0 and side=="LONG") or (candle_move<0 and side=="SHORT"))
                oi_flush=oi_change is not None and oi_change<=-1.0 and ((candle_move>0 and side=="LONG") or (candle_move<0 and side=="SHORT"))
                parts["oi_acceleration"]=25.0 if oi_accel else 0.0
                parts["oi_flush_reversal"]=25.0 if oi_flush else 0.0
            # Deterministic strategy ordering makes tie-breaks reproducible across restarts.
            selected=sorted({k for k in strategies if k in STRATEGIES})
            if not selected: continue
            # Score the best active playbook first; other selected playbooks add
            # confluence only when they independently produce evidence. This avoids
            # diluting a valid setup merely because the user enabled more strategies.
            active_scores=sorted((float(parts[k]) for k in selected),reverse=True)
            best=active_scores[0] if active_scores else 0.0
            second=active_scores[1] if len(active_scores)>1 else 0.0
            third=active_scores[2] if len(active_scores)>2 else 0.0
            # Multi-timeframe agreement is a small, separate adjustment.
            higher=[frames[x].iloc[-1] for x in ("15m","1h","4h","1d","1w") if x in frames and x != tf and frames[x] is not None]
            mtf_adjustment=0
            if higher:
                agree=sum((r.close>r.ema20 if side in ("BUY","LONG") else r.close<r.ema20) for r in higher)
                mtf_adjustment=round((agree/len(higher)-.5)*10)
            score=max(0,min(100,normalize_strategy_score(active_scores)+mtf_adjustment))
            swing_stop=float(f.low.iloc[-6:].min())-.1*atr if side in ("BUY","LONG") else float(f.high.iloc[-6:].max())+.1*atr
            structure_dist=max(0.0,entry-swing_stop) if side in ("BUY","LONG") else max(0.0,swing_stop-entry)
            dist=max(1.35*atr,structure_dist,entry*.0008)
            d=1 if side in ("BUY","LONG") else -1
            stop=entry-d*dist; tp1=entry+d*dist*2; tp2=entry+d*dist*4
            risk_cap=max(0.0,capital*risk_pct/100)
            qty=risk_cap/dist if dist>0 else 0.0
            max_notional=capital*(leverage if mode=="Futures" else 1)
            qty=min(qty,max_notional/entry if entry else 0.0)
            notional=qty*entry
            actual_risk=qty*dist
            sizing_applicable=not (mode=="Spot" and side=="SELL")
            if not sizing_applicable:
                qty=None; notional=None; actual_risk=None
                stop=None; tp1=None; tp2=None
            components={k:round(parts[k],1) for k in selected}
            # A minimum liquidity and spread penalty prevents thin markets ranking too highly.
            liquidity_penalty=0
            if qvol < 100000: liquidity_penalty=15
            elif qvol < 500000: liquidity_penalty=7
            if spread is None: liquidity_penalty+=8
            elif spread>30: liquidity_penalty+=15
            elif spread>15: liquidity_penalty+=7
            score=max(0,min(100,score-liquidity_penalty))
            trigger_options=[]
            for strategy in selected:
                is_triggered,reason=entry_trigger(f,side,strategy)
                if is_triggered and float(parts.get(strategy,0))>0:
                    trigger_options.append((float(parts.get(strategy,0)),strategy,reason))
            if trigger_options:
                _,best_strategy,trigger_reason=max(trigger_options,key=lambda x:(x[0],x[1]))
                triggered=True
            else:
                best_strategy=max(selected,key=lambda k:(float(parts.get(k,0)),k))
                triggered=False
                trigger_reason=None
            if triggered:
                supporting=sorted((float(parts[k]) for k in selected if k!=best_strategy and float(parts.get(k,0))>0),reverse=True)[:2]
                score=max(0,min(100,normalize_strategy_score([float(parts[best_strategy]),*supporting])+mtf_adjustment-liquidity_penalty))
            qualified=bool(score>=min_score and triggered)
            setup_state="QUALIFIED" if qualified else "TRIGGERED_LOW_SCORE" if triggered else "ARMED" if score>=max(45,min_score-10) else "WATCH"
            micro_adjustment=0
            if micro.get("status")=="ok" and int(micro.get("depth_age_ms",999999))<=10000:
                imb=float(micro.get("book",{}).get("weighted_imbalance_pct",0) or 0)
                prof=micro.get("volume_profile_15m",{}) or {}
                # Do not treat a short post-subscription sample as a complete 15m delta.
                delta_usable=(int(prof.get("trades",0) or 0)>=20 and float(prof.get("observed_window_pct",0) or 0)>=50)
                delta_pct=float(prof.get("delta_pct",0) or 0) if delta_usable else 0.0
                if side in ("BUY","LONG"):
                    micro_adjustment += 2 if imb>=15 else -2 if imb<=-20 else 0
                    if delta_usable: micro_adjustment += 2 if delta_pct>=8 else -2 if delta_pct<=-12 else 0
                else:
                    micro_adjustment += 2 if imb<=-15 else -2 if imb>=20 else 0
                    if delta_usable: micro_adjustment += 2 if delta_pct<=-8 else -2 if delta_pct>=12 else 0
                if mode=="Futures":
                    liq=micro.get("liquidations_15m") or {}
                    liq_buy=float(liq.get("buy_side_notional",0) or 0)
                    liq_sell=float(liq.get("sell_side_notional",0) or 0)
                    if liq.get("sample_complete") and not liq.get("buffer_capped"):
                        if side=="LONG" and liq_sell>liq_buy*1.5 and liq_sell>0: micro_adjustment+=1
                        if side=="SHORT" and liq_buy>liq_sell*1.5 and liq_buy>0: micro_adjustment+=1
            score=max(0,min(100,score+micro_adjustment))
            qualified=bool(score>=min_score and triggered)
            setup_state="QUALIFIED" if qualified else "TRIGGERED_LOW_SCORE" if triggered else "ARMED" if score>=max(45,min_score-10) else "WATCH"
            out.append({
                "mode":mode,"quote_asset":quote,"symbol":symbol,"timeframe":tf,"side":side,
                "score":score,"components":components,"qualified":qualified,
                "status":"BUY" if mode=="Spot" and side=="BUY" and qualified else "SELL" if mode=="Spot" and side=="SELL" and qualified else "LONG" if mode=="Futures" and side=="LONG" and qualified else "SHORT" if mode=="Futures" and side=="SHORT" and qualified else "WATCH",
                "setup_state":setup_state,"setup_triggered":triggered,"trigger_reason":trigger_reason,
                "best_strategy":best_strategy,"triggered_strategies":[k for k in selected if k==best_strategy or (k in components and components[k]>0)],
                "selected_strategies":list(strategies),"strategy_availability":availability,
                "indicator_snapshot":{"ema9":float(last.ema9) if pd.notna(last.ema9) else None,"ema20":float(last.ema20) if pd.notna(last.ema20) else None,"ema50":float(last.ema50) if pd.notna(last.ema50) else None,"rsi14":float(last.rsi) if pd.notna(last.rsi) else None,"adx14":float(last.adx) if pd.notna(last.adx) else None,"vwap":float(last.vwap) if pd.notna(last.vwap) else None,"relative_volume":float(last.volx) if pd.notna(last.volx) else None,"macd_hist":float(last.macd_hist) if pd.notna(last.get("macd_hist",np.nan)) else None,"atr_pct":float(last.atr/last.close*100) if last.close else None},
                "microstructure_adjustment":micro_adjustment,
                "microstructure":micro if micro.get("status")=="ok" else None,
                "execution_supported": True,"signal_note":"Bearish Spot SELL/exit signal; it does not open a short position." if mode=="Spot" and side=="SELL" else None,
                "price":price,"signal_close":signal_close,"entry":entry,"entry_vs_signal_close_pct":((entry/signal_close-1)*100) if signal_close else None,"stop":stop,"target1":tp1,"target2":tp2,
                "qty_est":qty,"notional_est":notional,"risk_usdt":actual_risk,"risk_cap_usdt":risk_cap,
                "sizing_applicable":sizing_applicable,
                "position_action":"EXIT_OR_AVOID_ONLY" if mode=="Spot" and side=="SELL" else "HYPOTHETICAL_POSITION_SIZE",
                "margin_est":notional/leverage if mode=="Futures" and leverage else notional,
                "margin_estimate_note":"Initial-margin approximation only; maintenance tiers, fees and actual liquidation price are not modeled." if mode=="Futures" else None,
                "liquidation_price_estimate":None,
                "leverage":leverage if mode=="Futures" else 1,
                "change_1h_pct":(float(frames["1h"].iloc[-1].close)/float(frames["1h"].iloc[-2].close)-1)*100 if frames.get("1h") is not None else None,
                "change_4h_pct":(float(frames["4h"].iloc[-1].close)/float(frames["4h"].iloc[-2].close)-1)*100 if frames.get("4h") is not None else None,
                "change_24h_pct":ch24,"quote_volume_24h":qvol,"spread_bps":spread,
                "funding_pct":premium_rate,"next_funding_time":premium.get("nextFundingTime") if premium else None,"mark_price":mark,"index_price":index,"basis_pct":basis,
                "taker_buy_ratio":float(last.buyratio) if pd.notna(last.buyratio) else None,"rsi":float(last.rsi) if pd.notna(last.rsi) else None,"adx":float(last.adx) if pd.notna(last.adx) else None,"atr_pct":float(last.atr)/entry*100 if entry else None,"technical_levels":technical_level_map(f,price),"patterns":pattern_data,"smc":smc_data,"indicators":{k:(float(last.get(k,np.nan)) if pd.notna(last.get(k,np.nan)) else None) for k in ("ema9","ema20","ema50","macd","macd_signal","macd_hist","bb_upper","bb_mid","bb_lower","bb_width_pct","stoch_k","stoch_d","mfi","obv","cmf20","donchian_high","donchian_low","vwap","atr","adx","rsi","cvd")},
                "open_interest":None,"open_interest_notional":None,"oi_change_5m_pct":oi_change,"updated_at":int(time.time()*1000)
            })
    return out

def run_scan(mode: str, quote: str, timeframes: list[str], strategies: list[str], capital: float,
             risk_pct: float, leverage: int, min_score: int, progress=None, cancel_check=None,
             selected_symbols: list[str] | None = None, warmup_timeout_seconds: float = 3600,
             warmup_poll_seconds: float = 5):
    """Run a read-only scan using only fresh public WebSocket caches."""
    pairs = universe(mode, quote)
    universe_count = len(pairs)
    if selected_symbols is not None:
        requested = list(dict.fromkeys(str(x).strip().upper() for x in selected_symbols if str(x).strip()))
        invalid = sorted(set(requested).difference(pairs))
        if invalid:
            raise ValueError("Selected symbols are not active in the live Binance WebSocket universe: " + ", ".join(invalid[:10]))
        if not requested:
            raise ValueError("Select at least one active pair, or choose all active pairs.")
        selected = set(requested)
        pairs = [symbol for symbol in pairs if symbol in selected]

    ticks, books, premiums = snapshot(mode)
    candidates = [symbol for symbol in pairs if symbol in ticks]
    ticker_candidate_count = len(candidates)
    # Immediate first-pass ranking from the already-running public ticker/book/
    # premium WebSocket caches. This is explicitly a momentum watchlist, not a
    # candle-confirmed strategy signal or a trade recommendation.
    def _momentum_candidates(symbols):
        ranked = []
        for symbol in symbols:
            tick = ticks.get(symbol, {}) or {}
            book = books.get(symbol, {}) or {}
            premium = premiums.get(symbol, {}) or {}
            try:
                price = float(tick.get("lastPrice") or 0)
                change = float(tick.get("priceChangePercent") or 0)
                volume = float(tick.get("quoteVolume") or 0)
                bid = float(book.get("bidPrice") or 0)
                ask = float(book.get("askPrice") or 0)
            except (TypeError, ValueError):
                continue
            if price <= 0:
                continue
            spread = ((ask - bid) / ((ask + bid) / 2) * 10000) if bid > 0 and ask >= bid else None
            # Transparent heuristic components; unavailable spread is omitted
            # and the score is normalized over only the available components.
            move_score = min(40.0, abs(change) / 10.0 * 40.0)
            volume_score = min(35.0, max(0.0, np.log10(max(volume, 1.0) / 100000.0)) / np.log10(500.0) * 35.0)
            components = {"24h_move": round(move_score, 1), "24h_quote_volume": round(volume_score, 1)}
            weights = {"24h_move": 0.55, "24h_quote_volume": 0.45}
            if spread is not None:
                components["spread_quality"] = round(max(0.0, 25.0 * (1.0 - min(spread, 50.0) / 50.0)), 1)
                weights = {"24h_move": 0.40, "24h_quote_volume": 0.35, "spread_quality": 0.25}
            score = sum(components[k] / (40.0 if k == "24h_move" else 35.0 if k == "24h_quote_volume" else 25.0) * 100 * w for k, w in weights.items()) / sum(weights.values())
            ranked.append({
                "symbol": symbol, "price": price, "change_24h_pct": change,
                "quote_volume_24h": volume, "spread_bps": round(spread, 2) if spread is not None else None,
                "side_bias": ("BULLISH" if change > 0 else "BEARISH" if change < 0 else "NEUTRAL"),
                "momentum_score": round(score, 1), "components": components,
                "funding_pct": (float(premium.get("lastFundingRate")) * 100) if premium.get("lastFundingRate") is not None else None,
                "mark_price": float(premium.get("markPrice")) if premium.get("markPrice") is not None else None,
                "observed_at": tick.get("received_at"), "classification": "MOMENTUM WATCHLIST · NOT CANDLE CONFIRMED",
            })
        return sorted(ranked, key=lambda x: (x["momentum_score"], x["quote_volume_24h"]), reverse=True)[:50]
    momentum_candidates = _momentum_candidates(candidates)
    stream_timeframes = list(dict.fromkeys(list(timeframes) + ["1h", "4h"]))
    import candle_streams
    priorities = {symbol: float(ticks[symbol].get("quoteVolume", 0) or 0) for symbol in candidates}
    covered = set(candle_streams.subscribe_universe(mode, candidates, stream_timeframes, priorities) or []).intersection(candidates)
    candidates = [symbol for symbol in candidates if symbol in covered]

    # Bounded public REST bootstrap for top-volume symbols; all requests pass through get_json's shared limiter.
    requested_tfs=[tf for tf in timeframes if tf!="1s"]
    minimum_rows=strategy_min_bars(strategies)
    seed_frames=list(dict.fromkeys(requested_tfs+["1h","4h"]))
    seed_order=sorted(candidates,key=lambda symbol:float(ticks[symbol].get("quoteVolume",0) or 0),reverse=True)
    seed_diagnostics={"attempted":0,"seeded":0,"skipped":0,"blocked":False,"status":"not_started","symbols_targeted":min(20,len(seed_order)),"timeframes":seed_frames}
    if seed_order and minimum_rows is not None:
        try:
            seed_diagnostics=seed_candle_history(mode,seed_order,seed_frames,minimum_rows,max_symbols=20,
                progress_callback=lambda detail: progress(detail.get("attempted",0),detail.get("total",0),[],"seeding_candles",{"ticker_candidates":ticker_candidate_count,"candle_coverage_pairs":len(covered),"candle_ready_pairs":0,"candle_readiness":{},"warmup_elapsed_seconds":0,"candle_seed":dict(detail),"momentum_candidates":momentum_candidates}) if progress else None)
            seed_diagnostics["status"]="blocked" if seed_diagnostics.get("blocked") else "completed"
        except Exception as exc: seed_diagnostics.update(status="error",errors=[str(exc)[:180]])
    if not requested_tfs: raise ValueError("Select at least one candle timeframe; 1-second mode is price refresh only.")

    readiness = {tf: {"ready": 0, "with_rows": 0, "fresh": 0, "max_rows": 0,
                      "required_rows": minimum_rows, "selected_strategies": list(strategies)} for tf in requested_tfs}
    ready = []
    for symbol in candidates:
        symbol_ready = False
        for tf in requested_tfs:
            rows = candle_streams.get_rows(mode, symbol, tf)
            fresh = candle_streams.is_fresh(mode, symbol, tf)
            if rows is not None:
                readiness[tf]["with_rows"] += 1
                readiness[tf]["max_rows"] = max(readiness[tf]["max_rows"], len(rows))
            if fresh:
                readiness[tf]["fresh"] += 1
            # candles() drops the active row for confirmed signals, so the WS cache
            # needs one extra raw row beyond the selected strategy's completed-bar minimum.
            if minimum_rows is not None and rows is not None and len(rows) >= minimum_rows + 1 and fresh:
                readiness[tf]["ready"] += 1
                symbol_ready = True
        if symbol_ready:
            ready.append(symbol)

    candidates = ready
    candidates.sort(key=lambda symbol: float(ticks[symbol].get("quoteVolume", 0) or 0), reverse=True)
    candle_health = candle_streams.health(mode)
    warmup_elapsed_seconds = 0
    if progress:
        progress(0, len(candidates), [], "scanning" if candidates else "completed", {
            "ticker_candidates": ticker_candidate_count,
            "candle_coverage_pairs": len(covered), "candle_ready_pairs": len(candidates),
            "candle_readiness": readiness, "warmup_elapsed_seconds": 0, "momentum_candidates": momentum_candidates, "candle_seed": seed_diagnostics,
        })

    with LIVE_CONTEXT_LOCK:
        LIVE_CONTEXT[mode] = {
            "quote": quote, "timeframes": list(timeframes), "strategies": list(strategies),
            "capital": capital, "risk_pct": risk_pct, "leverage": leverage, "min_score": min_score,
            "ticks": {symbol: dict(ticks[symbol]) for symbol in candidates},
            "books": {symbol: dict(books.get(symbol, {})) for symbol in candidates},
            "premiums": {symbol: dict(premiums.get(symbol, {}) or {}) for symbol in candidates},
            "oi_changes": {}, "symbols": list(candidates),
        }

    results = []
    def work(symbol):
        if cancel_check and cancel_check():
            return []
        actual_quote = next((q for q in ("USDT", "USDC", "USD") if symbol.endswith(q)), quote)
        # Open-interest history is deliberately omitted: no per-symbol REST fan-out.
        oi_change = None
        with LIVE_CONTEXT_LOCK:
            if mode in LIVE_CONTEXT:
                LIVE_CONTEXT[mode]["oi_changes"][symbol] = oi_change
        return scan_pair(
            mode, actual_quote, symbol, timeframes, strategies, ticks[symbol],
            books.get(symbol, {}), premiums.get(symbol, {}) or {}, capital, risk_pct,
            leverage, min_score, oi_change, allow_rest=False
        )

    # One worker keeps CPU and memory bounded. The queue schedules only covered,
    # ready symbols and stops promptly when the user cancels.
    worker_count = 1
    done = 0
    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        symbols_iter = iter(candidates)
        pending = {}
        def submit_next():
            if cancel_check and cancel_check():
                return False
            try:
                symbol = next(symbols_iter)
            except StopIteration:
                return False
            pending[pool.submit(work, symbol)] = symbol
            return True
        submit_next()
        while pending:
            if cancel_check and cancel_check():
                for future in pending:
                    future.cancel()
                break
            completed, _ = wait(tuple(pending), return_when=FIRST_COMPLETED)
            for future in completed:
                symbol = pending.pop(future)
                try:
                    results.extend(future.result())
                except Exception as exc:
                    results.append({"mode": mode, "symbol": symbol, "error": str(exc)})
                done += 1
                if progress:
                    progress(done, len(candidates), results)
            if cancel_check and cancel_check():
                for future in pending:
                    future.cancel()
                break
            while len(pending) < worker_count and submit_next():
                pass

    results.sort(key=lambda row: (row.get("qualified", False), row.get("score", 0), row.get("quote_volume_24h", 0)), reverse=True)
    return {
        "mode": mode, "quote_asset": quote, "total_pairs": len(candidates), "momentum_candidates": momentum_candidates,
        "universe_pairs": universe_count, "selected_pairs": len(candidates),
        "requested_pairs": len(pairs), "ticker_candidates": ticker_candidate_count,
        "candle_coverage_pairs": len(covered), "candle_ready_pairs": len(candidates),
        "candle_readiness": readiness, "candle_feed": candle_health, "candle_seed": seed_diagnostics,
        "discovered_pairs": universe_count, "processed": done, "signals": results,
        "warmup_elapsed_seconds": warmup_elapsed_seconds,
        "error": ("No live ticker candidates were available from the public WebSocket feed (0 ticker candidates)." if ticker_candidate_count == 0 else f"No candle streams are assigned: {ticker_candidate_count} ticker candidates, 0 candle-covered." if len(covered) == 0 else "No pair has enough fresh candles yet. Check candle-seed status and Binance REST health; live WebSocket warm-up remains available." if not candidates and not (cancel_check and cancel_check()) else "Scan stopped before any pair was ready." if cancel_check and cancel_check() and not candidates else None),
        "generated_at": int(time.time() * 1000),
    }

def live_prices(mode: str):
    import market_streams
    feed = market_streams.snapshot(mode)
    return [{"symbol": x.get("symbol"), "price": x.get("price")} for x in feed.get("prices", [])]


def live_recalculate(mode: str, max_symbols: int = 60):
    """Throttled, REST-free provisional scoring from fresh cached WS candles."""
    now = time.monotonic()
    with LIVE_CONTEXT_LOCK:
        ctx = LIVE_CONTEXT.get(mode)
        if not ctx:
            return {"signals": [], "updated_at": None, "status": "no_scan_context"}
        previous = LIVE_LAST_CALC.get(mode, 0.0)
        if now - previous < 1.0:
            return {"signals": [], "updated_at": None, "status": "throttled"}
        LIVE_LAST_CALC[mode] = now
        quote = ctx["quote"]
        timeframes = list(ctx["timeframes"])
        strategies = list(ctx["strategies"])
        capital, risk_pct, leverage, min_score = ctx["capital"], ctx["risk_pct"], ctx["leverage"], ctx["min_score"]
        ticks = {k: dict(v) for k, v in ctx["ticks"].items()}
        books = {k: dict(v) for k, v in ctx["books"].items()}
        premiums = {k: dict(v) for k, v in ctx["premiums"].items()}
        symbols = list(ctx["symbols"])
        oi_changes = dict(ctx.get("oi_changes", {}))
    try:
        import market_streams
        feed = market_streams.snapshot(mode)
        stamp = int(time.time() * 1000)
        if not feed.get("connected") or not feed.get("updated_at") or stamp - feed["updated_at"] > 15000:
            return {"signals": [], "updated_at": stamp, "status": "stale_price_feed"}
        live_prices = {x.get("symbol"): x for x in feed.get("prices", [])}
    except Exception:
        return {"signals": [], "updated_at": int(time.time() * 1000), "status": "price_feed_unavailable"}
    ranked = sorted(symbols, key=lambda s: float(ticks.get(s, {}).get("quoteVolume", 0) or 0), reverse=True)[:max_symbols]
    output = []
    for symbol in ranked:
        live = live_prices.get(symbol)
        if not live or not live.get("price") or stamp - int(live.get("received_at") or 0) > 15000:
            continue
        tick = ticks[symbol]
        tick["lastPrice"] = live["price"]
        actual_quote = next((q for q in ("USDT", "USDC", "USD") if symbol.endswith(q)), quote)
        try:
            rows = scan_pair(mode, actual_quote, symbol, timeframes, strategies, tick, books[symbol],
                             premiums.get(symbol, {}), capital, risk_pct, leverage, min_score,
                             oi_change=oi_changes.get(symbol), allow_rest=False, include_forming=True)
            for row in rows:
                # A forming candle may move back before close: never publish it as qualified.
                row["qualified"] = False
                row["status"] = "WATCH"
                row["setup_state"] = "PROVISIONAL_INTRABAR"
                row["signal_stage"] = "PROVISIONAL_INTRABAR"
                row["signal_note"] = "Provisional live score using the forming candle; no qualified entry until candle close."
                row["updated_at"] = stamp
            output.extend(rows)
        except Exception:
            continue
    output.sort(key=lambda x: (x.get("qualified", False), x.get("score", 0), x.get("quote_volume_24h", 0)), reverse=True)
    return {"signals": output, "updated_at": int(time.time() * 1000), "status": "ok",
            "provisional": True, "symbols_recalculated": len(ranked), "rest_requests": 0}