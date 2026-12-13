"""Heuristic Smart Money Concepts detection from existing OHLCV/trade-flow candles.

No network access. Supply completed candles only; zones are analytical references,
not evidence of actual institutional orders or guaranteed reactions.
"""
from __future__ import annotations
import numpy as np
import pandas as pd


def _empty():
    return {"available": False, "fvg": [], "order_blocks": [], "liquidity_sweeps": [],
            "volume_imbalance": [], "structure": "Unavailable",
            "method": "Completed-candle OHLCV and available taker-flow fields only."}


def detect_smc(frame: pd.DataFrame) -> dict:
    if frame is None or len(frame) < 35:
        return _empty()
    f = frame.tail(180).reset_index(drop=True).copy()
    required = {"open", "high", "low", "close", "volume"}
    if not required.issubset(f.columns):
        return _empty()
    for col in required:
        f[col] = pd.to_numeric(f[col], errors="coerce")
    f = f.dropna(subset=list(required)).reset_index(drop=True)
    if len(f) < 35:
        return _empty()
    o, h, l, c, v = (f[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "volume"))
    atr = float(f["atr"].iloc[-1]) if "atr" in f and pd.notna(f["atr"].iloc[-1]) else float(np.mean(h[-14:] - l[-14:]))
    atr = max(atr, abs(c[-1]) * 1e-6, 1e-12)
    tol = max(atr * 0.12, abs(c[-1]) * 0.00015)
    highs, lows = [], []
    for i in range(3, len(f) - 3):
        if h[i] == np.max(h[i-3:i+4]) and np.count_nonzero(h[i-3:i+4] == h[i]) == 1:
            highs.append((i, h[i]))
        if l[i] == np.min(l[i-3:i+4]) and np.count_nonzero(l[i-3:i+4] == l[i]) == 1:
            lows.append((i, l[i]))
    structure = "Range"
    if len(highs) >= 2 and len(lows) >= 2:
        up = highs[-1][1] > highs[-2][1] and lows[-1][1] > lows[-2][1]
        down = highs[-1][1] < highs[-2][1] and lows[-1][1] < lows[-2][1]
        structure = "Bullish structure" if up else "Bearish structure" if down else "Mixed structure"
    recent_high = next(((i, p) for i, p in reversed(highs) if i < len(f)-1), None)
    recent_low = next(((i, p) for i, p in reversed(lows) if i < len(f)-1), None)
    events = []
    if recent_high and c[-1] > recent_high[1]:
        events.append({"type": "Bullish BOS", "level": float(recent_high[1]), "status": "Close confirmed"})
    if recent_low and c[-1] < recent_low[1]:
        events.append({"type": "Bearish BOS", "level": float(recent_low[1]), "status": "Close confirmed"})
    if not events and len(c) > 2:
        if recent_high and c[-2] <= recent_high[1] and c[-1] > recent_high[1]:
            events.append({"type": "Bullish CHoCH", "level": float(recent_high[1]), "status": "Close confirmed"})
        elif recent_low and c[-2] >= recent_low[1] and c[-1] < recent_low[1]:
            events.append({"type": "Bearish CHoCH", "level": float(recent_low[1]), "status": "Close confirmed"})

    fvgs = []
    for i in range(max(1, len(f)-65), len(f)-1):
        if l[i+1] > h[i] + tol:
            lo, hi, direction = float(h[i]), float(l[i+1]), "Bullish"
        elif h[i+1] < l[i] - tol:
            lo, hi, direction = float(h[i+1]), float(l[i]), "Bearish"
        else:
            continue
        later_l, later_h = l[i+2:], h[i+2:]
        touched = bool(len(later_l) and np.any((later_l <= hi) & (later_h >= lo)))
        fully = bool(len(later_l) and (np.min(later_l) <= lo if direction == "Bullish" else np.max(later_h) >= hi))
        invalid = bool(c[-1] < lo if direction == "Bullish" else c[-1] > hi)
        status = "Invalidated / possible IFVG" if invalid else "Filled" if fully else "Partially mitigated" if touched else "Fresh"
        fvgs.append({"direction": direction, "lower": lo, "upper": hi, "midpoint": (lo+hi)/2,
                     "size_pct": (hi-lo)/max(abs(c[-1]),1e-12)*100, "status": status,
                     "formed_bars_ago": len(f)-1-i, "distance_pct": ((lo+hi)/2/c[-1]-1)*100 if c[-1] else None,
                     "type": "IFVG candidate" if invalid else "FVG"})
    fvgs = sorted(fvgs, key=lambda z: z["formed_bars_ago"])[:8]

    obs = []
    for direction, pivot in (("Bullish", recent_high), ("Bearish", recent_low)):
        if not pivot:
            continue
        for j in range(len(f)-1, max(1, len(f)-12)-1, -1):
            if direction == "Bullish":
                displacement = c[j] > o[j] and c[j] > pivot[1] and (c[j]-o[j]) >= 0.8*atr
                opposite = c[j-1] < o[j-1]
            else:
                displacement = c[j] < o[j] and c[j] < pivot[1] and (o[j]-c[j]) >= 0.8*atr
                opposite = c[j-1] > o[j-1]
            if displacement and opposite:
                lo, hi = float(l[j-1]), float(h[j-1])
                touched = bool(np.any((l[j+1:] <= hi) & (h[j+1:] >= lo)))
                invalid = bool(c[-1] < lo if direction == "Bullish" else c[-1] > hi)
                obs.append({"direction": direction, "lower": lo, "upper": hi,
                            "status": "Invalidated" if invalid else "Mitigated" if touched else "Fresh",
                            "displacement_atr": abs(c[j]-o[j])/atr, "structure_break_level": float(pivot[1]),
                            "formed_bars_ago": len(f)-1-j})
                break

    sweeps = []
    if recent_high and h[-1] > recent_high[1] + tol and c[-1] < recent_high[1]:
        sweeps.append({"direction": "Bearish", "type": "Buy-side liquidity sweep",
                       "level": float(recent_high[1]), "status": "Wick sweep; close back below"})
    if recent_low and l[-1] < recent_low[1] - tol and c[-1] > recent_low[1]:
        sweeps.append({"direction": "Bullish", "type": "Sell-side liquidity sweep",
                       "level": float(recent_low[1]), "status": "Wick sweep; close back above"})
    for pivots, label, direction in ((highs, "Equal highs", "Buy-side"), (lows, "Equal lows", "Sell-side")):
        if len(pivots) >= 2 and abs(pivots[-1][1]-pivots[-2][1]) <= max(atr*.2, abs(c[-1])*.0008):
            sweeps.append({"direction": direction, "type": label+" liquidity pool",
                           "level": float((pivots[-1][1]+pivots[-2][1])/2), "status": "Potential pool"})

    vis = []
    for i in range(max(1, len(f)-20), len(f)):
        if l[i] > h[i-1] + tol:
            untouched = bool(i+1 >= len(f) or np.min(l[i+1:]) > h[i-1])
            vis.append({"direction": "Bullish", "type": "Price/volume imbalance",
                        "lower": float(h[i-1]), "upper": float(l[i]), "status": "Unretested" if untouched else "Retested"})
        elif h[i] < l[i-1] - tol:
            untouched = bool(i+1 >= len(f) or np.max(h[i+1:]) < l[i-1])
            vis.append({"direction": "Bearish", "type": "Price/volume imbalance",
                        "lower": float(h[i]), "upper": float(l[i-1]), "status": "Unretested" if untouched else "Retested"})
    if "buyratio" in f:
        ratio = pd.to_numeric(f["buyratio"], errors="coerce")
        avg_vol = float(np.mean(v[-20:])) if len(v) >= 20 else float(np.mean(v))
        last_ratio = float(ratio.iloc[-1]) if pd.notna(ratio.iloc[-1]) else None
        if last_ratio is not None and v[-1] >= avg_vol*1.5 and (last_ratio >= .65 or last_ratio <= .35):
            vis.append({"direction": "Bullish" if last_ratio >= .65 else "Bearish",
                        "type": "Aggressive taker-flow imbalance", "buy_ratio": last_ratio,
                        "relative_volume": v[-1]/max(avg_vol,1e-12),
                        "status": "High relative volume with one-sided taker flow"})
    return {"available": True, "fvg": fvgs[-8:], "order_blocks": obs[-4:],
            "liquidity_sweeps": sweeps[-6:], "volume_imbalance": vis[-8:],
            "structure": structure, "structure_events": events,
            "method": "Heuristic completed-candle OHLCV; taker-flow imbalance only when buyratio is available. Zones do not prove institutional orders."}
