"""OHLCV-only chart and candlestick pattern detection for GPT Bullseye.

All signals are heuristic descriptions, not probability estimates or trade instructions.
Only completed candles should be supplied by the scanner.
"""
from __future__ import annotations
import math
import numpy as np
import pandas as pd


def _trend(f: pd.DataFrame) -> str:
    if len(f) < 25:
        return "Neutral"
    c = f.iloc[-1]
    if all(k in f.columns and pd.notna(c[k]) for k in ("ema9", "ema20", "ema50")):
        if c.close > c.ema9 > c.ema20 > c.ema50:
            return "Bullish"
        if c.close < c.ema9 < c.ema20 < c.ema50:
            return "Bearish"
    a = float(f.close.iloc[-1]); b = float(f.close.iloc[-min(21, len(f))])
    return "Bullish" if a > b * 1.003 else "Bearish" if a < b * .997 else "Neutral"


def _pivots(values, high=True, left=3, right=3):
    out=[]
    for i in range(left, len(values)-right):
        w=values[i-left:i+right+1]
        if high and values[i] == max(w) and list(w).count(values[i]) == 1:
            out.append((i, float(values[i])))
        if not high and values[i] == min(w) and list(w).count(values[i]) == 1:
            out.append((i, float(values[i])))
    return out


def _fit_slope(points):
    if len(points) < 3: return 0.0
    return float(np.polyfit([p[0] for p in points], [p[1] for p in points], 1)[0])


def detect_patterns(f: pd.DataFrame) -> dict:
    if f is None or len(f) < 35:
        return {"available": False, "trend": "Neutral", "chart": [], "candles": []}
    x=f.tail(180).reset_index(drop=True)
    trend=_trend(x)
    close=x.close.astype(float).to_numpy()
    high=x.high.astype(float).to_numpy()
    low=x.low.astype(float).to_numpy()
    op=x.open.astype(float).to_numpy()
    chart=[]
    def add(name, direction, status="Developing", detail=""):
        if not any(p["name"]==name for p in chart):
            chart.append({"name":name,"direction":direction,"status":status,"detail":detail})
    hp=_pivots(high, True); lp=_pivots(low, False)
    scale=max(float(np.median(close[-30:])),1e-12)
    tol=max(.012, float(x.atr.iloc[-1])/scale*.8 if "atr" in x and pd.notna(x.atr.iloc[-1]) else .015)
    # Triangles and wedges from recent confirmed swing highs/lows.
    h=hp[-5:]; l=lp[-5:]
    hs=_fit_slope(h); ls=_fit_slope(l)
    if len(h)>=3 and len(l)>=3:
        hflat=abs(hs)*len(x)/scale < .018
        lflat=abs(ls)*len(x)/scale < .018
        converging=hs<0 and ls>0
        if converging and abs(hs-ls)>scale*.00001:
            add("Symmetrical triangle","Neutral","Developing","Converging swing highs and lows; wait for a confirmed close outside the boundaries.")
        elif hflat and ls>0:
            add("Ascending triangle","Bullish","Developing","Flat resistance with rising swing lows.")
        elif lflat and hs<0:
            add("Descending triangle","Bearish","Developing","Flat support with falling swing highs.")
        elif hs>0 and ls>0 and hs<ls:
            add("Rising wedge","Bearish","Developing","Both boundaries rise while the range narrows.")
        elif hs<0 and ls<0 and hs>ls:
            add("Falling wedge","Bullish","Developing","Both boundaries fall while the range narrows.")
        elif hs>0 and ls>0:
            add("Ascending channel","Bullish","Developing","Both swing boundaries rising.")
        elif hs<0 and ls<0:
            add("Descending channel","Bearish","Developing","Both swing boundaries falling.")
    # Horizontal range / rectangle.
    if len(h)>=2 and len(l)>=2:
        hr=np.mean([p[1] for p in h[-3:]]); lr=np.mean([p[1] for p in l[-3:]])
        if (hr-lr)/scale < .10 and abs(hs)*len(x)/scale < .025 and abs(ls)*len(x)/scale < .025:
            add("Rectangle / trading range","Neutral","Developing","Repeated horizontal boundaries; direction awaits breakout.")
    # Double/triple tops and bottoms from latest pivots.
    if len(h)>=2 and abs(h[-1][1]-h[-2][1])/scale <= tol:
        add("Double top","Bearish","Developing","Two comparable swing highs; neckline break is needed for confirmation.")
    if len(l)>=2 and abs(l[-1][1]-l[-2][1])/scale <= tol:
        add("Double bottom","Bullish","Developing","Two comparable swing lows; neckline break is needed for confirmation.")
    if len(h)>=3 and max(p[1] for p in h[-3:])-min(p[1] for p in h[-3:]) <= scale*tol:
        add("Triple top","Bearish","Developing","Three comparable highs; support break is needed.")
    if len(l)>=3 and max(p[1] for p in l[-3:])-min(p[1] for p in l[-3:]) <= scale*tol:
        add("Triple bottom","Bullish","Developing","Three comparable lows; resistance break is needed.")
    # Head and shoulders family from alternating confirmed pivots.
    seq=sorted([(i,v,"H") for i,v in h]+[(i,v,"L") for i,v in l])
    for j in range(max(0,len(seq)-9),len(seq)-4):
        q=seq[j:j+5]
        if [z[2] for z in q]==["H","L","H","L","H"]:
            a,n1,head,n2,b=[z[1] for z in q]
            if head>max(a,b)*(1+tol*.45) and abs(a-b)/scale<=tol*1.6:
                add("Head and shoulders","Bearish","Developing","Three-peak structure; neckline break required.")
            if head<min(a,b)*(1-tol*.45) and abs(a-b)/scale<=tol*1.6:
                add("Inverse head and shoulders","Bullish","Developing","Three-trough structure; neckline break required.")
    # Broadening formations: swing boundaries diverge rather than converge.
    if len(h)>=3 and len(l)>=3 and hs>0 and ls<0:
        add("Broadening formation","Neutral","Developing","Successive highs and lows diverge; wait for a directional boundary break.")
    # Rounded reversal bases/tops, requiring a gradual slope change across thirds.
    if len(close)>=60:
        z=close[-60:]; q=max(1,len(z)//3)
        first=float(np.mean(z[:q])); middle=float(np.mean(z[q:2*q])); last=float(np.mean(z[-q:]))
        if middle<first*.985 and middle<last*.985 and last>middle:
            add("Rounding bottom","Bullish","Developing","Gradual rounded base; resistance breakout is the confirmation.")
        if middle>first*1.015 and middle>last*1.015 and last<middle:
            add("Rounding top","Bearish","Developing","Gradual rounded top; support breakdown is the confirmation.")
    # Cup and handle: broad U-shaped base followed by a shallow pullback near rim.
    if len(close)>=65:
        z=close[-65:]; left=float(np.max(z[:15])); right=float(np.max(z[-15:])); bottom=float(np.min(z[15:50]))
        rim=(left+right)/2
        handle_low=float(np.min(z[-10:]))
        if abs(left-right)/scale<=tol*2 and bottom<rim*.92 and handle_low>bottom and handle_low>=rim*.90:
            add("Cup and handle","Bullish","Developing","Rounded base and shallow handle; rim breakout required.")
        # Flags/pennants after a directional impulse followed by a compact pause.
        impulse=(z[-16]/z[-36]-1) if z[-36] else 0
        pause=(np.max(z[-15:])-np.min(z[-15:]))/scale
        if impulse>.045 and pause<.045:
            add("Bull flag / pennant","Bullish","Developing","Sharp upward impulse followed by a compact consolidation.")
        elif impulse<-.045 and pause<.045:
            add("Bear flag / pennant","Bearish","Developing","Sharp downward impulse followed by a compact consolidation.")
    # Confirm a breakout only on the latest completed candle close.
    for p in chart:
        if p["name"] in ("Ascending triangle","Symmetrical triangle","Descending triangle","Rectangle / trading range"):
            if p["direction"]=="Bullish" and close[-1]>max(v for _,v in h[-3:]) if h else False:
                p["status"]="Confirmed breakout"
            elif p["direction"]=="Bearish" and close[-1]<min(v for _,v in l[-3:]) if l else False:
                p["status"]="Confirmed breakout"
    # Candle formations: geometry plus local trend context.
    candles=[]
    def candle(name,direction,detail):
        if not any(p["name"]==name for p in candles):
            candles.append({"name":name,"direction":direction,"detail":detail})
    i=len(x)-1; body=abs(close[i]-op[i]); rng=max(high[i]-low[i],1e-12)
    upper=high[i]-max(close[i],op[i]); lower=min(close[i],op[i])-low[i]
    body_pct=body/rng; prev_body=abs(close[i-1]-op[i-1]); prev_rng=max(high[i-1]-low[i-1],1e-12)
    bullish=close[i]>op[i]; bearish=close[i]<op[i]
    if body_pct<=.10: candle("Doji","Neutral","Small real body; indecision, requiring context.")
    if body_pct<=.10 and lower/rng>=.65 and upper/rng<=.12: candle("Dragonfly doji","Bullish","Long lower shadow; potential bullish rejection.")
    if body_pct<=.10 and upper/rng>=.65 and lower/rng<=.12: candle("Gravestone doji","Bearish","Long upper shadow; potential bearish rejection.")
    if body_pct<.35 and lower>=2*max(body,1e-12) and upper<=body*.7:
        candle("Hammer" if trend=="Bearish" else "Hanging man","Bullish" if trend=="Bearish" else "Bearish","Long lower shadow; interpretation depends on preceding trend.")
    if body_pct<.35 and upper>=2*max(body,1e-12) and lower<=body*.7:
        candle("Inverted hammer" if trend=="Bearish" else "Shooting star","Bullish" if trend=="Bearish" else "Bearish","Long upper shadow; requires following-candle confirmation.")
    if body_pct>=.88: candle("Bullish marubozu" if bullish else "Bearish marubozu" if bearish else "Marubozu","Bullish" if bullish else "Bearish" if bearish else "Neutral","Large body with very small shadows.")
    if .25<=body_pct<=.55 and upper/rng>.25 and lower/rng>.25: candle("Spinning top","Neutral","Small-to-medium body with shadows on both sides.")
    # Two-candle formations.
    if bullish and close[i-1]<op[i-1] and op[i]<=close[i-1] and close[i]>=op[i-1]:
        candle("Bullish engulfing","Bullish","Current real body engulfs the prior bearish body.")
    if bearish and close[i-1]>op[i-1] and op[i]>=close[i-1] and close[i]<=op[i-1]:
        candle("Bearish engulfing","Bearish","Current real body engulfs the prior bullish body.")
    if body<prev_body*.65 and min(op[i],close[i])>min(op[i-1],close[i-1]) and max(op[i],close[i])<max(op[i-1],close[i-1]):
        candle("Harami","Neutral","Small real body contained within the prior real body.")
    if bullish and close[i-1]<op[i-1] and op[i]<close[i-1] and close[i]>(op[i-1]+close[i-1])/2 and close[i]<op[i-1]:
        candle("Piercing line","Bullish","Closes above midpoint of prior bearish candle.")
    if bearish and close[i-1]>op[i-1] and op[i]>close[i-1] and close[i]<(op[i-1]+close[i-1])/2 and close[i]>op[i-1]:
        candle("Dark cloud cover","Bearish","Closes below midpoint of prior bullish candle.")
    # Tweezer reversals: matching extremes within a small ATR-scaled tolerance.
    wick_tol=max(scale*.0015, float(x.atr.iloc[-1])*.15 if "atr" in x and pd.notna(x.atr.iloc[-1]) else scale*.0015)
    if abs(high[i]-high[i-1])<=wick_tol and trend=="Bullish" and bearish:
        candle("Tweezer top","Bearish","Two nearby highs suggest rejection; confirmation requires a close lower.")
    if abs(low[i]-low[i-1])<=wick_tol and trend=="Bearish" and bullish:
        candle("Tweezer bottom","Bullish","Two nearby lows suggest rejection; confirmation requires a close higher.")
    # Three-candle formations.
    if len(x)>=3:
        b0=abs(close[i-2]-op[i-2]); b1=abs(close[i-1]-op[i-1]); b2=body
        if close[i-2]<op[i-2] and b1<b0*.55 and bullish and close[i]>(op[i-2]+close[i-2])/2:
            candle("Morning star","Bullish","Three-candle reversal; third candle recovers into first candle.")
        if close[i-2]>op[i-2] and b1<b0*.55 and bearish and close[i]<(op[i-2]+close[i-2])/2:
            candle("Evening star","Bearish","Three-candle reversal; third candle falls into first candle.")
        if all(close[k]>op[k] for k in (i-2,i-1,i)) and close[i]>close[i-1]>close[i-2] and op[i]>op[i-1]>op[i-2]:
            candle("Three white soldiers","Bullish","Three consecutive advancing bullish candles.")
        if all(close[k]<op[k] for k in (i-2,i-1,i)) and close[i]<close[i-1]<close[i-2] and op[i]<op[i-1]<op[i-2]:
            candle("Three black crows","Bearish","Three consecutive declining bearish candles.")
    # Candle trend context is explicit and separate from pattern bias.
    for p in candles:
        p["trend_context"]=trend
        p["status"]="Completed candle pattern"
    return {"available":True,"trend":trend,"chart":chart[:12],"candles":candles[:12],
            "method":"Heuristic OHLCV pattern recognition on completed candles; confirmations require closes where specified."}
