"""Read-only Binance kline WebSocket cache with sharded subscriptions.

Historical REST klines seed each symbol/timeframe cache on first use. WebSocket
updates then keep the current candle fresh; scanner scoring continues to use
completed candles only. Each connection subscribes to <=900 streams.
"""
from __future__ import annotations
import json, threading, time, random
from typing import Any

try:
    import websocket
except Exception:
    websocket = None

COLS = ["time","open","high","low","close","volume","close_time","quote_volume","trades","taker_base","taker_quote","ignore"]
MAX_STREAMS = 900
MAX_ROWS = 120
LOCK = threading.RLock()
CACHE: dict[tuple[str,str,str], list[list[Any]]] = {}
STATUS: dict[str,dict[str,Any]] = {
    "Spot":{"connected":False,"connections":0,"connected_shards":0,"streams":0,"updated_at":None,"error":None},
    "Futures":{"connected":False,"connections":0,"streams":0,"updated_at":None,"error":None},
}
THREADS: list[threading.Thread] = []
STARTED: set[str] = set()
ROTATE_SECONDS = 23*60*60

def seed(mode: str, symbol: str, tf: str, rows: list[list[Any]]) -> None:
    key=(mode,symbol,tf)
    with LOCK:
        old=CACHE.get(key,[])
        by_time={int(x[0]):x for x in old}
        for row in rows:
            if row and len(row)>=12:
                by_time[int(row[0])]=list(row[:12])
        CACHE[key]=[by_time[k] for k in sorted(by_time)][-MAX_ROWS:]

def get_rows(mode: str, symbol: str, tf: str):
    with LOCK:
        rows=CACHE.get((mode,symbol,tf))
        return [list(x) for x in rows] if rows else None

def _update(mode: str, payload: dict):
    k=payload.get("k") or {}
    symbol=(payload.get("s") or k.get("s") or "").upper()
    tf=k.get("i")
    if not symbol or not tf or "t" not in k: return
    row=[k.get("t"),k.get("o"),k.get("h"),k.get("l"),k.get("c"),k.get("v"),
         k.get("T"),k.get("q"),k.get("n"),k.get("V"),k.get("Q"),"0"]
    seed(mode,symbol,tf,[row])
    with LOCK:
        STATUS[mode]["updated_at"]=int(time.time()*1000)

def _shard_worker(mode: str, streams: list[str], shard_no: int):
    base=("wss://data-stream.binance.vision/stream" if mode=="Spot"
          else "wss://fstream.binance.com/market/stream")
    backoff=5
    while True:
        timer=None
        is_open=False
        def on_open(ws):
            nonlocal backoff,timer,is_open
            backoff=5
            with LOCK:
                if not is_open:
                    STATUS[mode]["connected_shards"] += 1
                    is_open=True
                STATUS[mode]["connected"]=STATUS[mode]["connected_shards"] > 0
                STATUS[mode]["error"]=None
            # One control message per shard; comfortably below Binance's
            # incoming-message limit. Keep each connection below 1024 streams.
            ws.send(json.dumps({"method":"SUBSCRIBE","params":streams,"id":shard_no+1}))
            timer=threading.Timer(ROTATE_SECONDS,ws.close)
            timer.daemon=True
            timer.start()
        def on_message(_ws,message):
            try:
                obj=json.loads(message)
                data=obj.get("data",obj) if isinstance(obj,dict) else {}
                if isinstance(data,dict) and data.get("e")=="kline":
                    _update(mode,data)
            except Exception:
                pass
        def on_error(_ws,error):
            with LOCK:
                STATUS[mode]["error"]=str(error)[:220]
        def on_close(_ws,_code,_msg):
            nonlocal is_open
            if timer: timer.cancel()
            with LOCK:
                if is_open:
                    STATUS[mode]["connected_shards"]=max(0,STATUS[mode]["connected_shards"]-1)
                    is_open=False
                STATUS[mode]["connected"]=STATUS[mode]["connected_shards"] > 0
        try:
            app=websocket.WebSocketApp(base,on_open=on_open,on_message=on_message,
                                       on_error=on_error,on_close=on_close)
            app.run_forever(ping_interval=15,ping_timeout=10,reconnect=0)
        except Exception as exc:
            with LOCK: STATUS[mode]["error"]=str(exc)[:220]
        with LOCK: STATUS[mode]["connected"]=STATUS[mode]["connected_shards"] > 0
        time.sleep(min(backoff,300)*random.uniform(.8,1.2))
        backoff=min(backoff*2,300)

def subscribe_universe(mode: str, symbols: list[str], timeframes: list[str]):
    """Start bounded combined-stream shards for the requested market universe."""
    if websocket is None:
        with LOCK: STATUS[mode]["error"]="websocket-client dependency unavailable"
        return
    # 1s is a ticker refresh preference, not a Binance kline interval.
    tfs=[x for x in dict.fromkeys(timeframes) if x in {"1m","3m","5m","15m","30m","1h","2h","4h"}]
    streams=[f"{sym.lower()}@kline_{tf}" for sym in sorted(set(symbols)) for tf in tfs]
    if not streams:
        return
    chunks=[streams[i:i+MAX_STREAMS] for i in range(0,len(streams),MAX_STREAMS)]
    with LOCK:
        if mode in STARTED: return
        STARTED.add(mode)
        STATUS[mode].update(connections=len(chunks),streams=len(streams),error=None)
    for n,chunk in enumerate(chunks):
        th=threading.Thread(target=_shard_worker,args=(mode,chunk,n),
                            name=f"binance-{mode.lower()}-kline-{n+1}",daemon=True)
        th.start()
        THREADS.append(th)

def health(mode: str):
    with LOCK:
        return dict(STATUS[mode])
