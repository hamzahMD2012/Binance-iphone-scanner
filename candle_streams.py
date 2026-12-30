"""Conservative read-only Binance kline streams.
One connection and at most 900 streams per market process. Streams prioritize
highest 24h quote-volume symbols; scans seed only this bounded coverage set.
"""
from __future__ import annotations
import json, threading, time, random
from typing import Any
try:
    import websocket
except Exception:
    websocket = None

MAX_STREAMS=900
MAX_ROWS=120
# Reserve candle-stream priority for the deepest, most systemically important
# USDT markets when they are present in the active Binance universe.
CORE_LIQUID_SYMBOLS = (
 "BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT","DOGEUSDT",
 "ADAUSDT","TRXUSDT","LINKUSDT","AVAXUSDT","LTCUSDT","BCHUSDT",
 "DOTUSDT","TONUSDT","SUIUSDT","XLMUSDT","HBARUSDT","NEARUSDT",
 "UNIUSDT","AAVEUSDT","ETCUSDT","FILUSDT","ATOMUSDT","ICPUSDT",
)
FRESH_MS=30_000
UNSUPPORTED_QUOTE_SUFFIXES=("FDUSD","BUSD","TUSD","USDP","EUR","TRY","BRL","AUD","GBP","BIDR","UAH","RUB","ZAR","PLN","NGN","IDRT","DAI","USTC","USDS","AEUR","JPY","MXN","ARS","COP","RON","VAI")
ROTATE_SECONDS=23*60*60
ALLOWED_TFS={"1m","3m","5m","15m","30m","1h","2h","4h","1d","1w"}
LOCK=threading.RLock()
CACHE: dict[tuple[str,str,str],list[list[Any]]]={}
LAST_WS: dict[tuple[str,str,str],int]={}
STATUS={
 "Spot":{"connected":False,"connections":0,"connected_shards":0,"streams":0,"coverage_symbols":0,"updated_at":None,"error":None,"last_open_at":None,"last_disconnect_at":None,"last_close_code":None,"last_close_reason":None,"reconnect_delay_seconds":None},
 "Futures":{"connected":False,"connections":0,"connected_shards":0,"streams":0,"coverage_symbols":0,"updated_at":None,"error":None,"last_open_at":None,"last_disconnect_at":None,"last_close_code":None,"last_close_reason":None,"reconnect_delay_seconds":None},
}
CONFIG={}
THREADS={}
SOCKETS={}

def seed(mode: str,symbol: str,tf: str,rows: list[list[Any]]) -> None:
 key=(mode,symbol,tf)
 with LOCK:
  by_time={int(x[0]):x for x in CACHE.get(key,[])}
  for row in rows:
   if row and len(row)>=12: by_time[int(row[0])]=list(row[:12])
  CACHE[key]=[by_time[k] for k in sorted(by_time)][-MAX_ROWS:]

def mark_seeded(mode: str,symbol: str,tf: str) -> None:
 """Treat a rate-limited REST history seed as fresh until live kline updates take over."""
 with LOCK:
  LAST_WS[(mode,symbol,tf)]=int(time.time()*1000)

def get_rows(mode: str,symbol: str,tf: str):
 with LOCK:
  rows=CACHE.get((mode,symbol,tf))
  return [list(x) for x in rows] if rows else None

def is_fresh(mode: str,symbol: str,tf: str,max_age_ms: int=FRESH_MS) -> bool:
 with LOCK:
  stamp=LAST_WS.get((mode,symbol,tf))
  return bool(stamp and int(time.time()*1000)-stamp<=max_age_ms)

def _update(mode: str,payload: dict):
 k=payload.get("k") or {}
 symbol=(payload.get("s") or k.get("s") or "").upper()
 tf=k.get("i")
 if not symbol or tf not in ALLOWED_TFS or "t" not in k: return
 row=[k.get("t"),k.get("o"),k.get("h"),k.get("l"),k.get("c"),k.get("v"),k.get("T"),k.get("q"),k.get("n"),k.get("V"),k.get("Q"),"0"]
 seed(mode,symbol,tf,[row])
 now=int(time.time()*1000)
 with LOCK:
  LAST_WS[(mode,symbol,tf)]=now
  STATUS[mode]["updated_at"]=now

def _worker(mode: str):
 base="wss://data-stream.binance.vision/stream" if mode=="Spot" else "wss://fstream.binance.com/market/stream"
 backoff=10
 while True:
  with LOCK:
   cfg=CONFIG.get(mode); streams=list(cfg["streams"]) if cfg else []; version=cfg["version"] if cfg else 0
  if not streams or websocket is None:
   time.sleep(2); continue
  app=None; timer=None; opened=False
  def on_open(ws):
   nonlocal backoff,opened,timer
   backoff=10
   with LOCK:
    opened=True; STATUS[mode]["connected_shards"]=1; STATUS[mode]["connected"]=True; STATUS[mode]["error"]=None
    STATUS[mode]["last_open_at"]=int(time.time()*1000); STATUS[mode]["reconnect_delay_seconds"]=None
   # One subscription control message per connection, below Binance inbound limits.
   ws.send(json.dumps({"method":"SUBSCRIBE","params":streams,"id":1}))
   timer=threading.Timer(ROTATE_SECONDS,ws.close); timer.daemon=True; timer.start()
  def on_message(_ws,message):
   try:
    obj=json.loads(message); data=obj.get("data",obj) if isinstance(obj,dict) else {}
    if isinstance(data,dict) and data.get("e")=="kline": _update(mode,data)
   except Exception: pass
  def on_error(_ws,error):
   with LOCK: STATUS[mode]["error"]=str(error)[:220]
  def on_close(_ws,_code,_msg):
   nonlocal opened
   if timer: timer.cancel()
   with LOCK:
    if opened: STATUS[mode]["connected_shards"]=0; opened=False
    STATUS[mode]["connected"]=False
    STATUS[mode]["last_disconnect_at"]=int(time.time()*1000)
    STATUS[mode]["last_close_code"]=_code
    STATUS[mode]["last_close_reason"]=str(_msg or "")[:180]
    if _code is not None or _msg:
     STATUS[mode]["error"]=f"WebSocket closed ({_code}): {str(_msg or '')[:160]}"
  try:
   app=websocket.WebSocketApp(base,on_open=on_open,on_message=on_message,on_error=on_error,on_close=on_close)
   with LOCK: SOCKETS[mode]=app
   app.run_forever(reconnect=0)
  except Exception as exc:
   with LOCK: STATUS[mode]["error"]=str(exc)[:220]
  with LOCK:
   if SOCKETS.get(mode) is app: SOCKETS.pop(mode,None)
   STATUS[mode]["connected"]=False
   current=CONFIG.get(mode); changed=bool(current and current.get("version")!=version)
  if changed: backoff=1; continue
  delay=min(backoff,300)*random.uniform(.8,1.2)
  with LOCK: STATUS[mode]["reconnect_delay_seconds"]=round(delay,1)
  time.sleep(delay)
  backoff=min(backoff*2,300)

def subscribe_universe(mode: str,symbols: list[str],timeframes: list[str],priorities: dict|None=None):
 """One connection per market; selected timeframes; top-volume symbols; <=900 streams."""
 if mode not in ("Spot","Futures"): return
 if websocket is None:
  with LOCK: STATUS[mode]["error"]="websocket-client dependency unavailable"
  return
 tfs=[x for x in dict.fromkeys(timeframes) if x in ALLOWED_TFS]
 if not tfs: return
 available=set(symbols)
 core=[s for s in CORE_LIQUID_SYMBOLS if s in available]
 remaining=available.difference(core)
 ranked=core+sorted(remaining,key=lambda x:float((priorities or {}).get(x,0) or 0),reverse=True)
 selected=ranked[:max(1,MAX_STREAMS//len(tfs))]
 streams=[f"{sym.lower()}@kline_{tf}" for sym in selected for tf in tfs]
 if not streams: return []
 with LOCK:
  old=CONFIG.get(mode); signature=tuple(streams)
  if old and old["signature"]==signature: return list(selected)
  version=old["version"]+1 if old else 1
  CONFIG[mode]={"streams":streams,"version":version,"signature":signature}
  STATUS[mode].update(connections=1,streams=len(streams),coverage_symbols=len(selected),error=None)
  th=THREADS.get(mode)
  if th is None or not th.is_alive():
   th=threading.Thread(target=_worker,args=(mode,),name=f"binance-{mode.lower()}-klines",daemon=True)
   THREADS[mode]=th; th.start()
  else:
   sock=SOCKETS.get(mode)
   if sock is not None:
    try: sock.close()
    except Exception: pass
 return list(selected)


def symbols_from_live_feed(feed: dict, max_age_ms: int = 60_000, mode: str = "Spot"):
 """Rank recently updated symbols from the public ticker WS cache; no REST calls."""
 now=int(time.time()*1000)
 priorities={}
 allowed_quotes=("USDT","USDC","USD") if mode=="Spot" else ("USDT","USDC")
 for item in feed.get("prices",[]):
  symbol=str(item.get("symbol") or "").upper()
  received=int(item.get("received_at") or 0)
  quote=next((q for q in allowed_quotes if symbol.endswith(q)),None)
  base=symbol[:-len(quote)] if quote else ""
  if not symbol or not quote or not base or symbol.endswith(UNSUPPORTED_QUOTE_SUFFIXES) or any(base.endswith(x) for x in ("UP","DOWN","BULL","BEAR")) or now-received>max_age_ms:
   continue
  try: volume=float(item.get("quote_volume_24h") or 0)
  except (TypeError,ValueError): volume=0.0
  priorities[symbol]=volume
 return sorted(priorities,key=lambda s:(priorities[s],s),reverse=True),priorities

def subscribe_from_live_feed(mode: str, feed: dict, timeframes: list[str]):
 """Start bounded kline coverage using only symbols already seen on ticker WS."""
 if not feed.get("connected") or not feed.get("updated_at"):
  return {"started":False,"reason":"ticker_feed_not_connected"}
 if int(time.time()*1000)-int(feed["updated_at"])>15_000:
  return {"started":False,"reason":"ticker_feed_stale"}
 symbols,priorities=symbols_from_live_feed(feed, mode=mode)
 if not symbols:
  return {"started":False,"reason":"no_recent_ticker_symbols"}
 selected=subscribe_universe(mode,symbols,timeframes,priorities)
 return {"started":bool(selected),"symbols_seen":len(symbols),"coverage_symbols":len(selected),"streams":len(selected)*len([x for x in timeframes if x in ALLOWED_TFS]),"source":"public_websocket","rest_requests":0,"selected_symbols":selected}

def health(mode: str):
 with LOCK:
  result=dict(STATUS[mode])
  result["coverage_policy"]="Highest 24h quote-volume symbols; up to 900 public WebSocket kline streams per market process; bounded public REST klines seed the top 20 symbols through the shared rate limiter, then WebSockets maintain live candles"
  return result
