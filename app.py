from __future__ import annotations
import os, threading, subprocess, sys, json, time, base64, fcntl, secrets
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Optional
import numpy as np
import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT=Path(__file__).resolve().parent
STATIC=ROOT/'static'
DATA=ROOT/'data'; DATA.mkdir(exist_ok=True)
FUT='https://fapi.binance.com'; SPOT='https://api.binance.com'
app=FastAPI(title='Binance Read-only Scanner', version='1.1.0')
app.mount('/static',StaticFiles(directory=STATIC),name='static')
BACKTEST={'running':False,'done':False,'error':None,'log':'','started':None}

class ScanRequest(BaseModel):
    mode:str='Futures'
    symbols:list[str]=Field(default_factory=lambda:['BTCUSDT','ETHUSDT','SOLUSDT'])
    min_score:int=70
    capital:float=1000
    risk_pct:float=.5
    leverage:int=1
    quote_asset:str='USDT'

def fetch_json(url,params=None,timeout=12):
    # Fail closed: legacy per-symbol REST data access is not part of this build.
    raise RuntimeError("Direct Binance REST market-data fetching is disabled. Use public WebSocket caches.")

def candles(mode,symbol,interval,limit):
    base=FUT if mode=='Futures' else SPOT
    path='/fapi/v1/klines' if mode=='Futures' else '/api/v3/klines'
    raw=fetch_json(base+path,{'symbol':symbol,'interval':interval,'limit':limit})
    cols=['open_time','open','high','low','close','volume','close_time','quote_volume','trades','taker_buy_base','taker_buy_quote','ignore']
    f=pd.DataFrame(raw,columns=cols)
    for c in ['open','high','low','close','volume','quote_volume','taker_buy_base']:
        f[c]=pd.to_numeric(f[c],errors='coerce')
    return f.iloc[:-1].reset_index(drop=True)

def ema(s,n): return s.ewm(span=n,adjust=False).mean()
def rsi(s,n=14):
    d=s.diff(); u=d.clip(lower=0).ewm(alpha=1/n,adjust=False).mean(); dn=(-d.clip(upper=0)).ewm(alpha=1/n,adjust=False).mean()
    return 100-100/(1+u/dn.replace(0,np.nan))
def enrich(f):
    f=f.copy(); c=f.close
    for n in (9,20,50,200): f[f'ema{n}']=ema(c,n)
    f['rsi7']=rsi(c,7); f['rsi14']=rsi(c,14)
    f['vol_x']=f.volume/f.volume.rolling(20).mean().shift(1).replace(0,np.nan)
    tr=pd.concat([f.high-f.low,(f.high-c.shift()).abs(),(f.low-c.shift()).abs()],axis=1).max(axis=1)
    f['atr']=tr.ewm(alpha=1/14,adjust=False).mean()
    f['buy_ratio']=f.taker_buy_base/f.volume.replace(0,np.nan)
    dates=pd.to_datetime(f.open_time,unit='ms',utc=True).dt.strftime('%Y-%m-%d')
    typ=(f.high+f.low+c)/3
    f['vwap']=(typ*f.volume).groupby(dates).cumsum()/f.volume.groupby(dates).cumsum().replace(0,np.nan)
    up=f.high.diff(); down=-f.low.diff(); pdm=up.where((up>down)&(up>0),0.0); mdm=down.where((down>up)&(down>0),0.0)
    atr=tr.ewm(alpha=1/14,adjust=False).mean().replace(0,np.nan)
    pdi=100*pdm.ewm(alpha=1/14,adjust=False).mean()/atr; mdi=100*mdm.ewm(alpha=1/14,adjust=False).mean()/atr
    dx=100*(pdi-mdi).abs()/(pdi+mdi).replace(0,np.nan); f['adx']=dx.ewm(alpha=1/14,adjust=False).mean()
    f['prior_high20']=f.high.rolling(20).max().shift(1); f['prior_low20']=f.low.rolling(20).min().shift(1)
    f['prior_high5']=f.high.rolling(5).max().shift(1); f['prior_low5']=f.low.rolling(5).min().shift(1)
    return f

def aligned(r,side): return bool(r.close>r.ema20>r.ema50) if side=='LONG' else bool(r.close<r.ema20<r.ema50)
def setup(f,side):
    if len(f)<25:return 'No clean setup',False
    c,p=f.iloc[-1],f.iloc[-2]
    if side=='LONG':
        pull=c.low<=c.ema20*1.003 and c.close>c.ema20 and c.close>c.open
        vw=p.close<=p.vwap and c.close>c.vwap and c.close>c.ema9
        br=c.close>c.prior_high20 and c.vol_x>=1.35
    else:
        pull=c.high>=c.ema20*.997 and c.close<c.ema20 and c.close<c.open
        vw=p.close>=p.vwap and c.close<c.vwap and c.close<c.ema9
        br=c.close<c.prior_low20 and c.vol_x>=1.35
    if br:return 'Range breakout + relative volume',True
    if vw:return 'VWAP reclaim / loss',True
    if pull:return 'EMA20 pullback rejection',True
    return 'No clean setup',False
def trigger(f,side,scalp=False):
    if len(f)<8:return False
    c,p=f.iloc[-1],f.iloc[-2]
    if side=='LONG':
        structure=c.close>c.ema9>c.ema20; momentum=48<=c.rsi7<=(78 if scalp else 76)
        edge=pd.notna(c.prior_high5) and c.close>c.prior_high5; reclaim=p.close<=p.ema9 and c.close>c.ema9; flow=c.buy_ratio>=.5
    else:
        structure=c.close<c.ema9<c.ema20; momentum=(22 if scalp else 24)<=c.rsi7<=52
        edge=pd.notna(c.prior_low5) and c.close<c.prior_low5; reclaim=p.close>=p.ema9 and c.close<p.ema9; flow=c.buy_ratio<=.5
    return bool(structure and momentum and flow and (edge or reclaim))
def scan_one(mode,symbol,req):
    try:
        fs={tf:enrich(candles(mode,symbol,tf,lim)) for tf,lim in [('1d',220),('4h',120),('1h',120),('15m',150),('5m',300),('1m',150)]}
        if min(map(len,fs.values()))<30:return []
        d,h4,h1,m15,m5,m1=[fs[k].iloc[-1] for k in ['1d','4h','1h','15m','5m','1m']]
        sides=['LONG'] if mode=='Spot' else ['LONG','SHORT']; out=[]
        try:
            book=fetch_json((FUT if mode=='Futures' else SPOT)+('/fapi/v1/ticker/bookTicker' if mode=='Futures' else '/api/v3/ticker/bookTicker'),{'symbol':symbol})
            bid,ask=float(book['bidPrice']),float(book['askPrice']); spread=(ask-bid)/((ask+bid)/2)*10000
        except Exception: spread=None
        tick=fetch_json((FUT if mode=='Futures' else SPOT)+('/fapi/v1/ticker/24hr' if mode=='Futures' else '/api/v3/ticker/24hr'),{'symbol':symbol})
        funding=None; open_interest=None
        if mode=='Futures':
            try: funding=float(fetch_json(FUT+'/fapi/v1/premiumIndex',{'symbol':symbol})['lastFundingRate'])*100
            except Exception: pass
            try: open_interest=float(fetch_json(FUT+'/fapi/v1/openInterest',{'symbol':symbol})['openInterest'])
            except Exception: pass
        change_1h=(float(h1.close)/float(fs['1h'].iloc[-2].close)-1)*100 if len(fs['1h'])>1 and float(fs['1h'].iloc[-2].close) else None
        change_4h=(float(h4.close)/float(fs['4h'].iloc[-2].close)-1)*100 if len(fs['4h'])>1 and float(fs['4h'].iloc[-2].close) else None
        for side in sides:
            tr={k:aligned(v,side) for k,v in [('1D',d),('4H',h4),('1H',h1),('15M',m15),('5M',m5)]}
            s_i,ok_i=setup(fs['15m'],side); t_i=trigger(fs['5m'],side,False)
            flow5=m5.buy_ratio>=.53 if side=='LONG' else m5.buy_ratio<=.47
            si=8*tr['1D']+20*tr['4H']+20*tr['1H']+15*tr['15M']+12*ok_i+10*t_i+5*(pd.notna(m5.vol_x) and m5.vol_x>=1.25)+5*flow5+5*(pd.notna(m15.adx) and m15.adx>=18)
            s_s,ok_s=setup(fs['5m'],side); t_s=trigger(fs['1m'],side,True)
            flow1=m1.buy_ratio>=.52 if side=='LONG' else m1.buy_ratio<=.48
            ss=10*tr['1H']+15*tr['15M']+20*tr['5M']+15*ok_s+20*t_s+5*(pd.notna(m1.vol_x) and m1.vol_x>=1.15)+5*flow1+(10 if spread is not None and spread<=8 else 6 if spread is not None and spread<=15 else 2 if spread is not None and spread<=25 else 0)
            if mode=='Futures' and funding is not None:
                if (side=='LONG' and funding>=.06) or (side=='SHORT' and funding<=-.06): si-=5; ss-=4
            for horizon,score,stxt,trig,entry,stopdist in [('Intraday',si,s_i,t_i,float(m5.close),1.5*float(m15.atr)),('Scalping',ss,s_s,t_s,float(m1.close),max(1.45*float(m1.atr),.5*float(m5.atr)))]:
                score=int(max(0,min(100,score))); floor=req.min_score+(5 if horizon=='Scalping' else 0)
                qualified=score>=floor and trig and stxt!='No clean setup' and (horizon!='Scalping' or (spread is not None and spread<=15))
                dist=max(stopdist,entry*(.0008 if horizon=='Scalping' else .0015)); risk=req.capital*req.risk_pct/100
                qty=risk/dist if dist>0 else 0; qty=min(qty,req.capital*(req.leverage if mode=='Futures' else 1)/entry)
                direction=1 if side=='LONG' else -1
                out.append({'mode':mode,'symbol':symbol,'side':side,'horizon':horizon,'score':score,'grade':'A' if score>=85 else 'B' if score>=75 else 'C' if score>=65 else '—','status':'ENTRY TRIGGER' if qualified else 'SETUP FORMING' if score>=floor-12 and stxt!='No clean setup' else 'WAIT','qualified':bool(qualified),'setup':stxt,'entry':entry,'stop':entry-direction*dist,'target1':entry+direction*dist,'target2':entry+direction*dist*(1.8 if horizon=='Scalping' else 2),'qty_est':qty,'notional_est':qty*entry,'24h_change_pct':float(tick.get('priceChangePercent',0)),'24h_quote_volume_m':float(tick.get('quoteVolume',0))/1e6,'spread_bps':spread,'funding_pct':funding,'open_interest':open_interest,'change_1h_pct':change_1h,'change_4h_pct':change_4h,'updated_at':int(time.time()*1000)})
        return out
    except Exception as e:
        return [{'mode':mode,'symbol':symbol,'error':str(e)}]

@app.get('/',response_class=HTMLResponse)
def home(): return (STATIC/'index.html').read_text()
@app.get('/manifest.webmanifest')
def manifest(): return FileResponse(STATIC/'manifest.webmanifest',media_type='application/manifest+json')
@app.get('/sw.js')
def sw(): return FileResponse(STATIC/'sw.js',media_type='application/javascript')
@app.get('/health')
def health(): return {'status':'ok','read_only':True}

# Dynamic market universe and asynchronous all-market scan. Public market data only.
try:
    from scanner_additions import discover_symbols
except Exception:
    discover_symbols = None
SCAN_ALL = {'running': False, 'done': False, 'error': None, 'progress': 0, 'total': 0, 'mode': None, 'quote_asset': None, 'signals': [], 'started_at': None, 'updated_at': None}
SCAN_ALL_LOCK = threading.Lock()

# Instance-local OS file lock shared by Uvicorn workers and child processes
# on the same Render container/filesystem. It is NOT a distributed lock across
# separate Render services or hosts; Frankfurt and Singapore remain independent.
GLOBAL_JOB_LOCK = threading.Lock()
GLOBAL_JOB_LOCK_PATH = DATA / "scanner_job.lock"
GLOBAL_ACTIVE_JOB = None
GLOBAL_JOB_FD = None

def _claim_global_job(kind: str):
    global GLOBAL_ACTIVE_JOB, GLOBAL_JOB_FD
    with GLOBAL_JOB_LOCK:
        if GLOBAL_ACTIVE_JOB is not None:
            active = GLOBAL_ACTIVE_JOB.get("kind", "another job")
            raise HTTPException(409, f"{active} is already active. Only one scan or backtest may run at a time.")
        lock_fd = os.open(str(GLOBAL_JOB_LOCK_PATH), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(lock_fd)
            raise HTTPException(409, "Another scanner process is already running a scan or backtest.")
        token = f"{kind}:{time.time_ns()}"
        try:
            os.ftruncate(lock_fd, 0)
            os.write(lock_fd, json.dumps({"token": token, "kind": kind,
                                          "started_at": int(time.time() * 1000)}).encode("utf-8"))
        except Exception:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)
            raise
        GLOBAL_JOB_FD = lock_fd
        GLOBAL_ACTIVE_JOB = {"token": token, "kind": kind, "started_at": int(time.time() * 1000)}
        return token

def _release_global_job(token: str):
    global GLOBAL_ACTIVE_JOB, GLOBAL_JOB_FD
    with GLOBAL_JOB_LOCK:
        if GLOBAL_ACTIVE_JOB is not None and GLOBAL_ACTIVE_JOB.get("token") == token:
            GLOBAL_ACTIVE_JOB = None
            lock_fd = GLOBAL_JOB_FD
            GLOBAL_JOB_FD = None
            if lock_fd is not None:
                try:
                    os.ftruncate(lock_fd, 0)
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)

@app.get('/api/symbols')
def api_symbols(mode: str = 'Futures', quote_asset: str = 'USDT'):
    # Legacy endpoint intentionally disabled: symbol discovery must use the
    # public WebSocket cache through /api/v2/universe.
    raise HTTPException(410, "REST-based symbol discovery is disabled. Use /api/v2/universe for live WebSocket symbols.")

@app.post('/api/scan/all/start')
def start_all_market_scan(payload: dict):
    raise HTTPException(410, "Legacy REST-heavy scanner disabled. Use /api/v2/scan/start; it is WebSocket-first and read-only.")

def _start_all_market_scan_reserved(payload: dict, job_token: str):
    if discover_symbols is None: raise HTTPException(503, 'Dynamic symbol discovery unavailable')
    health = intraday_engine.rest_health()
    if health['blocked']:
        raise HTTPException(503, f"Binance REST paused (HTTP {health['status']}); retry in {health['retry_in_seconds']}s.")
    mode = str(payload.get('mode', 'Futures')).title(); quote = str(payload.get('quote_asset', 'USDT')).upper()
    if mode not in ('Spot', 'Futures'): raise HTTPException(400, 'Invalid market mode')
    if mode == 'Futures' and quote != 'USDT': raise HTTPException(400, 'This build scans USDT-M perpetual Futures; choose USDT')
    try: symbols = [x['symbol'] for x in discover_symbols(mode, quote)]
    except Exception as e: raise HTTPException(502, f'Could not load Binance market universe: {e}')
    if V2_ACTIVE_SESSION is not None or BACKTEST.get("running"):
        raise HTTPException(409,"Another scanner/backtest job is active. Wait for it to finish before starting a legacy scan.")
    if not symbols: raise HTTPException(404, 'No active symbols found')
    with SCAN_ALL_LOCK:
        if SCAN_ALL['running']: raise HTTPException(409, 'An all-market scan is already running')
        SCAN_ALL.update(running=True, done=False, error=None, progress=0, total=len(symbols), mode=mode, quote_asset=quote, signals=[], started_at=int(time.time()*1000), updated_at=int(time.time()*1000))
    req = ScanRequest(mode=mode, symbols=['BTCUSDT'], min_score=int(payload.get('min_score',70)), capital=float(payload.get('capital',1000)), risk_pct=float(payload.get('risk_pct',.5)), leverage=1)
    def worker():
        collected=[]
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                futures={pool.submit(scan_one, mode, sym, req): sym for sym in symbols}
                for future in as_completed(futures):
                    try: collected.extend(future.result())
                    except Exception as exc: collected.append({'mode':mode,'symbol':futures[future],'error':str(exc)})
                    with SCAN_ALL_LOCK:
                        SCAN_ALL['progress'] += 1
                        SCAN_ALL['signals'] = sorted([x for x in collected if not x.get('error')], key=lambda x:(bool(x.get('qualified')),x.get('score',0)), reverse=True)[:1500]
                        SCAN_ALL['updated_at']=int(time.time()*1000)
        except Exception as exc:
            with SCAN_ALL_LOCK: SCAN_ALL['error']=str(exc)
        finally:
            with SCAN_ALL_LOCK: SCAN_ALL['running']=False; SCAN_ALL['done']=True; SCAN_ALL['updated_at']=int(time.time()*1000)
    try:
        threading.Thread(target=worker, name='binance-all-market-scan', daemon=True).start()
    except Exception:
        with SCAN_ALL_LOCK:
            SCAN_ALL.update(running=False, done=True, error="Could not start scan worker.")
        raise
    return {'started':True,'mode':mode,'quote_asset':quote,'total':len(symbols),'note':'Background scan with conservative API concurrency.'}

@app.get('/api/scan/all/status')
def all_market_scan_status():
    with SCAN_ALL_LOCK: return dict(SCAN_ALL)



# Version 2 all-market scanner API. Independent Spot/Futures and Full/Bullseye sessions.
import scanner_engine as intraday_engine
V2_SCAN_SESSIONS = {}
V2_SCAN_LOCK = threading.Lock()
V2_ACTIVE_SESSION = None
V2_CANCEL_EVENTS = {}
V2_TICK_CACHE = {"at":0.0,"mode":None,"quote_asset":None,"prices":[]}
def _v2_state(session):
    if session not in ("full-spot","full-futures","bull-spot","bull-futures"): raise HTTPException(400,"Invalid scan session")
    with V2_SCAN_LOCK:
        if session not in V2_SCAN_SESSIONS:
            V2_SCAN_SESSIONS[session]={"running":False,"done":False,"error":None,"progress":0,"total":0,"mode":"Futures" if session.endswith("futures") else "Spot","session":session,"quote_asset":None,"signals":[],"generated_at":None,"timeframes":[],"strategies":[],"started_at":None,"stage":"idle","ticker_candidates":0,"candle_coverage_pairs":0,"candle_ready_pairs":0,"candle_readiness":{},"warmup_elapsed_seconds":0,"candle_seed":{}}
        return V2_SCAN_SESSIONS[session]
@app.get("/api/v2/universe")
def v2_universe(mode: str = "Spot", quote_asset: str = "USDT"):
    # Local public-WebSocket cache only. No exchangeInfo REST request is made.
    try:
        mode = mode.title()
        quote = quote_asset.upper()
        if mode not in ("Spot", "Futures") or (quote not in intraday_engine.QUOTES and quote != "ALL"):
            raise HTTPException(400, "Choose Spot or Futures and a supported quote asset.")
        pairs = intraday_engine.universe(mode, quote)
        return {"mode": mode, "quote_asset": quote, "count": len(pairs),
                "symbols": pairs, "source": "public_websocket", "rest_requests": 0,
                "scan_available": True, "stale": False}
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except RuntimeError as exc:
        raise HTTPException(503, {"code": "WEBSOCKET_FEED_UNAVAILABLE",
                                  "message": str(exc), "rest_requests": 0})

@app.post("/api/v2/scan/start")
def v2_scan_start(payload: dict):
    # Live scanning has its own lifecycle and must not contend with the
    # independent historical-data/backtesting workflow.
    return _v2_scan_start_reserved(payload, None)

def _v2_scan_start_reserved(payload: dict, job_token: str | None = None):
    mode=str(payload.get("mode","Spot")).title(); quote=str(payload.get("quote_asset","USDT")).upper()
    session=str(payload.get("session") or ("full-"+mode.lower()))
    expected="Futures" if session.endswith("futures") else "Spot"
    if session not in ("full-spot","full-futures","bull-spot","bull-futures") or mode!=expected: raise HTTPException(400,"Scan session and market mode do not match")
    tfs=list(dict.fromkeys(str(x) for x in payload.get("timeframes",["1m","5m","15m","1h","4h"])))
    strategies=list(dict.fromkeys(str(x) for x in payload.get("strategies",list(intraday_engine.STRATEGIES))))
    if quote not in intraday_engine.QUOTES and quote!="ALL": raise HTTPException(400,"Quote asset must be USDT, USDC, or USD")
    if mode=="Futures" and quote=="USD": raise HTTPException(400,"Choose USDT or USDC for USD-M perpetual Futures.")
    # Live scans use public WebSocket ticker, book/funding and candle caches.
    # Binance REST ban state must never gate this zero-REST path.
    if SCAN_ALL.get("running"):
        raise HTTPException(409,"A legacy market scan is active. Wait for it to finish before starting a live scan.")
    if not tfs or any(x not in intraday_engine.TIMEFRAMES for x in tfs): raise HTTPException(400,"Choose supported candle timeframes.")
    if not strategies or any(x not in intraday_engine.STRATEGIES for x in strategies): raise HTTPException(400,"Choose at least one valid scoring setup")
    selected_symbols=payload.get("symbols")
    if selected_symbols is not None:
        if not isinstance(selected_symbols,list) or len(selected_symbols)>5000:
            raise HTTPException(400,"symbols must be a list of up to 5,000 active Binance pairs")
        selected_symbols=list(dict.fromkeys(str(s).strip().upper() for s in selected_symbols if str(s).strip()))
        if not selected_symbols:
            raise HTTPException(400,"Select at least one pair, or choose all active pairs")
        try:
            active_symbols=set(intraday_engine.universe(mode,quote))
        except Exception as e:
            raise HTTPException(502,f"Could not validate selected Binance pairs: {e}")
        invalid=sorted(set(selected_symbols).difference(active_symbols))
        if invalid:
            raise HTTPException(400,"Inactive or unsupported pair(s): "+", ".join(invalid[:10]))
    min_score=max(0,min(100,int(payload.get("min_score",65)))); capital=max(1.0,float(payload.get("capital",1000)))
    risk_pct=max(.05,min(2.0,float(payload.get("risk_pct",.5))))
    leverage=max(1,min(50,int(payload.get("leverage",1)))) if mode=="Futures" else 1
    global V2_ACTIVE_SESSION
    state=_v2_state(session)
    now_ms=int(time.time()*1000)
    scan_token=str(now_ms)+"-"+str(time.time_ns())
    with V2_SCAN_LOCK:
        # Never release a live job merely because progress is delayed. Its
        # worker must finish and release the shared job gate before another job starts.
        if V2_ACTIVE_SESSION is not None:
            raise HTTPException(409,f"Another market scan is active ({V2_ACTIVE_SESSION}). Wait for it to finish.")
        if state["running"]:
            raise HTTPException(409,f"{session} scan is already running")
        state.update(running=True,done=False,error=None,progress=0,total=0,mode=mode,session=session,quote_asset=quote,signals=[],generated_at=None,timeframes=tfs,strategies=strategies,selected_symbols=selected_symbols,started_at=now_ms,last_progress_at=now_ms,scan_token=scan_token,finished_at=None,stop_requested=False,stage="starting",ticker_candidates=0,candle_coverage_pairs=0,candle_ready_pairs=0,candle_readiness={},warmup_elapsed_seconds=0,candle_seed={},momentum_candidates=[])
        V2_CANCEL_EVENTS[session]=threading.Event()
        cancel_event=V2_CANCEL_EVENTS[session]
        V2_ACTIVE_SESSION=session
    progress_last={"done":0,"at":0.0}
    def progress(done,total,rows,stage=None,diagnostics=None):
        now=time.monotonic()
        if stage is None and done<total and done-progress_last["done"]<10 and now-progress_last["at"]<1.5: return
        progress_last.update(done=done,at=now)
        top=sorted((x for x in rows if not x.get("error")),key=lambda x:(x.get("qualified",False),x.get("score",0),x.get("quote_volume_24h",0)),reverse=True)[:1200]
        with V2_SCAN_LOCK:
            if state.get("scan_token")==scan_token and state.get("running"):
                state.update(progress=done,total=total,signals=top,last_progress_at=int(time.time()*1000))
                if stage is not None: state["stage"]=stage
                if diagnostics: state.update({k:v for k,v in diagnostics.items() if k in ("ticker_candidates","candle_coverage_pairs","candle_ready_pairs","candle_readiness","warmup_elapsed_seconds","momentum_candidates","candle_seed")})
    def worker():
        global V2_ACTIVE_SESSION
        try:
            result=intraday_engine.run_scan(mode,quote,tfs,strategies,capital,risk_pct,leverage,min_score,progress,cancel_check=cancel_event.is_set,selected_symbols=selected_symbols)
            with V2_SCAN_LOCK:
                if state.get("scan_token")==scan_token:
                    state.update(signals=result["signals"][:2500],total=result["total_pairs"],progress=result["processed"],error=result.get("error"),generated_at=result["generated_at"],last_progress_at=int(time.time()*1000),stage="completed",ticker_candidates=result.get("ticker_candidates",0),candle_coverage_pairs=result.get("candle_coverage_pairs",0),candle_ready_pairs=result.get("candle_ready_pairs",0),candle_readiness=result.get("candle_readiness",{}),warmup_elapsed_seconds=result.get("warmup_elapsed_seconds",0),momentum_candidates=result.get("momentum_candidates",[]),candle_seed=result.get("candle_seed",{}))
        except Exception as e:
            with V2_SCAN_LOCK:
                if state.get("scan_token")==scan_token: state["error"]=str(e)
        finally:
            with V2_SCAN_LOCK:
                if state.get("scan_token")==scan_token:
                    stopped=cancel_event.is_set()
                    state.update(running=False,done=True,finished_at=int(time.time()*1000),stop_requested=stopped,stage="stopped" if stopped else "completed")
                    if stopped: state["error"]="Stopped by user. Partial results are preserved."
                    if V2_ACTIVE_SESSION==session: V2_ACTIVE_SESSION=None
                    V2_CANCEL_EVENTS.pop(session,None)
            if job_token:
                _release_global_job(job_token)
    try:
        threading.Thread(target=worker,name="binance-"+session,daemon=True).start()
    except Exception:
        with V2_SCAN_LOCK:
            state.update(running=False, done=True, error="Could not start scan worker.")
            if V2_ACTIVE_SESSION == session: V2_ACTIVE_SESSION = None
            V2_CANCEL_EVENTS.pop(session, None)
        raise
    stream_timeframes=set(tfs)|{"1h","4h"}
    coverage_limit=max(1,900//len(stream_timeframes))
    return {"started":True,"mode":mode,"session":session,"quote_asset":quote,"timeframes":tfs,"strategies":strategies,
            "selected_pairs":len(selected_symbols) if selected_symbols is not None else None,
            "candle_coverage_limit":coverage_limit,
            "message":f"Scanning up to {coverage_limit} highest-volume candle-covered pairs; remaining discovered pairs are not fully candle-scored."}
@app.post("/api/v2/scan/stop")
def v2_scan_stop(payload: dict):
    session=str(payload.get("session",""))
    if session not in ("full-spot","full-futures","bull-spot","bull-futures"):
        raise HTTPException(400,"Invalid scan session")
    with V2_SCAN_LOCK:
        state=V2_SCAN_SESSIONS.get(session)
        event=V2_CANCEL_EVENTS.get(session)
        if not state or not state.get("running") or event is None:
            return {"stopped":False,"message":"No active scan for this session."}
        event.set()
        state["stop_requested"]=True
        state["error"]="Stop requested. Finishing in-flight requests and preserving partial results…"
        return {"stopped":True,"session":session,"message":"Stop requested. The scanner will stop scheduling pairs after current requests return."}

@app.get("/api/v2/scan/status")
def v2_scan_status(session: str = "full-spot"):
    state=_v2_state(session)
    with V2_SCAN_LOCK: return dict(state)
CANDLE_BOOTSTRAP={"Spot":{"status":"waiting","detail":None},"Futures":{"status":"waiting","detail":None}}
MICROSTRUCTURE_BOOTSTRAP={"Spot":{"status":"waiting","detail":None},"Futures":{"status":"waiting","detail":None}}

@app.on_event("startup")
def start_public_market_streams():
    import market_streams
    market_streams.start()

    # Start kline streams independently of REST symbol discovery. This lets
    # candles recover during a Binance REST IP ban using the live ticker cache.
    def bootstrap_candles():
        import candle_streams
        timeframes=["1m","3m","5m","15m","1h","4h","1d","1w"]
        for mode in ("Spot","Futures"):
            for attempt in range(24):
                try:
                    feed=market_streams.snapshot(mode)
                    result=candle_streams.subscribe_from_live_feed(mode,feed,timeframes)
                    if result.get("started"):
                        CANDLE_BOOTSTRAP[mode]={"status":"subscribed","detail":result}
                        break
                    CANDLE_BOOTSTRAP[mode]={"status":"waiting","detail":result}
                except Exception as exc:
                    CANDLE_BOOTSTRAP[mode]={"status":"error","detail":str(exc)[:180]}
                time.sleep(5)
            else:
                CANDLE_BOOTSTRAP[mode]["status"]="timed_out"
    threading.Thread(target=bootstrap_candles,name="candle-ws-bootstrap",daemon=True).start()

    # Bounded depth/trade/liquidation feeds use public WebSockets only.
    def bootstrap_microstructure():
        import microstructure_streams
        while True:
            for mode in ("Spot", "Futures"):
                try:
                    feed=market_streams.snapshot(mode)
                    detail=microstructure_streams.subscribe_from_feed(mode, feed, max_symbols=24)
                    MICROSTRUCTURE_BOOTSTRAP[mode]={"status":"subscribed" if detail.get("started") else "waiting","detail":detail}
                except Exception as exc:
                    MICROSTRUCTURE_BOOTSTRAP[mode]={"status":"error","detail":str(exc)[:180]}
            time.sleep(15)
    threading.Thread(target=bootstrap_microstructure,name="microstructure-ws-bootstrap",daemon=True).start()

# One-shot, read-only Binance connectivity check for Singapore staging.
# Limited to two low-weight public server-time endpoints and throttled per process.
_BINANCE_CONNECTIVITY_LOCK = threading.Lock()
_BINANCE_CONNECTIVITY_LAST_RUN = 0.0

@app.get("/api/v2/binance-connectivity")
def v2_binance_connectivity():
    # Explicitly disabled: a connectivity check would generate Binance REST traffic.
    raise HTTPException(410, "Binance REST connectivity probes are disabled. Feed health is available from /api/v2/feed-health.")

@app.get("/api/v2/rest-health")
def v2_rest_health():
    # Local diagnostics only; never makes a Binance request.
    return intraday_engine.rest_health()

@app.post("/api/v2/rest-recovery-probe")
def v2_rest_recovery_probe(payload: dict):
    # One low-weight Binance server-time probe, only after the ban timer expires.
    # This endpoint is inert unless an operator configures a private token.
    expected = os.getenv("BINANCE_REST_RECOVERY_TOKEN", "")
    supplied = str(payload.get("token") or "")
    if not expected:
        raise HTTPException(404, "REST recovery probe is not configured.")
    if not supplied or not secrets.compare_digest(supplied, expected):
        raise HTTPException(403, "Invalid recovery authorization.")
    try:
        return intraday_engine.verify_rest_recovery()
    except intraday_engine.BinanceRestBlocked as exc:
        raise HTTPException(503, str(exc))
    except Exception as exc:
        raise HTTPException(502, f"Recovery probe failed: {str(exc)[:180]}")

@app.get("/api/v2/rest-diagnostics")
def v2_rest_diagnostics(limit: int = 50):
    # Bounded in-memory request audit; contains endpoint paths, not credentials.
    return intraday_engine.rest_diagnostics(limit=limit)

@app.get("/api/v2/feed-health")
def v2_feed_health():
    # Local in-memory status only; this endpoint makes no Binance request.
    import market_streams
    now=int(time.time()*1000)
    result={}
    for mode in ("Spot","Futures"):
        feed=market_streams.snapshot(mode)
        updated=feed.get("updated_at")
        age=(now-updated) if updated else None
        result[mode]={"connected":bool(feed.get("connected")),
                      "updated_at":updated,"age_ms":age,
                      "stale":age is None or age>15000,
                      "symbols":feed.get("symbols",0),
                      "error":feed.get("error")}
    try:
        import candle_streams
        for mode in ("Spot","Futures"):
            result[mode]["klines"]=candle_streams.health(mode)
    except Exception as exc:
        for mode in ("Spot","Futures"):
            result[mode]["klines"]={"error":str(exc)[:180]}
    try:
        import microstructure_streams
        for mode in ("Spot","Futures"):
            result[mode]["microstructure"]=microstructure_streams.health(mode)
    except Exception as exc:
        for mode in ("Spot","Futures"):
            result[mode]["microstructure"]={"error":str(exc)[:180]}
    return {"source":"public_websocket","read_only":True,"candle_bootstrap":CANDLE_BOOTSTRAP,
            "microstructure_bootstrap":MICROSTRUCTURE_BOOTSTRAP,"feeds":result}

@app.get("/api/v2/microstructure")
def v2_microstructure(mode: str = "Spot", symbol: str = "BTCUSDT"):
    # Local cache only: no REST requests and no trading/account access.
    if mode not in ("Spot", "Futures"):
        raise HTTPException(400, "mode must be Spot or Futures")
    import microstructure_streams
    return microstructure_streams.snapshot(mode, symbol)

@app.get("/api/v2/tick")
def v2_live_tick(mode: str = "Spot", quote_asset: str = "USDT"):
    # Live prices come from one all-market public WebSocket per venue, not
    # repeated REST ticker polling. A stale feed is reported, never hidden.
    import market_streams
    if mode not in ("Spot", "Futures"):
        raise HTTPException(400, "mode must be Spot or Futures")
    feed=market_streams.snapshot(mode)
    quote=quote_asset.upper()
    prices=feed.get("prices", [])
    if quote != "ALL":
        prices=[x for x in prices if x.get("symbol","").endswith(quote)]
    age_ms=(int(time.time()*1000)-feed["updated_at"]) if feed.get("updated_at") else None
    return {"mode":mode,"quote_asset":quote,"prices":prices,"source":"websocket",
            "connected":bool(feed.get("connected")),"updated_at":feed.get("updated_at"),
            "age_ms":age_ms,"stale":age_ms is None or age_ms>15000,"error":feed.get("error")}

@app.get("/api/v2/live-signals")
def v2_live_signals(mode: str = "Spot"):
    if mode not in ("Spot", "Futures"):
        raise HTTPException(400, "mode must be Spot or Futures")
    # Local scoring only: this endpoint never calls Binance REST.
    try:
        return intraday_engine.live_recalculate(mode, max_symbols=60)
    except Exception as exc:
        return {"signals": [], "status": "live_recalculation_error", "error": str(exc)[:180],
                "provisional": True, "rest_requests": 0}

@app.post('/api/scan')
def api_scan(req:ScanRequest):
    raise HTTPException(410, "Legacy per-symbol REST scanner disabled. Use /api/v2/scan/start; legacy REST candle/ticker polling is no longer permitted.")

def _api_scan_reserved(req:ScanRequest):
    if req.mode not in ('Spot','Futures'): raise HTTPException(400,'mode must be Spot or Futures')
    symbols=[s.strip().upper() for s in req.symbols if s.strip()]
    if not symbols or len(symbols)>100: raise HTTPException(400,'Provide 1–100 symbols; use Scan All Markets for the full universe')
    health = intraday_engine.rest_health()
    if health['blocked']:
        raise HTTPException(503, f"Binance REST paused (HTTP {health['status']}); retry in {health['retry_in_seconds']}s.")
    if V2_ACTIVE_SESSION is not None or SCAN_ALL.get("running") or BACKTEST.get("running"):
        raise HTTPException(409,"Another scanner/backtest job is active. Wait for it to finish before starting a legacy scan.")
    if any(not s.endswith('USDT') or not s.replace('USDT','').isalnum() for s in symbols): raise HTTPException(400,'Only USDT pairs are supported')
    result=[]
    for sym in symbols: result.extend(scan_one(req.mode,sym,req))
    return {'mode':req.mode,'signals':result,'generated_at':int(time.time()*1000),'read_only':True}

@app.post('/api/backtest/start')
def start_backtest(payload:dict):
    # The historical downloader uses Binance REST klines and is disabled until
    # a separately reviewed bulk historical data source is implemented.
    raise HTTPException(410, "Historical backtesting is disabled in the REST-free scanner build.")

def _start_backtest_reserved(payload:dict, job_token: str):
    health = intraday_engine.rest_health()
    if health['blocked']:
        raise HTTPException(503, f"Binance REST paused (HTTP {health['status']}); retry in {health['retry_in_seconds']}s.")
    if BACKTEST['running']: raise HTTPException(409,'A backtest is already running')
    if SCAN_ALL.get("running"):
        raise HTTPException(409,"A legacy scan is active. Wait for it to finish before starting backtesting.")
    days=int(payload.get('days',180))
    raw_symbols=payload.get('symbols',['BTCUSDT','ETHUSDT','SOLUSDT'])
    if not isinstance(raw_symbols,list) or not raw_symbols or len(raw_symbols)>10:
        raise HTTPException(400,'Choose between 1 and 10 symbols for a backtest.')
    cleaned=list(dict.fromkeys(str(x).strip().upper() for x in raw_symbols if str(x).strip()))
    if not cleaned or any(not __import__('re').fullmatch(r'[A-Z0-9]{5,20}',x) for x in cleaned):
        raise HTTPException(400,'Backtest symbols must be valid uppercase Binance symbol identifiers.')
    symbols=','.join(cleaned)
    allowed={'1m','5m','15m','30m','1h','4h','1d'}
    raw_timeframes=payload.get('timeframes',['1m','5m','15m','30m','1h','4h','1d'])
    if not isinstance(raw_timeframes,list):
        raise HTTPException(400,'timeframes must be a list.')
    timeframes=[str(x).lower() for x in raw_timeframes if str(x).lower() in allowed]
    timeframes=list(dict.fromkeys(timeframes))
    if days<30 or days>1095: raise HTTPException(400,'days must be between 30 and 1095 (3 years)')
    if not timeframes: raise HTTPException(400,'Select at least one backtest timeframe')
    # Never leave a previous run's CSVs visible as if they belonged to this run.
    results_dir=DATA/'backtest_results'
    results_dir.mkdir(parents=True,exist_ok=True)
    for filename in ('summary.csv','trades.csv','assumptions.json'):
        try: (results_dir/filename).unlink()
        except FileNotFoundError: pass
    BACKTEST.update(running=True,done=False,error=None,log='',started=int(time.time()))
    def worker():
        try:
            cmd=[sys.executable,str(ROOT/'backtest_180d.py'),'--days',str(days),'--symbols',symbols,'--timeframes',','.join(timeframes),'--out',str(DATA/'backtest_results'),'--cache-dir',str(DATA/'historical_data')]
            p=subprocess.Popen(cmd,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
            lines=[]
            for line in p.stdout:
                lines.append(line.rstrip()); BACKTEST['log']='\n'.join(lines[-80:])
            code=p.wait()
            if code: BACKTEST['error']=f'Backtest exited with code {code}'
        except Exception as e: BACKTEST['error']=str(e)
        finally:
            BACKTEST['running']=False; BACKTEST['done']=True
            _release_global_job(job_token)
    try:
        threading.Thread(target=worker,daemon=True).start()
    except Exception:
        BACKTEST['running']=False; BACKTEST['done']=True
        raise
    return {'started':True,'days':days,'symbols':symbols.split(','),'timeframes':timeframes}
@app.get('/api/backtest/status')
def backtest_status(): return BACKTEST
@app.get('/api/backtest/summary')
def backtest_summary():
    p=DATA/'backtest_results'/'summary.csv'
    if not p.exists(): return {'available':False}
    return {'available':True,'rows':pd.read_csv(p).replace({np.nan:None}).to_dict(orient='records')}
@app.get('/api/backtest/trades')
def backtest_trades():
    p=DATA/'backtest_results'/'trades.csv'
    if not p.exists(): return {'available':False,'rows':[]}
    df=pd.read_csv(p).tail(500)
    return {'available':True,'rows':df.replace({np.nan:None}).to_dict(orient='records')}

# Cloud-side read-only monitor. It keeps evaluating the default watchlist even when
# the user's phone/browser is closed; browser notifications are delivered when the
# installed PWA is open/active and has permission.
ALERTS=[]
ALERT_SEEN={}
PUSH_FILE=DATA/'push_subscriptions.json'
def load_subscriptions():
    try: return json.loads(PUSH_FILE.read_text())
    except Exception: return []
def save_subscriptions(items): PUSH_FILE.write_text(json.dumps(items))
def send_web_push(alert):
    private=os.getenv('VAPID_PRIVATE_KEY'); private=private.replace('\\n','\n') if private else None; subject=os.getenv('VAPID_SUBJECT','mailto:admin@example.com')
    if not private: return
    try:
        from pywebpush import webpush, WebPushException
        subs=load_subscriptions(); keep=[]
        for sub in subs:
            try:
                webpush(subscription_info=sub,data=json.dumps({'title':alert['title'],'body':alert['body'],'url':'/'}),vapid_private_key=private,vapid_claims={'sub':subject})
                keep.append(sub)
            except Exception as e:
                # Drop expired subscriptions (410/404); retain temporary failures.
                status=getattr(getattr(e,'response',None),'status_code',None)
                if status not in (404,410): keep.append(sub)
        save_subscriptions(keep)
    except Exception as e: MONITOR['last_error']='Push delivery: '+str(e)
MONITOR={'enabled':False,'last_run':None,'last_error':None}
def monitor_loop():
    while True:
        try:
            for mode in ('Futures','Spot'):
                req=ScanRequest(mode=mode,symbols=['BTCUSDT','ETHUSDT','SOLUSDT'],min_score=70,capital=1000,risk_pct=.5,leverage=1)
                for symbol in req.symbols:
                    for sig in scan_one(mode,symbol,req):
                        if sig.get('qualified'):
                            key=f"{mode}:{symbol}:{sig['horizon']}:{sig['side']}"
                            now=time.time()
                            if now-ALERT_SEEN.get(key,0)>900:
                                ALERT_SEEN[key]=now
                                alert={'id':int(now*1000),'created_at':int(now*1000),'title':f"{symbol} {sig['side']} · {sig['horizon']}",'body':f"Qualified score {sig['score']}/100 · {sig['setup']}",'signal':sig}
                                ALERTS.insert(0,alert)
                                send_web_push(alert)
            del ALERTS[100:]
            MONITOR['last_run']=int(time.time()*1000); MONITOR['last_error']=None
        except Exception as e: MONITOR['last_error']=str(e)
        time.sleep(60)

@app.on_event('startup')
def start_cloud_monitor():
    # Disabled in v2: the old fixed BTC/ETH/SOL loop competes with full-market scans.
    return

@app.get('/api/alerts')
def get_alerts(): return {'monitor':MONITOR,'alerts':ALERTS[:50]}

@app.get('/api/push/public-key')
def push_public_key(): return {'publicKey':os.getenv('VAPID_PUBLIC_KEY')}

@app.post('/api/push/subscribe')
def push_subscribe(subscription:dict):
    if not subscription.get('endpoint') or not subscription.get('keys'): raise HTTPException(400,'Invalid push subscription')
    items=load_subscriptions()
    if not any(x.get('endpoint')==subscription['endpoint'] for x in items): items.append(subscription)
    save_subscriptions(items)
    return {'saved':True,'count':len(items)}
