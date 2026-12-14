#!/usr/bin/env python3
"""Up-to-three-year Binance spot/USDT-M futures backtest for v4 intraday/scalping rules.
Downloads public 1m klines, resamples higher timeframes, uses next-bar entries,
conservative stop-first intrabar handling, partial exits, fees and slippage.
"""
import argparse, json, os, time
from datetime import datetime, timezone, timedelta
import numpy as np
import pandas as pd
import scanner_engine as intraday_engine

SPOT='https://api.binance.com'; FUT='https://fapi.binance.com'
SIGNAL_TIMEFRAMES={'Intraday':'5m','Scalping':'1m'}
TIMEFRAME_MS={'1m':60000,'5m':300000,'15m':900000,'30m':1800000,'1h':3600000,'4h':14400000,'1d':86400000}
COLS=['open_time','open','high','low','close','volume','close_time','quote_volume','trades','taker_buy_base','taker_buy_quote','ignore']

def missing_candle_ranges(times, start, end):
    """Return every missing [start_ms, end_ms) 1m interval in a sorted cache."""
    values=np.asarray(times,dtype=np.int64)
    if values.size == 0:
        return [(int(start),int(end))]
    values=np.unique(values)
    ranges=[]
    first=int(values[0]); last=int(values[-1])
    if first>start:
        ranges.append((int(start),first))
    if values.size>1:
        for idx in np.flatnonzero(np.diff(values)>60000):
            ranges.append((int(values[idx])+60000,int(values[idx+1])))
    if last<end-60000:
        ranges.append((last+60000,int(end)))
    return [(a,b) for a,b in ranges if b>a]


def fetch_1m(mode,symbol,days,cache_dir):
    """Prepare a reusable local 1m dataset. Network access is confined to this phase."""
    os.makedirs(cache_dir,exist_ok=True)
    path=os.path.join(cache_dir,f'{mode}_{symbol}_{days}d_1m.csv')
    end=(int(datetime.now(timezone.utc).timestamp()*1000)//60000)*60000
    start=end-days*86400000
    cached=pd.DataFrame()
    if os.path.exists(path):
        try:
            cached=pd.read_csv(path)
            if not cached.empty and 'open_time' in cached:
                cached['open_time']=pd.to_numeric(cached.open_time,errors='coerce')
                cached=cached.dropna(subset=['open_time']).drop_duplicates('open_time').sort_values('open_time')
                cached=cached[(cached.open_time>=start)&(cached.open_time<end)]
        except Exception:
            cached=pd.DataFrame()
    # Repair every missing contiguous range, including internal gaps left by
    # interrupted downloads. A cache is never treated as complete by its edges alone.
    times=cached.open_time.astype('int64').to_numpy() if not cached.empty else np.asarray([],dtype=np.int64)
    ranges=missing_candle_ranges(times,start,end)
    base=FUT if mode=='Futures' else SPOT
    endpoint='/fapi/v1/klines' if mode=='Futures' else '/api/v3/klines'
    limit=1500 if mode=='Futures' else 1000
    fetched=[]
    for range_start,range_end in ranges:
        cursor=range_start
        while cursor<range_end:
            batch=intraday_engine.get_json(base+endpoint,
                {'symbol':symbol,'interval':'1m','startTime':cursor,'endTime':range_end-1,'limit':limit},
                timeout=25,cache_ttl=0)
            if not batch: break
            fetched.extend(batch)
            nxt=int(batch[-1][0])+60000
            if nxt<=cursor: raise RuntimeError('Historical candle pagination did not advance; stopping safely.')
            cursor=nxt
            if len(batch)<limit: break
    if fetched:
        fresh=pd.DataFrame(fetched,columns=COLS)
        cached=pd.concat([cached,fresh],ignore_index=True)
    if cached.empty:
        raise RuntimeError(f'No cached or downloaded candles for {mode} {symbol}.')
    for c in ['open','high','low','close','volume','quote_volume','taker_buy_base']:
        cached[c]=pd.to_numeric(cached[c],errors='coerce')
    cached['open_time']=pd.to_numeric(cached.open_time,errors='coerce')
    cached=(cached.dropna(subset=['open_time','open','high','low','close'])
            .drop_duplicates('open_time').sort_values('open_time'))
    cached=cached[(cached.open_time>=start)&(cached.open_time<end)].reset_index(drop=True)
    # Persist only complete minute bars; next run will fetch only the new tail.
    cached.to_csv(path,index=False)
    expected=int((end-start)//60000)
    # Refuse gaps: a percentage threshold can hide long missing intervals.
    times=cached.open_time.astype('int64').to_numpy()
    if len(times)!=expected or (len(times)>1 and not np.all(np.diff(times)==60000)):
        missing=max(0,expected-len(times))
        gaps=int(np.count_nonzero(np.diff(times)!=60000)) if len(times)>1 else 0
        raise RuntimeError(
            f'Incomplete/non-contiguous {mode} {symbol} history: '
            f'{len(times):,}/{expected:,} expected minutes; '
            f'{missing:,} missing rows, {gaps:,} internal gaps. '
            'Cached data retained; refusing to run a partial backtest.'
        )
    return cached


def fetch_funding_rates(symbol,days,cache_dir):
    """Prepare and persist public USD-M funding history; calculations use this local cache."""
    os.makedirs(cache_dir,exist_ok=True)
    path=os.path.join(cache_dir,f'Futures_{symbol}_funding.csv')
    end=int(datetime.now(timezone.utc).timestamp()*1000); start=end-days*86400000
    cached=[]
    if os.path.exists(path):
        try:
            old=pd.read_csv(path)
            cached=[{"fundingTime":int(r.fundingTime),"fundingRate":float(r.fundingRate)}
                    for r in old.itertuples() if int(r.fundingTime)>=start]
        except Exception: cached=[]
    latest=max([x["fundingTime"] for x in cached],default=start-1)
    cursor=max(start,latest+1)
    rows=list(cached)
    while cursor<end:
        batch=intraday_engine.get_json(FUT+"/fapi/v1/fundingRate",
            {"symbol":symbol,"startTime":cursor,"endTime":end,"limit":1000},
            timeout=25,cache_ttl=0)
        if not batch: break
        valid=[]
        for item in batch:
            try: valid.append({"fundingTime":int(item["fundingTime"]),"fundingRate":float(item["fundingRate"])})
            except (KeyError,TypeError,ValueError): continue
        if not valid: break
        rows.extend(valid)
        nxt=max(x["fundingTime"] for x in valid)+1
        if nxt<=cursor: raise RuntimeError('Funding-history pagination did not advance; stopping safely.')
        cursor=nxt
        if len(batch)<1000: break
    unique={x["fundingTime"]:x for x in rows}
    result=[unique[k] for k in sorted(unique) if start<=k<=end]
    pd.DataFrame(result,columns=["fundingTime","fundingRate"]).to_csv(path,index=False)
    return result


def resample(df,rule):
    x=df.copy(); x.index=pd.to_datetime(x.open_time,unit='ms',utc=True)
    out=x.resample(rule, label='left',closed='left').agg({
        'open':'first','high':'max','low':'min','close':'last','volume':'sum',
        'quote_volume':'sum','taker_buy_base':'sum','open_time':'first'})
    out=out.dropna(subset=['open','high','low','close']).reset_index(drop=True)
    return out

def ema(s,n): return s.ewm(span=n,adjust=False).mean()
def rsi(s,n=14):
    d=s.diff(); up=d.clip(lower=0).ewm(alpha=1/n,adjust=False).mean(); dn=(-d.clip(upper=0)).ewm(alpha=1/n,adjust=False).mean()
    return 100-100/(1+up/dn.replace(0,np.nan))
def enrich(f):
    f=f.copy(); c=f.close
    for n in [9,20,50,200]: f[f'ema{n}']=ema(c,n)
    f['rsi7']=rsi(c,7); f['rsi14']=rsi(c,14)
    f['vol_x']=f.volume/f.volume.rolling(20).mean().shift(1).replace(0,np.nan)
    tr=pd.concat([f.high-f.low,(f.high-c.shift()).abs(),(f.low-c.shift()).abs()],axis=1).max(axis=1)
    f['atr']=tr.ewm(alpha=1/14,adjust=False).mean(); f['buy_ratio']=f.taker_buy_base/f.volume.replace(0,np.nan)
    dates=pd.to_datetime(f.open_time,unit='ms',utc=True).dt.strftime('%Y-%m-%d')
    typ=(f.high+f.low+c)/3; f['vwap']=(typ*f.volume).groupby(dates).cumsum()/f.volume.groupby(dates).cumsum().replace(0,np.nan)
    up=f.high.diff(); dn=-f.low.diff(); pdm=up.where((up>dn)&(up>0),0.0); mdm=dn.where((dn>up)&(dn>0),0.0)
    atr=tr.ewm(alpha=1/14,adjust=False).mean().replace(0,np.nan)
    pdi=100*pdm.ewm(alpha=1/14,adjust=False).mean()/atr; mdi=100*mdm.ewm(alpha=1/14,adjust=False).mean()/atr
    dx=100*(pdi-mdi).abs()/(pdi+mdi).replace(0,np.nan); f['adx']=dx.ewm(alpha=1/14,adjust=False).mean()
    f['prior_high20']=f.high.rolling(20).max().shift(1); f['prior_low20']=f.low.rolling(20).min().shift(1)
    f['prior_high5']=f.high.rolling(5).max().shift(1); f['prior_low5']=f.low.rolling(5).min().shift(1)
    return f

def trend_ok(r,side): return r.close>r.ema20>r.ema50 if side=='LONG' else r.close<r.ema20<r.ema50
def detect(f,side):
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
        struct=c.close>c.ema9>c.ema20; mom=48<=c.rsi7<=(78 if scalp else 76); br=pd.notna(c.prior_high5) and c.close>c.prior_high5; rec=p.close<=p.ema9 and c.close>c.ema9; flow=c.buy_ratio>=.50
    else:
        struct=c.close<c.ema9<c.ema20; mom=(22 if scalp else 24)<=c.rsi7<=52; br=pd.notna(c.prior_low5) and c.close<c.prior_low5; rec=p.close>=p.ema9 and c.close<p.ema9; flow=c.buy_ratio<=.50
    return bool(struct and mom and flow and (br or rec))
def score(side,mode,frames):
    d,h4,h1,m15,m5,m1=[f.iloc[-1] for f in frames]
    a={k:trend_ok(r,side) for k,r in zip(['1D','4H','1H','15M','5M'],[d,h4,h1,m15,m5])}
    setup_i,ok_i=detect(frames[3],side); trig_i=trigger(frames[4],side,False)
    fi=(m5.buy_ratio>=.53) if side=='LONG' else (m5.buy_ratio<=.47)
    si=sum([8*a['1D'],20*a['4H'],20*a['1H'],15*a['15M'],12*ok_i,10*trig_i,5*(pd.notna(m5.vol_x) and m5.vol_x>=1.25),5*fi,5*(pd.notna(m15.adx) and m15.adx>=18)])
    setup_s,ok_s=detect(frames[4],side); trig_s=trigger(frames[5],side,True)
    fs=(m1.buy_ratio>=.52) if side=='LONG' else (m1.buy_ratio<=.48)
    ss=sum([10*a['1H'],15*a['15M'],20*a['5M'],15*ok_s,20*trig_s,5*(pd.notna(m1.vol_x) and m1.vol_x>=1.15),5*fs,10])
    return (min(100,int(si)),setup_i,trig_i),(min(100,int(ss)),setup_s,trig_s)

def trade_sim(bars,entry_i,side,entry,stop_dist,horizon,fee,slip_bps,capital,risk_pct,leverage,funding_events=None):
    tf_minutes=TIMEFRAME_MS.get(horizon,300000)//60000
    # Match the live engine's distinct scalping vs intraday minimum stop floors.
    min_stop_pct=.0008 if horizon=='1m' else .0015
    stop_dist=max(stop_dist,entry*min_stop_pct); r2=2.0
    risk=capital*risk_pct/100; qty=risk/stop_dist
    qty=min(qty,capital/entry) if leverage==1 else min(qty,capital*leverage/entry)
    if qty<=0:return None
    stop=entry-stop_dist if side=='LONG' else entry+stop_dist
    t1=entry+stop_dist if side=='LONG' else entry-stop_dist
    t2=entry+stop_dist*r2 if side=='LONG' else entry-stop_dist*r2
    # 50% at T1; remainder at T2 or stop. Use next-bar open for entry and adverse slippage.
    slip=slip_bps/10000; ent=entry*(1+slip if side=='LONG' else 1-slip)
    half=qty*.5; rem=qty; pnl=0; exit_notional=0.0; exit_time=None; reason='TIME'; t1_time=None; target1_done=False
    maxbars=max(60,min(20160,tf_minutes*24))
    for j in range(entry_i,min(len(bars),entry_i+maxbars)):
        b=bars.iloc[j]; lo=float(b.low); hi=float(b.high)
        if side=='LONG':
            stop_hit=lo<=stop; t1_hit=hi>=t1; t2_hit=hi>=t2
        else:
            stop_hit=hi>=stop; t1_hit=lo<=t1; t2_hit=lo<=t2
        # Conservative ambiguity rule: stop wins if stop and target touch in same candle.
        if stop_hit:
            ex=stop*(1-slip if side=='LONG' else 1+slip)
            pnl += rem*(ex-ent); exit_notional += rem*ex; rem=0; reason='STOP'; exit_time=int(b.open_time); break
        if rem>0 and t1_hit and not target1_done:
            t1_time=int(b.open_time)
            ex=t1*(1-slip if side=='LONG' else 1+slip)
            close_qty=min(half,rem)
            pnl += close_qty*(ex-ent); exit_notional += close_qty*ex; rem -= close_qty
            target1_done=True; reason='T1'
        if rem>0 and t2_hit:
            ex=t2*(1-slip if side=='LONG' else 1+slip)
            pnl += rem*(ex-ent); exit_notional += rem*ex; rem=0; reason='T2'; exit_time=int(b.open_time); break
    if exit_time is None:
        b=bars.iloc[min(len(bars)-1,entry_i+maxbars-1)]; ex=float(b.close)*(1-slip if side=='LONG' else 1+slip)
        pnl += rem*(ex-ent); exit_notional += rem*ex; exit_time=int(b.open_time)
    # Apply each funding event while the simulated position was open. Positive
    # funding is paid by longs and received by shorts; negative funding reverses it.
    funding_pnl=0.0; funding_count=0
    entry_time=int(bars.iloc[entry_i].open_time)
    if funding_events and exit_time is not None:
        bar_times=pd.to_numeric(bars.open_time).to_numpy()
        for event in funding_events:
            event_time=int(event["fundingTime"])
            if not (entry_time < event_time <= int(exit_time)):
                continue
            ix=max(0,min(len(bars)-1,int(np.searchsorted(bar_times,event_time,side="right")-1)))
            mark_price=float(bars.iloc[ix].close)
            held_qty=half if t1_time is not None and event_time>t1_time else qty
            direction=-1.0 if side=="LONG" else 1.0
            funding_pnl += direction*held_qty*mark_price*float(event["fundingRate"])
            funding_count += 1
    pnl+=funding_pnl
    # Charge fees on entry and all partial/final exit notionals.
    pnl-=fee*(qty*ent+exit_notional)
    return {'side':side,'horizon':horizon,'entry_time':entry_time,'exit_time':exit_time,'entry':ent,'stop':stop,'target1':t1,'target2':t2,'qty':qty,'pnl':pnl,'funding_pnl':funding_pnl,'funding_events':funding_count,'reason':reason}

def is_timeframe_close(signal_time_ms, timeframe_ms):
    """True only when the signal timestamp is exactly a candle-close boundary."""
    return int(signal_time_ms) % int(timeframe_ms) == 0


def latest_closed_index(open_times, signal_time_ms, duration_ms):
    """Index of the latest bar whose full duration has elapsed by signal_time_ms."""
    # Select the last candle that opened strictly before the signal timestamp.
    # side="right" incorrectly selects the newly opening (still-forming) bar
    # when signal_time_ms is exactly on a timeframe boundary.
    idx=int(np.searchsorted(np.asarray(open_times,dtype=np.int64),int(signal_time_ms),side="left")-1)
    if idx<0 or int(open_times[idx])+int(duration_ms)>int(signal_time_ms):
        return -1
    return idx


def run_one(mode,symbol,raw,fee,slip_bps,capital,risk_pct,leverage,funding_events=None,selected_timeframes=None):
    one=resample(raw,'1min'); f1=enrich(one)
    rules={'1m':'1min','5m':'5min','15m':'15min','30m':'30min','1h':'1h','4h':'4h','1d':'1D'}
    frames={k:enrich(resample(raw,v)) for k,v in rules.items()}
    maps={k:pd.to_datetime(v.open_time,unit='ms',utc=True).astype('int64').to_numpy()//10**6 for k,v in frames.items()}
    selected=selected_timeframes or ['1m','5m','15m','30m','1h','4h','1d']
    selected=[x for x in selected if x in rules]
    if not selected: raise ValueError('Select at least one supported backtest timeframe.')
    sides=['LONG'] if mode=='Spot' else ['LONG','SHORT']
    # One open position per market/timeframe/side. Signals are evaluated only
    # after a selected timeframe candle has fully closed; entries use next 1m open.
    next_free={(tf,side):-1 for tf in selected for side in sides}
    trades=[]; start_i=2500
    higher={'1m':'5m','5m':'15m','15m':'1h','30m':'1h','1h':'4h','4h':'1d','1d':None}
    for i in range(start_i,len(f1)-2):
        signal_ts=int(f1.iloc[i].open_time)+60000
        for tf in selected:
            duration=TIMEFRAME_MS[tf]
            if not is_timeframe_close(signal_ts,duration): continue
            ix=latest_closed_index(maps[tf],signal_ts,duration)
            if ix<50: continue
            hist=frames[tf].iloc[:ix+1]
            setup_cache={}
            for side in sides:
                key=(tf,side)
                if signal_ts<next_free[key]: continue
                setup,setup_ok=detect(hist,side)
                trig=trigger(hist,side,tf=='1m')
                if not setup_ok or not trig: continue
                cur=hist.iloc[-1]
                # Add one higher-timeframe trend check where a higher timeframe exists.
                htf=higher[tf]; aligned=True
                if htf:
                    hi=latest_closed_index(maps[htf],signal_ts,TIMEFRAME_MS[htf])
                    if hi>=50: aligned=trend_ok(frames[htf].iloc[hi],side)
                score_value=35+35+15*int(aligned)+10*int(pd.notna(cur.vol_x) and cur.vol_x>=1.25)+5*int((cur.buy_ratio>=.53) if side=='LONG' else (cur.buy_ratio<=.47))
                if score_value<65: continue
                nxt=f1.iloc[i+1]; entry=float(nxt.open)
                dist=max((1.45 if tf=='1m' else 1.5)*float(cur.atr),entry*(.0008 if tf=='1m' else .0015))
                tr=trade_sim(f1,i+1,side,entry,dist,tf,fee,slip_bps,capital,risk_pct,leverage,funding_events=funding_events)
                if tr:
                    tr.update({'mode':mode,'symbol':symbol,'score':int(score_value),'setup':setup,'signal_timeframe':tf,'signal_time':signal_ts,'horizon':tf})
                    trades.append(tr); next_free[key]=tr['exit_time']+60000
    return trades

def summarize(trades, initial_capital=1000):
    if not trades:return {'trades':0,'win_rate_pct':0,'net_pnl_usdt':0,'profit_factor':None,'expectancy_usdt':0,'max_drawdown_pct':0}
    x=pd.DataFrame(trades).sort_values('entry_time'); p=x.pnl.astype(float); wins=p[p>0].sum(); losses=-p[p<0].sum()
    eq=initial_capital+p.cumsum(); dd=(eq/eq.cummax()-1)*100
    return {'trades':int(len(x)),'win_rate_pct':round(float((p>0).mean()*100),2),'net_pnl_usdt':round(float(p.sum()),2),'profit_factor':round(float(wins/losses),3) if losses else None,'expectancy_usdt':round(float(p.mean()),3),'max_drawdown_pct':round(float(dd.min()),2)}

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--days',type=int,default=180); ap.add_argument('--timeframes',default='1m,5m,15m,30m,1h,4h,1d'); ap.add_argument('--symbols',default='BTCUSDT,ETHUSDT,SOLUSDT'); ap.add_argument('--capital',type=float,default=1000); ap.add_argument('--risk-pct',type=float,default=.5); ap.add_argument('--leverage',type=float,default=3); ap.add_argument('--spot-fee',type=float,default=.001); ap.add_argument('--futures-fee',type=float,default=.0005); ap.add_argument('--slippage-bps',type=float,default=2); ap.add_argument('--assumed-spread-bps',type=float,default=8); ap.add_argument('--cache-dir',default='historical_data'); ap.add_argument('--out',default='backtest_results'); a=ap.parse_args()
    os.makedirs(a.out,exist_ok=True); alltr=[]
    symbols=[z.strip().upper() for z in a.symbols.split(',') if z.strip()]
    # Process one market/pair at a time. Keeping all raw 1m histories in a
    # prepared dictionary multiplies peak memory by the number of datasets and
    # is especially unsafe for multi-year runs on small instances.
    print('SEQUENTIAL DATA + BACKTEST (public downloads; each dataset released before the next)')
    for mode in ['Spot','Futures']:
        for sym in symbols:
            print(f'Preparing {mode} {sym} {a.days}-day 1m dataset...')
            raw=fetch_1m(mode,sym,a.days,a.cache_dir)
            funding=fetch_funding_rates(sym,a.days,a.cache_dir) if mode=='Futures' else []
            print(f'  Ready: {len(raw):,} candles; {len(funding):,} funding events; saved locally.')
            print(f'Computing {mode} {sym} from local data...')
            fee=a.spot_fee if mode=='Spot' else a.futures_fee
            # Spot is cash-only in this simulator; leverage applies only to USD-M Futures.
            effective_leverage=a.leverage if mode=='Futures' else 1
            trades=run_one(mode,sym,raw,fee,a.slippage_bps+a.assumed_spread_bps/2,a.capital,a.risk_pct,effective_leverage,funding_events=funding,selected_timeframes=[x.strip() for x in a.timeframes.split(',') if x.strip()])
            alltr.extend(trades)
            print(f'  Trades generated: {len(trades)}')
            del raw, funding, trades
            import gc
            gc.collect()
    df=pd.DataFrame(alltr)
    if not df.empty:
        df.to_csv(os.path.join(a.out,'trades.csv'),index=False)
        summaries=[]
        for (mode,hz),g in df.groupby(['mode','signal_timeframe']): summaries.append({'mode':mode,'strategy':hz,**summarize(g.to_dict('records'),a.capital*g.symbol.nunique())})
        for (mode,hz,sym),g in df.groupby(['mode','signal_timeframe','symbol']): summaries.append({'mode':mode,'strategy':hz,'symbol':sym,**summarize(g.to_dict('records'),a.capital)})
        report=pd.DataFrame(summaries); report.to_csv(os.path.join(a.out,'summary.csv'),index=False)
        print('\nSUMMARY\n'+report.to_string(index=False))
    else:
        print('No qualifying trades were found. Review data coverage and signal thresholds.')
    meta={'period_days':a.days,'symbols':a.symbols,'timeframes':a.timeframes,'capital_per_symbol_strategy':a.capital,'risk_pct':a.risk_pct,'leverage_cap':a.leverage,'spot_fee_per_side':a.spot_fee,'futures_fee_per_side':a.futures_fee,'slippage_bps_each_side':a.slippage_bps,'assumed_spread_bps_round_trip_quote':a.assumed_spread_bps,'effective_adverse_execution_bps_each_side':a.slippage_bps+a.assumed_spread_bps/2,'historical_spread':'Not available in public OHLCV; the v4 spread gate is approximated with the configured assumed spread.','notes':['Public Binance candles and public USD-M historical funding rates are used; historical bid/ask spread is unavailable.','Funding cashflows are approximated using the nearest 1m close and the position quantity before/after the first partial target; liquidation and maintenance-margin mechanics are not modeled.','Intrabar stop is assumed to execute before target if both are touched in one 1m candle.','Independent starting capital per symbol/strategy; aggregate results are not a single shared-wallet simulation.','Each selected timeframe independently evaluates completed-candle EMA/RSI/VWAP/relative-volume setup and trigger rules; entries execute at the next 1m open. FVG/OB/pattern detectors are not independently backtested by this engine.']}
    with open(os.path.join(a.out,'assumptions.json'),'w') as f: json.dump(meta,f,indent=2)
    print(f"\nSaved outputs to {a.out}/")
if __name__=='__main__': main()
