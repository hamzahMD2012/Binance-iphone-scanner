# Binance Read-only Scanner — iPhone PWA + Desktop

A responsive Progressive Web App backed by FastAPI. It is designed to be opened on iPhone Safari, installed with **Share → Add to Home Screen**, and used from a desktop browser. The same project can run locally on a computer or be deployed to a cloud host.

## Safety / access model
- Uses public Binance market-data endpoints only.
- Does not ask for Binance API keys, account credentials, or trading permissions.
- No order, transfer, account, leverage-setting, or margin-setting endpoints are implemented. The Futures workflow is designed exclusively for USDⓈ-M perpetuals with isolated-margin sizing assumptions; the scanner cannot verify or enforce the margin mode selected in the user’s Binance account.
- Spot produces bullish BUY and bearish SELL/exit alerts; it never opens a short position. USDT-M perpetual Futures analysis supports separate LONG and SHORT opportunities.
- Position sizes are hypothetical estimates from manually entered capital/risk inputs.
- Scores are confluence scores, not probabilities or guarantees.

## Features in this build
- Mobile-first PWA shell and desktop-responsive dashboard.
- Live market discovery from public Binance ticker WebSockets (Spot USDT/USDC/USD; USD-M Futures USDT/USDC). Scanning is limited to the highest-volume candle-stream coverage set and only symbols with fresh 55-candle history; the app does not claim to score every listed pair.
- Dedicated Spot and Isolated Futures scanner workspaces with independent quote universes, pair selections, timeframes, strategies, risk settings and scan sessions. Spot is long-only BUY with bearish SELL/exit alerts; USDⓈ-M perpetual Futures supports LONG/SHORT and a 1–50x isolated-margin sizing assumption. Supported candle intervals: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 1D and 1W; 1-second mode is live-price refresh only, not native candles.
- Selectable Spot and Futures playbooks, 0–100 opportunity scores, entry/stop/take-profit levels, volume, available spread, 1h/4h/24h changes, Futures funding/mark-index basis, position sizing and calculators. Open-interest history is unavailable in the REST-free live scanner and OI-dependent playbooks are not independently confirmed.
- Browser notification permission and qualified-signal notifications while the app is open.
- Legacy cloud alert monitor is separate from the new all-market scanner and is disabled in the current full-market build to avoid scanning a fixed coin list.
- Historical backtesting is disabled in this REST-free deployment branch. It must be reimplemented with a separately reviewed bulk historical data source before being enabled again.
- Live scanner, symbol discovery, price snapshots and candle scoring use public WebSocket data only. Legacy REST symbol discovery, per-symbol scanning, connectivity tests and historical downloading are disabled. The token-protected recovery endpoint can send exactly one low-weight Spot server-time request only after an operator explicitly requests it.

## Run on Windows
1. Install Python 3.11 or newer.
2. Extract the ZIP.
3. Double-click `start_windows.bat`.
4. Open `http://127.0.0.1:8000` on the computer.

## Run on macOS / Linux
```bash
./start_mac_linux.sh
```
Then open `http://127.0.0.1:8000`.

## Install on iPhone
For a proper Home Screen PWA, deploy the app to an HTTPS URL first. Open that URL in Safari → Share → Add to Home Screen. Local HTTP on a computer is not sufficient for normal iPhone PWA installation unless served through a secure local development setup.

## Cloud deployment (Render)
1. Create a new Render Web Service from this folder/repository.
2. Select Docker runtime (the included `Dockerfile` and `render.yaml` are provided).
3. Attach a persistent disk mounted at `/app/data` (the included Render blueprint requests 5 GB) if the selected Render plan supports it. The REST circuit-breaker state is stored under this mount. The current Singapore service is on Render Free, so do not assume its local filesystem survives replacement/redeploy. If no persistent disk is available, set `BINANCE_REST_BLOCKED_UNTIL_MS` manually to the known absolute ban expiry after any confirmed restriction. Set `BINANCE_REST_RECOVERY_TOKEN` to a long random secret before any operator-triggered recovery probe.
4. Deploy and open the HTTPS URL in Safari.
5. Add it to the iPhone Home Screen.

The cloud monitor runs inside the web process. Use a paid/always-on instance for dependable 24/7 operation; free instances may sleep. For production, use a dedicated worker process and persistent database/queue rather than relying on in-process memory.

- Spot-specific selectable intraday setups: RSI reset continuation, Bollinger squeeze breakout, support/resistance rejection, volume-climax exhaustion reversal, and relative-volume trend confirmation. Bearish Spot-side signals are short-bias research alerts only; ordinary Spot cannot open short positions.
- GPT Bullseye advanced Futures playbooks include Turtle Soup sweep/reclaim, equal-high/low sweep, CVD divergence, breaker-block and mitigation-block retest proxies, premium/discount dealing-range context and absorption/exhaustion proxies. CVD is approximated from candle taker-buy base volume; breaker/mitigation/absorption are OHLCV heuristics, not true footprint or order-book analytics. Open-interest history is not fetched in the REST-free live scanner, so OI-dependent setups remain unconfirmed. All scores require out-of-sample backtesting and are not win probabilities.
- The trade calculator supports risk-based quantity sizing, entry/stop fees, estimated cash or margin, and partial exits across TP1/TP2/final exit with weighted average exit, gross/net P&L, trading fees and manually entered funding. Fee assumptions must be adjusted to the user's actual fee tier and maker/taker execution.

## Historical backtesting
Historical backtesting is disabled in this deployment branch. The bundled downloader uses Binance REST klines and funding history, which conflicts with the current REST-free operating requirement. Re-enable it only after a separately reviewed bulk historical-data source, licensing review, and isolated backtest tests are in place.

## Important operational notes
- GitHub Actions must pass before merge. This branch intentionally makes no live Binance REST requests during normal scanning; no live Binance test is part of CI.
- The legacy cloud monitor defaults to BTCUSDT, ETHUSDT and SOLUSDT in Spot and Futures every 60 seconds. The v2 dashboard scanner is independent and scans the selected full market universe.
- Browser alerts are not a substitute for exchange risk controls. This app does not execute or manage trades.

## True iPhone push alerts (optional cloud setup)
This build includes Web Push subscription and delivery support. To enable notifications while the installed iPhone app is closed:
1. Generate VAPID keys locally: `python generate_vapid.py` (requires the project dependencies). Keep the private key secret.
2. Set these cloud environment variables: `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY`, and `VAPID_SUBJECT` (a mailto address or your HTTPS domain).
3. Redeploy, open the HTTPS app URL in Safari on iPhone, add it to Home Screen, open the installed app, and tap **Settings → Enable push notifications**.
4. The cloud monitor sends Web Push when a new qualified default-watchlist signal appears. Delivery depends on iOS notification settings and network availability.

Without VAPID configuration, the in-app alert inbox and foreground notifications still work, but closed-app push delivery is unavailable.


## Legacy dynamic all-market API (v1.1; retained for compatibility)
- Active Spot symbol discovery by USDT, USDC, or USD quote asset; active USDT-M perpetual Futures discovery by USDT.
- Background all-market scan endpoint with live progress and conservative three-worker concurrency. Manual scans support up to 100 pairs; use Scan All Markets for the full universe.
- Futures signals include funding and mark/index context where fresh WebSocket data is available; open-interest history is not fetched by the REST-free scanner. Signals include 1-hour and 4-hour candle changes alongside 24-hour ticker change.
- Watchlist refresh interval is selectable from 15, 30, 60 seconds, or 5 minutes. This controls how often the app requests a scan; it does not create native 1-second Binance candles. Standard Binance kline intervals remain 1m and higher in this scanner.
- Full-market scans depend on fresh public WebSocket ticker and candle coverage. Do not restart scans repeatedly while candle buffers are warming.
- Leverage choices from 1x to 50x are sizing assumptions only. The app remains read-only and never places orders or changes account leverage.


## Scanner execution and Binance rate-limit architecture

- The live scanner, pair discovery, ticker snapshots and candle scoring use public WebSocket feeds only; they do not call Binance REST. Legacy REST symbol discovery, per-symbol scanning, connectivity diagnostics and historical downloading are disabled. A token-protected `/api/v2/rest-recovery-probe` is the only enabled REST action: it sends one Spot server-time request after an operator explicitly triggers it and the stored ban timer has elapsed.
- Pair analysis uses a single-worker rolling queue over the bounded, fresh WebSocket candle-coverage set. It does not enqueue the entire exchange universe and stops scheduling new pairs when the user cancels.
- The API rejects concurrent scan jobs within the Render instance. This is an application-level guard, not a distributed lock; multiple Render instances require a shared queue/lock.
- A full-market run is intentionally bounded by the 900-stream candle subscription. Only the highest-volume symbols selected for the active timeframe set are candle-scored; other discovered pairs remain ticker-visible but are not fully candle-scored. No REST candle backfill is attempted. Each symbol/timeframe becomes eligible only after at least 55 fresh candles have arrived over its WebSocket stream, so a cold 1-minute buffer takes roughly 55 minutes to warm and higher timeframes take longer.
- A 418 ban is an exchange/IP-level restriction. Code changes cannot shorten an existing ban. The circuit-breaker state is written atomically to `data/binance_rest_circuit.json`; configure a Render persistent disk mounted at `/app/data` so the ban state survives restarts and deploys. Without persistent storage, a replacement instance can lose local state; `BINANCE_REST_BLOCKED_UNTIL_MS` is an operator-supplied absolute-expiry fallback. After the timer expires, REST remains fail-closed until an authorized operator triggers the one-request recovery probe using `BINANCE_REST_RECOVERY_TOKEN`. A failed probe restarts the pause. The 90-weight/minute scheduler is per Render instance, not a guarantee of the total shared outbound-IP usage.
- The included Render free deployment is a single-process prototype. Reliable multi-instance operation needs a dedicated worker, durable job state, shared Redis/Postgres coordination, and one global IP-weight budget across all services sharing the same egress IP.

## Full-market intraday scanner (v2)
- Default quote selection is **ALL** available USDT, USDC and USD pairs for Spot; Futures scans active USDT/USDC USD-M perpetuals. USD coin-margined contracts are not implemented.
- Spot produces BUY and bearish SELL/exit alerts (Spot SELL is not short selling). Futures produces separate LONG and SHORT opportunities with isolated-margin position-sizing assumptions.
- Candle timeframe selection: 1m, 5m, 15m, 30m, 1h, 2h, 4h. The 1-second option is a live ticker-price refresh, not a native Binance 1-second kline or second-by-second closed-candle signal.
- Spot and Futures have separate enable/disable selections for scoring components. Each selected component contributes points to a normalized 0–100 opportunity score; signal cards show total/component points rather than naming the contributing strategy. Scanner capital and risk inputs feed position sizing.
- Futures fields include funding and next funding time, mark/index price and basis where available, taker-buy ratio, available spread and estimated isolated margin. Open-interest values are unavailable in this REST-free branch.
- The 1-second ticker refresh updates visible prices and provisional scores from local WebSocket candle buffers; it does not send Binance REST requests. Full scans use a bounded single-worker queue and a limited candle-stream universe.
- Advanced selectable Futures setups include swing-anchored VWAP retests, opening-range breakout, and extreme-funding contrarian context, in addition to VWAP reclaim/pullback, breakout/retest, volatility expansion, failed-breakout reversal, EMA continuation, range reversion, liquidity sweep/CHoCH/FVG and Fibonacci confluence. OI-based selections remain unconfirmed because live OI history is not fetched.
- Swing-anchored VWAP is a rolling 50-bar swing-extreme proxy, not a proprietary institutional VWAP feed. Opening-range logic uses the first 30 available bars of the UTC day on the selected candle timeframe; it is a mechanical approximation.
- Open-interest confirmation is intentionally unavailable until a compliant WebSocket or bulk source is implemented. Funding reversal uses an absolute funding threshold of 0.04%; thresholds are initial heuristics and require pair/timeframe-specific validation.
- The Craig Percoco-inspired model is an independent mechanical interpretation of publicly described concepts: liquidity sweeps, market-structure shifts, displacement, order-block proxies, fair-value gaps/midpoint retests and liquidity inflection levels, with Fibonacci and higher-timeframe confluence. See [his liquidity-sweep/order-block/FVG walkthrough](https://www.youtube.com/watch?v=TFrBZwSBBnY) and [his scalping/1-minute entry walkthrough](https://www.youtube.com/watch?v=xQFxW0_GI_Q). This does not copy proprietary paid indicators or imply reported performance is reproducible.
- No strategy is proven profitable by being included. The scoring is an unvalidated ranking heuristic until independently tested on Binance pairs with realistic fees, spread, slippage, funding and out-of-sample data. Historical backtesting is disabled in this branch; paper trading is required before risking capital.
- The leverage selector (1x–50x) affects hypothetical notional/margin sizing only. It does not change Binance isolated/cross settings or submit orders. Liquidation prices are not estimated because maintenance-margin tiers and account state are required.


## Live market microstructure (public WebSocket only)
- A separate bounded microstructure feed subscribes to the 24 highest 24-hour quote-volume symbols visible in the existing public ticker WebSocket for each market. It uses partial top-20 depth snapshots and aggregate trades; Futures additionally subscribes to Binance public force-order liquidation snapshots. No REST polling, API keys, account access, or order placement is used by this feature. Each channel now reports its own connection state, last message, close code/reason, last error, attempt count and reconnect delay. Short-lived disconnects use exponential backoff (capped at 120 seconds); the delay resets only after a stable 60-second session. WebSocket ping/pong keepalive runs every 30 seconds. This improves recovery and diagnosis but does not bypass network-side disconnects or Binance restrictions.
- The dashboard Microstructure panel reports top-20 and distance-weighted bid/ask quantity imbalance, best bid/ask and spread, largest visible bid/ask size levels, 15-minute and 60-minute trade-volume profiles (POC and approximate 70% value area), aggressor-side volume delta, and 15-minute Futures liquidation snapshot notional.
- This is a bounded visible-book/trade sample, not a complete market-wide depth reconstruction. Partial depth snapshots do not provide a sequence-verified full local order book; displayed walls can cancel or move. The volume profile is built from observed aggregate trades since subscription, with rolling retention up to 60 minutes; it is not historical exchange volume-at-price. Binance force-order streams are liquidation snapshots and are not a complete tape of every liquidation. Metrics remain unavailable for symbols outside the 24-symbol subscription set or before data arrives.


## Opportunity engine hardening (Spot + USD-M Futures)
- Live signals now separate a confluence score from a strategy-specific closed-candle trigger. A high score without an actual trigger is shown as WATCH/ARMED rather than a qualified BUY/LONG/SHORT opportunity.
- The 0–100 strategy score is normalized for the number of selected playbooks, so enabling one strategy no longer artificially caps the score at 70.
- The selected setup is chosen deterministically from playbooks that actually triggered. Signal states distinguish QUALIFIED, TRIGGERED_LOW_SCORE, ARMED and WATCH.
- Spot remains long-only for entries. Bearish Spot signals are exit/avoidance research, not short entries; they do not receive short-style stops, targets or position sizing and are excluded from Bullseye entry ranking. Futures retains separate LONG and SHORT directions.
- Opening-range logic now represents the first 30 minutes of the UTC day, scaling its candle count to the selected intraday interval and disabling it on daily/weekly bars.
- Failed-breakout scoring is directionally corrected: failed breakdown/reclaim supports bullish setups; failed upside breakout/rejection supports bearish setups.
- Entry estimates use the ask for BUY/LONG and bid for SELL/SHORT when available. Position sizing reports actual estimated stop-risk after the notional cap, rather than the uncapped risk budget.
- Microstructure is sampled once per symbol per scan. Its delta contribution is ignored unless at least 20 trades and at least half of the requested 15-minute observation window are present. The microstructure API reports observed trade coverage and buffer-capacity caveats.
- USD-M Futures uses funding, mark/index basis and public liquidation context where available. Open-interest history and historical funding backtesting are disabled in this REST-free build; maintenance-margin tiers and liquidation prices are not estimated.
- Futures isolated-margin and leverage values remain hypothetical sizing assumptions only. No Binance account settings, private endpoints, or order functions are used.


## Claude feature integration

- Browser-local signal journal with CSV export and live mark-to-market price updates.
- Configurable minimum stop-distance filter (0.30%, 0.40%, 0.60%).
- Late-entry protection: exclude entries already beyond +0.6R or -0.5R.
- Independent Spot/Futures settings persist in browser storage.
- Display cap defaults to 10 opportunities per direction.
- One-second live price refresh is enabled by default; this is not a one-second candle timeframe or a full-market rescan every second.
- These additions do not create additional Binance API requests and do not enable order execution.
- Liquid Movers / seven-day range ranking and additional historical OI/long-short-ratio ingestion are not included in this commit; they require a separately rate-limited public-data implementation.
