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
- Dynamic full-universe scans of all active Binance Spot pairs (USDT, USDC, USD) or USD-M perpetual Futures pairs (USDT, USDC). All pairs are selected by default; searchable pair pickers in both Full-market and Bullseye scans allow optional individual/multiple-pair selection or clearing/restoring the full universe.
- Dedicated Spot and Isolated Futures scanner workspaces with independent quote universes, pair selections, timeframes, strategies, risk settings and scan sessions. Spot is long-only BUY with bearish SELL/exit alerts; USDⓈ-M perpetual Futures supports LONG/SHORT and a 1–50x isolated-margin sizing assumption. Supported candle intervals: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 1D and 1W; 1-second mode is live-price refresh only, not native candles.
- Selectable/deselectable Spot and Futures playbooks, 0–100 opportunity scores, entry/stop/take-profit levels, volume, spread, 1h/4h/24h changes, Futures funding/open interest/mark-index basis, position sizing and calculators.
- Browser notification permission and qualified-signal notifications while the app is open.
- Legacy cloud alert monitor is separate from the new all-market scanner and is disabled in the current full-market build to avoid scanning a fixed coin list.
- 90/180/365-day backtest runner using the bundled historical script; results table appears after it finishes.
- Backtesting uses a two-phase workflow: first prepare/update a local cache of public 1-minute OHLCV candles and USD-M funding history through the shared conservative REST scheduler; then run all strategy calculations offline from the prepared in-memory/local datasets, with no Binance requests during the computation phase. Reuses cached history and fetches only missing recent tail data where possible. Large tests require persistent disk to retain the cache between runs.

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
3. Attach a persistent disk mounted at `/app/data` (the included Render blueprint requests 5 GB; increase if testing multiple years/pairs).
4. Deploy and open the HTTPS URL in Safari.
5. Add it to the iPhone Home Screen.

The cloud monitor runs inside the web process. Use a paid/always-on instance for dependable 24/7 operation; free instances may sleep. For production, use a dedicated worker process and persistent database/queue rather than relying on in-process memory.

- Spot-specific selectable intraday setups: RSI reset continuation, Bollinger squeeze breakout, support/resistance rejection, volume-climax exhaustion reversal, and relative-volume trend confirmation. Bearish Spot-side signals are short-bias research alerts only; ordinary Spot cannot open short positions.
- GPT Bullseye advanced Futures playbooks: Turtle Soup sweep/reclaim, equal-high/low sweep, CVD divergence, breaker-block and mitigation-block retest proxies, premium/discount dealing-range context, absorption/exhaustion proxy, OI acceleration, and OI flush with directional price confirmation. CVD is approximated from candle taker-buy base volume; breaker/mitigation/absorption are OHLCV heuristics, not true footprint or order-book analytics. OI strategies use public 5-minute open-interest history when selected. All scores require out-of-sample backtesting and are not win probabilities.
- The trade calculator supports risk-based quantity sizing, entry/stop fees, estimated cash or margin, and partial exits across TP1/TP2/final exit with weighted average exit, gross/net P&L, trading fees and manually entered funding. Fee assumptions must be adjusted to the user's actual fee tier and maker/taker execution.

## Backtest data-safety workflow
- Backtest startup has two explicit log phases. Phase 1 prepares local Spot and USD-M Futures 1-minute candle datasets plus Futures funding history. Only this phase contacts public Binance endpoints, through the shared process-wide weighted scheduler and circuit breaker; it stops on 403/418/429 and never retries around a restriction.
- Phase 2 performs strategy evaluation, trade simulation and report generation using the prepared local datasets. It makes no Binance network requests. Re-running the same period reuses cached history and normally downloads only newly available candles/funding events.
- Cache files are stored under `data/historical_data`; attach a persistent Render disk at `/app/data` if cache retention across restarts/redeploys is required. The app permits only one scan/backtest job at a time on the instance.

## Backtest assumptions and limitations
The bundled 180-day script remains an approximate reconstruction of the v4 intraday/scalping rules, not a full replay of every live playbook. It uses next-1-minute-open entries, partial exits, stop-first handling when stop and target are touched in the same 1-minute candle, configurable fee/slippage assumptions, and public USD-M historical funding rates for Futures. Funding cashflows are approximated using the nearest 1-minute close and estimated remaining position size after the first partial target. Public OHLCV does not provide historical bid/ask spread. Liquidation/maintenance-margin mechanics, exchange outages, and portfolio-level shared-wallet effects are not fully modeled. Do not treat results as validated profitability evidence without independent review and paper-trading validation.

## Important operational notes
- This package has been syntax-checked locally, but live Binance connectivity and a completed 180-day backtest have not been verified in this environment.
- A 180-day 1-minute backtest over 6 market/pair datasets can require substantial time, bandwidth, and disk. Run one backtest at a time.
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
- Futures signals include funding rate and current open interest; signals include 1-hour and 4-hour candle changes alongside 24-hour ticker change.
- Watchlist refresh interval is selectable from 15, 30, 60 seconds, or 5 minutes. This controls how often the app requests a scan; it does not create native 1-second Binance candles. Standard Binance kline intervals remain 1m and higher in this scanner.
- Full-market scans take time and are subject to Binance public API rate limits. Do not run all-market scans on a one-second cadence.
- Leverage choices from 1x to 50x are sizing assumptions only. The app remains read-only and never places orders or changes account leverage.


## Scanner execution and Binance rate-limit architecture

- All application Binance REST traffic (V2 scans, legacy scans, symbol discovery, backtest data fetches and Futures metrics) routes through `scanner_engine.get_json`, the shared process-wide request controller. It applies a weighted request schedule, serializes actual HTTP sends, honors observed IP-weight headers, shares a response cache, opens a global circuit breaker on 403/418/429, and records a bounded in-memory audit trail. `/api/v2/rest-diagnostics` exposes recent endpoint/status/latency/weight metadata without credentials. This is process-local; separate Render instances/services still need shared external coordination and one IP-wide budget.
- Pair analysis uses a rolling worker queue with at most three in-flight pair tasks. It does not enqueue the entire exchange universe as thousands of futures, and it stops scheduling new pairs when the user cancels or the REST circuit breaker opens.
- The API rejects new scan/backtest starts when another REST-intensive job is already marked active. This is an application-level guard for a single Render web process, not a distributed lock; multiple Render instances would require a shared queue/lock and shared rate-limit state.
- A full-market run is intentionally bounded by the 900-stream candle subscription. Only the highest-volume symbols selected for the active timeframe set are candle-scored; other discovered pairs remain ticker-visible but are not fully candle-scored. At scan start, each covered symbol/timeframe with missing or stale candle history is warmed with a 100-candle public REST request through the shared weighted scheduler and circuit breaker. This cold-start seeding can take several minutes and may be interrupted by an exchange restriction; unavailable timeframes are skipped rather than scored from stale data. Do not repeatedly restart scans while one is in progress or while Binance reports a restriction.
- A 418 ban is an exchange/IP-level restriction. Code changes cannot shorten an existing ban. Do not restart or redeploy to try to clear it; wait for Binance's stated expiry. The REST circuit-breaker expiry is written atomically to `data/binance_rest_circuit.json` (override with `BINANCE_REST_STATE_FILE`) and restored after an ordinary process restart. `BINANCE_REST_BLOCKED_UNTIL_MS` remains an operator-supplied absolute-expiry fallback. Render Free uses an ephemeral filesystem, so this local file is not durable across instance replacement/redeploy; use a persistent disk or external shared store for that stronger guarantee.
- The included Render free deployment is a single-process prototype. Reliable multi-instance operation needs a dedicated worker, durable job state, shared Redis/Postgres coordination, and one global IP-weight budget across all services sharing the same egress IP.

## Full-market intraday scanner (v2)
- Default quote selection is **ALL** available USDT, USDC and USD pairs for Spot; Futures scans active USDT/USDC USD-M perpetuals. USD coin-margined contracts are not implemented.
- Spot produces BUY and bearish SELL/exit alerts (Spot SELL is not short selling). Futures produces separate LONG and SHORT opportunities with isolated-margin position-sizing assumptions.
- Candle timeframe selection: 1m, 5m, 15m, 30m, 1h, 2h, 4h. The 1-second option is a live ticker-price refresh, not a native Binance 1-second kline or second-by-second closed-candle signal.
- Spot and Futures have separate enable/disable selections for scoring components. Each selected component contributes points to a normalized 0–100 opportunity score; signal cards show total/component points rather than naming the contributing strategy. Scanner capital and risk inputs feed position sizing.
- Futures fields include current open interest and estimated quote notional, 5-minute open-interest change, funding and next funding time, mark/index price, basis, taker-buy ratio, spread and estimated isolated margin.
- The 1-second ticker refresh updates visible signal prices only. It does not rescan all candles or recompute every pair's strategy score each second. Full-universe scans run asynchronously with bounded concurrency and Binance public API throttling.
- Advanced selectable Futures setups include swing-anchored VWAP retests, opening-range breakout, open-interest expansion with directional price confirmation, and extreme-funding contrarian context, in addition to VWAP reclaim/pullback, breakout/retest, volatility expansion, failed-breakout reversal, EMA continuation, range reversion, liquidity sweep/CHoCH/FVG and Fibonacci confluence.
- Swing-anchored VWAP is a rolling 50-bar swing-extreme proxy, not a proprietary institutional VWAP feed. Opening-range logic uses the first 30 available bars of the UTC day on the selected candle timeframe; it is a mechanical approximation.
- Open-interest confirmation uses the public 5-minute open-interest history endpoint and current candle direction. Funding reversal uses an absolute funding threshold of 0.04%; thresholds are initial heuristics and require pair/timeframe-specific validation.
- The Craig Percoco-inspired model is an independent mechanical interpretation of publicly described concepts: liquidity sweeps, market-structure shifts, displacement, order-block proxies, fair-value gaps/midpoint retests and liquidity inflection levels, with Fibonacci and higher-timeframe confluence. See [his liquidity-sweep/order-block/FVG walkthrough](https://www.youtube.com/watch?v=TFrBZwSBBnY) and [his scalping/1-minute entry walkthrough](https://www.youtube.com/watch?v=xQFxW0_GI_Q). This does not copy proprietary paid indicators or imply reported performance is reproducible.
- No strategy is proven profitable by being included. The scoring is an unvalidated ranking heuristic until tested on Binance pairs with realistic fees, spread, slippage, funding and out-of-sample data. Use the backtest and paper trading before risking capital.
- The leverage selector (1x–50x) affects hypothetical notional/margin sizing only. It does not change Binance isolated/cross settings or submit orders. Liquidation prices are not estimated because maintenance-margin tiers and account state are required.


## Live market microstructure (public WebSocket only)
- A separate bounded microstructure feed subscribes to the 24 highest 24-hour quote-volume symbols visible in the existing public ticker WebSocket for each market. It uses partial top-20 depth snapshots and aggregate trades; Futures additionally subscribes to Binance public force-order liquidation snapshots. No REST polling, API keys, account access, or order placement is used by this feature.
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
- USD-M Futures continues to include funding, open-interest change, mark/index basis and public liquidation context. Historical funding cashflows are now included in the approximate Futures backtest; maintenance-margin tiers and liquidation prices remain unavailable and are not estimated.
- Futures isolated-margin and leverage values remain hypothetical sizing assumptions only. No Binance account settings, private endpoints, or order functions are used.

## Binance REST idle behavior
- Opening the dashboard, switching between Spot/Futures workspaces, and changing the quote filter do **not** request Binance exchange metadata.
- The pair-selection list is loaded only when the user taps **Load active pairs**. This is an explicit public REST metadata request, not a market scan.
- Pressing **Scan ALL active Binance pairs** explicitly starts a scan and may use public REST fallback for missing/stale candles. Live ticker and candle feeds remain public WebSocket connections.
- The cloud monitor remains disabled. Health/status endpoints read local in-process state and do not call Binance.
- Render's default outbound IP ranges are shared by services in the same region. Application-side rate limiting cannot control traffic from other Render customers sharing that egress range.
