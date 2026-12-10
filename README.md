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
- Separate Spot BUY/SELL-exit scoring and isolated-margin-only USDⓈ-M perpetual Futures LONG/SHORT scoring; intraday-only 1m, 5m, 15m, 30m, 1h, 2h and 4h candle choices.
- Selectable/deselectable Spot and Futures playbooks, 0–100 opportunity scores, entry/stop/take-profit levels, volume, spread, 1h/4h/24h changes, Futures funding/open interest/mark-index basis, position sizing and calculators.
- Browser notification permission and qualified-signal notifications while the app is open.
- Legacy cloud alert monitor is separate from the new all-market scanner and is disabled in the current full-market build to avoid scanning a fixed coin list.
- 90/180/365-day backtest runner using the bundled historical script; results table appears after it finishes.
- Backtest downloads and caches public 1-minute OHLCV candles. Large tests may take a long time and require persistent disk.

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

## Backtest assumptions and limitations
The bundled 180-day script is an approximate reconstruction of the v4 rules. It uses next-1-minute-open entries, partial exits, stop-first handling when stop and target are touched in the same 1-minute candle, and configurable fee/slippage assumptions. Public OHLCV does not provide historical bid/ask spread. Historical funding payments, liquidation/maintenance-margin mechanics, exchange outages, and portfolio-level shared-wallet effects are not fully modeled. Do not treat results as validated profitability evidence without independent review and paper-trading validation.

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

- Binance REST requests route through `scanner_engine.get_json`, with a conservative 90-weight/minute per-instance schedule, serialized sends, response-header observation, shared local cache, a 403/418/429 circuit breaker and request audit. This is a per-instance guard only: separate Render services/hosts sharing an outbound IP are not coordinated and require one external shared limiter before multi-service use. The Singapore migration branch disables the legacy per-symbol scan routes and does not issue per-symbol REST klines or OI calls during V2 full-market scans.
- Pair analysis uses a rolling worker queue with at most three in-flight pair tasks. It does not enqueue the entire exchange universe as thousands of futures, and it stops scheduling new pairs when the user cancels or the REST circuit breaker opens.
- The API rejects new scan/backtest starts when another REST-intensive job is already marked active. This is an application-level guard for a single Render web process, not a distributed lock; multiple Render instances would require a shared queue/lock and shared rate-limit state.
- V2 scans and pair discovery are REST-free. The active pair universe is derived from the all-market public ticker WebSocket; market snapshots use WebSocket prices, USD-M Futures all-book tickers from the public route, and Futures mark/funding data from the market route. Spot best-bid/ask is not currently streamed, so Spot spread is unavailable and receives the conservative unknown-spread score penalty.
- Per-pair candles are WebSocket-only: symbols/timeframes without at least 55 fresh cached candles are skipped, rather than falling back to REST klines. Candle streams are capped at 900 per market process; the number of covered symbols depends on selected timeframes. Coverage is a high-volume or user-selected subset, not all exchange pairs. After a cold start, new candle histories require WebSocket warm-up; 1-minute indicators need approximately 55 minutes before becoming eligible. Open-interest history is not fetched; OI-based strategies cannot confirm signals.
- The 180-day backtest and legacy per-symbol scanner endpoints are disabled until historical data can be sourced from bulk archives rather than Binance REST. Do not re-enable them on shared Render egress.
- A 418 ban is an exchange/IP-level restriction. Code changes cannot shorten an existing ban. Do not restart or redeploy to try to clear it; wait for Binance's stated expiry. The REST circuit-breaker expiry is written atomically to `data/binance_rest_circuit.json` (override with `BINANCE_REST_STATE_FILE`) and restored after an ordinary process restart. `BINANCE_REST_BLOCKED_UNTIL_MS` remains an operator-supplied absolute-expiry fallback. Render Free uses an ephemeral filesystem, so this local file is not durable across instance replacement/redeploy; use a persistent disk or external shared store for that stronger guarantee.
- The included Render free deployment is a single-process prototype. Reliable multi-instance operation needs a dedicated worker, durable job state, shared Redis/Postgres coordination, and one global IP-weight budget across all services sharing the same egress IP.

## Full-market intraday scanner (v2)
- Default quote selection is **ALL** available USDT, USDC and USD pairs for Spot; Futures scans active USDT/USDC USD-M perpetuals. USD coin-margined contracts are not implemented.
- Spot produces BUY and bearish SELL/exit alerts (Spot SELL is not short selling). Futures produces separate LONG and SHORT opportunities with isolated-margin position-sizing assumptions.
- Candle timeframe selection: 1m, 5m, 15m, 30m, 1h, 2h, 4h. The 1-second option is a live ticker-price refresh, not a native Binance 1-second kline or second-by-second closed-candle signal.
- Spot and Futures have separate enable/disable selections for scoring components. Each selected component contributes points to a normalized 0–100 opportunity score; signal cards show total/component points rather than naming the contributing strategy. Scanner capital and risk inputs feed position sizing.
- Futures fields include funding and next funding time, mark/index price, basis, taker-buy ratio, spread and estimated isolated margin. Per-symbol open-interest history is intentionally not fetched during full-market scans because it creates two REST calls per pair; OI-based playbooks remain unconfirmed until a compliant bulk or streamed OI source is implemented.
- The 1-second ticker refresh updates visible signal prices only via WebSocket. It does not rescan all candles or recompute every pair's strategy score each second. Full-market scan requests use bulk book/funding snapshots and bounded WebSocket candle coverage; they do not issue per-pair REST klines or per-pair OI calls.
- Advanced selectable Futures setups include swing-anchored VWAP retests, opening-range breakout, open-interest expansion with directional price confirmation, and extreme-funding contrarian context, in addition to VWAP reclaim/pullback, breakout/retest, volatility expansion, failed-breakout reversal, EMA continuation, range reversion, liquidity sweep/CHoCH/FVG and Fibonacci confluence.
- Swing-anchored VWAP is a rolling 50-bar swing-extreme proxy, not a proprietary institutional VWAP feed. Opening-range logic uses the first 30 available bars of the UTC day on the selected candle timeframe; it is a mechanical approximation.
- Open-interest confirmation uses the public 5-minute open-interest history endpoint and current candle direction. Funding reversal uses an absolute funding threshold of 0.04%; thresholds are initial heuristics and require pair/timeframe-specific validation.
- The Craig Percoco-inspired model is an independent mechanical interpretation of publicly described concepts: liquidity sweeps, market-structure shifts, displacement, order-block proxies, fair-value gaps/midpoint retests and liquidity inflection levels, with Fibonacci and higher-timeframe confluence. See [his liquidity-sweep/order-block/FVG walkthrough](https://www.youtube.com/watch?v=TFrBZwSBBnY) and [his scalping/1-minute entry walkthrough](https://www.youtube.com/watch?v=xQFxW0_GI_Q). This does not copy proprietary paid indicators or imply reported performance is reproducible.
- No strategy is proven profitable by being included. The scoring is an unvalidated ranking heuristic until tested on Binance pairs with realistic fees, spread, slippage, funding and out-of-sample data. Use the backtest and paper trading before risking capital.
- The leverage selector (1x–50x) affects hypothetical notional/margin sizing only. It does not change Binance isolated/cross settings or submit orders. Liquidation prices are not estimated because maintenance-margin tiers and account state are required.
