# Binance Read-only Scanner — iPhone PWA + Desktop

A responsive Progressive Web App backed by FastAPI. It is designed to be opened on iPhone Safari, installed with **Share → Add to Home Screen**, and used from a desktop browser. The same project can run locally on a computer or be deployed to a cloud host.

## Safety / access model
- Uses public Binance market-data endpoints only.
- Does not ask for Binance API keys, account credentials, or trading permissions.
- No order, transfer, account, leverage-setting, or margin-setting endpoints are implemented.
- Spot is long-only; USDT-M Futures analysis supports long and short.
- Position sizes are hypothetical estimates from manually entered capital/risk inputs.
- Scores are confluence scores, not probabilities or guarantees.

## Features in this build
- Mobile-first PWA shell and desktop-responsive dashboard.
- Live scans for BTCUSDT, ETHUSDT, SOLUSDT (editable watchlist; max 15 pairs per manual scan).
- Spot and USDT-M Futures modes; intraday and scalping playbooks.
- Score cards, entry/stop/target reference levels, Binance chart links.
- Browser notification permission and qualified-signal notifications while the app is open.
- Cloud-side background monitor checks the default BTC/ETH/SOL watchlist in both modes every minute and keeps a small alert inbox. This continues while the cloud service is running, even if the phone is closed. **This starter build does not yet implement Web Push delivery to a closed iPhone app**; phone notifications require the installed app to be open/active. A later release can add VAPID/Web Push.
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

## Backtest assumptions and limitations
The bundled 180-day script is an approximate reconstruction of the v4 rules. It uses next-1-minute-open entries, partial exits, stop-first handling when stop and target are touched in the same 1-minute candle, and configurable fee/slippage assumptions. Public OHLCV does not provide historical bid/ask spread. Historical funding payments, liquidation/maintenance-margin mechanics, exchange outages, and portfolio-level shared-wallet effects are not fully modeled. Do not treat results as validated profitability evidence without independent review and paper-trading validation.

## Important operational notes
- This package has been syntax-checked locally, but live Binance connectivity and a completed 180-day backtest have not been verified in this environment.
- A 180-day 1-minute backtest over 6 market/pair datasets can require substantial time, bandwidth, and disk. Run one backtest at a time.
- Cloud monitor defaults to BTCUSDT, ETHUSDT, SOLUSDT in Spot and Futures every 60 seconds. Manual scan watchlist is configurable.
- Browser alerts are not a substitute for exchange risk controls. This app does not execute or manage trades.

## True iPhone push alerts (optional cloud setup)
This build includes Web Push subscription and delivery support. To enable notifications while the installed iPhone app is closed:
1. Generate VAPID keys locally: `python generate_vapid.py` (requires the project dependencies). Keep the private key secret.
2. Set these cloud environment variables: `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY`, and `VAPID_SUBJECT` (a mailto address or your HTTPS domain).
3. Redeploy, open the HTTPS app URL in Safari on iPhone, add it to Home Screen, open the installed app, and tap **Settings → Enable push notifications**.
4. The cloud monitor sends Web Push when a new qualified default-watchlist signal appears. Delivery depends on iOS notification settings and network availability.

Without VAPID configuration, the in-app alert inbox and foreground notifications still work, but closed-app push delivery is unavailable.


## Dynamic all-market refresh (v1.1)
- Active Spot symbol discovery by USDT, USDC, or USD quote asset; active USDT-M perpetual Futures discovery by USDT.
- Background all-market scan endpoint with live progress and conservative three-worker concurrency. Manual scans support up to 100 pairs; use Scan All Markets for the full universe.
- Futures signals include funding rate and current open interest; signals include 1-hour and 4-hour candle changes alongside 24-hour ticker change.
- Watchlist refresh interval is selectable from 15, 30, 60 seconds, or 5 minutes. This controls how often the app requests a scan; it does not create native 1-second Binance candles. Standard Binance kline intervals remain 1m and higher in this scanner.
- Full-market scans take time and are subject to Binance public API rate limits. Do not run all-market scans on a one-second cadence.
- Leverage choices from 1x to 50x are sizing assumptions only. The app remains read-only and never places orders or changes account leverage.
