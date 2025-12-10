# Polymarket Wallet Analyzer

This is a small local web app that analyzes Polymarket wallets.

It can:

* Fetch all trades from the last 24 hours
* Compute wallet metrics:

  * PnL: 1D, 3D, 7D, 30D, all-time
  * Average buy size per trade
  * Average time between trades
  * Average number of trades per day (based on recent history)
  * Volume / distinct markets / profitable markets counts for the last 7–30 days
* Apply advanced filters (interval thresholds, volume minimums, PnL-to-volume ratio, etc.) that persist to `filter_settings.json`
* Show everything in a simple dashboard and export CSV.

---

## 1. Requirements

* Python **3.9+** installed

  * On Mac/Linux: usually `python3` in terminal
  * On Windows: `python` (from Microsoft Store or python.org)

No other dependencies are required; they will be installed via `pip`.

---

## 2. How to run (Mac / Linux)

1. Unzip the folder, open **Terminal** and go into the project folder:

   ```bash
   cd /path/to/polymarket-wallet-analyzer
   ```

2. Create a virtual environment:

   ```bash
   python3 -m venv venv
   ```

3. Activate it:

   ```bash
   source venv/bin/activate
   ```

4. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

5. Start the app:

   ```bash
   python app.py
   ```

6. Open a browser and go to:

   ```
   http://127.0.0.1:5000
   ```

---

## 3. How to run (Windows)

1. Unzip the folder, open **Command Prompt** or **PowerShell** and go into the project folder:

   ```bat
   cd C:\path\to\polymarket-wallet-analyzer
   ```

2. Create a virtual environment:

   ```bat
   python -m venv venv
   ```

3. Activate it:

   ```bat
   venv\Scripts\activate
   ```

4. Install dependencies:

   ```bat
   pip install -r requirements.txt
   ```

5. Start the app:

   ```bat
   python app.py
   ```

6. Open a browser and go to:

   ```
   http://127.0.0.1:5000
   ```

---

## 4. Using the dashboard

On the main page you will see:

* A table with all wallets and metrics
* Buttons at the top:

1. **Fetch trades (24h)**

   * Downloads all Polymarket trades for the last 24 hours
   * Updates local JSON + wallet list

2. **Analyze trades**

   * Computes trade statistics per wallet:

     * trades in 24h
     * average time between trades
     * average buy size per trade, etc.

3. **Analyze PnL**

   * Computes PnL (1D / 3D / 7D / 30D / all-time) for each wallet
   * Shows a progress bar while running

4. **Export CSV**

   * Downloads a CSV file with all combined metrics for further analysis

5. **Settings**

   * Opens a dedicated page where you can enable/disable advanced filters (minimum average trade interval, minimum 30d volume, PnL-to-volume ratio threshold, etc.).
   * Values are saved to `filter_settings.json` so your preferences persist across restarts.

### Filters

* **Search bar** – filter by wallet address directly from the dashboard.
* **Advanced filters** – open the **Settings** page to toggle individual rules:

  * Minimum average time between trades (sec)
  * Maximum average trades per day (30d)
  * Minimum average buy size (USDC)
  * Minimum active days (7d / 30d)
  * Minimum total volume traded (30d)
  * Minimum number of distinct markets traded (30d)
  * Minimum PnL-to-volume ratio (30d)
  * Minimum number of profitable markets (30d)

Only enabled filters are applied when rendering the table.

### Speeding up PnL analysis

PnL calculations now run across multiple threads. By default, four wallets are processed in parallel. To tune this, set the `PNL_WORKER_THREADS` environment variable before launching the app, e.g.:

```bash
PNL_WORKER_THREADS=8 python app.py
```

Increase cautiously so you don’t overwhelm the Polymarket API; reduce it if you hit rate limits.

---

## 6. Continuous trade collector (avoids API offset limits)

The Polymarket trades endpoint caps `offset` at 10,000. To keep the last 24h of trades without ever paging that deep, run the collector loop so it grabs fresh trades every few seconds and stores them in a local SQLite cache (`trades_cache.sqlite`).

Start the collector (example: poll every 5s, keep 24h):

```bash
python fetch_trades.py --collect-loop --poll-interval 5 --retention-hours 24 --page-limit 500 --max-pages 10
```

The collector already prunes old rows on each iteration. If you prefer a dedicated cleanup job, you can schedule (e.g., cron) a purge to delete anything older than 24h:

```bash
python fetch_trades.py --purge-only --retention-hours 24
```

When you click **Fetch trades (24h)** in the dashboard (or run `python fetch_trades.py` manually), it will read from the local cache first and only fall back to the API if the cache is empty.

### Remote collector (DigitalOcean or other)

If you run the collector on a remote box and want your local app to use its cache:

1. On the remote host, keep the collector running as above.
2. Start a tiny API that serves cached trades:

   ```bash
   source venv/bin/activate
   python trade_api_server.py  # listens on 0.0.0.0:5001 by default
   ```

   It exposes `GET /trades?hours=24` (JSON list) and `GET /health`.

3. On your local machine, point the app to that endpoint:

   ```bash
   export REMOTE_TRADES_URL="http://<droplet-ip>:5001/trades"
   # optional: REMOTE_TRADES_TOKEN can be set if you add auth in front of it
   python app.py
   ```

With `REMOTE_TRADES_URL` set, **Fetch trades (24h)** will pull from the remote collector first, then fall back to the local cache/API if unreachable.

---

## 5. Stopping the app

Just press `Ctrl + C` in the terminal where the app is running.

To exit the virtual environment:

* Mac/Linux: `deactivate`
* Windows: `deactivate`

If anything goes wrong, send me the error message from the terminal and I’ll help.
