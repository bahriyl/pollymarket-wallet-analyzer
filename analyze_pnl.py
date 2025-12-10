#!/usr/bin/env python3
"""
analyze_pnl.py

For each wallet that traded in the last 24h (wallets_last24h.txt):

- Fetches open positions from /positions
- Fetches closed positions from /closed-positions
- Computes:
    * open_cash_pnl_usd   – sum of cashPnl on open positions (approx. open PnL)
    * closed_realized_pnl_usd – sum of realizedPnl on closed positions (realized PnL)
    * total_pnl_all_time_usd  – open_cash_pnl + closed_realized_pnl
    * realized_pnl_1d/3d/7d/30d_usd – realized PnL on markets closed in last X days

Outputs: wallet_pnl_stats.csv
"""

import csv
import time
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Any, Optional

import requests

DATA_API_BASE = "https://data-api.polymarket.com"
USER_PNL_API_BASE = "https://user-pnl-api.polymarket.com/user-pnl"
USER_AGENT = "polymarket-wallet-analyzer/0.1"
REQUEST_TIMEOUT = 15
RATE_LIMIT_SLEEP = 0.12  # respect 100 req / 10s User PnL API limit
COMMON_HEADERS = {"User-Agent": USER_AGENT}

WALLETS_FILE = "wallets_last24h.txt"
OUTPUT_CSV = "wallet_pnl_stats.csv"

# Safety limits for pagination (to avoid infinite loops)
MAX_POSITION_PAGES = 20          # positions: 20 * 500 = 10,000 records
MAX_CLOSED_POSITION_PAGES = 200  # closed-positions: 200 * 50 = 10,000 records

# Time windows in days for realized PnL
WINDOWS_DAYS = [1, 3, 7, 30]


def _to_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _session_get(session: requests.Session, path: str, params: Dict[str, Any]):
    """
    Common GET wrapper with basic headers and timeout.
    """
    url = f"{DATA_API_BASE}/{path}"
    resp = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def fetch_pnl_timeseries(wallet: str, session: requests.Session) -> List[Dict[str, Any]]:
    """
    Fetch PnL time series from user-pnl-api.
    Returns list of {t, p} sorted by timestamp asc.
    """
    params = {
        "user_address": wallet,
        "interval": "1m",
        "fidelity": "1d",
    }
    try:
        resp = session.get(USER_PNL_API_BASE, params=params, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
    except Exception as e:
        print(f"  [WARN] user-pnl-api request failed for {wallet}: {e}")
        return []

    data = resp.json()
    if not isinstance(data, list):
        print(f"  [WARN] Unexpected user-pnl-api format for {wallet}: {data}")
        return []

    # ensure sorted
    parsed = []
    for item in data:
        if not isinstance(item, dict):
            continue
        ts = item.get("t")
        pnl_val = item.get("p")
        try:
            ts_int = int(ts)
            pnl_float = float(pnl_val)
        except (TypeError, ValueError):
            continue
        parsed.append({"t": ts_int, "p": pnl_float})

    parsed.sort(key=lambda x: x["t"])
    return parsed


def _pnl_windows_from_series(series: List[Dict[str, Any]], now_ts: int) -> Dict[int, float]:
    """
    Compute window PnL deltas (1/3/7/30d) from a cumulative PnL series.
    Uses linear interpolation at exact (last_ts - N*86400) cutoffs.
    """
    if not series:
        return {}

    last_ts = series[-1]["t"]
    last_pnl = series[-1]["p"]

    timestamps = [p["t"] for p in series]
    pnls = [p["p"] for p in series]

    def interp_value(target_ts: int) -> float:
        # linear interpolation between surrounding points; clamp to ends
        import bisect

        idx = bisect.bisect_left(timestamps, target_ts)
        if idx == 0:
            return pnls[0]
        if idx == len(timestamps):
            return pnls[-1]

        t0, p0 = timestamps[idx - 1], pnls[idx - 1]
        t1, p1 = timestamps[idx], pnls[idx]
        if t1 == t0:
            return p0
        ratio = (target_ts - t0) / (t1 - t0)
        return p0 + ratio * (p1 - p0)

    windows: Dict[int, float] = {}
    for days in WINDOWS_DAYS:
        cutoff_ts = last_ts - days * 86400
        base_val = interp_value(cutoff_ts)
        windows[days] = last_pnl - base_val
    return windows


def get_position_volume_usd(pos: Dict[str, Any]) -> float:
    """
    Try to extract USD volume for a closed position.
    Adjust keys here if Polymarket uses different field names.
    """
    for key in ("usdVolume", "collateralVolume", "volume"):
        val = pos.get(key)
        if val is not None:
            try:
                return float(val)
            except (TypeError, ValueError):
                continue
    return 0.0


def get_position_market_id(pos: Dict[str, Any]) -> str | None:
    """
    Try to extract a market identifier or slug for a closed position.
    """
    # direct fields
    for key in ("marketSlug", "marketId", "market_id", "slug"):
        val = pos.get(key)
        if isinstance(val, str) and val:
            return val

    # nested market object
    market = pos.get("market")
    if isinstance(market, dict):
        for key in ("slug", "id"):
            val = market.get(key)
            if isinstance(val, str) and val:
                return val

    return None


def fetch_all_open_positions(wallet: str, session: requests.Session) -> List[Dict[str, Any]]:
    """
    Fetch all current positions for a given wallet using /positions
    (paginated).
    """
    positions: List[Dict[str, Any]] = []
    limit = 500  # max allowed
    offset = 0
    pages = 0

    while True:
        params = {
            "user": wallet,
            "limit": limit,
            "offset": offset,
        }
        try:
            batch = _session_get(session, "positions", params)
        except Exception as e:
            print(f"  [ERROR] /positions request failed for {wallet} (offset={offset}): {e}")
            break

        if not isinstance(batch, list):
            print(f"  [WARN] Unexpected /positions response format for {wallet}: {batch}")
            break

        positions.extend(batch)

        if len(batch) < limit:
            # Last page
            break

        pages += 1
        if pages >= MAX_POSITION_PAGES:
            print(f"  [WARN] Reached MAX_POSITION_PAGES for {wallet}, stopping positions pagination.")
            break

        offset += limit
        time.sleep(RATE_LIMIT_SLEEP)  # gentle rate limit

    return positions


def fetch_all_closed_positions(wallet: str, session: requests.Session) -> List[Dict[str, Any]]:
    """
    Fetch all closed positions for a given wallet using /closed-positions
    (paginated, limit <= 50).
    """
    closed: List[Dict[str, Any]] = []
    limit = 50  # max allowed for this endpoint
    offset = 0
    pages = 0

    while True:
        params = {
            "user": wallet,
            "limit": limit,
            "offset": offset,
        }
        try:
            batch = _session_get(session, "closed-positions", params)
        except Exception as e:
            print(f"  [ERROR] /closed-positions request failed for {wallet} (offset={offset}): {e}")
            break

        if not isinstance(batch, list):
            print(f"  [WARN] Unexpected /closed-positions response format for {wallet}: {batch}")
            break

        closed.extend(batch)

        if len(batch) < limit:
            # Last page
            break

        pages += 1
        if pages >= MAX_CLOSED_POSITION_PAGES:
            print(f"  [WARN] Reached MAX_CLOSED_POSITION_PAGES for {wallet}, stopping closed-positions pagination.")
            break

        offset += limit
        time.sleep(RATE_LIMIT_SLEEP)  # gentle rate limit

    return closed


def fetch_user_value(wallet: str, session: requests.Session) -> Optional[float]:
    """
    Fetch aggregated current value of open positions using /value.
    Returns None if the call fails or payload is unexpected.
    """
    try:
        data = _session_get(session, "value", {"user": wallet})
        time.sleep(RATE_LIMIT_SLEEP)
    except Exception as e:
        print(f"  [WARN] /value request failed for {wallet}: {e}")
        return None

    if isinstance(data, list) and data:
        entry = data[0]
        if isinstance(entry, dict):
            val = entry.get("value")
            try:
                return float(val)
            except (TypeError, ValueError):
                return None
    return None


def compute_pnl_for_wallet(wallet: str, now_ts: int) -> Dict[str, Any]:
    """
    Compute PnL + extended metrics for a single wallet.
    - Open positions: sum of cashPnl (USD)
    - Closed positions: realizedPnl (USD) + various window metrics

    New metrics:
      * active_days_7d / active_days_30d
      * avg_trades_per_day_30d (approx from closed positions)
      * total_volume_30d_usd
      * distinct_markets_30d
      * profitable_markets_7d / 30d
      * pnl_30d_to_volume_ratio (realized_pnl_30d / total_volume_30d)
    """
    print(f"Processing wallet: {wallet}")

    with requests.Session() as session:
        session.headers.update(COMMON_HEADERS)

        pnl_series = fetch_pnl_timeseries(wallet, session)
        open_positions = fetch_all_open_positions(wallet, session)
        closed_positions = fetch_all_closed_positions(wallet, session)
        aggregated_value = fetch_user_value(wallet, session)

    # ---------- Open PnL ----------
    open_cash_pnl_positions = 0.0
    open_cost_basis = 0.0
    open_current_value_positions = 0.0
    open_realized_from_open_positions = 0.0
    for pos in open_positions:
        initial = _to_float(pos.get("initialValue"))
        current = _to_float(pos.get("currentValue"))
        open_cost_basis += initial
        open_current_value_positions += current

        open_realized_from_open_positions += _to_float(pos.get("realizedPnl"))

        if "cashPnl" in pos:
            open_cash_pnl_positions += _to_float(pos.get("cashPnl"))
        else:
            open_cash_pnl_positions += current - initial

    # Prefer aggregated /value result for current value if available
    if aggregated_value is not None:
        open_positions_value = aggregated_value
        open_cash_pnl = aggregated_value - open_cost_basis
    else:
        open_positions_value = open_current_value_positions
        open_cash_pnl = open_cash_pnl_positions

    # ---------- Closed PnL & windows (Data API fallback) ----------
    # prepare cutoffs for 1/3/7/30 days
    cutoff_by_days = {
        days: now_ts - days * 86400
        for days in WINDOWS_DAYS
    }
    realized_windows: Dict[int, float] = {d: 0.0 for d in WINDOWS_DAYS}

    closed_realized_pnl = 0.0

    # extra metric helpers
    cutoff_7d = cutoff_by_days[7]
    cutoff_30d = cutoff_by_days[30]

    active_days_7d_set = set()
    active_days_30d_set = set()
    total_volume_30d = 0.0
    markets_30d_set = set()
    profitable_markets_7d_set = set()
    profitable_markets_30d_set = set()
    closed_30d_count = 0

    for pos in closed_positions:
        # timestamp
        ts_raw = pos.get("timestamp")
        try:
            ts_int = int(ts_raw) if ts_raw is not None else None
        except (TypeError, ValueError):
            ts_int = None

        # realized pnl
        try:
            rp = float(pos.get("realizedPnl", 0.0))
        except (TypeError, ValueError):
            rp = 0.0

        closed_realized_pnl += rp

        if ts_int is not None:
            # accumulate per-window realized pnl
            for days, cutoff_ts in cutoff_by_days.items():
                if ts_int >= cutoff_ts:
                    realized_windows[days] += rp

            # daily activity for 7d / 30d
            date_str = datetime.utcfromtimestamp(ts_int).strftime("%Y-%m-%d")
            if ts_int >= cutoff_7d:
                active_days_7d_set.add(date_str)
            if ts_int >= cutoff_30d:
                active_days_30d_set.add(date_str)
                closed_30d_count += 1

            # volume & markets in 30d
            if ts_int >= cutoff_30d:
                vol = get_position_volume_usd(pos)
                total_volume_30d += vol

                market_id = get_position_market_id(pos)
                if market_id:
                    markets_30d_set.add(market_id)
                    if rp > 0:
                        profitable_markets_30d_set.add(market_id)

            # profitable markets in 7d
            if ts_int >= cutoff_7d and rp > 0:
                market_id = get_position_market_id(pos)
                if market_id:
                    profitable_markets_7d_set.add(market_id)

    closed_realized_with_open = closed_realized_pnl + open_realized_from_open_positions

    # ---------- Prefer User PnL API for totals/windows ----------
    pnl_source = "data-api-positions"
    if pnl_series:
        pnl_source = "user-pnl-api"
        series_total_pnl = pnl_series[-1]["p"]
        series_windows = _pnl_windows_from_series(pnl_series, now_ts)

        realized_windows.update(series_windows)
        open_cash_pnl = series_total_pnl - closed_realized_with_open
        # align derived open value with cost basis for consistency
        open_positions_value = open_cost_basis + open_cash_pnl
        total_pnl_all_time = series_total_pnl
    else:
        total_pnl_all_time = open_cash_pnl + closed_realized_with_open

    # convert windows dict to named fields
    realized_pnl_named = {
        f"realized_pnl_{days}d_usd": round(val, 4)
        for days, val in realized_windows.items()
    }

    # active days
    active_days_7d = len(active_days_7d_set)
    active_days_30d = len(active_days_30d_set)

    # avg "trades" per day over 30d (approx from closed positions)
    # you can also divide by active_days_30d instead of 30 to change semantics
    avg_trades_per_day_30d = closed_30d_count / 30.0 if closed_30d_count > 0 else 0.0

    distinct_markets_30d = len(markets_30d_set)
    profitable_markets_7d = len(profitable_markets_7d_set)
    profitable_markets_30d = len(profitable_markets_30d_set)

    realized_pnl_30d = realized_windows.get(30, 0.0)
    if total_volume_30d > 0:
        pnl_30d_to_volume_ratio = realized_pnl_30d / total_volume_30d
    else:
        pnl_30d_to_volume_ratio = 0.0

    return {
        "wallet": wallet,
        "open_positions_count": len(open_positions),
        "closed_positions_count": len(closed_positions),
        "open_positions_cost_basis_usd": round(open_cost_basis, 4),
        "open_positions_value_usd": round(open_positions_value, 4),
        "open_cash_pnl_usd": round(open_cash_pnl, 4),
        "closed_realized_pnl_usd": round(closed_realized_pnl, 4),
        "realized_pnl_open_positions_usd": round(open_realized_from_open_positions, 4),
        "closed_realized_incl_open_usd": round(closed_realized_with_open, 4),
        "total_pnl_all_time_usd": round(total_pnl_all_time, 4),
        "pnl_source": pnl_source,

        # time-window pnl
        **realized_pnl_named,

        # activity metrics
        "active_days_7d": active_days_7d,
        "active_days_30d": active_days_30d,
        "avg_trades_per_day_30d": round(avg_trades_per_day_30d, 4),

        # volume / markets / profitability
        "total_volume_30d_usd": round(total_volume_30d, 4),
        "distinct_markets_30d": distinct_markets_30d,
        "profitable_markets_7d": profitable_markets_7d,
        "profitable_markets_30d": profitable_markets_30d,
        "pnl_30d_to_volume_ratio": round(pnl_30d_to_volume_ratio, 6),
    }


def load_wallets(path: str) -> List[str]:
    """
    Read wallets from wallets_last24h.txt (one per line).
    """
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"{path} not found. Run fetch_trades.py first.")

    wallets: List[str] = []
    with p.open("r") as f:
        for line in f:
            addr = line.strip()
            if addr:
                wallets.append(addr)
    return wallets


def main():
    print("Loading wallets from wallets_last24h.txt ...")
    wallets = load_wallets(WALLETS_FILE)
    print(f"Found {len(wallets)} wallets.")

    now_ts = int(time.time())
    now_human = datetime.utcfromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"Using current time: {now_human} (unix={now_ts})")

    results: List[Dict[str, Any]] = []

    for idx, wallet in enumerate(wallets, start=1):
        print(f"[{idx}/{len(wallets)}]")
        wallet_metrics = compute_pnl_for_wallet(wallet, now_ts)
        results.append(wallet_metrics)
        # small delay to be polite to the API
        time.sleep(0.1)

    if not results:
        print("No results to write, exiting.")
        return

    fieldnames = list(results[0].keys())

    with open(OUTPUT_CSV, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"\nSaved wallet PnL stats to {OUTPUT_CSV}")
    print("Sample row:")
    print(results[0])


if __name__ == "__main__":
    main()
