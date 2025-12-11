import argparse
import json
import os
import time
from typing import Dict, List, Optional, Set, Union

import requests

from trade_cache import (
    DB_PATH as TRADE_CACHE_DB,
    load_recent_trades,
    newest_cached_timestamp,
    purge_old_trades,
    save_trades_to_cache,
)

TRADES_URL = "https://data-api.polymarket.com/trades"
DEFAULT_PAGE_LIMIT = 500
REMOTE_TRADES_URL = os.environ.get("REMOTE_TRADES_URL", "http://207.154.196.166:5001/trades")
REMOTE_TRADES_TOKEN = os.environ.get("REMOTE_TRADES_TOKEN")


def _fetch_api_page(offset: int, limit: int) -> List[Dict]:
    params = {"limit": limit, "offset": offset}
    resp = requests.get(TRADES_URL, params=params, timeout=15)
    resp.raise_for_status()
    trades = resp.json()
    return trades if isinstance(trades, list) else []


def _fetch_remote_trades(hours: int, page_size: int = 5000, max_pages: int = 500) -> Optional[List[Dict]]:
    """
    If REMOTE_TRADES_URL is set, fetch trades JSON from a remote collector.
    Accepts either a plain list or {"trades": [...]} payloads.
    """
    if not REMOTE_TRADES_URL:
        return None
    headers = {}
    if REMOTE_TRADES_TOKEN:
        headers["Authorization"] = f"Bearer {REMOTE_TRADES_TOKEN}"
    try:
        all_trades: List[Dict] = []
        page = 0
        while page < max_pages:
            params = {"hours": hours, "limit": page_size, "offset": page * page_size}
            resp = requests.get(REMOTE_TRADES_URL, params=params, headers=headers, timeout=30)
            resp.raise_for_status()
            data: Union[List, Dict] = resp.json()
            if isinstance(data, dict):
                trades = data.get("trades")
                batch = trades if isinstance(trades, list) else []
            elif isinstance(data, list):
                batch = data
            else:
                batch = []

            if not batch:
                break

            all_trades.extend(batch)
            if len(batch) < page_size:
                break
            page += 1

        if all_trades:
            return all_trades
        print("[remote] No trades returned; falling back to local cache.")
    except Exception as exc:
        print(f"[remote] Failed to fetch trades: {exc}")
    return None


def fetch_trades_last_24h(
    hours: int = 24,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    use_cache: bool = True,
    retention_hours: int = 24,
) -> List[Dict]:
    """
    Fetch trades for the last `hours` hours.

    - Tries remote collector (if REMOTE_TRADES_URL is set), then local cache.
    - Falls back to the API if cache is empty, then seeds the cache.

    Pages through results in newest → oldest order and stops as soon
    as it reaches trades older than the requested window.
    """

    if use_cache:
        remote_trades = _fetch_remote_trades(hours)
        if remote_trades:
            print(f"Loaded {len(remote_trades)} trades from remote (last {hours}h).")
            return remote_trades

        cached = load_recent_trades(hours=hours, db_path=TRADE_CACHE_DB)
        if cached:
            print(f"Loaded {len(cached)} trades from cache (last {hours}h).")
            return cached

    now = int(time.time())
    start_ts = now - hours * 3600

    all_trades: List[Dict] = []
    offset = 0

    while True:
        print(f"[api] Fetching trades: offset={offset}, limit={page_limit}")
        trades = _fetch_api_page(offset=offset, limit=page_limit)
        if not trades:
            print("No more trades returned from API, stopping.")
            break

        stop_pagination = False

        for t in trades:
            ts = t.get("timestamp")
            if ts is None:
                continue

            if ts >= start_ts:
                all_trades.append(t)
            else:
                # Since list is sorted newest → oldest,
                # once we hit an older trade we can stop completely.
                stop_pagination = True
                break

        if stop_pagination:
            print("Reached trades older than time window, stopping.")
            break

        offset += page_limit

    if all_trades:
        inserted = save_trades_to_cache(
            all_trades,
            db_path=TRADE_CACHE_DB,
            retention_hours=max(hours, retention_hours),
        )
        print(f"Seeded cache with {inserted} trades.")

    print(f"Fetched {len(all_trades)} trades from last {hours} hours.")
    return all_trades


def collect_latest_trades_once(
    *,
    retention_hours: int = 24,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    max_pages: int = 10,
) -> int:
    """
    Pull a handful of newest pages and push them into the cache.
    Stops early when it reaches trades older than the retention window.
    Returns the number of newly inserted trades.
    """
    oldest_allowed = int(time.time()) - retention_hours * 3600
    newest_known: Optional[int] = newest_cached_timestamp(db_path=TRADE_CACHE_DB)

    offset = 0
    pages = 0
    inserted_total = 0

    while pages < max_pages:
        trades = _fetch_api_page(offset=offset, limit=page_limit)
        if not trades:
            break

        keep: List[Dict] = []
        reached_old = False
        for t in trades:
            ts = int(t.get("timestamp") or 0)
            if ts < oldest_allowed:
                reached_old = True
                continue
            if newest_known and ts <= newest_known:
                # Already have this (or older) batch; no need to go deeper.
                reached_old = True
            keep.append(t)

        if keep:
            inserted = save_trades_to_cache(
                keep,
                db_path=TRADE_CACHE_DB,
                retention_hours=retention_hours,
            )
            inserted_total += inserted

        if reached_old or len(trades) < page_limit:
            break

        offset += page_limit
        pages += 1

    return inserted_total


def collector_loop(
    *,
    poll_interval_sec: int = 5,
    retention_hours: int = 24,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    max_pages: int = 10,
) -> None:
    """
    Long-running loop: fetch newest trades, save to cache, prune old ones.
    Designed to be run under cron/systemd/supervisor to avoid offset limits.
    """
    print(
        f"Starting collector loop: poll={poll_interval_sec}s, "
        f"retention={retention_hours}h, page_limit={page_limit}, max_pages={max_pages}"
    )
    while True:
        try:
            inserted = collect_latest_trades_once(
                retention_hours=retention_hours,
                page_limit=page_limit,
                max_pages=max_pages,
            )
            removed = purge_old_trades(hours=retention_hours, db_path=TRADE_CACHE_DB)
            print(
                f"[collector] added {inserted} new trades, "
                f"removed {removed} old trades from cache."
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            print(f"[collector] error: {exc}")

        time.sleep(max(1, poll_interval_sec))


def extract_unique_wallets(trades: List[Dict]) -> Set[str]:
    """
    Extract unique wallet addresses (proxyWallet) from trade list.
    """
    wallets: Set[str] = set()
    for t in trades:
        wallet = t.get("proxyWallet")
        if wallet:
            wallets.add(wallet.lower())
    return wallets


def main():
    parser = argparse.ArgumentParser(description="Fetch Polymarket trades.")
    parser.add_argument("--collect-loop", action="store_true", help="Run continuous collector loop.")
    parser.add_argument("--purge-only", action="store_true", help="Delete trades older than 24h from cache and exit.")
    parser.add_argument("--poll-interval", type=int, default=5, help="Seconds between polls for --collect-loop.")
    parser.add_argument("--retention-hours", type=int, default=24, help="Hours of trades to keep in the cache.")
    parser.add_argument("--page-limit", type=int, default=DEFAULT_PAGE_LIMIT, help="API page size.")
    parser.add_argument("--max-pages", type=int, default=10, help="How many pages to pull per collector iteration.")
    args = parser.parse_args()

    if args.collect_loop:
        collector_loop(
            poll_interval_sec=args.poll_interval,
            retention_hours=args.retention_hours,
            page_limit=args.page_limit,
            max_pages=args.max_pages,
        )
        return

    if args.purge_only:
        removed = purge_old_trades(hours=args.retention_hours, db_path=TRADE_CACHE_DB)
        print(f"Removed {removed} trades older than {args.retention_hours}h from cache.")
        return

    # 1. Fetch trades for the last 24 hours (prefer cache)
    trades_24h = fetch_trades_last_24h(
        hours=24,
        page_limit=args.page_limit,
        retention_hours=args.retention_hours,
    )

    # 2. Extract unique wallets
    wallets = extract_unique_wallets(trades_24h)

    print(f"\nUnique wallets that traded in last 24h: {len(wallets)}")
    # Print first 20 as a preview
    for i, w in enumerate(sorted(wallets)):
        if i >= 20:
            print("... (truncated)")
            break
        print(w)

    # 3. (Optional) Save raw trades & wallet list to disk
    with open("trades_last24h.json", "w", encoding="utf-8") as f:
        json.dump(trades_24h, f, ensure_ascii=False, indent=2)

    with open("wallets_last24h.txt", "w", encoding="utf-8") as f:
        for w in sorted(wallets):
            f.write(w + "\n")

    print("\nSaved:")
    print(" - trades_last24h.json")
    print(" - wallets_last24h.txt")


if __name__ == "__main__":
    main()
