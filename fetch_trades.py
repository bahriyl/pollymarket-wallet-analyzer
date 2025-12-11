import argparse
import json
import os
import time
from typing import Dict, List, Optional, Set, Union

import requests

from trade_cache import (
    DB_PATH as TRADE_CACHE_DB,
    count_recent_trades,
    load_recent_trades_page,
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
    """
    Internal helper for the collector: pull a page directly from Polymarket.
    """
    params = {"limit": limit, "offset": offset}
    resp = requests.get(TRADES_URL, params=params, timeout=15)
    resp.raise_for_status()
    trades = resp.json()
    return trades if isinstance(trades, list) else []


def _remote_trades_count(hours: int) -> Optional[int]:
    if not REMOTE_TRADES_URL:
        return None
    headers = {}
    if REMOTE_TRADES_TOKEN:
        headers["Authorization"] = f"Bearer {REMOTE_TRADES_TOKEN}"
    # try /trades/count or <base>/count
    if REMOTE_TRADES_URL.rstrip("/").endswith("/trades"):
        count_url = REMOTE_TRADES_URL.rstrip("/") + "/count"
    else:
        count_url = REMOTE_TRADES_URL.rstrip("/") + "/count"
    try:
        resp = requests.get(count_url, params={"hours": hours}, headers=headers, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, dict) and "count" in data:
            return int(data["count"])
    except Exception as exc:
        print(f"[remote] Failed to fetch count: {exc}")
    return None


def _fetch_remote_trades(
    hours: int,
    page_size: int = 5000,
    max_pages: int = 500,
    progress_cb=None,
) -> Optional[List[Dict]]:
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
        total_count = _remote_trades_count(hours)
        done = 0
        if progress_cb and total_count:
            progress_cb(done, total_count)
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

            batch_len = len(batch)
            if not batch_len:
                break

            all_trades.extend(batch)
            done += batch_len
            if progress_cb:
                progress_cb(done, total_count or done)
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
    progress_cb=None,
) -> List[Dict]:
    """
    Fetch trades for the last `hours` hours.

    - Tries remote collector (if REMOTE_TRADES_URL is set), then local cache.
    - If nothing is available, returns an empty list (no Polymarket API fallback here).

    Pages through results in newest → oldest order and stops as soon
    as it reaches trades older than the requested window.
    """

    if use_cache:
        remote_trades = _fetch_remote_trades(hours, page_size=page_limit, progress_cb=progress_cb)
        if remote_trades:
            print(f"Loaded {len(remote_trades)} trades from remote (last {hours}h).")
            return remote_trades

        total_local = count_recent_trades(hours=hours, db_path=TRADE_CACHE_DB)
        if total_local > 0:
            all_trades: List[Dict] = []
            offset = 0
            if progress_cb:
                progress_cb(0, total_local)
            while offset < total_local:
                page = load_recent_trades_page(
                    hours=hours,
                    limit=page_limit,
                    offset=offset,
                    db_path=TRADE_CACHE_DB,
                )
                if not page:
                    break
                all_trades.extend(page)
                offset += len(page)
                if progress_cb:
                    progress_cb(len(all_trades), total_local)
                if len(page) < page_limit:
                    break
            print(f"Loaded {len(all_trades)} trades from cache (last {hours}h).")
            return all_trades

    print("No trades available from remote or local cache.")
    return []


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
