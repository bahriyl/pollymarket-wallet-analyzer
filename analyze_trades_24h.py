import json
from collections import defaultdict
from statistics import median
from typing import Dict, List, Any


TRADES_FILE = "trades_last24h.json"
OUTPUT_CSV = "wallet_trade_stats_24h.csv"


def load_trades(path: str) -> List[Dict[str, Any]]:
    """Load trades from JSON file created by fetch_trades.py"""
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def group_trades_by_wallet(trades: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """
    Group trades by proxyWallet (wallet address).
    Returns dict: wallet -> list of trades.
    """
    by_wallet: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for t in trades:
        wallet = t.get("proxyWallet")
        if not wallet:
            continue
        by_wallet[wallet.lower()].append(t)
    return by_wallet


def compute_intervals_seconds(timestamps: List[int]) -> List[int]:
    """
    Given a list of UNIX timestamps (seconds), sorted ASC,
    return list of deltas between consecutive timestamps in seconds.
    """
    if len(timestamps) < 2:
        return []
    return [
        timestamps[i] - timestamps[i - 1]
        for i in range(1, len(timestamps))
    ]


def summarize_intervals(intervals: List[int]) -> Dict[str, float]:
    """
    Given a list of intervals (seconds), compute simple summary stats.
    """
    if not intervals:
        return {
            "min_interval_sec": 0.0,
            "avg_interval_sec": 0.0,
            "median_interval_sec": 0.0,
        }

    total = sum(intervals)
    avg = total / len(intervals)
    med = float(median(intervals))
    min_val = float(min(intervals))

    return {
        "min_interval_sec": min_val,
        "avg_interval_sec": avg,
        "median_interval_sec": med,
    }


def analyze_wallet_intervals(trades: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    For each wallet, compute:
      - number of trades in 24h
      - min / avg / median time between trades (seconds)
    Returns a list of dicts, one per wallet.
    """
    by_wallet = group_trades_by_wallet(trades)
    result_rows: List[Dict[str, Any]] = []

    for wallet, w_trades in by_wallet.items():
        timestamps = []
        buy_trades = 0
        total_buy_size_tokens = 0.0
        total_buy_volume_usdc = 0.0

        for t in w_trades:
            ts_val = t.get("timestamp")
            if isinstance(ts_val, (int, float)):
                timestamps.append(int(ts_val))

            side = str(t.get("side", "")).upper()
            if side == "BUY":
                try:
                    size = float(t.get("size", 0.0) or 0.0)
                except (TypeError, ValueError):
                    size = 0.0

                try:
                    price = float(t.get("price", 0.0) or 0.0)
                except (TypeError, ValueError):
                    price = 0.0

                if size > 0:
                    buy_trades += 1
                    total_buy_size_tokens += size
                    total_buy_volume_usdc += size * price

        timestamps.sort()
        intervals = compute_intervals_seconds(timestamps)
        stats = summarize_intervals(intervals)

        avg_buy_size_tokens = (
            total_buy_size_tokens / buy_trades if buy_trades else 0.0
        )
        avg_buy_size_usdc = (
            total_buy_volume_usdc / buy_trades if buy_trades else 0.0
        )

        row = {
            "wallet": wallet,
            "trades_24h": len(timestamps),
            "buy_trades_24h": buy_trades,
            "avg_buy_size_tokens": round(avg_buy_size_tokens, 6),
            "avg_buy_size_usdc": round(avg_buy_size_usdc, 6),
            **stats,
        }
        result_rows.append(row)

    # sort wallets by avg interval ascending (bot-like at top) then by trades_24h desc
    result_rows.sort(key=lambda r: (r["avg_interval_sec"], -r["trades_24h"]))
    return result_rows


def save_as_csv(rows: List[Dict[str, Any]], path: str) -> None:
    """
    Save list of dicts as a CSV file.
    """
    import csv

    fieldnames = [
        "wallet",
        "trades_24h",
        "buy_trades_24h",
        "avg_buy_size_tokens",
        "avg_buy_size_usdc",
        "min_interval_sec",
        "avg_interval_sec",
        "median_interval_sec",
    ]

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def main():
    print(f"Loading trades from {TRADES_FILE} ...")
    trades = load_trades(TRADES_FILE)
    print(f"Loaded {len(trades)} trades.")

    print("Analyzing time between trades per wallet...")
    rows = analyze_wallet_intervals(trades)

    print(f"Computed stats for {len(rows)} wallets.")
    save_as_csv(rows, OUTPUT_CSV)

    print(f"Saved wallet trade interval stats to {OUTPUT_CSV}")
    # Print top 10 most 'bot-like' wallets (lowest avg interval)
    print("\nTop 10 wallets with lowest avg_interval_sec:")
    for row in rows[:10]:
        print(
            f"{row['wallet']} | trades_24h={row['trades_24h']} | "
            f"min={row['min_interval_sec']:.1f}s, "
            f"avg={row['avg_interval_sec']:.1f}s, "
            f"median={row['median_interval_sec']:.1f}s"
        )


if __name__ == "__main__":
    main()
