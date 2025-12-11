import json
import sqlite3
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

# Local SQLite cache to avoid hitting the API offset ceiling.
DB_PATH = Path(__file__).with_name("trades_cache.sqlite")

SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
    trade_id TEXT PRIMARY KEY,
    timestamp INTEGER NOT NULL,
    raw_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trades_timestamp ON trades(timestamp);
"""


def _ensure_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")


def _compute_trade_id(trade: Dict) -> str:
    """
    Build a stable trade identifier from available fields.
    This is intentionally liberal to dedupe duplicate API results
    while still allowing multiple fills from the same tx.
    """
    tx = str(trade.get("transactionHash") or trade.get("txHash") or "")
    log_index = str(trade.get("logIndex") or trade.get("eventIndex") or trade.get("log_index") or "")
    asset = str(trade.get("asset") or trade.get("outcomeIndex") or trade.get("conditionId") or "")
    ts = str(trade.get("timestamp") or "")
    price = str(trade.get("price") or "")
    size = str(trade.get("size") or "")
    return "|".join([tx, log_index, asset, ts, price, size])


def save_trades_to_cache(
    trades: Iterable[Dict],
    *,
    db_path: Path = DB_PATH,
    retention_hours: int = 48,
) -> int:
    """
    Insert trades into the cache, ignoring duplicates.

    Only trades newer than `retention_hours` are kept to avoid the DB
    growing unbounded. Returns the number of newly inserted rows.
    """
    cutoff = int(time.time()) - retention_hours * 3600
    rows: List[Tuple[str, int, str]] = []
    for t in trades:
        ts = int(t.get("timestamp") or 0)
        if ts < cutoff:
            continue
        trade_id = _compute_trade_id(t)
        rows.append((trade_id, ts, json.dumps(t)))

    if not rows:
        return 0

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        before = conn.total_changes
        conn.executemany(
            "INSERT OR IGNORE INTO trades (trade_id, timestamp, raw_json) VALUES (?, ?, ?)",
            rows,
        )
        conn.commit()
        return conn.total_changes - before


def load_recent_trades(
    hours: int = 24,
    *,
    db_path: Path = DB_PATH,
) -> List[Dict]:
    """
    Return cached trades for the last `hours` hours, newest first.
    """
    cutoff = int(time.time()) - hours * 3600
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        rows = conn.execute(
            "SELECT raw_json FROM trades WHERE timestamp >= ? ORDER BY timestamp DESC",
            (cutoff,),
        ).fetchall()
    return [json.loads(r[0]) for r in rows]


def count_recent_trades(
    hours: int = 24,
    *,
    db_path: Path = DB_PATH,
) -> int:
    cutoff = int(time.time()) - hours * 3600
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        row = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE timestamp >= ?",
            (cutoff,),
        ).fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def load_recent_trades_page(
    hours: int = 24,
    *,
    limit: int = 5000,
    offset: int = 0,
    db_path: Path = DB_PATH,
) -> List[Dict]:
    """
    Fetch a single page of recent trades for pagination use cases.
    """
    cutoff = int(time.time()) - hours * 3600
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        rows = conn.execute(
            "SELECT raw_json FROM trades WHERE timestamp >= ? "
            "ORDER BY timestamp DESC LIMIT ? OFFSET ?",
            (cutoff, limit, offset),
        ).fetchall()
    return [json.loads(r[0]) for r in rows]


def purge_old_trades(hours: int = 24, *, db_path: Path = DB_PATH) -> int:
    """
    Delete trades older than `hours` hours. Returns count removed.
    """
    cutoff = int(time.time()) - hours * 3600
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        cur = conn.execute("DELETE FROM trades WHERE timestamp < ?", (cutoff,))
        conn.commit()
        return cur.rowcount or 0


def newest_cached_timestamp(*, db_path: Path = DB_PATH) -> Optional[int]:
    with sqlite3.connect(db_path) as conn:
        _ensure_db(conn)
        row = conn.execute("SELECT MAX(timestamp) FROM trades").fetchone()
    return int(row[0]) if row and row[0] is not None else None
