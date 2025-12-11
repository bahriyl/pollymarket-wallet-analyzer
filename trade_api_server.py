import json
import os
import sqlite3
import time
from flask import Flask, jsonify, request

from trade_cache import DB_PATH

app = Flask(__name__)


def _parse_int(param: str, default: int, minimum: int = None, maximum: int = None) -> int:
    try:
        value = int(param)
    except (TypeError, ValueError):
        return default
    if minimum is not None and value < minimum:
        value = minimum
    if maximum is not None and value > maximum:
        value = maximum
    return value


@app.route("/trades", methods=["GET"])
def trades():
    """
    Expose cached trades as JSON with pagination.
    Query params:
    - hours: how many hours back to return (default: 24)
    - limit: page size (default: 5000, max: 10000)
    - offset: pagination offset (default: 0)
    """
    hours = _parse_int(request.args.get("hours"), default=24, minimum=1, maximum=72)
    limit = _parse_int(request.args.get("limit"), default=5000, minimum=1, maximum=10000)
    offset = _parse_int(request.args.get("offset"), default=0, minimum=0)

    cutoff = int(time.time()) - hours * 3600

    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA read_uncommitted=1;")
        rows = conn.execute(
            "SELECT raw_json FROM trades WHERE timestamp >= ? "
            "ORDER BY timestamp DESC LIMIT ? OFFSET ?",
            (cutoff, limit, offset),
        ).fetchall()

    trades = [json.loads(r[0]) for r in rows]
    return jsonify(trades)


@app.route("/trades/count", methods=["GET"])
def trades_count():
    """
    Return only the count of trades in the window.
    """
    hours = _parse_int(request.args.get("hours"), default=24, minimum=1, maximum=72)
    cutoff = int(time.time()) - hours * 3600
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA read_uncommitted=1;")
        row = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE timestamp >= ?",
            (cutoff,),
        ).fetchone()
    count = int(row[0]) if row and row[0] is not None else 0
    return jsonify({"hours": hours, "count": count})


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    port = int(os.environ.get("TRADE_API_PORT", "5001"))
    app.run(host="0.0.0.0", port=port)
