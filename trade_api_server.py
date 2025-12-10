import os
from flask import Flask, jsonify, request

from trade_cache import DB_PATH, load_recent_trades

app = Flask(__name__)


@app.route("/trades", methods=["GET"])
def trades():
    """
    Expose cached trades as JSON.
    Query params:
    - hours: how many hours back to return (default: 24)
    """
    try:
        hours = int(request.args.get("hours", 24))
    except (TypeError, ValueError):
        hours = 24
    trades = load_recent_trades(hours=hours, db_path=DB_PATH)
    return jsonify(trades)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    port = int(os.environ.get("TRADE_API_PORT", "5001"))
    app.run(host="0.0.0.0", port=port)
