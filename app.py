from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Thread
from flask import Flask, jsonify, render_template, Response, request
import csv
import json
import os
import time
from typing import Dict, List, Any

from fetch_trades import fetch_trades_last_24h, extract_unique_wallets
from analyze_trades_24h import load_trades, analyze_wallet_intervals, save_as_csv
from analyze_pnl import load_wallets, compute_pnl_for_wallet

TRADE_STATS_FILE = "wallet_trade_stats_24h.csv"
PNL_STATS_FILE = "wallet_pnl_stats.csv"

TRADES_JSON_FILE = "trades_last24h.json"
WALLETS_FILE = "wallets_last24h.txt"
FILTER_SETTINGS_FILE = "filter_settings.json"

PNL_WORKER_THREADS = max(1, int(os.environ.get("PNL_WORKER_THREADS", "4")))

FILTER_SETTING_DEFINITIONS: Dict[str, Dict[str, Any]] = {
    # Value-based filters (single threshold)
    "min_avg_interval_sec": {"type": "value", "cast": float, "default": 0.0, "min": 0.0},
    "max_avg_trades_per_day": {"type": "value", "cast": float, "default": 0.0, "min": 0.0},
    "min_avg_buy_size_usdc": {"type": "value", "cast": float, "default": 0.0, "min": 0.0},
    "min_active_days_7d": {"type": "value", "cast": int, "default": 0, "min": 0},
    "min_active_days_30d": {"type": "value", "cast": int, "default": 0, "min": 0},
    "min_total_volume_30d_usd": {"type": "value", "cast": float, "default": 0.0, "min": 0.0},
    "min_distinct_markets_30d": {"type": "value", "cast": int, "default": 0, "min": 0},
    "min_pnl_to_volume_ratio": {"type": "value", "cast": float, "default": 0.0},
    "min_profitable_markets_30d": {"type": "value", "cast": int, "default": 0, "min": 0},

    # Range-based filters (min/max)
    "trades_24h_range": {"type": "range", "cast": float, "min_value": 0},
    "avg_buy_size_usdc_range": {"type": "range", "cast": float, "min_value": 0},
    "avg_interval_sec_range": {"type": "range", "cast": float, "min_value": 0},
    "avg_trades_per_day_range": {"type": "range", "cast": float, "min_value": 0},
    "pnl_1d_usd_range": {"type": "range", "cast": float},
    "pnl_3d_usd_range": {"type": "range", "cast": float},
    "pnl_7d_usd_range": {"type": "range", "cast": float},
    "pnl_30d_usd_range": {"type": "range", "cast": float},
    "pnl_all_time_usd_range": {"type": "range", "cast": float},
}

pnl_progress = {
    "running": False,
    "total": 0,
    "done": 0,
    "message": "",
    "last_error": None,
}

trade_fetch_progress = {
    "running": False,
    "total": 0,
    "done": 0,
    "message": "",
    "last_error": None,
}

app = Flask(__name__)


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _default_filter_settings() -> Dict[str, Dict[str, Any]]:
    defaults: Dict[str, Dict[str, Any]] = {}
    for key, definition in FILTER_SETTING_DEFINITIONS.items():
        setting_type = definition.get("type", "value")
        if setting_type == "range":
            defaults[key] = {"enabled": False, "min": None, "max": None}
        else:
            defaults[key] = {"enabled": False, "value": definition.get("default", 0.0)}
    return defaults


def _cast_filter_value(value: Any, cast_type):
    try:
        if cast_type is int:
            return int(float(value))
        return float(value)
    except (TypeError, ValueError):
        return cast_type()


def _cast_filter_nullable(value: Any, cast_type):
    if value is None or value == "":
        return None
    try:
        if cast_type is int:
            return int(float(value))
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_filter_settings(raw: Any) -> Dict[str, Dict[str, Any]]:
    data = raw if isinstance(raw, dict) else {}
    normalized: Dict[str, Dict[str, Any]] = {}

    for key, definition in FILTER_SETTING_DEFINITIONS.items():
        entry = data.get(key) if isinstance(data, dict) else None
        entry_dict = entry if isinstance(entry, dict) else {}
        enabled = bool(entry_dict.get("enabled"))

        setting_type = definition.get("type", "value")
        cast_type = definition.get("cast", float)

        if setting_type == "range":
            min_raw = entry_dict.get("min")
            max_raw = entry_dict.get("max")
            min_val = _cast_filter_nullable(min_raw, cast_type)
            max_val = _cast_filter_nullable(max_raw, cast_type)

            floor = definition.get("min_value")
            if floor is not None:
                if min_val is not None and min_val < floor:
                    min_val = floor
                if max_val is not None and max_val < floor:
                    max_val = floor
            if min_val is not None and max_val is not None and max_val < min_val:
                # Swap if user entered reversed bounds
                min_val, max_val = max_val, min_val

            normalized[key] = {"enabled": enabled, "min": min_val, "max": max_val}
            continue

        raw_value = entry_dict.get("value", definition.get("default"))
        value = _cast_filter_value(raw_value, cast_type)
        min_value = definition.get("min")
        if min_value is not None and value < min_value:
            value = min_value
        normalized[key] = {"enabled": enabled, "value": value}

    return normalized


def load_filter_settings() -> Dict[str, Dict[str, Any]]:
    if not os.path.exists(FILTER_SETTINGS_FILE):
        settings = _default_filter_settings()
        save_filter_settings(settings)
        return settings

    try:
        with open(FILTER_SETTINGS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return _default_filter_settings()

    return normalize_filter_settings(data)


def save_filter_settings(settings: Dict[str, Dict[str, Any]]) -> None:
    normalized = normalize_filter_settings(settings)
    with open(FILTER_SETTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump(normalized, f, ensure_ascii=False, indent=2)


def _set_trade_progress(running: bool, done: int = 0, total: int = 0, message: str = "", last_error: str = None):
    trade_fetch_progress["running"] = running
    trade_fetch_progress["done"] = done
    trade_fetch_progress["total"] = total
    trade_fetch_progress["message"] = message
    trade_fetch_progress["last_error"] = last_error


def load_trade_stats() -> Dict[str, Dict[str, Any]]:
    """
    wallet_trade_stats_24h.csv -> dict[wallet] = {...}
    """
    data: Dict[str, Dict[str, Any]] = {}
    with open(TRADE_STATS_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            wallet = row["wallet"].lower()
            data[wallet] = {
                "wallet": wallet,
                "trades_24h": int(row.get("trades_24h", 0)),
                "buy_trades_24h": int(row.get("buy_trades_24h", 0) or 0),
                "avg_buy_size_tokens": _to_float(row.get("avg_buy_size_tokens")),
                "avg_buy_size_usdc": _to_float(row.get("avg_buy_size_usdc")),
                "min_interval_sec": _to_float(row.get("min_interval_sec")),
                "avg_interval_sec": _to_float(row.get("avg_interval_sec")),
                "median_interval_sec": _to_float(row.get("median_interval_sec")),
            }
    return data


def load_pnl_stats() -> Dict[str, Dict[str, Any]]:
    data: Dict[str, Dict[str, Any]] = {}
    with open(PNL_STATS_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            wallet = row["wallet"].lower()
            data[wallet] = {
                "wallet": wallet,
                "open_positions_count": int(row.get("open_positions_count", 0)),
                "closed_positions_count": int(row.get("closed_positions_count", 0)),
                "open_positions_cost_basis_usd": _to_float(row.get("open_positions_cost_basis_usd")),
                "open_positions_value_usd": _to_float(row.get("open_positions_value_usd")),
                "open_cash_pnl_usd": _to_float(row.get("open_cash_pnl_usd")),
                "closed_realized_pnl_usd": _to_float(row.get("closed_realized_pnl_usd")),
                "realized_pnl_open_positions_usd": _to_float(row.get("realized_pnl_open_positions_usd")),
                "closed_realized_incl_open_usd": _to_float(row.get("closed_realized_incl_open_usd")),
                "total_pnl_all_time_usd": _to_float(row.get("total_pnl_all_time_usd")),
                "pnl_source": row.get("pnl_source", ""),

                "realized_pnl_1d_usd": _to_float(row.get("realized_pnl_1d_usd")),
                "realized_pnl_3d_usd": _to_float(row.get("realized_pnl_3d_usd")),
                "realized_pnl_7d_usd": _to_float(row.get("realized_pnl_7d_usd")),
                "realized_pnl_30d_usd": _to_float(row.get("realized_pnl_30d_usd")),

                "active_days_7d": int(row.get("active_days_7d", 0) or 0),
                "active_days_30d": int(row.get("active_days_30d", 0) or 0),
                "avg_trades_per_day_30d": _to_float(row.get("avg_trades_per_day_30d")),

                "total_volume_30d_usd": _to_float(row.get("total_volume_30d_usd")),
                "distinct_markets_30d": int(row.get("distinct_markets_30d", 0) or 0),
                "profitable_markets_7d": int(row.get("profitable_markets_7d", 0) or 0),
                "profitable_markets_30d": int(row.get("profitable_markets_30d", 0) or 0),
                "pnl_30d_to_volume_ratio": _to_float(row.get("pnl_30d_to_volume_ratio")),
            }
    return data


def build_combined_data() -> List[Dict[str, Any]]:
    """
    Inner join по wallet між trade_stats та pnl_stats.
    Додаємо також простий флаг "is_bot_like".
    """
    try:
        trade_stats = load_trade_stats()
    except FileNotFoundError:
        return []
    except Exception as e:
        print(f"[WARN] Failed to load trade stats: {e}")
        return []

    try:
        pnl_stats = load_pnl_stats()
    except FileNotFoundError:
        return []
    except Exception as e:
        print(f"[WARN] Failed to load pnl stats: {e}")
        return []

    combined: List[Dict[str, Any]] = []

    for wallet, trow in trade_stats.items():
        prow = pnl_stats.get(wallet)
        if not prow:
            # може бути, якщо PnL ще не порахований для всіх
            continue

        row: Dict[str, Any] = {**trow, **prow}

        # Примітивний детектор ботоподібної активності:
        is_bot_like = (
            row["trades_24h"] >= 10
            and row["avg_interval_sec"] <= 5
        )
        row["is_bot_like"] = is_bot_like

        combined.append(row)

    # Сортуємо за total_pnl_all_time_usd (спадання)
    combined.sort(
        key=lambda r: r.get("total_pnl_all_time_usd", 0.0),
        reverse=True,
    )
    return combined


def _analyze_pnl_worker(wallets, now_ts):
    """Background worker that computes PnL and updates global pnl_progress."""
    global pnl_progress
    results: List[Dict[str, Any]] = []

    try:
        total = len(wallets)
        completed = 0

        with ThreadPoolExecutor(max_workers=PNL_WORKER_THREADS) as executor:
            future_to_wallet = {
                executor.submit(compute_pnl_for_wallet, wallet, now_ts): wallet
                for wallet in wallets
            }

            for future in as_completed(future_to_wallet):
                wallet = future_to_wallet[future]
                try:
                    metrics = future.result()
                    if metrics:
                        results.append(metrics)
                except Exception as e:
                    err = f"Failed wallet {wallet}: {e}"
                    print(f"[WARN] {err}")
                    pnl_progress["last_error"] = err
                finally:
                    completed += 1
                    pnl_progress["done"] = completed
                    pnl_progress["message"] = (
                        f"Processed {completed}/{total} wallets (last: {wallet})"
                    )

        if results:
            results.sort(key=lambda r: r.get("wallet", ""))
            fieldnames = list(results[0].keys())
            with open(PNL_STATS_FILE, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(results)

        pnl_progress["message"] = f"Finished PnL for {len(results)} wallets."
    except Exception as e:
        pnl_progress["last_error"] = str(e)
        pnl_progress["message"] = f"Error: {e}"
    finally:
        pnl_progress["running"] = False


@app.route("/data")
def data():
    """
    API endpoint: повертає JSON з усіма метриками.
    """
    combined = build_combined_data()
    return jsonify(combined)


@app.route("/")
def index():
    """
    Головна сторінка з HTML-таблицею.
    """
    return render_template("index.html")


@app.route("/settings")
def settings_page():
    """Simple page with filter controls."""
    return render_template("settings.html")


@app.route("/api/filter-settings", methods=["GET"])
def get_filter_settings():
    return jsonify(load_filter_settings())


@app.route("/api/filter-settings", methods=["POST"])
def update_filter_settings():
    payload = request.get_json(silent=True) or {}
    settings = normalize_filter_settings(payload)
    save_filter_settings(settings)
    return jsonify({"status": "ok", "settings": settings})


# ---------- ACTION ENDPOINTS (buttons) ----------


@app.route("/run/fetch-trades", methods=["POST"])
def run_fetch_trades():
    """
    Запускаємо фетч у бекграунді з прогресом.
    """
    if trade_fetch_progress["running"]:
        return jsonify({"status": "error", "message": "Fetch already running."}), 400

    def _progress(done: int, total: int):
        percent_msg = f"Fetching trades... {done}/{total if total else '?'}"
        _set_trade_progress(True, done=done, total=total, message=percent_msg, last_error=None)

    def _worker():
        try:
            _set_trade_progress(True, done=0, total=0, message="Starting fetch...", last_error=None)
            trades = fetch_trades_last_24h(hours=24, page_limit=5000, progress_cb=_progress)
            if not trades:
                _set_trade_progress(False, done=0, total=trade_fetch_progress.get("total", 0), message="No trades fetched.", last_error="No trades available.")
                return

            with open(TRADES_JSON_FILE, "w", encoding="utf-8") as f:
                json.dump(trades, f, ensure_ascii=False, indent=2)

            wallets = extract_unique_wallets(trades)
            with open(WALLETS_FILE, "w", encoding="utf-8") as f:
                for w in sorted(wallets):
                    f.write(w + "\n")

            msg = f"Fetched {len(trades)} trades and {len(wallets)} wallets."
            print("[run_fetch_trades]", msg)
            _set_trade_progress(False, done=len(trades), total=len(trades), message=msg, last_error=None)
        except Exception as exc:
            _set_trade_progress(False, done=trade_fetch_progress.get("done", 0), total=trade_fetch_progress.get("total", 0), message="Fetch failed.", last_error=str(exc))

    Thread(target=_worker, daemon=True).start()
    return jsonify({"status": "ok", "message": "Fetch started."})


@app.route("/status/fetch-trades", methods=["GET"])
def status_fetch_trades():
    total = trade_fetch_progress.get("total") or 0
    done = trade_fetch_progress.get("done") or 0
    percent = 0.0
    if total > 0:
        percent = min(100.0, (done / total) * 100)
    data = {
        **trade_fetch_progress,
        "percent": percent,
    }
    return jsonify(data)


@app.route("/run/analyze-trades", methods=["POST"])
def run_analyze_trades():
    """
    Аналізуємо інтервали між трейдами та створюємо wallet_trade_stats_24h.csv.
    """
    if not os.path.exists(TRADES_JSON_FILE):
        return jsonify({"status": "error", "message": f"{TRADES_JSON_FILE} not found. Run Fetch trades first."}), 400

    trades = load_trades(TRADES_JSON_FILE)
    rows = analyze_wallet_intervals(trades)
    save_as_csv(rows, TRADE_STATS_FILE)

    msg = f"Analyzed trade intervals for {len(rows)} wallets."
    print("[run_analyze_trades]", msg)
    return jsonify({"status": "ok", "message": msg})


@app.route("/run/analyze-pnl", methods=["POST"])
def run_analyze_pnl_route():
    """
    Start PnL analysis in a background thread.
    Frontend polls /status/analyze-pnl for progress.
    """
    global pnl_progress

    if not os.path.exists(WALLETS_FILE):
        return jsonify({
            "status": "error",
            "message": f"{WALLETS_FILE} not found. Run Fetch trades first."
        }), 400

    if pnl_progress["running"]:
        return jsonify({
            "status": "error",
            "message": "PnL analysis is already running"
        }), 400

    wallets = load_wallets(WALLETS_FILE)

    # Limit for testing
    # TEST_LIMIT = int(os.environ.get("PNL_TEST_LIMIT", "5"))
    # wallets = wallets[:TEST_LIMIT]

    if not wallets:
        return jsonify({
            "status": "error",
            "message": "No wallets to analyze."
        }), 400

    pnl_progress = {
        "running": True,
        "total": len(wallets),
        "done": 0,
        "message": "Starting PnL analysis...",
        "last_error": None,
    }

    now_ts = int(time.time())
    t = Thread(target=_analyze_pnl_worker, args=(wallets, now_ts), daemon=True)
    t.start()

    msg = f"Started PnL analysis for {len(wallets)} wallets."
    print("[run_analyze_pnl]", msg)
    return jsonify({"status": "ok", "message": msg})


@app.route("/status/analyze-pnl")
def pnl_status():
    """
    Returns current PnL analysis progress.
    """
    global pnl_progress
    total = pnl_progress.get("total", 0) or 0
    done = pnl_progress.get("done", 0) or 0
    percent = (done / total * 100.0) if total > 0 else 0.0

    data = {
        **pnl_progress,
        "percent": percent,
    }
    return jsonify(data)


@app.route("/export")
def export_csv():
    """
    Експорт об'єднаних даних у CSV (для завантаження з UI).
    """
    data = build_combined_data()
    if not data:
        return Response("No data to export. Run analysis first.", status=400, mimetype="text/plain")

    fieldnames = [
        "wallet",
        "trades_24h",
        "buy_trades_24h",
        "avg_buy_size_tokens",
        "avg_buy_size_usdc",
        "min_interval_sec",
        "avg_interval_sec",
        "median_interval_sec",

        "open_positions_count",
        "closed_positions_count",
        "open_positions_cost_basis_usd",
        "open_positions_value_usd",
        "open_cash_pnl_usd",
        "closed_realized_pnl_usd",
        "realized_pnl_open_positions_usd",
        "closed_realized_incl_open_usd",
        "total_pnl_all_time_usd",
        "pnl_source",
        "realized_pnl_1d_usd",
        "realized_pnl_3d_usd",
        "realized_pnl_7d_usd",
        "realized_pnl_30d_usd",

        "active_days_7d",
        "active_days_30d",
        "avg_trades_per_day_30d",
        "total_volume_30d_usd",
        "distinct_markets_30d",
        "profitable_markets_7d",
        "profitable_markets_30d",
        "pnl_30d_to_volume_ratio",

        "is_bot_like",
    ]

    from io import StringIO
    sio = StringIO()
    writer = csv.DictWriter(sio, fieldnames=fieldnames)
    writer.writeheader()
    for row in data:
        writer.writerow({key: row.get(key, "") for key in fieldnames})

    output = sio.getvalue()
    return Response(
        output,
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=combined_wallet_stats.csv"},
    )


if __name__ == "__main__":
    app.run(debug=True)
