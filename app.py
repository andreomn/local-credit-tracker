import os

from flask import Flask, jsonify, request

from services import app_service as legacy
from services import trades_recent
from services import trades_summary
from services import ticker_detail
from services import volume
from services import warmup

app = Flask(__name__)

# Loads every cache in the background as soon as the container starts
# (on Cloud Run K_SERVICE is always set). Disabled in tests/local runs unless
# WARMUP_ON_START=1.
if os.environ.get("WARMUP_ON_START", "1" if os.environ.get("K_SERVICE") else "0") == "1":
    warmup.start()


@app.before_request
def _stale_cache_safety_net():
    if request.path not in ("/healthz", "/internal/refresh"):
        warmup.maybe_refresh_in_background()


@app.route("/internal/refresh", methods=["POST"])
def internal_refresh():
    """Called by Cloud Scheduler every 2 h; reloads caches inside this request."""
    result = warmup.refresh_now()
    return jsonify({"result": result, **warmup.status()}), (200 if result != "error" else 500)


@app.route("/healthz")
def healthz():
    """Startup probe: 200 only when the caches are warm (or the warm-up timed out)."""
    status = warmup.status()
    return jsonify(status), (200 if status["ready"] else 503)


@app.route("/")
def index():
    return legacy.index()


@app.route("/data")
def data_route():
    return legacy.data_route()


@app.route("/issuers")
def issuers_route():
    return legacy.issuers_route()


@app.route("/issuer_data")
@app.route("/issuer-data")
def issuer_data_route():
    return legacy.issuer_data_route()


@app.route("/tables")
def tables():
    return legacy.tables()


@app.route("/all_data")
def all_data_route():
    return legacy.all_data_route()




# Backward-compatible kebab-case aliases used by existing clients/load balancers.
@app.route("/all-data")
def all_data_route_alias():
    return legacy.all_data_route()


@app.route("/warm-trades-cache")
def warm_trades_cache_route_alias():
    return trades_recent.warm_trades_cache_route()

@app.route("/trades")
def trades_route():
    return trades_recent.trades_route()


@app.route("/trades-summary")
@app.route("/trades_summary")
def trades_summary_route():
    return trades_summary.trades_summary_route()


@app.route("/issuer-weekly-volume")
def issuer_weekly_volume_route():
    return volume.issuer_weekly_route()


@app.route("/volume-summary")
def volume_summary_route():
    return volume.volume_summary_route()


@app.route("/volume-summary/issuer")
def volume_summary_issuer_route():
    return volume.issuer_panel_route()


@app.route("/ticker-detail")
def ticker_detail_route():
    return ticker_detail.ticker_detail_route()


@app.route("/ticker-events")
def ticker_events_route():
    return ticker_detail.ticker_events_route()


@app.route("/warm_trades_cache")
def warm_trades_cache_route():
    return trades_recent.warm_trades_cache_route()


@app.route("/cvm/company-list")
@app.route("/cvm-company-list")
def cvm_company_list_route():
    return legacy.cvm_company_list_route()


@app.route("/cvm/filings")
@app.route("/cvm-filings")
def cvm_filings_route():
    return legacy.cvm_filings_route()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int("8080"), debug=False)
