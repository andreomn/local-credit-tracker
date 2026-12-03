"""
Fast path for the B3 Trades tab.

The b3-trades job writes, next to historico-trades.json (several GB), a compact
per-ticker index: gs://<bucket>/<B3_TRADES_PREFIX>/trades-recent.json
(see build_trades_recent_index in jobs/b3-trades-to-gcs/b3_trades_cloud_job.py).

/trades and /warm-trades-cache use that index and return exactly the same JSON
as before. If the index is missing or incompatible, they fall back to the
original implementation in app_service (full historico).

tests/test_trades_recent.py checks the equivalence.
"""
import json
import os
import threading
import time
from datetime import date as date_cls, timedelta

from flask import Response, jsonify, request, stream_with_context
from google.cloud import storage

from . import app_service as legacy

B3_TRADES_RECENT_FILENAME = os.environ.get("B3_TRADES_RECENT_FILENAME", "trades-recent.json")
TRADES_RECENT_ENABLED = os.environ.get("TRADES_RECENT_ENABLED", "1").lower() not in ("0", "false", "no")
TRADES_RECENT_FORMATS = ("trades-recent-v1", "trades-recent-v2")
MISSING_RETRY_SECONDS = 300

_cache = None
_last_load_time = 0
_missing_since = 0
_lock = threading.Lock()


def get_trades_recent_blob_name() -> str:
    return legacy.B3_TRADES_PREFIX.rstrip("/") + "/" + B3_TRADES_RECENT_FILENAME


def parse_trades_recent_index(data):
    """Validates the index JSON and converts rows to the /trades row format."""
    if not isinstance(data, dict) or data.get("format") not in TRADES_RECENT_FORMATS:
        print("trades-recent com formato desconhecido; ignorando.")
        return None
    if data.get("lookback_days") != legacy.TRADES_LOOKBACK_DAYS:
        print(
            f"trades-recent com lookback_days={data.get('lookback_days')} "
            f"diferente de {legacy.TRADES_LOOKBACK_DAYS}; ignorando."
        )
        return None

    codes = {}
    for code, entry in (data.get("codes") or {}).items():
        rows = []
        settlements = []
        for date_str, quantity, price, rate, financial_volume, isin, cod_id, *extra in entry.get("r") or []:
            rows.append(
                {
                    "code": code,
                    "date": date_str,
                    "quantity": quantity,
                    "price": price,
                    "rate": rate,
                    "financial_volume": financial_volume,
                    "financial_volume_k": (financial_volume / 1000.0) if financial_volume is not None else None,
                    "isin": isin,
                    "cod_identificador": cod_id,
                }
            )
            settlements.append(extra[0] if extra else None)
        codes[code] = {
            "latest": entry.get("l"),
            "rows": rows,
            "settlements": settlements,
            "last_price": entry.get("lp"),
            "consolidated": entry.get("c") or [],
        }

    return {
        "codes": codes,
        "generated_at": data.get("generated_at"),
        "source_dates": data.get("source_dates") or 0,
        "rows_kept": data.get("rows_kept") or 0,
        "consolidated_dates": data.get("consolidated_dates") or [],
    }


def load_trades_recent(force=False):
    """
    Loads trades-recent.json with the same in-memory cache policy as the rest of
    the app. Returns None when the file is missing/incompatible (caller falls back).
    """
    global _cache, _last_load_time, _missing_since

    if not TRADES_RECENT_ENABLED:
        return None

    if not force and _cache is not None and legacy.is_cache_valid(_last_load_time):
        return _cache

    with _lock:
        if not force and _cache is not None and legacy.is_cache_valid(_last_load_time):
            return _cache

        if not force and _cache is None and _missing_since and time.time() - _missing_since < MISSING_RETRY_SECONDS:
            return None

        now = time.time()
        blob_name = get_trades_recent_blob_name()
        try:
            client = storage.Client()
            blob = client.bucket(legacy.GCS_BUCKET_NAME).blob(blob_name)

            print(f"Carregando trades recentes de gs://{legacy.GCS_BUCKET_NAME}/{blob_name}...")
            t0 = time.time()
            raw = blob.download_as_bytes()
            print(
                f"Download trades recentes concluído em {time.time() - t0:.1f}s | "
                f"tamanho={len(raw)/1024/1024:.1f} MB"
            )

            t1 = time.time()
            index = parse_trades_recent_index(json.loads(raw.decode("utf-8")))
            print(f"JSON trades recentes parseado em {time.time() - t1:.1f}s")
        except Exception as e:
            print(f"trades-recent indisponível ({e}); usando historico completo.")
            index = None

        if index is None:
            if _cache is not None:
                # Keep serving the last good index rather than the multi-GB fallback.
                _last_load_time = now
                return _cache
            _missing_since = now
            return None

        _cache = index
        _last_load_time = now
        _missing_since = 0
        return index


def sort_and_dedupe_trades(filtered):
    """Same ordering and dedupe as app_service.filter_recent_identified_trades."""
    filtered.sort(
        key=lambda x: (
            x.get("date") or "",
            x.get("code") or "",
            x.get("cod_identificador") or "",
            x.get("quantity") or 0,
        ),
        reverse=True,
    )

    deduped = []
    seen_cod_ids = set()
    for row in filtered:
        cod_id = row.get("cod_identificador")
        cod_id_str = str(cod_id).strip() if cod_id is not None else ""
        if not cod_id_str or cod_id_str in seen_cod_ids:
            continue
        seen_cod_ids.add(cod_id_str)
        deduped.append(row)

    return deduped


def recent_trades_for_codes(index, codes):
    """
    Equivalent to extract_trades_for_codes + filter_recent_identified_trades.
    Returns (found_any_trade, rows, reference_date).
    """
    safe_codes = {str(c or "").strip().upper() for c in codes if str(c or "").strip()}
    entries = [index["codes"][c] for c in safe_codes if c in index["codes"]]
    entries = [e for e in entries if e.get("latest")]
    if not entries:
        return False, [], None

    latest_date_str = max(e["latest"] for e in entries)
    latest_dt = date_cls.fromisoformat(latest_date_str)
    min_date_str = (latest_dt - timedelta(days=legacy.TRADES_LOOKBACK_DAYS - 1)).isoformat()

    filtered = [
        dict(row)
        for e in entries
        for row in e["rows"]
        if min_date_str <= row["date"] <= latest_date_str
    ]
    return True, sort_and_dedupe_trades(filtered), latest_date_str


def trades_route():
    code = request.args.get("code", "").strip().upper()
    issuer_query = request.args.get("issuer", "").strip()

    if not code and not issuer_query:
        return jsonify({"rows": [], "reference_date": None})

    index = load_trades_recent()
    if index is None:
        return legacy.trades_route()

    try:
        if issuer_query:
            codes = legacy.find_codes_for_issuer(issuer_query)
            if not codes:
                print(f"Nenhuma debênture encontrada para emissor: {issuer_query}")
                return jsonify(
                    {
                        "rows": [],
                        "reference_date": None,
                        "issuer": issuer_query,
                        "codes": [],
                    }
                )
            query_desc = f"emissor {issuer_query} ({len(codes)} ticker(s))"
        else:
            codes = [code]
            query_desc = f"ticker {code}"

        t0 = time.time()
        found, deduped, latest_date_str = recent_trades_for_codes(index, codes)
    except Exception as e:
        print(f"Erro ao carregar trades para {issuer_query or code}: {e}")
        return jsonify({"rows": [], "reference_date": None, "error": str(e)}), 500

    if not found:
        print(f"Nenhum trade encontrado para {query_desc}")
        return jsonify(
            {
                "rows": [],
                "reference_date": None,
                "issuer": issuer_query or None,
                "codes": codes,
            }
        )

    deduped = legacy.add_asset_type_to_trade_rows(deduped)

    print(
        f"Trades retornados para {query_desc} (índice recente, {time.time() - t0:.2f}s): "
        f"deduplicados_ultimos_{legacy.TRADES_LOOKBACK_DAYS}_dias={len(deduped)}, "
        f"latest_date={latest_date_str}"
    )

    return jsonify(
        {
            "reference_date": latest_date_str,
            "rows": deduped,
            "issuer": issuer_query or None,
            "codes": codes,
        }
    )


def _warm_progress_events():
    def event(payload):
        return json.dumps(payload) + "\n"

    t0 = time.time()
    already_cached = _cache is not None and legacy.is_cache_valid(_last_load_time)
    if not already_cached:
        yield event({"ok": True, "percent": 1, "done": False, "cached": False})

    index = load_trades_recent()
    if index is None:
        # Fall back to the original progress stream (full historico).
        yield from legacy.trades_cache_progress_events()
        return

    elapsed = time.time() - t0
    print(f"Warm cache trades (índice recente) concluído em {elapsed:.1f}s")
    yield event({
        "ok": True,
        "percent": 100,
        "done": True,
        "elapsed_seconds": elapsed,
        "dates": index["source_dates"],
        "rows": index["rows_kept"],
        "cached": True,
    })


def warm_trades_cache_route():
    """Same contract as app_service.warm_trades_cache_route."""
    if request.args.get("progress") == "1":
        return Response(
            stream_with_context(_warm_progress_events()),
            mimetype="application/x-ndjson",
        )

    t0 = time.time()
    index = load_trades_recent()
    if index is None:
        return legacy.warm_trades_cache_route()

    return jsonify(
        {
            "ok": True,
            "elapsed_seconds": time.time() - t0,
            "dates": index["source_dates"],
            "rows": index["rows_kept"],
            "cached": True,
        }
    )
