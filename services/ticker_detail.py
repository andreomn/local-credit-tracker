"""
Ticker detail panel (opened from the ticker links in every table).

GET /ticker-detail?code=XXXX   -> fast, built only from data already in memory/GCS:
    - identification (issuer, type, index, maturity) from the ANBIMA history
    - full ANBIMA price/yield history (taxa indicativa, PU, % PU Par, duration)
    - B3 trade history: gs://<bucket>/<B3_TRADES_PREFIX>/by_code/<CODE>.json
      (written by the b3-trades job; falls back to the ~10-day trades-recent index)
    - daily aggregation of those trades and the ex-intra summary of the last days

GET /ticker-events?code=XXXX   -> slower, external (debentures only):
    - characteristics, future agenda (juros/amortização/vencimento...) and paid
      events (PU de evento) from the public SND pages at debentures.com.br,
      cached in memory for EVENTS_CACHE_SECONDS.
"""
import json
import os
import re
import threading
import time
from collections import OrderedDict

import requests
from bs4 import BeautifulSoup
from flask import jsonify, request
from google.cloud import storage

from . import app_service as legacy
from . import trades_recent
from . import trades_summary

BY_CODE_CACHE_SECONDS = int(os.environ.get("TICKER_TRADES_CACHE_SECONDS", "1800"))
BY_CODE_CACHE_MAX = 200
EVENTS_CACHE_SECONDS = int(os.environ.get("TICKER_EVENTS_CACHE_SECONDS", str(6 * 3600)))
EVENTS_CACHE_MAX = 500
SND_BASE = "https://www.debentures.com.br/exploreosnd/consultaadados"
SND_TIMEOUT = int(os.environ.get("SND_TIMEOUT", "20"))
SND_HEADERS = {
    "User-Agent": "Mozilla/5.0 (local-credit-tracker)",
    "Accept": "text/html,application/xhtml+xml",
}
MAX_TRADE_ROWS = 5000

_by_code_cache = OrderedDict()   # code -> (loaded_at, payload or None)
_events_cache = OrderedDict()    # code -> (loaded_at, payload)
_lock = threading.Lock()


def _cache_get(cache, key, ttl):
    with _lock:
        item = cache.get(key)
        if item and time.time() - item[0] < ttl:
            cache.move_to_end(key)
            return True, item[1]
    return False, None


def _cache_put(cache, key, value, max_items):
    with _lock:
        cache[key] = (time.time(), value)
        cache.move_to_end(key)
        while len(cache) > max_items:
            cache.popitem(last=False)


def _num(value):
    try:
        if value is None or value == "":
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- history

def ticker_history(code):
    """Returns (asset_type, points) using the ANBIMA history already in memory."""
    for asset_class, asset_type in (("debenture", "debenture"), ("cricra", "cri/cra")):
        points = legacy.load_history(asset_class=asset_class).get(code)
        if points:
            return asset_type, sorted(points, key=lambda p: p.get("date") or "")
    return None, []


def _history_rows(points):
    rows = []
    for p in points:
        pu, pct = _num(p.get("pu")), _num(p.get("brl_cents"))
        rows.append([
            p.get("date"),
            _num(p.get("taxa_indicativa")),
            pu,
            pct,
            _num(p.get("duration")),
        ])
    return rows


def _last_value(points, key):
    """(value, date) of the most recent point where `key` is filled."""
    for p in reversed(points):
        v = _num(p.get(key))
        if v is not None:
            return v, p.get("date")
    return None, None


def _iso_date(value):
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", str(value or "").strip())
    return f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}" if m else value


def _identification(code, asset_type, points):
    last = points[-1] if points else {}
    issuer = last.get("issuer")
    try:
        idx = legacy.get_issuer_index("debenture" if asset_type == "debenture" else "cricra")
        issuer = legacy.issuer_display_name(issuer, idx) if issuer and hasattr(legacy, "issuer_display_name") else issuer
    except Exception:
        pass
    rate, rate_date = _last_value(points, "taxa_indicativa")
    pu, pu_date = _last_value(points, "pu")
    pct, _ = _last_value(points, "brl_cents")
    duration, _ = _last_value(points, "duration")
    pu_par = (pu * 100.0 / pct) if pu and pct else None
    return {
        "code": code,
        "asset_type": asset_type,
        "issuer": legacy.clean_issuer_py(issuer) if issuer else None,
        "index": last.get("index"),
        "maturity_date": _iso_date(last.get("maturity_date")),
        "series": last.get("series"),
        "issuance": last.get("issuance"),
        "last_date": last.get("date"),
        "last_rate": rate,
        "last_rate_date": rate_date,
        "last_pu": pu,
        "last_pu_date": pu_date,
        "last_pct_par": pct,
        "last_pu_par": pu_par,
        "last_duration": duration,
        "first_date": points[0].get("date") if points else None,
    }


# ---------------------------------------------------------------- trades

def _trades_generation():
    """Changes every time the app reloads trades-recent.json (i.e. after each job run)."""
    try:
        index = trades_recent.load_trades_recent()
    except Exception:
        return None
    if not index:
        return None
    return index.get("generated_at") or id(index)


def load_trades_by_code(code):
    """Per-ticker trade file written by the b3-trades job (None if missing).

    Cached per ticker, but the cache key includes the trades-recent generation,
    so a refresh of the site's data (new job run) also invalidates these files.
    """
    key = (code, _trades_generation())
    hit, value = _cache_get(_by_code_cache, key, BY_CODE_CACHE_SECONDS)
    if hit:
        return value
    blob_name = f"{legacy.B3_TRADES_PREFIX.rstrip('/')}/by_code/{code}.json"
    payload = None
    try:
        blob = storage.Client().bucket(legacy.GCS_BUCKET_NAME).blob(blob_name)
        payload = json.loads(blob.download_as_bytes().decode("utf-8"))
    except Exception as e:
        if "404" not in str(e) and "No such object" not in str(e):
            print(f"ticker-detail: erro lendo {blob_name}: {e}")
        payload = None
    _cache_put(_by_code_cache, key, payload, BY_CODE_CACHE_MAX)
    return payload


def _trades_from_recent(code):
    index = trades_recent.load_trades_recent()
    entry = (index or {}).get("codes", {}).get(code) if index else None
    if not entry:
        return []
    out = {}
    for row, settle in zip(entry.get("rows") or [], entry.get("settlements") or []):
        key = str(row.get("cod_identificador") or "").strip()
        if not key:
            continue
        out[key] = [row.get("date"), row.get("quantity"), row.get("price"), row.get("rate"),
                    row.get("financial_volume"), settle, "", "", key]
    rows = list(out.values())
    rows.sort(key=lambda r: r[0] or "", reverse=True)
    return rows


def ticker_trades(code):
    payload = load_trades_by_code(code)
    if payload and isinstance(payload.get("rows"), list):
        return "b3_by_code", payload.get("generated_at"), payload["rows"]
    return "b3_recent", None, _trades_from_recent(code)


def _pu_par_series(points):
    series = []
    for p in points:
        pu, pct = _num(p.get("pu")), _num(p.get("brl_cents"))
        if p.get("date") and pu and pct:
            series.append((p["date"], pu * 100.0 / pct))
    return series


def _pu_par_at(series, date_str, max_gap_days=10):
    """Latest ANBIMA PU Par on or before date_str (within max_gap_days)."""
    if not date_str or not series:
        return None
    lo, hi = 0, len(series)
    while lo < hi:
        mid = (lo + hi) // 2
        if series[mid][0] <= date_str:
            lo = mid + 1
        else:
            hi = mid
    if lo == 0:
        return None
    d, value = series[lo - 1]
    try:
        from datetime import date
        if (date.fromisoformat(date_str) - date.fromisoformat(d)).days > max_gap_days:
            return None
    except ValueError:
        return None
    return value


def build_trade_views(rows, points):
    """Adds % PU Par to every trade and aggregates them by day."""
    pu_par = _pu_par_series(points)
    trades = []
    daily = OrderedDict()
    for date_str, qty, price, rate, vol, settle, hhmm, origin, cod_id in rows[:MAX_TRADE_ROWS]:
        par = _pu_par_at(pu_par, date_str)
        pct_par = (price / par * 100.0) if (price and par) else None
        trades.append({
            "date": date_str, "time": hhmm, "quantity": qty, "price": price,
            "pct_par": pct_par, "rate": rate, "volume": vol, "settlement": settle,
            "origin": origin, "id": cod_id,
        })
        d = daily.setdefault(date_str, {"date": date_str, "n": 0, "quantity": 0, "volume": 0.0,
                                        "_px_w": 0.0, "_px_q": 0, "_r_w": 0.0, "_r_q": 0,
                                        "_pp_w": 0.0, "_pp_q": 0, "min": None, "max": None})
        d["n"] += 1
        q = qty or 0
        d["quantity"] += q
        d["volume"] += vol or 0.0
        if price:
            d["_px_w"] += price * q
            d["_px_q"] += q
            d["min"] = price if d["min"] is None else min(d["min"], price)
            d["max"] = price if d["max"] is None else max(d["max"], price)
        if rate is not None:
            d["_r_w"] += rate * q
            d["_r_q"] += q
        if pct_par is not None:
            d["_pp_w"] += pct_par * q
            d["_pp_q"] += q
    days = []
    for d in daily.values():
        days.append({
            "date": d["date"], "n": d["n"], "quantity": d["quantity"], "volume": d["volume"],
            "avg_price": d["_px_w"] / d["_px_q"] if d["_px_q"] else None,
            "avg_rate": d["_r_w"] / d["_r_q"] if d["_r_q"] else None,
            "avg_pct_par": d["_pp_w"] / d["_pp_q"] if d["_pp_q"] else None,
            "min_price": d["min"], "max_price": d["max"],
        })
    days.sort(key=lambda x: x["date"] or "", reverse=True)
    return trades, days


def ticker_detail_route():
    code = request.args.get("code", "").strip().upper()
    if not code or not re.fullmatch(r"[A-Z0-9]{3,16}", code):
        return jsonify({"error": "código inválido"}), 400
    t0 = time.time()
    asset_type, points = ticker_history(code)
    source, generated_at, rows = ticker_trades(code)
    if not points and not rows:
        return jsonify({"error": f"{code} não encontrado", "code": code}), 404

    trades, daily = build_trade_views(rows, points)
    summary = None
    try:
        index = trades_recent.load_trades_recent()
        if index is not None:
            summary = trades_summary.build_summary(index, [code], include_trade_days=True)
    except Exception as e:
        print(f"ticker-detail: resumo indisponível para {code}: {e}")

    info = _identification(code, asset_type, points)
    if not asset_type:
        info["asset_type"] = legacy.get_asset_type_for_code(code)
    payload = {
        "info": info,
        "history": {"columns": ["date", "rate", "pu", "pct_par", "duration"], "rows": _history_rows(points)},
        "trades": {
            "source": source,
            "generated_at": generated_at,
            "total": len(rows),
            "truncated": len(rows) > MAX_TRADE_ROWS,
            "first_date": rows[-1][0] if rows else None,
            "last_date": rows[0][0] if rows else None,
            "rows": trades,
            "daily": daily,
        },
        "summary": summary,
        "elapsed_ms": int((time.time() - t0) * 1000),
    }
    return jsonify(payload)


# ---------------------------------------------------------------- SND (debentures.com.br)

def _snd_html(resp):
    resp.raise_for_status()
    return resp.content.decode("latin-1", errors="replace")


def _clean(text):
    return re.sub(r"\s+", " ", text or "").strip()


SND_SCHEDULE_HEADERS = ["Taxa", "Prazo", "Cada", "Unidade", "Carência", "Critério", "Tipo"]
_SPACER_WIDTHS = {"2", "3", "5", "6", "7", "9", "12", "20"}


def _fields_from_bold(tds):
    fields = []
    for td in tds:
        for b in td.find_all("b"):
            name = _clean(b.get_text()).rstrip(": ").strip()
            parts = []
            for sib in b.next_siblings:
                if getattr(sib, "name", None) == "b":
                    break
                parts.append(sib.get_text(" ") if hasattr(sib, "get_text") else str(sib))
            value = _clean(" ".join(parts)).strip(", ").strip()
            if name:
                fields.append([name, value])
    return fields


def parse_snd_characteristics(html):
    """[{label, fields: [[name, value], ...], text}] from caracteristicas_d.asp."""
    soup = BeautifulSoup(html, "lxml")
    sections = []
    for tr in soup.find_all("tr"):
        if tr.find("tr"):
            continue
        tds = tr.find_all("td", recursive=False)
        label_idx = next((i for i, td in enumerate(tds) if td.find("b")), None)
        if label_idx is None:
            continue
        label = _clean(tds[label_idx].get_text()).rstrip(":").strip()
        if not label:
            continue
        rest = [td for td in tds[label_idx + 1:] if td.get("width") not in _SPACER_WIDTHS]
        text = _clean(" ".join(td.get_text(" ") for td in rest))
        fields = []
        if any(td.find("b") for td in rest):
            first = rest[0]
            lead = []
            for node in first.children:
                if getattr(node, "name", None) == "b":
                    break
                lead.append(node.get_text(" ") if hasattr(node, "get_text") else str(node))
            if not _clean(" ".join(lead)):
                fields = _fields_from_bold(rest)
        elif len(rest) == len(SND_SCHEDULE_HEADERS):
            fields = [[h, _clean(td.get_text())] for h, td in zip(SND_SCHEDULE_HEADERS, rest)]
        sections.append({"label": label, "fields": fields, "text": text})
    return sections


def parse_snd_agenda(html):
    """Future events from agenda_r.asp."""
    soup = BeautifulSoup(html, "lxml")
    events = []
    for tr in soup.find_all("tr"):
        if tr.find("tr"):
            continue
        cells = [_clean(td.get_text()) for td in tr.find_all("td")]
        values = [c for c in cells if c]
        if len(values) < 7 or not re.fullmatch(r"\d{2}/\d{2}/\d{4}", values[0]):
            continue
        events.append({
            "event_date": _br_date(values[0]),
            "payment_date": _br_date(values[1]),
            "event": values[4],
            "remuneration": values[5],
            "rate": _br_number(values[6]),
            "liquidated": values[7] if len(values) > 7 else "",
        })
    return events


def parse_snd_paid_events(html):
    """Paid events (PU de evento) from pudeeventos_r.asp."""
    soup = BeautifulSoup(html, "lxml")
    events = []
    for tr in soup.find_all("tr"):
        if tr.find("tr"):
            continue
        values = [c for c in (_clean(td.get_text()) for td in tr.find_all("td")) if c]
        if len(values) < 4 or not re.fullmatch(r"\d{1,2}/\d{1,2}/\d{4}", values[0]):
            continue
        events.append({
            "payment_date": _br_date(values[0]),
            "event": values[2],
            "pu_event": _br_number(values[3]),
            "status": values[4] if len(values) > 4 else "",
            "settlement": values[5] if len(values) > 5 else "",
        })
    return events


def _br_date(value):
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", value or "")
    if not m:
        return value
    return f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}"


def _br_number(value):
    try:
        return float(str(value).replace(".", "").replace(",", "."))
    except (TypeError, ValueError):
        return None


def fetch_snd_events(code):
    session = requests.Session()
    session.headers.update(SND_HEADERS)
    out = {"source": "SND / ANBIMA (debentures.com.br)", "characteristics": [], "agenda": [], "paid": [], "errors": []}

    def safe(name, fn):
        try:
            return fn()
        except Exception as e:
            out["errors"].append(f"{name}: {e}")
            return None

    html = safe("características", lambda: _snd_html(session.get(
        f"{SND_BASE}/emissoesdedebentures/caracteristicas_d.asp",
        params={"tip_deb": "publicas", "selecao": code}, timeout=SND_TIMEOUT)))
    if html:
        out["characteristics"] = parse_snd_characteristics(html)

    html = safe("agenda", lambda: _snd_html(session.post(
        f"{SND_BASE}/eventosfinanceiros/agenda_r.asp",
        data={"emissor": "", "ativo": code, "evento": "", "dt_ini": "", "dt_fim": "",
              "dt_pgto_ini": "", "dt_pgto_fim": ""}, timeout=SND_TIMEOUT)))
    if html:
        out["agenda"] = parse_snd_agenda(html)

    html = safe("eventos pagos", lambda: _snd_html(session.post(
        f"{SND_BASE}/eventosfinanceiros/pudeeventos_r.asp",
        data={"op_exc": "Nada", "emissor": "", "ativo": code, "dt_ini": "", "dt_fim": "",
              "evento": "", "evento_liq": ""}, timeout=SND_TIMEOUT)))
    if html:
        out["paid"] = parse_snd_paid_events(html)
    return out


def ticker_events_route():
    code = request.args.get("code", "").strip().upper()
    if not code or not re.fullmatch(r"[A-Z0-9]{3,16}", code):
        return jsonify({"error": "código inválido"}), 400
    asset_type = request.args.get("asset_type", "").strip().lower() or None
    if asset_type is None:
        asset_type, _ = ticker_history(code)
    if asset_type == "cri/cra":
        return jsonify({"available": False, "reason": "A agenda pública do SND cobre apenas debêntures."})

    hit, cached = _cache_get(_events_cache, code, EVENTS_CACHE_SECONDS)
    if hit:
        return jsonify(dict(cached, cached=True))
    t0 = time.time()
    data = fetch_snd_events(code)
    data["available"] = bool(data["characteristics"] or data["agenda"] or data["paid"])
    data["elapsed_ms"] = int((time.time() - t0) * 1000)
    if data["available"] or not data["errors"]:
        _cache_put(_events_cache, code, data, EVENTS_CACHE_MAX)
    return jsonify(data)
