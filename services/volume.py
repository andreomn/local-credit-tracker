"""
Issuer-level volume views.

GET /issuer-weekly-volume?issuer=...   (B3 Trades tab)
    Weekly volume of all the issuer's tickers over the last 52 weeks, from
    gs://<bucket>/<B3_TRADES_PREFIX>/volume-daily.json (written by the b3-trades
    job: confirmed, identified "Negócio a negócio" trades of DEB/CRI/CRA/NC per
    ticker and day). Weeks before the first day available are returned as null.

GET /volume-summary?days=7&asset=all|debenture|cri/cra   (Volume Summary tab)
    Issuers ranked by volume in the last `days` calendar days. Per issuer:
    volume, ex-intra volume (B3 consolidated, when available), trades, tickers,
    volume-weighted average rate per indexer (CDI+, IPCA+, ...) and % PU Par.
    Built on the same per-ticker numbers as the B3 Trades summary
    (services/trades_summary.build_summary).

GET /volume-summary/issuer?key=...&days=7
    Right-side panel: the issuer's tickers (traded in the window first, then
    the outstanding ones from ANBIMA) and its 52-week weekly volume.
"""
import json
import os
import threading
import time
from datetime import date as date_cls, timedelta

from flask import jsonify, request
from google.cloud import storage

from . import app_service as legacy
from . import trades_recent
from . import trades_summary

VOLUME_DAILY_FILENAME = os.environ.get("VOLUME_DAILY_FILENAME", "volume-daily.json")
WEEKS = 52
SUMMARY_CACHE_MAX = 16

_lock = threading.Lock()
_vd = {"data": None, "loaded_at": 0.0, "missing_since": 0.0}
_summary_cache = {}  # (generation, days) -> result


# ---------------------------------------------------------------- data

def volume_daily_blob_name():
    return legacy.B3_TRADES_PREFIX.rstrip("/") + "/" + VOLUME_DAILY_FILENAME


def load_volume_daily(force=False):
    """volume-daily.json, cached like the other app data. None if missing."""
    if not force and _vd["data"] is not None and legacy.is_cache_valid(_vd["loaded_at"]):
        return _vd["data"]
    with _lock:
        if not force and _vd["data"] is not None and legacy.is_cache_valid(_vd["loaded_at"]):
            return _vd["data"]
        if not force and _vd["data"] is None and _vd["missing_since"] and time.time() - _vd["missing_since"] < 300:
            return None
        try:
            blob = storage.Client().bucket(legacy.GCS_BUCKET_NAME).blob(volume_daily_blob_name())
            data = json.loads(blob.download_as_bytes().decode("utf-8"))
            _vd.update(data=data, loaded_at=time.time(), missing_since=0.0)
        except Exception as e:
            print(f"volume-daily indisponível: {e}")
            _vd["missing_since"] = time.time()
        return _vd["data"]


INDEX_LABELS = {"CDI": "CDI+", "IPCA": "IPCA+", "IGP-M": "IGP-M+", "prefixado": "Pré"}


def index_label(raw):
    """ANBIMA index -> column label. CRI/CRA "102% do DI", "103,5% do DI"... -> "% DI"."""
    if not raw:
        return None
    if raw in INDEX_LABELS:
        return INDEX_LABELS[raw]
    low = str(raw).lower()
    if "%" in low and ("di" in low or "cdi" in low):
        return "% DI"
    return raw


class _CodeInfo:
    __slots__ = ("issuer_key", "issuer", "asset_type", "index", "maturity", "last_rate", "last_pct_par",
                 "last_date")


def code_directory(vd=None):
    """
    code -> _CodeInfo for every ticker known by ANBIMA (debentures + CRI/CRA) or
    traded at B3 (volume-daily names). Issuers are grouped by the same
    normalized key the issuer dropdown uses, with the same display name.
    """
    vd = vd if vd is not None else load_volume_daily()
    display_by_key = {}
    try:
        display_by_key = legacy.issuer_display_names()
    except Exception as e:
        print(f"nomes de emissores indisponíveis: {e}")

    out = {}
    for asset_class, asset_type in (("debenture", "debenture"), ("cricra", "cri/cra")):
        for code, points in (legacy.load_history(asset_class=asset_class) or {}).items():
            if not points:
                continue
            last = max(points, key=lambda p: p.get("date") or "")
            raw = last.get("issuer")
            key = legacy.normalize_company_for_match(raw) if raw else None
            info = _CodeInfo()
            info.issuer_key = key or None
            info.issuer = display_by_key.get(key) or legacy.clean_issuer_py(raw) if raw else None
            info.asset_type = asset_type
            info.index = last.get("index")
            info.maturity = last.get("maturity_date")
            rate = None
            pct = None
            for p in reversed(sorted(points, key=lambda p: p.get("date") or "")):
                if rate is None and p.get("taxa_indicativa") not in (None, ""):
                    rate = p.get("taxa_indicativa")
                if pct is None and p.get("brl_cents") not in (None, ""):
                    pct = p.get("brl_cents")
                if rate is not None and pct is not None:
                    break
            info.last_rate = _num(rate)
            info.last_pct_par = _num(pct)
            info.last_date = last.get("date")
            out[(code or "").strip().upper()] = info

    for code, (b3_issuer, instrument) in ((vd or {}).get("names") or {}).items():
        if code in out or not b3_issuer:
            continue
        key = legacy.normalize_company_for_match(b3_issuer)
        info = _CodeInfo()
        info.issuer_key = key or None
        info.issuer = display_by_key.get(key) or legacy.clean_issuer_py(b3_issuer)
        info.asset_type = "debenture" if instrument in ("DEB", "NC") else "cri/cra"
        info.index = None
        info.maturity = None
        info.last_rate = info.last_pct_par = None
        info.last_date = None
        out[code] = info
    return out


def _num(v):
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- weekly volume

def _monday(d):
    return d - timedelta(days=d.weekday())


def weekly_series(codes, vd, weeks=WEEKS):
    """52 weeks (Monday-Friday) ending on the week of the last day in volume-daily."""
    dates = (vd or {}).get("dates") or []
    if not dates:
        return {"weeks": [], "coverage_start": None, "last_date": None, "by_code": []}
    last = date_cls.fromisoformat(dates[-1])
    coverage_start = dates[0]
    first_week = _monday(last) - timedelta(weeks=weeks - 1)
    buckets = []
    for i in range(weeks):
        start = first_week + timedelta(weeks=i)
        end = start + timedelta(days=4)
        covered = end.isoformat() >= coverage_start
        buckets.append({
            "week_start": start.isoformat(), "week_end": end.isoformat(),
            "volume": 0.0 if covered else None, "trades": 0 if covered else None,
            "tickers": 0 if covered else None, "partial": start.isoformat() < coverage_start <= end.isoformat(),
            "_codes": set(),
        })
    by_code = {}
    series = (vd or {}).get("codes") or {}
    for code in codes:
        for day, vol, qty, n in series.get(code, []):
            d = date_cls.fromisoformat(day)
            i = (_monday(d) - first_week).days // 7
            if 0 <= i < weeks and buckets[i]["volume"] is not None:
                b = buckets[i]
                b["volume"] += vol or 0.0
                b["trades"] += int(n or 0)
                b["_codes"].add(code)
                by_code[code] = by_code.get(code, 0.0) + (vol or 0.0)
    for b in buckets:
        if b["volume"] is not None:
            b["tickers"] = len(b["_codes"])
        del b["_codes"]
    top = sorted(by_code.items(), key=lambda kv: -kv[1])
    return {"weeks": buckets, "coverage_start": coverage_start, "last_date": dates[-1],
            "by_code": [[c, v] for c, v in top]}


def codes_for_issuer_query(issuer_query, directory=None):
    codes = set(legacy.find_codes_for_issuer(issuer_query) or [])
    key = legacy.normalize_company_for_match(issuer_query)
    if key:
        directory = directory if directory is not None else code_directory()
        codes |= {c for c, info in directory.items() if info.issuer_key == key}
    return sorted(codes)


def issuer_weekly_route():
    issuer = request.args.get("issuer", "").strip()
    code = request.args.get("code", "").strip().upper()
    if not issuer and not code:
        return jsonify({"available": False})
    vd = load_volume_daily()
    if vd is None:
        return jsonify({"available": False, "reason": "volume-daily.json ainda não foi gerado pelo job da B3."})
    codes = codes_for_issuer_query(issuer) if issuer else [code]
    out = weekly_series(codes, vd)
    out.update(available=True, issuer=issuer or None, codes=codes, generated_at=vd.get("generated_at"))
    return jsonify(out)


# ---------------------------------------------------------------- volume summary

def _window_codes(index, start):
    out = []
    for code, entry in (index.get("codes") or {}).items():
        if any((r.get("date") or "") >= start for r in entry.get("rows") or []) or \
                any((g[0] or "") >= start for g in entry.get("consolidated") or []):
            out.append(code)
    return out


def _latest_day(index):
    days = set(index.get("consolidated_dates") or [])
    for entry in (index.get("codes") or {}).values():
        if entry.get("latest"):
            days.add(entry["latest"])
    return max(days) if days else None


def compute_volume_summary(days=7):
    index = trades_recent.load_trades_recent()
    if index is None:
        return {"available": False, "reason": "Índice de trades da B3 indisponível."}
    vd = load_volume_daily()
    generation = (index.get("generated_at"), (vd or {}).get("generated_at"), id(legacy.load_history("debenture")), days)
    cached = _summary_cache.get(generation)
    if cached is not None:
        return cached

    t0 = time.time()
    end = _latest_day(index)
    if not end:
        return {"available": False, "reason": "Sem negócios no índice."}
    start = (date_cls.fromisoformat(end) - timedelta(days=days - 1)).isoformat()
    directory = code_directory(vd)
    # Only debentures / CRI / CRA / NC (ANBIMA or B3 volume-daily); the B3 index
    # also has LF, COE, CFF... which are not issuer credit papers we compare.
    codes = [c for c in _window_codes(index, start) if c in directory]
    summary = trades_summary.build_summary(index, codes, lookback_days=days, include_trade_days=True)

    # Ex-intra per ticker over the days B3 classified (consolidated table); days
    # without classification count as unclassified volume (coverage < 100%).
    classified = _classified_ex_intra(summary)

    issuers = {}
    for row in summary.get("period", {}).get("rows", []) if summary.get("available") else []:
        if not row.get("has_trades") or not row.get("volume"):
            continue
        code = row["code"]
        info = directory.get(code)
        if info is None:
            continue
        key = info.issuer_key or f"code:{code}"
        it = issuers.get(key)
        if it is None:
            it = issuers[key] = {
                "key": key, "issuer": (info.issuer if info else None) or code,
                "asset_types": set(), "volume": 0.0, "volume_ex_intra": 0.0, "classified": 0.0,
                "trades": 0, "tickers": [], "_par": [0.0, 0.0], "_rates": {},
            }
        vol = row["volume"] or 0.0
        it["volume"] += vol
        ex, cls_vol = classified.get(code, (0.0, 0.0))
        it["volume_ex_intra"] += ex
        it["classified"] += cls_vol
        it["trades"] += row.get("trades") or 0
        it["tickers"].append([code, vol])
        if info and info.asset_type:
            it["asset_types"].add(info.asset_type)
        if row.get("pct_pu_par") is not None:
            it["_par"][0] += row["pct_pu_par"] * vol
            it["_par"][1] += vol
        if row.get("rate_avg") is not None:
            label = index_label(info.index) if info and info.index else "Outros"
            acc = it["_rates"].setdefault(label, [0.0, 0.0])
            acc[0] += row["rate_avg"] * vol
            acc[1] += vol

    rows = []
    labels = {}
    total_vol = sum(it["volume"] for it in issuers.values())
    for it in issuers.values():
        it["tickers"].sort(key=lambda kv: -kv[1])
        for label, (_, den) in it["_rates"].items():
            labels[label] = labels.get(label, 0.0) + den   # volume traded in each indexer
        rates = {label: num / den for label, (num, den) in it.pop("_rates").items() if den}
        par_num, par_den = it.pop("_par")
        rows.append({
            "key": it["key"],
            "issuer": it["issuer"],
            "asset_types": sorted(it["asset_types"]),
            "volume": it["volume"],
            "volume_ex_intra": it["volume_ex_intra"] if it["classified"] else None,
            "ex_intra_coverage_pct": it["classified"] / it["volume"] * 100.0 if it["volume"] else None,
            "trades": it["trades"],
            "tickers": len(it["tickers"]),
            "top_ticker": it["tickers"][0][0] if it["tickers"] else None,
            "rates": rates,
            "pct_pu_par": par_num / par_den if par_den else None,
            "share_pct": it["volume"] / total_vol * 100.0 if total_vol else None,
        })
    rows.sort(key=lambda r: -r["volume"])
    result = {
        "available": True,
        "days": days,
        "window_start": start,
        "window_end": end,
        "trading_days": summary.get("window_days") or [],
        "rate_labels": [l for l, _ in sorted(labels.items(), key=lambda kv: -kv[1])],
        "total_volume": total_vol,
        "rows": rows,
        "elapsed_ms": int((time.time() - t0) * 1000),
        "generated_at": index.get("generated_at"),
    }
    with _lock:
        _summary_cache[generation] = result
        while len(_summary_cache) > SUMMARY_CACHE_MAX:
            _summary_cache.pop(next(iter(_summary_cache)))
    return result


def _classified_ex_intra(summary):
    """code -> [ex-intra volume, classified volume] over the days B3 classified."""
    out = {}
    for block in summary.get("daily", []) if summary.get("available") else []:
        for r in block.get("rows", []):
            c = out.setdefault(r["code"], [0.0, 0.0])
            if r.get("volume_ex_intra") is not None:
                c[0] += r["volume_ex_intra"]
                c[1] += r.get("volume") or 0.0
    return out


def _days_arg():
    try:
        return max(1, min(int(request.args.get("days", "7")), 10))
    except ValueError:
        return 7


def volume_summary_route():
    result = compute_volume_summary(_days_arg())
    asset = request.args.get("asset", "all").strip().lower()
    if result.get("available") and asset in ("debenture", "cri/cra"):
        rows = [r for r in result["rows"] if asset in r["asset_types"]]
        total = sum(r["volume"] for r in rows)
        result = dict(result, rows=[dict(r, share_pct=(r["volume"] / total * 100.0 if total else None)) for r in rows],
                      total_volume=total)
    return jsonify(result)


def issuer_panel_route():
    key = request.args.get("key", "").strip()
    days = _days_arg()
    if not key:
        return jsonify({"available": False}), 400
    index = trades_recent.load_trades_recent()
    vd = load_volume_daily()
    directory = code_directory(vd)
    if key.startswith("code:"):
        codes = [key[5:].upper()]
    else:
        codes = sorted(c for c, info in directory.items() if info.issuer_key == key)
    if not codes:
        return jsonify({"available": False, "reason": "Emissor não encontrado."}), 404

    info0 = next((directory[c] for c in codes if c in directory), None)
    out = {"available": True, "key": key, "issuer": info0.issuer if info0 else codes[0], "days": days}

    traded = {}
    classified = {}
    if index is not None:
        summary = trades_summary.build_summary(index, codes, lookback_days=days, include_trade_days=True)
        if summary.get("available"):
            out["window_start"], out["window_end"] = summary["window_start"], summary["window_end"]
            total = dict(summary["period"]["total"])
            classified = _classified_ex_intra(summary)
            ex = sum(v[0] for v in classified.values())
            cls_vol = sum(v[1] for v in classified.values())
            total["volume_ex_intra"] = ex if cls_vol else None
            total["ex_intra_coverage_pct"] = cls_vol / total["volume"] * 100.0 if total.get("volume") else None
            out["total"] = total
            for row in summary["period"]["rows"]:
                traded[row["code"]] = row

    today = date_cls.today().isoformat()
    rows = []
    for code in codes:
        info = directory.get(code)
        row = traded.get(code) or {}
        maturity = _iso(info.maturity) if info else None
        if not row.get("has_trades") and maturity and maturity < today:
            continue  # matured and not traded: not a "principal emissão"
        rows.append({
            "code": code,
            "asset_type": info.asset_type if info else None,
            "index": index_label(info.index) if info and info.index else None,
            "maturity": maturity,
            "anbima_rate": info.last_rate if info else None,
            "anbima_pct_par": info.last_pct_par if info else None,
            "anbima_date": info.last_date if info else None,
            "volume": row.get("volume") if row.get("has_trades") else None,
            "volume_ex_intra": (classified.get(code, [0, 0])[0] if classified.get(code, [0, 0])[1] else None)
            if row.get("has_trades") else None,
            "ex_intra_coverage_pct": (classified.get(code, [0, 0])[1] / row["volume"] * 100.0)
            if row.get("has_trades") and row.get("volume") else None,
            "trades": row.get("trades") if row.get("has_trades") else None,
            "rate_avg": row.get("rate_avg") if row.get("has_trades") else None,
            "pct_pu_par": row.get("pct_pu_par") if row.get("has_trades") else None,
            "share_pct": row.get("share_pct") if row.get("has_trades") else None,
        })
    rows.sort(key=lambda r: (r["volume"] is None, -(r["volume"] or 0), r["maturity"] or "9999", r["code"]))
    out["rows"] = rows
    out["weekly"] = weekly_series(codes, vd) if vd else None
    return jsonify(out)


def _iso(value):
    s = str(value or "").strip()
    if len(s) == 10 and s[2] == "/" and s[5] == "/":
        return f"{s[6:]}-{s[3:5]}-{s[:2]}"
    return s or None
