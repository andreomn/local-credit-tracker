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
    """
    52 weeks (Monday-Friday) of EX-INTRA volume, ending on the week of the last
    day in volume-daily. Weeks before the first day B3 classified are null.
    Volume B3 did not classify (no consolidated data for that ticker/day) is
    not counted and is reported as "unclassified_volume".
    """
    if not vd or vd.get("format") != "volume-daily-v2":
        return {"weeks": [], "coverage_start": None, "last_date": None, "by_code": [],
                "reason": "Volume ex-intra ainda sendo calculado pelo job da B3."}
    dates = vd.get("dates") or []
    classified = vd.get("classified_dates") or []
    if not dates or not classified:
        return {"weeks": [], "coverage_start": None, "last_date": None, "by_code": []}
    last = date_cls.fromisoformat(dates[-1])
    coverage_start = classified[0]
    first_week = _monday(last) - timedelta(weeks=weeks - 1)
    buckets = []
    for i in range(weeks):
        start = first_week + timedelta(weeks=i)
        end = start + timedelta(days=4)
        covered = end.isoformat() >= coverage_start
        buckets.append({
            "week_start": start.isoformat(), "week_end": end.isoformat(),
            "volume": 0.0 if covered else None, "trades": 0 if covered else None,
            "tickers": 0 if covered else None, "unclassified_volume": 0.0 if covered else None,
            "partial": start.isoformat() < coverage_start <= end.isoformat(),
            "_codes": set(),
        })
    by_code = {}
    series = vd.get("codes") or {}
    for code in codes:
        for day, vol_ex, qty_ex, n_ex, vol_trades in series.get(code, []):
            d = date_cls.fromisoformat(day)
            i = (_monday(d) - first_week).days // 7
            if not (0 <= i < weeks) or buckets[i]["volume"] is None:
                continue
            b = buckets[i]
            if vol_ex is None:
                b["unclassified_volume"] += vol_trades or 0.0
                continue
            b["volume"] += vol_ex
            b["trades"] += int(n_ex or 0)
            if vol_ex > 0:
                b["_codes"].add(code)
                by_code[code] = by_code.get(code, 0.0) + vol_ex
    for b in buckets:
        if b["volume"] is not None:
            b["tickers"] = len(b["_codes"])
        del b["_codes"]
    top = sorted(by_code.items(), key=lambda kv: -kv[1])
    return {"weeks": buckets, "coverage_start": coverage_start, "last_date": dates[-1],
            "by_code": [[c, v] for c, v in top], "basis": "ex-intra"}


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
    out.update(available=bool(out["weeks"]), issuer=issuer or None, codes=codes, generated_at=vd.get("generated_at"))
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

    # Everything is EX-INTRA (B3 consolidated classification). Volume of
    # tickers/days B3 did not classify is excluded and reported separately.
    ex = ex_intra_by_code(summary)

    issuers = {}
    unclassified_total = 0.0
    unclassified_days = set()
    for code, c in ex.items():
        info = directory.get(code)
        if info is None:
            continue
        unclassified_total += c["unclassified"]
        unclassified_days |= c["unclassified_days"]
        key = info.issuer_key or f"code:{code}"
        it = issuers.get(key)
        if it is None:
            it = issuers[key] = {
                "key": key, "issuer": info.issuer or code, "asset_types": set(),
                "volume": 0.0, "trades": 0, "tickers": [], "unclassified": 0.0,
                "_par": [0.0, 0.0], "_rates": {},
            }
        it["unclassified"] += c["unclassified"]
        if c["vol"] <= 0:
            continue
        it["volume"] += c["vol"]
        it["trades"] += c["trades"]
        it["tickers"].append([code, c["vol"]])
        if info.asset_type:
            it["asset_types"].add(info.asset_type)
        it["_par"][0] += c["par"][0]
        it["_par"][1] += c["par"][1]
        if c["rate"][1]:
            label = index_label(info.index) if info.index else "Outros"
            acc = it["_rates"].setdefault(label, [0.0, 0.0])
            acc[0] += c["rate"][0]
            acc[1] += c["rate"][1]

    rows = []
    labels = {}
    total_vol = sum(it["volume"] for it in issuers.values())
    for it in issuers.values():
        if it["volume"] <= 0:
            continue
        it["tickers"].sort(key=lambda kv: -kv[1])
        for label, (_, den) in it["_rates"].items():
            labels[label] = labels.get(label, 0.0) + den
        rows.append({
            "key": it["key"],
            "issuer": it["issuer"],
            "asset_types": sorted(it["asset_types"]),
            "volume": it["volume"],
            "trades": it["trades"],
            "tickers": len(it["tickers"]),
            "top_ticker": it["tickers"][0][0],
            "rates": {label: num / den for label, (num, den) in it["_rates"].items() if den},
            "pct_pu_par": _ratio(it["_par"]),
            "share_pct": it["volume"] / total_vol * 100.0 if total_vol else None,
            "unclassified_volume": it["unclassified"],
        })
    rows.sort(key=lambda r: -r["volume"])
    result = {
        "available": True,
        "days": days,
        "window_start": start,
        "window_end": end,
        "trading_days": summary.get("window_days") or [],
        "basis": "ex-intra",
        "rate_labels": [l for l, _ in sorted(labels.items(), key=lambda kv: -kv[1])],
        "total_volume": total_vol,
        "unclassified_volume": unclassified_total,
        "unclassified_days": sorted(d for d in unclassified_days if d),
        "rows": rows,
        "elapsed_ms": int((time.time() - t0) * 1000),
        "generated_at": index.get("generated_at"),
    }
    with _lock:
        _summary_cache[generation] = result
        while len(_summary_cache) > SUMMARY_CACHE_MAX:
            _summary_cache.pop(next(iter(_summary_cache)))
    return result


def ex_intra_by_code(summary):
    """
    Per ticker, over the days of the summary window, using only what B3
    classified (consolidated table):
      vol / trades / quantity  -> ex-intra (every group but INTRAGRUPO)
      rate, par                -> volume-weighted ex-intra average rate / % PU Par
      unclassified             -> volume of days B3 did not classify (excluded)
    """
    out = {}
    for block in summary.get("daily", []) if summary.get("available") else []:
        day = block.get("date")
        for r in block.get("rows", []):
            if not r.get("has_trades"):
                continue
            c = out.setdefault(r["code"], {"vol": 0.0, "trades": 0, "rate": [0.0, 0.0], "par": [0.0, 0.0],
                                           "unclassified": 0.0, "unclassified_days": set()})
            ve = r.get("volume_ex_intra")
            if ve is None:
                c["unclassified"] += r.get("volume") or 0.0
                c["unclassified_days"].add(day)
                continue
            c["vol"] += ve
            c["trades"] += r.get("trades_ex_intra") or 0
            if ve > 0 and r.get("rate_ex_intra") is not None:
                c["rate"][0] += r["rate_ex_intra"] * ve
                c["rate"][1] += ve
            if ve > 0 and r.get("pct_pu_par_ex_intra") is not None:
                c["par"][0] += r["pct_pu_par_ex_intra"] * ve
                c["par"][1] += ve
    return out


def _ratio(pair):
    return pair[0] / pair[1] if pair[1] else None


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

    ex = {}
    if index is not None:
        summary = trades_summary.build_summary(index, codes, lookback_days=days, include_trade_days=True)
        if summary.get("available"):
            out["window_start"], out["window_end"] = summary["window_start"], summary["window_end"]
            ex = ex_intra_by_code(summary)
    total_vol = sum(c["vol"] for c in ex.values())
    out["total"] = {
        "volume": total_vol,
        "trades": sum(c["trades"] for c in ex.values()),
        "pct_pu_par": _ratio([sum(c["par"][0] for c in ex.values()), sum(c["par"][1] for c in ex.values())]),
        "unclassified_volume": sum(c["unclassified"] for c in ex.values()),
        "unclassified_days": sorted({d for c in ex.values() for d in c["unclassified_days"] if d}),
    }
    rates = {}
    for code, c in ex.items():
        info = directory.get(code)
        if c["rate"][1]:
            label = index_label(info.index) if info and info.index else "Outros"
            acc = rates.setdefault(label, [0.0, 0.0])
            acc[0] += c["rate"][0]
            acc[1] += c["rate"][1]
    out["total"]["rates"] = {l: n / d for l, (n, d) in sorted(rates.items(), key=lambda kv: -kv[1][1]) if d}

    today = date_cls.today().isoformat()
    rows = []
    for code in codes:
        info = directory.get(code)
        c = ex.get(code)
        traded = bool(c and c["vol"] > 0)
        maturity = _iso(info.maturity) if info else None
        if not traded and not (c and c["unclassified"]) and maturity and maturity < today:
            continue  # matured and not traded: not a "principal emissão"
        rows.append({
            "code": code,
            "asset_type": info.asset_type if info else None,
            "index": index_label(info.index) if info and info.index else None,
            "maturity": maturity,
            "anbima_rate": info.last_rate if info else None,
            "anbima_pct_par": info.last_pct_par if info else None,
            "anbima_date": info.last_date if info else None,
            "volume": c["vol"] if traded else None,
            "trades": c["trades"] if traded else None,
            "rate_avg": _ratio(c["rate"]) if traded else None,
            "pct_pu_par": _ratio(c["par"]) if traded else None,
            "share_pct": c["vol"] / total_vol * 100.0 if traded and total_vol else None,
            "unclassified_volume": c["unclassified"] if c else None,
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
