"""
Per-ticker summary of recent secondary-market activity (B3 Trades tab).

Source of each number:
- Quantity, volume, number of trades, min/max/average PU, last PU and the
  intragrupo / extragrupo split come from the B3 BDI table "Negociação
  consolidada" (ConsolidatedRecords), stored by the b3-trades job in
  trades-recent.json ("c" per ticker). "Vol. ex-intra" = volume of every group
  whose "Classificação do negócio" is not INTRAGRUPO.
- "Taxa média" is the volume-weighted "Taxa negócio" of the identified trades
  ("Negócio a negócio"). B3 does not flag intragrupo trade by trade, so
  "Taxa ex-intra" weights each trade by the ex-intra share of its
  (day, settlement date) consolidated group.
- "% PU Par" = PU / PU Par, with PU Par = ANBIMA PU / (ANBIMA % PU Par / 100)
  on the settlement date (or the latest ANBIMA date before it, up to 10 days).
- "Var. vs últ. neg." = B3 "Oscilação" when published, otherwise the last PU of
  the day against the last PU of the previous trading day with trades.

Tickers missing from the consolidated table (e.g. some CRI/CRA) fall back to the
identified trades of the day; for them the intragrupo split is unknown (None).
"""
import time
from datetime import date as date_cls, timedelta

from flask import jsonify, request

from . import app_service as legacy
from . import trades_recent

PU_PAR_MAX_GAP_DAYS = 10


def _pu_par_lookup():
    """Returns f(code, date_str) -> PU Par (R$) using the ANBIMA history already in memory."""
    histories = [legacy.load_history(asset_class="debenture"), legacy.load_history(asset_class="cricra")]
    cache = {}

    def series_for(code):
        if code not in cache:
            points = []
            for hist in histories:
                for p in hist.get(code, []) or []:
                    pu, pct = p.get("pu"), p.get("brl_cents")
                    if p.get("date") and pu and pct:
                        try:
                            points.append((p["date"], float(pu) * 100.0 / float(pct)))
                        except (TypeError, ValueError, ZeroDivisionError):
                            pass
            points.sort()
            cache[code] = points
        return cache[code]

    def lookup(code, date_str):
        if not date_str:
            return None
        best = None
        for d, value in series_for(code):
            if d <= date_str:
                best = (d, value)
            else:
                break
        if not best:
            return None
        gap = (date_cls.fromisoformat(date_str) - date_cls.fromisoformat(best[0])).days
        return best[1] if gap <= PU_PAR_MAX_GAP_DAYS else None

    return lookup


class _Acc:
    """Accumulates one ticker (or the total) over one day or the whole period."""

    def __init__(self):
        self.qty = 0.0
        self.vol = 0.0
        self.qty_ex = 0.0
        self.vol_ex = 0.0
        self.ex_known = True
        self.n = 0
        self.n_ex = 0
        self.days = set()
        self.pu_min = None
        self.pu_max = None
        self.par_num = self.par_den = 0.0
        self.par_ex_num = self.par_ex_den = 0.0
        self.rate_num = self.rate_den = 0.0
        self.rate_ex_num = self.rate_ex_den = 0.0
        self.last = None  # (date, pu, var)

    def merge(self, o):
        self.qty += o.qty
        self.vol += o.vol
        self.qty_ex += o.qty_ex
        self.vol_ex += o.vol_ex
        self.ex_known = self.ex_known and o.ex_known
        self.n += o.n
        self.n_ex += o.n_ex
        self.days |= o.days
        for attr, fn in (("pu_min", min), ("pu_max", max)):
            a, b = getattr(self, attr), getattr(o, attr)
            setattr(self, attr, b if a is None else (a if b is None else fn(a, b)))
        for attr in ("par_num", "par_den", "par_ex_num", "par_ex_den",
                     "rate_num", "rate_den", "rate_ex_num", "rate_ex_den"):
            setattr(self, attr, getattr(self, attr) + getattr(o, attr))
        if o.last and (not self.last or o.last[0] >= self.last[0]):
            self.last = o.last

    def to_row(self, code=None, total_vol=None, totals=False):
        def ratio(a, b, k=1.0):
            return a / b * k if b else None

        has_trades = self.n > 0 or self.qty > 0
        row = {
            "code": code,
            "has_trades": has_trades,
            "quantity": self.qty if has_trades else None,
            "volume": self.vol if has_trades else None,
            "volume_ex_intra": (self.vol_ex if self.ex_known else None) if has_trades else None,
            "trades": self.n if has_trades else None,
            "trades_ex_intra": (self.n_ex if self.ex_known else None) if has_trades else None,
            "days": len(self.days) if has_trades else None,
            "pu_avg": None if totals else ratio(self.vol, self.qty),
            "pu_avg_ex_intra": None if (totals or not self.ex_known) else ratio(self.vol_ex, self.qty_ex),
            "pct_pu_par": ratio(self.par_num, self.par_den, 100.0),
            "pct_pu_par_ex_intra": ratio(self.par_ex_num, self.par_ex_den, 100.0) if self.ex_known else None,
            "rate_avg": ratio(self.rate_num, self.rate_den),
            "rate_ex_intra": ratio(self.rate_ex_num, self.rate_ex_den) if self.ex_known else None,
            "pu_min": None if totals else self.pu_min,
            "pu_max": None if totals else self.pu_max,
            "last_pu": None if totals or not self.last else self.last[1],
            "last_date": None if totals or not self.last else self.last[0],
            "var_last_pct": None if totals or not self.last else self.last[2],
            "share_pct": ratio(self.vol, total_vol, 100.0) if (has_trades and total_vol) else None,
        }
        return row


def _day_from_consolidated(groups, trade_rows, settlements, pu_par, code):
    """groups: consolidated rows of one ticker and day."""
    acc = _Acc()
    share_by_settle = {}
    for (day, settle, qty, vol, n, cls, pmin, pavg, pmax, close, osc, prev_d, prev_c) in groups:
        qty, vol, n = qty or 0.0, vol or 0.0, int(n or 0)
        intra = (cls or "").upper() == "INTRAGRUPO"
        acc.qty += qty
        acc.vol += vol
        acc.n += n
        if not intra:
            acc.qty_ex += qty
            acc.vol_ex += vol
            acc.n_ex += n
        acc.days.add(day)
        for attr, val, fn in (("pu_min", pmin, min), ("pu_max", pmax, max)):
            if val:
                cur = getattr(acc, attr)
                setattr(acc, attr, val if cur is None else fn(cur, val))
        par = pu_par(code, settle or day)
        if par and qty:
            acc.par_num += vol
            acc.par_den += qty * par
            if not intra:
                acc.par_ex_num += vol
                acc.par_ex_den += qty * par
        tot, ex = share_by_settle.get(settle, (0.0, 0.0))
        share_by_settle[settle] = (tot + vol, ex + (0.0 if intra else vol))
        if osc is not None:
            var = osc
        elif close and prev_c:
            var = (close / prev_c - 1.0) * 100.0
        else:
            var = None
        if close:
            acc.last = (day, close, var)

    day_tot = sum(t for t, _ in share_by_settle.values())
    day_ex = sum(e for _, e in share_by_settle.values())
    for row, settle in zip(trade_rows, settlements):
        rate, vol = row.get("rate"), row.get("financial_volume")
        if rate is None or not vol:
            continue
        acc.rate_num += rate * vol
        acc.rate_den += vol
        tot, ex = share_by_settle.get(settle, (day_tot, day_ex))
        share = ex / tot if tot else 0.0
        acc.rate_ex_num += rate * vol * share
        acc.rate_ex_den += vol * share
    return acc


def _day_from_trades(day, trade_rows, settlements, pu_par, code):
    """Fallback for tickers absent from the consolidated table: intragrupo split unknown."""
    acc = _Acc()
    acc.ex_known = False
    for row, settle in zip(trade_rows, settlements):
        qty, price, vol, rate = row.get("quantity"), row.get("price"), row.get("financial_volume"), row.get("rate")
        if not qty or not vol:
            continue
        acc.qty += qty
        acc.vol += vol
        acc.n += 1
        acc.days.add(day)
        if price:
            acc.pu_min = price if acc.pu_min is None else min(acc.pu_min, price)
            acc.pu_max = price if acc.pu_max is None else max(acc.pu_max, price)
        par = pu_par(code, settle or day)
        if par:
            acc.par_num += vol
            acc.par_den += qty * par
        if rate is not None:
            acc.rate_num += rate * vol
            acc.rate_den += vol
    return acc


def _dedupe_by_identifier(rows, settlements):
    seen, out_r, out_s = set(), [], []
    for row, settle in zip(rows, settlements):
        key = str(row.get("cod_identificador") or "").strip()
        if not key or key == "-" or key in seen:
            continue
        seen.add(key)
        out_r.append(row)
        out_s.append(settle)
    return out_r, out_s


def _trade_dates(index):
    """Every date with identified trades in the index (cached on the index dict)."""
    cached = index.get("_trade_dates")
    if cached is None:
        found = set()
        for entry in (index.get("codes") or {}).values():
            for row in entry.get("rows") or []:
                if row.get("date"):
                    found.add(row["date"])
        cached = index["_trade_dates"] = sorted(found)
    return cached


def build_summary(index, codes, pu_par=None, lookback_days=None, include_trade_days=False):
    """
    include_trade_days: also count days that have identified trades but no
    consolidated file (e.g. B3 consolidated table unavailable that day); those
    days use the trade-by-trade fallback (intragrupo split unknown).
    """
    lookback_days = lookback_days or legacy.TRADES_LOOKBACK_DAYS
    cons_dates = sorted(index.get("consolidated_dates") or [])
    all_dates = sorted(set(cons_dates) | set(_trade_dates(index))) if include_trade_days else cons_dates
    if not all_dates:
        return {"available": False}

    end = all_dates[-1]
    start = (date_cls.fromisoformat(end) - timedelta(days=lookback_days - 1)).isoformat()
    window_days = [d for d in all_dates if start <= d <= end]
    pu_par = pu_par or _pu_par_lookup()

    safe_codes = []
    for c in codes:
        c = str(c or "").strip().upper()
        if c and c not in safe_codes:
            safe_codes.append(c)

    per_code_period = {}
    per_day = {d: {} for d in window_days}
    last_known = {}

    for code in safe_codes:
        entry = index["codes"].get(code) or {}
        groups_by_day = {}
        for g in entry.get("consolidated") or []:
            if g[0] in per_day:
                groups_by_day.setdefault(g[0], []).append(g)
        rows, settles = _dedupe_by_identifier(entry.get("rows") or [], entry.get("settlements") or [])
        trades_by_day = {}
        for row, settle in zip(rows, settles):
            if row.get("date") in per_day:
                r_list, s_list = trades_by_day.setdefault(row["date"], ([], []))
                r_list.append(row)
                s_list.append(settle)

        period = _Acc()
        for day in window_days:
            t_rows, t_settles = trades_by_day.get(day, ([], []))
            if day in groups_by_day:
                acc = _day_from_consolidated(groups_by_day[day], t_rows, t_settles, pu_par, code)
            elif t_rows:
                acc = _day_from_trades(day, t_rows, t_settles, pu_par, code)
                lp = entry.get("last_price")
                if lp and lp[0] == day:
                    acc.last = (day, lp[1], None)
            else:
                continue
            per_day[day][code] = acc
            period.merge(acc)
        per_code_period[code] = period
        if entry.get("last_price"):
            last_known[code] = entry["last_price"]

    def table(accs_by_code, include_idle):
        total = _Acc()
        partial = False
        for acc in accs_by_code.values():
            total.merge(acc)
            if (acc.n or acc.qty) and not acc.ex_known:
                partial = True
        # Total ex-intra: sum over tickers whose intragrupo split is known.
        total.ex_known = any((a.n or a.qty) and a.ex_known for a in accs_by_code.values())
        rows = []
        for code, acc in accs_by_code.items():
            if acc.n == 0 and acc.qty == 0 and not include_idle:
                continue
            row = acc.to_row(code=code, total_vol=total.vol)
            if not row["has_trades"] and code in last_known:
                row["last_date"], row["last_pu"] = last_known[code]
            rows.append(row)
        rows.sort(key=lambda r: (not r["has_trades"], -(r["volume"] or 0), r["code"]))
        total_row = total.to_row(code="TOTAL", total_vol=total.vol, totals=True)
        total_row["ex_intra_partial"] = partial and total.ex_known
        return {"rows": rows, "total": total_row}

    daily = []
    for day in sorted(window_days, reverse=True):
        accs = per_day[day]
        block = table(accs, include_idle=False)
        block["date"] = day
        block["no_trades"] = [c for c in safe_codes if c not in accs]
        daily.append(block)

    return {
        "available": True,
        "window_start": start,
        "window_end": end,
        "window_days": window_days,
        "period": table(per_code_period, include_idle=True),
        "daily": daily,
    }


def trades_summary_route():
    code = request.args.get("code", "").strip().upper()
    issuer_query = request.args.get("issuer", "").strip()
    if not code and not issuer_query:
        return jsonify({"available": False})

    index = trades_recent.load_trades_recent()
    if index is None:
        return jsonify({"available": False})

    try:
        t0 = time.time()
        codes = legacy.find_codes_for_issuer(issuer_query) if issuer_query else [code]
        summary = build_summary(index, codes, include_trade_days=True)
        summary["codes"] = codes
        summary["issuer"] = issuer_query or None
        print(f"Resumo de trades para {issuer_query or code}: {len(codes)} ticker(s) em {time.time() - t0:.2f}s")
        return jsonify(summary)
    except Exception as e:
        print(f"Erro no resumo de trades para {issuer_query or code}: {e}")
        return jsonify({"available": False, "error": str(e)}), 500
