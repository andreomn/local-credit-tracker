"""
Ticker detail panel: job per-ticker trade files, /ticker-detail and the SND parsers.

    python -m unittest tests.test_ticker_detail -v
"""
import json
import unittest
from pathlib import Path

from tests.test_trades_recent import app_service, job, trades_recent  # noqa: F401  (stubs GCS)
from tests import test_trades_summary as ts
from services import ticker_detail

FIX = Path(__file__).resolve().parent / "fixtures"


def with_instrument(historico, instrument="DEB"):
    out = {}
    for day, rows in historico.items():
        out[day] = [dict(r, **{"Instrumento financeiro": instrument}) for r in rows]
    return out


class JobByCodeTest(unittest.TestCase):
    def test_build_trades_by_code(self):
        hist = with_instrument(ts.HISTORICO)
        cancelled = dict(hist[ts.DAY][0], **{"Situação negócio": "Cancelado", "Cód. identificador do negócio": "#1"})
        duplicate = dict(hist[ts.DAY][0])
        other = dict(hist[ts.DAY][0], **{"Instrumento financeiro": "CDB", "Código IF": "CDB123"})
        hist[ts.DAY] += [cancelled, duplicate, other]

        by_code = job.build_trades_by_code(hist)
        self.assertNotIn("CDB123", by_code)
        hapv19 = by_code["HAPV19"]
        self.assertEqual(len(hapv19), 4)  # cancelled dropped, duplicate id deduped
        self.assertEqual(hapv19[0][6], "15:05:39")  # newest first (same day, by time)
        date_, qty, price, rate, vol, settle, hhmm, origin, cod_id = hapv19[-1]
        self.assertEqual((date_, qty), (ts.DAY, 1123))
        self.assertAlmostEqual(rate, 11.425)
        self.assertEqual(settle, "2026-11-27")
        self.assertEqual(cod_id, "#1011956209")
        self.assertEqual([r[0] for r in by_code["HAPVA0"]], [ts.DAY, ts.DAY, "2026-11-20"])


class TickerDetailRouteTest(unittest.TestCase):
    def setUp(self):
        from app import app
        self.client = app.test_client()
        self.hist = {
            "HAPV19": [
                {"date": "2026-11-26", "issuer": "HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", "index": "DI+",
                 "maturity_date": "2032-05-16", "taxa_indicativa": 1.30, "pu": 698.0, "brl_cents": 99.5,
                 "type": "debenture"},
                {"date": "2026-11-25", "issuer": "HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", "index": "DI+",
                 "maturity_date": "2032-05-16", "taxa_indicativa": 1.31, "pu": 697.0, "brl_cents": 99.4,
                 "type": "debenture"},
                {"date": "2026-11-27", "issuer": "HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", "index": "DI+",
                 "maturity_date": "16/05/2032", "taxa_indicativa": None, "pu": 699.0, "brl_cents": 99.6,
                 "type": "debenture"},
            ]
        }
        by_code = job.build_trades_by_code(with_instrument(ts.HISTORICO))
        self.payload = {"code": "HAPV19", "generated_at": "2026-11-28T22:00:00-03:00",
                        "rows": json.loads(json.dumps(by_code["HAPV19"]))}
        self._orig = (app_service.load_history, ticker_detail.load_trades_by_code,
                      trades_recent.load_trades_recent)
        app_service.load_history = lambda asset_class="debenture", force=False: (
            self.hist if asset_class == "debenture" else {})
        ticker_detail.load_trades_by_code = lambda code: self.payload if code == "HAPV19" else None
        built = job.build_trades_recent_index(ts.HISTORICO, consolidated_by_date=ts.CONSOLIDATED)
        index = trades_recent.parse_trades_recent_index(json.loads(json.dumps(built)))
        trades_recent.load_trades_recent = lambda force=False: index

    def tearDown(self):
        (app_service.load_history, ticker_detail.load_trades_by_code,
         trades_recent.load_trades_recent) = self._orig

    def test_detail(self):
        r = self.client.get("/ticker-detail?code=hapv19")
        self.assertEqual(r.status_code, 200)
        d = r.get_json()
        self.assertEqual(d["info"]["code"], "HAPV19")
        self.assertEqual(d["info"]["asset_type"], "debenture")
        self.assertEqual(d["info"]["last_date"], "2026-11-27")
        self.assertEqual((d["info"]["last_rate"], d["info"]["last_rate_date"]), (1.30, "2026-11-26"))
        self.assertEqual(d["info"]["maturity_date"], "2032-05-16")
        self.assertAlmostEqual(d["info"]["last_pu_par"], 699.0 * 100 / 99.6)
        self.assertEqual([row[0] for row in d["history"]["rows"]], ["2026-11-25", "2026-11-26", "2026-11-27"])

        t = d["trades"]
        self.assertEqual(t["source"], "b3_by_code")
        self.assertEqual(t["total"], 4)
        par = 699.0 * 100 / 99.6  # PU Par of the same day (27/11)
        self.assertAlmostEqual(t["rows"][0]["pct_par"], 699.112266 / par * 100)
        day = t["daily"][0]
        self.assertEqual((day["date"], day["n"], day["quantity"]), (ts.DAY, 4, 3566))
        self.assertAlmostEqual(day["volume"], 785337.26 + 785088.26 + 461460.24 + 461414.1)
        self.assertAlmostEqual(day["min_price"], 699.099078)
        self.assertTrue(d["summary"]["available"])

    def test_fallback_to_recent_index(self):
        ticker_detail.load_trades_by_code = lambda code: None
        d = self.client.get("/ticker-detail?code=HAPV19").get_json()
        self.assertEqual(d["trades"]["source"], "b3_recent")
        self.assertEqual(d["trades"]["total"], 4)

    def test_unknown_and_invalid(self):
        self.assertEqual(self.client.get("/ticker-detail?code=ZZZZ99").status_code, 404)
        self.assertEqual(self.client.get("/ticker-detail?code=../x").status_code, 400)

    def test_events_not_available_for_cricra(self):
        d = self.client.get("/ticker-events?code=CRI123&asset_type=cri/cra").get_json()
        self.assertFalse(d["available"])


class ByCodeCacheTest(unittest.TestCase):
    def test_cache_invalidated_when_trades_recent_reloads(self):
        calls = []
        gen = {"v": "2026-12-03T19:20:00"}
        orig = (trades_recent.load_trades_recent, ticker_detail.storage.Client)

        class _Blob:
            def download_as_bytes(self):
                calls.append(1)
                return json.dumps({"rows": [], "generated_at": gen["v"]}).encode()

        class _Client:
            def bucket(self, name):
                return type("B", (), {"blob": lambda self, n: _Blob()})()

        try:
            trades_recent.load_trades_recent = lambda force=False: {"generated_at": gen["v"], "codes": {}}
            ticker_detail.storage.Client = _Client
            ticker_detail._by_code_cache.clear()
            ticker_detail.load_trades_by_code("HAPV15")
            ticker_detail.load_trades_by_code("HAPV15")
            self.assertEqual(len(calls), 1)          # cached
            gen["v"] = "2026-12-03T22:50:00"         # site refreshed after a new job run
            p = ticker_detail.load_trades_by_code("HAPV15")
            self.assertEqual(len(calls), 2)
            self.assertEqual(p["generated_at"], "2026-12-03T22:50:00")
        finally:
            trades_recent.load_trades_recent, ticker_detail.storage.Client = orig
            ticker_detail._by_code_cache.clear()


class SndParsersTest(unittest.TestCase):
    def test_characteristics(self):
        sections = ticker_detail.parse_snd_characteristics((FIX / "snd_caracteristicas_HAPV19.html").read_text())
        by_label = {s["label"]: s for s in sections}
        datas = dict(by_label["Datas"]["fields"])
        self.assertEqual(datas["Emissão"], "16/05/2025")
        self.assertEqual(datas["Vencimento"], "16/05/2032")
        self.assertEqual(dict(by_label["Ativo"]["fields"])["ISIN"], "BRHAPVDBS0D2")
        self.assertEqual(by_label["Registro CVM da Emissão"]["fields"], [])
        self.assertEqual(by_label["Registro CVM da Emissão"]["text"], "AUT/DEB/PRI/2025/365 em 15/05/2025")
        self.assertEqual(by_label["Deb. Incent. (Lei 12.431)"]["text"], "Não")
        rem = dict(by_label["Remuneração"]["fields"])
        self.assertEqual(rem["Tipo de Remuneração"], "DI")
        self.assertIn("Critério para Índice", rem)
        juros = dict(by_label["Taxa de Juros/Spread"]["fields"])
        self.assertEqual((juros["Taxa"], juros["Cada"], juros["Unidade"], juros["Carência"]),
                         ("1,0500", "6", "MES", "16/11/2025"))
        self.assertEqual(dict(by_label["Valores"]["fields"])["Nominal na Emissão: : R$"], "1.000,000000")

    def test_agenda(self):
        events = ticker_detail.parse_snd_agenda((FIX / "snd_agenda_ARSN11.html").read_text())
        self.assertEqual(len(events), 3)
        self.assertEqual(events[1], {"event_date": "2027-01-01", "payment_date": "2027-01-04",
                                     "event": "Amortização", "remuneration": "VNA VAR/UNIF",
                                     "rate": 2.1666, "liquidated": ""})

    def test_paid_events(self):
        events = ticker_detail.parse_snd_paid_events((FIX / "snd_pudeeventos_HAPV19.html").read_text())
        self.assertEqual([e["payment_date"] for e in events], ["2026-11-16", "2026-05-18"])
        self.assertAlmostEqual(events[0]["pu_event"], 73.190606)
        self.assertEqual(events[0]["settlement"], "LIQUIDADO")


if __name__ == "__main__":
    unittest.main()
