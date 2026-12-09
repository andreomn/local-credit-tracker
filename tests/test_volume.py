"""
Weekly issuer volume and Volume Summary (issuer ranking + issuer panel).

    python -m unittest tests.test_volume -v
"""
import json
import unittest

from tests.test_trades_recent import app_service, job, trades_recent  # noqa: F401  (stubs GCS)
from tests import test_trades_summary as ts
from services import volume


def point(date, issuer, index="CDI", rate=1.2, pu=700.0, pct=99.0, maturity="2032-05-16"):
    return {"date": date, "issuer": issuer, "index": index, "taxa_indicativa": rate, "pu": pu,
            "brl_cents": pct, "maturity_date": maturity, "type": "debenture"}


HIST = {
    "HAPV19": [point("2026-11-26", "HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", pu=699.0, pct=99.6)],
    "HAPV18": [point("2026-11-26", "Hapvida Participações e Investimentos S.A.", index="IPCA", rate=7.5,
                     pu=660.0, pct=99.2)],
    "HAPVA0": [point("2026-11-26", "HAPVIDA PARTICIPACOES E INVESTIMENTOS SA", pu=700.0, pct=99.4)],
    "HAPV11": [point("2026-11-26", "HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", maturity="2020-01-01")],
    "BCBF16": [point("2026-11-26", "BRF S.A.", pu=316.0, pct=98.0)],
}

VD = {
    "format": "volume-daily-v2",
    "generated_at": "2026-11-27T22:30:00-03:00",
    "dates": ["2025-12-01", "2026-11-20", "2026-11-27"],
    "classified_dates": ["2025-12-01", "2026-11-27"],
    # [date, vol_ex_intra, qty_ex_intra, trades_ex_intra, vol_trades]
    "codes": {
        "HAPV19": [["2025-12-01", 100.0, 1, 1, 100.0], ["2026-11-27", 223727.1, 320, 2, 2493299.86]],
        "HAPVA0": [["2026-11-20", None, None, None, 918676.0], ["2026-11-27", 0.0, 0, 0, 1914286.52]],
        "BCBF16": [["2026-11-27", None, None, None, 1453692.33]],
        "CRA9": [["2026-11-27", 5000.0, 5, 1, 5000.0]],
    },
    "names": {"HAPV19": ["HAPVIDA PARTICIPACOES E INVESTIMENTOS S.A.", "DEB"], "CRA9": ["ECO SEC", "CRA"]},
}


class VolumeTestBase(unittest.TestCase):
    def setUp(self):
        from app import app
        self.client = app.test_client()
        built = job.build_trades_recent_index(ts.HISTORICO, consolidated_by_date=ts.CONSOLIDATED)
        index = trades_recent.parse_trades_recent_index(json.loads(json.dumps(built)))
        self._orig = (app_service.load_history, trades_recent.load_trades_recent, volume.load_volume_daily)
        app_service.load_history = lambda asset_class="debenture", force=False: HIST if asset_class == "debenture" else {}
        trades_recent.load_trades_recent = lambda force=False: index
        volume.load_volume_daily = lambda force=False: VD
        volume._summary_cache.clear()
        app_service._issuer_index.clear()
        app_service._canonical_cache["ids"] = None

    def tearDown(self):
        app_service.load_history, trades_recent.load_trades_recent, volume.load_volume_daily = self._orig
        volume._summary_cache.clear()
        app_service._issuer_index.clear()
        app_service._canonical_cache["ids"] = None


class WeeklyVolumeTest(VolumeTestBase):
    def test_weekly_is_ex_intra(self):
        d = self.client.get("/issuer-weekly-volume?issuer=Hapvida").get_json()
        self.assertTrue(d["available"])
        self.assertEqual(d["basis"], "ex-intra")
        self.assertIn("HAPV19", d["codes"])
        self.assertIn("HAPVA0", d["codes"])
        self.assertNotIn("BCBF16", d["codes"])
        weeks = d["weeks"]
        self.assertEqual(len(weeks), 52)
        last = weeks[-1]
        self.assertEqual((last["week_start"], last["week_end"]), ("2026-11-23", "2026-11-27"))
        self.assertAlmostEqual(last["volume"], 223727.1)          # HAPVA0 was all intragrupo
        self.assertEqual((last["trades"], last["tickers"]), (2, 1))
        self.assertEqual(weeks[-2]["volume"], 0.0)                 # 20/11 not classified by B3...
        self.assertAlmostEqual(weeks[-2]["unclassified_volume"], 918676.0)   # ...reported, not counted
        self.assertEqual(d["coverage_start"], "2025-12-01")
        self.assertAlmostEqual(weeks[0]["volume"], 100.0)
        self.assertEqual(d["by_code"], [["HAPV19", 223827.1]])

    def test_old_format_is_not_used(self):
        out = volume.weekly_series(["HAPV19"], dict(VD, format="volume-daily-v1"))
        self.assertEqual(out["weeks"], [])

    def test_weeks_before_coverage_are_null(self):
        vd = dict(VD, classified_dates=["2026-11-27"])
        out = volume.weekly_series(["HAPV19"], vd)
        self.assertIsNone(out["weeks"][0]["volume"])
        self.assertIsNone(out["weeks"][-2]["volume"])
        self.assertTrue(out["weeks"][-1]["partial"])               # data starts on Friday 27/11


class VolumeSummaryTest(VolumeTestBase):
    def test_issuers_ranked_by_ex_intra(self):
        d = self.client.get("/volume-summary?days=7").get_json()
        self.assertTrue(d["available"])
        self.assertEqual(d["basis"], "ex-intra")
        self.assertEqual(d["window_end"], ts.DAY)
        names = [r["issuer"] for r in d["rows"]]
        self.assertEqual(len(names), len(set(names)))
        hap = d["rows"][0]
        self.assertIn("Hapvida", hap["issuer"])
        self.assertAlmostEqual(hap["volume"], 223727.1 + 5282629.98, places=2)   # intragrupo excluded
        self.assertEqual(hap["tickers"], 2)                      # HAPVA0 only had intragrupo trades
        self.assertEqual(hap["trades"], 2 + 4)
        self.assertEqual(set(hap["rates"]), {"CDI+", "IPCA+"})
        self.assertAlmostEqual(hap["rates"]["IPCA+"], 14.919)
        self.assertTrue(11.46 < hap["rates"]["CDI+"] < 11.465)    # HAPV19 trades settled with the extragrupo group
        self.assertEqual(hap["top_ticker"], "HAPV18")
        # BRF (BCBF16) is not in the B3 consolidated table: excluded and reported
        self.assertFalse(any(r["issuer"].upper().startswith("BRF") for r in d["rows"]))
        self.assertAlmostEqual(d["unclassified_volume"], 1453692.33, places=2)
        self.assertEqual(d["unclassified_days"], [ts.DAY])
        self.assertAlmostEqual(sum(r["share_pct"] for r in d["rows"]), 100.0)

    def test_asset_filter(self):
        d = self.client.get("/volume-summary?days=7&asset=cri/cra").get_json()
        self.assertEqual(d["rows"], [])

    def test_issuer_panel(self):
        key = self.client.get("/volume-summary?days=7").get_json()["rows"][0]["key"]
        d = self.client.get("/volume-summary/issuer?key=" + key).get_json()
        self.assertTrue(d["available"])
        rows = {r["code"]: r for r in d["rows"]}
        self.assertEqual(d["rows"][0]["code"], "HAPV18")
        self.assertNotIn("HAPV11", rows)                         # matured and not traded
        self.assertIsNone(rows["HAPVA0"]["volume"])              # only intragrupo -> not traded ex-intra
        self.assertEqual((rows["HAPV18"]["index"], rows["HAPV18"]["anbima_rate"]), ("IPCA+", 7.5))
        self.assertAlmostEqual(d["total"]["volume"], 223727.1 + 5282629.98, places=2)
        self.assertEqual(len(d["weekly"]["weeks"]), 52)

    def test_index_labels(self):
        self.assertEqual(volume.index_label("CDI"), "CDI+")
        self.assertEqual(volume.index_label("102% do DI"), "% DI")
        self.assertEqual(volume.index_label("104,5% do DI"), "% DI")
        self.assertEqual(volume.index_label("prefixado"), "Pré")
        self.assertIsNone(volume.index_label(None))

    def test_summary_cached_per_generation(self):
        a = volume.compute_volume_summary(7)
        b = volume.compute_volume_summary(7)
        self.assertIs(a, b)


if __name__ == "__main__":
    unittest.main()
