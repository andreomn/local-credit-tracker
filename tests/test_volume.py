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
    "generated_at": "2026-11-27T22:30:00-03:00",
    "dates": ["2025-12-01", "2026-11-20", "2026-11-27"],
    "codes": {
        "HAPV19": [["2025-12-01", 100.0, 1, 1], ["2026-11-27", 2493299.86, 3566, 4]],
        "HAPVA0": [["2026-11-20", 918676.0, 1366, 1], ["2026-11-27", 1914286.52, 2732, 2]],
        "BCBF16": [["2026-11-27", 1453692.33, 4600, 1]],
        "CRA9": [["2026-11-27", 5000.0, 5, 1]],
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
    def test_weekly_sums_all_issuer_tickers(self):
        d = self.client.get("/issuer-weekly-volume?issuer=Hapvida").get_json()
        self.assertTrue(d["available"])
        self.assertIn("HAPV19", d["codes"])
        self.assertIn("HAPVA0", d["codes"])
        self.assertNotIn("BCBF16", d["codes"])
        weeks = d["weeks"]
        self.assertEqual(len(weeks), 52)
        last = weeks[-1]
        self.assertEqual((last["week_start"], last["week_end"]), ("2026-11-23", "2026-11-27"))
        self.assertAlmostEqual(last["volume"], 2493299.86 + 1914286.52)
        self.assertEqual((last["trades"], last["tickers"]), (6, 2))
        self.assertAlmostEqual(weeks[-2]["volume"], 918676.0)       # 16-20/11
        self.assertEqual(d["coverage_start"], "2025-12-01")
        self.assertEqual(weeks[0]["week_start"], "2025-12-01")
        self.assertAlmostEqual(weeks[0]["volume"], 100.0)
        self.assertEqual(d["by_code"][0][0], "HAPVA0")   # 0.92 + 1.91 mm > 2.49 mm

    def test_weeks_before_coverage_are_null(self):
        vd = dict(VD, dates=["2026-11-20", "2026-11-27"])
        out = volume.weekly_series(["HAPVA0"], vd)
        self.assertIsNone(out["weeks"][0]["volume"])
        self.assertTrue(out["weeks"][-2]["partial"])            # 16-20/11 starts before the data
        self.assertAlmostEqual(out["weeks"][-2]["volume"], 918676.0)


class VolumeSummaryTest(VolumeTestBase):
    def test_issuers_ranked_with_rates_by_indexer(self):
        d = self.client.get("/volume-summary?days=7").get_json()
        self.assertTrue(d["available"])
        self.assertEqual(d["window_end"], ts.DAY)
        names = [r["issuer"] for r in d["rows"]]
        self.assertEqual(len(names), len(set(names)))           # one row per issuer
        hap = d["rows"][0]
        self.assertIn("Hapvida", hap["issuer"])
        self.assertEqual(hap["tickers"], 3)                      # HAPV19, HAPV18, HAPVA0 merged
        self.assertAlmostEqual(hap["volume"], 1570425.52 + 223727.1 + 699147.22 + 5282629.98 + 1914286.5, places=2)
        self.assertAlmostEqual(hap["volume_ex_intra"], 223727.1 + 5282629.98, places=2)
        self.assertEqual(set(hap["rates"]), {"CDI+", "IPCA+"})
        self.assertAlmostEqual(hap["rates"]["IPCA+"], 14.919)
        self.assertEqual(d["rate_labels"], ["CDI+", "IPCA+"])
        brf = next(r for r in d["rows"] if r["issuer"].upper().startswith("BRF"))
        self.assertAlmostEqual(brf["volume"], 1453692.33, places=2)
        self.assertIsNone(brf["volume_ex_intra"])               # not in the consolidated table
        self.assertAlmostEqual(sum(r["share_pct"] for r in d["rows"]), 100.0)
        self.assertNotIn("HAPV17", json.dumps(d))

    def test_asset_filter(self):
        d = self.client.get("/volume-summary?days=7&asset=cri/cra").get_json()
        self.assertEqual(d["rows"], [])

    def test_issuer_panel(self):
        key = self.client.get("/volume-summary?days=7").get_json()["rows"][0]["key"]
        d = self.client.get("/volume-summary/issuer?key=" + key).get_json()
        self.assertTrue(d["available"])
        codes = [r["code"] for r in d["rows"]]
        self.assertEqual(codes[0], "HAPV18")                     # largest volume first
        self.assertNotIn("HAPV11", codes)                        # matured and not traded
        hap18 = d["rows"][0]
        self.assertEqual((hap18["index"], hap18["anbima_rate"]), ("IPCA+", 7.5))
        self.assertEqual(len(d["weekly"]["weeks"]), 52)

    def test_ex_intra_coverage(self):
        d = self.client.get("/volume-summary?days=10").get_json()     # 10 days: includes HAPVA0 on 20/11
        hap = d["rows"][0]
        # 20/11 has trades but no consolidated file: ex-intra over the classified part only
        self.assertAlmostEqual(hap["volume_ex_intra"], 223727.1 + 5282629.98, places=2)
        self.assertLess(hap["ex_intra_coverage_pct"], 100.0)
        self.assertGreater(hap["ex_intra_coverage_pct"], 90.0)
        brf = next(r for r in d["rows"] if r["issuer"].upper().startswith("BRF"))
        self.assertIsNone(brf["volume_ex_intra"])
        self.assertEqual(brf["ex_intra_coverage_pct"], 0.0)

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
