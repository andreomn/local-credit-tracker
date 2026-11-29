"""
Checks the B3 Trades summary against a known external report
(Hapvida debentures, B3 trades of 27/11/2026), using the real B3 rows of that day.

    python -m unittest tests.test_trades_summary -v
"""
import json
import unittest

from tests.test_trades_recent import app_service, job, trades_recent  # noqa: F401  (stubs GCS)
from services import trades_summary

DAY = "2026-11-27"

# B3 BDI ConsolidatedRecords, 27/11/2026 (as stored by the job):
# [code, instrument, settle, qty, min, avg, max, closing, n, volume, class, osc]
CONSOLIDATED = {
    DAY: [
        ["HAPV18", "DEB", "2026-11-30", 8000, 660.32875, 660.32875, 660.32875, 660.32875, 4, 5282629.98, "EXTRAGRUPO", None],
        ["HAPV19", "DEB", "2026-11-27", 2246, 699.099078, 699.20995757, 699.320802, 699.182181, 2, 1570425.52, "INTRAGRUPO", -0.54],
        ["HAPV19", "DEB", "2026-11-30", 320, 699.112266, 699.14722524, 699.182181, 699.182181, 2, 223727.1, "EXTRAGRUPO", -0.54],
        ["HAPV19", "DEB", "2026-11-30", 1000, 699.112266, 699.14722524, 699.182181, 699.182181, 2, 699147.22, "INTRAGRUPO", -0.54],
        ["HAPVA0", "DEB", "2026-11-27", 2732, 700.643225, 700.69052819, 700.737825, 700.737825, 2, 1914286.5, "INTRAGRUPO", None],
    ]
}


def trade(code, qty, price, vol, rate, settle, cod_id, hhmm, day="11-27-2026"):
    return {
        "Data negócio": day,
        "Código IF": code,
        "Quantidade negociada": str(qty),
        "Preço negócio": str(price),
        "Volume financeiro (R$)": str(vol),
        "Taxa negócio": str(rate),
        "Horário negócio": hhmm,
        "Data liquidação": settle,
        "Cód. identificador do negócio": f"#{cod_id}",
        "Código ISIN": "BR",
        "Situação negócio": "Confirmado",
    }


# B3 "Negócio a negócio" rows of the same day (from the job's daily CSV).
HISTORICO = {
    "2026-11-20": [trade("HAPVA0", 1366, 672.53, 918676.0, 11.2, "11-20-2026", 900001, "10:00:00", day="11-20-2026")],
    DAY: [
        trade("HAPV19", 1123, 699.320802, 785337.26, 11.425, "11-27-2026", 1011956209, "13:48:12"),
        trade("HAPV19", 1123, 699.099078, 785088.26, 11.435, "11-27-2026", 1011956210, "13:48:12"),
        trade("HAPV19", 660, 699.182181, 461460.24, 11.4609, "11-30-2026", 1011969033, "15:05:28"),
        trade("HAPV19", 660, 699.112266, 461414.1, 11.464, "11-30-2026", 1011969034, "15:05:39"),
        trade("HAPV18", 8000, 660.32875, 5282630, 14.919, "11-30-2026", 1011964382, "14:00:00"),
        trade("HAPVA0", 1366, 700.643225, 957078.65, 10.9435, "11-27-2026", 1011962375, "13:25:03"),
        trade("HAPVA0", 1366, 700.737825, 957207.87, 10.9395, "11-27-2026", 1011962368, "13:25:03"),
        trade("BCBF16", 4600, 316.020072, 1453692.33, 10.9294, "11-27-2026", 1011967276, "16:28:15"),
    ],
}

PU_PAR = {"HAPV19": 702.0, "HAPV18": 665.0, "HAPVA0": 705.0, "BCBF16": 320.0}


def pu_par(code, _date):
    return PU_PAR.get(code)


def summary(codes):
    built = job.build_trades_recent_index(HISTORICO, consolidated_by_date=CONSOLIDATED)
    index = trades_recent.parse_trades_recent_index(json.loads(json.dumps(built)))
    return index, trades_summary.build_summary(index, codes, pu_par=pu_par)


class ReportMatchTest(unittest.TestCase):
    def setUp(self):
        self.codes = ["HAPVA0", "HAPV19", "HAPV17", "HAPV18", "BCBF16"]
        self.index, self.s = summary(self.codes)
        self.day = self.s["daily"][0]
        self.by_code = {r["code"]: r for r in self.day["rows"]}

    def test_window_and_days(self):
        self.assertTrue(self.s["available"])
        self.assertEqual(self.s["window_end"], DAY)
        self.assertEqual(self.day["date"], DAY)
        self.assertEqual(self.day["no_trades"], ["HAPV17"])

    def test_hapv19_matches_report(self):
        r = self.by_code["HAPV19"]
        self.assertEqual(r["quantity"], 3566)
        self.assertAlmostEqual(r["volume"], 2493299.84, places=2)
        self.assertAlmostEqual(r["volume_ex_intra"], 223727.10, places=2)
        self.assertEqual(r["trades"], 6)
        self.assertEqual(r["days"], 1)
        self.assertAlmostEqual(r["pu_avg"], 699.186719, places=5)
        self.assertAlmostEqual(r["pu_avg_ex_intra"], 699.147187, places=5)
        self.assertAlmostEqual(r["pu_min"], 699.099078, places=6)
        self.assertAlmostEqual(r["pu_max"], 699.320802, places=6)
        self.assertAlmostEqual(r["last_pu"], 699.182181, places=6)
        self.assertAlmostEqual(r["var_last_pct"], -0.54, places=2)
        self.assertAlmostEqual(r["pct_pu_par"], 2493299.84 / (3566 * 702.0) * 100, places=6)
        # B3 trade rates weighted by volume; ex-intra only from the 30/11 group (320 of 1320 extragrupo).
        rows = [(11.425, 785337.26), (11.435, 785088.26), (11.4609, 461460.24), (11.464, 461414.1)]
        self.assertAlmostEqual(r["rate_avg"], sum(a * b for a, b in rows) / sum(b for _, b in rows), places=9)
        self.assertAlmostEqual(r["rate_ex_intra"], (11.4609 * 461460.24 + 11.464 * 461414.1) / (461460.24 + 461414.1), places=6)

    def test_hapv18_and_hapva0_match_report(self):
        r18, ra0 = self.by_code["HAPV18"], self.by_code["HAPVA0"]
        self.assertAlmostEqual(r18["volume"], 5282629.98, places=2)
        self.assertAlmostEqual(r18["volume_ex_intra"], 5282629.98, places=2)
        self.assertEqual(r18["trades"], 4)
        self.assertAlmostEqual(r18["pu_avg"], 660.328748, places=5)
        self.assertEqual(ra0["quantity"], 2732)
        self.assertAlmostEqual(ra0["volume"], 1914286.50, places=2)
        self.assertEqual(ra0["volume_ex_intra"], 0)
        self.assertIsNone(ra0["pu_avg_ex_intra"])
        self.assertAlmostEqual(ra0["pu_avg"], 700.690520, places=5)
        # No B3 oscillation: last PU vs last PU of the previous day with trades (20/11).
        self.assertAlmostEqual(ra0["var_last_pct"], (700.737825 / 672.53 - 1) * 100, places=6)

    def test_ticker_missing_from_consolidated_falls_back(self):
        r = self.by_code["BCBF16"]
        self.assertEqual(r["quantity"], 4600)
        self.assertIsNone(r["volume_ex_intra"])
        self.assertEqual(r["trades"], 1)

    def test_totals_and_share(self):
        t = self.day["total"]
        self.assertAlmostEqual(t["volume"], 2493299.84 + 5282629.98 + 1914286.50 + 1453692.33, places=2)
        # BCBF16 split unknown: total ex-intra sums the known tickers and is flagged as partial.
        self.assertAlmostEqual(t["volume_ex_intra"], 223727.10 + 5282629.98, places=2)
        self.assertTrue(t["ex_intra_partial"])
        self.assertAlmostEqual(sum(r["share_pct"] for r in self.day["rows"]), 100.0, places=6)

    def test_period_includes_idle_ticker_with_last_price(self):
        rows = {r["code"]: r for r in self.s["period"]["rows"]}
        self.assertFalse(rows["HAPV17"]["has_trades"])
        self.assertTrue(rows["HAPV19"]["has_trades"])
        self.assertEqual(rows["HAPV19"]["last_date"], DAY)

    def test_trades_endpoint_unchanged_with_v2_index(self):
        found, rows, ref = trades_recent.recent_trades_for_codes(self.index, {"HAPV19"})
        self.assertTrue(found)
        self.assertEqual(ref, DAY)
        self.assertEqual(len(rows), 4)
        self.assertEqual(
            set(rows[0]),
            {"code", "date", "quantity", "price", "rate", "financial_volume", "financial_volume_k", "isin", "cod_identificador"},
        )

    def test_v1_index_has_no_summary(self):
        self.assertFalse(trades_summary.build_summary({"codes": {}, "consolidated_dates": []}, ["X"])["available"])


if __name__ == "__main__":
    unittest.main()
