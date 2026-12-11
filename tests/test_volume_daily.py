"""
b3-trades job: daily volume per ticker (52 weeks) and backfill dates.

    python -m unittest tests.test_volume_daily -v
"""
import unittest

from tests.test_trades_recent import job
from tests import test_trades_summary as ts
from tests.test_ticker_detail import with_instrument


class AggregateDayVolumeTest(unittest.TestCase):
    def test_aggregate(self):
        hist = with_instrument(ts.HISTORICO)
        rows = list(hist[ts.DAY])
        rows.append(dict(rows[0]))  # duplicate id -> counted once
        rows.append(dict(rows[0], **{"Situação negócio": "Cancelado", "Cód. identificador do negócio": "#999"}))
        rows.append(dict(rows[0], **{"Instrumento financeiro": "CDB", "Código IF": "CDBX", "Cód. identificador do negócio": "#998"}))
        rows = [job.normalize_row_dates_to_iso(r) for r in rows]
        agg = job.aggregate_day_volume(rows, ts.DAY)
        self.assertNotIn("CDBX", agg)
        vol, qty, n, issuer, instrument = agg["HAPV19"]
        self.assertEqual(n, 4)
        self.assertEqual(qty, 3566)
        self.assertAlmostEqual(vol, 785337.26 + 785088.26 + 461460.24 + 461414.1, places=2)
        self.assertEqual(instrument, "DEB")

    def test_index_window_and_names(self):
        by_day = {
            "2025-11-01": {"OLD11": [1.0, 1, 1, "OLD SA", "DEB"]},
            "2026-11-30": {"HAPV19": [100.0, 2, 1, "HAPVIDA", "DEB"]},
            "2026-12-02": {"HAPV19": [50.0, 1, 1, "", "DEB"], "CRA1": [10.0, 1, 1, "ECO", "CRA"]},
            "2026-12-04": {"HAPV19": [70.0, 1, 1, "HAPVIDA", "DEB"]},
        }
        cons = {
            "2026-11-30": {"HAPV19": [40.0, 1.0, 1, 100.0]},          # 60 intragrupo
            "2026-12-02": {"HAPV19": [50.0, 1.0, 1, 50.0]},           # CRA1 absent -> unclassified
            "2026-12-04": None,                                        # empty marker
        }
        idx = job.build_volume_daily_index(by_day, first_csv_date="2026-03-17", consolidated_by_day=cons)
        self.assertEqual(idx["dates"], ["2026-11-30", "2026-12-02", "2026-12-04"])   # 2025-11-01 outside window
        self.assertEqual(idx["classified_dates"], ["2026-11-30", "2026-12-02"])
        self.assertEqual(idx["codes"]["HAPV19"], [
            ["2026-11-30", 40.0, 1.0, 1, 100.0],
            ["2026-12-02", 50.0, 1.0, 1, 50.0],
            ["2026-12-04", None, None, None, 70.0],
        ])
        self.assertEqual(idx["codes"]["CRA1"], [["2026-12-02", None, None, None, 10.0]])
        self.assertEqual(idx["names"]["HAPV19"], ["HAPVIDA", "DEB"])
        self.assertNotIn("OLD11", idx["codes"])


class ConsolidatedTest(unittest.TestCase):
    def test_aggregate_ex_intra(self):
        agg = job.aggregate_consolidated_day(ts.CONSOLIDATED[ts.DAY])
        vol_ex, qty_ex, n_ex, vol_all = agg["HAPV19"]
        self.assertAlmostEqual(vol_ex, 223727.1)              # only the EXTRAGRUPO group
        self.assertEqual((qty_ex, n_ex), (320, 2))
        self.assertAlmostEqual(vol_all, 1570425.52 + 223727.1 + 699147.22)
        self.assertEqual(agg["HAPVA0"][0], 0.0)               # all intragrupo
        self.assertAlmostEqual(agg["HAPV18"][0], 5282629.98)

    def test_backfill_dates(self):
        orig = job.CONSOLIDATED_HISTORY_WEEKS
        try:
            job.CONSOLIDATED_HISTORY_WEEKS = 1
            out = job.consolidated_backfill_dates("2026-12-09", existing={"2026-12-08"}, skip={"2026-12-09"})
        finally:
            job.CONSOLIDATED_HISTORY_WEEKS = orig
        self.assertEqual(out, ["2026-12-07", "2026-12-04", "2026-12-03", "2026-12-02"])


class BackfillDatesTest(unittest.TestCase):
    def test_business_days_newest_first(self):
        orig = job.VOLUME_HISTORY_WEEKS
        try:
            job.VOLUME_HISTORY_WEEKS = 1
            out = job.backfill_dates("2026-12-07", existing={"2026-12-03"}, today="2026-12-09")
        finally:
            job.VOLUME_HISTORY_WEEKS = orig
        # window starts 2026-12-02; 05/06 are the weekend, 03/12 already done
        self.assertEqual(out, ["2026-12-04", "2026-12-02"])


if __name__ == "__main__":
    unittest.main()


class BackfillPipelineTest(unittest.TestCase):
    def test_backfill_writes_archive_and_aggregate(self):
        import json
        labels = ["Data negócio", "Instrumento financeiro", "Emissor", "Código IF", "Quantidade negociada",
                  "Preço negócio", "Volume financeiro (R$)", "Taxa negócio", "Origem negócio",
                  "Horário negócio", "Data negócio", "Cód. identificador do negócio", "Código ISIN",
                  "Data liquidação", "Situação negócio"]
        meta = [{"name": f"c{i}", "friendlyNamePt": l} for i, l in enumerate(labels)]
        b3_rows = [
            dict(zip([m["name"] for m in meta], ["2025-12-10T00:00:00", "DEB", "HAPVIDA SA", "HAPV19", 10, 700.0,
                                                   7000.0, 11.5, "Registro", "10:00:00", "2025-12-10T00:00:00",
                                                   "#1", "BR1", "2025-12-11T00:00:00", "Confirmado"])),
            dict(zip([m["name"] for m in meta], ["2025-12-10T00:00:00", "CRA", "ECO", "CRA9", 5, 1000.0,
                                                   5000.0, 9.0, "Registro", "11:00:00", "2025-12-10T00:00:00",
                                                   "#2", "BR2", "2025-12-11T00:00:00", "Confirmado"])),
        ]
        uploads = {}

        class _Blob:
            def __init__(self, name):
                self.name = name

        class _Client:
            def list_blobs(self, bucket, prefix=""):
                return [_Blob("b3_trades/daily_volume/2025-12-11.json")] if "daily_volume" in prefix else []

        names = ["list_csv_blobs", "date_has_rows", "fetch_all_rows", "upload_bytes", "VOLUME_HISTORY_WEEKS"]
        orig = {n: getattr(job, n) for n in names}
        try:
            job.list_csv_blobs = lambda client, bucket: [_Blob("b3_trades/daily_csv/2025-12-12.csv")]
            job.date_has_rows = lambda session, d: d == "2025-12-10"
            job.fetch_all_rows = lambda session, d: (meta, list(b3_rows))
            job.upload_bytes = lambda client, bucket_name, blob_name, data, content_type: uploads.__setitem__(blob_name, data)
            job.VOLUME_HISTORY_WEEKS = 1
            done = job.backfill_volume_history(_Client(), None, "2025-12-15")
        finally:
            for n, v in orig.items():
                setattr(job, n, v)
        # 11/12 already existed; 10/12 has data; 09, 08 have no B3 data (stored empty, not retried)
        self.assertEqual(done, 3)
        self.assertIn("b3_trades/archive_csv/2025-12-10.csv", uploads)
        agg = json.loads(uploads["b3_trades/daily_volume/2025-12-10.json"])["codes"]
        self.assertEqual(agg["HAPV19"], [7000.0, 10.0, 1, "HAPVIDA SA", "DEB"])
        self.assertEqual(agg["CRA9"][4], "CRA")
        self.assertEqual(json.loads(uploads["b3_trades/daily_volume/2025-12-09.json"])["codes"], {})


class EnsureConsolidatedTest(unittest.TestCase):
    def run_ensure(self, existing, saved_info, data, recent, weeks=2, cap=2):
        saved, fetched = {}, []
        names = ["_existing_consolidated_dates", "fetch_consolidated_rows", "_save_consolidated",
                 "_saved_consolidated_info", "get_recent_business_dates",
                 "CONSOLIDATED_HISTORY_WEEKS", "CONSOLIDATED_BACKFILL_MAX_PER_RUN"]
        orig = {n: getattr(job, n) for n in names}
        try:
            job._existing_consolidated_dates = lambda client: set(existing)
            job._saved_consolidated_info = lambda client, d: saved_info.get(d, (0, False))
            job.get_recent_business_dates = lambda end, count: recent
            job.fetch_consolidated_rows = lambda session, d: (fetched.append(d) or data.get(d, []))
            job._save_consolidated = lambda client, d, rows, empty=False: saved.__setitem__(d, (len(rows), empty))
            job.CONSOLIDATED_HISTORY_WEEKS = weeks
            job.CONSOLIDATED_BACKFILL_MAX_PER_RUN = cap
            job.ensure_consolidated_in_bucket(None, None, "2026-12-09")
        finally:
            for n, v in orig.items():
                setattr(job, n, v)
        return saved, fetched

    def test_refresh_markers_and_backfill(self):
        row = ["X", "DEB", None, 1, 1, 1, 1, 1, 1, 10.0, "-", None]
        saved, fetched = self.run_ensure(
            existing={"2026-12-08", "2026-12-07", "2026-12-03", "2026-11-10"},
            saved_info={"2026-12-08": (1, False), "2026-12-07": (3, False), "2026-12-03": (0, True),
                        "2026-11-10": (0, True)},
            data={"2026-12-09": [], "2026-12-08": [row, row], "2026-12-07": [row],
                  "2026-12-04": [], "2026-12-03": [row] * 4, "2026-12-02": [row], "2026-12-01": [row]},
            recent=["2026-12-09", "2026-12-08", "2026-12-07", "2026-12-04"],
        )
        self.assertNotIn("2026-12-09", saved)                  # today, empty: retried next run
        self.assertEqual(saved["2026-12-08"], (2, False))     # refreshed: 1 -> 2 rows
        self.assertNotIn("2026-12-07", saved)                  # refreshed but B3 now has fewer: kept
        self.assertEqual(saved["2026-12-04"], (0, True))      # missing, 5 days old, empty: marker
        self.assertEqual(saved["2026-12-03"], (4, False))     # empty marker retried, B3 republished
        self.assertNotIn("2026-11-10", fetched)                # marker older than 20 days: not retried
        self.assertEqual(fetched[-2:], ["2026-12-02", "2026-12-01"])   # backfill newest first, capped

    def test_empty_response_keeps_saved_rows(self):
        saved, _ = self.run_ensure(
            existing={"2026-12-08"}, saved_info={"2026-12-08": (5, False)},
            data={}, recent=["2026-12-09", "2026-12-08"], cap=0)
        self.assertNotIn("2026-12-08", saved)


class BackfillBudgetTest(unittest.TestCase):
    def test_backfills_stop_when_budget_is_spent(self):
        import time as _t
        fetched = []
        names = ["_existing_consolidated_dates", "fetch_consolidated_rows", "_save_consolidated",
                 "_saved_consolidated_info", "get_recent_business_dates", "JOB_STARTED_AT",
                 "BACKFILL_TIME_BUDGET_SECONDS", "CONSOLIDATED_HISTORY_WEEKS"]
        orig = {n: getattr(job, n) for n in names}
        try:
            job._existing_consolidated_dates = lambda client: set()
            job._saved_consolidated_info = lambda client, d: (0, False)
            job.get_recent_business_dates = lambda end, count: ["2026-12-09"]
            job.fetch_consolidated_rows = lambda session, d: (fetched.append(d) or [["X", "DEB", None, 1, 1, 1, 1, 1, 1, 1.0, "-", None]])
            job._save_consolidated = lambda client, d, rows, empty=False: None
            job.CONSOLIDATED_HISTORY_WEEKS = 4
            job.BACKFILL_TIME_BUDGET_SECONDS = 10
            job.JOB_STARTED_AT = _t.time() - 60          # budget already spent
            job.ensure_consolidated_in_bucket(None, None, "2026-12-09")
        finally:
            for n, v in orig.items():
                setattr(job, n, v)
        self.assertEqual(fetched, ["2026-12-09"])        # recent day still done, backfill skipped
