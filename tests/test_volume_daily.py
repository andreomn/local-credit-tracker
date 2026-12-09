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
        }
        idx = job.build_volume_daily_index(by_day, first_csv_date="2026-03-17")
        self.assertEqual(idx["dates"], ["2026-11-30", "2026-12-02"])   # 2025-11-01 is outside 53 weeks
        self.assertEqual(idx["codes"]["HAPV19"], [["2026-11-30", 100.0, 2, 1], ["2026-12-02", 50.0, 1, 1]])
        self.assertEqual(idx["names"]["HAPV19"], ["HAPVIDA", "DEB"])   # empty issuer doesn't overwrite
        self.assertNotIn("OLD11", idx["codes"])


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
