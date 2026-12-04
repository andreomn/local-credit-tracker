"""
b3-trades job: the most recent business days are fetched again even if saved.

    python -m unittest tests.test_job_refresh -v
"""
import unittest

from tests.test_trades_recent import job


class RefreshRecentDaysTest(unittest.TestCase):
    def setUp(self):
        self.saved = {"2026-11-27": 30000, "2026-11-30": 27000, "2026-12-01": 29000,
                      "2026-12-02": 28000, "2026-12-03": 5000}   # 03/12 saved before B3 finished
        self.b3 = {"2026-11-27": 30000, "2026-11-30": 27000, "2026-12-01": 29000,
                   "2026-12-02": 28000, "2026-12-03": 31000}
        self.uploads = []
        self.fetched = []
        names = ["blob_exists", "date_has_rows", "fetch_all_rows", "count_csv_rows_in_bucket",
                 "upload_bytes", "build_csv_bytes", "build_daily_json_bytes", "get_recent_business_dates"]
        self._orig = {n: getattr(job, n) for n in names}

        def date_of(name):
            return name.rsplit("/", 1)[-1].split(".")[0]

        job.get_recent_business_dates = lambda end, count: sorted(self.b3)[-count:]
        job.blob_exists = lambda client, bucket, name: date_of(name) in self.saved
        job.date_has_rows = lambda session, d: self.b3.get(d, 0) > 0
        job.fetch_all_rows = lambda session, d: (self.fetched.append(d) or ([], [{}] * self.b3.get(d, 0)))
        job.count_csv_rows_in_bucket = lambda client, bucket, name: self.saved[date_of(name)]
        job.upload_bytes = lambda client, bucket_name, blob_name, data, content_type: self.uploads.append(blob_name)
        job.build_csv_bytes = lambda meta, rows: b"csv"
        job.build_daily_json_bytes = lambda **kw: b"json"

    def tearDown(self):
        for n, f in self._orig.items():
            setattr(job, n, f)

    def run_job(self):
        return job.ensure_recent_business_days_in_bucket(None, None, "2026-12-03")

    def test_partial_last_day_is_replaced(self):
        dates = self.run_job()
        self.assertEqual(dates, sorted(self.b3))
        self.assertEqual(self.fetched, ["2026-12-02", "2026-12-03"])   # only the 2 most recent are re-fetched
        self.assertEqual(sorted(self.uploads), ["b3_trades/daily_csv/2026-12-03.csv", "b3_trades/daily_json/2026-12-03.json"])

    def test_smaller_response_keeps_existing_file(self):
        self.saved["2026-12-03"] = 31000
        self.b3["2026-12-03"] = 100   # partial / flaky B3 answer
        self.run_job()
        self.assertEqual(self.uploads, [])

    def test_missing_day_is_downloaded(self):
        del self.saved["2026-11-30"]
        self.saved["2026-12-03"] = 31000
        self.run_job()
        self.assertIn("2026-11-30", self.fetched)
        self.assertEqual(sorted(self.uploads), ["b3_trades/daily_csv/2026-11-30.csv", "b3_trades/daily_json/2026-11-30.json"])


if __name__ == "__main__":
    unittest.main()
