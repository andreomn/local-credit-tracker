"""
b3-trades job memory fixes: streamed historico upload and string pooling.

    python -m unittest tests.test_job_memory -v
"""
import io
import json
import unittest

from tests.test_trades_recent import job
from tests import test_trades_summary as ts


class _Writer(io.BytesIO):
    def __init__(self, sink):
        super().__init__()
        self.sink = sink

    def close(self):
        self.sink["data"] = self.getvalue()
        super().close()


class _Blob:
    def __init__(self, sink):
        self.sink = sink
        self.content_type = None

    def open(self, mode, **kwargs):
        assert mode == "wb"
        self.sink["kwargs"] = kwargs
        return _Writer(self.sink)


class _Client:
    def __init__(self):
        self.sink = {}

    def bucket(self, name):
        client = self

        class _B:
            def blob(self, blob_name):
                client.sink["name"] = blob_name
                return _Blob(client.sink)
        return _B()


class StreamingUploadTest(unittest.TestCase):
    def test_same_bytes_as_json_dumps(self):
        historico = {k: [dict(r, extra="çãé “aspas”") for r in v] for k, v in ts.HISTORICO.items()}
        historico["2026-12-01"] = []
        client = _Client()
        n = job.upload_json_mapping_streaming(client, "bucket", "b3_trades/historico-trades.json", historico)
        expected = json.dumps(historico, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.assertEqual(client.sink["data"], expected)
        self.assertEqual(n, len(expected))
        self.assertEqual(json.loads(client.sink["data"]), historico)

    def test_empty_mapping(self):
        client = _Client()
        job.upload_json_mapping_streaming(client, "b", "x.json", {})
        self.assertEqual(client.sink["data"], b"{}")


class StringPoolTest(unittest.TestCase):
    def test_pooling_keeps_values_and_shares_strings(self):
        pool = job.StringPool(max_per_column=3)
        rows = [{"Instrumento financeiro": "".join(["D", "EB"]), "Cód": str(1000 + i),
                 "Emissor": "".join(["HAPVIDA ", "S.A."])} for i in range(10)]
        self.assertIsNot(rows[0]["Emissor"], rows[9]["Emissor"])
        out = [job.normalize_row_dates_to_iso(dict(r), pool) for r in rows]
        plain = [job.normalize_row_dates_to_iso(dict(r)) for r in rows]
        self.assertEqual(out, plain)
        self.assertIs(out[0]["Instrumento financeiro"], out[9]["Instrumento financeiro"])
        self.assertIs(out[0]["Emissor"], out[9]["Emissor"])
        self.assertIn("Cód", pool._disabled)  # high-cardinality column stops being pooled

    def test_pool_does_not_change_job_outputs(self):
        pool = job.StringPool(max_per_column=2)
        pooled = {d: [job.normalize_row_dates_to_iso(r, pool) for r in rows] for d, rows in ts.HISTORICO.items()}
        plain = {d: [job.normalize_row_dates_to_iso(r) for r in rows] for d, rows in ts.HISTORICO.items()}
        self.assertEqual(pooled, plain)
        self.assertEqual(job.build_trades_recent_index(pooled), job.build_trades_recent_index(plain))


if __name__ == "__main__":
    unittest.main()
