"""
Checks that the compact trades-recent index (built by the b3-trades job) makes
/trades return exactly what the old path returned from the full historico.

Run from the repository root:
    python -m unittest tests.test_trades_recent -v
"""
import importlib.util
import json
import random
import sys
import types
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _stub_google_cloud_storage():
    """Lets the modules import without google-cloud-storage installed."""
    if "google.cloud.storage" in sys.modules:
        return
    try:
        import google.cloud.storage  # noqa: F401
        return
    except Exception:
        pass
    google = sys.modules.setdefault("google", types.ModuleType("google"))
    cloud = types.ModuleType("google.cloud")
    storage = types.ModuleType("google.cloud.storage")
    storage.Client = object
    storage.Blob = object
    cloud.storage = storage
    google.cloud = cloud
    sys.modules["google.cloud"] = cloud
    sys.modules["google.cloud.storage"] = storage


_stub_google_cloud_storage()
sys.path.insert(0, str(ROOT))

from services import app_service  # noqa: E402
from services import trades_recent  # noqa: E402

_job_spec = importlib.util.spec_from_file_location(
    "b3_trades_cloud_job", ROOT / "jobs" / "b3-trades-to-gcs" / "b3_trades_cloud_job.py"
)
job = importlib.util.module_from_spec(_job_spec)
_job_spec.loader.exec_module(job)


def old_path(historico, codes):
    """What /trades computed before: full scan + filter_recent_identified_trades."""
    app_service._trades_cache = historico
    app_service._trades_last_load_time = 10**12  # always valid
    rows = app_service.extract_trades_for_codes(codes)
    if not rows:
        return False, [], None
    deduped, latest = app_service.filter_recent_identified_trades(rows)
    return True, deduped, latest


def new_path(historico, codes):
    built = job.build_trades_recent_index(historico, lookback_days=app_service.TRADES_LOOKBACK_DAYS)
    data = json.loads(json.dumps(built, ensure_ascii=False, separators=(",", ":")))
    index = trades_recent.parse_trades_recent_index(data)
    return trades_recent.recent_trades_for_codes(index, codes)


def _fmt_mdy(d):
    return d.strftime("%m/%d/%Y")


def make_historico(seed=7, n_days=60, codes=None):
    rnd = random.Random(seed)
    codes = codes or [f"TCK{i:02d}" for i in range(25)] + ["ILLIQ1", "ILLIQ2", "NOID01"]
    start = date(2026, 6, 1)
    historico = {}
    cod_counter = 0
    for i in range(n_days):
        d = start + timedelta(days=i)
        if d.weekday() >= 5:
            continue
        key = d.isoformat()
        day = []
        for code in codes:
            if code.startswith("ILLIQ") and i > 20:
                continue  # stops trading early: window relative to its own last trade
            if rnd.random() < 0.35:
                continue
            for _ in range(rnd.randint(1, 3)):
                cod_counter += 1
                qty = rnd.randint(1, 5000)
                price = round(rnd.uniform(900, 1100), 6)
                cod_id = str(cod_counter)
                r = rnd.random()
                if code == "NOID01" or r < 0.08:
                    cod_id = rnd.choice(["", "-", " - ", None])
                elif r < 0.12:
                    cod_id = str(cod_counter - 1)  # duplicate identifier
                trade_date = d
                if rnd.random() < 0.05:
                    trade_date = d - timedelta(days=rnd.randint(1, 3))  # late-reported
                rec = {
                    "Data negócio": rnd.choice([_fmt_mdy(trade_date), trade_date.isoformat(), ""]),
                    "Código IF": rnd.choice([code, code.lower(), f" {code} "]),
                    "Quantidade negociada": rnd.choice([str(qty), f"{qty:,}".replace(",", "."), ""]),
                    "Preço negócio": rnd.choice([f"{price:.6f}".replace(".", ","), f"{price}", ""]),
                    "Volume financeiro (R$)": rnd.choice(
                        [f"{qty * price:,.2f}".replace(",", "X").replace(".", ",").replace("X", "."), ""]
                    ),
                    "Taxa negócio": rnd.choice([f"{rnd.uniform(5, 15):.4f}".replace(".", ","), "-", ""]),
                    "Cód. identificador do negócio": cod_id,
                    "Código ISIN": rnd.choice([f" BR{code}XYZ ", None, ""]),
                    "Outra coluna": "x" * 30,
                }
                if rnd.random() < 0.03:
                    rec["Data negócio"] = "lixo"
                day.append(rec)
        historico[key] = day
    next(iter(historico.values())).append("not a dict")
    historico["bad-key"] = "not a list"
    return historico, codes


class RoutesEquivalenceTest(unittest.TestCase):
    """/trades through app.py: fallback (old code) vs compact index give the same JSON."""

    def setUp(self):
        import app as appmod

        self.historico, self.codes = make_historico(seed=3)
        anbima = {
            c: [{"issuer": "EMISSOR " + ("ALFA" if i % 2 else "BETA"), "type": "debenture"}]
            for i, c in enumerate(self.codes)
        }
        self._orig = (app_service.load_history, trades_recent.load_trades_recent)
        app_service.load_history = lambda asset_class="debenture": anbima if asset_class == "debenture" else {}
        app_service._trades_cache = self.historico
        app_service._trades_last_load_time = 10**12
        built = job.build_trades_recent_index(self.historico)
        self.index = trades_recent.parse_trades_recent_index(json.loads(json.dumps(built)))
        self.client = appmod.app.test_client()

    def tearDown(self):
        app_service.load_history, trades_recent.load_trades_recent = self._orig

    def test_trades_json_identical(self):
        queries = [
            "/trades?code=TCK01", "/trades?code=tck02", "/trades?code=ILLIQ1", "/trades?code=NOID01",
            "/trades?code=MISSING", "/trades?issuer=alfa", "/trades?issuer=beta", "/trades?issuer=zzz",
            "/trades",
        ]
        for q in queries:
            trades_recent.load_trades_recent = lambda: None
            old = self.client.get(q)
            trades_recent.load_trades_recent = lambda: self.index
            new = self.client.get(q)
            self.assertEqual(old.status_code, new.status_code, q)
            self.assertEqual(old.get_json(), new.get_json(), q)

    def test_warm_cache_contract(self):
        trades_recent.load_trades_recent = lambda: self.index
        lines = [json.loads(l) for l in self.client.get("/warm-trades-cache?progress=1").data.decode().splitlines() if l]
        self.assertTrue(lines[-1]["done"] and lines[-1]["ok"] and lines[-1]["percent"] == 100)
        data = self.client.get("/warm_trades_cache").get_json()
        self.assertTrue(data["ok"] and data["cached"])


class TradesRecentEquivalenceTest(unittest.TestCase):
    def assert_same(self, historico, codes):
        self.assertEqual(old_path(historico, codes), new_path(historico, codes), msg=f"codes={codes}")

    def test_each_code(self):
        for seed in (1, 2, 3):
            historico, codes = make_historico(seed=seed)
            for code in codes + ["MISSING", "tck01", ""]:
                self.assert_same(historico, {code})

    def test_scenarios_are_meaningful(self):
        historico, _ = make_historico(seed=1)
        found, rows, latest = old_path(historico, {"TCK01"})
        self.assertTrue(found and rows)
        found, rows, latest_illiq = old_path(historico, {"ILLIQ1"})
        self.assertTrue(found)
        self.assertLess(latest_illiq, latest)  # illiquid ticker keeps its own (older) window
        found, rows, _ = old_path(historico, {"NOID01"})
        self.assertTrue(found)
        self.assertEqual(rows, [])  # trades exist but none with identifier

    def test_issuer_like_code_sets(self):
        rnd = random.Random(99)
        historico, codes = make_historico(seed=5)
        for _ in range(60):
            subset = set(rnd.sample(codes, rnd.randint(2, 8)))
            if rnd.random() < 0.3:
                subset.add("MISSING")
            self.assert_same(historico, subset)
        self.assert_same(historico, {"ILLIQ1", "TCK03"})
        self.assert_same(historico, {"ILLIQ1", "ILLIQ2"})
        self.assert_same(historico, {"NOID01"})

    def test_incompatible_index_is_ignored(self):
        historico, _ = make_historico(seed=4, n_days=10)
        built = job.build_trades_recent_index(historico, lookback_days=app_service.TRADES_LOOKBACK_DAYS + 1)
        self.assertIsNone(trades_recent.parse_trades_recent_index(json.loads(json.dumps(built))))
        self.assertIsNone(trades_recent.parse_trades_recent_index({"format": "other"}))

    def test_index_is_much_smaller(self):
        historico, _ = make_historico(seed=6, n_days=120)
        full = len(json.dumps(historico, ensure_ascii=False, separators=(",", ":")))
        compact = len(
            json.dumps(job.build_trades_recent_index(historico), ensure_ascii=False, separators=(",", ":"))
        )
        self.assertLess(compact, full / 5)


if __name__ == "__main__":
    unittest.main()
