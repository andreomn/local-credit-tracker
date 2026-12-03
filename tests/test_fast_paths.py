"""
The issuer index and the warm-up must not change any response.

    python -m unittest tests.test_fast_paths -v
"""
import random
import unittest

from tests.test_trades_recent import app_service  # noqa: F401  (stubs GCS)
from services import warmup

ISSUERS = [
    "Hapvida Participacoes e Investimentos S.A.",
    "HAPVIDA PARTICIPAÇÕES E INVESTIMENTOS S/A",
    "BCBF Participações S.A.",
    "Eletropaulo Metrop. Eletric. de S.p. S.A.",
    "Eletropaulo Metropol. Eletr. de S.p. S.A.",
    "Armac Locacao Logistica e Servicos S.A.",
    "Anima Holding S.A.",
    "Vamos Locacao de Caminhoes Maquinas e Equipamentos S.A.",
    "Vamos Locacao de Caminhoes, Maquinas e Equipamentos S.A.",
    "Light Servicos de Eletricidade S.A.",
    "Light Serviços de Eletricidade S.A.",
    "Light S.A.",
    "  rumo   s.a. ",
    "",
    None,
]


def make_hist(seed, asset_type, n_codes=120):
    rnd = random.Random(seed)
    hist = {}
    for i in range(n_codes):
        code = f"{'C' if asset_type == 'cri/cra' else 'D'}{i:04d}"
        base = rnd.choice(ISSUERS)
        series = []
        for d in range(rnd.randint(1, 15)):
            issuer = base if rnd.random() > 0.1 else rnd.choice(ISSUERS)  # renamed issuers
            for index in rnd.sample(["CDI", "IPCA", "PRE"], rnd.randint(1, 2)):
                series.append({
                    "date": f"2026-11-{d + 1:02d}",
                    "issuer": issuer,
                    "type": asset_type,
                    "index": index,
                    "taxa_indicativa": round(rnd.uniform(0, 15), 4),
                    "brl_cents": round(rnd.uniform(60, 105), 4),
                    "pu": round(rnd.uniform(600, 1100), 6),
                    "maturity_date": "2030-01-01",
                })
        hist[code] = series
    return hist


class FastPathsTest(unittest.TestCase):
    def setUp(self):
        import app as appmod

        self.deb = make_hist(1, "debenture")
        self.cri = make_hist(2, "cri/cra", n_codes=60)
        self._orig = (app_service.load_history, app_service.load_volume_map)
        app_service.load_history = (
            lambda asset_class="debenture", force=False: self.cri if asset_class == "cricra" else self.deb
        )
        app_service.load_volume_map = lambda force=False: {}
        app_service._issuer_index.clear()
        app_service._issuers_cache.clear()
        app_service._latest_rows_cache.clear()
        self.client = appmod.app.test_client()

    def tearDown(self):
        app_service.load_history, app_service.load_volume_map = self._orig
        app_service._issuer_index.clear()
        app_service._issuers_cache.clear()
        app_service._latest_rows_cache.clear()
        app_service.BACKGROUND_REFRESH_ACTIVE = False

    # ---- reference implementations of the previous behaviour (full scan) ----
    def _old_issuer_data(self, ac, q):
        hist = self.cri if ac == "cricra" else self.deb
        q_norm = app_service.normalize_text_search(q)
        rows = []
        for code, series in hist.items():
            for p in series:
                n = app_service.normalize_text_search(p.get("issuer"))
                if n and q_norm in n:
                    rows.append((code, p["date"], p["index"]))
        return sorted(rows)

    def _old_find_codes(self, q):
        q_norm = app_service.normalize_text_search(q)
        if not q_norm:
            return []
        out = set()
        for hist in (self.deb, self.cri):
            for code, series in hist.items():
                if any((n := app_service.normalize_text_search(p.get("issuer"))) and q_norm in n for p in series):
                    out.add(code)
        return sorted(out)

    def _old_issuers(self, ac):
        hists = [self.deb, self.cri] if ac == "trades" else [self.cri if ac == "cricra" else self.deb]
        return sorted({app_service.clean_issuer_py(p.get("issuer")) for h in hists for s in h.values() for p in s} - {""})

    def test_issuer_data_finds_everything_it_found_before(self):
        for q in ["hapvida", "HAPVIDA PARTICIPAÇÕES", "eletropaulo", "s.a.", "rumo", "xyz", "a"]:
            for ac in ("debenture", "cricra"):
                new = self.client.get("/issuer-data", query_string={"asset_class": ac, "issuer": q}).get_json()
                new_keys = sorted((r["code"], r["date"], r["index"]) for r in new)
                self.assertTrue(set(self._old_issuer_data(ac, q)) <= set(new_keys), (q, ac))
                order = [(r["code"], r["date"]) for r in new]
                self.assertEqual(order, sorted(order))  # same ordering rule as before

    def test_find_codes_finds_everything_it_found_before(self):
        for q in ["hapvida", "bcbf", "eletropaulo metrop", "s.a", "", "nada"]:
            self.assertTrue(set(self._old_find_codes(q)) <= set(app_service.find_codes_for_issuer(q)), q)

    def test_issuer_list_has_one_name_per_company(self):
        for ac in ("debenture", "cricra", "trades"):
            new = self.client.get(f"/issuers?asset_class={ac}").get_json()
            keys = [app_service.normalize_company_for_match(n) for n in new]
            self.assertEqual(len(keys), len(set(keys)), ac)  # no duplicates after normalization
            old_keys = {app_service.normalize_company_for_match(n) for n in self._old_issuers(ac)}
            self.assertEqual(set(keys), old_keys, ac)  # same companies as before
        names = self.client.get("/issuers?asset_class=trades").get_json()
        hap = [n for n in names if "hapvida" in n.lower()]
        self.assertEqual(hap, ["Hapvida Participações e Investimentos S.A."])  # accented variant wins
        self.assertEqual(len([n for n in names if n.lower().startswith("vamos")]), 1)  # comma / no comma
        light = sorted(n for n in names if n.lower().startswith("light"))
        self.assertEqual(light, ["Light S.A.", "Light Serviços de Eletricidade S.A."])  # different companies stay

    def test_selected_name_returns_all_spellings(self):
        # Picking the single listed name must return the tickers of every spelling.
        name = "Hapvida Participações e Investimentos S.A."
        rows = self.client.get("/issuer-data", query_string={"asset_class": "debenture", "issuer": name}).get_json()
        expected = set(self._old_issuer_data("debenture", "Hapvida Participacoes e Investimentos S.A.")) | set(
            self._old_issuer_data("debenture", "HAPVIDA PARTICIPAÇÕES E INVESTIMENTOS S/A")
        )
        self.assertEqual({(r["code"], r["date"], r["index"]) for r in rows}, expected)
        self.assertEqual({r["issuer"] for r in rows}, {name})  # one title for the whole group
        self.assertTrue(set(app_service.find_codes_for_issuer(name)) >= {c for c, _, _ in expected})

    def test_index_follows_history_object(self):
        app_service.get_issuer_index("debenture", build=True)
        self.assertIsNotNone(app_service.get_issuer_index("debenture"))
        self.deb = make_hist(9, "debenture")  # "refreshed" history -> stale index is not used
        self.assertIsNone(app_service.get_issuer_index("debenture"))

    def test_warmup_builds_everything_and_healthz(self):
        warmup._ready.clear()
        warmup._state.update({"started_at": None, "ready_at": None, "errors": []})
        orig_tr = warmup.trades_recent.load_trades_recent
        warmup.trades_recent.load_trades_recent = lambda force=False: None
        try:
            self.assertEqual(self.client.get("/healthz").status_code, 503)
            warmup._state["started_at"] = 1e18  # not timed out
            self.assertTrue(warmup.load_all(force=False))
            warmup._ready.set()
            r = self.client.get("/healthz")
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.get_json()["warm"])
            self.assertIsNotNone(app_service.get_issuer_index("debenture"))
            self.assertIn("trades", app_service._issuers_cache)
            self.assertIn("debenture", app_service._latest_rows_cache)
        finally:
            warmup.trades_recent.load_trades_recent = orig_tr
            warmup._ready.clear()

    def test_warmup_timeout_never_blocks_deploy(self):
        warmup._ready.clear()
        warmup._state["started_at"] = 0  # started long ago
        self.assertTrue(warmup.is_ready())
        warmup._state["started_at"] = None

    def test_refresh_endpoint_single_flight_and_rate_limit(self):
        orig_tr = warmup.trades_recent.load_trades_recent
        warmup.trades_recent.load_trades_recent = lambda force=False: None
        try:
            warmup._ready.clear()
            app_service.BACKGROUND_REFRESH_ACTIVE = False
            self.assertEqual(self.client.post("/internal/refresh").get_json()["result"], "not_warm")
            self.assertEqual(self.client.get("/internal/refresh").status_code, 405)  # POST only

            warmup._ready.set()
            app_service.BACKGROUND_REFRESH_ACTIVE = True
            warmup._state["loaded_at"] = 0
            r = self.client.post("/internal/refresh")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.get_json()["result"], "ok")
            self.assertEqual(self.client.post("/internal/refresh").get_json()["result"], "recent")

            warmup._state["loaded_at"] = 0
            warmup._refresh_lock.acquire()
            try:
                self.assertEqual(warmup.refresh_now(), "busy")
            finally:
                warmup._refresh_lock.release()
        finally:
            warmup.trades_recent.load_trades_recent = orig_tr
            warmup._ready.clear()
            warmup._state["loaded_at"] = None

    def test_safety_net_starts_refresh_when_stale(self):
        started = []
        orig = warmup.refresh_now
        warmup.refresh_now = lambda *a, **k: started.append(1)
        try:
            warmup._state["loaded_at"] = 1  # very old
            warmup.maybe_refresh_in_background()
            import time as _t
            _t.sleep(0.2)
            self.assertEqual(started, [1])
            started.clear()
            warmup._state["loaded_at"] = _t.time()
            warmup.maybe_refresh_in_background()
            _t.sleep(0.1)
            self.assertEqual(started, [])
        finally:
            warmup.refresh_now = orig
            warmup._state["loaded_at"] = None

    def test_background_refresh_flag_keeps_caches_valid(self):
        self.assertFalse(app_service.is_cache_valid(0))
        app_service.BACKGROUND_REFRESH_ACTIVE = True
        self.assertTrue(app_service.is_cache_valid(0))

    def test_tables_force_rebuild(self):
        a = self.client.get("/tables?asset_class=debenture").get_json()
        rows1, _ = app_service.build_latest_rows(asset_class="debenture")
        rows2, _ = app_service.build_latest_rows(asset_class="debenture", force=True)
        self.assertEqual(rows1, rows2)
        self.assertEqual(a, self.client.get("/tables?asset_class=debenture").get_json())


class RealLoadersTest(unittest.TestCase):
    """Runs the real load_history / load_volume_map (GCS replaced by fakes), incl. force=True."""

    def setUp(self):
        import json as _json
        hist = make_hist(5, "debenture", n_codes=20)
        hist.update(make_hist(6, "cri/cra", n_codes=10))
        self.payload = _json.dumps(hist).encode("utf-8")
        payload = self.payload
        calls = self.calls = []

        class Blob:
            def __init__(self, name):
                self.name = name

            def download_as_bytes(self):
                calls.append(self.name)
                return payload

            def download_as_text(self, encoding="utf-8"):
                calls.append(self.name)
                return "Código;Volume Emissão\nD0001;1000\n"

        class Client:
            def bucket(self, _name):
                return type("B", (), {"blob": lambda s, n: Blob(n)})()

        self._orig_client = app_service.storage.Client
        app_service.storage.Client = Client

    def tearDown(self):
        app_service.storage.Client = self._orig_client
        app_service._history_cache = None
        app_service._history_cache_cricra = None
        app_service._volume_cache = None
        app_service.BACKGROUND_REFRESH_ACTIVE = False

    def test_force_reload_works_and_swaps_objects(self):
        load_history = app_service.__dict__["load_history"]
        if getattr(load_history, "__module__", "") != app_service.__name__:
            self.skipTest("load_history replaced by another test")
        h1 = app_service.load_history(asset_class="debenture", force=True)
        c1 = app_service.load_history(asset_class="cricra")
        self.assertTrue(h1 and c1)
        h2 = app_service.load_history(asset_class="debenture", force=True)
        self.assertIsNot(h1, h2)
        self.assertEqual(h1, h2)
        self.assertEqual(app_service.load_volume_map(force=True), {"D0001": "1000"})
        self.assertEqual(len([c for c in self.calls if c.endswith(".json")]), 2)


if __name__ == "__main__":
    unittest.main()
