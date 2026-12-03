"""
Cache warm-up and background refresh.

On Cloud Run the first request used to download and parse the whole ANBIMA
history (166 MB) and then build the Top 30 tables and the issuer list, so the
first visit after the service scaled from zero waited 10-16 s, and every
CACHE_SECONDS the next visitor waited again.

Now, as soon as the container starts:
  1. a background thread loads every cache and builds the derived data
     (tables, issuer lists, issuer index, B3 trades index);
  2. /healthz answers 200 only after that (used as the Cloud Run startup probe,
     so traffic is routed to an instance only when it is warm);
  3. the same thread reloads everything every CACHE_SECONDS and swaps it in,
     while requests keep being answered from the previous copy.

Nothing here changes what any endpoint returns.
"""
import os
import threading
import time

from . import app_service as legacy
from . import trades_recent

WARMUP_MAX_SECONDS = int(os.environ.get("WARMUP_MAX_SECONDS", "150"))
REFRESH_SECONDS = int(os.environ.get("CACHE_REFRESH_SECONDS", str(legacy.CACHE_SECONDS)))

_state = {"started_at": None, "ready_at": None, "last_refresh": None, "errors": []}
_ready = threading.Event()
_started = False
_start_lock = threading.Lock()


def _step(name, fn):
    t0 = time.time()
    try:
        fn()
        print(f"[warmup] {name}: {time.time() - t0:.1f}s")
        return True
    except Exception as e:
        msg = f"{name}: {e}"
        _state["errors"].append(msg)
        print(f"[warmup] ERRO {msg}")
        return False


def _build_derived(force):
    ok = True
    for key in ("debenture", "cricra"):
        ok &= _step(f"tabelas {key}", lambda k=key: legacy.build_latest_rows(asset_class=k, force=force))
        ok &= _step(f"índice de emissores {key}", lambda k=key: legacy.get_issuer_index(k, build=True))
    for key in ("debenture", "cricra", "trades"):
        def issuers(k=key):
            values = legacy.compute_issuers(k)
            with legacy._issuers_cache_lock:
                legacy._issuers_cache[k] = {"loaded_at": time.time(), "issuers": values}
        ok &= _step(f"emissores {key}", issuers)
    return ok


def load_all(force=False):
    t0 = time.time()
    ok = True
    ok &= _step("histórico ANBIMA", lambda: legacy.load_history(asset_class="debenture", force=force))
    ok &= _step("volumes", lambda: legacy.load_volume_map(force=force))
    ok &= _step("índice de trades B3", lambda: trades_recent.load_trades_recent(force=force))
    ok &= _build_derived(force)
    print(f"[warmup] {'renovação' if force else 'aquecimento'} {'ok' if ok else 'com erros'} em {time.time() - t0:.1f}s")
    return ok


def _run():
    _state["started_at"] = time.time()
    ok = load_all(force=False)
    _state["ready_at"] = time.time()
    _ready.set()
    if not ok:
        # Keep the old per-request TTL behaviour if something failed.
        print("[warmup] renovação em segundo plano desligada por causa de erros no aquecimento")
        return

    legacy.BACKGROUND_REFRESH_ACTIVE = True
    while True:
        time.sleep(REFRESH_SECONDS)
        try:
            if load_all(force=True):
                _state["last_refresh"] = time.time()
        except Exception as e:  # never let the refresher die silently
            print(f"[warmup] ERRO na renovação: {e}")


def start():
    """Starts the warm-up thread once per process."""
    global _started
    with _start_lock:
        if _started:
            return
        _started = True
    threading.Thread(target=_run, name="cache-warmup", daemon=True).start()


def is_ready():
    if _ready.is_set():
        return True
    started = _state["started_at"]
    # Never block a deploy forever: after WARMUP_MAX_SECONDS report ready and
    # let requests load lazily, as before.
    return started is not None and time.time() - started > WARMUP_MAX_SECONDS


def status():
    return {
        "ready": is_ready(),
        "warm": _ready.is_set(),
        "background_refresh": legacy.BACKGROUND_REFRESH_ACTIVE,
        "started_at": _state["started_at"],
        "ready_at": _state["ready_at"],
        "last_refresh": _state["last_refresh"],
        "errors": _state["errors"][-5:],
    }
