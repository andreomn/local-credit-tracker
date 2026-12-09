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
  3. caches are refreshed by POST /internal/refresh (Cloud Scheduler, every
     2 h). The reload runs inside that request, so it gets CPU even with
     "CPU only during requests" billing, while other requests keep being
     answered from the previous copy. If no refresh happens for MAX_STALE_SECONDS
     (scheduler missing or failing), the next visitor's request starts one in
     the background instead.

Nothing here changes what any endpoint returns.
"""
import gc
import os
import threading
import time

from . import app_service as legacy
from . import trades_recent
from . import volume

WARMUP_MAX_SECONDS = int(os.environ.get("WARMUP_MAX_SECONDS", "150"))
MAX_STALE_SECONDS = int(os.environ.get("CACHE_MAX_STALE_SECONDS", str(int(legacy.CACHE_SECONDS * 1.5))))
MIN_REFRESH_INTERVAL = int(os.environ.get("CACHE_MIN_REFRESH_INTERVAL", "600"))

_state = {"started_at": None, "ready_at": None, "loaded_at": None, "last_refresh": None, "errors": []}
_ready = threading.Event()
_started = False
_start_lock = threading.Lock()
_refresh_lock = threading.Lock()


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
    _step("volume diário B3", lambda: volume.load_volume_daily(force=force))
    ok &= _build_derived(force)
    _step("volume summary", lambda: volume.compute_volume_summary(7))
    print(f"[warmup] {'renovação' if force else 'aquecimento'} {'ok' if ok else 'com erros'} em {time.time() - t0:.1f}s")
    return ok


def _run():
    _state["started_at"] = time.time()
    ok = load_all(force=False)
    _state["ready_at"] = time.time()
    _ready.set()
    if not ok:
        # Keep the old per-request TTL behaviour if something failed.
        print("[warmup] renovação controlada desligada por causa de erros no aquecimento")
        return
    _state["loaded_at"] = time.time()
    legacy.BACKGROUND_REFRESH_ACTIVE = True


def refresh_now(force_interval=False):
    """
    Reloads every cache and swaps it in. Single-flight: returns immediately
    ("busy") if a refresh is already running, and skips ("recent") when the
    last one finished less than MIN_REFRESH_INTERVAL seconds ago.
    """
    if not _ready.is_set() or not legacy.BACKGROUND_REFRESH_ACTIVE:
        return "not_warm"
    loaded = _state["loaded_at"] or 0
    if not force_interval and time.time() - loaded < MIN_REFRESH_INTERVAL:
        return "recent"
    if not _refresh_lock.acquire(blocking=False):
        return "busy"
    try:
        ok = load_all(force=True)
        gc.collect()
        if ok:
            _state["loaded_at"] = _state["last_refresh"] = time.time()
            return "ok"
        return "error"
    except Exception as e:
        print(f"[warmup] ERRO na renovação: {e}")
        return "error"
    finally:
        _refresh_lock.release()


def maybe_refresh_in_background():
    """Safety net when the scheduler is missing: refresh if data is too old."""
    loaded = _state["loaded_at"]
    if loaded and time.time() - loaded > MAX_STALE_SECONDS and not _refresh_lock.locked():
        threading.Thread(target=refresh_now, name="cache-refresh", daemon=True).start()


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
        "loaded_at": _state["loaded_at"],
        "last_refresh": _state["last_refresh"],
        "errors": _state["errors"][-5:],
    }
