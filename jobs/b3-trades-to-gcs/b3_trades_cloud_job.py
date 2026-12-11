from __future__ import annotations

import csv
import gc
import io
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, date as date_cls
from functools import lru_cache
from zoneinfo import ZoneInfo

import requests
from google.cloud import storage

GCS_BUCKET_NAME = os.environ.get("GCS_BUCKET_NAME", "debentures-anbima-am")
GCS_PREFIX = os.environ.get("GCS_PREFIX", "b3_trades")
TABLE_ENDPOINT = os.environ.get("TABLE_ENDPOINT", "Trade")

SAO_PAULO_TZ = ZoneInfo("America/Sao_Paulo")
TARGET_DATE = os.environ.get("TARGET_DATE")

PAGE_SIZE = int(os.environ.get("PAGE_SIZE", "1000"))
CONNECT_TIMEOUT = int(os.environ.get("CONNECT_TIMEOUT", "20"))
READ_TIMEOUT = int(os.environ.get("READ_TIMEOUT", "180"))
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "5"))
SLEEP_BETWEEN_PAGES = float(os.environ.get("SLEEP_BETWEEN_PAGES", "0.4"))

RECENT_BUSINESS_DAYS_TO_ENSURE = int(
    os.environ.get("RECENT_BUSINESS_DAYS_TO_ENSURE", "5")
)
# The most recent N business days are always fetched again, even if their files
# exist: a run before B3 finishes publishing the day (or a partial response)
# would otherwise leave that day incomplete forever. A file is only replaced
# when the new fetch has at least as many rows.
RECENT_BUSINESS_DAYS_TO_REFRESH = int(
    os.environ.get("RECENT_BUSINESS_DAYS_TO_REFRESH", "2")
)

# Compact file consumed by the web app (/trades). It must use the same
# lookback window as TRADES_LOOKBACK_DAYS in services/app_service.py.
TRADES_RECENT_FILENAME = os.environ.get("TRADES_RECENT_FILENAME", "trades-recent.json")
TRADES_RECENT_LOOKBACK_DAYS = int(os.environ.get("TRADES_RECENT_LOOKBACK_DAYS", "10"))
TRADES_RECENT_FORMAT = "trades-recent-v2"

# B3 BDI "Negociação consolidada" (ConsolidatedRecords): per ticker / settlement
# date / "Classificação do negócio" (INTRAGRUPO, EXTRAGRUPO, "-"). Used by the
# web app for volume ex-intragrupo. Only these instrument types are kept.
CONSOLIDATED_TABLE = os.environ.get("CONSOLIDATED_TABLE", "ConsolidatedRecords")
CONSOLIDATED_BUSINESS_DAYS = int(os.environ.get("CONSOLIDATED_BUSINESS_DAYS", "10"))
CONSOLIDATED_WORKERS = int(os.environ.get("CONSOLIDATED_WORKERS", "6"))
CONSOLIDATED_PAGE_SIZE = 1000  # BDI rejects larger pages
# Per-ticker trade history for the web app's ticker panel:
# gs://<bucket>/<GCS_PREFIX>/by_code/<CODE>.json
TRADES_BY_CODE_ENABLED = os.environ.get("TRADES_BY_CODE_ENABLED", "1").lower() not in ("0", "false", "no")
TRADES_BY_CODE_INSTRUMENTS = {"DEB", "CRI", "CRA", "NC"}
TRADES_BY_CODE_WORKERS = int(os.environ.get("TRADES_BY_CODE_WORKERS", "16"))

# Daily volume per ticker for the last VOLUME_HISTORY_WEEKS weeks (weekly
# volume chart and Volume Summary in the web app):
#   gs://<bucket>/<GCS_PREFIX>/volume-daily.json
# Days older than the first daily CSV are backfilled from the B3 "Trade" table
# into archive_csv/ (raw) and daily_volume/ (aggregates), at most
# BACKFILL_MAX_DAYS_PER_RUN days per run, so they never enter historico.
VOLUME_DAILY_ENABLED = os.environ.get("VOLUME_DAILY_ENABLED", "1").lower() not in ("0", "false", "no")
VOLUME_DAILY_FILENAME = os.environ.get("VOLUME_DAILY_FILENAME", "volume-daily.json")
VOLUME_DAILY_FORMAT = "volume-daily-v2"
VOLUME_HISTORY_WEEKS = int(os.environ.get("VOLUME_HISTORY_WEEKS", "53"))
BACKFILL_MAX_DAYS_PER_RUN = int(os.environ.get("BACKFILL_MAX_DAYS_PER_RUN", "30"))

# Ex-intra volume needs the B3 consolidated table (only it says INTRAGRUPO /
# EXTRAGRUPO). Older days are backfilled for CONSOLIDATED_HISTORY_WEEKS weeks,
# at most CONSOLIDATED_BACKFILL_MAX_PER_RUN days per run. A day B3 published
# without these papers (e.g. 2026-12-04) is stored as an empty marker once it
# is older than CONSOLIDATED_EMPTY_MARKER_AFTER_DAYS, so it is not retried forever.
# Backfills (older consolidated days, older trade days) stop once the job has
# run for BACKFILL_TIME_BUDGET_SECONDS, so the files the site reads are always
# rebuilt within the Cloud Run task timeout; the rest continues next run.
JOB_STARTED_AT = time.time()
BACKFILL_TIME_BUDGET_SECONDS = int(os.environ.get("BACKFILL_TIME_BUDGET_SECONDS", "1500"))


def backfill_time_left() -> bool:
    return time.time() - JOB_STARTED_AT < BACKFILL_TIME_BUDGET_SECONDS


CONSOLIDATED_HISTORY_WEEKS = int(os.environ.get("CONSOLIDATED_HISTORY_WEEKS", "53"))
CONSOLIDATED_BACKFILL_MAX_PER_RUN = int(os.environ.get("CONSOLIDATED_BACKFILL_MAX_PER_RUN", "40"))
CONSOLIDATED_EMPTY_MARKER_AFTER_DAYS = int(os.environ.get("CONSOLIDATED_EMPTY_MARKER_AFTER_DAYS", "3"))
# Recent consolidated days are fetched again on every run (the table can be
# completed after the job ran) and replaced when B3 now returns more rows.
CONSOLIDATED_REFRESH_DAYS = int(os.environ.get("CONSOLIDATED_REFRESH_DAYS", "3"))
# Days stored as empty markers are retried while younger than this (B3 may
# republish them).
CONSOLIDATED_EMPTY_RETRY_DAYS = int(os.environ.get("CONSOLIDATED_EMPTY_RETRY_DAYS", "20"))

CONSOLIDATED_INSTRUMENTS = {
    "DEB", "CRI", "CRA", "CRI PÚBLICO", "CRA PÚBLICO", "NC",
}

BASE_URL = (
    "https://arquivos.b3.com.br/bdi/table/"
    "{table_endpoint}/{date}/{date}/{page}/{page_size}"
)

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://arquivos.b3.com.br",
    "Referer": "https://arquivos.b3.com.br/bdi/tabelas?lang=pt-BR",
}


def daily_csv_prefix() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/daily_csv/"


def daily_json_prefix() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/daily_json/"


def daily_csv_blob_name(date_str: str) -> str:
    return f"{daily_csv_prefix()}{date_str}.csv"


def daily_json_blob_name(date_str: str) -> str:
    return f"{daily_json_prefix()}{date_str}.json"


def historico_blob_name() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/historico-trades.json"


def consolidated_prefix() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/consolidated/"


def consolidated_blob_name(date_str: str) -> str:
    return f"{consolidated_prefix()}{date_str}.json"


def trades_by_code_blob_name(code: str) -> str:
    return f"{GCS_PREFIX.rstrip('/')}/by_code/{code}.json"


def volume_daily_blob_name() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/{VOLUME_DAILY_FILENAME}"


def daily_volume_prefix() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/daily_volume/"


def archive_csv_blob_name(date_str: str) -> str:
    return f"{GCS_PREFIX.rstrip('/')}/archive_csv/{date_str}.csv"


def trades_recent_blob_name() -> str:
    return f"{GCS_PREFIX.rstrip('/')}/{TRADES_RECENT_FILENAME}"


def log(msg: str) -> None:
    print(msg, flush=True)


def resolve_target_date() -> str:
    if TARGET_DATE:
        return TARGET_DATE
    return datetime.now(SAO_PAULO_TZ).date().isoformat()


def parse_any_date_to_iso(value: str | None) -> str | None:
    if value is None:
        return None

    s = str(value).strip()
    if not s:
        return None

    if len(s) >= 10 and s[4:5] == "-" and s[7:8] == "-":
        return s[:10]

    m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", s)
    if m:
        dd, mm, yyyy = m.groups()
        return f"{yyyy}-{mm}-{dd}"

    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
    if m:
        mm, dd, yyyy = m.groups()
        return f"{yyyy}-{int(mm):02d}-{int(dd):02d}"

    return None


def format_date_mmddyyyy(value: str | None) -> str | None:
    iso = parse_any_date_to_iso(value)
    if not iso:
        return value
    yyyy, mm, dd = iso.split("-")
    return f"{mm}-{dd}-{yyyy}"


class StringPool:
    """
    Shares identical string values across the ~5M trade rows kept in memory
    (dates, instrument, issuer, status, origin... repeat a lot). Columns whose
    values are mostly unique (ids, prices) stop being pooled once they pass
    max_per_column distinct values, so the pool itself stays small.
    """

    def __init__(self, max_per_column: int = 20000):
        self.max_per_column = max_per_column
        self._by_column: dict[str, dict[str, str]] = {}
        self._disabled: set[str] = set()
        self._keys: dict[str, str] = {}

    def key(self, k: str) -> str:
        return self._keys.setdefault(k, k)

    def value(self, column: str, v):
        if not isinstance(v, str) or column in self._disabled:
            return v
        pool = self._by_column.get(column)
        if pool is None:
            pool = self._by_column[column] = {}
        shared = pool.get(v)
        if shared is not None:
            return shared
        if len(pool) >= self.max_per_column:
            self._disabled.add(column)
            self._by_column.pop(column, None)
            return v
        pool[v] = v
        return v


def normalize_row_dates_to_iso(row: dict, pool: StringPool | None = None) -> dict:
    new_row = {}
    for k, v in row.items():
        parsed = parse_any_date_to_iso(v)
        value = parsed if parsed else v
        if pool is not None:
            k = pool.key(k)
            value = pool.value(k, value)
        new_row[k] = value
    return new_row


def get_column_names(columns_meta: list[dict]) -> list[str]:
    names: list[str] = []
    for i, col in enumerate(columns_meta):
        if isinstance(col, dict):
            name = col.get("name") or f"col_{i}"
        else:
            name = f"col_{i}"
        name = str(name).strip() if name is not None else f"col_{i}"
        if not name:
            name = f"col_{i}"
        names.append(name)
    return names


def normalize_label(s: str | None) -> str:
    if s is None:
        return ""
    return " ".join(str(s).strip().lower().split())


def previous_business_day(d: date_cls) -> date_cls:
    d = d - timedelta(days=1)
    while d.weekday() >= 5:
        d = d - timedelta(days=1)
    return d


def get_recent_business_dates(end_date_str: str, count: int) -> list[str]:
    current = date_cls.fromisoformat(end_date_str)
    dates: list[str] = []

    if current.weekday() >= 5:
        while current.weekday() >= 5:
            current = previous_business_day(current + timedelta(days=1))

    while len(dates) < count:
        if current.weekday() < 5:
            dates.append(current.isoformat())
        current = previous_business_day(current)

    return dates


def fetch_page(session: requests.Session, target_date: str, page: int) -> dict:
    url = BASE_URL.format(
        table_endpoint=TABLE_ENDPOINT,
        date=target_date,
        page=page,
        page_size=PAGE_SIZE,
    )
    last_err = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.post(url, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
            response.raise_for_status()
            return response.json()
        except Exception as e:
            last_err = e
            wait_s = min(2 ** attempt, 20)
            log(f"Page {page} failed on attempt {attempt}/{MAX_RETRIES}: {e}")
            if attempt < MAX_RETRIES:
                log(f"Waiting {wait_s}s before retry...")
                time.sleep(wait_s)

    raise RuntimeError(
        f"Failed to download page {page} after {MAX_RETRIES} attempts"
    ) from last_err


def fetch_table_page(
    session: requests.Session,
    table: str,
    target_date: str,
    page: int,
    page_size: int,
) -> dict:
    url = BASE_URL.format(
        table_endpoint=table,
        date=target_date,
        page=page,
        page_size=page_size,
    )
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.post(url, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
            response.raise_for_status()
            return response.json()
        except Exception as e:
            last_err = e
            wait_s = min(2 ** attempt, 20)
            log(f"{table} page {page} failed on attempt {attempt}/{MAX_RETRIES}: {e}")
            if attempt < MAX_RETRIES:
                time.sleep(wait_s)
    raise RuntimeError(f"Failed to download {table} page {page}") from last_err


def _num(value):
    if value is None or value == "" or value == "-":
        return None
    try:
        return float(value)
    except Exception:
        return None


def fetch_consolidated_rows(session: requests.Session, target_date: str) -> list[list]:
    """
    Downloads the whole ConsolidatedRecords table for one date and keeps only
    CONSOLIDATED_INSTRUMENTS. Row format:
      [code, instrument, settlement_date, quantity, min, avg, max, closing,
       number_of_trades, volume, business_class, osc]
    """
    first = fetch_table_page(session, CONSOLIDATED_TABLE, target_date, 1, CONSOLIDATED_PAGE_SIZE)
    table = first.get("table") or {}
    page_count = int(table.get("pageCount") or 0)
    columns = [c.get("name") for c in (table.get("columns") or [])]
    if not page_count or not columns:
        return []

    idx = {name: i for i, name in enumerate(columns)}
    required = ["TckrSymb", "InstrumentCode", "SettlementDt", "Quantity", "Minimum",
                "Average", "Maximum", "Closing", "NumberOfTrades", "Volume",
                "BusinessClass", "Osc"]
    missing = [c for c in required if c not in idx]
    if missing:
        raise RuntimeError(f"{CONSOLIDATED_TABLE}: unexpected layout, missing {missing}")

    def keep(values):
        out = []
        for v in values or []:
            instrument = str(v[idx["InstrumentCode"]] or "").strip().upper()
            if instrument not in CONSOLIDATED_INSTRUMENTS:
                continue
            code = str(v[idx["TckrSymb"]] or "").strip().upper()
            if not code:
                continue
            out.append([
                code,
                instrument,
                (str(v[idx["SettlementDt"]] or "")[:10]) or None,
                _num(v[idx["Quantity"]]),
                _num(v[idx["Minimum"]]),
                _num(v[idx["Average"]]),
                _num(v[idx["Maximum"]]),
                _num(v[idx["Closing"]]),
                _num(v[idx["NumberOfTrades"]]),
                _num(v[idx["Volume"]]),
                str(v[idx["BusinessClass"]] or "-").strip().upper() or "-",
                _num(v[idx["Osc"]]),
            ])
        return out

    rows = keep(table.get("values"))

    def get_page(page: int):
        return keep((fetch_table_page(
            session, CONSOLIDATED_TABLE, target_date, page, CONSOLIDATED_PAGE_SIZE
        ).get("table") or {}).get("values"))

    with ThreadPoolExecutor(max_workers=CONSOLIDATED_WORKERS) as pool:
        for chunk in pool.map(get_page, range(2, page_count + 1)):
            rows.extend(chunk)

    log(f"{CONSOLIDATED_TABLE} {target_date}: {page_count} page(s), kept {len(rows)} row(s)")
    return rows


def _save_consolidated(client: storage.Client, target_date: str, rows: list[list], empty: bool = False) -> None:
    payload = {"date": target_date, "table": CONSOLIDATED_TABLE, "rows": rows}
    if empty:
        payload["empty"] = True
    upload_bytes(
        client=client,
        bucket_name=GCS_BUCKET_NAME,
        blob_name=consolidated_blob_name(target_date),
        data=json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        content_type="application/json",
    )


def _existing_consolidated_dates(client: storage.Client) -> set[str]:
    out = set()
    for b in client.list_blobs(GCS_BUCKET_NAME, prefix=consolidated_prefix()):
        m = re.search(r"(\d{4}-\d{2}-\d{2})\.json$", b.name)
        if m:
            out.add(m.group(1))
    return out


def _saved_consolidated_info(client: storage.Client, target_date: str) -> tuple[int, bool]:
    """(number of rows, is_empty_marker) of a saved consolidated file; (0, False) if unreadable."""
    try:
        data = json.loads(client.bucket(GCS_BUCKET_NAME).blob(consolidated_blob_name(target_date))
                          .download_as_bytes().decode("utf-8"))
        return len(data.get("rows") or []), bool(data.get("empty"))
    except Exception:
        return 0, False


def consolidated_backfill_dates(requested_date: str, existing: set[str], skip: set[str]) -> list[str]:
    """Business days of the last CONSOLIDATED_HISTORY_WEEKS weeks without a file (newest first)."""
    end = date_cls.fromisoformat(requested_date)
    start = end - timedelta(weeks=CONSOLIDATED_HISTORY_WEEKS)
    out = []
    d = end
    while d >= start:
        iso = d.isoformat()
        if d.weekday() < 5 and iso not in existing and iso not in skip:
            out.append(iso)
        d -= timedelta(days=1)
    return out


def ensure_consolidated_in_bucket(
    client: storage.Client,
    session: requests.Session,
    requested_date: str,
) -> None:
    """
    Keeps gs://<bucket>/<GCS_PREFIX>/consolidated/YYYY-MM-DD.json:
      - last CONSOLIDATED_BUSINESS_DAYS business days; the most recent date is
        always refreshed (the table can be completed later in the day);
      - backfill of older days up to CONSOLIDATED_HISTORY_WEEKS weeks,
        CONSOLIDATED_BACKFILL_MAX_PER_RUN per run (needed for ex-intra volume).
    """
    existing = _existing_consolidated_dates(client)
    recent = get_recent_business_dates(requested_date, CONSOLIDATED_BUSINESS_DAYS)
    today = date_cls.fromisoformat(requested_date)

    def fetch_and_save(target_date: str, saved_rows: int | None = None) -> bool:
        try:
            t0 = time.time()
            rows = fetch_consolidated_rows(session, target_date)
        except Exception as e:
            log(f"WARNING: could not download {CONSOLIDATED_TABLE} for {target_date}: {e}")
            return False
        if saved_rows is not None and rows and len(rows) <= saved_rows:
            log(f"{CONSOLIDATED_TABLE} {target_date}: unchanged ({len(rows)} rows, {saved_rows} saved)")
            return True
        if not rows:
            if saved_rows:
                log(f"{CONSOLIDATED_TABLE} {target_date}: B3 returned no rows; keeping the {saved_rows} saved")
                return True
            age = (today - date_cls.fromisoformat(target_date)).days
            if age >= CONSOLIDATED_EMPTY_MARKER_AFTER_DAYS:
                _save_consolidated(client, target_date, [], empty=True)
                log(f"{CONSOLIDATED_TABLE}: no DEB/CRI/CRA rows for {target_date}; saved empty marker")
            else:
                log(f"{CONSOLIDATED_TABLE}: no rows for {target_date}; not saved (will retry)")
            return True
        _save_consolidated(client, target_date, rows)
        log(f"{CONSOLIDATED_TABLE} {target_date} saved ({len(rows)} rows"
            f"{'' if saved_rows is None else f', was {saved_rows}'}) in {time.time() - t0:.1f}s")
        return True

    for i, target_date in enumerate(recent):
        if target_date not in existing:
            fetch_and_save(target_date)
        elif i < CONSOLIDATED_REFRESH_DAYS:
            saved_rows, _ = _saved_consolidated_info(client, target_date)
            fetch_and_save(target_date, saved_rows=saved_rows)

    # Retry recent days B3 published without these papers (empty markers).
    retry_since = (today - timedelta(days=CONSOLIDATED_EMPTY_RETRY_DAYS)).isoformat()
    for target_date in sorted(existing, reverse=True):
        if target_date < retry_since or target_date in recent[:CONSOLIDATED_REFRESH_DAYS]:
            continue
        saved_rows, empty = _saved_consolidated_info(client, target_date)
        if empty:
            log(f"{CONSOLIDATED_TABLE} {target_date}: empty marker, checking B3 again")
            fetch_and_save(target_date, saved_rows=0)

    if CONSOLIDATED_BACKFILL_MAX_PER_RUN > 0:
        todo = consolidated_backfill_dates(requested_date, existing, skip=set(recent))
        log(f"{CONSOLIDATED_TABLE} backfill: {len(todo)} day(s) missing in the last "
            f"{CONSOLIDATED_HISTORY_WEEKS} weeks; doing at most {CONSOLIDATED_BACKFILL_MAX_PER_RUN} now")
        for target_date in todo[:CONSOLIDATED_BACKFILL_MAX_PER_RUN]:
            if not backfill_time_left():
                log(f"{CONSOLIDATED_TABLE} backfill: time budget reached; continuing next run")
                break
            fetch_and_save(target_date)


def aggregate_consolidated_day(rows: list[list]) -> dict[str, list]:
    """
    Consolidated rows of one day -> {code: [vol_ex_intra, qty_ex_intra, trades_ex_intra, volume_all]}.
    Ex-intra = every group whose "Classificação do negócio" is not INTRAGRUPO.
    Row: [code, instrument, settle, qty, min, avg, max, close, n, volume, class, osc]
    """
    out: dict[str, list] = {}
    for r in rows:
        code = r[0]
        qty, n, vol = r[3] or 0.0, int(r[8] or 0), r[9] or 0.0
        item = out.get(code)
        if item is None:
            item = out[code] = [0.0, 0.0, 0, 0.0]
        item[3] += vol
        if str(r[10] or "").upper() != "INTRAGRUPO":
            item[0] += vol
            item[1] += qty
            item[2] += n
    for item in out.values():
        item[0] = round(item[0], 2)
        item[3] = round(item[3], 2)
    return out


def load_consolidated_aggregates(client: storage.Client, bucket_name: str, since: str) -> dict[str, dict | None]:
    """{date: {code: [...]}} for consolidated files >= since; None for empty markers."""
    out: dict[str, dict | None] = {}
    for blob in client.list_blobs(bucket_name, prefix=consolidated_prefix()):
        m = re.search(r"(\d{4}-\d{2}-\d{2})\.json$", blob.name)
        if not m or m.group(1) < since:
            continue
        try:
            data = json.loads(blob.download_as_bytes().decode("utf-8"))
            rows = data.get("rows") or []
            out[m.group(1)] = aggregate_consolidated_day(rows) if rows else None
        except Exception as e:
            log(f"WARNING: could not read {blob.name}: {e}")
    return out


def load_consolidated_from_bucket(client: storage.Client, bucket_name: str) -> dict[str, list[list]]:
    """Returns {date: rows} for the most recent CONSOLIDATED_BUSINESS_DAYS files."""
    blobs = [
        b for b in client.list_blobs(bucket_name, prefix=consolidated_prefix())
        if re.search(r"\d{4}-\d{2}-\d{2}\.json$", b.name)
    ]
    blobs.sort(key=lambda b: b.name)
    out: dict[str, list[list]] = {}
    for blob in blobs[-CONSOLIDATED_BUSINESS_DAYS:]:
        try:
            data = json.loads(blob.download_as_bytes().decode("utf-8"))
            out[data["date"]] = data.get("rows") or []
        except Exception as e:
            log(f"WARNING: could not read {blob.name}: {e}")
    return out


def date_has_rows(session: requests.Session, target_date: str) -> bool:
    payload = fetch_page(session, target_date, 1)
    table = payload.get("table", {})
    values = table.get("values", [])
    log(f"Probe {target_date}: {len(values)} row(s) on page 1")
    return len(values) > 0


def fetch_all_rows(session: requests.Session, target_date: str) -> tuple[list[dict], list[dict]]:
    all_rows_raw: list[list] = []
    columns_meta: list[dict] | None = None
    page = 1

    while True:
        payload = fetch_page(session, target_date, page)
        table = payload["table"]

        if columns_meta is None:
            columns_meta = table["columns"]

        values = table.get("values", [])
        log(f"Page {page}: {len(values)} rows for {target_date}")

        if not values:
            break

        all_rows_raw.extend(values)

        if len(values) < PAGE_SIZE:
            break

        page += 1
        time.sleep(SLEEP_BETWEEN_PAGES)

    if columns_meta is None:
        raise RuntimeError(f"The B3 API returned no column metadata for {target_date}.")

    col_names = get_column_names(columns_meta)
    row_dicts = [dict(zip(col_names, row)) for row in all_rows_raw]

    return columns_meta, row_dicts


CSV_LABELS = [
    "Data negócio",
    "Instrumento financeiro",
    "Emissor",
    "Código IF",
    "Quantidade negociada",
    "Preço negócio",
    "Volume financeiro (R$)",
    "Taxa negócio",
    "Origem negócio",
    "Horário negócio",
    "Data negócio",
    "Cód. identificador do negócio",
    "Código ISIN",
    "Data liquidação",
    "Situação negócio",
]


def build_friendly_to_technical_map(columns_meta: list[dict]) -> dict[str, list[str]]:
    mapping: dict[str, list[str]] = {}

    for i, col in enumerate(columns_meta):
        if not isinstance(col, dict):
            continue

        tech = col.get("name") or f"col_{i}"
        friendly = (
            col.get("friendlyNamePt")
            or col.get("friendlyName")
            or col.get("label")
            or col.get("title")
        )

        key = normalize_label(friendly)
        if not key:
            continue

        mapping.setdefault(key, []).append(tech)

    return mapping


def get_value_by_friendly_label(
    row: dict,
    friendly_map: dict[str, list[str]],
    label: str,
    occurrence: int = 1,
):
    key = normalize_label(label)
    tech_names = friendly_map.get(key, [])

    if len(tech_names) < occurrence:
        return None

    tech_name = tech_names[occurrence - 1]
    return row.get(tech_name)


def build_csv_bytes(columns_meta: list[dict], row_dicts: list[dict]) -> bytes:
    friendly_map = build_friendly_to_technical_map(columns_meta)

    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=",")
    writer.writerow(CSV_LABELS)

    for row in row_dicts:
        out_row = [
            format_date_mmddyyyy(get_value_by_friendly_label(row, friendly_map, "Data negócio", 1)),
            get_value_by_friendly_label(row, friendly_map, "Instrumento financeiro", 1),
            get_value_by_friendly_label(row, friendly_map, "Emissor", 1),
            get_value_by_friendly_label(row, friendly_map, "Código IF", 1),
            get_value_by_friendly_label(row, friendly_map, "Quantidade negociada", 1),
            get_value_by_friendly_label(row, friendly_map, "Preço negócio", 1),
            get_value_by_friendly_label(row, friendly_map, "Volume financeiro (R$)", 1),
            get_value_by_friendly_label(row, friendly_map, "Taxa negócio", 1),
            get_value_by_friendly_label(row, friendly_map, "Origem negócio", 1),
            get_value_by_friendly_label(row, friendly_map, "Horário negócio", 1),
            format_date_mmddyyyy(get_value_by_friendly_label(row, friendly_map, "Data negócio", 2)),
            get_value_by_friendly_label(row, friendly_map, "Cód. identificador do negócio", 1),
            get_value_by_friendly_label(row, friendly_map, "Código ISIN", 1),
            format_date_mmddyyyy(get_value_by_friendly_label(row, friendly_map, "Data liquidação", 1)),
            get_value_by_friendly_label(row, friendly_map, "Situação negócio", 1),
        ]
        writer.writerow(out_row)

    return ("\ufeff" + buffer.getvalue()).encode("utf-8")


def build_daily_json_bytes(
    target_date: str,
    table_endpoint: str,
    columns_meta: list[dict],
    row_dicts: list[dict],
) -> bytes:
    payload = {
        "date": target_date,
        "table_endpoint": table_endpoint,
        "row_count": len(row_dicts),
        "columns": columns_meta,
        "rows": row_dicts,
    }
    return json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")


def upload_bytes(
    client: storage.Client,
    bucket_name: str,
    blob_name: str,
    data: bytes,
    content_type: str,
) -> None:
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    blob.upload_from_string(data, content_type=content_type)
    log(f"Uploaded gs://{bucket_name}/{blob_name}")


def upload_json_mapping_streaming(
    client: storage.Client,
    bucket_name: str,
    blob_name: str,
    mapping: dict,
) -> int:
    """
    Writes json.dumps(mapping, ensure_ascii=False, separators=(",", ":")) to GCS
    one top-level key at a time, so the multi-GB JSON never exists in memory as
    a whole (that is what got the job OOM-killed at 16 GiB). Same bytes as the
    old upload_bytes(json.dumps(...)) path.
    """
    blob = client.bucket(bucket_name).blob(blob_name)
    blob.content_type = "application/json"
    written = 0
    with blob.open("wb", chunk_size=32 * 1024 * 1024, ignore_flush=True) as fh:
        written += fh.write(b"{")
        for i, (key, value) in enumerate(mapping.items()):
            part = ("," if i else "") + json.dumps(key, ensure_ascii=False) + ":" + json.dumps(
                value, ensure_ascii=False, separators=(",", ":")
            )
            written += fh.write(part.encode("utf-8"))
        written += fh.write(b"}")
    log(f"Uploaded gs://{bucket_name}/{blob_name} ({written / 1024 / 1024:.1f} MB, streamed)")
    return written


def blob_exists(client: storage.Client, bucket_name: str, blob_name: str) -> bool:
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    return blob.exists()


def list_csv_blobs(client: storage.Client, bucket_name: str) -> list[storage.Blob]:
    blobs = list(client.list_blobs(bucket_name, prefix=daily_csv_prefix()))
    return [b for b in blobs if b.name.lower().endswith(".csv")]


def make_unique_headers(headers: list[str]) -> list[str]:
    seen: dict[str, int] = {}
    unique: list[str] = []

    for h in headers:
        key = h.strip() if isinstance(h, str) else h
        if key in seen:
            seen[key] += 1
            unique.append(f"{key}__{seen[key]}")
        else:
            seen[key] = 1
            unique.append(key)

    return unique


def detect_csv_delimiter(sample: str) -> str:
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;")
        return dialect.delimiter
    except Exception:
        return ";" if sample.count(";") > sample.count(",") else ","


def read_csv_blob_rows(
    client: storage.Client,
    bucket_name: str,
    blob_name: str,
) -> tuple[list[str], list[dict]]:
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    size_mb = (blob.size or 0) / (1024 * 1024)
    log(f"--- Reading file: {blob_name} ({size_mb:.2f} MB) ---")

    start_time = time.time()
    raw = blob.download_as_bytes()

    text = None
    used_encoding = None
    for encoding in ("utf-8-sig", "utf-8", "latin1"):
        try:
            text = raw.decode(encoding)
            used_encoding = encoding
            break
        except Exception:
            continue

    if text is None:
        raise RuntimeError(f"Could not decode CSV blob: {blob_name}")

    log(f"{blob_name}: encoding={used_encoding}")
    return parse_csv_text(text, blob_name, start_time)


def parse_csv_text(text: str, blob_name: str, start_time: float | None = None) -> tuple[list[str], list[dict]]:
    start_time = start_time or time.time()
    sample = text[:5000]
    delimiter = detect_csv_delimiter(sample)
    log(f"{blob_name}: delimiter='{delimiter}'")

    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    rows_raw = list(reader)

    if not rows_raw:
        log(f"{blob_name}: file is empty")
        return [], []

    original_headers = [
        str(h).replace("\ufeff", "").strip() if h is not None else ""
        for h in rows_raw[0]
    ]
    unique_headers = make_unique_headers(original_headers)

    total_rows = max(len(rows_raw) - 1, 0)
    log(f"{blob_name}: {total_rows} data row(s) detected")

    rows = []
    for i, raw_row in enumerate(rows_raw[1:], start=1):
        if not any(str(x).strip() for x in raw_row):
            continue

        if len(raw_row) < len(unique_headers):
            raw_row = raw_row + [""] * (len(unique_headers) - len(raw_row))

        row_dict = {
            unique_headers[j]: raw_row[j].strip() if isinstance(raw_row[j], str) else raw_row[j]
            for j in range(len(unique_headers))
        }
        rows.append(row_dict)

        if i % 5000 == 0:
            elapsed = time.time() - start_time
            log(f"{blob_name}: processed {i}/{total_rows} row(s) in {elapsed:.1f}s")

    elapsed_total = time.time() - start_time
    log(f"{blob_name}: DONE ({len(rows)} parsed row(s) in {elapsed_total:.1f}s)")

    return unique_headers, rows


def rebuild_historico_from_daily_csvs(
    client: storage.Client,
    bucket_name: str,
    historico_name: str,
    recent_name: str | None = None,
) -> None:
    """
    Recria apenas o JSON principal:
      gs://<bucket>/<GCS_PREFIX>/historico-trades.json

    Estrutura:
      {
        "YYYY-MM-DD": [
          {...trade row...},
          {...trade row...}
        ]
      }

    Não cria mais:
      - historico-trades-by-ticker.json
      - historico-trades-by-issuer.json
    """
    blobs = list_csv_blobs(client, bucket_name)
    log(f"Found {len(blobs)} daily CSV file(s) under {daily_csv_prefix()}")

    historico: dict[str, list[dict]] = {}
    pool = StringPool()
    volume_by_day: dict[str, dict[str, list]] = {}

    daily_blobs = []
    for blob in blobs:
        file_date_match = re.search(r"(\d{4}-\d{2}-\d{2})\.csv$", blob.name)
        if not file_date_match:
            log(f"Skipping non-daily CSV file: gs://{bucket_name}/{blob.name}")
            continue
        daily_blobs.append((blob, file_date_match.group(1)))

    total_files = len(daily_blobs)
    total_rows_added = 0
    start_all = time.time()

    for idx, (blob, file_date) in enumerate(sorted(daily_blobs, key=lambda x: x[0].name), start=1):
        log(f"Processing file {idx}/{total_files}: {blob.name}")
        _, rows = read_csv_blob_rows(client, bucket_name, blob.name)

        if not rows:
            log(f"Skipping empty file: gs://{bucket_name}/{blob.name}")
            continue

        included = 0
        for row_idx, row in enumerate(rows, start=1):
            normalized_row = normalize_row_dates_to_iso(row, pool)
            historico.setdefault(file_date, []).append(normalized_row)

            included += 1
            total_rows_added += 1

            if row_idx % 10000 == 0:
                log(
                    f"{blob.name}: historico grouping progress "
                    f"{row_idx}/{len(rows)} row(s)"
                )

        log(
            f"Included {included} row(s) from gs://{bucket_name}/{blob.name} "
            f"into historico grouped by date {file_date}"
        )
        if VOLUME_DAILY_ENABLED:
            volume_by_day[file_date] = aggregate_day_volume(historico.get(file_date, []), file_date)

        del rows
    del pool
    gc.collect()

    elapsed_all = time.time() - start_all
    log(
        f"Historical load DONE: {total_rows_added} total row(s), "
        f"{len(historico)} date bucket(s), {elapsed_all:.1f}s"
    )

    compact_kwargs = {"ensure_ascii": False, "separators": (",", ":")}

    # The web app reads the small files below; build them first so the site is
    # updated even if the big historico upload fails.
    if recent_name:
        t0 = time.time()
        consolidated = load_consolidated_from_bucket(client, bucket_name)
        log(f"Consolidated files loaded: {sorted(consolidated)}")
        recent = build_trades_recent_index(historico, consolidated_by_date=consolidated)
        recent_bytes = json.dumps(recent, **compact_kwargs).encode("utf-8")
        upload_bytes(
            client=client,
            bucket_name=bucket_name,
            blob_name=recent_name,
            data=recent_bytes,
            content_type="application/json",
        )
        log(
            f"Recent trades index DONE: {len(recent['codes'])} ticker(s), "
            f"{recent['rows_kept']} row(s), "
            f"{len(recent_bytes) / 1024 / 1024:.1f} MB, {time.time() - t0:.1f}s"
        )
        del recent, recent_bytes, consolidated
        gc.collect()

        if TRADES_BY_CODE_ENABLED:
            t1 = time.time()
            try:
                by_code = build_trades_by_code(historico)
                uploaded = upload_trades_by_code(client, bucket_name, by_code)
                log(f"Trades by code DONE: {uploaded} ticker file(s) in {time.time() - t1:.1f}s")
                del by_code
            except Exception as e:
                log(f"WARNING: trades by code failed: {e}")
            gc.collect()

    if VOLUME_DAILY_ENABLED:
        t3 = time.time()
        try:
            first_csv_date = min(volume_by_day) if volume_by_day else None
            archived = load_daily_volume_from_bucket(client, bucket_name)
            for day, agg in archived.items():
                if day not in volume_by_day:
                    volume_by_day[day] = agg
            since = (datetime.now(SAO_PAULO_TZ).date() - timedelta(weeks=VOLUME_HISTORY_WEEKS + 1)).isoformat()
            consolidated_by_day = load_consolidated_aggregates(client, bucket_name, since)
            payload = build_volume_daily_index(volume_by_day, first_csv_date=first_csv_date,
                                               consolidated_by_day=consolidated_by_day)
            upload_bytes(
                client=client,
                bucket_name=bucket_name,
                blob_name=volume_daily_blob_name(),
                data=json.dumps(payload, **compact_kwargs).encode("utf-8"),
                content_type="application/json",
            )
            log(f"Volume daily index DONE: {len(payload['codes'])} ticker(s), "
                f"{len(payload['dates'])} day(s) from {payload['dates'][0] if payload['dates'] else '-'}, "
                f"{len(payload['classified_dates'])} classified (ex-intra) day(s), "
                f"{time.time() - t3:.1f}s")
        except Exception as e:
            log(f"WARNING: volume daily index failed: {e}")
        del volume_by_day
        gc.collect()

    t2 = time.time()
    upload_json_mapping_streaming(client, bucket_name, historico_name, historico)
    log(f"Historico upload DONE in {time.time() - t2:.1f}s")


# ---------------------------------------------------------------------------
# Compact recent-trades index for the web app
# ---------------------------------------------------------------------------
# The parsing helpers below are exact copies of parse_number / parse_int /
# parse_iso_date / normalize_trade_record in services/app_service.py.
# tests/test_trades_recent.py checks that both produce identical /trades output.
# If you change one side, change the other.

def _app_parse_number(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)

    s = str(value).strip()
    if s == "":
        return None

    s = s.replace("R$", "").replace("%", "").replace(" ", "")

    if "," in s and "." in s:
        if s.rfind(",") > s.rfind("."):
            s = s.replace(".", "").replace(",", ".")
        else:
            s = s.replace(",", "")
    elif "," in s:
        s = s.replace(".", "").replace(",", ".")
    else:
        s = s.replace(",", "")

    try:
        return float(s)
    except Exception:
        return None


def _app_parse_int(value):
    num = _app_parse_number(value)
    if num is None:
        return None
    try:
        return int(round(num))
    except Exception:
        return None


def _app_parse_iso_date(value):
    if value is None:
        return None

    if isinstance(value, date_cls):
        return value.isoformat()

    return _app_parse_iso_date_str(str(value))


@lru_cache(maxsize=8192)
def _app_parse_iso_date_str(value: str):
    # Cached: the historico repeats the same few hundred date strings millions of times.
    s = value.strip()
    if not s:
        return None

    if len(s) >= 10 and s[4:5] == "-" and s[7:8] == "-":
        return s[:10]

    s = s.split("T")[0].split(" ")[0]
    s = s.replace("/", "-")

    for fmt in ("%Y-%m-%d", "%m-%d-%Y", "%m-%d-%y", "%d-%m-%Y", "%d-%m-%y"):
        try:
            dt = datetime.strptime(s, fmt)
            return dt.date().isoformat()
        except Exception:
            pass

    return None


def _app_trade_date(record: dict, fallback_date=None):
    return (
        _app_parse_iso_date(record.get("Data negócio"))
        or _app_parse_iso_date(record.get("Data negócio__2"))
        or _app_parse_iso_date(record.get("Data Negócio"))
        or _app_parse_iso_date(record.get("tradeDate"))
        or _app_parse_iso_date(record.get("Data negociação"))
        or _app_parse_iso_date(fallback_date)
    )


def _app_trade_row(record: dict, trade_date: str) -> list:
    """Row as [date, quantity, price, rate, financial_volume, isin, cod_identificador, settlement_date]."""
    quantity = _app_parse_int(record.get("Quantidade negociada"))
    price = _app_parse_number(record.get("Preço negócio"))
    rate = _app_parse_number(record.get("Taxa negócio"))
    financial_volume = _app_parse_number(record.get("Volume financeiro (R$)"))

    if financial_volume is None and quantity is not None and price is not None:
        financial_volume = quantity * price

    isin = record.get("Código ISIN")
    cod_identificador = record.get("Cód. identificador do negócio")

    return [
        trade_date,
        quantity,
        price,
        rate,
        financial_volume,
        (isin or "").strip() if isinstance(isin, str) else isin,
        (cod_identificador or "").strip()
        if isinstance(cod_identificador, str)
        else cod_identificador,
        _app_parse_iso_date(record.get("Data liquidação")),
    ]


def _has_identifier(cod_identificador) -> bool:
    cod_id_str = str(cod_identificador).strip() if cod_identificador is not None else ""
    return bool(cod_id_str) and cod_id_str != "-"


def _is_cancelled(record: dict) -> bool:
    return str(record.get("Situação negócio") or "").strip().lower().startswith("cancel")


def build_trades_by_code(historico: dict[str, list[dict]]) -> dict[str, list[list]]:
    """
    Confirmed, identified trades per ticker (DEB/CRI/CRA/NC), newest first,
    deduplicated by "Cód. identificador do negócio". Row format:
      [date, quantity, price, rate, financial_volume, settlement_date, time, origin, cod_identificador]
    """
    out: dict[str, dict[str, list]] = {}
    for date_key, day_rows in historico.items():
        if not isinstance(day_rows, list):
            continue
        for record in day_rows:
            if not isinstance(record, dict):
                continue
            instrument = str(record.get("Instrumento financeiro") or "").strip().upper()
            if instrument not in TRADES_BY_CODE_INSTRUMENTS or _is_cancelled(record):
                continue
            code = (record.get("Código IF") or "").strip().upper()
            cod_id = record.get("Cód. identificador do negócio")
            if not code or not _has_identifier(cod_id):
                continue
            trade_date = _app_trade_date(record, fallback_date=date_key)
            if not trade_date:
                continue
            row = _app_trade_row(record, trade_date)  # [date, qty, price, rate, vol, isin, cod_id, settle]
            key = str(cod_id).strip()
            out.setdefault(code, {})[key] = [
                row[0], row[1], row[2], row[3], row[4], row[7],
                str(record.get("Horário negócio") or ""),
                str(record.get("Origem negócio") or ""),
                key,
            ]
    result = {}
    for code, by_id in out.items():
        rows = list(by_id.values())
        rows.sort(key=lambda r: (r[0] or "", r[6] or "", r[8] or ""), reverse=True)
        result[code] = rows
    return result


def upload_trades_by_code(client: storage.Client, bucket_name: str, by_code: dict[str, list[list]]) -> int:
    generated_at = datetime.now(SAO_PAULO_TZ).isoformat(timespec="seconds")
    bucket = client.bucket(bucket_name)

    def put(item):
        code, rows = item
        payload = {
            "code": code,
            "generated_at": generated_at,
            "columns": ["date", "quantity", "price", "rate", "financial_volume",
                        "settlement_date", "time", "origin", "cod_identificador"],
            "rows": rows,
        }
        blob = bucket.blob(trades_by_code_blob_name(code))
        blob.upload_from_string(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            content_type="application/json",
        )
        return 1

    with ThreadPoolExecutor(max_workers=TRADES_BY_CODE_WORKERS) as pool:
        return sum(pool.map(put, by_code.items()))


def build_trades_recent_index(
    historico: dict[str, list[dict]],
    lookback_days: int = TRADES_RECENT_LOOKBACK_DAYS,
    consolidated_by_date: dict[str, list[list]] | None = None,
) -> dict:
    """
    Builds, per ticker ("Código IF"), what the web app's /trades needs:
      - "l": latest trade date of the ticker (any row with a valid date)
      - "r": rows inside [l - (lookback_days - 1), l] that have a valid
             "Cód. identificador do negócio"

    For an issuer query the app uses the max "l" among the tickers; that window
    is always contained in each ticker's own window, so this index is enough to
    reproduce exactly what the app computed from the full historico.
    """
    latest_by_code: dict[str, str] = {}
    # Last traded price per ticker and day (non-cancelled, latest "Horário negócio").
    trade_close: dict[str, dict[str, tuple[str, float]]] = {}

    for date_key, day_rows in historico.items():
        if not isinstance(day_rows, list):
            continue
        for record in day_rows:
            if not isinstance(record, dict):
                continue
            code = (record.get("Código IF") or "").strip().upper()
            if not code:
                continue
            trade_date = _app_trade_date(record, fallback_date=date_key)
            if not trade_date:
                continue
            current = latest_by_code.get(code)
            if current is None or trade_date > current:
                latest_by_code[code] = trade_date

            if not _is_cancelled(record):
                price = _app_parse_number(record.get("Preço negócio"))
                if price:
                    hhmm = str(record.get("Horário negócio") or "")
                    by_day = trade_close.setdefault(code, {})
                    prev = by_day.get(trade_date)
                    if prev is None or hhmm >= prev[0]:
                        by_day[trade_date] = (hhmm, price)

    min_date_by_code = {
        code: (date_cls.fromisoformat(latest) - timedelta(days=lookback_days - 1)).isoformat()
        for code, latest in latest_by_code.items()
    }

    rows_by_code: dict[str, list[list]] = {code: [] for code in latest_by_code}
    kept = 0

    for date_key, day_rows in historico.items():
        if not isinstance(day_rows, list):
            continue
        for record in day_rows:
            if not isinstance(record, dict):
                continue
            code = (record.get("Código IF") or "").strip().upper()
            if not code or code not in latest_by_code:
                continue
            if not _has_identifier(record.get("Cód. identificador do negócio")):
                continue
            trade_date = _app_trade_date(record, fallback_date=date_key)
            if not trade_date:
                continue
            if trade_date < min_date_by_code[code] or trade_date > latest_by_code[code]:
                continue
            rows_by_code[code].append(_app_trade_row(record, trade_date))
            kept += 1

    # Consolidated (intra/extragrupo) groups per ticker and day.
    consolidated_by_date = consolidated_by_date or {}
    cons_by_code: dict[str, dict[str, list[list]]] = {}
    cons_close: dict[str, dict[str, float]] = {}
    for day, rows in consolidated_by_date.items():
        for row in rows:
            code = row[0]
            cons_by_code.setdefault(code, {}).setdefault(day, []).append(row)
            if row[7]:
                cons_close.setdefault(code, {})[day] = row[7]

    def closes_for(code: str) -> dict[str, float]:
        merged = {d: p for d, (_, p) in trade_close.get(code, {}).items()}
        merged.update(cons_close.get(code, {}))  # B3 "Último preço" wins
        return merged

    codes_out = {}
    for code in sorted(set(latest_by_code) | set(cons_by_code)):
        entry: dict = {}
        if code in latest_by_code:
            entry["l"] = latest_by_code[code]
            entry["r"] = rows_by_code.get(code, [])
        closes = closes_for(code)
        if closes:
            last_day = max(closes)
            entry["lp"] = [last_day, closes[last_day]]
        if code in cons_by_code:
            days_sorted = sorted(closes)
            c_rows = []
            for day in sorted(cons_by_code[code]):
                earlier = [d for d in days_sorted if d < day]
                prev_day = earlier[-1] if earlier else None
                for g in cons_by_code[code][day]:
                    # [date, settle, qty, vol, n, class, min, avg, max, close, osc, prev_date, prev_close]
                    c_rows.append([
                        day, g[2], g[3], g[9], g[8], g[10], g[4], g[5], g[6], g[7], g[11],
                        prev_day, closes.get(prev_day) if prev_day else None,
                    ])
            entry["c"] = c_rows
        codes_out[code] = entry

    return {
        "format": TRADES_RECENT_FORMAT,
        "lookback_days": lookback_days,
        "generated_at": datetime.now(SAO_PAULO_TZ).isoformat(timespec="seconds"),
        "source_dates": len(historico),
        "rows_kept": kept,
        "consolidated_dates": sorted(consolidated_by_date),
        "columns": [
            "date",
            "quantity",
            "price",
            "rate",
            "financial_volume",
            "isin",
            "cod_identificador",
            "settlement_date",
        ],
        "consolidated_columns": [
            "date", "settlement_date", "quantity", "volume", "number_of_trades",
            "business_class", "min", "avg", "max", "closing", "osc",
            "prev_date", "prev_close",
        ],
        "codes": codes_out,
    }


def aggregate_day_volume(day_rows: list[dict], file_date: str) -> dict[str, list]:
    """
    Confirmed, identified trades of DEB/CRI/CRA/NC per ticker for one day,
    deduplicated by "Cód. identificador do negócio":
      {code: [volume, quantity, number_of_trades, issuer, instrument]}
    """
    seen: set[str] = set()
    out: dict[str, list] = {}
    for record in day_rows:
        if not isinstance(record, dict):
            continue
        instrument = str(record.get("Instrumento financeiro") or "").strip().upper()
        if instrument not in TRADES_BY_CODE_INSTRUMENTS or _is_cancelled(record):
            continue
        code = (record.get("Código IF") or "").strip().upper()
        cod_id = record.get("Cód. identificador do negócio")
        if not code or not _has_identifier(cod_id):
            continue
        key = str(cod_id).strip()
        if key in seen:
            continue
        seen.add(key)
        vol = _app_parse_number(record.get("Volume financeiro (R$)")) or 0.0
        qty = _app_parse_number(record.get("Quantidade negociada")) or 0.0
        item = out.get(code)
        if item is None:
            item = out[code] = [0.0, 0.0, 0, str(record.get("Emissor") or "").strip(), instrument]
        item[0] += vol
        item[1] += qty
        item[2] += 1
    for item in out.values():
        item[0] = round(item[0], 2)
    return out


def build_volume_daily_index(
    volume_by_day: dict[str, dict[str, list]],
    first_csv_date: str | None = None,
    consolidated_by_day: dict[str, dict | None] | None = None,
) -> dict:
    """
    Per ticker and day, the ex-intra volume (B3 consolidated) and the volume of
    the confirmed trades (B3 negócio a negócio), last VOLUME_HISTORY_WEEKS weeks:
      {"codes": {code: [[date, vol_ex_intra, qty_ex_intra, trades_ex_intra, vol_trades], ...]},
       "names": {code: [issuer (B3), instrument]},
       "dates": [...], "classified_dates": [...]}
    vol_ex_intra is null when B3 did not classify that ticker on that day (no
    consolidated file, an empty one, or the ticker absent from it).
    """
    consolidated_by_day = consolidated_by_day or {}
    all_days = set(volume_by_day) | set(consolidated_by_day)
    if not all_days:
        dates = []
    else:
        last = max(all_days)
        start = (date_cls.fromisoformat(last) - timedelta(weeks=VOLUME_HISTORY_WEEKS)).isoformat()
        dates = sorted(d for d in all_days if d >= start)
    codes: dict[str, list[list]] = {}
    names: dict[str, list[str]] = {}
    classified_dates = []
    for day in dates:
        trades = volume_by_day.get(day) or {}
        cons = consolidated_by_day.get(day)
        if cons:
            classified_dates.append(day)
        for code in sorted(set(trades) | set(cons or {})):
            t = trades.get(code)
            c = (cons or {}).get(code)
            codes.setdefault(code, []).append([
                day,
                c[0] if c else None,
                c[1] if c else None,
                c[2] if c else None,
                t[0] if t else None,
            ])
            if t and (t[3] or code not in names):
                names[code] = [t[3], t[4]]
    return {
        "format": VOLUME_DAILY_FORMAT,
        "generated_at": datetime.now(SAO_PAULO_TZ).isoformat(timespec="seconds"),
        "weeks": VOLUME_HISTORY_WEEKS,
        "first_csv_date": first_csv_date,
        "dates": dates,
        "classified_dates": classified_dates,
        "columns": ["date", "volume_ex_intra", "quantity_ex_intra", "trades_ex_intra", "volume_trades"],
        "codes": codes,
        "names": names,
    }


def load_daily_volume_from_bucket(client: storage.Client, bucket_name: str) -> dict[str, dict[str, list]]:
    out: dict[str, dict[str, list]] = {}
    for blob in client.list_blobs(bucket_name, prefix=daily_volume_prefix()):
        m = re.search(r"(\d{4}-\d{2}-\d{2})\.json$", blob.name)
        if not m:
            continue
        try:
            data = json.loads(blob.download_as_bytes().decode("utf-8"))
            out[m.group(1)] = data.get("codes") or {}
        except Exception as e:
            log(f"WARNING: could not read {blob.name}: {e}")
    return out


def backfill_dates(first_csv_date: str, existing: set[str], today: str) -> list[str]:
    """Business days older than first_csv_date, inside the volume window, still missing (newest first)."""
    start = date_cls.fromisoformat(today) - timedelta(weeks=VOLUME_HISTORY_WEEKS)
    d = date_cls.fromisoformat(first_csv_date) - timedelta(days=1)
    out = []
    while d >= start:
        if d.weekday() < 5 and d.isoformat() not in existing:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out


def backfill_volume_history(client: storage.Client, session: requests.Session, requested_date: str) -> int:
    """Downloads up to BACKFILL_MAX_DAYS_PER_RUN missing older days from B3."""
    csv_dates = sorted(
        m.group(1) for b in list_csv_blobs(client, GCS_BUCKET_NAME)
        if (m := re.search(r"(\d{4}-\d{2}-\d{2})\.csv$", b.name))
    )
    if not csv_dates:
        return 0
    existing = {
        m.group(1) for b in client.list_blobs(GCS_BUCKET_NAME, prefix=daily_volume_prefix())
        if (m := re.search(r"(\d{4}-\d{2}-\d{2})\.json$", b.name))
    }
    todo = backfill_dates(csv_dates[0], existing, requested_date)
    log(f"Volume backfill: {len(todo)} day(s) missing before {csv_dates[0]}; "
        f"doing at most {BACKFILL_MAX_DAYS_PER_RUN} now")
    done = 0
    for target_date in todo[:BACKFILL_MAX_DAYS_PER_RUN]:
        if not backfill_time_left():
            log("Volume backfill: time budget reached; continuing next run")
            break
        t0 = time.time()
        try:
            if not date_has_rows(session, target_date):
                agg = {}   # holiday / no data: remember it so it is not retried
            else:
                columns_meta, row_dicts = fetch_all_rows(session, target_date)
                csv_bytes = build_csv_bytes(columns_meta, row_dicts)
                del row_dicts
                upload_bytes(client, GCS_BUCKET_NAME, archive_csv_blob_name(target_date), csv_bytes, "text/csv")
                _, rows = parse_csv_text(csv_bytes.decode("utf-8-sig"), archive_csv_blob_name(target_date))
                del csv_bytes
                agg = aggregate_day_volume([normalize_row_dates_to_iso(r) for r in rows], target_date)
                del rows
            upload_bytes(
                client, GCS_BUCKET_NAME, f"{daily_volume_prefix()}{target_date}.json",
                json.dumps({"date": target_date, "codes": agg}, ensure_ascii=False,
                           separators=(",", ":")).encode("utf-8"),
                "application/json",
            )
            done += 1
            log(f"Volume backfill {target_date}: {len(agg)} ticker(s) in {time.time() - t0:.1f}s")
        except Exception as e:
            log(f"WARNING: volume backfill failed for {target_date}: {e}")
    return done


def count_csv_rows_in_bucket(client: storage.Client, bucket_name: str, blob_name: str) -> int:
    """Number of data rows (excluding header) of an existing daily CSV."""
    raw = client.bucket(bucket_name).blob(blob_name).download_as_bytes()
    text = raw.decode("utf-8-sig", errors="replace")
    del raw
    rows = list(csv.reader(io.StringIO(text), delimiter=detect_csv_delimiter(text[:5000])))
    return max(len([r for r in rows[1:] if any(str(x).strip() for x in r)]), 0)


def ensure_recent_business_days_in_bucket(
    client: storage.Client,
    session: requests.Session,
    requested_date: str,
) -> list[str]:
    target_dates = get_recent_business_dates(
        requested_date,
        RECENT_BUSINESS_DAYS_TO_ENSURE,
    )
    log(f"Recent business dates to ensure: {target_dates}")

    saved_dates: list[str] = []
    refresh_dates = set(sorted(target_dates)[-RECENT_BUSINESS_DAYS_TO_REFRESH:]) if RECENT_BUSINESS_DAYS_TO_REFRESH > 0 else set()

    for target_date in target_dates:
        csv_name = daily_csv_blob_name(target_date)
        json_name = daily_json_blob_name(target_date)

        csv_exists = blob_exists(client, GCS_BUCKET_NAME, csv_name)
        json_exists = blob_exists(client, GCS_BUCKET_NAME, json_name)
        refresh = target_date in refresh_dates and csv_exists and json_exists

        if csv_exists and json_exists and not refresh:
            log(f"Already present in bucket: {target_date}")
            saved_dates.append(target_date)
            continue

        if refresh:
            log(f"Refreshing recent day {target_date} (file exists, fetching again from B3)...")
        else:
            log(f"Missing file(s) for {target_date}. Querying B3...")
        if not date_has_rows(session, target_date):
            log(f"No B3 data found for {target_date}. Skipping.")
            if refresh:
                saved_dates.append(target_date)
            continue

        columns_meta, row_dicts = fetch_all_rows(session, target_date)
        log(f"Fetched {len(row_dicts)} row(s) for {target_date}")

        if not row_dicts:
            log(f"No rows returned for {target_date}. Skipping save.")
            if refresh:
                saved_dates.append(target_date)
            continue

        if refresh:
            try:
                existing = count_csv_rows_in_bucket(client, GCS_BUCKET_NAME, csv_name)
            except Exception as e:
                log(f"WARNING: could not count rows of {csv_name}: {e}")
                existing = 0
            if len(row_dicts) < existing:
                log(f"{target_date}: B3 returned {len(row_dicts)} row(s) < {existing} already saved. Keeping existing file.")
                saved_dates.append(target_date)
                continue
            if len(row_dicts) == existing:
                log(f"{target_date}: unchanged ({existing} row(s)).")
                saved_dates.append(target_date)
                continue
            log(f"{target_date}: {existing} -> {len(row_dicts)} row(s). Replacing files.")

        csv_bytes = build_csv_bytes(columns_meta, row_dicts)
        upload_bytes(
            client=client,
            bucket_name=GCS_BUCKET_NAME,
            blob_name=csv_name,
            data=csv_bytes,
            content_type="text/csv",
        )

        daily_json_bytes = build_daily_json_bytes(
            target_date=target_date,
            table_endpoint=TABLE_ENDPOINT,
            columns_meta=columns_meta,
            row_dicts=row_dicts,
        )
        upload_bytes(
            client=client,
            bucket_name=GCS_BUCKET_NAME,
            blob_name=json_name,
            data=daily_json_bytes,
            content_type="application/json",
        )

        saved_dates.append(target_date)

    return saved_dates


def main() -> None:
    requested_date = resolve_target_date()

    log("Starting B3 trade ingestion job...")
    log(f"Bucket: {GCS_BUCKET_NAME}")
    log(f"Prefix: {GCS_PREFIX}")
    log(f"Table endpoint: {TABLE_ENDPOINT}")
    log(f"Requested date: {requested_date}")
    log(f"Page size: {PAGE_SIZE}")
    log(f"Recent business days to ensure: {RECENT_BUSINESS_DAYS_TO_ENSURE}")

    session = requests.Session()
    session.headers.update(HEADERS)
    client = storage.Client()

    ensured_dates = ensure_recent_business_days_in_bucket(
        client=client,
        session=session,
        requested_date=requested_date,
    )
    log(f"Dates ensured in bucket: {ensured_dates}")

    ensure_consolidated_in_bucket(
        client=client,
        session=session,
        requested_date=requested_date,
    )

    if VOLUME_DAILY_ENABLED and BACKFILL_MAX_DAYS_PER_RUN > 0:
        try:
            backfill_volume_history(client, session, requested_date)
        except Exception as e:
            log(f"WARNING: volume backfill step failed: {e}")

    rebuild_historico_from_daily_csvs(
        client=client,
        bucket_name=GCS_BUCKET_NAME,
        historico_name=historico_blob_name(),
        recent_name=trades_recent_blob_name(),
    )

    log("Job finished successfully.")


if __name__ == "__main__":
    main()
