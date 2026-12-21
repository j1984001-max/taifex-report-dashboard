#!/usr/bin/env python3
from __future__ import annotations

import csv
import copy
import html as html_lib
import io
import json
import os
import re
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import wraps
from html.parser import HTMLParser
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo
from foreign_levels import with_foreign_levels
from daily_watch import with_daily_watch
from taifex_calendar import is_business_day
from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase.cidfonts import UnicodeCIDFont
from reportlab.pdfbase import pdfmetrics
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle


ROOT = Path(__file__).resolve().parent
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8000"))
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "https://taifex-report-dashboard.onrender.com").rstrip("/")
RAW_SNAPSHOT_BASE_URL = os.environ.get(
    "RAW_SNAPSHOT_BASE_URL",
    "https://raw.githubusercontent.com/j1984001-max/taifex-report-dashboard/main/snapshots",
).rstrip("/")
CACHE_DIR = ROOT / ".cache"
SNAPSHOT_DIR = ROOT / "snapshots"
LATEST_REPORT_CACHE_TTL = int(os.environ.get("LATEST_REPORT_CACHE_TTL", "21600"))
HISTORICAL_REPORT_CACHE_TTL = int(os.environ.get("HISTORICAL_REPORT_CACHE_TTL", "604800"))
TAIFEX = "https://www.taifex.com.tw"
BQ888 = "https://www.bq888.taifex.com.tw"
REQUEST_TIMEOUT_SECONDS = int(os.environ.get("REQUEST_TIMEOUT_SECONDS", "20"))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
}

TARGET_FUTURES_PRODUCTS = {"臺股期貨", "小型臺指期貨", "微型臺指期貨", "電子期貨", "金融期貨"}
TARGET_OPTION_PRODUCT = "臺指選擇權"
TARGET_LARGE_TRADER = "臺股期貨(TX+MTX/4+TMF/20)"
US_EASTERN = ZoneInfo("America/New_York")
TW_TZ = ZoneInfo("Asia/Taipei")
MONTH_NAMES = {
    "January": 1,
    "February": 2,
    "March": 3,
    "April": 4,
    "May": 5,
    "June": 6,
    "July": 7,
    "August": 8,
    "September": 9,
    "October": 10,
    "November": 11,
    "December": 12,
}
TSMC_FALLBACK_EVENT = {
    "title": "台積電下一次已公告法人說明會",
    "sourceTitle": "TSMC Official IR",
    "sourceUrl": "https://investor.tsmc.com/english/financial-calendar",
    "sourceDateTime": "2026/04/16 14:00-15:30（台灣時間）",
    "taiwanDateTime": "2026/04/16 14:00-15:30",
    "status": "官方已公告",
    "note": "TSMC Financial Calendar 顯示下一次法說為 2026/04/16 1Q'26 Results - Earnings Conference and Conference Call。",
}
TSMC_EVENT_DATE = datetime(2026, 4, 16, 14, 0, tzinfo=TW_TZ)
BLS_STATIC_2026 = [
    {
        "title": "非農就業報告",
        "sourceUrl": "https://www.bls.gov/schedule/news_release/empsit.htm",
        "sourceTitle": "BLS",
        "month": 4,
        "day": 3,
        "hour": 8,
        "minute": 30,
        "note": "Employment Situation for March 2026",
    },
    {
        "title": "CPI",
        "sourceUrl": "https://www.bls.gov/schedule/news_release/cpi.htm",
        "sourceTitle": "BLS",
        "month": 4,
        "day": 10,
        "hour": 8,
        "minute": 30,
        "note": "Consumer Price Index for March 2026",
    },
    {
        "title": "PPI（生產者物價指數）",
        "sourceUrl": "https://www.bls.gov/schedule/news_release/ppi.htm",
        "sourceTitle": "BLS",
        "month": 4,
        "day": 14,
        "hour": 8,
        "minute": 30,
        "note": "Producer Price Index for March 2026",
    },
]
SETTLEMENT_SOURCE_URLS = {
    "taifex_index": "https://www.taifex.com.tw/cht/2/tx",
    "taifex_m1f": "https://www.taifex.com.tw/cht/2/m1F",
    "taifex_us": "https://www.taifex.com.tw/cht/2/spf",
    "taifex_ftse100": "https://www.taifex.com.tw/cht/2/f1f",
    "sgx_ftse_taiwan": "https://www.sgx.com/derivatives/products/twnfc",
}
CNYES_EVENTS_URL = "https://www.cnyes.com/economy/events"
CNYES_WS_BASE = "https://ws.api.cnyes.com"
CNYES_WS_HEADERS = {
    **HEADERS,
    "X-System-Kind": "LOBBY",
    "X-platform": "WEB",
}
CNYES_EVENT_KEYWORDS = (
    "非農",
    "cpi",
    "ppi",
    "gdp",
    "pmi",
    "利率決議",
    "利率",
    "央行",
    "fomc",
    "就業",
    "失業",
    "通膨",
    "貿易",
    "零售",
    "消費者信心",
)
CNYES_EXCLUDE_KEYWORDS = (
    "財報",
    "業績",
    "盤前",
    "盤後",
    "法說",
    "股東會",
)

pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))

CACHE_DIR.mkdir(exist_ok=True)
SNAPSHOT_DIR.mkdir(exist_ok=True)
REPORT_CACHE_LOCK = threading.Lock()
REPORT_CACHE_MEMORY: dict[str, dict[str, Any]] = {}
REMOTE_SNAPSHOT_CACHE_TTL = int(os.environ.get("REMOTE_SNAPSHOT_CACHE_TTL", "60"))
REMOTE_SNAPSHOT_CACHE_MEMORY: dict[str, dict[str, Any]] = {}
REQUEST_LOCK = threading.Lock()
LAST_REQUEST_AT = 0.0
REQUEST_MIN_INTERVAL_SECONDS = float(os.environ.get("REQUEST_MIN_INTERVAL_SECONDS", "1.25"))
REQUEST_MAX_RETRIES = int(os.environ.get("REQUEST_MAX_RETRIES", "4"))
REQUEST_RETRY_BASE_SECONDS = float(os.environ.get("REQUEST_RETRY_BASE_SECONDS", "30"))
REPORT_FETCH_CONTEXT: ContextVar[dict | None] = ContextVar("report_fetch_context", default=None)
REPORT_BUILD_DATE_CONTEXT: ContextVar[str | None] = ContextVar("report_build_date", default=None)
REPORT_FAST_BUILD_CONTEXT: ContextVar[bool] = ContextVar("report_fast_build", default=False)


@dataclass
class FastFetchAttempt:
    date: str
    history: dict
    pages: dict = field(default_factory=dict)
    page_hits: int = 0
    history_hits: int = 0


FAST_FETCH_ATTEMPT: ContextVar[FastFetchAttempt | None] = ContextVar("fast_fetch_attempt", default=None)


@contextmanager
def fast_fetch_attempt(date: str, history: dict):
    attempt = FastFetchAttempt(date, history)
    token = FAST_FETCH_ATTEMPT.set(attempt)
    try:
        yield attempt
    finally:
        FAST_FETCH_ATTEMPT.reset(token)


def cache_report_fetch(fetch):
    @wraps(fetch)
    def cached(*args, **kwargs):
        cache = REPORT_FETCH_CONTEXT.get()
        if cache is None:
            return fetch(*args, **kwargs)
        key = (fetch.__name__, args, tuple(sorted(kwargs.items())))
        if key not in cache:
            attempt = FAST_FETCH_ATTEMPT.get()
            date = args[0] if args else kwargs.get("report_date")
            historical = (attempt is not None and REPORT_FAST_BUILD_CONTEXT.get()
                          and REPORT_BUILD_DATE_CONTEXT.get() == attempt.date and isinstance(date, str)
                          and re.fullmatch(r"\d{4}/\d{2}/\d{2}", date) is not None and date < attempt.date)
            if historical and key in attempt.history:
                attempt.history_hits += 1
                cache[key] = copy.deepcopy(attempt.history[key])
            else:
                cache[key] = fetch(*args, **kwargs)
                if historical and cache[key]:
                    attempt.history[key] = copy.deepcopy(cache[key])
        return cache[key]
    return cached


def isolated_report_fetches(build):
    @wraps(build)
    def isolated(*args, **kwargs):
        token = REPORT_FETCH_CONTEXT.set({})
        report_date = kwargs.get("report_date") or (args[0] if args else None) or latest_business_day()
        date_token = REPORT_BUILD_DATE_CONTEXT.set(report_date)
        fast_token = REPORT_FAST_BUILD_CONTEXT.set(bool(kwargs.get("fast_build", False)))
        try:
            return build(*args, **kwargs)
        finally:
            REPORT_FAST_BUILD_CONTEXT.reset(fast_token)
            REPORT_BUILD_DATE_CONTEXT.reset(date_token)
            REPORT_FETCH_CONTEXT.reset(token)
    return isolated


@dataclass
class Cell:
    text: str
    rowspan: int
    colspan: int


class TableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tables: list[list[list[Cell]]] = []
        self._stack: list[dict[str, Any]] = []
        self._in_cell = False
        self._data: list[str] = []
        self._attrs: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attrs_dict = {key: value or "" for key, value in attrs}
        if tag == "table":
            self._stack.append({"rows": [], "current": None})
        elif tag == "tr" and self._stack:
            self._stack[-1]["current"] = []
        elif tag in {"td", "th"} and self._stack and self._stack[-1]["current"] is not None:
            self._in_cell = True
            self._data = []
            self._attrs = attrs_dict

    def handle_data(self, data: str) -> None:
        if self._in_cell:
            self._data.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"td", "th"} and self._in_cell:
            text = normalize_text(" ".join(self._data))
            rowspan = int(self._attrs.get("rowspan", "1") or "1")
            colspan = int(self._attrs.get("colspan", "1") or "1")
            self._stack[-1]["current"].append(Cell(text, rowspan, colspan))
            self._in_cell = False
        elif tag == "tr" and self._stack and self._stack[-1]["current"] is not None:
            self._stack[-1]["rows"].append(self._stack[-1]["current"])
            self._stack[-1]["current"] = None
        elif tag == "table" and self._stack:
            self.tables.append(self._stack.pop()["rows"])


def normalize_text(value: str) -> str:
    return " ".join(value.replace("\xa0", " ").split())


def latest_business_day(today: datetime | None = None) -> str:
    current = today or datetime.now(TW_TZ)
    if current.tzinfo is not None:
        current = current.astimezone(TW_TZ).replace(tzinfo=None)
    while not is_business_day(current):
        current -= timedelta(days=1)
    return current.strftime("%Y/%m/%d")


def previous_business_day(date_text: str) -> str:
    current = datetime.strptime(date_text, "%Y/%m/%d") - timedelta(days=1)
    while not is_business_day(current):
        current -= timedelta(days=1)
    return current.strftime("%Y/%m/%d")


def next_business_day(date_text: str) -> str:
    current = datetime.strptime(date_text, "%Y/%m/%d") + timedelta(days=1)
    while not is_business_day(current):
        current += timedelta(days=1)
    return current.strftime("%Y/%m/%d")


def cache_key(report_date: str, report_url: str) -> str:
    safe_date = report_date.replace("/", "-")
    safe_url = re.sub(r"[^A-Za-z0-9]+", "_", report_url).strip("_") or "default"
    return f"{safe_date}-{safe_url}"


def cache_ttl_for_date(report_date: str) -> int:
    return LATEST_REPORT_CACHE_TTL if report_date == latest_business_day() else HISTORICAL_REPORT_CACHE_TTL


def cache_paths(key: str) -> tuple[Path, Path]:
    return CACHE_DIR / f"{key}.json", CACHE_DIR / f"{key}.pdf"


def snapshot_paths(report_date: str) -> tuple[Path, Path]:
    safe_date = report_date.replace("/", "-")
    return SNAPSHOT_DIR / f"{safe_date}.json", SNAPSHOT_DIR / f"{safe_date}.pdf"


def available_snapshot_dates() -> list[str]:
    dates: list[str] = []
    for path in SNAPSHOT_DIR.glob("*.json"):
        try:
            datetime.strptime(path.stem, "%Y-%m-%d")
        except ValueError:
            continue
        dates.append(path.stem.replace("-", "/"))
    return sorted(dates, reverse=True)


def latest_snapshot_date(max_date: str | None = None) -> str | None:
    max_dt = datetime.strptime(max_date, "%Y/%m/%d").date() if max_date else None
    for date_text in available_snapshot_dates():
        if max_dt and datetime.strptime(date_text, "%Y/%m/%d").date() > max_dt:
            continue
        return date_text
    return None


def report_snapshot_health_reason(report: dict[str, Any]) -> str | None:
    tables = report.get("tables") or {}
    table_b_rows = (tables.get("B") or {}).get("rows") or []
    tx_rows = [row for row in table_b_rows if row.get("product") == "臺股期貨"]
    if tx_rows and all(
        (row.get("oiLongQty") or 0) == 0
        and (row.get("oiShortQty") or 0) == 0
        and (row.get("oiNetQty") or 0) == 0
        for row in tx_rows
    ):
        return "B 表臺股期貨未平倉全部為 0"

    table_d_rows = (tables.get("D") or {}).get("rows") or []
    if table_d_rows and all(
        (row.get("oiLongQty") or 0) == 0
        and (row.get("oiShortQty") or 0) == 0
        and (row.get("oiNetQty") or 0) == 0
        for row in table_d_rows
    ):
        return "D 表選擇權未平倉全部為 0"

    return None


def report_snapshot_is_ready(report: dict[str, Any]) -> bool:
    return report_snapshot_health_reason(report) is None


def load_snapshot(report_date: str, report_url: str) -> tuple[dict[str, Any], bytes | None] | None:
    json_path, pdf_path = snapshot_paths(report_date)
    if not json_path.exists():
        return None
    try:
        report = json.loads(json_path.read_text(encoding="utf-8"))
        if not report_snapshot_is_ready(report):
            return None
        report["meta"]["reportUrl"] = report_url
        normalize_important_dates(report)
        pdf_data = pdf_path.read_bytes() if pdf_path.exists() else None
        return report, pdf_data
    except Exception:
        return None


def load_remote_snapshot(report_date: str, report_url: str) -> tuple[dict[str, Any], bytes | None] | None:
    """Load a just-published snapshot before Render finishes redeploying it."""
    now = time.monotonic()
    with REPORT_CACHE_LOCK:
        cached = REMOTE_SNAPSHOT_CACHE_MEMORY.get(report_date)
        if cached and now - cached["loaded_at"] <= REMOTE_SNAPSHOT_CACHE_TTL:
            if cached["report"] is None:
                return None
            report = copy.deepcopy(cached["report"])
            report["meta"]["reportUrl"] = report_url
            normalize_important_dates(report)
            return report, None

    slug = report_date.replace("/", "-")
    request = urllib.request.Request(
        f"{RAW_SNAPSHOT_BASE_URL}/{slug}.json?cache_bust={time.time_ns()}",
        headers={
            **HEADERS,
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=min(10, REQUEST_TIMEOUT_SECONDS)) as response:
            report = json.loads(response.read().decode("utf-8", "ignore"))
    except (OSError, ValueError):
        with REPORT_CACHE_LOCK:
            REMOTE_SNAPSHOT_CACHE_MEMORY[report_date] = {"loaded_at": now, "report": None}
        return None

    if not isinstance(report, dict):
        return None
    tables = report.get("tables") or {}
    summary_rows = (report.get("changeOverview") or {}).get("highLowAlignmentSummaryRows") or []
    if (
        report.get("meta", {}).get("date") != report_date
        or not (tables.get("B") or {}).get("rows")
        or not (tables.get("D") or {}).get("rows")
        or not summary_rows
        or summary_rows[0].get("date") != report_date
        or not report_snapshot_is_ready(report)
    ):
        return None
    with REPORT_CACHE_LOCK:
        REMOTE_SNAPSHOT_CACHE_MEMORY[report_date] = {
            "loaded_at": now,
            "report": copy.deepcopy(report),
        }
    report["meta"]["reportUrl"] = report_url
    normalize_important_dates(report)
    return report, None


def load_available_snapshot(
    report_date: str,
    report_url: str,
    *,
    prefer_remote: bool = False,
) -> tuple[dict[str, Any], bytes | None] | None:
    if prefer_remote:
        snapshot = load_remote_snapshot(report_date, report_url)
        if snapshot:
            return snapshot
    snapshot = load_snapshot(report_date, report_url)
    if snapshot or prefer_remote:
        return snapshot
    return load_remote_snapshot(report_date, report_url)


def load_previous_high_low_summary_rows(report_date: str, *, limit: int = 30) -> list[dict[str, Any]]:
    report_dt = datetime.strptime(report_date, "%Y/%m/%d").date()
    for date_text in available_snapshot_dates():
        if datetime.strptime(date_text, "%Y/%m/%d").date() >= report_dt:
            continue
        loaded = load_snapshot(date_text, PUBLIC_BASE_URL)
        if not loaded:
            continue
        report, _ = loaded
        rows = (report.get("changeOverview") or {}).get("highLowAlignmentSummaryRows") or []
        clean_rows = [
            row for row in rows
            if row.get("date")
            and datetime.strptime(str(row["date"]), "%Y/%m/%d").date() < report_dt
        ]
        if clean_rows:
            return clean_rows[:limit]
    return []


def load_previous_important_dates(report_date: str) -> dict[str, Any] | None:
    report_dt = datetime.strptime(report_date, "%Y/%m/%d").date()
    for date_text in available_snapshot_dates():
        if datetime.strptime(date_text, "%Y/%m/%d").date() >= report_dt:
            continue
        loaded = load_snapshot(date_text, PUBLIC_BASE_URL)
        if not loaded:
            continue
        report, _ = loaded
        important_dates = report.get("importantDates") or {}
        if important_dates.get("rows"):
            reused = copy.deepcopy(important_dates)
            reused["date"] = report_date
            normalize_important_dates({"importantDates": reused})
            return reused
    return None


def historical_report(report_date: str) -> dict[str, Any] | None:
    build_date = REPORT_BUILD_DATE_CONTEXT.get()
    if not REPORT_FAST_BUILD_CONTEXT.get() or not build_date or report_date >= build_date:
        return None
    loaded = load_snapshot(report_date, PUBLIC_BASE_URL)
    if not loaded:
        return None
    report, _ = loaded
    meta = report.get("meta") or {}
    if meta.get("date") != report_date or meta.get("fallbackReason"):
        return None
    return report


def historical_table(report_date: str, table_key: str) -> dict[str, Any]:
    report = historical_report(report_date) or {}
    table = (report.get("tables") or {}).get(table_key)
    return table if isinstance(table, dict) and table.get("date") == report_date else {}


def load_historical_table_rows(report_date: str, table_key: str) -> list[dict[str, Any]] | None:
    table = historical_table(report_date, table_key)
    rows = table.get("rows") or []
    if not rows:
        return None
    for row in rows:
        if not isinstance(row, dict) or any(
            type(row.get(field)) is not int for field in ("oiLongQty", "oiShortQty", "oiNetQty")
        ):
            return None
        if row["oiLongQty"] - row["oiShortQty"] != row["oiNetQty"]:
            return None
    if table_key == "B":
        institutions = {row.get("institution") for row in rows if row.get("product") == "臺股期貨"}
        if not {"外資", "投信", "自營商"}.issubset(institutions):
            return None
    if table_key == "D":
        identities = {(row.get("institution"), row.get("optionSide")) for row in rows}
        if not all((institution, side) in identities for institution in ("外資", "投信", "自營商") for side in ("call", "put")):
            return None
    return rows


def historical_trader_positions(report_date: str, monthly_code: str, *, options: bool) -> list[dict] | None:
    """Use quantities only, never the snapshot's precomputed daily or cycle changes."""
    table = historical_table(report_date, "D" if options else "C")
    rows = table.get("specificRows" if options else "rows")
    if not isinstance(rows, list) or len(rows) != (4 if options else 2):
        return None
    if options and table.get("monthlyContract") != monthly_code:
        return None
    history = table.get("largeTraderOptionHistoryRows" if options else "historyRows")
    if not isinstance(history, list):
        return None
    expiry = {"weekly": "週契約", "monthly": f"{monthly_code[:4]} {monthly_code[4:]}"}
    expected = {(kind, side) for kind in expiry for side in (("call", "put") if options else (None,))}
    positions = []
    for row in rows:
        if not isinstance(row, dict):
            return None
        kind, side = row.get("contractType"), row.get("optionSide")
        if (kind, side) not in expected or row.get("expiry") != expiry[kind]:
            return None
        expected.remove((kind, side))
        # C history only carries the monthly leg; D carries both maturities.
        matches = [item for item in history if isinstance(item, dict) and item.get("date") == report_date
                   and item.get("contractLabel") == row.get("contractLabel") and item.get("optionSide") == side]
        if (options or kind == "monthly") and len(matches) != 1:
            return None
        detail = matches[0] if matches else row
        if options and (detail.get("contractType") != kind or detail.get("marketOi") != row.get("marketOi")):
            return None
        position = {key: row[key] for key in ("contractType", "contractLabel", "expiry", "marketOi",
                                               "optionSide", "optionLabel") if key in row}
        if type(row.get("marketOi")) is not int or row["marketOi"] < 0:
            return None
        for prefix in ("longTop5", "longTop10", "shortTop5", "shortTop10"):
            qty, specific = detail.get(prefix + "Qty"), row.get(prefix + "SpecificQty")
            if (type(qty) is not int or type(specific) is not int or not 0 <= specific <= qty
                    or detail.get(prefix + "SpecificQty") != specific
                    or (not options and row.get(prefix + "Qty") != qty)):
                return None
            position[prefix + "Qty"] = qty
            position[prefix + "SpecificQty"] = specific
        positions.append(position)
    return positions


def merge_high_low_summary_rows(
    current_rows: list[dict[str, Any]],
    previous_rows: list[dict[str, Any]],
    *,
    limit: int = 30,
) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    # A partial refresh of the new front month must not erase the final old-month bar.
    expiry = {(r["date"], r["contract"]): r["expiringTx"] for r in previous_rows
              if r.get("date") and r.get("contract") and r.get("expiringTx")}
    for row in current_rows + previous_rows:
        date_text = str(row.get("date") or "")
        if not date_text or date_text in seen:
            continue
        seen.add(date_text)
        old_bar = expiry.get((date_text, row.get("contract")))
        if old_bar and not row.get("expiringTx"):
            row = {**row, "expiringTx": old_bar}
        merged.append(row)
    return sorted(merged, key=lambda row: str(row.get("date") or ""), reverse=True)[:limit]


def latest_ready_snapshot_date(max_date: str | None = None, report_url: str = PUBLIC_BASE_URL) -> str | None:
    max_dt = datetime.strptime(max_date, "%Y/%m/%d").date() if max_date else None
    for date_text in available_snapshot_dates():
        if max_dt and datetime.strptime(date_text, "%Y/%m/%d").date() > max_dt:
            continue
        if load_snapshot(date_text, report_url):
            return date_text
    return None


def save_snapshot(report_date: str, report: dict[str, Any], pdf_data: bytes | None = None) -> None:
    json_path, pdf_path = snapshot_paths(report_date)
    json_path.write_text(json.dumps(report, ensure_ascii=False), encoding="utf-8")
    if pdf_data is not None:
        pdf_path.write_bytes(pdf_data)


def load_cached_report(key: str, ttl: int) -> tuple[dict[str, Any], bytes | None] | None:
    now = datetime.now().timestamp()
    with REPORT_CACHE_LOCK:
        cached = REPORT_CACHE_MEMORY.get(key)
        if cached and now - cached["created_at"] <= ttl and report_snapshot_is_ready(cached["report"]):
            return cached["report"], cached.get("pdf")
        if cached and not report_snapshot_is_ready(cached["report"]):
            REPORT_CACHE_MEMORY.pop(key, None)

    json_path, pdf_path = cache_paths(key)
    if not json_path.exists():
        return None
    age = now - json_path.stat().st_mtime
    if age > ttl:
        return None

    try:
        report = json.loads(json_path.read_text(encoding="utf-8"))
        if not report_snapshot_is_ready(report):
            return None
        normalize_important_dates(report)
        pdf_data = pdf_path.read_bytes() if pdf_path.exists() else None
    except Exception:
        return None

    with REPORT_CACHE_LOCK:
        REPORT_CACHE_MEMORY[key] = {"created_at": now, "report": report, "pdf": pdf_data}
    return report, pdf_data


def save_cached_report(key: str, report: dict[str, Any], pdf_data: bytes | None = None) -> None:
    json_path, pdf_path = cache_paths(key)
    json_path.write_text(json.dumps(report, ensure_ascii=False), encoding="utf-8")
    if pdf_data is not None:
        pdf_path.write_bytes(pdf_data)
    with REPORT_CACHE_LOCK:
        REPORT_CACHE_MEMORY[key] = {
            "created_at": datetime.now().timestamp(),
            "report": report,
            "pdf": pdf_data,
        }


def invalidate_cached_report(key: str) -> None:
    json_path, pdf_path = cache_paths(key)
    with REPORT_CACHE_LOCK:
        REPORT_CACHE_MEMORY.pop(key, None)
    if json_path.exists():
        json_path.unlink()
    if pdf_path.exists():
        pdf_path.unlink()


def cached_report(
    report_date: str | None,
    report_url: str,
    force_refresh: bool = False,
    *,
    fast_build: bool = False,
    revalidate_snapshot: bool = False,
) -> tuple[dict[str, Any], str]:
    if revalidate_snapshot:
        with REPORT_CACHE_LOCK:
            REMOTE_SNAPSHOT_CACHE_MEMORY.pop(report_date or latest_business_day(), None)
    if not report_date and not force_refresh:
        latest_business = latest_business_day()
        snapshot = load_available_snapshot(latest_business, report_url, prefer_remote=True)
        if snapshot:
            report, pdf_data = snapshot
            key = cache_key(latest_business, report_url)
            save_cached_report(key, report, pdf_data)
            return report, key
        snapshot_date = latest_ready_snapshot_date(previous_business_day(latest_business), report_url)
        if snapshot_date:
            snapshot = load_snapshot(snapshot_date, report_url)
            if snapshot:
                report, pdf_data = snapshot
                report["meta"]["requestedDate"] = latest_business
                report["meta"]["fallbackReason"] = "requested_snapshot_not_ready"
                key = cache_key(snapshot_date, report_url)
                save_cached_report(key, report, pdf_data)
                return report, key

    if report_date and not force_refresh:
        requested_dt = datetime.strptime(report_date, "%Y/%m/%d").date()
        latest_business = latest_business_day()
        latest_business_dt = datetime.strptime(latest_business, "%Y/%m/%d").date()
        fallback_ceiling = None
        fallback_reason = None
        if requested_dt > latest_business_dt:
            fallback_ceiling = latest_business
            fallback_reason = "requested_date_after_latest_business_day"
        elif not is_business_day(requested_dt):
            fallback_ceiling = previous_business_day(report_date)
            fallback_reason = "requested_date_not_business_day"

        if fallback_ceiling:
            snapshot = load_available_snapshot(
                fallback_ceiling, report_url, prefer_remote=revalidate_snapshot
            )
            fallback_date = fallback_ceiling if snapshot else latest_ready_snapshot_date(fallback_ceiling, report_url)
            if fallback_date:
                snapshot = snapshot or load_snapshot(fallback_date, report_url)
                if snapshot:
                    report, pdf_data = snapshot
                    report.setdefault("meta", {})["requestedDate"] = report_date
                    report["meta"]["fallbackReason"] = fallback_reason
                    key = cache_key(fallback_date, report_url)
                    save_cached_report(key, report, pdf_data)
                    return report, key

    if report_date and not force_refresh and report_date == latest_business_day():
        snapshot = load_available_snapshot(report_date, report_url, prefer_remote=True)
        if snapshot:
            report, pdf_data = snapshot
            key = cache_key(report_date, report_url)
            save_cached_report(key, report, pdf_data)
            return report, key
        fallback_date = latest_ready_snapshot_date(previous_business_day(report_date), report_url)
        if fallback_date:
            snapshot = load_snapshot(fallback_date, report_url)
            if snapshot:
                report, pdf_data = snapshot
                report.setdefault("meta", {})["requestedDate"] = report_date
                report["meta"]["fallbackReason"] = "requested_snapshot_not_ready"
                key = cache_key(fallback_date, report_url)
                save_cached_report(key, report, pdf_data)
                return report, key

    candidate_dates = [report_date] if report_date else []
    if not candidate_dates:
        candidate = latest_business_day()
        for _ in range(7):
            candidate_dates.append(candidate)
            candidate = previous_business_day(candidate)

    last_error: Exception | None = None
    for index, candidate_date in enumerate(candidate_dates):
        key = cache_key(candidate_date, report_url)
        ttl = cache_ttl_for_date(candidate_date)
        should_force = force_refresh and index == 0
        if not should_force:
            snapshot = load_available_snapshot(
                candidate_date, report_url, prefer_remote=revalidate_snapshot
            )
            if snapshot:
                report, pdf_data = snapshot
                save_cached_report(key, report, pdf_data)
                return report, key
        if should_force:
            invalidate_cached_report(key)
        else:
            cached = load_cached_report(key, ttl)
            if cached:
                report, _ = cached
                return report, key
        try:
            report = build_report(candidate_date, report_url, fast_build=fast_build)
            save_cached_report(key, report)
            save_snapshot(candidate_date, report)
            return report, key
        except Exception as exc:
            last_error = exc
            if report_date:
                break
            continue

    raise last_error or ValueError("找不到可用報告資料")


def _throttle_request() -> None:
    global LAST_REQUEST_AT
    with REQUEST_LOCK:
        now = time.monotonic()
        wait = REQUEST_MIN_INTERVAL_SECONDS - (now - LAST_REQUEST_AT)
        if wait > 0:
            time.sleep(wait)
        LAST_REQUEST_AT = time.monotonic()


def _retry_delay(attempt: int, exc: urllib.error.HTTPError | None = None) -> float:
    if exc:
        retry_after = exc.headers.get("Retry-After")
        if retry_after:
            try:
                return min(float(retry_after), 90.0)
            except ValueError:
                pass
    return min(REQUEST_RETRY_BASE_SECONDS * (attempt + 1), 120.0)


class _HardTimeout:
    def __init__(self, seconds: int):
        self.seconds = seconds
        self._previous_handler = None

    def __enter__(self):
        if threading.current_thread() is not threading.main_thread() or self.seconds <= 0:
            return
        self._previous_handler = signal.getsignal(signal.SIGALRM)

        def _raise_timeout(_signum, _frame):
            raise TimeoutError(f"request exceeded {self.seconds}s")

        signal.signal(signal.SIGALRM, _raise_timeout)
        signal.alarm(self.seconds)

    def __exit__(self, exc_type, exc, tb):
        if self._previous_handler is not None:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, self._previous_handler)


def request_html(base: str, path: str, data: dict[str, str] | None = None) -> str:
    scope = FAST_FETCH_ATTEMPT.get()
    key = None
    if scope and base == TAIFEX and data and data.get("queryDate") == scope.date:
        key = (path, tuple(sorted(data.items())))
        if key in scope.pages:
            scope.page_hits += 1
            return scope.pages[key]
    html = request_bytes(base, path, data).decode("utf-8", "ignore")
    if key is not None and scope.date in html:
        scope.pages[key] = html
    return html


def request_bytes(base: str, path: str, data: dict[str, str] | None = None) -> bytes:
    payload = urllib.parse.urlencode(data).encode() if data else None
    request = urllib.request.Request(f"{base}{path}", headers=HEADERS)
    fast = FAST_FETCH_ATTEMPT.get() is not None or REPORT_FAST_BUILD_CONTEXT.get()
    timeout = REQUEST_TIMEOUT_SECONDS
    for attempt in range(REQUEST_MAX_RETRIES + 1):
        _throttle_request()
        start = time.monotonic()
        try:
            with _HardTimeout(timeout):
                with urllib.request.urlopen(request, data=payload, timeout=timeout) as response:
                    return response.read()
        except (TimeoutError, ConnectionError, urllib.error.URLError) as exc:
            status = getattr(exc, "code", None)
            retry = attempt < REQUEST_MAX_RETRIES and status in (None, 429, 502, 503, 504)
            if fast:
                params = data or {}
                print(json.dumps({
                    "sourceError": type(exc).__name__, "path": path, "status": status,
                    "queryDate": params.get("queryDate") or params.get("queryEndDate") or params.get("date"),
                    "attempt": attempt + 1, "elapsedSeconds": round(time.monotonic() - start, 2),
                    "retry": retry,
                }), flush=True)
            if not retry:
                raise
            if fast and isinstance(exc, TimeoutError) and path == "/cht/3/optDailyMarketExcel":
                # This is the largest response. Give just this page a longer second read.
                timeout = max(timeout, min(30, timeout * 2))
            time.sleep(_retry_delay(attempt, exc if status else None))
    raise RuntimeError("request_bytes retry loop exhausted")


def request_json(base: str, path: str, data: dict[str, str | int] | None = None, headers: dict[str, str] | None = None) -> Any:
    query = f"?{urllib.parse.urlencode(data)}" if data else ""
    request = urllib.request.Request(f"{base}{path}{query}", headers=headers or HEADERS)
    for attempt in range(REQUEST_MAX_RETRIES + 1):
        try:
            _throttle_request()
            with _HardTimeout(REQUEST_TIMEOUT_SECONDS):
                with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                    return json.loads(response.read().decode("utf-8", "ignore"))
        except urllib.error.HTTPError as exc:
            if exc.code != 429 or attempt >= REQUEST_MAX_RETRIES:
                raise
            time.sleep(_retry_delay(attempt, exc))
        except (TimeoutError, urllib.error.URLError):
            if attempt >= REQUEST_MAX_RETRIES:
                raise
            time.sleep(_retry_delay(attempt))
    raise RuntimeError("request_json retry loop exhausted")


def parse_tables(html: str) -> list[list[list[str]]]:
    parser = TableParser()
    parser.feed(html)
    return [expand_table(table) for table in parser.tables]


def expand_table(rows: list[list[Cell]]) -> list[list[str]]:
    pending: dict[int, tuple[str, int]] = {}
    out: list[list[str]] = []
    max_cols = 0

    for source in rows:
        row: list[str] = []
        col = 0
        index = 0

        while index < len(source) or pending:
            if col in pending:
                text, remain = pending[col]
                row.append(text)
                if remain == 1:
                    del pending[col]
                else:
                    pending[col] = (text, remain - 1)
                col += 1
                continue

            if index >= len(source):
                break

            cell = source[index]
            for _ in range(cell.colspan):
                row.append(cell.text)
                if cell.rowspan > 1:
                    pending[col] = (cell.text, cell.rowspan - 1)
                col += 1
            index += 1

        out.append(row)
        max_cols = max(max_cols, len(row))

    for row in out:
        row.extend([""] * (max_cols - len(row)))
    return out


def find_table(tables: list[list[list[str]]], token: str) -> list[list[str]]:
    for table in tables:
        preview = " ".join(" ".join(row) for row in table[:8])
        if token in preview:
            return table
    raise ValueError(f"找不到表格：{token}")


def to_int(value: str) -> int:
    cleaned = (
        value.replace(",", "")
        .replace(" ", "")
        .replace("▲", "")
        .replace("▼", "")
        .replace("+", "")
    )
    if cleaned in {"", "-", "--"}:
        return 0
    return int(float(cleaned))


def to_float(value: str) -> float:
    cleaned = value.replace(",", "").replace(" ", "").replace("%", "")
    if cleaned in {"", "-", "--"}:
        return 0.0
    return float(cleaned)


def extract_page_date(html: str) -> str:
    for pattern in [r"日期：\s*(\d{4}/\d{2}/\d{2})", r"日期(\d{4}/\d{2}/\d{2})", r"(\d{4}/\d{2}/\d{2})"]:
        match = re.search(pattern, html)
        if match:
            return match.group(1)
    raise ValueError("無法辨識日期")


def strip_html_text(value: str) -> str:
    text = re.sub(r"<script.*?</script>|<style.*?</style>", " ", value, flags=re.S | re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = text.replace("&nbsp;", " ").replace("&#160;", " ")
    return normalize_text(text)


def format_tw_datetime(dt: datetime) -> str:
    return dt.astimezone(TW_TZ).strftime("%Y/%m/%d %H:%M")


def business_dates_from(start_date: datetime.date, count: int) -> list[datetime.date]:
    dates: list[datetime.date] = []
    current = start_date
    while len(dates) < count:
        if is_business_day(datetime.combine(current, datetime.min.time())):
            dates.append(current)
        current += timedelta(days=1)
    return dates


def extract_date_prefix(value: str) -> datetime.date | None:
    match = re.search(r"(\d{4}/\d{2}/\d{2})", value or "")
    if not match:
        return None
    return datetime.strptime(match.group(1), "%Y/%m/%d").date()


def nth_weekday(year: int, month: int, weekday: int, n: int) -> datetime.date:
    first = datetime(year, month, 1).date()
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (n - 1) * 7)


def next_third_wednesday(after_date: datetime.date) -> datetime.date:
    year = after_date.year
    month = after_date.month
    while True:
        candidate = nth_weekday(year, month, 2, 3)
        if candidate >= after_date:
            return candidate
        month += 1
        if month > 12:
            month = 1
            year += 1


def next_quarter_third_friday(after_date: datetime.date) -> datetime.date:
    year = after_date.year
    quarter_months = [3, 6, 9, 12]
    while True:
        for month in quarter_months:
            candidate = nth_weekday(year, month, 4, 3)
            if candidate >= after_date:
                return candidate
        year += 1


def parse_us_datetime(year: int, month_name: str, day: str, time_text: str, am_pm: str) -> datetime:
    hour, minute = [int(part) for part in time_text.split(":")]
    if am_pm.upper() == "PM" and hour != 12:
        hour += 12
    if am_pm.upper() == "AM" and hour == 12:
        hour = 0
    return datetime(year, MONTH_NAMES[month_name], int(day), hour, minute, tzinfo=US_EASTERN)


def parse_bls_release_datetime(date_text: str, time_text: str, am_pm: str) -> datetime | None:
    for fmt in ("%b. %d, %Y", "%b %d, %Y", "%B %d, %Y"):
        try:
            base = datetime.strptime(date_text.strip(), fmt)
            hour, minute = map(int, time_text.split(":"))
            meridiem = am_pm.upper()
            if meridiem == "PM" and hour != 12:
                hour += 12
            if meridiem == "AM" and hour == 12:
                hour = 0
            return base.replace(hour=hour, minute=minute, tzinfo=US_EASTERN)
        except ValueError:
            continue
    return None


def fetch_bls_schedule_date(item: dict[str, Any], report_date: str) -> dict[str, str] | None:
    source_url = item["sourceUrl"]
    parsed = urllib.parse.urlparse(source_url)
    html = request_html(f"{parsed.scheme}://{parsed.netloc}", parsed.path)
    plain = strip_html_text(html)
    pattern = re.compile(
        r"([A-Za-z0-9 ,.'/-]+?)\s+"
        r"((?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.? \d{1,2}, \d{4}|"
        r"(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4})\s+"
        r"(\d{2}:\d{2})\s+(AM|PM)"
    )
    current_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    for reference_month, release_date, release_time, am_pm in pattern.findall(plain):
        event_dt = parse_bls_release_datetime(release_date, release_time, am_pm)
        if not event_dt or event_dt.date() < current_date:
            continue
        return {
            "category": "美國重要經濟數據",
            "title": item["title"],
            "sourceTitle": item["sourceTitle"],
            "sourceUrl": item["sourceUrl"],
            "sourceDateTime": f"{event_dt.strftime('%Y/%m/%d %H:%M')}（美東時間）",
            "taiwanDateTime": format_tw_datetime(event_dt),
            "status": "官方排程",
            "note": f"{reference_month.strip()} 發布日程",
        }
    return None


def fetch_bea_important_dates(report_date: str) -> list[dict[str, str]]:
    html = request_html("https://www.bea.gov", "/news/schedule/full")
    plain = strip_html_text(html)
    pattern = re.compile(
        r"(January|February|March|April|May|June|July|August|September|October|November|December)\s+"
        r"(\d{1,2})\s+(\d{1,2}:\d{2})\s+(AM|PM)\s+N\s*ews\s+(.+?)(?=\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2}\s+\d{1,2}:\d{2}\s+(?:AM|PM)\s+N\s*ews|\s*$)"
    )
    keyword_map = [
        ("GDP", "GDP (", "BEA"),
        ("PCE / Personal Income and Outlays", "Personal Income and Outlays", "BEA"),
        ("美國貿易收支", "U.S. International Trade in Goods and Services", "BEA"),
    ]
    current_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    matches: list[tuple[datetime, str]] = []
    for month_name, day, time_text, am_pm, title in pattern.findall(plain):
        title = normalize_text(title.replace("View", ""))
        event_dt = parse_us_datetime(current_date.year, month_name, day, time_text, am_pm)
        if event_dt.date() < current_date:
            continue
        matches.append((event_dt, title))

    rows: list[dict[str, str]] = []
    for label, keyword, source_title in keyword_map:
        matched = next((item for item in matches if keyword in item[1]), None)
        if not matched:
            rows.append(
                {
                    "category": "美國重要經濟數據",
                    "title": label,
                    "sourceTitle": source_title,
                    "sourceUrl": "https://www.bea.gov/news/schedule/full",
                    "sourceDateTime": "缺資料",
                    "taiwanDateTime": "缺資料",
                    "status": "尚未補齊",
                    "note": "BEA 官方排程頁未找到後續時點。",
                }
            )
            continue
        event_dt, title = matched
        rows.append(
            {
                "category": "美國重要經濟數據",
                "title": label,
                "sourceTitle": source_title,
                "sourceUrl": "https://www.bea.gov/news/schedule/full",
                "sourceDateTime": f"{event_dt.strftime('%Y/%m/%d %H:%M')}（美東時間）",
                "taiwanDateTime": format_tw_datetime(event_dt),
                "status": "官方排程",
                "note": title,
            }
        )
    return rows


def fetch_fomc_date(report_date: str) -> dict[str, str]:
    html = request_html("https://www.federalreserve.gov", "/monetarypolicy/fomccalendars.htm")
    plain = strip_html_text(html)
    match = re.search(r"2026 FOMC Meetings(.+?)2025 FOMC Meetings", plain)
    block = match.group(1) if match else plain
    entries = re.findall(
        r"(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})-(\d{1,2})\*?",
        block,
    )
    current_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    for month_name, start_day, end_day in entries:
        event_date = datetime(current_date.year, MONTH_NAMES[month_name], int(end_day)).date()
        if event_date < current_date:
            continue
        return {
            "category": "美國重要經濟數據",
            "title": "FOMC 利率決議",
            "sourceTitle": "Federal Reserve",
            "sourceUrl": "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
            "sourceDateTime": f"{current_date.year}/{MONTH_NAMES[month_name]:02d}/{int(end_day):02d}（官方頁未列固定時點）",
            "taiwanDateTime": f"{current_date.year}/{MONTH_NAMES[month_name]:02d}/{int(end_day):02d}（台灣時間待官方公告）",
            "status": "官方排程",
            "note": f"會議日期為 {month_name} {start_day}-{end_day}，官方排程頁未列固定發布時點。",
        }
    return {
        "category": "美國重要經濟數據",
        "title": "FOMC 利率決議",
        "sourceTitle": "Federal Reserve",
        "sourceUrl": "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
        "sourceDateTime": "缺資料",
        "taiwanDateTime": "缺資料",
        "status": "尚未補齊",
        "note": "Federal Reserve 官方排程頁未找到後續會議日期。",
    }


def build_tsmc_event(report_date: str) -> dict[str, str]:
    current = datetime.strptime(report_date, "%Y/%m/%d").replace(tzinfo=TW_TZ)
    if current <= TSMC_EVENT_DATE:
        return dict(category="台積電法說", **TSMC_FALLBACK_EVENT)
    return {
        "category": "台積電法說",
        "title": "台積電下一次已公告法人說明會",
        "sourceTitle": "TSMC Official IR",
        "sourceUrl": "https://investor.tsmc.com/english/financial-calendar",
        "sourceDateTime": "尚未補齊",
        "taiwanDateTime": "尚未補齊",
        "status": "待官網更新",
        "note": "截至目前抓到的官方行事曆快照，下一場已公告法說仍未更新；請點官方 Financial Calendar 複核。",
    }


def build_bls_static_dates(report_date: str) -> list[dict[str, str]]:
    current_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    rows: list[dict[str, str]] = []
    for item in BLS_STATIC_2026:
        if item["title"] == "PPI":
            try:
                dynamic_row = fetch_bls_schedule_date(item, report_date)
            except Exception:
                dynamic_row = None
            if dynamic_row:
                rows.append(dynamic_row)
                continue
        event_dt = datetime(2026, item["month"], item["day"], item["hour"], item["minute"], tzinfo=US_EASTERN)
        if event_dt.date() < current_date:
            continue
        rows.append(
            {
                "category": "美國重要經濟數據",
                "title": item["title"],
                "sourceTitle": item["sourceTitle"],
                "sourceUrl": item["sourceUrl"],
                "sourceDateTime": f"{event_dt.strftime('%Y/%m/%d %H:%M')}（美東時間）",
                "taiwanDateTime": format_tw_datetime(event_dt),
                "status": "官方排程",
                "note": item["note"],
            }
        )
    if rows:
        return rows
    return [
        {
            "category": "美國重要經濟數據",
            "title": item["title"],
            "sourceTitle": item["sourceTitle"],
            "sourceUrl": item["sourceUrl"],
            "sourceDateTime": "尚未補齊",
            "taiwanDateTime": "尚未補齊",
            "status": "待下一年度排程",
            "note": "目前僅內建 2026 官方發布排程；後續年度需再更新官方日期。",
        }
        for item in BLS_STATIC_2026
    ]


def build_settlement_reminders(report_date: str) -> list[dict[str, str]]:
    base_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    next_taifex_monthly = next_third_wednesday(base_date)
    next_us_quarter = next_quarter_third_friday(base_date)

    return [
        {
            "category": "重要結算日期",
            "title": "臺指期貨 / 臺指選擇權月結算",
            "sourceTitle": "TAIFEX",
            "sourceUrl": SETTLEMENT_SOURCE_URLS["taifex_index"],
            "sourceDateTime": f"{next_taifex_monthly.strftime('%Y/%m/%d')}（依契約規則：第 3 個星期三）",
            "taiwanDateTime": f"{next_taifex_monthly.strftime('%Y/%m/%d')}（台灣時間）",
            "status": "依官方規則推算",
            "note": "期交所股價指數期貨 / 選擇權月契約最後交易日與最後結算日通常為交割月份第 3 個星期三；若遇假日仍請以交易所行事曆複核。",
        },
        {
            "category": "重要結算日期",
            "title": "富時臺灣中型100期貨結算",
            "sourceTitle": "TAIFEX",
            "sourceUrl": SETTLEMENT_SOURCE_URLS["taifex_m1f"],
            "sourceDateTime": f"{next_taifex_monthly.strftime('%Y/%m/%d')}（依契約規則：第 3 個星期三）",
            "taiwanDateTime": f"{next_taifex_monthly.strftime('%Y/%m/%d')}（台灣時間）",
            "status": "依官方規則推算",
            "note": "臺灣中型100期貨交易標的為富時臺灣證券交易所臺灣中型100指數，官網契約規格載明最後交易日為交割月份第 3 個星期三。",
        },
        {
            "category": "重要結算日期",
            "title": "美股期貨季結算（道瓊 / 標普500 / 那斯達克100 / 費半）",
            "sourceTitle": "TAIFEX",
            "sourceUrl": SETTLEMENT_SOURCE_URLS["taifex_us"],
            "sourceDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（依契約規則：季月第 3 個星期五）",
            "taiwanDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（台灣時間）",
            "status": "依官方規則推算",
            "note": "期交所美股指數期貨季月契約通常依季度循環結算，本站以季月第 3 個星期五作提醒用途；實際仍以交易所契約規格與行事曆為準。",
        },
        {
            "category": "重要結算日期",
            "title": "英國富時100期貨季結算",
            "sourceTitle": "TAIFEX",
            "sourceUrl": SETTLEMENT_SOURCE_URLS["taifex_ftse100"],
            "sourceDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（依契約規則：季月第 3 個星期五）",
            "taiwanDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（台灣時間）",
            "status": "依官方規則推算",
            "note": "英國富時100期貨以季月契約為主，本站以季月第 3 個星期五作提醒用途；若遇標的市場假期，請再依交易所行事曆複核。",
        },
        {
            "category": "重要結算日期",
            "title": "SGX FTSE Taiwan 指數期貨季結算",
            "sourceTitle": "SGX",
            "sourceUrl": SETTLEMENT_SOURCE_URLS["sgx_ftse_taiwan"],
            "sourceDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（依季月規則推算）",
            "taiwanDateTime": f"{next_us_quarter.strftime('%Y/%m/%d')}（台灣時間）",
            "status": "依規則推算",
            "note": "SGX FTSE Taiwan 指數期貨以季月循環為主，本站先以最近季月第 3 個星期五作提醒用途；實際最後交易日仍請以 SGX 產品頁與交易所公告複核。",
        },
    ]


def simplify_cnyes_subject(subject: str) -> str:
    cleaned = html_lib.unescape(strip_html_text(subject))
    primary = cleaned.split("/")[0].strip()
    return primary or cleaned


def classify_important_date(item: dict[str, Any]) -> tuple[int, str]:
    priority = int(item.get("priority") or 0)
    text = " ".join(
        str(item.get(key) or "")
        for key in ("category", "title", "sourceTitle", "note", "status")
    ).lower()
    high_keywords = (
        "非農",
        "fomc",
        "利率決議",
        "cpi",
        "ppi",
        "結算",
        "法說",
        "fed",
        "ecb",
        "boe",
        "就業報告",
    )
    medium_keywords = (
        "演說",
        "談話",
        "貿易數據",
        "消費者信心",
        "零售銷售",
        "pmi",
        "gdp",
        "失業率",
        "初請",
    )
    if priority >= 3 or any(keyword in text for keyword in high_keywords):
        return 3, "高"
    if priority >= 2 or any(keyword in text for keyword in medium_keywords):
        return 2, "中"
    return 1, "低"


def fetch_cnyes_important_dates(report_date: str) -> list[dict[str, str]]:
    base_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    target_dates = business_dates_from(base_date, 3)
    target_set = {day.strftime("%Y/%m/%d") for day in target_dates}
    payload = {
        "type": 3,
        "from": int(datetime.combine(base_date, datetime.min.time(), tzinfo=TW_TZ).timestamp()),
        "selectMonthOrDate": "month",
    }
    response = request_json(
        CNYES_WS_BASE,
        "/ws/api/v1/global/indicatorsEvents",
        payload,
        headers=CNYES_WS_HEADERS,
    )
    rows = response.get("data") if isinstance(response, dict) else []
    if not isinstance(rows, list):
        return []

    seen: set[tuple[str, str]] = set()
    items: list[dict[str, str]] = []
    for row in rows:
        start_ts = row.get("startDate")
        if not start_ts:
            continue
        date_text = datetime.fromtimestamp(int(start_ts), tz=TW_TZ).strftime("%Y/%m/%d")
        if date_text not in target_set:
            continue
        subject = simplify_cnyes_subject(str(row.get("subject") or ""))
        lowered = subject.lower()
        priority = row.get("priority")
        if any(keyword in subject for keyword in CNYES_EXCLUDE_KEYWORDS):
            continue
        if (priority or 0) < 2 and not any(keyword in lowered for keyword in CNYES_EVENT_KEYWORDS):
            continue
        time_text = normalize_text(str(row.get("time") or ""))
        place_text = normalize_text(str(row.get("place") or ""))
        country = normalize_text(str(row.get("countryName") or "全球"))
        summary = f"{country}：{subject}"
        dedupe_key = (date_text, summary)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        datetime_text = f"{date_text} {time_text}" if time_text else f"{date_text}（台北時間未定）"
        note_parts = []
        if place_text:
            note_parts.append(f"地點：{place_text}")
        note_parts.append(f"鉅亨重要度：{priority if priority is not None else '未標示'}")
        items.append(
            {
                "category": "市場重要事件補充",
                "title": summary,
                "sourceTitle": "CNYES",
                "sourceUrl": CNYES_EVENTS_URL,
                "sourceDateTime": f"{datetime_text}（台北時間）" if time_text else datetime_text,
                "taiwanDateTime": datetime_text,
                "status": "鉅亨補充來源",
                "note": "；".join(note_parts),
                "priority": priority or 0,
            }
        )

    items.sort(
        key=lambda item: (
            extract_date_prefix(item["taiwanDateTime"]) or base_date,
            item["taiwanDateTime"],
            -int(item.get("priority") or 0),
            item["title"],
        )
    )
    return items[:8]


def build_important_dates(report_date: str) -> dict[str, Any]:
    items = [build_tsmc_event(report_date)]
    notes = [
        "台積電法說改為優先顯示下一次已公告但尚未舉行的日期；若官網尚未公告，本站不自行推估。",
        "美國經濟數據時間一律先採官方來源原始時區，再轉換為台灣時間。",
        "CPI / PPI / 非農目前改用官方 BLS 排程補齊；若超出目前內建年度，會標示待下一年度排程。",
        "重要結算日期提醒為依各商品官方契約規則推算的下一個日期，若遇假日或市場休市，仍應以交易所行事曆複核。",
        "鉅亨網金融行事曆僅作三個營業日內的補充來源，優先保留高重要度或關鍵總經事件；若與官方來源重複，請以官方公告為準。",
    ]
    items.extend(build_settlement_reminders(report_date))
    items.extend(build_bls_static_dates(report_date))
    try:
        items.extend(fetch_bea_important_dates(report_date))
    except Exception:
        notes.append("BEA 排程頁本次抓取失敗，請改點官方來源複核。")
    try:
        items.append(fetch_fomc_date(report_date))
    except Exception:
        notes.append("Federal Reserve 排程頁本次抓取失敗，請改點官方來源複核。")
    try:
        items.extend(fetch_cnyes_important_dates(report_date))
    except Exception:
        notes.append("鉅亨網金融行事曆本次抓取失敗，本站仍以既有官方來源為主。")
    base_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    urgent_items: list[str] = []
    for item in items:
        importance_level, importance_label = classify_important_date(item)
        item["importanceLevel"] = importance_level
        item["importanceLabel"] = importance_label
        target_date = extract_date_prefix(item.get("taiwanDateTime", "")) or extract_date_prefix(item.get("sourceDateTime", ""))
        days_until = None if target_date is None else (target_date - base_date).days
        item["daysUntil"] = days_until
        item["urgent"] = days_until is not None and 0 <= days_until <= 3
        if item["urgent"]:
            urgent_items.append(
                f"【{importance_label}】 {item['title']}：{item['taiwanDateTime']}，距今 {days_until} 天。"
            )
    items.sort(
        key=lambda item: (
            0 if item.get("urgent") else 1,
            -int(item.get("importanceLevel") or 0),
            extract_date_prefix(item.get("taiwanDateTime", "")) or base_date,
            item.get("taiwanDateTime", ""),
            item.get("title", ""),
        )
    )
    return {
        "title": "重要日期提醒",
        "date": report_date,
        "unit": "日期、時間",
        "rows": items,
        "urgentHighlights": urgent_items,
        "interpretation": "本區塊先整理台積電法說與美國重要經濟數據的官方時點，再把美東時間轉成台灣時間，方便快速排程觀察。",
        "highlights": notes,
        "sources": sorted({item["sourceUrl"] for item in items}),
    }


def normalize_important_dates(report: dict[str, Any]) -> None:
    important_dates = report.get("importantDates") or {}
    rows = important_dates.get("rows") or []
    report_date = important_dates.get("date")
    if not rows or not report_date:
        return
    try:
        base_date = datetime.strptime(report_date, "%Y/%m/%d").date()
    except Exception:
        return

    urgent_items: list[str] = []
    for item in rows:
        if item.get("title") == "PPI":
            item["title"] = "PPI（生產者物價指數）"
        importance_level, importance_label = classify_important_date(item)
        item["importanceLevel"] = importance_level
        item["importanceLabel"] = importance_label
        target_date = extract_date_prefix(item.get("taiwanDateTime", "")) or extract_date_prefix(item.get("sourceDateTime", ""))
        days_until = None if target_date is None else (target_date - base_date).days
        item["daysUntil"] = days_until
        item["urgent"] = days_until is not None and 0 <= days_until <= 3
        if item["urgent"]:
            urgent_items.append(
                f"【{importance_label}】 {item['title']}：{item['taiwanDateTime']}，距今 {days_until} 天。"
            )
    rows.sort(
        key=lambda item: (
            0 if item.get("urgent") else 1,
            -int(item.get("importanceLevel") or 0),
            extract_date_prefix(item.get("taiwanDateTime", "")) or base_date,
            item.get("taiwanDateTime", ""),
            item.get("title", ""),
        )
    )
    important_dates["urgentHighlights"] = urgent_items


def parse_pair_number(value: str) -> int:
    match = re.match(r"\s*([0-9,.\-]+)", value)
    return to_int(match.group(1)) if match else 0


def parse_pair_percent(value: str) -> float:
    match = re.match(r"\s*([0-9,.\-]+)%?", value)
    return to_float(match.group(1)) if match else 0.0


def parse_dual_number(value: str) -> tuple[int, int | None]:
    parts = re.findall(r"[0-9][0-9,.\-]*", value)
    if not parts:
        return 0, None
    primary = to_int(parts[0])
    secondary = to_int(parts[1]) if len(parts) > 1 else None
    return primary, secondary


def parse_dual_percent(value: str) -> tuple[float, float | None]:
    parts = re.findall(r"[0-9][0-9,.\-]*", value)
    if not parts:
        return 0.0, None
    primary = to_float(parts[0])
    secondary = to_float(parts[1]) if len(parts) > 1 else None
    return primary, secondary


def parse_futures_contracts(table: list[list[str]]) -> list[dict[str, Any]]:
    rows = []
    for row in table[3:]:
        if len(row) < 15 or row[1] not in TARGET_FUTURES_PRODUCTS:
            continue
        rows.append(
            {
                "product": row[1],
                "institution": row[2],
                "tradeLongQty": to_int(row[3]),
                "tradeLongAmount": to_int(row[4]),
                "tradeShortQty": to_int(row[5]),
                "tradeShortAmount": to_int(row[6]),
                "tradeNetQty": to_int(row[7]),
                "tradeNetAmount": to_int(row[8]),
                "oiLongQty": to_int(row[9]),
                "oiLongAmount": to_int(row[10]),
                "oiShortQty": to_int(row[11]),
                "oiShortAmount": to_int(row[12]),
                "oiNetQty": to_int(row[13]),
                "oiNetAmount": to_int(row[14]),
            }
        )
    return rows


def prior_history_rows(report_date: str, count: int, fetch_fn) -> list[dict[str, Any]]:
    prior = previous_business_day(report_date)
    series = fetch_business_day_series(prior, count=count, fetch_fn=fetch_fn, max_lookback_days=20)
    return [{"date": item["date"], "rows": item["value"]} for item in series]


def fetch_futures_history_rows(report_date: str, count: int = 5) -> list[dict[str, Any]]:
    return prior_history_rows(report_date, count, fetch_futures_rows_for_date)


@cache_report_fetch
def fetch_futures_rows_for_date(report_date: str) -> list[dict[str, Any]]:
    historical_rows = load_historical_table_rows(report_date, "B")
    if historical_rows:
        return historical_rows
    try:
        html = request_html(
            TAIFEX,
            "/cht/3/futContractsDateExcel",
            {"queryType": "1", "queryDate": report_date, "commodityId": ""},
        )
        if report_date not in html:
            raise ValueError(f"期貨法人資料尚未發布 {report_date}")
        table = find_table(parse_tables(html), "臺股期貨")
        return parse_futures_contracts(table)
    except Exception:
        snapshot = load_snapshot(report_date, PUBLIC_BASE_URL)
        if snapshot:
            report, _ = snapshot
            rows = ((report.get("tables") or {}).get("B") or {}).get("rows") or []
            if rows:
                return rows
        raise


def cycle_start_thursday(report_date: str) -> str:
    current = datetime.strptime(report_date, "%Y/%m/%d")
    thursday = current - timedelta(days=(current.weekday() - 3) % 7)
    return thursday.strftime("%Y/%m/%d")


def large_option_cycle_map(cycle_rows: dict[str, list[dict[str, Any]]]) -> dict[tuple[str, str], dict[str, Any]]:
    # Each response includes both maturities; only retain the requested baseline.
    return {
        (row["contractType"], row["optionSide"]): row
        for contract_type, rows in cycle_rows.items()
        for row in rows
        if row.get("contractType") == contract_type
    }


def build_weekly_quick_view(
    report_date: str,
    futures_rows: list[dict[str, Any]],
    option_rows: list[dict[str, Any]],
    previous_futures_rows: list[dict[str, Any]],
    previous_option_rows: list[dict[str, Any]],
    baseline_futures_rows: list[dict[str, Any]],
    baseline_option_rows: list[dict[str, Any]],
    futures_previous_date: str | None,
    option_previous_date: str | None,
) -> dict[str, Any]:
    baseline_date = cycle_start_thursday(report_date)
    groups = []
    for key, label in (("futures", "週期貨"), ("call", "週選買權"), ("put", "週選賣權")):
        def select(rows: list[dict[str, Any]]) -> dict[str, Any]:
            return next((row for row in rows if row.get("contractType") == "weekly"
                         and (key == "futures" or row.get("optionSide") == key)), {})

        is_futures = key == "futures"
        current = select(futures_rows if is_futures else option_rows)
        previous = select(previous_futures_rows if is_futures else previous_option_rows)
        baseline = select(baseline_futures_rows if is_futures else baseline_option_rows)
        previous_date = futures_previous_date if is_futures else option_previous_date
        metrics = []
        for field, metric_label in (("longTop5", "買方前五大"), ("longTop10", "買方前十大"),
                                    ("shortTop5", "賣方前五大"), ("shortTop10", "賣方前十大")):
            qty = current.get(f"{field}SpecificQty")
            prev_qty = previous.get(f"{field}SpecificQty")
            baseline_qty = baseline.get(f"{field}SpecificQty")
            metrics.append({
                "key": field, "label": metric_label, "qty": qty,
                "previousQty": prev_qty, "baselineQty": baseline_qty,
                "day": qty - prev_qty if qty is not None and prev_qty is not None else None,
                "cycle": qty - baseline_qty if qty is not None and baseline_qty is not None else None,
            })
        groups.append({"key": key, "label": label, "marketOi": current.get("marketOi"),
                       "previousDate": previous_date, "metrics": metrics})
    return {
        "date": report_date, "baselineDate": baseline_date,
        "contractScope": "期交所週契約合計（非單一到期序列）",
        "groups": groups,
        "sources": [f"{TAIFEX}/cht/3/largeTraderFutQry", f"{TAIFEX}/cht/3/largeTraderOptQry"],
    }


def third_wednesday(year: int, month: int) -> str:
    current = datetime(year, month, 1)
    while current.weekday() != 2:
        current += timedelta(days=1)
    current += timedelta(days=14)
    return current.strftime("%Y/%m/%d")


def monthly_cycle_start(monthly_code: str) -> str:
    year = int(monthly_code[:4])
    month = int(monthly_code[4:])
    if month == 1:
        prev_year = year - 1
        prev_month = 12
    else:
        prev_year = year
        prev_month = month - 1
    settlement_day = third_wednesday(prev_year, prev_month)
    return next_business_day(settlement_day)


def enrich_futures_with_history(
    current_rows: list[dict[str, Any]],
    history: list[dict[str, Any]],
    cycle_start_rows: list[dict[str, Any]],
    cycle_start_date: str,
) -> list[dict[str, Any]]:
    previous_map = {
        (row["product"], row["institution"]): row
        for row in (history[0]["rows"] if history else [])
    }
    five_day_map = {
        (row["product"], row["institution"]): row
        for row in (history[min(len(history), 5) - 1]["rows"] if history else [])
    }
    cycle_start_map = {
        (row["product"], row["institution"]): row
        for row in cycle_start_rows
    }
    previous_date = history[0]["date"] if history else None
    five_day_date = history[min(len(history), 5) - 1]["date"] if history else None

    enriched = []
    for row in current_rows:
        prev = previous_map.get((row["product"], row["institution"]))
        five = five_day_map.get((row["product"], row["institution"]))
        cycle = cycle_start_map.get((row["product"], row["institution"]))
        prev_oi_long = prev["oiLongQty"] if prev else None
        prev_oi_short = prev["oiShortQty"] if prev else None
        prev_oi_net = prev["oiNetQty"] if prev else None
        five_oi_long = five["oiLongQty"] if five else None
        five_oi_short = five["oiShortQty"] if five else None
        five_oi_net = five["oiNetQty"] if five else None
        cycle_oi_long = cycle["oiLongQty"] if cycle else None
        cycle_oi_short = cycle["oiShortQty"] if cycle else None
        cycle_oi_net = cycle["oiNetQty"] if cycle else None
        enriched.append(
            {
                **row,
                "previousDate": previous_date,
                "previousOiLongQty": prev_oi_long,
                "previousOiShortQty": prev_oi_short,
                "previousOiNetQty": prev_oi_net,
                "dayChangeOiLongQty": None if prev_oi_long is None else row["oiLongQty"] - prev_oi_long,
                "dayChangeOiShortQty": None if prev_oi_short is None else row["oiShortQty"] - prev_oi_short,
                "dayChangeOiNetQty": None if prev_oi_net is None else row["oiNetQty"] - prev_oi_net,
                "fiveDayDate": five_day_date,
                "fiveDayOiLongQty": five_oi_long,
                "fiveDayOiShortQty": five_oi_short,
                "fiveDayOiNetQty": five_oi_net,
                "fiveDayChangeOiLongQty": None if five_oi_long is None else row["oiLongQty"] - five_oi_long,
                "fiveDayChangeOiShortQty": None if five_oi_short is None else row["oiShortQty"] - five_oi_short,
                "fiveDayChangeOiNetQty": None if five_oi_net is None else row["oiNetQty"] - five_oi_net,
                "cycleStartDate": cycle_start_date,
                "cycleStartOiLongQty": cycle_oi_long,
                "cycleStartOiShortQty": cycle_oi_short,
                "cycleStartOiNetQty": cycle_oi_net,
                "cycleChangeOiLongQty": None if cycle_oi_long is None else row["oiLongQty"] - cycle_oi_long,
                "cycleChangeOiShortQty": None if cycle_oi_short is None else row["oiShortQty"] - cycle_oi_short,
                "cycleChangeOiNetQty": None if cycle_oi_net is None else row["oiNetQty"] - cycle_oi_net,
            }
        )
    return enriched


def build_futures_category_analysis(rows: list[dict[str, Any]]) -> list[str]:
    categories = ["臺股期貨", "電子期貨", "金融期貨", "小型臺指期貨", "微型臺指期貨"]
    analysis: list[str] = []
    for product in categories:
        product_rows = [row for row in rows if row["product"] == product]
        if not product_rows:
            continue
        day_total = sum((row["dayChangeOiNetQty"] or 0) for row in product_rows)
        cycle_total = sum((row["cycleChangeOiNetQty"] or 0) for row in product_rows)
        institution_bits = "；".join(
            (
                f"{row['institution']}：單日多方 {format_signed(row['dayChangeOiLongQty'])}、空方 {format_signed(row['dayChangeOiShortQty'])}、淨額 {format_signed(row['dayChangeOiNetQty'])}"
                f"；自 {row['cycleStartDate']} 起累積多方 {format_signed(row['cycleChangeOiLongQty'])}、空方 {format_signed(row['cycleChangeOiShortQty'])}、淨額 {format_signed(row['cycleChangeOiNetQty'])}"
            )
            for row in product_rows
        )
        analysis.append(
            f"{product}：三大法人未平倉淨額單日合計變動 {format_signed(day_total)} 口，自 {product_rows[0]['cycleStartDate']} 起累積變動 {format_signed(cycle_total)} 口；{institution_bits}。"
        )
    return analysis


def build_futures_delta_overview(rows: list[dict[str, Any]]) -> dict[str, Any]:
    categories = ["臺股期貨", "電子期貨", "金融期貨", "小型臺指期貨", "微型臺指期貨"]
    items = []
    for product in categories:
        product_rows = [row for row in rows if row["product"] == product]
        if not product_rows:
            continue
        day_long_total = sum((row["dayChangeOiLongQty"] or 0) for row in product_rows)
        day_short_total = sum((row["dayChangeOiShortQty"] or 0) for row in product_rows)
        day_total = sum((row["dayChangeOiNetQty"] or 0) for row in product_rows)
        cycle_long_total = sum((row["cycleChangeOiLongQty"] or 0) for row in product_rows)
        cycle_short_total = sum((row["cycleChangeOiShortQty"] or 0) for row in product_rows)
        cycle_total = sum((row["cycleChangeOiNetQty"] or 0) for row in product_rows)
        items.append(
            {
                "product": product,
                "dayLongTotal": day_long_total,
                "dayShortTotal": day_short_total,
                "dayTotal": day_total,
                "cycleLongTotal": cycle_long_total,
                "cycleShortTotal": cycle_short_total,
                "cycleTotal": cycle_total,
                "cycleStartDate": product_rows[0]["cycleStartDate"],
                "institutions": [
                    {
                        "institution": row["institution"],
                        "dayLongChange": row["dayChangeOiLongQty"],
                        "dayShortChange": row["dayChangeOiShortQty"],
                        "dayNetChange": row["dayChangeOiNetQty"],
                        "cycleLongChange": row["cycleChangeOiLongQty"],
                        "cycleShortChange": row["cycleChangeOiShortQty"],
                        "cycleNetChange": row["cycleChangeOiNetQty"],
                    }
                    for row in product_rows
                ],
            }
        )
    highlights = []
    for item in items:
        institution_text = "；".join(
            (
                f"{inst['institution']}："
                f"單日多方 {format_increase_decrease(inst['dayLongChange'])}、"
                f"空方 {format_increase_decrease(inst['dayShortChange'])}、"
                f"淨額 {format_increase_decrease(inst['dayNetChange'])}；"
                f"累積多方 {format_increase_decrease(inst['cycleLongChange'])}、"
                f"空方 {format_increase_decrease(inst['cycleShortChange'])}、"
                f"淨額 {format_increase_decrease(inst['cycleNetChange'])}"
            )
            for inst in item["institutions"]
        )
        highlights.append(
            (
                f"{item['product']}："
                f"單日多方合計 {format_increase_decrease(item['dayLongTotal'])} 口、"
                f"空方合計 {format_increase_decrease(item['dayShortTotal'])} 口、"
                f"淨額合計 {format_increase_decrease(item['dayTotal'])} 口；"
                f"自 {item['cycleStartDate']} 起累積多方合計 {format_increase_decrease(item['cycleLongTotal'])} 口、"
                f"空方合計 {format_increase_decrease(item['cycleShortTotal'])} 口、"
                f"淨額合計 {format_increase_decrease(item['cycleTotal'])} 口；"
                f"{institution_text}。"
            )
        )
    return {"items": items, "highlights": highlights}


def parse_option_contracts(table: list[list[str]]) -> list[dict[str, Any]]:
    rows = []
    for row in table[3:]:
        if len(row) < 16 or row[1] != TARGET_OPTION_PRODUCT or row[2] not in {"買權", "賣權"}:
            continue
        rows.append(
            {
                "product": row[1],
                "optionLabel": row[2],
                "optionSide": "call" if row[2] == "買權" else "put",
                "institution": row[3],
                "tradeLongQty": to_int(row[4]),
                "tradeLongAmount": to_int(row[5]),
                "tradeShortQty": to_int(row[6]),
                "tradeShortAmount": to_int(row[7]),
                "tradeNetQty": to_int(row[8]),
                "tradeNetAmount": to_int(row[9]),
                # Keep an undisclosed OI distinct from a real zero in the weekly series.
                **({"oiQtyMissing": True} if any(row[i].strip() in ("", "-", "--") for i in (10, 12, 14)) else {}),
                "oiLongQty": to_int(row[10]),
                "oiLongAmount": to_int(row[11]),
                "oiShortQty": to_int(row[12]),
                "oiShortAmount": to_int(row[13]),
                "oiNetQty": to_int(row[14]),
                "oiNetAmount": to_int(row[15]),
            }
        )
    return rows


def aggregate_option_rows_by_institution(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = {}
    for row in rows:
        item = grouped.setdefault(
            row["institution"],
            {
                "product": row["product"],
                "optionLabel": "合計",
                "optionSide": "all",
                "institution": row["institution"],
                "tradeLongQty": 0,
                "tradeLongAmount": 0,
                "tradeShortQty": 0,
                "tradeShortAmount": 0,
                "tradeNetQty": 0,
                "tradeNetAmount": 0,
                "oiLongQty": 0,
                "oiLongAmount": 0,
                "oiShortQty": 0,
                "oiShortAmount": 0,
                "oiNetQty": 0,
                "oiNetAmount": 0,
                "previousDate": row.get("previousDate"),
                "dayChangeOiLongQty": 0,
                "dayChangeOiShortQty": 0,
                "dayChangeOiNetQty": 0,
                "cycleStartDate": row.get("cycleStartDate"),
                "cycleChangeOiLongQty": 0,
                "cycleChangeOiShortQty": 0,
                "cycleChangeOiNetQty": 0,
            },
        )
        for key in [
            "tradeLongQty",
            "tradeLongAmount",
            "tradeShortQty",
            "tradeShortAmount",
            "tradeNetQty",
            "tradeNetAmount",
            "oiLongQty",
            "oiLongAmount",
            "oiShortQty",
            "oiShortAmount",
            "oiNetQty",
            "oiNetAmount",
        ]:
            item[key] += row.get(key) or 0
        for key in [
            "dayChangeOiLongQty",
            "dayChangeOiShortQty",
            "dayChangeOiNetQty",
            "cycleChangeOiLongQty",
            "cycleChangeOiShortQty",
            "cycleChangeOiNetQty",
        ]:
            value = row.get(key)
            if value is None:
                item[key] = None
            elif item[key] is not None:
                item[key] += value
    return [grouped[key] for key in ["外資", "投信", "自營商"] if key in grouped]


def fetch_option_history_rows(report_date: str, count: int = 5) -> list[dict[str, Any]]:
    return prior_history_rows(report_date, count, fetch_option_rows_for_date)


@cache_report_fetch
def _fetch_tx_reference_for_date(report_date: str) -> dict[str, Any]:
    html = request_html(
        TAIFEX,
        "/cht/3/futDailyMarketExcel",
        {
            "queryType": "2",
            "marketCode": "0",
            "commodity_id": "TX",
            "commodity_id2": "",
            "queryDate": report_date,
        },
    )
    if report_date not in html:
        raise ValueError(f"TX 日行情尚未發布 {report_date}")
    table = find_table(parse_tables(html), "契約")
    return parse_tx_reference(table)


def fetch_tx_reference_for_date(report_date: str) -> dict[str, Any] | None:
    try:
        return _fetch_tx_reference_for_date(report_date)
    except Exception:
        return None


def fetch_monthly_option_atm_range_for_date(report_date: str) -> dict[str, Any] | None:
    tx_reference = fetch_tx_reference_for_date(report_date)
    if not tx_reference:
        return None
    try:
        html = request_html(
            TAIFEX,
            "/cht/3/optDailyMarketExcel",
            {
                "queryType": "2",
                "marketCode": "0",
                "commodity_id": "TXO",
                "commodity_id2": "",
                "queryDate": report_date,
            },
        )
        table = find_table(parse_tables(html), "履約價")
        monthly_series = tx_reference["contract"]
        rows = [row for row in table[1:] if len(row) >= 20 and row[0] == "TXO" and row[1] == monthly_series]
        if not rows:
            return None
        strikes = sorted({to_int(row[3]) for row in rows if normalize_text(row[3])})
        if not strikes:
            return None
        atm_strike = min(strikes, key=lambda strike: abs(strike - tx_reference["settlement"]))
        call_row = next((row for row in rows if to_int(row[3]) == atm_strike and row[4] == "Call"), None)
        put_row = next((row for row in rows if to_int(row[3]) == atm_strike and row[4] == "Put"), None)
        return {
            "date": report_date,
            "series": monthly_series,
            "atmStrike": atm_strike,
            "callHigh": parse_price_value(call_row[6]) if call_row else None,
            "callLow": parse_price_value(call_row[7]) if call_row else None,
            "putHigh": parse_price_value(put_row[6]) if put_row else None,
            "putLow": parse_price_value(put_row[7]) if put_row else None,
        }
    except Exception:
        return None


@cache_report_fetch
def _fetch_taiex_month_history(month_key: str) -> dict[str, Any]:
    return json.loads(
        request_bytes(
            "https://www.twse.com.tw",
            "/rwd/zh/TAIEX/MI_5MINS_HIST",
            {"response": "json", "date": f"{month_key}01"},
        ).decode("utf-8", "ignore")
    )


def fetch_taiex_high_low_for_date(report_date: str) -> dict[str, Any] | None:
    try:
        date_obj = datetime.strptime(report_date, "%Y/%m/%d")
        target = f"{date_obj.year - 1911}/{date_obj.month:02d}/{date_obj.day:02d}"
        payload = _fetch_taiex_month_history(date_obj.strftime("%Y%m"))
        for row in payload.get("data", []):
            if row and row[0] == target:
                return {
                    "date": report_date,
                    "open": parse_price_value(row[1]),
                    "high": parse_price_value(row[2]),
                    "low": parse_price_value(row[3]),
                    "close": parse_price_value(row[4]),
                }
    except Exception:
        return None
    return None


def fetch_business_day_series(
    end_date: str,
    *,
    count: int,
    fetch_fn,
    max_lookback_days: int = 70,
) -> list[dict[str, Any]]:
    """Fetch up to `count` business-day records ending at end_date (inclusive).

    fetch_fn(date_str) -> Any or None
    Returns list sorted by date DESC, each item: {"date": "...", "value": Any}
    """
    series: list[dict[str, Any]] = []
    current = datetime.strptime(end_date, "%Y/%m/%d")
    checked = 0
    while len(series) < count and checked < max_lookback_days:
        if not is_business_day(current):
            current -= timedelta(days=1)
            checked += 1
            continue
        date_text = current.strftime("%Y/%m/%d")
        try:
            value = fetch_fn(date_text)
            if value:
                series.append({"date": date_text, "value": value})
        except Exception:
            pass
        current -= timedelta(days=1)
        checked += 1
    return series


def fetch_business_day_series_until(
    end_date: str,
    start_date: str,
    *,
    fetch_fn,
    include_prior_business_day: bool = False,
    max_lookback_days: int = 80,
) -> list[dict[str, Any]]:
    """Fetch business-day records from end_date back to start_date (inclusive).

    When include_prior_business_day is True, also fetch one extra business day
    before start_date so day-over-day deltas at start_date can be computed.
    Returns list sorted by date DESC.
    """
    start_dt = datetime.strptime(start_date, "%Y/%m/%d")
    lower_bound = start_dt
    if include_prior_business_day:
        lower_bound = datetime.strptime(previous_business_day(start_date), "%Y/%m/%d")

    series: list[dict[str, Any]] = []
    current = datetime.strptime(end_date, "%Y/%m/%d")
    checked = 0
    while current >= lower_bound and checked < max_lookback_days:
        if not is_business_day(current):
            current -= timedelta(days=1)
            checked += 1
            continue
        date_text = current.strftime("%Y/%m/%d")
        try:
            value = fetch_fn(date_text)
            if value:
                series.append({"date": date_text, "value": value})
        except Exception:
            pass
        current -= timedelta(days=1)
        checked += 1
    return series


def sum_large_trader_specific_cycle_changes(
    end_date: str,
    start_date: str,
    monthly_code: str,
) -> dict[str, int | None]:
    current_rows = fetch_large_trader_for_date(end_date, monthly_code) or []
    baseline_rows = fetch_large_trader_for_date(previous_business_day(start_date), monthly_code) or []
    current = next((row for row in current_rows if row.get("contractType") == "monthly"), None)
    baseline = next((row for row in baseline_rows if row.get("contractType") == "monthly"), None)
    fields = {
        "longTop5SpecificCycleSum": "longTop5SpecificQty",
        "shortTop5SpecificCycleSum": "shortTop5SpecificQty",
        "longTop10SpecificCycleSum": "longTop10SpecificQty",
        "shortTop10SpecificCycleSum": "shortTop10SpecificQty",
    }
    if current and not baseline and is_rollover_settlement_day(end_date, monthly_code):
        return {key: 0 for key in fields}
    if not current or not baseline:
        return {key: None for key in fields}
    return {
        result_key: int(current.get(source_key) or 0) - int(baseline.get(source_key) or 0)
        for result_key, source_key in fields.items()
    }


def is_rollover_settlement_day(date_text: str, monthly_code: str | None) -> bool:
    if not monthly_code:
        return False
    year = int(monthly_code[:4])
    month = int(monthly_code[4:])
    if month == 1:
        previous_year, previous_month = year - 1, 12
    else:
        previous_year, previous_month = year, month - 1
    return date_text == third_wednesday(previous_year, previous_month)


def cycle_start_for_report_date(date_text: str, monthly_code: str | None) -> str | None:
    if not monthly_code:
        return None
    cycle_start = monthly_cycle_start(monthly_code)
    if cycle_start <= date_text:
        return cycle_start

    # On monthly settlement day TAIFEX may already publish large-trader data
    # under the next contract, one business day before that contract's normal
    # cycle start. Treat the rollover day as the first observable cycle day.
    return date_text if is_rollover_settlement_day(date_text, monthly_code) else None


def monthly_baseline_rows(report_date: str, contract: str, futures: list, options: list) -> tuple[str, list, list]:
    # On settlement day the active TX contract can already be next month's.
    start = cycle_start_for_report_date(report_date, contract)
    if not start:
        raise ValueError(f"月契約基準日與報告日期不符：{contract} / {report_date}")
    if start == report_date:
        return start, futures, options
    return start, fetch_futures_rows_for_date(start), fetch_option_rows_for_date(start)


def sum_foreign_futures_cycle_changes(
    end_date: str,
    start_date: str,
) -> dict[str, int | None]:
    current_rows = fetch_futures_rows_for_date(end_date)
    baseline_rows = fetch_futures_rows_for_date(previous_business_day(start_date))

    def foreign_tx(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
        return next(
            (
                row for row in rows
                if row.get("product") == "臺股期貨" and row.get("institution") == "外資"
            ),
            None,
        )

    current = foreign_tx(current_rows)
    baseline = foreign_tx(baseline_rows)
    if not current or not baseline:
        return {"foreignFuturesBuyCycleSum": None, "foreignFuturesSellCycleSum": None}
    return {
        "foreignFuturesBuyCycleSum": int(current.get("oiLongQty") or 0) - int(baseline.get("oiLongQty") or 0),
        "foreignFuturesSellCycleSum": int(current.get("oiShortQty") or 0) - int(baseline.get("oiShortQty") or 0),
    }


@cache_report_fetch
def fetch_tx_history_point(report_date: str) -> dict[str, Any] | None:
    report = historical_report(report_date)
    if report:
        try:
            point = report["changeOverview"]["recentRangeRows"][0]
            settlement = report["meta"]["txSettlementHistory"][report_date]["settlement"]
            contract, low, high = point["contract"], point["futuresLow"], point["futuresHigh"]
            table = report["tables"]["E"]
            if (point["date"] == table["date"] == report_date and re.fullmatch(r"\d{6}", contract)
                    and table["monthlyContract"] == contract and table["txSettlement"] == settlement
                    and all(type(n) is int and n > 0 for n in (settlement, low, high)) and low <= high):
                result = {"contract": contract, "high": high, "low": low, "settlement": settlement}
                if point.get("expiringTx"):
                    result["expiringTx"] = point["expiringTx"]
                return result
        except (KeyError, IndexError, TypeError):
            pass
    return fetch_tx_reference_for_date(report_date)


def build_tx_settlement_history(end_date: str, *, count: int = 5) -> dict[str, dict[str, Any]]:
    """Return {date: {settlement, change, changePct}} using TX near-month settlement."""
    series = fetch_business_day_series(end_date, count=count, fetch_fn=fetch_tx_history_point)
    result: dict[str, dict[str, Any]] = {}
    for idx, item in enumerate(series):
        date_text = item["date"]
        ref = item["value"]
        settlement = ref.get("settlement")
        if settlement is not None and settlement <= 0:
            settlement = None
        prev_settlement = None
        for previous in series[idx + 1 :]:
            candidate = previous["value"].get("settlement")
            if candidate is not None and candidate > 0:
                prev_settlement = candidate
                break
        change = None
        change_pct = None
        if settlement is not None and prev_settlement is not None:
            change = settlement - prev_settlement
            change_pct = change / prev_settlement * 100
        result[date_text] = {
            "settlement": settlement,
            "change": change,
            "changePct": change_pct,
        }
    return result


def format_market_price(value: float | int | None) -> str:
    if value is None:
        return "缺資料"
    numeric = float(value)
    if numeric.is_integer():
        return format_number(int(numeric))
    return f"{numeric:,.2f}".rstrip("0").rstrip(".")


def build_recent_futures_spot_range_rows(end_date: str, *, count: int = 5) -> list[dict[str, Any]]:
    futures_series = fetch_business_day_series(end_date, count=count, fetch_fn=fetch_tx_history_point)
    spot_series = fetch_business_day_series(end_date, count=count, fetch_fn=fetch_taiex_high_low_for_date)
    spot_map = {item["date"]: item["value"] for item in spot_series}
    rows: list[dict[str, Any]] = []
    for item in futures_series:
        date_text = item["date"]
        futures_row = item["value"]
        spot_row = spot_map.get(date_text)
        rows.append(
            {
                "date": date_text,
                "contract": futures_row.get("contract"),
                "futuresHigh": futures_row.get("high"),
                "futuresLow": futures_row.get("low"),
                **({"expiringTx": futures_row["expiringTx"]} if futures_row.get("expiringTx") else {}),
                "spotHigh": None if not spot_row else spot_row.get("high"),
                "spotLow": None if not spot_row else spot_row.get("low"),
            }
        )
    return rows


def classify_pressure_strength(total: int | None, *, side: str) -> str:
    if total is None:
        return "缺資料"
    abs_total = abs(total)
    if abs_total < 500:
        base = "變動輕微"
    elif abs_total < 1500:
        base = "中度變動"
    elif abs_total < 3000:
        base = "明顯變動"
    else:
        base = "強烈變動"

    if side == "short":
        if total > 0:
            return f"{base}，偏空加碼"
        if total < 0:
            return f"{base}，空方減碼"
        return "變動輕微，空方中性"
    if total > 0:
        return f"{base}，偏多加碼"
    if total < 0:
        return f"{base}，多方減碼"
    return "變動輕微，多方中性"


def sum_complete_values(values: list[int | None]) -> int | None:
    if any(value is None for value in values):
        return None
    return sum(int(value or 0) for value in values)


def difference_complete_values(left: int | None, right: int | None) -> int | None:
    if left is None or right is None:
        return None
    return int(left) - int(right)


def add_optional_int(entry: dict[str, Any], key: str, value: Any) -> None:
    if value is None:
        if key not in entry:
            entry[key] = None
        return
    entry[key] = int(value) if entry.get(key) is None else int(entry.get(key) or 0) + int(value)


def build_high_low_specific_alignment_rows(
    range_rows: list[dict[str, Any]],
    fut_history_rows: list[dict[str, Any]],
    opt_history_rows: list[dict[str, Any]],
    foreign_futures_history_rows: list[dict[str, Any]],
    institution_option_history_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    fut_map = {row["date"]: row for row in fut_history_rows if row.get("contractLabel") == "月契約"}
    foreign_fut_map = {row["date"]: row for row in foreign_futures_history_rows}
    fut_cycle_cache: dict[tuple[str, str, str], dict[str, int | None]] = {}
    foreign_cycle_cache: dict[tuple[str, str], dict[str, int | None]] = {}

    opt_map: dict[str, dict[str, Any]] = {}
    for row in opt_history_rows:
        if row.get("contractType") != "monthly":
            continue
        option_side = row.get("optionSide")
        entry = opt_map.setdefault(
            row["date"],
            {
                "callBuyTop5SpecificDay": None,
                "callSellTop5SpecificDay": None,
                "putBuyTop5SpecificDay": None,
                "putSellTop5SpecificDay": None,
                "callBuyTop10SpecificDay": None,
                "callSellTop10SpecificDay": None,
                "putBuyTop10SpecificDay": None,
                "putSellTop10SpecificDay": None,
                "callBuyTop5SpecificQty": 0,
                "callSellTop5SpecificQty": 0,
                "putBuyTop5SpecificQty": 0,
                "putSellTop5SpecificQty": 0,
                "callBuyTop10SpecificQty": 0,
                "callSellTop10SpecificQty": 0,
                "putBuyTop10SpecificQty": 0,
                "putSellTop10SpecificQty": 0,
            },
        )
        if option_side == "call":
            add_optional_int(entry, "callBuyTop5SpecificDay", row.get("longTop5SpecificDay"))
            add_optional_int(entry, "callSellTop5SpecificDay", row.get("shortTop5SpecificDay"))
            add_optional_int(entry, "callBuyTop10SpecificDay", row.get("longTop10SpecificDay"))
            add_optional_int(entry, "callSellTop10SpecificDay", row.get("shortTop10SpecificDay"))
            entry["callBuyTop5SpecificQty"] += int(row.get("longTop5SpecificQty") or 0)
            entry["callSellTop5SpecificQty"] += int(row.get("shortTop5SpecificQty") or 0)
            entry["callBuyTop10SpecificQty"] += int(row.get("longTop10SpecificQty") or 0)
            entry["callSellTop10SpecificQty"] += int(row.get("shortTop10SpecificQty") or 0)
        elif option_side == "put":
            add_optional_int(entry, "putBuyTop5SpecificDay", row.get("longTop5SpecificDay"))
            add_optional_int(entry, "putSellTop5SpecificDay", row.get("shortTop5SpecificDay"))
            add_optional_int(entry, "putBuyTop10SpecificDay", row.get("longTop10SpecificDay"))
            add_optional_int(entry, "putSellTop10SpecificDay", row.get("shortTop10SpecificDay"))
            entry["putBuyTop5SpecificQty"] += int(row.get("longTop5SpecificQty") or 0)
            entry["putSellTop5SpecificQty"] += int(row.get("shortTop5SpecificQty") or 0)
            entry["putBuyTop10SpecificQty"] += int(row.get("longTop10SpecificQty") or 0)
            entry["putSellTop10SpecificQty"] += int(row.get("shortTop10SpecificQty") or 0)

    foreign_opt_map: dict[str, dict[str, Any]] = {}
    for row in institution_option_history_rows:
        if row.get("institution") != "外資":
            continue
        option_side = row.get("optionSide")
        entry = foreign_opt_map.setdefault(
            row["date"],
            {
                "foreignCallBuyDay": None,
                "foreignCallSellDay": None,
                "foreignPutBuyDay": None,
                "foreignPutSellDay": None,
                "foreignCallBuyQty": 0,
                "foreignCallSellQty": 0,
                "foreignPutBuyQty": 0,
                "foreignPutSellQty": 0,
            },
        )
        if option_side == "call":
            add_optional_int(entry, "foreignCallBuyDay", row.get("oiLongQtyDay"))
            add_optional_int(entry, "foreignCallSellDay", row.get("oiShortQtyDay"))
            entry["foreignCallBuyQty"] += int(row.get("oiLongQty") or 0)
            entry["foreignCallSellQty"] += int(row.get("oiShortQty") or 0)
        elif option_side == "put":
            add_optional_int(entry, "foreignPutBuyDay", row.get("oiLongQtyDay"))
            add_optional_int(entry, "foreignPutSellDay", row.get("oiShortQtyDay"))
            entry["foreignPutBuyQty"] += int(row.get("oiLongQty") or 0)
            entry["foreignPutSellQty"] += int(row.get("oiShortQty") or 0)

    rows: list[dict[str, Any]] = []
    for row in range_rows:
        fut = fut_map.get(row["date"], {})
        opt = opt_map.get(row["date"], {})
        foreign_fut = foreign_fut_map.get(row["date"], {})
        foreign_opt = foreign_opt_map.get(row["date"], {})
        contract = row.get("contract")
        date_text = row["date"]
        effective_contract = fut.get("effectiveContract") or contract
        cycle_start_date = cycle_start_for_report_date(date_text, effective_contract)

        fut_cycle_totals = None
        if effective_contract and cycle_start_date:
            cache_key = (date_text, cycle_start_date, effective_contract)
            fut_cycle_totals = fut_cycle_cache.get(cache_key)
            if cache_key not in fut_cycle_cache:
                fut_cycle_totals = sum_large_trader_specific_cycle_changes(date_text, cycle_start_date, effective_contract)
                fut_cycle_cache[cache_key] = fut_cycle_totals

        foreign_cycle_key = (date_text, cycle_start_date) if cycle_start_date else None
        foreign_fut_cycle_totals = foreign_cycle_cache.get(foreign_cycle_key) if foreign_cycle_key else None
        if foreign_cycle_key and foreign_cycle_key not in foreign_cycle_cache:
            foreign_fut_cycle_totals = sum_foreign_futures_cycle_changes(date_text, cycle_start_date)
            foreign_cycle_cache[foreign_cycle_key] = foreign_fut_cycle_totals

        short_total = sum_complete_values([
            fut.get("shortTop10SpecificDay"),
            foreign_fut.get("foreignFuturesSellDay"),
        ])
        long_total = sum_complete_values([
            fut.get("longTop10SpecificDay"),
            foreign_fut.get("foreignFuturesBuyDay"),
        ])
        rows.append(
            {
                **row,
                "largeTraderContract": effective_contract,
                "cycleStartDate": cycle_start_date,
                "futuresBuyTop5SpecificDay": fut.get("longTop5SpecificDay"),
                "futuresSellTop5SpecificDay": fut.get("shortTop5SpecificDay"),
                "futuresBuyTop10SpecificDay": fut.get("longTop10SpecificDay"),
                "futuresSellTop10SpecificDay": fut.get("shortTop10SpecificDay"),
                "futuresBuyTop5SpecificQty": fut.get("longTop5SpecificQty"),
                "futuresSellTop5SpecificQty": fut.get("shortTop5SpecificQty"),
                "futuresBuyTop10SpecificQty": fut.get("longTop10SpecificQty"),
                "futuresSellTop10SpecificQty": fut.get("shortTop10SpecificQty"),
                "futuresBuyTop5SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("longTop5SpecificCycleSum")
                ),
                "futuresSellTop5SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("shortTop5SpecificCycleSum")
                ),
                "futuresBuyTop10SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("longTop10SpecificCycleSum")
                ),
                "futuresSellTop10SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("shortTop10SpecificCycleSum")
                ),
                "callBuyTop5SpecificDay": opt.get("callBuyTop5SpecificDay"),
                "callSellTop5SpecificDay": opt.get("callSellTop5SpecificDay"),
                "putBuyTop5SpecificDay": opt.get("putBuyTop5SpecificDay"),
                "putSellTop5SpecificDay": opt.get("putSellTop5SpecificDay"),
                "callBuyTop10SpecificDay": opt.get("callBuyTop10SpecificDay"),
                "callSellTop10SpecificDay": opt.get("callSellTop10SpecificDay"),
                "putBuyTop10SpecificDay": opt.get("putBuyTop10SpecificDay"),
                "putSellTop10SpecificDay": opt.get("putSellTop10SpecificDay"),
                "callBuyTop5SpecificQty": opt.get("callBuyTop5SpecificQty"),
                "callSellTop5SpecificQty": opt.get("callSellTop5SpecificQty"),
                "putBuyTop5SpecificQty": opt.get("putBuyTop5SpecificQty"),
                "putSellTop5SpecificQty": opt.get("putSellTop5SpecificQty"),
                "callBuyTop10SpecificQty": opt.get("callBuyTop10SpecificQty"),
                "callSellTop10SpecificQty": opt.get("callSellTop10SpecificQty"),
                "putBuyTop10SpecificQty": opt.get("putBuyTop10SpecificQty"),
                "putSellTop10SpecificQty": opt.get("putSellTop10SpecificQty"),
                "foreignFuturesBuyDay": foreign_fut.get("foreignFuturesBuyDay"),
                "foreignFuturesSellDay": foreign_fut.get("foreignFuturesSellDay"),
                "foreignFuturesBuyCycle": (
                    None if not foreign_fut_cycle_totals else foreign_fut_cycle_totals.get("foreignFuturesBuyCycleSum")
                ),
                "foreignFuturesSellCycle": (
                    None if not foreign_fut_cycle_totals else foreign_fut_cycle_totals.get("foreignFuturesSellCycleSum")
                ),
                "foreignCallBuyDay": foreign_opt.get("foreignCallBuyDay"),
                "foreignCallSellDay": foreign_opt.get("foreignCallSellDay"),
                "foreignPutBuyDay": foreign_opt.get("foreignPutBuyDay"),
                "foreignPutSellDay": foreign_opt.get("foreignPutSellDay"),
                "futuresSpecificNetDay": (
                    None
                    if fut.get("longTop10SpecificDay") is None or fut.get("shortTop10SpecificDay") is None
                    else int(fut.get("longTop10SpecificDay") or 0) - int(fut.get("shortTop10SpecificDay") or 0)
                ),
                "callSpecificNetDay": difference_complete_values(opt.get("callBuyTop10SpecificDay"), opt.get("callSellTop10SpecificDay")),
                "putSpecificNetDay": difference_complete_values(opt.get("putBuyTop10SpecificDay"), opt.get("putSellTop10SpecificDay")),
                "foreignCallNetDay": difference_complete_values(foreign_opt.get("foreignCallBuyDay"), foreign_opt.get("foreignCallSellDay")),
                "foreignPutNetDay": difference_complete_values(foreign_opt.get("foreignPutBuyDay"), foreign_opt.get("foreignPutSellDay")),
                "foreignFuturesNetDay": (
                    None
                    if foreign_fut.get("foreignFuturesBuyDay") is None or foreign_fut.get("foreignFuturesSellDay") is None
                    else int(foreign_fut.get("foreignFuturesBuyDay") or 0) - int(foreign_fut.get("foreignFuturesSellDay") or 0)
                ),
                "highPointFuturesShortTotal": short_total,
                "lowPointFuturesLongTotal": long_total,
                "highPointFuturesShortLabel": classify_pressure_strength(short_total, side="short"),
                "lowPointFuturesLongLabel": classify_pressure_strength(long_total, side="long"),
            }
        )
    return rows


def build_high_low_alignment_highlights(rows: list[dict[str, Any]]) -> list[str]:
    return [
        (
            f"{row['date']} 高點對照：期貨高 {format_market_price(row['futuresHigh'])}，"
            f"期貨空方合計單日 {format_signed(row['highPointFuturesShortTotal'])}（{row['highPointFuturesShortLabel']}）；"
            f"其中特定法人賣方前五大 {format_signed(row['futuresSellTop5SpecificDay'])}、前十大 {format_signed(row['futuresSellTop10SpecificDay'])}，"
            f"自 {row.get('cycleStartDate') or '缺資料'} 起累積前五大 {format_signed(row['futuresSellTop5SpecificCycle'])}、前十大 {format_signed(row['futuresSellTop10SpecificCycle'])}；"
            f"外資期貨空方單日 {format_signed(row['foreignFuturesSellDay'])}、自 {row.get('cycleStartDate') or '缺資料'} 起累積 {format_signed(row['foreignFuturesSellCycle'])}；"
            f"選擇權拆解：特定法人買權賣方前五大 {format_signed(row['callSellTop5SpecificDay'])}、前十大 {format_signed(row['callSellTop10SpecificDay'])}；"
            f"特定法人賣權買方前五大 {format_signed(row['putBuyTop5SpecificDay'])}、前十大 {format_signed(row['putBuyTop10SpecificDay'])}；"
            f"外資買權賣方 {format_signed(row['foreignCallSellDay'])}、外資賣權買方 {format_signed(row['foreignPutBuyDay'])}；"
            f"低點對照：期貨低 {format_market_price(row['futuresLow'])}，"
            f"期貨多方合計單日 {format_signed(row['lowPointFuturesLongTotal'])}（{row['lowPointFuturesLongLabel']}）；"
            f"其中特定法人買方前五大 {format_signed(row['futuresBuyTop5SpecificDay'])}、前十大 {format_signed(row['futuresBuyTop10SpecificDay'])}，"
            f"自 {row.get('cycleStartDate') or '缺資料'} 起累積前五大 {format_signed(row['futuresBuyTop5SpecificCycle'])}、前十大 {format_signed(row['futuresBuyTop10SpecificCycle'])}；"
            f"外資期貨多方單日 {format_signed(row['foreignFuturesBuyDay'])}、自 {row.get('cycleStartDate') or '缺資料'} 起累積 {format_signed(row['foreignFuturesBuyCycle'])}；"
            f"選擇權拆解：特定法人買權買方前五大 {format_signed(row['callBuyTop5SpecificDay'])}、前十大 {format_signed(row['callBuyTop10SpecificDay'])}；"
            f"特定法人賣權賣方前五大 {format_signed(row['putSellTop5SpecificDay'])}、前十大 {format_signed(row['putSellTop10SpecificDay'])}；"
            f"外資買權買方 {format_signed(row['foreignCallBuyDay'])}、外資賣權賣方 {format_signed(row['foreignPutSellDay'])}。"
        )
        for row in rows
    ]


def normalize_high_low_alignment_rows(
    range_rows: list[dict[str, Any]],
    existing_rows: list[dict[str, Any]],
    option_history_rows: list[dict[str, Any]],
    institution_history_rows: list[dict[str, Any]],
    futures_history_rows: list[dict[str, Any]],
    foreign_futures_history_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if not range_rows:
        return []

    existing_map = {row.get("date"): row for row in existing_rows if row.get("date")}
    fut_history_map = {row["date"]: row for row in futures_history_rows if row.get("contractLabel") == "月契約"}
    foreign_fut_history_map = {
        row["date"]: row for row in foreign_futures_history_rows
        if row.get("date")
    }
    fut_cycle_cache: dict[tuple[str, str, str], dict[str, int | None]] = {}
    foreign_cycle_cache: dict[tuple[str, str], dict[str, int | None]] = {}

    opt_map: dict[str, dict[str, Any]] = {}
    for row in option_history_rows:
        if row.get("contractType") != "monthly":
            continue
        option_side = row.get("optionSide")
        entry = opt_map.setdefault(
            row["date"],
            {
                "callBuyTop5SpecificDay": None,
                "callSellTop5SpecificDay": None,
                "putBuyTop5SpecificDay": None,
                "putSellTop5SpecificDay": None,
                "callBuyTop10SpecificDay": None,
                "callSellTop10SpecificDay": None,
                "putBuyTop10SpecificDay": None,
                "putSellTop10SpecificDay": None,
                "callBuyTop5SpecificQty": 0,
                "callSellTop5SpecificQty": 0,
                "putBuyTop5SpecificQty": 0,
                "putSellTop5SpecificQty": 0,
                "callBuyTop10SpecificQty": 0,
                "callSellTop10SpecificQty": 0,
                "putBuyTop10SpecificQty": 0,
                "putSellTop10SpecificQty": 0,
            },
        )
        if option_side == "call":
            add_optional_int(entry, "callBuyTop5SpecificDay", row.get("longTop5SpecificDay"))
            add_optional_int(entry, "callSellTop5SpecificDay", row.get("shortTop5SpecificDay"))
            add_optional_int(entry, "callBuyTop10SpecificDay", row.get("longTop10SpecificDay"))
            add_optional_int(entry, "callSellTop10SpecificDay", row.get("shortTop10SpecificDay"))
            entry["callBuyTop5SpecificQty"] += int(row.get("longTop5SpecificQty") or 0)
            entry["callSellTop5SpecificQty"] += int(row.get("shortTop5SpecificQty") or 0)
            entry["callBuyTop10SpecificQty"] += int(row.get("longTop10SpecificQty") or 0)
            entry["callSellTop10SpecificQty"] += int(row.get("shortTop10SpecificQty") or 0)
        elif option_side == "put":
            add_optional_int(entry, "putBuyTop5SpecificDay", row.get("longTop5SpecificDay"))
            add_optional_int(entry, "putSellTop5SpecificDay", row.get("shortTop5SpecificDay"))
            add_optional_int(entry, "putBuyTop10SpecificDay", row.get("longTop10SpecificDay"))
            add_optional_int(entry, "putSellTop10SpecificDay", row.get("shortTop10SpecificDay"))
            entry["putBuyTop5SpecificQty"] += int(row.get("longTop5SpecificQty") or 0)
            entry["putSellTop5SpecificQty"] += int(row.get("shortTop5SpecificQty") or 0)
            entry["putBuyTop10SpecificQty"] += int(row.get("longTop10SpecificQty") or 0)
            entry["putSellTop10SpecificQty"] += int(row.get("shortTop10SpecificQty") or 0)

    foreign_opt_map: dict[str, dict[str, Any]] = {}
    for row in institution_history_rows:
        if row.get("institution") != "外資":
            continue
        option_side = row.get("optionSide")
        entry = foreign_opt_map.setdefault(
            row["date"],
            {
                "foreignCallBuyDay": None,
                "foreignCallSellDay": None,
                "foreignPutBuyDay": None,
                "foreignPutSellDay": None,
                "foreignCallBuyQty": 0,
                "foreignCallSellQty": 0,
                "foreignPutBuyQty": 0,
                "foreignPutSellQty": 0,
            },
        )
        if option_side == "call":
            add_optional_int(entry, "foreignCallBuyDay", row.get("oiLongQtyDay"))
            add_optional_int(entry, "foreignCallSellDay", row.get("oiShortQtyDay"))
            entry["foreignCallBuyQty"] += int(row.get("oiLongQty") or 0)
            entry["foreignCallSellQty"] += int(row.get("oiShortQty") or 0)
        elif option_side == "put":
            add_optional_int(entry, "foreignPutBuyDay", row.get("oiLongQtyDay"))
            add_optional_int(entry, "foreignPutSellDay", row.get("oiShortQtyDay"))
            entry["foreignPutBuyQty"] += int(row.get("oiLongQty") or 0)
            entry["foreignPutSellQty"] += int(row.get("oiShortQty") or 0)

    normalized_rows: list[dict[str, Any]] = []
    for base in range_rows:
        date_text = base.get("date")
        previous = existing_map.get(date_text, {})
        fut = fut_history_map.get(date_text, {})
        opt = opt_map.get(date_text, {})
        foreign_fut = foreign_fut_history_map.get(date_text, {})
        foreign_opt = foreign_opt_map.get(date_text, {})
        contract = base.get("contract") or previous.get("contract")
        effective_contract = fut.get("effectiveContract") or previous.get("largeTraderContract") or contract
        cycle_start_date = cycle_start_for_report_date(date_text, effective_contract)
        fut_sell = fut.get("shortTop10SpecificDay")
        fut_buy = fut.get("longTop10SpecificDay")
        foreign_fut_sell = foreign_fut.get("foreignFuturesSellDay")
        foreign_fut_buy = foreign_fut.get("foreignFuturesBuyDay")
        short_total = sum_complete_values([fut_sell, foreign_fut_sell])
        long_total = sum_complete_values([fut_buy, foreign_fut_buy])

        fut_cycle_totals = None
        if effective_contract and cycle_start_date:
            cache_key = (date_text, cycle_start_date, effective_contract)
            fut_cycle_totals = fut_cycle_cache.get(cache_key)
            if cache_key not in fut_cycle_cache:
                fut_cycle_totals = sum_large_trader_specific_cycle_changes(date_text, cycle_start_date, effective_contract)
                fut_cycle_cache[cache_key] = fut_cycle_totals

        foreign_cycle_key = (date_text, cycle_start_date) if cycle_start_date else None
        foreign_fut_cycle_totals = foreign_cycle_cache.get(foreign_cycle_key) if foreign_cycle_key else None
        if foreign_cycle_key and foreign_cycle_key not in foreign_cycle_cache:
            foreign_fut_cycle_totals = sum_foreign_futures_cycle_changes(date_text, cycle_start_date)
            foreign_cycle_cache[foreign_cycle_key] = foreign_fut_cycle_totals
        normalized_rows.append(
            {
                **previous,
                **base,
                "largeTraderContract": effective_contract,
                "cycleStartDate": cycle_start_date,
                "futuresBuyTop5SpecificDay": fut.get("longTop5SpecificDay"),
                "futuresSellTop5SpecificDay": fut.get("shortTop5SpecificDay"),
                "futuresBuyTop10SpecificDay": fut_buy,
                "futuresSellTop10SpecificDay": fut_sell,
                "futuresBuyTop5SpecificQty": fut.get("longTop5SpecificQty"),
                "futuresSellTop5SpecificQty": fut.get("shortTop5SpecificQty"),
                "futuresBuyTop10SpecificQty": fut.get("longTop10SpecificQty"),
                "futuresSellTop10SpecificQty": fut.get("shortTop10SpecificQty"),
                "futuresBuyTop5SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("longTop5SpecificCycleSum")
                ),
                "futuresSellTop5SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("shortTop5SpecificCycleSum")
                ),
                "futuresBuyTop10SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("longTop10SpecificCycleSum")
                ),
                "futuresSellTop10SpecificCycle": (
                    None if not fut_cycle_totals else fut_cycle_totals.get("shortTop10SpecificCycleSum")
                ),
                "callBuyTop5SpecificDay": opt.get("callBuyTop5SpecificDay"),
                "callSellTop5SpecificDay": opt.get("callSellTop5SpecificDay"),
                "putBuyTop5SpecificDay": opt.get("putBuyTop5SpecificDay"),
                "putSellTop5SpecificDay": opt.get("putSellTop5SpecificDay"),
                "callBuyTop10SpecificDay": opt.get("callBuyTop10SpecificDay"),
                "callSellTop10SpecificDay": opt.get("callSellTop10SpecificDay"),
                "putBuyTop10SpecificDay": opt.get("putBuyTop10SpecificDay"),
                "putSellTop10SpecificDay": opt.get("putSellTop10SpecificDay"),
                "callBuyTop5SpecificQty": opt.get("callBuyTop5SpecificQty", previous.get("callBuyTop5SpecificQty", 0)),
                "callSellTop5SpecificQty": opt.get("callSellTop5SpecificQty", previous.get("callSellTop5SpecificQty", 0)),
                "putBuyTop5SpecificQty": opt.get("putBuyTop5SpecificQty", previous.get("putBuyTop5SpecificQty", 0)),
                "putSellTop5SpecificQty": opt.get("putSellTop5SpecificQty", previous.get("putSellTop5SpecificQty", 0)),
                "callBuyTop10SpecificQty": opt.get("callBuyTop10SpecificQty", previous.get("callBuyTop10SpecificQty", 0)),
                "callSellTop10SpecificQty": opt.get("callSellTop10SpecificQty", previous.get("callSellTop10SpecificQty", 0)),
                "putBuyTop10SpecificQty": opt.get("putBuyTop10SpecificQty", previous.get("putBuyTop10SpecificQty", 0)),
                "putSellTop10SpecificQty": opt.get("putSellTop10SpecificQty", previous.get("putSellTop10SpecificQty", 0)),
                "foreignFuturesBuyDay": foreign_fut_buy,
                "foreignFuturesSellDay": foreign_fut_sell,
                "foreignFuturesBuyCycle": (
                    None if not foreign_fut_cycle_totals else foreign_fut_cycle_totals.get("foreignFuturesBuyCycleSum")
                ),
                "foreignFuturesSellCycle": (
                    None if not foreign_fut_cycle_totals else foreign_fut_cycle_totals.get("foreignFuturesSellCycleSum")
                ),
                "foreignCallBuyDay": foreign_opt.get("foreignCallBuyDay"),
                "foreignCallSellDay": foreign_opt.get("foreignCallSellDay"),
                "foreignPutBuyDay": foreign_opt.get("foreignPutBuyDay"),
                "foreignPutSellDay": foreign_opt.get("foreignPutSellDay"),
                "highPointFuturesShortTotal": short_total,
                "lowPointFuturesLongTotal": long_total,
                "highPointFuturesShortLabel": classify_pressure_strength(short_total, side="short"),
                "lowPointFuturesLongLabel": classify_pressure_strength(long_total, side="long"),
            }
        )
    return normalized_rows


def normalize_high_low_alignment(report: dict[str, Any]) -> None:
    change_overview = report.get("changeOverview") or {}
    table_d = (report.get("tables") or {}).get("D") or {}
    table_c = (report.get("tables") or {}).get("C") or {}
    existing_rows = change_overview.get("highLowAlignmentRows") or []
    range_rows = change_overview.get("recentRangeRows") or existing_rows
    if not range_rows:
        return

    option_history_rows = table_d.get("largeTraderOptionHistoryRows") or []
    institution_history_rows = table_d.get("institutionHistoryRows") or []
    futures_history_rows = table_c.get("historyRows") or []
    foreign_futures_history_rows = change_overview.get("foreignFuturesHistoryRows", [])
    normalized_rows = normalize_high_low_alignment_rows(
        range_rows,
        existing_rows,
        option_history_rows,
        institution_history_rows,
        futures_history_rows,
        foreign_futures_history_rows,
    )
    change_overview["highLowAlignmentRows"] = normalized_rows
    change_overview["highLowAlignmentHighlights"] = build_high_low_alignment_highlights(normalized_rows)

    summary_range_rows = change_overview.get("highLowAlignmentSummaryRangeRows") or change_overview.get("highLowAlignmentSummaryRows") or []
    summary_existing_rows = change_overview.get("highLowAlignmentSummaryRows") or []
    if summary_range_rows:
        normalized_summary_rows = normalize_high_low_alignment_rows(
            summary_range_rows,
            summary_existing_rows,
            option_history_rows,
            institution_history_rows,
            futures_history_rows,
            foreign_futures_history_rows,
        )
        change_overview["highLowAlignmentSummaryRows"] = normalized_summary_rows
        return

    report_date = (report.get("meta") or {}).get("date")
    contract = None
    for row in (change_overview.get("highLowAlignmentRows") or []):
        if row.get("contract"):
            contract = row.get("contract")
            break
    if not report_date or not contract:
        return
    try:
        summary_range_rows = build_recent_futures_spot_range_rows(report_date, count=30)
        summary_fut_history_rows = build_large_trader_fut_history_rows(report_date, contract, count=30)
        summary_opt_history_rows = build_large_trader_opt_history_rows(report_date, contract, count=30)
        summary_institution_history_rows = build_institution_option_history_rows(report_date, count=30)
        summary_foreign_futures_history_rows = build_foreign_futures_history_rows(report_date, count=30)
        normalized_summary_rows = normalize_high_low_alignment_rows(
            summary_range_rows,
            [],
            summary_opt_history_rows,
            summary_institution_history_rows,
            summary_fut_history_rows,
            summary_foreign_futures_history_rows,
        )
        change_overview["highLowAlignmentSummaryRangeRows"] = summary_range_rows
        change_overview["highLowAlignmentSummaryRows"] = normalized_summary_rows
        change_overview["foreignFuturesHistoryRows"] = summary_foreign_futures_history_rows
    except Exception:
        return


def build_large_trader_fut_history_rows(end_date: str, monthly_code: str, *, count: int = 5) -> list[dict[str, Any]]:
    series = fetch_business_day_series(
        end_date,
        count=count,
        fetch_fn=lambda d: fetch_large_trader_for_date(d, monthly_code),
    )
    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series):
        date_text = item["date"]
        day_rows = item["value"]
        # WantGoo「近月」對應月契約（避免用所有契約口徑混淆）
        row = next((r for r in day_rows if r.get("contractType") == "monthly"), None)
        if not row:
            continue
        prev_rows = series[idx + 1]["value"] if idx + 1 < len(series) else None
        prev_row = (
            next((r for r in prev_rows if r.get("contractType") == "monthly"), None)
            if prev_rows else None
        )

        def delta(key: str) -> int | None:
            if not prev_row:
                return 0 if is_rollover_settlement_day(date_text, monthly_code) else None
            if row.get(key) is None or prev_row.get(key) is None:
                return None
            return int(row[key]) - int(prev_row[key])

        rows.append(
            {
                "date": date_text,
                "contractLabel": row.get("contractLabel") or "月契約",
                "longTop5Qty": row.get("longTop5Qty"),
                "longTop5Day": delta("longTop5Qty"),
                "shortTop5Qty": row.get("shortTop5Qty"),
                "shortTop5Day": delta("shortTop5Qty"),
                "longTop10Qty": row.get("longTop10Qty"),
                "longTop10Day": delta("longTop10Qty"),
                "shortTop10Qty": row.get("shortTop10Qty"),
                "shortTop10Day": delta("shortTop10Qty"),
                "longTop5SpecificQty": row.get("longTop5SpecificQty"),
                "longTop5SpecificDay": delta("longTop5SpecificQty"),
                "shortTop5SpecificQty": row.get("shortTop5SpecificQty"),
                "shortTop5SpecificDay": delta("shortTop5SpecificQty"),
                "longTop10SpecificQty": row.get("longTop10SpecificQty"),
                "longTop10SpecificDay": delta("longTop10SpecificQty"),
                "shortTop10SpecificQty": row.get("shortTop10SpecificQty"),
                "shortTop10SpecificDay": delta("shortTop10SpecificQty"),
            }
        )
    return rows


def build_large_trader_opt_history_rows(end_date: str, monthly_code: str, *, count: int = 5) -> list[dict[str, Any]]:
    series = fetch_business_day_series(
        end_date,
        count=count,
        fetch_fn=lambda d: fetch_large_trader_option_for_date(d, monthly_code),
    )
    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series):
        date_text = item["date"]
        day_rows: list[dict[str, Any]] = item["value"]
        prev_rows: list[dict[str, Any]] | None = series[idx + 1]["value"] if idx + 1 < len(series) else None

        def prev_match(current: dict[str, Any]) -> dict[str, Any] | None:
            if not prev_rows:
                return None
            return next(
                (
                    r
                    for r in prev_rows
                    if r.get("contractType") == current.get("contractType")
                    and r.get("optionSide") == current.get("optionSide")
                ),
                None,
            )

        for row in day_rows:
            prev = prev_match(row)

            def delta(key: str) -> int | None:
                if not prev:
                    return 0 if is_rollover_settlement_day(date_text, monthly_code) else None
                if row.get(key) is None or prev.get(key) is None:
                    return None
                return int(row[key]) - int(prev[key])

            rows.append(
                {
                    "date": date_text,
                    "contractType": row.get("contractType"),
                    "contractLabel": row.get("contractLabel"),
                    "optionSide": row.get("optionSide"),
                    "optionLabel": row.get("optionLabel"),
                    "longTop5Qty": row.get("longTop5Qty"),
                    "longTop5Day": delta("longTop5Qty"),
                    "shortTop5Qty": row.get("shortTop5Qty"),
                    "shortTop5Day": delta("shortTop5Qty"),
                    "longTop10Qty": row.get("longTop10Qty"),
                    "longTop10Day": delta("longTop10Qty"),
                    "shortTop10Qty": row.get("shortTop10Qty"),
                    "shortTop10Day": delta("shortTop10Qty"),
                    "longTop5SpecificQty": row.get("longTop5SpecificQty"),
                    "longTop5SpecificDay": delta("longTop5SpecificQty"),
                    "shortTop5SpecificQty": row.get("shortTop5SpecificQty"),
                    "shortTop5SpecificDay": delta("shortTop5SpecificQty"),
                    "longTop10SpecificQty": row.get("longTop10SpecificQty"),
                    "longTop10SpecificDay": delta("longTop10SpecificQty"),
                    "shortTop10SpecificQty": row.get("shortTop10SpecificQty"),
                    "shortTop10SpecificDay": delta("shortTop10SpecificQty"),
                    "marketOi": row.get("marketOi"),
                }
            )
    rows.sort(key=lambda r: (
        r["date"],
        0 if r.get("optionSide") == "call" else 1,
        0 if r.get("contractType") == "monthly" else 1,
    ), reverse=True)
    return rows


def large_trader_fut_history_entry(
    date_text: str,
    row: dict[str, Any],
    prev_row: dict[str, Any] | None,
) -> dict[str, Any]:
    def delta(key: str) -> int | None:
        if not prev_row:
            return None
        if row.get(key) is None or prev_row.get(key) is None:
            return None
        return int(row[key]) - int(prev_row[key])

    return {
        "date": date_text,
        "contractLabel": row.get("contractLabel") or "月契約",
        "longTop5Qty": row.get("longTop5Qty"),
        "longTop5Day": delta("longTop5Qty"),
        "shortTop5Qty": row.get("shortTop5Qty"),
        "shortTop5Day": delta("shortTop5Qty"),
        "longTop10Qty": row.get("longTop10Qty"),
        "longTop10Day": delta("longTop10Qty"),
        "shortTop10Qty": row.get("shortTop10Qty"),
        "shortTop10Day": delta("shortTop10Qty"),
        "longTop5SpecificQty": row.get("longTop5SpecificQty"),
        "longTop5SpecificDay": delta("longTop5SpecificQty"),
        "shortTop5SpecificQty": row.get("shortTop5SpecificQty"),
        "shortTop5SpecificDay": delta("shortTop5SpecificQty"),
        "longTop10SpecificQty": row.get("longTop10SpecificQty"),
        "longTop10SpecificDay": delta("longTop10SpecificQty"),
        "shortTop10SpecificQty": row.get("shortTop10SpecificQty"),
        "shortTop10SpecificDay": delta("shortTop10SpecificQty"),
    }


def large_trader_opt_history_entry(
    date_text: str,
    row: dict[str, Any],
    prev_row: dict[str, Any] | None,
) -> dict[str, Any]:
    def delta(key: str) -> int | None:
        if not prev_row:
            return None
        if row.get(key) is None or prev_row.get(key) is None:
            return None
        return int(row[key]) - int(prev_row[key])

    return {
        "date": date_text,
        "contractType": row.get("contractType"),
        "contractLabel": row.get("contractLabel"),
        "optionSide": row.get("optionSide"),
        "optionLabel": row.get("optionLabel"),
        "longTop5Qty": row.get("longTop5Qty"),
        "longTop5Day": delta("longTop5Qty"),
        "shortTop5Qty": row.get("shortTop5Qty"),
        "shortTop5Day": delta("shortTop5Qty"),
        "longTop10Qty": row.get("longTop10Qty"),
        "longTop10Day": delta("longTop10Qty"),
        "shortTop10Qty": row.get("shortTop10Qty"),
        "shortTop10Day": delta("shortTop10Qty"),
        "longTop5SpecificQty": row.get("longTop5SpecificQty"),
        "longTop5SpecificDay": delta("longTop5SpecificQty"),
        "shortTop5SpecificQty": row.get("shortTop5SpecificQty"),
        "shortTop5SpecificDay": delta("shortTop5SpecificQty"),
        "longTop10SpecificQty": row.get("longTop10SpecificQty"),
        "longTop10SpecificDay": delta("longTop10SpecificQty"),
        "shortTop10SpecificQty": row.get("shortTop10SpecificQty"),
        "shortTop10SpecificDay": delta("shortTop10SpecificQty"),
        "marketOi": row.get("marketOi"),
    }


def merge_history_entry(rows: list[dict[str, Any]], entry: dict[str, Any], *, match_keys: tuple[str, ...]) -> list[dict[str, Any]]:
    return [entry] + [
        row for row in rows
        if any(row.get(key) != entry.get(key) for key in match_keys)
    ]


def merge_history_entries(
    rows: list[dict[str, Any]],
    entries: list[dict[str, Any]],
    *,
    match_keys: tuple[str, ...],
) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    for row in entries + rows:
        key = tuple(row.get(field) for field in match_keys)
        if key in seen:
            continue
        seen.add(key)
        merged.append(row)
    return merged


def next_month_contract(contract: str) -> str | None:
    if not re.fullmatch(r"\d{6}", contract or ""):
        return None
    year = int(contract[:4])
    month = int(contract[4:])
    month += 1
    if month > 12:
        year += 1
        month = 1
    return f"{year}{month:02d}"


def build_range_large_trader_fut_history_rows(range_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cache: dict[tuple[str, str], list[dict[str, Any]] | None] = {}
    prev_cache: dict[tuple[str, str], tuple[str | None, list[dict[str, Any]] | None]] = {}
    for item in range_rows:
        date_text = item.get("date")
        contract = item.get("contract")
        if not date_text or not contract:
            continue
        current_rows = cache.setdefault((date_text, contract), fetch_large_trader_for_date(date_text, contract))
        current = next((row for row in (current_rows or []) if row.get("contractType") == "monthly"), None)
        effective_contract = contract
        if not current:
            rollover_contract = next_month_contract(contract)
            if rollover_contract:
                rollover_rows = cache.setdefault(
                    (date_text, rollover_contract),
                    fetch_large_trader_for_date(date_text, rollover_contract),
                )
                rollover_current = next(
                    (row for row in (rollover_rows or []) if row.get("contractType") == "monthly"),
                    None,
                )
                if rollover_current:
                    current = rollover_current
                    effective_contract = rollover_contract
        if not current:
            continue
        _, prev_rows = prev_cache.setdefault(
            (date_text, effective_contract),
            fetch_previous_large_trader_business_day(date_text, effective_contract),
        )
        prev = next((row for row in (prev_rows or []) if row.get("contractType") == "monthly"), None)
        entry = large_trader_fut_history_entry(date_text, current, prev)
        entry["effectiveContract"] = effective_contract
        if not prev and is_rollover_settlement_day(date_text, effective_contract):
            for key in (
                "longTop5Day", "shortTop5Day", "longTop10Day", "shortTop10Day",
                "longTop5SpecificDay", "shortTop5SpecificDay",
                "longTop10SpecificDay", "shortTop10SpecificDay",
            ):
                entry[key] = 0
        rows.append(entry)
    return rows


def build_range_large_trader_opt_history_rows(range_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cache: dict[tuple[str, str], list[dict[str, Any]] | None] = {}
    prev_cache: dict[tuple[str, str], tuple[str | None, list[dict[str, Any]] | None]] = {}
    for item in range_rows:
        date_text = item.get("date")
        contract = item.get("contract")
        if not date_text or not contract:
            continue
        current_rows = cache.setdefault((date_text, contract), fetch_large_trader_option_for_date(date_text, contract))
        effective_contract = contract
        if not any(row.get("contractType") == "monthly" for row in (current_rows or [])):
            rollover_contract = next_month_contract(contract)
            if rollover_contract:
                rollover_rows = cache.setdefault(
                    (date_text, rollover_contract),
                    fetch_large_trader_option_for_date(date_text, rollover_contract),
                )
                if any(row.get("contractType") == "monthly" for row in (rollover_rows or [])):
                    current_rows = rollover_rows
                    effective_contract = rollover_contract
        _, prev_rows = prev_cache.setdefault(
            (date_text, effective_contract),
            fetch_previous_large_trader_option_business_day(date_text, effective_contract),
        )
        for row in current_rows or []:
            if row.get("contractType") != "monthly":
                continue
            prev = next(
                (
                    prev_row for prev_row in (prev_rows or [])
                    if prev_row.get("contractType") == row.get("contractType")
                    and prev_row.get("optionSide") == row.get("optionSide")
                ),
                None,
            )
            if not prev:
                prev = None
            entry = large_trader_opt_history_entry(date_text, row, prev)
            entry["effectiveContract"] = effective_contract
            if not prev and is_rollover_settlement_day(date_text, effective_contract):
                for key in (
                    "longTop5Day", "shortTop5Day", "longTop10Day", "shortTop10Day",
                    "longTop5SpecificDay", "shortTop5SpecificDay",
                    "longTop10SpecificDay", "shortTop10SpecificDay",
                ):
                    entry[key] = 0
            rows.append(entry)
    return rows


def build_foreign_futures_history_rows(end_date: str, *, count: int = 5) -> list[dict[str, Any]]:
    series = fetch_business_day_series(end_date, count=count + 1, fetch_fn=fetch_futures_rows_for_date)
    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series[:count]):
        date_text = item["date"]
        row = next(
            (
                r for r in item["value"]
                if r.get("product") == "臺股期貨" and r.get("institution") == "外資"
            ),
            None,
        )
        if not row:
            continue
        prev_rows = series[idx + 1]["value"] if idx + 1 < len(series) else None
        prev = next(
            (
                r for r in (prev_rows or [])
                if r.get("product") == "臺股期貨" and r.get("institution") == "外資"
            ),
            None,
        )
        rows.append(
            {
                "date": date_text,
                "foreignFuturesBuyDay": None if not prev else int(row.get("oiLongQty") or 0) - int(prev.get("oiLongQty") or 0),
                "foreignFuturesSellDay": None if not prev else int(row.get("oiShortQty") or 0) - int(prev.get("oiShortQty") or 0),
                "foreignFuturesNetDay": None if not prev else int(row.get("oiNetQty") or 0) - int(prev.get("oiNetQty") or 0),
            }
        )
    return rows


def build_institution_option_history_rows(
    end_date: str,
    *,
    count: int,
) -> list[dict[str, Any]]:
    series = fetch_business_day_series(end_date, count=count + 1, fetch_fn=fetch_option_rows_for_date)
    rows: list[dict[str, Any]] = []
    for idx, item in enumerate(series[:count]):
        date_text = item["date"]
        day_rows: list[dict[str, Any]] = item["value"]
        prev_rows: list[dict[str, Any]] | None = series[idx + 1]["value"] if idx + 1 < len(series) else None
        prev_map = {
            (r.get("institution"), r.get("optionSide")): r for r in (prev_rows or [])
        }
        for row in day_rows:
            prev = prev_map.get((row.get("institution"), row.get("optionSide")))

            def delta(key: str) -> int | None:
                if not prev:
                    return None
                if row.get(key) is None or prev.get(key) is None:
                    return None
                return int(row[key]) - int(prev[key])

            rows.append(
                {
                    "date": date_text,
                    "institution": row.get("institution"),
                    "optionSide": row.get("optionSide"),
                    "optionLabel": row.get("optionLabel"),
                    "oiLongQty": row.get("oiLongQty"),
                    "oiLongAmount": row.get("oiLongAmount"),
                    "oiLongQtyDay": delta("oiLongQty"),
                    "oiLongAmountDay": delta("oiLongAmount"),
                    "oiShortQty": row.get("oiShortQty"),
                    "oiShortAmount": row.get("oiShortAmount"),
                    "oiShortQtyDay": delta("oiShortQty"),
                    "oiShortAmountDay": delta("oiShortAmount"),
                    "oiNetQty": row.get("oiNetQty"),
                    "oiNetAmount": row.get("oiNetAmount"),
                    "oiNetQtyDay": delta("oiNetQty"),
                    "oiNetAmountDay": delta("oiNetAmount"),
                }
            )
    return rows


@cache_report_fetch
def fetch_option_rows_for_date(report_date: str) -> list[dict[str, Any]]:
    historical_rows = load_historical_table_rows(report_date, "D")
    if historical_rows:
        return historical_rows
    try:
        html = request_html(
            TAIFEX,
            "/cht/3/callsAndPutsDate",
            {"queryType": "1", "queryDate": report_date, "commodityId": "TXO"},
        )
        if report_date not in html:
            raise ValueError(f"選擇權法人資料尚未發布 {report_date}")
        table = find_table(parse_tables(html), "商品 名稱")
        return parse_option_contracts(table)
    except Exception:
        snapshot = load_snapshot(report_date, PUBLIC_BASE_URL)
        if snapshot:
            report, _ = snapshot
            rows = ((report.get("tables") or {}).get("D") or {}).get("rows") or []
            if rows:
                return rows
        raise


def enrich_option_with_history(
    current_rows: list[dict[str, Any]],
    history: list[dict[str, Any]],
    cycle_start_rows: list[dict[str, Any]],
    cycle_start_date: str,
) -> list[dict[str, Any]]:
    previous_map = {
        (row["institution"], row.get("optionSide")): row
        for row in (history[0]["rows"] if history else [])
    }
    cycle_start_map = {
        (row["institution"], row.get("optionSide")): row
        for row in cycle_start_rows
    }
    previous_date = history[0]["date"] if history else None

    enriched = []
    for row in current_rows:
        prev = previous_map.get((row["institution"], row.get("optionSide")))
        cycle = cycle_start_map.get((row["institution"], row.get("optionSide")))
        prev_oi_long = prev["oiLongQty"] if prev else None
        prev_oi_short = prev["oiShortQty"] if prev else None
        prev_oi_net = prev["oiNetQty"] if prev else None
        cycle_oi_long = cycle["oiLongQty"] if cycle else None
        cycle_oi_short = cycle["oiShortQty"] if cycle else None
        cycle_oi_net = cycle["oiNetQty"] if cycle else None
        enriched.append(
            {
                **row,
                "previousDate": previous_date,
                "previousOiLongQty": prev_oi_long,
                "previousOiShortQty": prev_oi_short,
                "previousOiNetQty": prev_oi_net,
                "dayChangeOiLongQty": None if prev_oi_long is None else row["oiLongQty"] - prev_oi_long,
                "dayChangeOiShortQty": None if prev_oi_short is None else row["oiShortQty"] - prev_oi_short,
                "dayChangeOiNetQty": None if prev_oi_net is None else row["oiNetQty"] - prev_oi_net,
                "cycleStartDate": cycle_start_date,
                "cycleStartOiLongQty": cycle_oi_long,
                "cycleStartOiShortQty": cycle_oi_short,
                "cycleStartOiNetQty": cycle_oi_net,
                "cycleChangeOiLongQty": None if cycle_oi_long is None else row["oiLongQty"] - cycle_oi_long,
                "cycleChangeOiShortQty": None if cycle_oi_short is None else row["oiShortQty"] - cycle_oi_short,
                "cycleChangeOiNetQty": None if cycle_oi_net is None else row["oiNetQty"] - cycle_oi_net,
            }
        )
    return enriched


def build_option_delta_overview(rows: list[dict[str, Any]]) -> dict[str, Any]:
    highlights = []
    for row in rows:
        label = f"{row['optionLabel']}{row['institution']}"
        highlights.append(
            f"{label}：選擇權未平倉淨額 {format_signed(row['oiNetQty'])} 口，較前一營業日 {format_increase_decrease(row['dayChangeOiNetQty'])} 口，自 {row['cycleStartDate']} 起累積 {format_increase_decrease(row['cycleChangeOiNetQty'])} 口；"
            f"買方單日 {format_increase_decrease(row['dayChangeOiLongQty'])} / 累積 {format_increase_decrease(row['cycleChangeOiLongQty'])}；"
            f"賣方單日 {format_increase_decrease(row['dayChangeOiShortQty'])} / 累積 {format_increase_decrease(row['cycleChangeOiShortQty'])}。"
        )
    return {
        "cycleStartDate": rows[0]["cycleStartDate"] if rows else "",
        "items": [
            {
                "institution": f"{row['optionLabel']} {row['institution']}",
                "oiNetQty": row["oiNetQty"],
                "dayLongChange": row["dayChangeOiLongQty"],
                "dayShortChange": row["dayChangeOiShortQty"],
                "dayNetChange": row["dayChangeOiNetQty"],
                "cycleLongChange": row["cycleChangeOiLongQty"],
                "cycleShortChange": row["cycleChangeOiShortQty"],
                "cycleNetChange": row["cycleChangeOiNetQty"],
            }
            for row in rows
        ],
        "highlights": highlights,
    }


def build_total_summary(
    futures_contracts: list[dict[str, Any]],
    option_contracts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    futures_map = {row["institution"]: row for row in futures_contracts}
    options_map = {row["institution"]: row for row in aggregate_option_rows_by_institution(option_contracts)}
    summary = []
    for institution in ["外資", "投信", "自營商"]:
        futures_row = futures_map.get(institution)
        options_row = options_map.get(institution)
        summary.append(
            {
                "institution": institution,
                "futuresTradeNetQty": futures_row["tradeNetQty"] if futures_row else None,
                "futuresOiNetQty": futures_row["oiNetQty"] if futures_row else None,
                "optionsTradeNetQty": options_row["tradeNetQty"] if options_row else None,
                "optionsOiNetQty": options_row["oiNetQty"] if options_row else None,
                "combinedOiNetQty": (
                    (futures_row["oiNetQty"] if futures_row else 0)
                    + (options_row["oiNetQty"] if options_row else 0)
                ),
            }
        )
    return summary


def parse_tx_reference(table: list[list[str]]) -> dict[str, Any]:
    expiring = None
    for row in table[1:]:
        if len(row) < 17:
            continue
        if row[0] == "TX" and re.fullmatch(r"\d{6}", row[1]):
            # The expiring row remains on settlement day, without a daily settlement.
            if row[11].strip() in {"", "-", "--"} or to_int(row[11]) <= 0:
                try:
                    high, low = to_int(row[3]), to_int(row[4])
                    if 0 < low <= high:
                        expiring = {"contract": row[1], "high": high, "low": low}
                except ValueError:
                    continue
                continue
            return {
                "contract": row[1],
                **({"expiringTx": expiring} if expiring and expiring["contract"] < row[1] else {}),
                "open": to_int(row[2]),
                "high": to_int(row[3]),
                "low": to_int(row[4]),
                "lastPrice": to_int(row[5]),
                "settlement": to_int(row[11]),
                "oi": to_int(row[12]),
            }
    raise ValueError("找不到近月 TX 行情")


def request_csv_rows(base: str, path: str, data: dict[str, str] | None = None, encoding: str = "cp950") -> list[list[str]]:
    raw = request_bytes(base, path, data)
    text = raw.decode(encoding, "ignore")
    return list(csv.reader(io.StringIO(text)))


def parse_large_trader_row(row: list[str]) -> dict[str, Any]:
    long_top5_qty, long_top5_specific_qty = parse_dual_number(row[2])
    long_top5_pct, long_top5_specific_pct = parse_dual_percent(row[3])
    long_top10_qty, long_top10_specific_qty = parse_dual_number(row[4])
    long_top10_pct, long_top10_specific_pct = parse_dual_percent(row[5])
    short_top5_qty, short_top5_specific_qty = parse_dual_number(row[6])
    short_top5_pct, short_top5_specific_pct = parse_dual_percent(row[7])
    short_top10_qty, short_top10_specific_qty = parse_dual_number(row[8])
    short_top10_pct, short_top10_specific_pct = parse_dual_percent(row[9])
    return {
        "contractName": row[0],
        "expiry": row[1],
        "longTop5Qty": long_top5_qty,
        "longTop5Pct": long_top5_pct,
        "longTop5SpecificQty": long_top5_specific_qty,
        "longTop5SpecificPct": long_top5_specific_pct,
        "longTop10Qty": long_top10_qty,
        "longTop10Pct": long_top10_pct,
        "longTop10SpecificQty": long_top10_specific_qty,
        "longTop10SpecificPct": long_top10_specific_pct,
        "shortTop5Qty": short_top5_qty,
        "shortTop5Pct": short_top5_pct,
        "shortTop5SpecificQty": short_top5_specific_qty,
        "shortTop5SpecificPct": short_top5_specific_pct,
        "shortTop10Qty": short_top10_qty,
        "shortTop10Pct": short_top10_pct,
        "shortTop10SpecificQty": short_top10_specific_qty,
        "shortTop10SpecificPct": short_top10_specific_pct,
        "marketOi": to_int(row[10]),
    }


def parse_large_trader_contracts(table: list[list[str]], monthly_code: str) -> list[dict[str, Any]]:
    expiry = f"{monthly_code[:4]} {monthly_code[4:]}"
    rows: list[dict[str, Any]] = []
    for row in table[3:]:
        if len(row) < 11:
            continue
        if row[0] == TARGET_LARGE_TRADER and row[1] in {"週契約", expiry}:
            item = parse_large_trader_row(row)
            item["contractType"] = "weekly" if row[1] == "週契約" else "monthly"
            item["contractLabel"] = "週契約" if row[1] == "週契約" else "月契約"
            rows.append(item)
    if not rows:
        raise ValueError("找不到大額交易人資料")
    rows.sort(key=lambda item: 0 if item["contractType"] == "weekly" else 1)
    return rows


def format_large_trader_expiry_label(expiry: str) -> str:
    expiry = expiry.strip()
    if expiry == "666666":
        return "週契約"
    if re.fullmatch(r"\d{6}", expiry):
        return f"{expiry[:4]} {expiry[4:]}"
    return expiry


def build_large_trader_item_from_csv(
    base_row: list[str],
    specific_row: list[str] | None,
) -> dict[str, Any]:
    market_oi = to_int(base_row[9])
    long_top5_qty = to_int(base_row[5])
    short_top5_qty = to_int(base_row[6])
    long_top10_qty = to_int(base_row[7])
    short_top10_qty = to_int(base_row[8])
    long_top5_specific_qty = to_int(specific_row[5]) if specific_row else None
    short_top5_specific_qty = to_int(specific_row[6]) if specific_row else None
    long_top10_specific_qty = to_int(specific_row[7]) if specific_row else None
    short_top10_specific_qty = to_int(specific_row[8]) if specific_row else None
    expiry_code = base_row[3].strip()
    return {
        "contractName": base_row[2].strip(),
        "expiry": format_large_trader_expiry_label(expiry_code),
        "longTop5Qty": long_top5_qty,
        "longTop5Pct": (long_top5_qty / market_oi * 100) if market_oi else 0.0,
        "longTop5SpecificQty": long_top5_specific_qty,
        "longTop5SpecificPct": (long_top5_specific_qty / market_oi * 100) if long_top5_specific_qty is not None and market_oi else None,
        "longTop10Qty": long_top10_qty,
        "longTop10Pct": (long_top10_qty / market_oi * 100) if market_oi else 0.0,
        "longTop10SpecificQty": long_top10_specific_qty,
        "longTop10SpecificPct": (long_top10_specific_qty / market_oi * 100) if long_top10_specific_qty is not None and market_oi else None,
        "shortTop5Qty": short_top5_qty,
        "shortTop5Pct": (short_top5_qty / market_oi * 100) if market_oi else 0.0,
        "shortTop5SpecificQty": short_top5_specific_qty,
        "shortTop5SpecificPct": (short_top5_specific_qty / market_oi * 100) if short_top5_specific_qty is not None and market_oi else None,
        "shortTop10Qty": short_top10_qty,
        "shortTop10Pct": (short_top10_qty / market_oi * 100) if market_oi else 0.0,
        "shortTop10SpecificQty": short_top10_specific_qty,
        "shortTop10SpecificPct": (short_top10_specific_qty / market_oi * 100) if short_top10_specific_qty is not None and market_oi else None,
        "marketOi": market_oi,
        "contractType": "weekly" if expiry_code == "666666" else "monthly",
        "contractLabel": "週契約" if expiry_code == "666666" else "月契約",
    }


def parse_large_trader_csv_rows(rows: list[list[str]], report_date: str, monthly_code: str) -> list[dict[str, Any]]:
    base_by_expiry: dict[str, list[str]] = {}
    specific_by_expiry: dict[str, list[str]] = {}
    target_expiries = {"666666", monthly_code.strip()}

    for row in rows[1:]:
        if len(row) < 10:
            continue
        if row[0].strip() != report_date or row[1].strip() != "TX":
            continue
        expiry = row[3].strip()
        if expiry not in target_expiries:
            continue
        if row[4].strip() == "0":
            base_by_expiry[expiry] = row
        elif row[4].strip() == "1":
            specific_by_expiry[expiry] = row

    result = []
    for expiry in ["666666", monthly_code.strip()]:
        base_row = base_by_expiry.get(expiry)
        if not base_row:
            continue
        result.append(build_large_trader_item_from_csv(base_row, specific_by_expiry.get(expiry)))

    if not result:
        raise ValueError("找不到大額交易人 CSV 資料")
    return result


def parse_large_trader(table: list[list[str]], monthly_code: str) -> dict[str, Any]:
    contracts = parse_large_trader_contracts(table, monthly_code)
    monthly = next((row for row in contracts if row["contractType"] == "monthly"), None)
    return monthly or contracts[0]


def parse_large_trader_option_rows(table: list[list[str]], monthly_code: str) -> list[dict[str, Any]]:
    expiry = f"{monthly_code[:4]} {monthly_code[4:]}"
    rows: list[dict[str, Any]] = []
    for row in table[3:]:
        if len(row) < 11:
            continue
        if row[0] not in {"臺指 買權", "臺指 賣權"} or row[1] not in {"週契約", expiry}:
            continue
        long_top5_qty, long_top5_specific_qty = parse_dual_number(row[2])
        long_top5_pct, long_top5_specific_pct = parse_dual_percent(row[3])
        long_top10_qty, long_top10_specific_qty = parse_dual_number(row[4])
        long_top10_pct, long_top10_specific_pct = parse_dual_percent(row[5])
        short_top5_qty, short_top5_specific_qty = parse_dual_number(row[6])
        short_top5_pct, short_top5_specific_pct = parse_dual_percent(row[7])
        short_top10_qty, short_top10_specific_qty = parse_dual_number(row[8])
        short_top10_pct, short_top10_specific_pct = parse_dual_percent(row[9])
        rows.append(
            {
                "optionSide": "call" if "買權" in row[0] else "put",
                "optionLabel": row[0],
                "contractType": "weekly" if row[1] == "週契約" else "monthly",
                "contractLabel": "週契約" if row[1] == "週契約" else "月契約",
                "expiry": row[1],
                "longTop5Qty": long_top5_qty,
                "longTop5SpecificQty": long_top5_specific_qty,
                "longTop5Pct": long_top5_pct,
                "longTop5SpecificPct": long_top5_specific_pct,
                "longTop10Qty": long_top10_qty,
                "longTop10SpecificQty": long_top10_specific_qty,
                "longTop10Pct": long_top10_pct,
                "longTop10SpecificPct": long_top10_specific_pct,
                "shortTop5Qty": short_top5_qty,
                "shortTop5SpecificQty": short_top5_specific_qty,
                "shortTop5Pct": short_top5_pct,
                "shortTop5SpecificPct": short_top5_specific_pct,
                "shortTop10Qty": short_top10_qty,
                "shortTop10SpecificQty": short_top10_specific_qty,
                "shortTop10Pct": short_top10_pct,
                "shortTop10SpecificPct": short_top10_specific_pct,
                "marketOi": to_int(row[10]),
            }
        )
    return rows


@cache_report_fetch
def fetch_large_trader_option_for_date(report_date: str, monthly_code: str) -> list[dict[str, Any]] | None:
    historical = historical_trader_positions(report_date, monthly_code, options=True)
    if historical:
        return historical
    try:
        html = request_html(
            TAIFEX,
            "/cht/3/largeTraderOptQry",
            {"queryDate": report_date, "contractId": "TXO"},
        )
        table = find_table(parse_tables(html), "契約名稱")
        rows = parse_large_trader_option_rows(table, monthly_code)
        return rows or None
    except Exception:
        return None


@cache_report_fetch
def fetch_large_trader_for_date(report_date: str, monthly_code: str) -> list[dict[str, Any]] | None:
    historical = historical_trader_positions(report_date, monthly_code, options=False)
    if historical:
        return historical
    try:
        rows = request_csv_rows(
            TAIFEX,
            "/cht/3/dlLargeTraderFutDown",
            {"queryStartDate": report_date, "queryEndDate": report_date},
        )
        return parse_large_trader_csv_rows(rows, report_date, monthly_code)
    except Exception:
        return None


def fetch_previous_large_trader_business_day(report_date: str, monthly_code: str, limit: int = 10) -> tuple[str | None, list[dict[str, Any]] | None]:
    current = datetime.strptime(previous_business_day(report_date), "%Y/%m/%d")
    checked = 0
    while checked < limit:
        date_text = current.strftime("%Y/%m/%d")
        rows = fetch_large_trader_for_date(date_text, monthly_code)
        if rows:
            return date_text, rows
        current = datetime.strptime(previous_business_day(date_text), "%Y/%m/%d")
        checked += 1
    return None, None


def fetch_previous_large_trader_option_business_day(report_date: str, monthly_code: str, limit: int = 10) -> tuple[str | None, list[dict[str, Any]] | None]:
    current = datetime.strptime(previous_business_day(report_date), "%Y/%m/%d")
    checked = 0
    while checked < limit:
        date_text = current.strftime("%Y/%m/%d")
        rows = fetch_large_trader_option_for_date(date_text, monthly_code)
        if rows:
            return date_text, rows
        current = datetime.strptime(previous_business_day(date_text), "%Y/%m/%d")
        checked += 1
    return None, None


def parse_oi_change(table: list[list[str]], fallback_date: str | None = None) -> dict[str, Any]:
    row = table[1] if len(table) > 1 else []
    stale_date = bool(fallback_date and row and row[0] != fallback_date)
    if len(row) < 5 or stale_date or any(cell == "無資料" for cell in row[:5]):
        return {
            "date": fallback_date or "",
            "sourceDate": row[0] if row else None,
            "currentOi": None,
            "previousDate": None,
            "previousOi": None,
            "change": None,
            "missing": True,
            "reason": "stale_official_oi_date" if stale_date else "official_oi_not_published",
        }
    return {
        "date": row[0],
        "currentOi": to_int(row[1]),
        "previousDate": row[2],
        "previousOi": to_int(row[3]),
        "change": to_int(row[4]),
        "missing": False,
    }


def fetch_previous_available_option_market(report_date: str, limit: int = 10) -> tuple[str | None, str | None]:
    current = datetime.strptime(report_date, "%Y/%m/%d") - timedelta(days=1)
    checked = 0
    while checked < limit:
        date_text = current.strftime("%Y/%m/%d")
        html = request_html(
            TAIFEX,
            "/cht/3/optDailyMarketExcel",
            {
                "queryType": "2",
                "marketCode": "0",
                "commodity_id": "TXO",
                "commodity_id2": "",
                "queryDate": date_text,
            },
        )
        try:
            find_table(parse_tables(html), "履約價")
            return date_text, html
        except Exception:
            current -= timedelta(days=1)
            checked += 1
    return None, None


def parse_option_market_rows(table: list[list[str]], series: str) -> dict[int, dict[str, Any]]:
    result: dict[int, dict[str, Any]] = {}
    for row in table[1:]:
        if len(row) < 20:
            continue
        if row[0] != "TXO" or row[1] != series:
            continue
        strike = to_int(row[3])
        entry = result.setdefault(strike, {"strike": strike, "callOi": None, "putOi": None})
        if row[4] == "Call":
            entry["callOi"] = to_int(row[15])
        elif row[4] == "Put":
            entry["putOi"] = to_int(row[15])
    return result


def parse_price_value(value: str) -> float | None:
    text = normalize_text(value).replace(",", "")
    if not text or text == "-":
        return None
    try:
        return float(text)
    except ValueError:
        return None


def classify_itm_bias(call_change: int, put_change: int, call_oi: int, put_oi: int) -> str:
    if call_change == put_change:
        return f"多空拉鋸；價內五檔增減相同，Call {format_signed(call_change)}、Put {format_signed(put_change)}。"
    change_gap = put_change - call_change
    oi_gap = put_oi - call_oi
    if change_gap >= 300:
        return f"Put 偏強；價內五檔 Put 增減 {format_signed(put_change)} 明顯高於 Call 的 {format_signed(call_change)}，差距 {change_gap:+,} 口。"
    if change_gap <= -300:
        return f"Call 偏強；價內五檔 Call 增減 {format_signed(call_change)} 明顯高於 Put 的 {format_signed(put_change)}，差距 {abs(change_gap):,} 口。"
    if abs(change_gap) < 300 and abs(oi_gap) < 1000:
        return f"多空拉鋸；價內五檔增減差距 {change_gap:+,} 口，OI 合計差距 {oi_gap:+,} 口。"
    if oi_gap > 0:
        return f"Put 偏強；雖然增減差距僅 {change_gap:+,} 口，但價內五檔 Put OI 合計 {format_number(put_oi)} 高於 Call 的 {format_number(call_oi)}。"
    return f"Call 偏強；雖然增減差距僅 {change_gap:+,} 口，但價內五檔 Call OI 合計 {format_number(call_oi)} 高於 Put 的 {format_number(put_oi)}。"


def parse_option_series_meta(table: list[list[str]]) -> list[dict[str, Any]]:
    series_meta: dict[str, dict[str, Any]] = {}
    for row in table[1:]:
        if len(row) < 20 or row[0] != "TXO":
            continue
        series = row[1]
        expiry_raw = row[2]
        if not re.fullmatch(r"\d{8}", expiry_raw):
            continue
        expiry = datetime.strptime(expiry_raw, "%Y%m%d")
        series_meta.setdefault(
            series,
            {
                "series": series,
                "expiryRaw": expiry_raw,
                "expiryDate": expiry.strftime("%Y/%m/%d"),
                "expiry": expiry,
            },
        )
    return sorted(series_meta.values(), key=lambda item: (item["expiry"], item["series"]))


def previous_calendar_day(date_text: str) -> str:
    date = datetime.strptime(date_text, "%Y/%m/%d")
    return (date - timedelta(days=1)).strftime("%Y/%m/%d")


def build_support_pressure_for_series(
    current_table: list[list[str]],
    previous_table: list[list[str]],
    series: str,
    settlement: int,
    label: str,
) -> dict[str, Any]:
    current_rows = parse_option_market_rows(current_table, series)
    previous_rows = parse_option_market_rows(previous_table, series)
    if not current_rows:
        raise ValueError(f"找不到 {series} 臺指選擇權履約價資料")

    strikes = sorted(current_rows.keys())
    atm_strike = min(strikes, key=lambda strike: abs(strike - settlement))

    rows = []
    for strike in strikes:
        current = current_rows[strike]
        previous = previous_rows.get(strike, {})
        rows.append(
            {
                "strike": strike,
                "callOi": current.get("callOi"),
                "putOi": current.get("putOi"),
                "callChange": (
                    None if current.get("callOi") is None else current.get("callOi", 0) - int(previous.get("callOi") or 0)
                ),
                "putChange": (
                    None if current.get("putOi") is None else current.get("putOi", 0) - int(previous.get("putOi") or 0)
                ),
            }
        )

    visible_rows = [
        row for row in rows
        if abs(row["strike"] - atm_strike) <= 600
        or (row["callOi"] or 0) >= 1000
        or (row["putOi"] or 0) >= 1000
    ]

    call_rows = [row for row in rows if row["callOi"] is not None]
    put_rows = [row for row in rows if row["putOi"] is not None]
    ceiling = max(call_rows, key=lambda row: row["callOi"] or 0)
    floor = max(put_rows, key=lambda row: row["putOi"] or 0)
    defense_candidates = [row for row in put_rows if row["strike"] <= atm_strike]
    defense = max(defense_candidates, key=lambda row: (row["putOi"] or 0, row["strike"])) if defense_candidates else floor

    call_atm = next((row for row in rows if row["strike"] == atm_strike), None)
    put_bias = (
        "Put 端較強"
        if (defense["putOi"] or 0) > ((call_atm or {}).get("callOi") or 0)
        else "Call 端較強"
    )

    call_itm_rows = [row for row in rows if row["strike"] < atm_strike][-5:]
    put_itm_rows = [row for row in rows if row["strike"] > atm_strike][:5]
    call_itm_oi = sum((row["callOi"] or 0) for row in call_itm_rows)
    call_itm_change = sum((row["callChange"] or 0) for row in call_itm_rows)
    put_itm_oi = sum((row["putOi"] or 0) for row in put_itm_rows)
    put_itm_change = sum((row["putChange"] or 0) for row in put_itm_rows)

    return {
        "label": label,
        "series": series,
        "txSettlement": settlement,
        "atmStrike": atm_strike,
        "ceiling": ceiling,
        "floor": floor,
        "defense": defense,
        "rows": visible_rows,
        "highlights": [
            f"{label} 序列 {series}：ATM 在 {atm_strike:,}，最大 Call OI 為 {ceiling['strike']:,} 的 {format_number(ceiling['callOi'])} 口。",
            f"{label} 最大 Put OI 為 {floor['strike']:,} 的 {format_number(floor['putOi'])} 口；近價主要防線在 {defense['strike']:,}，Put OI {format_number(defense['putOi'])} 口。",
            f"{label} 以 ATM 附近比較，{put_bias}；{defense['strike']:,} Put OI {format_number(defense['putOi'])} 口，相對 {defense['strike']:,} Call OI {format_number(next((row['callOi'] for row in rows if row['strike'] == defense['strike']), None))} 口。",
            f"{label} 價內五檔增減：Call 價內五檔 OI 合計 {format_number(call_itm_oi)} 口、增減 {format_signed(call_itm_change)}；Put 價內五檔 OI 合計 {format_number(put_itm_oi)} 口、增減 {format_signed(put_itm_change)}。",
            f"{label} 價內五檔判讀：{classify_itm_bias(call_itm_change, put_itm_change, call_itm_oi, put_itm_oi)}",
        ],
        "itmFiveAnalysis": {
            "callOi": call_itm_oi,
            "callChange": call_itm_change,
            "putOi": put_itm_oi,
            "putChange": put_itm_change,
            "bias": classify_itm_bias(call_itm_change, put_itm_change, call_itm_oi, put_itm_oi),
        },
    }


def select_support_pressure_series(
    current_table: list[list[str]],
    report_date: str,
    monthly_contract: str,
) -> list[dict[str, Any]]:
    metas = parse_option_series_meta(current_table)
    report_dt = datetime.strptime(report_date, "%Y/%m/%d")

    monthly = next((item for item in metas if item["series"] == monthly_contract), None)
    weekly = next((item for item in metas if "W" in item["series"] and item["expiry"] >= report_dt), None)
    flex = next(
        (
            item for item in metas
            if re.search(r"F\d+$", item["series"]) and item["series"] != monthly_contract and item["expiry"] >= report_dt
        ),
        None,
    )

    selected = []
    if monthly:
        selected.append({"label": "月選主契約", **monthly})
    if weekly:
        selected.append({"label": "最近一期 W", **weekly})
    if flex:
        selected.append({"label": "最近一期 F", **flex})
    return selected


def build_support_pressure_charts(
    current_html: str,
    previous_html: str,
    report_date: str,
    tx_reference: dict[str, Any],
) -> dict[str, Any]:
    current_table = find_table(parse_tables(current_html), "履約價")
    previous_table = find_table(parse_tables(previous_html), "履約價")
    selected = select_support_pressure_series(current_table, report_date, tx_reference["contract"])
    charts = [
        build_support_pressure_for_series(
            current_table,
            previous_table,
            item["series"],
            tx_reference["settlement"],
            item["label"],
        )
        for item in selected
    ]

    shared_supports = sorted(
        [
            {
                "label": chart["label"],
                "series": chart["series"],
                "strike": chart["defense"]["strike"],
                "oi": chart["defense"]["putOi"],
            }
            for chart in charts
        ],
        key=lambda item: item["strike"],
    )
    shared_resistances = sorted(
        [
            {
                "label": chart["label"],
                "series": chart["series"],
                "strike": chart["ceiling"]["strike"],
                "oi": chart["ceiling"]["callOi"],
            }
            for chart in charts
        ],
        key=lambda item: item["strike"],
    )

    support_min = min((item["strike"] for item in shared_supports), default=None)
    support_max = max((item["strike"] for item in shared_supports), default=None)
    resistance_min = min((item["strike"] for item in shared_resistances), default=None)
    resistance_max = max((item["strike"] for item in shared_resistances), default=None)

    support_cluster = (
        support_min is not None and support_max is not None and (support_max - support_min) <= 300
    )
    resistance_cluster = (
        resistance_min is not None and resistance_max is not None and (resistance_max - resistance_min) <= 500
    )

    combined_notes = []
    if charts:
        strongest_ceiling = max(charts, key=lambda item: item["ceiling"]["callOi"] or 0)
        strongest_floor = max(charts, key=lambda item: item["floor"]["putOi"] or 0)
        combined_notes.append(
            f"三張圖中最大 Call OI 出現在 {strongest_ceiling['label']} {strongest_ceiling['ceiling']['strike']:,}，為 {format_number(strongest_ceiling['ceiling']['callOi'])} 口。"
        )
        combined_notes.append(
            f"三張圖中最大 Put OI 出現在 {strongest_floor['label']} {strongest_floor['floor']['strike']:,}，為 {format_number(strongest_floor['floor']['putOi'])} 口。"
        )
        if support_min is not None and support_max is not None:
            combined_notes.append(
                f"共同支撐觀察區落在 {support_min:,} 至 {support_max:,}；"
                f"{'三張圖支撐相對集中。' if support_cluster else '三張圖支撐分散，需分開看。'}"
            )
        if resistance_min is not None and resistance_max is not None:
            combined_notes.append(
                f"共同壓力觀察區落在 {resistance_min:,} 至 {resistance_max:,}；"
                f"{'三張圖壓力相對集中。' if resistance_cluster else '三張圖壓力分散，需分開看。'}"
            )

    return {
        "txSettlement": tx_reference["settlement"],
        "monthlyContract": tx_reference["contract"],
        "charts": charts,
        "sharedSupport": {
            "rangeLow": support_min,
            "rangeHigh": support_max,
            "clustered": support_cluster,
            "items": shared_supports,
        },
        "sharedResistance": {
            "rangeLow": resistance_min,
            "rangeHigh": resistance_max,
            "clustered": resistance_cluster,
            "items": shared_resistances,
        },
        "combinedHighlights": combined_notes,
    }


def build_oi_change_detail(levels: dict[str, Any]) -> list[dict[str, Any]]:
    primary = levels["charts"][0]
    atm = primary["atmStrike"]
    focus = [row for row in primary["rows"] if abs(row["strike"] - atm) <= 200]
    if not focus:
        focus = primary["rows"][:5]
    return focus


def fetch_pc_ratio(end_date: str) -> list[dict[str, Any]]:
    start_date = (datetime.strptime(end_date, "%Y/%m/%d") - timedelta(days=30)).strftime("%Y/%m/%d")
    payload = {
        "queryStartDate": start_date,
        "queryEndDate": end_date,
        "down_type": "1",
    }
    raw = request_bytes(BQ888, "/cht/3/pcRatioDown", payload)
    text = raw.decode("cp950", "ignore")
    reader = csv.DictReader(io.StringIO(text))
    rows = []
    for row in reader:
        if not row.get("日期"):
            continue
        rows.append(
            {
                "date": row["日期"],
                "putVolume": to_int(row["賣權成交量"]),
                "callVolume": to_int(row["買權成交量"]),
                "volumeRatio": to_float(row["買賣權成交量比率%"]),
                "putOi": to_int(row["賣權未平倉量"]),
                "callOi": to_int(row["買權未平倉量"]),
                "oiRatio": to_float(row["買賣權未平倉量比率%"]),
            }
        )
    rows.sort(key=lambda item: item["date"], reverse=True)
    return rows[:5]


def extract_txo_pcr_from_market_html(html: str) -> dict[str, Any]:
    table = find_table(parse_tables(html), "履約價")
    stats = {"Call": {"vol": 0, "oi": 0}, "Put": {"vol": 0, "oi": 0}}
    for row in table[1:]:
        if len(row) < 20 or row[0] != "TXO":
            continue
        option_type = row[4]
        stats[option_type]["vol"] += to_int(row[14])
        stats[option_type]["oi"] += to_int(row[15])
    call_vol = stats["Call"]["vol"]
    call_oi = stats["Call"]["oi"]
    return {
        "putVolume": stats["Put"]["vol"],
        "callVolume": call_vol,
        "volumeRatio": (stats["Put"]["vol"] / call_vol * 100) if call_vol else 0.0,
        "putOi": stats["Put"]["oi"],
        "callOi": call_oi,
        "oiRatio": (stats["Put"]["oi"] / call_oi * 100) if call_oi else 0.0,
    }


def historical_calculated_ratio(report_date: str) -> dict | None:
    table = historical_table(report_date, "G")
    if table.get("method") != "calculated":
        return None
    try:
        row = table["rows"][0]
        if row["date"] != report_date:
            return None
        for kind, ratio in (("Volume", "volumeRatio"), ("Oi", "oiRatio")):
            put, call = row["put" + kind], row["call" + kind]
            if (type(put) is not int or type(call) is not int or put < 0 or call <= 0
                    or row[ratio] != put / call * 100):
                return None
        return row
    except (IndexError, KeyError, TypeError):
        return None


def fetch_pc_ratio_fallback(end_date: str, count: int = 5, *, market_pages=None) -> tuple[list[dict[str, Any]], str]:
    rows: list[dict[str, Any]] = []
    current = datetime.strptime(end_date, "%Y/%m/%d")
    for _ in range(14):
        if len(rows) >= count:
            break
        trading_day = is_business_day(current)
        date_text = current.strftime("%Y/%m/%d")
        current -= timedelta(days=1)
        if not trading_day:
            continue
        html = (market_pages or {}).get(date_text)
        if not html:
            existing = historical_calculated_ratio(date_text)
            if existing:
                rows.append(existing)
                continue
        html = html or request_html(
            TAIFEX,
            "/cht/3/optDailyMarketExcel",
            {
                "queryType": "2",
                "marketCode": "0",
                "commodity_id": "TXO",
                "commodity_id2": "",
                "queryDate": date_text,
            },
        )
        try:
            page_date = extract_page_date(html)
            if page_date != date_text:
                continue
            values = extract_txo_pcr_from_market_html(html)
            if values["callVolume"] > 0 and values["callOi"] > 0:
                rows.append({"date": page_date, **values})
        except Exception:
            pass
    return rows, "calculated"


def trend_arrow(delta: float) -> str:
    if delta > 0:
        return "↑"
    if delta < 0:
        return "↓"
    return "→"


def summarize_oi_focus(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "缺少 ATM 附近履約價資料，無法判讀近檔 OI 增減方向。"
    call_change = sum((row.get("callChange") or 0) for row in rows)
    put_change = sum((row.get("putChange") or 0) for row in rows)
    strongest_put = max(rows, key=lambda row: row.get("putChange") or 0)
    strongest_call = max(rows, key=lambda row: row.get("callChange") or 0)
    if put_change - call_change >= 200:
        return (
            f"ATM 附近賣權增倉較明顯，合計 Put 增減 {format_signed(put_change)}、"
            f"高於 Call 的 {format_signed(call_change)}；其中 {strongest_put['strike']:,} 履約價 Put 增倉 {format_signed(strongest_put['putChange'])} 最突出。"
        )
    if call_change - put_change >= 200:
        return (
            f"ATM 附近買權增倉較明顯，合計 Call 增減 {format_signed(call_change)}、"
            f"高於 Put 的 {format_signed(put_change)}；其中 {strongest_call['strike']:,} 履約價 Call 增倉 {format_signed(strongest_call['callChange'])} 最突出。"
        )
    return (
        f"ATM 附近 Call 與 Put 增倉差距不大，Call 合計 {format_signed(call_change)}、Put 合計 {format_signed(put_change)}，"
        "近檔籌碼偏向拉鋸。"
    )


def summarize_pc_ratio(rows: list[dict[str, Any]]) -> list[str]:
    if not rows:
        return [
            "缺資料。",
            "官方 PCR 端點未回傳資料列，且自行計算亦未取得有效資料。",
            "請以來源頁面再確認。"
        ]
    latest = rows[0]
    previous = rows[1] if len(rows) >= 2 else None
    highlights = [
        f"最新一筆 {latest['date']}：成交量 PCR {latest['volumeRatio']:.2f}%，未平倉量 PCR {latest['oiRatio']:.2f}%。",
        f"最新一筆賣權成交量 {format_number(latest['putVolume'])}，買權成交量 {format_number(latest['callVolume'])}；賣權未平倉量 {format_number(latest['putOi'])}，買權未平倉量 {format_number(latest['callOi'])}。",
    ]
    if previous:
        highlights.append(
            f"五日趨勢：成交量 PCR {trend_arrow(latest['volumeRatio'] - rows[-1]['volumeRatio'])} "
            f"{rows[-1]['volumeRatio']:.2f}% → {latest['volumeRatio']:.2f}%，"
            f"未平倉量 PCR {trend_arrow(latest['oiRatio'] - rows[-1]['oiRatio'])} "
            f"{rows[-1]['oiRatio']:.2f}% → {latest['oiRatio']:.2f}%。"
        )
        oi_delta = latest["oiRatio"] - previous["oiRatio"]
        if latest["oiRatio"] >= 110:
            highlights.append(
                f"未平倉量 PCR 高於 110%，代表賣權未平倉量明顯高於買權；較前一筆 {previous['date']} {format_signed(round(oi_delta, 2))} 個百分點，情緒偏向保護性或偏空避險。"
            )
        elif latest["oiRatio"] >= 100:
            highlights.append(
                f"未平倉量 PCR 站上 100%，表示賣權未平倉量略高於買權；較前一筆 {previous['date']} {format_signed(round(oi_delta, 2))} 個百分點，情緒偏中性偏保守。"
            )
        else:
            highlights.append(
                f"未平倉量 PCR 低於 100%，表示買權未平倉量高於賣權；較前一筆 {previous['date']} {format_signed(round(oi_delta, 2))} 個百分點，情緒偏向風險承擔。"
            )
    else:
        highlights.append("趨勢比較缺少前一筆資料，僅能先看當前水位。")
    return highlights


def specific_value_text(value: int | None) -> str:
    return format_number(value) if value is not None else "缺資料"


def specific_pct_text(value: float | None) -> str:
    return f"{value:.1f}%" if value is not None else "缺資料"


def format_increase_decrease(value: int | None) -> str:
    if value is None:
        return "缺資料"
    increase = max(value, 0)
    decrease = abs(min(value, 0))
    return f"增加 {format_number(increase)}、減少 {format_number(decrease)}"


def format_buy_sell_delta_summary(label: str, top5_qty: int | None, top5_day: int | None, top5_cycle: int | None, top10_qty: int | None, top10_day: int | None, top10_cycle: int | None, cycle_label_date: str) -> str:
    return (
        f"{label}：前五大目前 {specific_value_text(top5_qty)} 口，單日 {format_signed(top5_day)}、"
        f"自 {cycle_label_date} 起累積 {format_signed(top5_cycle)}；"
        f"前十大目前 {specific_value_text(top10_qty)} 口，單日 {format_signed(top10_day)}、"
        f"自 {cycle_label_date} 起累積 {format_signed(top10_cycle)}。"
    )


def format_current_day_cycle_summary(current: Any, day_delta: Any, cycle_delta: Any, cycle_label_date: str) -> str:
    current_text = current if isinstance(current, str) else specific_value_text(current)
    return (
        f"目前 {current_text} 口，"
        f"單日 {format_signed(day_delta)}、"
        f"自 {cycle_label_date} 起累積 {format_signed(cycle_delta)}"
    )


def build_analysis(report: dict[str, Any]) -> dict[str, Any]:
    summary_rows = report["tables"]["A"]["rows"]
    foreign = next(row for row in summary_rows if row["institution"] == "外資")
    dealer = next(row for row in summary_rows if row["institution"] == "自營商")
    investment = next(row for row in summary_rows if row["institution"] == "投信")
    tx_foreign = next(row for row in report["tables"]["B"]["rows"] if row["product"] == "臺股期貨" and row["institution"] == "外資")
    te_foreign = next((row for row in report["tables"]["B"]["rows"] if row["product"] == "電子期貨" and row["institution"] == "外資"), None)
    tf_foreign = next((row for row in report["tables"]["B"]["rows"] if row["product"] == "金融期貨" and row["institution"] == "外資"), None)
    mtx_foreign = next(row for row in report["tables"]["B"]["rows"] if row["product"] == "小型臺指期貨" and row["institution"] == "外資")
    tmf_foreign = next(row for row in report["tables"]["B"]["rows"] if row["product"] == "微型臺指期貨" and row["institution"] == "外資")
    option_rows = report["tables"]["D"]["rows"]
    option_agg_rows = aggregate_option_rows_by_institution(option_rows)
    option_foreign = next(row for row in option_agg_rows if row["institution"] == "外資")
    option_dealer = next(row for row in option_agg_rows if row["institution"] == "自營商")
    option_investment = next(row for row in option_agg_rows if row["institution"] == "投信")
    large_rows = report["tables"]["C"]["rows"]
    large = next((row for row in large_rows if row.get("contractType") == "monthly"), large_rows[0])
    large_weekly = next((row for row in large_rows if row.get("contractType") == "weekly"), None)
    option_specific_rows = report["changeOverview"].get("optionSpecificCards", [])
    levels = report["tables"]["E"]
    primary_levels = levels["charts"][0]
    oi_focus = report["tables"]["F"]["rows"]
    pc_ratio = report["tables"]["G"]["rows"]
    latest_ratio = pc_ratio[0] if pc_ratio else None
    prev_ratio = pc_ratio[1] if len(pc_ratio) > 1 else None

    support_range = report["tables"]["E"]["sharedSupport"]
    resistance_range = report["tables"]["E"]["sharedResistance"]

    highlights = [
        f"外資台指相關商品未平倉淨額為 {foreign['combinedOiNetQty']:+,} 口；自營商為 {dealer['combinedOiNetQty']:+,} 口；投信為 {investment['combinedOiNetQty']:+,} 口。",
        f"近月 TX 結算價 {levels['txSettlement']:,}；月選主契約最大 Call OI 在 {primary_levels['ceiling']['strike']:,}，最大 Put OI 在 {primary_levels['floor']['strike']:,}。",
        f"大額交易人近月前五大買方占比 {large['longTop5Pct']:.1f}%，前五大賣方占比 {large['shortTop5Pct']:.1f}%。",
        f"選擇權未平倉淨額方面，外資 {format_signed(option_foreign['oiNetQty'])} 口、自營商 {format_signed(option_dealer['oiNetQty'])} 口、投信 {format_signed(option_investment['oiNetQty'])} 口。",
    ]

    contradictions = []
    if foreign["combinedOiNetQty"] < 0 and primary_levels["defense"]["strike"] <= primary_levels["atmStrike"]:
        contradictions.append("外資未平倉偏空，但下方 Put OI 仍有明確防線，籌碼呈現方向與支撐並存。")
    if latest_ratio and latest_ratio["oiRatio"] > 100 and foreign["combinedOiNetQty"] < 0:
        contradictions.append("Put/Call 未平倉比高於 100%，但法人主力淨部位仍偏空，情緒與部位並未完全同步。")

    if foreign["combinedOiNetQty"] < 0:
        direction = f"外資合計未平倉淨額 {foreign['combinedOiNetQty']:+,} 口，方向偏空。"
    elif foreign["combinedOiNetQty"] > 0:
        direction = f"外資合計未平倉淨額 {foreign['combinedOiNetQty']:+,} 口，方向偏多。"
    else:
        direction = "外資合計未平倉淨額接近零，方向偏中性。"

    pc_text = "缺資料"
    if latest_ratio:
        pc_text = f"{latest_ratio['date']} 買賣權未平倉量比率為 {latest_ratio['oiRatio']:.2f}%"
        if prev_ratio:
            delta = latest_ratio["oiRatio"] - prev_ratio["oiRatio"]
            pc_text += f"，較前一筆 {prev_ratio['date']} {delta:+.2f} 個百分點。"
        else:
            pc_text += "。"

    itm_bias_lines = "；".join(
        f"{chart['label']}：{chart['itmFiveAnalysis']['bias']}"
        for chart in levels["charts"]
    )

    atm_lines = []
    for row in oi_focus:
        atm_lines.append(
            f"{row['strike']:,} 履約價：Call OI {format_number(row['callOi'])}（增減 {format_signed(row['callChange'])}），"
            f"Put OI {format_number(row['putOi'])}（增減 {format_signed(row['putChange'])}）。"
        )

    return {
        "highlights": highlights,
        "sections": [
            {
                "title": "三大法人分析",
                "body": (
                    f"{direction} 投信合計為 {investment['combinedOiNetQty']:+,} 口，自營商合計為 {dealer['combinedOiNetQty']:+,} 口。"
                    "本段僅根據 A 表整理後數字描述，不延伸至未列示商品。"
                ),
            },
            {
                "title": "期貨分契約分析",
                "body": (
                    f"外資在臺股期貨未平倉淨額 {tx_foreign['oiNetQty']:+,} 口，"
                    f"較前一日 {tx_foreign['dayChangeOiNetQty']:+,} 口，自 {tx_foreign['cycleStartDate']} 起累積 {tx_foreign['cycleChangeOiNetQty']:+,} 口；"
                    f"電子期貨 {te_foreign['oiNetQty']:+,} 口、單日 {te_foreign['dayChangeOiNetQty']:+,} 口；"
                    f"金融期貨 {tf_foreign['oiNetQty']:+,} 口、單日 {tf_foreign['dayChangeOiNetQty']:+,} 口；"
                    f"小型臺指期貨 {mtx_foreign['oiNetQty']:+,} 口，微型臺指期貨 {tmf_foreign['oiNetQty']:+,} 口。"
                    "可看出外資主力空單仍集中在大台，電子與金融期部位相對較小。"
                ),
            },
            {
                "title": "選擇權分契約分析",
                "body": (
                    f"外資在選擇權未平倉淨額 {format_signed(option_foreign['oiNetQty'])} 口，較前一營業日 {format_signed(option_foreign['dayChangeOiNetQty'])} 口，自 {option_foreign['cycleStartDate']} 起累積 {format_signed(option_foreign['cycleChangeOiNetQty'])} 口；"
                    f"自營商為 {format_signed(option_dealer['oiNetQty'])} 口，單日 {format_signed(option_dealer['dayChangeOiNetQty'])}、累積 {format_signed(option_dealer['cycleChangeOiNetQty'])}；"
                    f"投信為 {format_signed(option_investment['oiNetQty'])} 口，單日 {format_signed(option_investment['dayChangeOiNetQty'])}、累積 {format_signed(option_investment['cycleChangeOiNetQty'])}。"
                    " 本段以 D 表法人未平倉淨額與其前一日、結算後累積變動為基礎，不補推未列示策略。"
                ),
            },
            {
                "title": "大額交易人集中度分析",
                "body": (
                    f"近月前五大買方占比 {large['longTop5Pct']:.1f}%，前十大買方占比 {large['longTop10Pct']:.1f}%，"
                    f"代表買方第 6 至第 10 大合計再增加 {large['longTop10Qty'] - large['longTop5Qty']:,} 口、{large['longTop10Pct'] - large['longTop5Pct']:+.1f} 個百分點；"
                    f"前五大賣方占比 {large['shortTop5Pct']:.1f}%，前十大賣方占比 {large['shortTop10Pct']:.1f}%，"
                    f"代表賣方第 6 至第 10 大再增加 {large['shortTop10Qty'] - large['shortTop5Qty']:,} 口、{large['shortTop10Pct'] - large['shortTop5Pct']:+.1f} 個百分點。"
                    f" 特定法人部分，買方前五大為 {specific_value_text(large['longTop5SpecificQty'])} 口、前十大為 {specific_value_text(large['longTop10SpecificQty'])} 口；"
                    f"賣方前五大為 {specific_value_text(large['shortTop5SpecificQty'])} 口、前十大為 {specific_value_text(large['shortTop10SpecificQty'])} 口。"
                ),
            },
            {
                "title": "大額交易人特定法人分析",
                "body": (
                    f"月契約特定法人買方前五大 {specific_value_text(large['longTop5SpecificQty'])} 口、前十大 {specific_value_text(large['longTop10SpecificQty'])} 口；"
                    f"賣方前五大 {specific_value_text(large['shortTop5SpecificQty'])} 口、前十大 {specific_value_text(large['shortTop10SpecificQty'])} 口。"
                    + (
                        f" 週契約特定法人買方前五大 {specific_value_text(large_weekly['longTop5SpecificQty'])} 口、前十大 {specific_value_text(large_weekly['longTop10SpecificQty'])} 口；"
                        f"賣方前五大 {specific_value_text(large_weekly['shortTop5SpecificQty'])} 口、前十大 {specific_value_text(large_weekly['shortTop10SpecificQty'])} 口。"
                        if large_weekly else ""
                    )
                    + " 若週契約特定法人欄位為 0，表示官方 CSV 當日欄位即為 0，非本站自行補零。"
                ),
            },
            {
                "title": "買權特定法人分析",
                "body": (
                    "；".join(
                        f"{item['label']}：買方前五大 {item['longTop5Qty']}、前十大 {item['longTop10Qty']}；"
                        f"賣方前五大 {item['shortTop5Qty']}、前十大 {item['shortTop10Qty']}；"
                        f"單日變動分別為 {item['longTop5Day']} / {item['longTop10Day']} / {item['shortTop5Day']} / {item['shortTop10Day']}，"
                        f"自 {item['cycleStartDate']} 起累積為 {item['longTop5Cycle']} / {item['longTop10Cycle']} / {item['shortTop5Cycle']} / {item['shortTop10Cycle']}"
                        for item in option_specific_rows
                        if "買權" in item["label"]
                    ) if any("買權" in item["label"] for item in option_specific_rows) else "本日缺少買權特定法人資料。"
                ),
            },
            {
                "title": "賣權特定法人分析",
                "body": (
                    "；".join(
                        f"{item['label']}：買方前五大 {item['longTop5Qty']}、前十大 {item['longTop10Qty']}；"
                        f"賣方前五大 {item['shortTop5Qty']}、前十大 {item['shortTop10Qty']}；"
                        f"單日變動分別為 {item['longTop5Day']} / {item['longTop10Day']} / {item['shortTop5Day']} / {item['shortTop10Day']}，"
                        f"自 {item['cycleStartDate']} 起累積為 {item['longTop5Cycle']} / {item['longTop10Cycle']} / {item['shortTop5Cycle']} / {item['shortTop10Cycle']}"
                        for item in option_specific_rows
                        if "賣權" in item["label"]
                    ) if any("賣權" in item["label"] for item in option_specific_rows) else "本日缺少賣權特定法人資料。"
                ),
            },
            {
                "title": "選擇權支撐壓力分析",
                "body": (
                    f"月選主契約 ATM 在 {primary_levels['atmStrike']:,}，"
                    f"最大 Call OI 落在 {primary_levels['ceiling']['strike']:,}（{format_number(primary_levels['ceiling']['callOi'])} 口），"
                    f"最大 Put OI 落在 {primary_levels['floor']['strike']:,}（{format_number(primary_levels['floor']['putOi'])} 口）。"
                    f"交叉比對三張圖後，共同支撐觀察區在 {format_number(support_range['rangeLow'])} 至 {format_number(support_range['rangeHigh'])}，"
                    f"{'支撐相對集中；' if support_range['clustered'] else '支撐偏分散；'}"
                    f"共同壓力觀察區在 {format_number(resistance_range['rangeLow'])} 至 {format_number(resistance_range['rangeHigh'])}，"
                    f"{'壓力相對集中。' if resistance_range['clustered'] else '壓力偏分散。'}"
                    f" 價內五檔判讀方面，{itm_bias_lines}"
                ),
            },
            {
                "title": "ATM OI 增減分析",
                "body": " ".join(atm_lines),
            },
            {
                "title": "Put/Call Ratio 情緒分析",
                "body": pc_text,
            },
            {
                "title": "綜合判讀",
                "body": (
                    "；".join(contradictions) if contradictions else "目前各表數據未見明顯互相衝突之處。"
                ),
            },
        ],
        "strategies": {
            "conservative": "若偏空但下方仍有支撐，可優先考慮 Bear Put Spread，最大損失可控。",
            "neutral": "若預期震盪，可考慮在主要支撐與壓力之外佈局 Bull Put Spread 或 Bear Call Spread，但仍應控制履約價間距與部位大小。",
            "aggressive": "若要提高方向性曝險，仍建議用 Bull Call Spread 或 Bear Put Spread 取代單邊裸部位，避免無上限風險。",
        },
        "conclusion": (
            f"目前數據顯示：法人主力部位偏空，但 {primary_levels['defense']['strike']:,} 至 {primary_levels['floor']['strike']:,} 一帶仍有 Put OI 支撐，"
            "較符合偏空震盪而非單邊失控的結構。"
        ),
    }


def build_overview_prediction(report: dict[str, Any]) -> dict[str, Any]:
    summary_rows = report["tables"]["A"]["rows"]
    foreign = next(row for row in summary_rows if row["institution"] == "外資")
    tx_foreign = next(row for row in report["tables"]["B"]["rows"] if row["product"] == "臺股期貨" and row["institution"] == "外資")
    option_foreign = next(row for row in aggregate_option_rows_by_institution(report["tables"]["D"]["rows"]) if row["institution"] == "外資")
    monthly_large = next((row for row in report["tables"]["C"]["rows"] if row.get("contractType") == "monthly"), None)
    levels = report["tables"]["E"]
    primary = levels["charts"][0]
    latest_ratio = report["tables"]["G"]["rows"][0] if report["tables"]["G"]["rows"] else None
    shared_support = levels.get("sharedSupport", {})
    shared_resistance = levels.get("sharedResistance", {})

    settlement = levels["txSettlement"]
    lower_bound = shared_support.get("rangeHigh") or primary["defense"]["strike"]
    upper_bound = shared_resistance.get("rangeLow") or primary["ceiling"]["strike"]

    bull_score = 0
    bear_score = 0
    reasons: list[str] = []

    if foreign["combinedOiNetQty"] < 0:
        bear_score += 2
        reasons.append(f"外資台指相關商品未平倉淨額 {foreign['combinedOiNetQty']:+,} 口，整體主力部位仍偏空。")
    elif foreign["combinedOiNetQty"] > 0:
        bull_score += 2
        reasons.append(f"外資台指相關商品未平倉淨額 {foreign['combinedOiNetQty']:+,} 口，整體主力部位偏多。")

    if tx_foreign["dayChangeOiNetQty"] > 0:
        bull_score += 1
        reasons.append(f"外資臺股期貨未平倉淨額單日變動 {tx_foreign['dayChangeOiNetQty']:+,} 口，期貨主力部位較前一日改善。")
    elif tx_foreign["dayChangeOiNetQty"] < 0:
        bear_score += 1
        reasons.append(f"外資臺股期貨未平倉淨額單日變動 {tx_foreign['dayChangeOiNetQty']:+,} 口，期貨主力部位較前一日轉弱。")

    if option_foreign["dayChangeOiNetQty"] > 0:
        bull_score += 1
        reasons.append(f"外資選擇權未平倉淨額單日變動 {option_foreign['dayChangeOiNetQty']:+,} 口，選擇權法人部位略偏多。")
    elif option_foreign["dayChangeOiNetQty"] < 0:
        bear_score += 1
        reasons.append(f"外資選擇權未平倉淨額單日變動 {option_foreign['dayChangeOiNetQty']:+,} 口，選擇權法人部位略偏空。")

    if primary["floor"]["putOi"] > primary["ceiling"]["callOi"]:
        bull_score += 1
        reasons.append(
            f"月選主撐 {primary['floor']['strike']:,} Put OI {format_number(primary['floor']['putOi'])} 口，高於主壓 {primary['ceiling']['strike']:,} Call OI {format_number(primary['ceiling']['callOi'])} 口，下方防守較厚。"
        )
    elif primary["ceiling"]["callOi"] > primary["floor"]["putOi"]:
        bear_score += 1
        reasons.append(
            f"月選主壓 {primary['ceiling']['strike']:,} Call OI {format_number(primary['ceiling']['callOi'])} 口，高於主撐 {primary['floor']['strike']:,} Put OI {format_number(primary['floor']['putOi'])} 口，上方壓力較重。"
        )

    if latest_ratio:
        if latest_ratio["oiRatio"] >= 110:
            bear_score += 1
            reasons.append(f"未平倉量 PCR {latest_ratio['oiRatio']:.2f}% 偏高，市場避險需求仍偏重。")
        elif latest_ratio["oiRatio"] <= 95:
            bull_score += 1
            reasons.append(f"未平倉量 PCR {latest_ratio['oiRatio']:.2f}% 偏低，情緒面較偏向風險承擔。")

    if monthly_large:
        long_specific = monthly_large["longTop10SpecificQty"] or 0
        short_specific = monthly_large["shortTop10SpecificQty"] or 0
        if long_specific > short_specific:
            bull_score += 1
            reasons.append(f"月契約特定法人前十大買方 {format_number(long_specific)} 口，高於賣方前十大 {format_number(short_specific)} 口。")
        elif short_specific > long_specific:
            bear_score += 1
            reasons.append(f"月契約特定法人前十大賣方 {format_number(short_specific)} 口，高於買方前十大 {format_number(long_specific)} 口。")

    diff = bull_score - bear_score
    range_low = min(lower_bound, upper_bound, settlement)
    range_high = max(lower_bound, upper_bound, settlement)
    if range_low == range_high:
        range_low = min(primary["defense"]["strike"], settlement)
        range_high = max(primary["ceiling"]["strike"], settlement)
    if range_low == range_high:
        range_low = settlement - 200
        range_high = settlement + 200
    if diff >= 2:
        summary = f"預測分析：隔日偏多，較高機率在 {settlement:,} 至 {range_high:,} 間震盪。"
    elif diff <= -2:
        summary = f"預測分析：隔日偏空，較高機率在 {range_low:,} 至 {settlement:,} 間震盪。"
    else:
        summary = f"預測分析：隔日偏震盪，較高機率維持在 {range_low:,} 至 {range_high:,} 區間。"

    if diff <= -2 and primary["floor"]["putOi"] > primary["ceiling"]["callOi"]:
        psychology = "法人心理結構：主力部位偏空，但下方防守仍厚，較像壓低測支撐、偏向誘空結構，不宜把弱勢直接解讀成單邊失守。"
    elif diff >= 2 and primary["ceiling"]["callOi"] > primary["floor"]["putOi"]:
        psychology = "法人心理結構：主力部位偏多，但上方壓力仍重，較像拉高吸引追價、偏向誘多結構，不宜把強勢直接解讀成一路急拉。"
    elif diff <= -2:
        psychology = "法人心理結構：目前較接近順勢偏空，若近價支撐失守，容易出現追空慣性。"
    elif diff >= 2:
        psychology = "法人心理結構：目前較接近順勢偏多，若近價壓力被帶量突破，容易出現追價慣性。"
    else:
        psychology = "法人心理結構：多空訊號並未完全同向，較像區間內反覆洗盤，容易同時出現誘多與誘空。"

    return {"summary": summary, "psychology": psychology, "reasons": reasons[:5]}


def build_telegram_important_date_lines(report: dict[str, Any], limit: int = 10) -> list[str]:
    section = report.get("importantDates", {})
    rows = list(section.get("rows", []))
    rows.sort(
        key=lambda row: (
            0 if row.get("urgent") else 1,
            0 if row.get("category") == "台積電法說" else 1,
            0 if row.get("category") == "重要結算日期" else 1,
            9999 if row.get("daysUntil") is None else row["daysUntil"],
            row.get("title", ""),
        )
    )
    lines: list[str] = []
    for row in rows[:limit]:
        status = row.get("status", "")
        tw_time = row.get("taiwanDateTime", "缺資料")
        days_until = row.get("daysUntil")
        suffix = f"，距今 {days_until} 天" if days_until is not None else ""
        lines.append(f"- {row['title']}：{tw_time}（{status}）{suffix}")
    return lines


def build_telegram_text(report: dict[str, Any]) -> str:
    link = report["meta"].get("reportUrl", "")
    pdf_link = f"{PUBLIC_BASE_URL}/api/report.pdf?date={report['meta']['date']}"
    sources: list[str] = []
    for key in ["A", "B", "C", "D", "E", "F", "G"]:
        for source in report["tables"][key].get("sources", []):
            if source not in sources:
                sources.append(source)
    lines = [
        f"{report['meta']['date']} 台指籌碼完整報告",
        f"完整網頁：{link}",
        f"PDF：{pdf_link}",
        "",
        "結論",
        report["analysis"]["conclusion"],
        "",
        "資料來源",
    ]
    lines.extend(f"- {source}" for source in sources)
    return "\n".join(lines)


def build_email_text(report: dict[str, Any]) -> str:
    analysis = report["analysis"]
    link = report["meta"].get("reportUrl", "")
    lines = [
        f"日期：{report['meta']['date']}",
        f"完整網頁：{link}",
        "",
        "今日重點摘要",
    ]
    lines.extend(f"- {item}" for item in analysis["highlights"])
    lines.extend(["", "表格摘要"])
    for key in ["A", "B", "C", "D", "E", "F", "G"]:
        section = report["tables"][key]
        lines.append(f"- {section['title']}")
        lines.extend(f"  - {item}" for item in section["highlights"])
        if key == "E":
            for chart in section["charts"]:
                lines.append(f"  - {chart['label']} / {chart['series']}")
                lines.extend(f"    - {item}" for item in chart["highlights"])
    lines.extend(["", "分項分析"])
    for section in analysis["sections"]:
        lines.append(f"- {section['title']}：{section['body']}")
    lines.extend(
        [
            "",
            "策略建議",
            f"- 保守版：{analysis['strategies']['conservative']}",
            f"- 中性版：{analysis['strategies']['neutral']}",
            f"- 積極版：{analysis['strategies']['aggressive']}",
            "",
            f"一句話結論：{analysis['conclusion']}",
        ]
    )
    return "\n".join(lines)


def format_number(value: Any) -> str:
    if value is None:
        return "缺資料"
    return f"{int(value):,}"


def format_signed(value: Any) -> str:
    if value is None:
        return "缺資料"
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return "缺資料"
        return stripped
    return f"{int(value):+,}"


def pdf_escape(text: Any) -> str:
    value = str(text if text is not None else "缺資料")
    return (
        value.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\n", "<br/>")
    )


PDF_POS_COLOR = "#dc2626"
PDF_NEG_COLOR = "#16a34a"
PDF_NEUTRAL_COLOR = "#334155"
PDF_MUTED_COLOR = "#64748b"


def pdf_markup(text: Any) -> str:
    escaped = pdf_escape(text)
    escaped = re.sub(
        r"([+-]\d[\d,]*(?:\.\d+)?%?)",
        lambda m: f'<font color="{PDF_POS_COLOR if m.group(1).startswith("+") else PDF_NEG_COLOR}">{m.group(1)}</font>',
        escaped,
    )
    escaped = escaped.replace("缺資料", f'<font color="{PDF_MUTED_COLOR}">缺資料</font>')
    escaped = escaped.replace("尚未補齊", f'<font color="{PDF_MUTED_COLOR}">尚未補齊</font>')
    return escaped


def pdf_paragraph(text: Any, style: ParagraphStyle, whole_cell: bool = False) -> Paragraph:
    raw = str(text if text is not None else "缺資料").strip()
    if whole_cell:
        if raw.startswith("+"):
            return Paragraph(f'<font color="{PDF_POS_COLOR}">{pdf_escape(raw)}</font>', style)
        if raw.startswith("-"):
            return Paragraph(f'<font color="{PDF_NEG_COLOR}">{pdf_escape(raw)}</font>', style)
        if raw in {"缺資料", "尚未補齊"}:
            return Paragraph(f'<font color="{PDF_MUTED_COLOR}">{pdf_escape(raw)}</font>', style)
        return Paragraph(f'<font color="{PDF_NEUTRAL_COLOR}">{pdf_escape(raw)}</font>', style)
    return Paragraph(pdf_markup(raw), style)


def pdf_bullets(items: list[str], story: list[Any], body_style: ParagraphStyle) -> None:
    for item in items:
        story.append(Paragraph(f"• {pdf_markup(item)}", body_style))
        story.append(Spacer(1, 2 * mm))


def pdf_subsection(title: str, items: list[str], story: list[Any], subheading_style: ParagraphStyle, body_style: ParagraphStyle) -> None:
    story.append(Paragraph(pdf_escape(title), subheading_style))
    if items:
        pdf_bullets(items, story, body_style)
    else:
        story.append(Paragraph(pdf_markup("目前無資料。"), body_style))
        story.append(Spacer(1, 2 * mm))


def pdf_table(
    data: list[list[Any]],
    body_style: ParagraphStyle,
    header_style: ParagraphStyle,
    col_widths: list[float] | None = None,
) -> Table:
    styled_data: list[list[Any]] = []
    for row_index, row in enumerate(data):
        styled_row: list[Any] = []
        for col_index, cell in enumerate(row):
            if row_index == 0:
                styled_row.append(Paragraph(pdf_escape(cell), header_style))
            else:
                styled_row.append(pdf_paragraph(cell, body_style, whole_cell=(col_index > 0)))
        styled_data.append(styled_row)

    table = Table(styled_data, colWidths=col_widths, repeatRows=1)
    style_commands = [
        ("FONTNAME", (0, 0), (-1, -1), "STSong-Light"),
        ("FONTSIZE", (0, 0), (-1, -1), 8),
        ("LEADING", (0, 0), (-1, -1), 10),
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#dbeafe")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor("#0f172a")),
        ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#94a3b8")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ALIGN", (1, 1), (-1, -1), "RIGHT"),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]
    for row_index in range(1, len(data)):
        if row_index % 2 == 1:
            style_commands.append(("BACKGROUND", (0, row_index), (-1, row_index), colors.HexColor("#f8fafc")))
        else:
            style_commands.append(("BACKGROUND", (0, row_index), (-1, row_index), colors.white))
    table.setStyle(
        TableStyle(style_commands)
    )
    return table


def build_report_pdf(report: dict[str, Any]) -> bytes:
    buffer = io.BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=A4,
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=12 * mm,
        bottomMargin=12 * mm,
        title=f"{report['meta']['date']} 台指期貨/選擇權籌碼完整報告",
    )
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "PdfTitle",
        parent=styles["Title"],
        fontName="STSong-Light",
        fontSize=18,
        leading=24,
        alignment=TA_LEFT,
    )
    heading_style = ParagraphStyle(
        "PdfHeading",
        parent=styles["Heading2"],
        fontName="STSong-Light",
        fontSize=13,
        leading=18,
        spaceBefore=8,
        spaceAfter=6,
    )
    subheading_style = ParagraphStyle(
        "PdfSubHeading",
        parent=styles["Heading3"],
        fontName="STSong-Light",
        fontSize=10,
        leading=14,
        spaceBefore=6,
        spaceAfter=4,
    )
    body_style = ParagraphStyle(
        "PdfBody",
        parent=styles["BodyText"],
        fontName="STSong-Light",
        fontSize=9,
        leading=13,
        spaceAfter=3,
        textColor=colors.HexColor(PDF_NEUTRAL_COLOR),
    )
    table_header_style = ParagraphStyle(
        "PdfTableHeader",
        parent=body_style,
        fontName="STSong-Light",
        fontSize=8,
        leading=10,
        textColor=colors.HexColor("#0f172a"),
    )

    story: list[Any] = []
    story.append(Paragraph(f"{pdf_escape(report['meta']['date'])} 台指期貨 / 選擇權籌碼完整報告", title_style))
    story.append(Paragraph(f"完整網頁：{pdf_escape(report['meta'].get('reportUrl', ''))}", body_style))
    story.append(Spacer(1, 4 * mm))

    story.append(Paragraph("速覽彙總", heading_style))
    urgent_highlights = report["changeOverview"].get("urgentHighlights", [])
    pdf_subsection(
        "三個營業日內重要日期",
        urgent_highlights or ["目前三個營業日內無重要日期。"],
        story,
        subheading_style,
        body_style,
    )
    high_low_rows = report["changeOverview"].get("highLowAlignmentRows", [])
    if high_low_rows:
        story.append(Paragraph("高低點 x 前五大 / 前十大特定法人單日增減", subheading_style))
        high_low_data = [[
            "日期", "期貨高點", "高點空方單日",
            "特法賣方前五/前十", "外資期貨空方",
            "期貨低點", "低點多方單日",
            "特法買方前五/前十", "外資期貨多方",
        ]]
        for row in high_low_rows[:5]:
            high_low_data.append([
                row.get("date") or "缺資料",
                format_market_price(row.get("futuresHigh")),
                format_signed(row.get("highPointFuturesShortTotal")),
                f"{format_signed(row.get('futuresSellTop5SpecificDay'))} / {format_signed(row.get('futuresSellTop10SpecificDay'))}",
                f"{format_signed(row.get('foreignFuturesSellDay'))} / 累積 {format_signed(row.get('foreignFuturesSellCycle'))}",
                format_market_price(row.get("futuresLow")),
                format_signed(row.get("lowPointFuturesLongTotal")),
                f"{format_signed(row.get('futuresBuyTop5SpecificDay'))} / {format_signed(row.get('futuresBuyTop10SpecificDay'))}",
                f"{format_signed(row.get('foreignFuturesBuyDay'))} / 累積 {format_signed(row.get('foreignFuturesBuyCycle'))}",
            ])
        story.append(pdf_table(high_low_data, body_style, table_header_style, [18 * mm, 16 * mm, 18 * mm, 23 * mm, 22 * mm, 16 * mm, 18 * mm, 23 * mm, 22 * mm]))
        story.append(Spacer(1, 2 * mm))

    pdf_subsection("期貨差異變動速覽", report["changeOverview"].get("futuresOverviewHighlights", []), story, subheading_style, body_style)
    futures_cards = report["changeOverview"].get("items") or []
    if futures_cards:
        story.append(Paragraph("期貨分類變動明細", subheading_style))
        futures_card_data = [[
            "商品", "單日合計", "累積合計", "法人", "單日多方", "單日空方", "單日淨額", "累積多方", "累積空方", "累積淨額"
        ]]
        for item in futures_cards:
            institutions = item.get("institutions") or [{}]
            first = True
            for inst in institutions:
                futures_card_data.append([
                    item.get("product") if first else "",
                    format_signed(item.get("dayTotal")) if first else "",
                    f"{item.get('cycleStartDate') or '缺資料'} 起 {format_signed(item.get('cycleTotal'))}" if first else "",
                    inst.get("institution") or "缺資料",
                    format_signed(inst.get("dayLongChange")),
                    format_signed(inst.get("dayShortChange")),
                    format_signed(inst.get("dayNetChange")),
                    format_signed(inst.get("cycleLongChange")),
                    format_signed(inst.get("cycleShortChange")),
                    format_signed(inst.get("cycleNetChange")),
                ])
                first = False
        story.append(pdf_table(futures_card_data, body_style, table_header_style, [18 * mm, 14 * mm, 24 * mm, 14 * mm, 14 * mm, 14 * mm, 14 * mm, 14 * mm, 14 * mm, 14 * mm]))
        story.append(Spacer(1, 2 * mm))

    pdf_subsection("大額交易人前五大 / 前十大", report["changeOverview"].get("largeTraderOverviewHighlights", []), story, subheading_style, body_style)
    large_trader_cards = report["changeOverview"].get("largeTraderCards") or []
    if large_trader_cards:
        story.append(Paragraph("大額交易人卡片明細", subheading_style))
        large_trader_data = [[
            "項目", "前五大", "前十大", "累積基準日"
        ]]
        for item in large_trader_cards:
            large_trader_data.append([
                item.get("label") or "缺資料",
                f"{item.get('top5Qty') or '缺資料'} / {item.get('top5Day') or '缺資料'} / {item.get('top5Cycle') or '缺資料'}",
                f"{item.get('top10Qty') or '缺資料'} / {item.get('top10Day') or '缺資料'} / {item.get('top10Cycle') or '缺資料'}",
                item.get("cycleStartDate") or "缺資料",
            ])
        story.append(pdf_table(large_trader_data, body_style, table_header_style, [38 * mm, 44 * mm, 44 * mm, 24 * mm]))
        story.append(Spacer(1, 2 * mm))

    pdf_subsection("選擇權分契約速覽", report["changeOverview"].get("optionOverviewHighlights", []), story, subheading_style, body_style)
    option_items = report["changeOverview"].get("optionItems") or []
    if option_items:
        story.append(Paragraph("選擇權法人變動明細", subheading_style))
        option_item_data = [[
            "身份別", "未平倉淨額", "單日多方", "單日空方", "單日淨額", "累積多方", "累積空方", "累積淨額"
        ]]
        for item in option_items:
            option_item_data.append([
                item.get("institution") or "缺資料",
                format_signed(item.get("oiNetQty")),
                format_signed(item.get("dayLongChange")),
                format_signed(item.get("dayShortChange")),
                format_signed(item.get("dayNetChange")),
                format_signed(item.get("cycleLongChange")),
                format_signed(item.get("cycleShortChange")),
                format_signed(item.get("cycleNetChange")),
            ])
        story.append(pdf_table(option_item_data, body_style, table_header_style, [28 * mm, 20 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm]))
        story.append(Spacer(1, 2 * mm))

    option_specific_cards = report["changeOverview"].get("optionSpecificCards") or []
    if option_specific_cards:
        story.append(Paragraph("選擇權特定法人變動明細", subheading_style))
        option_specific_data = [[
            "項目", "買方前五大", "買方前十大", "賣方前五大", "賣方前十大", "累積基準日"
        ]]
        for item in option_specific_cards:
            option_specific_data.append([
                item.get("label") or "缺資料",
                f"{item.get('longTop5Qty') or '缺資料'} / {item.get('longTop5Day') or '缺資料'} / {item.get('longTop5Cycle') or '缺資料'}",
                f"{item.get('longTop10Qty') or '缺資料'} / {item.get('longTop10Day') or '缺資料'} / {item.get('longTop10Cycle') or '缺資料'}",
                f"{item.get('shortTop5Qty') or '缺資料'} / {item.get('shortTop5Day') or '缺資料'} / {item.get('shortTop5Cycle') or '缺資料'}",
                f"{item.get('shortTop10Qty') or '缺資料'} / {item.get('shortTop10Day') or '缺資料'} / {item.get('shortTop10Cycle') or '缺資料'}",
                item.get("cycleStartDate") or "缺資料",
            ])
        story.append(pdf_table(option_specific_data, body_style, table_header_style, [34 * mm, 32 * mm, 32 * mm, 32 * mm, 32 * mm, 20 * mm]))
        story.append(Spacer(1, 2 * mm))

    prediction = report["changeOverview"].get("prediction") or {}
    if prediction:
        story.append(Paragraph("預測分析", subheading_style))
        if prediction.get("summary"):
            story.append(Paragraph(pdf_markup(prediction["summary"]), body_style))
        if prediction.get("psychology"):
            story.append(Paragraph(pdf_markup(prediction["psychology"]), body_style))
        if prediction.get("reasons"):
            pdf_bullets(prediction["reasons"], story, body_style)

    important_dates = report.get("importantDates") or {}
    important_rows = important_dates.get("rows") or []
    if important_rows:
        story.append(Paragraph("重要日期提醒", heading_style))
        story.append(Paragraph(f"日期：{pdf_escape(important_dates.get('date', report['meta']['date']))}　單位：日期、時間", body_style))
        important_data = [["分類", "項目", "來源", "台灣日期時間", "狀態", "說明"]]
        for row in important_rows:
            important_data.append([
                row.get("category") or "缺資料",
                row.get("title") or "缺資料",
                row.get("sourceTitle") or "缺資料",
                row.get("taiwanDateTime") or "缺資料",
                ("三天內 / " if row.get("urgent") else "") + str(row.get("status") or "缺資料"),
                row.get("note") or "缺資料",
            ])
        story.append(pdf_table(important_data, body_style, table_header_style, [18 * mm, 34 * mm, 18 * mm, 28 * mm, 20 * mm, 52 * mm]))
        story.append(Spacer(1, 2 * mm))
        story.append(Paragraph("表格解讀", subheading_style))
        story.append(Paragraph(pdf_markup(important_dates.get("interpretation", "缺資料")), body_style))
        story.append(Paragraph("重點摘要", subheading_style))
        pdf_bullets(important_dates.get("highlights", []), story, body_style)
        story.append(Paragraph("資料來源", subheading_style))
        for source in important_dates.get("sources", []):
            story.append(Paragraph(pdf_markup(source), body_style))
        story.append(Spacer(1, 4 * mm))

    for key in ["A", "B", "C", "D", "E", "F", "G"]:
        section = report["tables"][key]
        story.append(Paragraph(pdf_escape(section["title"]), heading_style))
        story.append(Paragraph(f"日期：{pdf_escape(section['date'])}　單位：{pdf_escape(section['unit'])}", body_style))

        if key == "A":
            data = [["法人", "期貨交易淨額", "期貨未平倉淨額", "選擇權交易淨額", "選擇權未平倉淨額", "合計未平倉淨額"]]
            for row in section["rows"]:
                data.append([
                    row["institution"], format_signed(row["futuresTradeNetQty"]), format_signed(row["futuresOiNetQty"]),
                    format_signed(row["optionsTradeNetQty"]), format_signed(row["optionsOiNetQty"]), format_signed(row["combinedOiNetQty"])
                ])
            story.append(pdf_table(data, body_style, table_header_style, [28 * mm, 25 * mm, 25 * mm, 25 * mm, 25 * mm, 28 * mm]))
        elif key == "B":
            data = [["商品", "身份別", "交易淨額", "未平倉淨額", "前一日淨額", "單日變動", "基準淨額", "累積變動"]]
            for row in section["rows"]:
                data.append([
                    row["product"], row["institution"], format_signed(row["tradeNetQty"]), format_signed(row["oiNetQty"]),
                    format_signed(row["previousOiNetQty"]), format_signed(row["dayChangeOiNetQty"]),
                    format_signed(row["cycleStartOiNetQty"]), format_signed(row["cycleChangeOiNetQty"]),
                ])
            story.append(pdf_table(data, body_style, table_header_style, [24 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm, 18 * mm]))
        elif key == "C":
            data = [["契約", "月份", "買前五特法", "買前十特法", "賣前五特法", "賣前十特法", "全市場OI"]]
            for row in section["rows"]:
                data.append([
                    row["contractLabel"], row["expiry"], format_number(row["longTop5SpecificQty"]), format_number(row["longTop10SpecificQty"]),
                    format_number(row["shortTop5SpecificQty"]), format_number(row["shortTop10SpecificQty"]), format_number(row["marketOi"])
                ])
            story.append(pdf_table(data, body_style, table_header_style, [18 * mm, 18 * mm, 24 * mm, 24 * mm, 24 * mm, 24 * mm, 20 * mm]))
        elif key == "D":
            data = [["身份別", "交易淨額", "未平倉淨額"]]
            for row in section["rows"]:
                data.append([row["institution"], format_signed(row["tradeNetQty"]), format_signed(row["oiNetQty"])])
            story.append(pdf_table(data, body_style, table_header_style, [30 * mm, 30 * mm, 30 * mm]))
        elif key == "E":
            data = [["圖表", "序列", "ATM", "主壓", "主撐", "近防線", "價內五檔判讀"]]
            for chart in section["charts"]:
                data.append([
                    chart["label"], chart["series"], format_number(chart["atmStrike"]),
                    f"{format_number(chart['ceiling']['strike'])} / {format_number(chart['ceiling']['callOi'])}",
                    f"{format_number(chart['floor']['strike'])} / {format_number(chart['floor']['putOi'])}",
                    f"{format_number(chart['defense']['strike'])} / {format_number(chart['defense']['putOi'])}",
                    chart["highlights"][-1] if chart["highlights"] else "缺資料",
                ])
            story.append(pdf_table(data, body_style, table_header_style, [20 * mm, 20 * mm, 15 * mm, 25 * mm, 25 * mm, 25 * mm, 45 * mm]))
        elif key == "F":
            data = [["日期", "當日未平倉量", "前一日", "前一日未平倉量", "整體增減"]]
            overall = section["overall"]
            data.append([
                overall.get("date") or "缺資料", format_number(overall.get("currentOi")), overall.get("previousDate") or "缺資料",
                format_number(overall.get("previousOi")), format_signed(overall.get("change"))
            ])
            story.append(pdf_table(data, body_style, table_header_style, [25 * mm, 30 * mm, 25 * mm, 30 * mm, 20 * mm]))
            detail = [["履約價", "Call OI", "Call 增減", "Put OI", "Put 增減"]]
            for row in section["rows"]:
                detail.append([format_number(row["strike"]), format_number(row["callOi"]), format_signed(row["callChange"]), format_number(row["putOi"]), format_signed(row["putChange"])])
            story.append(Spacer(1, 2 * mm))
            story.append(pdf_table(detail, body_style, table_header_style, [20 * mm, 20 * mm, 20 * mm, 20 * mm, 20 * mm]))
        elif key == "G":
            data = [["日期", "賣權成交量", "買權成交量", "成交量比率", "賣權未平倉量", "買權未平倉量", "未平倉量比率"]]
            for row in section["rows"]:
                data.append([
                    row["date"], format_number(row["putVolume"]), format_number(row["callVolume"]), f"{row['volumeRatio']:.2f}%",
                    format_number(row["putOi"]), format_number(row["callOi"]), f"{row['oiRatio']:.2f}%"
                ])
            story.append(pdf_table(data, body_style, table_header_style, [22 * mm, 23 * mm, 23 * mm, 20 * mm, 23 * mm, 23 * mm, 20 * mm]))

        story.append(Spacer(1, 2 * mm))
        story.append(Paragraph("表格解讀", subheading_style))
        story.append(Paragraph(pdf_markup(section["interpretation"]), body_style))
        story.append(Paragraph("重點摘要", subheading_style))
        pdf_bullets(section.get("highlights", []), story, body_style)
        story.append(Paragraph("資料來源", subheading_style))
        for source in section.get("sources", []):
            story.append(Paragraph(pdf_markup(source), body_style))
        story.append(Spacer(1, 4 * mm))

    story.append(Paragraph("H. 綜合分析", heading_style))
    story.append(Paragraph("今日重點摘要", subheading_style))
    pdf_bullets(report["analysis"]["highlights"], story, body_style)
    for section in report["analysis"]["sections"]:
        story.append(Paragraph(pdf_escape(section["title"]), subheading_style))
        story.append(Paragraph(pdf_markup(section["body"]), body_style))
    story.append(Paragraph("策略建議", subheading_style))
    story.append(Paragraph(pdf_markup(f"保守版：{report['analysis']['strategies']['conservative']}"), body_style))
    story.append(Paragraph(pdf_markup(f"中性版：{report['analysis']['strategies']['neutral']}"), body_style))
    story.append(Paragraph(pdf_markup(f"積極版：{report['analysis']['strategies']['aggressive']}"), body_style))
    story.append(Paragraph(pdf_markup(f"一句話結論：{report['analysis']['conclusion']}"), body_style))

    story.append(Paragraph("I. Telegram 精簡版", heading_style))
    story.append(Paragraph(pdf_markup(report["telegram"]), body_style))
    story.append(Paragraph("J. Email 完整版", heading_style))
    story.append(Paragraph(pdf_markup(report["email"]), body_style))

    doc.build(story)
    return buffer.getvalue()


@isolated_report_fetches
def build_report(
    report_date: str | None = None,
    report_url: str | None = None,
    *,
    fast_build: bool = False,
) -> dict[str, Any]:
    report_date = report_date or latest_business_day()
    futures_contracts = fetch_futures_rows_for_date(report_date)
    option_contracts = fetch_option_rows_for_date(report_date)
    tx_reference = fetch_tx_reference_for_date(report_date)
    if not futures_contracts or not option_contracts or not tx_reference:
        raise ValueError("期交所核心表格尚未完整")
    effective_date = report_date
    total_summary = build_total_summary(futures_contracts, option_contracts)

    # Keep table history short for main tables, but fetch longer history for the high/low summary block.
    tx_settlement_history = build_tx_settlement_history(effective_date, count=3)
    high_low_history_count = 5
    high_low_large_trader_fut_history_rows = build_large_trader_fut_history_rows(
        effective_date,
        tx_reference["contract"],
        count=high_low_history_count,
    )
    high_low_large_trader_opt_history_rows = build_large_trader_opt_history_rows(
        effective_date,
        tx_reference["contract"],
        count=high_low_history_count,
    )
    high_low_institution_option_history_rows = build_institution_option_history_rows(
        effective_date,
        count=high_low_history_count,
    )
    high_low_foreign_futures_history_rows = build_foreign_futures_history_rows(
        effective_date,
        count=high_low_history_count,
    )

    def recent_history_dates(rows: list[dict[str, Any]], count: int) -> list[dict[str, Any]]:
        dates: list[str] = []
        for row in rows:
            date_text = str(row.get("date") or "")
            if date_text and date_text not in dates:
                dates.append(date_text)
            if len(dates) == count:
                break
        allowed = set(dates)
        return [row for row in rows if row.get("date") in allowed]

    large_trader_fut_history_rows = recent_history_dates(high_low_large_trader_fut_history_rows, 4)
    large_trader_opt_history_rows = recent_history_dates(high_low_large_trader_opt_history_rows, 4)
    institution_option_history_rows = recent_history_dates(high_low_institution_option_history_rows, 4)
    foreign_futures_history_rows = recent_history_dates(high_low_foreign_futures_history_rows, 4)

    large_trader_rows = fetch_large_trader_for_date(effective_date, tx_reference["contract"])
    if not large_trader_rows:
        raise ValueError("找不到大額交易人資料")
    large_trader = next((row for row in large_trader_rows if row["contractType"] == "monthly"), large_trader_rows[0])
    large_trader_option_rows = fetch_large_trader_option_for_date(effective_date, tx_reference["contract"]) or []
    base_date = effective_date
    futures_history = fetch_futures_history_rows(base_date, 5)
    option_history = fetch_option_history_rows(base_date, 5)
    monthly_cycle_start_date, cycle_start_rows, option_cycle_start_rows = monthly_baseline_rows(
        base_date, tx_reference["contract"], futures_contracts, option_contracts,
    )
    weekly_cycle_start_date = cycle_start_thursday(base_date)
    large_previous_date, large_previous_rows = fetch_previous_large_trader_business_day(base_date, tx_reference["contract"])
    large_option_previous_date, large_option_previous_rows = fetch_previous_large_trader_option_business_day(base_date, tx_reference["contract"])
    previous_by_type = {row["contractType"]: row for row in (large_previous_rows or [])}
    option_prev_map = {
        (row["contractType"], row["optionSide"]): row
        for row in (large_option_previous_rows or [])
    }

    current_monthly_large = next((row for row in large_trader_rows if row["contractType"] == "monthly"), None)
    if current_monthly_large:
        current_fut_entry = large_trader_fut_history_entry(
            base_date,
            current_monthly_large,
            previous_by_type.get("monthly"),
        )
        large_trader_fut_history_rows = merge_history_entry(
            large_trader_fut_history_rows,
            current_fut_entry,
            match_keys=("date", "contractLabel"),
        )
        high_low_large_trader_fut_history_rows = merge_history_entry(
            high_low_large_trader_fut_history_rows,
            current_fut_entry,
            match_keys=("date", "contractLabel"),
        )

    for row in large_trader_option_rows:
        if row.get("contractType") != "monthly":
            continue
        current_opt_entry = large_trader_opt_history_entry(
            base_date,
            row,
            option_prev_map.get((row.get("contractType"), row.get("optionSide"))),
        )
        large_trader_opt_history_rows = merge_history_entry(
            large_trader_opt_history_rows,
            current_opt_entry,
            match_keys=("date", "contractType", "optionSide"),
        )
        high_low_large_trader_opt_history_rows = merge_history_entry(
            high_low_large_trader_opt_history_rows,
            current_opt_entry,
            match_keys=("date", "contractType", "optionSide"),
        )

    large_cycle_rows = {
        "weekly": large_trader_rows if weekly_cycle_start_date == base_date else fetch_large_trader_for_date(weekly_cycle_start_date, tx_reference["contract"]),
        "monthly": large_trader_rows if monthly_cycle_start_date == base_date else fetch_large_trader_for_date(monthly_cycle_start_date, tx_reference["contract"]),
    }
    large_option_cycle_rows = {
        "weekly": large_trader_option_rows if weekly_cycle_start_date == base_date else (fetch_large_trader_option_for_date(weekly_cycle_start_date, tx_reference["contract"]) or []),
        "monthly": large_trader_option_rows if monthly_cycle_start_date == base_date else (fetch_large_trader_option_for_date(monthly_cycle_start_date, tx_reference["contract"]) or []),
    }
    futures_contracts = enrich_futures_with_history(futures_contracts, futures_history, cycle_start_rows, monthly_cycle_start_date)
    option_contracts = enrich_option_with_history(option_contracts, option_history, option_cycle_start_rows, monthly_cycle_start_date)
    futures_category_analysis = build_futures_category_analysis(futures_contracts)
    futures_delta_overview = build_futures_delta_overview(futures_contracts)
    option_delta_overview = build_option_delta_overview(option_contracts)
    important_dates = load_previous_important_dates(base_date) if fast_build else None
    if important_dates is None:
        important_dates = build_important_dates(base_date)
    recent_futures_spot_ranges = build_recent_futures_spot_range_rows(base_date, count=5)
    previous_high_low_summary_rows = load_previous_high_low_summary_rows(base_date, limit=30)
    recent_futures_spot_ranges_30 = merge_high_low_summary_rows(
        recent_futures_spot_ranges,
        previous_high_low_summary_rows,
        limit=30,
    )
    range_fut_history_rows = build_range_large_trader_fut_history_rows(recent_futures_spot_ranges)
    if range_fut_history_rows:
        high_low_large_trader_fut_history_rows = merge_history_entries(
            high_low_large_trader_fut_history_rows,
            range_fut_history_rows,
            match_keys=("date", "contractLabel"),
        )
    range_opt_history_rows = build_range_large_trader_opt_history_rows(recent_futures_spot_ranges)
    if range_opt_history_rows:
        high_low_large_trader_opt_history_rows = merge_history_entries(
            high_low_large_trader_opt_history_rows,
            range_opt_history_rows,
            match_keys=("date", "contractType", "optionSide"),
        )
    high_low_alignment_rows = build_high_low_specific_alignment_rows(
        recent_futures_spot_ranges,
        high_low_large_trader_fut_history_rows,
        high_low_large_trader_opt_history_rows,
        high_low_foreign_futures_history_rows,
        high_low_institution_option_history_rows,
    )
    high_low_alignment_summary_rows = merge_high_low_summary_rows(
        high_low_alignment_rows,
        previous_high_low_summary_rows,
        limit=30,
    )

    long_top10_add_qty = large_trader["longTop10Qty"] - large_trader["longTop5Qty"]
    short_top10_add_qty = large_trader["shortTop10Qty"] - large_trader["shortTop5Qty"]
    long_top10_add_pct = large_trader["longTop10Pct"] - large_trader["longTop5Pct"]
    short_top10_add_pct = large_trader["shortTop10Pct"] - large_trader["shortTop5Pct"]
    long_specific_share_5 = (
        large_trader["longTop5SpecificQty"] / large_trader["longTop5Qty"] * 100
        if large_trader["longTop5SpecificQty"] is not None and large_trader["longTop5Qty"]
        else None
    )
    long_specific_share_10 = (
        large_trader["longTop10SpecificQty"] / large_trader["longTop10Qty"] * 100
        if large_trader["longTop10SpecificQty"] is not None and large_trader["longTop10Qty"]
        else None
    )
    short_specific_share_5 = (
        large_trader["shortTop5SpecificQty"] / large_trader["shortTop5Qty"] * 100
        if large_trader["shortTop5SpecificQty"] is not None and large_trader["shortTop5Qty"]
        else None
    )
    short_specific_share_10 = (
        large_trader["shortTop10SpecificQty"] / large_trader["shortTop10Qty"] * 100
        if large_trader["shortTop10SpecificQty"] is not None and large_trader["shortTop10Qty"]
        else None
    )

    report = {
        "meta": {
            "date": base_date,
            "generatedAt": datetime.now().isoformat(timespec="seconds"),
            "buildMode": "fast" if fast_build else "full",
            "reportUrl": report_url or PUBLIC_BASE_URL,
            "txSettlementHistory": tx_settlement_history,
        },
        "importantDates": important_dates,
        "changeOverview": {
            **futures_delta_overview,
            "urgentHighlights": important_dates["urgentHighlights"],
            "recentRangeHighlights": [
                (
                    f"{row['date']}：台指期近月 {row['contract']}，"
                    f"期貨 高 {format_market_price(row['futuresHigh'])} / 低 {format_market_price(row['futuresLow'])}；"
                    f"現貨 高 {format_market_price(row['spotHigh'])} / 低 {format_market_price(row['spotLow'])}。"
                )
                for row in recent_futures_spot_ranges
            ],
            "recentRangeRows": recent_futures_spot_ranges,
            "highLowAlignmentHighlights": build_high_low_alignment_highlights(high_low_alignment_rows),
            "highLowAlignmentRows": high_low_alignment_rows,
            "highLowAlignmentSummaryRangeRows": recent_futures_spot_ranges_30,
            "highLowAlignmentSummaryRows": high_low_alignment_summary_rows,
            "foreignFuturesHistoryRows": high_low_foreign_futures_history_rows,
            "optionHighlights": option_delta_overview["highlights"],
            "optionItems": option_delta_overview["items"],
            "optionCycleStartDate": option_delta_overview["cycleStartDate"],
        },
        "tables": {
            "A": {
                "title": "A. 三大法人總表詳細版",
                "date": base_date,
                "unit": "口",
                "rows": total_summary,
                "interpretation": (
                    "本表為整理後資料，將 B 表的台指期貨分契約與 D 表的台指選擇權分契約，"
                    "依法人別彙總為同一張總表，用來先看法人整體未平倉方向。"
                ),
                "highlights": [
                    "本表屬於摘要整理，非單一官方原始表；數字均來自 B、D 兩張官方表加總。",
                    "若某法人在某來源缺資料，會直接標示缺資料，不自行補值。",
                ],
                "sources": [
                    f"{TAIFEX}/cht/3/futContractsDateExcel",
                    f"{TAIFEX}/cht/3/optContractsDateExcel",
                ],
            },
            "B": {
                "title": "B. 三大法人期貨分契約詳細版",
                "date": base_date,
                "unit": "口、千元",
                "cycleBasis": {
                    "monthly": monthly_cycle_start_date,
                },
                "rows": futures_contracts,
                "categoryAnalysis": futures_category_analysis,
                "interpretation": "本表直接整理近月期貨分契約的法人多空與未平倉淨額，並補上與前一營業日及前五個營業日相比的未平倉淨額變動，用來看部位是否持續擴張或收斂。",
                "highlights": [
                    "本表保留臺股期貨、電子期貨、金融期貨、小型臺指期貨、微型臺指期貨。",
                    "單日變動為當日未平倉淨額減前一營業日未平倉淨額；五日累積變動為當日未平倉淨額減前五個營業日前未平倉淨額。"
                ],
                "sources": [f"{TAIFEX}/cht/3/futContractsDateExcel"],
            },
            "C": {
                "title": "C. 大額交易人未沖銷詳細版",
                "date": base_date,
                "unit": "口、%",
                "cycleBasis": {
                    "weekly": weekly_cycle_start_date,
                    "monthly": monthly_cycle_start_date,
                },
                "rows": large_trader_rows,
                "historyRows": large_trader_fut_history_rows,
                "interpretation": "本表用來看近月台股期貨大額交易人集中度，並將前五大與前十大之中特定法人合計一併拆開，觀察集中度是否由特定法人主導。",
                "highlights": [
                    "本表拆分為週契約與月契約兩列，不使用『所有契約』欄位，以避免和近月行情口徑混淆。",
                    "若欄位顯示括號內數字，代表前五大或前十大之中的特定法人合計部位。",
                    "本表改以官方下載 CSV 為準，不再依賴查詢頁 HTML，以避免歷史日期回傳口徑混淆。",
                ],
                "sources": [f"{TAIFEX}/cht/3/dlLargeTraderFutDown"],
            },
            "D": {
                "title": "D. 三大法人選擇權分契約詳細版",
                "date": base_date,
                "unit": "口、千元",
                "cycleBasis": {
                    "weekly": weekly_cycle_start_date,
                    "monthly": monthly_cycle_start_date,
                },
                "monthlyContract": tx_reference["contract"],
                "rows": option_contracts,
                "institutionHistoryRows": institution_option_history_rows,
                # Reuse the five prior TXO sessions already fetched. Keep today's
                # source in D.rows so an evening correction is immediately visible.
                "optionWeekHistory": {
                    item["date"]: [{k: row[k] for k in ("institution", "optionSide", "oiLongQty", "oiShortQty",
                                                       "oiNetQty", "oiQtyMissing") if k in row}
                                   for row in item["rows"]] for item in option_history
                },
                "largeTraderOptionHistoryRows": large_trader_opt_history_rows,
                "specificRows": [],
                "specificPreviousDate": large_option_previous_date,
                "interpretation": "本表直接整理臺指選擇權法人分契約資料，除交易淨額與未平倉淨額外，也補上與前一營業日及結算後基準日相比的未平倉變動，用來看法人選擇權部位是否持續加碼或回補。",
                "highlights": [
                    "此表為『區分各選擇權契約』，不是買權/賣權分計表。",
                    f"單日變動為當日未平倉淨額減前一營業日；結算後累積變動為當日未平倉淨額減 {monthly_cycle_start_date} 基準值。",
                    "下方另補『特定法人』版本，直接用買方 / 賣方與前五大 / 前十大並列，方便對照大額交易人選擇權頁面。",
                    *option_delta_overview["highlights"],
                ],
                "sources": [f"{TAIFEX}/cht/3/callsAndPutsDate"],
            },
        },
    }

    top_total_long = max(total_summary, key=lambda row: row["combinedOiNetQty"])
    top_total_short = min(total_summary, key=lambda row: row["combinedOiNetQty"])
    tx_rows = [row for row in futures_contracts if row["product"] == "臺股期貨"]
    te_rows = [row for row in futures_contracts if row["product"] == "電子期貨"]
    tf_rows = [row for row in futures_contracts if row["product"] == "金融期貨"]
    strongest_tx_long = max(tx_rows, key=lambda row: row["oiNetQty"])
    strongest_tx_short = min(tx_rows, key=lambda row: row["oiNetQty"])
    tx_foreign = next(row for row in tx_rows if row["institution"] == "外資")
    te_foreign = next((row for row in te_rows if row["institution"] == "外資"), None)
    tf_foreign = next((row for row in tf_rows if row["institution"] == "外資"), None)
    option_long = max(option_contracts, key=lambda row: row["oiNetQty"])
    option_short = min(option_contracts, key=lambda row: row["oiNetQty"])
    option_agg_contracts = aggregate_option_rows_by_institution(option_contracts)
    total_long_label = "淨多最高" if top_total_long["combinedOiNetQty"] > 0 else "相對最不偏空"
    option_long_label = "未平倉淨多最高" if option_long["oiNetQty"] > 0 else "未平倉相對最不偏空"

    report["tables"]["A"]["highlights"] = [
        f"外資合計未平倉淨額 {format_signed(next(row['combinedOiNetQty'] for row in total_summary if row['institution'] == '外資'))} 口；其中期貨 {format_signed(next(row['futuresOiNetQty'] for row in total_summary if row['institution'] == '外資'))}、選擇權 {format_signed(next(row['optionsOiNetQty'] for row in total_summary if row['institution'] == '外資'))}。",
        f"三大法人中{total_long_label}為 {top_total_long['institution']} {format_signed(top_total_long['combinedOiNetQty'])} 口；淨空最高為 {top_total_short['institution']} {format_signed(top_total_short['combinedOiNetQty'])} 口。",
        f"自營商合計未平倉淨額 {format_signed(next(row['combinedOiNetQty'] for row in total_summary if row['institution'] == '自營商'))} 口，投信為 {format_signed(next(row['combinedOiNetQty'] for row in total_summary if row['institution'] == '投信'))} 口。",
    ]
    report["tables"]["B"]["highlights"] = [
        f"B 表未平倉淨額比較基準：前一營業日為 {tx_foreign['previousDate'] or '缺資料'}，結算後累積基準日為 {tx_foreign['cycleStartDate'] or '缺資料'}。",
        f"臺股期貨未平倉淨多最高為 {strongest_tx_long['institution']} {format_signed(strongest_tx_long['oiNetQty'])} 口；未平倉淨空最高為 {strongest_tx_short['institution']} {format_signed(strongest_tx_short['oiNetQty'])} 口。",
        f"外資在臺股期貨未平倉淨額 {format_signed(tx_foreign['oiNetQty'])} 口，較前一日 {format_signed(tx_foreign['dayChangeOiNetQty'])} 口，自 {tx_foreign['cycleStartDate']} 起累積 {format_signed(tx_foreign['cycleChangeOiNetQty'])} 口。",
        f"外資在電子期貨未平倉淨額 {format_signed(te_foreign['oiNetQty']) if te_foreign else '缺資料'}，單日變動 {format_signed(te_foreign['dayChangeOiNetQty']) if te_foreign else '缺資料'}；金融期貨未平倉淨額 {format_signed(tf_foreign['oiNetQty']) if tf_foreign else '缺資料'}，單日變動 {format_signed(tf_foreign['dayChangeOiNetQty']) if tf_foreign else '缺資料'}。",
        f"外資在小型臺指期貨未平倉淨額 {format_signed(next(row['oiNetQty'] for row in futures_contracts if row['product'] == '小型臺指期貨' and row['institution'] == '外資'))} 口，微型臺指期貨 {format_signed(next(row['oiNetQty'] for row in futures_contracts if row['product'] == '微型臺指期貨' and row['institution'] == '外資'))} 口。",
    ]
    report["tables"]["C"]["highlights"] = [
        f"前五大買方 {format_number(large_trader['longTop5Qty'])} 口、占比 {large_trader['longTop5Pct']:.1f}%；其中特定法人 {specific_value_text(large_trader['longTop5SpecificQty'])} 口、占比 {specific_pct_text(large_trader['longTop5SpecificPct'])}。",
        f"前十大買方 {format_number(large_trader['longTop10Qty'])} 口、占比 {large_trader['longTop10Pct']:.1f}%；較前五大再增加 {format_number(long_top10_add_qty)} 口、占比增加 {long_top10_add_pct:+.1f} 個百分點；其中特定法人 {specific_value_text(large_trader['longTop10SpecificQty'])} 口。",
        f"前五大賣方 {format_number(large_trader['shortTop5Qty'])} 口、占比 {large_trader['shortTop5Pct']:.1f}%；前十大賣方 {format_number(large_trader['shortTop10Qty'])} 口、占比 {large_trader['shortTop10Pct']:.1f}%，較前五大再增加 {format_number(short_top10_add_qty)} 口、占比增加 {short_top10_add_pct:+.1f} 個百分點。",
        f"特定法人滲透率比對：買方前五大 {specific_pct_text(long_specific_share_5)}、前十大 {specific_pct_text(long_specific_share_10)}；賣方前五大 {specific_pct_text(short_specific_share_5)}、前十大 {specific_pct_text(short_specific_share_10)}。",
        f"全市場未沖銷部位數為 {format_number(large_trader['marketOi'])} 口，前五大買賣方占比差距 {large_trader['longTop5Pct'] - large_trader['shortTop5Pct']:+.1f} 個百分點，前十大差距 {large_trader['longTop10Pct'] - large_trader['shortTop10Pct']:+.1f} 個百分點。",
    ]
    report["tables"]["D"]["highlights"] = [
        f"臺指選擇權{option_long['optionLabel']}未平倉淨多最高為 {option_long['institution']} {format_signed(option_long['oiNetQty'])} 口；{option_short['optionLabel']}未平倉淨空最高為 {option_short['institution']} {format_signed(option_short['oiNetQty'])} 口。",
        f"外資臺指選擇權合計交易淨額 {format_signed(next(row['tradeNetQty'] for row in option_agg_contracts if row['institution'] == '外資'))} 口，合計未平倉淨額 {format_signed(next(row['oiNetQty'] for row in option_agg_contracts if row['institution'] == '外資'))} 口。",
        f"自營商臺指選擇權合計未平倉淨額 {format_signed(next(row['oiNetQty'] for row in option_agg_contracts if row['institution'] == '自營商'))} 口；投信合計未平倉淨額 {format_signed(next(row['oiNetQty'] for row in option_agg_contracts if row['institution'] == '投信'))} 口。",
    ]
    cycle_by_type = {
        "weekly": {row["contractType"]: row for row in (large_cycle_rows.get("weekly") or [])}.get("weekly"),
        "monthly": {row["contractType"]: row for row in (large_cycle_rows.get("monthly") or [])}.get("monthly"),
    }
    large_highlights = [
        f"前五大買方 {format_number(large_trader['longTop5Qty'])} 口、占比 {large_trader['longTop5Pct']:.1f}%；其中特定法人 {specific_value_text(large_trader['longTop5SpecificQty'])} 口、占比 {specific_pct_text(large_trader['longTop5SpecificPct'])}。",
        f"前十大買方 {format_number(large_trader['longTop10Qty'])} 口、占比 {large_trader['longTop10Pct']:.1f}%；較前五大再增加 {format_number(long_top10_add_qty)} 口、占比增加 {long_top10_add_pct:+.1f} 個百分點；其中特定法人 {specific_value_text(large_trader['longTop10SpecificQty'])} 口。",
        f"前五大賣方 {format_number(large_trader['shortTop5Qty'])} 口、占比 {large_trader['shortTop5Pct']:.1f}%；前十大賣方 {format_number(large_trader['shortTop10Qty'])} 口、占比 {large_trader['shortTop10Pct']:.1f}%，較前五大再增加 {format_number(short_top10_add_qty)} 口、占比增加 {short_top10_add_pct:+.1f} 個百分點。",
        f"特定法人滲透率比對：買方前五大 {specific_pct_text(long_specific_share_5)}、前十大 {specific_pct_text(long_specific_share_10)}；賣方前五大 {specific_pct_text(short_specific_share_5)}、前十大 {specific_pct_text(short_specific_share_10)}。",
        f"全市場未沖銷部位數為 {format_number(large_trader['marketOi'])} 口，前五大買賣方占比差距 {large_trader['longTop5Pct'] - large_trader['shortTop5Pct']:+.1f} 個百分點，前十大差距 {large_trader['longTop10Pct'] - large_trader['shortTop10Pct']:+.1f} 個百分點。",
    ]
    report["changeOverview"]["largeTraderSummary"] = []
    report["changeOverview"]["largeTraderCards"] = []
    report["changeOverview"]["optionSpecificHighlights"] = []
    report["changeOverview"]["optionSpecificCards"] = []
    option_specific_entries: list[dict[str, Any]] = []
    detailed_option_specific_rows: list[dict[str, Any]] = []
    for row in large_trader_rows:
        prev = previous_by_type.get(row["contractType"])
        cycle = cycle_by_type.get(row["contractType"])
        long5_day = None if not prev or prev["longTop5SpecificQty"] is None else row["longTop5SpecificQty"] - prev["longTop5SpecificQty"]
        long10_day = None if not prev or prev["longTop10SpecificQty"] is None else row["longTop10SpecificQty"] - prev["longTop10SpecificQty"]
        short5_day = None if not prev or prev["shortTop5SpecificQty"] is None else row["shortTop5SpecificQty"] - prev["shortTop5SpecificQty"]
        short10_day = None if not prev or prev["shortTop10SpecificQty"] is None else row["shortTop10SpecificQty"] - prev["shortTop10SpecificQty"]
        long5_cycle = None if not cycle or cycle["longTop5SpecificQty"] is None else row["longTop5SpecificQty"] - cycle["longTop5SpecificQty"]
        long10_cycle = None if not cycle or cycle["longTop10SpecificQty"] is None else row["longTop10SpecificQty"] - cycle["longTop10SpecificQty"]
        short5_cycle = None if not cycle or cycle["shortTop5SpecificQty"] is None else row["shortTop5SpecificQty"] - cycle["shortTop5SpecificQty"]
        short10_cycle = None if not cycle or cycle["shortTop10SpecificQty"] is None else row["shortTop10SpecificQty"] - cycle["shortTop10SpecificQty"]
        cycle_label_date = weekly_cycle_start_date if row["contractType"] == "weekly" else monthly_cycle_start_date
        report["changeOverview"]["largeTraderSummary"].append(
            f"{row['contractLabel']}特定法人買方："
            + format_buy_sell_delta_summary(
                "前五大 / 前十大",
                row["longTop5SpecificQty"],
                long5_day,
                long5_cycle,
                row["longTop10SpecificQty"],
                long10_day,
                long10_cycle,
                cycle_label_date,
            ).replace("前五大 / 前十大：", "")
        )
        report["changeOverview"]["largeTraderSummary"].append(
            f"{row['contractLabel']}特定法人賣方："
            + format_buy_sell_delta_summary(
                "前五大 / 前十大",
                row["shortTop5SpecificQty"],
                short5_day,
                short5_cycle,
                row["shortTop10SpecificQty"],
                short10_day,
                short10_cycle,
                cycle_label_date,
            ).replace("前五大 / 前十大：", "")
        )
        report["changeOverview"]["largeTraderCards"].append(
            {
                "label": f"{row['contractLabel']}買方特定法人",
                "top5Qty": specific_value_text(row["longTop5SpecificQty"]),
                "top5Day": format_signed(long5_day),
                "top5Cycle": format_signed(long5_cycle),
                "top10Qty": specific_value_text(row["longTop10SpecificQty"]),
                "top10Day": format_signed(long10_day),
                "top10Cycle": format_signed(long10_cycle),
                "cycleStartDate": cycle_label_date,
                "sideKind": "buy",
            }
        )
        report["changeOverview"]["largeTraderCards"].append(
            {
                "label": f"{row['contractLabel']}賣方特定法人",
                "top5Qty": specific_value_text(row["shortTop5SpecificQty"]),
                "top5Day": format_signed(short5_day),
                "top5Cycle": format_signed(short5_cycle),
                "top10Qty": specific_value_text(row["shortTop10SpecificQty"]),
                "top10Day": format_signed(short10_day),
                "top10Cycle": format_signed(short10_cycle),
                "cycleStartDate": cycle_label_date,
                "sideKind": "sell",
            }
        )
        large_highlights.append(
            f"{row['contractLabel']}特定法人買方：前五大單日 {format_signed(long5_day)}、前十大單日 {format_signed(long10_day)}；"
            f"自 {cycle_label_date} 起累積前五大 {format_signed(long5_cycle)}、前十大 {format_signed(long10_cycle)}。"
        )
        large_highlights.append(
            f"{row['contractLabel']}特定法人賣方：前五大單日 {format_signed(short5_day)}、前十大單日 {format_signed(short10_day)}；"
            f"自 {cycle_label_date} 起累積前五大 {format_signed(short5_cycle)}、前十大 {format_signed(short10_cycle)}。"
        )

    option_cycle_map = large_option_cycle_map(large_option_cycle_rows)
    for row in large_trader_option_rows:
        prev = option_prev_map.get((row["contractType"], row["optionSide"]))
        cycle = option_cycle_map.get((row["contractType"], row["optionSide"]))
        cycle_label_date = weekly_cycle_start_date if row["contractType"] == "weekly" else monthly_cycle_start_date
        long5_day = None if not prev or prev["longTop5SpecificQty"] is None else row["longTop5SpecificQty"] - prev["longTop5SpecificQty"]
        long10_day = None if not prev or prev["longTop10SpecificQty"] is None else row["longTop10SpecificQty"] - prev["longTop10SpecificQty"]
        short5_day = None if not prev or prev["shortTop5SpecificQty"] is None else row["shortTop5SpecificQty"] - prev["shortTop5SpecificQty"]
        short10_day = None if not prev or prev["shortTop10SpecificQty"] is None else row["shortTop10SpecificQty"] - prev["shortTop10SpecificQty"]
        long5_cycle = None if not cycle or cycle["longTop5SpecificQty"] is None else row["longTop5SpecificQty"] - cycle["longTop5SpecificQty"]
        long10_cycle = None if not cycle or cycle["longTop10SpecificQty"] is None else row["longTop10SpecificQty"] - cycle["longTop10SpecificQty"]
        short5_cycle = None if not cycle or cycle["shortTop5SpecificQty"] is None else row["shortTop5SpecificQty"] - cycle["shortTop5SpecificQty"]
        short10_cycle = None if not cycle or cycle["shortTop10SpecificQty"] is None else row["shortTop10SpecificQty"] - cycle["shortTop10SpecificQty"]
        option_specific_entries.append(
            {
                "order": (
                    0 if row["optionLabel"] == "臺指買權" else 1,
                    0 if row["contractType"] == "weekly" else 1,
                ),
                "highlight": (
                    f"{row['contractLabel']}{row['optionLabel']}特定法人買方："
                    f"前五大目前 {specific_value_text(row['longTop5SpecificQty'])} 口，單日 {format_signed(long5_day)}、累積 {format_signed(long5_cycle)}；"
                    f"前十大目前 {specific_value_text(row['longTop10SpecificQty'])} 口，單日 {format_signed(long10_day)}、累積 {format_signed(long10_cycle)}。 "
                    f"{row['contractLabel']}{row['optionLabel']}特定法人賣方："
                    f"前五大目前 {specific_value_text(row['shortTop5SpecificQty'])} 口，單日 {format_signed(short5_day)}、累積 {format_signed(short5_cycle)}；"
                    f"前十大目前 {specific_value_text(row['shortTop10SpecificQty'])} 口，單日 {format_signed(short10_day)}、累積 {format_signed(short10_cycle)}。"
                ),
                "card": {
                    "label": f"{row['contractLabel']} {row['optionLabel']}特定法人",
                    "longTop5Qty": specific_value_text(row["longTop5SpecificQty"]),
                    "longTop5Day": format_signed(long5_day),
                    "longTop5Cycle": format_signed(long5_cycle),
                    "longTop10Qty": specific_value_text(row["longTop10SpecificQty"]),
                    "longTop10Day": format_signed(long10_day),
                    "longTop10Cycle": format_signed(long10_cycle),
                    "shortTop5Qty": specific_value_text(row["shortTop5SpecificQty"]),
                    "shortTop5Day": format_signed(short5_day),
                    "shortTop5Cycle": format_signed(short5_cycle),
                    "shortTop10Qty": specific_value_text(row["shortTop10SpecificQty"]),
                    "shortTop10Day": format_signed(short10_day),
                    "shortTop10Cycle": format_signed(short10_cycle),
                    "cycleStartDate": cycle_label_date,
                },
            }
        )
        detailed_option_specific_rows.append(
            {
                "contractType": row["contractType"],
                "contractLabel": row["contractLabel"],
                "optionSide": row["optionSide"],
                "optionLabel": row["optionLabel"],
                "expiry": row["expiry"],
                "previousDate": large_option_previous_date,
                "cycleStartDate": cycle_label_date,
                "longTop5SpecificQty": row["longTop5SpecificQty"],
                "longTop5SpecificPct": row["longTop5SpecificPct"],
                "longTop5SpecificDay": long5_day,
                "longTop5SpecificCycle": long5_cycle,
                "longTop10SpecificQty": row["longTop10SpecificQty"],
                "longTop10SpecificPct": row["longTop10SpecificPct"],
                "longTop10SpecificDay": long10_day,
                "longTop10SpecificCycle": long10_cycle,
                "shortTop5SpecificQty": row["shortTop5SpecificQty"],
                "shortTop5SpecificPct": row["shortTop5SpecificPct"],
                "shortTop5SpecificDay": short5_day,
                "shortTop5SpecificCycle": short5_cycle,
                "shortTop10SpecificQty": row["shortTop10SpecificQty"],
                "shortTop10SpecificPct": row["shortTop10SpecificPct"],
                "shortTop10SpecificDay": short10_day,
                "shortTop10SpecificCycle": short10_cycle,
                "marketOi": row["marketOi"],
            }
        )

    option_specific_entries.sort(key=lambda item: item["order"])
    detailed_option_specific_rows.sort(key=lambda row: (
        0 if row["contractType"] == "monthly" else 1,
        0 if row["optionSide"] == "call" else 1,
    ))
    report["changeOverview"]["optionSpecificHighlights"] = [item["highlight"] for item in option_specific_entries]
    report["changeOverview"]["optionSpecificCards"] = [item["card"] for item in option_specific_entries]
    report["tables"]["D"]["specificRows"] = detailed_option_specific_rows
    report["changeOverview"]["futuresOverviewHighlights"] = [
        item for item in report["changeOverview"]["highlights"] if item.startswith("臺股期貨：")
    ][:1]
    monthly_large_summary = next((row for row in large_trader_rows if row["contractType"] == "monthly"), None)
    if monthly_large_summary:
        monthly_prev = previous_by_type.get("monthly")
        monthly_cycle = cycle_by_type.get("monthly")
        long5_day = None if not monthly_prev or monthly_prev["longTop5SpecificQty"] is None else monthly_large_summary["longTop5SpecificQty"] - monthly_prev["longTop5SpecificQty"]
        long10_day = None if not monthly_prev or monthly_prev["longTop10SpecificQty"] is None else monthly_large_summary["longTop10SpecificQty"] - monthly_prev["longTop10SpecificQty"]
        short5_day = None if not monthly_prev or monthly_prev["shortTop5SpecificQty"] is None else monthly_large_summary["shortTop5SpecificQty"] - monthly_prev["shortTop5SpecificQty"]
        short10_day = None if not monthly_prev or monthly_prev["shortTop10SpecificQty"] is None else monthly_large_summary["shortTop10SpecificQty"] - monthly_prev["shortTop10SpecificQty"]
        long5_cycle = None if not monthly_cycle or monthly_cycle["longTop5SpecificQty"] is None else monthly_large_summary["longTop5SpecificQty"] - monthly_cycle["longTop5SpecificQty"]
        long10_cycle = None if not monthly_cycle or monthly_cycle["longTop10SpecificQty"] is None else monthly_large_summary["longTop10SpecificQty"] - monthly_cycle["longTop10SpecificQty"]
        short5_cycle = None if not monthly_cycle or monthly_cycle["shortTop5SpecificQty"] is None else monthly_large_summary["shortTop5SpecificQty"] - monthly_cycle["shortTop5SpecificQty"]
        short10_cycle = None if not monthly_cycle or monthly_cycle["shortTop10SpecificQty"] is None else monthly_large_summary["shortTop10SpecificQty"] - monthly_cycle["shortTop10SpecificQty"]
        report["changeOverview"]["largeTraderOverviewHighlights"] = [
            f"月契約特定法人買方：前五大 {format_current_day_cycle_summary(monthly_large_summary['longTop5SpecificQty'], long5_day, long5_cycle, monthly_cycle_start_date)}；"
            f"前十大 {format_current_day_cycle_summary(monthly_large_summary['longTop10SpecificQty'], long10_day, long10_cycle, monthly_cycle_start_date)}。",
            f"月契約特定法人賣方：前五大 {format_current_day_cycle_summary(monthly_large_summary['shortTop5SpecificQty'], short5_day, short5_cycle, monthly_cycle_start_date)}；"
            f"前十大 {format_current_day_cycle_summary(monthly_large_summary['shortTop10SpecificQty'], short10_day, short10_cycle, monthly_cycle_start_date)}。",
        ]
    else:
        report["changeOverview"]["largeTraderOverviewHighlights"] = [
            item for item in report["changeOverview"]["largeTraderSummary"]
            if "月契約" in item or not item.startswith("週契約")
        ][:2] or report["changeOverview"]["largeTraderSummary"][:2]
    overview_option_specific = [
        row for row in option_specific_entries
        if row["card"]["label"].startswith("月契約") or row["card"]["label"].startswith("週契約")
    ]
    option_specific_overview = []
    for item in overview_option_specific:
        card = item["card"]
        label = card["label"].replace("特定法人", "").strip()
        option_specific_overview.append(
            f"{label}特定法人："
            f"買方前五大 {format_current_day_cycle_summary(card['longTop5Qty'], card['longTop5Day'], card['longTop5Cycle'], card['cycleStartDate'])}；"
            f"買方前十大 {format_current_day_cycle_summary(card['longTop10Qty'], card['longTop10Day'], card['longTop10Cycle'], card['cycleStartDate'])}；"
            f"賣方前五大 {format_current_day_cycle_summary(card['shortTop5Qty'], card['shortTop5Day'], card['shortTop5Cycle'], card['cycleStartDate'])}；"
            f"賣方前十大 {format_current_day_cycle_summary(card['shortTop10Qty'], card['shortTop10Day'], card['shortTop10Cycle'], card['cycleStartDate'])}。"
        )
    report["changeOverview"]["optionOverviewHighlights"] = report["tables"]["D"]["highlights"][:3] + option_specific_overview

    report["tables"]["C"]["highlights"] = large_highlights
    report["changeOverview"]["weeklyQuickView"] = build_weekly_quick_view(
        base_date, large_trader_rows, large_trader_option_rows,
        large_previous_rows or [], large_option_previous_rows or [],
        large_cycle_rows.get("weekly") or [], large_option_cycle_rows.get("weekly") or [],
        large_previous_date, large_option_previous_date,
    )
    if fast_build and os.environ.get("DEFER_OPTION_DETAILS") == "1":
        report["meta"]["optionDetailsPending"] = True
        return report
    return complete_option_details(base_date, report, fast_build=fast_build)


@isolated_report_fetches
def complete_option_details(report_date: str, report: dict[str, Any], *, fast_build: bool = False) -> dict[str, Any]:
    """Add the slow TXO market tables without rebuilding the verified high/low data."""
    base_date = report["meta"]["date"]
    if base_date != report_date:
        raise ValueError("選擇權明細日期與報表不符")
    tx_reference = {
        "contract": report["tables"]["D"]["monthlyContract"],
        "settlement": report["meta"]["txSettlementHistory"][base_date]["settlement"],
    }
    oi_change_html = request_html(TAIFEX, "/cht/7/dailyIndOptChgData", {"queryDate": base_date})
    oi_change = parse_oi_change(find_table(parse_tables(oi_change_html), "前一日"), base_date)
    current_option_market_html = request_html(
        TAIFEX,
        "/cht/3/optDailyMarketExcel",
        {
            "queryType": "2",
            "marketCode": "0",
            "commodity_id": "TXO",
            "commodity_id2": "",
            "queryDate": report_date,
        },
    )
    if extract_page_date(current_option_market_html) != base_date:
        raise ValueError(f"選擇權行情日期不符：預期 {base_date}")
    previous_option_market_date = oi_change["previousDate"]
    previous_option_market_html = None
    if previous_option_market_date:
        previous_option_market_html = request_html(
            TAIFEX,
            "/cht/3/optDailyMarketExcel",
            {
                "queryType": "2",
                "marketCode": "0",
                "commodity_id": "TXO",
                "commodity_id2": "",
                "queryDate": previous_option_market_date,
            },
        )
    else:
        previous_option_market_date, previous_option_market_html = fetch_previous_available_option_market(base_date)
        oi_change["previousDate"] = previous_option_market_date

    if (not previous_option_market_date or previous_option_market_date >= base_date
            or not previous_option_market_html or extract_page_date(previous_option_market_html) != previous_option_market_date):
        raise ValueError(f"前一交易日選擇權行情日期不符：預期 {previous_option_market_date}")
    support_pressure = build_support_pressure_charts(
        current_option_market_html,
        previous_option_market_html,
        base_date,
        tx_reference,
    )
    oi_change_detail = build_oi_change_detail(support_pressure)
    try:
        pc_ratio = fetch_pc_ratio(base_date)
    except (TimeoutError, ConnectionError, urllib.error.URLError):
        if not fast_build:
            raise
        pc_ratio = []
    pc_ratio_method = "official"
    if not pc_ratio or (fast_build and pc_ratio[0]["date"] != base_date):
        pc_ratio, pc_ratio_method = fetch_pc_ratio_fallback(
            base_date, market_pages={base_date: current_option_market_html,
                                     previous_option_market_date: previous_option_market_html},
        )
        if fast_build and (not pc_ratio or pc_ratio[0]["date"] != base_date):
            raise ValueError(f"PCR 缺少當日資料 {base_date}")

    report["tables"].update({
        "E": {
            "title": "E. 選擇權支撐壓力詳細版",
            "date": base_date,
            "unit": "口",
            "txSettlement": support_pressure["txSettlement"],
            "monthlyContract": support_pressure["monthlyContract"],
            "charts": support_pressure["charts"],
            "sharedSupport": support_pressure["sharedSupport"],
            "sharedResistance": support_pressure["sharedResistance"],
            "interpretation": "本表同時整理三張圖：月選主契約、最近一期 W、最近一期 F。每張圖都用同一個近月 TX 結算價做 ATM 對照，方便直接比較不同序列的支撐與壓力是否集中。",
            "highlights": support_pressure["combinedHighlights"],
            "sources": [f"{TAIFEX}/cht/3/optDailyMarketExcel"],
        },
        "F": {
            "title": "F. OI 增減詳細版",
            "date": base_date,
            "unit": "口",
            "overall": oi_change,
            "rows": oi_change_detail,
            "interpretation": (
                "本表分成兩層：上半部是官方整體未平倉量增減；下半部是同一近月序列各履約價 OI 與前一交易日相比的增減。"
            ),
            "highlights": [
                (
                    f"整體未平倉量較前一交易日變動 {oi_change['change']:+,} 口。"
                    if oi_change["change"] is not None else
                    "官方整體未平倉量增減表本日回傳缺資料。"
                ),
                summarize_oi_focus(oi_change_detail),
                "履約價增減為以當日近月序列 OI 減去前一交易日同序列 OI 計算。",
            ],
            "sources": [
                f"{TAIFEX}/cht/7/dailyIndOptChgData",
                f"{TAIFEX}/cht/3/optDailyMarketExcel",
            ],
        },
        "G": {
            "title": "G. Put/Call Ratio / 買賣權比",
            "date": base_date,
            "unit": "口、%",
            "rows": pc_ratio,
            "method": pc_ratio_method,
            "interpretation": (
                "本表使用臺指選擇權買賣權比，觀察成交量與未平倉量在賣權與買權之間的相對強弱。"
                if pc_ratio_method == "official"
                else "本表因官方 PCR 端點未回傳資料列，改用期交所 optDailyMarketExcel 將 TXO 全部序列的 Put/Call 成交量與未平倉量加總計算。"
            ),
            "highlights": summarize_pc_ratio(pc_ratio) + [
                "本表官方定義為週契約與各到期月份契約合併計算。" if pc_ratio_method == "official" else "本表為自行計算口徑：TXO 全部序列合計。"
            ],
            "sources": [f"{BQ888}/cht/3/pcRatioDown"] if pc_ratio_method == "official" else [f"{TAIFEX}/cht/3/optDailyMarketExcel", f"{BQ888}/cht/3/pcRatioDown"],
        },
    })
    report["analysis"] = build_analysis(report)
    report["changeOverview"]["prediction"] = build_overview_prediction(report)
    report["telegram"] = build_telegram_text(report)
    report["email"] = build_email_text(report)
    report["meta"].pop("optionDetailsPending", None)
    return report


def report_cache_control(report: dict[str, Any]) -> str:
    meta = report.get("meta") or {}
    if meta.get("fallbackReason") or meta.get("optionDetailsPending") or meta.get("date") == latest_business_day():
        return "no-store"
    return "public, max-age=86400, stale-while-revalidate=604800"


class Handler(SimpleHTTPRequestHandler):
    def do_HEAD(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/report":
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            return
        if parsed.path == "/api/report.pdf":
            self.send_response(200)
            self.send_header("Content-Type", "application/pdf")
            self.send_header("Cache-Control", "public, max-age=3600, stale-while-revalidate=86400")
            self.end_headers()
            return
        if parsed.path == "/":
            self.path = "/index.html"
        return super().do_HEAD()

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/report":
            self.serve_report(parsed.query)
            return
        if parsed.path == "/api/report.pdf":
            self.serve_report_pdf(parsed.query)
            return
        if parsed.path == "/":
            self.path = "/index.html"
        return super().do_GET()

    def serve_report(self, query: str) -> None:
        try:
            params = urllib.parse.parse_qs(query)
            report_date = params.get("date", [None])[0]
            force_refresh = params.get("refresh", ["0"])[0] == "1"
            host = self.headers.get("Host", f"127.0.0.1:{PORT}")
            scheme = "http"
            report_query = f"?date={urllib.parse.quote(report_date)}" if report_date else ""
            if "onrender.com" in host:
                report_url = f"{PUBLIC_BASE_URL}/{report_query}" if report_query else PUBLIC_BASE_URL
            else:
                report_url = f"{scheme}://{host}/{report_query}"
            payload, _ = cached_report(report_date, report_url, revalidate_snapshot=force_refresh)
            body = json.dumps(with_daily_watch(with_foreign_levels(payload)), ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store" if not report_date or force_refresh else report_cache_control(payload))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception as exc:  # noqa: BLE001
            self.send_response(502)
            error = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(error)))
            self.end_headers()
            self.wfile.write(error)

    def serve_report_pdf(self, query: str) -> None:
        try:
            params = urllib.parse.parse_qs(query)
            report_date = params.get("date", [None])[0]
            force_refresh = params.get("refresh", ["0"])[0] == "1"
            host = self.headers.get("Host", f"127.0.0.1:{PORT}")
            report_query = f"?date={urllib.parse.quote(report_date)}" if report_date else ""
            if "onrender.com" in host:
                report_url = f"{PUBLIC_BASE_URL}/{report_query}" if report_query else PUBLIC_BASE_URL
            else:
                report_url = f"http://{host}/{report_query}"
            payload, key = cached_report(report_date, report_url, force_refresh=force_refresh)
            if payload["meta"].get("optionDetailsPending"):
                self.send_response(503)
                self.send_header("Retry-After", "60")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            ttl = cache_ttl_for_date(payload["meta"]["date"])
            cached = load_cached_report(key, ttl)
            pdf_data = cached[1] if cached else None
            if pdf_data is None:
                pdf_data = build_report_pdf(payload)
                save_cached_report(key, payload, pdf_data)
                save_snapshot(payload["meta"]["date"], payload, pdf_data)
            filename_date = payload["meta"]["date"].replace("/", "-")
            self.send_response(200)
            self.send_header("Content-Type", "application/pdf")
            self.send_header("Cache-Control", "public, max-age=3600, stale-while-revalidate=86400")
            self.send_header("Content-Disposition", f'attachment; filename="{filename_date}-taifex-report.pdf"')
            self.send_header("Content-Length", str(len(pdf_data)))
            self.end_headers()
            self.wfile.write(pdf_data)
        except Exception as exc:  # noqa: BLE001
            self.send_response(502)
            error = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(error)))
            self.end_headers()
            self.wfile.write(error)

    def log_message(self, fmt: str, *args: Any) -> None:
        print(f"[{self.log_date_time_string()}] {fmt % args}")


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Serving report at http://{HOST}:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
