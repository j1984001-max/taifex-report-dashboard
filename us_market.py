"""Optional US daily candles for a 15:00 Taipei report. All bar dates are US dates."""
from __future__ import annotations

import csv
import json
import math
import threading
import time
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from queue import Empty, Queue
from zoneinfo import ZoneInfo


EASTERN = ZoneInfo("America/New_York")
SYMBOLS = {
    # Cnyes, Yahoo Finance. IXIC is the Composite, not the Nasdaq-100.
    "TSM": ("USS:TSM:STOCK", "TSM"),
    "VIX": (None, "^VIX"),
    "SOX": ("GI:SOX:INDEX", "^SOX"),
    "NAS": ("GI:IXIC:INDEX", "^IXIC"),
    "SP500": ("GI:INX:INDEX", "^GSPC"),
}
CBOE_VIX = "https://cdn-api.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv"
REQUEST_TIMEOUT = 5
TOTAL_TIMEOUT = 11

# NYSE full-day closures, including the January 2025 day of mourning.
# https://www.nyse.com/trade/hours-calendars
# Use the same regular sessions for all five series. The Cboe CSV also
# contains overnight-only quotes on some equity holidays.
HOLIDAYS = {
    "2025-01-01", "2025-01-09", "2025-01-20", "2025-02-17", "2025-04-18", "2025-05-26",
    "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25",
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
    "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
    "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
    "2028-01-17", "2028-02-21", "2028-04-14", "2028-05-29", "2028-06-19", "2028-07-04",
    "2028-09-04", "2028-11-23", "2028-12-25",
}


def trading_sessions(report_day: date) -> list[date]:
    # At 15:00 Taipei the same US date has not traded yet, even if rerun later.
    days = (report_day - timedelta(days=i) for i in range(120, 0, -1))
    return [day for day in days if day.weekday() < 5 and day.isoformat() not in HOLIDAYS]


def _closed_through() -> date:
    # Early builds must wait until after the 16:15 ET VIX close, even on half days.
    now = datetime.now(EASTERN)
    return now.date() if now.hour >= 17 else now.date() - timedelta(days=1)


def _read(url: str) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; TAIFEX-Dashboard)"})
    with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:
        data = response.read(2_000_001)
    if len(data) > 2_000_000:
        raise ValueError("Unexpected US daily data size")
    return data.decode("utf-8-sig")


def _timestamp(day: date, tz=timezone.utc) -> int:
    return int(datetime.combine(day, datetime.min.time(), tzinfo=tz).timestamp())


def _rows(symbol: str, sessions: list[date], source: str):
    cnyes, yahoo = SYMBOLS[symbol]
    if source == "Cboe":
        days = {day.strftime("%m/%d/%Y"): day for day in sessions}
        for row in csv.DictReader(_read(CBOE_VIX).splitlines()):
            if row["DATE"] in days:
                try:
                    values = tuple(float(row[key]) for key in ("OPEN", "HIGH", "LOW", "CLOSE"))
                except (TypeError, ValueError):
                    continue
                yield days[row["DATE"]], values
        return

    start, end = sessions[0], sessions[-1] + timedelta(days=1)
    if source == "鉅亨網":
        # Cnyes requests newest to oldest. Midnight UTC encodes the
        # session label. Converting it to Eastern would lose a day.
        url = (f"https://ws.api.cnyes.com/ws/api/v1/charting/history?symbol={cnyes}"
               f"&resolution=D&from={_timestamp(end) - 1}&to={_timestamp(start)}")
        data = json.loads(_read(url))["data"]
        if data["s"] != "ok":
            return
        stamps = data["t"]
        columns = [data[key] for key in "ohlc"]
        tz = timezone.utc
    else:
        url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(yahoo)}"
               f"?interval=1d&period1={_timestamp(start, EASTERN)}&period2={_timestamp(end, EASTERN)}")
        data = json.loads(_read(url))["chart"]["result"][0]
        if data["meta"]["symbol"] != yahoo or data["meta"]["dataGranularity"] != "1d":
            return
        stamps = data["timestamp"]
        quote = data["indicators"]["quote"][0]
        columns = [quote[key] for key in ("open", "high", "low", "close")]
        tz = EASTERN
    if any(len(col) != len(stamps) for col in columns):
        return
    for stamp, *values in zip(stamps, *columns):
        if type(stamp) is not int or (tz == timezone.utc and stamp % 86400):
            continue
        try:
            yield datetime.fromtimestamp(stamp, tz).date(), values
        except (OverflowError, OSError, ValueError):
            continue


def _candles(symbol: str, sessions: list[date], source: str) -> dict:
    bars = {}
    for day, prices in _rows(symbol, sessions, source):
        if day not in sessions or not all(type(p) in (float, int) and math.isfinite(p) for p in prices):
            continue
        opening, high, low, close = prices
        if 0 < low <= min(opening, close) <= max(opening, close) <= high:
            bars[day] = dict(date=day.isoformat(), open=opening, high=high, low=low, close=close)
    return bars


def _tsm_signal(bars: list[dict]) -> str:
    latest = bars[-1]
    if latest["ma5"] is None:
        return "日線不足 5 日"
    previous = bars[-2]
    parts = []
    for left, right, label, line in (("close", "ma5", "收盤", "5 日線"), ("ma5", "ma20", "5 日線", "20 日線")):
        if latest[right] is None:
            continue
        difference = latest[left] - latest[right]
        prior = previous[left] - previous[right] if previous[right] is not None else None
        if difference == 0:
            parts.append(f"{label}等於 {line}")
        elif prior is not None and prior * difference <= 0:
            parts.append(label + ("上穿 " if difference > 0 else "下穿 ") + line)
        else:
            parts.append(label + ("高於 " if difference > 0 else "低於 ") + line)
    a, b, c = (bar["ma5"] for bar in bars[-3:])
    if a is not None and b is not None:
        if a >= b < c:
            parts.append("5 日線轉升")
        elif a <= b > c:
            parts.append("5 日線轉降")
    return "，".join(parts)


def _summary(symbol: str, sessions: list[date], candles: dict, source: str | None) -> dict:
    result = dict(date=None, source=source, bars=[], status="missing", signal="暫無資料", changePct=None,
                  ma5=None, ma20=None, high60=None, low60=None, percentile60=None)
    if not candles:
        return result
    last = max(candles)
    closes, bars = [], []
    for day in sessions:
        if day > last:
            break
        if day not in candles:
            closes.clear()  # Do not bridge a missing session with a multi-day return or MA.
            continue
        bar = candles[day]
        closes.append(bar["close"])
        for n in (5, 20):
            bar[f"ma{n}"] = round(math.fsum(closes[-n:]) / n, 6) if len(closes) >= n else None
        bars.append(bar)
    current = last == sessions[-1]
    result.update(date=last.isoformat(), bars=bars[-30:], status="ok" if current else "stale",
                  ma5=bars[-1]["ma5"], ma20=bars[-1]["ma20"], signal=None)
    if len(closes) >= 2:
        change = (closes[-1] / closes[-2] - 1) * 100
        result["changePct"] = round(change, 2) if math.isfinite(change) else None
    if len(closes) >= 60:
        window = closes[-60:]
        # Inclusive 0–100 percent rank of the latest close, averaging tied ranks.
        rank = sum(x < window[-1] for x in window) + (window.count(window[-1]) - 1) / 2
        result.update(high60=max(window), low60=min(window), percentile60=round(rank / 59 * 100, 2))
    if not current:
        result["signal"] = "資料尚未更新"
    elif symbol == "TSM":
        result["signal"] = _tsm_signal(bars)
    elif symbol == "VIX":
        pct = result["percentile60"]
        if pct is None:
            result["signal"] = "日線不足 60 日"
        else:
            result["signal"] = "近 60 日" + ("相對高檔" if pct >= 80 else "相對低檔" if pct <= 20 else "中間區間")
    return result


def _instrument(symbol: str, sessions: list[date], closed_through: date) -> dict:
    completed = [day for day in sessions if day <= closed_through]
    coverage = (False,) * len(completed)
    best, provider = {}, None
    for source in ("Cboe" if symbol == "VIX" else "鉅亨網", "Yahoo Finance"):
        if all(coverage[:60]):
            break
        try:
            bars = _candles(symbol, completed, source)
        except Exception:
            continue  # One unavailable or malformed source must not gate the Taiwan release.
        # Compare coverage newest first. A recent gap matters more than
        # extra old rows. Never mix providers within one moving average.
        present = tuple(day in bars for day in reversed(completed))
        if present > coverage:
            best, provider, coverage = bars, source, present
    return _summary(symbol, sessions, best, provider)


def get_us_market(report_date: str) -> dict:
    """Fetch all five independently with a shared deadline, even on DNS stalls."""
    report_day = datetime.strptime(report_date, "%Y/%m/%d").date()
    sessions, closed_through = trading_sessions(report_day), _closed_through()
    instruments = {key: _summary(key, sessions, {}, None) for key in SYMBOLS}
    completed = Queue()
    deadline = time.monotonic() + TOTAL_TIMEOUT

    def fetch(key):
        try:
            completed.put((key, _instrument(key, sessions, closed_through)))
        except Exception:
            completed.put((key, None))

    for key in SYMBOLS:
        threading.Thread(target=fetch, args=(key,), daemon=True).start()
    for _ in SYMBOLS:
        try:
            key, item = completed.get(timeout=max(0, deadline - time.monotonic()))
        except Empty:
            break
        if item:
            instruments[key] = item
    sources = dict.fromkeys(item["source"] for item in instruments.values() if item["source"])
    return {"asOf": report_date, "source": " / ".join(sources) or None, "instruments": instruments}
