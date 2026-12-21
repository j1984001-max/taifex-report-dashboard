"""Daily TXO positions and US closing data shared by the website and fast sender."""
from __future__ import annotations

import json
import math
from datetime import datetime, timedelta
from pathlib import Path

from taifex_calendar import is_business_day
from us_market import SYMBOLS, trading_sessions

SNAPSHOTS = Path(__file__).with_name("snapshots")
FIRST_WATCH = "2026/12/22"
WATCH_KEYS = ("optionWeek", "usMarket")
INSTITUTIONS = ("外資", "自營商", "投信")
SIDES = {"BC": ("call", "oiLongQty"), "SC": ("call", "oiShortQty"),
         "BP": ("put", "oiLongQty"), "SP": ("put", "oiShortQty")}


def watch_received(state: dict, date: str, key: str) -> bool:
    if date < FIRST_WATCH:
        return True  # Don't reopen previous deliveries.
    message_id = state.get(key + "TelegramMessageId")
    return (state.get("date") == date and state.get(key + "Telegram") is True
            and type(message_id) is int and message_id > 0)


def watch_delivery_complete(state: dict, date: str) -> bool:
    return all(watch_received(state, date, key) for key in WATCH_KEYS)


def _sessions(date: str) -> list[str]:
    day = datetime.strptime(date, "%Y/%m/%d")
    if not is_business_day(day) or day.strftime("%Y/%m/%d") != date:
        raise ValueError("報表日期不符")
    dates = []
    while len(dates) < 6:
        if is_business_day(day):
            dates.append(day.strftime("%Y/%m/%d"))
        day -= timedelta(days=1)
    return dates[::-1]


def _dated_rows(report: dict, date: str) -> list[dict]:
    meta, table = report["meta"], report["tables"]["D"]
    if meta.get("date") != date or meta.get("fallbackReason") or table.get("date") != date:
        raise ValueError(f"{date} 不是同日正式資料")
    return table["rows"]


def _index(rows: list[dict], date: str) -> dict:
    indexed = {}
    for row in rows:
        key = row["institution"], row["optionSide"]
        if (key in indexed or key[0] not in INSTITUTIONS or key[1] not in ("call", "put")
                or row.get("product", "臺指選擇權") != "臺指選擇權"):
            raise ValueError(f"{date} 法人或權別重複或不符")
        long_qty, short_qty, net = (row.get(k) for k in ("oiLongQty", "oiShortQty", "oiNetQty"))
        if (row.get("oiQtyMissing") or not all(type(n) is int for n in (long_qty, short_qty, net))
                or min(long_qty, short_qty) < 0 or long_qty - short_qty != net):
            raise ValueError(f"{date} {key[0]} 未平倉口數缺漏或不符")
        indexed[key] = row
    if len(indexed) != 6 or not any(r["oiLongQty"] or r["oiShortQty"] for r in rows):
        raise ValueError(f"{date} 三大法人資料未齊")
    return indexed


def build_option_week(report: dict) -> dict:
    """Six closes give five adjacent changes. Never skip missing trading days."""
    date = report["meta"]["date"]
    dates = _sessions(date)
    history = report["tables"]["D"].get("optionWeekHistory", {})
    series = []
    for day in dates:
        if day == date:
            rows = _dated_rows(report, day)  # Always honor the reconciled current positions.
        elif day in history:
            rows = history[day]
        else:
            # Older reports only display four sessions in D. Use each dated original.
            path = SNAPSHOTS / (day.replace("/", "-") + ".json")
            try:
                rows = _dated_rows(json.loads(path.read_text(encoding="utf-8")), day)
            except (OSError, KeyError, ValueError) as exc:
                raise ValueError(f"{day} 缺少已核對日期的 D 表") from exc
        series.append(_index(rows, day))

    result = []
    for inst in (*INSTITUTIONS, "三大法人合計"):
        members = INSTITUTIONS if inst == "三大法人合計" else [inst]
        for code, (side, field) in SIDES.items():
            values = [sum(session[m, side][field] for m in members) for session in series]
            changes = [b - a for a, b in zip(values, values[1:])]
            result.append({"institution": inst, "code": code, "values": values, "changes": changes,
                           "net": values[-1] - values[0]})
    return {"date": date, "baseline": dates[0], "dates": dates[1:], "rows": result}


def market_path(date: str) -> Path:
    slug = datetime.strptime(date, "%Y/%m/%d").strftime("%Y-%m-%d")
    return SNAPSHOTS / f"{slug}.us-market.json"


def load_market(date: str) -> dict | None:
    try:
        market = json.loads(market_path(date).read_text(encoding="utf-8"))
        if market.get("asOf") == date and isinstance(market.get("instruments"), dict):
            return market
    except (OSError, ValueError, AttributeError):
        pass
    return None


def _number(value) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def _valid_instrument(item: dict, symbol: str, dates: list[str]) -> bool:
    if not isinstance(item, dict) or item.get("status") != "ok" or item.get("date") != dates[-1]:
        return False
    bars = item.get("bars")
    if not isinstance(bars, list) or len(bars) != len(dates):
        return False
    for bar, day in zip(bars, dates):
        if not isinstance(bar, dict) or bar.get("date") != day:
            return False
        o, h, low, c = (bar.get(k) for k in ("open", "high", "low", "close"))
        if not all(map(_number, (o, h, low, c))) or not 0 < low <= min(o, c) <= max(o, c) <= h:
            return False
    if not all(_number(item.get(key)) for key in ("changePct", "ma5", "ma20")):
        return False
    if symbol in ("TSM", "VIX") and not item.get("signal"):
        return False
    return symbol != "VIX" or (_number(item.get("percentile60")) and 0 <= item["percentile60"] <= 100)


def _us_dates(date: str) -> list[str]:
    sessions = trading_sessions(datetime.strptime(date, "%Y/%m/%d").date())
    return [day.isoformat() for day in sessions[-30:]]


def market_ready(market: dict | None, date: str) -> bool:
    if not market or market.get("asOf") != date:
        return False
    dates = _us_dates(date)
    quotes = market.get("instruments") or {}
    return all(_valid_instrument(quotes.get(symbol), symbol, dates) for symbol in SYMBOLS)


def merge_market(date: str, saved: dict | None, fresh: dict) -> dict:
    """Preserve whole, verified series from this same US close across partial retries."""
    dates = _us_dates(date)
    quotes = dict(fresh["instruments"]) if fresh.get("asOf") == date else {}
    if saved and saved.get("asOf") == date:
        for symbol in SYMBOLS:
            prior = saved["instruments"].get(symbol)
            if _valid_instrument(prior, symbol, dates) and not _valid_instrument(quotes.get(symbol), symbol, dates):
                quotes[symbol] = prior
    sources = dict.fromkeys(q["source"] for q in quotes.values() if q and q.get("source"))
    return {"asOf": date, "source": " / ".join(sources) or None, "instruments": quotes}


def with_daily_watch(report: dict) -> dict:
    date = report["meta"]["date"]
    try:
        weekly = build_option_week(report)
    except (KeyError, ValueError, AttributeError, TypeError) as exc:
        weekly = {"date": date, "error": str(exc)}
    # Keep US snapshots independent of full report rebuilds and the evening reconciliation.
    market = report.get("usMarket") or load_market(date)
    if not market or market.get("asOf") != date:
        market = {"asOf": date, "instruments": {}} if date >= FIRST_WATCH else None
    return {**report, "optionWeek": weekly, "usMarket": market}
