"""A rolling scenario based on daily changes, not a reconstruction of actual trades."""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

from taifex_calendar import is_business_day


WINDOW = 30
FIRST_DELIVERY = "2026/12/21"  # Do not reopen completed deliveries from before rollout.


def levels_delivery_complete(state: dict, date: str) -> bool:
    if date < FIRST_DELIVERY:
        return True
    message_id = state.get("foreignLevelsTelegramMessageId")
    return (state.get("date") == date and state.get("foreignLevelsTelegram") is True
            and type(message_id) is int and message_id > 0)


# Older snapshots retained only the new front month. New rows carry the old
# contract's range as well, taken from that same daily market response.
def _expiry_ranges() -> dict:
    path = Path(__file__).with_name("snapshots") / "tx-expiry-ranges.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _markets(rows: list[dict]) -> dict:
    """Chronological bars for each actual delivery month, including its final session."""
    ranges = _expiry_ranges()
    markets = {}
    previous = None
    for row in reversed(rows):
        code, date = row["contract"], row["date"]
        if previous and previous != code:
            old = row.get("expiringTx") or ranges.get(date) or {}
            if (isinstance(old, dict) and old.get("contract") == previous and type(old.get("low")) is int
                    and type(old.get("high")) is int and 0 < old["low"] <= old["high"]):
                markets[previous].append((date, old["high"], old["low"], True))
        markets.setdefault(code, []).append((date, row["futuresHigh"], row["futuresLow"], False))
        previous = code
    return markets


def _observe(level: dict, bars: list, current: str, settlement: int, short: bool) -> dict:
    # Start after the last entry or re-entry, never infer a second move on the same day.
    direction = 1 if short else -1
    expired = level["contract"] != current
    later = [(day, low if short else high) for day, high, low, _ in bars if day > level["date"]]
    margins = [(direction * (level["price"] - price), day, price) for day, price in later]
    points, best_day, best_price = max(margins, key=lambda m: m[0], default=(None, None, None))
    touch = next((m for m in margins if m[0] >= 0), None)
    mark = None if expired else direction * (level["price"] - settlement)
    if expired:
        if points is not None and points > 0:
            status = "expiredGain"
        elif not bars[-1][3]:
            status = "missingExpiry"
        else:
            status = "expiredFlat" if touch else "expiredMiss"
    elif mark >= 0:
        status = "favorable"
    else:
        status = "retested" if touch else "watch"
    return {"date": level["date"], "contract": level["contract"], "price": level["price"],
            "remaining": level["remaining"], "status": status, "settlementPoints": mark,
            "touchDate": touch[1] if touch else None, "bestDate": best_day, "bestPrice": best_price,
            "bestPoints": points, "sessions": len(later), "crossMonth": expired}


def _match_side(rows: list[dict], markets: dict, *, short: bool, settlement: int) -> dict:
    change_key = "foreignFuturesSellDay" if short else "foreignFuturesBuyDay"
    price_key = "futuresHigh" if short else "futuresLow"
    direction = 1 if short else -1
    today = rows[0]
    budget = {r["date"]: max(0, -r[change_key]) for r in rows}
    ledger = {
        r["date"]: {"date": r["date"], "contract": r["contract"], "price": r[price_key],
                    "change": r[change_key], "added": max(0, r[change_key]), "movedIn": 0,
                    "closed": 0, "movedOut": 0}
        for r in rows
    }
    matches, moves = [], []
    # Allocate reductions newest first, with the original addition date as
    # priority even after a re-entry. Repricing changes price, not quantity.
    for lot in ledger.values():
        if not lot["added"]:
            continue
        source = lot
        opportunities = []
        for day, high, low, final in markets[lot["contract"]]:
            if day <= lot["date"]:
                continue
            exit_price, new_price = (low, high) if short else (high, low)
            if direction * (source["price"] - exit_price) <= 0:
                continue
            roll = not final and direction * (new_price - source["price"]) > 0
            if budget[day] or roll:
                opportunities.append((day, source, exit_price, roll))
            if roll:
                source = ledger[day]

        # Reserve only the net decreases. Replay chronologically so a later
        # match never removes units from an earlier re-entry.
        available = lot["added"]
        reserved = {}
        for day, _, _, _ in reversed(opportunities):
            qty = min(available, budget[day])
            budget[day] -= qty
            available -= qty
            reserved[day] = qty
        live = lot["added"]
        for day, source, exit_price, roll in opportunities:
            event = {"entry": lot["date"], "price": source["price"], "exit": day, "exitPrice": exit_price}
            qty = reserved[day]
            if qty:
                live -= qty
                source["closed"] += qty
                matches.append({**event, "qty": qty})
            if roll and live:
                source["movedOut"] += live
                ledger[day]["movedIn"] += live
                moves.append({**event, "qty": live, "newPrice": ledger[day]["price"]})

    observations, display = [], []
    for level in sorted(ledger.values(), key=lambda item: -item["price"]):
        level["remaining"] = level["added"] + level["movedIn"] - level["closed"] - level["movedOut"]
        if not (level["added"] or level["movedIn"] or level["date"] == today["date"]):
            continue
        display.append(level)
        if level["remaining"]:
            observation = _observe(level, markets[level["contract"]], today["contract"], settlement, short)
            observations.append(observation)
            level["status"] = observation["status"]
        elif level["movedOut"]:
            level["status"] = "partialMove" if level["closed"] else "moved"
        else:
            level["status"] = "closed" if level["added"] or level["movedIn"] else "day"

    def total(*statuses):
        return sum(o["remaining"] for o in observations if o["status"] in statuses)

    levels = [l for l in display if l["remaining"] and l["contract"] == today["contract"]]
    old = [l for l in display if l["remaining"] and l["contract"] != today["contract"]]
    return {"ledger": display, "levels": levels, "added": sum(l["added"] for l in display),
            "closed": sum(l["closed"] for l in display), "remaining": sum(l["remaining"] for l in levels),
            "unresolved": sum(l["remaining"] for l in old), "unresolvedLevels": old,
            "intraday": {"observations": observations, "watchQty": total("watch"),
                         "expiredMissQty": total("expiredMiss"), "expiredGainQty": total("expiredGain")},
            "unmatched": sum(budget.values()), "matches": sorted(matches, key=lambda m: m["exit"], reverse=True),
            "moves": moves, "dayChange": today[change_key], "dayPrice": today[price_key],
            "dayExitPrice": today["futuresLow" if short else "futuresHigh"]}


def build_foreign_levels(rows: list[dict], date: str, settlement: int | None) -> dict:
    """Require the same 30 sessions as the table; never turn a missing field into zero."""
    if not isinstance(rows, list) or len(rows) < WINDOW:
        raise ValueError("高低點彙整表不足 30 個營業日")
    expected = datetime.strptime(date, "%Y/%m/%d")
    ordered = sorted(rows, key=lambda row: row["date"], reverse=True)[:WINDOW]
    for row in ordered:
        if row["date"] != expected.strftime("%Y/%m/%d") or not is_business_day(expected):
            raise ValueError("高低點彙整表日期重複、缺漏或與報表不符")
        if (not all(type(row.get(key)) is int for key in
                    ("futuresHigh", "futuresLow", "foreignFuturesSellDay", "foreignFuturesBuyDay"))
                or not 0 < row["futuresLow"] <= row["futuresHigh"]):
            raise ValueError(f"{row['date']} 期貨高低點或外資單日增減不完整")
        code = row.get("contract")
        if not isinstance(code, str) or len(code) != 6 or not code.isdigit() or not "01" <= code[4:] <= "12":
            raise ValueError(f"{row['date']} 缺少期貨合約月份")
        expected -= timedelta(days=1)
        while not is_business_day(expected):
            expected -= timedelta(days=1)
    if type(settlement) is not int or not ordered[0]["futuresLow"] <= settlement <= ordered[0]["futuresHigh"]:
        raise ValueError("缺少當日近月台指期結算價或結算價超出當日區間")
    markets = _markets(ordered)
    return {"version": "recovery", "date": date, "start": ordered[-1]["date"], "settlement": settlement,
            "short": _match_side(ordered, markets, short=True, settlement=settlement),
            "long": _match_side(ordered, markets, short=False, settlement=settlement)}


def with_foreign_levels(report: dict) -> dict:
    # Derive from the final rows, including any evening corrections, even on older snapshots.
    overview = report.get("changeOverview") or {}
    rows = overview.get("highLowAlignmentSummaryRows")
    if not rows:
        return report
    try:
        meta = report["meta"]
        date = meta["date"]
        history = meta.get("txSettlementHistory")
        point = history.get(date) if isinstance(history, dict) else None
        view = build_foreign_levels(rows, date, point.get("settlement") if isinstance(point, dict) else None)
        institutions = report.get("tables", {}).get("B", {})
        if institutions.get("date") == date:
            for item in institutions.get("rows", []):
                if item.get("product") == "臺股期貨" and item.get("institution") == "外資":
                    for key, field in (("short", "oiShortQty"), ("long", "oiLongQty")):
                        if type(item.get(field)) is int:
                            view[key]["openInterest"] = item[field]
                    break
    except (KeyError, TypeError, ValueError) as exc:
        view = {"error": str(exc)}
    return {**report, "changeOverview": {**overview, "foreignLevels": view}}
