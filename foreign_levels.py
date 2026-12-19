"""A rolling scenario based on daily changes, not a reconstruction of actual trades."""
from datetime import datetime, timedelta

from taifex_calendar import is_business_day


WINDOW = 30
FIRST_DELIVERY = "2026/12/21"  # Do not reopen completed deliveries from before rollout.


def levels_delivery_complete(state: dict, date: str) -> bool:
    if date < FIRST_DELIVERY:
        return True
    message_id = state.get("foreignLevelsTelegramMessageId")
    return (state.get("date") == date and state.get("foreignLevelsTelegram") is True
            and type(message_id) is int and message_id > 0)


def _match_side(rows: list[dict], *, short: bool) -> dict:
    """Process exits newest first, then consume the closest eligible earlier entries."""
    price_key, change_key = (("futuresHigh", "foreignFuturesSellDay") if short
                             else ("futuresLow", "foreignFuturesBuyDay"))
    # Both passes use the same descending session order and a fresh 30-day inventory.
    lots = [
        {"date": row["date"], "price": row[price_key], "added": row[change_key], "remaining": row[change_key]}
        for row in rows if row[change_key] > 0
    ]
    matches = []
    unmatched = 0
    for row in rows:
        price, change = row[price_key], row[change_key]
        if change >= 0:
            continue
        reduction = -change
        for lot in lots:
            if not reduction:
                break
            if lot["date"] >= row["date"] or not lot["remaining"]:
                continue
            profitable = lot["price"] > price if short else lot["price"] < price
            if not profitable:
                continue
            qty = min(reduction, lot["remaining"])
            lot["remaining"] -= qty
            reduction -= qty
            matches.append({"entry": lot["date"], "price": lot["price"], "exit": row["date"],
                            "exitPrice": price, "qty": qty})
        unmatched += reduction

    # Pool only for display: matching must respect the original entry day.
    by_price = {}
    for lot in lots:
        price = lot["price"]
        level = by_price.setdefault(price, {"price": price, "dates": [], "added": 0, "remaining": 0})
        level["dates"].append(lot["date"])
        level["added"] += lot["added"]
        level["remaining"] += lot["remaining"]
    levels = [by_price[p] for p in sorted(by_price, reverse=True) if by_price[p]["remaining"]]
    added = sum(lot["added"] for lot in lots)
    closed = sum(m["qty"] for m in matches)
    return {"levels": levels, "added": added, "closed": closed, "remaining": added - closed,
            "unmatched": unmatched, "matches": matches, "dayChange": rows[0][change_key],
            "dayPrice": rows[0][price_key]}


def build_foreign_levels(rows: list[dict], date: str) -> dict:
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
        expected -= timedelta(days=1)
        while not is_business_day(expected):
            expected -= timedelta(days=1)
    return {"date": date, "start": ordered[-1]["date"], "short": _match_side(ordered, short=True),
            "long": _match_side(ordered, short=False)}


def with_foreign_levels(report: dict) -> dict:
    # Derive from the final rows, including any evening corrections, even on older snapshots.
    overview = report.get("changeOverview") or {}
    rows = overview.get("highLowAlignmentSummaryRows")
    if not rows:
        return report
    try:
        view = build_foreign_levels(rows, report["meta"]["date"])
    except (KeyError, TypeError, ValueError) as exc:
        view = {"error": str(exc)}
    return {**report, "changeOverview": {**overview, "foreignLevels": view}}
