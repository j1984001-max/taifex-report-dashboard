"""A rolling scenario based on daily changes, not a reconstruction of actual trades."""
from __future__ import annotations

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


def _intraday(rows: list[dict], lots: list[dict], *, short: bool, settlement: int) -> dict:
    """A price touch is an opportunity, not evidence that more contracts closed."""
    exit_key = "futuresLow" if short else "futuresHigh"
    change_key = "foreignFuturesSellDay" if short else "foreignFuturesBuyDay"
    direction = 1 if short else -1
    today = rows[0]
    contracts = {r["date"]: r.get("contract") for r in rows}
    observations = []
    for lot in sorted(lots, key=lambda item: item["price"], reverse=True):
        if not lot["remaining"]:
            continue
        price, date = lot["price"], lot["date"]
        # OHLC does not tell us which extreme happened first on the entry day.
        touch = next((r for r in rows if r["date"] > date
                      and direction * (price - r[exit_key]) >= 0), None)
        if touch:
            status = "today" if touch["date"] == today["date"] else "earlier"
        else:
            status = "new" if date == today["date"] else "untouched"
        observations.append({
            "date": date, "price": price, "remaining": lot["remaining"], "status": status,
            "settlementPoints": direction * (price - settlement),
            "touchDate": touch["date"] if touch else None,
            "touchPrice": touch[exit_key] if touch else None,
            "touchPoints": direction * (price - touch[exit_key]) if touch else None,
            "crossMonth": bool(contracts[date] and today.get("contract") and contracts[date] != today["contract"]),
        })

    # Bound the most favourable entry price separately. In the lower-bound
    # scenario every eligible reduction is spent on that level first.
    extreme = None
    if lots:
        price = (max if short else min)(lot["price"] for lot in lots)
        entries = [lot for lot in lots if lot["price"] == price]
        dates = {lot["date"] for lot in entries}
        minimum = 0
        for row in reversed(rows):
            if row["date"] in dates:
                minimum += row[change_key]
            elif row[change_key] < 0 and direction * (price - row[exit_key]) >= 0:
                minimum = max(0, minimum + row[change_key])
        extreme = {"price": price, "dates": sorted(dates), "minimum": minimum,
                   "added": sum(lot["added"] for lot in entries),
                   "remaining": sum(lot["remaining"] for lot in entries)}
    return {"observations": observations, "extreme": extreme,
            "watchQty": sum(o["remaining"] for o in observations if o["status"] == "untouched")}


def _match_side(rows: list[dict], *, short: bool, settlement: int) -> dict:
    """Use the best possible intraday exit, then mark open lots to today's settlement."""
    price_key, change_key = (("futuresHigh", "foreignFuturesSellDay") if short
                             else ("futuresLow", "foreignFuturesBuyDay"))
    exit_key = "futuresLow" if short else "futuresHigh"

    def non_loss(entry: int, exit_price: int) -> bool:
        return entry >= exit_price if short else entry <= exit_price

    # Start each report with just the additions inside its 30-session window.
    lots = [
        {"date": row["date"], "price": row[price_key], "added": row[change_key], "remaining": row[change_key]}
        for row in rows if row[change_key] > 0
    ]
    # Prefer closing lots that would lose at settlement. Stable sort keeps newest first within each group.
    lots.sort(key=lambda lot: non_loss(lot["price"], settlement))
    matches = []
    unmatched = 0
    for row in rows:
        price, change = row[exit_key], row[change_key]
        if change >= 0:
            continue
        reduction = -change
        for lot in lots:
            if not reduction:
                break
            if lot["date"] >= row["date"] or not lot["remaining"]:
                continue
            if not non_loss(lot["price"], price):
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
    # A losing balance is not evidence of an exit. Keep it in a separate, auditable bucket.
    levels, unresolved_levels = [], []
    for price in sorted(by_price, reverse=True):
        if by_price[price]["remaining"]:
            target = levels if non_loss(price, settlement) else unresolved_levels
            target.append(by_price[price])
    added = sum(lot["added"] for lot in lots)
    closed = sum(m["qty"] for m in matches)
    unresolved = sum(level["remaining"] for level in unresolved_levels)
    return {"levels": levels, "added": added, "closed": closed, "remaining": added - closed - unresolved,
            "unresolved": unresolved, "unresolvedLevels": unresolved_levels,
            "intraday": _intraday(rows, lots, short=short, settlement=settlement),
            "unmatched": unmatched, "matches": matches, "dayChange": rows[0][change_key],
            "dayPrice": rows[0][price_key], "dayExitPrice": rows[0][exit_key]}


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
        expected -= timedelta(days=1)
        while not is_business_day(expected):
            expected -= timedelta(days=1)
    if type(settlement) is not int or not ordered[0]["futuresLow"] <= settlement <= ordered[0]["futuresHigh"]:
        raise ValueError("缺少當日近月台指期結算價或結算價超出當日區間")
    return {"date": date, "start": ordered[-1]["date"], "settlement": settlement,
            "short": _match_side(ordered, short=True, settlement=settlement),
            "long": _match_side(ordered, short=False, settlement=settlement)}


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
    except (KeyError, TypeError, ValueError) as exc:
        view = {"error": str(exc)}
    return {**report, "changeOverview": {**overview, "foreignLevels": view}}
