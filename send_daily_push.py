#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import re
import ssl
import smtplib
import subprocess
import threading
import time
import urllib.parse
import urllib.request
import uuid
from contextlib import nullcontext
from datetime import datetime, time as datetime_time
from email.message import EmailMessage
from http.server import ThreadingHTTPServer
from pathlib import Path

from daily_watch import (SYMBOLS, WATCH_KEYS, market_path, market_ready, merge_market, watch_delivery_complete,
                         watch_received, with_daily_watch)
from us_market import get_us_market
from foreign_levels import levels_delivery_complete, with_foreign_levels
from server import (
    Handler,
    PUBLIC_BASE_URL,
    TAIFEX,
    TW_TZ,
    build_report_pdf,
    build_telegram_important_date_lines,
    cache_key,
    cached_report,
    complete_option_details,
    fast_fetch_attempt,
    find_table,
    latest_business_day,
    parse_tables,
    request_html,
    save_cached_report,
    save_snapshot,
    snapshot_paths,
    to_int,
    cycle_start_thursday,
    is_rollover_settlement_day,
)


TELEGRAM_LIMIT = 3500
DEFAULT_TELEGRAM_CHAT_ID = "7154157141"
DEFAULT_RETRY_DELAY_SECONDS = 300
DEFAULT_MAX_RETRIES = 2
MIN_HIGH_LOW_TELEGRAM_ITEMS = 3


def delivery_state_path(report_date: str) -> Path:
    return Path(__file__).resolve().parent / "snapshots" / f"{report_date.replace('/', '-')}.delivery.json"


def load_delivery_state(report_date: str) -> dict[str, object]:
    path = delivery_state_path(report_date)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_delivery_state(report_date: str, state: dict[str, object]) -> None:
    path = delivery_state_path(report_date)
    payload = {
        **state,
        "date": report_date,
        "updatedAt": datetime.now(TW_TZ).isoformat(timespec="seconds"),
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def high_low_delivery_complete(state: dict[str, object]) -> bool:
    message_ids = state.get("highLowTelegramMessageIds")
    item_count = state.get("highLowTelegramItemCount")
    return bool(
        state.get("highLowTelegram") is True
        and isinstance(message_ids, list)
        and len(message_ids) >= MIN_HIGH_LOW_TELEGRAM_ITEMS
        and item_count == len(message_ids)
        and all(type(message_id) is int and message_id > 0 for message_id in message_ids)
    )


def weekly_delivery_complete(state: dict[str, object]) -> bool:
    message_id = state.get("weeklyTelegramMessageId")
    return state.get("weeklyTelegram") is True and type(message_id) is int and message_id > 0


def weekly_view_is_ready(report: dict) -> tuple[bool, str]:
    view = report.get("changeOverview", {}).get("weeklyQuickView") or {}
    report_date = report.get("meta", {}).get("date")
    try:
        baseline_date = cycle_start_thursday(report_date)
    except (TypeError, ValueError):
        return False, "週契約報表日期無效"
    if view.get("date") != report_date or view.get("baselineDate") != baseline_date:
        return False, "週契約日期或基準日期不符"
    groups = view.get("groups") or []
    if len(groups) != 3 or {group.get("key") for group in groups} != {"futures", "call", "put"}:
        return False, "週契約期貨／買權／賣權資料未齊"
    tables = report.get("tables") or {}
    for group in groups:
        table = tables.get("C" if group["key"] == "futures" else "D") or {}
        if table.get("date") != report_date:
            return False, "週契約來源日期不符"
        source = next((row for row in table.get("rows" if group["key"] == "futures" else "specificRows", [])
                       if row.get("contractType") == "weekly" and
                       (group["key"] == "futures" or row.get("optionSide") == group["key"])), {})
        metrics = group.get("metrics") or []
        if len(metrics) != 4 or {item.get("key") for item in metrics} != {"longTop5", "longTop10", "shortTop5", "shortTop10"}:
            return False, "週契約特定法人欄位未齊"
        previous_date = group.get("previousDate")
        if (not previous_date or previous_date >= report_date or type(group.get("marketOi")) is not int
                or group["marketOi"] < 0 or source.get("marketOi") != group["marketOi"]):
            return False, "週契約前日或全市場口數不符"
        for metric in metrics:
            if any(type(metric.get(key)) is not int for key in ("qty", "day", "cycle", "previousQty", "baselineQty")):
                return False, "週契約口數或比較基準缺資料"
            if any(metric[key] < 0 for key in ("qty", "previousQty", "baselineQty")):
                return False, "週契約未平倉口數不可為負"
            if (metric["qty"] != source.get(f"{metric['key']}SpecificQty")
                    or metric["day"] != metric["qty"] - metric["previousQty"]
                    or metric["cycle"] != metric["qty"] - metric["baselineQty"]
                    or (view["baselineDate"] == report_date and metric["cycle"] != 0)):
                return False, "週契約口數或增減計算不符"
            if group["key"] != "futures" and (
                source.get("previousDate") != previous_date
                or source.get("cycleStartDate") != view["baselineDate"]
                or metric["day"] != source.get(f"{metric['key']}SpecificDay")
                or metric["cycle"] != source.get(f"{metric['key']}SpecificCycle")
            ):
                return False, "週契約速覽與明細不符"
    return True, "ok"


def send_weekly_screenshot(report: dict, state: dict, token: str, chat_id: str, image: bytes | None = None) -> dict | None:
    if not report.get("changeOverview", {}).get("weeklyQuickView") or weekly_delivery_complete(state):
        return None
    ready, reason = weekly_view_is_ready(report)
    if not ready:
        raise RuntimeError(reason)
    if not image:
        shots = capture_report_screenshots(report["meta"]["date"], report=report,
                                           include_high_low=False, include_detail_sections=False, include_weekly=True)
        image = shots.get("weekly_quick_view")
    if not image:
        raise RuntimeError("週契約速覽截圖失敗，不寫入送達標記")
    report_date = report["meta"]["date"]
    result = send_telegram_document(token, chat_id, caption=f"週契約特定法人速覽（{report_date}）",
                                    filename=f"weekly-quick-view-{report_date.replace('/', '-')}.png", data=image)
    message_id = result.get("result", {}).get("message_id")
    if type(message_id) is not int or message_id <= 0:
        raise RuntimeError("週契約 Telegram 回覆不完整，不寫入送達標記")
    state.update(weeklyTelegram=True, weeklyTelegramMessageId=message_id,
                 weeklyTelegramDeliveredAt=datetime.now(TW_TZ).isoformat(timespec="seconds"))
    save_delivery_state(report_date, state)
    publish_snapshot(report_date)
    return result


def send_followup_charts(report: dict, state: dict, token: str, chat_id: str) -> list[dict]:
    """Reuse the weekly browser session but persist separate receipts for retries."""
    date = report["meta"]["date"]
    weekly = bool(report["changeOverview"].get("weeklyQuickView")) and not weekly_delivery_complete(state)
    levels = not levels_delivery_complete(state, date)
    if not weekly and not levels:
        return []
    weekly_ready, reason = weekly_view_is_ready(report) if weekly else (False, "")
    shots = capture_report_screenshots(date, report=report, include_high_low=False, include_detail_sections=False,
                                       include_weekly=weekly_ready, include_foreign_levels=levels)
    results = []
    if weekly_ready:
        result = send_weekly_screenshot(report, state, token, chat_id, image=shots.get("weekly_quick_view"))
        if result:
            results.append(result)
    if levels:
        image = shots.get("foreign_levels")
        if not image:
            raise RuntimeError("外資價位資料不完整或截圖失敗，未記錄送達")
        response = send_telegram_document(
            token, chat_id, caption=f"期貨增減（含其位置）｜待回本價位（{date}）｜30 個營業日多空分檔試算。舊約不列入當期，非實際持倉或行情預測。",
            filename=f"foreign-levels-{date.replace('/', '-')}.png", data=image,
        )
        message_id = response.get("result", {}).get("message_id")
        if type(message_id) is not int or message_id <= 0:
            raise RuntimeError("外資價位圖未取得有效送達編號")
        state.update(date=date, foreignLevelsTelegram=True, foreignLevelsTelegramMessageId=message_id,
                     foreignLevelsTelegramDeliveredAt=datetime.now(TW_TZ).isoformat(timespec="seconds"))
        save_delivery_state(date, state)
        publish_snapshot(date)
        results.append(response)
    if weekly and not weekly_ready:
        raise RuntimeError(reason)
    return results


def send_high_low_bundle(report: dict, state: dict, token: str, chat_id: str, messages: list[str], *, force: bool = False) -> list[dict]:
    if high_low_delivery_complete(state) and not force:
        return []
    date = report["meta"]["date"]
    shots = capture_report_screenshots(date, report=report, include_high_low=True, include_detail_sections=False)
    primary = shots.get("high_low_cards") or shots.get("high_low")
    if not primary or not shots.get("high_low_summary"):
        raise RuntimeError("高低點圖卡／彙整表截圖失敗，不寫入送達標記")
    saved = {} if force else state.get("highLowTelegramItems", {})
    items = {key: value for key, value in saved.items() if type(value) is int and value > 0}
    keys = [f"text_{index}" for index in range(len(messages))] + ["cards", "summary"]
    results = []

    def record(key: str, response: dict) -> None:
        message_id = response.get("result", {}).get("message_id")
        if type(message_id) is not int or message_id <= 0:
            raise RuntimeError(f"高低點 Telegram 回覆無有效送達編號：{key}")
        items[key] = message_id
        state["highLowTelegramItems"] = items
        state["highLowTelegram"] = False
        save_delivery_state(date, state)
        publish_snapshot(date)
        results.append(response)

    for index, message in enumerate(messages):
        key = f"text_{index}"
        if key not in items:
            record(key, send_telegram_message(token, chat_id, message))
    if "cards" not in items:
        record("cards", send_telegram_document(token, chat_id, caption=f"高低點對照圖卡（{date}）",
                                                filename=f"high-low-cards-{date.replace('/', '-')}.png", data=primary))
    if "summary" not in items:
        record("summary", send_telegram_document(token, chat_id, caption=f"高低點 30 日彙整表（{date}）",
                                                  filename=f"high-low-summary-{date.replace('/', '-')}.png", data=shots["high_low_summary"]))
    message_ids = [items[key] for key in keys]
    if len(message_ids) < MIN_HIGH_LOW_TELEGRAM_ITEMS:
        raise RuntimeError("高低點傳送項目未齊，不寫入完成標記")
    state.update(highLowTelegram=True, highLowTelegramItemCount=len(message_ids),
                 highLowTelegramMessageIds=message_ids,
                 highLowTelegramDeliveredAt=datetime.now(TW_TZ).isoformat(timespec="seconds"))
    save_delivery_state(date, state)
    publish_snapshot(date)
    return results


def parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def clean_secret(value: str | None, *, strip_all_spaces: bool = False) -> str:
    cleaned = (value or "").replace("\xa0", " ").strip()
    if strip_all_spaces:
        cleaned = "".join(cleaned.split())
    return cleaned


def load_telegram_token() -> str:
    env_token = os.environ.get("TELEGRAM_BOT_TOKEN")
    if env_token:
        return env_token
    config_path = Path.home() / ".openclaw" / "openclaw.json"
    config = json.loads(config_path.read_text(encoding="utf-8"))
    return config["channels"]["telegram"]["botToken"]


def split_telegram_text(text: str, limit: int = TELEGRAM_LIMIT) -> list[str]:
    chunks: list[str] = []
    remaining = text.strip()
    while remaining:
        if len(remaining) <= limit:
            chunks.append(remaining)
            break
        cut = remaining.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(remaining[:cut].strip())
        remaining = remaining[cut:].strip()
    return chunks


def decorate_telegram_text(text: str) -> str:
    """Add directional symbols for Telegram, where color cues are unavailable."""

    def signed_repl(match: re.Match[str]) -> str:
        token = match.group(0)
        numeric = token.replace(",", "")
        try:
            value = float(numeric)
        except ValueError:
            return token
        if value > 0:
            return f"▲ {token}"
        if value < 0:
            return f"▼ {token}"
        return f"■ {token}"

    text = text.replace("增加 ", "▲增加 ")
    text = text.replace("減少 ", "▼減少 ")
    text = text.replace("不變", "■不變")

    # Convert signed numbers such as +123, -456, +1.23 into symbol-prefixed text.
    text = re.sub(r"(?<![A-Za-z0-9])([+-]\d[\d,]*(?:\.\d+)?)(?![%\d])", signed_repl, text)
    return text


def format_futures_highlight_lines(items: list[str]) -> list[str]:
    def with_period(text: str) -> str:
        stripped = text.strip()
        return stripped if stripped.endswith("。") else f"{stripped}。"

    lines: list[str] = []
    for item in items:
        if not item.startswith("臺股期貨："):
            lines.append(f"- {item}")
            continue

        body = item.removeprefix("臺股期貨：")
        segments = [segment.strip() for segment in body.split("；") if segment.strip()]
        if not segments:
            lines.append(f"- {item}")
            continue

        lines.append(f"- 臺股期貨總覽：{with_period(segments[0])}")
        current_label = "總覽"
        for segment in segments[1:]:
            if "：" in segment:
                label, detail = segment.split("：", 1)
                current_label = label.strip()
                if current_label.startswith("自 ") and "起累積" in current_label:
                    lines.append(f"  總累積：{with_period(detail)}")
                else:
                    lines.append(f"  {current_label}：{with_period(detail)}")
            elif segment.startswith("自 ") and "起累積" in segment:
                lines.append(f"  總累積：{with_period(segment)}")
            elif segment.startswith("累積"):
                lines.append(f"  {current_label}累積：{with_period(segment)}")
            else:
                lines.append(f"  {with_period(segment)}")
    return lines


def format_option_highlight_lines(items: list[str]) -> list[str]:
    lines: list[str] = []
    for item in items:
        if "特定法人：" not in item:
            if "；" in item:
                parts = [part.strip() for part in item.split("；") if part.strip()]
                for idx, part in enumerate(parts):
                    prefix = "- " if idx == 0 else "  "
                    if not part.endswith("。"):
                        part = f"{part}。"
                    lines.append(f"{prefix}{part}")
            else:
                lines.append(f"- {item}")
            continue

        label, detail = item.split("特定法人：", 1)
        lines.append(f"- {label.strip()}特定法人")
        parts = [part.strip() for part in detail.split("；") if part.strip()]
        for part in parts:
            if not part.endswith("。"):
                part = f"{part}。"
            lines.append(f"  {part}")
    return lines


def format_alignment_highlight_lines(items: list[str]) -> list[str]:
    lines: list[str] = []
    for item in items:
        if "；低點對照：" not in item:
            lines.append(f"- {item}")
            continue
        head, low = item.split("；低點對照：", 1)
        if " 高點對照：" in head:
            date_text, high = head.split(" 高點對照：", 1)
            lines.append(f"- {date_text}")
            lines.append(f"  高點對照：{high.strip()}。")
            lines.append(f"  低點對照：{low.strip()}")
        else:
            lines.append(f"- {item}")
    return lines


def send_telegram_message(bot_token: str, chat_id: str, text: str) -> dict[str, object]:
    payload = urllib.parse.urlencode({"chat_id": chat_id, "text": text}).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{bot_token}/sendMessage",
        data=payload,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def _multipart_form_data(fields: dict[str, str], files: list[dict[str, object]]) -> tuple[bytes, str]:
    boundary = f"----openclawcodex{uuid.uuid4().hex}"
    lines: list[bytes] = []

    def add_line(line: str) -> None:
        lines.append(line.encode("utf-8"))

    for name, value in fields.items():
        add_line(f"--{boundary}\r\n")
        add_line(f'Content-Disposition: form-data; name="{name}"\r\n\r\n')
        add_line(f"{value}\r\n")

    for f in files:
        field_name = f["field_name"]
        filename = f["filename"]
        content_type = f.get("content_type", "application/octet-stream")
        data = f["data"]
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("file data must be bytes")
        add_line(f"--{boundary}\r\n")
        add_line(
            f'Content-Disposition: form-data; name="{field_name}"; filename="{filename}"\r\n'
        )
        add_line(f"Content-Type: {content_type}\r\n\r\n")
        lines.append(bytes(data))
        add_line("\r\n")

    add_line(f"--{boundary}--\r\n")
    body = b"".join(lines)
    return body, boundary


def send_telegram_document(bot_token: str, chat_id: str, *, caption: str, filename: str, data: bytes) -> dict[str, object]:
    body, boundary = _multipart_form_data(
        {"chat_id": chat_id, "caption": caption},
        [
            {
                "field_name": "document",
                "filename": filename,
                "content_type": "image/png",
                "data": data,
            }
        ],
    )
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{bot_token}/sendDocument",
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode("utf-8"))


def capture_report_screenshots(
    report_date: str,
    *,
    report: dict[str, object] | None = None,
    include_high_low: bool = True,
    include_detail_sections: bool = True,
    include_weekly: bool = False,
    include_foreign_levels: bool = False,
    include_option_week: bool = False,
    include_us_market: bool = False,
) -> dict[str, bytes]:
    try:
        from playwright.sync_api import sync_playwright  # type: ignore
    except Exception:
        return {}

    local_server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    local_thread = threading.Thread(target=local_server.serve_forever, daemon=True)
    local_thread.start()
    local_base_url = f"http://127.0.0.1:{local_server.server_port}"
    url = f"{local_base_url}/?date={urllib.parse.quote(report_date)}"
    if report:
        if include_foreign_levels:
            report = with_foreign_levels(report)
        if include_option_week or include_us_market:
            report = with_daily_watch(report)
        save_cached_report(cache_key(report_date, url), report)
    screenshots: dict[str, bytes] = {}

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch()
            # Higher pixel density makes small table text readable in Telegram.
            page = browser.new_page(viewport={"width": 1400, "height": 2200}, device_scale_factor=2)
            if report:
                page.route(
                    re.compile(r".*/api/report(?:\?.*)?$"),
                    lambda route: route.fulfill(
                        status=200,
                        content_type="application/json; charset=utf-8",
                        body=json.dumps(report, ensure_ascii=False),
                    ),
                )

            for attempt in range(3):
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=60_000)
                    # Tall panels scroll under the sticky navigation during element capture.
                    page.add_style_tag(content="nav.sticky { visibility: hidden !important; }")
                    if include_high_low:
                        page.locator("h4", has_text="期貨高低點 x 前五大 / 前十大特定法人單日增減對照").first.wait_for(timeout=60_000)
                        high_low_block = page.locator("div.mt-5").filter(
                            has=page.locator("h4", has_text="期貨高低點 x 前五大 / 前十大特定法人單日增減對照")
                        ).first
                        if high_low_block.count() > 0:
                            high_low_grid = high_low_block.locator("div.grid.gap-4").first
                            if high_low_grid.count() > 0:
                                cards_panel = high_low_block.locator(".high-low-cards-capture").first
                                screenshots["high_low_cards"] = (cards_panel if cards_panel.count() else high_low_grid).screenshot(type="png")
                            summary_heading = high_low_block.locator("h5", has_text="最近 30 個營業日高低點彙整表").first
                            if summary_heading.count() > 0:
                                summary_panel = summary_heading.locator("xpath=..").first
                                screenshots["high_low_summary"] = summary_panel.screenshot(type="png")
                            if not screenshots.get("high_low_cards"):
                                screenshots["high_low"] = high_low_block.screenshot(type="png")

                    if include_detail_sections:
                        page.locator("h2", has_text="C. 大額交易人未沖銷詳細版").first.wait_for(timeout=60_000)
                        page.locator("h2", has_text="D. 三大法人選擇權分契約詳細版").first.wait_for(timeout=60_000)

                        c_section = page.locator("section.section-card").filter(
                            has=page.locator("h2", has_text="C. 大額交易人未沖銷詳細版")
                        ).first
                        c_section.wait_for(timeout=30_000)
                        c_table = c_section.locator(".table-wrap").first
                        if c_table.count() > 0:
                            screenshots["c_large"] = c_table.screenshot(type="png")
                        else:
                            screenshots["c_large"] = c_section.screenshot(type="png")

                        d_section = page.locator("section.section-card").filter(
                            has=page.locator("h2", has_text="D. 三大法人選擇權分契約詳細版")
                        ).first
                        d_section.wait_for(timeout=30_000)

                        # 1) 三大法人買賣權未平倉（WantGoo-style table; default=外資）
                        inst_panel = d_section.locator("#dInstitutionPanels .d-inst-panel:not(.hidden)").first
                        if inst_panel.count() > 0:
                            screenshots["d_institutions"] = inst_panel.screenshot(type="png")
                        else:
                            inst_container = d_section.locator("#dInstitutionPanels").first
                            if inst_container.count() > 0:
                                screenshots["d_institutions"] = inst_container.screenshot(type="png")

                        # 2) 大額交易人買賣權未平倉（WantGoo-style table; default=月選）
                        large_panel = d_section.locator("#dLargeTraderPanels .d-large-panel:not(.hidden)").first
                        if large_panel.count() > 0:
                            screenshots["d_specific"] = large_panel.screenshot(type="png")
                        else:
                            large_container = d_section.locator("#dLargeTraderPanels").first
                            if large_container.count() > 0:
                                screenshots["d_specific"] = large_container.screenshot(type="png")
                    if include_weekly:
                        weekly_panel = page.locator("#weeklyQuickView")
                        weekly_panel.wait_for(timeout=30_000)
                        screenshots["weekly_quick_view"] = weekly_panel.screenshot(type="png")
                    if include_foreign_levels:
                        # A levels-only retry has no earlier screenshot to wait for the async report.
                        page.locator("#foreignLevels, #foreignLevelsError").first.wait_for(timeout=15_000)
                        panel = page.locator("#foreignLevels")
                        if panel.count() and panel.get_attribute("data-date") == report_date:
                            panel.evaluate("node => node.classList.add('is-capture')")
                            screenshots["foreign_levels"] = panel.screenshot(type="png")
                        else:
                            print("外資價位圖缺少完整 30 日資料或日期不符", flush=True)
                    for requested, selector, key in (
                        (include_option_week, "#optionWeek", "option_week"),
                        (include_us_market, "#usMarketWatch", "us_market"),
                    ):
                        if not requested:
                            continue
                        page.locator("#optionWeek, #optionWeekError, #usMarketWatch").first.wait_for(timeout=15_000)
                        panel = page.locator(selector)
                        if panel.count() != 1 or panel.get_attribute("data-date") != report_date:
                            continue
                        if key == "option_week" and panel.locator("tbody tr").count() != 16:
                            continue
                        if key == "us_market" and panel.locator("article[data-status=ok] .us-candle").count() != 150:
                            continue
                        panel.evaluate("node => node.classList.add('is-capture')")
                        screenshots[key] = panel.screenshot(type="png")
                    break
                except Exception as exc:  # noqa: BLE001
                    print(json.dumps({
                        "screenshotAttemptFailed": attempt + 1,
                        "reportDate": report_date,
                        "includeHighLow": include_high_low,
                        "includeDetailSections": include_detail_sections,
                        "error": f"{type(exc).__name__}: {exc}",
                    }, ensure_ascii=False), flush=True)
                    try:
                        page.wait_for_timeout(2000)
                        page.reload(wait_until="domcontentloaded", timeout=60_000)
                    except Exception:
                        pass
            browser.close()
    finally:
        local_server.shutdown()
        local_server.server_close()
        local_thread.join(timeout=5)

    return screenshots


def build_quick_overview(report: dict[str, object]) -> str:
    meta = report["meta"]
    overview = report["changeOverview"]
    lines = [
        f"{meta['date']} 台指籌碼速覽",
        f"完整網頁：{meta['reportUrl']}",
        f"PDF：{PUBLIC_BASE_URL}/api/report.pdf?date={meta['date']}",
    ]

    lines.extend(["", "三個營業日內重要日期"])
    if overview.get("urgentHighlights"):
        lines.extend(f"- {item}" for item in overview["urgentHighlights"])
    else:
        lines.append("- 目前三個營業日內無重要日期。")

    alignment_highlights = overview.get("highLowAlignmentHighlights") or []
    if alignment_highlights:
        lines.extend(["", "高低點 x 前五大 / 前十大特定法人單日增減"])
        lines.extend(format_alignment_highlight_lines(alignment_highlights))

    futures_highlights = overview.get("futuresOverviewHighlights") or overview.get("highlights") or []
    if futures_highlights:
        lines.extend(["", "期貨差異變動速覽"])
        lines.extend(format_futures_highlight_lines(futures_highlights))

    large_highlights = overview.get("largeTraderOverviewHighlights") or overview.get("largeTraderSummary") or []
    if large_highlights:
        lines.extend(["", "大額交易人前五大 / 前十大"])
        lines.extend(f"- {item}" for item in large_highlights)

    option_highlights = overview.get("optionOverviewHighlights") or overview.get("optionHighlights") or []
    if option_highlights:
        lines.extend(["", "選擇權分契約速覽"])
        lines.extend(format_option_highlight_lines(option_highlights))

    prediction = overview.get("prediction") or {}
    if prediction:
        lines.extend(["", "預測分析"])
        summary = prediction.get("summary")
        psychology = prediction.get("psychology")
        reasons = prediction.get("reasons") or []
        if summary:
            lines.append(f"- {summary}")
        if psychology:
            lines.append(f"- {psychology}")
        lines.extend(f"- 理由：{item}" for item in reasons)

    warning = build_important_date_warning(report)
    if warning:
        lines.extend(["", "重要日期提醒", warning])
    return decorate_telegram_text("\n".join(lines))


def build_high_low_focus_overview(report: dict[str, object], *, days: int = 3) -> str:
    meta = report["meta"]
    overview = report["changeOverview"]
    alignment_highlights = overview.get("highLowAlignmentHighlights") or []
    lines = [
        f"{meta['date']} 高低點對照速覽",
        f"完整網頁：{meta['reportUrl']}",
    ]
    current = next((row for row in overview.get("highLowAlignmentRows", []) if row.get("date") == meta["date"]), {})
    if is_rollover_settlement_day(meta["date"], current.get("largeTraderContract")):
        lines.append(f"換月基準 {current['largeTraderContract']}：特定法人增減以 0 起算，非當日無交易。")
    lines.extend(["", "三個營業日內重要日期"])
    if overview.get("urgentHighlights"):
        lines.extend(f"- {item}" for item in overview["urgentHighlights"])
    else:
        lines.append("- 目前三個營業日內無重要日期。")
    if alignment_highlights:
        lines.extend(["", "高低點 x 前五大 / 前十大特定法人單日增減"])
        lines.extend(format_alignment_highlight_lines(alignment_highlights[:days]))
    return decorate_telegram_text("\n".join(lines))


def build_important_date_warning(report: dict[str, object]) -> str:
    section = report.get("importantDates", {})
    rows = section.get("rows", [])
    stale = [
        row for row in rows
        if row.get("sourceTitle") == "BLS" and row.get("status") not in {"官方排程"}
    ]
    if not stale:
        return ""
    titles = "、".join(row.get("title", "") for row in stale)
    return f"注意：{titles} 的 BLS 年度排程尚未更新，需補新年度官方日期。"


def send_email(report: dict[str, object], pdf_data: bytes) -> str:
    env = parse_dotenv(Path.home() / "yt_digest" / ".env")
    user = clean_secret(os.environ.get("GMAIL_USER") or env["GMAIL_USER"])
    password = clean_secret(os.environ.get("GMAIL_APP_PASSWORD") or env["GMAIL_APP_PASSWORD"], strip_all_spaces=True)
    to_addr = clean_secret(os.environ.get("GMAIL_TO") or env["GMAIL_TO"])
    report_date = report["meta"]["date"]
    page_url = report["meta"]["reportUrl"]
    pdf_url = f"{PUBLIC_BASE_URL}/api/report.pdf?date={report_date}"

    msg = EmailMessage()
    high_low_focus = build_high_low_focus_overview(report)
    quick_overview = build_quick_overview(report)
    email_body = "\n\n".join([
        high_low_focus,
        quick_overview,
        "完整文字版",
        report["email"],
        f"完整網頁：{page_url}",
        f"PDF 下載：{pdf_url}",
    ])

    msg["Subject"] = f"{report_date} 台指期權籌碼速覽與完整報告"
    msg["From"] = user
    msg["To"] = to_addr
    msg.set_content(email_body)
    msg.add_attachment(
        pdf_data,
        maintype="application",
        subtype="pdf",
        filename=f"{report_date.replace('/', '-')}-taifex-report.pdf",
    )

    context = ssl.create_default_context()
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, context=context) as smtp:
        smtp.login(user, password)
        smtp.send_message(msg)
    return to_addr


def publish_snapshot(report_date: str) -> str:
    try:
        result = subprocess.run(
            ["python3", "publish_snapshot.py", "--date", report_date.replace("/", "-")],
            cwd=Path(__file__).resolve().parent,
            capture_output=True,
            text=True,
            check=True,
        )
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "no subprocess diagnostics")[-6000:]
        detail = re.sub(r"https://[^/\s@]+@", "https://[redacted]@", detail)
        detail = re.sub(r"(?:gh[pousr]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+)", "[redacted]", detail)
        raise RuntimeError(f"Snapshot publication failed for {report_date}:\n{detail}") from exc
    return (result.stdout or "").strip()


def report_is_ready(
    report: dict[str, object],
    *,
    mode: str = "full",
    expected_date: str | None = None,
) -> tuple[bool, str]:
    meta = report.get("meta", {})
    if expected_date:
        if meta.get("fallbackReason"):
            return False, f"{expected_date} snapshot 尚未完成，現在是 fallback 資料"
        actual_date = str(meta.get("date", ""))
        if actual_date != expected_date:
            return False, f"{expected_date} 尚未發布，報告日期仍為 {actual_date or '缺資料'}"

    tables = report.get("tables", {})
    overview = report.get("changeOverview", {})
    for key in ["A", "B", "C", "D"]:
        section = tables.get(key, {})
        section_date = str(section.get("date", ""))
        if expected_date and section_date and section_date != expected_date:
            return False, f"{key} 表實際日期仍為 {section_date}，不是 {expected_date}"
        rows = section.get("rows", [])
        if not rows:
            return False, f"{key} 缺少 rows"
        if key == "B":
            oi_fields = ("oiLongQty", "oiShortQty", "oiNetQty")
            if not any(any(int(row.get(field) or 0) != 0 for field in oi_fields) for row in rows):
                return False, "B 表未平倉全部為 0，資料尚未完整"
        if key == "D":
            oi_fields = ("oiLongQty", "oiShortQty", "oiNetQty")
            if not any(any(int(row.get(field) or 0) != 0 for field in oi_fields) for row in rows):
                return False, "D 表選擇權未平倉全部為 0，資料尚未完整"
    alignment_rows = overview.get("highLowAlignmentRows", [])
    alignment_highlights = overview.get("highLowAlignmentHighlights", [])
    if not alignment_rows or not alignment_highlights:
        return False, "高低點對照速覽尚未補齊"
    if expected_date:
        first_alignment_date = str((alignment_rows[0] or {}).get("date", ""))
        if first_alignment_date and first_alignment_date != expected_date:
            return False, f"高低點對照最新日期仍為 {first_alignment_date}，不是 {expected_date}"

    summary_rows = overview.get("highLowAlignmentSummaryRows", [])
    if not summary_rows:
        return False, "高低點彙整表尚未補齊"
    high_low_required_fields = (
        "futuresHigh",
        "futuresLow",
        "futuresBuyTop5SpecificQty",
        "futuresSellTop5SpecificQty",
        "futuresBuyTop10SpecificQty",
        "futuresSellTop10SpecificQty",
        "futuresBuyTop5SpecificDay",
        "futuresSellTop5SpecificDay",
        "futuresBuyTop10SpecificDay",
        "futuresSellTop10SpecificDay",
        "futuresBuyTop5SpecificCycle",
        "futuresSellTop5SpecificCycle",
        "futuresBuyTop10SpecificCycle",
        "futuresSellTop10SpecificCycle",
        "foreignFuturesBuyCycle",
        "foreignFuturesSellCycle",
        "foreignFuturesBuyDay",
        "foreignFuturesSellDay",
        "foreignFuturesNetDay",
        "callBuyTop5SpecificDay",
        "callSellTop5SpecificDay",
        "putBuyTop5SpecificDay",
        "putSellTop5SpecificDay",
        "callBuyTop10SpecificDay",
        "callSellTop10SpecificDay",
        "putBuyTop10SpecificDay",
        "putSellTop10SpecificDay",
        "foreignCallBuyDay",
        "foreignCallSellDay",
        "foreignPutBuyDay",
        "foreignPutSellDay",
        "foreignCallNetDay",
        "foreignPutNetDay",
        "highPointFuturesShortTotal",
        "lowPointFuturesLongTotal",
    )
    rows_to_check = list(alignment_rows[:1])
    if summary_rows:
        rows_to_check.extend(summary_rows[:1])
    for row in rows_to_check:
        date_text = str(row.get("date") or "缺日期")
        for field in high_low_required_fields:
            if row.get(field) is None:
                return False, f"高低點對照 {date_text} 缺少 {field}"

    if expected_date and summary_rows:
        summary = summary_rows[0]
        if str(summary.get("date") or "") != expected_date:
            return False, f"高低點彙整最新日期仍為 {summary.get('date') or '缺資料'}，不是 {expected_date}"

        def require_equal(label: str, actual: object, expected: object) -> tuple[bool, str] | None:
            if actual != expected:
                return False, f"{label} 勾稽不符：高低點 {actual}，來源表 {expected}"
            return None

        monthly_large = next(
            (row for row in tables.get("C", {}).get("rows", []) if row.get("contractType") == "monthly"),
            None,
        )
        if not monthly_large:
            return False, "C 表缺少月契約大額交易人資料"
        for summary_field, source_field in (
            ("futuresBuyTop5SpecificQty", "longTop5SpecificQty"),
            ("futuresSellTop5SpecificQty", "shortTop5SpecificQty"),
            ("futuresBuyTop10SpecificQty", "longTop10SpecificQty"),
            ("futuresSellTop10SpecificQty", "shortTop10SpecificQty"),
        ):
            mismatch = require_equal(
                summary_field,
                summary.get(summary_field),
                monthly_large.get(source_field),
            )
            if mismatch:
                return mismatch

        foreign_future = next(
            (
                row for row in tables.get("B", {}).get("rows", [])
                if row.get("product") == "臺股期貨" and row.get("institution") == "外資"
            ),
            None,
        )
        if not foreign_future:
            return False, "B 表缺少外資臺股期貨資料"
        for summary_field, source_field in (
            ("foreignFuturesBuyDay", "dayChangeOiLongQty"),
            ("foreignFuturesSellDay", "dayChangeOiShortQty"),
            ("foreignFuturesNetDay", "dayChangeOiNetQty"),
        ):
            mismatch = require_equal(
                summary_field,
                summary.get(summary_field),
                foreign_future.get(source_field),
            )
            if mismatch:
                return mismatch

        option_rows = tables.get("D", {}).get("rows", [])
        for side, prefix in (("call", "foreignCall"), ("put", "foreignPut")):
            foreign_option = next(
                (
                    row for row in option_rows
                    if row.get("institution") == "外資" and row.get("optionSide") == side
                ),
                None,
            )
            if not foreign_option:
                return False, f"D 表缺少外資 {side} 資料"
            for suffix, source_field in (
                ("BuyDay", "dayChangeOiLongQty"),
                ("SellDay", "dayChangeOiShortQty"),
                ("NetDay", "dayChangeOiNetQty"),
            ):
                summary_field = f"{prefix}{suffix}"
                mismatch = require_equal(
                    summary_field,
                    summary.get(summary_field),
                    foreign_option.get(source_field),
                )
                if mismatch:
                    return mismatch

        arithmetic_checks = {
            "futuresSpecificNetDay": int(summary.get("futuresBuyTop10SpecificDay") or 0)
            - int(summary.get("futuresSellTop10SpecificDay") or 0),
            "callSpecificNetDay": int(summary.get("callBuyTop10SpecificDay") or 0)
            - int(summary.get("callSellTop10SpecificDay") or 0),
            "putSpecificNetDay": int(summary.get("putBuyTop10SpecificDay") or 0)
            - int(summary.get("putSellTop10SpecificDay") or 0),
            "highPointFuturesShortTotal": int(summary.get("futuresSellTop10SpecificDay") or 0)
            + int(summary.get("foreignFuturesSellDay") or 0),
            "lowPointFuturesLongTotal": int(summary.get("futuresBuyTop10SpecificDay") or 0)
            + int(summary.get("foreignFuturesBuyDay") or 0),
        }
        for field, expected in arithmetic_checks.items():
            mismatch = require_equal(field, summary.get(field), expected)
            if mismatch:
                return mismatch

        for field in high_low_required_fields:
            mismatch = require_equal(
                f"圖卡與彙整表 {field}", alignment_rows[0].get(field), summary.get(field)
            )
            if mismatch:
                return mismatch

    if mode == "full":
        charts = tables.get("E", {}).get("charts", [])
        if len(charts) < 3:
            return False, "E 支撐壓力圖不足 3 張"
        g_rows = tables.get("G", {}).get("rows", [])
        if not g_rows:
            return False, "G PCR 無資料"
    return True, "ok"


def taifex_source_is_ready(expected_date: str, *, include_option_oi: bool = False) -> tuple[bool, str]:
    def table_has_nonzero_values(html: str, token: str, columns: tuple[int, ...]) -> bool:
        table = find_table(parse_tables(html), token)
        for row in table:
            for column in columns:
                try:
                    value = to_int(row[column]) if column < len(row) else 0
                except ValueError:
                    continue
                if value != 0:
                    return True
        return False

    checks = [
        (
            "三大法人期貨",
            "/cht/3/futContractsDateExcel",
            {"queryType": "1", "queryDate": expected_date, "commodityId": ""},
            ("臺股期貨", (9, 11, 13)),
        ),
        (
            "三大法人選擇權",
            "/cht/3/callsAndPutsDate",
            {"queryType": "1", "queryDate": expected_date, "commodityId": "TXO"},
            ("商品 名稱", (10, 12, 14)),
        ),
        (
            "TX 日行情",
            "/cht/3/futDailyMarketExcel",
            {
                "queryType": "2",
                "marketCode": "0",
                "commodity_id": "TX",
                "commodity_id2": "",
                "queryDate": expected_date,
            },
            None,
        ),
    ]
    if include_option_oi:
        checks.append(("OI 增減", "/cht/7/dailyIndOptChgData", {"queryDate": expected_date}, None))
    for label, path, data, nonzero_check in checks:
        try:
            html = request_html(TAIFEX, path, data)
        except Exception as exc:  # noqa: BLE001
            return False, f"{label} 檢查失敗：{type(exc).__name__}: {exc}"
        if expected_date not in html:
            return False, f"{label} 尚未回 {expected_date}"
        if nonzero_check:
            token, columns = nonzero_check
            try:
                if not table_has_nonzero_values(html, token, columns):
                    return False, f"{label} 未平倉仍全為 0，資料尚未完整"
            except Exception as exc:  # noqa: BLE001
                return False, f"{label} 完整性檢查失敗：{type(exc).__name__}: {exc}"
    return True, "ok"


def build_ready_report(expected_date: str, report_url: str, *, fast: bool, attempts: int,
                       retry_delay: int, defer_unready: bool) -> dict | None:
    history = {}
    saw_ready_source = False
    reason = "unknown"
    core_only = fast and os.environ.get("DEFER_OPTION_DETAILS") == "1"
    for index in range(attempts):
        with (fast_fetch_attempt(expected_date, history) if fast else nullcontext()) as scope:
            source_ready, reason = taifex_source_is_ready(expected_date, include_option_oi=not core_only)
            if source_ready:
                saw_ready_source = True
                try:
                    started = time.monotonic()
                    report, _ = cached_report(expected_date, report_url, force_refresh=True, fast_build=fast)
                    # Weekly validation belongs to send_weekly_screenshot, after the high/low receipts.
                    ready, reason = report_is_ready(report, mode="minimal", expected_date=expected_date)
                    print(json.dumps({
                        "date": report["meta"]["date"], "reportBuildSeconds": round(time.monotonic() - started, 2),
                        "reusedPageReads": scope.page_hits if scope else 0,
                        "reusedHistoricalFetches": scope.history_hits if scope else 0,
                    }), flush=True)
                    if ready:
                        return report
                    history.clear()
                except Exception as exc:
                    if not isinstance(exc, (TimeoutError, ConnectionError, urllib.error.URLError)):
                        history.clear()
                    reason = f"完整報告建立失敗：{type(exc).__name__}: {exc}"
        if index + 1 < attempts:
            print(json.dumps({"waiting": True, "attempt": index + 1, "attempts": attempts,
                              "expectedDate": expected_date, "reason": reason,
                              "retryDelaySeconds": retry_delay}, ensure_ascii=False), flush=True)
            time.sleep(retry_delay)
    if defer_unready and not saw_ready_source and datetime.now(TW_TZ).time() < datetime_time(17, 45):
        print(json.dumps({"date": expected_date, "sourceReady": False, "reason": reason}, ensure_ascii=False))
        return None
    raise RuntimeError(f"無法建立報表：{reason}")


def resume_fast_report(expected_date: str) -> dict | None:
    """Resume an interrupted send from the same validated, published inputs."""
    state = load_delivery_state(expected_date)
    if not isinstance(state, dict) or (state and state.get("date") != expected_date):
        return None
    if (high_low_delivery_complete(state) and weekly_delivery_complete(state)
            and levels_delivery_complete(state, expected_date) and watch_delivery_complete(state, expected_date)):
        return None
    items = state.get("highLowTelegramItems")
    partial = isinstance(items, dict) and any(
        type(items.get(key)) is int and items[key] > 0 for key in ("text_0", "cards", "summary")
    )
    # A checkout can already have a complete snapshot before the first receipt.
    if not partial and not high_low_delivery_complete(state) and os.environ.get("DEFER_OPTION_DETAILS") != "1":
        return None
    try:
        path, _ = snapshot_paths(expected_date)
        report = json.loads(path.read_text(encoding="utf-8"))
        ready, _ = report_is_ready(report, mode="minimal", expected_date=expected_date)
        if (ready and weekly_view_is_ready(report)[0]
                and (levels_delivery_complete(state, expected_date)
                     or with_foreign_levels(report)["changeOverview"]["foreignLevels"].get("date") == expected_date)):
            return report
    except (OSError, ValueError, KeyError, AttributeError, IndexError, TypeError):
        pass
    return None


def send_daily_watch(date: str) -> None:
    """Run only under the serialized fast workflow, after the original four charts."""
    state = load_delivery_state(date)
    pending = [key for key in WATCH_KEYS if not watch_received(state, date, key)]
    if not pending:
        return
    if (state.get("date") != date or not high_low_delivery_complete(state)
            or not weekly_delivery_complete(state) or not levels_delivery_complete(state, date)):
        raise RuntimeError("原有四張圖仍待送達")
    path, _ = snapshot_paths(date)
    report = json.loads(path.read_text(encoding="utf-8"))
    ready, reason = report_is_ready(report, mode="minimal", expected_date=date)
    if not ready:
        raise RuntimeError(reason)
    report = with_daily_watch(report)
    weekly, market = report["optionWeek"], report["usMarket"]
    need_week = "optionWeek" in pending and not weekly.get("error")
    need_us = "usMarket" in pending
    if need_us and not market_ready(market, date):
        try:
            market = merge_market(date, market, get_us_market(date))
            # A partial update is useful on the site but has no delivery receipt.
            market_path(date).write_text(json.dumps(market, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
            report["usMarket"] = market
        except (ValueError, OSError, TypeError, KeyError, RuntimeError) as exc:
            print(f"美股日線待重試 {type(exc).__name__}", flush=True)
            market = report["usMarket"] or {"instruments": {}}
    render_us = need_us and market_ready(market, date)
    shots = capture_report_screenshots(
        date, report=report, include_high_low=False, include_detail_sections=False,
        include_option_week=need_week, include_us_market=render_us,
    ) if need_week or render_us else {}
    token, chat_id = load_telegram_token(), os.environ.get("TELEGRAM_CHAT_ID", DEFAULT_TELEGRAM_CHAT_ID)
    for key in pending:
        if key == "optionWeek":
            if not need_week:
                continue
            image = shots.get("option_week")
            filename = "option-week"
            caption = f"{date} 台指選擇權｜外資、自營商、投信與合計 · BC、SC、BP、SP 五日未平倉增減（口）"
        else:
            image = shots.get("us_market")
            filename = "us-market"
            if not render_us:
                continue
            quotes = market["instruments"]
            tsm, vix = quotes["TSM"], quotes["VIX"]
            caption = (f"{date} 美股觀察｜美東 {tsm['date']} 收盤\n"
                       f"台積電 ADR　{tsm['bars'][-1]['close']:.2f} 美元 · {tsm['signal']}\n"
                       f"VIX　{vix['bars'][-1]['close']:.2f} · {vix['signal']}（第 {vix['percentile60']:.1f} 百分位）\n"
                       "SOX、那斯達克綜合、S&P 500 近 30 根日 K")
        if not image:
            continue
        result = send_telegram_document(token, chat_id, caption=caption,
                                        filename=f"{filename}-{date.replace('/', '-')}.png", data=image)
        message_id = result.get("result", {}).get("message_id")
        if type(message_id) is not int or message_id <= 0:
            raise RuntimeError(f"{key} 未取得有效 Telegram 回執")
        state[key + "Telegram"] = True
        state[key + "TelegramMessageId"] = message_id
        state[key + "TelegramDeliveredAt"] = datetime.now(TW_TZ).isoformat(timespec="seconds")
        save_delivery_state(date, state)
        publish_snapshot(date)
        print(json.dumps({"date": date, "chart": key, "messageId": message_id}), flush=True)
    if not watch_delivery_complete(state, date):
        publish_snapshot(date)
        missing = [key for key in pending if not watch_received(state, date, key)]
        status = {k: market["instruments"].get(k, {}).get("status") for k in SYMBOLS} if need_us else {}
        raise RuntimeError(f"尚待補送 {missing}。{weekly.get('error', '')} 美股狀態 {status}")


def publish_option_details(expected_date: str) -> None:
    """Finish today's published snapshot only after Telegram accepted the charts."""
    path, _ = snapshot_paths(expected_date)
    report = json.loads(path.read_text(encoding="utf-8"))
    if not report["meta"].get("optionDetailsPending"):
        return
    state = load_delivery_state(expected_date)
    if (state.get("date") != expected_date or not high_low_delivery_complete(state)
            or not weekly_delivery_complete(state) or not levels_delivery_complete(state, expected_date)):
        raise RuntimeError("高低點、週契約或外資價位回執不完整")
    with fast_fetch_attempt(expected_date, {}):
        complete_option_details(expected_date, report, fast_build=True)
    ready, reason = report_is_ready(report, mode="full", expected_date=expected_date)
    if not ready:
        raise ValueError(reason)
    save_snapshot(expected_date, report)
    print(publish_snapshot(expected_date), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Send the daily TAIFEX snapshot, Telegram summary, and email.")
    parser.add_argument("--date", help="Target report date in YYYY/MM/DD. Defaults to latest available business day.")
    parser.add_argument("--chat-id", default=os.environ.get("TELEGRAM_CHAT_ID", DEFAULT_TELEGRAM_CHAT_ID), help="Telegram chat id.")
    parser.add_argument("--quick-only", action="store_true", help="Only send the quick overview and C/D screenshots (no full text, no email).")
    parser.add_argument("--high-low-only", action="store_true", help="Only send the high/low overview and high/low screenshots.")
    parser.add_argument("--defer-unready-source", action="store_true", help="In snapshot mode, defer an early unpublished release without sending.")
    parser.add_argument("--force-high-low-resend", action="store_true", help="Resend high/low Telegram items even when delivery is already marked complete.")
    parser.add_argument("--snapshot-only", action="store_true", help="Only build and publish the JSON snapshot for the public site.")
    parser.add_argument("--max-retries", type=int, default=int(os.environ.get("REPORT_MAX_RETRIES", str(DEFAULT_MAX_RETRIES))), help="Max retries when the report is not ready.")
    parser.add_argument("--retry-delay", type=int, default=int(os.environ.get("REPORT_RETRY_DELAY_SECONDS", str(DEFAULT_RETRY_DELAY_SECONDS))), help="Retry delay in seconds when the report is not ready.")
    args = parser.parse_args()
    if args.defer_unready_source and not args.snapshot_only:
        parser.error("--defer-unready-source requires --snapshot-only")

    requested_date = args.date
    expected_date = requested_date or latest_business_day()
    if not requested_date:
        expected_day = datetime.strptime(expected_date, "%Y/%m/%d").date()
        now_tw = datetime.now(TW_TZ)
        if now_tw.date() == expected_day and now_tw.time() < datetime_time(15, 0):
            print(json.dumps({
                "date": expected_date,
                "skipped": True,
                "reason": "before_taifex_15_00_release",
                "nowTaipei": now_tw.isoformat(timespec="seconds"),
            }, ensure_ascii=False))
            return
    if (
        not args.snapshot_only
        and not args.force_high_low_resend
        and os.environ.get("SKIP_EXISTING_DAILY_PUSH", "1") == "1"
    ):
        json_path, _ = snapshot_paths(expected_date)
        if json_path.exists():
            delivery_state = load_delivery_state(expected_date)
            try:
                existing_report = json.loads(json_path.read_text(encoding="utf-8"))
                existing_ready, existing_reason = report_is_ready(
                    existing_report,
                    mode="minimal",
                    expected_date=expected_date,
                )
            except Exception as exc:  # noqa: BLE001
                existing_ready = False
                existing_reason = f"existing_snapshot_invalid: {type(exc).__name__}: {exc}"
            if (
                existing_ready
                and delivery_state.get("complete") is True
                and high_low_delivery_complete(delivery_state)
                and levels_delivery_complete(delivery_state, expected_date)
                and (not existing_report.get("changeOverview", {}).get("weeklyQuickView") or weekly_delivery_complete(delivery_state))
            ):
                print(json.dumps({
                    "date": expected_date,
                    "skipped": True,
                    "reason": "daily_delivery_already_complete",
                }, ensure_ascii=False))
                return
            print(json.dumps({
                "date": expected_date,
                "skipped": False,
                "reason": "daily_delivery_incomplete",
                "detail": existing_reason if not existing_ready else delivery_state,
            }, ensure_ascii=False), flush=True)

    report_url = f"{PUBLIC_BASE_URL}/?date={requested_date}" if requested_date else PUBLIC_BASE_URL
    attempts = args.max_retries + 1
    report = None
    if not args.snapshot_only:
        json_path, _ = snapshot_paths(expected_date)
        if json_path.exists():
            existing_report = {}
            try:
                existing_report = json.loads(json_path.read_text(encoding="utf-8"))
                existing_ready, existing_reason = report_is_ready(
                    existing_report,
                    mode="minimal",
                    expected_date=expected_date,
                )
            except Exception as exc:  # noqa: BLE001
                existing_ready = False
                existing_reason = f"existing_snapshot_invalid: {type(exc).__name__}: {exc}"
            existing_is_fast = existing_report.get("meta", {}).get("buildMode") == "fast"
            can_reuse_fast = args.high_low_only or args.quick_only
            if existing_ready and (not existing_is_fast or can_reuse_fast):
                report = existing_report
                print(json.dumps({
                    "date": expected_date,
                    "usingExistingSnapshot": True,
                    "mode": "highLowOnly" if args.high_low_only else "delivery",
                }, ensure_ascii=False), flush=True)

    if args.defer_unready_source:
        report = resume_fast_report(expected_date)
        if report is not None:
            print(json.dumps({"date": expected_date, "resumingVerifiedSnapshot": True}), flush=True)
    if report is None:
        report = build_ready_report(expected_date, report_url, fast=args.snapshot_only, attempts=attempts,
                                    retry_delay=args.retry_delay, defer_unready=args.defer_unready_source)
        if report is None:
            if args.defer_unready_source and os.environ.get("GITHUB_OUTPUT"):
                with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
                    print("ready=false", file=output)
            return
    # A delayed full refresh must not replace an already reconciled evening revision.
    from wantgoo_reconcile import apply_saved_reference
    report = apply_saved_reference(report)
    ready, last_reason = report_is_ready(report, mode="minimal", expected_date=expected_date)
    if not ready:
        raise RuntimeError(f"核心表格仍未完整：{last_reason}")

    # Save and publish the JSON snapshot first so the public site has today's data
    # before screenshots, PDF generation, or email delivery can delay the full run.
    early_publish_result = "skipped_high_low_only"
    if not args.high_low_only:
        save_snapshot(report["meta"]["date"], report)
        early_publish_result = publish_snapshot(report["meta"]["date"])

    if args.snapshot_only:
        if args.defer_unready_source and os.environ.get("GITHUB_OUTPUT"):
            with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
                print("ready=true", file=output)
        print(json.dumps({
            "date": report["meta"]["date"],
            "snapshotOnly": True,
            "publishResult": early_publish_result,
        }, ensure_ascii=False))
        return

    delivery_state = load_delivery_state(report["meta"]["date"])
    token = load_telegram_token()
    high_low_focus = build_high_low_focus_overview(report)
    high_low_messages = split_telegram_text(high_low_focus)

    results = send_high_low_bundle(report, delivery_state, token, args.chat_id, high_low_messages,
                                    force=args.force_high_low_resend)

    results.extend(send_followup_charts(report, delivery_state, token, args.chat_id))

    if args.high_low_only:
        print(json.dumps({
            "date": report["meta"]["date"],
            "telegramMessages": len(results),
            "telegramMessageIds": [item.get("result", {}).get("message_id") for item in results],
            "highLowOnly": True,
        }, ensure_ascii=False))
        return

    if delivery_state.get("detailTelegram") is not True:
        quick_messages = split_telegram_text(build_quick_overview(report))
        for message in quick_messages:
            results.append(send_telegram_message(token, args.chat_id, message))

        # Attach C/D screenshots after the high/low card has already gone out.
        shots = capture_report_screenshots(
            report["meta"]["date"],
            report=report,
            include_high_low=False,
            include_detail_sections=True,
        )
        if shots.get("c_large"):
            results.append(
                send_telegram_document(
                    token,
                    args.chat_id,
                    caption=f"C. 期貨大額多空未平倉（{report['meta']['date']}）",
                    filename=f"c-large-{report['meta']['date'].replace('/', '-')}.png",
                    data=shots["c_large"],
                )
            )
        if shots.get("d_institutions"):
            results.append(
                send_telegram_document(
                    token,
                    args.chat_id,
                    caption=f"D. 三大法人買賣權未平倉（{report['meta']['date']}）",
                    filename=f"d-institutions-{report['meta']['date'].replace('/', '-')}.png",
                    data=shots["d_institutions"],
                )
            )
        if shots.get("d_specific"):
            results.append(
                send_telegram_document(
                    token,
                    args.chat_id,
                    caption=f"D. 選擇權特定法人表（{report['meta']['date']}）",
                    filename=f"d-specific-{report['meta']['date'].replace('/', '-')}.png",
                    data=shots["d_specific"],
                )
            )
        delivery_state["detailTelegram"] = True
        save_delivery_state(report["meta"]["date"], delivery_state)
        publish_snapshot(report["meta"]["date"])

    if args.quick_only:
        print(json.dumps({
            "date": report["meta"]["date"],
            "telegramMessages": len(results),
            "telegramMessageIds": [item.get("result", {}).get("message_id") for item in results],
            "quickOnly": True,
        }, ensure_ascii=False))
        return

    pdf_data = build_report_pdf(report)
    save_snapshot(report["meta"]["date"], report, pdf_data)
    pdf_publish_result = publish_snapshot(report["meta"]["date"])

    # Full Telegram text is optional. By default, avoid sending the older text-only
    # complete-report format after the new overview screenshots.
    send_full_telegram = os.environ.get("SEND_FULL_TELEGRAM", "0") == "1"
    full_messages = split_telegram_text(decorate_telegram_text(report["telegram"])) if send_full_telegram else []
    for message in full_messages:
        results.append(send_telegram_message(token, args.chat_id, message))

    email_to = None
    if delivery_state.get("email") is not True:
        email_to = send_email(report, pdf_data)
        delivery_state["email"] = True
    delivery_state["complete"] = bool(
        high_low_delivery_complete(delivery_state)
        and levels_delivery_complete(delivery_state, expected_date)
        and (not report.get("changeOverview", {}).get("weeklyQuickView") or weekly_delivery_complete(delivery_state))
        and delivery_state.get("detailTelegram") is True
        and delivery_state.get("email") is True
    )
    save_delivery_state(report["meta"]["date"], delivery_state)
    delivery_publish_result = publish_snapshot(report["meta"]["date"])

    print(json.dumps({
        "date": report["meta"]["date"],
        "telegramMessages": len(results),
        "telegramMessageIds": [item.get("result", {}).get("message_id") for item in results],
        "sentFullTelegram": send_full_telegram,
        "emailTo": email_to,
        "publishResult": early_publish_result,
        "pdfPublishResult": pdf_publish_result,
        "deliveryPublishResult": delivery_publish_result,
        "deliveryState": delivery_state,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
