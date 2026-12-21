#!/usr/bin/env python3
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, time as datetime_time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from taifex_calendar import is_business_day
from foreign_levels import levels_delivery_complete
from daily_watch import watch_delivery_complete


REPO = os.environ.get("GITHUB_REPOSITORY", "j1984001-max/taifex-report-dashboard")
WORKFLOW_ID = "high-low-fast-push.yml"
PUBLIC_DASHBOARD_URL = os.environ.get(
    "PUBLIC_DASHBOARD_URL",
    "https://taifex-report-dashboard.onrender.com",
).rstrip("/")
TAIPEI = ZoneInfo("Asia/Taipei")
ACTIVE_RUN_STATES = {"queued", "in_progress", "waiting", "requested", "pending"}
MIN_HIGH_LOW_TELEGRAM_ITEMS = 3
LAST_DASHBOARD_WARM_AT: datetime | None = None


def request_json(url: str, *, token: str = "", data: dict[str, object] | None = None) -> object:
    headers = {
        "Accept": "application/vnd.github+json",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "User-Agent": "taifex-high-low-standby",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
        headers["X-GitHub-Api-Version"] = "2022-11-28"
    encoded = None
    if data is not None:
        headers["Content-Type"] = "application/json"
        encoded = json.dumps(data).encode("utf-8")
    request = urllib.request.Request(url, data=encoded, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        body = response.read()
    return json.loads(body.decode("utf-8")) if body else {}


def prearmed_window(now: datetime, target_date: str) -> bool:
    return (now.strftime("%Y/%m/%d") == target_date and is_business_day(now)
            and datetime_time(13, 45) <= now.time() < datetime_time(16, 31))


def morning_wait(now: datetime) -> bool:
    return is_business_day(now) and 8 <= now.hour < 10


def cloudflare_cron_is_degraded() -> bool:
    try:
        payload = request_json("https://www.cloudflarestatus.com/api/v2/incidents/unresolved.json")
        incidents = payload.get("incidents", []) if isinstance(payload, dict) else []
        return any(
            "cron trigger" in str(incident.get("name", "")).lower()
            and incident.get("status") not in {"resolved", "completed"}
            for incident in incidents
        )
    except Exception as exc:  # noqa: BLE001
        print(f"Cloudflare status unavailable; enabling standby: {type(exc).__name__}: {exc}", flush=True)
        return True


def delivery_is_complete(report_date: str, *, observed: dict | None = None) -> bool:
    slug = report_date.replace("/", "-")
    url = (
        f"https://raw.githubusercontent.com/{REPO}/main/snapshots/{slug}.delivery.json"
        f"?cache_bust={time.time_ns()}"
    )
    try:
        payload = request_json(url)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise
    if not isinstance(payload, dict):
        return False
    message_ids = payload.get("highLowTelegramMessageIds")
    core_complete = bool(
        payload.get("date") == report_date
        and payload.get("highLowTelegram") is True
        and isinstance(message_ids, list)
        and len(message_ids) >= MIN_HIGH_LOW_TELEGRAM_ITEMS
        and payload.get("highLowTelegramItemCount") == len(message_ids)
        and all(type(message_id) is int and message_id > 0 for message_id in message_ids)
    )
    if not core_complete or not levels_delivery_complete(payload, report_date):
        return False
    if (payload.get("weeklyTelegram") is True and type(payload.get("weeklyTelegramMessageId")) is int
            and payload["weeklyTelegramMessageId"] > 0):
        complete = watch_delivery_complete(payload, report_date)
        if observed is not None:
            observed["watchOnlyPending"] = not complete
        return complete
    if not watch_delivery_complete(payload, report_date):
        return False
    snapshot = request_json(f"https://raw.githubusercontent.com/{REPO}/main/snapshots/{slug}.json"
                            f"?cache_bust={time.time_ns()}")
    return (snapshot.get("meta", {}).get("date") == report_date
            and not snapshot.get("changeOverview", {}).get("weeklyQuickView"))


def fast_push_is_running(token: str) -> bool:
    payload = request_json(
        f"https://api.github.com/repos/{REPO}/actions/workflows/{WORKFLOW_ID}/runs"
        "?branch=main&per_page=10",
        token=token,
    )
    runs = payload.get("workflow_runs", []) if isinstance(payload, dict) else []
    return any(run.get("status") in ACTIVE_RUN_STATES for run in runs)


def dispatch_fast_push(token: str, report_date: str, reason: str) -> None:
    request_json(
        f"https://api.github.com/repos/{REPO}/actions/workflows/{WORKFLOW_ID}/dispatches",
        token=token,
        data={
            "ref": "main",
            "inputs": {
                "trigger_reason": reason,
                "report_date": report_date,
            },
        },
    )
    print(json.dumps({"dispatched": report_date, "reason": reason}, ensure_ascii=False), flush=True)


def check_missing_delivery(token: str, now: datetime) -> str:
    if not is_business_day(now) or not 15 <= now.hour < 19:
        return "Outside same-day delivery window."
    day = now.strftime("%Y/%m/%d")
    if delivery_is_complete(day):
        return f"Already delivered: {day}"
    if fast_push_is_running(token):
        return f"Already running: {day}"
    dispatch_fast_push(token, day, "high-low-watchdog")
    return f"Dispatched: {day}"


def maybe_warm_public_dashboard(report_date: str) -> None:
    global LAST_DASHBOARD_WARM_AT
    now = datetime.now(TAIPEI)
    if now.time() < datetime_time(14, 40):
        return
    if LAST_DASHBOARD_WARM_AT and now - LAST_DASHBOARD_WARM_AT < timedelta(minutes=4):
        return
    LAST_DASHBOARD_WARM_AT = now
    url = f"{PUBLIC_DASHBOARD_URL}/api/report?{urllib.parse.urlencode({'date': report_date})}"
    request = urllib.request.Request(
        url,
        method="HEAD",
        headers={"Cache-Control": "no-cache", "User-Agent": "taifex-dashboard-prewarm"},
    )
    started = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            status = response.status
        print(
            json.dumps(
                {
                    "dashboardWarm": True,
                    "status": status,
                    "seconds": round(time.monotonic() - started, 2),
                    "checkedAt": now.isoformat(timespec="seconds"),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"Dashboard warm-up failed; will retry: {type(exc).__name__}: {exc}", flush=True)


def keep_dashboard_warm_until(target: datetime, report_date: str) -> None:
    while datetime.now(TAIPEI) < target:
        maybe_warm_public_dashboard(report_date)
        remaining = (target - datetime.now(TAIPEI)).total_seconds()
        if remaining > 0:
            time.sleep(min(240, remaining))


def sleep_until(target: datetime, report_date: str) -> None:
    while True:
        now = datetime.now(TAIPEI)
        if now >= target:
            return
        maybe_warm_public_dashboard(report_date)
        remaining = (target - datetime.now(TAIPEI)).total_seconds()
        if remaining <= 0:
            return
        print(
            json.dumps(
                {
                    "waitingUntil": target.isoformat(timespec="seconds"),
                    "remainingMinutes": round(remaining / 60, 1),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        time.sleep(min(300, remaining))


def source_is_ready(report_date: str) -> tuple[bool, str]:
    from send_daily_push import taifex_source_is_ready

    return taifex_source_is_ready(report_date)


def run_release_watch(token: str, report_date: str, now: datetime) -> None:
    target = datetime.combine(now.date(), datetime_time(15, 0), tzinfo=TAIPEI)
    cutoff = datetime_time(16, 31) if os.environ.get("STANDBY_TARGET_DATE") else datetime_time(18, 55)
    deadline = datetime.combine(now.date(), cutoff, tzinfo=TAIPEI)

    sleep_until(target, report_date)

    last_dispatch: datetime | None = None
    while True:
        now = datetime.now(TAIPEI)
        if now >= deadline:
            raise RuntimeError(f"No verified delivery before standby deadline: {report_date}")
        try:
            observed = {}
            if delivery_is_complete(report_date, observed=observed):
                print(json.dumps({"delivered": report_date, "observedAt": now.isoformat()}), flush=True)
                return
            if fast_push_is_running(token):
                time.sleep(15)
                continue
            # The sender has its own date and readiness gates. Start it at
            # release without running the same official reads twice.
            if last_dispatch is None:
                if datetime.now(TAIPEI) < deadline:
                    dispatch_fast_push(token, report_date, "github-standby-release")
                    last_dispatch = datetime.now(TAIPEI)
                time.sleep(15)
                continue
            watch_only = observed.get("watchOnlyPending")
            if now - last_dispatch < timedelta(seconds=300 if watch_only else 45):
                time.sleep(15)
                continue
            # The validated Taiwan snapshot is already available on a watch-only retry.
            ready, reason = (True, "watch_only") if watch_only else source_is_ready(report_date)
        except (OSError, ValueError) as exc:
            print(f"Transient release check error: {type(exc).__name__}; retrying", flush=True)
            time.sleep(30)
            continue
        print(
            json.dumps(
                {
                    "date": report_date,
                    "sourceReady": ready,
                    "reason": reason,
                    "checkedAt": now.isoformat(timespec="seconds"),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )

        if ready and datetime.now(TAIPEI) < deadline:
            try:
                dispatch_fast_push(token, report_date, "github-standby-source-ready")
                last_dispatch = datetime.now(TAIPEI)
            except Exception as exc:  # noqa: BLE001
                print(f"Dispatch failed; will retry: {type(exc).__name__}: {exc}", flush=True)

        time.sleep(30)


def main() -> None:
    token = os.environ.get("GH_TOKEN", "").strip()
    if not token:
        raise RuntimeError("GH_TOKEN is required")

    now = datetime.now(TAIPEI)
    report_date = now.strftime("%Y/%m/%d")
    scheduled_date = os.environ.get("STANDBY_SESSION_DATE", report_date)
    if scheduled_date != report_date:
        print(f"Expired standby for {scheduled_date}; no dispatch.")
        return
    pinned_date = os.environ.get("STANDBY_TARGET_DATE")
    if pinned_date and not prearmed_window(now, pinned_date):
        raise RuntimeError(f"Prearmed runner outside target window: {pinned_date}, now {now.isoformat()}")
    if not is_business_day(now):
        print(json.dumps({"skipped": True, "reason": "non_business_day", "date": report_date}), flush=True)
        return

    if now.time() >= datetime_time(18, 55) or now.hour < 10:
        print("Outside standby window; no dispatch.")
        return

    if os.environ.get("STANDBY_SMOKE_TEST") == "1":
        print(json.dumps({"smokeTest": True, "date": report_date, "dispatched": False}), flush=True)
        return

    try:
        complete = delivery_is_complete(report_date)
    except (OSError, ValueError):
        complete = False  # The watch checks the receipt again before dispatch.
    if complete:
        print(json.dumps({"skipped": True, "reason": "already_delivered", "date": report_date}), flush=True)
        if not pinned_date and datetime_time(14, 40) <= now.time() < datetime_time(16, 31):
            deadline = datetime.combine(now.date(), datetime_time(16, 31), tzinfo=TAIPEI)
            keep_dashboard_warm_until(deadline, report_date)
        return

    print(
        json.dumps(
            {
                "standbyActive": True,
                "date": report_date,
                "cloudflareCronDegraded": cloudflare_cron_is_degraded(),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    run_release_watch(token, report_date, now)


if __name__ == "__main__":
    main()
