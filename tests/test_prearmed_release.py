import sys
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / ".github/scripts"))
import arm_release as arm
import high_low_standby as standby


def moment(day=27, hour=16, minute=39, month=11):
    return datetime(2026, month, day, hour, minute, tzinfo=arm.TAIPEI)


def receipt(now):
    return {"date": now.strftime("%Y/%m/%d"), "highLowTelegram": True,
            "highLowTelegramMessageIds": [1, 2, 3], "highLowTelegramItemCount": 3,
            "highLowTelegramDeliveredAt": now.isoformat()}


class PrearmTests(unittest.TestCase):
    def test_first_probe_starts_at_release_and_still_honors_receipts_and_active_runs(self):
        now = moment(14, 15, 0, month=12)
        day = "2026/12/14"
        for complete, active, expected in [(True, False, 0), (False, True, 0), (False, False, 1)]:
            with patch.object(standby, "datetime", wraps=datetime) as clock, \
                 patch.object(standby, "sleep_until") as wait, patch.object(standby.time, "sleep"), \
                 patch.object(standby, "delivery_is_complete", side_effect=[complete, True]), \
                 patch.object(standby, "fast_push_is_running", return_value=active), \
                 patch.object(standby, "source_is_ready") as probe, \
                 patch.object(standby, "dispatch_fast_push") as dispatch:
                clock.now.return_value = now
                standby.run_release_watch("test", day, now - timedelta(minutes=20))
                wait.assert_called_once_with(now, day)
                probe.assert_not_called()
                self.assertEqual(dispatch.call_count, expected)
                if expected:
                    dispatch.assert_called_once_with("test", day, "github-standby-release")

    def test_watchdog_only_dispatches_missing_same_session(self):
        with patch.object(standby, "delivery_is_complete", side_effect=[True, False, False]) as check, \
             patch.object(standby, "fast_push_is_running", side_effect=[True, False]), \
             patch.object(standby, "dispatch_fast_push") as dispatch:
            for day, hour in [(11, 14), (11, 19), (12, 15), (25, 15)]:
                standby.check_missing_delivery("test", moment(day, hour, month=12))
            check.assert_not_called()
            for _ in range(3):
                standby.check_missing_delivery("test", moment(14, 15, month=12))
            dispatch.assert_called_once_with("test", "2026/12/14", "high-low-watchdog")

    def test_direct_handoff_needs_its_own_same_day_receipt(self):
        now = moment(11, 19, 30, month=12)
        sent = now - timedelta(minutes=1)
        state = receipt(sent)
        inputs = {"report_date": state["date"], "send_started_at": (sent - timedelta(seconds=2)).isoformat()}
        self.assertEqual(arm.dispatch_plan(now, state, inputs)["date"], "2026/12/14")
        self.assertEqual(arm.dispatch_plan(now, state, {})["date"], "2026/12/14")
        for overrides in [{"report_date": "2026/12/10"}, {"send_started_at": now.isoformat()},
                          {"send_started_at": ""}, {"report_date": ""}]:
            self.assertIsNone(arm.dispatch_plan(now, state, dict(inputs, **overrides)))
        self.assertIsNone(arm.dispatch_plan(now, {}, inputs))

    def test_target_is_next_session_and_runner_wakes_before_release(self):
        for day, target_day in [(26, 27), (27, 30)]:
            for hour in range(15, 24):
                for minute in (0, 57, 59):
                    now = moment(day, hour, minute)
                    plan = arm.release_plan(now, receipt(now))
                    wake = now + timedelta(minutes=plan["minutes"])
                    self.assertEqual(plan["date"], f"2026/11/{target_day}")
                    self.assertTrue(standby.prearmed_window(wake, plan["date"]))
                    self.assertLess(wake.hour, 15)

    def test_verifier_failure_after_delivery_still_arms(self):
        today = moment(3, 15, 15, month=12)
        run = {"run_started_at": "2026-12-03T07:11:23Z", "updated_at": "2026-12-03T07:16:04Z",
               "conclusion": "failure"}
        plan = arm.release_plan(today + timedelta(minutes=2), receipt(today), run)
        self.assertEqual(plan["date"], "2026/12/04")
        self.assertIsNone(arm.release_plan(today + timedelta(minutes=2), {}, run))

    def test_early_standby_defers_instead_of_exiting_or_sending(self):
        now = moment(4, 9, 30, month=12)
        self.assertTrue(standby.morning_wait(now))
        self.assertEqual((now + timedelta(hours=4)).hour, 13)
        self.assertFalse(standby.morning_wait(now.replace(hour=10)))
        self.assertFalse(standby.morning_wait(now + timedelta(days=1)))

    def test_no_duplicate_from_later_noop_and_no_old_or_partial_receipt(self):
        now = moment()
        state = receipt(now)
        active = {"run_started_at": (now - timedelta(minutes=3)).isoformat(),
                  "updated_at": now.isoformat()}
        self.assertIsNotNone(arm.release_plan(now, state, active))
        late = now + timedelta(minutes=3)
        self.assertIsNone(arm.release_plan(late, state, dict(active, run_started_at=late.isoformat())))
        for bad in [dict(state, date="2026/11/26"), dict(state, highLowTelegramMessageIds=[True, 2, 3])]:
            self.assertIsNone(arm.release_plan(now, bad))

    def test_holiday_weekend_and_delayed_runner(self):
        now = moment(24, month=12)
        self.assertEqual(arm.release_plan(now, receipt(now))["date"], "2026/12/28")
        self.assertIsNone(arm.release_plan(moment(28), receipt(moment(28))))
        self.assertFalse(standby.prearmed_window(moment(), "2026/11/30"))
        self.assertFalse(standby.prearmed_window(moment(30, 17), "2026/11/30"))

    def test_optional_weekly_requires_receipt_if_present(self):
        now = moment()
        state = receipt(now)
        for weekly, expected in [({}, True), ({"week": "W48"}, False)]:
            snap = {"meta": {"date": state["date"]}, "changeOverview": {"weeklyQuickView": weekly}}
            with patch.object(standby, "request_json", side_effect=[state, snap]):
                self.assertEqual(standby.delivery_is_complete(state["date"]), expected)
        with patch.object(standby, "request_json", return_value=dict(state, weeklyTelegram=True, weeklyTelegramMessageId=4)) as fetch:
            self.assertTrue(standby.delivery_is_complete(state["date"]))
            fetch.assert_called_once()
