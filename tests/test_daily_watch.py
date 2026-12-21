import copy
import importlib.util
import json
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import yaml

import daily_watch as watch
import send_daily_push as push
import wantgoo_reconcile as reconcile


ROOT = Path(__file__).resolve().parents[1]
DATE = "2026/12/21"
FIRST = "2026/12/22"


def snapshot(day=DATE):
    return json.loads(push.snapshot_paths(day)[0].read_text())


class WeekTests(unittest.TestCase):
    def test_rolling_five_deltas_over_six_sessions_even_across_expiry(self):
        report = snapshot()
        week = watch.build_option_week(report)
        self.assertEqual(week["baseline"], "2026/12/14")
        self.assertEqual(week["dates"], ["2026/12/15", "2026/12/16", "2026/12/17", "2026/12/18", DATE])
        rows = {(r["institution"], r["code"]): r for r in week["rows"]}
        self.assertEqual(len(rows), 16)
        self.assertEqual(rows["外資", "BC"]["changes"], [3472, -20133, 6969, -3846, 4202])
        self.assertEqual([rows["外資", k]["net"] for k in ("BC", "SC", "BP", "SP")],
                         [-9336, -5691, -7110, -4151])
        self.assertEqual(rows["投信", "SP"]["values"], [0] * 6)
        for code in watch.SIDES:
            total = rows["三大法人合計", code]
            self.assertEqual(total["net"], sum(total["changes"]))
            self.assertEqual(total["values"], [sum(rows[name, code]["values"][i] for name in watch.INSTITUTIONS)
                                                for i in range(6)])
        self.assertNotIn("optionWeek", report)

    def test_recalculate_from_frozen_history_and_corrected_current_quantities(self):
        report = snapshot()
        d = report["tables"]["D"]
        history = {day: snapshot(day)["tables"]["D"]["rows"] for day in watch._sessions(DATE)[:-1]}
        d["optionWeekHistory"] = history
        with patch.object(Path, "read_text", side_effect=AssertionError("already frozen")):
            before = watch.build_option_week(report)["rows"]
            d["rows"][0]["oiLongQty"] += 1
            d["rows"][0]["oiNetQty"] += 1
            after = watch.build_option_week(report)["rows"]
        self.assertEqual([i for i, r in enumerate(after) if r != before[i]], [4, 12])
        self.assertEqual(after[4]["net"], before[4]["net"] + 1)
        self.assertEqual(after[4]["changes"][-1], before[4]["changes"][-1] + 1)

    def test_no_false_zeros_no_forward_filling_and_skip_holidays(self):
        self.assertEqual(watch._sessions("2026/12/28")[-2], "2026/12/24")
        for bad in (None, -1, True, 150000):
            report = snapshot()
            report["tables"]["D"]["rows"][0]["oiLongQty"] = bad
            self.assertIn("error", watch.with_daily_watch(report)["optionWeek"])
        report = snapshot()
        report["tables"]["D"]["rows"][0] = report["tables"]["D"]["rows"][1]
        with self.assertRaises(ValueError):
            watch.build_option_week(report)
        with tempfile.TemporaryDirectory() as directory, patch.object(watch, "SNAPSHOTS", Path(directory)):
            with self.assertRaisesRegex(ValueError, "2026/12/14"):
                watch.build_option_week(snapshot())
            Path(directory, "2026-12-14.json").write_text(json.dumps(snapshot("2026/12/15")))
            with self.assertRaisesRegex(ValueError, "2026/12/14"):
                watch.build_option_week(snapshot())

    def test_public_payload_uses_date_scoped_us_close(self):
        market = watch.with_daily_watch(snapshot())["usMarket"]
        self.assertTrue(watch.market_ready(market, DATE))
        self.assertFalse(watch.market_ready(market, FIRST))
        for symbol in watch.SYMBOLS:
            invalid = copy.deepcopy(market)
            invalid["instruments"][symbol]["bars"][-2]["date"] = "2026-12-18"
            self.assertFalse(watch.market_ready(invalid, DATE))
        market["instruments"]["VIX"]["percentile60"] = None
        self.assertFalse(watch.market_ready(market, DATE))

    def test_alternating_outages_reuse_only_whole_instruments_from_the_same_close(self):
        prior = watch.load_market(DATE)
        second = copy.deepcopy(prior)
        prior["instruments"]["TSM"]["status"] = "missing"
        second["instruments"]["VIX"]["bars"][-2]["low"] = None
        self.assertFalse(watch.market_ready(second, DATE))
        restored = watch.merge_market(DATE, prior, second)
        self.assertTrue(watch.market_ready(restored, DATE))
        self.assertEqual(restored["instruments"]["VIX"], prior["instruments"]["VIX"])
        prior["asOf"] = "2026/12/18"
        self.assertFalse(watch.market_ready(watch.merge_market(DATE, prior, second), DATE))

    def test_blank_source_quantity_is_not_a_zero(self):
        import server
        blank = ["1", "臺指選擇權", "買權", "投信"] + ["0"] * 12
        row = server.parse_option_contracts([[], [], [], blank])[0]
        self.assertFalse(row.get("oiQtyMissing", False))
        blank[12] = "--"
        row = server.parse_option_contracts([[], [], [], blank])[0]
        self.assertTrue(row["oiQtyMissing"])
        report = snapshot()
        report["tables"]["D"]["rows"][1] = row
        self.assertIn("error", watch.with_daily_watch(report)["optionWeek"])

    def test_audit_only_resends_for_a_position_change(self):
        audit = {"status": "corrected", "date": FIRST}
        for field, changed in [("oiShortQty", True), ("oiLongQty", True), ("oiLongQtyDay", False),
                               ("oiLongAmount", False), ("oiNetQty", False)]:
            audit["differences"] = [{"field": "optionInstitutions.外資.put." + field}]
            self.assertEqual("option_week" in reconcile.notification_items(audit), changed)
        self.assertNotIn("us_market", reconcile.notification_items(audit))


class WatchDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.state = push.load_delivery_state(DATE)
        self.market = watch.load_market(DATE)
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(watch, "FIRST_WATCH", DATE))
        stack.enter_context(patch.object(push, "load_delivery_state", return_value=self.state))
        stack.enter_context(patch.object(push, "load_telegram_token", return_value="test"))
        self.fetch = stack.enter_context(patch.object(push, "get_us_market", return_value=self.market))
        self.render = stack.enter_context(patch.object(push, "capture_report_screenshots",
                                                      return_value={"option_week": b"option", "us_market": b"US"}))
        self.send = stack.enter_context(patch.object(push, "send_telegram_document"))
        self.save = stack.enter_context(patch.object(push, "save_delivery_state"))
        self.publish = stack.enter_context(patch.object(push, "publish_snapshot"))
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(push, "market_path", return_value=tmp / "market.json"))

    def test_only_missing_receipts_resume_and_complete_is_a_noop(self):
        self.send.side_effect = [{"result": {"message_id": 1}}, TimeoutError(), {"result": {"message_id": 2}}]
        with self.assertRaises(TimeoutError):
            push.send_daily_watch(DATE)
        self.assertEqual(self.state["optionWeekTelegramMessageId"], 1)
        self.assertFalse(watch.watch_delivery_complete(self.state, DATE))
        self.assertIsNotNone(push.resume_fast_report(DATE))
        push.send_daily_watch(DATE)
        self.assertTrue(watch.watch_delivery_complete(self.state, DATE))
        self.assertFalse(watch.watch_delivery_complete(self.state, FIRST))
        self.assertIsNone(push.resume_fast_report(DATE))
        self.assertFalse(self.render.call_args.kwargs["include_option_week"])
        self.assertTrue(self.render.call_args.kwargs["include_us_market"])
        push.send_daily_watch(DATE)
        self.assertEqual(self.save.call_count, 2)
        self.assertEqual(self.publish.call_count, 2)
        self.fetch.assert_not_called()
        self.assertEqual([c.kwargs["data"] for c in self.send.call_args_list], [b"option", b"US", b"US"])

    def test_failed_us_source_keeps_week_receipt_and_retries_only_us(self):
        self.send.side_effect = [{"result": {"message_id": 3}}, {"result": {"message_id": 4}}]
        partial = copy.deepcopy(self.market)
        partial["instruments"]["SOX"]["status"] = "stale"
        self.fetch.side_effect = [partial, self.market]
        with patch.object(watch, "load_market", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "usMarket"):
                push.send_daily_watch(DATE)
            self.assertFalse(self.render.call_args.kwargs["include_us_market"])
            self.assertEqual(self.state["optionWeekTelegramMessageId"], 3)
            push.send_daily_watch(DATE)
        self.assertEqual(self.state["usMarketTelegramMessageId"], 4)
        self.assertEqual(self.send.call_count, 2)

    def test_missing_oi_does_not_block_us_or_create_oi_receipt(self):
        self.send.return_value = {"result": {"message_id": 5}}
        self.render.return_value = {"us_market": b"US"}
        with patch.object(watch, "build_option_week", side_effect=ValueError("missing")):
            with self.assertRaisesRegex(RuntimeError, "optionWeek"):
                push.send_daily_watch(DATE)
        self.assertNotIn("optionWeekTelegramMessageId", self.state)
        self.assertEqual(self.state["usMarketTelegramMessageId"], 5)

    def test_dont_send_before_core_or_accept_invalid_ids(self):
        with patch.dict(self.state, {"weeklyTelegramMessageId": 0}):
            with self.assertRaisesRegex(RuntimeError, "四張"):
                push.send_daily_watch(DATE)
        self.render.assert_not_called()
        self.send.return_value = {"result": {"message_id": True}}
        with self.assertRaisesRegex(RuntimeError, "回執"):
            push.send_daily_watch(DATE)
        self.save.assert_not_called()
        self.assertFalse(watch.watch_delivery_complete(self.state, DATE))

    def test_watchdog_and_workflow_wait_for_both_ids_after_core(self):
        spec = importlib.util.spec_from_file_location("standby", ROOT / ".github/scripts/high_low_standby.py")
        standby = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(standby)
        self.assertTrue(watch.watch_delivery_complete({}, "2026/12/18"))
        with patch.object(standby, "request_json", return_value=self.state):
            self.assertFalse(standby.delivery_is_complete(DATE))
            self.state.update(optionWeekTelegram=True, optionWeekTelegramMessageId=1)
            self.assertFalse(standby.delivery_is_complete(DATE))
            self.state.update(usMarketTelegram=True, usMarketTelegramMessageId=2)
            self.assertTrue(standby.delivery_is_complete(DATE))
        jobs = yaml.safe_load((ROOT / ".github/workflows/high-low-fast-push.yml").read_text())["jobs"]
        steps = jobs["high-low-fast-push"]["steps"]
        identifiers = [step.get("id") for step in steps]
        watch_step = next(step for step in steps if "push.send_daily_watch(" in step.get("run", ""))
        self.assertLess(identifiers.index("core_verified"), steps.index(watch_step))
        self.assertIn("watch_delivery_complete", steps[identifiers.index("delivery")]["run"])
        self.assertIn("watch_delivery_complete", watch_step["run"])
