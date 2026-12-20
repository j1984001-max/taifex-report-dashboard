import copy
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import foreign_levels as levels
import send_daily_push as push
import server
import wantgoo_reconcile as reconcile


DATE = "2026/12/18"
NEXT = "2026/12/21"


class ForeignLevelsTest(unittest.TestCase):
    def setUp(self):
        self.report = json.loads(server.snapshot_paths(DATE)[0].read_text())
        self.rows = self.report["changeOverview"]["highLowAlignmentSummaryRows"]

    def test_render_can_import_only_the_packaged_modules(self):
        root = Path(server.__file__).parent
        with tempfile.TemporaryDirectory() as tmp:
            for line in (root / "Dockerfile").read_text().splitlines():
                if line.startswith("COPY ") and line.endswith(" ./"):
                    for name in line.split()[1:-1]:
                        shutil.copy(root / name, tmp)
            subprocess.run([sys.executable, "-c", "import server; import foreign_levels"],
                           cwd=tmp, check=True, env={"PYTHONPATH": ""})

    def test_december_18_screenshot_and_december_15_partial_cover(self):
        view = levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]
        self.assertEqual(view["start"], "2026/11/09")
        self.assertEqual(view["settlement"], 38729)
        short, long = view["short"], view["long"]
        self.assertEqual((short["dayPrice"], short["dayChange"]), (39667, 1735))
        self.assertEqual((long["dayPrice"], long["dayChange"]), (38400, -961))
        self.assertEqual([(m["exit"], m["exitPrice"], m["qty"]) for m in short["matches"]
                          if m["entry"] == "2026/12/15"], [("2026/12/16", 34982, 1204)])
        self.assertEqual([(m["exit"], m["qty"]) for m in short["matches"] if m["entry"] == "2026/11/13"],
                         [("2026/11/24", 265)])
        self.assertEqual(long["dayExitPrice"], 39667)
        self.assertEqual([(m["price"], m["qty"]) for m in long["matches"] if m["exit"] == DATE],
                         [(38847, 961)])
        self.assertEqual([(m["price"], m["qty"]) for m in long["matches"] if m["exit"] == "2026/12/17"],
                         [(36987, 1430)])
        self.assertEqual({l["price"]: l["remaining"] for l in short["levels"]},
                         {39736: 1435, 39667: 1735, 39267: 913, 38981: 669})
        self.assertEqual({l["price"]: l["remaining"] for l in short["unresolvedLevels"]},
                         {38575: 934, 37673: 1943, 36786: 247})
        self.assertEqual({l["price"]: l["remaining"] for l in long["levels"]}, {38337: 806, 38281: 291})
        self.assertEqual({l["price"]: l["remaining"] for l in long["unresolvedLevels"]},
                         {41130: 51, 40714: 1387, 38847: 370})
        for side, key, total, unmatched in ((short, "foreignFuturesSellDay", 4752, 15228),
                                             (long, "foreignFuturesBuyDay", 1097, 14958)):
            self.assertEqual((side["remaining"], side["unmatched"]), (total, unmatched))
            self.assertEqual(sum(l["remaining"] for l in side["levels"]), total)
            self.assertEqual(sum(l["remaining"] for l in side["unresolvedLevels"]), side["unresolved"])
            self.assertEqual(side["added"] - side["closed"], total + side["unresolved"])
            self.assertEqual(sum(-min(0, r[key]) for r in self.rows), side["closed"] + unmatched)
            for m in side["matches"]:
                self.assertLess(m["entry"], m["exit"])
                self.assertTrue(m["price"] >= m["exitPrice"] if side is short else m["price"] <= m["exitPrice"])

    def test_intraday_recovery_is_not_a_second_exit(self):
        view = levels.build_foreign_levels(self.rows, DATE, 38729)
        short, long = view["short"]["intraday"], view["long"]["intraday"]
        self.assertEqual((short["watchQty"], long["watchQty"]), (0, 0))
        self.assertEqual(short["extreme"], {"price": 44824, "dates": ["2026/11/13"],
                                            "added": 265, "minimum": 0, "remaining": 0})
        shorts = {o["price"]: o for o in short["observations"]}
        longs = {o["price"]: o for o in long["observations"]}
        self.assertEqual(shorts[39667]["status"], "new")
        self.assertIsNone(shorts[39667]["touchDate"])
        for row, price, points, balance in ((shorts[38575], 38400, 175, 934), (longs[38847], 39667, 820, 370)):
            self.assertLess(row["settlementPoints"], 0)
            self.assertEqual((row["status"], row["touchDate"], row["touchPrice"], row["touchPoints"], row["remaining"]),
                             ("today", DATE, price, points, balance))
        self.assertFalse(shorts[38575]["crossMonth"])
        self.assertTrue(longs[38847]["crossMonth"])
        self.assertEqual((shorts[36786]["status"], shorts[36786]["touchDate"], shorts[36786]["touchPoints"],
                          shorts[36786]["remaining"]), ("earlier", "2026/12/16", 1804, 247))
        self.assertEqual(shorts[37673]["touchDate"], "2026/12/17")
        for side in (view["short"], view["long"]):
            self.assertEqual(sum(o["remaining"] for o in side["intraday"]["observations"]),
                             side["remaining"] + side["unresolved"])

    def test_untouched_then_flat_without_reduction_and_no_same_day_exit(self):
        for side, direction in (("short", 1), ("long", -1)):
            for row in self.rows:
                row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0, futuresLow=100, futuresHigh=100)
            entry = 100 - 10 * direction
            self.rows[1].update(futuresLow=entry - 2, futuresHigh=entry + 2,
                                foreignFuturesSellDay=5, foreignFuturesBuyDay=5)
            data = levels.build_foreign_levels(self.rows, DATE, 100)[side]["intraday"]
            obs = data["observations"][0]
            self.assertEqual((obs["status"], obs["settlementPoints"], data["watchQty"]), ("untouched", -8, 5))
            self.assertIsNone(obs["touchPrice"])
            self.rows[0]["futuresLow" if side == "short" else "futuresHigh"] = obs["price"]
            result = levels.build_foreign_levels(self.rows, DATE, 100)[side]
            self.assertEqual((result["closed"], result["unresolved"], result["intraday"]["watchQty"]), (0, 5, 0))
            self.assertEqual(result["intraday"]["observations"][0]["touchPoints"], 0)

    def test_price_bound_cannot_apply_older_reductions_to_new_additions(self):
        for row in self.rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0, futuresHigh=110, futuresLow=90)
        for row, change in zip(self.rows, (3, -8, 5, -30)):
            row["foreignFuturesSellDay"] = change
        view = levels.build_foreign_levels(self.rows, DATE, 100)
        extreme = view["short"]["intraday"]["extreme"]
        self.assertEqual((extreme["minimum"], extreme["remaining"], extreme["added"]), (3, 3, 8))
        self.assertIsNone(view["long"]["intraday"]["extreme"])

    def test_newest_reduction_claims_nearest_earlier_lots_on_both_sides(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        for row, (high, low, delta) in zip(rows[-5:], [
            (130, 70, 5), (120, 80, 7), (110, 90, -8), (100, 100, -4), (150, 60, 2),
        ]):
            row.update(futuresHigh=high, futuresLow=low, foreignFuturesSellDay=delta, foreignFuturesBuyDay=delta)
        view = levels.build_foreign_levels(rows, DATE, 100)
        self.assertEqual(view, levels.build_foreign_levels(self.rows, DATE, 100))
        first, second, older_exit, latest_exit, today = [r["date"] for r in rows[-5:]]
        for side in (view["short"], view["long"]):
            self.assertEqual([(m["exit"], m["entry"], m["qty"]) for m in side["matches"]],
                             [(latest_exit, second, 4), (older_exit, second, 3), (older_exit, first, 5)])
            self.assertEqual(side["remaining"], 2)
            self.assertEqual([level["dates"] for level in side["levels"]], [[today]])

    def test_break_even_no_forward_matching_and_group_same_price_after_matching(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        for row, (high, low, delta) in zip(rows[-5:], [
            (110, 90, -100), (100, 100, 7), (100, 100, 8), (100, 100, -9), (110, 90, 3),
        ]):
            row.update(futuresHigh=high, futuresLow=low, foreignFuturesSellDay=delta, foreignFuturesBuyDay=delta)
        view = levels.build_foreign_levels(rows, DATE, 100)
        for side in (view["short"], view["long"]):
            self.assertEqual([m["qty"] for m in side["matches"]], [8, 1])
            self.assertEqual(sorted(l["remaining"] for l in side["levels"]), [3, 6])
            self.assertEqual(side["unmatched"], 100)

    def test_prefer_at_risk_but_never_match_a_losing_exit(self):
        for row in self.rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        # Mirror the short prices around 100 for the long side.
        for side, direction in (("short", 1), ("long", -1)):
            for row, (price, qty) in zip(self.rows, [(100, 0), (94, -4), (110, 7), (90, 2), (95, 5)]):
                value = 100 + direction * (price - 100)
                row.update(futuresHigh=value, futuresLow=value, foreignFuturesSellDay=qty, foreignFuturesBuyDay=qty)
            data = levels.build_foreign_levels(self.rows, DATE, 100)[side]
            self.assertEqual([(m["entry"], m["qty"]) for m in data["matches"]], [(self.rows[4]["date"], 4)])
            self.assertEqual((data["remaining"], data["unresolved"]), (7, 3))

    def test_invalid_or_stale_settlement_does_not_substitute_a_previous_day(self):
        history = self.report["meta"]["txSettlementHistory"]
        del history[DATE]
        self.assertIn("error", levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"])
        for price in (None, True, "38729", 38399, 39668):
            with self.assertRaisesRegex(ValueError, "結算價"):
                levels.build_foreign_levels(self.rows, DATE, price)

    def test_missing_duplicate_stale_or_invalid_rows_do_not_produce_positions(self):
        for bad in (self.rows[:-1], self.rows[1:] + [self.rows[-1]],
                    self.rows[:-1] + [self.rows[0]], [dict(self.rows[0], foreignFuturesBuyDay=None)] + self.rows[1:],
                    [dict(self.rows[0], futuresHigh=20)] + self.rows[1:]):
            with self.assertRaises(ValueError):
                levels.build_foreign_levels(bad, DATE, 38729)
        self.rows[-1]["foreignFuturesSellDay"] = None
        self.assertIn("error", levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"])

    def test_roll_window_and_recalculate_after_reference_correction(self):
        before = copy.deepcopy(self.rows)
        self.report["meta"]["date"] = NEXT
        self.report["meta"]["txSettlementHistory"][NEXT] = {"settlement": 38729}
        self.rows.insert(0, dict(before[0], date=NEXT, foreignFuturesSellDay=12, foreignFuturesBuyDay=0))
        view = levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]
        self.assertEqual((view["start"], view["short"]["remaining"]), ("2026/11/10", 4764))
        self.rows[0]["foreignFuturesSellDay"] = 13
        self.assertEqual(levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]["short"]["remaining"], 4765)
        self.assertNotIn("foreignLevels", self.report["changeOverview"])
        self.assertEqual(self.rows[1:], before)


class ForeignLevelsDeliveryTest(unittest.TestCase):
    def setUp(self):
        self.report = {"meta": {"date": NEXT}, "changeOverview": {"weeklyQuickView": {"date": NEXT}}}
        self.state = {"date": NEXT, "weeklyTelegram": True, "weeklyTelegramMessageId": 11,
                      "highLowTelegram": True, "highLowTelegramMessageIds": [1, 2, 3], "highLowTelegramItemCount": 3}

    def test_missing_fourth_chart_only_and_repeat_is_noop(self):
        with mock.patch.object(push, "capture_report_screenshots", return_value={"foreign_levels": b"png"}) as render, \
             mock.patch.object(push, "save_delivery_state"), mock.patch.object(push, "publish_snapshot") as publish, \
             mock.patch.object(push, "send_telegram_document", return_value={"result": {"message_id": 12}}) as send:
            for _ in range(2):
                self.assertEqual(push.send_high_low_bundle(self.report, self.state, "test", "test", ["text"]), [])
                push.send_followup_charts(self.report, self.state, "test", "test")
            self.assertTrue(levels.levels_delivery_complete(self.state, NEXT))
            self.assertFalse(levels.levels_delivery_complete(self.state, "2026/12/22"))
            self.assertTrue(levels.levels_delivery_complete({}, DATE))
            send.assert_called_once()
            publish.assert_called_once_with(NEXT)
            render.assert_called_once()
            self.assertFalse(render.call_args.kwargs["include_weekly"])

    def test_invalid_receipt_does_not_mark_complete(self):
        with mock.patch.object(push, "capture_report_screenshots", return_value={"foreign_levels": b"png"}), \
             mock.patch.object(push, "save_delivery_state") as save, \
             mock.patch.object(push, "send_telegram_document", return_value={"result": {"message_id": True}}):
            with self.assertRaises(RuntimeError):
                push.send_followup_charts(self.report, self.state, "test", "test")
            self.assertFalse(levels.levels_delivery_complete(self.state, NEXT))
            save.assert_not_called()

    def test_late_weekly_does_not_block_foreign_levels(self):
        self.state.pop("weeklyTelegram")
        with mock.patch.object(push, "capture_report_screenshots", return_value={"foreign_levels": b"png"}), \
             mock.patch.object(push, "save_delivery_state"), mock.patch.object(push, "publish_snapshot"), \
             mock.patch.object(push, "send_telegram_document", return_value={"result": {"message_id": 12}}):
            with self.assertRaisesRegex(RuntimeError, "週契約"):
                push.send_followup_charts(self.report, self.state, "test", "test")
            self.assertTrue(levels.levels_delivery_complete(self.state, NEXT))
            self.assertFalse(push.weekly_delivery_complete(self.state))

    def test_only_input_corrections_require_new_image(self):
        audit = {"date": NEXT, "status": "corrected", "differences": [{"field": "futures.shortTop10SpecificDay"}]}
        self.assertNotIn("foreign_levels", reconcile.notification_items(audit))
        for side in ("Long", "Short"):
            audit["differences"] = [{"field": f"futureInstitutions.外資.dayChangeOi{side}Qty"}]
            self.assertIn("foreign_levels", reconcile.notification_items(audit))
        audit["status"] = "matched"
        self.assertEqual(reconcile.notification_items(audit), ["text"])
