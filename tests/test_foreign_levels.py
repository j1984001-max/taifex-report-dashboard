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

    def test_december_18_screenshot_and_december_10_split_exit(self):
        view = levels.build_foreign_levels(self.rows, DATE)
        self.assertEqual(view["start"], "2026/11/09")
        short, long = view["short"], view["long"]
        self.assertEqual((short["dayPrice"], short["dayChange"]), (39667, 1735))
        self.assertEqual((long["dayPrice"], long["dayChange"]), (38400, -961))
        self.assertEqual([(m["exit"], m["exitPrice"], m["qty"]) for m in short["matches"]
                          if m["entry"] == "2026/12/10"],
                         [("2026/12/16", 37080, 1204), ("2026/12/14", 37829, 231)])
        self.assertEqual([(m["exit"], m["qty"]) for m in short["matches"] if m["entry"] == "2026/11/13"],
                         [("2026/12/04", 265)])
        self.assertEqual([(m["price"], m["qty"]) for m in long["matches"] if m["exit"] == DATE],
                         [(36987, 961)])
        self.assertEqual([(m["price"], m["qty"]) for m in long["matches"] if m["exit"] == "2026/12/17"],
                         [(36987, 824), (36480, 606)])
        self.assertEqual({l["price"]: l["remaining"] for l in short["levels"]},
                         {39667: 1735, 39652: 7, 38890: 1114, 38575: 934, 37673: 2283, 37119: 3865, 36786: 1451})
        self.assertEqual({l["price"]: l["remaining"] for l in long["levels"]},
                         {41130: 390, 40714: 5844, 39761: 5022, 38847: 2434, 38386: 64, 36480: 1473})
        for side, key, total, unmatched in ((short, "foreignFuturesSellDay", 11389, 18741),
                                             (long, "foreignFuturesBuyDay", 15227, 27280)):
            self.assertEqual((side["remaining"], side["unmatched"]), (total, unmatched))
            self.assertEqual(sum(l["remaining"] for l in side["levels"]), total)
            self.assertEqual(side["added"] - side["closed"], total)
            self.assertEqual(sum(-min(0, r[key]) for r in self.rows), side["closed"] + unmatched)
            for m in side["matches"]:
                self.assertLess(m["entry"], m["exit"])
                self.assertTrue(m["price"] > m["exitPrice"] if side is short else m["price"] < m["exitPrice"])

    def test_newest_reduction_claims_nearest_earlier_lots_on_both_sides(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        for row, (high, low, delta) in zip(rows[-5:], [
            (130, 70, 5), (120, 80, 7), (110, 90, -8), (100, 100, -4), (150, 60, 2),
        ]):
            row.update(futuresHigh=high, futuresLow=low, foreignFuturesSellDay=delta, foreignFuturesBuyDay=delta)
        view = levels.build_foreign_levels(rows, DATE)
        self.assertEqual(view, levels.build_foreign_levels(self.rows, DATE))
        first, second, older_exit, latest_exit, today = [r["date"] for r in rows[-5:]]
        for side in (view["short"], view["long"]):
            self.assertEqual([(m["exit"], m["entry"], m["qty"]) for m in side["matches"]],
                             [(latest_exit, second, 4), (older_exit, second, 3), (older_exit, first, 5)])
            self.assertEqual(side["remaining"], 2)
            self.assertEqual([level["dates"] for level in side["levels"]], [[today]])

    def test_profit_only_no_forward_matching_and_group_same_price_after_matching(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        for row, (high, low, delta) in zip(rows, [
            (110, 90, -100), (120, 80, 7), (120, 80, 8), (110, 90, 3), (110, 90, -9),
        ]):
            row.update(futuresHigh=high, futuresLow=low, foreignFuturesSellDay=delta, foreignFuturesBuyDay=delta)
        view = levels.build_foreign_levels(rows, DATE)
        for side in (view["short"], view["long"]):
            self.assertEqual([m["qty"] for m in side["matches"]], [8, 1])
            self.assertEqual(sorted(l["remaining"] for l in side["levels"]), [3, 6])
            self.assertEqual(side["unmatched"], 100)

    def test_missing_duplicate_stale_or_invalid_rows_do_not_produce_positions(self):
        for bad in (self.rows[:-1], self.rows[1:] + [self.rows[-1]],
                    self.rows[:-1] + [self.rows[0]], [dict(self.rows[0], foreignFuturesBuyDay=None)] + self.rows[1:],
                    [dict(self.rows[0], futuresHigh=20)] + self.rows[1:]):
            with self.assertRaises(ValueError):
                levels.build_foreign_levels(bad, DATE)
        self.rows[-1]["foreignFuturesSellDay"] = None
        self.assertIn("error", levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"])

    def test_roll_window_and_recalculate_after_reference_correction(self):
        before = copy.deepcopy(self.rows)
        self.report["meta"]["date"] = NEXT
        self.rows.insert(0, dict(before[0], date=NEXT, foreignFuturesSellDay=12, foreignFuturesBuyDay=0))
        view = levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]
        self.assertEqual((view["start"], view["short"]["remaining"]), ("2026/11/10", 11401))
        self.rows[0]["foreignFuturesSellDay"] = 13
        self.assertEqual(levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]["short"]["remaining"], 11402)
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
