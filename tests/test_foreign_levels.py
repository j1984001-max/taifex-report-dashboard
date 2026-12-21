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

    def test_december_18_approved_ledger(self):
        view = levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]
        self.assertEqual((view["start"], view["settlement"]), ("2026/11/09", 38729))
        short, long = view["short"], view["long"]
        self.assertEqual((short["dayPrice"], short["dayChange"], short["openInterest"]), (39667, 1735, 108451))
        self.assertEqual((long["dayPrice"], long["dayChange"], long["openInterest"]), (38400, -961, 3820))
        self.assertEqual([(l["price"], l["remaining"]) for l in short["levels"]], [(39667, 2669)])
        self.assertEqual(long["levels"], [])
        for side, key, count, matched, expired in (
                (short, "foreignFuturesSellDay", 22, 19490, 6295),
                (long, "foreignFuturesBuyDay", 16, 17557, 8000)):
            self.assertEqual((len(side["ledger"]), side["closed"], side["unresolved"]), (count, matched, expired))
            self.assertEqual(sum(r["remaining"] for r in side["ledger"]), side["added"] - matched)
            self.assertEqual(side["added"], matched + expired + side["remaining"])
            self.assertEqual(sum(r["movedIn"] for r in side["ledger"]),
                             sum(r["movedOut"] for r in side["ledger"]))
            self.assertEqual(sum(max(0, -r[key]) for r in self.rows), side["closed"] + side["unmatched"])
            for r in self.rows:
                qty = sum(m["qty"] for m in side["matches"] if m["exit"] == r["date"])
                self.assertLessEqual(qty, max(0, -r[key]))
            for m in side["matches"] + side["moves"]:
                self.assertLess(m["entry"], m["exit"])
                self.assertTrue(m["price"] > m["exitPrice"] if side is short else m["price"] < m["exitPrice"])
            for item in side["ledger"]:
                self.assertGreaterEqual(item["remaining"], 0)
                self.assertEqual(item["remaining"], item["added"] + item["movedIn"]
                                 - item["closed"] - item["movedOut"])

    def test_moves_preserve_original_priority_and_do_not_double_count(self):
        side = levels.build_foreign_levels(self.rows, DATE, 38729)["short"]
        moves = [(m["exit"], m["exitPrice"], m["newPrice"], m["qty"])
                 for m in side["moves"] if m["entry"] == "2026/11/23"]
        self.assertEqual(moves, [("2026/11/25", 36500, 38890, 3865), ("2026/11/26", 38473, 39688, 2075),
                                 ("2026/12/07", 38847, 40508, 1196)])
        levels_by_price = {l["price"]: l for l in side["ledger"]}
        for price, qty in [(37119, 0), (40508, 3479), (36786, 247), (44824, 265), (39667, 2669)]:
            self.assertEqual(levels_by_price[price]["remaining"], qty)
        self.assertEqual(levels_by_price[39667]["movedIn"], 934)
        self.assertEqual(levels_by_price[38890]["movedIn"], 6148)

    def test_recovery_checks_after_final_reentry_in_same_contract(self):
        view = levels.build_foreign_levels(self.rows, DATE, 38729)
        short, long = view["short"]["intraday"], view["long"]["intraday"]
        self.assertEqual((short["watchQty"], long["watchQty"]), (0, 0))
        self.assertEqual((short["expiredGainQty"], long["expiredGainQty"], long["expiredMissQty"]),
                         (6295, 6164, 1836))
        misses = [(o["price"], o["remaining"], o["bestPrice"], o["bestDate"], o["bestPoints"])
                  for o in long["observations"] if o["status"] == "expiredMiss"]
        self.assertEqual(misses, [(40608, 51, 40508, "2026/12/07", -100),
                                  (36987, 1785, 36899, "2026/12/16", -88)])
        current = next(o for o in short["observations"] if not o["crossMonth"])
        self.assertEqual((current["price"], current["settlementPoints"], current["sessions"]), (39667, 938, 0))
        self.assertIsNone(current["touchDate"])
        self.assertEqual([(m["exitPrice"], m["qty"]) for m in view["short"]["matches"]
                          if m["entry"] == "2026/12/15"], [(34815, 1204)])

    def test_missing_expiry_never_uses_the_new_month_range(self):
        with mock.patch.object(levels, "_expiry_ranges", return_value={}):
            def inspect_status():
                data = levels.build_foreign_levels(self.rows, DATE, 38729)["long"]
                return next(o["status"] for o in data["intraday"]["observations"] if o["price"] == 36987)

            self.assertEqual(inspect_status(), "missingExpiry")
            self.rows[2]["expiringTx"] = {"contract": "202612", "high": 36899, "low": 34815}
            self.assertEqual(inspect_status(), "expiredMiss")

    def test_untouched_then_flat_without_reduction_and_no_same_day_exit(self):
        for side, direction in (("short", 1), ("long", -1)):
            for row in self.rows:
                row.update(contract="202701", foreignFuturesSellDay=0, foreignFuturesBuyDay=0, futuresLow=100, futuresHigh=100)
            entry = 100 - 10 * direction
            self.rows[1].update(futuresLow=entry - 2, futuresHigh=entry + 2,
                                foreignFuturesSellDay=5, foreignFuturesBuyDay=5)
            data = levels.build_foreign_levels(self.rows, DATE, 100)[side]["intraday"]
            obs = data["observations"][0]
            self.assertEqual((obs["status"], obs["settlementPoints"], data["watchQty"]), ("watch", -8, 5))
            self.assertIsNone(obs["touchDate"])
            self.rows[0]["futuresLow" if side == "short" else "futuresHigh"] = obs["price"]
            result = levels.build_foreign_levels(self.rows, DATE, 100)[side]
            self.assertEqual((result["closed"], result["unresolved"], result["intraday"]["watchQty"]), (0, 0, 0))
            self.assertEqual(result["intraday"]["observations"][0]["status"], "retested")

    def test_only_residual_lots_are_tracked_even_at_the_highest_and_lowest_prices(self):
        for row in self.rows:
            row.update(contract="202701", foreignFuturesSellDay=0, foreignFuturesBuyDay=0, futuresHigh=110, futuresLow=90)
        for row, change in zip(self.rows, (3, -8, 5, -30)):
            row.update(foreignFuturesSellDay=change, foreignFuturesBuyDay=change)
        view = levels.build_foreign_levels(self.rows, DATE, 100)
        for side in (view["short"], view["long"]):
            self.assertEqual([(o["date"], o["remaining"]) for o in side["intraday"]["observations"]], [(DATE, 3)])
            self.assertEqual((side["closed"], side["remaining"]), (5, 3))

    def test_newest_reduction_claims_nearest_earlier_lots_on_both_sides(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(contract="202701", foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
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
            self.assertEqual([level["date"] for level in side["levels"]], [today])

    def test_break_even_does_not_spend_reductions_or_match_later_entries(self):
        rows = list(reversed(self.rows))
        for row in rows:
            row.update(contract="202701", foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        for row, (high, low, delta) in zip(rows[-5:], [
            (110, 90, -100), (100, 100, 7), (100, 100, 8), (100, 100, -9), (110, 90, 3),
        ]):
            row.update(futuresHigh=high, futuresLow=low, foreignFuturesSellDay=delta, foreignFuturesBuyDay=delta)
        view = levels.build_foreign_levels(rows, DATE, 100)
        for side in (view["short"], view["long"]):
            self.assertEqual(side["matches"], [])
            # At the later, better price the two lots move, but none are closed.
            self.assertEqual(sorted(m["qty"] for m in side["moves"]), [7, 8])
            self.assertEqual([(l["date"], l["added"], l["movedIn"], l["remaining"])
                              for l in side["levels"]], [(DATE, 3, 15, 18)])
            self.assertEqual(side["unmatched"], 109)

    def test_prefer_nearest_eligible_lot_not_settlement_loss(self):
        for row in self.rows:
            row.update(contract="202701", foreignFuturesSellDay=0, foreignFuturesBuyDay=0)
        # Mirror the short prices around 100 for the long side.
        for side, direction in (("short", 1), ("long", -1)):
            for row, (price, qty) in zip(self.rows, [(100, 0), (94, -4), (110, 7), (90, 2), (95, 5)]):
                value = 100 + direction * (price - 100)
                row.update(contract="202701", futuresHigh=value, futuresLow=value, foreignFuturesSellDay=qty, foreignFuturesBuyDay=qty)
            data = levels.build_foreign_levels(self.rows, DATE, 100)[side]
            self.assertEqual([(m["entry"], m["qty"]) for m in data["matches"]], [(self.rows[2]["date"], 4)])
            self.assertEqual((data["remaining"], data["intraday"]["watchQty"]), (10, 2))
            self.assertEqual({o["status"]: o["remaining"] for o in data["intraday"]["observations"]},
                             {"retested": 5, "watch": 2, "favorable": 3})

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
        self.assertEqual((view["start"], view["short"]["remaining"]), ("2026/11/10", 2681))
        self.rows[0]["foreignFuturesSellDay"] = 13
        self.assertEqual(levels.with_foreign_levels(self.report)["changeOverview"]["foreignLevels"]["short"]["remaining"], 2682)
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
