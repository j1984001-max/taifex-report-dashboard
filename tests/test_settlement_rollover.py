import unittest
from unittest.mock import patch

import server
import send_daily_push


class SettlementRolloverTest(unittest.TestCase):
    def test_rollover_does_not_fetch_tomorrows_tables(self):
        with patch.object(server, "fetch_futures_rows_for_date") as fut, \
             patch.object(server, "fetch_option_rows_for_date") as opt:
            for day, contract in [("2026/11/18", "202612"), ("2026/12/16", "202701"),
                                  ("2026/12/17", "202701")]:
                with self.subTest(day=day):
                    self.assertEqual(server.monthly_baseline_rows(day, contract, [1], [2]), (day, [1], [2]))
            with self.assertRaisesRegex(ValueError, "基準日"):
                server.monthly_baseline_rows("2026/12/15", "202701", [1], [2])
            fut.assert_not_called()
            opt.assert_not_called()

    def test_after_rollover_uses_normal_monthly_baseline(self):
        with patch.object(server, "fetch_futures_rows_for_date", return_value=[3]) as fut, \
             patch.object(server, "fetch_option_rows_for_date", return_value=[4]) as opt:
            result = server.monthly_baseline_rows("2026/12/18", "202701", [1], [2])
            self.assertEqual(result, ("2026/12/17", [3], [4]))
            fut.assert_called_once_with("2026/12/17")
            opt.assert_called_once_with("2026/12/17")

    def setUp(self):
        # Official TX daily-market rows for the November 18 settlement day.
        self.expiring = ["TX", "202611", "40950", "41071", "39385", "40025", "▲14", "▲0.03%",
                         "48144", "36931", "85075", "-", "13631", "40023", "40024", "50440", "37694"]
        self.active = ["TX", "202612", "41073", "41205", "39523", "40312", "▲205", "▲0.51%",
                       "8927", "74871", "83798", "40332", "123675", "40291", "40358", "50560", "27382"]

    def test_settlement_day_uses_the_contract_with_a_published_settlement(self):
        row = server.parse_tx_reference([["契約"], self.expiring, self.active])
        self.assertEqual(row["expiringTx"], {"contract": "202611", "high": 41071, "low": 39385})
        self.assertEqual((row["contract"], row["settlement"], row["high"], row["low"]),
                         ("202612", 40332, 41205, 39523))

    def test_refresh_preserves_final_range_for_same_session_and_month_only(self):
        old = {"contract": "202611", "high": 41071, "low": 39385}
        row = {"date": "2026/11/18", "contract": "202612", "futuresHigh": 41205}
        previous = [{**row, "futuresHigh": 41200, "expiringTx": old}]
        merged = server.merge_high_low_summary_rows([row], previous)
        self.assertEqual(merged, [{**row, "expiringTx": old}])
        self.assertNotIn("expiringTx", row)
        for other in [{**row, "contract": "202701"}, {**row, "date": "2026/11/19"}]:
            self.assertEqual(server.merge_high_low_summary_rows([other], previous)[0], other)

    def test_normal_day_keeps_near_month(self):
        self.expiring[11] = "41478"
        self.assertEqual(server.parse_tx_reference([["契約"], self.expiring, self.active])["contract"], "202611")

    def test_unpublished_settlements_do_not_become_zero_price(self):
        for missing in ("", "-", "--", "0"):
            with self.subTest(missing=missing):
                self.active[11] = missing
                with self.assertRaises(ValueError):
                    server.parse_tx_reference([["契約"], self.expiring, self.active])

    def test_rollover_notification_explains_the_reset_not_zero_trading(self):
        report = {"meta": {"date": "2026/11/18", "reportUrl": "https://example.com"},
                  "changeOverview": {"highLowAlignmentRows": [{"date": "2026/11/18", "largeTraderContract": "202612"}]}}
        text = send_daily_push.build_high_low_focus_overview(report)
        self.assertIn("換月基準 202612", text)
        self.assertIn("非當日無交易", text)


if __name__ == "__main__":
    unittest.main()
