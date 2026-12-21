import json
import threading
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest import mock

import us_market as us


REPORT = date(2026, 12, 21)
FRIDAY = date(2026, 12, 18)
THANKSGIVING = date(2026, 11, 26)
DAYS = us.trading_sessions(REPORT)[-65:]


def cnyes(rows):
    # Daily timestamps label the US session at 00:00 UTC, newest first.
    stamps = [int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()) for d, _ in rows]
    closes = [c for _, c in rows]
    return json.dumps({"data": {"s": "ok", "t": stamps, "o": closes, "h": closes, "l": closes, "c": closes}})


def cboe(rows):
    return "DATE,OPEN,HIGH,LOW,CLOSE\n" + "".join(
        f"{day:%m/%d/%Y},{c},{c + 5},{c - 5},{c}\n" for day, c in rows
    )


def summary(symbol, closes):
    bars = {d: {"date": d.isoformat(), "open": c, "high": c + 1, "low": c - 1, "close": c}
            for d, c in zip(DAYS[-len(closes):], closes)}
    return us._summary(symbol, DAYS, bars, "test")


class USMarketTest(unittest.TestCase):
    def test_late_rerun_keeps_prior_regular_sessions_and_full_chart_averages(self):
        rows = list(zip(DAYS, range(101, 166))) + [(REPORT, 900), (THANKSGIVING, 999)]

        def read(url):
            return cboe(rows) if url == us.CBOE_VIX else cnyes(rows[::-1])

        with mock.patch.object(us, "_closed_through", return_value=REPORT + timedelta(days=4)), \
             mock.patch.object(us, "_read", side_effect=read) as requests:
            report = us.get_us_market("2026/12/21")

        self.assertEqual(requests.call_count, 5)
        urls = " ".join(call.args[0] for call in requests.call_args_list)
        for symbol in ("USS:TSM:STOCK", "GI:SOX:INDEX", "GI:IXIC:INDEX", "GI:INX:INDEX", us.CBOE_VIX):
            self.assertIn(symbol, urls)
        self.assertEqual(report["asOf"], "2026/12/21")
        self.assertEqual(report["source"], "鉅亨網 / Cboe")
        self.assertEqual(set(report["instruments"]), {"TSM", "VIX", "SOX", "NAS", "SP500"})
        for item in report["instruments"].values():
            self.assertEqual(item["date"], "2026-12-18")
            self.assertEqual(item["status"], "ok")
            self.assertEqual([b["date"] for b in item["bars"]], [d.isoformat() for d in DAYS[-30:]])
            self.assertEqual(item["bars"][0]["ma20"], 126.5)
            self.assertEqual((item["ma5"], item["ma20"], item["changePct"]), (163, 155.5, 0.61))
            self.assertEqual((item["low60"], item["high60"]), (106, 165))
        json.dumps(report, allow_nan=False)

    def test_holidays_early_closes_and_intraday_cutoff(self):
        for report, expected in [
            ("2026-11-27", "2026-11-25"), ("2026-11-30", "2026-11-27"),
            ("2026-07-06", "2026-07-02"), ("2026-04-06", "2026-04-02"),
            ("2027-01-04", "2026-12-31"), ("2028-01-03", "2027-12-31"),
        ]:
            self.assertEqual(us.trading_sessions(date.fromisoformat(report))[-1].isoformat(), expected)
        with mock.patch.object(us, "datetime", wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 21, 16, 10, tzinfo=us.EASTERN)
            self.assertEqual(us._closed_through(), date(2026, 12, 20))
            clock.now.assert_called_once_with(us.EASTERN)
        rows = [(FRIDAY, 100), (REPORT, 200)]
        with mock.patch.object(us, "_read", return_value=cnyes(rows)):
            early = us._instrument("TSM", us.trading_sessions(REPORT + timedelta(days=1)), FRIDAY)
        self.assertEqual((early["date"], early["status"]), ("2026-12-18", "stale"))
        self.assertEqual(early["bars"][-1]["close"], 100)
        self.assertEqual(early["signal"], "資料尚未更新")

    def test_bad_ohlc_and_a_gap_do_not_invent_a_return_or_cross(self):
        rows = list(zip(DAYS, range(101, 166)))
        data = json.loads(cnyes(rows))
        data["data"]["h"][-2] = 1
        data["data"]["l"][-3] = None
        data["data"]["o"][-4] = float("nan")
        data["data"]["c"][-5] = True
        with mock.patch.object(us, "_read", side_effect=[json.dumps(data), TimeoutError()]):
            result = us._instrument("TSM", DAYS, FRIDAY)
        self.assertEqual(result["bars"][-2]["close"], 160)
        self.assertIsNone(result["changePct"])
        self.assertIsNone(result["ma5"])
        self.assertIsNone(result["ma20"])
        self.assertIsNone(result["percentile60"])
        self.assertNotIn("穿", result["signal"])
        json.dumps(result, allow_nan=False)

    def test_per_symbol_fallback_validates_instrument_and_granularity(self):
        stamp = int(datetime(2026, 12, 18, 9, 30, tzinfo=us.EASTERN).timestamp())
        for symbol, interval, expected in [("^IXIC", "1d", "ok"), ("^NDX", "1d", "missing"),
                                           ("^IXIC", "5m", "missing")]:
            result = {"meta": {"symbol": symbol, "dataGranularity": interval}, "timestamp": [stamp],
                      "indicators": {"quote": [{"open": [2], "high": [4], "low": [1], "close": [3]}]}}
            fallback = json.dumps({"chart": {"result": [result]}})
            with mock.patch.object(us, "_read", side_effect=[TimeoutError(), fallback]) as source:
                nas = us._instrument("NAS", DAYS, FRIDAY)
            self.assertIn("/%5EIXIC?", source.call_args.args[0])
            self.assertEqual(nas["status"], expected)
            if expected == "ok":
                self.assertEqual(nas["source"], "Yahoo Finance")
                self.assertIsNone(nas["changePct"])
            else:
                self.assertIsNone(nas["date"])
                self.assertEqual(nas["bars"], [])

    def test_recent_history_gaps_prefer_one_complete_source_over_more_old_rows(self):
        # A bad candle 55 sessions ago can invalidate the rank while the chart looks fine.
        primary = [(d, [100] * 4) for d in DAYS if d != DAYS[-55]]
        fallback = [(d, [110] * 4) for d in DAYS[-60:]]
        with mock.patch.object(us, "_rows", side_effect=[primary, fallback]):
            result = us._instrument("SP500", DAYS, FRIDAY)
        self.assertEqual(result["source"], "Yahoo Finance")
        self.assertEqual((result["ma20"], result["low60"], result["high60"]), (110, 110, 110))

    def test_tsm_price_and_average_crosses_and_slope_reversal(self):
        up = summary("TSM", [100] * 19 + [90, 120])
        down = summary("TSM", [100] * 19 + [110, 80])
        self.assertEqual(up["signal"], "收盤上穿 5 日線，5 日線上穿 20 日線，5 日線轉升")
        self.assertEqual(down["signal"], "收盤下穿 5 日線，5 日線下穿 20 日線，5 日線轉降")
        self.assertNotIn("穿", summary("TSM", list(range(100, 130)))["signal"])

    def test_vix_uses_60_closes_with_tied_ranks_and_no_short_history_estimate(self):
        for values, pct, signal in [
            (list(range(1, 61)), 100, "相對高檔"), (list(range(60, 0, -1)), 0, "相對低檔"),
            ([20] * 60, 50, "中間區間"), ([20] * 59, None, "不足"),
        ]:
            vix = summary("VIX", values)
            self.assertEqual(vix["percentile60"], pct)
            self.assertIn(signal, vix["signal"])
        for latest, signal in [(48.5, "相對高檔"), (47.5, "中間區間"), (11.5, "相對低檔"), (12.5, "中間區間")]:
            self.assertIn(signal, summary("VIX", list(range(1, 60)) + [latest])["signal"])

    def test_stalled_provider_does_not_delay_other_results_or_mutate_returned_report(self):
        release = threading.Event()
        finished = threading.Event()
        valid = cnyes(list(zip(DAYS, range(101, 166))))

        def read(url):
            if url == us.CBOE_VIX:
                release.wait(timeout=2)
                finished.set()
                return cboe(list(zip(DAYS, range(101, 166))))
            if "SOX" in url:
                raise TimeoutError()
            return valid

        with mock.patch.object(us, "_closed_through", return_value=FRIDAY), \
             mock.patch.object(us, "_read", side_effect=read), mock.patch.object(us, "TOTAL_TIMEOUT", 0.2):
            try:
                results = us.get_us_market("2026/12/21")["instruments"]
                self.assertFalse(finished.is_set())
            finally:
                release.set()
            self.assertTrue(finished.wait(timeout=2))
        self.assertEqual([results[key]["status"] for key in ("TSM", "NAS", "SP500")], ["ok"] * 3)
        for key in ("SOX", "VIX"):
            self.assertEqual(results[key]["status"], "missing")
            self.assertIsNone(results[key]["date"])
            self.assertIsNone(results[key]["changePct"])
            self.assertEqual(results[key]["bars"], [])
