import contextlib
import io
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import send_daily_push as push
import server


DATE, PRIOR = "2026/12/07", "2026/12/04"


class FastReleaseFetchTest(unittest.TestCase):
    def test_late_weekly_data_does_not_delay_valid_high_low_cards(self):
        report = server.load_snapshot(DATE, server.PUBLIC_BASE_URL)[0]
        report["changeOverview"]["weeklyQuickView"]["groups"] = []
        with mock.patch.dict(push.os.environ, {"DEFER_OPTION_DETAILS": "1"}), \
             mock.patch.object(push, "taifex_source_is_ready", return_value=(True, "ok")) as source, \
             mock.patch.object(push, "cached_report", return_value=(report, "key")):
            ready = push.build_ready_report(DATE, "test", fast=True, attempts=1, retry_delay=0, defer_unready=True)
            source.assert_called_once_with(DATE, include_option_oi=False)
            self.assertIs(ready, report)
            with self.assertRaisesRegex(RuntimeError, "週契約"):
                push.send_weekly_screenshot(ready, {}, "test", "test")

    def test_high_low_gate_does_not_require_option_details_but_rejects_stale_core(self):
        def read(host, path, params):
            self.assertNotIn(path, ("/cht/7/dailyIndOptChgData", "/cht/3/optDailyMarketExcel"))
            label = "商品 名稱" if "callsAndPuts" in path else "臺股期貨"
            return DATE + "<table><tr><td>" + label + "</td>" + "<td>1</td>" * 15 + "</tr></table>"

        with mock.patch.object(push, "request_html", side_effect=read) as fetch:
            self.assertEqual(push.taifex_source_is_ready(DATE), (True, "ok"))
            self.assertEqual(fetch.call_count, 3)
            self.assertFalse(push.taifex_source_is_ready("2026/12/08")[0])

    def test_pending_snapshot_survives_late_or_stale_details_and_keeps_verified_rows(self):
        report = server.load_snapshot(DATE, server.PUBLIC_BASE_URL)[0]
        report["meta"]["optionDetailsPending"] = True
        e = report["tables"].pop("E")
        report["tables"].pop("F")
        g = report["tables"].pop("G")
        for key in ("analysis", "telegram", "email"):
            report.pop(key, None)
        report["changeOverview"].pop("prediction", None)
        self.assertTrue(push.report_is_ready(report, mode="minimal", expected_date=DATE)[0])
        self.assertFalse(push.report_is_ready(report, expected_date=DATE)[0])
        oi = ("<table><tr><th>前一日</th></tr><tr><td>" + DATE + "</td><td>10</td>"
              "<td>" + PRIOR + "</td><td>9</td><td>1</td></tr></table>")
        receipt = {"date": DATE, "highLowTelegram": True, "highLowTelegramMessageIds": [1, 2, 3],
                   "highLowTelegramItemCount": 3, "weeklyTelegram": True, "weeklyTelegramMessageId": 4}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "report.json"
            path.write_text(json.dumps(report))
            with mock.patch.object(push, "snapshot_paths", return_value=(path, None)), \
                 mock.patch.object(push, "load_delivery_state", return_value=receipt), \
                 mock.patch.object(push, "publish_snapshot", return_value="ok") as publish, \
                 mock.patch.object(push, "save_snapshot") as save, \
                 mock.patch.object(server, "request_html") as fetch, \
                 mock.patch.object(server, "build_support_pressure_charts",
                                   return_value={**e, "combinedHighlights": e["highlights"]}), \
                 mock.patch.object(server, "fetch_pc_ratio", return_value=g["rows"]):
                for pages in ([oi, TimeoutError()], [oi, PRIOR], [oi, DATE, DATE]):
                    fetch.side_effect = pages
                    with self.assertRaises((TimeoutError, ValueError)):
                        push.publish_option_details(DATE)
                save.assert_not_called()
                publish.assert_not_called()
                fetch.side_effect = [oi, DATE, PRIOR]
                push.publish_option_details(DATE)
                publish.assert_called_once_with(DATE)
                updated = save.call_args.args[1]
                self.assertNotIn("optionDetailsPending", updated["meta"])
                self.assertTrue(push.report_is_ready(updated, expected_date=DATE)[0])
                for field in ("highLowAlignmentRows", "highLowAlignmentSummaryRows", "weeklyQuickView"):
                    self.assertEqual(updated["changeOverview"][field], report["changeOverview"][field])

    def test_fast_history_reuses_only_prior_matching_contract_and_recomputes_deltas(self):
        day = "2026/12/10"
        report = server.load_snapshot(day, server.PUBLIC_BASE_URL)[0]

        @server.isolated_report_fetches
        def read(date, *, fast_build, contract="202612"):
            return [server.historical_trader_positions(day, contract, options=options)
                    for options in (False, True)]

        with mock.patch.object(server, "load_snapshot", return_value=(report, None)) as load:
            self.assertEqual(read(day, fast_build=True), [None, None])
            self.assertEqual(read("2026/12/11", fast_build=False), [None, None])
            load.assert_not_called()
            self.assertEqual(read("2026/12/11", fast_build=True, contract="202701"), [None, None])
            futures, options = read("2026/12/11", fast_build=True)
            self.assertEqual([len(futures), len(options)], [2, 4])
            for row in futures + options:
                self.assertNotIn("longTop5SpecificDay", row)
                self.assertNotIn("longTop5SpecificCycle", row)
            report["tables"]["C"]["historyRows"][0]["longTop5SpecificQty"] += 1
            report["tables"]["D"]["specificRows"][0].pop("shortTop10SpecificQty")
            self.assertEqual(read("2026/12/11", fast_build=True), [None, None])

    def test_historical_price_and_pcr_reject_inconsistent_or_fallback_data(self):
        day = "2026/12/10"
        report = server.load_snapshot(day, server.PUBLIC_BASE_URL)[0]

        @server.isolated_report_fetches
        def read(date, *, fast_build):
            return server.fetch_tx_history_point(day), server.historical_calculated_ratio(day)

        with mock.patch.object(server, "load_snapshot", return_value=(report, None)), \
             mock.patch.object(server, "fetch_tx_reference_for_date", return_value="refetched") as source:
            point, ratio = read("2026/12/11", fast_build=True)
            self.assertEqual(point["settlement"], report["tables"]["E"]["txSettlement"])
            self.assertEqual(ratio["date"], day)
            source.assert_not_called()
            report["meta"]["fallbackReason"] = "unpublished"
            self.assertEqual(read("2026/12/11", fast_build=True), ("refetched", None))
            report["meta"].pop("fallbackReason")
            report["tables"]["E"]["txSettlement"] += 1
            report["tables"]["G"]["rows"][0]["oiRatio"] += 1
            self.assertEqual(read("2026/12/11", fast_build=True), ("refetched", None))

    def test_ratio_uses_dated_pages_and_skips_weekend_and_stale_returns(self):
        with mock.patch.object(server, "request_html", return_value="2026/12/03") as get, \
             mock.patch.object(server, "extract_txo_pcr_from_market_html", return_value={"callVolume": 2, "callOi": 5}):
            rows, method = server.fetch_pc_ratio_fallback(DATE, 2, market_pages={DATE: DATE})
        self.assertEqual(method, "calculated")
        self.assertEqual([row["date"] for row in rows], [DATE, "2026/12/03"])
        self.assertEqual([c.args[2]["queryDate"] for c in get.call_args_list], [PRIOR, "2026/12/03"])

    def test_timeout_diagnostics_and_bounded_retry_only_for_large_market_page(self):
        for endpoint, retry_timeout in [("optDailyMarketExcel", 30), ("callsAndPutsDate", 15)]:
            with server.fast_fetch_attempt(DATE, {}), mock.patch.object(server, "REQUEST_TIMEOUT_SECONDS", 15), \
                 mock.patch.object(server, "_throttle_request"), mock.patch.object(server.time, "sleep"), \
                 mock.patch("server.urllib.request.urlopen", side_effect=[TimeoutError(), io.BytesIO(DATE.encode())]) as get, \
                 contextlib.redirect_stdout(io.StringIO()) as log:
                server.request_html(server.TAIFEX, "/cht/3/" + endpoint, {"queryDate": DATE})
                self.assertEqual([c.kwargs["timeout"] for c in get.call_args_list], [15, retry_timeout])
                failure = json.loads(log.getvalue())
                self.assertEqual(failure["queryDate"], DATE)
                self.assertEqual(failure["path"], "/cht/3/" + endpoint)

    def test_resume_requires_same_day_receipt_and_valid_weekly_snapshot(self):
        state = {"date": DATE, "highLowTelegramItems": {"cards": 11}}
        with mock.patch.object(push, "load_delivery_state", return_value=state):
            self.assertEqual(push.resume_fast_report(DATE)["meta"]["date"], DATE)
            self.assertIsNone(push.resume_fast_report(PRIOR))
            with mock.patch.object(push, "weekly_view_is_ready", return_value=(False, "stale")):
                self.assertIsNone(push.resume_fast_report(DATE))
            state["highLowTelegramItems"]["cards"] = True
            self.assertIsNone(push.resume_fast_report(DATE))

    def test_same_attempt_reuses_only_matching_dated_html(self):
        data = {"queryDate": DATE, "commodityId": "TXO"}
        bodies = [b"old page", b"2026/12/07 ready", b"2026/12/07 other", b"2026/12/07 revised"]
        with mock.patch.object(server, "_throttle_request"), \
             mock.patch("server.urllib.request.urlopen", side_effect=map(io.BytesIO, bodies)) as fetch:
            with server.fast_fetch_attempt(DATE, {}):
                self.assertEqual(server.request_html(server.TAIFEX, "/daily", data), "old page")
                self.assertTrue(server.request_html(server.TAIFEX, "/daily", data).endswith("ready"))
                self.assertTrue(server.request_html(server.TAIFEX, "/daily", data).endswith("ready"))
                self.assertTrue(server.request_html(server.TAIFEX, "/daily", dict(data, commodityId="TX")).endswith("other"))
            with server.fast_fetch_attempt(DATE, {}):
                self.assertTrue(server.request_html(server.TAIFEX, "/daily", data).endswith("revised"))
        self.assertEqual(fetch.call_count, 4)

    def test_timeout_reuses_history_but_validation_failure_discards_it(self):
        for error, historical_calls in [(TimeoutError(), 1), (None, 2)]:
            with self.subTest(error=error):
                calls = []
                @server.cache_report_fetch
                def read(date):
                    calls.append(date)
                    return {"values": [1]}

                @server.isolated_report_fetches
                def build(date, url, *, fast_build, force_refresh):
                    read(date)
                    values = read(PRIOR)["values"]
                    self.assertEqual(values, [1])
                    values.append(2)
                    if error and calls.count(DATE) == 1:
                        raise error
                    return {"meta": {"date": date}}, "key"

                checks = [(True, "ok")] if error else [(False, "missing values"), (True, "ok")]
                with mock.patch.object(push, "taifex_source_is_ready", return_value=(True, "ok")), \
                     mock.patch.object(push, "cached_report", side_effect=build), \
                     mock.patch.object(push, "report_is_ready", side_effect=checks):
                    self.assertTrue(push.build_ready_report(DATE, "test", fast=True, attempts=2,
                                                            retry_delay=0, defer_unready=True))
                self.assertEqual(calls.count(DATE), 2)
                self.assertEqual(calls.count(PRIOR), historical_calls)
                self.assertIsNone(server.FAST_FETCH_ATTEMPT.get())

    def test_unpublished_defers_early_but_invalid_build_or_late_failure_does_not(self):
        args = dict(fast=True, attempts=1, retry_delay=0, defer_unready=True)
        with mock.patch.object(push, "datetime") as clock, mock.patch.object(push, "taifex_source_is_ready") as ready, \
             mock.patch.object(push, "cached_report", return_value=({"meta": {"date": PRIOR}}, "key")) as build:
            clock.now.return_value = datetime(2026, 12, 7, 15, 1)
            ready.return_value = False, "pending"
            self.assertIsNone(push.build_ready_report(DATE, "test", **args))
            build.assert_not_called()
            ready.return_value = True, "ok"
            with self.assertRaisesRegex(RuntimeError, PRIOR):
                push.build_ready_report(DATE, "test", **args)
            ready.return_value = False, "pending"
            clock.now.return_value = datetime(2026, 12, 7, 17, 45)
            with self.assertRaisesRegex(RuntimeError, "pending"):
                push.build_ready_report(DATE, "test", **args)

    def test_monday_history_skips_weekend_without_skipping_friday(self):
        for helper, source in [(server.fetch_futures_history_rows, "fetch_futures_rows_for_date"),
                               (server.fetch_option_history_rows, "fetch_option_rows_for_date")]:
            with mock.patch.object(server, source, return_value=[1]) as read:
                rows = helper(DATE, count=2)
                self.assertEqual([r["date"] for r in rows], [PRIOR, "2026/12/03"])
                self.assertEqual(read.call_count, 2)

    def test_workflow_ready_output_only_after_successful_publication(self):
        for outcome, expected in [("pending", "ready=false"), ("failed", ""), ("published", "ready=true")]:
            report = None if outcome == "pending" else {"meta": {"date": DATE}}
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / "outputs"
                output.touch()
                with mock.patch("sys.argv", ["send", "--date", DATE, "--snapshot-only", "--defer-unready-source"]), \
                     mock.patch.object(push, "load_delivery_state", return_value={}), \
                     mock.patch.dict(push.os.environ, {"GITHUB_OUTPUT": str(output)}), \
                     mock.patch.object(push, "build_ready_report", return_value=report), \
                     mock.patch("wantgoo_reconcile.apply_saved_reference", side_effect=lambda r: r), \
                     mock.patch.object(push, "report_is_ready", return_value=(True, "ok")), \
                     mock.patch.object(push, "save_snapshot"), mock.patch.object(push, "publish_snapshot") as publish:
                    if outcome == "failed":
                        publish.side_effect = RuntimeError("not published")
                        with self.assertRaises(RuntimeError):
                            push.main()
                    else:
                        publish.return_value = "ok"
                        push.main()
                    self.assertEqual(output.read_text().strip(), expected)
                    self.assertEqual(publish.call_count, int(outcome != "pending"))
