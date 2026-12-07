import io
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import send_daily_push as push
import server


DATE, PRIOR = "2026/12/07", "2026/12/04"


class FastReleaseFetchTest(unittest.TestCase):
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
