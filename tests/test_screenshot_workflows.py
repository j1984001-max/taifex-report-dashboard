import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


class ScreenshotWorkflowTest(unittest.TestCase):
    def test_option_backfill_follows_verification_and_cannot_resend(self):
        workflow = yaml.safe_load((ROOT / ".github/workflows/high-low-fast-push.yml").read_text())
        steps = workflow["jobs"]["high-low-fast-push"]["steps"]
        source = next(step for step in steps if step.get("id") == "source")
        verify = next(step for step in steps if step.get("name") == "Verify high-low delivery")
        details = next(step for step in steps if "publish_option_details" in step.get("run", ""))
        self.assertEqual(source["env"]["DEFER_OPTION_DETAILS"], "1")
        self.assertLess(steps.index(verify), steps.index(details))
        self.assertIn("steps.send.outcome == 'success'", details["if"])
        self.assertNotIn("TELEGRAM_BOT_TOKEN", details["env"])
        self.assertTrue(details["continue-on-error"])

    def test_receipt_not_upstream_conclusion_controls_next_release(self):
        jobs = yaml.safe_load((ROOT / ".github/workflows/high-low-prearm.yml").read_text())["jobs"]
        self.assertNotIn("conclusion", jobs["plan"]["if"])
        self.assertIn("needs.plan.outputs.date", jobs["standby"]["if"])

    def test_fast_sender_explicitly_arms_only_after_attempting_delivery(self):
        def load(name):
            return yaml.safe_load((ROOT / ".github/workflows" / name).read_text())

        fast = load("high-low-fast-push.yml")["jobs"]
        handoff = fast["arm-next-release"]
        self.assertEqual(handoff["needs"], "high-low-fast-push")
        self.assertIn("send_started_at != ''", handoff["if"])
        self.assertEqual(handoff["permissions"], {"actions": "write"})
        self.assertIn("steps.send.outputs.started_at", fast["high-low-fast-push"]["outputs"]["send_started_at"])
        send = next(s for s in fast["high-low-fast-push"]["steps"] if s.get("id") == "send")
        self.assertIn("started_at=", send["run"])
        backup = load("high-low-prearm.yml")
        triggers = backup.get("on", backup.get(True))
        self.assertEqual(set(triggers), {"workflow_dispatch"})
        for key in triggers["workflow_dispatch"]["inputs"]:
            self.assertIn(f"-f {key}=", handoff["steps"][0]["run"])

    def test_browser_jobs_use_the_supported_pinned_runner(self):
        browser_jobs = []
        for path in sorted((ROOT / ".github/workflows").glob("*.yml")):
            workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
            for name, job in workflow.get("jobs", {}).items():
                steps = job.get("steps", [])
                if not any("playwright install" in step.get("run", "") for step in steps):
                    continue
                browser_jobs.append((path.name, name))
                with self.subTest(workflow=path.name, job=name):
                    self.assertEqual(job["runs-on"], "ubuntu-24.04")
                    for step in steps:
                        if step.get("uses", "").startswith("actions/cache@"):
                            key = step.get("with", {}).get("key", "")
                            if "playwright" in key:
                                self.assertIn("ubuntu-24.04", key)
                                self.assertIn("runner.arch", key)
        self.assertEqual(len(browser_jobs), 9)

    def test_completed_daily_deliveries_skip_browser_setup_and_cache(self):
        for name in ("daily-push.yml", "daily-push-watchdog.yml"):
            workflow = yaml.safe_load((ROOT / ".github/workflows" / name).read_text(encoding="utf-8"))
            for job in workflow["jobs"].values():
                steps = {step.get("name"): step for step in job.get("steps", [])}
                for step_name in ("Cache Playwright browsers", "Install screenshot dependencies"):
                    with self.subTest(workflow=name, step=step_name):
                        self.assertEqual(steps[step_name]["if"], "steps.target.outputs.run == 'true' && steps.target.outputs.complete != 'true'")

    def test_full_report_follows_fast_push_and_watchdog_cannot_send_concurrently(self):
        workflows = [yaml.safe_load((ROOT / ".github/workflows" / name).read_text(encoding="utf-8"))
                     for name in ("daily-push.yml", "daily-push-watchdog.yml")]
        trigger = workflows[0].get("on", workflows[0].get(True))
        self.assertEqual(trigger["workflow_run"]["workflows"], ["TAIFEX High-Low Fast Push"])
        self.assertEqual(workflows[0]["concurrency"], workflows[1]["concurrency"])
        for workflow in workflows:
            steps = next(iter(workflow["jobs"].values()))["steps"]
            checkout = next(step for step in steps if step.get("name") == "Checkout")
            self.assertEqual(checkout["with"]["ref"], "main")
            verifier = next(step for step in steps if step.get("name") == "Verify published snapshot")
            self.assertIn("steps.target.outputs.run == 'true'", verifier["if"])


if __name__ == "__main__":
    unittest.main()
