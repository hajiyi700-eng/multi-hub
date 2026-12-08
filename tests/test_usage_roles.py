"""N07 helpers: advisory warning rules and per-role cost attribution."""

from __future__ import annotations

import json
import unittest

from harness import Platform, temp_dir, write_config, write_fixture


class WarningRuleTests(unittest.TestCase):
    def _platform(self, limits: dict | None = None):
        tmp = temp_dir()
        cfg = write_config(tmp, defaults=limits or {})
        platform = Platform(cfg)
        fixture = write_fixture(tmp)
        view = platform.scheduler.create_run(
            task_body=fixture.read_text(encoding="utf-8"),
            task_path=str(fixture),
            profile="mock",
            task_title="warnings",
        )
        return platform, view["run"]["run_id"]

    def _record(self, platform, run_id, key="req-A-777"):
        with platform.store.tx() as conn:
            platform.store.create_dispatch(
                conn,
                request_key=key,
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state="launched",
                project_dir=str(temp_dir() / "proj"),
                jobs_path=str(temp_dir() / "jobs.json"),
                jobs_sha256="x",
                request={},
            )
        return platform.store.dispatch(key)

    def test_repeated_tool_warns_without_interrupting(self):
        platform, run_id = self._platform({"repeat_tool_warning": 3})
        try:
            record = self._record(platform, run_id)
            run = platform.store.run(run_id)
            progress = {"phase": "waiting_tool", "tool": "read", "idle_seconds": 0}
            for _ in range(3):
                platform.scheduler._warn_if_suspicious(run, record, progress)
            warnings = [
                item
                for item in platform.store.events(run_id)
                if item["type"] == "stall_warning"
            ]
            self.assertEqual(len(warnings), 1)
            self.assertEqual(warnings[0]["data"]["kind"], "repeated_tool")
            self.assertEqual(warnings[0]["data"]["repeats"], 3)
            # Advisory only: the dispatch is still running.
            self.assertEqual(platform.store.dispatch("req-A-777")["state"], "launched")
        finally:
            platform.stop()

    def test_idle_warns_and_does_not_kill(self):
        platform, run_id = self._platform({"idle_warning_seconds": 1})
        try:
            record = self._record(platform, run_id, key="req-A-778")
            run = platform.store.run(run_id)
            platform.scheduler._warn_if_suspicious(
                run, record, {"phase": "waiting_model", "tool": None, "idle_seconds": 120}
            )
            warnings = [
                item
                for item in platform.store.events(run_id)
                if item["type"] == "stall_warning"
            ]
            self.assertEqual(warnings[0]["data"]["kind"], "idle")
            self.assertEqual(platform.store.dispatch("req-A-778")["state"], "launched")
        finally:
            platform.stop()


class UsageRoleTests(unittest.TestCase):
    def test_hub_usage_is_measured_and_bridge_usage_is_marked_missing(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0})
        fixture = write_fixture(tmp)
        platform = Platform(cfg).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="usage roles",
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                platform.store.create_dispatch(
                    conn,
                    request_key="req-A-880",
                    run_id=run_id,
                    hub_id="A",
                    purpose="hub_task_request",
                    state="collected",
                    project_dir=str(tmp / "proj"),
                    jobs_path=str(tmp / "jobs.json"),
                    jobs_sha256="x",
                    request={},
                )
                platform.store.update_dispatch(
                    conn,
                    "req-A-880",
                    result_json={
                        "counts": {"approved": 1},
                        "tasks": [{"review_approved": True, "checker_calls": 4,
                                   "executed": [{"command": "x", "exit_code": 0}]}],
                    },
                )
            roles = platform.scheduler.usage_by_role(run_id)
            self.assertEqual(roles["hub"]["source"], "provider")
            self.assertIn("input_tokens", roles["hub"])
            self.assertEqual(roles["sub"]["source"], "not_reported_by_bridge")
            self.assertIsNone(roles["sub"]["tokens"])
            self.assertEqual(roles["sub"]["tool_calls"], 1)
            self.assertEqual(roles["checker"]["checker_calls"], 4)
            self.assertIn("只统计中枢轮次", roles["budget_scope"])
            self.assertIn("usage_by_role", platform.scheduler.run_view(run_id))
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
