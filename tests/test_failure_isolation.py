"""A08: one broken seat must not stop the other two."""

from __future__ import annotations

import unittest

from harness import Platform, temp_dir, write_config, write_fixture


class FailureIsolationTests(unittest.TestCase):
    def _run_with_failure(self, kind: str, hub: str = "B"):
        tmp = temp_dir()
        config_path = write_config(
            tmp,
            mock={"block_until": 0, "fail_hubs": {hub: {"kind": kind}}},
            defaults={"first_draft_deadline_seconds": 4, "turn_timeout_seconds": 3},
        )
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title=f"failure isolation: {kind}",
            )
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", "failed", timeout=180)
            return platform, run_id
        except Exception:
            platform.stop()
            raise

    def _assert_healthy_neighbours(self, platform, run_id, broken_hub):
        run = platform.store.run(run_id)
        self.assertEqual(run["phase"], "awaiting_approval", run["error"])
        hubs = {hub["hub_id"]: hub for hub in platform.store.hubs(run_id)}
        broken = hubs[broken_hub]
        self.assertIn(
            broken["status"], {"failed", "timeout", "unavailable"},
            "the injected failure must be visible on the broken seat",
        )
        self.assertTrue(broken["last_error"])
        survivors = [hubs[hub] for hub in hubs if hub != broken_hub]
        self.assertTrue(all(seat["rounds_completed"] >= 1 for seat in survivors))
        proposals = platform.store.latest_proposal_versions(run_id)
        authors = {item["hub_id"] for item in proposals.values()}
        self.assertTrue(authors & {survivors[0]["hub_id"], survivors[1]["hub_id"]})
        plan = platform.store.latest_plan(run_id)
        self.assertIsNotNone(plan, "the surviving seats must still converge on a plan")
        return run, hubs, plan

    def test_timeout_seat(self):
        platform, run_id = self._run_with_failure("timeout")
        try:
            _, hubs, _ = self._assert_healthy_neighbours(platform, run_id, "B")
            self.assertEqual(hubs["B"]["status"], "timeout")
            self.assertEqual(hubs["B"]["failure_kind"], "timeout")
            events = platform.events(run_id)
            failed = [
                event for event in events
                if event["type"] == "hub_turn_failed" and event["hub_id"] == "B"
            ]
            self.assertTrue(failed)
            self.assertEqual(failed[0]["data"]["kind"], "timeout")
        finally:
            platform.stop()

    def test_invalid_json_seat(self):
        platform, run_id = self._run_with_failure("invalid_json")
        try:
            _, hubs, _ = self._assert_healthy_neighbours(platform, run_id, "B")
            self.assertEqual(hubs["B"]["status"], "failed")
            self.assertEqual(hubs["B"]["failure_kind"], "invalid_output")
            retries = [
                event for event in platform.events(run_id)
                if event["type"] == "hub_format_retry" and event["hub_id"] == "B"
            ]
            self.assertTrue(retries, "the format-repair path must be recorded")
        finally:
            platform.stop()

    def test_unavailable_route_seat(self):
        platform, run_id = self._run_with_failure("unavailable")
        try:
            _, hubs, _ = self._assert_healthy_neighbours(platform, run_id, "B")
            self.assertEqual(hubs["B"]["status"], "unavailable")
            self.assertEqual(hubs["B"]["failure_kind"], "route_unavailable")
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
