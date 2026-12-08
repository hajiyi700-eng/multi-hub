"""Operator control: pause, resume, cancel, idempotency, constraints, holds."""

from __future__ import annotations

import time
import unittest

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub.scheduler import RunStateError


class PauseResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(
            self.tmp, mock={"block_until": 0, "hub_delay_seconds": 0.8}
        )
        self.fixture = write_fixture(self.tmp)
        self.platform = Platform(self.config_path).start()

    def tearDown(self):
        self.platform.stop()

    def _create(self):
        view = self.platform.scheduler.create_run(
            task_body=self.fixture.read_text(encoding="utf-8"),
            task_path=str(self.fixture),
            profile="mock",
            task_title="pause test",
        )
        return view["run"]["run_id"]

    def test_pause_stops_new_turns_and_resume_continues(self):
        run_id = self._create()
        self.platform.scheduler.pause(run_id, actor="owner")
        wait_until(
            lambda: self.platform.store.run(run_id)["paused"],
            timeout=40,
            message="run becomes paused",
        )
        self.assertEqual(self.platform.store.run(run_id)["paused"], True)
        turns_after_pause = len(self.platform.store.turns(run_id))
        time.sleep(2.0)
        self.assertEqual(
            len(self.platform.store.turns(run_id)),
            turns_after_pause,
            "a paused run must not start new model turns",
        )
        view = self.platform.scheduler.run_view(run_id)
        self.assertEqual(view["pause_state"], "paused")
        self.platform.scheduler.resume(run_id, actor="owner")
        wait_until(
            lambda: not self.platform.store.run(run_id)["paused"],
            timeout=20,
            message="run resumes",
        )
        wait_until(
            lambda: self.platform.store.run(run_id)["phase"] == "awaiting_approval",
            timeout=120,
            message="run continues to awaiting_approval after resume",
        )

    def test_cancel_marks_run_and_hubs(self):
        run_id = self._create()
        self.platform.scheduler.cancel(run_id, actor="owner")
        run = self.platform.store.run(run_id)
        self.assertEqual(run["phase"], "cancelled")
        statuses = {hub["status"] for hub in self.platform.store.hubs(run_id)}
        self.assertEqual(statuses, {"cancelled"})
        self.assertIn("cancelled", [event["type"] for event in self.platform.events(run_id)])

    def test_pause_and_resume_events_are_recorded(self):
        run_id = self._create()
        self.platform.scheduler.pause(run_id, actor="owner")
        wait_until(lambda: self.platform.store.run(run_id)["paused"], timeout=40)
        self.platform.scheduler.resume(run_id, actor="owner")
        types = [event["type"] for event in self.platform.events(run_id)]
        self.assertIn("pause_requested", types)
        self.assertIn("paused", types)
        self.assertIn("resumed", types)


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(self.tmp, mock={"block_until": 0})
        self.fixture = write_fixture(self.tmp)
        self.platform = Platform(self.config_path).start()

    def tearDown(self):
        self.platform.stop()

    def test_same_key_same_body_returns_same_run(self):
        body = self.fixture.read_text(encoding="utf-8")
        first = self.platform.scheduler.create_run(
            task_body=body,
            profile="mock",
            idempotency_key="k1",
            request_sha256="h1",
        )
        second = self.platform.scheduler.create_run(
            task_body=body,
            profile="mock",
            idempotency_key="k1",
            request_sha256="h1",
        )
        self.assertEqual(first["run"]["run_id"], second["run"]["run_id"])
        self.assertTrue(second.get("idempotent_replay"))
        self.assertEqual(len(self.platform.store.runs()), 1)

    def test_same_key_different_body_conflicts(self):
        self.platform.scheduler.create_run(
            task_body="task one", profile="mock", idempotency_key="k2", request_sha256="h1"
        )
        with self.assertRaises(RunStateError):
            self.platform.scheduler.create_run(
                task_body="task two", profile="mock", idempotency_key="k2", request_sha256="h2"
            )


class ConstraintUpdateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(self.tmp)
        self.fixture = write_fixture(self.tmp)
        self.platform = Platform(self.config_path).start()

    def tearDown(self):
        self.platform.stop()

    def test_new_constraint_invalidates_the_pending_plan(self):
        view = self.platform.scheduler.create_run(
            task_body=self.fixture.read_text(encoding="utf-8"),
            task_path=str(self.fixture),
            profile="mock",
            task_title="constraint test",
            constraints=["original constraint"],
        )
        run_id = view["run"]["run_id"]
        self.platform.wait_phase(run_id, "awaiting_approval", timeout=150)
        plan = self.platform.store.latest_plan(run_id)
        self.assertEqual(plan["status"], "candidate")

        result = self.platform.scheduler.append_user_message(
            run_id,
            text="新增硬约束：缓冲上限必须可以在运行时调整。",
            kind="constraint",
            actor="owner",
            constraints=["缓冲上限必须可以在运行时调整"],
        )
        self.assertTrue(result["created"])

        run = self.platform.store.run(run_id)
        self.assertEqual(run["phase"], "exchanging")
        self.assertIn("缓冲上限必须可以在运行时调整", run["constraints"])
        stale = self.platform.store.plan_version(run_id, plan["plan_id"], plan["version"])
        self.assertEqual(stale["status"], "invalid")
        types = [event["type"] for event in self.platform.events(run_id)]
        self.assertIn("constraints_updated", types)
        self.assertIn("operator_message", types)


if __name__ == "__main__":
    unittest.main()
