"""A07: safe pause boundaries, restart reconciliation, crash-window recovery."""

from __future__ import annotations

import json
import pathlib
import time
import unittest

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub.adms_bridge import (
    D_LAUNCHED,
    D_UNCERTAIN,
    AdmsBridge,
)
from multi_hub.protocol import canonical_sha256
from multi_hub.store import Store


class RestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(
            self.tmp, mock={"block_until": 0, "hub_delay_seconds": 0.4}
        )
        self.fixture = write_fixture(self.tmp)
        self.platform = Platform(self.config_path).start()

    def tearDown(self):
        try:
            self.platform.stop()
        except Exception:
            pass

    def _create(self, title="restart test"):
        view = self.platform.scheduler.create_run(
            task_body=self.fixture.read_text(encoding="utf-8"),
            task_path=str(self.fixture),
            profile="mock",
            task_title=title,
        )
        return view["run"]["run_id"]

    def test_state_survives_a_restart(self):
        run_id = self._create()
        wait_until(
            lambda: self.platform.store.run(run_id)["phase"] == "exploring",
            timeout=30,
            message="exploration starts",
        )
        before_events = len(self.platform.events(run_id))
        self.platform = self.platform.restart()
        run = self.platform.store.run(run_id)
        self.assertNotIn(run["phase"], {"completed", "cancelled"})
        self.assertGreaterEqual(len(self.platform.events(run_id)), before_events)
        self.assertIn(
            "recovery",
            [event["type"] for event in self.platform.events(run_id)],
            "a restart must leave a recovery record",
        )
        self.platform.wait_phase(run_id, "awaiting_approval", timeout=180)

    def test_interrupted_turn_is_requeued(self):
        run_id = self._create()
        # Insert a fake interrupted turn with one delivered-but-unprocessed message.
        hub = self.platform.store.hubs(run_id)[0]
        with self.platform.store.tx() as conn:
            message_id, _ = self.platform.store.add_message(
                conn,
                run_id=run_id,
                kind="proposal",
                from_hub="B",
                to=[hub["hub_id"]],
                payload={"summary": "held"},
                dedupe_key="restart-fixture",
            )
            turn_id = self.platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id=hub["hub_id"],
                purpose="exchange",
                route=hub["route"],
                input_message_ids=[message_id],
                input_chars=10,
                prompt_sha256="x",
            )
            self.platform.store.mark_delivered(
                conn, message_ids=[message_id], hub_id=hub["hub_id"], turn_id=turn_id
            )
        self.platform = self.platform.restart()
        turn = next(
            item for item in self.platform.store.turns(run_id) if item["turn_id"] == turn_id
        )
        self.assertEqual(turn["state"], "interrupted")
        queued = self.platform.store.queued_deliveries(run_id, hub["hub_id"])
        self.assertIn(message_id, [item["message_id"] for item in queued])


class DispatchReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(self.tmp)
        self.config = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.store = Store(self.tmp / "recovery.sqlite3")
        self.bridge = AdmsBridge(self.config, self.store)

    def tearDown(self):
        self.store.close()

    def _run(self):
        with self.store.tx() as conn:
            run_id = self.store.create_run(
                conn,
                task_path=None,
                task_sha256="x",
                task_title="t",
                task_body="body",
                constraints=[],
                preferences=[],
                profile="mock",
                roles={"hub": {"adapter": "mock"}},
                limits={},
                config_snapshot={},
            )
            self.store.emit(conn, run_id, "run_created", data={})
        return run_id

    def test_dispatch_created_before_the_bridge_recorded_it_is_adopted(self):
        """The crash window: jobs file + dispatch exist, our row still says launching."""
        run_id = self._run()
        project = self.tmp / "proj"
        self.bridge.ensure_project(project, "hub-a")
        jobs = [
            {
                "id": "req-A-001",
                "provider": "deepseek-official",
                "model": "deepseek-flash",
                "task": "noop",
                "outputs": ["subagent-1/out.txt"],
                "acceptance": ["exists"],
                "checks": [{"argv": ["python", "-c", "print('ok')"], "cwd": "subagent-1"}],
                "risk": "low",
                "permissions": "readonly",
                "adapter": "mock",
                "review_mode": "checks_only",
            }
        ]
        jobs_path = project / "jobs" / "req-A-001.json"
        jobs_path.parent.mkdir(parents=True, exist_ok=True)
        jobs_path.write_text(json.dumps(jobs), encoding="utf-8")
        digest = canonical_sha256(jobs)
        dispatch_dir = project / "main" / "dispatches" / "20260101-000000-deadbeef"
        dispatch_dir.mkdir(parents=True, exist_ok=True)
        (dispatch_dir / "jobs.json").write_text(json.dumps(jobs), encoding="utf-8")
        with self.store.tx() as conn:
            self.store.create_dispatch(
                conn,
                request_key="req-A-001",
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state="launching",
                project_dir=str(project),
                jobs_path=str(jobs_path),
                jobs_sha256=digest,
                request={"note": "crash window fixture"},
            )
        self.assertIsNone(self.store.dispatch("req-A-001")["dispatch_id"])
        notes = self.bridge.reconcile(run_id)
        record = self.store.dispatch("req-A-001")
        self.assertEqual(record["dispatch_id"], "20260101-000000-deadbeef")
        self.assertEqual(record["state"], D_LAUNCHED)
        self.assertTrue(notes)

    def test_uncertain_dispatch_needs_an_operator_decision(self):
        run_id = self._run()
        project = self.tmp / "proj2"
        self.bridge.ensure_project(project, "hub-a")
        with self.store.tx() as conn:
            self.store.create_dispatch(
                conn,
                request_key="req-A-002",
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state=D_UNCERTAIN,
                project_dir=str(project),
                jobs_path=str(project / "jobs" / "missing.json"),
                jobs_sha256="deadbeef",
                request={},
            )
        # Reconciliation must not invent a dispatch.
        self.bridge.reconcile(run_id)
        self.assertEqual(self.store.dispatch("req-A-002")["state"], D_UNCERTAIN)
        confirmed = self.bridge.confirm("req-A-002", launched=False, operator="owner")
        self.assertEqual(confirmed["state"], "confirmed_missing")
        types = [event["type"] for event in self.store.events(run_id)]
        self.assertIn("dispatch_confirmed", types)

    def test_recovery_leaves_multiple_same_hash_receipts_unclaimed(self):
        run_id = self._run()
        project = self.tmp / "duplicates"
        job = [{"id": "same-request"}]
        for name in ("first", "second"):
            folder = project / "main" / "dispatches" / name
            folder.mkdir(parents=True)
            (folder / "jobs.json").write_text(json.dumps(job), encoding="utf-8")
        with self.store.tx() as conn:
            self.store.create_dispatch(conn, request_key="req-ambiguous", run_id=run_id, hub_id="A",
                purpose="execution", state="launching", project_dir=str(project), jobs_path="jobs.json",
                jobs_sha256=canonical_sha256(job), request={})
        self.bridge.reconcile(run_id)
        record = self.store.dispatch("req-ambiguous")
        self.assertEqual(record["state"], D_UNCERTAIN)
        self.assertIsNone(record["dispatch_id"])
        self.assertIn("dispatch_uncertain", [event["type"] for event in self.store.events(run_id)])

    def test_child_environment_never_inherits_the_radeon_pin(self):
        import os

        os.environ["ADMS_EXPERIMENT_PROFILE"] = "radeon-cloud"
        try:
            env = self.bridge._env()
            self.assertNotIn("ADMS_EXPERIMENT_PROFILE", env)
        finally:
            os.environ.pop("ADMS_EXPERIMENT_PROFILE", None)


class ResumeBoundaryTests(unittest.TestCase):
    def test_paused_run_starts_no_dispatch(self):
        tmp = temp_dir()
        config_path = write_config(
            tmp, mock={"block_until": 0, "hub_delay_seconds": 0.3}
        )
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="pause boundary",
            )
            run_id = view["run"]["run_id"]
            platform.scheduler.pause(run_id, actor="owner")
            wait_until(
                lambda: platform.store.run(run_id)["paused"], timeout=40, message="paused"
            )
            self.assertEqual(platform.store.dispatches(run_id), [])
            time.sleep(1.5)
            self.assertEqual(platform.store.dispatches(run_id), [])
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
