"""N06: live progress while a process is running, and interrupt semantics."""

from __future__ import annotations

import json
import pathlib
import time
import unittest

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub import protocol


class ProgressTests(unittest.TestCase):
    def test_hub_turn_progress_is_recorded_and_streamed(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0, "hub_delay_seconds": 0.6})
        fixture = write_fixture(tmp)
        platform = Platform(cfg).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="progress",
            )
            run_id = view["run"]["run_id"]
            wait_until(
                lambda: platform.store.run(run_id)["phase"] in {"exchanging", "awaiting_approval"},
                timeout=180,
                message="run produces turns",
            )
            progress_events = [
                event
                for event in platform.store.events(run_id)
                if event["type"] == "hub_turn_progress"
            ]
            self.assertTrue(progress_events, "a running turn must report progress")
            phases = {event["data"].get("phase") for event in progress_events}
            self.assertTrue(phases & {"waiting_model", "finished"})
            turns = [item for item in platform.store.turns(run_id) if item["progress"]]
            self.assertTrue(turns, "turn rows keep the last progress snapshot")
            self.assertIn(turns[0]["progress"].get("phase"), {"waiting_model", "finished"})
        finally:
            platform.stop()

    def test_dispatch_progress_reads_the_native_progress_line(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0})
        platform = Platform(cfg)
        try:
            project = tmp / "proj"
            dispatch_id = "20260101-000000-abcdef"
            base = project / "main" / "dispatches" / dispatch_id
            base.mkdir(parents=True)
            (base / "dispatch.json").write_text(
                json.dumps({"status": "running", "pid": 4242}), encoding="utf-8"
            )
            (base / "stderr.log").write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "multi_progress": {
                                    "workspace": "subagent-1",
                                    "phase": "running",
                                    "role": "subagent",
                                    "elapsed_seconds": 95,
                                    "idle_seconds": 3,
                                    "event_bytes": 80465,
                                    "last_activity": {"phase": "step_start", "tool": "read"},
                                }
                            }
                        )
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            record = {
                "project_dir": str(project),
                "dispatch_id": dispatch_id,
            }
            progress = platform.scheduler._dispatch_progress(record)
            self.assertIsNotNone(progress)
            self.assertEqual(progress["phase"], "waiting_tool")
            self.assertEqual(progress["tool"], "read")
            self.assertEqual(progress["elapsed_seconds"], 95)
        finally:
            platform.stop()

    def test_run_view_exposes_seat_progress(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0, "hub_delay_seconds": 0.4})
        fixture = write_fixture(tmp)
        platform = Platform(cfg).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="progress view",
            )
            run_id = view["run"]["run_id"]
            detail = wait_until(
                lambda: (
                    lambda v: v if any(hub["progress"] for hub in v["hubs"]) else None
                )(platform.scheduler.run_view(run_id)),
                timeout=60,
                message="a hub reports progress in the run view",
            )
            busy = [hub for hub in detail["hubs"] if hub["progress"]]
            self.assertTrue(busy)
            self.assertIn("phase", busy[0]["progress"])
        finally:
            platform.stop()


class InterruptTests(unittest.TestCase):
    def _platform(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0, "hub_delay_seconds": 3.0})
        fixture = write_fixture(tmp)
        platform = Platform(cfg).start()
        view = platform.scheduler.create_run(
            task_body=fixture.read_text(encoding="utf-8"),
            task_path=str(fixture),
            profile="mock",
            task_title="interrupt",
        )
        return platform, view["run"]["run_id"]

    def test_interrupting_a_turn_keeps_the_seat_usable(self):
        platform, run_id = self._platform()
        try:
            busy = wait_until(
                lambda: next(
                    (turn for turn in platform.store.turns(run_id) if turn["state"] == "running"),
                    None,
                ),
                timeout=60,
                message="a turn is running",
            )
            platform.scheduler.interrupt_turn(
                run_id, busy["turn_id"], actor="owner", reason="test"
            )
            wait_until(
                lambda: (
                    next(
                        (turn for turn in platform.store.turns(run_id)
                         if turn["turn_id"] == busy["turn_id"]),
                        {},
                    ).get("state")
                    in {"interrupted", "failed", "committed"}
                ),
                timeout=40,
                message="the turn settles",
            )
            turn = next(
                item for item in platform.store.turns(run_id) if item["turn_id"] == busy["turn_id"]
            )
            self.assertEqual(turn["state"], "interrupted")
            hub = platform.store.hub(run_id, busy["hub_id"])
            self.assertNotEqual(hub["status"], protocol.HUB_FAILED)
            types = [event["type"] for event in platform.store.events(run_id)]
            self.assertIn("interrupt_requested", types)
            self.assertIn("turn_interrupted", types)
        finally:
            platform.stop()

    def test_interrupting_a_settled_turn_is_refused(self):
        platform, run_id = self._platform()
        try:
            wait_until(
                lambda: platform.store.run(run_id)["phase"] in {"exchanging", "awaiting_approval"},
                timeout=180,
                message="run settles",
            )
            turn = platform.store.turns(run_id)[0]
            with self.assertRaises(Exception):
                platform.scheduler.interrupt_turn(run_id, turn["turn_id"], actor="owner")
        finally:
            platform.stop()

    def test_interrupting_a_dispatch_marks_it_interrupted(self):
        tmp = temp_dir()
        cfg = write_config(tmp, mock={"block_until": 0})
        platform = Platform(cfg)
        try:
            fixture = write_fixture(tmp)
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="dispatch interrupt",
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                platform.store.create_dispatch(
                    conn,
                    request_key="req-A-900",
                    run_id=run_id,
                    hub_id="A",
                    purpose="hub_task_request",
                    state="launched",
                    project_dir=str(tmp / "proj"),
                    jobs_path=str(tmp / "jobs.json"),
                    jobs_sha256="x",
                    request={},
                )
                platform.store.update_dispatch(
                    conn, "req-A-900", dispatch_id="20260101-000000-dead", pid=999999
                )
            platform.scheduler.interrupt_dispatch(
                run_id, "req-A-900", actor="owner", reason="test"
            )
            record = platform.store.dispatch("req-A-900")
            self.assertEqual(record["state"], "interrupted")
            self.assertIn("interrupted by owner", record["error"])
            event = [
                item
                for item in platform.store.events(run_id)
                if item["type"] == "interrupt_requested"
            ][0]
            self.assertEqual(event["data"]["target"], "dispatch")
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
