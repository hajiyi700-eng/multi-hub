"""Acceptance test suite covering all 7 remediation items from the joint audit."""

from __future__ import annotations

import concurrent.futures
import json
import os
import pathlib
import re
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness import Platform, wait_until, write_config  # noqa: E402
from multi_hub import protocol  # noqa: E402
from multi_hub.__main__ import Client, render_report_markdown  # noqa: E402
from multi_hub.antigravity_adapter import AntigravityAdapter  # noqa: E402
from multi_hub.direct_sub_runner import _run_checks, run_direct_jobs  # noqa: E402
from multi_hub.local_tools import agy_workspace_permissions  # noqa: E402
from multi_hub.mcp_server import McpBridge  # noqa: E402
from multi_hub.server import serve  # noqa: E402


def _write_cmd_script(directory: pathlib.Path, name: str, py_body: str) -> pathlib.Path:
    py_path = directory / f"{name}.py"
    py_path.write_text(py_body, encoding="utf-8")
    if os.name == "nt":
        cmd_path = directory / f"{name}.cmd"
        cmd_path.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_path}" %*\r\n', encoding="utf-8")
        return cmd_path
    sh_path = directory / f"{name}.sh"
    sh_path.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{py_path}" "$@"\n', encoding="utf-8")
    sh_path.chmod(0o755)
    return sh_path


def _create_branched_run(platform: Platform, project: pathlib.Path, **extra):
    return platform.scheduler.create_run(
        task_title=extra.pop("task_title", "Audit v3"),
        task_body=extra.pop("task_body", "Verify audit remediation."),
        project_dir=str(project),
        profile=extra.pop("profile", "mock"),
        limits={
            "workflow": "branched",
            "execution_policy": "adaptive",
            "hubs": extra.pop("hubs", ["A", "B", "C"]),
            **extra.pop("limits", {}),
        },
        **extra,
    )["run"]["run_id"]


class Item1CancelInterruptRecoveryTests(unittest.TestCase):
    def test_cancel_rejects_late_turn_commit_and_blocks_new_dispatches(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                hub = platform.store.hub(run_id, "A")
                with platform.store.tx() as conn:
                    turn_id = platform.store.create_turn(
                        conn,
                        run_id=run_id,
                        hub_id="A",
                        purpose="explore",
                        route=hub["route"],
                        input_message_ids=[],
                        input_chars=10,
                        prompt_sha256="abc",
                    )

                platform.scheduler.cancel(run_id, actor="owner")
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_CANCELLED)

                late_actions = protocol.parse_hub_output(
                    json.dumps(
                        {
                            "actions": [
                                {
                                    "kind": "proposal",
                                    "title": "Late proposal",
                                    "approach": "Should never commit after cancel",
                                    "assumptions": ["none"],
                                    "verification": "none",
                                },
                                {
                                    "kind": "task_request",
                                    "question": "Should never dispatch after cancel",
                                    "purpose": "verify",
                                    "expected_outputs": ["out.txt"],
                                    "acceptance": ["out.txt exists"],
                                    "risk": "low",
                                },
                            ]
                        },
                        ensure_ascii=False,
                    )
                )
                committed = platform.scheduler._commit_turn(
                    run, hub, turn_id, "explore", late_actions, "{}", {"source": "provider", "output_tokens": 5}, 0
                )
                self.assertFalse(committed)
                self.assertEqual(platform.store.proposals(run_id), [])
                self.assertEqual(platform.store.dispatches(run_id), [])
                self.assertEqual(platform.store.turn(turn_id)["state"], "cancelled")
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_CANCELLED)

                platform.scheduler._launch_dispatch_request(
                    run,
                    hub,
                    {
                        "message_id": "msg_late",
                        "action": {
                            "question": "Late verify",
                            "purpose": "verify",
                            "expected_outputs": [],
                            "risk": "low",
                        },
                    },
                )
                self.assertEqual(platform.store.dispatches(run_id), [])
            finally:
                platform.stop()

    def test_direct_interrupt_kills_worker_pid_and_prevents_collected_overwrite(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            slow_worker = _write_cmd_script(
                root,
                "slow_agy",
                (
                    "import json, pathlib, sys, time\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('started.flag').write_text('1', encoding='utf-8')\n"
                    "time.sleep(15)\n"
                    "pathlib.Path('out.txt').write_text('done', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(slow_worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-slow": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "direct_interrupt"
                route = {"adapter": "antigravity", "provider": "antigravity", "model": "default", "backend": "cli"}
                job = {
                    "id": "slow-task-1",
                    "workspace": "subagent-1",
                    "task": "Sleep then write out.txt",
                    "outputs": ["subagent-1/out.txt"],
                    "checks": [],
                }
                fut = platform.scheduler._sub_pool.submit(
                    run_direct_jobs,
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="A",
                    purpose="hub_task_request",
                    request_key="req-A-slow",
                    project_dir=direct_root,
                    route=route,
                    jobs=[job],
                    request_meta={"message_id": "msg_slow"},
                    permission_mode="workspace-write",
                )
                wait_until(
                    lambda: (platform.store.dispatch("req-A-slow") or {}).get("progress", {}).get("pid"),
                    timeout=15,
                    message="direct worker records PID",
                )
                platform.scheduler.interrupt_dispatch(run_id, "req-A-slow", actor="owner", reason="stop slow")
                fut.result(timeout=15)
                final_dispatch = platform.store.dispatch("req-A-slow")
                self.assertEqual(final_dispatch["state"], "interrupted")
                interrupt_ev = [e for e in platform.events(run_id, types=("interrupt_requested",))]
                self.assertTrue(interrupt_ev)
                self.assertTrue(interrupt_ev[-1]["data"]["killed"])
                self.assertNotIn("dispatch_collected", platform.event_types(run_id))
            finally:
                platform.stop()

    def test_recovery_real_agy_event_result_is_recognized_and_idempotent(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                with platform.store.tx() as conn:
                    turn_id = platform.store.create_turn(
                        conn,
                        run_id=run_id,
                        hub_id="A",
                        purpose="explore",
                        route={"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-hydrogen-high"},
                        input_message_ids=[],
                        input_chars=50,
                        prompt_sha256="sha-agy",
                    )
                proposal_json = json.dumps(
                    {
                        "actions": [
                            {
                                "kind": "proposal",
                                "title": "Recovered AGY proposal",
                                "approach": "Parsed from real event:result envelope",
                                "assumptions": ["local"],
                                "verification": "unit test",
                            }
                        ]
                    },
                    ensure_ascii=False,
                )
                agy_ndjson = "\n".join([
                    json.dumps({"event": "init", "init": {"conversation_id": "conv-real-1"}}),
                    json.dumps({
                        "event": "step_update",
                        "step_update": {
                            "step_index": 0,
                            "step_type": "agent_response",
                            "text_delta": proposal_json,
                            "usage": {"input_tokens": 120, "output_tokens": 45},
                        },
                    }),
                    json.dumps({
                        "event": "result",
                        "result": {
                            "conversation_id": "conv-real-1",
                            "status": "SUCCESS",
                            "response": proposal_json,
                        },
                    }),
                ])
                log_path = platform.scheduler._turn_event_log(run_id, turn_id)
                log_path.write_text(agy_ndjson + "\n", encoding="utf-8")

                stale_turn_snapshot = platform.store.turn(turn_id)
                self.assertTrue(platform.scheduler._commit_recovered_turn(run, stale_turn_snapshot))
                self.assertEqual(len(platform.store.proposals(run_id)), 1)
                self.assertEqual(platform.store.turn(turn_id)["state"], "committed")
                self.assertEqual(platform.store.hub(run_id, "A")["rounds_completed"], 1)
                self.assertEqual(platform.store.hub(run_id, "A")["session_id"], "conv-real-1")

                # Replaying recovery with the stale running turn dict must be a strict no-op.
                self.assertFalse(platform.scheduler._commit_recovered_turn(run, stale_turn_snapshot))
                self.assertEqual(len(platform.store.proposals(run_id)), 1)
                committed_events = platform.events(run_id, types=("hub_turn_completed",))
                self.assertEqual(len(committed_events), 1)
            finally:
                platform.stop()


class Item2DirectVerificationIsolationTests(unittest.TestCase):
    def test_concurrent_direct_verifications_isolate_workspaces_and_stage_reference(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            (project / "reference").mkdir(parents=True)
            (project / "reference" / "spec.txt").write_text("SPEC-OK-42", encoding="utf-8")

            worker = _write_cmd_script(
                root,
                "verify_worker",
                (
                    "import json, pathlib, sys, time\n"
                    "prompt = sys.stdin.read()\n"
                    "ref = pathlib.Path('reference/spec.txt')\n"
                    "assert ref.is_file(), f'missing reference in {pathlib.Path.cwd()}'\n"
                    "tag = 'first' if 'VERIFY_ONE' in prompt else 'second'\n"
                    "time.sleep(0.2)\n"
                    "pathlib.Path('result.txt').write_text(f'{tag}:{ref.read_text()}:{pathlib.Path.cwd().name}', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': f'wrote {tag}', 'usage': {'input_tokens': 10, 'output_tokens': 5}}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-verify": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"direct-verify": {"hub": "mock", "sub": "agy-verify", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="direct-verify")
                run = platform.store.run(run_id)
                hub = platform.store.hub(run_id, "A")

                req1 = {
                    "message_id": "msg_v1",
                    "action": {
                        "question": "VERIFY_ONE check reference",
                        "purpose": "verify",
                        "expected_outputs": ["result.txt"],
                        "risk": "low",
                        "permissions": "workspace",
                        "acceptance": ["read spec"],
                    },
                }
                req2 = {
                    "message_id": "msg_v2",
                    "action": {
                        "question": "VERIFY_TWO check reference",
                        "purpose": "verify",
                        "expected_outputs": ["result.txt"],
                        "risk": "low",
                        "permissions": "workspace",
                        "acceptance": ["read spec"],
                    },
                }
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(platform.scheduler._launch_dispatch_request, run, hub, req1)
                    f2 = pool.submit(platform.scheduler._launch_dispatch_request, run, hub, req2)
                    f1.result(timeout=20)
                    f2.result(timeout=20)

                wait_until(
                    lambda: len(platform.store.dispatches(run_id)) == 2
                    and all(d["state"] == "collected" for d in platform.store.dispatches(run_id)),
                    timeout=30,
                    message="both concurrent direct verifications collect",
                )
                dispatches = platform.store.dispatches(run_id)
                workspaces = [d["result"]["tasks"][0]["workspace"] for d in dispatches]
                ws_names = {pathlib.Path(ws).name for ws in workspaces}
                self.assertEqual(ws_names, {"subagent-1", "subagent-2"})
                contents = sorted(
                    (pathlib.Path(ws) / "result.txt").read_text(encoding="utf-8") for ws in workspaces
                )
                self.assertTrue(any(c.startswith("first:SPEC-OK-42:subagent-") for c in contents))
                self.assertTrue(any(c.startswith("second:SPEC-OK-42:subagent-") for c in contents))
            finally:
                platform.stop()

    def test_direct_startup_and_copy_failures_settle_failed_without_deadlocking_voting(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "direct_fail"

                # 1) Adapter startup failure (unknown adapter raises AdapterError inside run_direct_jobs)
                res_startup = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="A",
                    purpose="hub_task_request",
                    request_key="req-A-startup-fail",
                    project_dir=direct_root,
                    route={"adapter": "nonexistent_adapter", "provider": "x", "model": "y"},
                    jobs=[{"id": "t1", "workspace": "subagent-1", "task": "x", "outputs": [], "checks": []}],
                    request_meta={"message_id": "msg_sf"},
                    permission_mode="workspace-write",
                )
                self.assertEqual(res_startup["state"], "failed")
                self.assertTrue(res_startup["error"])

                # 2) Input copy failure inside copy_inputs callback
                def broken_copy(_ws, _job):
                    raise OSError("simulated copy failure")

                res_copy = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="B",
                    purpose="hub_task_request",
                    request_key="req-B-copy-fail",
                    project_dir=direct_root,
                    route={"adapter": "mock", "provider": "mock", "model": "mock"},
                    jobs=[{"id": "t2", "workspace": "subagent-2", "task": "y", "outputs": [], "checks": []}],
                    request_meta={"message_id": "msg_cf"},
                    permission_mode="workspace-write",
                    copy_inputs=broken_copy,
                )
                self.assertEqual(res_copy["state"], "failed")
                self.assertIn("simulated copy failure", res_copy["error"])

                # Poll hub dispatches -> both failed dispatches get evidence_id and unblock ballot.
                platform.scheduler._poll_hub_dispatches(platform.store.run(run_id))
                for key in ("req-A-startup-fail", "req-B-copy-fail"):
                    rec = platform.store.dispatch(key)
                    self.assertTrue(rec["evidence_id"])
                    ev = platform.store.evidence(run_id, rec["evidence_id"])
                    self.assertEqual(ev["status"], "failed")

                # Hub can proceed directly into voting without being deadlocked.
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_VOTING)
            finally:
                platform.stop()


class Item3DirectRetryInputBindingTests(unittest.TestCase):
    def test_direct_retry_invalidates_on_input_or_definition_change_and_reuses_independent(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            calls_log = root / "calls.jsonl"

            worker = _write_cmd_script(
                root,
                "counter_worker",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    f"log = pathlib.Path({str(calls_log)!r})\n"
                    "ws = pathlib.Path.cwd()\n"
                    "tag = ws.name\n"
                    "with log.open('a', encoding='utf-8') as f:\n"
                    "    f.write(tag + '\\n')\n"
                    "if tag == 'subagent-1':\n"
                    "    inp = (ws / 'inputs/source/spec.txt').read_text(encoding='utf-8')\n"
                    "    (ws / 'a.txt').write_text('A:' + inp, encoding='utf-8')\n"
                    "elif tag == 'subagent-2':\n"
                    "    up = (ws / 'a.txt').read_text(encoding='utf-8')\n"
                    "    (ws / 'b.txt').write_text('B:' + up, encoding='utf-8')\n"
                    "else:\n"
                    "    (ws / 'c.txt').write_text('C:independent', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'ok', 'usage': {'input_tokens': 5, 'output_tokens': 3}}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "retry_fp"
                (direct_root / "subagent-1" / "inputs" / "source").mkdir(parents=True, exist_ok=True)
                (direct_root / "subagent-1" / "inputs" / "source" / "spec.txt").write_text("v1", encoding="utf-8")

                route = {"adapter": "antigravity", "provider": "antigravity", "model": "default", "backend": "cli"}
                jobs = [
                    {
                        "id": "scope-task-1",
                        "workspace": "subagent-1",
                        "task": "Build A",
                        "inputs": ["subagent-1/inputs/source/spec.txt"],
                        "outputs": ["subagent-1/a.txt"],
                        "depends_on": [],
                        "depends_on_outputs": [],
                        "checks": [],
                    },
                    {
                        "id": "scope-task-2",
                        "workspace": "subagent-2",
                        "task": "Build B from A",
                        "inputs": [],
                        "outputs": ["subagent-2/b.txt"],
                        "depends_on": [0],
                        "depends_on_outputs": [{"source": str(direct_root / "subagent-1" / "a.txt"), "target": "a.txt"}],
                        "checks": [],
                    },
                    {
                        "id": "scope-task-3",
                        "workspace": "subagent-3",
                        "task": "Independent C",
                        "inputs": [],
                        "outputs": ["subagent-3/c.txt"],
                        "depends_on": [],
                        "depends_on_outputs": [],
                        "checks": [],
                    },
                ]

                first = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key="run:scope",
                    project_dir=direct_root,
                    route=route,
                    jobs=jobs,
                    request_meta={"scope": "common"},
                    permission_mode="workspace-write",
                )
                self.assertEqual(first["state"], "collected")
                self.assertEqual(set(calls_log.read_text(encoding="utf-8").splitlines()), {"subagent-1", "subagent-2", "subagent-3"})

                # Mutate T1's input WITHOUT modifying T1's old artifact a.txt!
                (direct_root / "subagent-1" / "inputs" / "source" / "spec.txt").write_text("v2-changed", encoding="utf-8")
                calls_log.write_text("", encoding="utf-8")
                second = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key="run:scope",
                    project_dir=direct_root,
                    route=route,
                    jobs=jobs,
                    request_meta={"scope": "common"},
                    permission_mode="workspace-write",
                    prior_tasks=first["result"]["tasks"],
                )
                # T1 and downstream T2 MUST rerun; independent T3 MUST be reused!
                self.assertEqual(calls_log.read_text(encoding="utf-8").splitlines(), ["subagent-1", "subagent-2"])
                tasks_by_id = {t["task_id"]: t for t in second["result"]["tasks"]}
                self.assertFalse(tasks_by_id["scope-task-1"].get("reused"))
                self.assertFalse(tasks_by_id["scope-task-2"].get("reused"))
                self.assertTrue(tasks_by_id["scope-task-3"].get("reused"))
                self.assertEqual((direct_root / "subagent-2" / "b.txt").read_text(encoding="utf-8"), "B:A:v2-changed")

                # Mutate T1's task definition -> T1 and T2 rerun; T3 still reused.
                jobs_v2 = [dict(jobs[0], task="Build A (revised)"), jobs[1], jobs[2]]
                calls_log.write_text("", encoding="utf-8")
                third = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key="run:scope",
                    project_dir=direct_root,
                    route=route,
                    jobs=jobs_v2,
                    request_meta={"scope": "common"},
                    permission_mode="workspace-write",
                    prior_tasks=second["result"]["tasks"],
                )
                self.assertEqual(calls_log.read_text(encoding="utf-8").splitlines(), ["subagent-1", "subagent-2"])
                tasks3 = {t["task_id"]: t for t in third["result"]["tasks"]}
                self.assertTrue(tasks3["scope-task-3"].get("reused"))
            finally:
                platform.stop()

    def test_missing_or_tampered_upstream_output_blocks_downstream(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "upstream_guard"
                route = {"adapter": "mock", "provider": "mock", "model": "mock"}

                # 1) Missing upstream file blocks task cleanly.
                res_missing = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key="run:missing-up",
                    project_dir=direct_root,
                    route=route,
                    jobs=[
                        {
                            "id": "down-1",
                            "workspace": "subagent-1",
                            "task": "Needs upstream",
                            "outputs": ["subagent-1/out.txt"],
                            "depends_on": [],
                            "depends_on_outputs": [{"source": str(direct_root / "nope.txt"), "target": "nope.txt"}],
                            "checks": [],
                        }
                    ],
                    request_meta={"scope": "s"},
                    permission_mode="workspace-write",
                )
                t_missing = res_missing["result"]["tasks"][0]
                self.assertEqual(t_missing["status"], "blocked")
                self.assertFalse(t_missing["review_approved"])
                self.assertIn("缺失", t_missing["error"])

                # 2) Tampered upstream file (hash mismatch) blocks downstream task.
                up_file = direct_root / "upstream.txt"
                up_file.parent.mkdir(parents=True, exist_ok=True)
                up_file.write_text("tampered-content", encoding="utf-8")
                res_tampered = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key="run:tampered-up",
                    project_dir=direct_root,
                    route=route,
                    jobs=[
                        {
                            "id": "down-2",
                            "workspace": "subagent-2",
                            "task": "Needs verified upstream",
                            "outputs": ["subagent-2/out.txt"],
                            "depends_on": [],
                            "depends_on_outputs": [
                                {"source": str(up_file), "target": "upstream.txt", "sha256": "0" * 64}
                            ],
                            "checks": [],
                        }
                    ],
                    request_meta={"scope": "s"},
                    permission_mode="workspace-write",
                )
                t_tampered = res_tampered["result"]["tasks"][0]
                self.assertEqual(t_tampered["status"], "blocked")
                self.assertFalse(t_tampered["review_approved"])
                self.assertIn("哈希", t_tampered["error"])
            finally:
                platform.stop()


class Item4PermissionsAndMcpGateTests(unittest.TestCase):
    def test_antigravity_readonly_ignores_explicit_mode_and_regex_blocks_chaining(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            fake_agy = pathlib.Path(tmp) / "agy.exe"
            fake_agy.write_text("", encoding="utf-8")
            route = {"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-hydrogen-high", "backend": "cli"}

            ro = AntigravityAdapter(route, {"bin": str(fake_agy), "backend": "cli", "mode": "yolo"}, "read-only")
            _, cmd_ro, _ = ro._resolve_backend(None)
            self.assertIn("--mode", cmd_ro)
            self.assertEqual(cmd_ro[cmd_ro.index("--mode") + 1], "plan")
            self.assertIn("--settings", cmd_ro)
            ro_policy = json.loads(cmd_ro[cmd_ro.index("--settings") + 1])
            self.assertFalse(ro_policy["allowNonWorkspaceAccess"])
            self.assertIn("write_file(*)", ro_policy["permissions"]["deny"])
            self.assertIn("command(*)", ro_policy["permissions"]["deny"])

            ws = AntigravityAdapter(route, {"bin": str(fake_agy), "backend": "cli", "mode": "yolo"}, "workspace-write")
            _, cmd_ws, _ = ws._resolve_backend(None)
            self.assertEqual(cmd_ws[cmd_ws.index("--mode") + 1], "accept-edits")
            self.assertIn("--settings", cmd_ws)

            rules = agy_workspace_permissions(os.environ.get("PATH") or os.defpath)
            py_patterns = [
                r[len("command(regex:") : -1]
                for r in rules
                if r.startswith("command(regex:^python")
            ]
            self.assertTrue(py_patterns)
            self.assertTrue(any(re.match(p, "python --version") for p in py_patterns))
            for bad in (
                "python_evil --version",
                "python --version; whoami",
                "python --version && whoami",
                "python --version | more",
                "python -c x > C:/evil.txt",
                "python --version\nwhoami",
            ):
                self.assertFalse(any(re.match(p, bad) for p in py_patterns), f"should reject {bad!r}")

    def test_direct_run_checks_enforces_tiered_permissions_and_records_receipts(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            ws = pathlib.Path(tmp) / "subagent-1"
            ws.mkdir()
            old_secret = os.environ.get("OPENAI_API_KEY")
            os.environ["OPENAI_API_KEY"] = "synthetic-key-for-test"
            try:
                # 1) read-only forbids check execution
                ok_ro, exec_ro = _run_checks(
                    [{"argv": [sys.executable, "-c", "print('hi')"]}],
                    ws,
                    permission_mode="read-only",
                )
                self.assertFalse(ok_ro)
                self.assertEqual(exec_ro[0]["exit_code"], 126)
                self.assertTrue(exec_ro[0]["policy_checked"])
                self.assertTrue(exec_ro[0]["policy_denied"])
                self.assertEqual(exec_ro[0]["permission_mode"], "read-only")

                # 2) workspace-write allows python inside workspace and strips secret env
                ok_ws, exec_ws = _run_checks(
                    [{"argv": [sys.executable, "-c", "import os; print('KEY=' + str(os.environ.get('OPENAI_API_KEY')))"]}],
                    ws,
                    permission_mode="workspace-write",
                )
                self.assertTrue(ok_ws, exec_ws)
                self.assertIn("KEY=None", exec_ws[0]["stdout"])
                self.assertEqual(exec_ws[0]["permission_mode"], "workspace-write")
                self.assertTrue(exec_ws[0]["policy_checked"])
                self.assertFalse(exec_ws[0]["policy_denied"])

                # 3) workspace-write denies cwd escape and non-allowlisted shell commands
                ok_bad, exec_bad = _run_checks(
                    [
                        {"argv": [sys.executable, "-c", "print(1)"], "cwd": ".."},
                        {"argv": ["powershell", "-Command", "Write-Output 1"]},
                    ],
                    ws,
                    permission_mode="workspace-write",
                )
                self.assertFalse(ok_bad)
                self.assertTrue(all(item["policy_denied"] and item["exit_code"] == 126 for item in exec_bad))

                # 4) full mode permits arbitrary checks and still records policy receipt
                ok_full, exec_full = _run_checks(
                    [{"argv": [sys.executable, "-c", "import os; print('KEY=' + str(os.environ.get('OPENAI_API_KEY')))"]}],
                    ws,
                    permission_mode="danger-full-access",
                )
                self.assertTrue(ok_full)
                self.assertIn("synthetic-key-for-test", exec_full[0]["stdout"])
                self.assertEqual(exec_full[0]["permission_mode"], "danger-full-access")
                self.assertTrue(exec_full[0]["policy_checked"])
            finally:
                if old_secret is None:
                    os.environ.pop("OPENAI_API_KEY", None)
                else:
                    os.environ["OPENAI_API_KEY"] = old_secret

    def test_mcp_approve_and_prepare_approval_are_prepare_only(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            cfg = write_config(root)
            platform = Platform(cfg)
            stop_event = threading.Event()
            state = {"operator_token": "tok-test", "operator": "owner", "stop_event": stop_event, "data_dir": platform.data_dir}
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                platform.start()
                run_id = _create_branched_run(platform, project, hubs=["A", "B"])
                platform.wait_phase(run_id, protocol.PHASE_AWAITING_APPROVAL, timeout=60)
                view = platform.scheduler.run_view(run_id)
                plan = view["latest_plan"]
                alt_or_branch = [
                    item["id"]
                    for item in [*(plan["body"].get("alternatives") or []), *(plan["body"].get("branches") or [])]
                    if item.get("tasks") and not item.get("execution_error")
                ]
                chosen = alt_or_branch[:1] if not plan["body"]["execution_tasks"] else []

                bridge = McpBridge(
                    config_path=cfg,
                    data_dir=platform.data_dir,
                    url_override=state["url"],
                    token_override="tok-test",
                )
                for tool_name in ("hub_prepare_approval", "hub_approve"):
                    res = bridge.call_tool(
                        tool_name,
                        {
                            "run_id": run_id,
                            "plan_id": plan["plan_id"],
                            "version": plan["version"],
                            "plan_sha256": plan["sha256"],
                            "branches": chosen,
                        },
                    )
                    self.assertTrue(res["prepared"])
                    self.assertFalse(res["approved"])
                    self.assertTrue(res["requires_owner_confirmation"])
                    self.assertIn(run_id, res["board_url"])
                    self.assertIn("--sha256", res["cli_command"])
                    self.assertIn(plan["sha256"], res["cli_command"])
                    self.assertIsNone(platform.store.granted_approval(run_id))
                    self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_AWAITING_APPROVAL)

                # Mismatched docket hash must be rejected.
                with self.assertRaises(ValueError):
                    bridge.call_tool(
                        "hub_prepare_approval",
                        {
                            "run_id": run_id,
                            "plan_id": plan["plan_id"],
                            "version": plan["version"],
                            "plan_sha256": "deadbeef",
                            "branches": chosen,
                        },
                    )
            finally:
                srv.shutdown()
                srv.server_close()
                srv_thread.join(timeout=5)
                platform.stop()


class Item5AlternativesSharedTestsSyncTests(unittest.TestCase):
    def test_two_implementations_plus_shared_test_splits_executes_and_syncs_all_surfaces(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()

            worker = _write_cmd_script(
                root,
                "alt_worker",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    "ws = pathlib.Path.cwd()\n"
                    "if 'src/tool.py' in prompt and 'tests/test_tool.py' not in prompt:\n"
                    "    out = ws / 'src' / 'tool.py'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    tag = 'IMPL_A' if 'Impl A' in prompt else 'IMPL_B'\n"
                    "    out.write_text(f'VALUE = {tag!r}\\n', encoding='utf-8')\n"
                    "else:\n"
                    "    src = (ws / 'src' / 'tool.py').read_text(encoding='utf-8')\n"
                    "    out = ws / 'tests' / 'test_tool.py'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    out.write_text(f'# verified against: {src.strip()}\\nassert True\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done', 'usage': {'input_tokens': 12, 'output_tokens': 6}}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-alt": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"alt-test": {"hub": "mock", "sub": "agy-alt", "checker": "mock"}},
            )
            platform = Platform(cfg)
            stop_event = threading.Event()
            state = {"operator_token": "tok-alt", "operator": "owner", "stop_event": stop_event, "data_dir": platform.data_dir}
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                run_id = _create_branched_run(platform, project, profile="alt-test", hubs=["A", "B", "C"])
                run = platform.store.run(run_id)
                # Commit 2 competing unanimous implementations of src/tool.py + 1 shared unanimous test depending on src/tool.py.
                proposals_spec = [
                    (
                        "A",
                        "Impl A",
                        "Implementation A for src/tool.py",
                        [{
                            "title": "Write Impl A",
                            "purpose": "impl A",
                            "target_files": ["src/tool.py"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["tool works"],
                            "checks": [],
                        }],
                    ),
                    (
                        "B",
                        "Impl B",
                        "Implementation B for src/tool.py",
                        [{
                            "title": "Write Impl B",
                            "purpose": "impl B",
                            "target_files": ["src/tool.py"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["tool works"],
                            "checks": [],
                        }],
                    ),
                    (
                        "C",
                        "Shared Test Suite",
                        "Shared unit test for src/tool.py",
                        [{
                            "title": "Run shared tests",
                            "purpose": "test tool",
                            "target_files": ["tests/test_tool.py"],
                            "depends_on": ["src/tool.py"],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 2,
                            "acceptance": ["tests pass"],
                            "checks": [],
                        }],
                    ),
                ]
                for idx, (seat, title, approach, exec_tasks) in enumerate(proposals_spec):
                    hub = platform.store.hub(run_id, seat)
                    with platform.store.tx() as conn:
                        tid = platform.store.create_turn(
                            conn,
                            run_id=run_id,
                            hub_id=seat,
                            purpose="explore",
                            route=hub["route"],
                            input_message_ids=[],
                            input_chars=10,
                            prompt_sha256=f"p-{seat}",
                        )
                    actions = protocol.parse_hub_output(
                        json.dumps({
                            "actions": [{
                                "kind": "proposal",
                                "title": title,
                                "approach": approach,
                                "assumptions": ["std"],
                                "verification": "pytest",
                                "execution_tasks": exec_tasks,
                            }]
                        })
                    )
                    platform.scheduler._commit_turn(run, hub, tid, "explore", actions, "{}", {}, 0)

                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {
                    seat: {
                        f"{p['proposal_id']}@{p['version']}": {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": "support",
                            "reason": f"{seat} supports {p['title']}",
                            "evidence_ids": [],
                        }
                        for p in docket["proposals"]
                    }
                    for seat in ["A", "B", "C"]
                }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)

                view = platform.scheduler.run_view(run_id)
                plan = view["latest_plan"]
                body = plan["body"]
                self.assertTrue(body["approval_ready"], body)
                self.assertIsNone(body["common_error"])
                self.assertEqual(len(body["alternatives"]), 2)
                self.assertEqual(len(body["consensus"]), 0)
                self.assertEqual(len(body["attached_consensus"]), 1)
                self.assertEqual(set(body["attached_consensus"][0]["votes"].keys()), {"A", "B", "C"})
                alt_ids = [item["id"] for item in body["alternatives"]]
                for alt in body["alternatives"]:
                    self.assertIsNone(alt["execution_error"])
                    self.assertEqual(len(alt["tasks"]), 2)
                    self.assertEqual(len(alt["attached_proposals"]), 1)

                # Verify MCP hub_status, CLI report, and API/board view agree on alternatives & attached_consensus.
                bridge = McpBridge(
                    config_path=cfg,
                    data_dir=platform.data_dir,
                    url_override=state["url"],
                    token_override="tok-alt",
                )
                mcp_status = bridge.call_tool("hub_status", {"run_id": run_id})
                self.assertEqual([a["id"] for a in mcp_status["docket"]["alternatives"]], alt_ids)
                self.assertEqual(len(mcp_status["docket"]["attached_consensus"]), 1)
                cli_md = render_report_markdown(Client(state["url"], operator_token="tok-alt"), run_id)
                for aid in alt_ids:
                    self.assertIn(aid, cli_md)

                # 1) Choosing ONE alternative signs 1 scope with impl + shared test.
                signed_one = platform.scheduler._sign_branch_plan(platform.store.run(run_id), plan, [alt_ids[0]])
                self.assertEqual(len(signed_one["scopes"]), 1)
                self.assertEqual(len(signed_one["scopes"][0]["tasks"]), 2)

                # 2) Approving BOTH alternatives runs isolated shared test for EACH implementation!
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=alt_ids,
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                final_view = platform.scheduler.run_view(run_id)
                scopes = final_view["delivery"]["scopes"]
                self.assertEqual(set(scopes.keys()), set(alt_ids))
                test_outputs = []
                for aid in alt_ids:
                    self.assertEqual(scopes[aid]["status"], "published", scopes[aid])
                    by_path = {a["path"]: pathlib.Path(a["absolute_path"]).read_text(encoding="utf-8") for a in scopes[aid]["artifacts"]}
                    self.assertIn("src/tool.py", by_path)
                    self.assertIn("tests/test_tool.py", by_path)
                    test_outputs.append(by_path["tests/test_tool.py"])
                self.assertTrue(any("IMPL_A" in txt for txt in test_outputs))
                self.assertTrue(any("IMPL_B" in txt for txt in test_outputs))
            finally:
                srv.shutdown()
                srv.server_close()
                srv_thread.join(timeout=5)
                platform.stop()


class Item6UsageAccountingTests(unittest.TestCase):
    def test_codex_delta_usage_across_normal_repair_and_session_switch(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                norm = platform.scheduler._normalize_turn_usage

                # Simulate real cumulative Codex session totals (modeled on run_0011 Seat B)
                d1 = norm(run_id, "B", "codex", "sess-1", {"source": "provider", "input_tokens": 17466, "cache_read_tokens": 15488, "cache_write_tokens": 0, "output_tokens": 4403})
                d2 = norm(run_id, "B", "codex", "sess-1", {"source": "provider", "input_tokens": 47521, "cache_read_tokens": 68224, "cache_write_tokens": 0, "output_tokens": 6521})
                # Format/semantic repair within same turn (initial + repair on same session_id)
                d3a = norm(run_id, "B", "codex", "sess-1", {"source": "provider", "input_tokens": 65678, "cache_read_tokens": 258944, "cache_write_tokens": 0, "output_tokens": 11899})
                d3b = norm(run_id, "B", "codex", "sess-1", {"source": "provider", "input_tokens": 66500, "cache_read_tokens": 310000, "cache_write_tokens": 0, "output_tokens": 12633})
                d4 = norm(run_id, "B", "codex", "sess-1", {"source": "provider", "input_tokens": 82204, "cache_read_tokens": 461568, "cache_write_tokens": 0, "output_tokens": 14486})
                # Session switch starts a fresh baseline
                d5 = norm(run_id, "B", "codex", "sess-2", {"source": "provider", "input_tokens": 1200, "cache_read_tokens": 400, "cache_write_tokens": 0, "output_tokens": 500})

                self.assertEqual(d1["output_tokens"], 4403)
                self.assertEqual(d2["output_tokens"], 2118)
                self.assertEqual(d3a["output_tokens"], 5378)
                self.assertEqual(d3b["output_tokens"], 734)
                self.assertEqual(d4["output_tokens"], 1853)
                self.assertEqual(d5["output_tokens"], 500)
                self.assertEqual(
                    sum(x["output_tokens"] for x in (d1, d2, d3a, d3b, d4)),
                    14486,
                )
                self.assertEqual(
                    sum(x["input_tokens"] for x in (d1, d2, d3a, d3b, d4)),
                    82204,
                )
                self.assertEqual(
                    sum(x["output_tokens"] for x in (d1, d2, d3a, d3b, d4, d5)),
                    14486 + 500,
                )
            finally:
                platform.stop()

    def test_branch_platform_review_checker_usage_rolls_up_and_is_traceable(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "prod_worker",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('deliverable.txt').write_text('hello world\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done', 'usage': {'input_tokens': 50, 'output_tokens': 25}}), flush=True)\n"
                ),
            )
            checker = _write_cmd_script(
                root,
                "checker_worker",
                (
                    "import json, sys\n"
                    "sys.stdin.read()\n"
                    "verdict = json.dumps({'verdict': 'pass', 'findings': [], 'reason': 'verified', 'verified_items': [{'item': 1, 'evidence': 'deliverable.txt checked'}]})\n"
                    "print(json.dumps({'type': 'final', 'text': verdict, 'usage': {'input_tokens': 320, 'output_tokens': 95}}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(checker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-checker": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    },
                    "agy-prod": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    },
                },
                profiles={"checker-usage": {"hub": "mock", "sub": "agy-prod", "checker": "agy-checker"}},
            )
            platform = Platform(cfg)
            try:
                # Point sub worker separately by patching route bin via direct job execution + _publish_branch_scope.
                run_id = _create_branched_run(platform, project, profile="checker-usage", hubs=["A", "B"])
                run = platform.store.run(run_id)
                scope = {
                    "id": "common",
                    "sha256": "scope-sha-1",
                    "tasks": [{
                        "title": "Build deliverable",
                        "purpose": "deliver",
                        "target_files": ["deliverable.txt"],
                        "depends_on": [],
                        "requires_common": [],
                        "inputs": [],
                        "stage": 1,
                        "acceptance": ["deliverable exists"],
                        "checks": [],
                        "proposal": "proposal-A-01@1",
                        "approach": "write deliverable",
                    }],
                }
                direct_root = platform.scheduler.run_dir(run_id) / "branches" / "common" / "direct"
                prod_cfg = {**platform.config, "antigravity": {"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]}}
                rec = run_direct_jobs(
                    store=platform.store,
                    config=prod_cfg,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key=f"{run_id}:common",
                    project_dir=direct_root,
                    route={"adapter": "antigravity", "provider": "antigravity", "model": "default", "backend": "cli"},
                    jobs=[{
                        "id": "common-task-1",
                        "workspace": "subagent-1",
                        "task": "write deliverable",
                        "outputs": ["subagent-1/deliverable.txt"],
                        "checks": [],
                    }],
                    request_meta={"scope": "common", "scope_sha256": "scope-sha-1", "platform_review": True},
                    permission_mode="workspace-write",
                )
                with platform.store.tx() as conn:
                    platform.store.add_plan(
                        conn,
                        run_id=run_id,
                        plan_id="branch-plan",
                        version=1,
                        author_hub="platform",
                        sha256="plan-sha-1",
                        body={"workflow": "branched", "items": [], "docket": {"constraints": [], "goal": run["limits"].get("goal")}},
                    )
                    approval_id = platform.store.add_approval(
                        conn,
                        run_id=run_id,
                        plan_id="branch-plan",
                        version=1,
                        plan_sha256="plan-sha-1",
                        approver="owner",
                        status="granted",
                    )
                    signed = {"workflow": "branched", "plan_id": "branch-plan", "version": 1, "sha256": "plan-sha-1", "scopes": [scope], "joint_verifiers": []}
                    platform.store.pin_execution(conn, run_id, approval_id, signed)
                snapshot = platform.store.execution_manifest(run_id)
                outcome = platform.scheduler._publish_branch_scope(
                    platform.store.run(run_id),
                    rec,
                    scope,
                    platform.scheduler.run_dir(run_id) / "branches" / "common" / "published",
                    snapshot,
                )
                self.assertEqual(outcome["status"], "published", outcome)
                with platform.store.tx() as conn:
                    platform.store.publish_execution(
                        conn, run_id, {"workflow": "branched", "status": "complete", "scopes": {"common": outcome}, "artifacts": outcome["artifacts"]}
                    )

                usage = platform.scheduler.usage_by_role(run_id)
                self.assertEqual(usage["checker"]["source"], "provider")
                self.assertEqual(usage["checker"]["checker_calls"], 1)
                self.assertEqual(usage["checker"]["tokens"]["input_tokens"], 320)
                self.assertEqual(usage["checker"]["tokens"]["output_tokens"], 95)
                self.assertEqual(len(usage["checker"]["receipts"]), 1)
                self.assertTrue(pathlib.Path(usage["checker"]["receipts"][0]["prompt_path"]).is_file())
            finally:
                platform.stop()


class Item7GateRetryAndSseCleanupTests(unittest.TestCase):
    def test_review_gate_failure_supports_review_only_and_rerun_scope(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker_count_file = root / "worker_runs.txt"
            gate_flag = root / "allow_pass.flag"

            worker = _write_cmd_script(
                root,
                "gate_worker",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    f"cnt = pathlib.Path({str(worker_count_file)!r})\n"
                    "n = int(cnt.read_text(encoding='utf-8')) + 1 if cnt.is_file() else 1\n"
                    "cnt.write_text(str(n), encoding='utf-8')\n"
                    "pathlib.Path('artifact.txt').write_text(f'build-{n}\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'built', 'usage': {'input_tokens': 10, 'output_tokens': 5}}), flush=True)\n"
                ),
            )
            verifier_py = root / "joint_check.py"
            verifier_py.write_text(
                (
                    "import pathlib, sys\n"
                    f"sys.exit(0 if pathlib.Path({str(gate_flag)!r}).is_file() else 1)\n"
                ),
                encoding="utf-8",
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-gate": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"gate-test": {"hub": "mock", "sub": "agy-gate", "checker": "mock"}},
                verifiers=[{
                    "name": "joint_gate",
                    "stage": "delivery",
                    "argv": [sys.executable, "-B", str(verifier_py)],
                    "timeout_seconds": 30,
                }],
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="gate-test", hubs=["A", "B"])
                run = platform.store.run(run_id)
                for seat in ("A", "B"):
                    hub = platform.store.hub(run_id, seat)
                    with platform.store.tx() as conn:
                        tid = platform.store.create_turn(
                            conn, run_id=run_id, hub_id=seat, purpose="explore", route=hub["route"],
                            input_message_ids=[], input_chars=10, prompt_sha256=f"g-{seat}",
                        )
                    exec_tasks = (
                        [{
                            "title": "Build artifact",
                            "purpose": "produce artifact.txt",
                            "target_files": ["artifact.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["artifact passes joint verifier"],
                            "checks": [],
                        }]
                        if seat == "A"
                        else []
                    )
                    actions = protocol.parse_hub_output(
                        json.dumps({
                            "actions": [{
                                "kind": "proposal",
                                "title": f"Plan {seat}",
                                "approach": f"Approach {seat}",
                                "assumptions": ["local"],
                                "verification": "joint_gate",
                                "execution_tasks": exec_tasks,
                            }]
                        })
                    )
                    platform.scheduler._commit_turn(run, hub, tid, "explore", actions, "{}", {}, 0)

                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {
                    seat: {
                        f"{p['proposal_id']}@{p['version']}": {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": "support",
                            "reason": "ok",
                            "evidence_ids": [],
                        }
                        for p in docket["proposals"]
                    }
                    for seat in ("A", "B")
                }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
                plan = platform.scheduler.run_view(run_id)["latest_plan"]
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                platform.start()

                # Attempt 1: worker passes (count=1), joint verifier FAILS -> run fails at gate.
                platform.wait_phase(run_id, protocol.PHASE_FAILED, timeout=60)
                self.assertEqual(int(worker_count_file.read_text(encoding="utf-8")), 1)
                view1 = platform.scheduler.run_view(run_id)
                self.assertEqual(view1["delivery"]["scopes"]["common"]["status"], "failed")
                self.assertEqual(view1["delivery"]["scopes"]["common"]["tasks"][0]["status"], "approved")

                # Mode 1: review_only -> fixes gate flag and retries review WITHOUT rerunning worker!
                gate_flag.write_text("ok", encoding="utf-8")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="review_only")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                self.assertEqual(int(worker_count_file.read_text(encoding="utf-8")), 1)
                self.assertEqual(
                    platform.scheduler.run_view(run_id)["delivery"]["scopes"]["common"]["status"],
                    "published",
                )

                # Mode 2: trigger a gate failure again, then verify mode='rerun_scope' DOES rerun worker (count -> 2).
                gate_flag.unlink()
                # Reset scope status to failed so rerun_scope can be invoked cleanly
                snap = platform.store.execution_manifest(run_id)
                failed_pub = dict(snap["published"])
                failed_pub["scopes"] = dict(failed_pub["scopes"])
                failed_pub["scopes"]["common"] = {**failed_pub["scopes"]["common"], "status": "failed", "error": "gate failed"}
                with platform.store.tx() as conn:
                    platform.store.publish_execution(conn, run_id, failed_pub)
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="gate failed")
                gate_flag.write_text("ok", encoding="utf-8")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                self.assertEqual(int(worker_count_file.read_text(encoding="utf-8")), 2)
            finally:
                platform.stop()

    def test_sse_close_only_removes_its_own_connection_and_shutdown_closes_rest(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            stop_event = threading.Event()
            state = {"operator_token": "tok-sse", "operator": "owner", "stop_event": stop_event, "data_dir": platform.data_dir}
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                run_id = _create_branched_run(platform, project)
                # Touch the scheduler store connection on the main thread so it is tracked in _conns.
                _ = platform.store.run(run_id)
                base_conns = len(platform.store._conns)
                self.assertGreaterEqual(base_conns, 1)

                url = f"{state['url']}/api/runs/{run_id}/events"
                r1 = urllib.request.urlopen(url, timeout=5)
                r2 = urllib.request.urlopen(url, timeout=5)
                # Read initial hello lines from both SSE streams so both threads opened SQLite connections.
                self.assertIn(b"event: hello", r1.readline() + r1.readline() + r1.readline())
                self.assertIn(b"event: hello", r2.readline() + r2.readline() + r2.readline())

                wait_until(lambda: len(platform.store._conns) >= base_conns + 2, timeout=5, message="two SSE conns open")

                # Close SSE #1 and emit an event so SSE #1 detects BrokenPipe and runs finally: store.close_thread().
                r1.close()
                for _ in range(3):
                    platform.store.emit_now(run_id, "sse_probe", data={"n": _})
                    time.sleep(0.1)

                wait_until(
                    lambda: len(platform.store._conns) == base_conns + 1,
                    timeout=5,
                    message="only SSE #1 connection removed",
                )
                # Remaining connections (main/scheduler + SSE #2) are STILL registered and queryable!
                self.assertIsNotNone(platform.store.run(run_id))

                # Shutdown server -> SSE #2 wakes immediately and exits cleanly without hanging!
                def _drain_r2():
                    try:
                        r2.read()
                    except Exception:
                        pass

                drain_t = threading.Thread(target=_drain_r2, daemon=True)
                drain_t.start()
                srv.shutdown()
                drain_t.join(timeout=5)
                self.assertFalse(drain_t.is_alive(), "SSE #2 did not exit promptly on server shutdown")
                r2.close()
                wait_until(
                    lambda: len(platform.store._conns) == base_conns,
                    timeout=5,
                    message="SSE #2 connection cleaned up on shutdown",
                )
            finally:
                srv.shutdown()
                srv.server_close()
                srv_thread.join(timeout=5)
                platform.stop()
                self.assertEqual(len(platform.store._conns), 0)


if __name__ == "__main__":
    unittest.main()
