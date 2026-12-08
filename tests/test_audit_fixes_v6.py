"""Acceptance tests covering all 16 Round-4 Codex audit findings + Risk 3 (frozen branch routes)."""

from __future__ import annotations

import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness import Platform, wait_until, write_config  # noqa: E402
from multi_hub import protocol  # noqa: E402
from multi_hub.adms_bridge import D_COLLECTED, D_INTERRUPTED, D_LAUNCHED  # noqa: E402
from multi_hub.direct_sub_runner import register_direct_dispatch, run_direct_jobs  # noqa: E402
from multi_hub.local_tools import reference_manifest, stage_reference  # noqa: E402
from multi_hub.mcp_server import McpBridge, _format_cli_command  # noqa: E402
from multi_hub.proc import popen_quiet, process_created_at  # noqa: E402
from multi_hub.scheduler import RunStateError  # noqa: E402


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


def _create_branched_run(platform: Platform, project: pathlib.Path, **extra) -> str:
    return platform.scheduler.create_run(
        task_title=extra.pop("task_title", "Audit v6"),
        task_body=extra.pop("task_body", "Verify Round-4 remediation."),
        project_dir=str(project),
        profile=extra.pop("profile", "mock"),
        constraints=extra.pop("constraints", []),
        limits={
            "workflow": "branched",
            "execution_policy": "adaptive",
            "hubs": extra.pop("hubs", ["A", "B"]),
            **extra.pop("limits", {}),
        },
        **extra,
    )["run"]["run_id"]


def _commit_proposal(
    platform: Platform,
    run_id: str,
    seat: str,
    title: str,
    approach: str,
    exec_tasks: list[dict],
) -> None:
    run = platform.store.run(run_id)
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
            prompt_sha256=f"prop-{seat}-{title}",
        )
    actions = protocol.parse_hub_output(
        json.dumps(
            {
                "actions": [
                    {
                        "kind": "proposal",
                        "title": title,
                        "approach": approach,
                        "assumptions": ["std"],
                        "verification": "pytest",
                        "execution_tasks": exec_tasks,
                    }
                ]
            },
            ensure_ascii=False,
        )
    )
    platform.scheduler._commit_turn(run, hub, tid, "explore", actions, "{}", {}, hub["rounds_completed"])


def _compile_all_support(platform: Platform, run_id: str, seats: list[str] | None = None):
    platform.scheduler._start_branch_ballot(platform.store.run(run_id))
    docket = platform.scheduler._branch_docket(run_id)
    seat_list = seats or [h["hub_id"] for h in platform.store.hubs(run_id)]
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
        for seat in seat_list
    }
    platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
    return platform.store.latest_plan(run_id)


def _direct_worker_config(root: pathlib.Path, worker: pathlib.Path, *, review_enabled: bool = False, extra_routes: dict | None = None):
    routes = {
        "agy-sub": {
            "adapter": "antigravity",
            "provider": "google",
            "model": "model-v1",
            "reasoning": "low",
        },
        **(extra_routes or {}),
    }
    return write_config(
        root,
        antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
        routes=routes,
        review={"enabled": review_enabled, "mock_verdict": "pass"},
    )


class DirectRerunAndAtomicPublishTests(unittest.TestCase):
    def test_01_direct_rerun_rejects_stale_artifact_and_uses_versioned_workspace(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            skip_flag = root / "skip_write.flag"
            worker = _write_cmd_script(
                root,
                "stale_worker",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    f"if not pathlib.Path({str(skip_flag)!r}).is_file():\n"
                    "    pathlib.Path('out.txt').write_text('round-1-payload\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(
                    platform,
                    project,
                    limits={"branch_sub_routes": {"common": "agy-sub"}},
                )
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Common Out",
                    "Write out.txt",
                    [
                        {
                            "title": "Build out.txt",
                            "purpose": "produce out.txt",
                            "target_files": ["out.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["out.txt non-empty"],
                            "checks": [],
                        }
                    ],
                )
                plan = _compile_all_support(platform, run_id)
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                rec1 = platform.store.dispatch(f"{run_id}:common")
                dir1 = pathlib.Path(rec1["project_dir"])
                self.assertTrue((dir1 / "subagent-1" / "out.txt").is_file())

                # Direct same-directory rerun with worker writing nothing must NOT reuse stale out.txt!
                skip_flag.write_text("1", encoding="utf-8")
                run = platform.store.run(run_id)
                stale_check = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key=f"{run_id}:same-dir-check",
                    project_dir=dir1,
                    route=rec1["request"]["direct_route"],
                    jobs=[
                        {
                            "id": "t1",
                            "workspace": "subagent-1",
                            "task": "Rebuild out.txt",
                            "inputs": [],
                            "outputs": ["subagent-1/out.txt"],
                            "depends_on": [],
                            "depends_on_outputs": [],
                            "checks": [],
                        }
                    ],
                    request_meta={"scope": "check"},
                    permission_mode="workspace-write",
                )
                self.assertEqual(stale_check["result"]["tasks"][0]["status"], "checks_failed")
                self.assertFalse(stale_check["result"]["tasks"][0]["review_approved"])
                self.assertEqual(stale_check["result"]["tasks"][0]["approved_artifacts"], [])

                # Restore round-1 file in dir1, reopen common, and run full rerun_scope:
                # must use a brand-new direct-<hex> directory AND fail because round-2 worker writes nothing!
                (dir1 / "subagent-1" / "out.txt").write_text("round-1-payload\n", encoding="utf-8")
                snap = platform.store.execution_manifest(run_id)
                reopen = dict(snap["published"])
                reopen["scopes"] = {**reopen["scopes"], "common": {**reopen["scopes"]["common"], "status": "failed"}}
                with platform.store.tx() as conn:
                    platform.store.publish_execution(conn, run_id, reopen)
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="reopen")

                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_FAILED, timeout=60)
                rec2 = platform.store.dispatch(f"{run_id}:common")
                dir2 = pathlib.Path(rec2["project_dir"])
                self.assertNotEqual(dir2.resolve(), dir1.resolve())
                self.assertTrue(dir2.name.startswith("direct-"))
                self.assertTrue((dir1 / "subagent-1" / "out.txt").is_file(), "prior attempt workspace preserved")
                self.assertEqual(rec2["result"]["tasks"][0]["status"], "checks_failed")
            finally:
                platform.stop()

    def test_02_atomic_branch_publish_preserves_prior_delivery_on_mid_copy_failure(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, review={"enabled": False}))
            try:
                run_id = _create_branched_run(platform, project)
                scope = {
                    "id": "common",
                    "sha256": "scope-sha-atomic",
                    "tasks": [
                        {
                            "title": "Two outputs",
                            "purpose": "write f1 and f2",
                            "target_files": ["f1.txt", "f2.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["both exist"],
                            "checks": [],
                        }
                    ],
                }
                snapshot = {
                    "approval_id": "ap-1",
                    "signed": {"sha256": "plan-sha", "scopes": [scope], "joint_verifiers": []},
                    "published": {"scopes": {}},
                }

                def _make_record(tag: str, f1_text: str, f2_text: str):
                    pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / f"direct-{tag}"
                    ws = pdir / "subagent-1"
                    ws.mkdir(parents=True, exist_ok=True)
                    p1 = ws / "f1.txt"
                    p2 = ws / "f2.txt"
                    p1.write_text(f1_text, encoding="utf-8")
                    p2.write_text(f2_text, encoding="utf-8")
                    return {
                        "request_key": f"{run_id}:common",
                        "dispatch_id": f"direct-{tag}",
                        "hub_id": "integration",
                        "project_dir": str(pdir),
                        "request": {"direct_adapter": "antigravity", "scope_sha256": scope["sha256"]},
                        "result": {
                            "finished": f"2026-01-01T00:00:0{tag[-1]}Z",
                            "summary_path": str(pdir / "summary.json"),
                            "tasks": [
                                {
                                    "task_id": "common-task-1",
                                    "workspace": str(ws),
                                    "status": "approved",
                                    "review_approved": True,
                                    "verified_by": "checks",
                                    "approved_artifacts": [
                                        {"path": str(p1), "sha256": protocol.file_sha256(str(p1))},
                                        {"path": str(p2), "sha256": protocol.file_sha256(str(p2))},
                                    ],
                                    "executed": [],
                                }
                            ],
                        },
                    }

                dest = platform.scheduler.run_dir(run_id) / "branches" / "common" / "published"
                run = platform.store.run(run_id)
                out_v1 = platform.scheduler._publish_branch_scope(run, _make_record("v1", "V1_F1", "V1_F2"), scope, dest, snapshot)
                self.assertEqual(out_v1["status"], "published")
                v1_dir = pathlib.Path(out_v1["publish_dir"])
                self.assertEqual((v1_dir / "f1.txt").read_text(encoding="utf-8"), "V1_F1")
                self.assertEqual((v1_dir / "f2.txt").read_text(encoding="utf-8"), "V1_F2")
                self.assertEqual((dest / "f1.txt").read_text(encoding="utf-8"), "V1_F1")
                self.assertEqual((dest / "f2.txt").read_text(encoding="utf-8"), "V1_F2")

                # Inject failure on the 2nd file copy during v2 publish.
                real_copyfile = shutil.copyfile
                calls = {"n": 0}

                def flaky_copy(src, dst, *args, **kwargs):
                    calls["n"] += 1
                    if calls["n"] == 2:
                        raise OSError("injected mid-publish copy failure")
                    return real_copyfile(src, dst, *args, **kwargs)

                rec_v2 = _make_record("v2", "V2_F1", "V2_F2")
                with patch("multi_hub.branch_workflow.shutil.copyfile", side_effect=flaky_copy):
                    with self.assertRaises(OSError):
                        platform.scheduler._publish_branch_scope(run, rec_v2, scope, dest, snapshot)

                # Prior version AND published/ mirror MUST remain 100% pure v1, with zero leftover .staging-*!
                self.assertEqual((v1_dir / "f1.txt").read_text(encoding="utf-8"), "V1_F1")
                self.assertEqual((v1_dir / "f2.txt").read_text(encoding="utf-8"), "V1_F2")
                self.assertEqual((dest / "f1.txt").read_text(encoding="utf-8"), "V1_F1")
                self.assertEqual((dest / "f2.txt").read_text(encoding="utf-8"), "V1_F2")
                self.assertEqual(list(dest.parent.glob(".staging-*")), [])

                # Healthy v2 publish succeeds cleanly into a distinct version dir while keeping v1 immutable.
                out_v2 = platform.scheduler._publish_branch_scope(run, rec_v2, scope, dest, snapshot)
                v2_dir = pathlib.Path(out_v2["publish_dir"])
                self.assertNotEqual(v2_dir, v1_dir)
                self.assertEqual((v1_dir / "f1.txt").read_text(encoding="utf-8"), "V1_F1")
                self.assertEqual((v2_dir / "f1.txt").read_text(encoding="utf-8"), "V2_F1")
                self.assertEqual((v2_dir / "f2.txt").read_text(encoding="utf-8"), "V2_F2")
                self.assertEqual((dest / "f1.txt").read_text(encoding="utf-8"), "V2_F1")
                self.assertEqual((dest / "f2.txt").read_text(encoding="utf-8"), "V2_F2")
            finally:
                platform.stop()


class CancelAdmsAndRetryTests(unittest.TestCase):
    def test_03_cancel_during_delivery_write_cannot_be_overwritten_to_completed(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "fast_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('a.txt').write_text('ok\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(
                    platform, project, limits={"branch_sub_routes": {"common": "agy-sub"}}
                )
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Quick",
                    "Build a.txt",
                    [
                        {
                            "title": "Build a",
                            "purpose": "build",
                            "target_files": ["a.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["ok"],
                            "checks": [],
                        }
                    ],
                )
                plan = _compile_all_support(platform, run_id)
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                # Drive execution until common is collected, then cancel right as DELIVERY.json is written.
                platform.scheduler._tick(run_id)
                wait_until(
                    lambda: (platform.store.dispatch(f"{run_id}:common") or {}).get("state") == D_COLLECTED,
                    timeout=30,
                    message="common dispatch collected",
                )
                # First tick starts _publish_branch_scope in review_pool; wait for future completion.
                platform.scheduler._tick(run_id)
                wait_until(
                    lambda: all(f.done() for f in list(platform.scheduler._scope_publishes.values()))
                    and bool(platform.scheduler._scope_publishes),
                    timeout=30,
                    message="publish future done",
                )
                real_write_text = pathlib.Path.write_text
                cancelled_once = {"done": False}

                def cancel_on_delivery_write(self_path, data, *args, **kwargs):
                    res = real_write_text(self_path, data, *args, **kwargs)
                    if self_path.name == "DELIVERY.json" and not cancelled_once["done"]:
                        cancelled_once["done"] = True
                        platform.scheduler.cancel(run_id, actor="owner")
                    return res

                with patch.object(pathlib.Path, "write_text", cancel_on_delivery_write):
                    platform.scheduler._tick_branch_execution(
                        platform.store.run(run_id),
                        platform.store.execution_manifest(run_id),
                    )
                self.assertTrue(cancelled_once["done"])
                final_run = platform.store.run(run_id)
                self.assertEqual(final_run["phase"], protocol.PHASE_CANCELLED)
                self.assertEqual(final_run["cancel_requested"], 1)
            finally:
                platform.stop()

    def test_04_adms_poll_after_interrupt_cannot_overwrite_interrupted_with_collected(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / "adms"
                d_dir = pdir / "main" / "dispatches" / "disp-001"
                d_dir.mkdir(parents=True, exist_ok=True)
                (d_dir / "dispatch.json").write_text(
                    json.dumps({"status": "completed", "finished": "2026-01-01T00:00:00Z"}),
                    encoding="utf-8",
                )
                (d_dir / "summary.json").write_text(
                    json.dumps(
                        {
                            "counts": {"approved": 1},
                            "tasks": [{"task_id": "t1", "status": "approved", "review_approved": True}],
                            "delivery": [],
                            "gate": {},
                        }
                    ),
                    encoding="utf-8",
                )
                key = f"{run_id}:common"
                with platform.store.tx() as conn:
                    platform.store.create_dispatch(
                        conn,
                        request_key=key,
                        run_id=run_id,
                        hub_id="integration",
                        purpose="branch_execution",
                        state=D_LAUNCHED,
                        project_dir=str(pdir),
                        jobs_path=str(pdir / "jobs.json"),
                        jobs_sha256="sha-1",
                        request={"scope": "common"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id="disp-001")

                # Simulate interrupt arriving AFTER poll reads summary.json and BEFORE poll commits DB update!
                orig_pid_alive = __import__("multi_hub.adms_bridge", fromlist=["_pid_alive"])._pid_alive

                def interrupt_before_commit(pid):
                    platform.scheduler.interrupt_dispatch(run_id, key, actor="owner", reason="race test")
                    return orig_pid_alive(pid)

                with patch("multi_hub.adms_bridge._pid_alive", side_effect=interrupt_before_commit):
                    polled = platform.scheduler.bridge.poll(key)

                self.assertEqual(polled["state"], D_INTERRUPTED)
                self.assertEqual(platform.store.dispatch(key)["state"], D_INTERRUPTED)
                ev_types = [e["type"] for e in platform.store.events(run_id)]
                self.assertNotIn("dispatch_collected", ev_types)

                # Also verify mismatched dispatch_id cannot overwrite a newer resubmitted dispatch!
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(conn, key, state=D_LAUNCHED, dispatch_id="disp-001", error=None)

                def swap_dispatch_id(pid):
                    with platform.store.tx() as conn:
                        platform.store.update_dispatch(conn, key, dispatch_id="disp-002")
                    return False

                with patch("multi_hub.adms_bridge._pid_alive", side_effect=swap_dispatch_id):
                    polled2 = platform.scheduler.bridge.poll(key)
                self.assertEqual(polled2["state"], D_LAUNCHED)
                self.assertEqual(polled2["dispatch_id"], "disp-002")
            finally:
                platform.stop()

    def test_08_launch_failed_branch_scope_can_be_retried_after_input_recovery(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            (project / "spec.txt").write_text("input-data\n", encoding="utf-8")
            worker = _write_cmd_script(
                root,
                "launch_retry_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('out.txt').write_text('built\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(
                    platform, project, limits={"branch_sub_routes": {"common": "agy-sub"}}
                )
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Build With Input",
                    "Read spec.txt",
                    [
                        {
                            "title": "Build out.txt",
                            "purpose": "build",
                            "target_files": ["out.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": ["spec.txt"],
                            "stage": 1,
                            "acceptance": ["ok"],
                            "checks": [],
                        }
                    ],
                )
                plan = _compile_all_support(platform, run_id)
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                # Inject transient I/O error BEFORE dispatch record creation.
                with patch.object(
                    platform.scheduler,
                    "_copy_branch_input",
                    side_effect=OSError("transient staging I/O failure"),
                ):
                    platform.scheduler._tick(run_id)
                    wait_until(
                        lambda: all(f.done() for f in list(platform.scheduler._scope_launches.values()))
                        and bool(platform.scheduler._scope_launches),
                        timeout=15,
                        message="failed launch future done",
                    )
                    platform.scheduler._tick(run_id)

                self.assertIsNone(platform.store.dispatch(f"{run_id}:common"))
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_FAILED)
                scope_out = platform.store.execution_manifest(run_id)["published"]["scopes"]["common"]
                self.assertEqual(scope_out["status"], "failed")
                self.assertTrue(scope_out["launch_failed"])

                # review_only must still refuse cleanly when no artifacts exist.
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(
                        run_id, "common", None, actor="owner", mode="review_only"
                    )

                # Once I/O recovers, retry_branch_task relaunches and completes cleanly!
                platform.scheduler.retry_branch_task(
                    run_id, "common", None, actor="owner", mode="rerun_scope"
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                final_scopes = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(final_scopes["common"]["status"], "published")
            finally:
                platform.stop()


class EvidenceReferenceAndComboTests(unittest.TestCase):
    def test_05_missing_expected_output_or_missing_sha256_rejected_when_review_disabled(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, review={"enabled": False}))
            try:
                run_id = _create_branched_run(platform, project)
                p1 = root / "proof1.txt"
                p2 = root / "proof2.txt"
                p1.write_text("proof-one\n", encoding="utf-8")
                p2.write_text("proof-two\n", encoding="utf-8")
                sha1 = protocol.file_sha256(str(p1))
                sha2 = protocol.file_sha256(str(p2))

                def _publish_case(key: str, expected: list[str], artifacts: list[dict]) -> dict:
                    with platform.store.tx() as conn:
                        platform.store.create_dispatch(
                            conn,
                            request_key=key,
                            run_id=run_id,
                            hub_id="A",
                            purpose="hub_task_request",
                            state=D_COLLECTED,
                            project_dir=str(root),
                            jobs_path=str(root / f"{key}.json"),
                            jobs_sha256=f"sha-{key}",
                            request={"action": {"question": "verify", "expected_outputs": expected}},
                        )
                        platform.store.update_dispatch(
                            conn,
                            key,
                            result_json={
                                "counts": {"approved": 1},
                                "tasks": [
                                    {
                                        "review_approved": True,
                                        "verified_by": "checks",
                                        "approved_artifacts": artifacts,
                                        "executed": [{"command": ["python", "-c", "pass"], "exit_code": 0}],
                                    }
                                ],
                                "summary_path": str(root / f"{key}.summary.json"),
                            },
                        )
                    rec = platform.store.dispatch(key)
                    platform.scheduler._publish_dispatch_result(platform.store.run(run_id), rec)
                    ev_id = platform.store.dispatch(key)["evidence_id"]
                    return platform.store.evidence(run_id, ev_id)

                # Case A: 2 expected outputs, only 1 delivered -> MUST be failed!
                ev_partial = _publish_case(
                    "req-A-partial",
                    ["proof1.txt", "proof2.txt"],
                    [{"path": str(p1), "sha256": sha1, "size": p1.stat().st_size}],
                )
                self.assertEqual(ev_partial["status"], "failed", ev_partial)

                # Case B: 1 expected output, file exists but sha256 omitted -> MUST be failed!
                ev_no_hash = _publish_case(
                    "req-A-nohash",
                    ["proof1.txt"],
                    [{"path": str(p1), "sha256": None, "size": p1.stat().st_size}],
                )
                self.assertEqual(ev_no_hash["status"], "failed", ev_no_hash)

                # Case C: both expected outputs delivered with valid sha256 -> verified!
                ev_ok = _publish_case(
                    "req-A-ok",
                    ["proof1.txt", "proof2.txt"],
                    [
                        {"path": str(p1), "sha256": sha1, "size": p1.stat().st_size},
                        {"path": str(p2), "sha256": sha2, "size": p2.stat().st_size},
                    ],
                )
                self.assertEqual(ev_ok["status"], "verified", ev_ok)
            finally:
                platform.stop()

    def test_06_reference_updates_mirror_to_workspaces_and_invalidate_verification_key(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            ref_dir = project / "reference"
            ref_dir.mkdir(parents=True)
            (ref_dir / "spec.txt").write_text("width=8\n", encoding="utf-8")
            (ref_dir / "stale.txt").write_text("old\n", encoding="utf-8")

            worker = _write_cmd_script(
                root,
                "ref_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "val = pathlib.Path('reference/spec.txt').read_text(encoding='utf-8').strip()\n"
                    "pathlib.Path('proof.txt').write_text(val + '\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': val}), flush=True)\n"
                ),
            )
            cfg = _direct_worker_config(root, worker, review_enabled=False)
            platform = Platform(cfg)
            platform.config["profiles"]["mock"]["sub"] = "agy-sub"
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                seat_ws = pathlib.Path(platform.store.hub(run_id, "A")["workdir"])

                stage_reference(run, seat_ws)
                self.assertEqual((seat_ws / "reference" / "spec.txt").read_text(encoding="utf-8").strip(), "width=8")
                self.assertTrue((seat_ws / "reference" / "stale.txt").is_file())
                manifest_v1 = reference_manifest(run)

                action = {
                    "kind": "task_request",
                    "purpose": "verify spec width",
                    "question": "Check spec width",
                    "acceptance": ["proof.txt exists"],
                    "expected_outputs": ["proof.txt"],
                    "permissions": "workspace",
                }
                hub_a = platform.store.hub(run_id, "A")
                platform.scheduler._launch_dispatch_request(run, hub_a, {"message_id": "m1", "action": dict(action)})
                wait_until(
                    lambda: len(platform.store.dispatches(run_id)) == 1
                    and platform.store.dispatches(run_id)[0]["state"] == D_COLLECTED,
                    timeout=30,
                    message="first reference verification collected",
                )
                d1 = platform.store.dispatches(run_id)[0]
                vkey1 = d1["request"]["verification_key"]

                # Mutate reference: edit spec.txt, delete stale.txt, add extra.txt.
                (ref_dir / "spec.txt").write_text("width=16\n", encoding="utf-8")
                (ref_dir / "stale.txt").unlink()
                (ref_dir / "extra.txt").write_text("extra\n", encoding="utf-8")

                stage_reference(run, seat_ws)
                self.assertEqual((seat_ws / "reference" / "spec.txt").read_text(encoding="utf-8").strip(), "width=16")
                self.assertFalse((seat_ws / "reference" / "stale.txt").exists())
                self.assertEqual((seat_ws / "reference" / "extra.txt").read_text(encoding="utf-8").strip(), "extra")
                self.assertNotEqual(reference_manifest(run), manifest_v1)

                # Identical verification request after reference update MUST NOT reuse v1 cache!
                platform.scheduler._launch_dispatch_request(run, hub_a, {"message_id": "m2", "action": dict(action)})
                wait_until(
                    lambda: len(platform.store.dispatches(run_id)) == 2
                    and all(d["state"] == D_COLLECTED for d in platform.store.dispatches(run_id)),
                    timeout=30,
                    message="second reference verification collected",
                )
                dispatches = platform.store.dispatches(run_id)
                d2 = next(d for d in dispatches if d["request_key"] != d1["request_key"])
                self.assertNotEqual(d2["request"]["verification_key"], vkey1)
                art1 = pathlib.Path(d1["result"]["tasks"][0]["approved_artifacts"][0]["path"]).read_text(encoding="utf-8").strip()
                art2 = pathlib.Path(d2["result"]["tasks"][0]["approved_artifacts"][0]["path"]).read_text(encoding="utf-8").strip()
                self.assertEqual(art1, "width=8")
                self.assertEqual(art2, "width=16")
            finally:
                platform.stop()

    def test_07_bridged_conflict_group_with_coexisting_pair_is_signable(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project, hubs=["A", "B", "C"])
                # A writes (a.sv, x.sv), B writes (x.sv, y.sv), C writes (c.sv, y.sv).
                # B bridges A and C into one conflict component, yet (A, C) is conflict-free!
                _commit_proposal(
                    platform, run_id, "A", "Module A", "Impl A",
                    [{"title": "Build A", "purpose": "A", "target_files": ["a.sv", "x.sv"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "B", "Bridge B", "Impl B",
                    [{"title": "Build B", "purpose": "B", "target_files": ["x.sv", "y.sv"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "C", "Module C", "Impl C",
                    [{"title": "Build C", "purpose": "C", "target_files": ["c.sv", "y.sv"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "A", "Joint AC Test", "Verify A+C",
                    [{"title": "Run Joint", "purpose": "joint", "target_files": ["joint.log"],
                      "depends_on": ["a.sv", "c.sv"], "requires_common": [], "inputs": [], "stage": 2, "acceptance": ["ok"], "checks": []}],
                )
                plan = _compile_all_support(platform, run_id, seats=["A", "B", "C"])
                body = plan["body"]
                self.assertTrue(body["approval_ready"], body)
                self.assertIsNone(body["common_error"])
                self.assertEqual(len(body["cross_group_consensus"]), 1)

                alts_by_title = {item["title"]: item["id"] for item in body["alternatives"]}
                signed = platform.scheduler._sign_branch_plan(
                    platform.store.run(run_id), plan, [alts_by_title["Module A"], alts_by_title["Module C"]]
                )
                int_scopes = [s for s in signed["scopes"] if s.get("kind") == "integration"]
                self.assertEqual(len(int_scopes), 1)
                self.assertEqual(set(int_scopes[0]["requires_scopes"]), {alts_by_title["Module A"], alts_by_title["Module C"]})

                # Negative check: directly conflicting A (a.sv, z.sv) and C (c.sv, z.sv) with joint needing (a.sv, c.sv) -> NOT signable!
                run_id2 = _create_branched_run(platform, project, hubs=["A", "B"])
                _commit_proposal(
                    platform, run_id2, "A", "Conflict A", "Impl A",
                    [{"title": "A", "purpose": "A", "target_files": ["a.sv", "z.sv"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id2, "B", "Conflict C", "Impl C",
                    [{"title": "C", "purpose": "C", "target_files": ["c.sv", "z.sv"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id2, "A", "Impossible Joint", "Needs conflicting pair",
                    [{"title": "Joint", "purpose": "J", "target_files": ["joint.log"],
                      "depends_on": ["a.sv", "c.sv"], "requires_common": [], "inputs": [], "stage": 2, "acceptance": ["ok"], "checks": []}],
                )
                plan2 = _compile_all_support(platform, run_id2, seats=["A", "B"])
                self.assertFalse(plan2["body"]["approval_ready"])
                self.assertEqual(plan2["body"]["cross_group_consensus"], [])
            finally:
                platform.stop()


class ConcurrencyRecoveryAndGatingTests(unittest.TestCase):
    def test_09_concurrent_create_run_with_same_idempotency_key_creates_single_run(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            platform = Platform(write_config(root))
            try:
                n = 6
                barrier = threading.Barrier(n)
                results: list[dict] = []
                errors: list[Exception] = []
                lock = threading.Lock()

                def worker():
                    try:
                        barrier.wait(timeout=10)
                        view = platform.scheduler.create_run(
                            task_title="Idem Race",
                            task_body="Same body",
                            profile="mock",
                            idempotency_key="idem-concurrent-key",
                            request_sha256="sha-identical",
                        )
                        with lock:
                            results.append(view)
                    except Exception as exc:
                        with lock:
                            errors.append(exc)
                    finally:
                        platform.store.close_thread()

                threads = [threading.Thread(target=worker) for _ in range(n)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=20)

                self.assertEqual(errors, [])
                self.assertEqual(len(results), n)
                run_ids = {r["run"]["run_id"] for r in results}
                self.assertEqual(len(run_ids), 1)
                self.assertEqual(len(platform.store.runs()), 1)
                self.assertEqual(sum(1 for r in results if r.get("idempotent_replay")), n - 1)

                # Different request_sha256 with same key must conflict cleanly without creating a 2nd run.
                with self.assertRaises(RunStateError):
                    platform.scheduler.create_run(
                        task_title="Idem Conflict",
                        task_body="Different body",
                        profile="mock",
                        idempotency_key="idem-concurrent-key",
                        request_sha256="sha-different",
                    )
                self.assertEqual(len(platform.store.runs()), 1)
            finally:
                platform.stop()

    def test_10_scheduler_loop_isolates_failing_run_so_healthy_run_advances(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            platform = Platform(write_config(root))
            try:
                r1 = platform.scheduler.create_run(task_title="Broken Run", task_body="Body 1", profile="mock")["run"]["run_id"]
                r2 = platform.scheduler.create_run(task_title="Healthy Run", task_body="Body 2", profile="mock")["run"]["run_id"]
                # Keep both runs in active non-terminal state; inject persistent exception on r1.
                real_tick = platform.scheduler._tick
                r1_errors = {"count": 0}
                r2_ticks = {"count": 0}

                def flaky_tick(rid: str):
                    if rid == r1:
                        r1_errors["count"] += 1
                        raise RuntimeError("injected persistent run-1 failure")
                    if rid == r2:
                        r2_ticks["count"] += 1
                    return real_tick(rid)

                with patch.object(platform.scheduler, "_tick", side_effect=flaky_tick):
                    platform.start()
                    wait_until(
                        lambda: r1_errors["count"] >= 2 and r2_ticks["count"] >= 2,
                        timeout=15,
                        message="healthy run 2 ticked despite persistent errors in run 1",
                    )
                self.assertGreaterEqual(r2_ticks["count"], 2)
                self.assertIn("injected persistent run-1 failure", platform.scheduler.last_error or "")
            finally:
                platform.stop()

    def test_11_recover_keeps_live_direct_dispatch_launched_and_settles_after_exit(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            child = None
            try:
                run_id = _create_branched_run(platform, project)
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="test")
                pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / "direct"
                dispatch_id = "direct-live-01"
                workers_dir = pdir / "main" / "dispatches" / dispatch_id / "workers"
                workers_dir.mkdir(parents=True, exist_ok=True)
                child = popen_quiet([sys.executable, "-c", "import time; time.sleep(30)"])
                created = process_created_at(child.pid, live_only=True)
                self.assertIsNotNone(created)
                (workers_dir / "subagent-1-check.json").write_text(
                    json.dumps({"pid": child.pid, "created_time": created, "kind": "check"}),
                    encoding="utf-8",
                )
                key = f"{run_id}:common"
                with platform.store.tx() as conn:
                    platform.store.create_dispatch(
                        conn,
                        request_key=key,
                        run_id=run_id,
                        hub_id="integration",
                        purpose="branch_execution",
                        state=D_LAUNCHED,
                        project_dir=str(pdir),
                        jobs_path=str(pdir / "jobs.json"),
                        jobs_sha256="sha-live",
                        request={"direct_adapter": "antigravity", "scope": "common"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id=dispatch_id)

                notes = platform.scheduler.recover()
                self.assertEqual(platform.store.dispatch(key)["state"], D_LAUNCHED)
                dispatch_notes = [d for entry in notes for d in entry.get("dispatches", [])]
                self.assertTrue(any(n.get("reattached") and n.get("request_key") == key for n in dispatch_notes))
                self.assertIn("direct_dispatch_reattached", [e["type"] for e in platform.store.events(run_id)])

                # While live PID is running, settling tick must keep state launched.
                platform.scheduler._settle_reattached_direct_dispatches(platform.store.run(run_id))
                self.assertEqual(platform.store.dispatch(key)["state"], D_LAUNCHED)

                # Once process exits with no summary.json, settling transitions to interrupted cleanly.
                child.terminate()
                child.wait(timeout=10)
                child = None
                platform.scheduler._settle_reattached_direct_dispatches(platform.store.run(run_id))
                self.assertEqual(platform.store.dispatch(key)["state"], D_INTERRUPTED)
                self.assertIn("direct_dispatch_recovered", [e["type"] for e in platform.store.events(run_id)])
            finally:
                if child is not None and child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
                platform.stop()

    def test_12_interrupted_direct_downstream_auto_resubmits_on_upstream_change(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            version_file = root / "common_ver.txt"
            version_file.write_text("SHARED_V1", encoding="utf-8")
            worker = _write_cmd_script(
                root,
                "up_down_w",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    f"ver = pathlib.Path({str(version_file)!r}).read_text(encoding='utf-8').strip()\n"
                    "if 'shared.txt' in prompt and 'top.txt' not in prompt:\n"
                    "    pathlib.Path('shared.txt').write_text(ver + '\\n', encoding='utf-8')\n"
                    "else:\n"
                    "    shared = pathlib.Path('inputs/shared/shared.txt').read_text(encoding='utf-8').strip()\n"
                    "    pathlib.Path('top.txt').write_text('TOP:' + shared + '\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(
                    platform,
                    project,
                    limits={"branch_sub_routes": {"common": "agy-sub"}},
                )
                _commit_proposal(
                    platform, run_id, "A", "Common Shared", "Write shared.txt",
                    [{"title": "Write shared", "purpose": "common", "target_files": ["shared.txt"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "B", "Branch Top", "Write top.txt",
                    [{"title": "Write top", "purpose": "branch", "target_files": ["top.txt"],
                      "depends_on": [], "requires_common": ["shared.txt"], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {}
                for seat in ("A", "B"):
                    votes[seat] = {}
                    for p in docket["proposals"]:
                        verdict = "support" if (p["title"] == "Common Shared" or seat == "B") else "object"
                        votes[seat][f"{p['proposal_id']}@{p['version']}"] = {
                            "proposal_id": p["proposal_id"], "version": p["version"],
                            "verdict": verdict, "reason": "ok", "evidence_ids": [],
                        }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
                plan = platform.store.latest_plan(run_id)
                branch_id = plan["body"]["branches"][0]["id"]
                with platform.store.tx() as conn:
                    r = platform.store.run(run_id)
                    lim = {**r["limits"], "branch_sub_routes": {"common": "agy-sub", branch_id: "agy-sub"}}
                    platform.store.update_run(conn, run_id, limits_json=json.dumps(lim))
                platform.scheduler.approve(
                    run_id, plan_id=plan["plan_id"], version=plan["version"],
                    plan_sha256=plan["sha256"], approver="owner", branches=[branch_id],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)

                # Mark downstream branch as interrupted while reopening common for v2!
                branch_key = f"{run_id}:{branch_id}"
                snap = platform.store.execution_manifest(run_id)
                reopen = dict(snap["published"])
                reopen["scopes"] = dict(reopen["scopes"])
                reopen["scopes"]["common"] = {**reopen["scopes"]["common"], "status": "failed"}
                reopen["scopes"][branch_id] = {"status": "failed", "error": "interrupted", "dispatch_state": D_INTERRUPTED}
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(conn, branch_key, state=D_INTERRUPTED, error="manual interrupt")
                    platform.store.publish_execution(conn, run_id, reopen)
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="reopen")

                version_file.write_text("SHARED_V2", encoding="utf-8")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)

                scopes = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(scopes[branch_id]["status"], "published", scopes[branch_id])
                top_text = pathlib.Path(scopes[branch_id]["artifacts"][0]["absolute_path"]).read_text(encoding="utf-8")
                self.assertIn("TOP:SHARED_V2", top_text)
            finally:
                platform.stop()

    def test_13_direct_dispatch_preserves_concurrent_subscribers_on_launch(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "sub_merge_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('proof.txt').write_text('ok\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                route = platform.config["routes"]["agy-sub"]
                pdir = platform.scheduler.run_dir(run_id) / "dispatches" / "direct-sub-merge"
                key = "req-A-001"
                jobs = [
                    {
                        "id": "v1",
                        "workspace": "subagent-1",
                        "task": "Verify",
                        "inputs": [],
                        "outputs": ["subagent-1/proof.txt"],
                        "depends_on": [],
                        "depends_on_outputs": [],
                        "checks": [],
                    }
                ]
                meta = {
                    "message_id": "msg-A",
                    "verification_key": "vk-shared",
                    "subscribers": ["A"],
                    "action": {"question": "verify"},
                }
                register_direct_dispatch(
                    store=platform.store,
                    run_id=run_id,
                    hub_id="A",
                    purpose="hub_task_request",
                    request_key=key,
                    project_dir=pdir,
                    route=route,
                    jobs=jobs,
                    request_meta=meta,
                )
                # Seat B concurrently subscribes before background run_direct_jobs transitions launching -> launched!
                with platform.store.tx() as conn:
                    cur = platform.store.dispatch(key)
                    platform.store.update_dispatch(
                        conn,
                        key,
                        request_json={
                            **cur["request"],
                            "subscribers": ["A", "B"],
                            "subscriber_messages": ["msg-B"],
                        },
                    )
                res = run_direct_jobs(
                    store=platform.store,
                    config=platform.config,
                    run=run,
                    run_dir=platform.scheduler.run_dir(run_id),
                    mock_runtime=platform.scheduler._mock_runtime(run),
                    hub_id="A",
                    purpose="hub_task_request",
                    request_key=key,
                    project_dir=pdir,
                    route=route,
                    jobs=jobs,
                    request_meta=meta,
                    permission_mode="workspace-write",
                )
                self.assertEqual(res["state"], D_COLLECTED)
                self.assertEqual(res["request"]["subscribers"], ["A", "B"])
                self.assertEqual(res["request"]["subscriber_messages"], ["msg-B"])
            finally:
                platform.stop()

    def test_14_partial_common_delivery_unblocks_downstream_only_needing_approved_file(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "partial_common_w",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    "if 'rtl/shared.sv' in prompt and 'b1.sv' not in prompt:\n"
                    "    p = pathlib.Path('rtl/shared.sv'); p.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    p.write_text('module shared; endmodule\\n', encoding='utf-8')\n"
                    "elif 'doc/notes.md' in prompt and 'b2.txt' not in prompt:\n"
                    "    # Deliberately fail to produce doc/notes.md so common settles as partial!\n"
                    "    pass\n"
                    "elif 'b1.sv' in prompt:\n"
                    "    s = pathlib.Path('inputs/shared/rtl/shared.sv').read_text(encoding='utf-8')\n"
                    "    pathlib.Path('b1.sv').write_text('// uses ' + s.strip() + '\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(platform, project, hubs=["A", "B", "C"])
                _commit_proposal(
                    platform, run_id, "A", "Common Two Tasks", "Shared + optional doc",
                    [
                        {
                            "title": "Build shared.sv", "purpose": "rtl", "target_files": ["rtl/shared.sv"],
                            "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": [],
                        },
                        {
                            "title": "Build notes.md", "purpose": "doc", "target_files": ["doc/notes.md"],
                            "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": [],
                        },
                    ],
                )
                _commit_proposal(
                    platform, run_id, "B", "Branch Needs Shared", "Needs only rtl/shared.sv",
                    [{"title": "Build b1", "purpose": "b1", "target_files": ["b1.sv"],
                      "depends_on": [], "requires_common": ["rtl/shared.sv"], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "C", "Branch Needs Missing Doc", "Needs failed doc/notes.md",
                    [{"title": "Build b2", "purpose": "b2", "target_files": ["b2.txt"],
                      "depends_on": [], "requires_common": ["doc/notes.md"], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {}
                for seat in ("A", "B", "C"):
                    votes[seat] = {}
                    for p in docket["proposals"]:
                        verdict = "support" if (p["title"] == "Common Two Tasks" or p["hub_id"] == seat) else "object"
                        votes[seat][f"{p['proposal_id']}@{p['version']}"] = {
                            "proposal_id": p["proposal_id"], "version": p["version"],
                            "verdict": verdict, "reason": "ok", "evidence_ids": [],
                        }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
                plan = platform.store.latest_plan(run_id)
                by_title = {item["title"]: item["id"] for item in plan["body"]["branches"]}
                b1 = by_title["Branch Needs Shared"]
                b2 = by_title["Branch Needs Missing Doc"]
                with platform.store.tx() as conn:
                    r = platform.store.run(run_id)
                    lim = {**r["limits"], "branch_sub_routes": {"common": "agy-sub", b1: "agy-sub", b2: "agy-sub"}}
                    platform.store.update_run(conn, run_id, limits_json=json.dumps(lim))
                platform.scheduler.approve(
                    run_id, plan_id=plan["plan_id"], version=plan["version"],
                    plan_sha256=plan["sha256"], approver="owner", branches=[b1, b2],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                scopes = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(scopes["common"]["status"], "partial")
                self.assertEqual(scopes[b1]["status"], "published", scopes[b1])
                self.assertEqual(scopes[b2]["status"], "blocked", scopes[b2])
            finally:
                platform.stop()


class TurnsQuotingAndFrozenRouteTests(unittest.TestCase):
    def test_15_run_view_reports_501st_running_turn_and_live_progress(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            platform = Platform(write_config(root))
            try:
                run_id = platform.scheduler.create_run(
                    task_title="501 Turns", task_body="Long run", profile="mock"
                )["run"]["run_id"]
                route = platform.store.hub(run_id, "A")["route"]
                with platform.store.tx() as conn:
                    for i in range(500):
                        tid = platform.store.create_turn(
                            conn,
                            run_id=run_id,
                            hub_id="A",
                            purpose="exchange",
                            route=route,
                            input_message_ids=[],
                            input_chars=10,
                            prompt_sha256=f"p-{i}",
                        )
                        platform.store.finish_turn(conn, tid, state="finished")
                    live_tid = platform.store.create_turn(
                        conn,
                        run_id=run_id,
                        hub_id="A",
                        purpose="exchange",
                        route=route,
                        input_message_ids=[],
                        input_chars=10,
                        prompt_sha256="p-501",
                    )
                    platform.store.update_turn_progress(
                        conn, live_tid, {"phase": "running_tool", "tool": "iverilog", "tool_calls": 3}
                    )
                view = platform.scheduler.run_view(run_id)
                hub_a = next(h for h in view["hubs"] if h["hub_id"] == "A")
                self.assertEqual(hub_a["turn_id"], live_tid)
                self.assertEqual(hub_a["progress"].get("tool"), "iverilog")
                self.assertEqual(hub_a["progress"].get("phase"), "running_tool")
            finally:
                platform.stop()

    def test_16_mcp_prepare_approval_powershell_safe_quoting_and_cli_args(self):
        note = "owner's hardware notes"
        parts = ["python", "-B", "-m", "multi_hub", "approve", "run_1", "--note", note]
        ps_cmd, ps_shell = _format_cli_command(parts, platform_name="nt")
        self.assertEqual(ps_shell, "powershell")
        self.assertIn("'owner''s hardware notes'", ps_cmd)
        self.assertNotIn("'\"'\"'", ps_cmd)

        if os.name == "nt":
            # Actually execute the PowerShell-quoted note through powershell.exe -> python to prove exact round-trip!
            ps_note_token = ps_cmd.split("--note ", 1)[1]
            probe = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-Command",
                    f"& '{sys.executable}' -c 'import json,sys; print(json.dumps(sys.argv[1:]))' --note {ps_note_token}",
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=20,
            )
            self.assertEqual(json.loads(probe.stdout.strip()), ["--note", note])

        # Verify MCP _tool_hub_prepare_approval returns structured cli_args + shell-appropriate cli_command!
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            cfg_path = write_config(root)
            srv = McpBridge(config_path=cfg_path)
            fake_view = {
                "approval": None,
                "phase": "awaiting_approval",
                "latest_plan": {
                    "plan_id": "plan_0001",
                    "version": 1,
                    "sha256": "abc123",
                    "validity": {"approval_ready": True, "reasons": []},
                    "body": {
                        "workflow": "branched",
                        "execution_tasks": [{"title": "t1"}],
                        "consensus": [{"id": "c1", "tasks": [{"title": "t1"}]}],
                        "alternatives": [],
                        "branches": [],
                        "cross_group_consensus": [],
                    },
                },
            }

            class _FakeClient:
                def get(self, path):
                    return fake_view

            with patch.object(srv, "_client", return_value=(_FakeClient(), "http://127.0.0.1:8787")):
                res = srv._tool_hub_prepare_approval(
                    {
                        "run_id": "run_1",
                        "plan_id": "plan_0001",
                        "version": 1,
                        "plan_sha256": "abc123",
                        "branches": [],
                        "note": note,
                    }
                )
            self.assertIn("cli_args", res)
            self.assertIn(note, res["cli_args"])
            self.assertEqual(res["cli_shell"], "powershell" if os.name == "nt" else "posix")
            if os.name == "nt":
                self.assertIn("'owner''s hardware notes'", res["cli_command"])

    def test_17_frozen_branch_route_survives_config_mutation_after_signoff(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            seen_models = root / "seen_models.log"
            worker = _write_cmd_script(
                root,
                "route_echo_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "argv = sys.argv[1:]\n"
                    "model = argv[argv.index('--model') + 1] if '--model' in argv else 'unknown'\n"
                    f"with open({str(seen_models)!r}, 'a', encoding='utf-8') as f:\n"
                    "    f.write(model + '\\n')\n"
                    "pathlib.Path('out.txt').write_text('built:' + model + '\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = _direct_worker_config(
                root,
                worker,
                review_enabled=False,
                extra_routes={
                    "mutable-slot": {
                        "adapter": "antigravity",
                        "provider": "google",
                        "model": "frozen-model-v1",
                        "reasoning": "low",
                    }
                },
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(
                    platform, project, limits={"branch_sub_routes": {"common": "mutable-slot"}}
                )
                _commit_proposal(
                    platform, run_id, "A", "Route Pin", "Test frozen route",
                    [{"title": "Build", "purpose": "build", "target_files": ["out.txt"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                plan = _compile_all_support(platform, run_id)
                platform.scheduler.approve(
                    run_id, plan_id=plan["plan_id"], version=plan["version"],
                    plan_sha256=plan["sha256"], approver="owner", branches=[],
                )
                signed_common = platform.store.execution_manifest(run_id)["signed"]["scopes"][0]
                self.assertEqual(signed_common["route"]["model"], "frozen-model-v1")

                # Mutate live config route AFTER approval!
                platform.config["routes"]["mutable-slot"]["model"] = "drifted-model-v2"

                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                rec1 = platform.store.dispatch(f"{run_id}:common")
                self.assertEqual(rec1["request"]["direct_route"]["model"], "frozen-model-v1")

                # Reopen and retry_branch_task -> must STILL use frozen-model-v1, NOT drifted-model-v2!
                snap = platform.store.execution_manifest(run_id)
                reopen = dict(snap["published"])
                reopen["scopes"] = {**reopen["scopes"], "common": {**reopen["scopes"]["common"], "status": "failed"}}
                with platform.store.tx() as conn:
                    platform.store.publish_execution(conn, run_id, reopen)
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="reopen")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                rec2 = platform.store.dispatch(f"{run_id}:common")
                self.assertEqual(rec2["request"]["direct_route"]["model"], "frozen-model-v1")
                self.assertNotIn("drifted-model-v2", seen_models.read_text(encoding="utf-8"))
            finally:
                platform.stop()


if __name__ == "__main__":
    unittest.main()
