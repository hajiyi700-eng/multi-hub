"""Acceptance tests covering all 19 Round-5 (V7) audit findings + Risk 1 & Risk 4."""

from __future__ import annotations

import gc
import http.client
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
import warnings
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
TESTS_DIR = pathlib.Path(__file__).resolve().parent
for _p in (str(ROOT), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from harness import Platform, wait_until, write_config  # noqa: E402
from multi_hub import protocol  # noqa: E402
from multi_hub.adapters import TurnRequest, TurnResult  # noqa: E402
from multi_hub.adms_bridge import (  # noqa: E402
    D_COLLECTED,
    D_CONFIRMED_MISSING,
    D_FAILED,
    D_INTERRUPTED,
    D_LAUNCHED,
    D_LAUNCHING,
    D_UNCERTAIN,
    LaunchResult,
)
from multi_hub.antigravity_adapter import parse_antigravity_events  # noqa: E402
from multi_hub.cli_adapters import NativeCliAdapter  # noqa: E402
from multi_hub.direct_sub_runner import (  # noqa: E402
    _direct_aborted,
    register_direct_dispatch,
    run_direct_jobs,
)
from multi_hub.local_tools import agy_workspace_permissions, tool_path  # noqa: E402
from multi_hub.proc import pid_alive, popen_quiet, process_created_at  # noqa: E402
from multi_hub.scheduler import RunStateError  # noqa: E402
from multi_hub.server import serve  # noqa: E402


def _write_cmd_script(directory: pathlib.Path, name: str, py_body: str) -> pathlib.Path:
    py_path = directory / f"{name}.py"
    py_path.write_text(py_body, encoding="utf-8")
    if os.name == "nt":
        cmd_path = directory / f"{name}.cmd"
        cmd_path.write_text(
            f'@echo off\r\n"{sys.executable}" -B "{py_path}" %*\r\n', encoding="utf-8"
        )
        return cmd_path
    sh_path = directory / f"{name}.sh"
    sh_path.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{py_path}" "$@"\n', encoding="utf-8")
    sh_path.chmod(0o755)
    return sh_path


def _create_branched_run(platform: Platform, project: pathlib.Path, **extra) -> str:
    return platform.scheduler.create_run(
        task_title=extra.pop("task_title", "Audit v7"),
        task_body=extra.pop("task_body", "Verify Round-5 (V7) remediation."),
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


def _direct_worker_config(
    root: pathlib.Path,
    worker: pathlib.Path,
    *,
    review_enabled: bool = False,
    extra_routes: dict | None = None,
):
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


def _make_publish_record(
    platform: Platform,
    run_id: str,
    scope: dict,
    tag: str,
    files: dict[str, str],
) -> dict:
    pdir = platform.scheduler.run_dir(run_id) / "branches" / scope["id"] / f"direct-{tag}"
    ws = pdir / "subagent-1"
    ws.mkdir(parents=True, exist_ok=True)
    approved = []
    for rel, text in files.items():
        fp = ws / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(text, encoding="utf-8")
        approved.append({"path": str(fp), "sha256": protocol.file_sha256(str(fp))})
    return {
        "request_key": f"{run_id}:{scope['id']}",
        "dispatch_id": f"direct-{tag}",
        "hub_id": "integration",
        "project_dir": str(pdir),
        "request": {"direct_adapter": "antigravity", "scope_sha256": scope["sha256"]},
        "result": {
            "finished": f"2026-01-01T00:00:0{tag[-1]}Z",
            "summary_path": str(pdir / "summary.json"),
            "tasks": [
                {
                    "task_id": f"{scope['id']}-task-1",
                    "workspace": str(ws),
                    "status": "approved",
                    "review_approved": True,
                    "verified_by": "checks",
                    "approved_artifacts": approved,
                    "executed": [],
                }
            ],
        },
    }


class DeliveryAndBridgeIntegrityTests(unittest.TestCase):
    def test_c1_legacy_published_dir_preserved_without_marker(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, review={"enabled": False}))
            try:
                run_id = _create_branched_run(platform, project)
                scope = {
                    "id": "common",
                    "sha256": "scope-sha-c1",
                    "tasks": [
                        {
                            "title": "Produce f1",
                            "purpose": "build",
                            "target_files": ["f1.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["exists"],
                            "checks": [],
                        }
                    ],
                }
                snapshot = {
                    "approval_id": "ap-c1",
                    "signed": {"sha256": "plan-sha", "scopes": [scope], "joint_verifiers": []},
                    "published": {"scopes": {}},
                }
                # Pre-V6 legacy delivery in branches/common/published WITHOUT .published-latest.json
                dest = platform.scheduler.run_dir(run_id) / "branches" / "common" / "published"
                dest.mkdir(parents=True, exist_ok=True)
                legacy_file = dest / "f1.txt"
                legacy_file.write_text("PRE_V6_LEGACY_BYTES\n", encoding="utf-8")
                legacy_sha = protocol.file_sha256(str(legacy_file))
                marker = dest.parent / ".published-latest.json"
                self.assertFalse(marker.exists())

                run = platform.store.run(run_id)
                rec_v1 = _make_publish_record(platform, run_id, scope, "v1", {"f1.txt": "V7_NEW_BYTES\n"})
                out_v1 = platform.scheduler._publish_branch_scope(run, rec_v1, scope, dest, snapshot)

                self.assertEqual(out_v1["status"], "published")
                v1_dir = pathlib.Path(out_v1["publish_dir"])
                self.assertNotEqual(v1_dir.resolve(), dest.resolve())
                self.assertTrue(v1_dir.name.startswith("published-"))
                self.assertEqual((v1_dir / "f1.txt").read_text(encoding="utf-8"), "V7_NEW_BYTES\n")
                self.assertEqual(pathlib.Path(out_v1["artifacts"][0]["absolute_path"]).resolve(), (v1_dir / "f1.txt").resolve())

                # Legacy published/ directory & SHA-256 MUST stay completely untouched!
                self.assertTrue(legacy_file.is_file())
                self.assertEqual(legacy_file.read_text(encoding="utf-8"), "PRE_V6_LEGACY_BYTES\n")
                self.assertEqual(protocol.file_sha256(str(legacy_file)), legacy_sha)
                self.assertFalse(marker.exists(), "legacy published/ must not be adopted by V7 marker")

                # Fresh V7 scope (no pre-existing published/): creates managed mirror + .published-latest.json
                scope2 = {**scope, "id": "branch-fresh", "sha256": "scope-sha-c1-fresh"}
                dest2 = platform.scheduler.run_dir(run_id) / "branches" / "branch-fresh" / "published"
                rec_f1 = _make_publish_record(platform, run_id, scope2, "f1", {"f1.txt": "FRESH_V1\n"})
                out_f1 = platform.scheduler._publish_branch_scope(run, rec_f1, scope2, dest2, snapshot)
                marker2 = dest2.parent / ".published-latest.json"
                self.assertTrue(marker2.is_file())
                marker_data = json.loads(marker2.read_text(encoding="utf-8"))
                self.assertEqual(marker_data["publish_dir"], out_f1["publish_dir"])
                self.assertEqual(marker_data["dispatch_id"], "direct-f1")
                self.assertEqual((dest2 / "f1.txt").read_text(encoding="utf-8"), "FRESH_V1\n")

                # Second publish on managed scope atomically swaps published/ and updates marker
                rec_f2 = _make_publish_record(platform, run_id, scope2, "f2", {"f1.txt": "FRESH_V2\n"})
                out_f2 = platform.scheduler._publish_branch_scope(run, rec_f2, scope2, dest2, snapshot)
                self.assertEqual((dest2 / "f1.txt").read_text(encoding="utf-8"), "FRESH_V2\n")
                self.assertEqual((pathlib.Path(out_f1["publish_dir"]) / "f1.txt").read_text(encoding="utf-8"), "FRESH_V1\n")
                marker_data2 = json.loads(marker2.read_text(encoding="utf-8"))
                self.assertEqual(marker_data2["publish_dir"], out_f2["publish_dir"])
                self.assertEqual(marker_data2["dispatch_id"], "direct-f2")
            finally:
                platform.stop()

    def test_c2_published_mirror_independent_copy_not_hardlinked(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, review={"enabled": False}))
            try:
                run_id = _create_branched_run(platform, project)
                scope = {
                    "id": "common",
                    "sha256": "scope-sha-c2",
                    "tasks": [
                        {
                            "title": "Build artifact",
                            "purpose": "build",
                            "target_files": ["rtl/core.sv"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["exists"],
                            "checks": [],
                        }
                    ],
                }
                snapshot = {
                    "approval_id": "ap-c2",
                    "signed": {"sha256": "plan-sha", "scopes": [scope], "joint_verifiers": []},
                    "published": {"scopes": {}},
                }
                dest = platform.scheduler.run_dir(run_id) / "branches" / "common" / "published"
                run = platform.store.run(run_id)
                rec = _make_publish_record(platform, run_id, scope, "v1", {"rtl/core.sv": "module core; endmodule\n"})
                out = platform.scheduler._publish_branch_scope(run, rec, scope, dest, snapshot)

                version_file = pathlib.Path(out["publish_dir"]) / "rtl" / "core.sv"
                mirror_file = dest / "rtl" / "core.sv"
                expected_sha = out["artifacts"][0]["sha256"]

                self.assertTrue(version_file.is_file())
                self.assertTrue(mirror_file.is_file())
                self.assertFalse(
                    os.path.samefile(version_file, mirror_file),
                    "published/ mirror must NOT hardlink to immutable version dir",
                )

                # Mutate published/ file IN-PLACE!
                with mirror_file.open("r+b") as fh:
                    fh.seek(0)
                    fh.write(b"TAMPERED_IN_PLACE_BYTES")

                self.assertEqual(version_file.read_text(encoding="utf-8"), "module core; endmodule\n")
                self.assertEqual(protocol.file_sha256(str(version_file)), expected_sha)
            finally:
                platform.stop()

    def test_c3_adms_resubmit_attempt_id_blocks_stale_poll(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / "adms"
                d_dir = pdir / "main" / "dispatches" / "disp-old"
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
                        request={"scope": "common", "attempt_id": "att-old-001"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id="disp-old")

                # 1) Concurrent resubmit_fresh transitions row to state=launching, dispatch_id=None
                # AFTER stale poll() read summary.json for disp-old and BEFORE poll() commits!
                def simulate_resubmit_launching(_pid):
                    with platform.store.tx() as conn:
                        platform.store.update_dispatch(
                            conn,
                            key,
                            state=D_LAUNCHING,
                            dispatch_id=None,
                            jobs_sha256="sha-1",
                            request_json={
                                "scope": "common",
                                "attempt_id": "att-new-002",
                                "previous_dispatch_ids": ["disp-old"],
                            },
                            result_json=None,
                            error=None,
                        )
                    return False

                with patch("multi_hub.adms_bridge._pid_alive", side_effect=simulate_resubmit_launching):
                    polled = platform.scheduler.bridge.poll(key)

                self.assertEqual(polled["state"], D_LAUNCHING)
                self.assertIsNone(polled["dispatch_id"])
                self.assertEqual(polled["request"]["attempt_id"], "att-new-002")
                self.assertNotIn("dispatch_collected", [e["type"] for e in platform.store.events(run_id)])

                # 2) Mismatched attempt_id even with state=launched and same dispatch_id must be rejected!
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(
                        conn,
                        key,
                        state=D_LAUNCHED,
                        dispatch_id="disp-old",
                        request_json={"scope": "common", "attempt_id": "att-old-001"},
                    )

                def swap_attempt_id(_pid):
                    with platform.store.tx() as conn:
                        platform.store.update_dispatch(
                            conn,
                            key,
                            state=D_LAUNCHED,
                            dispatch_id="disp-old",
                            request_json={"scope": "common", "attempt_id": "att-other-999"},
                        )
                    return False

                with patch("multi_hub.adms_bridge._pid_alive", side_effect=swap_attempt_id):
                    polled2 = platform.scheduler.bridge.poll(key)

                self.assertEqual(polled2["state"], D_LAUNCHED)
                self.assertEqual(polled2["request"]["attempt_id"], "att-other-999")
                self.assertNotIn("dispatch_collected", [e["type"] for e in platform.store.events(run_id)])

                # 3) dispatch_id listed in previous_dispatch_ids must also be rejected!
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(
                        conn,
                        key,
                        state=D_LAUNCHED,
                        dispatch_id="disp-old",
                        request_json={"scope": "common", "attempt_id": "att-prev-chk"},
                    )

                def mark_in_previous(_pid):
                    with platform.store.tx() as conn:
                        platform.store.update_dispatch(
                            conn,
                            key,
                            state=D_LAUNCHED,
                            dispatch_id="disp-old",
                            request_json={
                                "scope": "common",
                                "attempt_id": "att-prev-chk",
                                "previous_dispatch_ids": ["disp-old"],
                            },
                        )
                    return False

                with patch("multi_hub.adms_bridge._pid_alive", side_effect=mark_in_previous):
                    polled3 = platform.scheduler.bridge.poll(key)

                self.assertEqual(polled3["state"], D_LAUNCHED)
                self.assertNotIn("dispatch_collected", [e["type"] for e in platform.store.events(run_id)])

                # 4) Verify real resubmit_fresh generates a fresh attempt_id and preserves previous_dispatch_ids!
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(
                        conn,
                        key,
                        state=D_FAILED,
                        dispatch_id="disp-old",
                        request_json={"scope": "common", "attempt_id": "att-before-resubmit"},
                    )

                new_dir = pdir / "main" / "dispatches" / "disp-new"
                new_dir.mkdir(parents=True, exist_ok=True)
                job_doc = [{"id": "t1", "task": "re-run"}]
                (new_dir / "jobs.json").write_text(json.dumps(job_doc), encoding="utf-8")
                (new_dir / "dispatch.json").write_text(json.dumps({"pid": 12345}), encoding="utf-8")

                with patch.object(
                    platform.scheduler.bridge,
                    "_run",
                    return_value=(0, json.dumps({"dispatch": str(new_dir)}), ""),
                ):
                    res = platform.scheduler.bridge.resubmit_fresh(
                        run_id=run_id,
                        hub_id="integration",
                        project_dir=pdir,
                        request_key=key,
                        purpose="branch_execution",
                        job=job_doc,
                        request={"scope": "common"},
                    )
                self.assertEqual(res.dispatch_id, "disp-new")
                after = platform.store.dispatch(key)
                self.assertEqual(after["state"], D_LAUNCHED)
                self.assertTrue(after["request"].get("attempt_id"))
                self.assertNotEqual(after["request"]["attempt_id"], "att-before-resubmit")
                self.assertIn("disp-old", after["request"].get("previous_dispatch_ids") or [])
            finally:
                platform.stop()

    def test_c4_db_failure_in_publish_execution_leaves_delivery_json_untouched(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "c4_w",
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
                    "Build A",
                    "Write a.txt",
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
                # Drive through launch -> collected -> publish future done.
                platform.scheduler._tick(run_id)
                wait_until(
                    lambda: (platform.store.dispatch(f"{run_id}:common") or {}).get("state") == D_COLLECTED,
                    timeout=30,
                    message="common dispatch collected",
                )
                platform.scheduler._tick(run_id)
                wait_until(
                    lambda: all(f.done() for f in list(platform.scheduler._scope_publishes.values()))
                    and bool(platform.scheduler._scope_publishes),
                    timeout=30,
                    message="publish future done",
                )
                delivery_file = platform.scheduler.run_dir(run_id) / "branches" / "DELIVERY.json"
                existed_before = delivery_file.is_file()
                bytes_before = delivery_file.read_bytes() if existed_before else None
                if existed_before:
                    self.assertNotEqual(json.loads(bytes_before.decode("utf-8")).get("status"), "complete")

                # Inject DB failure inside publish_execution!
                with patch.object(
                    platform.store,
                    "publish_execution",
                    side_effect=RuntimeError("injected DB failure in publish_execution"),
                ):
                    with self.assertRaises(RuntimeError):
                        platform.scheduler._tick_branch_execution(
                            platform.store.run(run_id),
                            platform.store.execution_manifest(run_id),
                        )

                # DB remains executing AND DELIVERY.json on disk is untouched (NEVER claims complete)!
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_EXECUTING)
                if existed_before:
                    self.assertEqual(delivery_file.read_bytes(), bytes_before)
                else:
                    self.assertFalse(delivery_file.exists())
                self.assertEqual(list(delivery_file.parent.glob(".delivery-*")), [])

                # Once DB recovers, next tick re-publishes, commits DB, and atomically replaces DELIVERY.json.
                platform.scheduler._tick_branch_execution(
                    platform.store.run(run_id),
                    platform.store.execution_manifest(run_id),
                )
                wait_until(
                    lambda: all(f.done() for f in list(platform.scheduler._scope_publishes.values())),
                    timeout=30,
                    message="recovery publish future done",
                )
                platform.scheduler._tick_branch_execution(
                    platform.store.run(run_id),
                    platform.store.execution_manifest(run_id),
                )
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_COMPLETED)
                self.assertTrue(delivery_file.is_file())
                self.assertEqual(json.loads(delivery_file.read_text(encoding="utf-8"))["status"], "complete")
            finally:
                platform.stop()

    def test_a3_superseded_direct_attempt_cannot_overwrite_newer_attempt(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            started_flag = root / "attempt_a_started.flag"
            release_flag = root / "attempt_a_release.flag"
            worker = _write_cmd_script(
                root,
                "slow_direct_a",
                (
                    "import json, pathlib, sys, time\n"
                    "sys.stdin.read()\n"
                    f"pathlib.Path({str(started_flag)!r}).write_text('1', encoding='utf-8')\n"
                    f"deadline = time.time() + 15\n"
                    f"while time.time() < deadline and not pathlib.Path({str(release_flag)!r}).is_file():\n"
                    "    time.sleep(0.05)\n"
                    "pathlib.Path('out.txt').write_text('from-attempt-A\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            platform = Platform(_direct_worker_config(root, worker, review_enabled=False))
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)
                route = platform.config["routes"]["agy-sub"]
                key = f"{run_id}:common"
                dir_a = platform.scheduler.run_dir(run_id) / "branches" / "common" / "direct-A"
                jobs = [
                    {
                        "id": "t1",
                        "workspace": "subagent-1",
                        "task": "Write out.txt",
                        "inputs": [],
                        "outputs": ["subagent-1/out.txt"],
                        "depends_on": [],
                        "depends_on_outputs": [],
                        "checks": [],
                    }
                ]
                done_a = threading.Event()
                result_a: dict = {}

                def run_attempt_a():
                    try:
                        res = run_direct_jobs(
                            store=platform.store,
                            config=platform.config,
                            run=run,
                            run_dir=platform.scheduler.run_dir(run_id),
                            mock_runtime=platform.scheduler._mock_runtime(run),
                            hub_id="integration",
                            purpose="branch_execution",
                            request_key=key,
                            project_dir=dir_a,
                            route=route,
                            jobs=jobs,
                            request_meta={"scope": "common"},
                            permission_mode="workspace-write",
                        )
                        result_a.update(res or {})
                    finally:
                        platform.store.close_thread()
                        done_a.set()

                th = threading.Thread(target=run_attempt_a, daemon=True)
                th.start()
                wait_until(
                    lambda: started_flag.is_file()
                    and bool((platform.store.dispatch(key) or {}).get("dispatch_id")),
                    timeout=20,
                    message="attempt A launched",
                )
                id_a = platform.store.dispatch(key)["dispatch_id"]
                self.assertTrue(id_a)

                # Simulate interrupt + immediate retry launching direct-B on the SAME request_key!
                id_b = "direct-B-newer"
                b_progress = {"phase": "waiting_model", "attempt": "B", "tool_calls": 7}
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(
                        conn,
                        key,
                        state=D_LAUNCHED,
                        dispatch_id=id_b,
                        error=None,
                    )
                    platform.store.update_dispatch_progress(conn, key, b_progress)

                # Verify helper immediately recognizes attempt A as superseded.
                self.assertEqual(_direct_aborted(platform.store, run_id, key, dispatch_id=id_a), "superseded")
                self.assertIsNone(_direct_aborted(platform.store, run_id, key, dispatch_id=id_b))

                # Let attempt A finish and unwind (including its final on_progress and exit checks).
                release_flag.write_text("go", encoding="utf-8")
                self.assertTrue(done_a.wait(timeout=15), "attempt A thread did not exit")

                cur = platform.store.dispatch(key)
                self.assertEqual(cur["dispatch_id"], id_b)
                self.assertEqual(cur["state"], D_LAUNCHED)
                self.assertEqual(cur["progress"], b_progress)
                self.assertIsNone(cur["result"])
                self.assertFalse((dir_a / "main" / "dispatches" / id_a / "summary.json").exists())

                # Also verify exception path of a superseded run_direct_jobs cannot clobber direct-B's D_COLLECTED!
                b_result = {"dispatch_id": id_b, "counts": {"approved": 1}, "tasks": []}
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(
                        conn,
                        key,
                        state=D_COLLECTED,
                        dispatch_id=id_b,
                        result_json=b_result,
                        error=None,
                    )
                with patch(
                    "multi_hub.direct_sub_runner._execute_direct_jobs",
                    side_effect=RuntimeError("boom in stale attempt"),
                ):
                    with patch(
                        "multi_hub.direct_sub_runner.register_direct_dispatch",
                        return_value=(jobs, "sha-stale", dir_a / "jobs.json"),
                    ):
                        # Force direct-C to bypass initial abort only up to _execute_direct_jobs by patching _direct_aborted once
                        orig_aborted = _direct_aborted
                        calls = {"n": 0}

                        def _flip_after_launch(store, rid, rk, dispatch_id=None):
                            calls["n"] += 1
                            if calls["n"] <= 2:
                                return None
                            return orig_aborted(store, rid, rk, dispatch_id=dispatch_id)

                        # Keep DB pointing at id_b during update_dispatch check by mocking update only?
                        # Instead directly verify: if DB already switched to id_b BEFORE exception handler commits D_FAILED.
                        def _swap_and_raise(**kwargs):
                            with platform.store.tx() as conn:
                                platform.store.update_dispatch(
                                    conn,
                                    key,
                                    state=D_COLLECTED,
                                    dispatch_id=id_b,
                                    result_json=b_result,
                                    error=None,
                                )
                            raise RuntimeError("stale attempt crashed after direct-B took over")

                        with patch("multi_hub.direct_sub_runner._execute_direct_jobs", side_effect=_swap_and_raise):
                            with patch("multi_hub.direct_sub_runner._direct_aborted", side_effect=_flip_after_launch):
                                run_direct_jobs(
                                    store=platform.store,
                                    config=platform.config,
                                    run=run,
                                    run_dir=platform.scheduler.run_dir(run_id),
                                    mock_runtime=platform.scheduler._mock_runtime(run),
                                    hub_id="integration",
                                    purpose="branch_execution",
                                    request_key=key,
                                    project_dir=dir_a,
                                    route=route,
                                    jobs=jobs,
                                    request_meta={"scope": "common"},
                                    permission_mode="workspace-write",
                                )
                cur2 = platform.store.dispatch(key)
                self.assertEqual(cur2["dispatch_id"], id_b)
                self.assertEqual(cur2["state"], D_COLLECTED)
                self.assertEqual(cur2["result"], b_result)
            finally:
                platform.stop()


class SchedulerReferenceAndGraceTests(unittest.TestCase):
    def test_c5_reference_snapshot_prevents_toctou_between_hash_and_copy(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            ref_dir = project / "reference"
            ref_dir.mkdir(parents=True)
            spec_file = ref_dir / "spec.txt"
            spec_file.write_text("version=V1_SNAPSHOT\n", encoding="utf-8")

            worker = _write_cmd_script(
                root,
                "ref_toctou_w",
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
                hub_a = platform.store.hub(run_id, "A")
                action = {
                    "kind": "task_request",
                    "purpose": "verify spec snapshot atomicity",
                    "question": "Read reference/spec.txt and write proof.txt",
                    "acceptance": ["proof.txt matches hashed reference"],
                    "expected_outputs": ["proof.txt"],
                    "permissions": "workspace",
                }

                # Mutate live project_dir/reference/spec.txt AFTER snapshot + verification_key
                # computation and BEFORE workspace copy!
                orig_stage_inputs = platform.scheduler.bridge.stage_inputs
                mutated = {"done": False}

                def mutate_mid_prepare(*args, **kwargs):
                    res = orig_stage_inputs(*args, **kwargs)
                    if not mutated["done"]:
                        mutated["done"] = True
                        spec_file.write_text("version=V2_MUTATED_LATE\n", encoding="utf-8")
                    return res

                with patch.object(platform.scheduler.bridge, "stage_inputs", side_effect=mutate_mid_prepare):
                    platform.scheduler._launch_dispatch_request(
                        run, hub_a, {"message_id": "m-toctou-1", "action": dict(action)}
                    )
                    wait_until(
                        lambda: len(platform.store.dispatches(run_id)) == 1
                        and platform.store.dispatches(run_id)[0]["state"] == D_COLLECTED,
                        timeout=30,
                        message="first snapshot verification collected",
                    )

                self.assertTrue(mutated["done"], "mutation hook must have fired between hash and copy")
                d1 = platform.store.dispatches(run_id)[0]
                vkey1 = d1["request"]["verification_key"]
                art1_path = pathlib.Path(d1["result"]["tasks"][0]["approved_artifacts"][0]["path"])
                self.assertEqual(art1_path.read_text(encoding="utf-8").strip(), "version=V1_SNAPSHOT")
                ws1_spec = art1_path.parent / "reference" / "spec.txt"
                self.assertEqual(ws1_spec.read_text(encoding="utf-8"), "version=V1_SNAPSHOT\n")

                # A subsequent identical request sees V2_MUTATED_LATE, producing a distinct verification_key!
                platform.scheduler._launch_dispatch_request(
                    run, hub_a, {"message_id": "m-toctou-2", "action": dict(action)}
                )
                wait_until(
                    lambda: len(platform.store.dispatches(run_id)) == 2
                    and all(d["state"] == D_COLLECTED for d in platform.store.dispatches(run_id)),
                    timeout=30,
                    message="second snapshot verification collected",
                )
                d2 = next(d for d in platform.store.dispatches(run_id) if d["request_key"] != d1["request_key"])
                self.assertNotEqual(d2["request"]["verification_key"], vkey1)
                art2_path = pathlib.Path(d2["result"]["tasks"][0]["approved_artifacts"][0]["path"])
                self.assertEqual(art2_path.read_text(encoding="utf-8").strip(), "version=V2_MUTATED_LATE")
            finally:
                platform.stop()

    def test_c6_legacy_round_limit_grants_single_bounded_grace_for_critical_challenge(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, mock={"block_until": 0}))
            try:
                view = platform.scheduler.create_run(
                    task_title="Legacy Grace Test",
                    task_body="Verify 1 bounded grace round at max_hub_rounds.",
                    project_dir=str(project),
                    profile="mock",
                    limits={
                        "workflow": "legacy",
                        "execution_policy": "fixed",
                        "hubs": ["A", "B"],
                        "max_hub_rounds": 2,
                    },
                )
                run_id = view["run"]["run_id"]
                # Commit Hub A's proposal-A-01 v1 and bring Hub A to rounds_completed == max_hub_rounds (2).
                _commit_proposal(platform, run_id, "A", "Draft A", "Approach v1", [])
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING, reason="test")
                    platform.store.update_hub(
                        conn, run_id, "A", status=protocol.HUB_IDLE, submitted_first_draft=1, rounds_completed=2
                    )
                    platform.store.update_hub(
                        conn, run_id, "B", status=protocol.HUB_IDLE, submitted_first_draft=1, rounds_completed=2
                    )
                    # Queue a critical challenge (changes_judgement=True) from B to A!
                    platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="challenge",
                        from_hub="B",
                        to=["A"],
                        payload={
                            "challenge_id": "ch-001",
                            "target": "proposal-A-01",
                            "target_version": 1,
                            "claim": "Buffer overflows under burst load",
                            "conditions": "peak burst",
                            "changes_judgement": True,
                        },
                        card={"headline": "Critical counterexample on proposal-A-01 v1"},
                    )

                # Tick exchanging: Hub A MUST receive 1 grace round and revise proposal-A-01 v1 -> v2!
                platform.scheduler._tick_exchanging(platform.store.run(run_id))
                wait_until(
                    lambda: any(
                        p["proposal_id"] == "proposal-A-01" and p["version"] == 2
                        for p in platform.store.proposals(run_id)
                    )
                    and not platform.scheduler._busy_count(run_id),
                    timeout=20,
                    message="Hub A revised proposal-A-01 v1 -> v2 on bounded grace round",
                )
                hub_a = platform.store.hub(run_id, "A")
                self.assertEqual(int((hub_a.get("detail") or {}).get("round_limit_grace") or 0), 1)
                self.assertEqual(hub_a["rounds_completed"], 3)

                # Queue a SECOND critical challenge to A after round_limit_grace == 1:
                # MUST NOT grant a 2nd grace round — must park with round_limit!
                with platform.store.tx() as conn:
                    platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="challenge",
                        from_hub="B",
                        to=["A"],
                        payload={
                            "challenge_id": "ch-002",
                            "target": "proposal-A-01",
                            "target_version": 2,
                            "claim": "Second late challenge",
                            "conditions": "burst 2",
                            "changes_judgement": True,
                        },
                        card={"headline": "Second critical challenge"},
                    )

                platform.scheduler._tick_exchanging(platform.store.run(run_id))
                hub_a_after = platform.store.hub(run_id, "A")
                self.assertEqual(hub_a_after["rounds_completed"], 3)
                self.assertEqual(platform.store.queued_deliveries(run_id, "A"), [])
                self.assertTrue(
                    any(e["type"] == "round_limit_reached" and e["hub_id"] == "A" for e in platform.store.events(run_id))
                )

                # Verify _has_unread_verification respects grace_used < 1 vs >= 1.
                with platform.store.tx() as conn:
                    platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="evidence",
                        from_hub=None,
                        to=["B"],
                        payload={"evidence_id": "ev-g1", "challenge_id": "ch-001", "status": "verified"},
                        card={"headline": "Verified evidence"},
                    )
                # Hub B has rounds_completed=2 == limit, grace=0 -> True!
                self.assertTrue(platform.scheduler._has_unread_verification(platform.store.run(run_id)))
                with platform.store.tx() as conn:
                    hb = platform.store.hub(run_id, "B")
                    platform.store.update_hub(
                        conn, run_id, "B", detail={**(hb.get("detail") or {}), "round_limit_grace": 1}
                    )
                # Hub B now has grace=1 -> False!
                self.assertFalse(platform.scheduler._has_unread_verification(platform.store.run(run_id)))
            finally:
                platform.stop()

    def test_a2_cancel_terminates_live_turn_and_dispatch_subprocesses(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            turn_proc = None
            disp_proc = None
            try:
                run_id = _create_branched_run(platform, project)
                hub_a = platform.store.hub(run_id, "A")
                turn_proc = popen_quiet([sys.executable, "-c", "import time; time.sleep(60)"])
                disp_proc = popen_quiet([sys.executable, "-c", "import time; time.sleep(60)"])
                turn_created = process_created_at(turn_proc.pid, live_only=True)
                disp_created = process_created_at(disp_proc.pid, live_only=True)
                self.assertIsNotNone(turn_created)
                self.assertIsNotNone(disp_created)

                pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / "direct"
                dispatch_id = "direct-live-cancel"
                workers_dir = pdir / "main" / "dispatches" / dispatch_id / "workers"
                workers_dir.mkdir(parents=True, exist_ok=True)
                (workers_dir / "subagent-1.json").write_text(
                    json.dumps({"pid": disp_proc.pid, "created_time": disp_created}),
                    encoding="utf-8",
                )
                key = f"{run_id}:common"
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="test")
                    msg_id, _ = platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="note",
                        from_hub="B",
                        to=["A"],
                        payload={"text": "in-flight"},
                    )
                    tid = platform.store.create_turn(
                        conn,
                        run_id=run_id,
                        hub_id="A",
                        purpose="exchange",
                        route=hub_a["route"],
                        input_message_ids=[msg_id],
                        input_chars=10,
                        prompt_sha256="cancel-turn",
                    )
                    platform.store.mark_delivered(conn, message_ids=[msg_id], hub_id="A", turn_id=tid)
                    platform.store.set_turn_pid(conn, tid, turn_proc.pid)
                    platform.store.update_turn_progress(
                        conn, tid, {"phase": "waiting_model", "pid": turn_proc.pid, "process_created_at": turn_created}
                    )
                    platform.store.create_dispatch(
                        conn,
                        request_key=key,
                        run_id=run_id,
                        hub_id="integration",
                        purpose="branch_execution",
                        state=D_LAUNCHED,
                        project_dir=str(pdir),
                        jobs_path=str(pdir / "jobs.json"),
                        jobs_sha256="sha-cancel",
                        request={"direct_adapter": "antigravity", "scope": "common"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id=dispatch_id)

                self.assertTrue(pid_alive(turn_proc.pid))
                self.assertTrue(pid_alive(disp_proc.pid))

                platform.scheduler.cancel(run_id, actor="owner")

                wait_until(lambda: turn_proc.poll() is not None, timeout=10, message="running turn process killed")
                wait_until(lambda: disp_proc.poll() is not None, timeout=10, message="live dispatch process killed")

                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_CANCELLED)
                self.assertEqual(platform.store.turn(tid)["state"], "cancelled")
                self.assertEqual(platform.store.dispatch(key)["state"], D_INTERRUPTED)
                self.assertIn("cancel", (platform.store.dispatch(key).get("error") or "").casefold())
                # Cancelled event records killed PIDs
                cancelled_ev = [e for e in platform.store.events(run_id) if e["type"] == "cancelled"]
                self.assertTrue(cancelled_ev)
                killed = cancelled_ev[-1]["data"].get("killed_pids") or []
                self.assertIn(turn_proc.pid, killed)
                self.assertIn(disp_proc.pid, killed)
            finally:
                for p in (turn_proc, disp_proc):
                    if p is not None and p.poll() is None:
                        p.kill()
                        p.wait(timeout=5)
                platform.stop()

    def test_a4_interrupt_turn_requeues_deliveries_for_retried_seat(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, mock={"block_until": 0}))
            try:
                run_id = _create_branched_run(platform, project)
                _commit_proposal(platform, run_id, "A", "Draft A", "Approach A", [])
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING, reason="test")
                    platform.store.update_hub(conn, run_id, "A", status=protocol.HUB_IDLE, submitted_first_draft=1)
                    msg_id, _ = platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="challenge",
                        from_hub="B",
                        to=["A"],
                        payload={
                            "challenge_id": "ch-a4",
                            "target": "proposal-A-01",
                            "target_version": 1,
                            "claim": "Must not be lost on interrupt",
                            "conditions": "always",
                            "changes_judgement": True,
                        },
                        card={"headline": "Important challenge"},
                    )

                entered = threading.Event()
                release = threading.Event()
                seen_inputs: list[list[str]] = []

                class _SlowThenFastAdapter:
                    def __init__(self):
                        self.calls = 0

                    def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                        self.calls += 1
                        seen_inputs.append([c["message_id"] for c in (req.context or {}).get("cards") or []])
                        if self.calls == 1:
                            entered.set()
                            release.wait(timeout=10)
                            return TurnResult(ok=False, failure_kind="process", error="killed")
                        return TurnResult(
                            ok=True,
                            final_text=json.dumps({"actions": [{"kind": "no_new_findings", "reason": "read it"}]}),
                            session_id="sess-a4",
                        )

                fake_adapter = _SlowThenFastAdapter()
                with patch.object(platform.scheduler, "_adapter", return_value=fake_adapter):
                    hub_a = platform.store.hub(run_id, "A")
                    platform.scheduler._launch_exchange(platform.store.run(run_id), hub_a)
                    self.assertTrue(entered.wait(timeout=10))
                    # Message is currently delivered to tid1 (not queued).
                    running = platform.store.running_turns(run_id)
                    self.assertEqual(len(running), 1)
                    tid1 = running[0]["turn_id"]
                    self.assertEqual(platform.store.queued_deliveries(run_id, "A"), [])

                    platform.scheduler.interrupt_turn(run_id, tid1, actor="owner", reason="requeue check")
                    release.set()
                    wait_until(
                        lambda: platform.store.turn(tid1)["state"] == "interrupted"
                        and not platform.scheduler._busy_count(run_id),
                        timeout=10,
                        message="interrupted turn settled",
                    )

                    # Delivery MUST have been requeued!
                    requeued = [m["message_id"] for m in platform.store.queued_deliveries(run_id, "A")]
                    self.assertIn(msg_id, requeued)

                    # Retry seat A -> second turn receives the requeued message!
                    if platform.store.hub(run_id, "A")["status"] != protocol.HUB_IDLE:
                        platform.scheduler.retry_hub(run_id, "A", actor="owner")
                    platform.scheduler._launch_exchange(platform.store.run(run_id), platform.store.hub(run_id, "A"))
                    wait_until(
                        lambda: fake_adapter.calls == 2 and not platform.scheduler._busy_count(run_id),
                        timeout=10,
                        message="retried turn completed",
                    )
                    self.assertIn(msg_id, seen_inputs[1])
            finally:
                platform.stop()

    def test_a5_adms_rerun_scope_validates_upstream_artifacts_and_passes_scope_files(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                common_file = root / "common_art.txt"
                branch_file = root / "branch_a_art.txt"
                common_file.write_text("COMMON_OK\n", encoding="utf-8")
                branch_file.write_text("BRANCH_A_OK\n", encoding="utf-8")
                common_sha = protocol.file_sha256(str(common_file))
                branch_sha = protocol.file_sha256(str(branch_file))

                int_scope = {
                    "id": "int-1",
                    "sha256": "scope-sha-int",
                    "kind": "integration",
                    "requires_scopes": [],  # Deliberately empty to verify requires_scope_files is still discovered!
                    "tasks": [
                        {
                            "title": "Integrate",
                            "purpose": "join",
                            "target_files": ["joint.txt"],
                            "depends_on": [],
                            "requires_common": ["common.txt"],
                            "requires_scope_files": [{"scope": "branch-a", "path": "a.txt"}],
                            "inputs": [],
                            "stage": 2,
                            "acceptance": ["ok"],
                            "checks": [],
                        }
                    ],
                }
                signed = {
                    "workflow": "branched",
                    "plan_id": "p1",
                    "version": 1,
                    "sha256": "plan-sha",
                    "scopes": [int_scope],
                }

                def _set_published(common_pub: dict, branch_pub: dict):
                    with platform.store.tx() as conn:
                        platform.store.publish_execution(
                            conn,
                            run_id,
                            {
                                "workflow": "branched",
                                "status": "failed",
                                "scopes": {
                                    "common": common_pub,
                                    "branch-a": branch_pub,
                                    "int-1": {"status": "failed", "error": "prev fail"},
                                },
                            },
                        )

                key = f"{run_id}:int-1"
                pdir = platform.scheduler.run_dir(run_id) / "branches" / "int-1" / "adms"
                pdir.mkdir(parents=True, exist_ok=True)
                with platform.store.tx() as conn:
                    platform.store.add_plan(
                        conn,
                        run_id=run_id,
                        plan_id="p1",
                        version=1,
                        author_hub="platform",
                        sha256="plan-sha",
                        body={
                            "workflow": "branched",
                            "approval_ready": True,
                            "blocking_failures": [],
                            "common_error": None,
                            "docket": {"constraints": [], "goal": None},
                        },
                    )
                    ap_id = platform.store.add_approval(
                        conn,
                        run_id=run_id,
                        plan_id="p1",
                        version=1,
                        plan_sha256="plan-sha",
                        approver="owner",
                        status="granted",
                    )
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="test")
                    platform.store.pin_execution(conn, run_id, ap_id, signed)
                    platform.store.create_dispatch(
                        conn,
                        request_key=key,
                        run_id=run_id,
                        hub_id="integration",
                        purpose="branch_execution",
                        state=D_FAILED,
                        project_dir=str(pdir),
                        jobs_path=str(pdir / "jobs.json"),
                        jobs_sha256="sha-int",
                        request={"scope": "int-1", "scope_sha256": "scope-sha-int"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id="adms-prev")

                valid_common = {
                    "status": "published",
                    "result_sha256": "res-common",
                    "artifacts": [{"path": "common.txt", "absolute_path": str(common_file), "sha256": common_sha}],
                }
                valid_branch = {
                    "status": "published",
                    "result_sha256": "res-branch-a",
                    "artifacts": [{"path": "a.txt", "absolute_path": str(branch_file), "sha256": branch_sha}],
                }

                # Case 1: missing requires_common artifact -> RunStateError (NOT KeyError!)
                _set_published({"status": "published", "artifacts": []}, valid_branch)
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(run_id, "int-1", None, actor="owner", mode="rerun_scope")

                # Case 2: corrupt requires_common SHA-256 -> RunStateError
                _set_published(
                    {
                        "status": "published",
                        "artifacts": [{"path": "common.txt", "absolute_path": str(common_file), "sha256": "0" * 64}],
                    },
                    valid_branch,
                )
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(run_id, "int-1", None, actor="owner", mode="rerun_scope")

                # Case 3: missing/unpublished requires_scope_files upstream -> RunStateError (NOT KeyError!)
                _set_published(valid_common, {"status": "failed", "artifacts": []})
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(run_id, "int-1", None, actor="owner", mode="rerun_scope")

                # Case 4: corrupt requires_scope_files SHA-256 -> RunStateError
                _set_published(
                    valid_common,
                    {
                        "status": "published",
                        "artifacts": [{"path": "a.txt", "absolute_path": str(branch_file), "sha256": "f" * 64}],
                    },
                )
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(run_id, "int-1", None, actor="owner", mode="rerun_scope")

                # Case 5: intact common + branch-a -> passes both into _submit_branch_scope cleanly!
                _set_published(valid_common, valid_branch)
                captured = {}

                def fake_submit(run, scope, rkey, target_dir, c_arts, u_arts, *, resubmit_fresh=False, upstream_results=None):
                    captured["c_arts"] = c_arts
                    captured["u_arts"] = u_arts
                    captured["upstream_results"] = upstream_results
                    captured["resubmit_fresh"] = resubmit_fresh

                with patch.object(platform.scheduler, "_submit_branch_scope", side_effect=fake_submit):
                    platform.scheduler.retry_branch_task(run_id, "int-1", None, actor="owner", mode="rerun_scope")

                self.assertTrue(captured["resubmit_fresh"])
                self.assertIn("common.txt", captured["c_arts"])
                self.assertIn("branch-a", captured["u_arts"])
                self.assertIn("a.txt", captured["u_arts"]["branch-a"])
                self.assertEqual(captured["upstream_results"].get("common"), "res-common")
                self.assertEqual(captured["upstream_results"].get("branch-a"), "res-branch-a")
            finally:
                platform.stop()

    def test_b2_format_repair_keeps_turn_running_tracks_pid_and_respects_interrupt(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, mock={"block_until": 0}))
            repair_child = None
            try:
                run_id = _create_branched_run(platform, project)
                hub_a = platform.store.hub(run_id, "A")
                repair_started = threading.Event()
                repair_release = threading.Event()
                observed = {"on_progress_passed": False, "state_during_repair": None, "pid_during_repair": None}

                repair_child = popen_quiet([sys.executable, "-c", "import time; time.sleep(60)"])
                repair_created = process_created_at(repair_child.pid, live_only=True)

                class _RepairAdapter:
                    def __init__(self):
                        self.calls = 0

                    def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                        self.calls += 1
                        if self.calls == 1:
                            return TurnResult(ok=True, final_text="NOT JSON AT ALL", session_id="s-b2")
                        observed["on_progress_passed"] = on_progress is not None
                        if on_progress is not None:
                            on_progress(
                                {
                                    "phase": "waiting_model",
                                    "pid": repair_child.pid,
                                    "process_created_at": repair_created,
                                }
                            )
                        turns = platform.store.turns(run_id)
                        observed["state_during_repair"] = turns[-1]["state"]
                        observed["pid_during_repair"] = turns[-1]["pid"]
                        repair_started.set()
                        repair_release.wait(timeout=10)
                        # Even if repair returns valid JSON after interrupt, it MUST NOT commit!
                        return TurnResult(
                            ok=True,
                            final_text=json.dumps(
                                {
                                    "actions": [
                                        {
                                            "kind": "proposal",
                                            "title": "Should Not Commit",
                                            "approach": "late",
                                            "assumptions": ["x"],
                                            "verification": "y",
                                            "execution_tasks": [],
                                        }
                                    ]
                                }
                            ),
                            session_id="s-b2",
                        )

                with patch.object(platform.scheduler, "_adapter", return_value=_RepairAdapter()):
                    platform.scheduler._launch_turn(
                        platform.store.run(run_id),
                        hub_a,
                        purpose="explore",
                        prompt="explore",
                        cards=[],
                        round_index=0,
                    )
                    self.assertTrue(repair_started.wait(timeout=10), "repair attempt did not start")
                    self.assertTrue(observed["on_progress_passed"], "repair adapter.run must receive on_progress")
                    self.assertEqual(observed["state_during_repair"], "running")
                    self.assertEqual(observed["pid_during_repair"], repair_child.pid)

                    tid = platform.store.running_turns(run_id)[0]["turn_id"]
                    # interrupt_turn MUST succeed during repair (and kill repair_child)!
                    platform.scheduler.interrupt_turn(run_id, tid, actor="owner", reason="stop repair")
                    wait_until(lambda: repair_child.poll() is not None, timeout=10, message="repair PID killed")
                    repair_release.set()

                    wait_until(
                        lambda: platform.store.turn(tid)["state"] == "interrupted"
                        and not platform.scheduler._busy_count(run_id),
                        timeout=10,
                        message="repair turn settled as interrupted",
                    )
                    self.assertEqual(platform.store.proposals(run_id), [])
            finally:
                if repair_child is not None and repair_child.poll() is None:
                    repair_child.kill()
                    repair_child.wait(timeout=5)
                platform.stop()

    def test_b5_launch_turn_rollback_and_legacy_adaptive_retry_hub_phase(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, mock={"block_until": 0}))
            try:
                # Part 1: _launch_turn failure after DB commit rolls back turn to failed & restores hub status.
                run_id = _create_branched_run(platform, project)
                hub_a = platform.store.hub(run_id, "A")
                self.assertEqual(hub_a["status"], protocol.HUB_PENDING)
                with patch.object(
                    platform.scheduler._pool,
                    "submit",
                    side_effect=RuntimeError("injected pool submit failure"),
                ):
                    with self.assertRaises(RuntimeError):
                        platform.scheduler._launch_turn(
                            platform.store.run(run_id),
                            hub_a,
                            purpose="explore",
                            prompt="explore prompt",
                            cards=[],
                            round_index=0,
                        )
                turns = platform.store.turns(run_id)
                self.assertEqual(len(turns), 1)
                self.assertEqual(turns[0]["state"], "failed")
                self.assertEqual(platform.store.hub(run_id, "A")["status"], protocol.HUB_PENDING)
                self.assertEqual(platform.scheduler._busy_count(run_id), 0)

                # Also test when submitted_first_draft=1 -> restores to HUB_IDLE and requeues deliveries!
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING, reason="test")
                    platform.store.update_hub(conn, run_id, "A", status=protocol.HUB_IDLE, submitted_first_draft=1)
                    msg_id, _ = platform.store.add_message(
                        conn, run_id=run_id, kind="note", from_hub="B", to=["A"], payload={"text": "hi"}
                    )
                report, cards, _ = platform.scheduler._select_deliveries(
                    platform.store.run(run_id), platform.store.hub(run_id, "A")
                )
                with patch.object(
                    platform.scheduler._pool,
                    "submit",
                    side_effect=RuntimeError("injected pool submit failure 2"),
                ):
                    with self.assertRaises(RuntimeError):
                        platform.scheduler._launch_turn(
                            platform.store.run(run_id),
                            platform.store.hub(run_id, "A"),
                            purpose="exchange",
                            prompt="exchange prompt",
                            cards=cards,
                            round_index=1,
                            report=report,
                        )
                self.assertEqual(platform.store.turns(run_id)[-1]["state"], "failed")
                self.assertEqual(platform.store.hub(run_id, "A")["status"], protocol.HUB_IDLE)
                self.assertIn(msg_id, [m["message_id"] for m in platform.store.queued_deliveries(run_id, "A")])

                # Part 2: retry_hub on legacy+adaptive run in awaiting_approval -> PHASE_EXCHANGING (not PHASE_VOTING)!
                legacy_run = platform.scheduler.create_run(
                    task_title="Legacy Adaptive Retry",
                    task_body="Verify retry_hub phase on legacy+adaptive.",
                    project_dir=str(project),
                    profile="mock",
                    limits={"workflow": "legacy", "execution_policy": "adaptive", "hubs": ["A", "B"]},
                )["run"]["run_id"]
                with platform.store.tx() as conn:
                    platform.store.update_hub(
                        conn, legacy_run, "A", status=protocol.HUB_FAILED, submitted_first_draft=1
                    )
                    platform.store.add_plan(
                        conn,
                        run_id=legacy_run,
                        plan_id="plan_0001",
                        version=1,
                        author_hub="B",
                        sha256="sha-leg",
                        body={"title": "Legacy Plan", "items": [], "execution_tasks": []},
                    )
                    platform.store.set_phase(conn, legacy_run, protocol.PHASE_AWAITING_APPROVAL, reason="ready")

                platform.scheduler.retry_hub(legacy_run, "A", actor="owner")
                self.assertEqual(platform.store.run(legacy_run)["phase"], protocol.PHASE_EXCHANGING)
                self.assertEqual(platform.store.latest_plan(legacy_run)["status"], "invalid")
                self.assertEqual(platform.store.hub(legacy_run, "A")["status"], protocol.HUB_IDLE)
            finally:
                platform.stop()

    def test_risk1_scheduler_thread_pools_close_sqlite_connections_cleanly(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root, mock={"block_until": 0}))
            try:
                run_id = _create_branched_run(platform, project)
                _ = platform.store.run(run_id)
                base_conns = len(platform.store._conns)

                def _touch_store(rid: str):
                    return platform.store.run(rid)["run_id"]

                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always", ResourceWarning)
                    futs = []
                    for pool in (
                        platform.scheduler._pool,
                        platform.scheduler._sub_pool,
                        platform.scheduler._review_pool,
                    ):
                        for _ in range(4):
                            futs.append(pool.submit(_touch_store, run_id))
                    for f in futs:
                        self.assertEqual(f.result(timeout=10), run_id)
                    gc.collect()

                self.assertEqual(
                    len(platform.store._conns),
                    base_conns,
                    f"background pool threads leaked SQLite connections: {len(platform.store._conns)} vs {base_conns}",
                )
                sqlite_warnings = [
                    str(w.message) for w in caught if issubclass(w.category, ResourceWarning) and "database" in str(w.message).casefold()
                ]
                self.assertEqual(sqlite_warnings, [])
            finally:
                platform.stop()

        # Also run a real subprocess with `-W error::ResourceWarning` exercising Scheduler pool + shutdown!
        probe_code = (
            "import pathlib, sys, tempfile\n"
            f"sys.path.insert(0, {str(ROOT)!r})\n"
            f"sys.path.insert(0, {str(ROOT / 'tests')!r})\n"
            "from harness import Platform, write_config\n"
            "with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:\n"
            "    root = pathlib.Path(tmp)\n"
            "    p = Platform(write_config(root, mock={'block_until': 0}))\n"
            "    try:\n"
            "        rid = p.scheduler.create_run(task_title='rw', task_body='rw', profile='mock')['run']['run_id']\n"
            "        f1 = p.scheduler._pool.submit(lambda: p.store.run(rid)['run_id'])\n"
            "        f2 = p.scheduler._sub_pool.submit(lambda: p.store.run(rid)['run_id'])\n"
            "        f3 = p.scheduler._review_pool.submit(lambda: p.store.run(rid)['run_id'])\n"
            "        assert f1.result(10) == rid and f2.result(10) == rid and f3.result(10) == rid\n"
            "    finally:\n"
            "        p.stop()\n"
            "print('NO_RESOURCE_WARNING')\n"
        )
        proc = subprocess.run(
            [sys.executable, "-B", "-W", "error::ResourceWarning", "-c", probe_code],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
        self.assertIn("NO_RESOURCE_WARNING", proc.stdout)


class ServerUiAndAdapterTests(unittest.TestCase):
    def _http(self, base: str, method: str, path: str, payload=None, token: str = "tok-v7"):
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        if method != "GET":
            headers["X-Operator-Token"] = token
        req = urllib.request.Request(f"{base}{path}", data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8") or "{}")

    def test_a1_http_dispatch_interrupt_and_confirm_unquote_colon(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            state = {
                "operator_token": "tok-v7",
                "operator": "owner",
                "stop_event": threading.Event(),
                "data_dir": platform.data_dir,
            }
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
            th.start()
            try:
                base = state["url"]
                run_id = _create_branched_run(platform, project)
                key = f"{run_id}:common"
                encoded_key = urllib.parse.quote(key, safe="")
                self.assertIn("%3A", encoded_key)

                pdir = platform.scheduler.run_dir(run_id) / "branches" / "common" / "adms"
                pdir.mkdir(parents=True, exist_ok=True)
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
                        jobs_sha256="sha-a1",
                        request={"scope": "common"},
                    )
                    platform.store.update_dispatch(conn, key, dispatch_id="disp-a1")

                # 1) POST /api/runs/<id>/dispatches/run_0001%3Acommon/interrupt
                status, body = self._http(
                    base, "POST", f"/api/runs/{run_id}/dispatches/{encoded_key}/interrupt", {"reason": "test %3A"}
                )
                self.assertEqual(status, 200, body)
                self.assertEqual(body["request_key"], key)
                self.assertEqual(platform.store.dispatch(key)["state"], D_INTERRUPTED)

                # 2) POST /api/runs/<id>/dispatches/run_0001%3Acommon/confirm
                with platform.store.tx() as conn:
                    platform.store.update_dispatch(conn, key, state=D_UNCERTAIN, dispatch_id=None, error="uncertain")

                status2, body2 = self._http(
                    base, "POST", f"/api/runs/{run_id}/dispatches/{encoded_key}/confirm", {"launched": False, "actor": "owner"}
                )
                self.assertEqual(status2, 200, body2)
                self.assertEqual(body2["request_key"], key)
                self.assertEqual(platform.store.dispatch(key)["state"], D_CONFIRMED_MISSING)
            finally:
                srv.shutdown()
                srv.server_close()
                th.join(timeout=5)
                platform.stop()

    def test_b6_server_rejects_negative_content_length_and_non_int_params_with_400(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            state = {
                "operator_token": "tok-v7",
                "operator": "owner",
                "stop_event": threading.Event(),
                "data_dir": platform.data_dir,
            }
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
            th.start()
            try:
                base = state["url"]
                parsed = urllib.parse.urlparse(base)
                run_id = _create_branched_run(platform, project)

                # 1) Negative Content-Length -> HTTP 400 (not 500)
                conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
                try:
                    conn.putrequest("POST", "/api/runs")
                    conn.putheader("Host", f"{parsed.hostname}:{parsed.port}")
                    conn.putheader("X-Operator-Token", "tok-v7")
                    conn.putheader("Content-Type", "application/json")
                    conn.putheader("Content-Length", "-5")
                    conn.endheaders()
                    resp = conn.getresponse()
                    raw = resp.read().decode("utf-8", "replace")
                    self.assertEqual(resp.status, 400, raw)
                finally:
                    conn.close()

                # 2) Non-integer Content-Length -> HTTP 400
                conn2 = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
                try:
                    conn2.putrequest("POST", "/api/runs")
                    conn2.putheader("Host", f"{parsed.hostname}:{parsed.port}")
                    conn2.putheader("X-Operator-Token", "tok-v7")
                    conn2.putheader("Content-Length", "not-a-number")
                    conn2.endheaders()
                    resp2 = conn2.getresponse()
                    raw2 = resp2.read().decode("utf-8", "replace")
                    self.assertEqual(resp2.status, 400, raw2)
                finally:
                    conn2.close()

                # 3) Non-integer limit on /api/runs -> HTTP 400
                st, body = self._http(base, "GET", "/api/runs?limit=abc")
                self.assertEqual(st, 400, body)

                # 4) Non-integer after & limit on /api/runs/<id>/events.json -> HTTP 400
                st, body = self._http(base, "GET", f"/api/runs/{run_id}/events.json?after=xyz")
                self.assertEqual(st, 400, body)
                st, body = self._http(base, "GET", f"/api/runs/{run_id}/events.json?limit=nope")
                self.assertEqual(st, 400, body)

                # 5) Non-integer version on /api/runs/<id>/approve -> HTTP 400
                st, body = self._http(
                    base,
                    "POST",
                    f"/api/runs/{run_id}/approve",
                    {"plan_id": "plan_0001", "version": "not-an-int", "plan_sha256": "0" * 64},
                )
                self.assertEqual(st, 400, body)
            finally:
                srv.shutdown()
                srv.server_close()
                th.join(timeout=5)
                platform.stop()

    def test_b1_b6_ui_dashboard_launch_failed_retry_idempotent_submit_and_confirm_catch(self):
        app_js = ROOT / "multi_hub" / "static" / "app.js"
        node_script = r"""
const fs = require("fs");
const vm = require("vm");

let unhandled = [];
process.on("unhandledRejection", (err) => {
  unhandled.push(String(err));
});

function makeNode(tag) {
  const listeners = {};
  const classes = new Set();
  const node = {
    tagName: (tag || "DIV").toUpperCase(),
    id: "",
    textContent: "",
    innerHTML: "",
    value: "",
    disabled: false,
    checked: false,
    dataset: {},
    children: [],
    className: "",
    _listeners: listeners,
    classList: {
      add(c) { classes.add(c); },
      remove(c) { classes.delete(c); },
      toggle(c, f) { if (f === undefined ? !classes.has(c) : f) classes.add(c); else classes.delete(c); },
      contains(c) { return classes.has(c); },
    },
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = [...items]; },
    removeChild(c) { this.children = this.children.filter((x) => x !== c); },
    setAttribute(k, v) {
      if (k.startsWith("data-")) {
        const key = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        this.dataset[key] = String(v);
      }
      this[k] = v;
    },
    addEventListener(ev, fn) {
      (listeners[ev] = listeners[ev] || []).push(fn);
    },
    click() {
      for (const fn of (listeners.click || [])) fn();
    },
    querySelector(sel) {
      if (sel === ".seat-route") return { value: "mock" };
      if (sel === ".seat-effort") return { value: "" };
      return makeNode();
    },
    querySelectorAll() { return []; },
  };
  return node;
}

function collectText(node) {
  if (!node) return "";
  if (typeof node === "string") return node;
  if (node.textContent && (!node.children || node.children.length === 0)) return node.textContent;
  return (node.children || []).map(collectText).join("");
}

function findButtons(node, out = []) {
  if (!node || typeof node !== "object") return out;
  if (node.tagName === "BUTTON") out.push(node);
  for (const ch of (node.children || [])) findButtons(ch, out);
  return out;
}

const nodes = new Map();
function getEl(id) {
  if (!nodes.has(id)) {
    const n = makeNode(id === "f-submit" ? "BUTTON" : "DIV");
    n.id = id;
    nodes.set(id, n);
  }
  return nodes.get(id);
}

const fetchCalls = [];
const alerts = [];
let submitAttempt = 0;
let releaseFirstSubmit = null;
let submitBtnDisabledDuringFetch = null;

async function fakeFetch(url, opts = {}) {
  const headers = opts.headers || {};
  fetchCalls.push({ url, method: opts.method || "GET", headers, body: opts.body });

  if (url === "/api/runs" && (opts.method || "").toUpperCase() === "POST") {
    submitAttempt += 1;
    submitBtnDisabledDuringFetch = getEl("f-submit").disabled;
    if (submitAttempt === 1) {
      await new Promise((r) => { releaseFirstSubmit = r; });
      return {
        ok: false,
        status: 503,
        text: async () => JSON.stringify({ error: { message: "transient network error" } }),
      };
    }
    return {
      ok: true,
      status: 201,
      text: async () => JSON.stringify({
        run: { run_id: "run_new_1", title: "New", profile: "mock", created_at: "2026-01-01", workflow: "branched" },
      }),
    };
  }
  if (url.includes("/confirm")) {
    return {
      ok: false,
      status: 409,
      text: async () => JSON.stringify({ error: { message: "dispatch no longer uncertain" } }),
    };
  }
  if (url.includes("/branches/") && url.includes("/retry")) {
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true }) };
  }
  if (url === "/api/runs/run_new_1" || url === "/api/runs/run_v7") {
    return {
      ok: true,
      status: 200,
      text: async () => JSON.stringify({
        run: { run_id: url.split("/").pop(), title: "T", profile: "mock", created_at: "2026-01-01", workflow: "branched" },
        phase: "failed",
        pause_state: "none",
        cursor: 1,
        hubs: [],
        plans: [],
        proposals: [],
        evidence: [],
        dispatches: [],
        recent_events: [],
        usage: { per_hub: {}, totals: { turns: 0, input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, unknown_usage_turns: 0 }, delivery: { full_chars: 0, delivered_chars: 0, rows: 0 } },
        usage_by_role: {},
        counts: {},
        delivery: { workflow: "branched", root: "/tmp", scopes: {} },
      }),
    };
  }
  if (url.includes("/events")) {
    const enc = new TextEncoder();
    let sent = false;
    return {
      ok: true,
      status: 200,
      body: {
        getReader: () => ({
          read: async () => {
            if (!sent) {
              sent = true;
              return { value: enc.encode('event: stream_end\ndata: {"phase":"failed"}\n\n'), done: false };
            }
            return { value: undefined, done: true };
          },
        }),
      },
    };
  }
  if (url.startsWith("/api/runs?limit=")) {
    return { ok: true, status: 200, text: async () => JSON.stringify({ runs: [] }) };
  }
  if (url === "/api/health") {
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true, pid: 1, server_time: "now" }) };
  }
  throw new Error("unexpected fetch: " + url);
}

const sandbox = {
  console,
  setTimeout,
  clearTimeout,
  setInterval: () => 1,
  clearInterval: () => {},
  AbortController,
  TextDecoder,
  fetch: fakeFetch,
  crypto: globalThis.crypto,
  location: { hash: "" },
  window: {
    confirm: () => true,
    alert: (m) => { alerts.push(String(m)); },
    addEventListener: () => {},
    chrome: undefined,
  },
  document: {
    getElementById: getEl,
    createElement: makeNode,
    createTextNode: (s) => ({ textContent: String(s), children: [] }),
    querySelector: (sel) => (sel === 'meta[name="operator-token"]' ? { content: "op-tok-ui" } : null),
    querySelectorAll: () => [],
  },
};
sandbox.Node = Object;
vm.createContext(sandbox);
const code = fs.readFileSync(process.argv[1], "utf8").replace(/\nboot\(\);\s*$/, "\nglobalThis.__state = state;\n");
vm.runInContext(code, sandbox);

(async () => {
  // 1) B1: renderPlan renders "重跑本范围实施" for launch_failed: true AND dispatch_state: "confirmed_missing"
  sandbox.__state.runId = "run_v7";
  const view = {
    run: { run_id: "run_v7", title: "V7 UI", profile: "mock", workflow: "branched" },
    phase: "failed",
    plans: [],
    proposals: [],
    proposal_history: [],
    delivery: {
      workflow: "branched",
      root: "/tmp/branches",
      scopes: {
        common: { status: "failed", launch_failed: true, error: "staging failed", tasks: [] },
        branchA: { status: "failed", dispatch_state: "confirmed_missing", error: "missing", tasks: [] },
        branchInt: { status: "failed", dispatch_state: "interrupted", error: "int", tasks: [] },
      },
    },
  };
  sandbox.renderPlan(view);
  const planBox = getEl("plan-body");
  const blocks = planBox.children.filter((c) => c.className === "plan-block");
  if (blocks.length !== 3) throw new Error("expected 3 scope plan-blocks, got " + blocks.length);

  const commonBtns = findButtons(blocks[0]).map(collectText);
  const branchABtns = findButtons(blocks[1]).map(collectText);
  const branchIntBtns = findButtons(blocks[2]).map(collectText);
  if (!commonBtns.includes("重跑本范围实施")) {
    throw new Error("launch_failed scope missing rerun button: " + JSON.stringify(commonBtns));
  }
  if (!branchABtns.includes("重跑本范围实施")) {
    throw new Error("confirmed_missing scope missing rerun button: " + JSON.stringify(branchABtns));
  }
  if (!branchIntBtns.includes("续跑本范围") || branchIntBtns.includes("重跑本范围实施")) {
    throw new Error("interrupted scope buttons unexpected: " + JSON.stringify(branchIntBtns));
  }

  // Click common rerun button -> posts mode=rerun_scope
  const commonRerunBtn = findButtons(blocks[0]).find((b) => collectText(b) === "重跑本范围实施");
  commonRerunBtn.click();
  await new Promise((r) => setTimeout(r, 30));
  const retryCall = fetchCalls.find((c) => c.url === "/api/runs/run_v7/branches/common/retry");
  if (!retryCall) throw new Error("clicking rerun button did not POST retry");
  if (JSON.parse(retryCall.body).mode !== "rerun_scope") {
    throw new Error("expected mode=rerun_scope, got " + retryCall.body);
  }

  // 2) B6-ui: submitNewRun disables #f-submit while in flight, sends Idempotency-Key + X-Operator-Token,
  // reuses Idempotency-Key on retry after transient error, and clears/rotates after success!
  getEl("f-task").value = "Build test module";
  getEl("f-project-dir").value = "/tmp/proj";
  getEl("f-profile").value = "mock";
  const seatRow = makeNode("DIV");
  seatRow.dataset.seat = "A";
  getEl("f-seats").replaceChildren(seatRow);
  getEl("f-submit").disabled = false;

  const p1 = sandbox.submitNewRun();
  await new Promise((r) => setTimeout(r, 10));
  if (!getEl("f-submit").disabled || submitBtnDisabledDuringFetch !== true) {
    throw new Error("f-submit was NOT disabled while submitNewRun was in flight");
  }
  releaseFirstSubmit();
  await p1;
  if (getEl("f-submit").disabled !== false) {
    throw new Error("f-submit was NOT re-enabled in finally after failed submit");
  }

  // Retry after transient failure -> MUST reuse the same Idempotency-Key and succeed!
  await sandbox.submitNewRun();
  if (getEl("f-submit").disabled !== false) {
    throw new Error("f-submit was NOT re-enabled in finally after successful submit");
  }

  const createCalls = fetchCalls.filter((c) => c.url === "/api/runs" && c.method.toUpperCase() === "POST");
  if (createCalls.length !== 2) throw new Error("expected 2 POST /api/runs calls, got " + createCalls.length);
  const key1 = createCalls[0].headers["Idempotency-Key"] || createCalls[0].headers["idempotency-key"];
  const key2 = createCalls[1].headers["Idempotency-Key"] || createCalls[1].headers["idempotency-key"];
  const tok1 = createCalls[0].headers["X-Operator-Token"] || createCalls[0].headers["x-operator-token"];
  if (!key1) throw new Error("POST /api/runs missing Idempotency-Key header: " + JSON.stringify(createCalls[0].headers));
  if (key1 !== key2) throw new Error("retry after transient failure did not reuse Idempotency-Key: " + key1 + " vs " + key2);
  if (tok1 !== "op-tok-ui") throw new Error("POST /api/runs dropped X-Operator-Token when adding Idempotency-Key: " + JSON.stringify(createCalls[0].headers));

  // Subsequent fresh submit after success MUST generate a NEW Idempotency-Key!
  getEl("f-task").value = "Second distinct task";
  getEl("f-project-dir").value = "/tmp/proj";
  await sandbox.submitNewRun();
  const createCalls3 = fetchCalls.filter((c) => c.url === "/api/runs" && c.method.toUpperCase() === "POST");
  const key3 = createCalls3[2].headers["Idempotency-Key"] || createCalls3[2].headers["idempotency-key"];
  if (!key3 || key3 === key1) {
    throw new Error("subsequent run submit reused stale Idempotency-Key: " + key3);
  }

  // 3) B6-ui: confirmDispatch catches API errors and alerts instead of unhandledRejection!
  alerts.length = 0;
  sandbox.__state.runId = "run_v7";
  await sandbox.confirmDispatch("run_v7:common", false);
  await new Promise((r) => setTimeout(r, 20));
  if (alerts.length === 0) throw new Error("confirmDispatch did not alert on error");
  if (unhandled.length > 0) throw new Error("unhandledRejection occurred: " + JSON.stringify(unhandled));

  sandbox.stopStream();
  console.log("V7_UI_OK");
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""
        proc = subprocess.run(
            ["node", "-e", node_script, str(app_js)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=20,
        )
        self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
        self.assertIn("V7_UI_OK", proc.stdout)

    def test_b3_claude_workspace_write_passes_allowed_tools_with_timeout(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            fake_claude = _write_cmd_script(
                root,
                "fake_claude",
                (
                    "import json, sys\n"
                    "sys.stdin.read()\n"
                    "payload = {'type': 'result', 'subtype': 'success', 'session_id': 'c-sess-1', 'result': json.dumps(sys.argv[1:])}\n"
                    "print(json.dumps(payload), flush=True)\n"
                ),
            )
            adapter = NativeCliAdapter(
                cli="claude",
                route={"adapter": "claude", "model": "claude-sonnet-4-5"},
                settings={"bin": str(fake_claude)},
                permission_mode="workspace-write",
            )
            result = adapter.run(
                TurnRequest(
                    run_id="run_b3",
                    hub_id="sub:t1",
                    purpose="sub_execution",
                    prompt="check tools",
                    session_id=None,
                    workdir=str(root),
                    timeout_seconds=1800,
                    route={"adapter": "claude", "model": "claude-sonnet-4-5"},
                )
            )
            self.assertTrue(result.ok, result.error)
            argv = json.loads(result.final_text)
            self.assertIn("--allowedTools", argv, f"--allowedTools missing when timeout_seconds=1800: {argv}")
            idx = argv.index("--allowedTools")
            allowed_slice = argv[idx + 1 :]
            self.assertIn("Read", allowed_slice)
            self.assertIn("Glob", allowed_slice)
            self.assertIn("Grep", allowed_slice)

    def test_b4_agy_workspace_permissions_rejects_dollar_command_substitution(self):
        rules = agy_workspace_permissions(tool_path({}, os.environ.get("PATH")))
        patterns = []
        for rule in rules:
            m = re.fullmatch(r"command\(regex:(.*)\)", rule)
            self.assertIsNotNone(m, f"unexpected rule format: {rule}")
            patterns.append(re.compile(m.group(1)))

        def _matches_any(cmd: str) -> bool:
            return any(p.search(cmd) is not None for p in patterns)

        # Safe commands remain allowed.
        self.assertTrue(_matches_any("python -m unittest"))
        self.assertTrue(_matches_any("python3 script.py"))

        # Command substitution and shell metacharacter injections MUST be rejected!
        for malicious in (
            "python $(whoami)",
            "python3 -c $(id)",
            "python $ENV:OPENAI_API_KEY",
            "python $(powershell -c whoami)",
            "python `whoami`",
            "python a.py; whoami",
            "python a.py | cat",
            "python a.py && whoami",
        ):
            self.assertFalse(_matches_any(malicious), f"regex unexpectedly matched malicious command: {malicious!r}")

    def test_risk4_antigravity_cumulative_fallback_usage_records_per_turn_delta(self):
        # 1) Parser marks fallback result.usage as cumulative=True, while step_update.usage is NOT cumulative.
        fallback_turn1_out = "\n".join(
            [
                json.dumps({"event": "init", "init": {"conversation_id": "conv-r4"}}),
                json.dumps(
                    {
                        "event": "result",
                        "result": {
                            "conversation_id": "conv-r4",
                            "status": "SUCCESS",
                            "response": "turn 1",
                            "usage": {"input_tokens": 1000, "output_tokens": 200, "cache_read_tokens": 300},
                        },
                    }
                ),
            ]
        )
        parsed_fb1 = parse_antigravity_events(fallback_turn1_out)
        self.assertTrue(parsed_fb1.ok)
        self.assertEqual(parsed_fb1.usage.get("source"), "provider")
        self.assertTrue(parsed_fb1.usage.get("cumulative"), parsed_fb1.usage)

        per_step_out = "\n".join(
            [
                json.dumps({"event": "init", "init": {"conversation_id": "conv-step"}}),
                json.dumps(
                    {
                        "event": "step_update",
                        "step_update": {
                            "step_index": 0,
                            "text_delta": "hi",
                            "usage": {"input_tokens": 400, "output_tokens": 80, "cache_read_tokens": 50},
                        },
                    }
                ),
                json.dumps(
                    {
                        "event": "result",
                        "result": {
                            "conversation_id": "conv-step",
                            "status": "SUCCESS",
                            "response": "hi",
                            "usage": {"input_tokens": 9999, "output_tokens": 9999},
                        },
                    }
                ),
            ]
        )
        parsed_step = parse_antigravity_events(per_step_out)
        self.assertTrue(parsed_step.ok)
        self.assertFalse(parsed_step.usage.get("cumulative"), parsed_step.usage)
        self.assertEqual(parsed_step.usage["input_tokens"], 400)
        self.assertEqual(parsed_step.usage["output_tokens"], 80)

        # 2) Scheduler._normalize_turn_usage computes per-turn delta for resumed cumulative sessions
        # and strips the internal 'cumulative' marker, while keeping per-step usage non-cumulative!
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                # Turn 1 (cumulative fallback): 1000 / 200 / 300
                u1 = platform.scheduler._normalize_turn_usage(
                    run_id, "A", "antigravity", "conv-r4", parsed_fb1.usage
                )
                self.assertNotIn("cumulative", u1)
                self.assertEqual(u1["input_tokens"], 1000)
                self.assertEqual(u1["output_tokens"], 200)
                self.assertEqual(u1["cache_read_tokens"], 300)

                # Turn 2 (resumed same session, cumulative fallback): 1600 / 350 / 500 -> delta 600 / 150 / 200!
                fallback_turn2_out = json.dumps(
                    {
                        "event": "result",
                        "result": {
                            "conversation_id": "conv-r4",
                            "status": "SUCCESS",
                            "response": "turn 2",
                            "usage": {"input_tokens": 1600, "output_tokens": 350, "cache_read_tokens": 500},
                        },
                    }
                )
                parsed_fb2 = parse_antigravity_events(fallback_turn2_out)
                self.assertTrue(parsed_fb2.usage.get("cumulative"))
                u2 = platform.scheduler._normalize_turn_usage(
                    run_id, "A", "antigravity", "conv-r4", parsed_fb2.usage
                )
                self.assertNotIn("cumulative", u2)
                self.assertEqual(u2["input_tokens"], 600)
                self.assertEqual(u2["output_tokens"], 150)
                self.assertEqual(u2["cache_read_tokens"], 200)

                # Normal per-step Antigravity turns stay non-cumulative (NOT subtracted!)
                s1 = platform.scheduler._normalize_turn_usage(
                    run_id, "B", "antigravity", "conv-step", parsed_step.usage
                )
                self.assertEqual(s1["input_tokens"], 400)
                self.assertEqual(s1["output_tokens"], 80)
                s2 = platform.scheduler._normalize_turn_usage(
                    run_id,
                    "B",
                    "antigravity",
                    "conv-step",
                    {"source": "provider", "input_tokens": 500, "output_tokens": 90, "cache_read_tokens": 60, "cache_write_tokens": 0},
                )
                self.assertEqual(s2["input_tokens"], 500)
                self.assertEqual(s2["output_tokens"], 90)
            finally:
                platform.stop()


if __name__ == "__main__":
    unittest.main()
