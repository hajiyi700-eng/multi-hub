"""Acceptance tests covering all 11 Round-3 Codex audit findings."""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness import Platform, wait_until, write_config  # noqa: E402
from multi_hub import protocol  # noqa: E402
from multi_hub.adms_bridge import D_COLLECTED, D_FAILED, D_INTERRUPTED  # noqa: E402
from multi_hub.branch_workflow import plan_cross_group_scopes  # noqa: E402
from multi_hub.direct_sub_runner import run_direct_jobs  # noqa: E402
from multi_hub.proc import pid_alive  # noqa: E402
from multi_hub.scheduler import RunStateError, Scheduler  # noqa: E402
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
        task_title=extra.pop("task_title", "Audit v5"),
        task_body=extra.pop("task_body", "Verify Round-3 remediation."),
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


def _commit_proposal(platform: Platform, run_id: str, seat: str, title: str, approach: str, exec_tasks: list[dict]):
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


class EvidenceIntegrityTests(unittest.TestCase):
    def test_501st_evidence_blocks_approval_and_counts_all_evidence(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(
                    platform, project, constraints=["延时不得超过 10ns"]
                )
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Candidate A",
                    "Design A",
                    [
                        {
                            "title": "Build A",
                            "purpose": "impl",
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
                proposal = platform.store.proposals(run_id)[0]
                with platform.store.tx() as conn:
                    for idx in range(500):
                        ev_id = platform.store.alloc(conn, "evidence", "ev-", 4)
                        platform.store.add_evidence(
                            conn,
                            run_id=run_id,
                            evidence_id=ev_id,
                            hub_id="B",
                            summary=f"benign probe {idx}",
                            conditions="baseline",
                            status="verified",
                            source_kind="dispatch",
                            source_ref=f"d-{idx}",
                            path=None,
                            sha256=None,
                            detail={},
                        )
                    # 501st evidence explicitly confirms a hard constraint violation!
                    ev501 = platform.store.alloc(conn, "evidence", "ev-", 4)
                    platform.store.add_evidence(
                        conn,
                        run_id=run_id,
                        evidence_id=ev501,
                        hub_id="B",
                        summary="实测延时 18ns 违反约束 1",
                        conditions="post-route",
                        status="verified",
                        source_kind="dispatch",
                        source_ref="d-501",
                        target_proposal_id=proposal["proposal_id"],
                        target_version=proposal["version"],
                        path=None,
                        sha256=None,
                        detail={"constraint_refs": [1], "challenge_outcome": "confirmed"},
                    )

                self.assertEqual(len(platform.store.evidence_list(run_id)), 501)
                self.assertEqual(platform.scheduler.run_view(run_id)["counts"]["evidence"], 501)
                violations = platform.scheduler._branch_violations(platform.store.run(run_id), proposal)
                self.assertEqual(len(violations), 1)
                self.assertEqual(violations[0]["evidence_id"], ev501)

                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                self.assertEqual(len(docket["evidence"]), 501)
                self.assertFalse(docket["proposals"][0]["eligible"])
                self.assertEqual(docket["proposals"][0]["violations"][0]["evidence_id"], ev501)
            finally:
                platform.stop()

    def test_missing_or_tampered_evidence_artifact_rejected_even_when_review_disabled(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            cfg = write_config(root, review={"enabled": False})
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project)
                run = platform.store.run(run_id)

                def _make_dispatch(key: str, artifacts: list[dict], expected_outputs: list[str]):
                    with platform.store.tx() as conn:
                        platform.store.create_dispatch(
                            conn,
                            request_key=key,
                            run_id=run_id,
                            hub_id="A",
                            purpose="hub_task_request",
                            state="collected",
                            project_dir=str(root / "proj"),
                            jobs_path=str(root / f"{key}.json"),
                            jobs_sha256="sha",
                            request={"action": {"acceptance": ["checks ok"], "expected_outputs": expected_outputs}},
                        )
                        platform.store.update_dispatch(
                            conn,
                            key,
                            dispatch_id=f"disp-{key}",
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
                                "summary_path": str(root / "summary.json"),
                            },
                        )
                    return platform.store.dispatch(key)

                # 1) Missing artifact file must NOT become verified when review is disabled.
                rec_missing = _make_dispatch(
                    "req-A-001",
                    [{"path": str(root / "does_not_exist.txt"), "sha256": "0" * 64, "size": 10}],
                    ["does_not_exist.txt"],
                )
                platform.scheduler._publish_dispatch_result(run, rec_missing)
                ev_missing = platform.store.evidence(run_id, platform.store.dispatch("req-A-001")["evidence_id"])
                self.assertEqual(ev_missing["status"], "failed")

                # 2) Tampered artifact hash must NOT become verified when review is disabled.
                tampered = root / "tampered.txt"
                tampered.write_text("actual-bytes", encoding="utf-8")
                rec_tampered = _make_dispatch(
                    "req-A-002",
                    [{"path": str(tampered), "sha256": "f" * 64, "size": 12}],
                    ["tampered.txt"],
                )
                platform.scheduler._publish_dispatch_result(run, rec_tampered)
                ev_tampered = platform.store.evidence(run_id, platform.store.dispatch("req-A-002")["evidence_id"])
                self.assertEqual(ev_tampered["status"], "failed")

                # 3) Intact artifact with matching SHA-256 passes cleanly as verified.
                good = root / "good.txt"
                good.write_text("valid-proof", encoding="utf-8")
                rec_good = _make_dispatch(
                    "req-A-003",
                    [{"path": str(good), "sha256": protocol.file_sha256(str(good)), "size": 11}],
                    ["good.txt"],
                )
                platform.scheduler._publish_dispatch_result(run, rec_good)
                ev_good = platform.store.evidence(run_id, platform.store.dispatch("req-A-003")["evidence_id"])
                self.assertEqual(ev_good["status"], "verified")
            finally:
                platform.stop()

    def test_goal_update_during_ballot_compilation_and_awaiting_approval_reopens(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project, goal="Goal v1")
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Plan A",
                    "Approach A",
                    [
                        {
                            "title": "Task A",
                            "purpose": "work",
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
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                old_run = platform.store.run(run_id)
                docket_v1 = platform.scheduler._branch_docket(run_id)
                votes = {
                    seat: {
                        f"{p['proposal_id']}@{p['version']}": {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": "support",
                            "reason": "ok",
                            "evidence_ids": [],
                        }
                        for p in docket_v1["proposals"]
                    }
                    for seat in ("A", "B")
                }

                # 1) Owner updates goal to v2 concurrently right before _compile_branch_plan commits!
                platform.scheduler.append_user_message(
                    run_id, kind="operator_note", text="Refine goal", actor="owner", goal="Goal v2"
                )
                platform.scheduler._compile_branch_plan(old_run, docket_v1, votes)
                self.assertIsNone(platform.store.latest_plan(run_id))
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_EXCHANGING)

                # 2) Even if a stale v1 docket somehow ended up in awaiting_approval, next tick reopens it!
                stale_body = {
                    "workflow": "branched",
                    "docket": docket_v1,
                    "consensus": [],
                    "alternatives": [],
                    "branches": [],
                    "pending": [],
                    "excluded": [],
                    "execution_tasks": [],
                    "common_error": None,
                    "approval_ready": False,
                }
                with platform.store.tx() as conn:
                    platform.store.add_plan(
                        conn,
                        run_id=run_id,
                        plan_id="branch-plan",
                        version=1,
                        author_hub="platform",
                        sha256=protocol.canonical_sha256(stale_body),
                        body=stale_body,
                    )
                    platform.store.set_phase(conn, run_id, protocol.PHASE_AWAITING_APPROVAL, reason="stale")
                platform.scheduler._tick(run_id)
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_EXCHANGING)
                self.assertEqual(platform.store.latest_plan(run_id)["status"], "invalid")
            finally:
                platform.stop()


class InterruptAndReviewErrorTests(unittest.TestCase):
    def test_interrupt_dispatch_marks_interrupted_before_kill_and_never_emits_collected(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            fast_worker = _write_cmd_script(
                root,
                "fast_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('out.txt').write_text('built', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(fast_worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-race": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"race-int": {"hub": "mock", "sub": "agy-race", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="race-int")
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "interrupt_race"
                request_key = f"{run_id}:race-key"
                route = platform.config["routes"]["agy-race"]
                check_started = direct_root / "subagent-1" / "started.flag"
                slow_check = (
                    "import pathlib, time\n"
                    "pathlib.Path('started.flag').write_text('1', encoding='utf-8')\n"
                    "time.sleep(20)\n"
                )
                jobs = [
                    {
                        "id": "race-task-1",
                        "workspace": "subagent-1",
                        "task": "Write out.txt",
                        "outputs": ["subagent-1/out.txt"],
                        "checks": [{"argv": [sys.executable, "-c", slow_check], "timeout_seconds": 60}],
                    }
                ]
                done_ev = threading.Event()
                th = threading.Thread(
                    target=lambda: (
                        run_direct_jobs(
                            store=platform.store,
                            config=platform.config,
                            run=run,
                            run_dir=platform.scheduler.run_dir(run_id),
                            mock_runtime=platform.scheduler._mock_runtime(run),
                            hub_id="integration",
                            purpose="branch_execution",
                            request_key=request_key,
                            project_dir=direct_root,
                            route=route,
                            jobs=jobs,
                            request_meta={"scope": "common"},
                            permission_mode="workspace-write",
                        ),
                        done_ev.set(),
                    ),
                    daemon=True,
                )
                th.start()
                wait_until(
                    lambda: check_started.is_file()
                    and ((platform.store.dispatch(request_key) or {}).get("progress") or {}).get("phase") == "running_check",
                    timeout=20,
                    message="check running",
                )

                import multi_hub.scheduler as sched_mod

                real_kill = sched_mod._kill_pid_tree
                observed_state_before_kill: list[str] = []

                def widened_kill(pid, created):
                    # Verify DB state is ALREADY interrupted BEFORE process kill, then sleep to widen race!
                    observed_state_before_kill.append((platform.store.dispatch(request_key) or {}).get("state"))
                    res = real_kill(pid, created)
                    time.sleep(0.4)
                    return res

                with patch.object(sched_mod, "_kill_pid_tree", widened_kill):
                    platform.scheduler.interrupt_dispatch(run_id, request_key, actor="owner", reason="widened race")

                self.assertTrue(done_ev.wait(timeout=8))
                self.assertTrue(observed_state_before_kill)
                self.assertTrue(all(st == D_INTERRUPTED for st in observed_state_before_kill))
                final_rec = platform.store.dispatch(request_key)
                self.assertEqual(final_rec["state"], D_INTERRUPTED)
                events = platform.store.events(run_id)
                self.assertFalse(any(e["type"] == "dispatch_collected" for e in events))
                summary = direct_root / "main" / "dispatches" / final_rec["dispatch_id"] / "summary.json"
                self.assertFalse(summary.exists())
            finally:
                platform.stop()

    def test_review_background_exception_settles_failed_once_and_unblocks_ballot(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                _commit_proposal(platform, run_id, "A", "Plan A", "Approach A", [])
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
                    platform.store.create_dispatch(
                        conn,
                        request_key="req-A-001",
                        run_id=run_id,
                        hub_id="A",
                        purpose="hub_task_request",
                        state="collected",
                        project_dir=str(root / "proj"),
                        jobs_path=str(root / "jobs.json"),
                        jobs_sha256="x",
                        request={"action": {"question": "verify"}},
                    )
                    platform.store.update_dispatch(
                        conn,
                        "req-A-001",
                        dispatch_id="d-err",
                        result_json={"counts": {"approved": 1}, "tasks": [{"review_approved": True}]},
                    )

                calls = 0

                def always_fail(*_args, **_kwargs):
                    nonlocal calls
                    calls += 1
                    raise OSError("persistent disk read error")

                with patch.object(platform.scheduler, "_publish_dispatch_result", side_effect=always_fail):
                    for _ in range(3):
                        platform.scheduler._poll_hub_dispatches(platform.store.run(run_id))
                        wait_until(
                            lambda: "req-A-001" not in platform.scheduler._reviews_inflight,
                            timeout=5,
                            message="review pool task settled",
                        )

                self.assertEqual(calls, 1, "must not repeatedly re-schedule a permanently failing review")
                rec = platform.store.dispatch("req-A-001")
                self.assertEqual(rec["state"], D_FAILED)
                self.assertTrue(rec["evidence_id"])
                ev = platform.store.evidence(run_id, rec["evidence_id"])
                self.assertEqual(ev["status"], "failed")
                self.assertTrue(any(e["type"] == "review_error" for e in platform.store.events(run_id)))

                # Ballot is no longer blocked by the failed review!
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                self.assertEqual(platform.store.run(run_id)["phase"], protocol.PHASE_VOTING)
            finally:
                platform.stop()


class MultiBranchAndDeliveryConsistencyTests(unittest.TestCase):
    def test_simultaneous_branch_selection_preserves_all_distinct_integration_scopes(self):
        # Group 1: B1 (iface.py, opt_a.py) vs B2 (iface.py, opt_b.py); Group 2: M2 (m2.py).
        # T_a depends on (opt_a.py, m2.py); T_b depends on (opt_b.py, m2.py).
        def _opt(opt_id: str, files: list[str]) -> dict:
            return {
                "id": opt_id,
                "proposal_id": f"proposal-{opt_id}",
                "version": 1,
                "approach": opt_id,
                "tasks": [{"title": opt_id, "purpose": opt_id, "target_files": files, "depends_on": [], "requires_common": []}],
            }

        def _cross(cid: str, target: str, deps: list[str]) -> dict:
            return {
                "id": cid,
                "proposal_id": f"proposal-{cid}",
                "version": 1,
                "approach": cid,
                "tasks": [{"title": cid, "purpose": cid, "target_files": [target], "depends_on": deps, "requires_common": []}],
            }

        body = {
            "execution_tasks": [],
            "alternatives": [
                _opt("B1", ["src/iface.py", "src/opt_a.py"]),
                _opt("B2", ["src/iface.py", "src/opt_b.py"]),
                _opt("M2", ["src/m2.py"]),
            ],
            "branches": [],
            "alternative_groups": [
                {"id": "group-1", "members": ["B1", "B2"], "targets": ["src/iface.py", "src/opt_a.py", "src/opt_b.py"]},
                {"id": "group-2", "members": ["M2"], "targets": ["src/m2.py"]},
            ],
            "cross_group_consensus": [
                _cross("T_a", "tests/test_a.py", ["src/opt_a.py", "src/m2.py"]),
                _cross("T_b", "tests/test_b.py", ["src/opt_b.py", "src/m2.py"]),
            ],
        }
        one_a = plan_cross_group_scopes(body, ["B1", "M2"], Scheduler._target_path)
        one_b = plan_cross_group_scopes(body, ["B2", "M2"], Scheduler._target_path)
        both = plan_cross_group_scopes(body, ["B1", "B2", "M2"], Scheduler._target_path)
        self.assertEqual(len(one_a), 1)
        self.assertEqual(len(one_b), 1)
        self.assertEqual(len(both), 2, f"expected 2 integration scopes when signing both combos, got {both}")
        self.assertEqual({tuple(s["requires_scopes"]) for s in both}, {("B1", "M2"), ("B2", "M2")})

        # Bridged graph: X1(a), X2(b), X3(a,b) with T_ab(a,b) -> BOTH (X1, X2) and (X3,) must be planned!
        bridged = {
            "execution_tasks": [],
            "alternatives": [_opt("X1", ["a.py"]), _opt("X2", ["b.py"]), _opt("X3", ["a.py", "b.py"])],
            "branches": [],
            "alternative_groups": [{"id": "group-1", "members": ["X1", "X2", "X3"], "targets": ["a.py", "b.py"]}],
            "cross_group_consensus": [_cross("T_ab", "test_ab.py", ["a.py", "b.py"])],
        }
        bridged_scopes = plan_cross_group_scopes(bridged, ["X1", "X2", "X3"], Scheduler._target_path)
        self.assertEqual({tuple(s["requires_scopes"]) for s in bridged_scopes}, {("X1", "X2"), ("X3",)})

    def test_joint_verifier_stages_upstream_files_and_common_rerun_invalidates_downstream(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            common_counter = root / "common_gen.txt"
            worker = _write_cmd_script(
                root,
                "rtl_worker",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    "ws = pathlib.Path.cwd()\n"
                    "if 'rtl/shared.sv' in prompt and 'rtl/top.sv' not in prompt:\n"
                    f"    cnt = pathlib.Path({str(common_counter)!r})\n"
                    "    n = int(cnt.read_text(encoding='utf-8')) + 1 if cnt.is_file() else 1\n"
                    "    cnt.write_text(str(n), encoding='utf-8')\n"
                    "    out = ws / 'rtl' / 'shared.sv'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    out.write_text(f'// SHARED_V{n}\\n', encoding='utf-8')\n"
                    "else:\n"
                    "    shared = (ws / 'inputs' / 'shared' / 'rtl' / 'shared.sv').read_text(encoding='utf-8').strip()\n"
                    "    out = ws / 'rtl' / 'top.sv'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    out.write_text(f'// TOP_USING {shared}\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            # Joint verifier requires rtl/shared.sv in stage cwd whenever rtl/top.sv is delivered,
            # and verifies rtl/top.sv matches the exact staged rtl/shared.sv!
            verifier_py = root / "verify_rtl.py"
            verifier_py.write_text(
                (
                    "import json, os, pathlib, sys\n"
                    "manifest = json.loads(pathlib.Path(os.environ['MULTI_HUB_DELIVERY_MANIFEST']).read_text(encoding='utf-8'))\n"
                    "top = pathlib.Path('rtl/top.sv')\n"
                    "if top.is_file():\n"
                    "    shared = pathlib.Path('rtl/shared.sv')\n"
                    "    shared_in = pathlib.Path('inputs/shared/rtl/shared.sv')\n"
                    "    assert shared.is_file(), 'missing staged rtl/shared.sv'\n"
                    "    assert shared_in.is_file(), 'missing staged inputs/shared/rtl/shared.sv'\n"
                    "    assert manifest.get('shared_inputs'), 'manifest missing shared_inputs'\n"
                    "    shared_txt = shared.read_text(encoding='utf-8').strip()\n"
                    "    top_txt = top.read_text(encoding='utf-8').strip()\n"
                    "    assert shared_txt in top_txt, f'{shared_txt!r} not in {top_txt!r}'\n"
                    "sys.exit(0)\n"
                ),
                encoding="utf-8",
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-rtl": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"rtl-test": {"hub": "mock", "sub": "agy-rtl", "checker": "mock"}},
                verifiers=[
                    {
                        "name": "rtl_joint_gate",
                        "stage": "delivery",
                        "argv": [sys.executable, "-B", str(verifier_py)],
                        "timeout_seconds": 30,
                    }
                ],
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="rtl-test", hubs=["A", "B"])
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Shared RTL",
                    "Shared RTL package",
                    [
                        {
                            "title": "Build shared RTL",
                            "purpose": "shared rtl",
                            "target_files": ["rtl/shared.sv"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["shared rtl exists"],
                            "checks": [],
                        }
                    ],
                )
                _commit_proposal(
                    platform,
                    run_id,
                    "B",
                    "Top RTL Branch",
                    "Top module using shared RTL",
                    [
                        {
                            "title": "Build top RTL",
                            "purpose": "top rtl",
                            "target_files": ["rtl/top.sv"],
                            "depends_on": [],
                            "requires_common": ["rtl/shared.sv"],
                            "inputs": [],
                            "stage": 2,
                            "acceptance": ["top rtl integrates shared rtl"],
                            "checks": [],
                        }
                    ],
                )
                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {}
                for seat in ("A", "B"):
                    votes[seat] = {}
                    for p in docket["proposals"]:
                        verdict = "support" if (p["title"] == "Shared RTL" or seat == "B") else "object"
                        votes[seat][f"{p['proposal_id']}@{p['version']}"] = {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": verdict,
                            "reason": "ok",
                            "evidence_ids": [],
                        }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
                plan = platform.store.latest_plan(run_id)
                branch_id = plan["body"]["branches"][0]["id"]
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[branch_id],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)

                scopes1 = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(scopes1["common"]["status"], "published")
                self.assertEqual(scopes1[branch_id]["status"], "published", scopes1[branch_id])
                top_v1 = pathlib.Path(scopes1[branch_id]["artifacts"][0]["absolute_path"]).read_text(encoding="utf-8")
                self.assertIn("SHARED_V1", top_v1)
                self.assertTrue(scopes1[branch_id]["joint_verifiers"][0]["shared_inputs"])
                sha_v1 = scopes1["common"]["artifacts"][0]["sha256"]

                # Re-open common scope (simulating a common rerun while branch_id still has saved='published' from v1)
                snap = platform.store.execution_manifest(run_id)
                reopen_pub = dict(snap["published"])
                reopen_pub["scopes"] = dict(reopen_pub["scopes"])
                reopen_pub["scopes"]["common"] = {**reopen_pub["scopes"]["common"], "status": "failed", "error": "re-open common"}
                with platform.store.tx() as conn:
                    platform.store.publish_execution(conn, run_id, reopen_pub)
                    platform.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason="re-open common")

                # Rerun common -> produces SHARED_V2 -> downstream branch MUST NOT reuse v1, MUST re-execute & re-verify!
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                wait_until(
                    lambda: (platform.scheduler.run_view(run_id)["delivery"]["scopes"].get("common") or {}).get("artifacts", [{}])[0].get("sha256") not in {None, sha_v1}
                    and platform.store.run(run_id)["phase"] == protocol.PHASE_COMPLETED,
                    timeout=60,
                    message="common rerun v2 and downstream branch re-executed and published",
                )
                scopes2 = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(scopes2["common"]["status"], "published")
                self.assertEqual(scopes2[branch_id]["status"], "published", scopes2[branch_id])
                top_v2 = pathlib.Path(scopes2[branch_id]["artifacts"][0]["absolute_path"]).read_text(encoding="utf-8")
                self.assertIn("SHARED_V2", top_v2)
                self.assertEqual(
                    scopes2[branch_id]["shared_inputs"][0]["sha256"],
                    scopes2["common"]["artifacts"][0]["sha256"],
                )
            finally:
                platform.stop()

    def test_direct_retry_missing_manifest_refuses_without_stranding_in_launching(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "simple_w",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('a.txt').write_text('hello\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-pre": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"pre-test": {"hub": "mock", "sub": "agy-pre", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="pre-test")
                gate_flag = root / "allow_precheck.flag"
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Build A",
                    "Simple build",
                    [
                        {
                            "title": "Write a.txt",
                            "purpose": "build",
                            "target_files": ["a.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["a.txt exists"],
                            "checks": [
                                {
                                    "argv": [
                                        sys.executable,
                                        "-c",
                                        f"import pathlib, sys; sys.exit(0 if pathlib.Path({str(gate_flag)!r}).is_file() else 1)",
                                    ]
                                }
                            ],
                        }
                    ],
                )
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
                plan = platform.store.latest_plan(run_id)
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_FAILED, timeout=60)

                key = f"{run_id}:common"
                rec = platform.store.dispatch(key)
                jobs_path = pathlib.Path(rec["jobs_path"])
                backup = jobs_path.read_text(encoding="utf-8")
                jobs_path.unlink()

                # Retry with missing manifest MUST refuse synchronously without changing state to launching!
                with self.assertRaises(RunStateError):
                    platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                self.assertEqual(platform.store.dispatch(key)["state"], D_COLLECTED)

                # Restore manifest and enable check -> next retry succeeds cleanly!
                jobs_path.write_text(backup, encoding="utf-8")
                gate_flag.write_text("ok", encoding="utf-8")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                self.assertEqual(platform.store.dispatch(key)["state"], D_COLLECTED)
            finally:
                platform.stop()


class ServerConnectionsAndDashboardTests(unittest.TestCase):
    def test_normal_http_requests_close_sqlite_connections_without_accumulating(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            stop_event = threading.Event()
            state = {"operator_token": "tok-conn", "operator": "owner", "stop_event": stop_event, "data_dir": platform.data_dir}
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                run_id = _create_branched_run(platform, project)
                _ = platform.store.run(run_id)
                base_conns = len(platform.store._conns)
                self.assertEqual(base_conns, 1)

                url = f"{state['url']}/api/runs/{run_id}"
                for _ in range(25):
                    with urllib.request.urlopen(url, timeout=5) as resp:
                        self.assertEqual(resp.status, 200)
                        _ = resp.read()

                wait_until(
                    lambda: len(platform.store._conns) == base_conns,
                    timeout=5,
                    message="HTTP worker threads release SQLite connections",
                )
                self.assertEqual(len(platform.store._conns), base_conns)
            finally:
                srv.shutdown()
                srv.server_close()
                srv_thread.join(timeout=5)
                platform.stop()
                self.assertEqual(len(platform.store._conns), 0)

    def test_dashboard_app_js_prevents_switch_overwrite_and_reconnects_sse_on_rerun(self):
        app_js = ROOT / "multi_hub" / "static" / "app.js"
        node_script = r"""
const fs = require("fs");
const vm = require("vm");

function makeNode(tag) {
  return {
    tagName: tag || "DIV",
    id: "",
    textContent: "",
    innerHTML: "",
    value: "",
    disabled: false,
    checked: false,
    dataset: {},
    children: [],
    className: "",
    classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = [...items]; },
    removeChild(c) { this.children = this.children.filter((x) => x !== c); },
    setAttribute() {},
    addEventListener() {},
    querySelector() { return makeNode(); },
    querySelectorAll() { return []; },
  };
}

const nodes = new Map();
function getEl(id) {
  if (!nodes.has(id)) {
    const n = makeNode();
    n.id = id;
    nodes.set(id, n);
  }
  return nodes.get(id);
}

let deferredRunA = null;
const streamUrls = [];
let runBPhase = "failed";
let runBRetryDone = false;
let streamEmitLive = null;

function makeSseResponse(url, signal) {
  streamUrls.push(url);
  const enc = new TextEncoder();
  const chunks = [];
  if (url.includes("/run-B/events") && runBPhase === "failed") {
    chunks.push(enc.encode('event: stream_end\ndata: {"phase":"failed"}\n\n'));
  }
  let idx = 0;
  let closed = false;
  let waitResolve = null;
  if (signal) {
    signal.addEventListener("abort", () => {
      closed = true;
      if (waitResolve) { waitResolve({ value: undefined, done: true }); waitResolve = null; }
    });
  }
  if (url.includes("/run-B/events") && runBPhase === "executing") {
    streamEmitLive = (evt) => {
      chunks.push(enc.encode(evt));
      if (waitResolve) {
        const chunk = chunks.shift();
        const r = waitResolve;
        waitResolve = null;
        r({ value: chunk, done: false });
      }
    };
  }
  return {
    ok: true,
    status: 200,
    body: {
      getReader() {
        return {
          read() {
            if (closed) return Promise.resolve({ value: undefined, done: true });
            if (chunks.length) return Promise.resolve({ value: chunks.shift(), done: false });
            if (url.includes("/run-B/events") && runBPhase === "failed") {
              return Promise.resolve({ value: undefined, done: true });
            }
            return new Promise((resolve) => { waitResolve = resolve; });
          },
        };
      },
    },
  };
}

function makeView(runId, phase, cursor) {
  return {
    run: { run_id: runId, title: "Title " + runId, profile: "mock", created_at: "2026-01-01", workflow: "branched" },
    phase,
    pause_state: "none",
    cursor,
    hubs: [],
    plans: [],
    proposals: [],
    evidence: [],
    dispatches: [],
    recent_events: [],
    usage: {
      per_hub: {},
      totals: { turns: 0, input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, unknown_usage_turns: 0 },
      delivery: { full_chars: 0, delivered_chars: 0, messages: 0, pruned: 0, delivered: 0 },
    },
    usage_by_role: {},
    counts: {},
    delivery: { scopes: { common: { status: phase === "failed" ? "failed" : "running", tasks: [] } } },
  };
}

async function fakeFetch(url, opts = {}) {
  if (url.includes("/events")) return makeSseResponse(url, opts.signal);
  if (url === "/api/health") {
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true, pid: 1, server_time: "now" }) };
  }
  if (url.startsWith("/api/runs?limit=")) {
    return { ok: true, status: 200, text: async () => JSON.stringify({ runs: [] }) };
  }
  if (url === "/api/runs/run-A") {
    return await new Promise((resolve) => {
      deferredRunA = () => resolve({
        ok: true, status: 200, text: async () => JSON.stringify(makeView("run-A", "exploring", 5)),
      });
    });
  }
  if (url === "/api/runs/run-B") {
    return {
      ok: true, status: 200, text: async () => JSON.stringify(makeView("run-B", runBPhase, runBRetryDone ? 12 : 10)),
    };
  }
  if (url === "/api/runs/run-B/branches/common/retry") {
    runBPhase = "executing";
    runBRetryDone = true;
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true }) };
  }
  throw new Error("unexpected fetch " + url);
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
  location: { hash: "" },
  window: {
    confirm: () => true,
    alert: (m) => { throw new Error("unexpected alert: " + m); },
    addEventListener: () => {},
    chrome: undefined,
  },
  document: {
    getElementById: getEl,
    createElement: makeNode,
    createTextNode: (s) => ({ textContent: s }),
    querySelector: () => null,
    querySelectorAll: () => [],
  },
};
sandbox.Node = Object;
vm.createContext(sandbox);
const code = fs.readFileSync(process.argv[1], "utf8").replace(/\nboot\(\);\s*$/, "\nglobalThis.__state = state;\n");
vm.runInContext(code, sandbox);

(async () => {
  // 1) Fast switching: run-A slow, run-B fast, then run-A arrives late!
  const pA = sandbox.openRun("run-A");
  const pB = sandbox.openRun("run-B");
  await pB;
  deferredRunA();
  await pA;
  // Let stream_end settle for run-B (failed)
  await new Promise((r) => setTimeout(r, 30));

  if (sandbox.__state.runId !== "run-B") throw new Error("expected runId=run-B, got " + sandbox.__state.runId);
  if (getEl("run-title").textContent !== "Title run-B") throw new Error("stale run-A overwrote title");
  if (streamUrls.some((u) => u.includes("/run-A/events"))) throw new Error("stale run-A reconnected stream: " + JSON.stringify(streamUrls));
  if (sandbox.__state.streamActive !== false) throw new Error("expected run-B stream to have ended after stream_end");

  // 2) Rerun finished run-B -> MUST reconnect SSE stream!
  const beforeCount = streamUrls.length;
  await sandbox.retryBranch("common", null, "rerun_scope");
  await new Promise((r) => setTimeout(r, 30));

  if (streamUrls.length <= beforeCount) throw new Error("rerun did not reconnect SSE stream");
  if (!streamUrls[streamUrls.length - 1].includes("/run-B/events")) throw new Error("wrong stream reconnected");
  if (!sandbox.__state.streamActive) throw new Error("streamActive should be true after rerun reconnect");
  sandbox.stopStream();
  console.log("DASHBOARD_JS_OK");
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
        self.assertIn("DASHBOARD_JS_OK", proc.stdout)


if __name__ == "__main__":
    unittest.main()
