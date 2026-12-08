"""V9 Hardening regression tests covering all strict-conservative safety, TOCTOU,
effort/model honesty, catalog calibration, usage deduplication, and dashboard/API fixes.
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import textwrap
import threading
import time
import unittest
from unittest.mock import patch

from harness import Platform, ROOT, temp_dir, write_config
from test_adms_sub_adapters import _load_adms_multi

from multi_hub import protocol
from multi_hub.__main__ import Client
from multi_hub.adapters import AdapterError, TurnRequest, TurnResult
from multi_hub.adms_bridge import BridgeError, build_job, dispatch_usage_detailed
from multi_hub.antigravity_adapter import parse_antigravity_events
from multi_hub.config import load_config
from multi_hub.direct_sub_runner import run_direct_jobs
from multi_hub.model_catalog import (
    catalog_reasoning_choices,
    check_effective_model,
    clear_catalog_cache,
    discover_catalog,
)
from multi_hub.proc import process_created_at
from multi_hub.read_model import _lookup_pricing
from multi_hub.server import Api, HttpError, serve
from multi_hub.store import Store
from multi_hub.task_review import TaskReview


def _make_stub(folder: pathlib.Path, name: str, script_body: str) -> pathlib.Path:
    folder.mkdir(parents=True, exist_ok=True)
    py_path = folder / f"{name}.py"
    py_path.write_text(textwrap.dedent(script_body).lstrip(), encoding="utf-8")
    if os.name == "nt":
        cmd = folder / f"{name}.cmd"
        cmd.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_path}" %*\r\n', encoding="utf-8")
        return cmd
    sh = folder / f"{name}.sh"
    sh.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{py_path}" "$@"\n', encoding="utf-8")
    sh.chmod(0o755)
    return sh


class TestV9ConservativeSafety(unittest.TestCase):
    def test_adms_run_one_blocks_network_retry_after_tool_activity(self):
        m = _load_adms_multi()
        tmp = temp_dir()
        root = tmp / "adms_cons"
        root.mkdir()
        counter = tmp / "calls.txt"
        stub = _make_stub(
            tmp / "stubs",
            "agy_tool_429",
            f"""
            import json, pathlib, sys
            sys.stdin.read()
            p = pathlib.Path({str(counter)!r})
            n = int(p.read_text(encoding="utf-8")) + 1 if p.exists() else 1
            p.write_text(str(n), encoding="utf-8")
            print(json.dumps({{"event": "init", "conversation_id": "c-1"}}), flush=True)
            print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 1, "step_type": "tool", "tool_name": "write_file", "state": "RUNNING"}}}}), flush=True)
            print("HTTP 429 rate limit exceeded", file=sys.stderr, flush=True)
            sys.exit(1)
            """,
        )
        with patch.dict(os.environ, {"ADMS_AGY_BIN": str(stub)}):
            res = m.run_one(
                root,
                {
                    "task": "write file",
                    "provider": "antigravity",
                    "model": "gemini-4-hydrogen-high",
                    "adapter": "antigravity",
                    "retry_attempts": 2,
                },
                "subagent-1",
            )
        self.assertEqual(res["status"], "failed")
        self.assertTrue(res.get("skipped_retry_after_tool_activity"))
        self.assertEqual(int(counter.read_text(encoding="utf-8")), 1)
        self.assertIn("严格保守策略", res.get("error") or "")

    def test_task_review_repair_blocks_carbon_fallback_after_sol_tool_activity(self):
        tmp = temp_dir()
        root = tmp / "proj"
        ws = root / "subagent-1"
        ws.mkdir(parents=True)
        run_dir = tmp / "run_dir"
        run_dir.mkdir()
        cfg_path = write_config(tmp)
        cfg = load_config(cfg_path)
        job = {
            "id": "common-task-1",
            "task": "Fix bug",
            "outputs": ["subagent-1/out.txt"],
            "acceptance": ["passes"],
            "hub_review": {
                "reviewer": {**cfg["routes"]["antigravity-neon"], "route_name": "antigravity-neon"},
                "takeover": {**cfg["routes"]["codex-sol"], "reasoning": "xhigh", "route_name": "codex-sol-xhigh"},
                "fallback": {**cfg["routes"]["antigravity-carbon"], "route_name": "antigravity-carbon"},
                "run_dir": str(run_dir),
                "plan": {"goal": "fix"},
            },
        }
        with patch.dict(os.environ, {"MULTI_HUB_REVIEW_CONFIG": str(cfg_path)}):
            tr = TaskReview(job, root, lambda *a, **kw: None)
            called_routes: list[str] = []

            class FakeAdapter:
                def __init__(self, route_name: str):
                    self.route_name = route_name

                def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                    called_routes.append(self.route_name)
                    return TurnResult(
                        ok=False,
                        final_text="",
                        error="HTTP 429 too many requests",
                        tool_started=True,
                        tool_steps=[{"tool": "write_file", "target": "out.txt", "status": "completed"}],
                    )

            def fake_build(route, *_a, **_kw):
                return FakeAdapter(str(route.get("route_name") or route.get("model")))

            with patch("multi_hub.task_review.build_registered_adapter", side_effect=fake_build):
                res = tr.repair(
                    {"workspace": str(ws), "execution": str(ws / "runs" / "exec-1")},
                    {"reason": "needs fix", "issues": ["bug"], "guidance": "fix it"},
                    1,
                    ws,
                )
        self.assertEqual(res["status"], "failed")
        self.assertTrue(res.get("rate_limited_after_tool_activity"))
        self.assertEqual(len(called_routes), 1, f"Carbon fallback must NOT run after Sol touched tools: {called_routes}")
        self.assertIn("未自动切 Carbon", res.get("error") or "")

    def test_recovery_blocks_auto_replay_after_tool_activity_and_allows_one_click_retry(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        try:
            view = platform.scheduler.create_run(
                task_body="Conservative recovery test",
                profile="mock",
                task_title="cons-rec",
                limits={"execution_policy": "adaptive", "hubs": ["A", "B"]},
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                msg_id = platform.store.add_message(
                    conn,
                    run_id=run_id,
                    kind="note",
                    from_hub=None,
                    to=["A"],
                    payload={"text": "please inspect"},
                )[0]
                turn_id = platform.store.create_turn(
                    conn,
                    run_id=run_id,
                    hub_id="A",
                    purpose="explore",
                    route=platform.store.hub(run_id, "A")["route"],
                    input_message_ids=[msg_id],
                    input_chars=100,
                    prompt_sha256="sha-1",
                )
                platform.store.update_turn_progress(conn, turn_id, {"pid": 999999, "tool_calls": 1})
                platform.store.update_hub(conn, run_id, "A", status=protocol.HUB_RUNNING)
            log_path = platform.scheduler._turn_event_log(run_id, turn_id)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_path.write_text(
                json.dumps({"type": "tool_call", "tool": "write_file", "input": {"path": "x.py"}}) + "\n",
                encoding="utf-8",
            )

            platform.scheduler.recover()
            platform.scheduler._settle_reattached_turns(platform.store.run(run_id))

            turn = platform.store.turn(turn_id)
            hub = platform.store.hub(run_id, "A")
            self.assertEqual(turn["state"], "interrupted")
            self.assertEqual(hub["status"], protocol.HUB_FAILED)
            self.assertEqual(hub["failure_kind"], "interrupted_with_tools")
            self.assertIn("防止重复副作用", hub["last_error"])

            # 1-click retry restores seat cleanly to HUB_PENDING (since first draft not submitted).
            platform.scheduler.retry_hub(run_id, "A", actor="owner")
            hub_after = platform.store.hub(run_id, "A")
            self.assertEqual(hub_after["status"], protocol.HUB_PENDING)
            self.assertIsNone(hub_after["failure_kind"])
        finally:
            platform.store.close()

    def test_fixed_mode_recovery_reattaches_live_pid_and_restores_round1_pending(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        try:
            view = platform.scheduler.create_run(
                task_body="Fixed mode recovery",
                profile="mock",
                task_title="fixed-rec",
                limits={"execution_policy": "fixed", "hubs": ["A", "B"]},
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                # Hub A has an active turn with the current live process PID.
                turn_id = platform.store.create_turn(
                    conn,
                    run_id=run_id,
                    hub_id="A",
                    purpose="explore",
                    route=platform.store.hub(run_id, "A")["route"],
                    input_message_ids=[],
                    input_chars=50,
                    prompt_sha256="sha-2",
                )
                platform.store.update_turn_progress(
                    conn,
                    turn_id,
                    {"pid": os.getpid(), "process_created_at": process_created_at(os.getpid())},
                )
                platform.store.update_hub(conn, run_id, "A", status=protocol.HUB_RUNNING)
                # Hub B is unsubmitted and stranded in HUB_RUNNING with no running turn.
                platform.store.update_hub(conn, run_id, "B", status=protocol.HUB_RUNNING, submitted_first_draft=0)

            platform.scheduler.recover()
            reattached_ids = [t["turn_id"] for t in platform.scheduler._reattached_turns.get(run_id, [])]
            self.assertIn(turn_id, reattached_ids)
            self.assertTrue(platform.scheduler._is_busy(run_id, "A"))

            hub_b = platform.store.hub(run_id, "B")
            self.assertEqual(hub_b["status"], protocol.HUB_PENDING)
        finally:
            platform.store.close()

    def test_durable_interrupt_prevents_post_restart_resurrection(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        try:
            view = platform.scheduler.create_run(
                task_body="Durable interrupt test",
                profile="mock",
                task_title="dur-int",
                limits={"execution_policy": "adaptive", "hubs": ["A", "B"]},
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                turn_id = platform.store.create_turn(
                    conn,
                    run_id=run_id,
                    hub_id="A",
                    purpose="explore",
                    route=platform.store.hub(run_id, "A")["route"],
                    input_message_ids=[],
                    input_chars=50,
                    prompt_sha256="sha-3",
                )
                platform.store.update_hub(conn, run_id, "A", status=protocol.HUB_RUNNING)
            # Simulate result already flushed to disk before operator interrupts.
            log_path = platform.scheduler._turn_event_log(run_id, turn_id)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            valid_proposal = json.dumps({
                "actions": [{
                    "kind": "propose",
                    "title": "Should Not Resurrect",
                    "approach": "plan",
                    "assumptions": ["a"],
                    "risks": ["r"],
                    "verification_plan": ["v"],
                    "execution_tasks": [],
                }]
            }, ensure_ascii=False)
            log_path.write_text(
                json.dumps({"type": "final", "text": valid_proposal}, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )

            platform.scheduler.interrupt_turn(run_id, turn_id, actor="owner", reason="stop now")
            self.assertEqual(platform.store.turn(turn_id)["state"], "interrupted")

            # Now simulate restart recovery: the interrupted turn MUST NOT be resurrected!
            platform.scheduler.recover()
            self.assertEqual(platform.store.turn(turn_id)["state"], "interrupted")
            self.assertEqual(platform.store.proposals(run_id), [])
        finally:
            platform.store.close()


class TestV9IntegrityAndGates(unittest.TestCase):
    def test_adms_review_loop_rejects_output_mutated_during_checks(self):
        m = _load_adms_multi()
        tmp = temp_dir()
        root = tmp / "toctou_adms"
        m.init(root, "main")
        ws = root / "subagent-1"
        ws.mkdir(parents=True, exist_ok=True)
        target = ws / "out.txt"
        target.write_text("v1-good\n", encoding="utf-8")
        exec_dir = ws / "runs" / "20261206-180000-deadbeef"
        exec_dir.mkdir(parents=True, exist_ok=True)
        initial = {
            "workspace": str(ws),
            "execution": str(exec_dir),
            "status": "completed",
            "final": "done",
            "verified_by": "none",
            "executed": [],
        }
        mutator = (
            "import pathlib, sys; "
            "p = pathlib.Path('out.txt'); "
            "ok = p.read_text(encoding='utf-8').strip() == 'v1-good'; "
            "p.write_text('v2-tampered\\n', encoding='utf-8'); "
            "sys.exit(0 if ok else 1)"
        )
        job = {
            "id": "t1",
            "_task_id": "t1",
            "task": "produce out.txt",
            "outputs": ["subagent-1/out.txt"],
            "acceptance": ["out.txt says v1-good"],
            "checks": [{"argv": [sys.executable, "-c", mutator], "cwd": "subagent-1", "readonly": False}],
            "risk": "low",
            "review_mode": "checks_only",
        }
        result = m.review_loop(root, job, initial, "deepseek-official", "deepseek-flash", max_revisions=1)
        self.assertEqual(result["loop_status"], "artifact_changed_during_checks")
        self.assertTrue(result.get("artifact_changed_during_checks"))
        self.assertEqual(result.get("verified_by"), "none")
        self.assertNotIn("approved_artifacts", result)

    def test_direct_sub_runner_rejects_toctou_and_rebases_nested_cwd(self):
        tmp = temp_dir()
        store = Store(tmp / "direct.sqlite3")
        try:
            with store.tx() as conn:
                run_id = store.create_run(
                    conn,
                    task_path=None,
                    task_sha256="x",
                    task_title="direct-toctou",
                    task_body="body",
                    constraints=[],
                    preferences=[],
                    profile="mock",
                    roles={"hub": {"adapter": "mock"}, "sub": {"adapter": "codex"}, "checker": {"adapter": "mock"}},
                    limits={},
                    config_snapshot={},
                )
                store.emit(conn, run_id, "run_created", data={})
            run = store.run(run_id)
            run_dir = tmp / "run_dir"
            run_dir.mkdir()
            project = tmp / "proj"
            ws = project / "subagent-1"
            pkg = ws / "package"
            pkg.mkdir(parents=True)
            (pkg / "artifact.txt").write_text("clean\n", encoding="utf-8")

            class FakeDirectAdapter:
                def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                    return TurnResult(ok=True, final_text="ok", effective_model="gpt-6.2-sol", effective_effort="high")

            # 1) Nested cwd = "subagent-1/package" MUST resolve to workspace/package!
            cwd_check = "import os, pathlib, sys; sys.exit(0 if pathlib.Path(os.getcwd()).name == 'package' and pathlib.Path('artifact.txt').is_file() else 1)"
            job_ok = {
                "id": "scope-task-1",
                "workspace": "subagent-1",
                "task": "check nested cwd",
                "outputs": ["subagent-1/package/artifact.txt"],
                "acceptance": ["artifact exists"],
                "checks": [{"argv": [sys.executable, "-c", cwd_check], "cwd": "subagent-1/package"}],
                "permissions": "full",
            }
            # Pre-write inside fake adapter because direct_sub_runner clears stale outputs before non-mock runs.
            class WritingAdapter:
                def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                    p = pathlib.Path(req.workdir) / "package" / "artifact.txt"
                    p.parent.mkdir(parents=True, exist_ok=True)
                    p.write_text("clean\n", encoding="utf-8")
                    return TurnResult(ok=True, final_text="ok", effective_model="gpt-6.2-sol", effective_effort="high")

            with patch("multi_hub.direct_sub_runner.build_registered_adapter", return_value=WritingAdapter()):
                res_ok = run_direct_jobs(
                    store=store,
                    config=load_config(ROOT / "config.example.json"),
                    run=run,
                    run_dir=run_dir,
                    mock_runtime=None,
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key=f"{run_id}:cwd",
                    project_dir=project,
                    route={"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "high"},
                    jobs=[job_ok],
                    request_meta={},
                    permission_mode="danger-full-access",
                )
            self.assertEqual(res_ok["result"]["tasks"][0]["status"], "approved", res_ok)

            # 2) Mutating output during check MUST be rejected as artifact_changed_during_checks!
            mut_check = (
                "import pathlib, sys; "
                "p = pathlib.Path('artifact.txt'); "
                "ok = p.read_text(encoding='utf-8').strip() == 'clean'; "
                "p.write_text('mutated\\n', encoding='utf-8'); "
                "sys.exit(0 if ok else 1)"
            )
            job_mut = {**job_ok, "checks": [{"argv": [sys.executable, "-c", mut_check], "cwd": "subagent-1/package"}]}
            with patch("multi_hub.direct_sub_runner.build_registered_adapter", return_value=WritingAdapter()):
                res_mut = run_direct_jobs(
                    store=store,
                    config=load_config(ROOT / "config.example.json"),
                    run=run,
                    run_dir=run_dir,
                    mock_runtime=None,
                    hub_id="integration",
                    purpose="branch_execution",
                    request_key=f"{run_id}:toctou",
                    project_dir=project,
                    route={"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "high"},
                    jobs=[job_mut],
                    request_meta={},
                    permission_mode="danger-full-access",
                )
            t_mut = res_mut["result"]["tasks"][0]
            self.assertEqual(t_mut["status"], "artifact_changed_during_checks")
            self.assertFalse(t_mut["review_approved"])
            self.assertEqual(t_mut["approved_artifacts"], [])
            self.assertTrue(t_mut["artifact_changed_during_checks"])
        finally:
            store.close()

    def test_branch_workflow_rebases_check_cwd_keeps_workspace_and_gates_direct_review(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        try:
            self.assertEqual(platform.scheduler._rebase_check_cwd("subagent-1", "package"), "subagent-1/package")
            self.assertEqual(platform.scheduler._rebase_check_cwd("subagent-1", "./apps/web"), "subagent-1/apps/web")
            self.assertEqual(platform.scheduler._rebase_check_cwd("subagent-1", "."), "subagent-1")
            self.assertEqual(platform.scheduler._rebase_check_cwd("subagent-1", "subagent-1/pkg"), "subagent-1/pkg")
            with self.assertRaises(BridgeError):
                platform.scheduler._rebase_check_cwd("subagent-1", "../escape")

            # Verify ADMS honors explicit job["workspace"] even in non-topological order.
            m = _load_adms_multi()
            proj = tmp / "ws_order"
            m.init(proj, "main")
            jobs_file = proj / "jobs.json"
            # Task 1 depends on Task 2; Task 2 runs first but requests subagent-2, Task 1 requests subagent-1.
            jobs_file.write_text(json.dumps([
                {
                    "id": "t1",
                    "workspace": "subagent-1",
                    "task": "first in list, second to run",
                    "provider": "deepseek-official",
                    "model": "deepseek-flash",
                    "adapter": "mock",
                    "outputs": ["subagent-1/a.txt"],
                    "acceptance": ["a"],
                    "depends_on": [1],
                    "risk": "low",
                    "review_mode": "checks_only",
                    "checks": [{"argv": [sys.executable, "-c", "import pathlib,sys; sys.exit(0 if pathlib.Path('a.txt').read_text()=='a' else 1)"], "cwd": "subagent-1"}],
                },
                {
                    "id": "t2",
                    "workspace": "subagent-2",
                    "task": "second in list, first to run",
                    "provider": "deepseek-official",
                    "model": "deepseek-flash",
                    "adapter": "mock",
                    "outputs": ["subagent-2/b.txt"],
                    "acceptance": ["b"],
                    "risk": "low",
                    "review_mode": "checks_only",
                    "checks": [{"argv": [sys.executable, "-c", "import pathlib,sys; sys.exit(0 if pathlib.Path('b.txt').read_text()=='b' else 1)"], "cwd": "subagent-2"}],
                },
            ]), encoding="utf-8")
            (proj / "subagent-1").mkdir(exist_ok=True)
            (proj / "subagent-2").mkdir(exist_ok=True)
            (proj / "subagent-1" / "a.txt").write_text("a", encoding="utf-8")
            (proj / "subagent-2" / "b.txt").write_text("b", encoding="utf-8")
            summary_path = proj / "summary.json"
            m.run(proj, jobs_file, summary_path=summary_path)
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            ws_by_id = {t["task_id"]: pathlib.Path(t["workspace"]).name for t in summary["tasks"]}
            self.assertEqual(ws_by_id["t1"], "subagent-1")
            self.assertEqual(ws_by_id["t2"], "subagent-2")
        finally:
            platform.store.close()


class TestV9ModelEffortAndCatalog(unittest.TestCase):
    def setUp(self):
        clear_catalog_cache()

    def tearDown(self):
        clear_catalog_cache()

    def test_agy_init_high_result_neon_low_caught_by_parser_catalog_and_task_review(self):
        ndjson = "\n".join([
            json.dumps({"event": "init", "conversation_id": "c-9", "init": {"model": "gemini-4-neon-high", "effort": "high"}}),
            json.dumps({"event": "result", "result": {"conversation_id": "c-9", "status": "SUCCESS", "model": "gemini-4-neon-low", "response": '{"verdict":"pass","reason":"ok","issues":[],"guidance":"","plan_notes":[]}'}}),
        ])
        parsed = parse_antigravity_events(ndjson)
        self.assertEqual(parsed.effective_model, "gemini-4-neon-low")
        self.assertEqual(parsed.effective_effort, "low")

        req_route = {"adapter": "antigravity", "model": "gemini-4-neon-high", "reasoning": "high"}
        mm1 = check_effective_model(req_route, parsed.effective_model, parsed.effective_effort)
        self.assertIsNotNone(mm1)
        self.assertEqual(mm1["actual_effort"], "low")
        # Even if a caller passes stale effort="high" alongside slug "gemini-4-neon-low", MUST detect conflict!
        mm2 = check_effective_model(req_route, "gemini-4-neon-low", "high")
        self.assertIsNotNone(mm2)

    def test_adms_passes_codex_xhigh_and_hydrogen_xhigh_efforts(self):
        m = _load_adms_multi()
        self.assertEqual(
            m.validate_route("codex-local", "gpt-6.2-sol", "subagent", adapter="codex", requested_effort="xhigh"),
            "xhigh",
        )
        self.assertEqual(
            m.validate_route("antigravity", "gemini-4-hydrogen-high", "subagent", adapter="antigravity", requested_effort="xhigh"),
            "xhigh",
        )
        tmp = temp_dir()
        root = tmp / "eff_adms"
        root.mkdir()
        cap_codex = tmp / "cap_codex.json"
        codex_stub = _make_stub(
            tmp / "stubs",
            "codex_eff",
            f"""
            import json, pathlib, sys
            sys.stdin.read()
            pathlib.Path({str(cap_codex)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
            print(json.dumps({{"type": "thread.started", "thread_id": "t-x"}}), flush=True)
            print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "OK"}}}}), flush=True)
            """,
        )
        cap_agy = tmp / "cap_agy.json"
        agy_stub = _make_stub(
            tmp / "stubs",
            "agy_eff",
            f"""
            import json, pathlib, sys
            sys.stdin.read()
            pathlib.Path({str(cap_agy)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
            print(json.dumps({{"event": "result", "result": {{"conversation_id": "c-x", "status": "SUCCESS", "response": "OK"}}}}), flush=True)
            """,
        )
        with patch.dict(os.environ, {"ADMS_CODEX_BIN": str(codex_stub), "ADMS_AGY_BIN": str(agy_stub)}):
            r_codex = m.run_one(
                root,
                {"task": "t", "provider": "codex-local", "model": "gpt-6.2-sol", "adapter": "codex", "reasoning_effort": "xhigh"},
                "subagent-1",
            )
            r_agy = m.run_one(
                root,
                {"task": "t", "provider": "antigravity", "model": "gemini-4-hydrogen-high", "adapter": "antigravity", "reasoning_effort": "xhigh"},
                "subagent-2",
            )
        self.assertEqual(r_codex["reasoning_effort"], "xhigh")
        self.assertIn('model_reasoning_effort="xhigh"', json.loads(cap_codex.read_text(encoding="utf-8")))
        self.assertEqual(r_agy["reasoning_effort"], "xhigh")
        self.assertIn("gemini-4-hydrogen-xhigh", json.loads(cap_agy.read_text(encoding="utf-8")))

    def test_repair_turn_updates_telemetry_session_event_log_and_round1_isolation(self):
        tmp = temp_dir()
        cfg_path = write_config(tmp)
        platform = Platform(cfg_path)
        try:
            view = platform.scheduler.create_run(
                task_body="Repair telemetry test",
                profile="mock",
                task_title="rep-tel",
                limits={"execution_policy": "adaptive", "hubs": ["A", "B"]},
            )
            run_id = view["run"]["run_id"]
            # Insert a peer proposal from B so we can verify round-1 semantic repair prompt hides it from A.
            with platform.store.tx() as conn:
                platform.store.upsert_proposal(
                    conn,
                    run_id=run_id,
                    proposal_id="p_001",
                    version=1,
                    hub_id="B",
                    title="Secret Peer B Draft",
                    approach="secret",
                    assumptions=["a"],
                    verification="v",
                    evidence_ids=[],
                    cites=[],
                    sha256="sha-peer-b",
                )
            run = platform.store.run(run_id)
            sem_prompt = platform.scheduler._semantic_repair_prompt(
                run, "bad fields", "{}", "explore", hub_id="A", cards=[]
            )
            self.assertNotIn("Secret Peer B Draft", sem_prompt)
            self.assertNotIn("p_001", sem_prompt)

            # Set hub A route to antigravity-neon high, simulate primary invalid output + repair downgrade.
            neon_route = load_config(ROOT / "config.example.json")["routes"]["antigravity-neon"]
            with platform.store.tx() as conn:
                conn.execute(
                    "UPDATE hubs SET route_json=? WHERE run_id=? AND hub_id=?",
                    (json.dumps(neon_route), run_id, "A"),
                )

            calls: list[TurnRequest] = []
            valid_json = json.dumps({
                "actions": [{
                    "kind": "propose",
                    "title": "A Draft",
                    "approach": "solid",
                    "assumptions": ["x"],
                    "risks": ["y"],
                    "verification_plan": ["z"],
                    "execution_tasks": [],
                }]
            }, ensure_ascii=False)

            class TwoShotAdapter:
                def run(self, req: TurnRequest, on_progress=None) -> TurnResult:
                    calls.append(req)
                    if req.event_log:
                        from multi_hub.adapters import prepare_attempt_event_log

                        p = prepare_attempt_event_log(req.event_log, 1)
                        p.write_text(json.dumps({"attempt": len(calls), "purpose": req.purpose}) + "\n", encoding="utf-8")
                    if len(calls) == 1:
                        return TurnResult(
                            ok=True,
                            final_text="NOT VALID JSON",
                            session_id="sess-primary",
                            effective_model="gemini-4-neon-high",
                            effective_effort="high",
                        )
                    return TurnResult(
                        ok=True,
                        final_text=valid_json,
                        session_id="sess-repair",
                        session_replaced=True,
                        effective_model="gemini-4-neon-low",
                        effective_effort="low",
                    )

            with platform.store.tx() as conn:
                hub_a_init = platform.store.hub(run_id, "A")
                turn_id = platform.store.create_turn(
                    conn,
                    run_id=run_id,
                    hub_id="A",
                    purpose="explore",
                    route=hub_a_init["route"],
                    input_message_ids=[],
                    input_chars=6,
                    prompt_sha256="sha-rep",
                )
            with patch.object(platform.scheduler, "_adapter", return_value=TwoShotAdapter()):
                platform.scheduler._run_turn(
                    platform.store.run(run_id),
                    platform.store.hub(run_id, "A"),
                    turn_id,
                    "explore",
                    "prompt",
                    [],
                    1,
                )

            self.assertEqual(len(calls), 2)
            self.assertIsNotNone(calls[1].event_log, "repair turn must pass event_log in adaptive mode")
            turns = platform.store.turns(run_id)
            self.assertEqual(turns[-1]["session_id"], "sess-repair")
            hub_a = platform.store.hub(run_id, "A")
            self.assertEqual(hub_a["session_id"], "sess-repair")
            self.assertEqual(hub_a["detail"]["effective_model"], "gemini-4-neon-low")
            self.assertEqual(hub_a["detail"]["effective_effort"], "low")
            self.assertIsNotNone(hub_a["detail"].get("model_mismatch"))
            ev_types = [e["type"] for e in platform.store.events(run_id)]
            self.assertIn("hub_session", ev_types)
            self.assertIn("model_mismatch_warning", ev_types)
            # Primary log was archived when repair wrote fresh log.
            archived = calls[1].event_log.with_name(f"{calls[1].event_log.stem}.attempt-1{calls[1].event_log.suffix}")
            self.assertTrue(archived.is_file())
        finally:
            platform.store.close()

    def test_api_meta_survives_sol_without_xhigh_and_calibrates_neon_live(self):
        tmp = temp_dir()
        codex_home = tmp / "codex_home"
        codex_home.mkdir()
        # Sol ONLY offers low/high (NO xhigh -> default takeover codex-sol-xhigh fails validation!)
        (codex_home / "models_cache.json").write_text(json.dumps({
            "models": [
                {
                    "slug": "gpt-6.2-sol",
                    "display_name": "GPT 6.2 Sol",
                    "visibility": "list",
                    "default_reasoning_level": "high",
                    "supported_reasoning_levels": [{"effort": "low"}, {"effort": "high"}],
                }
            ]
        }), encoding="utf-8")
        # Neon ONLY offers low/medium (NO high!)
        agy_stub = _make_stub(
            tmp / "stubs",
            "agy_limited",
            """
            import sys
            if "models" in sys.argv[1:]:
                print("gemini-4-neon-low\\tGemini 4 Neon (Low)")
                print("gemini-4-neon-medium\\tGemini 4 Neon (Medium)")
                sys.exit(0)
            sys.exit(1)
            """,
        )
        cfg_file = write_config(tmp)
        raw_cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
        raw_cfg["review"] = {"enabled": True, "pipeline": {"enabled": True}}
        raw_cfg["codex"] = {"home": str(codex_home)}
        raw_cfg["antigravity"] = {"bin": str(agy_stub), "probe_models": True}
        cfg_file.write_text(json.dumps(raw_cfg), encoding="utf-8")

        platform = Platform(cfg_file)
        try:
            api = Api(platform.scheduler, platform.store, {"data_dir": str(tmp)})
            status, body = api.meta({"refresh": "1"})
            self.assertEqual(status, 200)
            self.assertIn("official", body["profiles"])
            self.assertIsNotNone(body["task_review"])
            self.assertIsNone(body["task_review"]["default"])
            self.assertTrue(body["task_review"].get("error"))
            # Neon calibrated choices MUST be ["low", "medium"] (NO hardcoded High!)
            self.assertEqual(body["reasoning_choices"]["antigravity-neon"], ["low", "medium"])
            self.assertTrue(body["reasoning_calibrated"]["antigravity-neon"])
        finally:
            platform.store.close()


class TestV9UsageServerAndStore(unittest.TestCase):
    def test_usage_deduplicates_cumulative_codex_and_includes_previous_dispatches(self):
        tmp = temp_dir()
        proj = tmp / "proj"
        # Two ordered Codex attempts in the same session_id across prev_disp + cur_disp:
        # attempt 1 reports cumulative 100/20, attempt 2 reports cumulative 250/60 -> total MUST be 250/60, NOT 350/80!
        e1 = proj / "subagent-1" / "runs" / "20261206-100000-aaaaaaaa"
        e2 = proj / "subagent-1" / "runs" / "20261206-100100-bbbbbbbb"
        e1.mkdir(parents=True)
        e2.mkdir(parents=True)
        for d, inp, out in ((e1, 100, 20), (e2, 250, 60)):
            (d / "adapter.json").write_text(json.dumps({"adapter": "codex"}), encoding="utf-8")
            (d / "result.json").write_text(
                json.dumps({"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "session_id": "thr-1"}),
                encoding="utf-8",
            )
            (d / "events.jsonl").write_text(
                json.dumps({"type": "turn.completed", "usage": {"input_tokens": inp, "output_tokens": out}}) + "\n",
                encoding="utf-8",
            )
        w1 = proj / "main" / "dispatches" / "disp-prev" / "workers"
        w2 = proj / "main" / "dispatches" / "disp-cur" / "workers"
        w1.mkdir(parents=True)
        w2.mkdir(parents=True)
        (w1 / "a.json").write_text(json.dumps({"execution": str(e1)}), encoding="utf-8")
        (w2 / "b.json").write_text(json.dumps({"execution": str(e2)}), encoding="utf-8")

        rec = {
            "project_dir": str(proj),
            "dispatch_id": "disp-cur",
            "request": {"previous_dispatch_ids": ["disp-prev"]},
        }
        items = list(dispatch_usage_detailed(rec))
        self.assertEqual(len(items), 2)
        self.assertEqual(sum(u["input_tokens"] for _r, u, _m in items), 250)
        self.assertEqual(sum(u["output_tokens"] for _r, u, _m in items), 60)

        # Pricing fallback strips -xhigh suffix from route_name and base_model.
        pricing = {"codex-sol": {"currency": "USD", "input_per_1m": 1.0, "output_per_1m": 2.0}}
        self.assertIsNotNone(_lookup_pricing(pricing, {"route_name": "codex-sol-xhigh", "provider": "codex-local", "model": "gpt-6.2-sol"}))

    def test_recent_timeline_events_survives_progress_flood_and_build_job_preserves_dotfiles(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        try:
            view = platform.scheduler.create_run(
                task_body="Timeline flood test",
                profile="mock",
                task_title="flood",
            )
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                platform.store.emit(conn, run_id, "model_mismatch_warning", hub_id="A", data={"reason": "test"})
                for i in range(250):
                    platform.store.emit(conn, run_id, "hub_turn_progress", hub_id="A", data={"step": i})
            rv = platform.scheduler.run_view(run_id)
            types = [e["type"] for e in rv["recent_events"]]
            self.assertIn("model_mismatch_warning", types)
            self.assertIn("run_created", types)
        finally:
            platform.store.close()

        job = build_job(
            request_key="req-dot",
            action={
                "question": "q",
                "purpose": "p",
                "expected_outputs": [".gitignore", "./.env.example", "subagent-report.md"],
                "acceptance": ["ok"],
                "checks": [{"argv": ["python", "-V"], "cwd": "./pkg"}],
            },
            route={"adapter": "dsh", "provider": "deepseek-official", "model": "deepseek-flash", "reasoning": "high"},
            input_names=[],
            evidence_lines=[],
            workspace="subagent-3",
        )
        self.assertEqual(
            job["outputs"],
            ["subagent-3/.gitignore", "subagent-3/.env.example", "subagent-3/subagent-report.md"],
        )
        self.assertEqual(job["checks"][0]["cwd"], "subagent-3/pkg")

    def test_sse_stream_closes_cleanly_on_stream_end_and_api_bounds(self):
        tmp = temp_dir()
        cfg = write_config(tmp)
        platform = Platform(cfg)
        stop_event = threading.Event()
        state = {"operator_token": "tok-v9", "operator": "owner", "data_dir": str(tmp), "stop_event": stop_event}
        httpd = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
        t = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        t.start()
        try:
            view = platform.scheduler.create_run(task_body="SSE close test", profile="mock", task_title="sse")
            run_id = view["run"]["run_id"]
            with platform.store.tx() as conn:
                platform.store.set_phase(conn, run_id, protocol.PHASE_COMPLETED, reason="done")

            # Client.stream() MUST finish promptly on terminal run instead of hanging on keep-alive!
            received: list[str] = []
            client = Client(state["url"], operator_token="tok-v9")
            done = threading.Event()

            def _watch():
                client.stream(run_id, 0, lambda et, _eid, _p: received.append(et))
                done.set()

            wt = threading.Thread(target=_watch, daemon=True)
            wt.start()
            self.assertTrue(done.wait(timeout=5.0), f"SSE stream hung after stream_end; got {received}")
            self.assertIn("stream_end", received)

            # API validation bounds: bare string constraints rejected (400), cross-run confirm rejected (404).
            st_msg, _ = client._request("POST", f"/api/runs/{run_id}/messages", {"text": "hi", "constraints": "not-a-list"})
            self.assertEqual(st_msg, 400)
            st_cfm, _ = client._request("POST", f"/api/runs/{run_id}/dispatches/other-run-key/confirm", {"launched": True})
            self.assertEqual(st_cfm, 404)
        finally:
            stop_event.set()
            httpd.shutdown()
            httpd.server_close()
            platform.store.close()

    def test_store_tx_resets_depth_on_error(self):
        tmp = temp_dir()
        store = Store(tmp / "tx.sqlite3")
        try:
            with self.assertRaises(RuntimeError):
                with store.tx():
                    raise RuntimeError("boom")
            self.assertEqual(getattr(store._local, "depth", 0), 0)
            # Subsequent transaction must work normally.
            with store.tx() as conn:
                self.assertEqual(conn.execute("SELECT 1").fetchone()[0], 1)
        finally:
            store.close()

    def test_app_js_v9_dashboard_controls_and_usage_in_node(self):
        app_js = (ROOT / "multi_hub" / "static" / "app.js").read_text(encoding="utf-8")
        # Trim the trailing boot(); call so we can test helper functions directly in Node VM.
        body = app_js.rsplit("boot();", 1)[0]
        script = textwrap.dedent(
            """
            const vm = require("vm");
            class FakeNode {}
            function makeEl(tag, attrs = {}, children = []) {
              const clsSet = new Set((attrs.class || "").split(/\\s+/).filter(Boolean));
              const node = Object.assign(new FakeNode(), {
                tag,
                attrs: { ...attrs },
                textContent: "",
                value: attrs.value || "",
                disabled: false,
                dataset: {},
                children: [],
                options: [],
                classList: {
                  set: clsSet,
                  toggle(cls, force) { force ? clsSet.add(cls) : clsSet.delete(cls); },
                  add(cls) { clsSet.add(cls); },
                  remove(cls) { clsSet.delete(cls); },
                  contains(cls) { return clsSet.has(cls); },
                },
                append(...items) {
                  for (const item of items.flat()) {
                    if (item == null) continue;
                    if (typeof item === "string") { this.textContent += item; continue; }
                    if (item._isText) { this.textContent += item.textContent; continue; }
                    this.children.push(item);
                    if (item.tag === "option") this.options.push(item);
                  }
                },
                replaceChildren(...items) {
                  this.children = [];
                  this.options = [];
                  this.textContent = "";
                  this.append(...items);
                },
                querySelector(sel) {
                  if (sel.startsWith(".")) {
                    const cls = sel.slice(1);
                    return this.children.find((c) => c.classList && c.classList.contains(cls)) || null;
                  }
                  return null;
                },
                addEventListener() {},
                setAttribute(k, v) { this.attrs[k] = v; },
              });
              Object.defineProperty(node, "className", {
                get() { return [...clsSet].join(" "); },
                set(v) { clsSet.clear(); for (const c of String(v || "").split(/\\s+/).filter(Boolean)) clsSet.add(c); },
              });
              if (typeof children === "string") node.textContent = children;
              else if (Array.isArray(children)) node.append(...children);
              return node;
            }
            const nodes = {
              "f-review-controls": makeEl("div", { class: "hidden" }),
              "f-review-route": makeEl("select"),
              "f-review-effort": makeEl("select"),
              "f-profile": makeEl("select", { value: "official" }),
              "f-sub-route": makeEl("select", { value: "" }),
              "usage-body": makeEl("div"),
            };
            const document = {
              getElementById: (id) => nodes[id] || null,
              createElement: (tag) => makeEl(tag),
              createTextNode: (t) => Object.assign(new FakeNode(), { _isText: true, textContent: String(t) }),
              querySelector: () => null,
              querySelectorAll: () => [],
            };
            const ctx = {
              Node: FakeNode,
              document,
              window: { confirm: () => true, alert: () => {}, addEventListener: () => {} },
              location: { hash: "" },
              console,
              setTimeout, clearTimeout, setInterval, clearInterval,
              encodeURIComponent, JSON, Object, Array, Set, Map, Number, String, Boolean, Math, Date,
            };
            vm.createContext(ctx);
            vm.runInContext(process.env.APP_JS_BODY + `
              // 1) shouldHideEvent hides progress heartbeats when quiet=true
              state.quiet = true;
              if (!shouldHideEvent("hub_turn_progress") || !shouldHideEvent("dispatch_progress")) {
                throw new Error("shouldHideEvent must hide progress events in quiet mode");
              }

              // 2) renderReviewControls + renderReviewEffort survive task_review.default === null and limited Neon efforts
              taskMeta = {
                profiles: ["official", "mock"],
                sub_defaults: { official: "official-flash", mock: "mock" },
                routes: {
                  "official-flash": { adapter: "dsh", model: "deepseek-flash", reasoning: "high" },
                  "mock": { adapter: "mock", model: "mock" },
                  "antigravity-neon": { adapter: "antigravity", model: "gemini-4-neon-high", reasoning: "high" },
                  "codex-astra": { adapter: "codex", model: "gpt-6.2-astra", reasoning: "high" },
                },
                preflight: { routes: {} },
                reasoning_choices: { "antigravity-neon": ["low", "medium"], "codex-astra": ["high", "ultra"] },
                task_review: { default: null, choices: ["antigravity-neon", "codex-astra"], error: "Sol lacks xhigh" },
              };
              renderReviewControls(false);
              if (document.getElementById("f-review-controls").classList.contains("hidden")) {
                throw new Error("review controls should be visible for official profile");
              }
              if (document.getElementById("f-review-route").value !== "antigravity-neon") {
                throw new Error("expected fallback route antigravity-neon, got " + document.getElementById("f-review-route").value);
              }
              if (document.getElementById("f-review-effort").value !== "low") {
                throw new Error("expected fallback effort 'low' when 'high' unavailable, got " + document.getElementById("f-review-effort").value);
              }
              const warn = document.getElementById("f-review-controls").querySelector(".review-policy-warn");
              if (!warn || !warn.textContent.includes("Sol lacks xhigh")) {
                throw new Error("expected review policy error warning banner");
              }

              // 3) renderUsage displays 未上报 when sub/checker tokens are null
              renderUsage({
                usage_by_role: {
                  hub: { turns: 1, input_tokens: 100, output_tokens: 20, cache_read_tokens: 0, cache_write_tokens: 0, thinking_tokens: 0, cost: { status: "unpriced" } },
                  sub: { source: "not_reported_by_bridge", tool_calls: 2, tokens: null, cost: { status: "unpriced" } },
                  checker: { source: "not_reported_by_bridge", checker_calls: 1, tokens: null, cost: { status: "unpriced" } },
                },
                usage: {
                  totals: { turns: 1, input_tokens: 100, output_tokens: 20, cache_read_tokens: 0, unknown_usage_turns: 0 },
                  per_hub: {},
                  delivery: { full_chars: 0, delivered_chars: 0, rows: 0 },
                },
              });
              function collectText(n) {
                return (n.textContent || "") + (n.children || []).map(collectText).join("|");
              }
              const usageText = collectText(document.getElementById("usage-body"));
              if (!usageText.includes("未上报")) {
                throw new Error("expected 未上报 in usage table for null tokens, got: " + usageText);
              }
              console.log("APP_JS_V9_OK");
            `, ctx);
            """
        )
        proc = subprocess.run(
            ["node", "-e", script],
            env={**os.environ, "APP_JS_BODY": body},
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
        self.assertIn("APP_JS_V9_OK", proc.stdout)


if __name__ == "__main__":
    unittest.main()
