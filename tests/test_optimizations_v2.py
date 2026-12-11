"""Comprehensive unit & integration tests for multi-hub v2 optimizations and Antigravity adaptation."""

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
from unittest.mock import patch

from harness import Platform, write_config
from multi_hub import mcp_server, proc, protocol
from multi_hub.adapter_registry import preflight_all, sub_uses_adms, supported_adapters
from multi_hub.adapters import MockAdapter, TurnRequest, TurnResult
from multi_hub.antigravity_adapter import AntigravityAdapter, parse_antigravity_events, preflight_antigravity
from multi_hub.config import DEFAULT_CONFIG, load_config
from multi_hub.server import serve
from multi_hub.store import Store

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]


def _get_turn(store: Store, run_id: str, turn_id: str) -> dict:
    for item in store.turns(run_id):
        if item["turn_id"] == turn_id:
            return item
    raise KeyError(turn_id)


def _write_fake_agy_cmd(folder: pathlib.Path, mode: str = "proposal") -> pathlib.Path:
    """Create a tiny Windows .cmd / Python wrapper simulating `agy --headless --json`."""
    py_script = folder / f"fake_agy_{mode}.py"
    if mode == "proposal":
        py_script.write_text(
            "import json, sys\n"
            "_ = sys.stdin.read()\n"
            "answer = json.dumps({'actions': [{'kind': 'proposal', 'title': 'AGY Proposal', "
            "'approach': 'Solve cleanly with Antigravity', 'assumptions': ['local'], "
            "'verification': 'unit check'}]}, ensure_ascii=False)\n"
            "for ev in [\n"
            "    {'type': 'session', 'session_id': 'agy-sess-001'},\n"
            "    {'type': 'thought', 'text': 'Analyzing prompt'},\n"
            "    {'type': 'tool_call', 'tool': 'read_file'},\n"
            "    {'type': 'tool_result', 'tool': 'read_file', 'status': 'completed'},\n"
            "    {'type': 'text', 'text': answer},\n"
            "    {'type': 'usage', 'usage': {'input_tokens': 120, 'output_tokens': 45, 'cache_read_tokens': 20}},\n"
            "    {'type': 'final', 'text': answer, 'session_id': 'agy-sess-001'},\n"
            "]:\n"
            "    print(json.dumps(ev, ensure_ascii=False), flush=True)\n",
            encoding="utf-8",
        )
    elif mode == "direct_worker":
        py_script.write_text(
            "import json, pathlib, sys\n"
            "_ = sys.stdin.read()\n"
            "ws = pathlib.Path.cwd()\n"
            "src = ws / 'inputs' / 'source' / 'seed.txt'\n"
            "seed = src.read_text(encoding='utf-8').strip() if src.is_file() else 'missing'\n"
            "out = ws / 'out' / 'direct.txt'\n"
            "out.parent.mkdir(parents=True, exist_ok=True)\n"
            "out.write_text(f'direct-built:{seed}\\n', encoding='utf-8')\n"
            "for ev in [\n"
            "    {'type': 'session', 'session_id': 'agy-worker-01'},\n"
            "    {'type': 'usage', 'usage': {'input_tokens': 80, 'output_tokens': 30}},\n"
            "    {'type': 'final', 'text': 'created out/direct.txt', 'session_id': 'agy-worker-01'},\n"
            "]:\n"
            "    print(json.dumps(ev, ensure_ascii=False), flush=True)\n",
            encoding="utf-8",
        )
    else:
        raise ValueError(mode)
    wrapper = folder / f"fake_agy_{mode}.cmd"
    wrapper.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_script}" %*\r\n', encoding="utf-8")
    return wrapper


class Win32ProbeAndWakeupTests(unittest.TestCase):
    def test_pid_alive_native_probe(self):
        self.assertTrue(proc.pid_alive(os.getpid()))
        self.assertFalse(proc.pid_alive(None))
        self.assertFalse(proc.pid_alive(0))
        self.assertFalse(proc.pid_alive(-5))
        self.assertFalse(proc.pid_alive(True))
        self.assertFalse(proc.pid_alive("1234"))
        # Spawn and terminate a short-lived process to verify dead PID detection.
        child = subprocess.Popen([sys.executable, "-c", "pass"])
        child.wait(timeout=10)
        self.assertFalse(proc.pid_alive(child.pid))

    def test_store_wait_for_change_wakes_immediately_on_commit(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-wake-", ignore_cleanup_errors=True))
        store = Store(pathlib.Path(folder) / "state.sqlite3")
        self.addCleanup(store.close)
        seq0 = store.change_seq()

        def writer():
            time.sleep(0.05)
            with store.tx() as conn:
                store.next_seq(conn, "wake-test")

        t = threading.Thread(target=writer, daemon=True)
        t.start()
        t0 = time.monotonic()
        seq1 = store.wait_for_change(seq0, timeout=2.0)
        elapsed = time.monotonic() - t0
        t.join(timeout=2.0)
        self.assertGreater(seq1, seq0)
        self.assertLess(elapsed, 0.8)


class AdapterRegistryAndConfigTests(unittest.TestCase):
    def test_registry_lists_all_five_adapters_and_adms_boundary(self):
        adapters = set(supported_adapters())
        self.assertEqual(adapters, {"mock", "dsh", "codex", "claude", "antigravity"})
        self.assertTrue(sub_uses_adms("dsh"))
        self.assertTrue(sub_uses_adms("mock"))
        self.assertFalse(sub_uses_adms("codex"))
        self.assertFalse(sub_uses_adms("claude"))
        self.assertFalse(sub_uses_adms("antigravity"))

    def test_example_explicitly_aligns_all_routes(self):
        default_route_names = set(DEFAULT_CONFIG["routes"].keys())
        filename = "config.example.json"
        raw = json.loads((REPO_ROOT / filename).read_text(encoding="utf-8"))
        file_routes = set((raw.get("routes") or {}).keys())
        self.assertTrue(
            default_route_names.issubset(file_routes),
            f"{filename} missing explicit default routes: {default_route_names - file_routes}",
        )
        for pname, pdef in (raw.get("profiles") or {}).items():
            for role in ("hub", "sub", "checker"):
                self.assertIn(pdef[role], file_routes, f"{filename} profile {pname}.{role} missing route")
            for seat, rname in (pdef.get("seats") or {}).items():
                self.assertIn(rname, file_routes, f"{filename} profile {pname}.seats.{seat} missing route")
        loaded = load_config(REPO_ROOT / filename)
        pf = preflight_all(loaded)
        self.assertEqual(set(pf["adapters"].keys()), {"mock", "dsh", "codex", "claude", "antigravity"})
        self.assertTrue(pf["adapters"]["mock"]["available"])
        self.assertIn("antigravity-local", pf["routes"])


class AntigravityAdapterTests(unittest.TestCase):
    def test_parse_antigravity_events_extracts_session_usage_tools_and_errors(self):
        sample = "\n".join(
            json.dumps(item)
            for item in [
                {"type": "session", "session_id": "s-42"},
                {"type": "tool_call", "tool": "grep"},
                {"type": "tool_result", "tool": "grep", "status": "completed"},
                {"type": "text", "text": "hello "},
                {"type": "text", "text": "world"},
                {"type": "usage", "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3}},
                {"type": "final", "text": '{"actions":[]}'},
            ]
        )
        res = parse_antigravity_events(sample)
        self.assertTrue(res.ok)
        self.assertEqual(res.session_id, "s-42")
        self.assertEqual(res.final_text, '{"actions":[]}')
        self.assertEqual(res.usage["input_tokens"], 10)
        self.assertEqual(res.usage["output_tokens"], 5)
        self.assertEqual(res.usage["cache_read_tokens"], 3)
        self.assertEqual(res.tool_results, [{"tool": "grep", "status": "completed"}])

        err_res = parse_antigravity_events(json.dumps({"type": "error", "message": "boom"}))
        self.assertFalse(err_res.ok)
        self.assertIn("boom", err_res.error or "")

        # Official agy stream-json: per-step usage must be summed instead of double-counting
        # the session-cumulative `result.usage`.
        agy_stream = "\n".join(
            json.dumps(item)
            for item in [
                {"event": "init", "conversation_id": "conv-99", "init": {"model": "gemini-4-hydrogen-high"}},
                {
                    "event": "step_update",
                    "step_update": {
                        "conversation_id": "conv-99",
                        "step_index": 16,
                        "state": "DONE",
                        "step_type": "agent_response",
                        "usage": {"input_tokens": 1000, "output_tokens": 200, "cache_read_tokens": 5000, "thinking_tokens": 150},
                    },
                },
                {
                    "event": "step_update",
                    "step_update": {
                        "conversation_id": "conv-99",
                        "step_index": 18,
                        "state": "DONE",
                        "step_type": "agent_response",
                        "usage": {"input_tokens": 500, "output_tokens": 100, "cache_read_tokens": 6000, "thinking_tokens": 50},
                    },
                },
                {
                    "event": "result",
                    "result": {
                        "conversation_id": "conv-99",
                        "status": "SUCCESS",
                        "response": '{"actions":[]}',
                        "usage": {"input_tokens": 99999, "output_tokens": 88888, "cache_read_tokens": 777777},
                    },
                },
            ]
        )
        agy_res = parse_antigravity_events(agy_stream)
        self.assertTrue(agy_res.ok)
        self.assertEqual(agy_res.session_id, "conv-99")
        self.assertEqual(agy_res.usage["input_tokens"], 1500)
        self.assertEqual(agy_res.usage["output_tokens"], 300)
        self.assertEqual(agy_res.usage["cache_read_tokens"], 11000)
        self.assertEqual(agy_res.usage["thinking_tokens"], 200)

    def test_antigravity_workspace_permission_mode_is_constrained(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-agy-perm-", ignore_cleanup_errors=True))
        fake_bin = pathlib.Path(folder) / "agy.exe"
        fake_bin.write_text("", encoding="utf-8")
        route = {"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-hydrogen-high", "backend": "cli"}
        settings = {"bin": str(fake_bin), "backend": "cli"}

        ws_adapter = AntigravityAdapter(route, settings, "workspace-write")
        _backend, ws_cmd, stream = ws_adapter._resolve_backend(None)
        self.assertTrue(stream)
        self.assertIn("--mode", ws_cmd)
        self.assertEqual(ws_cmd[ws_cmd.index("--mode") + 1], "accept-edits")
        self.assertNotIn("--dangerously-skip-permissions", ws_cmd)
        self.assertIn("--settings", ws_cmd)
        ws_policy = json.loads(ws_cmd[ws_cmd.index("--settings") + 1])
        self.assertFalse(ws_policy["allowNonWorkspaceAccess"])
        self.assertEqual(ws_policy["toolPermission"], "request-review")
        self.assertTrue(any("python" in r for r in ws_policy["permissions"]["allow"]))
        self.assertIn("read_url(*)", ws_policy["permissions"]["deny"])

        ro_adapter = AntigravityAdapter(route, settings, "read-only")
        _, ro_cmd, _ = ro_adapter._resolve_backend(None)
        self.assertEqual(ro_cmd[ro_cmd.index("--mode") + 1], "plan")
        self.assertNotIn("--dangerously-skip-permissions", ro_cmd)

        full_adapter = AntigravityAdapter(route, settings, "danger-full-access")
        _, full_cmd, _ = full_adapter._resolve_backend(None)
        self.assertIn("--dangerously-skip-permissions", full_cmd)

    @unittest.skipUnless(sys.platform == "win32", "Windows .cmd fake CLI harness")
    def test_antigravity_adapter_runs_cli_subprocess_and_recovers_receipt(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-agy-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        fake_cmd = _write_fake_agy_cmd(root, mode="proposal")
        cfg = load_config(write_config(root))
        cfg["antigravity"] = {
            "bin": str(fake_cmd),
            "backend": "cli",
            "cli_args": ["--headless", "--json"],
            "extra_env": {},
        }
        pf = preflight_antigravity(cfg)
        self.assertTrue(pf["available"])
        self.assertEqual(pf["backend"], "cli")

        progress_updates: list[dict] = []
        log_path = root / "turn.events.jsonl"
        workdir = root / "ws"
        workdir.mkdir()
        adapter = AntigravityAdapter(
            {"adapter": "antigravity", "provider": "antigravity", "model": "default", "backend": "cli"},
            cfg["antigravity"],
            "workspace-write",
        )
        result = adapter.run(
            TurnRequest(
                run_id="run_test",
                hub_id="A",
                purpose="explore",
                prompt="Draft a proposal",
                session_id=None,
                workdir=str(workdir),
                timeout_seconds=30,
                route={"adapter": "antigravity", "provider": "antigravity", "model": "default", "backend": "cli"},
                event_log=log_path,
            ),
            on_progress=progress_updates.append,
        )
        self.assertTrue(result.ok, result.error)
        self.assertEqual(result.session_id, "agy-sess-001")
        self.assertEqual(result.usage["input_tokens"], 120)
        self.assertEqual(result.usage["output_tokens"], 45)
        self.assertTrue(log_path.is_file())
        self.assertTrue(any(u.get("tool_calls", 0) >= 1 for u in progress_updates))

        # Verify recovery replays the saved antigravity JSONL receipt cleanly.
        rec_dir = root / "rec"
        rec_dir.mkdir(parents=True, exist_ok=True)
        platform = Platform(write_config(rec_dir))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="AGY recovery test", profile="mock", limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, "exploring")
            turn_id = store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="explore",
                route={"adapter": "antigravity"},
                input_message_ids=[],
                input_chars=10,
                prompt_sha256="fixture",
            )
            store.update_hub(conn, run_id, "A", status="running")
        scheduler._turn_event_log(run_id, turn_id).write_text(log_path.read_text(encoding="utf-8"), encoding="utf-8")
        replayed = scheduler._commit_recovered_turn(store.run(run_id), _get_turn(store, run_id, turn_id))
        self.assertTrue(replayed)
        self.assertEqual(_get_turn(store, run_id, turn_id)["state"], "committed")
        self.assertEqual(store.hub(run_id, "A")["session_id"], "agy-sess-001")
        self.assertEqual(len(store.proposals(run_id)), 1)


class BranchedReviewDirectSubAndVerifiersTests(unittest.TestCase):
    def _setup_approved_branched_run(
        self,
        root: pathlib.Path,
        *,
        config_extra: dict | None = None,
        limits_extra: dict | None = None,
        seed_input: bool = False,
        approach_text: str = "PRODUCER_SECRET_NARRATIVE_DO_NOT_LEAK",
    ) -> tuple[Platform, str, pathlib.Path]:
        project_dir = root / "project"
        project_dir.mkdir(parents=True, exist_ok=True)
        if seed_input:
            (project_dir / "seed.txt").write_text("alpha-42\n", encoding="utf-8")
        cfg_dir = root / "cfg"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        cfg_path = write_config(cfg_dir, **(config_extra or {}))
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        limits = {"workflow": "branched", "hubs": ["A", "B"], **(limits_extra or {})}
        view = scheduler.create_run(
            task_body="Deliver out/direct.txt safely",
            project_dir=str(project_dir),
            constraints=["产物必须存在且非空"],
            profile="mock",
            limits=limits,
        )
        run_id = view["run"]["run_id"]
        task_spec = {
            "title": "Produce direct artifact",
            "purpose": "Write out/direct.txt from seed.txt",
            "target_files": ["out/direct.txt"],
            "inputs": ["seed.txt"] if seed_input else [],
            "checks": [
                {
                    "argv": [
                        sys.executable,
                        "-c",
                        "import pathlib,sys; p=pathlib.Path('out/direct.txt'); sys.exit(0 if p.is_file() and p.stat().st_size>0 else 1)",
                    ],
                    "timeout_seconds": 30,
                }
            ],
            "acceptance": ["约束1：产物必须存在且非空"],
            "stage": 1,
            "depends_on": [],
            "requires_common": [],
        }
        with store.tx() as conn:
            turn_p = store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="explore",
                input_message_ids=[],
                input_chars=4,
                route={"adapter": "mock"},
                prompt_sha256="p-init",
            )
            store.set_phase(conn, run_id, protocol.PHASE_EXPLORING)
        prop_action = protocol.parse_hub_output(
            json.dumps(
                {
                    "actions": [
                        {
                            "kind": "proposal",
                            "title": "Shared Plan",
                            "approach": approach_text,
                            "assumptions": ["seed exists"],
                            "verification": "file non-empty",
                            "execution_tasks": [task_spec],
                        }
                    ]
                },
                ensure_ascii=False,
            )
        )
        scheduler._commit_turn(
            store.run(run_id),
            store.hub(run_id, "A"),
            turn_p,
            "explore",
            prop_action,
            "{}",
            {"input_tokens": 1, "output_tokens": 1},
            0,
        )
        pid = store.proposals(run_id)[0]["proposal_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
        # Open docket & cast unanimous votes for the proposal.
        scheduler._start_branch_ballot(store.run(run_id))
        docket = scheduler._branch_docket(run_id)
        self.assertIsNotNone(docket)
        for hub_id in ("A", "B"):
            with store.tx() as conn:
                t_vote = store.create_turn(
                    conn, run_id=run_id, hub_id=hub_id, purpose="vote",
                    input_message_ids=[], input_chars=4, route={"adapter": "mock"}, prompt_sha256=f"v-{hub_id}",
                )
            scheduler._record_branch_vote(
                store.run(run_id),
                store.hub(run_id, hub_id),
                {
                    "kind": "ballot",
                    "docket_sha256": docket["sha256"],
                    "votes": [
                        {
                            "proposal_id": pid,
                            "version": 1,
                            "verdict": "support",
                            "reason": "Verified",
                            "evidence_ids": [],
                        }
                    ],
                },
                t_vote,
            )
        scheduler._tick_branch_ballot(store.run(run_id))
        plan = store.latest_plan(run_id)
        self.assertIsNotNone(plan)
        scheduler.approve(
            run_id,
            plan_id=plan["plan_id"],
            version=plan["version"],
            plan_sha256=plan["sha256"],
            approver="owner",
            branches=[],
        )
        return platform, run_id, project_dir

    @unittest.skipUnless(sys.platform == "win32", "Windows .cmd fake CLI harness")
    def test_direct_non_adms_sub_and_platform_fact_isolated_review(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-direct-sub-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        fake_worker = _write_fake_agy_cmd(root, mode="direct_worker")
        platform, run_id, _project_dir = self._setup_approved_branched_run(
            root,
            seed_input=True,
            config_extra={
                "antigravity": {
                    "bin": str(fake_worker),
                    "backend": "cli",
                    "cli_args": ["--headless", "--json"],
                    "extra_env": {},
                },
                "review": {"enabled": True, "timeout_seconds": 60, "mock_verdict": "pass"},
            },
            limits_extra={"branch_sub_routes": {"common": "antigravity-local"}},
        )
        scheduler, store = platform.scheduler, platform.store
        # Drive branch execution synchronously; verify ADMS bridge is never called!
        with patch.object(scheduler.bridge, "submit", side_effect=AssertionError("ADMS must not run for direct sub")):
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                scheduler._tick_branch_execution(store.run(run_id), store.execution_manifest(run_id))
                if store.run(run_id)["phase"] in (protocol.PHASE_COMPLETED, protocol.PHASE_FAILED):
                    break
                time.sleep(0.05)

        final_run = store.run(run_id)
        self.assertEqual(final_run["phase"], protocol.PHASE_COMPLETED, final_run.get("error"))
        pub = store.execution_manifest(run_id)["published"]
        self.assertEqual(pub["scopes"]["common"]["status"], "published")
        self.assertEqual(pub["scopes"]["common"]["artifacts"][0]["verified_by"], "platform_review")
        published_file = scheduler.run_dir(run_id) / "branches" / "common" / "published" / "out" / "direct.txt"
        self.assertTrue(published_file.is_file())
        self.assertEqual(published_file.read_text(encoding="utf-8").strip(), "direct-built:alpha-42")

        # Verify fact-isolated review prompt was persisted and excludes producer narrative!
        review_prompts = list((scheduler.run_dir(run_id) / "reviews").glob("*.prompt.txt"))
        self.assertTrue(review_prompts, "expected platform review prompt snapshot for branched scope")
        prompt_text = review_prompts[0].read_text(encoding="utf-8")
        self.assertNotIn("PRODUCER_SECRET_NARRATIVE_DO_NOT_LEAK", prompt_text)
        self.assertIn("out/direct.txt", prompt_text)

    @unittest.skipUnless(sys.platform == "win32", "Windows .cmd fake CLI harness")
    def test_branched_delivery_joint_verifier_pass_and_block(self):
        # 1) Failing delivery verifier must block publish and mark scope failed.
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-jv-fail-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        fake_worker = _write_fake_agy_cmd(root, mode="direct_worker")
        platform, run_id, _ = self._setup_approved_branched_run(
            root,
            seed_input=True,
            config_extra={
                "antigravity": {"bin": str(fake_worker), "backend": "cli", "cli_args": ["--headless", "--json"]},
                "review": {"enabled": True, "timeout_seconds": 60, "mock_verdict": "pass"},
                "verifiers": [
                    {
                        "name": "delivery-gate",
                        "stage": "delivery",
                        "argv": [sys.executable, "-c", "import sys; print('blocked by gate'); sys.exit(2)"],
                        "timeout_seconds": 30,
                    }
                ],
            },
            limits_extra={"branch_sub_routes": {"common": "antigravity-local"}},
        )
        scheduler, store = platform.scheduler, platform.store
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            scheduler._tick_branch_execution(store.run(run_id), store.execution_manifest(run_id))
            if store.run(run_id)["phase"] in (protocol.PHASE_COMPLETED, protocol.PHASE_FAILED):
                break
            time.sleep(0.05)
        self.assertEqual(store.run(run_id)["phase"], protocol.PHASE_FAILED)
        pub = store.execution_manifest(run_id)["published"]
        self.assertEqual(pub["scopes"]["common"]["status"], "failed")
        self.assertIn("delivery-gate", pub["scopes"]["common"]["error"])
        published_file = scheduler.run_dir(run_id) / "branches" / "common" / "published" / "out" / "direct.txt"
        self.assertFalse(published_file.exists())

        # 2) Passing delivery verifier inspects MULTI_HUB_DELIVERY_MANIFEST and lets publish succeed.
        folder2 = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-jv-ok-", ignore_cleanup_errors=True))
        root2 = pathlib.Path(folder2)
        fake_worker2 = _write_fake_agy_cmd(root2, mode="direct_worker")
        check_manifest_code = (
            "import json,os,pathlib,sys; "
            "m=json.loads(pathlib.Path(os.environ['MULTI_HUB_DELIVERY_MANIFEST']).read_text(encoding='utf-8')); "
            "assert m['scope']=='common' and len(m['artifacts'])==1; print('manifest-ok')"
        )
        platform2, run_id2, _ = self._setup_approved_branched_run(
            root2,
            seed_input=True,
            config_extra={
                "antigravity": {"bin": str(fake_worker2), "backend": "cli", "cli_args": ["--headless", "--json"]},
                "review": {"enabled": True, "timeout_seconds": 60, "mock_verdict": "pass"},
                "verifiers": [
                    {
                        "name": "delivery-manifest-ok",
                        "stage": "delivery",
                        "argv": [sys.executable, "-c", check_manifest_code],
                        "timeout_seconds": 30,
                    }
                ],
            },
            limits_extra={"branch_sub_routes": {"common": "antigravity-local"}},
        )
        scheduler2, store2 = platform2.scheduler, platform2.store
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            scheduler2._tick_branch_execution(store2.run(run_id2), store2.execution_manifest(run_id2))
            if store2.run(run_id2)["phase"] in (protocol.PHASE_COMPLETED, protocol.PHASE_FAILED):
                break
            time.sleep(0.05)
        self.assertEqual(store2.run(run_id2)["phase"], protocol.PHASE_COMPLETED, store2.run(run_id2).get("error"))
        pub2 = store2.execution_manifest(run_id2)["published"]
        self.assertEqual(pub2["scopes"]["common"]["status"], "published")

    @unittest.skipUnless(sys.platform == "win32", "Windows .cmd fake CLI harness")
    def test_partial_delivery_incremental_direct_retry_and_async_review_pool(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-partial-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        project_dir = root / "project"
        project_dir.mkdir()
        call_log = root / "worker_calls.txt"
        fail_flag = root / "fail_task2.flag"
        fail_flag.write_text("fail", encoding="utf-8")

        py_worker = root / "two_task_worker.py"
        py_worker.write_text(
            "import json, pathlib, sys\n"
            "prompt = sys.stdin.read()\n"
            "ws = pathlib.Path.cwd()\n"
            f"log = pathlib.Path({str(call_log)!r})\n"
            f"flag = pathlib.Path({str(fail_flag)!r})\n"
            "with log.open('a', encoding='utf-8') as f: f.write(ws.name + '\\n')\n"
            "if 'out/t1.txt' in prompt:\n"
            "    p = ws / 'out' / 't1.txt'\n"
            "    p.parent.mkdir(parents=True, exist_ok=True)\n"
            "    p.write_text('task1-ok\\n', encoding='utf-8')\n"
            "    print(json.dumps({'type': 'final', 'text': 't1 done', 'session_id': 'w1'}))\n"
            "elif 'out/t2.txt' in prompt:\n"
            "    if flag.exists():\n"
            "        print(json.dumps({'type': 'error', 'message': 'transient t2 failure'}))\n"
            "        sys.exit(1)\n"
            "    p = ws / 'out' / 't2.txt'\n"
            "    p.parent.mkdir(parents=True, exist_ok=True)\n"
            "    p.write_text('task2-ok\\n', encoding='utf-8')\n"
            "    print(json.dumps({'type': 'final', 'text': 't2 done', 'session_id': 'w2'}))\n",
            encoding="utf-8",
        )
        cmd_worker = root / "two_task_worker.cmd"
        cmd_worker.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_worker}" %*\r\n', encoding="utf-8")

        cfg_dir = root / "cfg"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        cfg_path = write_config(
            cfg_dir,
            antigravity={"bin": str(cmd_worker), "backend": "cli", "cli_args": ["--headless", "--json"]},
            review={"enabled": True, "timeout_seconds": 60, "mock_verdict": "pass"},
        )
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(
            task_body="Deliver two independent files",
            project_dir=str(project_dir),
            constraints=["产物必须非空"],
            profile="mock",
            limits={"workflow": "branched", "hubs": ["A", "B"], "branch_sub_routes": {"common": "antigravity-local"}},
        )
        run_id = view["run"]["run_id"]
        tasks_spec = [
            {
                "title": "Build t1",
                "purpose": "Write out/t1.txt",
                "target_files": ["out/t1.txt"],
                "inputs": [],
                "checks": [{"argv": [sys.executable, "-c", "import pathlib,sys; sys.exit(0 if pathlib.Path('out/t1.txt').is_file() else 1)"]}],
                "acceptance": ["约束1：产物必须非空"],
                "stage": 1,
                "depends_on": [],
                "requires_common": [],
            },
            {
                "title": "Build t2",
                "purpose": "Write out/t2.txt",
                "target_files": ["out/t2.txt"],
                "inputs": [],
                "checks": [{"argv": [sys.executable, "-c", "import pathlib,sys; sys.exit(0 if pathlib.Path('out/t2.txt').is_file() else 1)"]}],
                "acceptance": ["约束1：产物必须非空"],
                "stage": 1,
                "depends_on": [],
                "requires_common": [],
            },
        ]
        with store.tx() as conn:
            turn_p = store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="explore",
                input_message_ids=[],
                input_chars=4,
                route={"adapter": "mock"},
                prompt_sha256="p-two-init",
            )
            store.set_phase(conn, run_id, protocol.PHASE_EXPLORING)
        prop_actions = protocol.parse_hub_output(
            json.dumps(
                {
                    "actions": [
                        {
                            "kind": "proposal",
                            "title": "Two",
                            "approach": "Split tasks",
                            "assumptions": ["ok"],
                            "verification": "files",
                            "execution_tasks": tasks_spec,
                        }
                    ]
                },
                ensure_ascii=False,
            )
        )
        scheduler._commit_turn(
            store.run(run_id),
            store.hub(run_id, "A"),
            turn_p,
            "explore",
            prop_actions,
            "{}",
            {"input_tokens": 1, "output_tokens": 1},
            0,
        )
        pid = store.proposals(run_id)[0]["proposal_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
        scheduler._start_branch_ballot(store.run(run_id))
        docket = scheduler._branch_docket(run_id)
        self.assertIsNotNone(docket)
        for hub_id in ("A", "B"):
            with store.tx() as conn:
                t_vote = store.create_turn(
                    conn, run_id=run_id, hub_id=hub_id, purpose="vote",
                    input_message_ids=[], input_chars=4, route={"adapter": "mock"}, prompt_sha256=f"v2-{hub_id}",
                )
            scheduler._record_branch_vote(
                store.run(run_id),
                store.hub(run_id, hub_id),
                {
                    "kind": "ballot",
                    "docket_sha256": docket["sha256"],
                    "votes": [{"proposal_id": pid, "version": 1, "verdict": "support", "reason": "ok", "evidence_ids": []}],
                },
                t_vote,
            )
        scheduler._tick_branch_ballot(store.run(run_id))
        plan = store.latest_plan(run_id)
        scheduler.approve(run_id, plan_id=plan["plan_id"], version=plan["version"], plan_sha256=plan["sha256"], approver="owner", branches=[])

        # Slow down _platform_review by 0.25s to verify _tick_branch_execution returns non-blocking ("reviewing").
        orig_review = scheduler._platform_review
        reviewing_seen = False

        def slow_review(*args, **kwargs):
            time.sleep(0.25)
            return orig_review(*args, **kwargs)

        with patch.object(scheduler, "_platform_review", side_effect=slow_review):
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                t0 = time.monotonic()
                scheduler._tick_branch_execution(store.run(run_id), store.execution_manifest(run_id))
                tick_elapsed = time.monotonic() - t0
                pub_now = (store.execution_manifest(run_id).get("published") or {}).get("scopes", {}).get("common", {})
                if pub_now.get("status") == "reviewing":
                    reviewing_seen = True
                    self.assertLess(tick_elapsed, 0.2, "scheduler tick must not block on slow _platform_review")
                if store.run(run_id)["phase"] in (protocol.PHASE_COMPLETED, protocol.PHASE_FAILED):
                    break
                time.sleep(0.03)

        self.assertTrue(reviewing_seen, "expected non-blocking reviewing status while _review_pool runs")
        # Task 1 passed, Task 2 failed -> partial delivery must publish out/t1.txt!
        pub = store.execution_manifest(run_id)["published"]
        self.assertEqual(pub["scopes"]["common"]["status"], "partial")
        self.assertTrue((scheduler.run_dir(run_id) / "branches" / "common" / "published" / "out" / "t1.txt").is_file())
        self.assertFalse((scheduler.run_dir(run_id) / "branches" / "common" / "published" / "out" / "t2.txt").exists())
        calls_before = call_log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls_before, ["subagent-1", "subagent-2"])

        # Clear transient failure & retry ONLY common-task-2 -> subagent-1 MUST NOT be re-invoked!
        fail_flag.unlink()
        scheduler.retry_branch_task(run_id, "common", "common-task-2", actor="owner")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            scheduler._tick_branch_execution(store.run(run_id), store.execution_manifest(run_id))
            if store.run(run_id)["phase"] in (protocol.PHASE_COMPLETED, protocol.PHASE_FAILED):
                break
            time.sleep(0.03)
        self.assertEqual(store.run(run_id)["phase"], protocol.PHASE_COMPLETED)
        pub_final = store.execution_manifest(run_id)["published"]
        self.assertEqual(pub_final["scopes"]["common"]["status"], "published")
        self.assertTrue((scheduler.run_dir(run_id) / "branches" / "common" / "published" / "out" / "t2.txt").is_file())
        calls_after = call_log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls_after, ["subagent-1", "subagent-2", "subagent-2"])


class SemanticRepairAndSoftPauseTests(unittest.TestCase):
    def test_semantic_reject_self_repairs_and_degrades_after_exhaustion(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-sem-", ignore_cleanup_errors=True))
        platform = Platform(write_config(pathlib.Path(folder)))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(
            task_body="Semantic repair test",
            profile="mock",
            limits={"workflow": "branched", "max_format_retries": 1},
        )
        run_id = view["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
            msg_id, _ = store.add_message(
                conn, run_id=run_id, kind="operator_fact", from_hub=None, to=["A"], payload={"text": "ping"}
            )
            turn_id = store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="exchange",
                input_message_ids=[msg_id],
                input_chars=4,
                route={"adapter": "mock"},
                prompt_sha256="fixture",
            )
            store.mark_delivered(conn, message_ids=[msg_id], hub_id="A", turn_id=turn_id)

        bad_semantic = {
            "kind": "resolution",
            "about": "ch_does_not_exist",
            "status": "resolved",
            "reason": "Unknown ref",
            "evidence_ids": ["ev-missing-999"],
        }
        good_action = {"kind": "no_new_findings", "reason": "Fixed after semantic feedback"}
        replies = [
            TurnResult(ok=True, final_text=json.dumps({"actions": [bad_semantic]})),
            TurnResult(ok=True, final_text=json.dumps({"actions": [good_action]})),
        ]
        with patch.object(MockAdapter, "run", side_effect=replies) as mocked:
            scheduler._run_turn(store.run(run_id), store.hub(run_id, "A"), turn_id, "exchange", "fixture", [], 0)
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(_get_turn(store, run_id, turn_id)["state"], "committed")
        self.assertNotEqual(store.hub(run_id, "A")["status"], protocol.HUB_FAILED)
        retry_events = store.events(run_id, types=("hub_semantic_retry",))
        self.assertEqual(len(retry_events), 1)
        self.assertIn("语义校验修正", mocked.call_args.args[0].prompt)

        # Exhaust retries -> seat degrades cleanly with failure_kind=semantic_reject.
        with store.tx() as conn:
            turn2 = store.create_turn(
                conn,
                run_id=run_id,
                hub_id="B",
                purpose="exchange",
                input_message_ids=[],
                input_chars=4,
                route={"adapter": "mock"},
                prompt_sha256="fixture2",
            )
        always_bad = [
            TurnResult(ok=True, final_text=json.dumps({"actions": [bad_semantic]})),
            TurnResult(ok=True, final_text=json.dumps({"actions": [bad_semantic]})),
        ]
        with patch.object(MockAdapter, "run", side_effect=always_bad):
            scheduler._run_turn(store.run(run_id), store.hub(run_id, "B"), turn2, "exchange", "fixture2", [], 0)
        self.assertEqual(_get_turn(store, run_id, turn2)["state"], "rejected")
        self.assertEqual(store.hub(run_id, "B")["status"], protocol.HUB_FAILED)
        self.assertEqual(store.hub(run_id, "B")["failure_kind"], "semantic_reject")

    def test_fixed_stall_ignores_heartbeats_and_adaptive_only_warns(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-ops1-", ignore_cleanup_errors=True))
        platform = Platform(write_config(pathlib.Path(folder)))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store

        # 1) Fixed mode: stall_seconds must ignore hub_turn_progress heartbeats.
        v_fixed = scheduler.create_run(
            task_body="Fixed stall heartbeat test",
            profile="mock",
            limits={"workflow": "legacy", "execution_policy": "fixed", "stall_seconds": 30},
        )
        rid_fixed = v_fixed["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, rid_fixed, protocol.PHASE_EXPLORING)
            # Backdate all substantive events by 5 minutes, then emit a fresh heartbeat.
            conn.execute("UPDATE events SET ts='2020-01-01T00:00:00Z' WHERE run_id=?", (rid_fixed,))
            store.emit(conn, rid_fixed, "hub_turn_progress", hub_id="A", data={"state": "thinking"})
        scheduler._check_limits(store.run(rid_fixed))
        self.assertEqual(store.run(rid_fixed)["phase"], protocol.PHASE_FAILED)
        self.assertTrue(store.events(rid_fixed, types=("stalled",)))

        # 2) Adaptive mode: elapsed phase and turn silence are advisory.
        v_adapt = scheduler.create_run(
            task_body="Adaptive advisory test",
            profile="mock",
            limits={
                "workflow": "branched",
                "execution_policy": "adaptive",
                "adaptive_silence_seconds": 10,
                "long_running_warning_seconds": 10,
                "adaptive_no_progress_rounds": 2,
            },
        )
        rid_adapt = v_adapt["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, rid_adapt, protocol.PHASE_EXPLORING)
            conn.execute("UPDATE events SET ts='2020-01-01T00:00:00Z' WHERE run_id=?", (rid_adapt,))
        with scheduler._lock:
            scheduler._turn_activity[(rid_adapt, "turn_silent_1")] = (("waiting", 0, 0), time.monotonic() - 25)
        scheduler._check_limits(store.run(rid_adapt))
        scheduler._check_limits(store.run(rid_adapt))
        self.assertFalse(store.run(rid_adapt)["pause_requested"])
        self.assertTrue(store.events(rid_adapt, types=("progress_warning",)))
        self.assertEqual(len(store.events(rid_adapt, types=("long_running_warning",))), 1)
        self.assertFalse(store.events(rid_adapt, types=("soft_pause_triggered",)))

        # 3) Adaptive mode: repeated tool errors continue with a warning.
        scheduler._check_hub_tool_errors(
            store.run(rid_adapt),
            "A",
            "turn_err_1",
            [
                {"tool": "shell", "status": "error"},
                {"tool": "shell", "status": "error"},
                {"tool": "shell", "status": "error"},
            ],
        )
        self.assertFalse(store.run(rid_adapt)["pause_requested"])
        self.assertTrue(store.events(rid_adapt, types=("stall_warning",)))

        # 4) Adaptive mode: healthy `no_new_findings` convergence MUST NOT soft-pause!
        with store.tx() as conn:
            store.set_phase(conn, rid_adapt, protocol.PHASE_EXCHANGING)
            for idx in range(3):
                tid = store.create_turn(
                    conn,
                    run_id=rid_adapt,
                    hub_id="A",
                    purpose="exchange",
                    input_message_ids=[],
                    input_chars=4,
                    route={"adapter": "mock"},
                    prompt_sha256=f"conv-{idx}",
                )
        for idx in range(3):
            tid = store.turns(rid_adapt)[-3 + idx]["turn_id"]
            scheduler._commit_turn(
                store.run(rid_adapt),
                store.hub(rid_adapt, "A"),
                tid,
                "exchange",
                [{"kind": "no_new_findings", "reason": "ready to vote"}],
                '{"actions":[{"kind":"no_new_findings","reason":"ready to vote"}]}',
                {"input_tokens": 1, "output_tokens": 1},
                idx + 1,
            )
        self.assertFalse(store.run(rid_adapt)["pause_requested"])

        # 5) Repeated duplicate-evidence chatter without convergence DOES trigger soft pause.
        ev_actions = protocol.parse_hub_output(
            json.dumps(
                {
                    "actions": [
                        {
                            "kind": "evidence",
                            "summary": "dup fact",
                            "conditions": "always",
                            "source_kind": "self",
                        }
                    ]
                }
            )
        )
        with store.tx() as conn:
            for idx in range(3):
                store.create_turn(
                    conn,
                    run_id=rid_adapt,
                    hub_id="A",
                    purpose="exchange",
                    input_message_ids=[],
                    input_chars=4,
                    route={"adapter": "mock"},
                    prompt_sha256=f"dup-ev-{idx}",
                )
        for idx in range(3):
            tid = store.turns(rid_adapt)[-3 + idx]["turn_id"]
            scheduler._commit_turn(
                store.run(rid_adapt),
                store.hub(rid_adapt, "A"),
                tid,
                "exchange",
                ev_actions,
                "{}",
                {"input_tokens": 1, "output_tokens": 1},
                idx + 4,
            )
        self.assertTrue(store.run(rid_adapt)["pause_requested"])
        self.assertEqual(len(store.events(rid_adapt, types=("soft_pause_triggered",))), 1)


class McpServerEndToEndTests(unittest.TestCase):
    def test_mcp_stdio_roundtrip_and_meta_preflight(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-mcp-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        project_dir = root / "proj"
        project_dir.mkdir()
        cfg_path = write_config(root)
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        token = "mcp-test-operator-token"
        (platform.data_dir / "operator.token").write_text(json.dumps({"token": token}), encoding="utf-8")
        state: dict = {"operator_token": token}
        httpd = serve(
            platform.scheduler,
            platform.store,
            host="127.0.0.1",
            port=0,
            state=state,
        )
        url = state["url"]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (httpd.shutdown(), httpd.server_close(), thread.join(timeout=5)))

        # Verify /api/meta exposes preflight & adapter_labels.
        from multi_hub.__main__ import Client

        meta = Client(url, operator_token=token).get("/api/meta")
        self.assertIn("preflight", meta)
        self.assertIn("adapter_labels", meta)
        self.assertIn("antigravity", meta["preflight"]["adapters"])

        # Drive real stdio subprocess of `python -B -m multi_hub.mcp_server`.
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
            {"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "hub_preflight", "arguments": {}}},
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "hub_create",
                    "arguments": {
                        "project_dir": str(project_dir),
                        "task": "MCP smoke test task",
                        "profile": "mock",
                        "goal": "Verify MCP tools",
                    },
                },
            },
        ]
        env = dict(os.environ, PYTHONPATH=str(REPO_ROOT), PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
        proc_mcp = subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-m",
                "multi_hub.mcp_server",
                "--config",
                str(cfg_path),
                "--data-dir",
                str(platform.data_dir),
                "--url",
                url,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            env=env,
        )
        try:
            def rpc(msg: dict) -> dict:
                assert proc_mcp.stdin and proc_mcp.stdout
                proc_mcp.stdin.write(json.dumps(msg, ensure_ascii=False) + "\n")
                proc_mcp.stdin.flush()
                line = proc_mcp.stdout.readline()
                self.assertTrue(line, "empty stdout line from mcp_server")
                return json.loads(line)

            init_r = rpc(requests[0])
            self.assertEqual(init_r["result"]["serverInfo"]["name"], "multi-hub")
            self.assertEqual(rpc(requests[1])["result"], {})
            tools_r = rpc(requests[2])
            tool_names = {t["name"] for t in tools_r["result"]["tools"]}
            self.assertTrue({"hub_preflight", "hub_create", "hub_status", "hub_approve", "hub_report"}.issubset(tool_names))

            pf_r = rpc(requests[3])
            self.assertFalse(pf_r["result"]["isError"])
            pf_body = json.loads(pf_r["result"]["content"][0]["text"])
            self.assertTrue(pf_body["preflight"]["adapters"]["mock"]["available"])

            create_r = rpc(requests[4])
            self.assertFalse(create_r["result"]["isError"])
            created = json.loads(create_r["result"]["content"][0]["text"])
            run_id = created["run_id"]
            self.assertIn("/#/runs/", created["board_url"])

            # Follow-up status, message, pause/resume, and report calls.
            st_r = rpc({"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "hub_status", "arguments": {"run_id": run_id}}})
            self.assertFalse(st_r["result"]["isError"])
            self.assertEqual(json.loads(st_r["result"]["content"][0]["text"])["run_id"], run_id)

            msg_r = rpc({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "hub_message", "arguments": {"run_id": run_id, "text": "hello from MCP"}}})
            self.assertFalse(msg_r["result"]["isError"])

            pause_r = rpc({"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "hub_control", "arguments": {"run_id": run_id, "action": "pause"}}})
            self.assertFalse(pause_r["result"]["isError"])

            rep_r = rpc({"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": "hub_report", "arguments": {"run_id": run_id}}})
            self.assertFalse(rep_r["result"]["isError"])
            self.assertIn(run_id, json.loads(rep_r["result"]["content"][0]["text"])["markdown"])

            list_r = rpc({"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "hub_list", "arguments": {"limit": 10}}})
            self.assertFalse(list_r["result"]["isError"])
            self.assertTrue(any(r["run_id"] == run_id for r in json.loads(list_r["result"]["content"][0]["text"])["runs"]))
        finally:
            if proc_mcp.stdin:
                proc_mcp.stdin.close()
            proc_mcp.wait(timeout=10)
            if proc_mcp.stdout:
                proc_mcp.stdout.close()
            if proc_mcp.stderr:
                stderr_out = proc_mcp.stderr.read()
                proc_mcp.stderr.close()
                self.assertEqual(stderr_out, "", f"unexpected stderr from mcp_server: {stderr_out}")


if __name__ == "__main__":
    unittest.main()
