"""V8 enhancement tests covering:
1. Full-adapter lossless session recovery (Codex, Claude, Antigravity, DSH, ADMS, TaskReview)
   + structured high-density recovery snapshot.
2. Live thinking/tool-step streaming + runtime effective model/effort audit (`model_mismatch_warning`)
   + 3-way unified usage (Hub + Sub/ADMS/hub-repair + Checker/Platform/hub-review), cache hit rate & optional pricing.
3. Dynamic local CLI model catalog discovery (Codex models_cache.json + agy models) + anti-downgrade validation
   (fixes Neon max / unlocks Codex ultra) + Dashboard UI rendering checks.
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

from harness import Platform, ROOT, temp_dir, write_config
from test_adms_sub_adapters import _load_adms_multi

from multi_hub.adapters import (
    TurnRequest,
    TurnResult,
    is_session_unusable_error,
    parse_headless_events,
)
from multi_hub.adms_bridge import dispatch_usage_detailed
from multi_hub.antigravity_adapter import AntigravityAdapter, parse_antigravity_events
from multi_hub.cli_adapters import ClaudeAdapter, CodexAdapter, parse_cli_events
from multi_hub.config import (
    ConfigError,
    load_config,
    resolve_profile,
    resolve_seats,
    resolve_sub_route,
    resolve_task_review,
)
from multi_hub.recovery import _has_terminal_event, _latest_attempt_log
from multi_hub.model_catalog import (
    catalog_reasoning_choices,
    check_effective_model,
    clear_catalog_cache,
    discover_catalog,
)
from multi_hub.server import Api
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


class SessionRecoveryTests(unittest.TestCase):
    def test_is_session_unusable_error_is_strict_and_ignores_transient_errors(self):
        # True positives
        self.assertTrue(is_session_unusable_error("Error: conversation conv-123 not found"))
        self.assertTrue(is_session_unusable_error("thread thr-9 does not exist"))
        self.assertTrue(is_session_unusable_error("No conversation found with session ID abc"))
        self.assertTrue(is_session_unusable_error("session is already owned by an active write handle"))
        self.assertTrue(is_session_unusable_error("failed to resume session s-1: corrupt rollout"))

        # Strict exclusions: NEVER wipe healthy sessions on 429/quota/timeout/auth/network!
        self.assertFalse(is_session_unusable_error("HTTP 429 rate limit exceeded for session s-1"))
        self.assertFalse(is_session_unusable_error("RESOURCE_EXHAUSTED: quota exceeded on conversation c-1"))
        self.assertFalse(is_session_unusable_error("session timed out after 120s"))
        self.assertFalse(is_session_unusable_error("401 unauthorized: invalid API key for session"))
        self.assertFalse(is_session_unusable_error("ECONNRESET network error while reading session"))
        self.assertFalse(is_session_unusable_error("plain syntax error without session noun"))

    def test_codex_and_antigravity_recover_once_on_missing_session_and_preserve_on_429(self):
        tmp = temp_dir()
        work = tmp / "ws"
        work.mkdir()

        # 1) Codex stub: fails with "thread not found" when resuming old-thr, succeeds on fresh fallback prompt.
        codex_calls = tmp / "codex_calls.jsonl"
        codex_stub = _make_stub(
            tmp / "stubs",
            "codex_rec",
            f"""
            import json, pathlib, sys
            prompt = sys.stdin.read()
            argv = sys.argv[1:]
            with open({str(codex_calls)!r}, "a", encoding="utf-8") as f:
                f.write(json.dumps({{"argv": argv, "prompt": prompt}}, ensure_ascii=False) + "\\n")
            if "resume" in argv and "dead-thr" in argv:
                print("Error: thread dead-thr not found", file=sys.stderr, flush=True)
                sys.exit(1)
            if "resume" in argv and "rate-thr" in argv:
                print("HTTP 429 rate limit exceeded on thread rate-thr", file=sys.stderr, flush=True)
                sys.exit(1)
            print(json.dumps({{"type": "thread.started", "thread_id": "fresh-thr-2", "model": "gpt-6.2-sol"}}), flush=True)
            print(json.dumps({{"type": "item.completed", "item": {{"type": "reasoning", "text": "Checking fallback snapshot"}}}}), flush=True)
            print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "RECOVERED_CODEX"}}}}), flush=True)
            print(json.dumps({{"type": "turn.completed", "usage": {{"input_tokens": 50, "cached_input_tokens": 10, "output_tokens": 20, "reasoning_output_tokens": 8}}}}), flush=True)
            """,
        )
        codex = CodexAdapter(
            {"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "high"},
            {"bin": str(codex_stub)},
            "workspace-write",
        )
        res = codex.run(
            TurnRequest(
                run_id="r1",
                hub_id="A",
                purpose="debate",
                prompt="DELTA_ONLY",
                fallback_prompt="FULL_STRUCTURED_SNAPSHOT",
                session_id="dead-thr",
                workdir=str(work),
                timeout_seconds=30,
                route={"adapter": "codex", "model": "gpt-6.2-sol", "reasoning": "high"},
            )
        )
        self.assertTrue(res.ok, res)
        self.assertTrue(res.session_replaced)
        self.assertEqual(res.session_id, "fresh-thr-2")
        self.assertEqual(res.final_text, "RECOVERED_CODEX")
        self.assertEqual(res.effective_model, "gpt-6.2-sol")
        self.assertIn("Checking fallback snapshot", res.thinking_excerpt)
        self.assertEqual(res.usage.get("thinking_tokens"), 8)
        recorded = [json.loads(line) for line in codex_calls.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(recorded), 2)
        self.assertEqual(recorded[0]["prompt"], "DELTA_ONLY")
        self.assertEqual(recorded[1]["prompt"], "FULL_STRUCTURED_SNAPSHOT")

        # On 429 rate limit: MUST NOT replace session!
        res_429 = codex.run(
            TurnRequest(
                run_id="r1",
                hub_id="A",
                purpose="debate",
                prompt="DELTA_ONLY",
                fallback_prompt="FULL_STRUCTURED_SNAPSHOT",
                session_id="rate-thr",
                workdir=str(work),
                timeout_seconds=30,
                route={"adapter": "codex", "model": "gpt-6.2-sol", "reasoning": "high"},
            )
        )
        self.assertFalse(res_429.ok)
        self.assertFalse(res_429.session_replaced)
        self.assertEqual(res_429.session_id, "rate-thr")

        # 2) Antigravity stub: fails with "conversation not found" -> rebuilds once with fallback_prompt!
        agy_calls = tmp / "agy_calls.jsonl"
        agy_stub = _make_stub(
            tmp / "stubs",
            "agy_rec",
            f"""
            import json, sys
            env = json.loads(sys.stdin.read().strip())
            argv = sys.argv[1:]
            with open({str(agy_calls)!r}, "a", encoding="utf-8") as f:
                f.write(json.dumps({{"argv": argv, "content": env["message"]["content"]}}, ensure_ascii=False) + "\\n")
            if "--conversation" in argv and "dead-conv" in argv:
                print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": "conversation dead-conv not found"}}}}), flush=True)
                sys.exit(1)
            print(json.dumps({{"event": "init", "conversation_id": "fresh-conv-9", "init": {{"model": "gemini-4-neon-high"}}}}), flush=True)
            print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 1, "step_type": "thought", "thinking_delta": "Rebuilding stance from snapshot"}}}}), flush=True)
            print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 2, "step_type": "tool", "tool_name": "read_file", "state": "DONE", "tool_info": {{"input": {{"path": "src/top.sv"}}}}}}}}), flush=True)
            print(json.dumps({{"event": "result", "result": {{"conversation_id": "fresh-conv-9", "status": "SUCCESS", "response": "RECOVERED_AGY"}}}}), flush=True)
            """,
        )
        agy = AntigravityAdapter(
            {"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high", "backend": "cli", "reasoning": "high"},
            {"bin": str(agy_stub), "probe_models": False},
            "workspace-write",
        )
        progress_events = []
        res_agy = agy.run(
            TurnRequest(
                run_id="r1",
                hub_id="B",
                purpose="debate",
                prompt="AGY_DELTA",
                fallback_prompt="AGY_SNAPSHOT",
                session_id="dead-conv",
                workdir=str(work),
                timeout_seconds=30,
                route={"adapter": "antigravity", "model": "gemini-4-neon-high", "reasoning": "high"},
            ),
            on_progress=progress_events.append,
        )
        self.assertTrue(res_agy.ok, res_agy)
        self.assertTrue(res_agy.session_replaced)
        self.assertEqual(res_agy.session_id, "fresh-conv-9")
        self.assertEqual(res_agy.effective_model, "gemini-4-neon-high")
        self.assertIn("Rebuilding stance", res_agy.thinking_excerpt)
        self.assertEqual(res_agy.tool_steps[-1]["tool"], "read_file")
        self.assertEqual(res_agy.tool_steps[-1]["target"], "src/top.sv")
        self.assertTrue(any(p.get("thinking_excerpt") for p in progress_events))

    def test_adms_run_one_recovers_missing_session_once_and_skips_429(self):
        m = _load_adms_multi()
        tmp = temp_dir()
        root = tmp / "adms_rec"
        root.mkdir()
        stub = _make_stub(
            tmp / "stubs",
            "agy_adms_rec",
            """
            import json, sys
            sys.stdin.read()
            argv = sys.argv[1:]
            if "--conversation" in argv and "missing-conv" in argv:
                print(json.dumps({"event": "result", "result": {"status": "ERROR", "error": "conversation missing-conv not found"}}), flush=True)
                sys.exit(1)
            if "--conversation" in argv and "quota-conv" in argv:
                print(json.dumps({"event": "result", "result": {"status": "ERROR", "error": "HTTP 429 rate limit on conversation quota-conv"}}), flush=True)
                sys.exit(1)
            print(json.dumps({"event": "result", "result": {"conversation_id": "new-conv-77", "status": "SUCCESS", "response": "ADMS_OK"}}), flush=True)
            """,
        )
        with patch.dict(os.environ, {"ADMS_AGY_BIN": str(stub)}):
            r_ok = m.run_one(
                root,
                {
                    "task": "revise artifact",
                    "provider": "antigravity",
                    "model": "gemini-4-hydrogen-high",
                    "adapter": "antigravity",
                    "session_id": "missing-conv",
                    "retry_attempts": 0,
                },
                "subagent-1",
            )
            r_429 = m.run_one(
                root,
                {
                    "task": "revise artifact",
                    "provider": "antigravity",
                    "model": "gemini-4-hydrogen-high",
                    "adapter": "antigravity",
                    "session_id": "quota-conv",
                    "retry_attempts": 0,
                },
                "subagent-2",
            )
        self.assertEqual(r_ok["status"], "completed")
        self.assertTrue(r_ok.get("session_recovered"))
        self.assertEqual(r_ok.get("session_id"), "new-conv-77")
        self.assertEqual(r_429["status"], "failed")
        self.assertFalse(r_429.get("session_recovered"))

    def test_structured_fallback_prompt_includes_proposals_challenges_evidence_and_docket(self):
        tmp = temp_dir()
        cfg_path = write_config(tmp)
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(
            task_body="Design an 8-bit ALU",
            constraints=["Zero latches"],
            profile="mock",
            limits={"workflow": "branched", "hubs": ["A", "B"]},
        )
        run_id = view["run"]["run_id"]
        with platform.store.tx() as conn:
            platform.store.set_phase(conn, run_id, "exchanging")
            platform.store.update_hub(conn, run_id, "A", submitted_first_draft=1)
            platform.store.update_hub(conn, run_id, "B", submitted_first_draft=1)
            platform.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id="proposal-A-01",
                version=1,
                hub_id="A",
                title="CLA ALU",
                approach="Carry-lookahead adder",
                assumptions=["8-bit signed"],
                verification="iverilog TB",
                evidence_ids=["ev_001"],
                cites=[],
                status="active",
                sha256="sha-a1",
            )
            platform.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id="proposal-B-01",
                version=1,
                hub_id="B",
                title="RCA ALU",
                approach="Ripple-carry compact adder",
                assumptions=[],
                verification="iverilog TB",
                evidence_ids=[],
                cites=[],
                status="active",
                sha256="sha-b1",
            )
            b_prop_msg, _ = platform.store.add_message(
                conn,
                run_id=run_id,
                kind="proposal",
                from_hub="B",
                to=["A"],
                payload={"proposal_id": "proposal-B-01", "version": 1, "title": "RCA ALU"},
            )
            msg_id, _ = platform.store.add_message(
                conn, run_id=run_id, kind="challenge", from_hub="B", to=["A"], payload={"claim": "Overflow"}
            )
            turn_id = platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="exchange",
                route={"adapter": "mock"},
                input_message_ids=[b_prop_msg, msg_id],
                input_chars=20,
                prompt_sha256="sha-turn",
            )
            platform.store.mark_delivered(
                conn, message_ids=[b_prop_msg, msg_id], hub_id="A", turn_id=turn_id
            )
            platform.store.add_challenge(
                conn,
                challenge_id="ch_001",
                run_id=run_id,
                message_id=msg_id,
                from_hub="B",
                target_proposal_id="proposal-A-01",
                target_version=1,
                claim="Overflow flag misses signed edge case",
                conditions="A=-128, B=-1",
                changes_judgement=True,
                evidence_ids=[],
                requested_check="run TB",
            )
            platform.store.add_evidence(
                conn,
                run_id=run_id,
                evidence_id="ev_001",
                hub_id="A",
                source_kind="dispatch",
                source_ref="req-001",
                status="verified",
                summary="iverilog TB passed 256 vectors",
                conditions="default params",
                path=None,
                sha256=None,
                detail={},
            )
        run = platform.store.run(run_id)
        snap = platform.scheduler._fallback_prompt(run, "DELTA_TURN_PROMPT", hub_id="A", purpose="exchange")
        self.assertIn("会话无损恢复 · 结构化状态快照", snap)
        self.assertIn("本席最新提案与立场", snap)
        self.assertIn("Carry-lookahead adder", snap)
        self.assertIn("他席现行提案摘要", snap)
        self.assertIn("Ripple-carry compact adder", snap)
        self.assertIn("Overflow flag misses signed edge case", snap)
        self.assertIn("ev_001 [verified]", snap)
        self.assertIn("Zero latches", snap)


class TelemetryAndThreeWayUsageTests(unittest.TestCase):
    def test_effective_model_mismatch_warning_and_agy_normalization(self):
        # Matching Antigravity normalized effort slug -> NO mismatch!
        self.assertIsNone(
            check_effective_model(
                {"adapter": "antigravity", "model": "gemini-4-neon-high", "reasoning": "xhigh"},
                "gemini-4-neon-xhigh",
                None,
            )
        )
        # Mismatched effort (requested xhigh, got low) -> mismatch warning!
        mm = check_effective_model(
            {"adapter": "antigravity", "model": "gemini-4-neon-high", "reasoning": "xhigh"},
            "gemini-4-neon-low",
            None,
        )
        self.assertIsNotNone(mm)
        self.assertIn("推理档不一致", mm["reason"])

        # Mismatched Codex model -> emits model_mismatch_warning and sets hub.detail["model_mismatch"]!
        tmp = temp_dir()
        cfg_path = write_config(tmp)
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(task_body="Check mismatch", profile="mock", limits={"hubs": ["A", "B"]})
        run_id = view["run"]["run_id"]
        with platform.store.tx() as conn:
            turn_id = platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                attempt=1,
                purpose="debate",
                input_message_ids=[],
                input_chars=10,
                prompt_sha256="p",
                route={"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "xhigh"},
            )
        hub = platform.store.hub(run_id, "A")
        hub["route"] = {"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "xhigh"}
        platform.scheduler._record_turn_telemetry(
            run_id,
            "A",
            turn_id,
            hub,
            TurnResult(
                ok=True,
                final_text="{}",
                effective_model="gpt-5-mini",
                effective_effort="low",
                thinking_excerpt="Inspecting timing constraints",
                tool_steps=[{"tool": "read_file", "target": "rtl/top.sv", "status": "completed"}],
            ),
        )
        fresh_hub = platform.store.hub(run_id, "A")
        self.assertEqual(fresh_hub["detail"]["effective_model"], "gpt-5-mini")
        self.assertIn("model_mismatch", fresh_hub["detail"])
        events = platform.store.events(run_id, types=["model_mismatch_warning"])
        self.assertEqual(len(events), 1)
        run_v = platform.scheduler.run_view(run_id)
        hub_a = next(h for h in run_v["hubs"] if h["hub_id"] == "A")
        self.assertEqual(hub_a["latest_progress"]["thinking_excerpt"], "Inspecting timing constraints")

    def test_three_way_usage_includes_task_review_and_repair_plus_optional_pricing(self):
        tmp = temp_dir()
        pricing = {
            "official-flash-high": {
                "currency": "CNY",
                "input_per_1m": 2.0,
                "output_per_1m": 8.0,
                "cache_read_per_1m": 0.5,
                "cache_write_per_1m": 2.0,
            }
        }
        cfg_path = write_config(tmp, pricing=pricing)
        platform = Platform(cfg_path)
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(
            task_body="Usage rollup",
            profile="mock",
            seat_routes={"A": "official-flash-high"},
            limits={"hubs": ["A", "B"]},
        )
        run_id = view["run"]["run_id"]

        # 1) Hub turn usage with thinking_tokens & cache_read_tokens on priced route.
        with platform.store.tx() as conn:
            t1 = platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                attempt=1,
                purpose="debate",
                input_message_ids=[],
                input_chars=100,
                prompt_sha256="x",
                route={"route_name": "official-flash-high"},
            )
            platform.store.finish_turn(
                conn,
                t1,
                state="completed",
                usage={
                    "source": "provider",
                    "input_tokens": 500_000,
                    "output_tokens": 100_000,
                    "cache_read_tokens": 500_000,
                    "cache_write_tokens": 0,
                    "thinking_tokens": 12_000,
                },
            )

        # 2) Fake ADMS dispatch directory containing:
        #    - native subagent worker (dsh events.jsonl)
        #    - TaskReview hub-review-1 (antigravity-neon, unpriced subscription!)
        #    - TaskReview hub-repair-abc (codex-sol-xhigh, unpriced subscription!)
        proj = tmp / "adms_proj"
        exec_dir = proj / "subagent-1" / "runs" / "20261206-120000-aaaa1111"
        exec_dir.mkdir(parents=True)
        (exec_dir / "adapter.json").write_text(json.dumps({"adapter": "dsh"}), encoding="utf-8")
        (exec_dir / "result.json").write_text(
            json.dumps({"adapter": "dsh", "provider": "deepseek-official", "model": "deepseek-flash"}),
            encoding="utf-8",
        )
        (exec_dir / "events.jsonl").write_text(
            json.dumps({"type": "status", "phase": "step_end", "usage": {"inputTokens": 200, "outputTokens": 50, "cacheReadTokens": 800, "thinkingTokens": 30}}) + "\n",
            encoding="utf-8",
        )
        rev_dir = exec_dir / "hub-review-1"
        rev_dir.mkdir()
        (rev_dir / "result.json").write_text(
            json.dumps({
                "route": {"route_name": "antigravity-neon", "adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high"},
                "usage": {"source": "provider", "input_tokens": 300, "output_tokens": 80, "cache_read_tokens": 700, "thinking_tokens": 40},
            }),
            encoding="utf-8",
        )
        rep_dir = proj / "subagent-1" / "runs" / "hub-repair-1234567890"
        rep_dir.mkdir()
        (rep_dir / "result.json").write_text(
            json.dumps({
                "route": {"route_name": "codex-sol-xhigh", "adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol"},
                "usage": {"source": "provider", "input_tokens": 400, "output_tokens": 90, "cache_read_tokens": 600, "thinking_tokens": 55},
            }),
            encoding="utf-8",
        )
        disp_workers = proj / "main" / "dispatches" / "disp-001" / "workers"
        disp_workers.mkdir(parents=True)
        (disp_workers / "w1.json").write_text(json.dumps({"execution": str(exec_dir)}), encoding="utf-8")

        with platform.store.tx() as conn:
            platform.store.create_dispatch(
                conn,
                request_key=f"{run_id}:common",
                run_id=run_id,
                hub_id="integration",
                purpose="branch_execution",
                state="collected",
                project_dir=str(proj),
                jobs_path=str(proj / "jobs.json"),
                jobs_sha256="jsha",
                request={},
            )
            platform.store.update_dispatch(conn, f"{run_id}:common", dispatch_id="disp-001")

        by_role = platform.scheduler.usage_by_role(run_id)
        # Hub: 500k in (¥1.0) + 100k out (¥0.8) + 500k cache_read (¥0.25) = ¥2.05, hit rate = 50.0%
        self.assertEqual(by_role["hub"]["thinking_tokens"], 12_000)
        self.assertEqual(by_role["hub"]["cache_hit_rate"], 50.0)
        self.assertEqual(by_role["hub"]["cost"]["status"], "estimated")
        self.assertAlmostEqual(by_role["hub"]["cost"]["by_currency"]["CNY"], 2.05, places=4)

        # Sub: 200+400=600 in, 50+90=140 out, 800+600=1400 cache_read, 30+55=85 thinking -> hit rate = 70.0%, unpriced
        self.assertEqual(by_role["sub"]["tokens"]["input_tokens"], 600)
        self.assertEqual(by_role["sub"]["tokens"]["output_tokens"], 140)
        self.assertEqual(by_role["sub"]["tokens"]["cache_read_tokens"], 1400)
        self.assertEqual(by_role["sub"]["tokens"]["thinking_tokens"], 85)
        self.assertEqual(by_role["sub"]["cache_hit_rate"], 70.0)
        self.assertEqual(by_role["sub"]["cost"]["status"], "unpriced")

        # Checker: hub-review-1 counted (300 in, 80 out, 700 cache_read, 40 thinking -> hit rate = 70.0%, unpriced)
        self.assertEqual(by_role["checker"]["tokens"]["input_tokens"], 300)
        self.assertEqual(by_role["checker"]["tokens"]["thinking_tokens"], 40)
        self.assertEqual(by_role["checker"]["cache_hit_rate"], 70.0)
        self.assertEqual(by_role["checker"]["cost"]["status"], "unpriced")


class DynamicCatalogAndUiTests(unittest.TestCase):
    def setUp(self):
        clear_catalog_cache()

    def tearDown(self):
        clear_catalog_cache()

    def test_catalog_discovery_fixes_neon_max_unlocks_codex_ultra_and_supports_dynamic_seats(self):
        tmp = temp_dir()
        codex_home = tmp / "codex_home"
        codex_home.mkdir()
        (codex_home / "models_cache.json").write_text(
            json.dumps({
                "models": [
                    {
                        "slug": "gpt-6.2-astra",
                        "display_name": "GPT 6.2 Astra",
                        "visibility": "list",
                        "default_reasoning_level": "high",
                        "supported_reasoning_levels": [{"effort": e} for e in ("low", "medium", "high", "xhigh", "max", "ultra")],
                    },
                    {
                        "slug": "gpt-6.1-terra",
                        "display_name": "GPT 6.1 Terra",
                        "visibility": "list",
                        "default_reasoning_level": "high",
                        "supported_reasoning_levels": [{"effort": e} for e in ("low", "medium", "high", "xhigh", "max", "ultra")],
                    },
                    {
                        "slug": "gpt-hidden",
                        "visibility": "hide",
                        "supported_reasoning_levels": [{"effort": "low"}],
                    },
                ]
            }),
            encoding="utf-8",
        )
        agy_models_stub = _make_stub(
            tmp / "stubs",
            "agy_models_probe",
            """
            import sys
            if "models" in sys.argv[1:]:
                print("gemini-4-neon-low\\tGemini 4 Neon (Low)")
                print("gemini-4-neon-medium\\tGemini 4 Neon (Medium)")
                print("gemini-4-neon-high\\tGemini 4 Neon (High)")
                print("gemini-4-neon-xhigh\\tGemini 4 Neon (XHigh)")
                print("gemini-4-carbon-high\\tGemini 4 Carbon (High)")
                print("gemini-4-hydrogen-high\\tGemini 4 Hydrogen (High)")
                print("gemini-4-hydrogen-xhigh\\tGemini 4 Hydrogen (XHigh)")
                print("claude-opus-5-5-high\\tClaude Opus 5.5 (High)")
                sys.exit(0)
            sys.exit(1)
            """,
        )
        cfg = load_config(ROOT / "config.example.json")
        cfg["codex"] = {"home": str(codex_home)}
        cfg["antigravity"] = {**(cfg.get("antigravity") or {}), "bin": str(agy_models_stub), "probe_models": True}

        cat = discover_catalog(cfg, force_refresh=True)
        self.assertTrue(cat["calibrated"]["codex"])
        self.assertTrue(cat["calibrated"]["antigravity"])
        dyn_names = {d["route_name"] for d in cat["dynamic_routes"]}
        self.assertIn("catalog:codex:gpt-6.1-terra", dyn_names)
        self.assertIn("catalog:antigravity:claude-opus-5-5", dyn_names)
        self.assertNotIn("catalog:codex:gpt-hidden", dyn_names)

        # Neon calibrated efforts do NOT include bogus "max"; Codex Astra DOES include "ultra".
        neon_efforts, neon_cal = catalog_reasoning_choices(cfg, cfg["routes"]["antigravity-neon"], catalog=cat)
        self.assertTrue(neon_cal)
        self.assertEqual(neon_efforts, ["low", "medium", "high", "xhigh"])
        astra_efforts, astra_cal = catalog_reasoning_choices(cfg, cfg["routes"]["codex-astra"], catalog=cat)
        self.assertTrue(astra_cal)
        self.assertIn("ultra", astra_efforts)

        # Anti-downgrade strict validation on TaskReview:
        # - Neon + max MUST be rejected!
        with self.assertRaises(ConfigError):
            resolve_task_review(cfg, {"route": "antigravity-neon", "reasoning": "max"})
        # - Astra + ultra MUST succeed!
        rev_ultra = resolve_task_review(cfg, {"route": "codex-astra", "reasoning": "ultra"})
        self.assertEqual(rev_ultra["reviewer"]["reasoning"], "ultra")

        # Dynamic catalog route on Hub seat + ultra effort succeeds!
        seats = resolve_seats(
            cfg,
            "official",
            {"A": {"route": "catalog:codex:gpt-6.1-terra", "reasoning": "ultra"}, "B": {"route": "antigravity-neon", "reasoning": "xhigh"}},
            ["A", "B"],
            cfg["routes"]["official-flash"],
        )
        self.assertEqual(seats["A"]["model"], "gpt-6.1-terra")
        self.assertEqual(seats["A"]["reasoning"], "ultra")
        self.assertTrue(seats["A"]["dynamic"])
        self.assertEqual(seats["B"]["reasoning"], "xhigh")

        # Unsupported effort on Hub seat MUST be rejected!
        with self.assertRaises(ConfigError):
            resolve_seats(
                cfg,
                "official",
                {"A": {"route": "antigravity-neon", "reasoning": "max"}},
                ["A", "B"],
                cfg["routes"]["official-flash"],
            )

    def test_dashboard_ui_renders_live_trace_mismatch_three_way_usage_and_dynamic_catalog(self):
        harness_js = r"""
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(process.argv[2], "utf8");
const elements = new Map();
class FakeNode {}
function makeNode(tag, attrs = {}) {
  const node = Object.assign(new FakeNode(), {
    tagName: tag.toUpperCase(),
    id: attrs.id || "",
    className: attrs.class || "",
    value: attrs.value !== undefined ? String(attrs.value) : "",
    textContent: "",
    title: "",
    disabled: false,
    hidden: false,
    open: false,
    dataset: {},
    children: [],
    _listeners: {},
    classList: {
      _set: new Set((attrs.class || "").split(/\s+/).filter(Boolean)),
      add(...c) { c.forEach((x) => this._set.add(x)); node.className = [...this._set].join(" "); },
      remove(...c) { c.forEach((x) => this._set.delete(x)); node.className = [...this._set].join(" "); },
      toggle(c, f) { if (f === undefined ? !this._set.has(c) : f) this._set.add(c); else this._set.delete(c); },
      contains(c) { return this._set.has(c); },
    },
    setAttribute(k, v) { if (k === "class") node.className = String(v); else if (k === "value") node.value = String(v); else if (k === "open") node.open = true; else if (k.startsWith("data-")) node.dataset[k.slice(5)] = String(v); else node[k] = v; },
    set innerHTML(v) { if (!v) node.children = []; },
    addEventListener(ev, fn) { (node._listeners[ev] ||= []).push(fn); },
    append(...items) {
      for (const it of items) {
        const child = typeof it === "string" ? { textContent: it } : it;
        node.children.push(child);
        if (child && child.tagName === "OPTION" && node.value === "" && node.children.length === 1) node.value = child.value;
      }
    },
    replaceChildren(...items) { node.children = []; node.append(...items); },
    querySelector(sel) {
      if (sel === ".seat-route") return node.children.find((c) => c.className && c.className.includes("seat-route"));
      if (sel === ".seat-effort") return node.children.find((c) => c.className && c.className.includes("seat-effort"));
      return null;
    },
  });
  return node;
}
function getEl(id) { if (!elements.has(id)) elements.set(id, makeNode("DIV", { id })); return elements.get(id); }
function collectText(node) {
  if (!node) return "";
  if (typeof node === "string") return node;
  return [node.textContent || "", ...(node.children || []).map(collectText)].join(" ");
}
let refreshCalls = 0;
const mockMeta = {
  profiles: ["official"],
  routes: { "official-flash-high": { adapter: "dsh", provider: "deepseek-official", model: "deepseek-flash", reasoning: "high" } },
  adapter_labels: { dsh: "DSH", codex: "Codex" },
  seat_defaults: { official: { hub: "official-flash-high", seats: {} } },
  sub_defaults: { official: "official-flash-high" },
  adms_sub_routes: [{ route: "official-flash-high", label: "DeepSeek Flash · DSH · high", default: true }],
  reasoning_choices: { "official-flash-high": ["low", "high", "max"], "catalog:codex:gpt-6.1-terra": ["high", "xhigh", "ultra"] },
  reasoning_calibrated: { "official-flash-high": true, "catalog:codex:gpt-6.1-terra": true },
  model_catalog: {
    calibrated: { codex: true, dsh: true },
    dynamic_routes: [{ route_name: "catalog:codex:gpt-6.1-terra", adapter: "codex", provider: "codex-local", model: "gpt-6.1-terra", base_model: "gpt-6.1-terra", display_name: "GPT 6.1 Terra", efforts: ["high", "xhigh", "ultra"], default_effort: "high", calibrated: true }],
  },
  preflight: { adapters: { dsh: { available: true, backend: "dsh" }, codex: { available: true, backend: "codex-cli" } }, routes: { "official-flash-high": { available: true, backend: "dsh" } } },
  adms: { multi_py_present: true },
};
const sandbox = {
  console, setTimeout, clearTimeout, setInterval: () => 0, clearInterval: () => {}, URLSearchParams, Map, Set, Object, Array, JSON, Date, Math, Promise, Error, Node: FakeNode,
  window: { location: { hash: "" }, addEventListener() {}, confirm: () => true, alert() {} },
  location: { hash: "" },
  document: { getElementById: getEl, querySelector: () => null, querySelectorAll: () => [], createElement: (t) => makeNode(t), createTextNode: (t) => ({ textContent: String(t) }) },
  EventSource: function() { this.close = () => {}; },
  fetch: async (url) => {
    if (url.includes("/api/meta?refresh=1")) { refreshCalls += 1; return { ok: true, status: 200, text: async () => JSON.stringify(mockMeta) }; }
    if (url === "/api/meta") return { ok: true, status: 200, text: async () => JSON.stringify(mockMeta) };
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true, runs: [] }) };
  },
};
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(appCode + "\n;globalThis.__exp = { renderHubs, renderDispatches, renderUsage, openNewRun, refreshModelCatalog };", sandbox);

(async () => {
  // 1) renderHubs: effective model + mismatch banner + thinking excerpt + tool steps + expandable trajectory!
  sandbox.__exp.renderHubs({
    phase: "running",
    hubs: [{
      hub_id: "A", status: "ready", rounds_completed: 2, pending_messages: 0, delivered_messages: 1, processed_messages: 1, skipped_messages: 0,
      workdir: "/tmp/a", busy: true, turn_id: "t1",
      route: { provider: "codex-local", model: "gpt-6.2-sol", adapter: "codex", reasoning: "xhigh" },
      detail: { effective_model: "gpt-5-mini", model_mismatch: { reason: "模型不一致：请求 gpt-6.2-sol，实际生效 gpt-5-mini" } },
      progress: {
        phase: "waiting_tool", tool_calls: 4, last_tool: "read_file",
        thinking_excerpt: "Verifying CDC synchronizer reset depth",
        tool_steps: [
          { tool: "rg", target: "always_ff", status: "completed" },
          { tool: "read_file", target: "rtl/sync.sv", status: "completed" },
          { tool: "iverilog", target: "tb.sv", status: "completed" },
          { tool: "read_file", target: "rtl/top.sv", status: "running" },
        ],
      },
    }],
  });
  const hubsText = collectText(getEl("hubs"));
  if (!hubsText.includes("gpt-5-mini")) throw new Error("missing effective model: " + hubsText);
  if (!hubsText.includes("实际模型/档位偏离请求")) throw new Error("missing mismatch alert: " + hubsText);
  if (!hubsText.includes("Verifying CDC synchronizer")) throw new Error("missing thinking excerpt: " + hubsText);
  if (!hubsText.includes("展开本轮轨迹（4 个工具步）")) throw new Error("missing expandable trace: " + hubsText);

  // 2) renderDispatches: live TaskReview thinking/tool line
  sandbox.__exp.renderDispatches({
    dispatches: [{
      request_key: "r1:common", hub_id: "integration", purpose: "branch_execution", state: "launched", dispatch_id: "d1",
      progress: { raw_phase: "hub_task_review", task_id: "common-task-1", review_round: 2, model: "gemini-4-neon-high", tool: "read_file", thinking_excerpt: "Checking TB assertion coverage" },
    }],
  });
  const dispText = collectText(getEl("dispatch-body"));
  if (!dispText.includes("Checking TB assertion coverage")) throw new Error("dispatch live thinking missing: " + dispText);

  // 3) renderUsage: 3-way table + cache hit rate + estimated vs unpriced
  sandbox.__exp.renderUsage({
    usage: { per_hub: { A: { turns: 1, input_tokens: 100, output_tokens: 20, thinking_tokens: 10, cache_read_tokens: 100, cache_write_tokens: 0, unknown_usage_turns: 0 } }, totals: { turns: 1, input_tokens: 100, output_tokens: 20, thinking_tokens: 10, cache_read_tokens: 100, unknown_usage_turns: 0 }, delivery: { full_chars: 100, delivered_chars: 50, rows: 1 } },
    usage_by_role: {
      hub: { turns: 1, input_tokens: 100, output_tokens: 20, thinking_tokens: 10, cache_read_tokens: 100, cache_write_tokens: 0, cache_hit_rate: 50.0, cost: { status: "estimated", by_currency: { CNY: 2.05 } } },
      sub: { tool_calls: 3, tokens: { input_tokens: 50, output_tokens: 10, thinking_tokens: 5, cache_read_tokens: 150, cache_write_tokens: 0 }, cache_hit_rate: 75.0, cost: { status: "unpriced", by_currency: {} } },
      checker: { checker_calls: 1, tokens: { input_tokens: 40, output_tokens: 12, thinking_tokens: 8, cache_read_tokens: 60, cache_write_tokens: 0 }, cache_hit_rate: 60.0, cost: { status: "unpriced", by_currency: {} } },
    },
  });
  const usageText = collectText(getEl("usage-body"));
  if (!usageText.includes("三路统一用量") || !usageText.includes("50.0%") || !usageText.includes("¥2.0500") || !usageText.includes("订阅/未配价")) {
    throw new Error("3-way usage render incomplete: " + usageText);
  }

  // 4) Dynamic catalog optgroup + refreshModelCatalog button
  getEl("f-seat-count").value = "2";
  getEl("f-profile").value = "official";
  await sandbox.__exp.openNewRun();
  const seatsText = collectText(getEl("f-seats"));
  if (!seatsText.includes("GPT 6.1 Terra")) throw new Error("dynamic catalog option missing: " + seatsText);
  await sandbox.__exp.refreshModelCatalog();
  if (refreshCalls !== 1) throw new Error("refreshModelCatalog did not call /api/meta?refresh=1");
  console.log("V8_UI_OK");
})().catch((e) => { console.error(e); process.exit(1); });
"""
        tmp = temp_dir()
        script = tmp / "v8_ui_test.js"
        script.write_text(harness_js, encoding="utf-8")
        proc = subprocess.run(
            ["node", str(script), str(ROOT / "multi_hub" / "static" / "app.js")],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, f"node UI test failed:\n{proc.stdout}\n{proc.stderr}")
        self.assertIn("V8_UI_OK", proc.stdout)


class CodexV8ReviewFixesTests(unittest.TestCase):
    def setUp(self):
        clear_catalog_cache()

    def test_p1_1_codex_and_antigravity_do_not_replay_after_tool_started(self):
        tmp = temp_dir()
        workdir = tmp / "ws"
        workdir.mkdir()
        codex_calls = tmp / "codex_calls.txt"
        codex_stub = _make_stub(
            tmp / "stubs",
            "codex_tool_started_stub",
            f"""
            import json, pathlib, sys
            p = pathlib.Path({str(codex_calls)!r})
            n = int(p.read_text()) + 1 if p.exists() else 1
            p.write_text(str(n))
            _ = sys.stdin.read()
            print(json.dumps({{"type": "thread.started", "thread_id": "thr-in-flight"}}))
            print(json.dumps({{"type": "item.started", "item": {{"type": "command_execution", "command": "echo side-effect > out.txt"}}}}))
            print(json.dumps({{"type": "turn.failed", "error": {{"message": "session not found after tool start"}}}}))
            sys.exit(1)
            """,
        )
        codex_adapter = CodexAdapter(
            {"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "high"},
            {"bin": str(codex_stub)},
            "workspace-write",
        )
        r_codex = codex_adapter.run(
            TurnRequest(
                run_id="r1",
                hub_id="A",
                purpose="exchange",
                prompt="DELTA",
                fallback_prompt="SNAPSHOT",
                session_id="thr-in-flight",
                workdir=str(workdir),
                timeout_seconds=30,
                route={"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-sol", "reasoning": "high"},
            )
        )
        self.assertFalse(r_codex.ok)
        self.assertFalse(r_codex.session_replaced)
        self.assertTrue(r_codex.tool_started)
        self.assertEqual(r_codex.tool_results, [])
        self.assertEqual(int(codex_calls.read_text()), 1)
        self.assertTrue(any("tool activity had already started" in note for note in r_codex.notes))

        agy_calls = tmp / "agy_calls.txt"
        agy_stub = _make_stub(
            tmp / "stubs",
            "agy_tool_started_stub",
            f"""
            import json, pathlib, sys
            p = pathlib.Path({str(agy_calls)!r})
            n = int(p.read_text()) + 1 if p.exists() else 1
            p.write_text(str(n))
            _ = sys.stdin.read()
            print(json.dumps({{"event": "init", "init": {{"conversation_id": "conv-in-flight", "model": "gemini-4-neon-high"}}}}))
            print(json.dumps({{"event": "step_update", "step_update": {{"step_type": "tool", "step_index": 0, "state": "RUNNING", "tool_name": "write_file", "tool_info": {{"input": {{"path": "out.txt"}}}}}}}}))
            print(json.dumps({{"event": "result", "result": {{"conversation_id": "conv-in-flight", "status": "ERROR", "error": "conversation not found"}}}}))
            sys.exit(1)
            """,
        )
        agy_adapter = AntigravityAdapter(
            {"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high", "backend": "cli"},
            {"bin": str(agy_stub), "backend": "cli"},
            "workspace-write",
        )
        r_agy = agy_adapter.run(
            TurnRequest(
                run_id="r1",
                hub_id="B",
                purpose="exchange",
                prompt="DELTA",
                fallback_prompt="SNAPSHOT",
                session_id="conv-in-flight",
                workdir=str(workdir),
                timeout_seconds=30,
                route={"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high", "backend": "cli"},
            )
        )
        self.assertFalse(r_agy.ok)
        self.assertFalse(r_agy.session_replaced)
        self.assertTrue(r_agy.tool_started)
        self.assertEqual(r_agy.tool_results, [])
        self.assertEqual(int(agy_calls.read_text()), 1)
        self.assertTrue(any("tool activity had already started" in note for note in r_agy.notes))

    def test_p1_2_agy_session_rebuild_separates_attempt_logs_and_recovers_after_restart(self):
        tmp = temp_dir()
        workdir = tmp / "ws"
        workdir.mkdir()
        proposal_json = json.dumps(
            {
                "actions": [
                    {
                        "kind": "proposal",
                        "title": "Recovered AGY Proposal",
                        "approach": "Clean post-rebuild approach",
                        "assumptions": ["none"],
                        "verification": "tb",
                        "card": {"headline": "Recovered AGY Proposal"},
                    }
                ]
            },
            ensure_ascii=False,
        )
        agy_stub = _make_stub(
            tmp / "stubs",
            "agy_rebuild_log_stub",
            f"""
            import json, sys
            _ = sys.stdin.read()
            if "--conversation" in sys.argv:
                print(json.dumps({{"event": "init", "init": {{"conversation_id": "stale-conv", "model": "gemini-4-neon-high"}}}}))
                print(json.dumps({{"event": "result", "result": {{"conversation_id": "stale-conv", "status": "ERROR", "error": "conversation not found"}}}}))
                sys.exit(1)
            print(json.dumps({{"event": "init", "init": {{"conversation_id": "fresh-conv-9", "model": "gemini-4-neon-high"}}}}))
            print(json.dumps({{"event": "result", "result": {{"conversation_id": "fresh-conv-9", "model": "gemini-4-neon-high", "status": "SUCCESS", "response": {proposal_json!r}}}}}))
            sys.exit(0)
            """,
        )
        log_path = tmp / "turn_001.jsonl"
        agy_adapter = AntigravityAdapter(
            {"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high", "backend": "cli"},
            {"bin": str(agy_stub), "backend": "cli"},
            "workspace-write",
        )
        res = agy_adapter.run(
            TurnRequest(
                run_id="r-log",
                hub_id="A",
                purpose="explore",
                prompt="Draft",
                fallback_prompt="Draft with snapshot",
                session_id="stale-conv",
                workdir=str(workdir),
                timeout_seconds=30,
                route={"adapter": "antigravity", "provider": "antigravity", "model": "gemini-4-neon-high", "backend": "cli"},
                event_log=log_path,
            )
        )
        self.assertTrue(res.ok, res.error)
        self.assertTrue(res.session_replaced)
        self.assertEqual(res.session_id, "fresh-conv-9")
        # Attempt 1 archived separately; current event_log contains ONLY attempt 2.
        archived = tmp / "turn_001.attempt-1.jsonl"
        self.assertTrue(archived.is_file())
        self.assertIn("conversation not found", archived.read_text(encoding="utf-8"))
        self.assertNotIn("conversation not found", log_path.read_text(encoding="utf-8"))
        self.assertTrue(parse_antigravity_events(log_path.read_text(encoding="utf-8")).ok)

        # Even if a legacy concatenated log has attempt-1 error + attempt-2 success in one file,
        # Hub restart recovery slices to the latest attempt and commits cleanly!
        combined = archived.read_text(encoding="utf-8") + log_path.read_text(encoding="utf-8")
        hub_dir = tmp / "hub"
        hub_dir.mkdir()
        platform = Platform(write_config(hub_dir))
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(task_body="Restart AGY test", profile="mock", limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        with platform.store.tx() as conn:
            platform.store.set_phase(conn, run_id, "exploring")
            turn_id = platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="explore",
                route={"adapter": "antigravity", "model": "gemini-4-neon-high", "reasoning": "high"},
                input_message_ids=[],
                input_chars=10,
                prompt_sha256="sha-agy",
            )
            platform.store.update_hub(conn, run_id, "A", status="running")
        platform.scheduler._turn_event_log(run_id, turn_id).write_text(combined, encoding="utf-8")
        self.assertTrue(platform.scheduler._commit_recovered_turn(platform.store.run(run_id), platform.store.turn(turn_id)))
        self.assertEqual(platform.store.turn(turn_id)["state"], "committed")
        self.assertEqual(platform.store.hub(run_id, "A")["session_id"], "fresh-conv-9")
        self.assertEqual(len(platform.store.proposals(run_id)), 1)

        # Also verify unfinished attempt 2 after failed attempt 1 is NOT mistaken for terminal.
        incomplete_attempt2 = archived.read_text(encoding="utf-8") + json.dumps(
            {"event": "init", "init": {"conversation_id": "fresh-conv-10", "model": "gemini-4-neon-high"}}
        ) + "\n"
        self.assertFalse(_has_terminal_event("antigravity", incomplete_attempt2))
        self.assertNotIn("conversation not found", _latest_attempt_log("antigravity", incomplete_attempt2))

    def test_p1_3_fallback_prompt_enforces_round1_isolation_and_delivery_permissions(self):
        tmp = temp_dir()
        platform = Platform(write_config(tmp))
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(
            task_body="Design cache controller",
            constraints=["Single-cycle hit"],
            profile="mock",
            limits={"workflow": "branched", "hubs": ["A", "B", "C"]},
        )
        run_id = view["run"]["run_id"]
        with platform.store.tx() as conn:
            platform.store.set_phase(conn, run_id, "exploring")
            platform.store.update_hub(conn, run_id, "B", submitted_first_draft=1)
            platform.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id="proposal-B-01",
                version=1,
                hub_id="B",
                title="Secret B Draft",
                approach="Write-back cache by B",
                assumptions=[],
                verification="sim",
                evidence_ids=[],
                cites=[],
                status="active",
                sha256="sha-b1",
            )
            platform.store.add_evidence(
                conn,
                run_id=run_id,
                evidence_id="ev-b-1",
                hub_id="B",
                source_kind="hub",
                source_ref="t1",
                status="reported",
                summary="B private measurement",
                conditions="",
                path=None,
                sha256=None,
                detail={},
            )
        # Round 1: Seat A has NOT submitted first draft -> MUST NOT see Seat B's draft or evidence!
        run_exploring = platform.store.run(run_id)
        snap_r1 = platform.scheduler._fallback_prompt(run_exploring, "EXPLORE_PROMPT", hub_id="A", purpose="explore")
        self.assertNotIn("Secret B Draft", snap_r1)
        self.assertNotIn("Write-back cache by B", snap_r1)
        self.assertNotIn("B private measurement", snap_r1)
        # Even without explicit purpose arg, unsubmitted hub A MUST stay isolated.
        snap_r1_default = platform.scheduler._fallback_prompt(run_exploring, "EXPLORE_PROMPT", hub_id="A")
        self.assertNotIn("Write-back cache by B", snap_r1_default)

        # Move to exchanging with A submitted; deliver ONLY B v1 to A (NOT B v2, NOT C's challenge to B).
        with platform.store.tx() as conn:
            platform.store.set_phase(conn, run_id, "exchanging")
            platform.store.update_hub(conn, run_id, "A", submitted_first_draft=1)
            platform.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id="proposal-B-01",
                version=2,
                hub_id="B",
                title="Undelivered B v2",
                approach="Undelivered v2 architecture",
                assumptions=[],
                verification="sim",
                evidence_ids=[],
                cites=[],
                status="active",
                sha256="sha-b2",
            )
            b_v1_msg, _ = platform.store.add_message(
                conn,
                run_id=run_id,
                kind="proposal",
                from_hub="B",
                to=["A"],
                payload={"proposal_id": "proposal-B-01", "version": 1},
            )
            c_only_b_msg, _ = platform.store.add_message(
                conn,
                run_id=run_id,
                kind="challenge",
                from_hub="C",
                to=["B"],
                payload={"claim": "C private challenge to B"},
            )
            platform.store.add_challenge(
                conn,
                challenge_id="ch-c-to-b",
                run_id=run_id,
                message_id=c_only_b_msg,
                from_hub="C",
                target_proposal_id="proposal-B-01",
                target_version=1,
                claim="C private challenge to B",
                conditions="",
                changes_judgement=True,
                evidence_ids=[],
                requested_check="check",
            )
            t_a = platform.store.create_turn(
                conn,
                run_id=run_id,
                hub_id="A",
                purpose="exchange",
                route={"adapter": "mock"},
                input_message_ids=[b_v1_msg],
                input_chars=10,
                prompt_sha256="sha-ta",
            )
            platform.store.mark_delivered(conn, message_ids=[b_v1_msg], hub_id="A", turn_id=t_a)
        run_exch = platform.store.run(run_id)
        snap_ex = platform.scheduler._fallback_prompt(run_exch, "EXCHANGE_PROMPT", hub_id="A", purpose="exchange")
        self.assertIn("Write-back cache by B", snap_ex)
        self.assertNotIn("Undelivered v2 architecture", snap_ex)
        self.assertNotIn("C private challenge to B", snap_ex)

    def test_p1_4_reviewer_downgrade_blocks_pass_and_agy_result_model_overrides_init(self):
        # 1) AGY parser MUST let final `result.model` override earlier `init.model`.
        agy_ndjson = "\n".join(
            [
                json.dumps({"event": "init", "init": {"conversation_id": "c-1", "model": "gemini-4-neon-high"}}),
                json.dumps(
                    {
                        "event": "result",
                        "result": {
                            "conversation_id": "c-1",
                            "model": "gemini-4-hydrogen-low",
                            "status": "SUCCESS",
                            "response": json.dumps({"verdict": "pass", "reason": "ok", "findings": []}),
                        },
                    }
                ),
            ]
        )
        parsed_turn = parse_antigravity_events(agy_ndjson)
        self.assertTrue(parsed_turn.ok)
        self.assertEqual(parsed_turn.effective_model, "gemini-4-hydrogen-low")

        # 2) TaskReview.review MUST reject pass when actual model/effort downgraded from Neon High -> Hydrogen Low.
        tmp = temp_dir()
        cfg_path = write_config(tmp)
        root = tmp / "adms_proj"
        ws = root / "subagent-1"
        exec_dir = ws / "runs" / "exec-1"
        exec_dir.mkdir(parents=True)
        run_dir = tmp / "run_dir"
        run_dir.mkdir()
        reviewer_route = {
            "route_name": "antigravity-neon",
            "adapter": "antigravity",
            "provider": "antigravity",
            "model": "gemini-4-neon-high",
            "reasoning": "high",
            "backend": "cli",
        }
        job = {
            "id": "task-1",
            "task": "Implement adder",
            "acceptance": ["Tests pass"],
            "hub_review": {
                "run_dir": str(run_dir),
                "plan": "Signed plan",
                "reviewer": reviewer_route,
                "takeover": reviewer_route,
                "fallback": reviewer_route,
                "primary_rounds": 3,
            },
        }
        events: list[dict] = []
        with patch.dict(os.environ, {"MULTI_HUB_REVIEW_CONFIG": str(cfg_path)}):
            tr = TaskReview(job, root, lambda _r, _w, phase, **kw: events.append({"phase": phase, **kw}))
            with patch.object(tr, "_turn", return_value=parsed_turn):
                receipt = tr.review(
                    {"workspace": str(ws), "execution": str(exec_dir), "final": "done"},
                    {"checks": []},
                    revision=0,
                )
        self.assertFalse(receipt["valid"])
        self.assertEqual(receipt["status"], "failed")
        self.assertFalse(receipt["verdict"]["approved"])
        self.assertEqual(receipt["requested_route"]["model"], "gemini-4-neon-high")
        self.assertEqual(receipt["effective_model"], "gemini-4-hydrogen-low")
        self.assertIsNotNone(receipt["model_mismatch"])
        disk_receipt = json.loads((pathlib.Path(receipt["execution"]) / "result.json").read_text(encoding="utf-8"))
        self.assertFalse(disk_receipt["verdict"]["approved"])
        self.assertEqual(disk_receipt["effective_model"], "gemini-4-hydrogen-low")
        self.assertEqual(disk_receipt["requested_route"]["model"], "gemini-4-neon-high")
        decided = [e for e in events if e["phase"] == "hub_review_decided"]
        self.assertEqual(len(decided), 1)
        self.assertEqual(decided[0]["outcome"], "model_mismatch")

    def test_p2_5_voting_fallback_prompt_reads_ballot_vote_by_current_docket_hash(self):
        tmp = temp_dir()
        platform = Platform(write_config(tmp))
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(
            task_body="Vote test",
            constraints=["Low power"],
            profile="mock",
            limits={"workflow": "branched", "hubs": ["A", "B"]},
        )
        run_id = view["run"]["run_id"]
        docket_sha = "docket-sha-current-123456"
        docket = {
            "sha256": docket_sha,
            "seats": ["A", "B"],
            "constraints": ["Low power"],
            "goal": None,
            "proposals": [
                {
                    "proposal_id": "proposal-A-01",
                    "version": 1,
                    "hub_id": "A",
                    "title": "CLA",
                    "approach": "Fast CLA",
                    "status": "active",
                    "eligible": True,
                },
                {
                    "proposal_id": "proposal-B-01",
                    "version": 1,
                    "hub_id": "B",
                    "title": "RCA",
                    "approach": "Compact RCA",
                    "status": "active",
                    "eligible": True,
                },
            ],
            "evidence": [],
        }
        with platform.store.tx() as conn:
            platform.store.set_phase(conn, run_id, "voting")
            platform.store.update_hub(conn, run_id, "A", submitted_first_draft=1)
            platform.store.update_hub(conn, run_id, "B", submitted_first_draft=1)
            platform.store.add_message(
                conn, run_id=run_id, kind="ballot_open", from_hub=None, to=[], payload=docket
            )
            # Stale docket vote (MUST be ignored!)
            platform.store.add_message(
                conn,
                run_id=run_id,
                kind="ballot_vote",
                from_hub="A",
                to=[],
                payload={
                    "docket_sha256": "stale-docket-old",
                    "votes": [
                        {
                            "proposal_id": "proposal-B-01",
                            "version": 1,
                            "verdict": "object",
                            "reason": "STALE_REASON_SHOULD_NOT_APPEAR",
                            "evidence_ids": [],
                        }
                    ],
                },
            )
            # Real vote on current docket hash
            platform.store.add_message(
                conn,
                run_id=run_id,
                kind="ballot_vote",
                from_hub="A",
                to=[],
                payload={
                    "docket_sha256": docket_sha,
                    "votes": [
                        {
                            "proposal_id": "proposal-A-01",
                            "version": 1,
                            "verdict": "support",
                            "reason": "CLA 满足时序收敛且无锁存器",
                            "evidence_ids": ["ev-1"],
                        }
                    ],
                },
            )
        run = platform.store.run(run_id)
        snap = platform.scheduler._fallback_prompt(run, "VOTE_PROMPT", hub_id="A", purpose="vote")
        self.assertIn(docket_sha[:12], snap)
        self.assertIn("proposal-A-01@1 [support]", snap)
        self.assertIn("CLA 满足时序收敛且无锁存器", snap)
        self.assertIn("剩余待投项：proposal-B-01@1", snap)
        self.assertNotIn("STALE_REASON_SHOULD_NOT_APPEAR", snap)

    def test_p2_6_default_and_preset_string_routes_enforce_calibrated_effort_validation(self):
        tmp = temp_dir()
        codex_home = tmp / "codex_home"
        codex_home.mkdir()
        (codex_home / "models_cache.json").write_text(
            json.dumps(
                {
                    "models": [
                        {
                            "slug": "gpt-6.2-sol",
                            "display_name": "GPT 6.2 Sol",
                            "visibility": "list",
                            "default_reasoning_level": "high",
                            "supported_reasoning_levels": [{"effort": "high"}],
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        cfg = load_config(ROOT / "config.example.json")
        cfg["codex"] = {"home": str(codex_home)}
        cfg["routes"]["codex-sol-xhigh-bad"] = {
            **cfg["routes"]["codex-sol"],
            "reasoning": "xhigh",
        }
        cfg["profiles"]["strict_bad_default"] = {
            "hub": "codex-sol-xhigh-bad",
            "sub": "codex-sol",
            "checker": "codex-sol",
        }
        cfg["profiles"]["strict_bad_seat"] = {
            "hub": "codex-sol",
            "sub": "codex-sol",
            "checker": "codex-sol",
            "seats": {"B": "codex-sol-xhigh-bad"},
        }
        bad_default = {**cfg["routes"]["codex-sol-xhigh-bad"], "route_name": "codex-sol-xhigh-bad"}

        # 1) Default route (no seat override) MUST reject xhigh!
        with self.assertRaises(ConfigError):
            resolve_seats(cfg, "official", None, ["A"], bad_default)
        # 2) Explicit string seat override MUST reject xhigh!
        with self.assertRaises(ConfigError):
            resolve_seats(cfg, "official", {"A": "codex-sol-xhigh-bad"}, ["A"], cfg["routes"]["codex-sol"])
        # 3) Profile-configured string seat MUST reject xhigh!
        with self.assertRaises(ConfigError):
            resolve_seats(cfg, "strict_bad_seat", None, ["A", "B"], cfg["routes"]["codex-sol"])
        # 4) Dict override without explicit reasoning key MUST still reject route's invalid default!
        with self.assertRaises(ConfigError):
            resolve_seats(cfg, "official", {"A": {"route": "codex-sol-xhigh-bad"}}, ["A"], cfg["routes"]["codex-sol"])
        # 5) resolve_profile and resolve_sub_route MUST reject invalid preset effort!
        with self.assertRaises(ConfigError):
            resolve_profile(cfg, "strict_bad_default")
        with self.assertRaises(ConfigError):
            resolve_sub_route(cfg, "official", "codex-sol-xhigh-bad", cfg["routes"]["codex-sol"])
        # 6) Valid high effort succeeds cleanly!
        ok_seats = resolve_seats(cfg, "official", None, ["A"], {**cfg["routes"]["codex-sol"], "route_name": "codex-sol"})
        self.assertEqual(ok_seats["A"]["reasoning"], "high")
        self.assertTrue(ok_seats["A"]["calibrated"])


if __name__ == "__main__":
    unittest.main()
