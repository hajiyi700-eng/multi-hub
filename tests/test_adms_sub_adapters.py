"""Tests for ADMS 3-model subagent support (DeepSeek Flash / Gemini Hydrogen / Codex Sol)
and Hub-level sub model selection (defaulting to DeepSeek Flash with high reasoning).
"""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

from harness import Platform, SKILL_DIR, temp_dir, write_config

from multi_hub.__main__ import build_parser
from multi_hub.adapter_registry import sub_uses_adms
from multi_hub.adms_bridge import D_COLLECTED, AdmsBridge, dispatch_usage
from multi_hub.config import (
    DEFAULT_CONFIG,
    ConfigError,
    adms_sub_choices,
    load_config,
    resolve_profile,
    resolve_route,
    resolve_sub_route,
)
from multi_hub.mcp_server import TOOLS as MCP_TOOLS
from multi_hub.scheduler import Scheduler
from multi_hub.store import Store

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]


def _load_adms_multi():
    tools_dir = str(SKILL_DIR / "tools")
    if tools_dir not in sys.path:
        sys.path.insert(0, tools_dir)
    spec = importlib.util.spec_from_file_location("adms_multi_test_mod", SKILL_DIR / "tools" / "multi.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class AdmsMultiSubRoutesUnitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.multi = _load_adms_multi()

    def test_validate_route_and_adapter_matrix(self):
        m = self.multi
        self.assertEqual(set(m.SUB_ADAPTERS), {"dsh", "mock", "antigravity", "codex"})
        self.assertEqual(m.DEFAULT_SUB_ADAPTER, "dsh")

        # All 3 built-in subagent routes resolve to high reasoning.
        self.assertEqual(m.validate_route("deepseek-official", "deepseek-flash", "subagent", adapter="dsh"), "high")
        self.assertEqual(m.validate_route("antigravity", "gemini-4-hydrogen-high", "subagent", adapter="antigravity"), "high")
        self.assertEqual(m.validate_route("antigravity", "gemini-4-hydrogen", "subagent", adapter="antigravity"), "high")
        self.assertEqual(m.validate_route("codex-local", "gpt-6.2-sol", "subagent", adapter="codex"), "high")

        # Adapter inference when adapter omitted.
        self.assertEqual(m.infer_sub_adapter("deepseek-official", "deepseek-flash", None), "dsh")
        self.assertEqual(m.infer_sub_adapter("antigravity", "gemini-4-hydrogen-high", None), "antigravity")
        self.assertEqual(m.infer_sub_adapter("antigravity", "gemini-4-hydrogen", None), "antigravity")
        self.assertEqual(m.infer_sub_adapter("codex-local", "gpt-6.2-sol", None), "codex")

        # Mismatched adapter/route combinations are rejected.
        with self.assertRaises(ValueError):
            m.validate_route("deepseek-official", "deepseek-flash", "subagent", adapter="antigravity")
        with self.assertRaises(ValueError):
            m.validate_route("deepseek-official", "deepseek-flash", "subagent", adapter="codex")
        with self.assertRaises(ValueError):
            m.validate_route("antigravity", "gemini-4-hydrogen-high", "subagent", adapter="dsh")
        with self.assertRaises(ValueError):
            m.validate_route("codex-local", "gpt-6.2-sol", "subagent", adapter="dsh")
        with self.assertRaises(ValueError):
            m.validate_route("antigravity", "gemini-4-neon-high", "subagent", adapter="antigravity")
        with self.assertRaises(ValueError):
            m.validate_route("codex-local", "gpt-6.2-astra", "subagent", adapter="codex")

        # Checker and planner remain strictly pinned to DeepSeek Flash on dsh (max).
        self.assertEqual(m.validate_route("deepseek-official", "deepseek-flash", "checker", adapter="dsh"), "max")
        self.assertEqual(m.validate_route("deepseek-official", "deepseek-flash", "planner", adapter="dsh"), "max")
        for role in ("checker", "planner"):
            with self.assertRaises(ValueError):
                m.validate_route("antigravity", "gemini-4-hydrogen-high", role, adapter="antigravity")
            with self.assertRaises(ValueError):
                m.validate_route("codex-local", "gpt-6.2-sol", role, adapter="codex")
            with self.assertRaises(ValueError):
                m.validate_route("deepseek-official", "deepseek-flash", role, adapter="codex")

    def test_preflight_region_accepts_three_sub_models_and_rejects_mismatch(self):
        m = self.multi
        tmp = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(prefix="adms-pre-", ignore_cleanup_errors=True)))
        jobs = [
            {"task": "flash task", "provider": "deepseek-official", "model": "deepseek-flash", "adapter": "dsh", "acceptance": ["done"]},
            {"task": "hydrogen task", "provider": "antigravity", "model": "gemini-4-hydrogen-high", "adapter": "antigravity", "acceptance": ["done"]},
            {"task": "sol task", "provider": "codex-local", "model": "gpt-6.2-sol", "adapter": "codex", "acceptance": ["done"]},
            {"task": "inferred hydrogen", "provider": "antigravity", "model": "gemini-4-hydrogen", "acceptance": ["done"]},
            {"task": "inferred sol", "provider": "codex-local", "model": "gpt-6.2-sol", "acceptance": ["done"]},
        ]
        report = m.preflight_region(tmp, jobs, 1, batch=jobs)
        self.assertTrue(report["verdict"]["approved"], report)
        self.assertEqual(report["verdict"]["issues"], [], report)

        bad = [{"task": "mismatch", "provider": "codex-local", "model": "gpt-6.2-sol", "adapter": "dsh", "acceptance": ["done"]}]
        bad_report = m.preflight_region(tmp, bad, 1, batch=bad)
        self.assertFalse(bad_report["verdict"]["approved"], bad_report)
        self.assertTrue(bad_report["verdict"]["issues"], "mismatched adapter must fail preflight")


class AdmsSubAdaptersEndToEndTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.stub_dir = self.tmp / "stubs"
        self.stub_dir.mkdir(parents=True, exist_ok=True)
        self.store = Store(self.tmp / "bridge.sqlite3")
        with self.store.tx() as conn:
            self.run_id = self.store.create_run(
                conn,
                task_path=None,
                task_sha256="x",
                task_title="adms-sub-e2e",
                task_body="body",
                constraints=[],
                preferences=[],
                profile="official",
                roles={"hub": {"adapter": "mock"}, "sub": {"adapter": "dsh"}, "checker": {"adapter": "mock"}},
                limits={},
                config_snapshot={},
            )
            self.store.emit(conn, self.run_id, "run_created", data={})

    def tearDown(self):
        self.store.close()

    def _make_stub(self, name: str, script_body: str) -> pathlib.Path:
        py_path = self.stub_dir / f"{name}.py"
        py_path.write_text(textwrap.dedent(script_body).lstrip(), encoding="utf-8")
        if os.name == "nt":
            cmd_path = self.stub_dir / f"{name}.cmd"
            cmd_path.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_path}" %*\r\n', encoding="utf-8")
            return cmd_path
        sh_path = self.stub_dir / f"{name}.sh"
        sh_path.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{py_path}" "$@"\n', encoding="utf-8")
        sh_path.chmod(0o755)
        return sh_path

    def _submit_and_collect(self, bridge: AdmsBridge, project: pathlib.Path, job: dict, request_key: str) -> dict:
        bridge.ensure_project(project, "hub-a")
        res = bridge.submit(
            run_id=self.run_id,
            hub_id="A",
            project_dir=project,
            request_key=request_key,
            purpose="hub_task_request",
            job=job,
            request={"test": request_key},
        )
        self.assertIsNone(res.error or None, f"submit failed: {res.stderr} {res.stdout}")
        deadline = time.time() + 180
        while time.time() < deadline:
            rec = bridge.poll(request_key)
            if rec["state"] in {D_COLLECTED, "failed", "confirmed_missing"}:
                return rec
            time.sleep(0.35)
        self.fail(f"dispatch timed out: {request_key}")

    def test_adms_antigravity_hydrogen_sub_end_to_end_and_usage(self):
        capture_path = self.tmp / "agy_capture.json"
        agy_stub = self._make_stub(
            "fake_agy",
            f"""
            import json, os, pathlib, sys, time
            raw_stdin = sys.stdin.read()
            envelope = json.loads(raw_stdin.strip())
            capture = {{
                "argv": sys.argv[1:],
                "cwd": os.getcwd(),
                "envelope": envelope,
                "parent_conv": os.environ.get("ANTIGRAVITY_CONVERSATION_ID"),
                "parent_csrf": os.environ.get("ANTIGRAVITY_CSRF_TOKEN"),
            }}
            pathlib.Path({str(capture_path)!r}).write_text(json.dumps(capture, ensure_ascii=False), encoding="utf-8")
            pathlib.Path("hydrogen.txt").write_text("HYDROGEN_OK\\n", encoding="utf-8")
            events = [
                {{"event": "init", "conversation_id": "conv-h2-001", "init": {{"model": "gemini-4-hydrogen-high"}}}},
                {{"event": "step_update", "step_update": {{"step_index": 1, "step_type": "tool", "tool_name": "write_file", "state": "RUNNING"}}}},
                {{"event": "step_update", "step_update": {{"step_index": 1, "step_type": "tool", "tool_name": "write_file", "state": "DONE", "usage": {{"input_tokens": 120, "output_tokens": 45, "cache_read_tokens": 10}}}}}},
                {{"event": "result", "result": {{"conversation_id": "conv-h2-001", "status": "SUCCESS", "response": "HYDROGEN_DONE", "usage": {{"input_tokens": 999, "output_tokens": 999}}}}}},
            ]
            for ev in events:
                print(json.dumps(ev, ensure_ascii=False), flush=True)
                if ev.get("event") == "step_update":
                    time.sleep(0.75)
            """,
        )
        cfg_path = write_config(self.tmp)
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg.setdefault("antigravity", {})["bin"] = str(agy_stub)
        bridge = AdmsBridge(cfg, self.store)
        project = self.tmp / "proj_agy"

        old_conv = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        old_csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN")
        old_budget = os.environ.get("ADMS_MAX_TOTAL_TOKENS")
        os.environ["ANTIGRAVITY_CONVERSATION_ID"] = "parent-leak-conv"
        os.environ["ANTIGRAVITY_CSRF_TOKEN"] = "parent-leak-token"
        os.environ["ADMS_MAX_TOTAL_TOKENS"] = "10"
        try:
            job = {
                "id": "req-agy-001",
                "provider": "antigravity",
                "model": "gemini-4-hydrogen-high",
                "adapter": "antigravity",
                "task": "Write hydrogen.txt with HYDROGEN_OK",
                "outputs": ["subagent-1/hydrogen.txt"],
                "acceptance": ["hydrogen.txt contains HYDROGEN_OK"],
                "checks": [
                    {
                        "argv": [
                            sys.executable,
                            "-c",
                            "import pathlib,sys;sys.exit(0 if pathlib.Path('hydrogen.txt').read_text(encoding='utf-8').strip()=='HYDROGEN_OK' else 1)",
                        ],
                        "cwd": "subagent-1",
                        "timeout_seconds": 60,
                    }
                ],
                "risk": "low",
                "permissions": "workspace",
                "review_mode": "checks_only",
                "timeout_seconds": 1,
                "max_tool_calls": 1,
            }
            record = self._submit_and_collect(bridge, project, job, "req-agy-001")
        finally:
            if old_conv is None:
                os.environ.pop("ANTIGRAVITY_CONVERSATION_ID", None)
            else:
                os.environ["ANTIGRAVITY_CONVERSATION_ID"] = old_conv
            if old_csrf is None:
                os.environ.pop("ANTIGRAVITY_CSRF_TOKEN", None)
            else:
                os.environ["ANTIGRAVITY_CSRF_TOKEN"] = old_csrf
            if old_budget is None:
                os.environ.pop("ADMS_MAX_TOTAL_TOKENS", None)
            else:
                os.environ["ADMS_MAX_TOTAL_TOKENS"] = old_budget

        self.assertEqual(record["state"], D_COLLECTED, record)
        self.assertEqual(record["result"]["counts"], {"approved": 1})
        task_res = record["result"]["tasks"][0]
        self.assertTrue(task_res["review_approved"])

        cap = json.loads(capture_path.read_text(encoding="utf-8"))
        self.assertIsNone(cap["parent_conv"], "parent ANTIGRAVITY_CONVERSATION_ID must be stripped")
        self.assertIsNone(cap["parent_csrf"], "parent ANTIGRAVITY_CSRF_TOKEN must be stripped")
        self.assertEqual(cap["envelope"]["event"], "user")
        self.assertIn("--model", cap["argv"])
        self.assertEqual(cap["argv"][cap["argv"].index("--model") + 1], "gemini-4-hydrogen-high")
        self.assertIn("--mode", cap["argv"])
        self.assertEqual(cap["argv"][cap["argv"].index("--mode") + 1], "accept-edits")
        self.assertIn("--settings", cap["argv"])

        # Check persisted result.json & adapter.json & Hub usage accounting.
        exec_dir = pathlib.Path(task_res["execution"])
        res_json = json.loads((exec_dir / "result.json").read_text(encoding="utf-8-sig"))
        self.assertEqual(res_json["adapter"], "antigravity")
        self.assertEqual(res_json["provider"], "antigravity")
        self.assertEqual(res_json["model"], "gemini-4-hydrogen-high")
        self.assertEqual(res_json["reasoning_effort"], "high")
        self.assertEqual(res_json["session_id"], "conv-h2-001")
        self.assertEqual(res_json["final"], "HYDROGEN_DONE")
        self.assertFalse((exec_dir / "model.patch.yml").exists())

        usages = list(dispatch_usage(record))
        self.assertEqual(len(usages), 1)
        role, u = usages[0]
        self.assertEqual(role, "sub")
        self.assertEqual(u["source"], "provider")
        self.assertEqual(u["input_tokens"], 120)
        self.assertEqual(u["output_tokens"], 45)
        self.assertEqual(u["cache_read_tokens"], 10)

    def test_adms_codex_sol_sub_end_to_end_and_usage(self):
        capture_path = self.tmp / "codex_capture.json"
        codex_stub = self._make_stub(
            "fake_codex",
            f"""
            import json, os, pathlib, sys
            prompt = sys.stdin.read()
            capture = {{
                "argv": sys.argv[1:],
                "cwd": os.getcwd(),
                "prompt_len": len(prompt),
            }}
            pathlib.Path({str(capture_path)!r}).write_text(json.dumps(capture, ensure_ascii=False), encoding="utf-8")
            pathlib.Path("sol.txt").write_text("SOL_OK\\n", encoding="utf-8")
            events = [
                {{"type": "thread.started", "thread_id": "thr-sol-001"}},
                {{"type": "item.started", "item": {{"type": "command_execution", "tool": "shell"}}}},
                {{"type": "item.completed", "item": {{"type": "command_execution", "status": "completed", "exit_code": 0}}}},
                {{"type": "item.completed", "item": {{"type": "agent_message", "text": "SOL_DONE"}}}},
                {{"type": "turn.completed", "usage": {{"input_tokens": 100, "cached_input_tokens": 20, "output_tokens": 30}}}},
            ]
            for ev in events:
                print(json.dumps(ev, ensure_ascii=False), flush=True)
            """,
        )
        cfg_path = write_config(self.tmp)
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg.setdefault("codex", {})["bin"] = str(codex_stub)
        bridge = AdmsBridge(cfg, self.store)
        project = self.tmp / "proj_codex"

        job = {
            "id": "req-sol-001",
            "provider": "codex-local",
            "model": "gpt-6.2-sol",
            "adapter": "codex",
            "task": "Write sol.txt with SOL_OK",
            "outputs": ["subagent-1/sol.txt"],
            "acceptance": ["sol.txt contains SOL_OK"],
            "checks": [
                {
                    "argv": [
                        sys.executable,
                        "-c",
                        "import pathlib,sys;sys.exit(0 if pathlib.Path('sol.txt').read_text(encoding='utf-8').strip()=='SOL_OK' else 1)",
                    ],
                    "cwd": "subagent-1",
                    "timeout_seconds": 60,
                }
            ],
            "risk": "low",
            "permissions": "workspace",
            "review_mode": "checks_only",
            "timeout_seconds": 120,
        }
        record = self._submit_and_collect(bridge, project, job, "req-sol-001")
        self.assertEqual(record["state"], D_COLLECTED, record)
        self.assertEqual(record["result"]["counts"], {"approved": 1})
        task_res = record["result"]["tasks"][0]
        self.assertTrue(task_res["review_approved"])

        cap = json.loads(capture_path.read_text(encoding="utf-8"))
        self.assertEqual(cap["argv"][0], "exec")
        self.assertIn("--json", cap["argv"])
        self.assertIn("--model", cap["argv"])
        self.assertEqual(cap["argv"][cap["argv"].index("--model") + 1], "gpt-6.2-sol")
        self.assertIn('model_reasoning_effort="high"', cap["argv"])
        self.assertIn('sandbox_mode="workspace-write"', cap["argv"])
        self.assertIn('approval_policy="never"', cap["argv"])
        self.assertEqual(cap["argv"][-1], "-")
        self.assertGreater(cap["prompt_len"], 20)

        exec_dir = pathlib.Path(task_res["execution"])
        res_json = json.loads((exec_dir / "result.json").read_text(encoding="utf-8-sig"))
        self.assertEqual(res_json["adapter"], "codex")
        self.assertEqual(res_json["provider"], "codex-local")
        self.assertEqual(res_json["model"], "gpt-6.2-sol")
        self.assertEqual(res_json["reasoning_effort"], "high")
        self.assertEqual(res_json["session_id"], "thr-sol-001")
        self.assertEqual(res_json["final"], "SOL_DONE")
        self.assertFalse((exec_dir / "model.patch.yml").exists())

        usages = list(dispatch_usage(record))
        self.assertEqual(len(usages), 1)
        role, u = usages[0]
        self.assertEqual(role, "sub")
        self.assertEqual(u["source"], "provider")
        self.assertEqual(u["input_tokens"], 80)
        self.assertEqual(u["cache_read_tokens"], 20)
        self.assertEqual(u["output_tokens"], 30)

    def test_adms_session_resume_flags_for_antigravity_and_codex(self):
        m = _load_adms_multi()
        agy_cap = self.tmp / "agy_resume_cap.json"
        codex_cap = self.tmp / "codex_resume_cap.json"
        agy_stub = self._make_stub(
            "fake_agy_resume",
            f"""
            import json, pathlib, sys
            sys.stdin.read()
            pathlib.Path({str(agy_cap)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
            print(json.dumps({{"event": "result", "result": {{"conversation_id": "conv-prev", "status": "SUCCESS", "response": "OK"}}}}), flush=True)
            """,
        )
        codex_stub = self._make_stub(
            "fake_codex_resume",
            f"""
            import json, pathlib, sys
            sys.stdin.read()
            pathlib.Path({str(codex_cap)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
            print(json.dumps({{"type": "thread.started", "thread_id": "thr-prev"}}), flush=True)
            print(json.dumps({{"type": "item.completed", "item": {{"type": "agent_message", "text": "OK"}}}}), flush=True)
            """,
        )
        root = self.tmp / "resume_proj"
        root.mkdir(parents=True, exist_ok=True)
        old_agy = os.environ.get("ADMS_AGY_BIN")
        old_codex = os.environ.get("ADMS_CODEX_BIN")
        os.environ["ADMS_AGY_BIN"] = str(agy_stub)
        os.environ["ADMS_CODEX_BIN"] = str(codex_stub)
        try:
            r1 = m._run_one_attempt(
                root,
                {
                    "task": "resume agy",
                    "provider": "antigravity",
                    "model": "gemini-4-hydrogen-high",
                    "adapter": "antigravity",
                    "session_id": "conv-prev",
                },
                "subagent-1",
            )
            r2 = m._run_one_attempt(
                root,
                {
                    "task": "resume codex",
                    "provider": "codex-local",
                    "model": "gpt-6.2-sol",
                    "adapter": "codex",
                    "session_id": "thr-prev",
                },
                "subagent-2",
            )
        finally:
            if old_agy is None:
                os.environ.pop("ADMS_AGY_BIN", None)
            else:
                os.environ["ADMS_AGY_BIN"] = old_agy
            if old_codex is None:
                os.environ.pop("ADMS_CODEX_BIN", None)
            else:
                os.environ["ADMS_CODEX_BIN"] = old_codex

        self.assertEqual(r1["status"], "completed")
        self.assertEqual(r2["status"], "completed")
        agy_args = json.loads(agy_cap.read_text(encoding="utf-8"))
        self.assertIn("--conversation", agy_args)
        self.assertEqual(agy_args[agy_args.index("--conversation") + 1], "conv-prev")
        codex_args = json.loads(codex_cap.read_text(encoding="utf-8"))
        self.assertEqual(codex_args[:2], ["exec", "resume"])
        self.assertEqual(codex_args[-2:], ["thr-prev", "-"])
        self.assertNotIn("--color", codex_args)


class HubSubSelectionTests(unittest.TestCase):
    def test_config_routes_and_adms_sub_choices(self):
        filename = "config.example.json"
        cfg = load_config(REPO_ROOT / filename)
        choices = adms_sub_choices(cfg)
        route_names = [c["route"] for c in choices]
        self.assertEqual(route_names, ["official-flash-high", "antigravity-hydrogen", "codex-sol"])
        self.assertTrue(choices[0]["default"])
        self.assertFalse(choices[1]["default"])
        self.assertFalse(choices[2]["default"])
        for c in choices:
            self.assertEqual(c["reasoning"], "high")
            resolved = resolve_route(cfg, c["route"])
            self.assertEqual(resolved.get("sub_executor"), "adms")
            self.assertEqual(resolved.get("reasoning"), "high")
            self.assertTrue(sub_uses_adms(resolved["adapter"], resolved))

        # Non-ADMS routes keep direct_sub_runner default (backwards compatible).
        self.assertFalse(sub_uses_adms("codex"))
        self.assertFalse(sub_uses_adms("antigravity"))
        self.assertFalse(sub_uses_adms("codex", resolve_route(cfg, "codex-local")))
        self.assertFalse(sub_uses_adms("antigravity", resolve_route(cfg, "antigravity-local")))

        # Default profile sub remains DeepSeek Flash (high).
        for pname in ("official", "hybrid", "hybrid-agy"):
            roles = resolve_profile(cfg, pname)
            self.assertEqual(roles["sub"]["provider"], "deepseek-official")
            self.assertEqual(roles["sub"]["model"], "deepseek-flash")
            self.assertEqual(roles["sub"]["reasoning"], "high")
            self.assertTrue(sub_uses_adms(roles["sub"]["adapter"], roles["sub"]))

    def test_resolve_sub_route_override_and_validation(self):
        cfg = load_config(REPO_ROOT / "config.example.json")
        default_sub = resolve_profile(cfg, "official")["sub"]

        # None / empty keeps DeepSeek Flash default.
        self.assertEqual(resolve_sub_route(cfg, "official", None, default_sub)["model"], "deepseek-flash")
        self.assertEqual(resolve_sub_route(cfg, "official", "", default_sub)["model"], "deepseek-flash")

        # Explicit selection of Gemini Hydrogen or Codex Sol routes through ADMS with high reasoning.
        h2 = resolve_sub_route(cfg, "official", "antigravity-hydrogen", default_sub)
        self.assertEqual(h2["adapter"], "antigravity")
        self.assertEqual(h2["model"], "gemini-4-hydrogen-high")
        self.assertEqual(h2["reasoning"], "high")
        self.assertEqual(h2["sub_executor"], "adms")
        self.assertTrue(sub_uses_adms(h2["adapter"], h2))

        sol = resolve_sub_route(cfg, "official", "codex-sol", default_sub)
        self.assertEqual(sol["adapter"], "codex")
        self.assertEqual(sol["model"], "gpt-6.2-sol")
        self.assertEqual(sol["reasoning"], "high")
        self.assertEqual(sol["sub_executor"], "adms")
        self.assertTrue(sub_uses_adms(sol["adapter"], sol))

        with self.assertRaises(ConfigError):
            resolve_sub_route(cfg, "official", "nonexistent-sub-route", default_sub)

    def test_http_api_meta_and_create_run_sub_route_default_and_override(self):
        from multi_hub.server import Api

        tmp = temp_dir()
        cfg_path = write_config(tmp)
        platform = Platform(cfg_path).start()
        self.addCleanup(platform.stop)
        api = Api(platform.scheduler, platform.store, {"operator": "owner", "operator_token": "tok"})

        status, meta = api.meta()
        self.assertEqual(status, 200)
        self.assertIn("adms_sub_routes", meta)
        self.assertIn("sub_defaults", meta)
        self.assertEqual(
            [item["route"] for item in meta["adms_sub_routes"]],
            ["official-flash-high", "antigravity-hydrogen", "codex-sol"],
        )
        self.assertEqual(meta["sub_defaults"]["official"], "official-flash")

        proj = tmp / "proj_api"
        proj.mkdir(parents=True, exist_ok=True)
        # 1) Omitting sub_route keeps profile default (official -> DeepSeek Flash high).
        st1, v_default = api.create_run(
            {},
            json.dumps({
                "task": "Default sub test",
                "project_dir": str(proj),
                "profile": "official",
                "seat_routes": {"A": "mock", "B": "mock"},
                "limits": {"hubs": ["A", "B"], "workflow": "branched"},
            }).encode("utf-8"),
        )
        self.assertEqual(st1, 201)
        sub_default = v_default["run"]["roles"]["sub"]
        self.assertEqual(sub_default["adapter"], "dsh")
        self.assertEqual(sub_default["model"], "deepseek-flash")
        self.assertEqual(sub_default["reasoning"], "high")
        platform.scheduler.cancel(v_default["run"]["run_id"], actor="owner")

        # 2) Specifying sub_route="antigravity-hydrogen" sets ADMS sub to Gemini Hydrogen high.
        st2, v_h2 = api.create_run(
            {},
            json.dumps({
                "task": "Hydrogen sub test",
                "project_dir": str(proj),
                "profile": "mock",
                "sub_route": "antigravity-hydrogen",
                "limits": {"hubs": ["A", "B"], "workflow": "branched"},
            }).encode("utf-8"),
        )
        self.assertEqual(st2, 201)
        sub_h2 = v_h2["run"]["roles"]["sub"]
        self.assertEqual(sub_h2["adapter"], "antigravity")
        self.assertEqual(sub_h2["model"], "gemini-4-hydrogen-high")
        self.assertEqual(sub_h2["reasoning"], "high")
        self.assertEqual(sub_h2["sub_executor"], "adms")
        platform.scheduler.cancel(v_h2["run"]["run_id"], actor="owner")

        # 3) Specifying sub_route="codex-sol" sets ADMS sub to Codex Sol high.
        st3, v_sol = api.create_run(
            {},
            json.dumps({
                "task": "Sol sub test",
                "project_dir": str(proj),
                "profile": "mock",
                "sub_route": "codex-sol",
                "limits": {"hubs": ["A", "B"], "workflow": "branched"},
            }).encode("utf-8"),
        )
        self.assertEqual(st3, 201)
        sub_sol = v_sol["run"]["roles"]["sub"]
        self.assertEqual(sub_sol["adapter"], "codex")
        self.assertEqual(sub_sol["model"], "gpt-6.2-sol")
        self.assertEqual(sub_sol["reasoning"], "high")
        self.assertEqual(sub_sol["sub_executor"], "adms")
        platform.scheduler.cancel(v_sol["run"]["run_id"], actor="owner")

    def test_cli_and_mcp_expose_sub_route(self):
        parser = build_parser()
        args = parser.parse_args(["create", "--task", "hello", "--profile", "official", "--sub-route", "codex-sol"])
        self.assertEqual(args.sub_route, "codex-sol")

        hub_create = next(tool for tool in MCP_TOOLS if tool["name"] == "hub_create")
        props = hub_create["inputSchema"]["properties"]
        self.assertIn("sub_route", props)
        self.assertIn("antigravity-hydrogen", props["sub_route"]["description"])
        self.assertIn("codex-sol", props["sub_route"]["description"])

    def test_dashboard_ui_sub_route_selector_and_submit_payload(self):
        app_js = (REPO_ROOT / "multi_hub" / "static" / "app.js").read_text(encoding="utf-8")
        index_html = (REPO_ROOT / "multi_hub" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="f-sub-route"', index_html)
        self.assertIn('id="f-sub-state"', index_html)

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
    setAttribute(k, v) {
      if (k === "class") node.className = String(v);
      else if (k === "value") node.value = String(v);
      else if (k.startsWith("data-")) node.dataset[k.slice(5)] = String(v);
      else node[k] = v;
    },
    set innerHTML(v) { if (!v) node.children = []; },
    addEventListener(ev, fn) { (node._listeners[ev] ||= []).push(fn); },
    dispatch(ev) { for (const fn of node._listeners[ev] || []) fn({ target: node }); },
    append(...items) {
      for (const it of items) {
        const child = typeof it === "string" ? { textContent: it } : it;
        node.children.push(child);
        if (child && child.tagName === "OPTION" && node.value === "" && node.children.length === 1) {
          node.value = child.value;
        }
      }
    },
    replaceChildren(...items) { node.children = []; node.append(...items); },
    querySelector(sel) {
      if (sel === ".seat-route") return node.children.find((c) => c.className.includes("seat-route"));
      if (sel === ".seat-effort") return node.children.find((c) => c.className.includes("seat-effort"));
      return null;
    },
  });
  return node;
}
function getEl(id) {
  if (!elements.has(id)) elements.set(id, makeNode("DIV", { id }));
  return elements.get(id);
}
const posted = [];
const mockMeta = {
  profiles: ["mock", "official"],
  routes: {
    mock: { adapter: "mock", provider: "mock", model: "mock-flash", reasoning: null },
    "official-flash": { adapter: "dsh", provider: "deepseek-official", model: "deepseek-flash", reasoning: "high" },
    "official-flash-high": { adapter: "dsh", provider: "deepseek-official", model: "deepseek-flash", reasoning: "high" },
    "antigravity-hydrogen": { adapter: "antigravity", provider: "antigravity", model: "gemini-4-hydrogen-high", reasoning: "high" },
    "codex-sol": { adapter: "codex", provider: "codex-local", model: "gpt-6.2-sol", reasoning: "high" },
  },
  adapter_labels: { mock: "离线", dsh: "DSH", antigravity: "Antigravity", codex: "Codex" },
  seat_defaults: { mock: { hub: "mock", seats: {} }, official: { hub: "official-flash", seats: {} } },
  sub_defaults: { mock: "mock", official: "official-flash" },
  adms_sub_routes: [
    { route: "official-flash-high", label: "DeepSeek Flash · DSH · high", default: true },
    { route: "antigravity-hydrogen", label: "Gemini Hydrogen · 反重力 CLI · high", default: false },
    { route: "codex-sol", label: "Codex Sol · Codex CLI · high", default: false },
  ],
  reasoning_choices: { mock: [], "official-flash": ["low", "high", "max"], "official-flash-high": ["low", "high", "max"], "antigravity-hydrogen": ["low", "high"], "codex-sol": ["low", "high"] },
  preflight: {
    adapters: { mock: { available: true }, dsh: { available: true }, antigravity: { available: true }, codex: { available: false, missing: ["missing codex"] } },
    routes: {
      mock: { available: true, backend: "in-process" },
      "official-flash": { available: true, backend: "dsh-headless" },
      "official-flash-high": { available: true, backend: "dsh-headless" },
      "antigravity-hydrogen": { available: true, backend: "cli" },
      "codex-sol": { available: false, missing: ["missing codex"] },
    },
  },
  adms: { multi_py_present: true },
  config_path: "config.json",
};

const sandbox = {
  console, setTimeout, clearTimeout, setInterval: () => 0, clearInterval: () => {}, URLSearchParams, Map, Set, Object, Array, JSON, Date, Math, Promise, Error,
  Node: FakeNode,
  crypto: { randomUUID: () => "uuid-" + Math.random().toString(16).slice(2) },
  window: { location: { hash: "" }, addEventListener() {}, confirm: () => true, alert() {} },
  location: { hash: "" },
  document: {
    getElementById: getEl,
    querySelector: (sel) => (sel === 'meta[name="operator-token"]' ? { content: "tok-1" } : null),
    querySelectorAll: () => [],
    createElement: (tag) => makeNode(tag),
    createTextNode: (t) => ({ textContent: String(t) }),
  },
  EventSource: function() { this.close = () => {}; },
  fetch: async (url, opts = {}) => {
    if (url === "/api/meta") return { ok: true, status: 200, text: async () => JSON.stringify(mockMeta) };
    if (url === "/api/runs" && opts.method === "POST") {
      posted.push(JSON.parse(opts.body));
      return { ok: true, status: 201, text: async () => JSON.stringify({ run: { run_id: "r1", profile: "official", roles: {} }, phase: "running", hubs: [], plans: [], proposals: [], proposal_history: [] }) };
    }
    if (url.startsWith("/api/runs/r1")) return { ok: true, status: 200, text: async () => JSON.stringify({ run: { run_id: "r1", profile: "official", roles: { sub: { route_name: "antigravity-hydrogen", reasoning: "high" } } }, phase: "running", hubs: [], plans: [], proposals: [], proposal_history: [], events: [] }) };
    return { ok: true, status: 200, text: async () => JSON.stringify({ ok: true, runs: [] }) };
  },
};
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(appCode + "\n;globalThis.__exports = { openNewRun, submitNewRun, renderSubRouteControl, updateSubRouteBadge, renderView };", sandbox);

(async () => {
  getEl("f-seat-count").value = "2";
  getEl("f-profile").value = "official";
  await sandbox.__exports.openNewRun();
  const subSel = getEl("f-sub-route");
  const values = subSel.children.map((c) => c.value);
  if (JSON.stringify(values) !== JSON.stringify(["", "official-flash-high", "antigravity-hydrogen", "codex-sol"])) {
    throw new Error("unexpected sub options: " + JSON.stringify(values));
  }
  if (getEl("f-sub-state").textContent !== "就绪") {
    throw new Error("default official sub should be ready");
  }

  // 1) Default submit omits sub_route (server uses profile default DeepSeek Flash).
  getEl("f-task").value = "task 1";
  getEl("f-project-dir").value = "/tmp/p1";
  await sandbox.__exports.submitNewRun();
  if (!posted[0]) throw new Error("first submit failed: " + getEl("f-error").textContent);
  if ("sub_route" in posted[0]) throw new Error("default submit should omit sub_route: " + JSON.stringify(posted[0]));

  // 2) Selecting codex-sol updates badge to unavailable and sends sub_route="codex-sol".
  subSel.value = "codex-sol";
  sandbox.__exports.updateSubRouteBadge();
  if (getEl("f-sub-state").textContent !== "不可用") {
    throw new Error("codex-sol badge expected 不可用, got " + getEl("f-sub-state").textContent);
  }
  getEl("f-task").value = "task 2";
  getEl("f-project-dir").value = "/tmp/p1";
  await sandbox.__exports.submitNewRun();
  if (posted[1].sub_route !== "codex-sol") {
    throw new Error("expected sub_route=codex-sol, got " + JSON.stringify(posted[1]));
  }

  // 3) Selecting antigravity-hydrogen updates badge to ready and sends sub_route="antigravity-hydrogen".
  subSel.value = "antigravity-hydrogen";
  sandbox.__exports.updateSubRouteBadge();
  if (getEl("f-sub-state").textContent !== "就绪") {
    throw new Error("antigravity-hydrogen badge expected 就绪, got " + getEl("f-sub-state").textContent);
  }
  getEl("f-task").value = "task 3";
  getEl("f-project-dir").value = "/tmp/p1";
  await sandbox.__exports.submitNewRun();
  if (posted[2].sub_route !== "antigravity-hydrogen") {
    throw new Error("expected sub_route=antigravity-hydrogen, got " + JSON.stringify(posted[2]));
  }

  // 4) Run header renders active sub route.
  sandbox.__exports.renderView({
    run: { run_id: "r1", title: "Demo", profile: "official", created_at: "2026-12-05T16:00:00Z", roles: { sub: { route_name: "antigravity-hydrogen", reasoning: "high" } } },
    phase: "running", pause_state: "none", hubs: [], plans: [], proposals: [], proposal_history: [], dispatches: [], evidence: [], usage: { per_hub: {}, totals: { turns: 0, input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, unknown_usage_turns: 0 }, delivery: { full_chars: 0, delivered_chars: 0, rows: 0 } }, usage_by_role: { hub: {}, sub: {}, checker: {} }, delivery_counts: {},
  });
  if (!getEl("run-sub").textContent.includes("sub=antigravity-hydrogen(high)")) {
    throw new Error("run-sub missing active sub route: " + getEl("run-sub").textContent);
  }
  console.log("UI_SUB_ROUTE_OK");
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""
        tmp = temp_dir()
        script = tmp / "ui_sub_route_test.js"
        script.write_text(harness_js, encoding="utf-8")
        proc = subprocess.run(
            ["node", str(script), str(REPO_ROOT / "multi_hub" / "static" / "app.js")],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, f"node UI test failed:\n{proc.stdout}\n{proc.stderr}")
        self.assertIn("UI_SUB_ROUTE_OK", proc.stdout)


if __name__ == "__main__":
    unittest.main()
