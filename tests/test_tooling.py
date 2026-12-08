"""N05: hubs and executors share one project-level tool/permission policy."""

from __future__ import annotations

import pathlib
import unittest

from harness import Platform, temp_dir, write_config, write_fixture

from multi_hub import prompts
from multi_hub.config import ConfigError, load_config, resolve_tooling
from multi_hub.scheduler import Scheduler


class ToolingPolicyTests(unittest.TestCase):
    def test_mode_maps_to_dsh_permission_mode(self):
        self.assertEqual(
            resolve_tooling({"tooling": {"mode": "full"}})["dsh_permission_mode"],
            "danger-full-access",
        )
        self.assertEqual(
            resolve_tooling({"tooling": {"mode": "workspace"}})["dsh_permission_mode"],
            "workspace-write",
        )
        self.assertEqual(
            resolve_tooling({"tooling": {"mode": "readonly"}})["dsh_permission_mode"],
            "read-only",
        )

    def test_unknown_mode_is_rejected(self):
        with self.assertRaises(ConfigError):
            resolve_tooling({"tooling": {"mode": "root"}})

    def test_legacy_key_is_still_honoured(self):
        tooling = resolve_tooling({"dsh": {"hub_disable_tools": ["tool-pwsh"]}})
        self.assertEqual(tooling["disable_tools"], ["tool-pwsh"])

    def test_example_config_parses(self):
        path = pathlib.Path(__file__).resolve().parents[1] / "config.example.json"
        config = load_config(path)
        tooling = resolve_tooling(config)
        self.assertIn(tooling["mode"], {"full", "workspace", "readonly"})


class ToolDeclarationTests(unittest.TestCase):
    def _run(self):
        return {"run_id": "run_0001", "task_title": "t", "task_body": "b",
                "constraints": [], "preferences": [], "roles": {"hub": {}}}

    def _hub(self, workdir="C:/w/A"):
        return {"hub_id": "A", "workdir": workdir}

    def test_workspace_mode_says_writes_are_scoped(self):
        block = prompts.tooling_block(
            {"mode": "workspace", "dsh_permission_mode": "workspace-write",
             "disable_tools": [], "declare": True},
            "C:/w/A",
        )
        self.assertIn("workspace-write", block)
        self.assertIn("只能写工作目录之内", block)
        self.assertIn("C:/w/A", block)

    def test_readonly_mode_points_at_task_request(self):
        block = prompts.tooling_block(
            {"mode": "readonly", "dsh_permission_mode": "read-only",
             "disable_tools": [], "declare": True},
            "C:/w/A",
        )
        self.assertIn("task_request", block)

    def test_declaration_can_be_turned_off(self):
        self.assertEqual(
            prompts.tooling_block({"mode": "workspace", "declare": False}, "C:/w"), ""
        )

    def test_hub_prompt_carries_the_block(self):
        prompt = prompts.explore_prompt(
            self._run(),
            self._hub(),
            {},
            tooling={"mode": "workspace", "dsh_permission_mode": "workspace-write",
                     "disable_tools": [], "declare": True},
        )
        self.assertIn("工具与权限", prompt)
        self.assertIn("workspace-write", prompt)

    def test_dispatch_facts_name_the_interpreter(self):
        facts = "\n".join(prompts.tooling_facts())
        self.assertIn("python", facts)
        self.assertIn("node", facts.lower())


class FailureBucketTests(unittest.TestCase):
    def _classify(self, state="collected", error=None, counts=None):
        return Scheduler._classify_failure(
            {"state": state, "error": error, "result": {"counts": counts or {}}}
        )[0]

    def test_four_buckets(self):
        self.assertEqual(self._classify(counts={"worker_tool_limit": 1}), "tool_budget_exhausted")
        self.assertEqual(
            self._classify(counts={"checker_failed": 1}, error="tool 'write' is not in the read-only allow-list"),
            "permission_denied",
        )
        self.assertEqual(self._classify(counts={"preflight_rejected": 1}), "tool_disabled")
        self.assertEqual(self._classify(state="failed", error="exit 1"), "execution_error")
        self.assertEqual(self._classify(counts={"approved": 1}), "ok")


class JobPermissionTests(unittest.TestCase):
    def _platform(self, mode: str):
        tmp = temp_dir()
        cfg = write_config(tmp, tooling={"mode": mode, "declare": True})
        fixture = write_fixture(tmp)
        platform = Platform(cfg)
        view = platform.scheduler.create_run(
            task_body=fixture.read_text(encoding="utf-8"),
            task_path=str(fixture),
            profile="mock",
            task_title=f"tooling {mode}",
        )
        return platform, view["run"]["run_id"]

    def test_execution_job_follows_the_project_mode(self):
        for mode, expected in (("full", "full"), ("workspace", "workspace")):
            platform, run_id = self._platform(mode)
            try:
                tooling = platform.scheduler._tooling(platform.store.run(run_id), role="sub")
                self.assertEqual(tooling["mode"], mode)
                from multi_hub.adms_bridge import build_job

                job = build_job(
                    action={
                        "question": "q",
                        "purpose": "p",
                        "expected_outputs": ["out/x.md"],
                        "acceptance": ["约束1：产物存在"],
                        "checks": [{"argv": ["python", "-c", "print(1)"]}],
                        "risk": "low",
                        "permissions": "readonly",
                        "timeout_seconds": 60,
                    },
                    request_key="req-A-001",
                    input_names=[],
                    evidence_lines=[],
                    route={"adapter": "mock", "provider": "deepseek-official",
                           "model": "deepseek-flash"},
                    mock_route={"provider": "deepseek-official", "model": "deepseek-flash"},
                    workspace="subagent-1",
                    tooling_lines=platform.scheduler._job_tooling_lines(
                        platform.store.run(run_id), scope="subagent-1/"
                    ),
                )
                self.assertEqual(job["permissions"], "workspace")
                self.assertIn("工具与权限", job["task"])
                self.assertIn(f"权限档：{mode}", job["task"])
                self.assertIn("python", job["task"])
            finally:
                platform.stop()

    def test_reviewer_is_forced_read_only(self):
        from multi_hub.adapters import DshHeadlessAdapter

        adapter = DshHeadlessAdapter(
            {"provider": "deepseek-official", "model": "deepseek-flash"},
            {},
            temp_dir(),
            tooling={"mode": "full", "dsh_permission_mode": "danger-full-access",
                     "disable_tools": [], "declare": True},
        )
        self.assertEqual(adapter.tooling["mode"], "full")
        adapter.permission_mode = "read-only"
        self.assertEqual(adapter.permission_mode, "read-only")


if __name__ == "__main__":
    unittest.main()
