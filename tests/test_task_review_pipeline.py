from __future__ import annotations

import json
import os
import pathlib
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from harness import Platform, ROOT, wait_until, write_config
from test_adms_sub_adapters import _load_adms_multi

from multi_hub.adapters import TurnResult
from multi_hub.config import load_config, resolve_task_review
from multi_hub.proc import pid_alive
from multi_hub.task_review import TaskReview


class TaskReviewPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.adms = _load_adms_multi()

    def setUp(self):
        self.root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory()))
        config_path = ROOT / "config.example.json"
        self.policy = {
            **resolve_task_review(load_config(config_path), None),
            "run_dir": str(self.root),
            "plan": {"goal": "完成规定接口", "scopes": [{"id": "common"}]},
        }
        self.enterContext(patch.dict(os.environ, {
            "MULTI_HUB_REVIEW_HOME": str(ROOT),
            "MULTI_HUB_REVIEW_CONFIG": str(config_path),
        }))

    def job(self, name, task_id):
        return {
            "id": task_id, "task": "输出已验证的交付物", "acceptance": ["接口满足目标"],
            "outputs": [f"{name}/out.txt"], "risk": "low", "hub_review": self.policy,
            "adapter": "mock", "provider": "deepseek-official", "model": "deepseek-flash",
        }

    def worker(self, name, session="original-session"):
        workspace = self.root / name
        path = pathlib.Path(tempfile.mkdtemp(dir=workspace / "runs"))
        return {"workspace": str(workspace), "execution": str(path), "status": "completed",
                "session_id": session, "final": "worker report"}

    @staticmethod
    def verdict(status):
        return TurnResult(ok=True, final_text=json.dumps({
            "verdict": status, "reason": "独立核查接口及验收记录",
            "findings": [{"requirement": "接口", "evidence": "out.txt", "fix": "修正接口"}],
            "plan_notes": [{"kind": "improvement", "text": "增加边界覆盖", "evidence": "out.txt"}],
        }))

    def test_two_original_revisions_then_unlimited_stronger_repairs(self):
        workspace = self.root / "subagent-1"
        (workspace / "runs").mkdir(parents=True)
        (workspace / "out.txt").write_text("artifact")
        job = self.job(workspace.name, "common-task-1")
        original_sessions = []
        repairs = []
        reviews = []

        def original(_root, followup, name):
            original_sessions.append(followup["session_id"])
            self.assertIn("修正接口", followup["task"])
            return self.worker(name)

        def turn(_checker, route, purpose, prompt, cwd, permission, _log, session_id=None):
            self.assertEqual(cwd, workspace)
            if purpose == "review":
                reviews.append(route["route_name"])
                self.assertEqual(permission, "read-only")
                self.assertIn("完成规定接口", prompt)
                self.assertIn("local_checks_and_artifacts", prompt)
                return self.verdict("pass" if len(reviews) == 6 else "revise")
            repairs.append((route["reasoning"], session_id))
            return TurnResult(ok=True, session_id="sol-session")

        with patch.object(self.adms, "run_one", side_effect=original), patch.object(TaskReview, "_turn", turn):
            result = self.adms.review_loop(self.root, job, self.worker(workspace.name), "unused", "unused", 0)
        self.assertEqual(result["loop_status"], "approved", result)
        self.assertEqual(result["verified_by"], "checker")
        self.assertEqual(original_sessions, ["original-session"] * 2)
        self.assertEqual(repairs, [("xhigh", None), ("xhigh", "sol-session"), ("xhigh", "sol-session")])
        self.assertEqual(reviews, ["antigravity-neon"] * 6)
        self.assertEqual(len(result["hub_plan_notes"]), 1)

    def test_review_starts_while_other_worker_is_running(self):
        run = self.adms
        run.init(self.root, "test")
        jobs = [self.job(f"subagent-{i}", f"common-task-{i}") for i in (1, 2)]
        review_started = threading.Event()
        slow_waiting = threading.Event()

        def worker(_root, job, name):
            workspace = self.root / name
            (workspace / "runs").mkdir(exist_ok=True)
            if job["id"].endswith("-2"):
                slow_waiting.set()
                self.assertTrue(review_started.wait(8), "review should overlap with the second worker")
            (workspace / "out.txt").write_text("ok")
            return {**self.worker(name), "final": "【方案缺陷】缺少极值输入定义"}

        def turn(checker, _route, purpose, _prompt, _cwd, _permission, _log):
            self.assertEqual(purpose, "review")
            if checker.job["id"].endswith("-1"):
                self.assertTrue(slow_waiting.wait(8))
                review_started.set()
            return self.verdict("pass")

        summary_path = self.root / "main" / "dispatches" / "test" / "summary.json"
        with patch.object(run, "run_one", side_effect=worker), patch.object(TaskReview, "_turn", turn):
            status = run._run_jobs(self.root, jobs, jobs, 0, summary_path, None, None)
        summary = json.loads(summary_path.read_text("utf-8"))
        self.assertEqual(status, 0, summary)
        self.assertEqual(summary["counts"], {"approved": 2}, summary)
        self.assertTrue(review_started.is_set())
        self.assertIn({"kind": "defect", "text": "缺少极值输入定义", "source": "worker"},
                      summary["tasks"][0]["plan_notes"])

    def test_carbon_sticks_to_task_and_after_two_sol_limits_handles_remaining_tasks(self):
        calls = []
        workspace = self.root / "subagent-1"
        workspace.mkdir()

        def turn(_checker, route, _purpose, _prompt, _cwd, _permission, _log, session_id=None):
            calls.append((route["route_name"], session_id))
            if route["route_name"] == "codex-sol-xhigh":
                return TurnResult(ok=False, error="HTTP 429")
            return TurnResult(ok=True, session_id="carbon-session")

        with patch.object(TaskReview, "_turn", turn):
            first = TaskReview(self.job(workspace.name, "common-task-1"), self.root, lambda *a, **kw: None)
            result = first.repair({}, "feedback", 3, workspace)
            self.assertEqual(result["hub_repair_route"], "antigravity-carbon")
            first.repair(result, "new feedback", 4, workspace)
            for i in (2, 3):
                task = TaskReview(self.job(workspace.name, f"common-task-{i}"), self.root, lambda *a, **kw: None)
                task.repair({}, "feedback", 3, workspace)
        self.assertEqual(calls, [
            ("codex-sol-xhigh", None), ("antigravity-carbon", None),
            ("antigravity-carbon", "carbon-session"),
            ("codex-sol-xhigh", None), ("antigravity-carbon", None),
            ("antigravity-carbon", None),
        ])

    def test_local_failure_blocks_even_when_reviewer_passes(self):
        workspace = self.root / "subagent-1"
        (workspace / "runs").mkdir(parents=True)
        job = self.job(workspace.name, "common-task-1")
        with patch.object(TaskReview, "_turn", return_value=self.verdict("pass")), patch.object(
            self.adms, "run_one", return_value={**self.worker(workspace.name), "status": "failed"},
        ) as again:
            result = self.adms.review_loop(self.root, job, self.worker(workspace.name), "unused", "unused", 0)
        self.assertEqual(result["loop_status"], "worker_failed")
        self.assertIn("Deterministic checks still failed", again.call_args.args[1]["task"])

    def test_bridge_passes_signed_policy_into_native_child_and_publishes_receipt(self):
        cli = self.root / "fake_agy.py"
        cli.write_text(
            "import json, pathlib, sys\n"
            "text = sys.stdin.read()\n"
            "if 'gemini-4-neon-high' in sys.argv:\n"
            "    assert '--mode' in sys.argv and 'plan' in sys.argv, sys.argv\n"
            "    assert 'signed_plan' in text and 'local_checks_and_artifacts' in text\n"
            "    response = json.dumps({'verdict': 'pass', 'reason': 'Checked artifact and local results'})\n"
            "else:\n"
            "    pathlib.Path('out.txt').write_text('ready')\n"
            "    response = 'Ready'\n"
            "print(json.dumps({'event': 'result', 'result': {'conversation_id': 'fake', "
            "'status': 'SUCCESS', 'response': response}}), flush=True)\n",
            encoding="utf-8",
        )
        if os.name == "nt":
            launcher = self.root / "fake_agy.cmd"
            launcher.write_text(f'@echo off\n"{sys.executable}" -B "{cli}" %*\n', encoding="utf-8")
        else:
            launcher = self.root / "fake_agy"
            launcher.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{cli}" "$@"\n', encoding="utf-8")
            launcher.chmod(0o755)
        config = write_config(
            self.root, antigravity={"bin": str(launcher)},
            review={"pipeline": {"enabled": True}},
            profiles={"fixture": {"hub": "mock", "sub": "antigravity-hydrogen", "checker": "mock"}},
        )
        platform = Platform(config)
        self.addCleanup(platform.stop)
        scheduler = platform.scheduler
        view = scheduler.create_run(task_body="验证接口", profile="fixture", limits={"workflow": "branched"})
        run = platform.store.run(view["run"]["run_id"])
        policy = run["limits"]["task_review"]
        self.assertEqual(policy["reviewer"]["route_name"], "antigravity-neon")
        plan = {
            "plan_id": "plan_0001", "sha256": "test", "version": 1,
            "body": {"common_error": None, "docket": {"constraints": [], "goal": run["limits"]["goal"]},
                     "branches": [], "consensus": [
                         {"proposal_id": "proposal-A-01", "version": 1, "approach": "完成接口",
                          "tasks": [{"title": "输出", "purpose": "实现接口", "target_files": ["out.txt"],
                                     "depends_on": [], "requires_common": [], "acceptance": ["输出有效"],
                                     "stage": None, "checks": []}]}]},
        }
        signed = scheduler._sign_branch_plan(run, plan, [])
        scope = signed["scopes"][0]
        self.assertEqual(scope["task_review"], policy)
        project = self.root / "adms"
        key = "review-test"
        scheduler._submit_branch_scope(run, scope, key, project, {}, review_context=signed["review_context"],
                                       handoff_manifest=signed["handoff_manifest"])

        def completed():
            record = scheduler.bridge.poll(key)
            return record if record["state"] in ("collected", "failed") else None

        record = wait_until(completed, timeout=45)
        meta = pathlib.Path(record["result"]["summary_path"]).with_name("dispatch.json")
        pid = json.loads(meta.read_text("utf-8"))["pid"]
        wait_until(lambda: not pid_alive(pid), timeout=10, message="native supervisor exit")
        self.assertEqual(record["result"]["counts"], {"approved": 1}, record)
        self.assertEqual(record["result"]["tasks"][0]["review_rounds"], 1)
        delivery = scheduler._publish_branch_scope(
            run, record, scope, self.root / "published",
            {"signed": signed, "approval_id": "test"},
        )
        self.assertEqual(delivery["status"], "published", delivery)
        self.assertEqual(delivery["artifacts"][0]["verified_by"], "checker")


if __name__ == "__main__":
    unittest.main()
