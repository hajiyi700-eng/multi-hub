"""A04: the real local ad-multi-sys dispatch, with passing and failing fixtures.

The old mock adapter only echoes, so the artifact is a controlled fixture: one
case where the deterministic checks pass and one where they must fail. Both go
through `multi.py start`, the native preflight, the check runner and the native
summary.json — no model API is involved.
"""

from __future__ import annotations

import json
import time
import unittest

from harness import Platform, SKILL_DIR, temp_dir, wait_until, write_config, write_fixture

from multi_hub.adms_bridge import D_COLLECTED, AdmsBridge
from multi_hub.store import Store


class AdmsBridgeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(self.tmp)
        self.config = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.store = Store(self.tmp / "bridge.sqlite3")
        self.bridge = AdmsBridge(self.config, self.store)
        self.project = self.tmp / "proj"
        with self.store.tx() as conn:
            self.run_id = self.store.create_run(
                conn,
                task_path=None,
                task_sha256="x",
                task_title="bridge",
                task_body="body",
                constraints=[],
                preferences=[],
                profile="mock",
                roles={"hub": {"adapter": "mock"}},
                limits={},
                config_snapshot={},
            )
            self.store.emit(conn, self.run_id, "run_created", data={})

    def tearDown(self):
        self.store.close()

    def _job(self, content: str, *, expect_ok: bool) -> dict:
        return {
            "id": "req-A-001",
            "provider": "deepseek-official",
            "model": "deepseek-flash",
            "task": "验证固定产物的内容。",
            "outputs": ["subagent-1/out.txt"],
            "acceptance": ["out.txt 内容与固定值一致"],
            "checks": [
                {
                    "argv": [
                        "python",
                        "-c",
                        "import pathlib,sys;"
                        "p=pathlib.Path('out.txt');"
                        "t=p.read_text(encoding='utf-8') if p.is_file() else '';"
                        f"sys.exit(0 if t.strip()=={content!r} else 1)",
                    ],
                    "cwd": "subagent-1",
                    "timeout_seconds": 60,
                }
            ],
            "risk": "low",
            "permissions": "readonly",
            "adapter": "mock",
            "review_mode": "checks_only",
            "timeout_seconds": 180,
        }

    def _submit_and_wait(self, job: dict, request_key: str) -> dict:
        self.bridge.ensure_project(self.project, "hub-a")
        workspace = self._next_workspace()
        target = self.project / workspace / "out.txt"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(job.pop("_fixture"), encoding="utf-8")
        result = self.bridge.submit(
            run_id=self.run_id,
            hub_id="A",
            project_dir=self.project,
            request_key=request_key,
            purpose="hub_task_request",
            job=job,
            request={"fixture": True},
        )
        self.assertIsNone(result.error or None, result.stderr)
        record = self.store.dispatch(request_key)
        self.assertTrue(record["dispatch_id"], "a dispatch directory must be produced")
        deadline = time.time() + 180
        while time.time() < deadline:
            record = self.bridge.poll(request_key)
            if record["state"] in {D_COLLECTED, "failed", "confirmed_missing"}:
                return record
            time.sleep(0.4)
        self.fail(f"dispatch did not finish: {record['state']} {record['error']}")

    def _next_workspace(self) -> str:
        state = json.loads(
            (self.project / "main" / "multi-state.json").read_text(encoding="utf-8-sig")
        )
        return f"subagent-{int(state.get('next_subagent') or 1)}"

    def test_passing_fixture_is_approved_by_checks(self):
        job = self._job("MULTI_HUB_OK", expect_ok=True)
        job["_fixture"] = "MULTI_HUB_OK\n"
        record = self._submit_and_wait(job, "req-A-001")
        self.assertEqual(record["state"], D_COLLECTED)
        result = record["result"]
        self.assertEqual(result["counts"], {"approved": 1})
        self.assertTrue(result["tasks"][0]["review_approved"])
        self.assertEqual(result["tasks"][0]["verified_by"], "checks")
        self.assertIn("summary.json", result["summary_path"])
        evidence = (self.project / "main" / "dispatches" / record["dispatch_id"])
        self.assertTrue(evidence.is_dir())

    def test_failing_fixture_is_not_approved(self):
        job = self._job("MULTI_HUB_OK", expect_ok=False)
        job["_fixture"] = "WRONG_CONTENT\n"
        job["id"] = "req-A-002"
        record = self._submit_and_wait(job, "req-A-002")
        self.assertEqual(record["state"], D_COLLECTED)
        result = record["result"]
        counts = result["counts"]
        self.assertEqual(sum(int(value) for value in counts.values()), 1)
        self.assertNotIn("approved", counts)
        self.assertFalse(result["tasks"][0]["review_approved"])

    def test_dispatch_records_do_not_carry_the_radeon_pin(self):
        job = self._job("MULTI_HUB_OK", expect_ok=True)
        job["_fixture"] = "MULTI_HUB_OK\n"
        job["id"] = "req-A-003"
        record = self._submit_and_wait(job, "req-A-003")
        dispatch_json = json.loads(
            (
                self.project
                / "main"
                / "dispatches"
                / record["dispatch_id"]
                / "dispatch.json"
            ).read_text(encoding="utf-8-sig")
        )
        self.assertNotEqual(dispatch_json.get("experiment_profile"), "radeon-cloud")

    def test_release_manifest_still_verifies(self):
        import subprocess
        import sys

        completed = subprocess.run(
            [sys.executable, "-B", str(SKILL_DIR / "tools" / "release.py"), "verify"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        payload = json.loads(completed.stdout)
        self.assertTrue(payload["valid"])
        self.assertEqual(payload["changed"], [])


class OfflineZeroCallTests(unittest.TestCase):
    """A09: the offline regression must not touch any provider."""

    def test_mock_profile_never_builds_a_dsh_adapter(self):
        from multi_hub.adapters import MockAdapter, MockRuntime, build_adapter
        from multi_hub.config import load_config, resolve_profile

        tmp = temp_dir()
        config = load_config(write_config(tmp))
        roles = resolve_profile(config, "mock")
        for role in ("hub", "sub", "checker"):
            self.assertEqual(roles[role]["adapter"], "mock")
        adapter = build_adapter(
            roles["hub"], config, tmp, MockRuntime({"block_until": 0}, ["A"]), "A"
        )
        self.assertIsInstance(adapter, MockAdapter)

    def test_offline_run_makes_no_provider_calls(self):
        tmp = temp_dir()
        config_path = write_config(tmp, mock={"block_until": 0})
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="zero provider calls",
            )
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=150)
            for turn in platform.store.turns(run_id):
                self.assertEqual(turn["route"]["adapter"], "mock")
                self.assertEqual(turn["usage_source"], "mock_estimate")
            for dispatch in platform.store.dispatches(run_id):
                self.assertEqual(dispatch["request"].get("action", {}).get("risk", "low"), "low")
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
