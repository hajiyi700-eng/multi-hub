import hashlib
import concurrent.futures
import pathlib
import sys
from unittest.mock import patch

from multi_hub import protocol
from test_hub_subtasks import Base


class PinnedExecutionTests(Base):
    def _approve(self, targets, verifier=None, with_proposal=False):
        run_id = self._run()
        items = [{"proposal_id": "proposal-A-01", "version": 1, "title": "trial", "hub_id": "A"}] if with_proposal else []
        body = {"title": "pinned", "items": items, "execution_tasks": [
            {"title": f"produce {path}", "owner_hub": "A", "target_files": [path],
             "acceptance": ["output bytes match"], "checks": []} for path in targets]}
        if verifier:
            body["joint_verifiers"] = [verifier]
        digest = protocol.plan_sha256(body)
        with self.store.tx() as conn:
            if with_proposal:
                self.store.upsert_proposal(conn, run_id=run_id, proposal_id="proposal-A-01", version=1,
                    hub_id="A", title="trial", approach="trial", assumptions=[], verification="verify", evidence_ids=[],
                    cites=[], sha256="proposal")
            self.store.set_phase(conn, run_id, protocol.PHASE_AWAITING_APPROVAL)
            self.store.add_plan(conn, run_id=run_id, plan_id="design", version=1, author_hub="A", sha256=digest, body=body)
        with patch.object(self.scheduler, "_start_execution"):
            self.scheduler.approve(run_id, plan_id="design", version=1, plan_sha256=digest, approver="owner")
        return run_id, digest

    def _worker_result(self, run_id, digest, index, target):
        project = self.scheduler.run_dir(run_id) / "integration" / "adms"
        workspace = f"subagent-{index}"
        path = project / workspace / target
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"verified contents for {target}", encoding="utf-8")
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        key = f"{run_id}:exec-{index:02d}"
        approval = self.store.granted_approval(run_id)
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING)
            self.store.create_dispatch(conn, request_key=key, run_id=run_id, hub_id="A", purpose="execution",
                state="collected", project_dir=str(project), jobs_path=str(project / "jobs.json"), jobs_sha256="job",
                request={"task_index": index, "workspace": workspace, "plan_sha256": digest, "approval_id": approval["approval_id"],
                         "action": {"acceptance": ["output bytes match"], "expected_outputs": [target]}})
            self.store.update_dispatch(conn, key, dispatch_id=f"native-{index}", result_json={"counts": {"approved": 1},
                "tasks": [{"review_approved": True, "approved_artifacts": [{"path": str(path), "sha256": sha}]}]})
        self.scheduler._publish_dispatch_result(self.store.run(run_id), self.store.dispatch(key))
        return path

    def test_recovery_rebuilds_signed_requests_and_never_adds_them_twice(self):
        run_id, _ = self._approve(["integration/a.md", "integration/b.md"])
        with patch.object(self.scheduler.bridge, "ensure_project"), patch.object(self.scheduler.bridge, "_run", return_value=(0, "", "")) as start:
            self.scheduler.recover()
            self.scheduler.recover()
        self.assertEqual(start.call_count, 2)
        self.assertEqual(len(self.store.execution_manifest(run_id)["signed"]["tasks"]), 2)
        self.assertEqual(len(self.store.dispatches(run_id)), 2)

    def test_late_changed_or_missing_bytes_fail_even_after_pass(self):
        for scenario in ("changed", "missing"):
            with self.subTest(scenario=scenario):
                run_id, digest = self._approve(["integration/a.md", "integration/b.md"])
                self._worker_result(run_id, digest, 1, "integration/a.md")
                path = self._worker_result(run_id, digest, 2, "integration/b.md")
                if scenario == "changed":
                    path.write_text("changed after review", encoding="utf-8")
                else:
                    path.unlink()
                self.scheduler._tick_executing(self.store.run(run_id))
                self.assertEqual(self.store.run(run_id)["phase"], protocol.PHASE_FAILED)
                self.assertIsNone(self.store.execution_manifest(run_id)["published"])

    def test_signed_version_and_joint_gate_drive_publication(self):
        for code in (0, 1):
            with self.subTest(verifier_exit=code):
                self.scheduler.config["verifiers"] = [{"name": "joint", "stage": "delivery",
                    "argv": [sys.executable, "-c", "import pathlib,sys; assert len(list(pathlib.Path('integration').glob('*.md'))) == 2; sys.exit(" + str(code) + ")"]}]
                run_id, digest = self._approve(["integration/a.md", "integration/b.md"], "joint")
                self._worker_result(run_id, digest, 1, "integration/a.md")
                self._worker_result(run_id, digest, 2, "integration/b.md")
                with self.store.tx() as conn:
                    self.store.add_plan(conn, run_id=run_id, plan_id="newer", version=2, author_hub="B", sha256="next", body={})
                self.scheduler._tick_executing(self.store.run(run_id))
                publication = self.store.execution_manifest(run_id)["published"]
                if code:
                    self.assertIsNone(publication)
                    self.assertEqual(self.store.run(run_id)["phase"], protocol.PHASE_FAILED)
                else:
                    self.assertEqual((publication["version"], publication["plan_sha256"]), (1, digest))
                    self.assertTrue(all(pathlib.Path(item["path"]).is_file() for item in publication["artifacts"]))
                    self.scheduler._tick_executing(self.store.run(run_id))
                    self.assertEqual(len(self.store.events(run_id, types=["delivery_settled"])), 1)

    def test_verified_counterexample_after_signing_blocks_publication(self):
        run_id, digest = self._approve(["integration/a.md"], with_proposal=True)
        self._worker_result(run_id, digest, 1, "integration/a.md")
        with self.store.tx() as conn:
            self.store.add_evidence(conn, run_id=run_id, evidence_id="ev-9999", hub_id=None, summary="confirmed",
                conditions="same conditions", source_kind="dispatch", source_ref="checker", status="verified", path=None, sha256=None,
                target_proposal_id="proposal-A-01", target_version=1,
                detail={"challenge_outcome": "confirmed", "constraint_refs": [1]})
        self.scheduler._tick_executing(self.store.run(run_id))
        self.assertIsNone(self.store.execution_manifest(run_id)["published"])
        self.assertIn("ev-9999", self.store.run(run_id)["error"])

    def test_competing_recovery_workers_publish_once(self):
        run_id, digest = self._approve(["integration/a.md", "integration/b.md"])
        self._worker_result(run_id, digest, 1, "integration/a.md")
        self._worker_result(run_id, digest, 2, "integration/b.md")
        run = self.store.run(run_id)
        with concurrent.futures.ThreadPoolExecutor(2) as workers:
            list(workers.map(self.scheduler._tick_executing, [run, run]))
        self.assertEqual(len(self.store.events(run_id, types=["completed"])), 1)
        self.assertEqual(len(self.store.execution_manifest(run_id)["published"]["artifacts"]), 2)
