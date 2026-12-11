"""Exercise frozen signing, local amendments, and real assembled verification."""

import copy
import json
import pathlib
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from harness import Platform, write_config
from multi_hub import evidence_replay, handoff, protocol
from multi_hub.adapters import MockAdapter, TurnResult
from multi_hub.branch_validation import DeliveryVerificationFailed, select_repair_reviewer
from multi_hub.branch_workflow import BranchWorkflow
from multi_hub.scheduler import RunStateError


class HandoffTests(unittest.TestCase):
    def test_native_continuation_keeps_cwd_but_stages_outputs_under_repair_scope(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        original = root / "adms" / "subagent-2"
        original.mkdir(parents=True)
        output = original / "decoder.py"
        output.write_text("original build", encoding="utf-8")
        report = root / "failure.json"
        report.write_text("{}", encoding="utf-8")
        platform = Platform(write_config(root))
        self.addCleanup(platform.stop)
        scheduler = platform.scheduler
        fixture_route = {"adapter": "dsh", "provider": "deepseek-official", "model": "deepseek-flash",
                         "reasoning": "high"}
        item = {"task_key": "fix", "title": "Repair decoder", "purpose": "Align the default",
                "proposal": "p", "approach": "Change the default", "target_files": ["decoder.py"],
                "acceptance": ["keeps explicit offsets"], "checks": [], "stage": 0, "depends_on": [],
                "requires_common": [], "resume_session_id": "session-fixture"}
        scope = {"id": "repair-fixture", "route": fixture_route, "tasks": [item], "sha256": "fixture",
                 "repair": {"receipt_path": str(report), "receipt_sha256": protocol.file_sha256(str(report))}}
        run_id = scheduler.create_run(task_body="Repair", project_dir=str(root), profile="mock")["run"]["run_id"]
        run = platform.store.run(run_id)
        frozen = [("decoder.py", output, protocol.file_sha256(str(output)), "checks")]
        with (patch.object(scheduler, "_native_repair_workdir", return_value=original),
              patch.object(scheduler, "_repair_base", return_value=frozen),
              patch.object(scheduler.bridge, "ensure_project"),
              patch.object(scheduler.bridge, "submit") as submit):
            scheduler._submit_branch_scope(run, scope, f"{run_id}:repair-fixture", root / "unused", {})
        launch = submit.call_args.kwargs
        job = launch["job"][0]
        self.assertEqual(launch["project_dir"], original.parent)
        self.assertEqual(job["workspace"], original.name)
        self.assertEqual(job["session_id"], "session-fixture")
        self.assertEqual(job["outputs"], ["subagent-2/repairs/repair-fixture/decoder.py"])
        self.assertEqual(job["checks"][-2]["cwd"], "subagent-2/repairs/repair-fixture")
        self.assertEqual(job["checks"][-1]["cwd"], "subagent-2")
        self.assertEqual(output.read_text(encoding="utf-8"), "original build")

    def test_automatic_replay_survives_restart_and_cannot_clear_changed_inputs(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        refs = root / "reference"
        refs.mkdir()
        contract = refs / "contract.txt"
        contract.write_text("correct", encoding="utf-8")
        (refs / "runtime.txt").write_text("runtime-v1", encoding="utf-8")
        config_path = write_config(root, verifiers=[{
            "name": "contract", "stage": "recheck", "satisfies_constraints": [1],
            "argv": [sys.executable, "-B", "-c",
                     "from pathlib import Path; assert Path('reference/contract.txt').read_text() == 'correct'"],
        }])
        platform = Platform(config_path)
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Proof replay", project_dir=str(root), profile="mock",
                                    constraints=["contract check passes"], limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        replay = evidence_replay.freeze_replay(platform.config, "contract", [1])
        proposal = {"proposal_id": "candidate", "version": 2, "original": {
            "execution_tasks": [{"inputs": ["reference/contract.txt", "reference/runtime.txt"]}],
        }}
        with store.tx() as conn:
            store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
            store.upsert_proposal(
                conn, run_id=run_id, proposal_id="candidate", version=2, hub_id="A", title="Revised",
                approach="Correct the reference contract", assumptions=[], verification=None,
                evidence_ids=[], cites=[], sha256="candidate-v2",
            )
            store.add_evidence(
                conn, run_id=run_id, evidence_id="ev-old", hub_id="A", summary="Old blocker",
                conditions="Old contract", status="verified", source_kind="dispatch", source_ref="scope",
                path=None, sha256=None, target_proposal_id="candidate", target_version=1,
                detail={"violated_constraint_ids": [1], "anchor": {
                    "path": "reference/contract.txt", "sha256": "old-content",
                    "runtime_files": {"reference/runtime.txt": protocol.file_sha256(str(refs / "runtime.txt"))},
                }, "repro_receipt": {"replay": replay}},
            )
        run = store.run(run_id)
        proposal["mandatory_rechecks"] = scheduler._branch_mandatory_rechecks(run, proposal)
        docket = {"proposals": [proposal]}
        self.assertTrue(scheduler._advance_frozen_rechecks(run, docket))
        for future in list(scheduler._frozen_recheck_futures.values()):
            self.assertEqual(future.result(timeout=20)["status"], "passed")
        revived = Platform(config_path)
        self.addCleanup(revived.stop)
        self.assertTrue(revived.scheduler._advance_frozen_rechecks(run, docket))
        self.assertEqual(revived.scheduler._branch_mandatory_rechecks(run, proposal), [])
        self.assertEqual(len(list((scheduler.run_dir(run_id) / "rechecks").glob("*.json"))), 1)
        contract.write_text("still incorrect", encoding="utf-8")
        self.assertEqual(revived.scheduler._branch_mandatory_rechecks(run, proposal)[0]["state"], "needs_recheck")

    def test_review_family_does_not_depend_on_cli_or_claim_unknown_as_heterogeneous(self):
        first = {"model": "deepseek-v4", "adapter": "dsh"}
        same_family = {"model": "deepseek-v4", "adapter": "claude"}
        other = {"model": "gpt-6.2-astra", "adapter": "codex"}
        selected, coverage = select_repair_reviewer([same_family, other], [first])
        self.assertEqual(selected, other)
        self.assertTrue(coverage["heterogeneous"])
        with self.assertRaises(protocol.ProtocolError):
            select_repair_reviewer([other], [{"model": "unknown-gateway"}], strict=True)

    def test_revised_candidate_keeps_or_rechecks_blockers_until_current_refutation(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        reference = root / "reference"
        reference.mkdir()
        contract = reference / "contract.txt"
        runtime = reference / "runtime.txt"
        contract.write_text("initial interface", encoding="utf-8")
        runtime.write_text("runtime version 1", encoding="utf-8")
        platform = Platform(write_config(root))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Check versioned blockers", project_dir=str(root),
                                    profile="mock", limits={"workflow": "branched"}, constraints=["keep interface"])
        run_id = view["run"]["run_id"]
        run = store.run(run_id)
        proposal = {"proposal_id": "candidate", "version": 2,
                    "original": {"execution_tasks": [{"inputs": ["reference/contract.txt"]}]}}

        def evidence(tag, version, details):
            with store.tx() as conn:
                store.add_evidence(conn, evidence_id=tag, run_id=run_id, hub_id="A",
                                   summary="deterministic check", conditions="frozen inputs", status="verified",
                                   source_kind="dispatch", source_ref=tag, target_proposal_id="candidate",
                                   target_version=version, path=None, sha256=None, detail=details)

        evidence("ev-old", 1, {"violated_constraint_ids": [1], "anchor": {
            "path": "reference/contract.txt", "sha256": protocol.file_sha256(str(contract)),
            "runtime_files": {"reference/runtime.txt": protocol.file_sha256(str(runtime))},
        }})
        self.assertEqual(scheduler._branch_mandatory_rechecks(run, proposal)[0]["state"], "confirmed_unchanged")
        runtime.write_text("runtime version 2", encoding="utf-8")
        self.assertEqual(scheduler._branch_mandatory_rechecks(run, proposal)[0]["state"], "needs_recheck")
        evidence("ev-current", 2, {"challenge_outcome": "refuted", "rechecks_evidence_id": "ev-old"})
        self.assertEqual(scheduler._branch_mandatory_rechecks(run, proposal), [])
    def test_preview_is_binding_and_local_supplement_preserves_an_inflight_scope(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        source = root / "spec.txt"
        source.write_text("one", encoding="utf-8")
        platform = Platform(write_config(root)).start()
        self.addCleanup(platform.stop)
        original = MockAdapter._script
        start = threading.Event()
        release = threading.Event()
        submit = BranchWorkflow._submit_branch_scope

        def script(adapter, request):
            result = original(adapter, request)
            if request.purpose == "explore" and request.hub_id == "A":
                tasks = result["actions"][0]["execution_tasks"]
                tasks[0].update(task_key="core", inputs=["spec.txt"])
                tasks.append({
                    "task_key": "test", "title": "Regression", "purpose": "Validate the core interface",
                    "needs_detail": "Choose the input behavior", "acceptance": ["Reports the agreed behavior"],
                    "target_files": ["regression.md"], "depends_on": tasks[0]["target_files"], "stage": 1,
                })
            return result

        def hold(self, run, scope, *args, **kwargs):
            if scope["id"] == "common":
                start.set()
                if not release.wait(30):
                    raise AssertionError("test failed to release original scope")
            return submit(self, run, scope, *args, **kwargs)

        with patch.object(MockAdapter, "_script", script), patch.object(BranchWorkflow, "_submit_branch_scope", hold):
            scheduler, store = platform.scheduler, platform.store
            view = scheduler.create_run(task_body="Verify signed handoff", project_dir=str(root), profile="mock",
                                        constraints=["keep interface stable"], limits={"workflow": "branched"})
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=45)
            plan = store.latest_plan(run_id)
            choice = dict(plan_id=plan["plan_id"], version=plan["version"], plan_sha256=plan["sha256"], branches=[])
            preview = scheduler.preview_handoff(run_id, **choice)
            self.assertEqual([p["task_id"] for p in preview["needs_detail"]], ["common-task-test"])
            source.write_text("two", encoding="utf-8")
            with self.assertRaisesRegex(RunStateError, "预览已变更"):
                scheduler.approve(run_id, **choice, approver="owner", handoff_sha256=preview["manifest_sha256"])
            preview = scheduler.preview_handoff(run_id, **choice)
            scheduler.approve(run_id, **choice, approver="owner", handoff_sha256=preview["manifest_sha256"])
            try:
                self.assertTrue(start.wait(15))
                before = store.execution_manifest(run_id)
                base = before["signed"]["handoff_manifest"]
                self.assertEqual(base["global"]["constraints"], [{"id": 1, "text": "keep interface stable"}])
                parent_sha = base["manifest_sha256"]
                scheduler.supplement_handoff(run_id, "common-task-test", actor="owner",
                                             parent_sha256=parent_sha, clarification="Reject invalid input")
                after = store.execution_manifest(run_id)
                amendment = after["supplements"][0]
                self.assertEqual(before["signed"], after["signed"])
                updated = amendment["signed"]["handoff_manifest"]
                self.assertEqual(updated["global_sha256"], base["global_sha256"])
                self.assertNotEqual(updated["manifest_sha256"], parent_sha)
                self.assertEqual(list(updated["task_slices"]), ["common-task-test"])
                changed = copy.deepcopy(before["signed"])
                changed["scopes"][0]["tasks"][0]["acceptance"] = ["mutated"]
                with self.assertRaises(protocol.ProtocolError):
                    handoff.validate_manifest(changed, approval_id=before["approval_id"])
            finally:
                release.set()
            platform.wait_phase(run_id, "completed", "failed", timeout=85)
            delivery = store.execution_manifest(run_id)["published"]
            supplement = amendment["signed"]["scopes"][0]["id"]
            self.assertEqual(delivery["status"], "complete", delivery)
            self.assertEqual(delivery["scopes"][supplement]["status"], "published")
            self.assertEqual(store.dispatch(f"{run_id}:common")["request"]["manifest_sha256"], parent_sha)
            receipt = store.dispatch(f"{run_id}:{supplement}")
            self.assertEqual(receipt["result"]["tasks"][0]["task_id"], "common-task-test")

    def test_failed_gate_archives_cross_module_version_and_replays(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        platform = Platform(write_config(root))
        self.addCleanup(platform.stop)
        module = root / "logic.py"
        adapter = root / "wire.py"
        module.write_text("def result(): return 3\n", encoding="utf-8")
        adapter.write_text("from logic import result\nvalue = result()\n", encoding="utf-8")
        destination = root / "branches" / "common" / "published"
        scope = {"id": "common", "sha256": "scope", "tasks": []}
        signed = {"plan_id": "branch-plan", "version": 1, "sha256": "plan",
                  "joint_verifiers": [{"name": "interface", "argv": [
                      sys.executable, "-B", "-c", "from wire import value; assert value == 4, 'boundary mismatch'",
                  ]}]}
        snapshot = {"signed": signed, "approval_id": "apr_1"}

        def artifacts():
            return [(item.name, item, protocol.file_sha256(str(item)), "checks") for item in (module, adapter)]

        for _ in range(2):
            with self.assertRaises(DeliveryVerificationFailed) as failed:
                platform.scheduler._run_branch_joint_verifiers({}, scope, snapshot, artifacts(), destination)
        receipt_path = pathlib.Path(failed.exception.receipt["receipt_path"])
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        self.assertIn("boundary mismatch", receipt["verifiers"][0]["stderr"])
        self.assertEqual(len(list((destination.parent / "validation").iterdir())), 1)
        self.assertFalse(destination.exists())
        module.write_text("def result(): return 4\n", encoding="utf-8")
        result = platform.scheduler._run_branch_joint_verifiers({}, scope, snapshot, artifacts(), destination)
        self.assertEqual(result[0]["exit_code"], 0)
        self.assertIn("return 3", (receipt_path.parent / "artifacts" / "logic.py").read_text(encoding="utf-8"))
        signed["diagnostic_probes"] = [{"name": "private implementation", "argv": [
            sys.executable, "-B", "-c", "from pathlib import Path; assert 'return 3' in Path('logic.py').read_text()",
        ]}]
        diagnostic = platform.scheduler._run_branch_joint_verifiers(
            {}, scope, snapshot, artifacts(), destination, diagnostic=True,
        )[0]
        self.assertEqual(diagnostic["classification"], "needs_probe_review")
        self.assertNotEqual(diagnostic["fingerprint"], receipt["fingerprint"])
        self.assertEqual(platform.scheduler._run_branch_joint_verifiers(
            {}, scope, snapshot, artifacts(), destination,
        )[0]["exit_code"], 0)
        signed["joint_verifiers"] = [{"name": "missing tooling", "argv": [str(root / "never-installed.exe")]}]
        with self.assertRaises(DeliveryVerificationFailed) as no_tool:
            platform.scheduler._run_branch_joint_verifiers({}, scope, snapshot, artifacts(), destination)
        self.assertEqual(no_tool.exception.receipt["classification"], "environment_blocked")

    def test_integration_repair_can_write_signed_glue_and_publishes_assembled_copy(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        config = write_config(root, verifiers=[{
            "name": "wiring", "stage": "delivery", "argv": [
                sys.executable, "-B", "-c",
                "from pathlib import Path; assert Path('interface.md').is_file(); assert Path('registry.txt').is_file()",
            ],
        }])
        platform = Platform(config).start()
        self.addCleanup(platform.stop)
        original = MockAdapter._script

        def script(adapter, request):
            result = original(adapter, request)
            if request.purpose == "explore" and request.hub_id == "A":
                result["actions"][0]["integration_write_paths"] = ["registry.txt"]
                if "二期重议" in request.prompt:
                    result["actions"][0]["execution_tasks"][0]["target_files"].append("registry.txt")
            return result

        with patch.object(MockAdapter, "_script", script):
            scheduler, store = platform.scheduler, platform.store
            view = scheduler.create_run(task_body="Verify wiring repair", project_dir=str(root),
                                        profile="mock", limits={"workflow": "branched"})
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=45)
            plan = store.latest_plan(run_id)
            scheduler.approve(run_id, plan_id=plan["plan_id"], version=plan["version"],
                              plan_sha256=plan["sha256"], approver="owner", branches=[])
            platform.wait_phase(run_id, "failed", timeout=75)
            signed = store.execution_manifest(run_id)
            failure = signed["published"]["scopes"]["common"]["delivery_failure"]
            args = dict(actor="owner", fingerprint=failure["fingerprint"], rationale="Add missing registry")
            with self.assertRaisesRegex(protocol.ProtocolError, "超范围"):
                scheduler.queue_branch_repair(run_id, "common", **args, kind="targeted_subtask_repair",
                                              task_id="common-task-1", paths=["registry.txt"])
            with self.assertRaisesRegex(protocol.ProtocolError, "超范围"):
                scheduler.queue_branch_repair(run_id, "common", **args, kind="branch_integration_repair",
                                              paths=["outside.txt"])
            probe = {"runner": "text_contains", "contract": "verifier:wiring", "files": ["interface.md"],
                     "hypothesis": "Interface artifact should remain available", "expect": "Mock artifact"}
            response = {"kind": "branch_integration_repair", "paths": ["registry.txt"],
                        "rationale": "The published interface has no registry", "diagnostic_probes": [probe]}
            reviewer = Mock()
            reviewer.run.return_value = TurnResult(ok=True, final_text=json.dumps(response))
            route = {"adapter": "dsh", "provider": "test", "model": "reviewer", "reasoning": "high"}
            with (patch("multi_hub.branch_workflow.select_repair_reviewer", return_value=(route, {})),
                  patch("multi_hub.branch_workflow.build_adapter", return_value=reviewer)):
                diagnosis = scheduler.diagnose_branch_repair(run_id, "common", fingerprint=failure["fingerprint"])
            self.assertEqual(diagnosis["probe_observations"][0]["status"], "passed")
            scheduler.queue_branch_repair(run_id, "common", **args, kind="branch_integration_repair",
                                          paths=["registry.txt"])
            scheduler.queue_branch_repair(run_id, "common", **args, kind="branch_integration_repair",
                                          paths=["registry.txt"])
            platform.wait_phase(run_id, "completed", timeout=75)
            latest = store.execution_manifest(run_id)
            self.assertEqual(signed["signed"], latest["signed"])
            self.assertEqual(len(latest["supplements"]), 1)
            repair_id = latest["supplements"][0]["signed"]["scopes"][0]["id"]
            repair = latest["published"]["scopes"][repair_id]
            self.assertEqual(repair["status"], "published", repair)
            self.assertEqual(repair["diagnostic_probes"][0]["spec"]["runner"], "text_contains")
            self.assertEqual({item["path"] for item in repair["artifacts"]}, {"interface.md", "registry.txt"})
            self.assertEqual(latest["published"]["scopes"]["common"]["status"], "failed")
            reopened = scheduler.open_reconsideration(
                run_id, "common", fingerprint=failure["fingerprint"], assumption="Registry is not implicit",
            )
            child_run = reopened["run"]
            checkpoint = child_run["limits"]["reconsideration"]
            self.assertEqual(checkpoint["parent_run_id"], run_id)
            self.assertEqual(checkpoint["delivery_verifiers"], signed["signed"]["joint_verifiers"])
            self.assertEqual(latest["signed"], store.execution_manifest(run_id)["signed"])
            prior = pathlib.Path(child_run["project_dir"]) / "reference" / "phase-one" / "artifacts" / "interface.md"
            self.assertEqual(protocol.file_sha256(str(prior)), checkpoint["artifacts"]["interface.md"])
            child_id = child_run["run_id"]
            platform.wait_phase(child_id, "awaiting_approval", timeout=45)
            child_plan = store.latest_plan(child_id)
            scheduler.approve(child_id, plan_id=child_plan["plan_id"], version=child_plan["version"],
                              plan_sha256=child_plan["sha256"], approver="owner", branches=[])
            platform.wait_phase(child_id, "completed", "failed", timeout=75)
            child_delivery = store.execution_manifest(child_id)["published"]
            self.assertEqual(child_delivery["status"], "complete", child_delivery)
            self.assertEqual(child_delivery["scopes"]["common"]["joint_verifiers"][0]["name"], "wiring")
