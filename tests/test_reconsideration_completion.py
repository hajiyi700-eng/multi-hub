"""Exercise signable subsets, versioned probe execution and retained artifacts."""

import pathlib
import sys
import tempfile
import unittest

from harness import Platform, write_config
from multi_hub import diagnostic_probes, handoff, protocol, reconsideration


def task(name, output, **extras):
    return {"task_key": name, "title": name, "purpose": f"Implement {name}", "target_files": [output],
            "acceptance": ["Output is checked by the integration test"], "checks": [], "inputs": [],
            "depends_on": [], "requires_common": [], "stage": 0, **extras}


class CompletionTests(unittest.TestCase):
    def test_preflight_sends_independent_work_and_reports_missing_dependency_chain(self):
        route = {"adapter": "mock"}
        tasks = [task("fifo", "fifo.txt", acceptance=["TBD"]),
                 task("controller", "controller.txt", depends_on=["fifo.txt"]),
                 task("tb", "tb.txt", depends_on=["controller.txt"]),
                 task("wire", "wire.txt", depends_on=["undefined.txt"]),
                 task("counter", "counter.txt")]
        scopes, checks = handoff.ready_scopes([{"id": "common", "route": route, "tasks": tasks}], lambda p: p)
        self.assertEqual([entry["task_key"] for entry in scopes[0]["tasks"]], ["counter"])
        self.assertCountEqual([entry["title"] for entry in checks], ["fifo", "controller", "tb", "wire"])
        self.assertIn("undefined.txt", next(entry["reason"] for entry in checks if entry["title"] == "wire"))

    def test_structured_probe_reproduces_roundtrip_without_model_authored_command(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "encoder.py").write_text("def encode(x): return x + 7", encoding="utf-8")
        decoder = root / "decoder.py"
        decoder.write_text("def decode(x): return x - 8", encoding="utf-8")
        raw = {"runner": "python_calls", "files": ["encoder.py", "decoder.py"], "contract": "Round trip",
               "hypothesis": "Defaults disagree", "argv": ["unapproved-operator-command"],
               "calls": [{"module": "encoder", "function": "encode", "args": [3]},
                         {"module": "decoder", "function": "decode", "args": [{"result": 0}], "expect": 3}]}
        spec = diagnostic_probes.compile_specs([raw], {"encoder.py", "decoder.py"}, {}, lambda p: p)[0]
        self.assertNotIn("argv", spec)
        self.assertEqual(diagnostic_probes.execute(root, spec)["status"], "contract_failed")
        decoder.write_text("def decode(x): return x - 7", encoding="utf-8")
        self.assertEqual(diagnostic_probes.execute(root, spec)["status"], "passed")
        raw["calls"][0]["module"] = "os"
        with self.assertRaises(protocol.ProtocolError):
            diagnostic_probes.compile_specs([raw], {"encoder.py", "decoder.py"}, {}, lambda p: p)

    def test_child_preserves_independent_bytes_holds_downstream_and_gates_full_assembly(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        archive = root / "reference" / "phase-one" / "artifacts"
        archive.mkdir(parents=True)
        files = {"fifo.txt": [], "controller.txt": ["fifo.txt"],
                 "tb.txt": ["controller.txt"], "counter.txt": []}
        inventory = {}
        for name, dependencies in files.items():
            file = archive / name
            file.write_text("old " + name, encoding="utf-8")
            inventory[name] = {"sha256": protocol.file_sha256(str(file)), "scope": "common",
                               "archive": f"artifacts/{name}", "known_owner": True,
                               "depends_on": dependencies, "contracts": []}
        argv = [sys.executable, "-B", "-c"]
        ready = root / "controller-verified"
        checkpoint = {
            "inventory": inventory,
            "delivery_verifiers": [{"name": "all", "argv": argv + [
                "from pathlib import Path; assert all(Path(x).is_file() for x in "
                "('fifo.txt','controller.txt','tb.txt','counter.txt')); "
                "assert Path('counter.txt').read_text()=='old counter.txt'"]}],
            "reuse_verifiers": [{"name": "controller-recheck", "argv": argv + [
                f"from pathlib import Path; assert Path({str(ready)!r}).is_file(); "
                "assert 'Mock artifact' in Path('fifo.txt').read_text(); "
                "assert Path('controller.txt').read_text()=='old controller.txt'"]}],
        }
        app = Platform(write_config(root))
        self.addCleanup(app.stop)
        scheduler, store = app.scheduler, app.store
        run_id = scheduler.create_run(task_body="Change FIFO", profile="mock", project_dir=str(root),
                                      limits={"workflow": "branched"}, reconsideration=checkpoint)["run"]["run_id"]
        run = store.run(run_id)
        common = {"id": "common", "proposal_id": "proposal-A-01", "version": 1, "title": "FIFO",
                  "approach": "Replace FIFO", "tasks": [task("fifo", "fifo.txt")]}
        branch = {"id": "branch-tb", "proposal_id": "proposal-B-01", "version": 1, "title": "Bench",
                  "approach": "Update the bench",
                  "tasks": [task("testbench", "tb.txt", requires_retained=["controller.txt"]),
                            task("notes", "notes.txt", requires_retained=["controller.txt"],
                                 needs_detail="Specify which revision the notes cover")]}
        body = {"workflow": "branched", "common_error": None, "approval_ready": True, "blocking_failures": [],
                "consensus": [common], "branches": [branch], "alternatives": [],
                "docket": {"constraints": run["constraints"], "goal": run["limits"]["goal"], "evidence": [],
                           "proposals": [common, branch]}}

        def write_plan(version):
            digest = protocol.canonical_sha256(body)
            with store.tx() as conn:
                store.add_plan(conn, run_id=run_id, plan_id="branch-plan", version=version,
                               author_hub="platform", body=body, sha256=digest)
                store.set_phase(conn, run_id, protocol.PHASE_AWAITING_APPROVAL)
            return digest

        with self.assertRaisesRegex(protocol.ProtocolError, "controller.txt"):
            scheduler.preview_handoff(run_id, plan_id="branch-plan", version=1,
                                      plan_sha256=write_plan(1), branches=["branch-tb"])
        branch["original"] = {"artifact_dispositions": [{"path": "controller.txt", "state": "kept_valid",
                             "verification_task_key": None, "verifier": "controller-recheck"}]}
        sha = write_plan(2)
        preview = scheduler.preview_handoff(run_id, plan_id="branch-plan", version=2,
                                            plan_sha256=sha, branches=["branch-tb"])
        impact = preview["scopes"]["branch-tb"]["artifact_impact"]
        self.assertIn("依赖改动 fifo.txt", impact["controller.txt"]["reasons"])
        self.assertEqual(impact["counter.txt"]["reasons"], [])
        scheduler.approve(run_id, plan_id="branch-plan", version=2, plan_sha256=sha, branches=["branch-tb"],
                          approver="owner", handoff_sha256=preview["manifest_sha256"])
        app.start()
        app.wait_phase(run_id, "failed", timeout=90)
        carry_id = impact["controller.txt"]["verification_scope"]
        blocked = store.execution_manifest(run_id)["published"]["scopes"]
        self.assertEqual(blocked[carry_id]["status"], "failed")
        self.assertEqual(blocked["branch-tb"]["status"], "blocked")
        self.assertIsNone(store.dispatch(f"{run_id}:branch-tb"))
        ready.touch()
        scheduler.retry_branch_task(run_id, carry_id, None, actor="owner", mode="rerun_scope")
        app.wait_phase(run_id, "completed", "failed", timeout=90)
        state = store.execution_manifest(run_id)["published"]
        result = state["scopes"]["branch-tb"]
        self.assertEqual(result["status"], "published", result)
        self.assertEqual({file["path"] for file in result["artifacts"]}, set(files))
        self.assertEqual(result["joint_verifiers"][0]["name"], "all")
        verified = state["scopes"][carry_id]
        self.assertEqual(verified["joint_verifiers"][0]["name"], "controller-recheck")
        self.assertIn(carry_id, result["upstream_results"])
        scheduler.supplement_handoff(run_id, "branch-tb-task-notes", actor="owner",
                                     parent_sha256=store.execution_manifest(run_id)["signed"]["handoff_manifest"]["manifest_sha256"],
                                     clarification="Document the signed FIFO revision")
        app.wait_phase(run_id, "completed", timeout=90)
        final = store.execution_manifest(run_id)
        scope_id = final["supplements"][0]["signed"]["scopes"][0]["id"]
        supplement = final["published"]["scopes"][scope_id]
        self.assertEqual(supplement["status"], "published", supplement)
        self.assertEqual({file["path"] for file in supplement["artifacts"]}, {*files, "notes.txt"})

    def test_cross_run_ballot_records_previous_vote_and_validates_both_change_tracks(self):
        root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory(ignore_cleanup_errors=True)))
        app = Platform(write_config(root))
        self.addCleanup(app.stop)
        scheduler, store = app.scheduler, app.store
        original = {"proposal_id": "old-p", "version": 5, "original": {"decision_key": "fifo-latency"}}
        old_vote = {"proposal_id": "old-p", "version": 5, "verdict": "support",
                    "reason": "one cycle", "evidence_ids": []}
        prior = reconsideration.previous_ballots(
            "old-run", {"sha256": "old-docket", "proposals": [original]}, [
                {"from_hub": seat, "message_id": f"old-msg-{seat}",
                 "payload": {"docket_sha256": "old-docket", "votes": [old_vote]}} for seat in ("A", "B")
            ])
        run_id = scheduler.create_run(task_body="Reconsider FIFO", profile="mock", project_dir=str(root),
                                      limits={"workflow": "branched"}, constraints=["clock closure"],
                                      reconsideration={"previous_ballots": prior})["run"]["run_id"]
        run = store.run(run_id)
        docket = {"sha256": "new-docket", "proposals": [
            {"proposal_id": "new-p", "version": 1, "decision_key": "fifo-latency", "eligible": True}
        ], "evidence": [{"evidence_id": "verified", "status": "verified",
                        "target_proposal_id": "new-p", "target_version": 1}]}
        with store.tx() as conn:
            store.add_message(conn, run_id=run_id, kind="ballot_open", from_hub=None, to=[], payload=docket)
        base = {"proposal_id": "new-p", "version": 1, "verdict": "object", "reason": "two-cycle tradeoff",
                "evidence_ids": []}

        def submit(seat, vote):
            scheduler._record_branch_vote(run, {"hub_id": seat}, {"docket_sha256": "new-docket", "votes": [vote]}, seat)

        with self.assertRaisesRegex(protocol.ProtocolError, "改票"):
            submit("A", dict(base))
        with self.assertRaisesRegex(protocol.ProtocolError, "核验证据"):
            submit("A", {**base, "change": {"kind": "empirical_refutation"}})
        submit("A", {**base, "change": {"kind": "empirical_refutation"}, "evidence_ids": ["verified"]})
        tradeoff = {"kind": "tradeoff_concession", "dimension": "clock frequency",
                    "acceptance": "synthesizes within the constraint", "constraint_refs": [1]}
        with self.assertRaisesRegex(protocol.ProtocolError, "代价"):
            submit("B", {**base, "change": tradeoff})
        submit("B", {**base, "change": {**tradeoff, "cost": "one extra cycle"}})
        votes = scheduler._branch_messages(run_id, "ballot_vote")
        self.assertEqual([row["payload"]["votes"][0]["previous_vote"]["message_id"] for row in votes],
                         ["old-msg-A", "old-msg-B"])
