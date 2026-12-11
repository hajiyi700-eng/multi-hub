"""Exercise clerk voting and signed, isolated delivery through native ADMS."""

import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from harness import Platform, write_config
from multi_hub import prompts
from multi_hub.adapters import MockAdapter, TurnResult
from multi_hub.proc import popen_quiet, process_created_at
from multi_hub.protocol import ProtocolError
from multi_hub.server import Api


class BranchWorkflowTests(unittest.TestCase):
    def test_batch_retry_reuses_approved_native_tasks(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-batch-retry-", ignore_cleanup_errors=True))
        root = pathlib.Path(tmp)
        ready = root / "retry-ready"
        original = MockAdapter._script

        def fixture(adapter, request):
            output = original(adapter, request)
            if request.purpose == "explore" and request.hub_id == "B":
                tasks = output["actions"][0]["execution_tasks"]
                check = {"argv": [sys.executable, "-c",
                                  f"from pathlib import Path; assert Path({str(ready)!r}).is_file()"]}
                for name in ("first.txt", "second.txt"):
                    tasks.append({**tasks[0], "title": name, "target_files": [name], "checks": [check]})
            return output

        with patch.object(MockAdapter, "_script", fixture):
            platform = Platform(write_config(root)).start()
            self.addCleanup(platform.stop)
            scheduler, store = platform.scheduler, platform.store
            view = scheduler.create_run(task_body="Batch retry", project_dir=str(root), profile="mock",
                                        limits={"workflow": "branched"})
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=40)
            plan = store.latest_plan(run_id)
            scope = next(item["id"] for item in plan["body"]["branches"] if item["hub_id"] == "B")
            scheduler.approve(run_id, plan_id=plan["plan_id"], version=plan["version"],
                              plan_sha256=plan["sha256"], approver="owner", branches=[scope])
            platform.wait_phase(run_id, "completed", "failed", timeout=90)
            key = f"{run_id}:{scope}"
            before = store.dispatch(key)
            old_tasks = before["result"]["tasks"]
            self.assertEqual(len(old_tasks), 3)
            self.assertEqual([task["status"] == "approved" for task in old_tasks], [True, False, False])
            ready.touch()

            api = Api(scheduler, store, {"operator_token": "test-operator"})
            status, _ = api.handle("POST", f"/api/runs/{run_id}/branches/{scope}/retry", {},
                                   {"x-operator-token": "test-operator"}, json.dumps({"mode": "retry_failed"}).encode())
            self.assertEqual(status, 200)
            platform.wait_phase(run_id, "completed", timeout=90)
            after = store.dispatch(key)
            self.assertEqual(after["dispatch_id"], before["dispatch_id"])
            self.assertEqual([task["status"] for task in after["result"]["tasks"]], ["approved"] * 3)
            self.assertEqual([task["reused"] for task in after["result"]["tasks"]], [True, False, False])
            self.assertEqual(after["result"]["tasks"][0]["approved_artifacts"], old_tasks[0]["approved_artifacts"])

    def test_unanimous_overlapping_outputs_can_be_signed_as_isolated_alternatives(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-alternatives-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        platform = Platform(write_config(root))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Alternative implementations", profile="mock", project_dir=str(root),
                                    limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        run = store.run(run_id)
        build = dict(title="Implement", purpose="Deliver code", target_files=["src/tool.py"],
                     checks=[], acceptance=["验收声明的输出文件"], inputs=[], depends_on=[], requires_common=[], stage=0)
        check = {**build, "title": "Test", "target_files": ["tests/test_tool.py"],
                 "inputs": ["src/tool.py"], "depends_on": ["src/tool.py"], "stage": 1}
        proposals = [dict(proposal_id=f"proposal-{seat}-01", version=1, title=seat, approach=seat,
                          eligible=True, violations=[], original={"execution_tasks": tasks})
                     for seat, tasks in [("A", [build, check]), ("B", [build])]]
        common = {**build, "target_files": ["out/report.md"]}
        proposals.append(dict(proposal_id="proposal-C-01", version=1, title="Report", approach="Report",
                              eligible=True, violations=[], original={"execution_tasks": [common]}))
        votes = {seat: {f"{p['proposal_id']}@1": {"verdict": "support"} for p in proposals} for seat in "ABC"}
        docket = {"proposals": proposals, "constraints": run["constraints"], "goal": run["limits"]["goal"]}
        scheduler._compile_branch_plan(run, docket, votes)
        plan = store.latest_plan(run_id)
        self.assertTrue(plan["body"]["approval_ready"])
        self.assertEqual(check["inputs"], ["src/tool.py"])
        self.assertEqual(len(plan["body"]["consensus"]), 1)
        options = [item["id"] for item in plan["body"]["alternatives"]]
        self.assertEqual(options, ["branch-A-01-v1", "branch-B-01-v1"])
        signed = scheduler._sign_branch_plan(run, plan, options)
        self.assertEqual([scope["id"] for scope in signed["scopes"]], ["common", *options])
        self.assertEqual(signed["scopes"][1]["tasks"][1]["project_inputs"], {})

    def test_recovery_settles_direct_dispatch_with_or_without_receipt(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-direct-recovery-", ignore_cleanup_errors=True))
        root = pathlib.Path(folder)
        platform = Platform(write_config(root))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Direct recovery", profile="mock", limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        for key in ("missing", "complete"):
            dispatch_id = f"direct-{key}"
            with store.tx() as conn:
                store.create_dispatch(conn, request_key=key, run_id=run_id, hub_id="A", purpose="hub_task_request",
                                      state="launched", project_dir=str(root), jobs_path=str(root / "jobs.json"),
                                      jobs_sha256="fixture", request={"direct_adapter": "antigravity"})
                store.update_dispatch(conn, key, dispatch_id=dispatch_id)
            if key == "complete":
                path = root / "main" / "dispatches" / dispatch_id / "summary.json"
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps({"dispatch_id": dispatch_id, "dispatch_state": "completed",
                                            "finished": "receipt", "tasks": []}), encoding="utf-8")
        scheduler.recover()
        self.assertEqual(store.dispatch("missing")["state"], "interrupted")
        self.assertEqual(store.dispatch("complete")["state"], "collected")
        self.assertEqual(store.dispatch("complete")["result"]["finished"], "receipt")

    def test_legacy_synthesis_is_repaired_in_a_branched_turn(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-repair-", ignore_cleanup_errors=True))
        platform = Platform(write_config(pathlib.Path(folder)))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Repair test", profile="mock", limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, "exchanging")
            message_id, _ = store.add_message(conn, run_id=run_id, kind="operator_fact", from_hub=None,
                                              to=["A"], payload={"text": "Read before voting"})
            turn_id = store.create_turn(conn, run_id=run_id, hub_id="A", purpose="exchange",
                                        input_message_ids=[message_id], input_chars=18,
                                        route={"adapter": "mock"}, prompt_sha256="fixture")
            store.mark_delivered(conn, message_ids=[message_id], hub_id="A", turn_id=turn_id)
        legacy = {"kind": "synthesize", "title": "Old plan", "summary": "Old result",
                  "items": [{"proposal_id": "proposal-A-01", "version": 1}]}
        corrected = {"kind": "no_new_findings", "reason": "Existing candidates cover the new evidence"}
        replies = [TurnResult(ok=True, final_text=json.dumps({"actions": [action]}))
                   for action in (legacy, corrected)]
        with patch.object(MockAdapter, "run", side_effect=replies) as adapter:
            scheduler._run_turn(store.run(run_id), store.hub(run_id, "A"), turn_id,
                                "exchange", "fixture", [], 0)
        self.assertEqual(adapter.call_count, 2)
        repair = adapter.call_args.args[0]
        self.assertEqual(repair.purpose, "repair")
        self.assertTrue(repair.prompt.endswith(prompts.action_contract("branched")))
        self.assertNotIn('"kind":"synthesize"', prompts.action_contract("branched"))
        self.assertIn('"kind":"synthesize"', prompts.action_contract("legacy"))
        self.assertEqual(store.delivered_messages(run_id, "A")[0]["delivery_state"], "processed")

    @unittest.skipUnless(sys.platform == "win32", "Windows native process identity")
    def test_recovery_waits_for_live_process_and_replays_terminal_receipt(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-resume-", ignore_cleanup_errors=True))
        platform = Platform(write_config(pathlib.Path(folder)))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Recovery test", profile="mock", limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        with store.tx() as conn:
            store.set_phase(conn, run_id, "exploring")
            turn_id = store.create_turn(conn, run_id=run_id, hub_id="A", purpose="explore", route={"adapter": "codex"},
                                        input_message_ids=[], input_chars=1, prompt_sha256="fixture")
            store.update_hub(conn, run_id, "A", status="running")
        answer = json.dumps({"actions": [{
            "kind": "proposal", "title": "Resume original", "approach": "Replay its receipt",
            "assumptions": ["Fixture"], "verification": "Check completed event",
        }]})
        receipt = "\n".join(json.dumps(event) for event in [
            {"type": "thread.started", "thread_id": "test-session"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": answer}},
            {"type": "turn.completed", "usage": {"input_tokens": 1, "output_tokens": 1}},
        ])
        log = scheduler._turn_event_log(run_id, turn_id)
        log.write_text(receipt, encoding="utf-8")
        with popen_quiet([sys.executable, "-c", "import sys;sys.stdin.read()"], stdin=subprocess.PIPE) as process:
            with store.tx() as conn:
                store.set_turn_pid(conn, turn_id, process.pid)
                store.update_turn_progress(conn, turn_id, {"process_created_at": process_created_at(process.pid)})
            try:
                scheduler.recover()
                scheduler._settle_reattached_turns(store.run(run_id))
                self.assertEqual(store.turns(run_id)[0]["state"], "running")
            finally:
                process.stdin.close()
                process.wait(timeout=10)
            scheduler._settle_reattached_turns(store.run(run_id))
            self.assertEqual(store.turns(run_id)[0]["state"], "committed")
            self.assertEqual(store.hub(run_id, "A")["session_id"], "test-session")
            self.assertEqual(len(store.proposals(run_id)), 1)

    def test_adaptive_ignores_fixed_deadlines_and_reopens_revised_goal(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-adaptive-", ignore_cleanup_errors=True))
        root = pathlib.Path(tmp)
        config = write_config(root, defaults={"first_draft_deadline_seconds": 0.01,
                                               "turn_timeout_seconds": 0.01,
                                               "stall_seconds": 0.01, "max_hub_rounds": 1})
        platform = Platform(config).start()
        self.addCleanup(platform.stop)
        view = platform.scheduler.create_run(
            task_body="Study alternative implementations", profile="mock", goal="Compare latency",
            acceptance=["Independent measurement"], limits={"workflow": "branched"},
        )
        run_id = view["run"]["run_id"]
        platform.wait_phase(run_id, "awaiting_approval", timeout=25)
        plan = platform.store.latest_plan(run_id)
        self.assertEqual(plan["body"]["docket"]["goal"]["version"], 1)
        self.assertTrue(all(hub["submitted_first_draft"] for hub in platform.store.hubs(run_id)))
        self.assertFalse(any(event["type"] == "round_limit_reached" for event in platform.store.events(run_id)))
        platform.scheduler.append_user_message(run_id, text="Use the new objective", goal="Compare throughput")
        platform.wait_phase(run_id, "awaiting_approval", timeout=25)
        revised = platform.store.latest_plan(run_id)
        self.assertEqual(revised["body"]["docket"]["goal"]["version"], 2)
        self.assertEqual(revised["body"]["docket"]["goal"]["acceptance"], ["Independent measurement"])
        self.assertNotEqual(plan["sha256"], revised["sha256"])

    def test_missing_votes_remain_pending_after_follow_up(self):
        original = MockAdapter._script

        def fixture(adapter, request):
            result = original(adapter, request)
            if request.purpose == "vote" and request.hub_id == "B":
                result["actions"][0]["votes"] = result["actions"][0]["votes"][:1]
            return result

        tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-ballot-", ignore_cleanup_errors=True))
        with patch.object(MockAdapter, "_script", fixture):
            platform = Platform(write_config(pathlib.Path(tmp))).start()
            self.addCleanup(platform.stop)
            view = platform.scheduler.create_run(task_body="# Test missing votes", profile="mock",
                                                 limits={"workflow": "branched"})
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=35)
            plan = platform.store.latest_plan(run_id)
            self.assertEqual(len(plan["body"]["consensus"]), 1)
            self.assertEqual(len(plan["body"]["branches"]), 0)
            self.assertEqual(len(plan["body"]["pending"]), 2)
            self.assertTrue(all(item["votes"]["B"] is None for item in plan["body"]["pending"]))
            self.assertEqual(sum(turn["hub_id"] == "B" and turn["purpose"] == "vote"
                                 for turn in platform.store.turns(run_id)), 2)

    def test_abstention_trials_are_opt_in_without_reallocating_consensus(self):
        folder = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-abstention-", ignore_cleanup_errors=True))
        platform = Platform(write_config(pathlib.Path(folder)))
        self.addCleanup(platform.stop)
        scheduler, store = platform.scheduler, platform.store
        view = scheduler.create_run(task_body="Verify alternative implementations", profile="mock",
                                    limits={"workflow": "branched"})
        run_id = view["run"]["run_id"]
        run = store.run(run_id)
        build = dict(title="Build", purpose="Deliver solution", target_files=["src/tool.py"],
                     checks=[], acceptance=["验收声明的输出文件"], inputs=[], depends_on=[], requires_common=[], stage=0)
        check = {**build, "title": "Test", "target_files": ["tests/report.md"],
                 "depends_on": ["src/tool.py"], "stage": 1}
        patterns = [
            ([build, check], ("support", "support", "support"), []),
            ([build], ("support", "abstain", "abstain"), []),
            ([build], ("support", "support", "abstain"), []),
            ([build], ("support", None, "abstain"), []),
            ([build], ("abstain", "abstain", "abstain"), []),
            ([build], ("support", "abstain", "abstain"), [{"evidence_id": "verified-failure"}]),
        ]
        proposals, votes = [], {seat: {} for seat in "ABC"}
        for i, (tasks, decisions, violations) in enumerate(patterns, 1):
            key = f"proposal-A-{i:02}"
            proposals.append(dict(proposal_id=key, version=1, title=key, approach=key,
                                  eligible=True, violations=violations, original={"execution_tasks": tasks}))
            for seat, decision in zip(votes, decisions):
                if decision:
                    votes[seat][f"{key}@1"] = {"verdict": decision, "reason": f"{seat} evidence"}
        docket = {"proposals": proposals, "constraints": run["constraints"], "goal": run["limits"]["goal"]}
        scheduler._compile_branch_plan(run, docket, votes)
        expected = store.latest_plan(run_id)
        trial_ids = ["branch-A-02-v1", "branch-A-03-v1"]
        self.assertEqual([item["id"] for item in expected["body"]["branches"]], trial_ids)
        self.assertEqual([item["id"] for item in expected["body"]["pending"]], ["branch-A-04-v1", "branch-A-05-v1"])
        self.assertEqual([item["id"] for item in expected["body"]["excluded"]], ["branch-A-06-v1"])
        self.assertEqual(expected["body"]["execution_tasks"], [build, check])
        self.assertEqual(scheduler._sign_branch_plan(run, expected, [])["selected_branches"], [])
        for scope in scheduler._sign_branch_plan(run, expected, trial_ids)["scopes"][1:]:
            self.assertEqual(scope["selection_reason"], "abstention")

        with patch.object(scheduler, "_with_abstention_trials", side_effect=lambda body, project: body):
            scheduler._compile_branch_plan(store.run(run_id), docket, votes)
        old = store.latest_plan(run_id)
        self.assertEqual(len(old["body"]["branches"]), 0)
        scheduler._tick_branch_awaiting_approval(store.run(run_id))
        revised = store.latest_plan(run_id)
        self.assertEqual(revised["body"], expected["body"])
        self.assertGreater(revised["version"], old["version"])
        self.assertEqual(store.plan_version(run_id, old["plan_id"], old["version"])["status"], "invalid")
        self.assertIsNone(store.granted_approval(run_id))

    def test_partial_delivery_and_single_task_retry(self):
        original = MockAdapter._script

        def fixture(adapter, request):
            output = original(adapter, request)
            if request.purpose == "explore" and request.hub_id == "B":
                output["actions"][0]["execution_tasks"][0]["checks"] = [{
                    "argv": ["python", "-c",
                             "from pathlib import Path; assert Path('retry-ready').is_file()"],
                }]
            if request.purpose == "explore" and request.hub_id == "C":
                tasks = output["actions"][0]["execution_tasks"]
                tasks[0]["inputs"] = ["specs/"]
                tasks.append({
                    "title": "验证下游", "purpose": "读取同包已审查的文件",
                    "target_files": ["verified.txt"], "acceptance": ["产物非空"],
                    "depends_on": ["variant.md"], "stage": 1,
                })
            return output

        tmp = self.enterContext(tempfile.TemporaryDirectory(prefix="hub-branches-", ignore_cleanup_errors=True))
        with patch.object(MockAdapter, "_script", fixture):
            root = pathlib.Path(tmp)
            (root / "specs").mkdir()
            (root / "specs" / "spec.txt").write_text("original project source", encoding="utf-8")
            platform = Platform(write_config(root)).start()
            self.addCleanup(platform.stop)
            view = platform.scheduler.create_run(task_body="# Test branch delivery", profile="mock",
                                                 project_dir=str(root), limits={"workflow": "branched"})
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=40)
            plan = platform.store.latest_plan(run_id)
            self.assertEqual(plan["author_hub"], "platform")
            self.assertEqual(len(plan["body"]["consensus"]), 1)
            self.assertEqual(len(plan["body"]["branches"]), 2)
            self.assertEqual(len(platform.store.dispatches(run_id)), 0)
            decision = dict(plan_id=plan["plan_id"], version=plan["version"],
                            plan_sha256=plan["sha256"], approver="owner")
            with self.assertRaises(ProtocolError):
                platform.scheduler.approve(run_id, **decision)
            branches = {item["hub_id"]: item["id"] for item in plan["body"]["branches"]}
            left, right = branches["B"], branches["C"]
            platform.scheduler.approve(run_id, **decision, branches=[left, right])
            platform.wait_phase(run_id, "completed", "failed", timeout=90)
            delivery = platform.store.execution_manifest(run_id)["published"]
            self.assertEqual(delivery["status"], "partial", delivery)
            self.assertEqual(delivery["scopes"]["common"]["status"], "published")
            self.assertEqual(delivery["scopes"][right]["status"], "published")
            self.assertEqual(len(delivery["scopes"][right]["artifacts"]), 2)
            right_record = platform.store.dispatch(f"{run_id}:{right}")
            right_workspace = pathlib.Path(right_record["result"]["tasks"][0]["workspace"])
            self.assertEqual((right_workspace / "inputs" / "source" / "specs" / "spec.txt").read_text(encoding="utf-8"),
                             "original project source")
            self.assertTrue((right_workspace / "inputs" / "shared" / "interface.md").is_file())
            self.assertEqual(delivery["scopes"][left]["status"], "failed")
            right_before = delivery["scopes"][right]
            result = delivery["scopes"][left]["tasks"][0]
            (pathlib.Path(result["workspace"]) / "retry-ready").touch()
            platform.scheduler.retry_branch_task(run_id, left, result["task_id"], actor="owner")
            platform.wait_phase(run_id, "completed", timeout=90)
            delivery = platform.store.execution_manifest(run_id)["published"]
            self.assertEqual(delivery["status"], "complete", delivery)
            self.assertEqual(delivery["scopes"][right], right_before)
            chosen = platform.scheduler.select_branch_result(
                run_id, right, right_before["result_sha256"], actor="owner"
            )
            self.assertEqual(platform.scheduler.run_view(run_id)["selected_result"], chosen)
            self.assertTrue((root / "multi-hub-runs" / run_id / "discussion.json").is_file())
