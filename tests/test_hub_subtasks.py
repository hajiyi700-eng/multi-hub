"""Sub-task return path, seat retry, plan staleness and execution-task rules.

These cover the pieces added while running the real official-route acceptance
run: results had to come back from the old dispatcher, a seat had to be
revivable, and a plan that cites a superseded candidate had to be reopened.
"""

from __future__ import annotations

import json
import unittest

from harness import Platform, temp_dir, write_config

from multi_hub import protocol
from multi_hub.scheduler import RunStateError
from multi_hub.store import now_iso


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = temp_dir()
        self.config_path = write_config(self.tmp, mock={"block_until": 0})
        self.platform = Platform(self.config_path)
        self.store = self.platform.store
        self.scheduler = self.platform.scheduler

    def tearDown(self):
        self.platform.stop()

    def _run(self, limits=None, hubs=("A", "B", "C"), constraints=None) -> str:
        with self.store.tx() as conn:
            run_id = self.store.create_run(
                conn,
                task_path=None,
                task_sha256="x",
                task_title="t",
                task_body="body",
                constraints=list(constraints if constraints is not None else ["产物必须存在且内容符合验收"]),
                preferences=[],
                profile="mock",
                roles={"hub": {"adapter": "mock", "provider": "mock", "model": "mock"}},
                limits=limits or {"max_hub_rounds": 4},
                config_snapshot={},
            )
            for hub in hubs:
                self.store.create_hub(
                    conn, run_id, hub, {"adapter": "mock"}, str(self.tmp / hub)
                )
            self.store.emit(conn, run_id, "run_created", data={})
        return run_id

    def _dispatch(self, run_id, key, *, state, result=None, error=None, evidence_id=None):
        with self.store.tx() as conn:
            self.store.create_dispatch(
                conn,
                request_key=key,
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state=state,
                project_dir=str(self.tmp / "proj"),
                jobs_path=str(self.tmp / "jobs.json"),
                jobs_sha256="deadbeef",
                request={"message_id": "msg_000001", "action": {"acceptance": ["约束1：产物存在且内容符合验收"], "input_evidence_ids": []}},
            )
            fields = {"result_json": result} if result is not None else {}
            if error:
                fields["error"] = error
            if evidence_id:
                fields["evidence_id"] = evidence_id
            if fields:
                self.store.update_dispatch(conn, key, **fields)
        return self.store.dispatch(key)


class DispatchReturnTests(Base):
    def test_approved_dispatch_becomes_verified_evidence_and_a_message(self):
        run_id = self._run()
        artifact = self.tmp / "out.md"
        artifact.write_text("result", encoding="utf-8")
        artifact_sha = protocol.file_sha256(str(artifact))
        record = self._dispatch(
            run_id,
            "req-A-001",
            state="collected",
            result={
                "counts": {"approved": 1},
                "tasks": [
                    {
                        "review_approved": True,
                        "verified_by": "checker",
                        "approved_artifacts": [
                            {"path": str(artifact), "sha256": artifact_sha, "size": 6}
                        ],
                    }
                ],
                "summary_path": str(self.tmp / "summary.json"),
                "gate": {"mode": "observe"},
            },
        )
        self.scheduler._publish_dispatch_result(self.store.run(run_id), record)

        evidence = [
            item
            for item in self.store.evidence_list(run_id)
            if item["source_kind"] == "dispatch"
        ]
        self.assertEqual(len(evidence), 1)
        self.assertEqual(evidence[0]["status"], "verified")
        self.assertEqual(evidence[0]["sha256"], artifact_sha)
        self.assertEqual(evidence[0]["detail"]["verified_by"], ["checker"])

        messages = [item for item in self.store.messages(run_id) if item["kind"] == "evidence"]
        self.assertEqual(len(messages), 1)
        # Targeted delivery: the requesting seat always hears about its own
        # sub-task; an unaffected seat is not woken up by a passing check.
        self.assertIn("A", messages[0]["to"])
        self.assertEqual(self.store.dispatch("req-A-001")["evidence_id"], evidence[0]["evidence_id"])
        types = [event["type"] for event in self.store.events(run_id)]
        self.assertIn("dispatch_evidence", types)

        # Publishing twice must not duplicate the ledger.
        self.scheduler._publish_dispatch_result(
            self.store.run(run_id), self.store.dispatch("req-A-001")
        )
        self.assertEqual(len(self.store.evidence_list(run_id)), 1)
        self.assertEqual(
            len([item for item in self.store.messages(run_id) if item["kind"] == "evidence"]), 1
        )

    def test_checker_timeout_leaves_evidence_unverified(self):
        run_id = self._run()
        record = self._dispatch(
            run_id,
            "req-A-002",
            state="collected",
            result={
                "counts": {"worker_tool_limit": 1},
                "tasks": [{"review_approved": False, "verified_by": "none",
                           "approved_artifacts": []}],
                "summary_path": str(self.tmp / "summary.json"),
            },
        )
        self.scheduler._publish_dispatch_result(self.store.run(run_id), record)
        evidence = [
            item for item in self.store.evidence_list(run_id) if item["source_kind"] == "dispatch"
        ]
        self.assertEqual(evidence[0]["status"], "unverified")
        # A failed verification can change the judgement on several candidates,
        # so unlike a passing check it does reach every seat.
        messages = [item for item in self.store.messages(run_id) if item["kind"] == "evidence"]
        self.assertEqual(sorted(messages[0]["to"]), ["A", "B", "C"])

    def test_dispatch_that_never_launched_becomes_failed_evidence(self):
        run_id = self._run()
        record = self._dispatch(
            run_id, "req-A-003", state="confirmed_missing", error="operator said no"
        )
        self.scheduler._publish_dispatch_failure(self.store.run(run_id), record)
        evidence = self.store.evidence_list(run_id)
        self.assertEqual(evidence[0]["status"], "failed")
        self.assertIn("operator said no", evidence[0]["summary"])


class RetryHubTests(Base):
    def test_retry_puts_a_failed_seat_back_to_work(self):
        run_id = self._run()
        with self.store.tx() as conn:
            self.store.update_hub(
                conn,
                run_id,
                "B",
                status=protocol.HUB_FAILED,
                failure_kind="invalid_output",
                last_error="garbage",
            )
        view = self.scheduler.retry_hub(run_id, "B", actor="owner")
        hub = next(item for item in view["hubs"] if item["hub_id"] == "B")
        self.assertEqual(hub["status"], protocol.HUB_IDLE)
        self.assertIsNone(hub["failure_kind"])
        self.assertIsNone(hub["last_error"])
        events = [event for event in self.store.events(run_id) if event["type"] == "hub_retry"]
        self.assertEqual(events[0]["data"]["previous_status"], protocol.HUB_FAILED)
        self.assertFalse(events[0]["data"]["extra_round_granted"])

    def test_retry_grants_an_extra_round_when_the_seat_is_at_the_limit(self):
        run_id = self._run(limits={"max_hub_rounds": 2})
        with self.store.tx() as conn:
            self.store.update_hub(
                conn, run_id, "C", status=protocol.HUB_TIMEOUT, rounds_completed=2,
                failure_kind="timeout",
            )
        view = self.scheduler.retry_hub(run_id, "C", actor="owner")
        hub = next(item for item in view["hubs"] if item["hub_id"] == "C")
        self.assertEqual(hub["rounds_completed"], 1)
        events = [event for event in self.store.events(run_id) if event["type"] == "hub_retry"]
        self.assertTrue(events[0]["data"]["extra_round_granted"])

    def test_retry_refuses_a_healthy_seat(self):
        run_id = self._run()
        with self.assertRaises(RunStateError):
            self.scheduler.retry_hub(run_id, "A", actor="owner")


class PlanStalenessTests(Base):
    def _add_proposal(self, run_id, proposal_id, version):
        with self.store.tx() as conn:
            self.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id=proposal_id,
                version=version,
                hub_id="A",
                title="t",
                approach="a",
                assumptions=[],
                verification="v",
                evidence_ids=[],
                cites=[],
                sha256=f"sha-{version}",
            )

    def _add_plan(self, run_id, proposal_version):
        with self.store.tx() as conn:
            self.store.add_plan(
                conn,
                run_id=run_id,
                plan_id="plan_0001",
                version=1,
                author_hub="C",
                sha256="plan-sha",
                body={
                    "plan_id": "plan_0001",
                    "version": 1,
                    "author_hub": "C",
                    "items": [
                        {"proposal_id": "proposal-A-01", "version": proposal_version,
                         "title": "t", "hub_id": "A", "status": "active"}
                    ],
                    "key_differences": [],
                    "unresolved": [],
                    "execution_tasks": [],
                    "evidence": [],
                    "open_challenges": [],
                    "verifications": [],
                    "verifier_results": [],
                    "blocking_failures": [],
                    "approval_ready": True,
                },
            )
            self.store.set_phase(conn, run_id, protocol.PHASE_AWAITING_APPROVAL)

    def test_plan_citing_a_superseded_candidate_is_invalidated(self):
        run_id = self._run()
        self._add_proposal(run_id, "proposal-A-01", 1)
        self._add_plan(run_id, 1)
        # A later revision lands after the plan was written.
        self._add_proposal(run_id, "proposal-A-01", 2)
        with self.store.tx() as conn:
            self.store.set_proposal_status(conn, run_id, "proposal-A-01", "superseded")
            self.store.upsert_proposal(
                conn, run_id=run_id, proposal_id="proposal-A-01", version=2, hub_id="A",
                title="t", approach="a", assumptions=[], verification="v",
                evidence_ids=[], cites=[], sha256="sha-2",
            )
        self.scheduler._tick_awaiting_approval(self.store.run(run_id))
        self.assertEqual(self.store.run(run_id)["phase"], protocol.PHASE_EXCHANGING)
        plan = self.store.latest_plan(run_id)
        self.assertEqual(plan["status"], "invalid")
        invalid = [
            event for event in self.store.events(run_id) if event["type"] == "plan_invalidated"
        ]
        self.assertEqual(invalid[0]["data"]["stale_items"][0]["current"], 2)

    def test_current_plan_stays_in_approval(self):
        run_id = self._run()
        self._add_proposal(run_id, "proposal-A-01", 1)
        self._add_plan(run_id, 1)
        self.scheduler._tick_awaiting_approval(self.store.run(run_id))
        self.assertEqual(self.store.run(run_id)["phase"], protocol.PHASE_AWAITING_APPROVAL)
        self.assertEqual(self.store.latest_plan(run_id)["status"], "candidate")


class ExecutionTaskRuleTests(Base):
    def test_shared_target_file_is_rejected(self):
        with self.assertRaises(protocol.ProtocolError):
            self.scheduler._validate_execution_tasks(
                [
                    {"target_files": ["integration/a.md"]},
                    {"target_files": ["integration/./a.md"]},
                ]
            )

    def test_distinct_integration_targets_are_allowed(self):
        self.scheduler._validate_execution_tasks(
            [
                {"target_files": ["integration/design-A.md"]},
                {"target_files": ["integration/design-B.md"]},
            ]
        )

    def test_execution_guard_differs_for_seeded_and_authored_artifacts(self):
        plan = {"plan_id": "plan_0007", "version": 3, "sha256": "f" * 64}
        approval = {"approval_id": "apr_0001"}
        task = {"checks": []}
        seeded = self.scheduler._execution_checks(
            task, "subagent-1/integration/x.md", plan, approval, seeded=True
        )
        authored = self.scheduler._execution_checks(
            task, "subagent-1/integration/x.md", plan, approval, seeded=False
        )
        self.assertIn(plan["sha256"], seeded[-1]["argv"][2])
        self.assertNotIn(plan["sha256"], authored[-1]["argv"][2])
        self.assertIn("v3", authored[-1]["argv"][2])
        self.assertEqual(seeded[-1]["cwd"], "subagent-1")

    def test_platform_review_replaces_legacy_model_review(self):
        # An offline seeded artifact may skip the model review; a production
        # worker-authored artifact must not.
        self.assertEqual(self.scheduler._execution_review_mode(True), "checks_only")
        self.assertEqual(self.scheduler._execution_review_mode(False), "checks_only")
        self.scheduler.config["review"] = {"enabled": False}
        self.assertIsNone(self.scheduler._execution_review_mode(False))

    def test_approval_record_names_the_exact_version(self):
        run = {"task_title": "t", "run_id": "run_0001", "task_sha256": "abc"}
        plan = {"plan_id": "plan_0002", "version": 2, "sha256": "d" * 64}
        approval = {
            "approval_id": "apr_0003",
            "approver": "owner",
            "created_at": now_iso(),
        }
        text = self.scheduler._render_approval_record(run, plan, approval)
        self.assertIn("plan_0002", text)
        self.assertIn("plan_sha256: " + "d" * 64, text)
        self.assertIn("apr_0003", text)


if __name__ == "__main__":
    unittest.main()
