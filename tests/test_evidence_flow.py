"""Batch 1: evidence identity, targeted delivery, per-version verification.

Covers the acceptance cases N01 (pruning fidelity + lookup), N02 (one
verification reused by several seats) and the version part of N03.
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from unittest.mock import patch

from test_hub_subtasks import Base

from multi_hub import protocol
from multi_hub.pruning import notification_key, prune_for_hub
from multi_hub.scheduler import RunStateError


class EvidenceIdentityTests(Base):
    def _commit(self, run_id: str, hub_id: str, actions: list[dict], round_index: int = 0) -> str:
        run = self.store.run(run_id)
        hub = self.store.hub(run_id, hub_id)
        text = json.dumps({"actions": actions}, ensure_ascii=False)
        parsed = protocol.parse_hub_output(text)
        with self.store.tx() as conn:
            turn_id = self.store.create_turn(
                conn,
                run_id=run_id,
                hub_id=hub_id,
                purpose="exchange",
                route=hub["route"],
                input_message_ids=[],
                input_chars=len(text),
                prompt_sha256="x",
            )
        self.scheduler._commit_turn(
            run, hub, turn_id, "exchange", parsed, text,
            {"source": "mock_estimate"}, round_index,
        )
        return turn_id

    @staticmethod
    def _evidence(summary: str, *, conditions: str = "40 MB/s", source: str = "local run") -> dict:
        return {
            "kind": "evidence",
            "summary": summary,
            "conditions": conditions,
            "source": source,
            "card": {"headline": summary},
        }

    def test_same_wording_different_numbers_stay_two_evidences(self):
        """N01: 8 KiB and 12 KiB are two measurements, not a duplicate."""
        run_id = self._run()
        self._commit(run_id, "A", [self._evidence("峰值积压 8 KiB")])
        self._commit(run_id, "B", [self._evidence("峰值积压 12 KiB")], round_index=1)
        rows = self.store.evidence_list(run_id)
        self.assertEqual(len(rows), 2)
        self.assertIn("8kib", rows[0]["numbers"])
        self.assertIn("12kib", rows[1]["numbers"])
        self.assertNotIn("12kib", rows[0]["numbers"])
        self.assertNotEqual(rows[0]["fingerprint"], rows[1]["fingerprint"])
        types = [event["type"] for event in self.store.events(run_id)]
        self.assertNotIn("evidence_duplicate", types)

    def test_same_wording_different_source_stays_two_evidences(self):
        run_id = self._run()
        self._commit(run_id, "A", [self._evidence("积压 8 KiB", source="run-1")])
        self._commit(run_id, "B", [self._evidence("积压 8 KiB", source="run-2")], round_index=1)
        rows = self.store.evidence_list(run_id)
        self.assertEqual(len(rows), 2)
        self.assertEqual({row["source_ref"] for row in rows}, {"run-1", "run-2"})

    def test_identical_measurement_merges_across_seats(self):
        """N02: the same measurement reported twice is one evidence, not two."""
        run_id = self._run()
        self._commit(run_id, "A", [self._evidence("积压 8 KiB")])
        self._commit(run_id, "B", [self._evidence("积压 8 KiB")], round_index=1)
        rows = self.store.evidence_list(run_id)
        self.assertEqual(len(rows), 1)
        duplicate_events = [
            event for event in self.store.events(run_id) if event["type"] == "evidence_duplicate"
        ]
        self.assertEqual(len(duplicate_events), 1)
        self.assertEqual(duplicate_events[0]["data"]["evidence_id"], rows[0]["evidence_id"])

    def test_changed_conditions_do_not_inherit_the_old_result(self):
        """N02: a different condition is a different verification."""
        run_id = self._run()
        self._commit(run_id, "A", [self._evidence("积压 8 KiB", conditions="40 MB/s")])
        self._commit(
            run_id, "B", [self._evidence("积压 8 KiB", conditions="80 MB/s")], round_index=1
        )
        rows = self.store.evidence_list(run_id)
        self.assertEqual(len(rows), 2)
        self.assertEqual({row["conditions"] for row in rows}, {"40 MB/s", "80 MB/s"})

    def test_numbers_are_extracted_when_not_declared(self):
        run_id = self._run()
        self._commit(run_id, "A", [self._evidence("在 3.2 MB 与 8 KB 之间")])
        rows = self.store.evidence_list(run_id)
        self.assertIn("3.2mb", rows[0]["numbers"])
        self.assertIn("8kb", rows[0]["numbers"])


class NotificationIdentityTests(Base):
    def test_same_evidence_same_version_is_one_notification(self):
        first = {
            "message_id": "m1",
            "kind": "evidence",
            "from_hub": "B",
            "to": ["A"],
            "payload": {"evidence_id": "ev-0001", "target_version": 2, "status": "reported"},
            "card": {"headline": "x"},
        }
        second = dict(first, message_id="m2")
        report = prune_for_hub("A", [first, second], processed_keys=set(), subscriptions=[])
        self.assertEqual([decision.message_id for decision in report.deliver], ["m1"])
        self.assertEqual(report.skipped[0].reason, "duplicate")

    def test_status_change_is_a_new_notification(self):
        reported = {
            "message_id": "m1",
            "kind": "evidence",
            "from_hub": "B",
            "to": ["A"],
            "payload": {"evidence_id": "ev-0001", "target_version": 2, "status": "reported"},
            "card": {"headline": "x"},
        }
        verified = dict(reported, message_id="m2")
        verified["payload"] = {"evidence_id": "ev-0001", "target_version": 2, "status": "verified"}
        self.assertNotEqual(notification_key(reported), notification_key(verified))
        report = prune_for_hub(
            "A", [reported, verified], processed_keys={notification_key(reported)},
            subscriptions=[],
        )
        self.assertEqual([decision.message_id for decision in report.deliver], ["m2"])


class TargetedDeliveryTests(Base):
    def test_equivalent_requests_share_one_native_dispatch(self):
        run_id = self._run()
        action = {
            "question": "measure backlog", "purpose": "verify one workload",
            "expected_outputs": ["result.md"], "acceptance": ["report KiB"],
            "checks": [], "risk": "low",
        }
        self.scheduler.config["tooling"] = {"mode": "full"}
        with patch.object(self.scheduler.bridge, "ensure_project"), patch.object(
            self.scheduler.bridge, "_run", return_value=(0, "", "")
        ) as native:
            for hub_id in ("A", "B"):
                self.scheduler._launch_dispatch_request(
                    self.store.run(run_id), self.store.hub(run_id, hub_id),
                    {"action": action, "message_id": f"msg_{hub_id}"},
                )
        native.assert_called_once()
        record, = self.store.dispatches(run_id)
        self.assertEqual(record["request"]["subscribers"], ["A", "B"])
        job, = json.loads(Path(record["jobs_path"]).read_text(encoding="utf-8"))
        self.assertEqual(job["permissions"], "full")
        self.assertIn("DSH_PERMISSION_MODE=danger-full-access", job["task"])

    def test_passing_subtask_goes_to_the_requester_only(self):
        run_id = self._run()
        artifact = self.tmp / "artifact.md"
        artifact.write_text("ok", encoding="utf-8")
        artifact_sha = protocol.file_sha256(str(artifact))
        with self.store.tx() as conn:
            self.store.create_dispatch(
                conn,
                request_key="req-A-001",
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state="collected",
                project_dir=str(self.tmp / "proj"),
                jobs_path=str(self.tmp / "jobs.json"),
                jobs_sha256="x",
                request={"action": {"acceptance": ["约束1：产物存在且内容符合验收"], "input_evidence_ids": []}},
            )
            self.store.update_dispatch(
                conn,
                "req-A-001",
                result_json={
                    "counts": {"approved": 1},
                    "tasks": [{"review_approved": True, "verified_by": "checker",
                               "approved_artifacts": [
                                   {"path": str(artifact), "sha256": artifact_sha, "size": 2}
                               ]}],
                    "summary_path": str(self.tmp / "summary.json"),
                },
            )
        self.scheduler._publish_dispatch_result(
            self.store.run(run_id), self.store.dispatch("req-A-001")
        )
        message = [
            item for item in self.store.messages(run_id) if item["kind"] == "evidence"
        ][0]
        self.assertEqual(message["to"], ["A"])
        event = [
            event for event in self.store.events(run_id) if event["type"] == "dispatch_evidence"
        ][0]
        self.assertEqual(event["data"]["recipients"], ["A"])

    def test_failed_subtask_reaches_everyone_and_records_affected_versions(self):
        run_id = self._run()
        with self.store.tx() as conn:
            self.store.upsert_proposal(
                conn, run_id=run_id, proposal_id="proposal-B-01", version=1, hub_id="B",
                title="t", approach="a", assumptions=[], verification="v",
                evidence_ids=["ev-0001"], cites=[], sha256="s",
            )
            self.store.create_dispatch(
                conn,
                request_key="req-A-002",
                run_id=run_id,
                hub_id="A",
                purpose="hub_task_request",
                state="collected",
                project_dir=str(self.tmp / "proj"),
                jobs_path=str(self.tmp / "jobs.json"),
                jobs_sha256="x",
                request={"action": {"acceptance": ["约束1：产物存在"], "input_evidence_ids": ["ev-0001"]}},
            )
            self.store.update_dispatch(
                conn,
                "req-A-002",
                result_json={
                    "counts": {"checker_failed": 1},
                    "tasks": [{"review_approved": False, "verified_by": "checks",
                               "approved_artifacts": []}],
                    "summary_path": str(self.tmp / "summary.json"),
                },
            )
        self.scheduler._publish_dispatch_result(
            self.store.run(run_id), self.store.dispatch("req-A-002")
        )
        message = [
            item for item in self.store.messages(run_id) if item["kind"] == "evidence"
        ][0]
        self.assertEqual(sorted(message["to"]), ["A", "B", "C"])
        event = [
            event for event in self.store.events(run_id) if event["type"] == "dispatch_evidence"
        ][0]
        self.assertEqual(
            event["data"]["affected"],
            [{"proposal_id": "proposal-B-01", "version": 1, "hub_id": "B"}],
        )


class EvidenceLookupTests(Base):
    def test_evidence_excerpt_renders_checked_body_and_units(self):
        from multi_hub.prompts import render_card_block
        item = {"message_id": "msg_01", "kind": "evidence_excerpt", "card": {"headline": "预览"},
                "payload": {"text": "x" * 100 + "截断线之后 12 KiB", "evidence_ids": ["ev-0099"]}}
        rendered = render_card_block(item, include_detail=True)
        self.assertIn("截断线之后 12 KiB", rendered)
        self.assertIn("ev-0099", rendered)

    def _commit(self, run_id: str, hub_id: str, actions: list[dict], round_index: int = 0) -> str:
        run = self.store.run(run_id)
        hub = self.store.hub(run_id, hub_id)
        text = json.dumps({"actions": actions}, ensure_ascii=False)
        parsed = protocol.parse_hub_output(text)
        with self.store.tx() as conn:
            turn_id = self.store.create_turn(
                conn, run_id=run_id, hub_id=hub_id, purpose="exchange", route=hub["route"],
                input_message_ids=[], input_chars=len(text), prompt_sha256="x",
            )
        self.scheduler._commit_turn(
            run, hub, turn_id, "exchange", parsed, text, {"source": "mock_estimate"}, round_index
        )
        return turn_id

    def test_request_evidence_returns_a_private_excerpt(self):
        run_id = self._run()
        self._commit(
            run_id,
            "B",
            [
                {
                    "kind": "evidence",
                    "summary": "峰值积压 12 KiB",
                    "conditions": "到达 40 MB/s、窗口 8 KB",
                    "source": "local run",
                    "numbers": ["12 KiB", "8 KB"],
                    "card": {"headline": "积压 12 KiB"},
                }
            ],
        )
        evidence_id = self.store.evidence_list(run_id)[0]["evidence_id"]
        self._commit(
            run_id,
            "A",
            [
                {
                    "kind": "request_evidence",
                    "evidence_ids": [evidence_id],
                    "fields": ["numbers", "conditions"],
                    "note": "想要原始数值",
                    "card": {"headline": f"回查 {evidence_id}"},
                }
            ],
            round_index=1,
        )
        excerpts = [
            item for item in self.store.messages(run_id) if item["kind"] == "evidence_excerpt"
        ]
        self.assertEqual(len(excerpts), 1)
        self.assertEqual(excerpts[0]["to"], ["A"])
        text = excerpts[0]["payload"]["text"]
        self.assertIn("峰值积压 12 KiB", text)
        self.assertIn("12kib", text.lower().replace(" ", ""))
        self.assertIn("到达 40 MB/s", text)

    def test_unrelated_seat_is_not_woken_by_the_excerpt(self):
        run_id = self._run()
        self._commit(
            run_id,
            "B",
            [
                {
                    "kind": "evidence",
                    "summary": "积压 8 KiB",
                    "conditions": "40 MB/s",
                    "source": "local run",
                    "card": {"headline": "积压 8 KiB"},
                }
            ],
        )
        evidence_id = self.store.evidence_list(run_id)[0]["evidence_id"]
        self._commit(
            run_id, "C",
            [{"kind": "request_evidence", "evidence_ids": [evidence_id],
              "card": {"headline": "回查"}}],
            round_index=1,
        )
        excerpts = [
            item for item in self.store.messages(run_id) if item["kind"] == "evidence_excerpt"
        ]
        self.assertEqual(excerpts[0]["to"], ["C"])


class VersionVerificationTests(Base):
    def _commit(self, run_id: str, hub_id: str, actions: list[dict], round_index: int = 0) -> str:
        run = self.store.run(run_id)
        hub = self.store.hub(run_id, hub_id)
        text = json.dumps({"actions": actions}, ensure_ascii=False)
        parsed = protocol.parse_hub_output(text)
        with self.store.tx() as conn:
            turn_id = self.store.create_turn(
                conn, run_id=run_id, hub_id=hub_id, purpose="exchange", route=hub["route"],
                input_message_ids=[], input_chars=len(text), prompt_sha256="x",
            )
        self.scheduler._commit_turn(
            run, hub, turn_id, "exchange", parsed, text, {"source": "mock_estimate"}, round_index
        )
        return turn_id


    def _ready(self, run_id: str) -> None:
        """Move the run into the exchange phase so a plan can be synthesised."""
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)

    def _proposal(self, run_id: str, hub: str = "A") -> str:
        self._commit(
            run_id,
            hub,
            [
                {
                    "kind": "proposal",
                    "title": "候选",
                    "approach": "做法",
                    "assumptions": ["假设"],
                    "verification": "验证方式",
                    "card": {"headline": "候选"},
                }
            ],
        )
        return sorted(self.store.latest_proposal_versions(run_id))[-1]

    def test_challenge_gets_an_id_and_is_version_bound(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        self._commit(
            run_id,
            "B",
            [
                {
                    "kind": "challenge",
                    "target": proposal_id,
                    "target_version": 1,
                    "claim": "在这个条件下会溢出",
                    "conditions": "到达 40 MB/s",
                    "changes_judgement": True,
                    "card": {"headline": "会溢出"},
                }
            ],
            round_index=1,
        )
        challenges = self.store.challenges(run_id)
        self.assertEqual(len(challenges), 1)
        self.assertTrue(challenges[0]["challenge_id"].startswith("chg_"))
        self.assertEqual(challenges[0]["state"], "open")

    def test_challenge_against_a_stale_version_is_rejected(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        with self.assertRaises(protocol.ProtocolError):
            self.scheduler._commit_challenge(
                self.store.run(run_id),
                self.store.hub(run_id, "B"),
                protocol.validate_action(
                    {
                        "kind": "challenge",
                        "target": proposal_id,
                        "target_version": 7,
                        "claim": "c",
                        "conditions": "x",
                        "changes_judgement": True,
                    },
                    0,
                ),
                {"headline": "h"},
                {"kind": "challenge"},
                10,
                "B-r1:0",
                False,
                ["A"],
                "turn_x",
            )

    def test_revision_carries_or_orphans_challenges(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        for index, claim in enumerate(("carried", "dropped")):
            self._commit(
                run_id,
                "B",
                [
                    {
                        "kind": "challenge",
                        "target": proposal_id,
                        "target_version": 1,
                        "claim": claim,
                        "conditions": "40 MB/s",
                        "changes_judgement": True,
                        "card": {"headline": claim},
                    }
                ],
                round_index=1 + index,
            )
        challenges = self.store.challenges(run_id)
        carried = next(item for item in challenges if item["claim"] == "carried")
        dropped = next(item for item in challenges if item["claim"] == "dropped")
        self._commit(
            run_id,
            "A",
            [
                {
                    "kind": "revision",
                    "target": proposal_id,
                    "change_note": "接受部分反例",
                    "approach": "新做法",
                    "carries_challenges": [carried["challenge_id"]],
                    "card": {"headline": "修订"},
                }
            ],
            round_index=4,
        )
        refreshed = {item["challenge_id"]: item for item in self.store.challenges(run_id)}
        self.assertEqual(refreshed[carried["challenge_id"]]["target_version"], 2)
        self.assertEqual(refreshed[carried["challenge_id"]]["state"], "open")
        self.assertEqual(refreshed[dropped["challenge_id"]]["state"], "orphaned")
        self.assertEqual(refreshed[dropped["challenge_id"]]["target_version"], 1)

    def test_resolution_without_evidence_does_not_close(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        self._commit(
            run_id, "B",
            [{"kind": "challenge", "target": proposal_id, "target_version": 1,
              "claim": "c", "conditions": "40 MB/s", "changes_judgement": True,
              "card": {"headline": "c"}}],
            round_index=1,
        )
        challenge_id = self.store.challenges(run_id)[0]["challenge_id"]
        self._commit(
            run_id, "A",
            [{"kind": "resolution", "about": challenge_id, "status": "resolved",
              "reason": "我认为没问题", "card": {"headline": "解决了"}}],
            round_index=2,
        )
        challenge = self.store.challenge(run_id, challenge_id)
        self.assertEqual(challenge["state"], "claimed")
        payload = [
            item for item in self.store.messages(run_id) if item["kind"] == "resolution"
        ][0]["payload"]
        self.assertFalse(payload["closes"])

    def test_resolution_requires_matching_verified_refutation(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        self._commit(
            run_id, "B",
            [{"kind": "challenge", "target": proposal_id, "target_version": 1,
              "claim": "c", "conditions": "40 MB/s", "changes_judgement": True,
              "card": {"headline": "c"}}],
            round_index=1,
        )
        challenge_id = self.store.challenges(run_id)[0]["challenge_id"]
        self._commit(
            run_id, "A",
            [{"kind": "evidence", "summary": "复算后积压 176 KB", "conditions": "40 MB/s",
              "source": "recompute", "card": {"headline": "复算"}}],
            round_index=2,
        )
        evidence_id = self.store.evidence_list(run_id)[0]["evidence_id"]
        self._commit(
            run_id, "A",
            [{"kind": "resolution", "about": challenge_id, "status": "resolved",
              "reason": "复算证明不溢出", "evidence_ids": [evidence_id],
              "card": {"headline": "结案"}}],
            round_index=3,
        )
        self.assertEqual(self.store.challenge(run_id, challenge_id)["state"], "claimed")
        with self.store.tx() as conn:
            self.store.add_evidence(
                conn, evidence_id="ev-0099", run_id=run_id, hub_id=None,
                summary="独立验证证实没有溢出", conditions="40 MB/s", status="verified",
                source_kind="dispatch", source_ref="verification", path=None, sha256=None,
                target_proposal_id=proposal_id, target_version=1,
                detail={"challenge_id": challenge_id, "challenge_outcome": "refuted"},
            )
        self._commit(
            run_id, "A",
            [{"kind": "resolution", "about": challenge_id, "status": "resolved",
              "reason": "独立复核完成", "evidence_ids": ["ev-0099"], "card": {"headline": "结案"}}],
            round_index=4,
        )
        self.assertEqual(self.store.challenge(run_id, challenge_id)["state"], "closed")

    def test_plan_with_open_challenges_lists_them(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id)
        self._ready(run_id)
        self._commit(
            run_id, "B",
            [{"kind": "challenge", "target": proposal_id, "target_version": 1,
              "claim": "会溢出", "conditions": "40 MB/s", "changes_judgement": True,
              "card": {"headline": "会溢出"}}],
            round_index=1,
        )
        self._commit(
            run_id, "C",
            [{"kind": "synthesize", "title": "综合", "summary": "采用 A",
              "items": [{"proposal_id": proposal_id, "version": 1}],
              "key_differences": [], "unresolved": [],
              "execution_tasks": [{"title": "t", "owner_hub": "A",
                                   "target_files": ["integration/x.md"],
                                   "acceptance": ["ok"]}],
              "card": {"headline": "综合"}}],
            round_index=2,
        )
        plan = self.store.latest_plan(run_id)
        self.assertTrue(plan["body"]["unresolved_challenges"])
        self.assertTrue(
            any("仍未结案" in item for item in plan["body"]["unresolved"]),
            plan["body"]["unresolved"],
        )


class HardConstraintBlockTests(Base):

    def _ready(self, run_id: str) -> None:
        """Move the run into the exchange phase so a plan can be synthesised."""
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)

    def _commit(self, run_id: str, hub_id: str, actions: list[dict], round_index: int = 0) -> str:
        run = self.store.run(run_id)
        hub = self.store.hub(run_id, hub_id)
        text = json.dumps({"actions": actions}, ensure_ascii=False)
        parsed = protocol.parse_hub_output(text)
        with self.store.tx() as conn:
            turn_id = self.store.create_turn(
                conn, run_id=run_id, hub_id=hub_id, purpose="exchange", route=hub["route"],
                input_message_ids=[], input_chars=len(text), prompt_sha256="x",
            )
        self.scheduler._commit_turn(
            run, hub, turn_id, "exchange", parsed, text, {"source": "mock_estimate"}, round_index
        )
        return turn_id

    def test_failed_evidence_on_a_hard_constraint_blocks_approval(self):
        run_id = self._run()
        self._commit(
            run_id, "A",
            [{"kind": "proposal", "title": "候选", "approach": "a", "assumptions": ["x"],
              "verification": "v", "card": {"headline": "候选"}}],
        )
        proposal_id = sorted(self.store.latest_proposal_versions(run_id))[-1]
        self._ready(run_id)
        # A failing check bound to constraint #1, aimed at that version.
        with self.store.tx() as conn:
            self.store.add_evidence(
                conn,
                run_id=run_id,
                evidence_id="ev-0099",
                hub_id=None,
                summary="固定缓冲 8 KB 违反硬约束 1（缓冲不得低于 32 KB）",
                conditions="固定缓冲 8 KB",
                status="failed",
                source_kind="verifier",
                source_ref="buffer-floor",
                path=None,
                sha256=None,
                detail={"constraint_refs": [1]},
                target_proposal_id=proposal_id,
                target_version=1,
            )
        self._commit(
            run_id, "C",
            [{"kind": "synthesize", "title": "综合", "summary": "采用 A",
              "items": [{"proposal_id": proposal_id, "version": 1}],
              "key_differences": [], "unresolved": [],
              "execution_tasks": [{"title": "t", "owner_hub": "A",
                                   "target_files": ["integration/x.md"],
                                   "acceptance": ["ok"]}],
              "card": {"headline": "综合"}}],
            round_index=1,
        )
        plan = self.store.latest_plan(run_id)
        self.assertFalse(plan["body"]["approval_ready"])
        self.assertTrue(plan["body"]["hard_constraint_violations"])
        with self.assertRaises(RunStateError):
            self.scheduler.approve(
                run_id,
                plan_id=plan["plan_id"],
                version=plan["version"],
                plan_sha256=plan["sha256"],
                approver="owner",
            )


class ParallelPlanTests(Base):
    def test_late_verified_violation_blocks_only_the_affected_plan(self):
        run_id = self._run()
        candidate_a = self._proposal(run_id, "A")
        candidate_c = self._proposal(run_id, "C")
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
        self._synth(run_id, "A", candidate_a, 1, "integration/a.md", 1)
        plan_id = self._synth(run_id, "C", candidate_c, 1, "integration/c.md", 1)
        plan = next(item for item in self.store.plans(run_id) if item["plan_id"] == plan_id)
        self.assertTrue(self.scheduler._plan_validity(run_id, plan)["valid"])
        with self.store.tx() as conn:
            self.store.add_evidence(
                conn, evidence_id="ev-0099", run_id=run_id, hub_id=None,
                summary="可复现的失败", conditions="原约束", status="failed",
                source_kind="verifier", source_ref="fixture", path=None, sha256=None,
                target_proposal_id=candidate_c, target_version=1, detail={"constraint_refs": [1]},
            )
        self.assertFalse(self.scheduler._plan_validity(run_id, plan)["valid"])
        self.assertEqual(len(self.scheduler.run_view(run_id)["pending_approvals"]), 1)
        with self.assertRaises(RunStateError):
            self.scheduler.approve(run_id, plan_id=plan_id, version=plan["version"],
                                   plan_sha256=plan["sha256"], approver="owner")

    def _commit(self, run_id: str, hub_id: str, actions: list[dict], round_index: int = 0) -> str:
        run = self.store.run(run_id)
        hub = self.store.hub(run_id, hub_id)
        text = json.dumps({"actions": actions}, ensure_ascii=False)
        parsed = protocol.parse_hub_output(text)
        with self.store.tx() as conn:
            turn_id = self.store.create_turn(
                conn, run_id=run_id, hub_id=hub_id, purpose="exchange", route=hub["route"],
                input_message_ids=[], input_chars=len(text), prompt_sha256="x",
            )
        self.scheduler._commit_turn(
            run, hub, turn_id, "exchange", parsed, text, {"source": "mock_estimate"}, round_index
        )
        return turn_id

    def _proposal(self, run_id: str, hub: str = "A") -> str:
        self._commit(
            run_id, hub,
            [{"kind": "proposal", "title": f"候选{hub}", "approach": "a",
              "assumptions": ["x"], "verification": "v", "card": {"headline": "候选"}}],
        )
        return sorted(self.store.latest_proposal_versions(run_id))[-1]

    def _synth(self, run_id: str, hub: str, proposal_id: str, version: int,
               target: str, round_index: int) -> str:
        before = {item["plan_id"] for item in self.store.plans(run_id)}
        self._commit(
            run_id, hub,
            [{"kind": "synthesize", "title": f"方案{hub}", "summary": "s",
              "items": [{"proposal_id": proposal_id, "version": version}],
              "key_differences": [], "unresolved": [],
              "execution_tasks": [{"title": "t", "owner_hub": hub,
                                   "target_files": [target], "acceptance": ["ok"]}],
              "card": {"headline": "方案"}}],
            round_index=round_index,
        )
        created = [item for item in self.store.plans(run_id) if item["plan_id"] not in before]
        self.assertTrue(created, "plan was not created")
        return created[0]["plan_id"]

    def test_two_plans_coexist_and_the_older_valid_one_can_be_approved(self):
        """N03: a competing plan does not retire a still-valid one."""
        run_id = self._run()
        first = self._proposal(run_id, "A")
        second = self._proposal(run_id, "B")
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
        plan_a = self._synth(run_id, "A", first, 1, "integration/a.md", 1)
        plan_b = self._synth(run_id, "B", second, 1, "integration/b.md", 2)
        self.assertEqual(len(self.store.plans(run_id)), 2)
        statuses = {item["plan_id"]: item["status"] for item in self.store.plans(run_id)}
        self.assertEqual(statuses[plan_a], "candidate")
        self.assertEqual(statuses[plan_b], "candidate")
        view = self.scheduler.run_view(run_id)
        self.assertEqual(len(view["pending_approvals"]), 2)
        older = self.store.latest_plan(run_id) if False else next(
            item for item in self.store.plans(run_id) if item["plan_id"] == plan_a
        )
        self.scheduler.approve(
            run_id,
            plan_id=older["plan_id"],
            version=older["version"],
            plan_sha256=older["sha256"],
            approver="owner",
        )
        approval = self.store.granted_approval(run_id)
        self.assertEqual(approval["plan_id"], plan_a)

    def test_plan_citing_a_superseded_version_is_refused(self):
        run_id = self._run()
        proposal_id = self._proposal(run_id, "A")
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
        plan_id = self._synth(run_id, "A", proposal_id, 1, "integration/a.md", 1)
        self._commit(
            run_id, "A",
            [{"kind": "revision", "target": proposal_id, "change_note": "改",
              "approach": "a2", "card": {"headline": "修订"}}],
            round_index=2,
        )
        plan = self.store.plan_version(run_id, plan_id, 1)
        with self.assertRaises(RunStateError):
            self.scheduler.approve(
                run_id, plan_id=plan["plan_id"], version=plan["version"],
                plan_sha256=plan["sha256"], approver="owner",
            )

    def test_cross_seat_revision_keeps_original_candidate_and_records_parent(self):
        run_id = self._run()
        original = self._proposal(run_id, "A")
        self._commit(run_id, "B", [{"kind": "revision", "target": original, "target_version": 1,
                    "change_note": "分支对照", "approach": "independent alternative", "card": {"headline": "分支"}}], round_index=2)
        active = self.store.latest_proposal_versions(run_id)
        self.assertEqual((active[original]["version"], active[original]["hub_id"]), (1, "A"))
        branch = next(item for item in active.values() if item["hub_id"] == "B")
        self.assertIn(f"{original}@1", branch["cites"])


if __name__ == "__main__":
    unittest.main()
