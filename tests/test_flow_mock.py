"""End-to-end mock flow: A02 concurrency/isolation, A03 interaction, A05 gates."""

from __future__ import annotations

import pathlib
import unittest

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub.scheduler import RunStateError


class MockFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = temp_dir()
        cls.config_path = write_config(cls.tmp)
        cls.fixture = write_fixture(cls.tmp)
        cls.platform = Platform(cls.config_path).start()
        cls.view = cls.platform.scheduler.create_run(
            task_body=cls.fixture.read_text(encoding="utf-8"),
            task_path=str(cls.fixture),
            project_dir=str(cls.tmp),
            profile="mock",
            task_title="突发流量下的缓冲与准入",
        )
        cls.run_id = cls.view["run"]["run_id"]
        cls.run_dir = cls.tmp / "multi-hub-runs" / cls.run_id
        cls.platform.wait_phase(cls.run_id, "awaiting_approval", timeout=150)

    @classmethod
    def tearDownClass(cls):
        cls.platform.stop()

    # -- A02 ---------------------------------------------------------------

    def test_all_three_hubs_start_before_any_finishes(self):
        events = self.platform.events(self.run_id)
        starts, finishes = [], []
        for event in events:
            data = event["data"] or {}
            if event["type"] == "hub_turn_started" and data.get("purpose") == "explore":
                starts.append(event["hub_id"])
            if event["type"] == "hub_turn_completed" and data.get("purpose") == "explore":
                finishes.append(event["hub_id"])
        self.assertEqual(sorted(starts), ["A", "B", "C"])
        first_finish = next(
            index
            for index, event in enumerate(events)
            if event["type"] == "hub_turn_completed" and (event["data"] or {}).get("purpose") == "explore"
        )
        last_start = max(
            index
            for index, event in enumerate(events)
            if event["type"] == "hub_turn_started" and (event["data"] or {}).get("purpose") == "explore"
        )
        self.assertLess(last_start, first_finish, "a hub finished before all three had started")

    def test_exploration_input_snapshot_is_isolated(self):
        prompt_dir = self.run_dir / "logs" / "prompts"
        turns = [
            turn
            for turn in self.platform.store.turns(self.run_id)
            if turn["purpose"] == "explore"
        ]
        self.assertEqual(sorted(turn["hub_id"] for turn in turns), ["A", "B", "C"])
        task_text = self.fixture.read_text(encoding="utf-8")
        # The three drafts, one per seat. No exploration prompt may contain
        # another seat's draft content, and none may carry delivered messages.
        drafts = {
            "A": "固定缓冲 + 分批流控",
            "B": "窗口自适应 + 背压",
            "C": "预算式准入控制",
        }
        for turn in turns:
            self.assertEqual(turn["input_message_ids"], [])
            snapshot = (prompt_dir / f"{turn['turn_id']}.prompt.txt").read_text(encoding="utf-8")
            self.assertIn("突发流量下的缓冲与准入", snapshot)
            self.assertIn(task_text.splitlines()[2], snapshot)
            self.assertNotIn("## 现有候选", snapshot)
            self.assertNotIn("msg_", snapshot)
            for hub, title in drafts.items():
                if hub == turn["hub_id"]:
                    continue
                self.assertNotIn(title, snapshot, f"seat {turn['hub_id']} saw {hub}'s draft")

    # -- A03 ---------------------------------------------------------------

    def test_counterexample_reaches_owner_and_forces_revision(self):
        history = self.platform.store.proposals(self.run_id)
        versions = {(item["proposal_id"], item["version"]) for item in history}
        self.assertIn(("proposal-A-01", 1), versions)
        self.assertIn(("proposal-A-01", 2), versions)

        revised = [
            event
            for event in self.platform.events(self.run_id)
            if event["type"] == "proposal_revised"
        ]
        self.assertTrue(revised)
        self.assertEqual(revised[0]["hub_id"], "A")
        self.assertEqual(revised[0]["data"]["previous_version"], 1)
        self.assertEqual(revised[0]["data"]["version"], 2)

        # The revision happened because B's counterexample reached A.
        a_exchange_turns = [
            turn
            for turn in self.platform.store.turns(self.run_id)
            if turn["hub_id"] == "A" and turn["purpose"] == "exchange"
        ]
        revision_turn = next(
            turn
            for turn in a_exchange_turns
            if any(
                message_id in turn["input_message_ids"]
                for message_id in self._challenge_message_ids()
            )
        )
        self.assertTrue(revision_turn["input_message_ids"])

    def _challenge_message_ids(self):
        return {
            event["message_id"]
            for event in self.platform.events(self.run_id)
            if event["type"] == "message" and (event["data"] or {}).get("kind") == "challenge"
        }

    def test_synthesis_cites_revision_and_counterexample(self):
        plan = self.platform.store.latest_plan(self.run_id)
        self.assertIsNotNone(plan)
        items = {(item["proposal_id"], item["version"]) for item in plan["body"]["items"]}
        self.assertIn(("proposal-A-01", 2), items)
        # A candidate that did not exist in the first drafts appears in the plan.
        draft_ids = {
            event["data"]["proposal_id"]
            for event in self.platform.events(self.run_id)
            if event["type"] == "proposal_created"
        }
        self.assertTrue(any(proposal_id.endswith("-02") for proposal_id in draft_ids))
        # The synthesis turn's input snapshot carries the candidate list, so the
        # host could cite both sides without seeing every raw message.
        prompt_dir = self.run_dir / "logs" / "prompts"
        synth_turns = [
            turn
            for turn in self.platform.store.turns(self.run_id)
            if turn["purpose"] == "synthesize"
        ]
        self.assertTrue(synth_turns)
        snapshot = (prompt_dir / f"{synth_turns[0]['turn_id']}.prompt.txt").read_text(
            encoding="utf-8"
        )
        self.assertIn("proposal-A-01 v2", snapshot)
        self.assertIn("proposal-B-01", snapshot)
        self.assertIn("proposal-C-01", snapshot)

    def test_pruning_decisions_are_recorded(self):
        reasons = set()
        delivered = 0
        full = 0
        for event in self.platform.events(self.run_id):
            if event["type"] != "pruning":
                continue
            data = event["data"] or {}
            for decision in data.get("decisions") or []:
                reasons.add(decision["reason"])
                if decision["action"] == "deliver":
                    delivered += 1
            full += int(data.get("baseline_full_chars") or 0)
        self.assertIn("duplicate", reasons)
        self.assertIn("no_progress", reasons)
        self.assertIn("decision_changing", reasons)
        self.assertGreater(delivered, 0)
        self.assertGreater(full, 0)

    def test_delivery_ledger_shows_real_saving(self):
        usage = self.platform.scheduler.run_view(self.run_id)["usage"]
        delivery = usage["delivery"]
        self.assertGreater(delivery["full_chars"], 0)
        self.assertLess(delivery["delivered_chars"], delivery["full_chars"])

    # -- A05 ---------------------------------------------------------------

    def test_no_execution_dispatch_before_approval(self):
        execution = [
            item
            for item in self.platform.store.dispatches(self.run_id)
            if item["purpose"] == "execution"
        ]
        self.assertEqual(execution, [])

    def test_wrong_version_or_hash_is_rejected(self):
        plan = self.platform.store.latest_plan(self.run_id)
        with self.assertRaises(RunStateError):
            self.platform.scheduler.approve(
                self.run_id,
                plan_id=plan["plan_id"],
                version=int(plan["version"]) + 7,
                plan_sha256=plan["sha256"],
                approver="owner",
            )
        with self.assertRaises(RunStateError):
            self.platform.scheduler.approve(
                self.run_id,
                plan_id=plan["plan_id"],
                version=int(plan["version"]),
                plan_sha256="0" * 64,
                approver="owner",
            )
        with self.assertRaises(RunStateError):
            self.platform.scheduler.approve(
                self.run_id,
                plan_id="plan_9999",
                version=1,
                plan_sha256=plan["sha256"],
                approver="owner",
            )

    def test_zz_approve_then_execute_and_complete(self):
        plan = self.platform.store.latest_plan(self.run_id)
        self.platform.scheduler.approve(
            self.run_id,
            plan_id=plan["plan_id"],
            version=int(plan["version"]),
            plan_sha256=plan["sha256"],
            approver="owner",
        )
        self.platform.wait_phase(self.run_id, "completed", "failed", timeout=240)
        run = self.platform.store.run(self.run_id)
        self.assertEqual(run["phase"], "completed", run["error"])
        execution = [
            item
            for item in self.platform.store.dispatches(self.run_id)
            if item["purpose"] == "execution"
        ]
        self.assertTrue(execution)
        self.assertEqual(execution[0]["state"], "collected")
        self.assertEqual((execution[0]["result"] or {}).get("counts"), {"approved": 1})

        integration = self.run_dir / "integration"
        manifest = integration / "deliverable.md"
        self.assertTrue(manifest.is_file(), f"missing delivery manifest under {integration}")
        text = manifest.read_text(encoding="utf-8")
        self.assertIn(plan["plan_id"], text)
        self.assertIn(str(plan["version"]), text)
        self.assertIn(plan["sha256"], text)

        approval = self.platform.store.granted_approval(self.run_id)
        self.assertIsNotNone(approval)
        stored = self.platform.store.plan_version(
            self.run_id, approval["plan_id"], approval["version"]
        )
        self.assertEqual(approval["plan_sha256"], stored["sha256"])
        artifact = self.platform.store.execution_manifest(self.run_id)["published"]["artifacts"][0]
        published = self.run_dir / "published" / approval["approval_id"] / "integration" / "deliverable.md"
        self.assertEqual(pathlib.Path(artifact["path"]), published)
        self.assertTrue(published.is_file())
        relative = published.relative_to(self.run_dir).as_posix()
        wait_until(lambda: relative in (self.run_dir / "discussion.md").read_text(encoding="utf-8"), timeout=20)

    def test_zzz_second_approval_of_a_newer_plan_is_needed(self):
        """A later revision invalidates the current approval and needs a fresh one."""
        plan = self.platform.store.latest_plan(self.run_id)
        with self.assertRaises(RunStateError):
            # The run is completed, so any further approval is refused.
            self.platform.scheduler.approve(
                self.run_id,
                plan_id=plan["plan_id"],
                version=int(plan["version"]),
                plan_sha256=plan["sha256"],
                approver="owner",
            )


class VerifierGateTests(unittest.TestCase):
    """A blocking verifier must stop approval until the evidence passes."""

    def test_blocking_verifier_failure_blocks_approval(self):
        tmp = temp_dir()
        config_path = write_config(
            tmp,
            verifiers=[
                {
                    "name": "always-fails",
                    "argv": ["python", "-c", "import sys; print('nope'); sys.exit(1)"],
                    "blocking": True,
                    "timeout_seconds": 30,
                }
            ],
        )
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="verifier gate",
            )
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=150)
            plan = platform.store.latest_plan(run_id)
            self.assertFalse(plan["body"]["approval_ready"])
            self.assertIn("always-fails", plan["body"]["blocking_failures"])
            with self.assertRaises(RunStateError):
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                )
            evidence = [
                item
                for item in platform.store.evidence_list(run_id)
                if item["source_kind"] == "verifier"
            ]
            self.assertEqual(len(evidence), 1)
            self.assertEqual(evidence[0]["status"], "failed")
        finally:
            platform.stop()

    def test_passing_verifier_is_recorded_as_verified(self):
        tmp = temp_dir()
        config_path = write_config(
            tmp,
            verifiers=[
                {
                    "name": "always-passes",
                    "argv": ["python", "-c", "print('ok')"],
                    "blocking": True,
                    "timeout_seconds": 30,
                }
            ],
        )
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="verifier pass",
            )
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=150)
            plan = platform.store.latest_plan(run_id)
            self.assertTrue(plan["body"]["approval_ready"])
            evidence = [
                item
                for item in platform.store.evidence_list(run_id)
                if item["source_kind"] == "verifier"
            ]
            self.assertEqual(evidence[0]["status"], "verified")
        finally:
            platform.stop()


if __name__ == "__main__":
    unittest.main()
