"""Parsing, validation and hashing of untrusted hub output."""

from __future__ import annotations

import unittest

import harness  # noqa: F401 - puts the package on sys.path
from multi_hub import protocol


class ExtractJsonTests(unittest.TestCase):
    def test_plain_object(self):
        self.assertEqual(protocol.extract_json_object('{"actions": []}'), {"actions": []})

    def test_fenced_block_with_prose(self):
        text = 'Here you go:\n```json\n{"actions": [{"kind": "no_new_findings"}]}\n```\nDone.'
        self.assertEqual(
            protocol.extract_json_object(text)["actions"], [{"kind": "no_new_findings"}]
        )

    def test_braces_inside_strings(self):
        text = 'prefix {"actions": [{"kind":"evidence","summary":"a } b { c"}]} suffix'
        parsed = protocol.extract_json_object(text)
        self.assertEqual(parsed["actions"][0]["summary"], "a } b { c")

    def test_no_json_raises(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.extract_json_object("I could not do it.")

    def test_empty_raises(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.extract_json_object("   ")


class ValidateActionTests(unittest.TestCase):
    def test_proposal_requires_assumptions_and_verification(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.validate_action({"kind": "proposal", "title": "t", "approach": "a"}, 0)
        action = protocol.validate_action(
            {
                "kind": "proposal",
                "title": "t",
                "approach": "a",
                "assumptions": ["x"],
                "verification": "measure",
                "card": {"headline": "h"},
            },
            0,
        )
        self.assertEqual(action["kind"], "proposal")
        self.assertEqual(action["card"]["headline"], "h")

    def test_challenge_requires_target_version_and_boolean(self):
        base = {
            "kind": "challenge",
            "target": "proposal-A-01",
            "target_version": 1,
            "claim": "c",
            "conditions": "cond",
            "changes_judgement": True,
        }
        self.assertTrue(protocol.validate_action(base, 0)["changes_judgement"])
        broken = dict(base)
        broken["target_version"] = "1"
        with self.assertRaises(protocol.ProtocolError):
            protocol.validate_action(broken, 0)
        broken = dict(base)
        broken["changes_judgement"] = "yes"
        with self.assertRaises(protocol.ProtocolError):
            protocol.validate_action(broken, 0)

    def test_task_request_inherits_project_permissions_and_defaults_to_low_risk(self):
        action = protocol.validate_action(
            {
                "kind": "task_request",
                "question": "q",
                "purpose": "p",
                "expected_outputs": ["out/x.md"],
                "acceptance": ["exists"],
            },
            0,
        )
        self.assertIsNone(action["permissions"])
        self.assertEqual(action["risk"], "low")

    def test_unknown_kind_rejected(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.validate_action({"kind": "publish"}, 0)

    def test_checks_shape(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.validate_action(
                {
                    "kind": "task_request",
                    "question": "q",
                    "purpose": "p",
                    "expected_outputs": ["x"],
                    "acceptance": ["y"],
                    "checks": [{"argv": "python -c pass"}],
                },
                0,
            )


class ParseHubOutputTests(unittest.TestCase):
    def test_requires_actions_array(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.parse_hub_output('{"result": "ok"}')

    def test_empty_actions_rejected(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.parse_hub_output('{"actions": []}')

    def test_single_action_object_accepted(self):
        actions = protocol.parse_hub_output(
            '{"kind": "no_new_findings", "reason": "nothing"}'
        )
        self.assertEqual(actions[0]["kind"], "no_new_findings")

    def test_max_actions(self):
        payload = '{"actions": [' + ",".join(
            ['{"kind":"no_new_findings","reason":"x"}'] * 3
        ) + "]}"
        self.assertEqual(len(protocol.parse_hub_output(payload, max_actions=3)), 3)
        with self.assertRaises(protocol.ProtocolError):
            protocol.parse_hub_output(payload, max_actions=2)


class HashingTests(unittest.TestCase):
    def test_canonical_json_is_key_order_independent(self):
        self.assertEqual(
            protocol.canonical_sha256({"b": 1, "a": 2}),
            protocol.canonical_sha256({"a": 2, "b": 1}),
        )

    def test_plan_sha256_changes_with_body(self):
        self.assertNotEqual(
            protocol.plan_sha256({"a": 1}), protocol.plan_sha256({"a": 2})
        )


class PlanBodyTests(unittest.TestCase):
    def _proposals(self):
        return {
            "proposal-A-01": {
                "proposal_id": "proposal-A-01",
                "version": 2,
                "title": "t",
                "hub_id": "A",
                "status": "active",
                "evidence_ids": [],
                "sha256": "abc",
                "approach": "a",
                "assumptions": [],
                "verification": "v",
                "cites": [],
                "created_at": "now",
                "run_id": "run_0001",
            }
        }

    def _action(self, version=2, proposal_id="proposal-A-01"):
        return {
            "kind": "synthesize",
            "title": "plan",
            "summary": "summary",
            "items": [{"proposal_id": proposal_id, "version": version, "note": None}],
            "key_differences": [],
            "unresolved": [],
            "execution_tasks": [],
        }

    def test_unknown_proposal_rejected(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.build_plan_body(
                run_id="run_0001",
                author_hub="C",
                action=self._action(proposal_id="proposal-Z-09"),
                proposals=self._proposals(),
                evidence=[],
                challenges=[],
                resolutions=[],
                verifier_results=[],
            )

    def test_stale_version_rejected(self):
        with self.assertRaises(protocol.ProtocolError):
            protocol.build_plan_body(
                run_id="run_0001",
                author_hub="C",
                action=self._action(version=1),
                proposals=self._proposals(),
                evidence=[],
                challenges=[],
                resolutions=[],
                verifier_results=[],
            )

    def test_blocking_verifier_marks_plan_not_ready(self):
        body = protocol.build_plan_body(
            run_id="run_0001",
            author_hub="C",
            action=self._action(),
            proposals=self._proposals(),
            evidence=[],
            challenges=[],
            resolutions=[],
            verifier_results=[
                {"name": "v1", "status": "failed", "blocking": True, "evidence_id": "ev-0001",
                 "exit_code": 1, "log_path": "", "stdout_head": []}
            ],
        )
        self.assertFalse(body["approval_ready"])
        self.assertEqual(body["blocking_failures"], ["v1"])


if __name__ == "__main__":
    unittest.main()
