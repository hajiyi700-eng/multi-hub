"""Recipient-side pruning rules and the delivery ledger."""

from __future__ import annotations

import unittest

import harness  # noqa: F401
from multi_hub import pruning


def item(message_id, kind, payload, card=None, to=None, full_chars=None):
    record = {
        "message_id": message_id,
        "kind": kind,
        "from_hub": payload.get("from", "A"),
        "to": to if to is not None else [],
        "thread_id": payload.get("target"),
        "payload": payload,
        "card": card or {},
    }
    if full_chars is not None:
        record["full_chars"] = full_chars
    return record


class RelevanceTests(unittest.TestCase):
    def test_direct_recipient_is_relevant(self):
        self.assertTrue(pruning.is_relevant(item("m1", "proposal", {}, to=["B"]), "B", [])[0])

    def test_unaddressed_recipient_is_not(self):
        relevant, reason = pruning.is_relevant(item("m1", "proposal", {}, to=["C"]), "B", [])
        self.assertFalse(relevant)
        self.assertEqual(reason, "not_addressed")

    def test_thread_subscription(self):
        relevant, reason = pruning.is_relevant(
            item("m1", "challenge", {"target": "proposal-A-01"}, to=["C"]),
            "B",
            ["proposal-A-01"],
        )
        self.assertTrue(relevant)
        self.assertEqual(reason, "thread")

    def test_broadcast_reaches_everyone(self):
        self.assertTrue(pruning.is_relevant(item("m1", "evidence", {}, to=[]), "C", [])[0])


class ClassificationTests(unittest.TestCase):
    def test_pointless_messages(self):
        self.assertTrue(pruning.is_pointless(item("m1", "no_new_findings", {}, card={"headline": "x"})))
        self.assertTrue(
            pruning.is_pointless(
                item("m2", "evidence", {}, card={"headline": "我又通读了一遍需求，没有问题"})
            )
        )
        self.assertFalse(
            pruning.is_pointless(
                item("m3", "evidence", {"summary": "积压 3.2 MB"}, card={"headline": "积压 3.2 MB"})
            )
        )

    def test_decision_changing(self):
        self.assertTrue(
            pruning.is_decision_changing(
                item("m1", "challenge", {"changes_judgement": True, "claim": "c"})
            )
        )
        self.assertTrue(pruning.is_decision_changing(item("m2", "revision", {"claim": "c"})))
        self.assertTrue(
            pruning.is_decision_changing(
                item("m3", "evidence", {"summary": "s", "detail": {"numbers": "3.2 MB"}})
            )
        )
        self.assertFalse(
            pruning.is_decision_changing(item("m4", "proposal", {"summary": "s"}))
        )


class PruneTests(unittest.TestCase):
    def test_duplicate_is_skipped_after_first(self):
        first = item(
            "m1",
            "evidence",
            {"summary": "积压 3.2 MB", "conditions": "40 MB/s", "target": "proposal-A-01",
             "target_version": 1},
            card={"headline": "积压 3.2 MB"},
            to=["B"],
        )
        duplicate = dict(first, message_id="m2")
        report = pruning.prune_for_hub(
            "B", [first, duplicate], processed_keys=set(), subscriptions=[]
        )
        self.assertEqual([decision.message_id for decision in report.deliver], ["m1"])
        self.assertEqual(report.skipped[0].reason, "duplicate")

    def test_already_seen_is_skipped(self):
        record = item("m1", "proposal", {"summary": "s"}, to=["B"])
        report = pruning.prune_for_hub(
            "B", [record], processed_keys=set(), subscriptions=[], seen_message_ids={"m1"}
        )
        self.assertEqual(report.deliver, [])
        self.assertEqual(report.skipped[0].reason, "already_delivered")

    def test_no_progress_is_skipped(self):
        record = item(
            "m1", "no_new_findings", {"reason": "nothing"}, card={"headline": "无新发现"}, to=["B"]
        )
        report = pruning.prune_for_hub(
            "B", [record], processed_keys=set(), subscriptions=[]
        )
        self.assertEqual(report.deliver, [])
        self.assertEqual(report.skipped[0].reason, "no_progress")

    def test_long_message_is_reference_only(self):
        long_text = "x" * 3000
        record = item(
            "m1",
            "evidence",
            {"summary": "normal evidence", "conditions": "none"},
            card={"headline": "short headline", "detail": long_text},
            to=["B"],
            full_chars=4000,
        )
        report = pruning.prune_for_hub(
            "B", [record], processed_keys=set(), subscriptions=[]
        )
        decision = report.deliver[0]
        self.assertFalse(decision.include_detail)
        self.assertEqual(decision.reason, "long_message_reference_only")
        self.assertLess(decision.delivered_chars, decision.full_chars)

    def test_long_decision_changing_keeps_detail(self):
        long_numbers = "3.2 MB " * 40
        record = item(
            "m1",
            "challenge",
            {
                "claim": "c",
                "conditions": "40 MB/s",
                "changes_judgement": True,
                "target": "proposal-A-01",
                "target_version": 1,
                "detail": {"numbers": long_numbers},
            },
            card={"headline": "反例", "detail": long_numbers},
            to=["B"],
            full_chars=5000,
        )
        report = pruning.prune_for_hub(
            "B", [record], processed_keys=set(), subscriptions=[]
        )
        decision = report.deliver[0]
        self.assertTrue(decision.include_detail)
        self.assertEqual(decision.reason, "decision_changing")

    def test_ledger_splits_full_and_delivered(self):
        small = item(
            "m1", "proposal", {"summary": "short"}, card={"headline": "h"}, to=["B"],
            full_chars=500,
        )
        skipped = item(
            "m2", "no_new_findings", {"reason": "n"}, card={"headline": "n"}, to=["B"],
            full_chars=200,
        )
        report = pruning.prune_for_hub(
            "B", [small, skipped], processed_keys=set(), subscriptions=[]
        )
        self.assertEqual(report.full_chars, 700)
        self.assertGreater(report.delivered_chars, 0)
        self.assertLess(report.delivered_chars, report.full_chars)
        payload = report.as_dict()
        self.assertEqual(set(payload["delivered"]), {"m1"})
        self.assertEqual(len(payload["decisions"]), 2)


if __name__ == "__main__":
    unittest.main()
