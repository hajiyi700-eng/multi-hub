"""Store invariants: migrations, short transactions, counters, dedupe, events."""

from __future__ import annotations

import sqlite3
import unittest

from harness import temp_dir
from multi_hub.store import SCHEMA_VERSION, Store, now_iso


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self.path = temp_dir() / "store.sqlite3"
        self.store = Store(self.path)

    def tearDown(self):
        self.store.close()

    def _run(self, **overrides):
        with self.store.tx() as conn:
            run_id = self.store.create_run(
                conn,
                task_path=None,
                task_sha256="x",
                task_title="t",
                task_body="body",
                constraints=[],
                preferences=[],
                profile="mock",
                roles={"hub": {"adapter": "mock"}},
                limits={},
                config_snapshot={},
            )
            self.store.emit(conn, run_id, "run_created", data={})
        return run_id


class MigrationTests(StoreTestCase):
    def test_second_open_is_idempotent(self):
        self._run()
        reopened = Store(self.path)
        self.assertEqual(reopened.runs()[0]["task_body"], "body")
        reopened.close()

    def test_schema_version_recorded(self):
        row = self.store.conn.execute(
            "SELECT value FROM meta WHERE key='schema_version'"
        ).fetchone()
        self.assertEqual(int(row["value"]), SCHEMA_VERSION)

    def test_wal_enabled(self):
        mode = self.store.conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(str(mode).lower(), "wal")


class TransactionTests(StoreTestCase):
    def test_rollback_leaves_no_partial_state(self):
        run_id = self._run()
        before = len(self.store.events(run_id))
        with self.assertRaises(RuntimeError):
            with self.store.tx() as conn:
                self.store.emit(conn, run_id, "should_vanish", data={})
                raise RuntimeError("boom")
        self.assertEqual(len(self.store.events(run_id)), before)
        self.assertNotIn("should_vanish", [event["type"] for event in self.store.events(run_id)])

    def test_nested_tx_joins_outer(self):
        run_id = self._run()
        with self.assertRaises(RuntimeError):
            with self.store.tx() as conn:
                self.store.emit(conn, run_id, "outer", data={})
                with self.store.tx() as inner:
                    self.store.emit(inner, run_id, "inner", data={})
                raise RuntimeError("boom")
        self.assertEqual(len(self.store.events(run_id)), 1)


class CounterTests(StoreTestCase):
    def test_ids_are_monotonic_and_unique(self):
        ids = []
        for _ in range(5):
            with self.store.tx() as conn:
                ids.append(self.store.alloc(conn, "message", "msg_", 6))
        self.assertEqual(ids, [f"msg_{index:06d}" for index in range(1, 6)])


class EventTests(StoreTestCase):
    def test_global_ordering_and_cursor(self):
        run_a = self._run()
        run_b = self._run()
        first = self.store.events(run_a)
        second = self.store.events(run_b)
        self.assertLess(first[-1]["event_id"], second[-1]["event_id"])
        tail = self.store.events(run_a, after_id=first[0]["event_id"])
        self.assertEqual(tail, [])

    def test_recent_events_are_ordered(self):
        run_id = self._run()
        for index in range(5):
            self.store.emit_now(run_id, f"e{index}", data={"i": index})
        recent = self.store.recent_events(run_id, 3)
        self.assertEqual([event["data"]["i"] for event in recent], [2, 3, 4])


class MessageTests(StoreTestCase):
    def test_dedupe_key_returns_existing_message(self):
        run_id = self._run()
        with self.store.tx() as conn:
            first, created_first = self.store.add_message(
                conn,
                run_id=run_id,
                kind="evidence",
                from_hub="A",
                to=["B"],
                payload={"summary": "s"},
                dedupe_key="A-r1:0",
            )
            again, created_again = self.store.add_message(
                conn,
                run_id=run_id,
                kind="evidence",
                from_hub="A",
                to=["B"],
                payload={"summary": "s"},
                dedupe_key="A-r1:0",
            )
        self.assertTrue(created_first)
        self.assertFalse(created_again)
        self.assertEqual(first, again)
        self.assertEqual(len(self.store.messages(run_id)), 1)

    def test_delivery_lifecycle(self):
        run_id = self._run()
        with self.store.tx() as conn:
            message_id, _ = self.store.add_message(
                conn, run_id=run_id, kind="proposal", from_hub="A", to=["B", "C"],
                payload={"t": 1}, dedupe_key="k",
            )
        self.assertEqual(
            {item["message_id"] for item in self.store.queued_deliveries(run_id, "B")},
            {message_id},
        )
        with self.store.tx() as conn:
            self.store.mark_delivered(
                conn, message_ids=[message_id], hub_id="B", turn_id="turn_0001",
                delivered_chars={message_id: 10},
            )
            self.store.mark_processed(conn, turn_id="turn_0001")
        self.assertEqual(self.store.queued_deliveries(run_id, "B"), [])
        counts = self.store.delivery_counts(run_id)
        self.assertEqual(counts["B"]["processed"], 1)
        self.assertEqual(counts["C"]["queued"], 1)

    def test_open_deliveries_releases_exploration_output(self):
        run_id = self._run()
        with self.store.tx() as conn:
            self.store.add_message(
                conn, run_id=run_id, kind="proposal", from_hub="A", to=[],
                payload={"t": 1}, dedupe_key="k",
            )
        with self.store.tx() as conn:
            queued = self.store.open_deliveries(conn, run_id, ["A", "B", "C"])
        self.assertEqual(queued, 2)  # not back to the sender
        self.assertEqual(self.store.queued_deliveries(run_id, "A"), [])
        self.assertEqual(
            {item["message_id"] for item in self.store.queued_deliveries(run_id, "B")},
            {self.store.messages(run_id)[0]["message_id"]},
        )


class IdempotencyTests(StoreTestCase):
    def test_same_key_same_body_replays(self):
        with self.store.tx() as conn:
            self.store.idempotent_store(conn, "s", "k", "hash", {"ok": 1})
        cached, conflict = self.store.idempotent_lookup("s", "k", "hash")
        self.assertEqual(cached, {"ok": 1})
        self.assertFalse(conflict)

    def test_same_key_different_body_conflicts(self):
        with self.store.tx() as conn:
            self.store.idempotent_store(conn, "s", "k", "hash", {"ok": 1})
        cached, conflict = self.store.idempotent_lookup("s", "k", "other")
        self.assertIsNone(cached)
        self.assertTrue(conflict)


class PhaseAndHubTests(StoreTestCase):
    def test_set_phase_emits_one_event_per_change(self):
        run_id = self._run()
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, "exploring", reason="go")
        events = [event for event in self.store.events(run_id) if event["type"] == "phase_changed"]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["data"]["to"], "exploring")
        self.assertEqual(self.store.run(run_id)["phase"], "exploring")

    def test_unknown_run_raises(self):
        with self.assertRaises(Exception):
            self.store.run("run_9999")


if __name__ == "__main__":
    unittest.main()
