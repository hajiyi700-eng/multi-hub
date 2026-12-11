"""SQLite persistence: schema, migrations, short transactions, read models.

Rules this module enforces for callers:

* every business-state change and its event insert travel in *one* short
  transaction (see :meth:`Store.tx`);
* writes take ``BEGIN IMMEDIATE`` so two threads never interleave a
  read-modify-write;
* connections are per thread, WAL journal, 15s busy timeout;
* ids are allocated from the ``counters`` table inside the same transaction as
  the row that uses them.
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import pathlib
import sqlite3
import threading
from typing import Any, Iterable, Iterator, Sequence

SCHEMA_VERSION = 8


def now_iso() -> str:
    """UTC timestamp with millisecond precision.

    Milliseconds matter: the acceptance report has to separate the platform's
    own latency (persisted -> next seat starts) from model time, and second
    resolution is too coarse for that.
    """
    stamp = _dt.datetime.now(_dt.timezone.utc)
    return stamp.strftime("%Y-%m-%dT%H:%M:%S.") + f"{stamp.microsecond // 1000:03d}Z"


def local_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def loads(text: str | None, default: Any = None) -> Any:
    if text is None or text == "":
        return default
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return default


MIGRATIONS: list[tuple[int, str]] = [
    (
        1,
        """
        CREATE TABLE IF NOT EXISTS runs (
            run_id            TEXT PRIMARY KEY,
            task_path         TEXT,
            task_sha256       TEXT,
            task_title        TEXT,
            task_body         TEXT NOT NULL,
            constraints_json  TEXT NOT NULL DEFAULT '[]',
            preferences_json  TEXT NOT NULL DEFAULT '[]',
            profile           TEXT NOT NULL,
            roles_json        TEXT NOT NULL,
            phase             TEXT NOT NULL,
            pause_requested   INTEGER NOT NULL DEFAULT 0,
            paused            INTEGER NOT NULL DEFAULT 0,
            paused_phase      TEXT,
            cancel_requested  INTEGER NOT NULL DEFAULT 0,
            config_json       TEXT NOT NULL,
            limits_json       TEXT NOT NULL DEFAULT '{}',
            approved_plan_id  TEXT,
            approved_version  INTEGER,
            approved_sha256   TEXT,
            error             TEXT,
            created_at        TEXT NOT NULL,
            updated_at        TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS hubs (
            run_id              TEXT NOT NULL,
            hub_id              TEXT NOT NULL,
            status              TEXT NOT NULL,
            route_json          TEXT NOT NULL,
            session_id          TEXT,
            workdir             TEXT NOT NULL,
            cursor_event_id     INTEGER NOT NULL DEFAULT 0,
            rounds_completed    INTEGER NOT NULL DEFAULT 0,
            submitted_first_draft INTEGER NOT NULL DEFAULT 0,
            failure_kind        TEXT,
            last_error          TEXT,
            status_detail_json  TEXT NOT NULL DEFAULT '{}',
            created_at          TEXT NOT NULL,
            updated_at          TEXT NOT NULL,
            PRIMARY KEY (run_id, hub_id)
        );

        CREATE TABLE IF NOT EXISTS turns (
            turn_seq                  INTEGER PRIMARY KEY AUTOINCREMENT,
            turn_id                   TEXT NOT NULL UNIQUE,
            run_id                    TEXT NOT NULL,
            hub_id                    TEXT NOT NULL,
            attempt                   INTEGER NOT NULL DEFAULT 1,
            purpose                   TEXT NOT NULL,
            state                     TEXT NOT NULL,
            input_message_ids_json    TEXT NOT NULL DEFAULT '[]',
            input_chars               INTEGER NOT NULL DEFAULT 0,
            prompt_sha256             TEXT,
            route_json                TEXT NOT NULL,
            provider_input_tokens     INTEGER,
            provider_output_tokens    INTEGER,
            provider_cache_read_tokens  INTEGER,
            provider_cache_write_tokens INTEGER,
            usage_source              TEXT NOT NULL DEFAULT 'unknown',
            raw_output                TEXT,
            parse_error               TEXT,
            error                     TEXT,
            started_at                TEXT,
            finished_at               TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_turns_run ON turns(run_id, hub_id, turn_seq);

        CREATE TABLE IF NOT EXISTS events (
            event_id    INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id      TEXT,
            ts          TEXT NOT NULL,
            type        TEXT NOT NULL,
            hub_id      TEXT,
            message_id  TEXT,
            data_json   TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS idx_events_run ON events(run_id, event_id);

        CREATE TABLE IF NOT EXISTS inbox (
            message_id    TEXT PRIMARY KEY,
            run_id        TEXT NOT NULL,
            kind          TEXT NOT NULL,
            from_hub      TEXT,
            to_json       TEXT NOT NULL DEFAULT '[]',
            thread_id     TEXT,
            reply_to      TEXT,
            dedupe_key    TEXT,
            payload_json  TEXT NOT NULL,
            created_at    TEXT NOT NULL,
            event_id      INTEGER
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_inbox_dedupe
            ON inbox(run_id, dedupe_key) WHERE dedupe_key IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_inbox_run ON inbox(run_id, created_at);

        CREATE TABLE IF NOT EXISTS deliveries (
            message_id      TEXT NOT NULL,
            hub_id          TEXT NOT NULL,
            state           TEXT NOT NULL,
            turn_id         TEXT,
            full_chars      INTEGER NOT NULL DEFAULT 0,
            delivered_chars INTEGER NOT NULL DEFAULT 0,
            skip_reason     TEXT,
            card_json       TEXT,
            queued_at       TEXT NOT NULL,
            delivered_at    TEXT,
            processed_at    TEXT,
            PRIMARY KEY (message_id, hub_id)
        );
        CREATE INDEX IF NOT EXISTS idx_deliveries_hub ON deliveries(hub_id, state);

        CREATE TABLE IF NOT EXISTS proposals (
            run_id            TEXT NOT NULL,
            proposal_id       TEXT NOT NULL,
            version           INTEGER NOT NULL,
            hub_id            TEXT NOT NULL,
            title             TEXT NOT NULL,
            approach          TEXT NOT NULL,
            assumptions_json  TEXT NOT NULL DEFAULT '[]',
            verification      TEXT,
            evidence_ids_json TEXT NOT NULL DEFAULT '[]',
            cites_json        TEXT NOT NULL DEFAULT '[]',
            status            TEXT NOT NULL,
            sha256            TEXT NOT NULL,
            created_at        TEXT NOT NULL,
            PRIMARY KEY (run_id, proposal_id, version)
        );
        CREATE INDEX IF NOT EXISTS idx_proposals_run ON proposals(run_id, created_at);

        CREATE TABLE IF NOT EXISTS evidence (
            evidence_id  TEXT PRIMARY KEY,
            run_id       TEXT NOT NULL,
            hub_id       TEXT,
            summary      TEXT NOT NULL,
            conditions   TEXT,
            status       TEXT NOT NULL,
            source_kind  TEXT NOT NULL,
            source_ref   TEXT,
            path         TEXT,
            sha256       TEXT,
            detail_json  TEXT NOT NULL DEFAULT '{}',
            created_at   TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_evidence_run ON evidence(run_id, created_at);

        CREATE TABLE IF NOT EXISTS dispatches (
            request_key  TEXT PRIMARY KEY,
            run_id       TEXT NOT NULL,
            hub_id       TEXT NOT NULL,
            purpose      TEXT NOT NULL,
            state        TEXT NOT NULL,
            project_dir  TEXT NOT NULL,
            jobs_path    TEXT NOT NULL,
            jobs_sha256  TEXT NOT NULL,
            dispatch_id  TEXT,
            pid          INTEGER,
            request_json TEXT NOT NULL,
            result_json  TEXT,
            error        TEXT,
            evidence_id  TEXT,
            created_at   TEXT NOT NULL,
            updated_at   TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_dispatch_run ON dispatches(run_id, hub_id);

        CREATE TABLE IF NOT EXISTS plans (
            run_id      TEXT NOT NULL,
            plan_id     TEXT NOT NULL,
            version     INTEGER NOT NULL,
            author_hub  TEXT,
            sha256      TEXT NOT NULL,
            body_json   TEXT NOT NULL,
            status      TEXT NOT NULL,
            created_at  TEXT NOT NULL,
            PRIMARY KEY (run_id, plan_id, version)
        );

        CREATE TABLE IF NOT EXISTS approvals (
            approval_id TEXT PRIMARY KEY,
            run_id      TEXT NOT NULL,
            plan_id     TEXT NOT NULL,
            version     INTEGER NOT NULL,
            plan_sha256 TEXT NOT NULL,
            approver    TEXT NOT NULL,
            status      TEXT NOT NULL,
            note        TEXT,
            created_at  TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS idempotency (
            scope          TEXT NOT NULL,
            key            TEXT NOT NULL,
            request_sha256 TEXT NOT NULL,
            response_json  TEXT NOT NULL,
            created_at     TEXT NOT NULL,
            PRIMARY KEY (scope, key)
        );

        CREATE TABLE IF NOT EXISTS counters (
            name  TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        );
        """,
    ),
    (
        2,
        """
        ALTER TABLE evidence ADD COLUMN fingerprint TEXT;
        ALTER TABLE evidence ADD COLUMN target_proposal_id TEXT;
        ALTER TABLE evidence ADD COLUMN target_version INTEGER;
        ALTER TABLE evidence ADD COLUMN numbers_json TEXT NOT NULL DEFAULT '[]';

        CREATE INDEX IF NOT EXISTS idx_evidence_fingerprint
            ON evidence(run_id, fingerprint);

        CREATE TABLE IF NOT EXISTS challenges (
            challenge_id          TEXT PRIMARY KEY,
            run_id                TEXT NOT NULL,
            message_id            TEXT,
            from_hub              TEXT NOT NULL,
            target_proposal_id    TEXT NOT NULL,
            target_version        INTEGER NOT NULL,
            claim                 TEXT NOT NULL,
            conditions            TEXT NOT NULL,
            changes_judgement     INTEGER NOT NULL DEFAULT 0,
            evidence_ids_json     TEXT NOT NULL DEFAULT '[]',
            requested_check       TEXT,
            state                 TEXT NOT NULL DEFAULT 'open',
            carried_to_version    INTEGER,
            resolution_message_id TEXT,
            resolution_evidence_json TEXT NOT NULL DEFAULT '[]',
            created_at            TEXT NOT NULL,
            updated_at            TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_challenges_run ON challenges(run_id, state);
        CREATE INDEX IF NOT EXISTS idx_challenges_target
            ON challenges(run_id, target_proposal_id, target_version);

        CREATE TABLE IF NOT EXISTS resolutions (
            resolution_id     TEXT PRIMARY KEY,
            run_id            TEXT NOT NULL,
            message_id        TEXT,
            from_hub          TEXT NOT NULL,
            about             TEXT NOT NULL,
            about_kind        TEXT NOT NULL,
            status            TEXT NOT NULL,
            reason            TEXT NOT NULL,
            evidence_ids_json TEXT NOT NULL DEFAULT '[]',
            created_at        TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_resolutions_run ON resolutions(run_id, about);
        """,
    ),
    (
        3,
        """
        ALTER TABLE turns ADD COLUMN progress_json TEXT NOT NULL DEFAULT '{}';
        ALTER TABLE turns ADD COLUMN pid INTEGER;

        ALTER TABLE dispatches ADD COLUMN progress_json TEXT NOT NULL DEFAULT '{}';
        """,
    ),
    (
        4,
        """
        ALTER TABLE turns ADD COLUMN session_id TEXT;
        """,
    ),
    (
        5,
        """
        CREATE TABLE IF NOT EXISTS execution_manifests (
            run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
            approval_id TEXT NOT NULL REFERENCES approvals(approval_id),
            signed_json TEXT NOT NULL,
            published_json TEXT
        );
        CREATE TABLE IF NOT EXISTS verification_intents (
            message_id TEXT PRIMARY KEY REFERENCES inbox(message_id),
            run_id TEXT NOT NULL REFERENCES runs(run_id),
            hub_id TEXT NOT NULL,
            request_json TEXT NOT NULL
        );
        ALTER TABLE challenges ADD COLUMN constraint_refs_json TEXT NOT NULL DEFAULT '[]';
        """,
    ),
    (6, "ALTER TABLE runs ADD COLUMN project_dir TEXT;"),
    (7, "ALTER TABLE turns ADD COLUMN provider_thinking_tokens INTEGER;"),
    (
        8,
        """
        CREATE TABLE execution_supplements (
            run_id TEXT NOT NULL REFERENCES runs(run_id),
            approval_id TEXT NOT NULL REFERENCES approvals(approval_id),
            task_id TEXT NOT NULL,
            signed_json TEXT NOT NULL,
            PRIMARY KEY (run_id, task_id)
        );
        """,
    ),
]


def _statements(script: str) -> list[str]:
    """Split a migration script on ``;`` at statement boundaries.

    The migration text above contains no semicolons inside string literals, so
    a plain split is exact; ``sqlite3.executescript`` cannot be used because it
    commits the caller's explicit transaction.
    """
    return [part.strip() for part in script.split(";") if part.strip()]


class StoreError(RuntimeError):
    pass


class Store:
    """Thread-safe accessor for one SQLite database file."""

    def __init__(self, path: str | pathlib.Path):
        self.path = pathlib.Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._conns: list[sqlite3.Connection] = []
        self._conns_lock = threading.Lock()
        self._change_cond = threading.Condition()
        self._change_seq = 0
        self._migrate()

    # ------------------------------------------------------------ wakeup bus

    def change_seq(self) -> int:
        with self._change_cond:
            return self._change_seq

    def notify_change(self) -> int:
        with self._change_cond:
            self._change_seq += 1
            seq = self._change_seq
            self._change_cond.notify_all()
            return seq

    def wait_for_change(self, after_seq: int, timeout: float) -> int:
        with self._change_cond:
            if self._change_seq <= after_seq:
                self._change_cond.wait(timeout=max(0.0, float(timeout)))
            return self._change_seq

    # ---------------------------------------------------------------- plumbing

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=15000")
        with self._conns_lock:
            self._conns.append(conn)
        return conn

    @property
    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect()
            self._local.conn = conn
            self._local.depth = 0
        return conn

    def close_thread(self) -> None:
        """Close only the calling thread's SQLite connection without clearing others."""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            return
        self._local.conn = None
        self._local.depth = 0
        with self._conns_lock:
            try:
                self._conns.remove(conn)
            except ValueError:
                pass
        try:
            conn.close()
        except sqlite3.Error:
            pass

    def close(self) -> None:
        """Close this thread's connection and every other one this store opened."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            self._local.conn = None
            self._local.depth = 0
        with self._conns_lock:
            pending = list(self._conns)
            self._conns.clear()
        for item in pending:
            try:
                item.close()
            except sqlite3.Error:
                pass

    @contextlib.contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """One short write transaction; nested use joins the outer one."""
        conn = self.conn
        depth = getattr(self._local, "depth", 0)
        if depth:
            self._local.depth = depth + 1
            try:
                yield conn
            finally:
                self._local.depth -= 1
            return
        conn.execute("BEGIN IMMEDIATE")
        self._local.depth = 1
        committed = False
        try:
            yield conn
            conn.execute("COMMIT")
            committed = True
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            self._local.depth = 0
        if committed:
            self.notify_change()

    @contextlib.contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        yield self.conn

    def _migrate(self) -> None:
        conn = self.conn
        conn.execute(
            "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        for version, sql in MIGRATIONS:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
                if row and version <= int(row["value"]):
                    conn.execute("COMMIT")
                    continue
                for statement in _statements(sql):
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(version),),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------- ids

    def next_seq(self, conn: sqlite3.Connection, name: str) -> int:
        conn.execute(
            "INSERT INTO counters(name, value) VALUES(?, 1) "
            "ON CONFLICT(name) DO UPDATE SET value = value + 1",
            (name,),
        )
        return int(conn.execute("SELECT value FROM counters WHERE name=?", (name,)).fetchone()[0])

    def alloc(self, conn: sqlite3.Connection, name: str, prefix: str, width: int) -> str:
        """Allocate e.g. ``msg_000042`` from the caller's transaction."""
        value = self.next_seq(conn, name)
        return f"{prefix}{value:0{width}d}"

    # ---------------------------------------------------------------- events

    def emit(
        self,
        conn: sqlite3.Connection,
        run_id: str | None,
        event_type: str,
        *,
        hub_id: str | None = None,
        message_id: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> int:
        cur = conn.execute(
            "INSERT INTO events(run_id, ts, type, hub_id, message_id, data_json) "
            "VALUES(?,?,?,?,?,?)",
            (run_id, now_iso(), event_type, hub_id, message_id, dumps(data or {})),
        )
        return int(cur.lastrowid)

    def emit_now(
        self,
        run_id: str | None,
        event_type: str,
        *,
        hub_id: str | None = None,
        message_id: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> int:
        with self.tx() as conn:
            return self.emit(
                conn, run_id, event_type, hub_id=hub_id, message_id=message_id, data=data
            )

    def events(
        self,
        run_id: str | None = None,
        *,
        after_id: int = 0,
        limit: int = 500,
        types: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM events WHERE event_id > ?"
        params: list[Any] = [after_id]
        if run_id is not None:
            sql += " AND run_id = ?"
            params.append(run_id)
        if types:
            sql += " AND type IN (" + ",".join("?" for _ in types) + ")"
            params.extend(types)
        sql += " ORDER BY event_id ASC LIMIT ?"
        params.append(limit)
        rows = self.conn.execute(sql, params).fetchall()
        return [self._event_dict(row) for row in rows]

    def max_event_id(self, run_id: str | None = None) -> int:
        if run_id is None:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(event_id), 0) AS v FROM events"
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(event_id), 0) AS v FROM events WHERE run_id=?", (run_id,)
            ).fetchone()
        return int(row["v"])

    def recent_events(self, run_id: str, limit: int = 200) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM (SELECT * FROM events WHERE run_id=? ORDER BY event_id DESC LIMIT ?)"
            " ORDER BY event_id ASC",
            (run_id, limit),
        ).fetchall()
        return [self._event_dict(row) for row in rows]

    def recent_timeline_events(self, run_id: str, limit: int = 200) -> list[dict[str, Any]]:
        """Preserve substantive lifecycle events even when 1 Hz progress heartbeats are frequent."""
        substantive = self.conn.execute(
            "SELECT * FROM (SELECT * FROM events WHERE run_id=?"
            " AND type NOT IN ('hub_turn_progress', 'dispatch_progress')"
            " ORDER BY event_id DESC LIMIT ?) ORDER BY event_id ASC",
            (run_id, limit),
        ).fetchall()
        progress_limit = min(20, max(1, limit // 10))
        progress = self.conn.execute(
            "SELECT * FROM (SELECT * FROM events WHERE run_id=?"
            " AND type IN ('hub_turn_progress', 'dispatch_progress')"
            " ORDER BY event_id DESC LIMIT ?) ORDER BY event_id ASC",
            (run_id, progress_limit),
        ).fetchall()
        merged = {int(row["event_id"]): self._event_dict(row) for row in (*substantive, *progress)}
        return [merged[eid] for eid in sorted(merged)]

    @staticmethod
    def _event_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "event_id": row["event_id"],
            "run_id": row["run_id"],
            "ts": row["ts"],
            "type": row["type"],
            "hub_id": row["hub_id"],
            "message_id": row["message_id"],
            "data": loads(row["data_json"], {}),
        }

    # ------------------------------------------------------------------ runs

    def create_run(
        self,
        conn: sqlite3.Connection,
        *,
        task_path: str | None,
        task_sha256: str | None,
        task_title: str,
        task_body: str,
        constraints: Sequence[str],
        preferences: Sequence[str],
        profile: str,
        roles: dict[str, Any],
        limits: dict[str, Any],
        config_snapshot: dict[str, Any],
        phase: str = "created",
        project_dir: str | None = None,
    ) -> str:
        run_id = self.alloc(conn, "run", "run_", 4)
        ts = now_iso()
        conn.execute(
            "INSERT INTO runs(run_id, task_path, task_sha256, task_title, task_body,"
            " constraints_json, preferences_json, profile, roles_json, phase,"
            " config_json, limits_json, created_at, updated_at, project_dir)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                run_id,
                task_path,
                task_sha256,
                task_title,
                task_body,
                dumps(list(constraints)),
                dumps(list(preferences)),
                profile,
                dumps(roles),
                phase,
                dumps(config_snapshot),
                dumps(limits),
                ts,
                ts,
                project_dir,
            ),
        )
        return run_id

    def run(self, run_id: str) -> dict[str, Any]:
        row = self.conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise StoreError(f"unknown run: {run_id}")
        return self._run_dict(row)

    def run_or_none(self, run_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return self._run_dict(row) if row else None

    def runs(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM runs ORDER BY created_at DESC, run_id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [self._run_dict(row) for row in rows]

    def active_runs(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM runs WHERE phase NOT IN ('completed','failed','cancelled')"
            " ORDER BY created_at ASC"
        ).fetchall()
        return [self._run_dict(row) for row in rows]

    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "run_id": row["run_id"],
            "task_path": row["task_path"],
            "project_dir": row["project_dir"],
            "task_sha256": row["task_sha256"],
            "task_title": row["task_title"],
            "task_body": row["task_body"],
            "constraints": loads(row["constraints_json"], []),
            "preferences": loads(row["preferences_json"], []),
            "profile": row["profile"],
            "roles": loads(row["roles_json"], {}),
            "phase": row["phase"],
            "pause_requested": bool(row["pause_requested"]),
            "paused": bool(row["paused"]),
            "paused_phase": row["paused_phase"],
            "cancel_requested": bool(row["cancel_requested"]),
            "config": loads(row["config_json"], {}),
            "limits": loads(row["limits_json"], {}),
            "approved_plan_id": row["approved_plan_id"],
            "approved_version": row["approved_version"],
            "approved_sha256": row["approved_sha256"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def update_run(self, conn: sqlite3.Connection, run_id: str, **fields: Any) -> None:
        if not fields:
            return
        columns: list[str] = []
        params: list[Any] = []
        for key, value in fields.items():
            columns.append(f"{key} = ?")
            params.append(value)
        columns.append("updated_at = ?")
        params.append(now_iso())
        params.append(run_id)
        conn.execute(f"UPDATE runs SET {', '.join(columns)} WHERE run_id=?", params)

    def set_phase(
        self,
        conn: sqlite3.Connection,
        run_id: str,
        phase: str,
        *,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> int:
        previous = self.conn.execute(
            "SELECT phase FROM runs WHERE run_id=?", (run_id,)
        ).fetchone()["phase"]
        self.update_run(conn, run_id, phase=phase)
        data = {"from": previous, "to": phase}
        if reason:
            data["reason"] = reason
        if extra:
            data.update(extra)
        return self.emit(conn, run_id, "phase_changed", data=data)

    # ------------------------------------------------------------------ hubs

    def create_hub(
        self,
        conn: sqlite3.Connection,
        run_id: str,
        hub_id: str,
        route: dict[str, Any],
        workdir: str,
        status: str = "pending",
    ) -> None:
        ts = now_iso()
        conn.execute(
            "INSERT INTO hubs(run_id, hub_id, status, route_json, workdir, created_at, updated_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (run_id, hub_id, status, dumps(route), workdir, ts, ts),
        )

    def hubs(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM hubs WHERE run_id=? ORDER BY hub_id ASC", (run_id,)
        ).fetchall()
        return [self._hub_dict(row) for row in rows]

    def hub(self, run_id: str, hub_id: str) -> dict[str, Any]:
        row = self.conn.execute(
            "SELECT * FROM hubs WHERE run_id=? AND hub_id=?", (run_id, hub_id)
        ).fetchone()
        if row is None:
            raise StoreError(f"unknown hub: {run_id}/{hub_id}")
        return self._hub_dict(row)

    def hub_or_none(self, run_id: str, hub_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM hubs WHERE run_id=? AND hub_id=?", (run_id, hub_id)
        ).fetchone()
        return self._hub_dict(row) if row else None

    @staticmethod
    def _hub_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "run_id": row["run_id"],
            "hub_id": row["hub_id"],
            "status": row["status"],
            "route": loads(row["route_json"], {}),
            "session_id": row["session_id"],
            "workdir": row["workdir"],
            "cursor_event_id": row["cursor_event_id"],
            "rounds_completed": row["rounds_completed"],
            "submitted_first_draft": bool(row["submitted_first_draft"]),
            "failure_kind": row["failure_kind"],
            "last_error": row["last_error"],
            "detail": loads(row["status_detail_json"], {}),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def update_hub(self, conn: sqlite3.Connection, run_id: str, hub_id: str, **fields: Any) -> None:
        mapped: list[str] = []
        params: list[Any] = []
        for key, value in fields.items():
            if key == "detail":
                mapped.append("status_detail_json = ?")
                params.append(dumps(value))
            elif key in {"submitted_first_draft"}:
                mapped.append(f"{key} = ?")
                params.append(1 if value else 0)
            else:
                mapped.append(f"{key} = ?")
                params.append(value)
        mapped.append("updated_at = ?")
        params.append(now_iso())
        params.extend([run_id, hub_id])
        conn.execute(
            f"UPDATE hubs SET {', '.join(mapped)} WHERE run_id=? AND hub_id=?", params
        )

    # ---------------------------------------------------------------- messages

    def add_message(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        kind: str,
        from_hub: str | None,
        to: Sequence[str],
        payload: dict[str, Any],
        thread_id: str | None = None,
        reply_to: str | None = None,
        dedupe_key: str | None = None,
        card: dict[str, Any] | None = None,
        full_chars: int = 0,
        queue_for: Sequence[str] | None = None,
    ) -> tuple[str, bool]:
        """Insert a business message plus one delivery row per recipient.

        Returns ``(message_id, created)``. A duplicate ``dedupe_key`` returns the
        existing message with ``created=False`` so a retried hub turn is
        idempotent.
        """
        if dedupe_key:
            existing = conn.execute(
                "SELECT message_id FROM inbox WHERE run_id=? AND dedupe_key=?",
                (run_id, dedupe_key),
            ).fetchone()
            if existing is not None:
                return existing["message_id"], False
        message_id = self.alloc(conn, "message", "msg_", 6)
        ts = now_iso()
        recipients = list(dict.fromkeys(list(to) + list(queue_for or [])))
        event_id = self.emit(
            conn, run_id, "message", hub_id=from_hub, message_id=message_id,
            data={
                "kind": kind,
                "from": from_hub,
                "to": list(to),
                "thread_id": thread_id,
                "reply_to": reply_to,
                "dedupe_key": dedupe_key,
                "summary": (card or {}).get("headline") or payload.get("claim") or "",
            },
        )
        conn.execute(
            "INSERT INTO inbox(message_id, run_id, kind, from_hub, to_json, thread_id,"
            " reply_to, dedupe_key, payload_json, created_at, event_id)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                message_id,
                run_id,
                kind,
                from_hub,
                dumps(list(to)),
                thread_id,
                reply_to,
                dedupe_key,
                dumps(payload),
                ts,
                event_id,
            ),
        )
        for recipient in recipients:
            conn.execute(
                "INSERT OR IGNORE INTO deliveries(message_id, hub_id, state, full_chars,"
                " card_json, queued_at) VALUES(?,?,?,?,?,?)",
                (message_id, recipient, "queued", full_chars, dumps(card or {}), ts),
            )
        return message_id, True

    def message(self, message_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM inbox WHERE message_id=?", (message_id,)
        ).fetchone()
        if row is None:
            return None
        return {
            "message_id": row["message_id"],
            "run_id": row["run_id"],
            "kind": row["kind"],
            "from_hub": row["from_hub"],
            "to": loads(row["to_json"], []),
            "thread_id": row["thread_id"],
            "reply_to": row["reply_to"],
            "dedupe_key": row["dedupe_key"],
            "payload": loads(row["payload_json"], {}),
            "created_at": row["created_at"],
            "event_id": row["event_id"],
        }

    def message_by_dedupe(self, run_id: str, dedupe_key: str) -> dict[str, Any] | None:
        if not dedupe_key:
            return None
        row = self.conn.execute(
            "SELECT * FROM inbox WHERE run_id=? AND dedupe_key=?",
            (run_id, dedupe_key),
        ).fetchone()
        if row is None:
            return None
        return {
            "message_id": row["message_id"],
            "run_id": row["run_id"],
            "kind": row["kind"],
            "from_hub": row["from_hub"],
            "to": loads(row["to_json"], []),
            "thread_id": row["thread_id"],
            "reply_to": row["reply_to"],
            "dedupe_key": row["dedupe_key"],
            "payload": loads(row["payload_json"], {}),
            "created_at": row["created_at"],
            "event_id": row["event_id"],
        }

    def messages(self, run_id: str, limit: int = 2000, *, kinds: Sequence[str] = ()) -> list[dict[str, Any]]:
        filter_sql = " AND kind IN (" + ",".join("?" for _ in kinds) + ")" if kinds else ""
        rows = self.conn.execute(
            "SELECT * FROM inbox WHERE run_id=?" + filter_sql + " ORDER BY created_at ASC, message_id ASC LIMIT ?",
            (run_id, *kinds, limit),
        ).fetchall()
        return [
            {
                "message_id": row["message_id"],
                "run_id": row["run_id"],
                "kind": row["kind"],
                "from_hub": row["from_hub"],
                "to": loads(row["to_json"], []),
                "thread_id": row["thread_id"],
                "reply_to": row["reply_to"],
                "dedupe_key": row["dedupe_key"],
                "payload": loads(row["payload_json"], {}),
                "created_at": row["created_at"],
                "event_id": row["event_id"],
            }
            for row in rows
        ]

    # -------------------------------------------------------------- deliveries

    def queued_deliveries(self, run_id: str, hub_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT d.*, i.kind AS kind, i.from_hub AS from_hub, i.to_json AS to_json,"
            " i.thread_id AS thread_id, i.reply_to AS reply_to, i.payload_json AS payload_json,"
            " i.created_at AS created_at, i.message_id AS message_id"
            " FROM deliveries d JOIN inbox i ON i.message_id = d.message_id"
            " WHERE d.hub_id=? AND i.run_id=? AND d.state='queued'"
            " ORDER BY i.created_at ASC, d.message_id ASC",
            (hub_id, run_id),
        ).fetchall()
        out = []
        for row in rows:
            out.append(
                {
                    "message_id": row["message_id"],
                    "kind": row["kind"],
                    "from_hub": row["from_hub"],
                    "to": loads(row["to_json"], []),
                    "thread_id": row["thread_id"],
                    "reply_to": row["reply_to"],
                    "payload": loads(row["payload_json"], {}),
                    "card": loads(row["card_json"], {}),
                    "created_at": row["created_at"],
                    "full_chars": row["full_chars"],
                    "state": row["state"],
                }
            )
        return out

    def delivery_counts(self, run_id: str) -> dict[str, dict[str, int]]:
        rows = self.conn.execute(
            "SELECT d.hub_id AS hub_id, d.state AS state, COUNT(*) AS n"
            " FROM deliveries d JOIN inbox i ON i.message_id = d.message_id"
            " WHERE i.run_id=? GROUP BY d.hub_id, d.state",
            (run_id,),
        ).fetchall()
        out: dict[str, dict[str, int]] = {}
        for row in rows:
            out.setdefault(row["hub_id"], {})[row["state"]] = int(row["n"])
        return out

    def mark_delivered(
        self,
        conn: sqlite3.Connection,
        *,
        message_ids: Iterable[str],
        hub_id: str,
        turn_id: str,
        delivered_chars: dict[str, int] | None = None,
    ) -> None:
        ts = now_iso()
        for message_id in message_ids:
            chars = (delivered_chars or {}).get(message_id)
            if chars is None:
                conn.execute(
                    "UPDATE deliveries SET state='delivered', turn_id=?, delivered_at=?"
                    " WHERE message_id=? AND hub_id=? AND state='queued'",
                    (turn_id, ts, message_id, hub_id),
                )
            else:
                conn.execute(
                    "UPDATE deliveries SET state='delivered', turn_id=?, delivered_at=?,"
                    " delivered_chars=? WHERE message_id=? AND hub_id=? AND state='queued'",
                    (turn_id, ts, chars, message_id, hub_id),
                )

    def mark_processed(
        self, conn: sqlite3.Connection, *, turn_id: str, state: str = "processed"
    ) -> None:
        conn.execute(
            "UPDATE deliveries SET state=?, processed_at=? WHERE turn_id=? AND state='delivered'",
            (state, now_iso(), turn_id),
        )

    def mark_skipped(
        self,
        conn: sqlite3.Connection,
        *,
        message_id: str,
        hub_id: str,
        reason: str,
        card: dict[str, Any] | None = None,
        delivered_chars: int = 0,
    ) -> None:
        conn.execute(
            "UPDATE deliveries SET state='skipped', skip_reason=?, delivered_chars=?,"
            " card_json=COALESCE(?, card_json), processed_at=? WHERE message_id=? AND hub_id=?",
            (reason, delivered_chars, dumps(card) if card is not None else None,
             now_iso(), message_id, hub_id),
        )

    def open_deliveries(self, conn: sqlite3.Connection, run_id: str, hub_ids: Sequence[str]) -> int:
        """Release exploration output: queue every message that has no recipients yet.

        During exploration a hub may only see the shared task and its own run log,
        so its messages are stored without delivery rows. This is the single
        place that turns them into exchange traffic.
        """
        rows = conn.execute(
            "SELECT message_id, from_hub, payload_json FROM inbox i WHERE i.run_id=?"
            " AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = i.message_id)",
            (run_id,),
        ).fetchall()
        queued = 0
        ts = now_iso()
        for row in rows:
            full_chars = len(row["payload_json"] or "")
            for hub_id in hub_ids:
                if hub_id == row["from_hub"]:
                    continue
                conn.execute(
                    "INSERT OR IGNORE INTO deliveries(message_id, hub_id, state, full_chars,"
                    " card_json, queued_at) VALUES(?,?,?,?,?,?)",
                    (row["message_id"], hub_id, "queued", full_chars, "{}", ts),
                )
                queued += 1
        return queued

    def requeue_deliveries_for_turn(self, conn: sqlite3.Connection, turn_id: str) -> int:
        """Return unprocessed deliveries of an interrupted turn to the queue."""
        cur = conn.execute(
            "UPDATE deliveries SET state='queued', turn_id=NULL, delivered_at=NULL"
            " WHERE turn_id=? AND state='delivered'",
            (turn_id,),
        )
        return int(cur.rowcount or 0)

    def delivered_messages(
        self, run_id: str, hub_id: str, *, limit: int = 1000
    ) -> list[dict[str, Any]]:
        """Messages this hub has already seen (delivered, processed or skipped)."""
        rows = self.conn.execute(
            "SELECT i.message_id, i.kind, i.from_hub, i.to_json, i.thread_id, i.reply_to,"
            " i.payload_json, i.created_at, d.state AS delivery_state, d.card_json, d.full_chars,"
            " d.delivered_chars, d.skip_reason"
            " FROM deliveries d JOIN inbox i ON i.message_id = d.message_id"
            " WHERE d.hub_id=? AND i.run_id=? AND d.state IN ('delivered','processed','skipped')"
            " ORDER BY i.created_at ASC, i.message_id ASC LIMIT ?",
            (hub_id, run_id, limit),
        ).fetchall()
        return [
            {
                "message_id": row["message_id"],
                "kind": row["kind"],
                "from_hub": row["from_hub"],
                "to": loads(row["to_json"], []),
                "thread_id": row["thread_id"],
                "reply_to": row["reply_to"],
                "payload": loads(row["payload_json"], {}),
                "card": loads(row["card_json"], {}),
                "created_at": row["created_at"],
                "delivery_state": row["delivery_state"],
                "skip_reason": row["skip_reason"],
                "full_chars": row["full_chars"],
                "delivered_chars": row["delivered_chars"],
            }
            for row in rows
        ]

    # ------------------------------------------------------------------ turns

    def create_turn(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        hub_id: str,
        purpose: str,
        route: dict[str, Any],
        input_message_ids: Sequence[str],
        input_chars: int,
        prompt_sha256: str,
        attempt: int = 1,
    ) -> str:
        turn_id = self.alloc(conn, "turn", "turn_", 4)
        conn.execute(
            "INSERT INTO turns(turn_id, run_id, hub_id, attempt, purpose, state,"
            " input_message_ids_json, input_chars, prompt_sha256, route_json, started_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                turn_id,
                run_id,
                hub_id,
                attempt,
                purpose,
                "running",
                dumps(list(input_message_ids)),
                input_chars,
                prompt_sha256,
                dumps(route),
                now_iso(),
            ),
        )
        return turn_id

    def finish_turn(
        self,
        conn: sqlite3.Connection,
        turn_id: str,
        *,
        state: str,
        usage: dict[str, Any] | None = None,
        raw_output: str | None = None,
        parse_error: str | None = None,
        error: str | None = None,
    ) -> None:
        usage = usage or {}
        conn.execute(
            "UPDATE turns SET state=?, finished_at=?, provider_input_tokens=?,"
            " provider_output_tokens=?, provider_cache_read_tokens=?,"
            " provider_cache_write_tokens=?, provider_thinking_tokens=?, usage_source=?,"
            " raw_output=COALESCE(?, raw_output),"
            " parse_error=?, error=? WHERE turn_id=?",
            (
                state,
                now_iso(),
                usage.get("input_tokens"),
                usage.get("output_tokens"),
                usage.get("cache_read_tokens"),
                usage.get("cache_write_tokens"),
                usage.get("thinking_tokens"),
                usage.get("source", "unknown"),
                raw_output,
                parse_error,
                error,
                turn_id,
            ),
        )

    def turn(self, turn_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM turns WHERE turn_id=?", (turn_id,)
        ).fetchone()
        if row is None:
            return None
        return {
            "turn_id": row["turn_id"],
            "run_id": row["run_id"],
            "hub_id": row["hub_id"],
            "attempt": row["attempt"],
            "purpose": row["purpose"],
            "state": row["state"],
            "input_message_ids": loads(row["input_message_ids_json"], []),
            "input_chars": row["input_chars"],
            "route": loads(row["route_json"], {}),
            "input_tokens": row["provider_input_tokens"],
            "output_tokens": row["provider_output_tokens"],
            "cache_read_tokens": row["provider_cache_read_tokens"],
            "cache_write_tokens": row["provider_cache_write_tokens"],
            "thinking_tokens": row["provider_thinking_tokens"],
            "usage_source": row["usage_source"],
            "session_id": row["session_id"],
            "progress": loads(row["progress_json"], {}),
            "pid": row["pid"],
            "parse_error": row["parse_error"],
            "error": row["error"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }

    @staticmethod
    def _turn_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "turn_id": row["turn_id"],
            "run_id": row["run_id"],
            "hub_id": row["hub_id"],
            "attempt": row["attempt"],
            "purpose": row["purpose"],
            "state": row["state"],
            "input_message_ids": loads(row["input_message_ids_json"], []),
            "input_chars": row["input_chars"],
            "route": loads(row["route_json"], {}),
            "input_tokens": row["provider_input_tokens"],
            "output_tokens": row["provider_output_tokens"],
            "cache_read_tokens": row["provider_cache_read_tokens"],
            "cache_write_tokens": row["provider_cache_write_tokens"],
            "thinking_tokens": row["provider_thinking_tokens"],
            "usage_source": row["usage_source"],
            "session_id": row["session_id"],
            "progress": loads(row["progress_json"], {}),
            "pid": row["pid"],
            "parse_error": row["parse_error"],
            "error": row["error"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }

    def turns(self, run_id: str, limit: int = 200) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM turns WHERE run_id=? ORDER BY turn_seq ASC LIMIT ?",
            (run_id, limit),
        ).fetchall()
        return [self._turn_row(row) for row in rows]

    def running_turns(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM turns WHERE run_id=? AND state='running' ORDER BY turn_seq ASC",
            (run_id,),
        ).fetchall()
        return [self._turn_row(row) for row in rows]

    def latest_turns_by_hub(self, run_id: str) -> dict[str, dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT t.* FROM turns t"
            " INNER JOIN ("
            "   SELECT hub_id, MAX(turn_seq) AS max_seq FROM turns WHERE run_id=? GROUP BY hub_id"
            " ) latest ON t.turn_seq = latest.max_seq",
            (run_id,),
        ).fetchall()
        return {row["hub_id"]: self._turn_row(row) for row in rows}

    # -------------------------------------------------------------- proposals

    def upsert_proposal(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        proposal_id: str,
        version: int,
        hub_id: str,
        title: str,
        approach: str,
        assumptions: Sequence[str],
        verification: str | None,
        evidence_ids: Sequence[str],
        cites: Sequence[str],
        sha256: str,
        status: str = "active",
    ) -> None:
        conn.execute(
            "INSERT INTO proposals(run_id, proposal_id, version, hub_id, title, approach,"
            " assumptions_json, verification, evidence_ids_json, cites_json, status,"
            " sha256, created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(run_id, proposal_id, version) DO UPDATE SET"
            " title=excluded.title, approach=excluded.approach,"
            " assumptions_json=excluded.assumptions_json, verification=excluded.verification,"
            " evidence_ids_json=excluded.evidence_ids_json, cites_json=excluded.cites_json,"
            " status=excluded.status, sha256=excluded.sha256",
            (
                run_id,
                proposal_id,
                version,
                hub_id,
                title,
                approach,
                dumps(list(assumptions)),
                verification,
                dumps(list(evidence_ids)),
                dumps(list(cites)),
                status,
                sha256,
                now_iso(),
            ),
        )

    def set_proposal_status(
        self,
        conn: sqlite3.Connection,
        run_id: str,
        proposal_id: str,
        status: str,
        *,
        max_version: int | None = None,
    ) -> None:
        if max_version is None:
            conn.execute(
                "UPDATE proposals SET status=? WHERE run_id=? AND proposal_id=?",
                (status, run_id, proposal_id),
            )
        else:
            conn.execute(
                "UPDATE proposals SET status=? WHERE run_id=? AND proposal_id=? AND version<=?",
                (status, run_id, proposal_id, max_version),
            )

    def proposals(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM proposals WHERE run_id=? ORDER BY created_at ASC, proposal_id ASC,"
            " version ASC",
            (run_id,),
        ).fetchall()
        return [
            {
                "run_id": row["run_id"],
                "proposal_id": row["proposal_id"],
                "version": row["version"],
                "hub_id": row["hub_id"],
                "title": row["title"],
                "approach": row["approach"],
                "assumptions": loads(row["assumptions_json"], []),
                "verification": row["verification"],
                "evidence_ids": loads(row["evidence_ids_json"], []),
                "cites": loads(row["cites_json"], []),
                "status": row["status"],
                "sha256": row["sha256"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def latest_proposal_versions(self, run_id: str) -> dict[str, dict[str, Any]]:
        latest: dict[str, dict[str, Any]] = {}
        for item in self.proposals(run_id):
            current = latest.get(item["proposal_id"])
            if current is None or item["version"] >= current["version"]:
                latest[item["proposal_id"]] = item
        return latest


    def update_turn_progress(
        self, conn: sqlite3.Connection, turn_id: str, progress: dict[str, Any]
    ) -> None:
        conn.execute(
            "UPDATE turns SET progress_json=? WHERE turn_id=?", (dumps(progress), turn_id)
        )

    def set_turn_session(
        self, conn: sqlite3.Connection, turn_id: str, session_id: str | None
    ) -> None:
        conn.execute("UPDATE turns SET session_id=? WHERE turn_id=?", (session_id, turn_id))

    def set_turn_pid(self, conn: sqlite3.Connection, turn_id: str, pid: int | None) -> None:
        conn.execute("UPDATE turns SET pid=? WHERE turn_id=?", (pid, turn_id))

    def update_dispatch_progress(
        self, conn: sqlite3.Connection, request_key: str, progress: dict[str, Any]
    ) -> None:
        conn.execute(
            "UPDATE dispatches SET progress_json=? WHERE request_key=?",
            (dumps(progress), request_key),
        )

    # --------------------------------------------------------------- evidence

    def add_evidence(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        evidence_id: str,
        hub_id: str | None,
        summary: str,
        conditions: str | None,
        status: str,
        source_kind: str,
        source_ref: str | None,
        path: str | None,
        sha256: str | None,
        detail: dict[str, Any] | None = None,
        fingerprint: str | None = None,
        target_proposal_id: str | None = None,
        target_version: int | None = None,
        numbers: Sequence[str] | None = None,
    ) -> None:
        conn.execute(
            "INSERT INTO evidence(evidence_id, run_id, hub_id, summary, conditions, status,"
            " source_kind, source_ref, path, sha256, detail_json, created_at,"
            " fingerprint, target_proposal_id, target_version, numbers_json)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(evidence_id) DO UPDATE SET summary=excluded.summary,"
            " conditions=excluded.conditions, status=excluded.status, source_ref=excluded.source_ref,"
            " path=excluded.path, sha256=excluded.sha256, detail_json=excluded.detail_json,"
            " fingerprint=COALESCE(excluded.fingerprint, evidence.fingerprint),"
            " target_proposal_id=excluded.target_proposal_id,"
            " target_version=excluded.target_version, numbers_json=excluded.numbers_json",
            (
                evidence_id,
                run_id,
                hub_id,
                summary,
                conditions,
                status,
                source_kind,
                source_ref,
                path,
                sha256,
                dumps(detail or {}),
                now_iso(),
                fingerprint,
                target_proposal_id,
                target_version,
                dumps(list(numbers or [])),
            ),
        )

    def set_evidence_status(
        self, conn: sqlite3.Connection, evidence_id: str, status: str, *, detail: dict | None = None
    ) -> None:
        conn.execute(
            "UPDATE evidence SET status=?, detail_json=COALESCE(?, detail_json)"
            " WHERE evidence_id=?",
            (status, dumps(detail) if detail is not None else None, evidence_id),
        )

    def find_evidence_by_fingerprint(
        self, run_id: str, fingerprint: str
    ) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM evidence WHERE run_id=? AND fingerprint=? LIMIT 1",
            (run_id, fingerprint),
        ).fetchone()
        return self._evidence_dict(row) if row else None

    @staticmethod
    def _evidence_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "evidence_id": row["evidence_id"],
            "run_id": row["run_id"],
            "hub_id": row["hub_id"],
            "summary": row["summary"],
            "conditions": row["conditions"],
            "status": row["status"],
            "source_kind": row["source_kind"],
            "source_ref": row["source_ref"],
            "path": row["path"],
            "sha256": row["sha256"],
            "detail": loads(row["detail_json"], {}),
            "created_at": row["created_at"],
            "fingerprint": row["fingerprint"],
            "target_proposal_id": row["target_proposal_id"],
            "target_version": row["target_version"],
            "numbers": loads(row["numbers_json"], []),
        }

    def evidence(self, run_id: str, evidence_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM evidence WHERE run_id=? AND evidence_id=?", (run_id, evidence_id)
        ).fetchone()
        return self._evidence_dict(row) if row else None

    def evidence_list(self, run_id: str, limit: int = -1) -> list[dict[str, Any]]:
        if limit is None or limit < 0:
            rows = self.conn.execute(
                "SELECT * FROM evidence WHERE run_id=? ORDER BY created_at ASC, evidence_id ASC",
                (run_id,),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM evidence WHERE run_id=? ORDER BY created_at ASC, evidence_id ASC LIMIT ?",
                (run_id, limit),
            ).fetchall()
        return [self._evidence_dict(row) for row in rows]

    # -------------------------------------------------- challenges/resolutions

    def add_challenge(
        self,
        conn: sqlite3.Connection,
        *,
        challenge_id: str,
        run_id: str,
        message_id: str | None,
        from_hub: str,
        target_proposal_id: str,
        target_version: int,
        claim: str,
        conditions: str,
        changes_judgement: bool,
        evidence_ids: Sequence[str],
        requested_check: str | None,
        constraint_refs: Sequence[int] = (),
    ) -> None:
        ts = now_iso()
        conn.execute(
            "INSERT INTO challenges(challenge_id, run_id, message_id, from_hub,"
            " target_proposal_id, target_version, claim, conditions, changes_judgement,"
            " evidence_ids_json, requested_check, state, created_at, updated_at, constraint_refs_json)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                challenge_id,
                run_id,
                message_id,
                from_hub,
                target_proposal_id,
                int(target_version),
                claim,
                conditions,
                1 if changes_judgement else 0,
                dumps(list(evidence_ids)),
                requested_check,
                "open",
                ts,
                ts,
                dumps(list(constraint_refs)),
            ),
        )

    def challenges(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM challenges WHERE run_id=? ORDER BY created_at ASC, challenge_id ASC",
            (run_id,),
        ).fetchall()
        return [self._challenge_dict(row) for row in rows]

    def challenge(self, run_id: str, challenge_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM challenges WHERE run_id=? AND challenge_id=?",
            (run_id, challenge_id),
        ).fetchone()
        return self._challenge_dict(row) if row else None

    @staticmethod
    def _challenge_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "challenge_id": row["challenge_id"],
            "run_id": row["run_id"],
            "message_id": row["message_id"],
            "from_hub": row["from_hub"],
            "target_proposal_id": row["target_proposal_id"],
            "target_version": row["target_version"],
            "claim": row["claim"],
            "conditions": row["conditions"],
            "changes_judgement": bool(row["changes_judgement"]),
            "evidence_ids": loads(row["evidence_ids_json"], []),
            "requested_check": row["requested_check"],
            "constraint_refs": loads(row["constraint_refs_json"], []),
            "state": row["state"],
            "carried_to_version": row["carried_to_version"],
            "resolution_message_id": row["resolution_message_id"],
            "resolution_evidence": loads(row["resolution_evidence_json"], []),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def update_challenge(self, conn: sqlite3.Connection, challenge_id: str, **fields: Any) -> None:
        columns: list[str] = []
        params: list[Any] = []
        for key, value in fields.items():
            if key in {"evidence_ids", "resolution_evidence"}:
                columns.append(f"{key}_json = ?")
                params.append(dumps(list(value)))
            elif key == "changes_judgement":
                columns.append("changes_judgement = ?")
                params.append(1 if value else 0)
            else:
                columns.append(f"{key} = ?")
                params.append(value)
        columns.append("updated_at = ?")
        params.append(now_iso())
        params.append(challenge_id)
        conn.execute(f"UPDATE challenges SET {', '.join(columns)} WHERE challenge_id=?", params)

    def add_resolution(
        self,
        conn: sqlite3.Connection,
        *,
        resolution_id: str,
        run_id: str,
        message_id: str | None,
        from_hub: str,
        about: str,
        about_kind: str,
        status: str,
        reason: str,
        evidence_ids: Sequence[str],
    ) -> None:
        conn.execute(
            "INSERT INTO resolutions(resolution_id, run_id, message_id, from_hub, about,"
            " about_kind, status, reason, evidence_ids_json, created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                resolution_id,
                run_id,
                message_id,
                from_hub,
                about,
                about_kind,
                status,
                reason,
                dumps(list(evidence_ids)),
                now_iso(),
            ),
        )

    def resolutions(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM resolutions WHERE run_id=? ORDER BY created_at ASC, resolution_id ASC",
            (run_id,),
        ).fetchall()
        return [
            {
                "resolution_id": row["resolution_id"],
                "run_id": row["run_id"],
                "message_id": row["message_id"],
                "from_hub": row["from_hub"],
                "about": row["about"],
                "about_kind": row["about_kind"],
                "status": row["status"],
                "reason": row["reason"],
                "evidence_ids": loads(row["evidence_ids_json"], []),
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    # -------------------------------------------------------------- dispatch

    def create_dispatch(
        self,
        conn: sqlite3.Connection,
        *,
        request_key: str,
        run_id: str,
        hub_id: str,
        purpose: str,
        state: str,
        project_dir: str,
        jobs_path: str,
        jobs_sha256: str,
        request: dict[str, Any],
    ) -> None:
        ts = now_iso()
        conn.execute(
            "INSERT INTO dispatches(request_key, run_id, hub_id, purpose, state, project_dir,"
            " jobs_path, jobs_sha256, request_json, created_at, updated_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                request_key,
                run_id,
                hub_id,
                purpose,
                state,
                project_dir,
                jobs_path,
                jobs_sha256,
                dumps(request),
                ts,
                ts,
            ),
        )

    def update_dispatch(self, conn: sqlite3.Connection, request_key: str, **fields: Any) -> None:
        columns: list[str] = []
        params: list[Any] = []
        for key, value in fields.items():
            if key in {"result_json", "request_json", "progress_json"}:
                columns.append(f"{key} = ?")
                params.append(dumps(value))
            else:
                columns.append(f"{key} = ?")
                params.append(value)
        columns.append("updated_at = ?")
        params.append(now_iso())
        params.append(request_key)
        conn.execute(f"UPDATE dispatches SET {', '.join(columns)} WHERE request_key=?", params)

    def dispatch(self, request_key: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM dispatches WHERE request_key=?", (request_key,)
        ).fetchone()
        return self._dispatch_dict(row) if row else None

    def dispatches(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM dispatches WHERE run_id=? ORDER BY created_at ASC, request_key ASC",
            (run_id,),
        ).fetchall()
        return [self._dispatch_dict(row) for row in rows]

    @staticmethod
    def _dispatch_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "request_key": row["request_key"],
            "run_id": row["run_id"],
            "hub_id": row["hub_id"],
            "purpose": row["purpose"],
            "state": row["state"],
            "project_dir": row["project_dir"],
            "jobs_path": row["jobs_path"],
            "jobs_sha256": row["jobs_sha256"],
            "dispatch_id": row["dispatch_id"],
            "pid": row["pid"],
            "request": loads(row["request_json"], {}),
            "result": loads(row["result_json"], None),
            "error": row["error"],
            "evidence_id": row["evidence_id"],
            "progress": loads(row["progress_json"], {}),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    # ------------------------------------------------------------------ plans

    def add_plan(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        plan_id: str,
        version: int,
        author_hub: str,
        sha256: str,
        body: dict[str, Any],
    ) -> None:
        conn.execute(
            "INSERT INTO plans(run_id, plan_id, version, author_hub, sha256, body_json,"
            " status, created_at) VALUES(?,?,?,?,?,?,?,?)"
            " ON CONFLICT(run_id, plan_id, version) DO UPDATE SET"
            " author_hub=excluded.author_hub, sha256=excluded.sha256,"
            " body_json=excluded.body_json, status=excluded.status",
            (run_id, plan_id, version, author_hub, sha256, dumps(body), "candidate", now_iso()),
        )

    def plans(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM plans WHERE run_id=? ORDER BY created_at ASC, plan_id ASC, version ASC",
            (run_id,),
        ).fetchall()
        return [
            {
                "run_id": row["run_id"],
                "plan_id": row["plan_id"],
                "version": row["version"],
                "author_hub": row["author_hub"],
                "sha256": row["sha256"],
                "body": loads(row["body_json"], {}),
                "status": row["status"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def latest_plan(self, run_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM plans WHERE run_id=? ORDER BY created_at DESC, version DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        return {
            "run_id": row["run_id"],
            "plan_id": row["plan_id"],
            "version": row["version"],
            "author_hub": row["author_hub"],
            "sha256": row["sha256"],
            "body": loads(row["body_json"], {}),
            "status": row["status"],
            "created_at": row["created_at"],
        }

    def plan_version(self, run_id: str, plan_id: str, version: int) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM plans WHERE run_id=? AND plan_id=? AND version=?",
            (run_id, plan_id, version),
        ).fetchone()
        if row is None:
            return None
        return {
            "run_id": row["run_id"],
            "plan_id": row["plan_id"],
            "version": row["version"],
            "author_hub": row["author_hub"],
            "sha256": row["sha256"],
            "body": loads(row["body_json"], {}),
            "status": row["status"],
            "created_at": row["created_at"],
        }

    def set_plan_status(
        self, conn: sqlite3.Connection, run_id: str, plan_id: str, version: int, status: str
    ) -> None:
        conn.execute(
            "UPDATE plans SET status=? WHERE run_id=? AND plan_id=? AND version=?",
            (status, run_id, plan_id, version),
        )

    # -------------------------------------------------------------- approvals

    def add_approval(
        self,
        conn: sqlite3.Connection,
        *,
        run_id: str,
        plan_id: str,
        version: int,
        plan_sha256: str,
        approver: str,
        status: str,
        note: str | None = None,
    ) -> str:
        approval_id = self.alloc(conn, "approval", "apr_", 4)
        conn.execute(
            "INSERT INTO approvals(approval_id, run_id, plan_id, version, plan_sha256,"
            " approver, status, note, created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (approval_id, run_id, plan_id, version, plan_sha256, approver, status, note,
             now_iso()),
        )
        return approval_id

    def approvals(self, run_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM approvals WHERE run_id=? ORDER BY created_at ASC", (run_id,)
        ).fetchall()
        return [
            {
                "approval_id": row["approval_id"],
                "run_id": row["run_id"],
                "plan_id": row["plan_id"],
                "version": row["version"],
                "plan_sha256": row["plan_sha256"],
                "approver": row["approver"],
                "status": row["status"],
                "note": row["note"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def granted_approval(self, run_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM approvals WHERE run_id=? AND status='granted'"
            " ORDER BY created_at DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        return {
            "approval_id": row["approval_id"],
            "plan_id": row["plan_id"],
            "version": row["version"],
            "plan_sha256": row["plan_sha256"],
            "approver": row["approver"],
            "created_at": row["created_at"],
        }

    def pin_execution(self, conn: sqlite3.Connection, run_id: str, approval_id: str, manifest: dict) -> None:
        conn.execute("INSERT INTO execution_manifests(run_id, approval_id, signed_json) VALUES(?,?,?) "
                     "ON CONFLICT(run_id) DO NOTHING", (run_id, approval_id, dumps(manifest)))

    def execution_manifest(self, run_id: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM execution_manifests WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            return None
        result = {"approval_id": row["approval_id"], "signed": loads(row["signed_json"], {}),
                  "published": loads(row["published_json"], None)}
        supplements = [
            {"approval_id": item["approval_id"], "task_id": item["task_id"],
             "signed": loads(item["signed_json"], {})}
            for item in self.conn.execute(
                "SELECT * FROM execution_supplements WHERE run_id=? ORDER BY rowid", (run_id,)
            )
        ]
        if supplements:
            result["supplements"] = supplements
        return result

    def pin_supplement(self, conn: sqlite3.Connection, run_id: str, approval_id: str,
                       task_id: str, signed: dict) -> None:
        conn.execute("INSERT INTO execution_supplements VALUES (?, ?, ?, ?)",
                     (run_id, approval_id, task_id, dumps(signed)))

    def publish_execution(self, conn: sqlite3.Connection, run_id: str, manifest: dict) -> None:
        conn.execute("UPDATE execution_manifests SET published_json=? WHERE run_id=?", (dumps(manifest), run_id))

    def queue_verification(self, conn: sqlite3.Connection, run_id: str, hub_id: str, request: dict) -> None:
        conn.execute("INSERT INTO verification_intents VALUES(?,?,?,?)",
                     (request["message_id"], run_id, hub_id, dumps(request)))

    def pending_verifications(self, run_id: str) -> list[tuple[str, dict]]:
        return [(row["hub_id"], loads(row["request_json"], {})) for row in self.conn.execute(
            "SELECT hub_id, request_json FROM verification_intents WHERE run_id=? ORDER BY message_id", (run_id,))]

    def finish_verification(self, conn: sqlite3.Connection, message_id: str) -> None:
        conn.execute("DELETE FROM verification_intents WHERE message_id=?", (message_id,))

    # ------------------------------------------------------------ idempotency

    def idempotent_lookup(
        self,
        scope: str,
        key: str,
        request_sha256: str,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> tuple[dict[str, Any] | None, bool]:
        """Return (stored response, conflict)."""
        active = conn or self.conn
        row = active.execute(
            "SELECT request_sha256, response_json FROM idempotency WHERE scope=? AND key=?",
            (scope, key),
        ).fetchone()
        if row is None:
            return None, False
        if row["request_sha256"] != request_sha256:
            return None, True
        return loads(row["response_json"], {}), False

    def idempotent_store(
        self,
        conn: sqlite3.Connection,
        scope: str,
        key: str,
        request_sha256: str,
        response: dict[str, Any],
    ) -> None:
        conn.execute(
            "INSERT OR IGNORE INTO idempotency(scope, key, request_sha256, response_json, created_at)"
            " VALUES(?,?,?,?,?)",
            (scope, key, request_sha256, dumps(response), now_iso()),
        )

    # ------------------------------------------------------------ read models

    def usage_summary(self, run_id: str) -> dict[str, Any]:
        # In-flight turns have no provider usage yet; counting them as "unknown"
        # would make the board look worse than the run really is.
        rows = self.conn.execute(
            "SELECT hub_id, COUNT(*) AS turns,"
            " SUM(COALESCE(provider_input_tokens,0)) AS input_tokens,"
            " SUM(COALESCE(provider_output_tokens,0)) AS output_tokens,"
            " SUM(COALESCE(provider_cache_read_tokens,0)) AS cache_read_tokens,"
            " SUM(COALESCE(provider_cache_write_tokens,0)) AS cache_write_tokens,"
            " SUM(COALESCE(provider_thinking_tokens,0)) AS thinking_tokens,"
            " SUM(CASE WHEN usage_source='unknown' THEN 1 ELSE 0 END) AS unknown_turns,"
            " SUM(CASE WHEN usage_source='provider' THEN 1 ELSE 0 END) AS provider_turns,"
            " SUM(CASE WHEN usage_source='mock_estimate' THEN 1 ELSE 0 END) AS mock_turns"
            " FROM turns WHERE run_id=? AND state <> 'running' GROUP BY hub_id",
            (run_id,),
        ).fetchall()
        in_flight = self.conn.execute(
            "SELECT COUNT(*) AS n FROM turns WHERE run_id=? AND state='running'", (run_id,)
        ).fetchone()
        per_hub = {
            row["hub_id"]: {
                "turns": int(row["turns"]),
                "input_tokens": int(row["input_tokens"] or 0),
                "output_tokens": int(row["output_tokens"] or 0),
                "cache_read_tokens": int(row["cache_read_tokens"] or 0),
                "cache_write_tokens": int(row["cache_write_tokens"] or 0),
                "thinking_tokens": int(row["thinking_tokens"] or 0),
                "unknown_usage_turns": int(row["unknown_turns"] or 0),
                "provider_turns": int(row["provider_turns"] or 0),
                "mock_turns": int(row["mock_turns"] or 0),
            }
            for row in rows
        }
        totals = {
            key: sum(hub[key] for hub in per_hub.values())
            for key in (
                "turns",
                "input_tokens",
                "output_tokens",
                "cache_read_tokens",
                "cache_write_tokens",
                "thinking_tokens",
                "unknown_usage_turns",
                "provider_turns",
                "mock_turns",
            )
        }
        delivery = self.conn.execute(
            "SELECT SUM(d.full_chars) AS full_chars, SUM(d.delivered_chars) AS delivered_chars,"
            " COUNT(*) AS rows_n FROM deliveries d JOIN inbox i ON i.message_id=d.message_id"
            " WHERE i.run_id=?",
            (run_id,),
        ).fetchone()
        return {
            "per_hub": per_hub,
            "totals": totals,
            "turns_in_flight": int(in_flight["n"] or 0),
            "delivery": {
                "full_chars": int(delivery["full_chars"] or 0),
                "delivered_chars": int(delivery["delivered_chars"] or 0),
                "rows": int(delivery["rows_n"] or 0),
            },
        }
