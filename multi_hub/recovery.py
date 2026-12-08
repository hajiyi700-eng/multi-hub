"""Crash recovery and live-turn reattachment extracted from Scheduler."""

from __future__ import annotations

import json
import pathlib
from typing import Any

from . import protocol
from .adapters import TurnResult, parse_headless_events
from .adms_bridge import BridgeError, D_COLLECTED, D_INTERRUPTED, D_LAUNCHED, D_LAUNCHING
from .proc import process_created_at
from .run_policy import adaptive
from .store import loads


def _is_terminal_event(adapter: str, event: dict[str, Any]) -> bool:
    if adapter == "claude":
        return event.get("type") == "result"
    if adapter == "codex":
        return event.get("type") == "turn.completed"
    if adapter == "dsh":
        return event.get("type") == "final"
    if adapter == "antigravity":
        if str(event.get("event") or "").lower() == "result":
            return True
        if str(event.get("type") or "").lower() in {"final", "result"}:
            return True
        if "status" in event and ("response" in event or "conversation_id" in event):
            return True
    return False


def _latest_attempt_log(adapter: str, raw: str) -> str:
    """Slice an NDJSON event log down to its latest attempt segment.

    Prevents an earlier failed attempt (e.g. a broken-session error prior to
    automatic session recovery) from tainting a subsequent successful attempt's
    terminal receipt during crash recovery.
    """
    segments: list[list[str]] = [[]]
    saw_terminal = False
    saw_session_header = False

    for raw_line in raw.splitlines():
        text = raw_line.strip()
        if not text:
            continue
        try:
            event = json.loads(text)
        except ValueError:
            if saw_terminal and segments[-1]:
                segments.append([])
                saw_terminal = False
                saw_session_header = False
            segments[-1].append(raw_line)
            continue
        if not isinstance(event, dict):
            segments[-1].append(raw_line)
            continue

        if "_multi_hub_attempt" in event:
            if segments[-1]:
                segments.append([])
            saw_terminal = False
            saw_session_header = False
            continue

        starts_new = False
        if saw_terminal:
            starts_new = True
        elif adapter == "antigravity":
            if str(event.get("event") or "").lower() == "init" and segments[-1]:
                starts_new = True
        elif adapter == "codex":
            if event.get("type") == "thread.started" and segments[-1]:
                starts_new = True
        elif adapter == "claude":
            if event.get("type") == "system" and event.get("subtype") == "init" and segments[-1]:
                starts_new = True
        elif adapter == "dsh":
            if event.get("type") == "session" and saw_session_header and segments[-1]:
                starts_new = True

        if starts_new:
            segments.append([])
            saw_terminal = False
            saw_session_header = False

        segments[-1].append(raw_line)

        if adapter == "dsh":
            kind = event.get("type")
            if kind == "session":
                saw_session_header = True
            elif kind == "error" or (kind == "status" and event.get("phase") == "turn_end"):
                saw_terminal = True
        elif adapter == "codex":
            if event.get("type") in {"turn.completed", "turn.failed"}:
                saw_terminal = True
        elif adapter == "claude":
            if event.get("type") == "result":
                saw_terminal = True
        elif adapter == "antigravity":
            if _is_terminal_event("antigravity", event) or str(event.get("type") or "").lower() == "error":
                saw_terminal = True

    for seg in reversed(segments):
        if seg:
            return "\n".join(seg)
    return ""


def _has_terminal_event(adapter: str, raw: str) -> bool:
    """Return True when the latest attempt in the NDJSON event log contains a terminal receipt."""
    latest = _latest_attempt_log(adapter, raw)
    for line in latest.splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            event = json.loads(text)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        if _is_terminal_event(adapter, event):
            return True
    return False


def _has_tool_activity_in_log(adapter: str, raw: str) -> bool:
    """Return True if the latest attempt segment in *raw* shows any tool invocation."""
    latest = _latest_attempt_log(adapter, raw)
    codex_tools = {"command_execution", "mcp_tool_call", "collab_tool_call", "file_change", "web_search"}
    for line in latest.splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            event = json.loads(text)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        kind = str(event.get("type") or "")
        if adapter == "dsh" and kind in {"tool_call", "tool_result"}:
            return True
        if adapter == "codex" and kind in {"item.started", "item.updated", "item.completed"}:
            item = event.get("item") if isinstance(event.get("item"), dict) else {}
            if item.get("type") in codex_tools:
                return True
        if adapter == "claude":
            msg = event.get("message") if isinstance(event.get("message"), dict) else {}
            content = msg.get("content") if isinstance(msg.get("content"), list) else []
            for part in content:
                if isinstance(part, dict) and part.get("type") in {"tool_use", "tool_result"}:
                    return True
        if adapter == "antigravity":
            agy_event = str(event.get("event") or "").lower()
            if agy_event == "step_update":
                su = event.get("step_update") if isinstance(event.get("step_update"), dict) else {}
                if str(su.get("step_type") or "").lower() == "tool":
                    return True
            if kind.lower() in {"tool_call", "tool_result"}:
                return True
    return False


class RecoveryMixin:
    def _turn_event_log(self, run_id: str, turn_id: str) -> pathlib.Path:
        directory = self.run_dir(run_id) / "logs" / "turns"
        directory.mkdir(parents=True, exist_ok=True)
        return directory / f"{turn_id}.jsonl"

    @staticmethod
    def _turn_process_live(turn: dict) -> bool:
        progress = turn.get("progress") or {}
        expected = progress.get("process_created_at")
        pid = turn.get("pid") or progress.get("pid")
        if not expected or not pid:
            return False
        actual = process_created_at(int(pid), live_only=True)
        return actual is not None and abs(actual - float(expected)) < 0.01

    def _turn_had_tool_activity(self, run_id: str, turn: dict) -> bool:
        progress = turn.get("progress") if isinstance(turn.get("progress"), dict) else {}
        if int(progress.get("tool_calls") or 0) > 0 or bool(progress.get("tool_steps")) or bool(progress.get("last_tool")):
            return True
        adapter = str((turn.get("route") or {}).get("adapter") or "")
        if adapter in {"claude", "codex", "dsh", "antigravity"}:
            log = self._turn_event_log(run_id, turn["turn_id"])
            if log.is_file():
                try:
                    raw = log.read_text(encoding="utf-8", errors="replace")
                    if _has_tool_activity_in_log(adapter, raw):
                        return True
                except OSError:
                    pass
        return False

    def _requeue_recovered_turn(self, conn, run_id: str, turn: dict) -> int:
        requeued = self.store.requeue_deliveries_for_turn(conn, turn["turn_id"])
        hub = self.store.hub(run_id, turn["hub_id"])
        if self._turn_had_tool_activity(run_id, turn):
            msg = (
                "服务重启前本轮已启动工具调用但未收到终态回执，为防止重复副作用未自动重排；"
                "请核查工作区后点击「重试本席」"
            )
            self.store.finish_turn(conn, turn["turn_id"], state="interrupted", error=msg)
            self.store.update_hub(
                conn,
                run_id,
                turn["hub_id"],
                status=protocol.HUB_FAILED,
                failure_kind="interrupted_with_tools",
                last_error=msg,
                detail={**(hub.get("detail") or {}), "interrupted_turn": turn["turn_id"], "had_tool_activity": True},
            )
            return requeued
        run = self.store.run_or_none(run_id)
        restored_status = (
            protocol.HUB_PENDING
            if (run is not None and run["phase"] == protocol.PHASE_EXPLORING and not hub["submitted_first_draft"])
            else protocol.HUB_IDLE
        )
        self.store.finish_turn(conn, turn["turn_id"], state="interrupted", error="previous model process ended")
        self.store.update_hub(
            conn,
            run_id,
            turn["hub_id"],
            status=restored_status,
        )
        return requeued

    def _commit_recovered_turn(self, run: dict, turn: dict) -> bool:
        from .antigravity_adapter import parse_antigravity_events
        from .cli_adapters import parse_cli_events

        run_id = run["run_id"]
        turn_id = turn["turn_id"]
        fresh_run = self.store.run_or_none(run_id)
        if (
            fresh_run is None
            or fresh_run["phase"] in protocol.TERMINAL_PHASES
            or fresh_run["cancel_requested"]
        ):
            return False
        fresh_turn = self.store.turn(turn_id)
        if fresh_turn is None or fresh_turn["state"] != "running":
            return False

        adapter = (fresh_turn.get("route") or {}).get("adapter")
        if adapter not in {"claude", "codex", "dsh", "antigravity"} or turn_id in self._interrupted_turns:
            return False
        log = self._turn_event_log(run_id, turn_id)
        if not log.is_file():
            return False
        raw = log.read_text(encoding="utf-8", errors="replace")
        latest = _latest_attempt_log(adapter, raw)
        if not latest or not _has_terminal_event(adapter, latest):
            return False
        if adapter == "dsh":
            receipt = parse_headless_events(latest)
            result = TurnResult(
                ok=bool(receipt["final"]) and not receipt["error"],
                final_text=receipt["final"],
                session_id=receipt["session_id"],
                usage=receipt["usage"],
                effective_model=receipt.get("effective_model"),
                effective_effort=receipt.get("effective_effort"),
                thinking_excerpt=receipt.get("thinking_excerpt") or "",
            )
        elif adapter == "antigravity":
            result = parse_antigravity_events(latest)
        else:
            result = parse_cli_events(adapter, latest)
        if not result.ok:
            return False
        hub_id = fresh_turn["hub_id"]
        try:
            actions = protocol.parse_hub_output(result.final_text)
            hub = self.store.hub(run_id, hub_id)
            usage = result.usage
            usage_totals = None
            delta_fn = getattr(self, "_compute_usage_delta", None)
            if callable(delta_fn):
                usage, usage_totals = delta_fn(
                    run_id, hub_id, adapter, result.session_id or hub.get("session_id"), usage
                )
            committed = self._commit_turn(
                fresh_run,
                hub,
                turn_id,
                fresh_turn["purpose"],
                actions,
                result.final_text,
                usage,
                hub["rounds_completed"],
                usage_totals=usage_totals,
            )
            if committed is False:
                return False
            if result.session_id:
                with self.store.tx() as conn:
                    self.store.set_turn_session(conn, turn_id, result.session_id)
                    self.store.update_hub(conn, run_id, hub_id, session_id=result.session_id)
            telemetry_fn = getattr(self, "_record_turn_telemetry", None)
            if callable(telemetry_fn):
                telemetry_fn(run_id, hub_id, turn_id, self.store.hub(run_id, hub_id), result)
        except protocol.ProtocolError:
            return False
        return True

    def _settle_reattached_turns(self, run: dict) -> None:
        run_id = run["run_id"]
        pending = self._reattached_turns.get(run_id, [])
        for turn in pending[:]:
            if self._turn_process_live(turn):
                continue
            committed = self._commit_recovered_turn(run, turn)
            if not committed:
                fresh_turn = self.store.turn(turn["turn_id"])
                fresh_run = self.store.run_or_none(run_id)
                if fresh_turn is not None and fresh_turn["state"] == "running":
                    if fresh_run is None or fresh_run["phase"] == protocol.PHASE_CANCELLED or fresh_run["cancel_requested"]:
                        self._abort_cancelled_turn(run_id, turn["hub_id"], turn["turn_id"])
                    else:
                        with self.store.tx() as conn:
                            self._requeue_recovered_turn(conn, run_id, turn)
            self.store.emit_now(
                run_id,
                "turn_recovered",
                hub_id=turn["hub_id"],
                data={"turn_id": turn["turn_id"], "committed": committed},
            )
            pending.remove(turn)
            self._set_busy(run_id, turn["hub_id"], False)
        if not pending:
            self._reattached_turns.pop(run_id, None)

    @staticmethod
    def _live_direct_dispatch_pids(record: dict[str, Any]) -> list[tuple[int, float]]:
        pids: list[tuple[int, float]] = []
        project = pathlib.Path(record.get("project_dir") or "")
        dispatch_id = record.get("dispatch_id")
        if dispatch_id:
            base = project / "main" / "dispatches" / dispatch_id
            for lease in [base / "dispatch.json", *sorted(base.glob("workers/*.json"))]:
                try:
                    data = loads(lease.read_text(encoding="utf-8-sig"), {})
                except OSError:
                    continue
                if isinstance(data, dict) and isinstance(data.get("pid"), int) and isinstance(
                    data.get("created_time"), (int, float)
                ):
                    pids.append((data["pid"], float(data["created_time"])))
        progress = record.get("progress") or {}
        if isinstance(progress, dict) and isinstance(progress.get("pid"), int) and isinstance(
            progress.get("process_created_at"), (int, float)
        ):
            pids.append((progress["pid"], float(progress["process_created_at"])))
        live: list[tuple[int, float]] = []
        for pid, created in dict.fromkeys(pids):
            actual = process_created_at(pid, live_only=True)
            if actual is not None and abs(actual - created) < 0.05:
                live.append((pid, created))
        return live

    @staticmethod
    def _direct_summary_receipt(record: dict[str, Any]) -> dict[str, Any] | None:
        dispatch_id = record.get("dispatch_id")
        if not dispatch_id or record["state"] != D_LAUNCHED:
            return None
        path = pathlib.Path(record["project_dir"]) / "main" / "dispatches" / dispatch_id / "summary.json"
        if not path.is_file():
            return None
        try:
            receipt = loads(path.read_text(encoding="utf-8"), None)
        except (OSError, ValueError):
            return None
        if (
            isinstance(receipt, dict)
            and receipt.get("dispatch_id") == dispatch_id
            and receipt.get("dispatch_state") == "completed"
            and receipt.get("finished")
            and isinstance(receipt.get("tasks"), list)
        ):
            return receipt
        return None

    def _settle_reattached_direct_dispatches(self, run: dict) -> None:
        run_id = run["run_id"]
        tracked = getattr(self, "_reattached_direct_dispatches", None)
        if not tracked:
            return
        keys = tracked.get(run_id)
        if not keys:
            return
        for request_key in list(keys):
            record = self.store.dispatch(request_key)
            if record is None or record["state"] not in {D_LAUNCHING, D_LAUNCHED}:
                keys.discard(request_key)
                continue
            receipt = self._direct_summary_receipt(record)
            if receipt is None and self._live_direct_dispatch_pids(record):
                continue
            if receipt is None:
                receipt = self._direct_summary_receipt(record)
            state = D_COLLECTED if receipt is not None else D_INTERRUPTED
            changes = (
                {"result_json": receipt, "error": None}
                if receipt is not None
                else {"error": "直连派发残留进程已退出且未保存最终回执；可从原范围重试"}
            )
            with self.store.tx() as conn:
                cur = self.store.dispatch(request_key)
                if cur is not None and cur["state"] in {D_LAUNCHING, D_LAUNCHED}:
                    note = {
                        "request_key": request_key,
                        "from": cur["state"],
                        "to": state,
                        "dispatch_id": cur.get("dispatch_id"),
                    }
                    self.store.update_dispatch(conn, request_key, state=state, **changes)
                    self.store.emit(
                        conn, run_id, "direct_dispatch_recovered", hub_id=cur["hub_id"], data=note
                    )
            keys.discard(request_key)
        if not keys:
            tracked.pop(run_id, None)

    def _recover_direct_dispatches(self, run_id: str) -> list[dict]:
        notes = []
        tracked = getattr(self, "_reattached_direct_dispatches", None)
        if tracked is None:
            tracked = {}
            self._reattached_direct_dispatches = tracked
        for record in self.store.dispatches(run_id):
            if not record["request"].get("direct_adapter") or record["state"] not in {D_LAUNCHING, D_LAUNCHED}:
                continue
            dispatch_id = record.get("dispatch_id")
            receipt = self._direct_summary_receipt(record)
            if receipt is None:
                live_pids = self._live_direct_dispatch_pids(record)
                if live_pids:
                    tracked.setdefault(run_id, set()).add(record["request_key"])
                    note = {
                        "request_key": record["request_key"],
                        "from": record["state"],
                        "to": D_LAUNCHED,
                        "dispatch_id": dispatch_id,
                        "reattached": True,
                        "live_pids": [pid for pid, _ in live_pids],
                    }
                    with self.store.tx() as conn:
                        if record["state"] != D_LAUNCHED:
                            self.store.update_dispatch(conn, record["request_key"], state=D_LAUNCHED)
                        self.store.emit(
                            conn, run_id, "direct_dispatch_reattached", hub_id=record["hub_id"], data=note
                        )
                    notes.append(note)
                    continue
            state = D_COLLECTED if receipt is not None else D_INTERRUPTED
            changes = ({"result_json": receipt, "error": None} if receipt is not None
                       else {"error": "直连派发在保存最终回执前停止；可从原范围重试"})
            note = {"request_key": record["request_key"], "from": record["state"], "to": state,
                    "dispatch_id": dispatch_id}
            with self.store.tx() as conn:
                self.store.update_dispatch(conn, record["request_key"], state=state, **changes)
                self.store.emit(conn, run_id, "direct_dispatch_recovered", hub_id=record["hub_id"], data=note)
            notes.append(note)
        return notes

    def recover(self) -> list[dict[str, Any]]:
        notes: list[dict[str, Any]] = []
        for run in self.store.active_runs():
            run_id = run["run_id"]
            with self.store.tx() as conn:
                interrupted = [turn for turn in self.store.turns(run_id, limit=-1) if turn["state"] == "running"]
                reattached = []
                requeued = 0
                for row in interrupted:
                    if adaptive(run) or self._turn_process_live(row):
                        reattached.append(row)
                        self._set_busy(run_id, row["hub_id"], True)
                    else:
                        requeued += self._requeue_recovered_turn(conn, run_id, row)
                if reattached:
                    self._reattached_turns[run_id] = reattached
                for hub in self.store.hubs(run_id):
                    if hub["status"] == protocol.HUB_RUNNING and not self._is_busy(run_id, hub["hub_id"]):
                        self.store.update_hub(
                            conn,
                            run_id,
                            hub["hub_id"],
                            status=(
                                protocol.HUB_PENDING
                                if (run["phase"] == protocol.PHASE_EXPLORING and not hub["submitted_first_draft"])
                                else protocol.HUB_IDLE
                            ),
                        )
                self.store.emit(
                    conn,
                    run_id,
                    "recovery",
                    data={
                        "phase": run["phase"],
                        "interrupted_turns": [row["turn_id"] for row in interrupted],
                        "reattached_turns": [row["turn_id"] for row in reattached],
                        "requeued_deliveries": requeued,
                    },
                )
            dispatch_notes = self._recover_direct_dispatches(run_id)
            try:
                dispatch_notes.extend(self.bridge.reconcile(run_id))
            except BridgeError as exc:
                dispatch_notes.append({"error": str(exc)})
            notes.append(
                {
                    "run_id": run_id,
                    "interrupted_turns": [row["turn_id"] for row in interrupted],
                    "requeued_deliveries": requeued,
                    "dispatches": dispatch_notes,
                }
            )
            restored = self.store.run(run_id)
            if restored["phase"] in protocol.TERMINAL_PHASES or restored["cancel_requested"]:
                continue
            if not restored["paused"] and not restored["pause_requested"]:
                for hub_id, request in self.store.pending_verifications(run_id):
                    self._launch_dispatch_request(restored, self.store.hub(run_id, hub_id), request)
            if self.store.granted_approval(run_id) is not None and not restored["paused"] and not restored["pause_requested"]:
                if restored["phase"] == protocol.PHASE_EXECUTING:
                    self._tick_executing(restored)
                elif restored["phase"] not in protocol.TERMINAL_PHASES:
                    self._start_execution(run_id)
        return notes
