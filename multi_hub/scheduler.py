"""Run orchestration: exploration, evidence exchange, verification, approval,
execution, pause/resume, restart recovery.

One main loop thread ticks every active run. Each hub may have at most one
active turn; turns run on a small thread pool and commit through short SQLite
transactions. Cross-thread state lives in the database, not in memory, so a
restart resumes from what is on disk.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

from . import evidence_replay, handoff, prompts, protocol, review
from .adapter_registry import sub_uses_adms
from .adapters import AdapterError, MockRuntime, TurnRequest, TurnResult, build_adapter, session_lock
from .adms_bridge import AdmsBridge, BridgeError, build_job
from .branch_workflow import BranchWorkflow, branched
from .direct_sub_runner import run_direct_jobs
from .legacy_workflow import LegacyWorkflowMixin
from .local_tools import (
    install_reference_snapshot,
    reference_manifest,
    stage_reference,
    stage_reference_snapshot,
    tool_facts,
)
from .read_model import ReadModelMixin, merge_usage as _merge_usage
from .recovery import RecoveryMixin
from .run_policy import adaptive, adms_limits, round_cap, turn_timeout
from .config import defaults as config_defaults
from .config import resolve_profile, resolve_seats, resolve_sub_route, resolve_task_review, resolve_tooling, route_is_mock
from .model_catalog import check_effective_model
from .pruning import full_baseline_chars, notification_key, prune_for_hub
from .proc import pid_alive, process_created_at, run_quiet
from .store import Store, dumps, loads, now_iso

_HEARTBEAT_EVENTS = ("hub_turn_progress", "dispatch_progress", "stall_warning", "progress_warning")
_SUBSTANTIVE_ACTIONS = frozenset({
    protocol.KIND_PROPOSAL,
    protocol.KIND_REVISION,
    protocol.KIND_CHALLENGE,
    protocol.KIND_TASK_REQUEST,
    protocol.KIND_RESOLUTION,
    protocol.KIND_SYNTHESIZE,
    protocol.KIND_BALLOT,
})


class RunStateError(RuntimeError):
    """An operator action does not fit the run's current state."""


def _utcnow() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc)


def _parse_ts(value: str | None) -> _dt.datetime | None:
    if not value:
        return None
    text = value.replace("Z", "+00:00")
    try:
        parsed = _dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed


def _slug(text: str, limit: int = 80) -> str:
    cleaned = re.sub(r"[^0-9A-Za-z_.-]+", "-", text or "").strip("-")
    return (cleaned or "task")[:limit]


class _StoreCleanupExecutor(ThreadPoolExecutor):
    """ThreadPoolExecutor that closes each worker thread's SQLite connection after every task."""

    def __init__(self, store: Store, *args: Any, **kwargs: Any):
        self._store = store
        super().__init__(*args, **kwargs)

    def submit(self, fn, /, *args, **kwargs):
        store = self._store

        def _wrapped(*call_args, **call_kwargs):
            try:
                return fn(*call_args, **call_kwargs)
            finally:
                store.close_thread()

        return super().submit(_wrapped, *args, **kwargs)


class Scheduler(BranchWorkflow, LegacyWorkflowMixin, RecoveryMixin, ReadModelMixin):
    POLL_SECONDS = 0.4

    def __init__(self, config: dict[str, Any], store: Store, data_dir: str | pathlib.Path):
        self.config = config
        self.store = store
        self.data_dir = pathlib.Path(data_dir)
        self.bridge = AdmsBridge(config, store)
        self.limits_defaults = config_defaults(config)
        self._lock = threading.RLock()
        self._busy: set[tuple[str, str]] = set()
        self._synth_inflight: set[str] = set()
        self._reviews_inflight: set[str] = set()
        self._interrupted_turns: set[str] = set()
        self._reattached_turns: dict[str, list[dict[str, Any]]] = {}
        self._reattached_direct_dispatches: dict[str, set[str]] = {}
        self._scope_launches: dict[str, Any] = {}
        self._scope_publishes: dict[tuple[str, Any], Any] = {}
        self._progress_emit: dict[str, dict[str, Any]] = {}
        self._turn_activity: dict[tuple[str, str], tuple[Any, float]] = {}
        self._silence_warned: set[tuple[str, str]] = set()
        self._budget_warned: set[tuple[str, str]] = set()
        self._no_progress_streak: dict[str, int] = {}
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None
        self._hub_pool = _StoreCleanupExecutor(store, max_workers=8, thread_name_prefix="hub-turn")
        self._sub_pool = _StoreCleanupExecutor(store, max_workers=8, thread_name_prefix="sub-exec")
        self._review_pool = _StoreCleanupExecutor(store, max_workers=6, thread_name_prefix="hub-review")
        self._pool = self._hub_pool
        self._mock_runtimes: dict[str, MockRuntime] = {}
        self._bootstrapping: set[str] = set()
        self._bootstrapped: set[str] = set()
        self.started_at = now_iso()
        self.last_error: str | None = None
        self._tick_count = 0
        self._discussion_cursor = 0
        self._discussion_pending: set[str] = set()

    # ---------------------------------------------------------------- lifecycle

    def run_dir(self, run_id: str) -> pathlib.Path:
        run = self.store.run_or_none(run_id)
        if run and run["project_dir"]:
            return pathlib.Path(run["project_dir"]) / "multi-hub-runs" / run_id
        return self.data_dir / "runs" / run_id

    def start(self) -> None:
        if self._thread is not None:
            return
        self.recover()
        self._thread = threading.Thread(target=self._loop, name="scheduler", daemon=True)
        self._thread.start()

    def stop(self, *, wait: bool = True) -> None:
        self._stopping.set()
        self.store.notify_change()
        if self._thread is not None and wait:
            self._thread.join(timeout=10)
        for pool in (self._hub_pool, self._sub_pool, self._review_pool):
            pool.shutdown(wait=False, cancel_futures=True)

    def _loop(self) -> None:
        seq = self.store.change_seq()
        try:
            while not self._stopping.is_set():
                active: list[dict[str, Any]] = []
                try:
                    active = self.store.active_runs()
                except Exception:  # pragma: no cover - the loop must survive
                    self.last_error = traceback.format_exc()
                for run in active:
                    if self._stopping.is_set():
                        break
                    try:
                        self._tick(run["run_id"])
                    except Exception:  # pragma: no cover - isolate per-run failures
                        self.last_error = traceback.format_exc()
                try:
                    self._refresh_project_discussions()
                except Exception:  # pragma: no cover - discussion export must not starve scheduler
                    self.last_error = traceback.format_exc()
                self._tick_count += 1
                if self._stopping.is_set():
                    break
                seq = self.store.wait_for_change(seq, timeout=self.POLL_SECONDS if active else 1.5)
        finally:
            self.store.close_thread()

    def _refresh_project_discussions(self) -> None:
        from .discussion import write_discussion

        updates = self.store.events(after_id=self._discussion_cursor, types=(
            "run_created", "phase_changed", "message", "plan_candidate",
            "approval_granted", "evidence_created", "evidence_verified", "evidence_failed",
            "challenge_created", "resolution_recorded", "paused", "resumed", "completed", "branch_delivery",
        ))
        if updates:
            self._discussion_cursor = updates[-1]["event_id"]
            self._discussion_pending.update(event["run_id"] for event in updates if event["run_id"])
        for run_id in tuple(self._discussion_pending):
            run = self.store.run(run_id)
            if run["project_dir"]:
                try:
                    write_discussion(self.store, run, self.run_dir(run_id))
                except OSError as exc:
                    self.last_error = f"{run_id}: 更新项目讨论记录失败：{exc}"
                    continue
            self._discussion_pending.discard(run_id)

    # ------------------------------------------------------------------ helpers

    def _set_busy(self, run_id: str, hub_id: str, value: bool) -> None:
        with self._lock:
            if value:
                self._busy.add((run_id, hub_id))
            else:
                self._busy.discard((run_id, hub_id))

    def _is_busy(self, run_id: str, hub_id: str) -> bool:
        with self._lock:
            return (run_id, hub_id) in self._busy

    def _busy_count(self, run_id: str) -> int:
        with self._lock:
            return sum(1 for item in self._busy if item[0] == run_id)

    def _hub_ids(self, run: dict[str, Any]) -> list[str]:
        return [hub["hub_id"] for hub in self.store.hubs(run["run_id"])]

    def _blind_codec(self, run: dict[str, Any], hub_id: str | None):
        from .blind import BlindCodec, is_blind

        if not hub_id or not is_blind(run):
            return None
        run_id = run["run_id"]
        pids = {p["proposal_id"] for p in self.store.proposals(run_id)}
        if branched(run) and hasattr(self, "_branch_docket"):
            docket = self._branch_docket(run_id)
            if docket:
                pids.update(
                    p["proposal_id"] for p in (docket.get("proposals") or []) if p.get("proposal_id")
                )
        if not pids:
            hub_row = self.store.hub_or_none(run_id, hub_id)
            if hub_row is not None and not hub_row.get("submitted_first_draft"):
                return None
        return BlindCodec.for_run(run_id, hub_id, self._hub_ids(run), sorted(pids))

    def _mock_runtime(self, run: dict[str, Any]) -> MockRuntime | None:
        seats = [hub["hub_id"] for hub in self.store.hubs(run["run_id"]) if route_is_mock(hub["route"])]
        if not seats and not route_is_mock((run.get("roles") or {}).get("checker") or {}):
            return None
        with self._lock:
            runtime = self._mock_runtimes.get(run["run_id"])
            if runtime is None:
                runtime = MockRuntime(self.config.get("mock") or {}, seats)
                self._mock_runtimes[run["run_id"]] = runtime
            return runtime

    def _adapter(self, run: dict[str, Any], hub: dict[str, Any]):
        route = hub["route"] or (run.get("roles") or {}).get("hub") or {}
        return build_adapter(
            route, self.config, self.run_dir(run["run_id"]), self._mock_runtime(run), hub["hub_id"],
            permission_mode=resolve_tooling(self.config, role="hub")["dsh_permission_mode"],
        )

    # -------------------------------------------------------------------- create

    def create_run(
        self,
        *,
        task_body: str,
        task_title: str | None = None,
        task_path: str | None = None,
        project_dir: str | None = None,
        goal: str | None = None,
        acceptance: Sequence[str] | None = None,
        constraints: Sequence[str] | None = None,
        preferences: Sequence[str] | None = None,
        profile: str,
        limits: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        request_sha256: str | None = None,
        hub_roles: dict[str, Any] | None = None,
        seat_routes: dict[str, str] | None = None,
        sub_route: str | dict[str, Any] | None = None,
        review_route: str | dict[str, Any] | None = None,
        reconsideration: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if idempotency_key:
            cached, conflict = self.store.idempotent_lookup(
                "runs.create", idempotency_key, request_sha256 or ""
            )
            if conflict:
                raise RunStateError(
                    "idempotency key reused with a different request body"
                )
            if cached:
                replay_run_id = (cached or {}).get("run_id")
                if replay_run_id and self.store.run_or_none(replay_run_id) is not None:
                    view = self.run_view(replay_run_id)
                    view["idempotent_replay"] = True
                    return view
                cached["idempotent_replay"] = True
                return cached
        roles = dict(hub_roles or resolve_profile(self.config, profile))
        if sub_route is not None:
            roles["sub"] = resolve_sub_route(self.config, profile, sub_route, roles["sub"])
        body = (task_body or "").strip()
        if not body:
            raise RunStateError("task body must not be empty")
        merged_limits = dict(self.limits_defaults)
        merged_limits.update(limits or {})
        merged_limits.pop("task_review", None)
        merged_limits.pop("reconsideration", None)
        if reconsideration:
            merged_limits["reconsideration"] = reconsideration
        workflow = merged_limits.get("workflow", "legacy")
        if workflow not in ("branched", "legacy"):
            raise RunStateError("workflow must be branched or legacy")
        merged_limits.setdefault("execution_policy", "adaptive" if workflow == "branched" else "fixed")
        if merged_limits["execution_policy"] not in ("adaptive", "fixed"):
            raise RunStateError("execution_policy must be adaptive or fixed")
        if merged_limits.get("deliberation_mode") is None:
            merged_limits["deliberation_mode"] = "standard"
        if merged_limits["deliberation_mode"] not in ("standard", "fast_select"):
            raise RunStateError("deliberation_mode must be standard or fast_select")
        if merged_limits.get("budget_scope") is None:
            merged_limits["budget_scope"] = "all_roles" if workflow == "branched" else "hub_only"
        if merged_limits["budget_scope"] not in ("all_roles", "hub_only"):
            raise RunStateError("budget_scope must be all_roles or hub_only")
        if merged_limits.get("blind_deliberation") is None:
            merged_limits["blind_deliberation"] = workflow == "branched"
        elif not isinstance(merged_limits["blind_deliberation"], bool):
            raise RunStateError("blind_deliberation must be a boolean")
        budget_raw = merged_limits.get("budget_max_total_tokens")
        if budget_raw is not None:
            if isinstance(budget_raw, bool):
                raise RunStateError("budget_max_total_tokens must be a positive integer")
            try:
                budget_int = int(budget_raw)
            except (TypeError, ValueError) as exc:
                raise RunStateError("budget_max_total_tokens must be a positive integer") from exc
            if budget_int <= 0:
                raise RunStateError("budget_max_total_tokens must be a positive integer")
            merged_limits["budget_max_total_tokens"] = budget_int
        if (limits or {}).get("max_hub_rounds") is not None:
            raw_rounds = (limits or {}).get("max_hub_rounds")
            if isinstance(raw_rounds, bool) or not isinstance(raw_rounds, int) or raw_rounds < 1:
                raise RunStateError("max_hub_rounds must be a positive integer")
            merged_limits["max_hub_rounds"] = int(raw_rounds)
            merged_limits["max_hub_rounds_explicit"] = True
        if merged_limits.get("adaptive_no_progress_rounds") is not None:
            raw_np = merged_limits["adaptive_no_progress_rounds"]
            if isinstance(raw_np, bool) or not isinstance(raw_np, int) or raw_np < 1:
                raise RunStateError("adaptive_no_progress_rounds must be a positive integer")
        if merged_limits.get("first_draft_deadline_seconds") is not None:
            raw_fd = merged_limits["first_draft_deadline_seconds"]
            if isinstance(raw_fd, bool) or not isinstance(raw_fd, (int, float)) or float(raw_fd) <= 0:
                raise RunStateError("first_draft_deadline_seconds must be a positive number")
        warning_seconds = merged_limits["long_running_warning_seconds"]
        if (isinstance(warning_seconds, bool) or not isinstance(warning_seconds, (int, float))
                or not 0 < warning_seconds < float("inf")):
            raise RunStateError("long_running_warning_seconds must be a positive number")
        if merged_limits.get("workflow") == "branched":
            pipeline = (self.config.get("review") or {}).get("pipeline") or {}
            if pipeline.get("enabled") and not route_is_mock(roles["sub"]):
                merged_limits["task_review"] = resolve_task_review(self.config, review_route)
            if goal is not None and (not isinstance(goal, str) or not goal.strip()):
                raise RunStateError("goal must be nonempty text")
            if acceptance is not None and (isinstance(acceptance, str) or not all(
                isinstance(item, str) and item.strip() for item in acceptance
            )):
                raise RunStateError("acceptance must be an array of nonempty strings")
            merged_limits["goal"] = {"version": 1, "objective": (goal or body).strip(),
                                     "acceptance": list(acceptance or [])}
        hub_ids = merged_limits.get("hubs") or ["A", "B", "C"]
        if not isinstance(hub_ids, list) or any(not isinstance(item, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,31}", item) for item in hub_ids):
            raise RunStateError("hubs must be a list of seat IDs")
        if len(set(x.casefold() for x in hub_ids)) != len(hub_ids):
            raise RunStateError("seat IDs must be unique")
        seat_config = resolve_seats(self.config, profile, seat_routes, hub_ids, roles["hub"])
        title = (task_title or "").strip() or self._title_from(body)
        if project_dir is not None:
            from .discussion import resolve_project_dir

            try:
                project_dir = str(resolve_project_dir(project_dir))
            except ValueError as exc:
                raise RunStateError(str(exc)) from exc
        from .protocol import text_sha256

        replay_cached: dict[str, Any] | None = None
        run_id: str | None = None
        with self.store.tx() as conn:
            if idempotency_key:
                cached, conflict = self.store.idempotent_lookup(
                    "runs.create", idempotency_key, request_sha256 or "", conn=conn
                )
                if conflict:
                    raise RunStateError(
                        "idempotency key reused with a different request body"
                    )
                if cached:
                    replay_cached = cached
            if replay_cached is None:
                run_id = self.store.create_run(
                    conn,
                    task_path=task_path,
                    project_dir=project_dir,
                    task_sha256=text_sha256(body),
                    task_title=title,
                    task_body=body,
                    constraints=list(constraints or []),
                    preferences=list(preferences or []),
                    profile=profile,
                    roles=roles,
                    limits=merged_limits,
                    config_snapshot={
                        "profiles": self.config.get("profiles"),
                        "routes": self.config.get("routes"),
                        "defaults": merged_limits,
                    },
                )
                run_dir = self.run_dir(run_id)
                if project_dir:
                    try:
                        run_dir.mkdir(parents=True)
                    except OSError as exc:
                        raise RunStateError(f"无法新建任务运行目录 {run_dir}：{exc}") from exc
                for hub_id, route in seat_config.items():
                    self.store.create_hub(
                        conn,
                        run_id,
                        hub_id,
                        route,
                        str(run_dir / "hubs" / hub_id),
                        status=protocol.HUB_PENDING,
                    )
                self.store.emit(
                    conn,
                    run_id,
                    "run_created",
                    data={
                        "profile": profile,
                        "title": title,
                        "task_sha256": text_sha256(body),
                        "constraints": list(constraints or []),
                        "hubs": hub_ids,
                        "seat_routes": seat_config,
                        "roles": roles,
                        "project_dir": project_dir,
                        "limits": merged_limits,
                    },
                )
                response = {"run_id": run_id, "phase": protocol.PHASE_CREATED}
                if idempotency_key:
                    self.store.idempotent_store(
                        conn, "runs.create", idempotency_key, request_sha256 or "", response
                    )
        if replay_cached is not None:
            replay_run_id = (replay_cached or {}).get("run_id")
            if replay_run_id and self.store.run_or_none(replay_run_id) is not None:
                view = self.run_view(replay_run_id)
                view["idempotent_replay"] = True
                return view
            replay_cached["idempotent_replay"] = True
            return replay_cached
        assert run_id is not None
        self._bootstrap(run_id)
        return self.run_view(run_id)

    @staticmethod
    def _title_from(body: str) -> str:
        """First meaningful line, markdown markers stripped. Keeps CJK intact."""
        for raw in (body or "").splitlines():
            line = raw.strip().lstrip("#").strip()
            if line:
                return line[:60]
        return "untitled run"

    def _bootstrap(self, run_id: str) -> None:
        """Set up workspaces and ADMS projects exactly once per run.

        `create_run` bootstraps directly, and the main loop also bootstraps a run
        it finds in `created` (after a crash). Both paths take this guard so
        `multi.py init` never runs twice for one seat.
        """
        with self._lock:
            if run_id in self._bootstrapped or run_id in self._bootstrapping:
                return
            self._bootstrapping.add(run_id)
        try:
            self._bootstrap_locked(run_id)
        finally:
            with self._lock:
                self._bootstrapping.discard(run_id)
                self._bootstrapped.add(run_id)

    def _bootstrap_locked(self, run_id: str) -> None:
        run = self.store.run(run_id)
        run_dir = self.run_dir(run_id)
        for sub in ("integration", "evidence", "logs"):
            (run_dir / sub).mkdir(parents=True, exist_ok=True)
        (run_dir / "task.json").write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "title": run["task_title"],
                    "task": run["task_body"],
                    "project_dir": run["project_dir"],
                    "constraints": run["constraints"],
                    "preferences": run["preferences"],
                    "profile": run["profile"],
                    "roles": run["roles"],
                    "limits": run["limits"],
                    "task_sha256": run["task_sha256"],
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        notes: list[dict[str, Any]] = []
        for hub in self.store.hubs(run_id):
            workdir = pathlib.Path(hub["workdir"])
            (workdir / "adms").mkdir(parents=True, exist_ok=True)
            try:
                info = self.bridge.ensure_project(workdir / "adms", owner=f"hub-{hub['hub_id'].lower()}")
                notes.append({"hub_id": hub["hub_id"], "project": str(workdir / "adms"), **info})
            except BridgeError as exc:
                notes.append({"hub_id": hub["hub_id"], "error": str(exc)})
        with self.store.tx() as conn:
            self.store.set_phase(
                conn, run_id, protocol.PHASE_EXPLORING, reason="bootstrap", extra={"projects": notes}
            )
            for hub in self.store.hubs(run_id):
                self.store.update_hub(
                    conn,
                    run_id,
                    hub["hub_id"],
                    status=protocol.HUB_PENDING,
                    detail={"bootstrapped": True},
                )

    # --------------------------------------------------------------------- tick

    def _tick(self, run_id: str) -> None:
        run = self.store.run_or_none(run_id)
        if run is None or run["phase"] in protocol.TERMINAL_PHASES:
            return
        if run["cancel_requested"]:
            self._finalise_cancel(run)
            return
        self._settle_reattached_turns(run)
        self._settle_reattached_direct_dispatches(run)
        if run["pause_requested"] and not run["paused"]:
            if self._busy_count(run_id) == 0:
                with self.store.tx() as conn:
                    self.store.update_run(
                        conn,
                        run_id,
                        paused=1,
                        paused_phase=run["phase"],
                    )
                    self.store.emit(
                        conn,
                        run_id,
                        "paused",
                        data={"phase": run["phase"], "pause_state": "paused"},
                    )
            return
        if run["paused"]:
            return

        phase = run["phase"]
        if phase != protocol.PHASE_EXECUTING and self.store.granted_approval(run_id):
            self._start_execution(run_id)
            return
        if phase == protocol.PHASE_CREATED:
            self._bootstrap(run_id)
            return
        if phase == protocol.PHASE_EXPLORING:
            self._tick_exploring(run)
        elif phase == protocol.PHASE_EXCHANGING:
            self._tick_exchanging(run)
        elif phase == protocol.PHASE_VOTING:
            self._tick_branch_ballot(run)
        elif phase == protocol.PHASE_AWAITING_APPROVAL:
            if branched(run):
                self._tick_branch_awaiting_approval(run)
            else:
                self._tick_awaiting_approval(run)
        elif phase == protocol.PHASE_EXECUTING:
            self._tick_executing(run)
        self._refresh_dispatch_progress(run)
        if phase in {
            protocol.PHASE_EXPLORING,
            protocol.PHASE_EXCHANGING,
            protocol.PHASE_AWAITING_APPROVAL,
            protocol.PHASE_EXECUTING,
        }:
            self._poll_hub_dispatches(run)
        self._check_limits(run)

    def _limits(self, run: dict[str, Any]) -> dict[str, Any]:
        merged = dict(self.limits_defaults)
        merged.update(run.get("limits") or {})
        return merged

    # ------------------------------------------------------- live dispatch view

    def _dispatch_progress(self, record: dict[str, Any]) -> dict[str, Any] | None:
        """Tail the native `multi_progress` line the old supervisor writes."""
        project = pathlib.Path(record["project_dir"])
        dispatch_id = record.get("dispatch_id")
        if not dispatch_id:
            return None
        stderr_path = project / "main" / "dispatches" / dispatch_id / "stderr.log"
        if not stderr_path.is_file():
            return None
        try:
            size = stderr_path.stat().st_size
            with open(stderr_path, "rb") as handle:
                if size > 16384:
                    handle.seek(size - 16384)
                tail = handle.read().decode("utf-8", "replace")
        except OSError:
            return None
        payload: dict[str, Any] | None = None
        for line in tail.splitlines():
            if "multi_progress" not in line:
                continue
            try:
                record_json = json.loads(line)
            except json.JSONDecodeError:
                continue
            candidate = record_json.get("multi_progress")
            if isinstance(candidate, dict):
                payload = candidate
        if payload is None:
            return None
        raw_phase = str(payload.get("phase") or "")
        last = payload.get("last_activity") or {}
        if raw_phase in {"finished", "task_settled", "hub_review_decided"}:
            phase = "finished"
        elif (last.get("tool") or "") and last.get("phase") in {"step_start", "tool_call", "waiting_tool"}:
            phase = "waiting_tool"
        elif raw_phase == "hub_review_queued":
            phase = "queued"
        elif raw_phase in {"started", "running", "hub_task_review", "hub_task_takeover"}:
            phase = "waiting_model"
        else:
            phase = "queued"
        return {
            "phase": phase,
            "raw_phase": raw_phase,
            "role": payload.get("role"),
            "task_id": payload.get("task_id"),
            "review_round": payload.get("review_round"),
            "model": payload.get("model"),
            "outcome": payload.get("outcome"),
            "workspace": payload.get("workspace"),
            "elapsed_seconds": payload.get("elapsed_seconds"),
            "idle_seconds": payload.get("idle_seconds"),
            "event_bytes": payload.get("event_bytes"),
            "tool": (last.get("tool") or None),
            "tool_calls": last.get("tool_calls"),
            "thinking_excerpt": (str(last.get("thinking_excerpt") or "")[:240] or None),
            "tool_steps": list(last.get("tool_steps") or [])[-5:],
            "status": payload.get("status"),
            "updated_at": now_iso(),
        }

    def _warn_if_suspicious(
        self, run: dict[str, Any], record: dict[str, Any], progress: dict[str, Any]
    ) -> None:
        """Advisory only: repeated tools or a long idle stretch are flagged, not killed.

        The plan deliberately starts these rules as warnings so the examples and
        the legitimate repeated sampling can be reviewed before anything acts.
        """
        run_id = run["run_id"]
        state = self._progress_emit.setdefault(run_id, {})
        key = record["request_key"]
        tool = progress.get("tool")
        last_tool = state.get(f"{key}:last_tool")
        repeats = int(state.get(f"{key}:repeats") or 0)
        if tool and tool == last_tool:
            repeats += 1
        else:
            repeats = 1 if tool else 0
        state[f"{key}:last_tool"] = tool
        state[f"{key}:repeats"] = repeats
        warnings = self.config.get("review") or {}
        idle_limit = float(self._limits(run).get("idle_warning_seconds") or 300)
        if repeats >= int(self._limits(run).get("repeat_tool_warning") or 3):
            if not state.get(f"{key}:repeat_warned"):
                state[f"{key}:repeat_warned"] = True
                self.store.emit_now(
                    run_id,
                    "stall_warning",
                    hub_id=record["hub_id"],
                    data={
                        "request_key": key,
                        "kind": "repeated_tool",
                        "tool": tool,
                        "repeats": repeats,
                        "note": "仅告警：未中断该派发",
                    },
                )
        idle = progress.get("idle_seconds")
        if isinstance(idle, (int, float)) and idle >= idle_limit:
            last_warn = float(state.get(f"{key}:idle_warned_at") or 0)
            if time.time() - last_warn >= idle_limit:
                state[f"{key}:idle_warned_at"] = time.time()
                self.store.emit_now(
                    run_id,
                    "stall_warning",
                    hub_id=record["hub_id"],
                    data={
                        "request_key": key,
                        "kind": "idle",
                        "idle_seconds": idle,
                        "limit": idle_limit,
                        "note": "仅告警：未中断该派发",
                    },
                )

    def _refresh_dispatch_progress(self, run: dict[str, Any]) -> None:
        """Push progress for in-flight dispatches; throttled to one event a second."""
        run_id = run["run_id"]
        state = self._progress_emit.setdefault(run_id, {})
        now = time.time()
        for record in self.store.dispatches(run_id):
            if record["state"] not in {"launching", "launched"}:
                continue
            progress = self._dispatch_progress(record)
            if progress is None:
                continue
            last = state.get(record["request_key"], 0.0)
            milestone = progress["phase"] != state.get(f"{record['request_key']}:phase")
            if not milestone and now - last < 1.0:
                continue
            state[record["request_key"]] = now
            state[f"{record['request_key']}:phase"] = progress["phase"]
            self._warn_if_suspicious(run, record, progress)
            with self.store.tx() as conn:
                self.store.update_dispatch_progress(conn, record["request_key"], progress)
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_progress",
                    hub_id=record["hub_id"],
                    data={"request_key": record["request_key"], **progress},
                )

    # ------------------------------------------------------------ interruption

    def interrupt_turn(
        self, run_id: str, turn_id: str, *, actor: str, reason: str | None = None
    ) -> dict[str, Any]:
        """Stop one hub turn durably before killing its child process tree.

        Persists ``turns.state='interrupted'`` BEFORE terminating the process so
        neither a racing worker thread nor a post-restart crash recovery can
        commit output that was already flushed to disk.
        """
        err_msg = f"interrupted by {actor}" + (f": {reason}" if reason else "")
        with self.store.tx() as conn:
            run = self.store.run(run_id)
            if run["phase"] in protocol.TERMINAL_PHASES:
                raise RunStateError(f"run {run_id} is {run['phase']}")
            turn = self.store.turn(turn_id)
            if turn is None or turn["run_id"] != run_id:
                raise RunStateError(f"unknown turn {turn_id}")
            if turn["state"] != "running":
                raise RunStateError(f"turn {turn_id} is {turn['state']}, not running")
            with self._lock:
                self._interrupted_turns.add(turn_id)
            hub = self.store.hub(run_id, turn["hub_id"])
            merged_detail = {**(hub.get("detail") or {}), "interrupted_turn": turn_id}
            self.store.finish_turn(conn, turn_id, state="interrupted", error=err_msg)
            self.store.requeue_deliveries_for_turn(conn, turn_id)
            next_status = (
                protocol.HUB_FAILED
                if adaptive(run)
                else (protocol.HUB_IDLE if hub["submitted_first_draft"] else protocol.HUB_PENDING)
            )
            self.store.update_hub(
                conn,
                run_id,
                turn["hub_id"],
                status=next_status,
                failure_kind=None,
                last_error=None,
                detail=merged_detail,
            )
            self.store.emit(
                conn,
                run_id,
                "turn_interrupted",
                hub_id=turn["hub_id"],
                data={"turn_id": turn_id, "reason": err_msg, "actor": actor},
            )
        pid = turn.get("pid")
        created_at = (turn.get("progress") or {}).get("process_created_at")
        killed = _kill_pid_tree(pid, created_at)
        latest = self.store.turn(turn_id)
        if latest and latest.get("pid") and latest.get("pid") != pid:
            killed = _kill_pid_tree(
                latest.get("pid"), (latest.get("progress") or {}).get("process_created_at")
            ) or killed
        self.store.emit_now(
            run_id,
            "interrupt_requested",
            hub_id=turn["hub_id"],
            data={"target": "turn", "turn_id": turn_id, "pid": (latest or turn).get("pid"),
                  "killed": killed, "actor": actor, "reason": reason},
        )
        return self.run_view(run_id)

    def interrupt_dispatch(
        self, run_id: str, request_key: str, *, actor: str, reason: str | None = None
    ) -> dict[str, Any]:
        """Stop a named production dispatch (supervisor + its workers).

        Persists ``interrupted`` state BEFORE killing child process trees so
        exiting workers/checks cannot race to commit ``dispatch_collected``.
        """
        err_msg = f"interrupted by {actor}" + (f": {reason}" if reason else "")
        with self.store.tx() as conn:
            record = self.store.dispatch(request_key)
            if record is None or record["run_id"] != run_id:
                raise RunStateError(f"unknown dispatch {request_key} for run {run_id}")
            if record["state"] not in {"launching", "launched", "uncertain"}:
                raise RunStateError(f"dispatch {request_key} is {record['state']}")
            pids = _dispatch_pids(record)
            self.store.update_dispatch(
                conn,
                request_key,
                state="interrupted",
                error=err_msg,
            )
            if record["purpose"] == "execution":
                self.store.update_run(conn, run_id, pause_requested=1)
        # Re-read PIDs once more after committing interrupted in case a child
        # lease was written just before the state transition, then terminate all.
        latest = self.store.dispatch(request_key) or record
        pids = list(dict.fromkeys([*pids, *_dispatch_pids(latest)]))
        killed = [pid for pid, created in pids if _kill_pid_tree(pid, created)]
        already_exited = [pid for pid, _ in pids if pid not in killed and not pid_alive(pid)]
        self.store.emit_now(
            run_id,
            "interrupt_requested",
            hub_id=record["hub_id"],
            data={"target": "dispatch", "request_key": request_key,
                  "pids": [pid for pid, _ in pids], "killed": killed, "already_exited": already_exited,
                  "actor": actor, "reason": reason},
        )
        return self.run_view(run_id)


    # ------------------------------------------------------- sub-task results

    def _poll_hub_dispatches(self, run: dict[str, Any]) -> None:
        """Collect hub-requested sub-tasks and turn the native result into evidence.

        A hub asks for a verification; this is what brings the answer back. The
        result is never taken from the hub's own words: `summary.json`,
        `review_approved` and the approved artifact hashes are the source.
        """
        run_id = run["run_id"]
        for record in self.store.dispatches(run_id):
            if record["purpose"] != "hub_task_request":
                continue
            if record["evidence_id"]:
                continue
            state = record["state"]
            if state in {"collected"}:
                self._schedule_review(run, record)
                continue
            if record["request"].get("direct_adapter"):
                if state in {"failed", "confirmed_missing", "interrupted"}:
                    self._publish_dispatch_failure(run, record)
                continue
            if self._resume_unexpected_dispatch_exit(run, record):
                continue
            if state in {"failed", "confirmed_missing", "interrupted"}:
                self._publish_dispatch_failure(run, record)
                continue
            try:
                updated = self.bridge.poll(record["request_key"])
            except BridgeError:
                continue
            if updated["state"] == "collected":
                self._schedule_review(run, updated)
            elif updated["state"] in {"failed", "confirmed_missing", "interrupted"} and not (
                self._resume_unexpected_dispatch_exit(run, updated)
            ):
                self._publish_dispatch_failure(run, updated)

    def _resume_unexpected_dispatch_exit(self, run: dict, record: dict) -> bool:
        request = record["request"]
        if (not adaptive(run) or record["state"] != "interrupted" or not request.get("native_supervisor_lost")
                or request.get("auto_resume_attempted")):
            return False
        key = record["request_key"]
        with self.store.tx() as conn:
            self.store.update_dispatch(conn, key, request_json={**request, "auto_resume_attempted": True})
        try:
            self.bridge.resume_interrupted(record)
        except (BridgeError, OSError, subprocess.TimeoutExpired) as exc:
            self.store.emit_now(run["run_id"], "dispatch_resume_failed", data={"request_key": key, "error": str(exc)})
            return False
        self.store.emit_now(run["run_id"], "dispatch_resumed", data={"request_key": key, "dispatch_id": record["dispatch_id"]})
        return True

    def _tooling(self, run: dict[str, Any], hub: dict | None = None, *, role: str = "hub") -> dict[str, Any]:
        tooling = resolve_tooling(self.config, role=role)
        if adaptive(run) and hub:
            tooling = {**tooling, "inventory": tool_facts(self.config, hub["route"]["adapter"])}
        return tooling

    def _schedule_review(self, run: dict[str, Any], record: dict[str, Any]) -> None:
        key = record["request_key"]
        with self._lock:
            if self._stopping.is_set() or key in self._reviews_inflight:
                return
            self._reviews_inflight.add(key)

        def finish() -> None:
            try:
                self._publish_dispatch_result(run, record)
            except Exception as exc:
                try:
                    fresh = self.store.dispatch(key) or record
                    if not fresh.get("evidence_id") and not self._is_run_cancelled(run["run_id"]):
                        err_msg = f"审校处理异常：{exc}"
                        with self.store.tx() as conn:
                            cur = self.store.dispatch(key)
                            if cur is not None and not cur.get("evidence_id"):
                                self.store.update_dispatch(
                                    conn, key, state="failed", error=err_msg[:1000]
                                )
                                self.store.emit(
                                    conn,
                                    run["run_id"],
                                    "review_error",
                                    hub_id=fresh.get("hub_id"),
                                    data={"request_key": key, "error": err_msg[:1000]},
                                )
                        updated = self.store.dispatch(key)
                        if updated is not None and not updated.get("evidence_id"):
                            self._publish_dispatch_failure(run, updated)
                except Exception:
                    pass
            finally:
                with self._lock:
                    self._reviews_inflight.discard(key)
                self.store.notify_change()
                self.store.close_thread()

        self._review_pool.submit(finish)

    @staticmethod
    def _classify_failure(record: dict[str, Any]) -> tuple[str, str]:
        """Bucket a dispatch outcome for the board.

        The four buckets the acceptance asks for: a tool that was never
        enabled, a permission denial, an execution error, and an exhausted
        call budget.
        """
        result = record.get("result") or {}
        counts = result.get("counts") or {}
        error = str(record.get("error") or "")
        blob = (error + " " + json.dumps(counts, ensure_ascii=False)).lower()
        if "worker_tool_limit" in blob or "tool_limit" in blob or "tool_calls" in blob:
            return "tool_budget_exhausted", "工具调用次数用尽"
        if "allow-list" in blob or "denied" in blob or "permission" in blob or "read-only" in blob:
            return "permission_denied", "权限拒绝"
        if (
            "adapter_invalid" in blob
            or "route_unavailable" in blob
            or "not in the" in blob
            or "unknown tool" in blob
            or "preflight_rejected" in blob
        ):
            return "tool_disabled", "工具或适配器未启用"
        if record.get("state") in {"failed", "confirmed_missing", "uncertain"}:
            return "execution_error", "执行出错"
        return "ok", ""

    def _job_tooling_lines(
        self, run: dict[str, Any], *, scope: str, permissions: str | None = None
    ) -> list[str]:
        """Pre-flight tool facts handed to a dispatched worker."""
        tooling = self._tooling(run, role="sub")
        mode = permissions or tooling["mode"]
        dsh_mode = {"readonly": "read-only", "workspace": "workspace-write",
                    "full": "danger-full-access"}[mode]
        lines = [
            f"- 权限档：{mode}（DSH_PERMISSION_MODE={dsh_mode}）",
            f"- 写入范围：{scope}",
        ]
        if tooling.get("disable_tools"):
            lines.append("- 已关闭的工具：" + "、".join(tooling["disable_tools"]))
        lines.extend(prompts.tooling_facts())
        if adaptive(run):
            lines.extend(tool_facts(self.config, "adms"))
        return lines

    def _platform_review(
        self,
        run: dict[str, Any],
        record: dict[str, Any],
        *,
        artifacts: Sequence[dict[str, Any]],
        checks: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        """Independent review of one produced artifact set.

        The input is built from facts only (see `review.py`); the producer's
        narrative in `job["task"]` is intentionally not passed. The exact
        prompt is written to disk so the separation can be checked later.
        """
        run_id = run["run_id"]
        settings = self.config.get("review") or {}
        if not settings.get("enabled", True):
            return {"verdict": "skipped", "findings": [], "reason": "review disabled"}
        request = record.get("request") or {}
        action = request.get("action") or {}
        challenge_id = action.get("challenge_id")
        plan_items: list[dict[str, Any]] = []
        approval = self.store.granted_approval(run_id)
        is_execution = record.get("purpose") == "execution"
        if is_execution and approval and request.get("approval_id") not in (None, approval["approval_id"]):
            execution = self.store.execution_manifest(run_id) or {}
            for supplement in execution.get("supplements", []):
                if supplement["approval_id"] != request["approval_id"]:
                    continue
                signed = supplement["signed"]
                known_keys = {f"{run_id}:{scope['id']}" for scope in signed["scopes"]}
                if record["request_key"] in known_keys:
                    approval = {"approval_id": supplement["approval_id"], "plan_sha256": signed["sha256"],
                                "plan_id": signed["plan_id"], "version": signed["version"]}
                    break
        binding = None
        if approval and is_execution:
            binding = {"approval_id": approval["approval_id"], "plan_sha256": approval["plan_sha256"],
                       "request_key": record["request_key"], "dispatch_id": record.get("dispatch_id"),
                       "artifacts": {str(pathlib.Path(item["path"]).resolve()): item.get("sha256")
                                     for item in artifacts if item.get("exists")}}
            if (request.get("plan_sha256") != approval["plan_sha256"] or
                    request.get("approval_id", approval["approval_id"]) != approval["approval_id"]):
                return {"verdict": "reject", "reason": "派发未绑定到当前签批"}
        if approval is not None:
            plan = self.store.plan_version(run_id, approval["plan_id"], approval["version"])
            if plan is not None:
                plan_items = list(plan["body"].get("items") or [])
        verifier_names = [str(item.get("name")) for item in (self.config.get("verifiers") or [])]
        # Execution tasks carry the acceptance list the owner approved with the
        # plan, so that list is the scoring sheet by construction. Hub-requested
        # sub-tasks must bind each item to a constraint/verifier/plan entry.
        approved_source = None
        if approval is not None and record.get("purpose") == "execution":
            approved_source = f"{approval['plan_id']}@{approval['version']}"
        accepted = review.bind_acceptance_items(
            action.get("acceptance") or [],
            constraints=run["constraints"],
            plan_items=plan_items,
            verifier_names=verifier_names,
            approved_plan_source=approved_source,
        )
        prompt = review.build_review_prompt(
            task_body=run["task_body"],
            constraints=run["constraints"],
            acceptance=accepted,
            artifacts=artifacts,
            checks=checks,
            subject={
                "request_key": record["request_key"],
                "dispatch_id": record.get("dispatch_id"),
                "purpose": record.get("purpose"),
                "challenge": request.get("challenge_snapshot") if challenge_id else None,
            },
        )
        review_dir = self.run_dir(run_id) / "reviews"
        review_dir.mkdir(parents=True, exist_ok=True)
        base_stem = str(record["request_key"]).replace(":", "_")
        snapshot = review_dir / f"{base_stem}.prompt.txt"
        if snapshot.exists():
            attempt_n = 2
            while (review_dir / f"{base_stem}.r{attempt_n}.prompt.txt").exists():
                attempt_n += 1
            snapshot = review_dir / f"{base_stem}.r{attempt_n}.prompt.txt"
        snapshot.write_text(prompt, encoding="utf-8")

        checker_route = (
            (run.get("roles") or {}).get("checker")
            or (run.get("roles") or {}).get("hub")
            or {}
        )
        mock = route_is_mock(checker_route)
        result: dict[str, Any] = {
            "verdict": "incomplete",
            "findings": [],
            "reason": "",
            "prompt_path": str(snapshot),
            "acceptance": accepted,
            "mock": mock,
            "binding": binding,
            "route": checker_route,
        }
        if mock:
            verdict = review.MockReviewer({"verdict": settings.get("mock_verdict")}).review(
                prompt=prompt,
                task_body=run["task_body"],
                constraints=run["constraints"],
                acceptance=accepted,
                artifacts=artifacts,
                checks=checks,
            )
            result.update(verdict)
            if verdict.get("verdict") == "pass":
                result["verified_items"] = [{"item": index, "evidence": "mock verified artifact/check fixture"}
                                            for index in range(1, sum(bool(x.get("adopted")) for x in accepted) + 1)]
        else:
            adapter = build_adapter(
                checker_route,
                self.config,
                self.run_dir(run_id),
                self._mock_runtime(run),
                "checker",
                permission_mode=resolve_tooling(self.config, role="checker")["dsh_permission_mode"],
            )
            try:
                turn = adapter.run(
                    TurnRequest(
                        run_id=run_id,
                        hub_id="checker",
                        purpose="review",
                        prompt=prompt,
                        session_id=None,
                        workdir=str(self.run_dir(run_id) / "hubs" / "checker"),
                        timeout_seconds=None if adaptive(run) else float(settings.get("timeout_seconds") or 240),
                        route=checker_route,
                        context={},
                    )
                )
            except (AdapterError, OSError, subprocess.SubprocessError) as exc:
                turn = TurnResult(ok=False, error=str(exc))
            result["usage"] = turn.usage
            result["session_id"] = turn.session_id
            result["effective_model"] = turn.effective_model
            result["effective_effort"] = turn.effective_effort
            review_mismatch = check_effective_model(checker_route, turn.effective_model, turn.effective_effort)
            result["model_mismatch"] = review_mismatch
            if not turn.ok:
                result["reason"] = f"审查未完成：{turn.error or 'no output'}"
            elif review_mismatch is not None:
                result["verdict"] = "incomplete"
                result["reason"] = f"独立审查模型/档位不匹配（{review_mismatch['reason']}），无法签发通过"
            else:
                try:
                    result.update(review.parse_review_output(turn.final_text))
                except protocol.ProtocolError as exc:
                    result["verdict"] = "incomplete"
                    result["reason"] = f"审查未完成：输出无法解析（{exc}）"
        if is_execution and result["verdict"] == "pass":
            expected = set(range(1, sum(bool(item.get("adopted")) for item in accepted) + 1))
            checked_items = {item["item"] for item in result.get("verified_items") or []
                             if type(item.get("item")) is int and item.get("evidence", "").strip()}
            if not expected or checked_items != expected:
                result.update(verdict="incomplete", reason="独立审查未逐项提供验收依据")
        self.store.emit_now(
            run_id,
            "platform_review",
            hub_id=record.get("hub_id"),
            data={
                "request_key": record["request_key"],
                "verdict": result["verdict"],
                "findings": result["findings"],
                "reason": result["reason"],
                "prompt_path": str(snapshot),
                "adopted": [item["text"] for item in accepted if item["adopted"]],
                "unbound": [
                    {"text": item["text"], "reason": item["reason"]}
                    for item in accepted
                    if not item["adopted"]
                ],
                "usage": result.get("usage"),
                "route": checker_route,
                "mock": mock,
            },
        )
        return result

    def _publish_dispatch_result(self, run: dict[str, Any], record: dict[str, Any]) -> None:
        run_id = run["run_id"]
        if record.get("evidence_id") or self._is_run_cancelled(run_id):
            return
        request = record.get("request") or {}
        result = record.get("result") or {}
        counts = result.get("counts") or {}
        tasks = result.get("tasks") or []
        approved = bool(tasks) and all(task.get("review_approved") for task in tasks)
        artifacts: list[dict[str, Any]] = []
        for task in tasks:
            for artifact in task.get("approved_artifacts") or []:
                artifacts.append(
                    {
                        "path": artifact.get("path"),
                        "sha256": artifact.get("sha256"),
                        "size": artifact.get("size"),
                    }
                )
        verified_by = sorted({str(task.get("verified_by")) for task in tasks if task.get("verified_by")})
        review_artifacts = review.artifact_facts(
            [
                {"path": artifact["path"], "sha256": artifact.get("sha256")}
                for artifact in artifacts
                if artifact.get("path")
            ], limit=len(artifacts),
        )
        review_checks: list[dict[str, Any]] = []
        for task in tasks:
            for index, executed in enumerate(task.get("executed") or [], start=1):
                command = executed.get("command") or executed.get("argv") or ""
                if isinstance(command, list):
                    argv = [str(item) for item in command]
                else:
                    argv = [str(command)]
                review_checks.append(
                    {
                        "index": index,
                        "argv": argv,
                        "exit_code": executed.get("exit_code"),
                        "cwd": executed.get("cwd"),
                        "stdout": executed.get("stdout") or "",
                    }
                )
        is_execution = record.get("purpose") == "execution"
        expected_outputs = (request.get("action") or {}).get("expected_outputs") or []
        missing_expected: list[str] = []
        if approved and expected_outputs:
            valid_paths = [
                str(item.get("path") or "").replace("\\", "/").casefold()
                for item in review_artifacts
                if item.get("exists") and item.get("hash_matches") is not False
            ]
            for raw_exp in expected_outputs:
                norm = str(raw_exp or "").replace("\\", "/").strip().lstrip("./").casefold()
                if not norm:
                    continue
                if not any(p == norm or p.endswith("/" + norm) for p in valid_paths):
                    missing_expected.append(str(raw_exp))
        artifacts_broken = (
            any(
                not str(a.get("path") or "").strip() or not str(a.get("sha256") or "").strip()
                for a in artifacts
            )
            or any(
                not item.get("exists") or item.get("hash_matches") is False
                for item in review_artifacts
            )
            or (is_execution and not review_artifacts)
            or bool(missing_expected)
        )
        if (approved or is_execution) and artifacts_broken:
            reason = (
                f"缺少声明的预期产物：{', '.join(missing_expected)}"
                if missing_expected
                else "工件缺失、未提供哈希或复算哈希与派发结果不符"
            )
            platform_review = {"verdict": "reject", "reason": reason}
        elif approved:
            platform_review = self._platform_review(
                run, record, artifacts=review_artifacts, checks=review_checks
            )
        else:
            platform_review = {"verdict": "incomplete", "reason": "生产或确定性检查未通过"}
        verdict = platform_review.get("verdict")
        if not approved and any(
            key in {"checker_failed", "worker_tool_limit", "timeout", "worker_timeout"}
            for key in counts
        ):
            evidence_status = "unverified"
        elif not approved:
            evidence_status = "failed"
        elif verdict == "pass" or (verdict == "skipped" and not is_execution and verified_by == ["checks"]
                                    and review_checks and all(item["exit_code"] == 0 for item in review_checks)):
            evidence_status = "verified"
        elif verdict == "reject":
            evidence_status = "failed"
        else:
            evidence_status = "unverified"
        challenge_id = (request.get("action") or {}).get("challenge_id")
        challenge = request.get("challenge_snapshot") if challenge_id else None
        evidence_id = None
        with self.store.tx() as conn:
            if self._is_run_cancelled(run_id):
                return
            record = self.store.dispatch(record["request_key"]) or record
            if record.get("evidence_id"):
                return
            recipients, affected = self._dispatch_recipients(
                run_id, record, approved=evidence_status == "verified"
            )
            evidence_id = self.store.alloc(conn, "evidence", "ev-", 4)
            summary = (
                f"子任务 {record['request_key']} 验收 {('通过' if approved else '未通过')}："
                + ", ".join(f"{key}={value}" for key, value in counts.items())
                + (f"；产物 {len(artifacts)} 个" if artifacts else "")
                + (f"；独立审查={verdict}" if verdict not in {None, "skipped"} else "")
            )
            merged_constraint_refs = sorted(
                set((request.get("action") or {}).get("constraint_refs") or [])
                | set((challenge or {}).get("constraint_refs") or [])
            )
            is_confirmed_hard_violation = bool(
                merged_constraint_refs
                and ((challenge and platform_review.get("challenge_outcome") == "confirmed" and evidence_status == "verified")
                     or (evidence_status == "failed" and not challenge))
            )
            if is_confirmed_hard_violation:
                recipients = list(self._hub_ids(run))
                affected = list(recipients)
            request_action = request.get("action") or {}
            version_binding = {}
            if challenge and request_action.get("version_bound") and evidence_status == "verified":
                version_binding = {
                    "target_tree_sha": protocol.canonical_sha256([
                        {"path": item["path"], "sha256": item["sha256"]} for item in artifacts
                    ]),
                    "target_version": challenge["target_version"],
                    "repro_receipt": {
                        "dispatch_id": record["dispatch_id"], "checks": request_action.get("checks") or [],
                        **({"replay": request_action["frozen_replay"]} if request_action.get("frozen_replay") else {}),
                    },
                    "violated_constraint_ids": merged_constraint_refs if is_confirmed_hard_violation else [],
                    "rechecks_evidence_id": request_action.get("rechecks_evidence_id"),
                    "anchor": request_action.get("version_anchor"),
                }
            self.store.add_evidence(
                conn,
                run_id=run_id,
                evidence_id=evidence_id,
                hub_id=record["hub_id"],
                summary=summary,
                conditions=(challenge or {}).get("conditions") or
                    f"dispatch={record['dispatch_id']}；verified_by={','.join(verified_by) or 'unknown'}",
                status=evidence_status,
                source_kind="dispatch",
                source_ref=record["dispatch_id"],
                target_proposal_id=(challenge or {}).get("target_proposal_id"),
                target_version=(challenge or {}).get("target_version"),
                path=(artifacts[0]["path"] if artifacts else (result.get("summary_path") or None)),
                sha256=(artifacts[0]["sha256"] if artifacts else None),
                detail={
                    "request_key": record["request_key"],
                    "dispatch_id": record["dispatch_id"],
                    "counts": counts,
                    "verified_by": verified_by,
                    "artifacts": artifacts,
                    "summary_path": result.get("summary_path"),
                    "gate": result.get("gate"),
                    "affected": affected,
                    "constraint_refs": merged_constraint_refs,
                    "challenge_id": challenge_id,
                    "challenge_snapshot": challenge,
                    "challenge_outcome": platform_review.get("challenge_outcome"),
                    **version_binding,
                    "failure_class": self._classify_failure(record)[0],
                    "platform_review": {
                        "verdict": verdict,
                        "binding": platform_review.get("binding"),
                        "route": platform_review.get("route"),
                        "verified_items": platform_review.get("verified_items") or [],
                        "findings": platform_review.get("findings") or [],
                        "reason": platform_review.get("reason") or "",
                        "prompt_path": platform_review.get("prompt_path"),
                        "usage": platform_review.get("usage"),
                        "adopted": [
                            item["text"]
                            for item in platform_review.get("acceptance") or []
                            if item.get("adopted")
                        ],
                        "unbound": [
                            {"text": item["text"], "reason": item.get("reason")}
                            for item in platform_review.get("acceptance") or []
                            if not item.get("adopted")
                        ],
                    },
                },
                numbers=protocol.extract_numbers(summary),
            )
            if challenge and platform_review.get("challenge_outcome") == "confirmed" and evidence_status == "verified":
                active_challenge = self.store.challenge(run_id, challenge_id)
                if active_challenge and active_challenge["target_version"] == challenge["target_version"]:
                    outcomes = self._challenge_outcomes(run_id, active_challenge)
                    self.store.update_challenge(conn, challenge_id, state="conflicted" if outcomes["refuted"] else "open")
                if merged_constraint_refs:
                    self.store.emit(
                        conn,
                        run_id,
                        "hard_constraint_violation",
                        hub_id=record["hub_id"],
                        data={
                            "evidence_id": evidence_id,
                            "challenge_id": challenge_id,
                            "target": (challenge or {}).get("target_proposal_id"),
                            "target_version": (challenge or {}).get("target_version"),
                            "constraint_refs": merged_constraint_refs,
                        },
                    )
            self.store.update_dispatch(conn, record["request_key"], evidence_id=evidence_id)
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="evidence",
                from_hub=None,
                to=recipients,
                payload={
                    "evidence_id": evidence_id,
                    "summary": summary,
                    "conditions": f"dispatch={record['dispatch_id']}",
                    "kind": "evidence",
                    "status": evidence_status,
                    "target": (challenge or {}).get("target_proposal_id"),
                    "target_version": (challenge or {}).get("target_version"),
                    "challenge_id": challenge_id,
                    "challenge_outcome": platform_review.get("challenge_outcome"),
                    "constraint_refs": merged_constraint_refs,
                    "source": record["dispatch_id"],
                    "detail": {
                        "counts": counts,
                        "verified_by": verified_by,
                        "affected": affected,
                        "review_verdict": verdict,
                    },
                },
                thread_id=request.get("message_id"),
                dedupe_key=f"{record['request_key']}:result",
                card={
                    "headline": f"子任务结果：{summary[:110]}",
                    "detail": (
                        "verified_by=" + (",".join(verified_by) or "unknown")
                        + f"；counts={counts}；独立审查={verdict}"
                    ),
                },
                full_chars=len(summary) + 200,
            )
            self.store.emit(
                conn,
                run_id,
                "dispatch_evidence",
                hub_id=record["hub_id"],
                message_id=message_id,
                data={
                    "request_key": record["request_key"],
                    "dispatch_id": record["dispatch_id"],
                    "evidence_id": evidence_id,
                    "status": evidence_status,
                    "counts": counts,
                    "verified_by": verified_by,
                    "artifacts": artifacts,
                    "recipients": recipients,
                    "affected": affected,
                    "review_verdict": verdict,
                    "review_findings": platform_review.get("findings") or [],
                },
            )

    def _dispatch_recipients(
        self, run_id: str, record: dict[str, Any], *, approved: bool
    ) -> tuple[list[str], list[dict[str, Any]]]:
        """Who needs this sub-task result, and which candidate versions it touches.

        The requesting seat and the owners of candidates that depend on the
        inputs always hear about it. A failed verification is decision-changing
        for every seat, so that one is broadcast; a passing check is not.
        """
        request = record.get("request") or {}
        action = request.get("action") or {}
        inputs = set(action.get("input_evidence_ids") or []) | set(
            action.get("evidence_ids") or []
        )
        affected: list[dict[str, Any]] = []
        challenge_id = action.get("challenge_id")
        challenge = self.store.challenge(run_id, challenge_id) if challenge_id else None
        for proposal_id, proposal in self.store.latest_proposal_versions(run_id).items():
            owned = set(proposal.get("evidence_ids") or [])
            if inputs & owned or (
                challenge is not None
                and (proposal_id, proposal["version"])
                == (challenge["target_proposal_id"], challenge["target_version"])
            ):
                affected.append(
                    {
                        "proposal_id": proposal_id,
                        "version": proposal["version"],
                        "hub_id": proposal["hub_id"],
                    }
                )
        all_hubs = [hub["hub_id"] for hub in self.store.hubs(run_id)]
        if approved:
            recipients = list(dict.fromkeys([
                record["hub_id"], *(request.get("subscribers") or []),
                *[a["hub_id"] for a in affected],
            ]))
        else:
            recipients = all_hubs
        return recipients, affected

    def _publish_dispatch_failure(self, run: dict[str, Any], record: dict[str, Any]) -> None:
        run_id = run["run_id"]
        if record["evidence_id"] or self._is_run_cancelled(run_id):
            return
        with self.store.tx() as conn:
            if self._is_run_cancelled(run_id):
                return
            fresh_rec = self.store.dispatch(record["request_key"])
            if fresh_rec and fresh_rec.get("evidence_id"):
                return
            evidence_id = self.store.alloc(conn, "evidence", "ev-", 4)
            summary = f"子任务 {record['request_key']} 无法启动或无法验收：{record['error'] or record['state']}"
            self.store.add_evidence(
                conn,
                run_id=run_id,
                evidence_id=evidence_id,
                hub_id=record["hub_id"],
                summary=summary,
                conditions=f"dispatch_state={record['state']}",
                status="unverified" if record["state"] == "interrupted" else "failed",
                source_kind="dispatch",
                source_ref=record.get("dispatch_id"),
                path=None,
                sha256=None,
                detail={"error": record.get("error"), "state": record["state"]},
            )
            self.store.update_dispatch(conn, record["request_key"], evidence_id=evidence_id)
            self.store.emit(
                conn,
                run_id,
                "dispatch_evidence",
                hub_id=record["hub_id"],
                data={
                    "request_key": record["request_key"],
                    "evidence_id": evidence_id,
                    "status": "unverified" if record["state"] == "interrupted" else "failed",
                    "error": record.get("error"),
                },
            )

    # ---------------------------------------------------------------- exploring

    def _tick_exploring(self, run: dict[str, Any]) -> None:
        run_id = run["run_id"]
        hubs = self.store.hubs(run_id)
        drafted = [hub for hub in hubs if hub["submitted_first_draft"]]
        pending = [
            hub
            for hub in hubs
            if not hub["submitted_first_draft"]
            and hub["status"] not in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}
        ]
        for hub in pending:
            if self._is_busy(run_id, hub["hub_id"]):
                continue
            if hub["rounds_completed"] > 0 or hub["status"] in {protocol.HUB_IDLE}:
                continue
            self._launch_explore(run, hub)
        deadline = self._explore_deadline(run)
        ready = len(drafted) == len(hubs)
        expired = not adaptive(run) and _utcnow() > deadline
        if ready or expired or not pending:
            self._open_exchange(run, drafted, pending, expired)

    def _explore_deadline(self, run: dict[str, Any]) -> _dt.datetime:
        created = _parse_ts(run["created_at"]) or _utcnow()
        seconds = float(run["limits"].get("first_draft_deadline_seconds") or 90)
        return created + _dt.timedelta(seconds=seconds)

    def _launch_explore(self, run: dict[str, Any], hub: dict[str, Any]) -> None:
        prompt = prompts.explore_prompt(
            run, hub, run["limits"], tooling=self._tooling(run, hub)
        )
        self._launch_turn(
            run, hub, purpose="explore", prompt=prompt, cards=[], round_index=0
        )

    def _open_exchange(
        self,
        run: dict[str, Any],
        drafted: Sequence[dict[str, Any]],
        pending: Sequence[dict[str, Any]],
        expired: bool,
    ) -> None:
        run_id = run["run_id"]
        hub_ids = self._hub_ids(run)
        missing = [hub["hub_id"] for hub in pending]
        with self.store.tx() as conn:
            queued = self.store.open_deliveries(conn, run_id, hub_ids)
            self.store.set_phase(
                conn,
                run_id,
                protocol.PHASE_EXCHANGING,
                reason="first exchange opened",
                extra={
                    "drafted": [hub["hub_id"] for hub in drafted],
                    "missing": missing,
                    "deadline_expired": expired,
                    "queued_deliveries": queued,
                },
            )
            for hub in pending:
                detail = dict(hub.get("detail") or {})
                detail["draft_missing"] = True
                if hub["status"] == protocol.HUB_PENDING:
                    detail["reason"] = "no submission before the first-draft deadline"
                self.store.update_hub(conn, run_id, hub["hub_id"], detail=detail)

    # ---------------------------------------------------------------- exchanging

    def _plan_validity(self, run_id: str, plan: dict[str, Any]) -> dict[str, Any]:
        """Is this plan still approvable, and if not, why not.

        A plan stays valid while every candidate version it adopts is still the
        current version of that candidate, and it has no proven hard-constraint
        violation. Writing a competing plan does not invalidate it.
        """
        if plan["body"].get("workflow") == "branched":
            body = plan["body"]
            reasons = list(body["blocking_failures"])
            if not body["approval_ready"] and not reasons:
                reasons.append("当前卷宗没有可签发的任务")
            current = self.store.run(run_id)
            if (body["docket"]["constraints"] != current["constraints"]
                    or body["docket"].get("goal") != current["limits"].get("goal")):
                reasons.append("目标或硬约束已更新")
            return {"valid": not reasons, "approval_ready": not reasons, "reasons": reasons,
                    "blocking_failures": reasons, "stale_items": [], "hard_constraint_violations": []}
        latest = self.store.latest_proposal_versions(run_id)
        stale: list[dict[str, Any]] = []
        for item in plan["body"].get("items") or []:
            current = latest.get(item["proposal_id"])
            if current is None:
                stale.append(
                    {"proposal_id": item["proposal_id"], "cited": item["version"],
                     "current": None, "reason": "candidate missing"}
                )
            elif int(current["version"]) > int(item["version"]):
                stale.append(
                    {"proposal_id": item["proposal_id"], "cited": item["version"],
                     "current": current["version"], "reason": "superseded"}
                )
        blocking = list(plan["body"].get("blocking_failures") or [])
        violations = self._hard_constraint_violations(run_id, plan["body"])
        live_hard = [item for item in self._unresolved_challenges(run_id, plan["body"])
                     if item["changes_judgement"] and item.get("constraint_refs")]
        reasons: list[str] = []
        if stale:
            reasons.append(
                "引用的候选已被修订：" + "、".join(
                    f"{item['proposal_id']} v{item['cited']}→v{item['current']}" for item in stale
                )
            )
        if blocking:
            reasons.append("阻塞项：" + "；".join(str(item) for item in blocking))
        if violations:
            reasons.append("已证实违反硬约束：" + "、".join(
                str(item["evidence_id"]) for item in violations
            ))
        if live_hard:
            reasons.append("未核清的硬约束反例：" + "、".join(item["challenge_id"] for item in live_hard))
        return {
            "valid": not reasons,
            "reasons": reasons,
            "stale_items": stale,
            "blocking_failures": blocking,
            "hard_constraint_violations": violations,
            "approval_ready": not reasons,
        }

    def _valid_plans(self, run_id: str) -> list[dict[str, Any]]:
        out = []
        for plan in self.store.plans(run_id):
            if plan["status"] not in {"candidate", "approved"}:
                continue
            validity = self._plan_validity(run_id, plan)
            if validity["valid"]:
                out.append({**plan, "validity": validity})
        return out

    def _candidate_plans(self, run_id: str) -> list[dict[str, Any]]:
        """Plans the owner can look at, approvable or not.

        A plan with blocking verifier findings is still presented: the owner
        must be able to read why it cannot be approved. Only plans citing a
        superseded candidate are retired, because they no longer describe the
        current discussion.
        """
        return [item for item in self.store.plans(run_id) if item["status"] == "candidate"]

    @staticmethod
    def _is_grace_worthy_message(item: dict[str, Any]) -> bool:
        kind = item.get("kind")
        payload = item.get("payload") or {}
        if kind == "challenge" and payload.get("changes_judgement") is True:
            return True
        if (
            kind == "evidence"
            and payload.get("challenge_id")
            and payload.get("status") in {"verified", "failed"}
        ):
            return True
        if kind == "operator_constraint":
            return True
        return False

    def _tick_exchanging(self, run: dict[str, Any]) -> None:
        run_id = run["run_id"]
        hubs = self.store.hubs(run_id)
        candidates = self._candidate_plans(run_id)
        if candidates and not self._has_unread_verification(run):
            if self._busy_count(run_id):
                return
            newest = candidates[-1]
            known = {item["evidence_id"] for item in newest["body"].get("evidence") or []}
            if any(item["evidence_id"] not in known and item["status"] in {"verified", "failed"}
                   and (item.get("detail") or {}).get("challenge_id") for item in self.store.evidence_list(run_id)):
                self._maybe_synthesize(run, refresh=True)
                if self._busy_count(run_id):
                    return
            self._enter_awaiting_approval(run, candidates[0])
            return
        is_fast_select = branched(run) and (run.get("limits") or {}).get("deliberation_mode") == "fast_select"
        round_limit = round_cap(run)
        if is_fast_select:
            round_limit = min(round_limit, 2) if round_limit is not None else 2
        for hub in hubs:
            if hub["status"] in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}:
                continue
            if self._is_busy(run_id, hub["hub_id"]):
                continue
            queued = self.store.queued_deliveries(run_id, hub["hub_id"])
            if not queued:
                continue
            report, cards, _ = self._select_deliveries(run, hub)
            if not report.deliver:
                # Everything would be pruned: record the decisions without
                # spending a model round on a no-op turn.
                self._park_skipped(run, hub, report)
                continue
            if round_limit is not None and hub["rounds_completed"] >= round_limit:
                grace_used = int((hub.get("detail") or {}).get("round_limit_grace") or 0)
                if is_fast_select:
                    has_critical = False
                    for card in cards:
                        if card.get("kind") == "evidence":
                            pl = card.get("payload") or {}
                            ev_id = pl.get("evidence_id")
                            if ev_id and pl.get("status") in {"verified", "failed"}:
                                ev_rec = self.store.evidence(run_id, str(ev_id)) or {}
                                if ev_rec.get("hub_id") == hub["hub_id"] and ev_rec.get("source_kind") in {"dispatch", "verifier"}:
                                    has_critical = True
                                    break
                else:
                    has_critical = any(self._is_grace_worthy_message(card) for card in cards)
                if not has_critical or grace_used >= 1:
                    # Bound the conversation cost: record pruning skips with their
                    # true reasons and park remaining deliverable items under round_limit.
                    park_reason = "fast_select_cap" if is_fast_select else "round_limit"
                    with self.store.tx() as conn:
                        if report.skipped:
                            for decision in report.skipped:
                                self.store.mark_skipped(
                                    conn,
                                    message_id=decision.message_id,
                                    hub_id=hub["hub_id"],
                                    reason=decision.reason,
                                    card=decision.card,
                                    delivered_chars=decision.delivered_chars,
                                )
                            skipped_dicts = [decision.as_dict() for decision in report.skipped]
                            skipped_chars = sum(d.full_chars for d in report.skipped)
                            self.store.emit(
                                conn,
                                run_id,
                                "pruning",
                                hub_id=hub["hub_id"],
                                data={
                                    "hub_id": hub["hub_id"],
                                    "full_chars": skipped_chars,
                                    "delivered_chars": 0,
                                    "delivered": [],
                                    "skipped": skipped_dicts,
                                    "decisions": skipped_dicts,
                                    "baseline_full_chars": skipped_chars,
                                    "no_turn": True,
                                },
                            )
                        parked_decisions = [*report.deliver, *getattr(report, "deferred", ())]
                        for decision in parked_decisions:
                            self.store.mark_skipped(
                                conn,
                                message_id=decision.message_id,
                                hub_id=hub["hub_id"],
                                reason=park_reason,
                            )
                        self.store.emit(
                            conn,
                            run_id,
                            "fast_select_cap_reached" if is_fast_select else "round_limit_reached",
                            hub_id=hub["hub_id"],
                            data={"rounds": hub["rounds_completed"], "parked": len(parked_decisions)},
                        )
                    continue
                with self.store.tx() as conn:
                    fresh_hub = self.store.hub(run_id, hub["hub_id"])
                    detail = dict(fresh_hub.get("detail") or {})
                    grace_now = int(detail.get("round_limit_grace") or 0)
                    if grace_now >= 1:
                        continue
                    detail["round_limit_grace"] = grace_now + 1
                    self.store.update_hub(conn, run_id, hub["hub_id"], detail=detail)
                    self.store.emit(
                        conn,
                        run_id,
                        "round_limit_grace_granted",
                        hub_id=hub["hub_id"],
                        data={"rounds": fresh_hub["rounds_completed"], "grace_round": grace_now + 1},
                    )
                hub = self.store.hub(run_id, hub["hub_id"])
            self._launch_exchange(run, hub, report=report, cards=cards)
        if branched(run):
            self._start_branch_ballot(run)
        else:
            self._maybe_synthesize(run)

    def _has_unread_verification(self, run: dict) -> bool:
        run_id = run["run_id"]
        limit = round_cap(run)
        for hub in self.store.hubs(run_id):
            if hub["status"] in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}:
                continue
            grace_used = int((hub.get("detail") or {}).get("round_limit_grace") or 0)
            if limit is not None and hub["rounds_completed"] >= limit and grace_used >= 1:
                continue
            for message in self.store.queued_deliveries(run_id, hub["hub_id"]):
                payload = message["payload"]
                if (message["kind"] == "evidence" and payload.get("status") in {"verified", "failed"} and payload.get("challenge_id")):
                    return True
        return False

    def _park_skipped(self, run: dict[str, Any], hub: dict[str, Any], report) -> None:
        if not report.decisions:
            return
        with self.store.tx() as conn:
            for decision in report.skipped:
                self.store.mark_skipped(
                    conn,
                    message_id=decision.message_id,
                    hub_id=hub["hub_id"],
                    reason=decision.reason,
                    card=decision.card,
                    delivered_chars=decision.delivered_chars,
                )
            self.store.emit(
                conn,
                run["run_id"],
                "pruning",
                hub_id=hub["hub_id"],
                data={
                    **report.as_dict(),
                    "baseline_full_chars": sum(
                        decision.full_chars for decision in report.decisions
                    ),
                    "no_turn": True,
                },
            )

    def _citation_counts(self, run_id: str) -> dict[str, int]:
        citers_by_target: dict[str, set[str]] = {}
        for msg in self.store.messages(run_id, limit=-1):
            author = str(msg.get("from_hub") or "")
            if not author:
                continue
            pl = msg.get("payload") if isinstance(msg.get("payload"), dict) else {}
            refs: set[str] = set()
            for key in ("evidence_ids", "cites", "carries_challenges"):
                for ref in pl.get(key) or []:
                    if isinstance(ref, str) and ref:
                        refs.add(ref.split("@", 1)[0].split(" ", 1)[0])
            for claim in pl.get("claims") or []:
                if isinstance(claim, dict):
                    for ref in claim.get("evidence_ids") or []:
                        if isinstance(ref, str) and ref:
                            refs.add(ref.split("@", 1)[0].split(" ", 1)[0])
            for vote in pl.get("votes") or []:
                if isinstance(vote, dict):
                    for ref in vote.get("evidence_ids") or []:
                        if isinstance(ref, str) and ref:
                            refs.add(ref.split("@", 1)[0].split(" ", 1)[0])
            for single_key in ("target", "about", "proposal_id"):
                val = pl.get(single_key)
                if isinstance(val, str) and val and msg.get("kind") != "proposal":
                    refs.add(val.split("@", 1)[0].split(" ", 1)[0])
            for ref in refs:
                citers_by_target.setdefault(ref, set()).add(author)
        return {target: len(authors) for target, authors in citers_by_target.items()}

    def _write_seat_evidence_index(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        codec: Any,
        citation_counts: dict[str, int],
    ) -> str | None:
        workdir = hub.get("workdir")
        if not workdir:
            return None
        run_id = run["run_id"]
        isolated = run.get("phase") == protocol.PHASE_EXPLORING or not hub.get("submitted_first_draft")
        proposals_out: list[dict[str, Any]] = []
        for prop in self.store.proposals(run_id):
            if isolated and prop.get("hub_id") != hub["hub_id"]:
                continue
            raw_pid = str(prop["proposal_id"])
            shown_pid = codec.mask_proposal_id(raw_pid) if codec is not None else raw_pid
            ver = int(prop["version"])
            entry: dict[str, Any] = {
                "id": shown_pid,
                "ref": f"{shown_pid}@{ver}",
                "type": "proposal",
                "version": ver,
                "status": prop.get("status"),
                "citation_count": int(citation_counts.get(raw_pid, 0)),
                "title": codec.mask_text(str(prop.get("title") or "")) if codec else prop.get("title"),
                "approach": codec.mask_text(str(prop.get("approach") or "")) if codec else prop.get("approach"),
                "assumptions": [
                    codec.mask_text(str(a)) if codec else str(a) for a in (prop.get("assumptions") or [])
                ],
                "verification": codec.mask_text(str(prop.get("verification") or "")) if codec else prop.get("verification"),
                "evidence_ids": [
                    codec.mask_proposal_id(str(e)) if codec else str(e) for e in (prop.get("evidence_ids") or [])
                ],
            }
            if codec is None and prop.get("hub_id"):
                entry["hub_id"] = prop["hub_id"]
            proposals_out.append(entry)

        evidence_out: list[dict[str, Any]] = []
        for ev in self.store.evidence_list(run_id, limit=-1):
            if isolated and ev.get("hub_id") not in {None, hub["hub_id"]}:
                continue
            ev_id = str(ev["evidence_id"])
            snippet = ""
            ev_path = ev.get("path")
            if ev_path:
                try:
                    raw_bytes = pathlib.Path(ev_path).read_bytes()
                    exp = ev.get("sha256") or ""
                    if not (len(exp) == 64 and hashlib.sha256(raw_bytes).hexdigest() != exp):
                        snippet = raw_bytes.decode("utf-8", errors="replace")[:2400]
                except OSError:
                    snippet = ""
            if not snippet:
                snippet = str(ev.get("summary") or "")
            if codec is not None:
                snippet = codec.mask_text(snippet)
            raw_target = ev.get("target_proposal_id")
            shown_target = (
                codec.mask_proposal_id(str(raw_target))
                if (codec is not None and raw_target)
                else raw_target
            )
            detail = ev.get("detail") or {}
            numbers = list(ev.get("numbers") or [])
            if detail.get("numbers") and str(detail["numbers"]) not in numbers:
                numbers.append(str(detail["numbers"]))
            ev_entry: dict[str, Any] = {
                "id": ev_id,
                "ref": ev_id,
                "type": "evidence",
                "status": ev.get("status"),
                "source_kind": ev.get("source_kind"),
                "citation_count": int(citation_counts.get(ev_id, 0)),
                "summary": codec.mask_text(str(ev.get("summary") or "")) if codec else ev.get("summary"),
                "conditions": codec.mask_text(str(ev.get("conditions") or "")) if codec else ev.get("conditions"),
                "numbers": numbers,
                "target": shown_target,
                "target_version": ev.get("target_version"),
                "sha256": ev.get("sha256"),
                "excerpt": snippet,
            }
            evidence_out.append(ev_entry)

        snapshot = {
            "run_id": run_id,
            "phase": run.get("phase"),
            "blind": codec is not None,
            "proposals": proposals_out,
            "evidence": evidence_out,
        }
        ctx_dir = pathlib.Path(workdir) / ".multi_hub_context"
        try:
            ctx_dir.mkdir(parents=True, exist_ok=True)
            tmp_file = ctx_dir / "index.json.tmp"
            target_file = ctx_dir / "index.json"
            tmp_file.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp_file, target_file)
            return ".multi_hub_context/index.json"
        except OSError:
            return None

    def _launch_exchange(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        *,
        report=None,
        cards: Sequence[dict[str, Any]] | None = None,
    ) -> None:
        if report is None or cards is None:
            report, cards, _ = self._select_deliveries(run, hub)
        if not report.deliver:
            self._park_skipped(run, hub, report)
            return
        codec = self._blind_codec(run, hub["hub_id"])
        citations = self._citation_counts(run["run_id"])
        index_rel = self._write_seat_evidence_index(run, hub, codec, citations)
        tooling = self._tooling(run, hub)
        if index_rel:
            tooling = {**tooling, "evidence_index": index_rel}
        proposal_ids = [
            f"{item['proposal_id']} v{item['version']}"
            for item in self._candidate_cards(run)
        ]
        prompt = prompts.exchange_prompt(
            run,
            hub,
            run["limits"],
            cards=cards,
            phase=run["phase"],
            candidate_ids=proposal_ids,
            unresolved=[],
            tooling=tooling,
            blind_codec=codec,
        )
        self._launch_turn(
            run,
            hub,
            purpose="exchange",
            prompt=prompt,
            cards=cards,
            round_index=hub["rounds_completed"],
            report=report,
        )

    def _candidate_cards(self, run: dict[str, Any]) -> list[dict[str, Any]]:
        latest = self.store.latest_proposal_versions(run["run_id"])
        return [latest[key] for key in sorted(latest)]

    def _select_deliveries(self, run: dict[str, Any], hub: dict[str, Any]):
        run_id = run["run_id"]
        queued = self.store.queued_deliveries(run_id, hub["hub_id"])
        processed = self.store.delivered_messages(run_id, hub["hub_id"])
        processed_keys = {
            notification_key(item) for item in processed if item.get("message_id")
        }
        seen = {item["message_id"] for item in processed}
        max_msg = self._limits(run).get("max_messages_per_turn")
        max_deliver = int(max_msg) if isinstance(max_msg, int) and max_msg > 0 else None
        # Deliberation is intentionally visible to all seats (3-5 hubs); pruning
        # keeps deduplication, noise filtering, citation-ranked priority and budget deferral.
        report = prune_for_hub(
            hub["hub_id"],
            queued,
            processed_keys=processed_keys,
            subscriptions=(),
            seen_message_ids=seen,
            citation_counts=self._citation_counts(run_id),
            max_deliver=max_deliver,
        )
        queued_by_id = {item["message_id"]: item for item in queued}
        cards: list[dict[str, Any]] = []
        for decision in report.deliver:
            item = dict(queued_by_id[decision.message_id])
            item["decision_changing"] = decision.reason == "decision_changing"
            item["skip_reason"] = None
            cards.append(item)
        return report, cards, queued_by_id

    def _enter_awaiting_approval(self, run: dict[str, Any], plan: dict[str, Any]) -> None:
        run_id = run["run_id"]
        if run["phase"] == protocol.PHASE_AWAITING_APPROVAL:
            return
        if plan["status"] != "candidate":
            return
        with self.store.tx() as conn:
            self.store.set_phase(
                conn,
                run_id,
                protocol.PHASE_AWAITING_APPROVAL,
                reason="plan ready for owner approval",
                extra={
                    "plan_id": plan["plan_id"],
                    "version": plan["version"],
                    "plan_sha256": plan["sha256"],
                    "blocking_failures": plan["body"].get("blocking_failures") or [],
                },
            )
            parked = 0
            for hub in self.store.hubs(run_id):
                for item in self.store.queued_deliveries(run_id, hub["hub_id"]):
                    self.store.mark_skipped(
                        conn,
                        message_id=item["message_id"],
                        hub_id=hub["hub_id"],
                        reason="awaiting_approval",
                    )
                    parked += 1
            if parked:
                self.store.emit(
                    conn,
                    run_id,
                    "delivery_parked",
                    data={"reason": "awaiting_approval", "parked": parked},
                )
        self.store.emit_now(
            run_id,
            "approval_requested",
            data={
                "plan_id": plan["plan_id"],
                "version": plan["version"],
                "plan_sha256": plan["sha256"],
                "unresolved": plan["body"].get("unresolved") or [],
            },
        )

    # ------------------------------------------------------------------- turns

    def _launch_turn(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        *,
        purpose: str,
        prompt: str,
        cards: Sequence[dict[str, Any]],
        round_index: int,
        report=None,
    ) -> bool:
        run_id = run["run_id"]
        if adaptive(run) and purpose != "vote":
            stage_reference(run, pathlib.Path(hub["workdir"]))
        with self._lock:
            if (run_id, hub["hub_id"]) in self._busy:
                return False
            self._busy.add((run_id, hub["hub_id"]))
        turn_id: str | None = None
        try:
            from .protocol import text_sha256

            delivered_chars = {}
            if report is not None:
                delivered_chars = {
                    decision.message_id: decision.delivered_chars for decision in report.deliver
                }
            with self.store.tx() as conn:
                fresh_run = self.store.run_or_none(run_id)
                if (
                    fresh_run is None
                    or fresh_run["cancel_requested"]
                    or fresh_run["phase"] in protocol.TERMINAL_PHASES
                ):
                    self._set_busy(run_id, hub["hub_id"], False)
                    return False
                current_hub = self.store.hub(run_id, hub["hub_id"])
                if (current_hub["rounds_completed"] != hub["rounds_completed"] or conn.execute(
                    "SELECT 1 FROM turns WHERE run_id=? AND state='running' AND "
                    "(hub_id=? OR (purpose='synthesize' AND ?='synthesize')) LIMIT 1",
                    (run_id, hub["hub_id"], purpose),
                ).fetchone()):
                    self._set_busy(run_id, hub["hub_id"], False)
                    return False
                turn_id = self.store.create_turn(
                    conn,
                    run_id=run_id,
                    hub_id=hub["hub_id"],
                    purpose=purpose,
                    route=hub["route"],
                    input_message_ids=[item["message_id"] for item in cards],
                    input_chars=len(prompt),
                    prompt_sha256=text_sha256(prompt),
                )
                if report is not None:
                    self.store.mark_delivered(
                        conn,
                        message_ids=[decision.message_id for decision in report.deliver],
                        hub_id=hub["hub_id"],
                        turn_id=turn_id,
                        delivered_chars=delivered_chars,
                    )
                    for decision in report.skipped:
                        self.store.mark_skipped(
                            conn,
                            message_id=decision.message_id,
                            hub_id=hub["hub_id"],
                            reason=decision.reason,
                            card=decision.card,
                            delivered_chars=decision.delivered_chars,
                        )
                    self.store.emit(
                        conn,
                        run_id,
                        "pruning",
                        hub_id=hub["hub_id"],
                        data={
                            **report.as_dict(),
                            "baseline_full_chars": sum(
                                decision.full_chars for decision in report.decisions
                            ),
                            "turn_id": turn_id,
                        },
                    )
                self.store.update_hub(
                    conn,
                    run_id,
                    hub["hub_id"],
                    status=protocol.HUB_RUNNING,
                    detail={**(current_hub.get("detail") or {}), "turn_id": turn_id, "purpose": purpose},
                )
                self.store.emit(
                    conn,
                    run_id,
                    "hub_turn_started",
                    hub_id=hub["hub_id"],
                    data={
                        "turn_id": turn_id,
                        "purpose": purpose,
                        "messages": [item["message_id"] for item in cards],
                        "input_chars": len(prompt),
                        "route": hub["route"],
                        "session_id": hub["session_id"],
                    },
                )
            prompt_dir = self.run_dir(run_id) / "logs" / "prompts"
            prompt_dir.mkdir(parents=True, exist_ok=True)
            (prompt_dir / f"{turn_id}.prompt.txt").write_text(prompt, encoding="utf-8")
            self._pool.submit(
                self._worker,
                run,
                hub,
                turn_id,
                purpose,
                prompt,
                cards,
                round_index,
            )
            return True
        except Exception as exc:
            if turn_id is not None:
                try:
                    with self.store.tx() as conn:
                        fresh_turn = self.store.turn(turn_id)
                        if fresh_turn is not None and fresh_turn["state"] == "running":
                            self.store.finish_turn(
                                conn,
                                turn_id,
                                state="failed",
                                error=f"launch failed: {exc}"[:1000],
                            )
                            self.store.requeue_deliveries_for_turn(conn, turn_id)
                            fresh_hub = self.store.hub_or_none(run_id, hub["hub_id"])
                            if fresh_hub is not None and fresh_hub["status"] == protocol.HUB_RUNNING:
                                restored = (
                                    protocol.HUB_IDLE
                                    if fresh_hub["submitted_first_draft"]
                                    else protocol.HUB_PENDING
                                )
                                self.store.update_hub(
                                    conn,
                                    run_id,
                                    hub["hub_id"],
                                    status=restored,
                                )
                except Exception:
                    pass
            with self._lock:
                self._busy.discard((run_id, hub["hub_id"]))
                if purpose == "synthesize":
                    self._synth_inflight.discard(run_id)
            raise

    def _worker(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        turn_id: str,
        purpose: str,
        prompt: str,
        cards: Sequence[dict[str, Any]],
        round_index: int,
    ) -> None:
        run_id = run["run_id"]
        hub_id = hub["hub_id"]
        try:
            self._run_turn(run, hub, turn_id, purpose, prompt, cards, round_index)
        except Exception:
            detail = traceback.format_exc()
            self._record_turn_failure(
                run_id,
                hub_id,
                turn_id,
                kind="internal",
                error=detail[-2000:],
            )
        finally:
            self._set_busy(run_id, hub_id, False)
            if purpose == "synthesize":
                with self._lock:
                    self._synth_inflight.discard(run_id)
            self.store.close_thread()

    def _run_turn(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        turn_id: str,
        purpose: str,
        prompt: str,
        cards: Sequence[dict[str, Any]],
        round_index: int,
    ) -> None:
        run_id = run["run_id"]
        hub_id = hub["hub_id"]
        adapter = self._adapter(run, hub)
        timeout = turn_timeout(run)
        context = {
            "cards": [
                {"message_id": item["message_id"], "kind": item["kind"],
                 "from_hub": item["from_hub"], "payload": item["payload"]}
                for item in cards
            ],
            "proposals": {
                item["proposal_id"]: item["version"] for item in self._candidate_cards(run)
            },
            "phase": run["phase"],
            "purpose": purpose,
            "workflow": run["limits"].get("workflow"),
        }
        if purpose == "vote":
            context["docket"] = self._branch_docket(run_id)
        progress_state: dict[str, Any] = {
            "last_emit": 0.0,
            "last_phase": None,
            "last_tool": None,
            "last_thinking": "",
            "last_model": None,
        }
        turn_thread = threading.current_thread()

        def _compact_progress(raw: dict[str, Any]) -> dict[str, Any]:
            cleaned = dict(raw)
            if "thinking_excerpt" in cleaned and cleaned["thinking_excerpt"] is not None:
                cleaned["thinking_excerpt"] = str(cleaned["thinking_excerpt"])[:240]
            if isinstance(cleaned.get("tool_steps"), list):
                cleaned["tool_steps"] = [
                    {
                        k: v
                        for k, v in step.items()
                        if k in {"tool", "target", "status"} and v is not None
                    }
                    for step in cleaned["tool_steps"][-20:]
                    if isinstance(step, dict)
                ]
            return cleaned

        def on_progress(state: dict[str, Any]) -> None:
            """Persist live turn progress and push a throttled event."""
            now = time.time()
            state = _compact_progress(state)
            phase = state.get("phase")
            thinking = str(state.get("thinking_excerpt") or "")
            tool_steps = state.get("tool_steps") or []
            eff_model = state.get("effective_model")
            sig = (
                phase,
                state.get("steps"),
                state.get("tool_calls"),
                state.get("last_tool"),
                state.get("text_chars"),
                thinking[:80],
                len(tool_steps),
            )
            with self._lock:
                prev = self._turn_activity.get((run_id, turn_id))
                if prev is None or prev[0] != sig:
                    self._turn_activity[(run_id, turn_id)] = (sig, time.monotonic())
            meaningful_change = (
                phase != progress_state["last_phase"]
                or (state.get("last_tool") and state.get("last_tool") != progress_state["last_tool"])
                or (eff_model and eff_model != progress_state["last_model"])
            )
            thinking_changed = bool(thinking and thinking != progress_state["last_thinking"])
            milestone = meaningful_change or (
                (now - progress_state["last_emit"]) >= (1.5 if thinking_changed else 1.0)
            )
            state = {**state, "updated_at": now_iso()}
            try:
                with self.store.tx() as conn:
                    self.store.update_turn_progress(conn, turn_id, state)
                    pid_val = state.get("pid")
                    if pid_val and progress_state.get("pid_written") != int(pid_val):
                        self.store.set_turn_pid(conn, turn_id, int(pid_val))
                        progress_state["pid_written"] = int(pid_val)
                    if state.get("session_id"):
                        stored = self.store.hub(run_id, hub_id)["session_id"]
                        if stored != state["session_id"]:
                            self.store.update_hub(conn, run_id, hub_id, session_id=state["session_id"])
                    if milestone:
                        self.store.emit(
                            conn,
                            run_id,
                            "hub_turn_progress",
                            hub_id=hub_id,
                            data={"turn_id": turn_id, **state},
                        )
            except Exception:  # pragma: no cover - progress must never break a turn
                pass
            finally:
                if threading.current_thread() is not turn_thread:
                    self.store.close_thread()
            if milestone:
                progress_state["last_emit"] = now
                progress_state["last_phase"] = phase
                progress_state["last_tool"] = state.get("last_tool")
                progress_state["last_thinking"] = thinking
                progress_state["last_model"] = eff_model

        with self._lock:
            self._turn_activity[(run_id, turn_id)] = (("started", 0, 0, None, 0, "", 0), time.monotonic())

        initial_codec = self._blind_codec(run, hub_id) if purpose in {"exchange", "vote"} else None
        try:
            result = adapter.run(
                TurnRequest(
                    run_id=run_id,
                    hub_id=hub_id,
                    purpose=purpose,
                    prompt=prompt,
                    session_id=hub["session_id"],
                    workdir=hub["workdir"],
                    timeout_seconds=timeout,
                    route=hub["route"],
                    context=context,
                    event_log=self._turn_event_log(run_id, turn_id) if adaptive(run) else None,
                    fallback_prompt=self._fallback_prompt(
                        run, prompt, hub_id=hub_id, purpose=purpose, cards=cards, blind_codec=initial_codec
                    ),
                ),
                on_progress=on_progress,
            )
        except AdapterError as exc:
            if self._is_run_cancelled(run_id):
                self._abort_cancelled_turn(run_id, hub_id, turn_id)
                return
            self._record_turn_failure(run_id, hub_id, turn_id, kind=exc.kind, error=str(exc))
            return
        except Exception:
            if self._is_run_cancelled(run_id):
                self._abort_cancelled_turn(run_id, hub_id, turn_id)
                return
            self._record_turn_failure(
                run_id, hub_id, turn_id, kind="adapter", error=traceback.format_exc()[-2000:]
            )
            return
        finally:
            with self._lock:
                self._turn_activity.pop((run_id, turn_id), None)
                self._silence_warned.discard((run_id, turn_id))

        adapter_name = str((hub.get("route") or {}).get("adapter") or "")
        effective_session_id = result.session_id or hub.get("session_id")
        usage, pending_totals = self._compute_usage_delta(
            run_id, hub_id, adapter_name, effective_session_id, result.usage
        )

        with self._lock:
            stopped = turn_id in self._interrupted_turns
        if stopped:
            # The operator stopped this turn; whatever the model finished with is
            # not committed. The seat stays usable.
            self._record_turn_failure(
                run_id,
                hub_id,
                turn_id,
                kind="interrupted",
                error="interrupted by operator",
                usage=usage,
                usage_totals=pending_totals,
            )
            return
        if self._is_run_cancelled(run_id):
            self._abort_cancelled_turn(
                run_id,
                hub_id,
                turn_id,
                usage=usage,
                raw_output=result.final_text,
                usage_totals=pending_totals,
            )
            return
        if result.session_id:
            with self.store.tx() as conn:
                self.store.set_turn_session(conn, turn_id, result.session_id)
        if result.session_id and result.session_id != hub["session_id"]:
            self.store.emit_now(
                run_id,
                "hub_session",
                hub_id=hub_id,
                data={
                    "session_id": result.session_id,
                    "previous": hub["session_id"],
                    "replaced": result.session_replaced,
                    "notes": result.notes,
                },
            )
            with self.store.tx() as conn:
                self.store.update_hub(conn, run_id, hub_id, session_id=result.session_id)
            hub = dict(hub, session_id=result.session_id)

        self._record_turn_telemetry(run_id, hub_id, turn_id, hub, result)

        if not result.ok:
            self._record_turn_failure(
                run_id,
                hub_id,
                turn_id,
                kind=result.failure_kind or "adapter",
                error=result.error or "adapter returned no output",
                usage=usage,
                stderr=result.stderr,
                usage_totals=pending_totals,
            )
            return

        max_repairs = int(run["limits"].get("max_format_retries") or 2)
        text = result.final_text
        tool_results = list(result.tool_results)
        repair_turn = turn_id
        repairs = 0
        last_error: str | None = None
        last_kind = "invalid_output"
        committed = False
        while True:
            codec = self._blind_codec(run, hub_id) if purpose in {"exchange", "vote"} else None
            try:
                parsed = protocol.parse_hub_output(text)
                if codec is not None:
                    parsed = codec.unmask_actions(parsed)
                if branched(run) and all(action["kind"] == protocol.KIND_SYNTHESIZE for action in parsed):
                    raise protocol.ProtocolError(
                        "the platform compiles this run's docket from ballots; submit a proposal, revision, or no_new_findings"
                    )
            except protocol.ProtocolError as exc:
                last_error = str(exc)
                last_kind = "invalid_output"
                if repairs >= max_repairs:
                    break
                repairs += 1
                with self.store.tx() as conn:
                    conn.execute(
                        "UPDATE turns SET raw_output=?, parse_error=? WHERE turn_id=?",
                        (text, last_error, repair_turn),
                    )
                    self.store.emit(
                        conn,
                        run_id,
                        "hub_format_retry",
                        hub_id=hub_id,
                        data={"turn_id": repair_turn, "attempt": repairs, "error": last_error},
                    )
                if purpose == "vote":
                    contract = prompts.BALLOT_CONTRACT_BLIND if codec is not None else prompts.BALLOT_CONTRACT
                else:
                    contract = prompts.action_contract(run["limits"].get("workflow"), blind=codec is not None)
                shown_err = codec.mask_text(last_error) if codec is not None else last_error
                repair_prompt = prompts.repair_prompt(shown_err, text, contract=contract)
            else:
                try:
                    did_commit = self._commit_turn(
                        run,
                        hub,
                        turn_id,
                        purpose,
                        parsed,
                        text,
                        usage,
                        round_index,
                        usage_totals=pending_totals,
                    )
                    if not did_commit:
                        return
                    committed = True
                    break
                except protocol.ProtocolError as exc:
                    last_error = str(exc)
                    last_kind = "semantic_reject"
                    if repairs >= max_repairs:
                        break
                    repairs += 1
                    repair_prompt = self._semantic_repair_prompt(
                        run, last_error, text, purpose, hub_id=hub_id, cards=cards, blind_codec=codec
                    )
                    self.store.emit_now(
                        run_id,
                        "hub_semantic_retry",
                        hub_id=hub_id,
                        data={"turn_id": repair_turn, "attempt": repairs, "error": last_error},
                    )
            with self._lock:
                stopped = turn_id in self._interrupted_turns
            if stopped:
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind="interrupted",
                    error="interrupted by operator",
                    usage=usage,
                    usage_totals=pending_totals,
                )
                return
            if self._is_run_cancelled(run_id):
                self._abort_cancelled_turn(
                    run_id, hub_id, turn_id, usage=usage, raw_output=text, usage_totals=pending_totals
                )
                return
            with self._lock:
                self._turn_activity[(run_id, turn_id)] = (("repair", 0, 0, None, 0), time.monotonic())
            try:
                repair_result = adapter.run(
                    TurnRequest(
                        run_id=run_id,
                        hub_id=hub_id,
                        purpose="repair",
                        prompt=repair_prompt,
                        session_id=hub["session_id"],
                        workdir=hub["workdir"],
                        timeout_seconds=timeout,
                        route=hub["route"],
                        context=context,
                        event_log=self._turn_event_log(run_id, turn_id) if adaptive(run) else None,
                        fallback_prompt=self._fallback_prompt(
                            run, repair_prompt, hub_id=hub_id, purpose=purpose, cards=cards, blind_codec=codec
                        ),
                    ),
                    on_progress=on_progress,
                )
            except AdapterError as exc:
                if self._is_run_cancelled(run_id):
                    self._abort_cancelled_turn(
                        run_id, hub_id, turn_id, usage=usage, raw_output=text, usage_totals=pending_totals
                    )
                    return
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind=exc.kind,
                    error=str(exc),
                    usage=usage,
                    usage_totals=pending_totals,
                )
                return
            except Exception:
                if self._is_run_cancelled(run_id):
                    self._abort_cancelled_turn(
                        run_id, hub_id, turn_id, usage=usage, raw_output=text, usage_totals=pending_totals
                    )
                    return
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind="adapter",
                    error=traceback.format_exc()[-2000:],
                    usage=usage,
                    usage_totals=pending_totals,
                )
                return
            finally:
                with self._lock:
                    self._turn_activity.pop((run_id, turn_id), None)
                    self._silence_warned.discard((run_id, turn_id))
            repair_sid = repair_result.session_id or hub.get("session_id")
            repair_usage, pending_totals = self._compute_usage_delta(
                run_id,
                hub_id,
                adapter_name,
                repair_sid,
                repair_result.usage,
                pending_totals=pending_totals,
            )
            _merge_usage(usage, repair_usage)
            tool_results.extend(repair_result.tool_results)
            with self._lock:
                stopped = turn_id in self._interrupted_turns
            if stopped:
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind="interrupted",
                    error="interrupted by operator",
                    usage=usage,
                    usage_totals=pending_totals,
                )
                return
            if self._is_run_cancelled(run_id):
                self._abort_cancelled_turn(
                    run_id,
                    hub_id,
                    turn_id,
                    usage=usage,
                    raw_output=repair_result.final_text,
                    usage_totals=pending_totals,
                )
                return
            if repair_result.session_id:
                with self.store.tx() as conn:
                    self.store.set_turn_session(conn, turn_id, repair_result.session_id)
            if repair_result.session_id and repair_result.session_id != hub["session_id"]:
                self.store.emit_now(
                    run_id,
                    "hub_session",
                    hub_id=hub_id,
                    data={
                        "session_id": repair_result.session_id,
                        "previous": hub["session_id"],
                        "replaced": repair_result.session_replaced,
                        "notes": repair_result.notes,
                        "repair": True,
                    },
                )
                with self.store.tx() as conn:
                    self.store.update_hub(
                        conn, run_id, hub_id, session_id=repair_result.session_id
                    )
                hub = dict(hub, session_id=repair_result.session_id)
            self._record_turn_telemetry(run_id, hub_id, turn_id, hub, repair_result)
            if not repair_result.ok:
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind=repair_result.failure_kind or "adapter",
                    error=repair_result.error or "repair turn failed",
                    usage=usage,
                    stderr=repair_result.stderr,
                    usage_totals=pending_totals,
                )
                return
            text = repair_result.final_text
            repair_turn = turn_id

        if self._is_run_cancelled(run_id):
            return

        if tool_results:
            self.store.emit_now(
                run_id, "hub_tool_results", hub_id=hub_id, data={"turn_id": turn_id, "results": tool_results}
            )
            self._check_hub_tool_errors(run, hub_id, turn_id, tool_results)

        if not committed:
            with self._lock:
                stopped = turn_id in self._interrupted_turns
            if stopped:
                self._record_turn_failure(
                    run_id,
                    hub_id,
                    turn_id,
                    kind="interrupted",
                    error="interrupted by operator",
                    usage=usage,
                    usage_totals=pending_totals,
                )
                return
            if self._is_run_cancelled(run_id):
                self._abort_cancelled_turn(
                    run_id, hub_id, turn_id, usage=usage, raw_output=text, usage_totals=pending_totals
                )
                return
            state = "rejected" if last_kind == "semantic_reject" else "invalid_output"
            with self.store.tx() as conn:
                hub_now = self.store.hub_or_none(run_id, hub_id) or {}
                merged_detail = dict(hub_now.get("detail") or {})
                if pending_totals is not None:
                    merged_detail["session_usage_totals"] = pending_totals
                self.store.finish_turn(
                    conn,
                    turn_id,
                    state=state,
                    usage=usage,
                    raw_output=text,
                    parse_error=last_error,
                )
                self.store.requeue_deliveries_for_turn(conn, turn_id)
                self.store.update_hub(
                    conn,
                    run_id,
                    hub_id,
                    status=protocol.HUB_FAILED,
                    failure_kind=last_kind,
                    last_error=last_error,
                    detail=merged_detail,
                )
                self.store.emit(
                    conn,
                    run_id,
                    "hub_turn_failed",
                    hub_id=hub_id,
                    data={
                        "turn_id": turn_id,
                        "kind": last_kind,
                        "error": last_error,
                        "format_retries": repairs,
                        "raw_excerpt": text[:800],
                    },
                )
            return

    def _semantic_repair_prompt(
        self,
        run: dict[str, Any],
        error: str,
        previous: str,
        purpose: str,
        *,
        hub_id: str | None = None,
        cards: Sequence[dict[str, Any]] | None = None,
        blind_codec: Any = None,
    ) -> str:
        run_id = run["run_id"]
        hub_row = self.store.hub_or_none(run_id, hub_id) if hub_id else None
        first_draft_isolated = (
            purpose == "explore"
            or run["phase"] == protocol.PHASE_EXPLORING
            or (hub_row is not None and not hub_row.get("submitted_first_draft"))
        )
        codec = None if first_draft_isolated else (blind_codec or self._blind_codec(run, hub_id))
        if purpose == "vote":
            contract = prompts.BALLOT_CONTRACT_BLIND if codec is not None else prompts.BALLOT_CONTRACT
        else:
            contract = prompts.action_contract(run["limits"].get("workflow"), blind=codec is not None)
        shown_error = codec.mask_text(error) if codec is not None else error
        if first_draft_isolated:
            own_ev = [
                item["evidence_id"]
                for item in self.store.evidence_list(run_id)
                if not hub_id or item.get("created_by") == hub_id
            ][-20:]
            context_lines = [
                "## 语义校验修正（首轮独立探索，仅展示本席材料，请修正后重新输出 JSON）",
                f"平台驳回原因：{shown_error}",
                "本席近期有效证据 ID：" + ("、".join(own_ev) if own_ev else "（暂无）"),
            ]
            return "\n".join(context_lines) + "\n\n" + prompts.repair_prompt(shown_error, previous, contract=contract)

        latest = [f"{item['proposal_id']} v{item['version']}" for item in self._candidate_cards(run)]
        if codec is not None:
            latest = sorted(codec.mask_proposal_id(item) for item in latest)
        evidences = [item["evidence_id"] for item in self.store.evidence_list(run_id)[-20:]]
        challenges = [
            f"{c['challenge_id']}({codec.mask_proposal_id(c['target_proposal_id']) if codec else c['target_proposal_id']} v{c['target_version']})"
            for c in self.store.challenges(run_id)
            if c.get("state") != "resolved"
        ]
        context_lines = [
            "## 语义校验修正（请基于最新状态修正后重新输出 JSON）",
            f"平台驳回原因：{shown_error}",
            "当前有效候选版本：" + ("、".join(latest) if latest else "（暂无）"),
            "近期有效证据 ID：" + ("、".join(evidences) if evidences else "（暂无）"),
            "未结案反例：" + ("、".join(challenges) if challenges else "（暂无）"),
        ]
        if purpose == "vote":
            docket = self._branch_docket(run_id)
            if docket:
                if codec is not None:
                    _, masked_eligible = codec.mask_ballot_packet(
                        docket,
                        [f"{p['proposal_id']}@{p['version']}" for p in docket["proposals"] if p["eligible"]],
                    )
                    eligible = masked_eligible
                else:
                    eligible = [f"{p['proposal_id']}@{p['version']}" for p in docket["proposals"] if p["eligible"]]
                context_lines.append(f"当前卷宗 SHA-256：{docket['sha256']}；可投票版本：{', '.join(eligible)}")
        return "\n".join(context_lines) + "\n\n" + prompts.repair_prompt(shown_error, previous, contract=contract)

    def _check_hub_tool_errors(
        self, run: dict[str, Any], hub_id: str, turn_id: str, tool_results: Sequence[dict[str, Any]]
    ) -> None:
        threshold = int(self._limits(run).get("repeat_tool_warning") or 3)
        streak = 0
        last_tool: str | None = None
        for entry in tool_results:
            if entry.get("status") == "error":
                name = str(entry.get("tool") or "tool")
                if name == last_tool:
                    streak += 1
                else:
                    last_tool = name
                    streak = 1
                if streak >= threshold:
                    self.store.emit_now(
                        run["run_id"],
                        "stall_warning",
                        hub_id=hub_id,
                        data={
                            "turn_id": turn_id,
                            "kind": "repeated_tool_error",
                            "tool": name,
                            "repeats": streak,
                        },
                    )
                    return
            else:
                streak = 0
                last_tool = None

    def _record_turn_telemetry(
        self,
        run_id: str,
        hub_id: str,
        turn_id: str,
        hub: dict[str, Any],
        result: TurnResult,
    ) -> None:
        """Persist compact turn trajectory and audit effective model/effort against request."""
        from .model_catalog import check_effective_model

        existing_turn = self.store.turn(turn_id) or {}
        progress = dict(existing_turn.get("progress") or {})
        if result.thinking_excerpt:
            progress["thinking_excerpt"] = str(result.thinking_excerpt)[:240]
        if result.tool_steps:
            progress["tool_steps"] = [
                {k: v for k, v in step.items() if k in {"tool", "target", "status"} and v is not None}
                for step in result.tool_steps[-20:]
                if isinstance(step, dict)
            ]
        if result.effective_model:
            progress["effective_model"] = result.effective_model
            if result.effective_effort:
                progress["effective_effort"] = result.effective_effort
            else:
                progress.pop("effective_effort", None)
        elif result.effective_effort:
            progress["effective_effort"] = result.effective_effort
        if result.session_replaced:
            progress["session_replaced"] = True
        progress["phase"] = "finished"
        progress["elapsed_ms"] = result.elapsed_ms
        progress["tool_calls"] = max(int(progress.get("tool_calls") or 0), len(result.tool_results or []))
        progress["updated_at"] = now_iso()

        mismatch = check_effective_model(hub.get("route") or {}, result.effective_model, result.effective_effort)
        with self.store.tx() as conn:
            self.store.update_turn_progress(conn, turn_id, progress)
            fresh_hub = self.store.hub(run_id, hub_id)
            detail = dict((fresh_hub or {}).get("detail") or {})
            detail_changed = False
            if result.effective_model:
                detail["effective_model"] = result.effective_model
                if result.effective_effort:
                    detail["effective_effort"] = result.effective_effort
                else:
                    detail.pop("effective_effort", None)
                detail_changed = True
            elif result.effective_effort:
                detail["effective_effort"] = result.effective_effort
                detail_changed = True
            if mismatch is not None:
                detail["model_mismatch"] = mismatch
                detail_changed = True
                self.store.emit(
                    conn,
                    run_id,
                    "model_mismatch_warning",
                    hub_id=hub_id,
                    data={"turn_id": turn_id, **mismatch},
                )
            elif (result.effective_model or result.effective_effort) and detail.get("model_mismatch"):
                detail.pop("model_mismatch", None)
                detail_changed = True
            if detail_changed:
                self.store.update_hub(conn, run_id, hub_id, detail=detail)

    def _fallback_prompt(
        self,
        run: dict[str, Any],
        prompt: str,
        *,
        hub_id: str | None = None,
        purpose: str | None = None,
        cards: Sequence[dict[str, Any]] | None = None,
        blind_codec: Any = None,
    ) -> str:
        """High-density structured state snapshot scoped to the seat's turn purpose and delivery visibility."""
        from .branch_workflow import proposal_ref

        run_id = run.get("run_id")
        sections: list[str] = [prompt, "", prompts.task_block(run)]
        if run_id and getattr(self, "store", None) is not None:
            try:
                hub = self.store.hub_or_none(run_id, hub_id) if hub_id else None
                phase = run.get("phase")
                first_draft_isolated = (
                    purpose == "explore"
                    or phase == protocol.PHASE_EXPLORING
                    or (hub is not None and not hub.get("submitted_first_draft"))
                )
                docket = (
                    self._branch_docket(run_id)
                    if (not first_draft_isolated and hasattr(self, "_branch_docket"))
                    else None
                )
                voting_mode = (
                    not first_draft_isolated
                    and docket is not None
                    and (purpose == "vote" or phase == protocol.PHASE_VOTING)
                )
                snapshot_lines: list[str] = ["## 会话无损恢复 · 结构化状态快照"]
                own: list[dict[str, Any]] = []
                peers: list[dict[str, Any]] = []
                challenges: list[dict[str, Any]] = []
                evidences: list[dict[str, Any]] = []
                latest_plan = None

                if first_draft_isolated:
                    # Round-1 / pre-draft strict isolation: only this seat's own materials are visible.
                    if hub_id:
                        latest_props = self.store.latest_proposal_versions(run_id)
                        own = [p for p in latest_props.values() if p.get("hub_id") == hub_id]
                        evidences = [
                            ev for ev in self.store.evidence_list(run_id) if ev.get("hub_id") == hub_id
                        ]
                elif voting_mode and docket is not None:
                    eligible_props = [p for p in (docket.get("proposals") or []) if p.get("eligible")]
                    if hub_id:
                        own = [p for p in eligible_props if p.get("hub_id") == hub_id]
                        peers = [p for p in eligible_props if p.get("hub_id") != hub_id]
                    else:
                        peers = eligible_props
                    evidences = list(docket.get("evidence") or [])
                elif purpose == "synthesize" or not hub_id:
                    latest_props = self.store.latest_proposal_versions(run_id)
                    if hub_id:
                        own = [p for p in latest_props.values() if p.get("hub_id") == hub_id]
                        peers = [p for p in latest_props.values() if p.get("hub_id") != hub_id]
                    else:
                        peers = list(latest_props.values())
                    challenges = self.store.challenges(run_id)
                    evidences = self.store.evidence_list(run_id)
                    latest_plan = self.store.latest_plan(run_id)
                else:
                    # Post-draft seat turn: respect actual delivery visibility (delivered/processed + current turn cards).
                    delivered = [
                        m
                        for m in self.store.delivered_messages(run_id, hub_id)
                        if m.get("delivery_state") in {"delivered", "processed"}
                    ]
                    visible_msgs = list(delivered) + [dict(c) for c in (cards or []) if isinstance(c, dict)]
                    seen_msg_ids = {m["message_id"] for m in visible_msgs if m.get("message_id")}
                    seen_proposal_versions: dict[str, int] = {}
                    seen_evidence_ids: set[str] = set()
                    for m in visible_msgs:
                        pl = m.get("payload") if isinstance(m.get("payload"), dict) else {}
                        kind = m.get("kind")
                        if kind in {"proposal", "revision"} and pl.get("proposal_id"):
                            pid = str(pl["proposal_id"])
                            try:
                                ver = int(pl.get("version") or 1)
                            except (TypeError, ValueError):
                                ver = 1
                            if ver > seen_proposal_versions.get(pid, 0):
                                seen_proposal_versions[pid] = ver
                        if kind == "evidence" and pl.get("evidence_id"):
                            seen_evidence_ids.add(str(pl["evidence_id"]))
                        for ev_id in pl.get("evidence_ids") or []:
                            if ev_id:
                                seen_evidence_ids.add(str(ev_id))

                    latest_props = self.store.latest_proposal_versions(run_id)
                    own = [p for p in latest_props.values() if p.get("hub_id") == hub_id]
                    if seen_proposal_versions:
                        by_ref = {
                            (p["proposal_id"], int(p["version"])): p
                            for p in self.store.proposals(run_id)
                        }
                        for pid, ver in sorted(seen_proposal_versions.items()):
                            matched = by_ref.get((pid, ver))
                            if matched and matched.get("hub_id") != hub_id:
                                peers.append(matched)
                    challenges = [
                        ch
                        for ch in self.store.challenges(run_id)
                        if ch.get("from_hub") == hub_id or ch.get("message_id") in seen_msg_ids
                    ]
                    evidences = [
                        ev
                        for ev in self.store.evidence_list(run_id)
                        if ev.get("hub_id") == hub_id or ev.get("evidence_id") in seen_evidence_ids
                    ]
                    latest_plan = self.store.latest_plan(run_id)

                if own:
                    snapshot_lines.append("### 本席最新提案与立场")
                    for p in own[:8]:
                        title = str(p.get("title") or "").strip()
                        approach = str(p.get("approach") or "")[:360]
                        ev_ids = ", ".join(str(e) for e in (p.get("evidence_ids") or [])[:6])
                        snapshot_lines.append(
                            f"- {p['proposal_id']} v{p['version']} [{p.get('status')}]"
                            + (f" {title}：" if title else "：")
                            + approach
                            + (f"（支撑证据：{ev_ids}）" if ev_ids else "")
                        )
                if peers:
                    snapshot_lines.append("### 他席现行提案摘要")
                    for p in peers[:12]:
                        owner = p.get("hub_id") or p.get("author_hub")
                        title = str(p.get("title") or "").strip()
                        approach = str(p.get("approach") or "")[:240]
                        snapshot_lines.append(
                            f"- {p['proposal_id']} v{p['version']}（{owner} · {p.get('status')}）"
                            + (f" {title}：" if title else "：")
                            + approach
                        )
                if challenges:
                    snapshot_lines.append("### 反例清单（未解与已裁决）")
                    for ch in challenges[-15:]:
                        res = ch.get("resolution") or ch.get("state") or ch.get("status")
                        snapshot_lines.append(
                            f"- {ch['challenge_id']} -> {ch.get('target_proposal_id')} v{ch.get('target_version')} "
                            f"[{res}]：{str(ch.get('claim') or '')[:220]}"
                        )
                if evidences:
                    snapshot_lines.append("### 已登记证据账本")
                    for ev in evidences[-15:]:
                        snapshot_lines.append(
                            f"- {ev['evidence_id']} [{ev.get('status')}]（{ev.get('hub_id') or ev.get('source_kind')}）："
                            f"{str(ev.get('summary') or '')[:220]}"
                            + (f" | 条件：{str(ev.get('conditions') or '')[:100]}" if ev.get("conditions") else "")
                        )
                if docket is not None:
                    docket_sha = str(docket.get("sha256") or "")
                    eligible_refs = sorted(
                        proposal_ref(item)
                        for item in (docket.get("proposals") or [])
                        if item.get("eligible")
                    )
                    snapshot_lines.append(
                        f"### 当前卷宗与表决进度（卷宗 {docket_sha[:12]} · 阶段 {phase}）"
                    )
                    if hub_id and docket_sha:
                        cast_votes: dict[str, dict[str, Any]] = {}
                        for row in self.store.messages(run_id, kinds=("ballot_vote",)):
                            pl = row.get("payload") if isinstance(row.get("payload"), dict) else {}
                            if row.get("from_hub") == hub_id and pl.get("docket_sha256") == docket_sha:
                                for vote in pl.get("votes") or []:
                                    if isinstance(vote, dict) and vote.get("proposal_id") and vote.get("version") is not None:
                                        cast_votes[proposal_ref(vote)] = vote
                        if cast_votes:
                            snapshot_lines.append("#### 本席已投票项")
                            for ref in sorted(cast_votes):
                                vote = cast_votes[ref]
                                ev_str = ", ".join(str(e) for e in (vote.get("evidence_ids") or [])[:6])
                                snapshot_lines.append(
                                    f"- {ref} [{vote.get('verdict')}]：{str(vote.get('reason') or '')[:200]}"
                                    + (f"（证据：{ev_str}）" if ev_str else "")
                                )
                        missing_refs = [ref for ref in eligible_refs if ref not in cast_votes]
                        if missing_refs:
                            snapshot_lines.append(f"- 剩余待投项：{', '.join(missing_refs)}")
                        elif eligible_refs:
                            snapshot_lines.append("- 本席已完成当前卷宗全部待投项")
                if latest_plan:
                    pbody = latest_plan.get("body") or {}
                    if pbody.get("workflow") == "branched":
                        snapshot_lines.append(
                            f"### 当前分支汇总方案（{latest_plan['plan_id']} v{latest_plan['version']} · 阶段 {phase}）"
                        )
                        snapshot_lines.append(
                            f"- 共识 {len(pbody.get('consensus') or [])} 项，"
                            f"并行分支 {len(pbody.get('branches') or [])} 项，"
                            f"替代方案 {len(pbody.get('alternatives') or [])} 项，"
                            f"待决 {len(pbody.get('pending') or [])} 项，"
                            f"已排除 {len(pbody.get('excluded') or [])} 项"
                        )
                    else:
                        snapshot_lines.append(
                            f"### 当前综合方案：{latest_plan['plan_id']} v{latest_plan['version']}（{latest_plan.get('status')}）"
                        )
                if len(snapshot_lines) > 1:
                    snap_body = "\n".join(snapshot_lines)
                    if blind_codec is not None:
                        snap_body = blind_codec.mask_text(snap_body)
                        for h_name, alias in blind_codec.hub_to_alias.items():
                            snap_body = snap_body.replace(f"（{h_name} ·", f"（{alias} ·")
                            snap_body = snap_body.replace(f"（{h_name}）：", f"（{alias}）：")
                    sections.append(snap_body)
            except Exception:  # pragma: no cover - snapshot must never block recovery
                pass
        sections.append("（本席底层 CLI 会话已自动重建：以上是完整原题、硬约束与截至本轮本席可见的结构化状态快照，请承接既有论证继续本轮工作。）")
        return "\n\n".join(sections)

    def _compute_usage_delta(
        self,
        run_id: str,
        hub_id: str,
        adapter_name: str,
        session_id: str | None,
        raw_usage: dict[str, Any] | None,
        *,
        pending_totals: dict[str, dict[str, int]] | None = None,
    ) -> tuple[dict[str, Any], dict[str, dict[str, int]] | None]:
        """Compute incremental usage delta for cumulative session adapters without prematurely committing.

        Applies to Codex provider usage and to any adapter usage marked with
        ``"cumulative": True`` (such as Antigravity fallback ``result.usage``).
        Returns ``(delta_usage, updated_totals_map)`` with the internal
        ``"cumulative"`` flag stripped so callers persist ``session_usage_totals``
        atomically in the same SQLite transaction as ``finish_turn(...)``.
        """
        usage = dict(raw_usage or {})
        is_cumulative = bool(usage.pop("cumulative", False))
        if not (adapter_name == "codex" or is_cumulative) or usage.get("source") != "provider" or not session_id:
            return usage, pending_totals
        keys = ("input_tokens", "cache_read_tokens", "cache_write_tokens", "output_tokens")
        current = {k: int(usage.get(k) or 0) for k in keys}
        if pending_totals is not None:
            totals_map = {sid: dict(vals) for sid, vals in pending_totals.items()}
        else:
            hub = self.store.hub_or_none(run_id, hub_id)
            detail = dict((hub or {}).get("detail") or {})
            totals_map = {
                sid: dict(vals)
                for sid, vals in (detail.get("session_usage_totals") or {}).items()
                if isinstance(vals, dict)
            }
        prev = totals_map.get(session_id)
        monotonic = isinstance(prev, dict) and all(current[k] >= int(prev.get(k) or 0) for k in keys)
        if monotonic:
            delta = {
                **usage,
                "source": "provider",
                **{k: current[k] - int(prev.get(k) or 0) for k in keys},
            }
        else:
            delta = {**usage, "source": "provider", **current}
        stored_total = dict(current)
        if isinstance(usage.get("thinking_tokens"), int):
            cur_thinking = int(usage["thinking_tokens"])
            prev_thinking = prev.get("thinking_tokens") if isinstance(prev, dict) else None
            if monotonic and isinstance(prev_thinking, int) and cur_thinking >= prev_thinking:
                delta["thinking_tokens"] = cur_thinking - prev_thinking
            else:
                delta["thinking_tokens"] = cur_thinking
            stored_total["thinking_tokens"] = cur_thinking
        totals_map[session_id] = stored_total
        return delta, totals_map

    def _normalize_turn_usage(
        self,
        run_id: str,
        hub_id: str,
        adapter_name: str,
        session_id: str | None,
        raw_usage: dict[str, Any] | None,
        *,
        commit: bool = True,
    ) -> dict[str, Any]:
        """Compute incremental Codex delta and optionally persist the updated baseline."""
        delta, totals_map = self._compute_usage_delta(
            run_id, hub_id, adapter_name, session_id, raw_usage
        )
        if commit and totals_map is not None:
            with self.store.tx() as conn:
                hub = self.store.hub_or_none(run_id, hub_id)
                if hub is not None:
                    detail = dict(hub.get("detail") or {})
                    detail["session_usage_totals"] = totals_map
                    self.store.update_hub(conn, run_id, hub_id, detail=detail)
        return delta

    def _is_run_cancelled(self, run_id: str) -> bool:
        fresh = self.store.run_or_none(run_id)
        return (
            fresh is None
            or bool(fresh["cancel_requested"])
            or fresh["phase"] == protocol.PHASE_CANCELLED
        )

    def _abort_cancelled_turn(
        self,
        run_id: str,
        hub_id: str,
        turn_id: str,
        *,
        usage: dict[str, Any] | None = None,
        raw_output: str | None = None,
        usage_totals: dict[str, dict[str, int]] | None = None,
    ) -> None:
        with self.store.tx() as conn:
            fresh_turn = self.store.turn(turn_id)
            if fresh_turn is not None and fresh_turn["state"] in {"committed", "cancelled"}:
                return
            hub_now = self.store.hub_or_none(run_id, hub_id) or {}
            merged_detail = dict(hub_now.get("detail") or {})
            if usage_totals is not None:
                merged_detail["session_usage_totals"] = usage_totals
            self.store.finish_turn(
                conn,
                turn_id,
                state="cancelled",
                usage=usage,
                raw_output=raw_output,
                error="run cancelled before commit",
            )
            self.store.requeue_deliveries_for_turn(conn, turn_id)
            self.store.update_hub(
                conn, run_id, hub_id, status=protocol.HUB_CANCELLED, detail=merged_detail
            )
            self.store.emit(
                conn,
                run_id,
                "turn_cancelled",
                hub_id=hub_id,
                data={"turn_id": turn_id, "reason": "run cancelled"},
            )

    def _record_turn_failure(
        self,
        run_id: str,
        hub_id: str,
        turn_id: str,
        *,
        kind: str,
        error: str,
        usage: dict[str, Any] | None = None,
        stderr: str | None = None,
        usage_totals: dict[str, dict[str, int]] | None = None,
    ) -> None:
        with self._lock:
            interrupted = turn_id in self._interrupted_turns
            self._interrupted_turns.discard(turn_id)
        run = self.store.run(run_id)
        if run["cancel_requested"] or run["phase"] == protocol.PHASE_CANCELLED:
            self._abort_cancelled_turn(
                run_id, hub_id, turn_id, usage=usage, usage_totals=usage_totals
            )
            return
        fresh_turn = self.store.turn(turn_id)
        already_interrupted = fresh_turn is not None and fresh_turn["state"] == "interrupted"
        if interrupted or already_interrupted:
            # An operator stopped this turn: it is not a seat failure, and the
            # seat stays usable (plan section 5).
            with self.store.tx() as conn:
                hub_now = self.store.hub_or_none(run_id, hub_id) or {}
                merged_detail = {**(hub_now.get("detail") or {}), "interrupted_turn": turn_id}
                if usage_totals is not None:
                    merged_detail["session_usage_totals"] = usage_totals
                self.store.finish_turn(
                    conn, turn_id, state="interrupted", usage=usage,
                    error=(fresh_turn.get("error") if already_interrupted else None) or error or "interrupted by operator",
                )
                self.store.requeue_deliveries_for_turn(conn, turn_id)
                next_status = (
                    protocol.HUB_FAILED
                    if adaptive(run)
                    else (protocol.HUB_IDLE if hub_now.get("submitted_first_draft") else protocol.HUB_PENDING)
                )
                self.store.update_hub(
                    conn, run_id, hub_id, status=next_status,
                    failure_kind=None, last_error=None,
                    detail=merged_detail,
                )
                if not already_interrupted:
                    self.store.emit(
                        conn, run_id, "turn_interrupted", hub_id=hub_id,
                        data={"turn_id": turn_id, "reason": error or "interrupted by operator"},
                    )
            return
        if adaptive(run) and kind in {"process", "network", "session_unusable"}:
            text = f"{error} {stderr or ''}".casefold()
            transient = kind == "session_unusable" or any(marker in text for marker in (
                "econnreset", "connection reset", "socket hang up", "unexpected eof",
                "service unavailable", "bad gateway",
            ))
            hub = self.store.hub(run_id, hub_id)
            if transient and (hub.get("detail") or {}).get("auto_retried_round") != hub["rounds_completed"]:
                with self.store.tx() as conn:
                    merged_detail = {
                        **(hub.get("detail") or {}),
                        "auto_retried_round": hub["rounds_completed"],
                        "first_failure": error[:500],
                    }
                    if usage_totals is not None:
                        merged_detail["session_usage_totals"] = usage_totals
                    self.store.finish_turn(conn, turn_id, state="failed", usage=usage, error=error)
                    self.store.requeue_deliveries_for_turn(conn, turn_id)
                    self.store.update_hub(
                        conn, run_id, hub_id,
                        status=protocol.HUB_IDLE if hub["submitted_first_draft"] else protocol.HUB_PENDING,
                        detail=merged_detail,
                    )
                    self.store.emit(conn, run_id, "turn_requeued", hub_id=hub_id,
                                    data={"turn_id": turn_id, "reason": "transient transport failure"})
                return
        status = protocol.HUB_FAILED
        if kind == "timeout":
            status = protocol.HUB_TIMEOUT
        elif kind in {"route_unavailable", "adapter_error"}:
            status = protocol.HUB_UNAVAILABLE
        with self.store.tx() as conn:
            hub_now = self.store.hub_or_none(run_id, hub_id) or {}
            merged_detail = {
                **(hub_now.get("detail") or {}),
                "error_kind": kind,
                "stderr": (stderr or "")[-1500:],
            }
            if usage_totals is not None:
                merged_detail["session_usage_totals"] = usage_totals
            self.store.finish_turn(
                conn, turn_id, state="failed" if kind != "timeout" else "timeout",
                usage=usage, error=error,
            )
            self.store.update_hub(
                conn,
                run_id,
                hub_id,
                status=status,
                failure_kind=kind,
                last_error=error[:1000],
                detail=merged_detail,
            )
            self.store.emit(
                conn,
                run_id,
                "hub_turn_failed",
                hub_id=hub_id,
                data={"turn_id": turn_id, "kind": kind, "error": error[:1000],
                      "status": status},
            )

    # ------------------------------------------------------------ commit actions

    def _commit_turn(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        turn_id: str,
        purpose: str,
        actions: list[dict[str, Any]],
        raw_text: str,
        usage: dict[str, Any],
        round_index: int,
        *,
        usage_totals: dict[str, dict[str, int]] | None = None,
    ) -> bool:
        run_id = run["run_id"]
        hub_id = hub["hub_id"]
        hub_ids = self._hub_ids(run)
        others = [item for item in hub_ids if item != hub_id]
        created: list[dict[str, Any]] = []
        dispatch_requests: list[dict[str, Any]] = []
        synthesize_action: dict[str, Any] | None = None
        rejected: list[dict[str, Any]] = []

        with self.store.tx() as conn:
            fresh_run = self.store.run_or_none(run_id)
            if (
                fresh_run is None
                or fresh_run["cancel_requested"]
                or fresh_run["phase"] == protocol.PHASE_CANCELLED
            ):
                fresh_turn = self.store.turn(turn_id)
                if fresh_turn is None or fresh_turn["state"] not in {"committed", "cancelled"}:
                    self.store.finish_turn(
                        conn,
                        turn_id,
                        state="cancelled",
                        usage=usage,
                        raw_output=raw_text,
                        error="run cancelled before commit",
                    )
                    self.store.requeue_deliveries_for_turn(conn, turn_id)
                    hub_now = self.store.hub_or_none(run_id, hub_id) or {}
                    merged_detail = dict(hub_now.get("detail") or {})
                    if usage_totals is not None:
                        merged_detail["session_usage_totals"] = usage_totals
                    self.store.update_hub(
                        conn, run_id, hub_id, status=protocol.HUB_CANCELLED, detail=merged_detail
                    )
                    self.store.emit(
                        conn,
                        run_id,
                        "turn_cancelled",
                        hub_id=hub_id,
                        data={"turn_id": turn_id, "reason": "run cancelled"},
                    )
                return False
            fresh_turn = self.store.turn(turn_id)
            if fresh_turn is not None and fresh_turn["state"] in {"committed", "cancelled", "interrupted"}:
                return False
            exploring = fresh_run["phase"] == protocol.PHASE_EXPLORING
            for index, action in enumerate(actions):
                kind = action["kind"]
                card = dict(action.get("card") or {})
                if not card.get("headline"):
                    card["headline"] = self._derive_headline(action)
                payload = self._action_payload(action)
                full_chars = len(json.dumps(payload, ensure_ascii=False)) + len(
                    json.dumps(card, ensure_ascii=False)
                )
                dedupe = f"{hub_id}-r{round_index}:{index}"
                try:
                    if purpose == "vote":
                        if kind != protocol.KIND_BALLOT:
                            raise protocol.ProtocolError("final voting allows ballot actions only")
                        created.append(self._record_branch_vote(run, hub, action, turn_id))
                    elif kind == protocol.KIND_PROPOSAL:
                        created.append(
                            self._commit_proposal(
                                run, hub, action, card, payload, full_chars, dedupe,
                                exploring, others, turn_id,
                            )
                        )
                    elif kind == protocol.KIND_REVISION:
                        created.append(
                            self._commit_revision(
                                run, hub, action, card, payload, full_chars, dedupe,
                                exploring, others, turn_id,
                            )
                        )
                    elif kind == protocol.KIND_CHALLENGE:
                        created.append(
                            self._commit_challenge(
                                run, hub, action, card, payload, full_chars, dedupe,
                                exploring, others, turn_id,
                            )
                        )
                    elif kind == protocol.KIND_EVIDENCE:
                        created.append(
                            self._commit_evidence(
                                run, hub, action, card, payload, full_chars, dedupe,
                                exploring, others, turn_id,
                            )
                        )
                    elif kind == protocol.KIND_TASK_REQUEST:
                        record = self._commit_task_request(
                            run, hub, action, card, payload, full_chars, dedupe, others, turn_id
                        )
                        created.append(record)
                        dispatch_requests.append(record)
                    elif kind == protocol.KIND_RESOLUTION:
                        created.append(
                            self._commit_resolution(
                                run, hub, action, card, payload, full_chars, dedupe,
                                exploring, others, turn_id,
                            )
                        )
                    elif kind == protocol.KIND_REQUEST_EVIDENCE:
                        created.append(
                            self._commit_request_evidence(
                                run, hub, action, card, payload, full_chars, dedupe, turn_id
                            )
                        )
                    elif kind == protocol.KIND_SYNTHESIZE:
                        if branched(run):
                            raise protocol.ProtocolError("the platform compiles this run's docket from ballots")
                        if synthesize_action is not None:
                            raise protocol.ProtocolError("only one synthesize action per turn")
                        synthesize_action = action
                        created.append(
                            self._commit_message(
                                run, hub, "synthesize", action, card, payload, full_chars,
                                dedupe, exploring, others, turn_id=turn_id,
                            )
                        )
                    elif kind == protocol.KIND_NO_FINDINGS:
                        created.append(
                            self._commit_message(
                                run, hub, "no_new_findings", action, card, payload, full_chars,
                                dedupe, exploring, others, turn_id=turn_id,
                            )
                        )
                except protocol.ProtocolError as exc:
                    rejected.append({"kind": kind, "error": str(exc), "index": index})

            if not created:
                raise protocol.ProtocolError(
                    "no action in this turn survived validation: "
                    + "; ".join(item["error"] for item in rejected[:3])
                )

        if synthesize_action is not None:
            try:
                self._commit_plan(run, hub, synthesize_action, turn_id)
            except protocol.ProtocolError as exc:
                # A malformed synthesis must not take the seat down: the rest of
                # the turn is committed and the hub is asked again next round.
                self.store.emit_now(
                    run_id,
                    "plan_rejected",
                    hub_id=hub_id,
                    data={"turn_id": turn_id, "error": str(exc), "retryable": True},
                )

        with self.store.tx() as conn:
            cancelled_now = self._is_run_cancelled(run_id)
            self.store.finish_turn(conn, turn_id, state="committed", usage=usage, raw_output=raw_text)
            self.store.mark_processed(conn, turn_id=turn_id, state="processed")
            hub_now = self.store.hub_or_none(run_id, hub_id) or hub
            merged_detail = dict(hub_now.get("detail") or {})
            merged_detail.update({"last_turn": turn_id, "last_purpose": purpose})
            if usage_totals is not None:
                merged_detail["session_usage_totals"] = usage_totals
            self.store.update_hub(
                conn,
                run_id,
                hub_id,
                status=protocol.HUB_CANCELLED if cancelled_now else protocol.HUB_IDLE,
                rounds_completed=int(hub_now["rounds_completed"]) + 1,
                submitted_first_draft=1,
                failure_kind=None,
                last_error=None,
                detail=merged_detail,
            )
            for item in rejected:
                self.store.emit(
                    conn,
                    run_id,
                    "action_rejected",
                    hub_id=hub_id,
                    data={**item, "turn_id": turn_id},
                )
            self.store.emit(
                conn,
                run_id,
                "hub_turn_completed",
                hub_id=hub_id,
                data={
                    "turn_id": turn_id,
                    "purpose": purpose,
                    "actions": [item["kind"] for item in actions],
                    "created": len(created),
                    "rejected": len(rejected),
                    "usage": usage,
                    "usage_by_role": self.usage_by_role(run_id),
                },
            )
        if not self._is_run_cancelled(run_id):
            for request in dispatch_requests:
                self._launch_dispatch_request(run, hub, request)

        # OPS-1: Track non-convergent empty exchange ping-pong without blocking
        # healthy `no_new_findings` convergence into `voting`.
        if purpose == "exchange":
            substantive = any(
                (item.get("kind") in _SUBSTANTIVE_ACTIONS)
                or (item.get("kind") == protocol.KIND_EVIDENCE and not item.get("duplicate"))
                for item in created
            )
            converging_only = bool(created) and all(
                item.get("kind") == protocol.KIND_NO_FINDINGS for item in created
            )
            with self._lock:
                if substantive or converging_only:
                    self._no_progress_streak[run_id] = 0
                else:
                    streak = int(self._no_progress_streak.get(run_id) or 0) + 1
                    self._no_progress_streak[run_id] = streak
                    cap = int(
                        self._limits(run).get("adaptive_no_progress_rounds")
                        or max(len(hub_ids) * 2, 6)
                    )
                    fresh = self.store.run_or_none(run_id)
                    if (
                        fresh is not None
                        and adaptive(fresh)
                        and fresh["phase"] == protocol.PHASE_EXCHANGING
                        and not fresh["paused"]
                        and not fresh["pause_requested"]
                        and not fresh["cancel_requested"]
                        and streak >= cap
                    ):
                        self._no_progress_streak[run_id] = 0
                        self.store.emit_now(
                            run_id,
                            "convergence_nudge",
                            data={"streak": streak, "threshold": cap},
                        )
                        self._soft_pause_run(
                            run_id,
                            reason=f"交换阶段连续 {streak} 轮重复无效消息且无新提案/反例/新证据，已软暂停待机主确认",
                            detail={"streak": streak, "threshold": cap},
                        )
        else:
            with self._lock:
                self._no_progress_streak[run_id] = 0
        return True

    def _derive_headline(self, action: dict[str, Any]) -> str:
        kind = action["kind"]
        if kind == protocol.KIND_PROPOSAL:
            return f"{action['title']}：{action['approach'][:60]}"
        if kind == protocol.KIND_REVISION:
            return f"修订 {action['target']}：{action.get('title') or action['approach'][:60]}"
        if kind == protocol.KIND_CHALLENGE:
            return f"反例：{action['claim'][:60]}"
        if kind == protocol.KIND_EVIDENCE:
            return action["summary"][:80]
        if kind == protocol.KIND_TASK_REQUEST:
            return f"请求验证：{action['question'][:60]}"
        if kind == protocol.KIND_RESOLUTION:
            return f"结论 {action['about']}：{action['status']}"
        if kind == protocol.KIND_REQUEST_EVIDENCE:
            wanted = action["evidence_ids"] or [action["proposal_id"]]
            return f"回查 {'、'.join(str(item) for item in wanted[:3])}"
        if kind == protocol.KIND_SYNTHESIZE:
            return f"综合方案：{action['title']}"
        return f"{kind}：{action.get('reason', '')[:60]}"

    @staticmethod
    def _action_payload(action: dict[str, Any]) -> dict[str, Any]:
        payload = {key: value for key, value in action.items() if key not in {"kind", "card"}}
        payload["kind"] = action["kind"]
        return payload

    # -- individual action commits (called inside the caller's transaction) ----

    def _commit_proposal(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        with self.store.tx() as conn:
            existing = self.store.message_by_dedupe(run_id, dedupe)
            if existing is not None:
                existing_pid = (existing.get("payload") or {}).get("proposal_id") or existing.get("thread_id")
                return {
                    "kind": "proposal",
                    "proposal_id": existing_pid,
                    "message_id": existing["message_id"],
                    "duplicate": True,
                }
            self._check_new_decision_key(run_id, payload.get("decision_key"))
            seq = self.store.next_seq(conn, f"proposal_{hub['hub_id']}")
            proposal_id = f"proposal-{hub['hub_id']}-{seq:02d}"
            sha = protocol.canonical_sha256(
                {
                    "title": action["title"],
                    "approach": action["approach"],
                    "assumptions": action["assumptions"],
                    "verification": action["verification"],
                }
            )
            self.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id=proposal_id,
                version=1,
                hub_id=hub["hub_id"],
                title=action["title"],
                approach=action["approach"],
                assumptions=action["assumptions"],
                verification=action["verification"],
                evidence_ids=action["evidence_ids"],
                cites=action["cites"],
                sha256=sha,
            )
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="proposal",
                from_hub=hub["hub_id"],
                to=[] if exploring else list(others),
                payload={**payload, "proposal_id": proposal_id, "version": 1},
                thread_id=proposal_id,
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            self.store.emit(
                conn,
                run_id,
                "proposal_created",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "proposal_id": proposal_id,
                    "version": 1,
                    "title": action["title"],
                    "sha256": sha,
                    "turn_id": turn_id,
                },
            )
        return {"kind": "proposal", "proposal_id": proposal_id, "message_id": message_id}

    def _check_new_decision_key(self, run_id: str, key: str | None) -> None:
        if key and any(row["payload"].get("decision_key") == key
                       for row in self._branch_messages(run_id, "proposal", "revision")):
            raise protocol.ProtocolError(f"议题标识 {key} 已有候选，修订应引用该候选，新议题使用另一个标识")

    def _commit_revision(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        existing = self.store.message_by_dedupe(run_id, dedupe)
        if existing is not None:
            ep = existing.get("payload") or {}
            return {
                "kind": "revision",
                "proposal_id": ep.get("proposal_id") or existing.get("thread_id"),
                "version": ep.get("version"),
                "message_id": existing["message_id"],
                "duplicate": True,
            }
        latest = self.store.latest_proposal_versions(run_id).get(action["target"])
        if latest is None:
            raise protocol.ProtocolError(f"revision targets unknown proposal {action['target']!r}")
        previous_version = int(latest["version"])
        if int(action.get("target_version", previous_version)) != previous_version:
            raise protocol.ProtocolError(f"revision must target the current v{previous_version}")
        if latest["hub_id"] != hub["hub_id"]:
            parent = f"{action['target']}@{previous_version}"
            fork = {**action, "title": action.get("title") or latest["title"],
                    "verification": action.get("verification") or latest["verification"],
                    "cites": list(dict.fromkeys([*action["cites"], parent]))}
            return self._commit_proposal(run, hub, fork, card, {**payload, "kind": "proposal", "parent": parent},
                                         full_chars, dedupe, exploring, others, turn_id)
        version = previous_version + 1
        carried = list(action.get("carries_challenges") or [])
        for challenge_id in carried:
            record = self.store.challenge(run_id, challenge_id)
            if record is None:
                raise protocol.ProtocolError(
                    f"revision carries unknown challenge {challenge_id!r}"
                )
            if record["target_proposal_id"] != action["target"]:
                raise protocol.ProtocolError(
                    f"challenge {challenge_id} targets {record['target_proposal_id']}, "
                    f"not {action['target']}"
                )
            if int(record["target_version"]) != previous_version:
                raise protocol.ProtocolError(
                    f"challenge {challenge_id} targets v{record['target_version']}, "
                    f"not the version being revised (v{previous_version})"
                )
        with self.store.tx() as conn:
            key = next((row["payload"]["decision_key"]
                        for row in self._branch_messages(run_id, "proposal", "revision")
                        if row["thread_id"] == action["target"] and row["payload"].get("decision_key")), None)
            if key:
                if payload.get("decision_key") not in {None, key}:
                    raise protocol.ProtocolError(f"修订须保留议题标识 {key}")
                payload = {**payload, "decision_key": key}
            else:
                self._check_new_decision_key(run_id, payload.get("decision_key"))
            self.store.set_proposal_status(conn, run_id, action["target"], "superseded")
            sha = protocol.canonical_sha256(
                {
                    "target": action["target"],
                    "version": version,
                    "approach": action["approach"],
                    "assumptions": action["assumptions"] or latest["assumptions"],
                    "title": action.get("title") or latest["title"],
                    "verification": action.get("verification") or latest["verification"],
                    "evidence_ids": action["evidence_ids"] or latest["evidence_ids"],
                    "cites": action["cites"],
                }
            )
            self.store.upsert_proposal(
                conn,
                run_id=run_id,
                proposal_id=action["target"],
                version=version,
                hub_id=latest["hub_id"],
                title=action.get("title") or latest["title"],
                approach=action["approach"],
                assumptions=action["assumptions"] or latest["assumptions"],
                verification=action.get("verification") or latest["verification"],
                evidence_ids=action["evidence_ids"] or latest["evidence_ids"],
                cites=action["cites"],
                sha256=sha,
            )
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="revision",
                from_hub=hub["hub_id"],
                to=[] if exploring else list(others),
                payload={
                    **payload,
                    "proposal_id": action["target"],
                    "version": version,
                    "previous_version": latest["version"],
                },
                thread_id=action["target"],
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            self.store.emit(
                conn,
                run_id,
                "proposal_revised",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "proposal_id": action["target"],
                    "version": version,
                    "previous_version": previous_version,
                    "change_note": action["change_note"],
                    "sha256": sha,
                    "carried_challenges": carried,
                    "turn_id": turn_id,
                },
            )
            # Counterexamples that were not carried stay pointed at the old
            # version and are marked orphaned: still on record, needing an
            # explicit re-target or a fresh verification before they can close
            # anything on the new version.
            orphans = [
                item
                for item in self.store.challenges(run_id)
                if item["target_proposal_id"] == action["target"]
                and int(item["target_version"]) == previous_version
                and item["state"] in {"open", "claimed"}
                and item["challenge_id"] not in carried
            ]
            for item in orphans:
                self.store.update_challenge(conn, item["challenge_id"], state="orphaned")
            for challenge_id in carried:
                self.store.update_challenge(
                    conn, challenge_id, target_version=version, state="open"
                )
            if carried or orphans:
                self.store.emit(
                    conn,
                    run_id,
                    "challenges_rebound",
                    hub_id=hub["hub_id"],
                    data={
                        "proposal_id": action["target"],
                        "version": version,
                        "carried": carried,
                        "orphaned": [item["challenge_id"] for item in orphans],
                    },
                )
        return {
            "kind": "revision",
            "proposal_id": action["target"],
            "version": version,
            "message_id": message_id,
        }

    def _commit_evidence(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        target = action.get("target")
        target_version = action.get("target_version")
        if target is not None:
            latest = self.store.latest_proposal_versions(run_id).get(target)
            if latest is None:
                raise protocol.ProtocolError(f"evidence targets unknown proposal {target!r}")
            current_version = int(latest["version"])
            if target_version is not None and int(target_version) != current_version:
                raise protocol.ProtocolError(
                    f"evidence targets {target} v{target_version} but current version is "
                    f"v{current_version}"
                )
            target_version = current_version
        declared_source = action.get("source") or ""
        fingerprint = protocol.evidence_fingerprint(
            summary=action["summary"],
            conditions=action["conditions"],
            source_kind="hub",
            source_ref=declared_source,
            target_proposal_id=target,
            target_version=target_version,
            numbers=action["numbers"],
        )
        with self.store.tx() as conn:
            existing = self.store.message_by_dedupe(run_id, dedupe)
            if existing is not None:
                return {
                    "kind": "evidence",
                    "evidence_id": (existing.get("payload") or {}).get("evidence_id"),
                    "message_id": existing["message_id"],
                    "duplicate": True,
                }
            duplicate_of = self.store.find_evidence_by_fingerprint(run_id, fingerprint)
            if duplicate_of:
                evidence_id = duplicate_of["evidence_id"]
                self.store.emit(
                    conn,
                    run_id,
                    "evidence_duplicate",
                    hub_id=hub["hub_id"],
                    data={
                        "evidence_id": evidence_id,
                        "fingerprint": fingerprint,
                        "summary": action["summary"],
                        "numbers": action["numbers"],
                        "turn_id": turn_id,
                    },
                )
            else:
                evidence_id = self.store.alloc(conn, "evidence", "ev-", 4)
                self.store.add_evidence(
                    conn,
                    run_id=run_id,
                    evidence_id=evidence_id,
                    hub_id=hub["hub_id"],
                    summary=action["summary"],
                    conditions=action["conditions"],
                    status="reported",
                    source_kind="hub",
                    source_ref=declared_source or turn_id,
                    path=None,
                    sha256=protocol.canonical_sha256(action),
                    detail={
                        **action["detail"],
                        "raw_source": declared_source,
                        "constraint_refs": action["constraint_refs"],
                    },
                    fingerprint=fingerprint,
                    target_proposal_id=target,
                    target_version=target_version,
                    numbers=action["numbers"],
                )
            recipients = list(others)
            if action.get("target"):
                owner = self.store.latest_proposal_versions(run_id).get(action["target"])
                if owner is not None and owner["hub_id"] in recipients:
                    recipients = [owner["hub_id"]]
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="evidence",
                from_hub=hub["hub_id"],
                to=[] if exploring else recipients,
                payload={**payload, "evidence_id": evidence_id},
                thread_id=action.get("target"),
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            if not duplicate_of:
                self.store.emit(
                    conn,
                    run_id,
                    "evidence_created",
                    hub_id=hub["hub_id"],
                    message_id=message_id,
                    data={
                        "evidence_id": evidence_id,
                        "status": "reported",
                        "summary": action["summary"],
                        "conditions": action["conditions"],
                        "numbers": action["numbers"],
                        "target": target,
                        "target_version": target_version,
                        "fingerprint": fingerprint,
                        "turn_id": turn_id,
                    },
                )
        return {
            "kind": "evidence",
            "evidence_id": evidence_id,
            "message_id": message_id,
            "duplicate": bool(duplicate_of),
        }

    def _commit_challenge(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        target = action["target"]
        latest = self.store.latest_proposal_versions(run_id).get(target)
        if latest is None:
            raise protocol.ProtocolError(f"challenge targets unknown proposal {target!r}")
        if int(action["target_version"]) != int(latest["version"]):
            raise protocol.ProtocolError(
                f"challenge targets {target} v{action['target_version']} but current version is "
                f"v{latest['version']}"
            )
        with self.store.tx() as conn:
            existing = self.store.message_by_dedupe(run_id, dedupe)
            if existing is not None:
                return {
                    "kind": "challenge",
                    "challenge_id": (existing.get("payload") or {}).get("challenge_id"),
                    "message_id": existing["message_id"],
                    "duplicate": True,
                }
            challenge_id = self.store.alloc(conn, "challenge", "chg_", 4)
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="challenge",
                from_hub=hub["hub_id"],
                to=[] if exploring else list(others),
                payload={**payload, "challenge_id": challenge_id},
                thread_id=target,
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            self.store.add_challenge(
                conn,
                challenge_id=challenge_id,
                run_id=run_id,
                message_id=message_id,
                from_hub=hub["hub_id"],
                target_proposal_id=target,
                target_version=int(latest["version"]),
                claim=action["claim"],
                conditions=action["conditions"],
                changes_judgement=action["changes_judgement"],
                evidence_ids=action["evidence_ids"],
                requested_check=action.get("requested_check"),
                constraint_refs=action.get("constraint_refs") or [],
            )
            self.store.emit(
                conn,
                run_id,
                "challenge_created",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "challenge_id": challenge_id,
                    "target": target,
                    "target_version": int(latest["version"]),
                    "changes_judgement": action["changes_judgement"],
                    "turn_id": turn_id,
                },
            )
        return {"kind": "challenge", "challenge_id": challenge_id, "message_id": message_id}

    def _commit_resolution(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        about = action["about"]
        about_kind = action["about_kind"]
        evidence_ids = [item for item in action["evidence_ids"] if item.startswith("ev-")]
        # Closing a counterexample needs evidence, not a verbal claim.
        closes = False
        if about_kind == "challenge":
            challenge = self.store.challenge(run_id, about)
            if challenge is None:
                raise protocol.ProtocolError(f"resolution references unknown challenge {about!r}")
            if action["status"] == "resolved":
                if evidence_ids:
                    missing = [
                        item for item in evidence_ids if self.store.evidence(run_id, item) is None
                    ]
                    if missing:
                        raise protocol.ProtocolError(
                            f"resolution cites unregistered evidence {', '.join(missing)}"
                        )
                    outcomes = self._challenge_outcomes(run_id, challenge)
                    closes = bool(outcomes["refuted"].intersection(evidence_ids)) and not outcomes["confirmed"]
                else:
                    # Recorded as "this seat claims it is settled", challenge stays open.
                    pass
        elif about_kind == "evidence":
            if self.store.evidence(run_id, about) is None:
                raise protocol.ProtocolError(f"resolution references unknown evidence {about!r}")
        else:
            if self.store.latest_proposal_versions(run_id).get(about) is None:
                raise protocol.ProtocolError(f"resolution references unknown proposal {about!r}")
        state = "closed" if closes else "claimed"
        with self.store.tx() as conn:
            resolution_id = self.store.alloc(conn, "resolution", "res_", 4)
            message_id, created = self.store.add_message(
                conn,
                run_id=run_id,
                kind="resolution",
                from_hub=hub["hub_id"],
                to=[] if exploring else list(others),
                payload={**payload, "resolution_id": resolution_id, "closes": closes},
                thread_id=about,
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            if not created:
                return {"kind": "resolution", "message_id": message_id, "duplicate": True}
            self.store.add_resolution(
                conn,
                resolution_id=resolution_id,
                run_id=run_id,
                message_id=message_id,
                from_hub=hub["hub_id"],
                about=about,
                about_kind=about_kind,
                status=action["status"],
                reason=action["reason"],
                evidence_ids=evidence_ids,
            )
            if about_kind == "challenge":
                fields: dict[str, Any] = {
                    "state": state if action["status"] == "resolved" else "open",
                    "resolution_message_id": message_id,
                    "resolution_evidence": evidence_ids,
                }
                self.store.update_challenge(conn, about, **fields)
            self.store.emit(
                conn,
                run_id,
                "resolution_recorded",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "resolution_id": resolution_id,
                    "about": about,
                    "about_kind": about_kind,
                    "status": action["status"],
                    "closes": closes,
                    "evidence_ids": evidence_ids,
                    "turn_id": turn_id,
                },
            )
        return {
            "kind": "resolution",
            "resolution_id": resolution_id,
            "message_id": message_id,
            "closes": closes,
        }

    def _challenge_outcomes(self, run_id: str, challenge: dict) -> dict[str, set[str]]:
        outcomes: dict[str, set[str]] = {"confirmed": set(), "refuted": set()}
        for item in self.store.evidence_list(run_id):
            detail = item.get("detail") or {}
            outcome = detail.get("challenge_outcome")
            if (item["status"] == "verified" and outcome in outcomes and
                    detail.get("challenge_id") == challenge["challenge_id"] and
                    item.get("target_proposal_id") == challenge["target_proposal_id"] and
                    item.get("target_version") == challenge["target_version"] and
                    item.get("conditions") == challenge["conditions"]):
                outcomes[outcome].add(item["evidence_id"])
        return outcomes

    def _commit_request_evidence(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        turn_id: str,
    ) -> dict[str, Any]:
        """Answer a seat's evidence lookup with a bounded, sourced excerpt."""
        run_id = run["run_id"]
        lines: list[str] = []
        for evidence_id in action["evidence_ids"]:
            record = self.store.evidence(run_id, evidence_id)
            if record is None:
                lines.append(f"[{evidence_id}] 平台未登记该证据")
                continue
            lines.extend(self._evidence_excerpt(record, action["quote_chars"]))
        if action.get("proposal_id"):
            proposal_id, version = action["proposal_id"], action.get("version")
            if version is None:
                selected = self.store.latest_proposal_versions(run_id).get(proposal_id)
            else:
                selected = next(
                    (item for item in self.store.proposals(run_id)
                     if item["proposal_id"] == proposal_id and item["version"] == version),
                    None,
                )
            if selected is None:
                label = f"{proposal_id} v{version}" if version is not None else proposal_id
                lines.append(f"[{label}] 平台未登记该候选版本")
            else:
                lines.extend(
                    [
                        f"[{proposal_id} v{selected['version']}] {selected['title']}",
                        f"  做法：{selected['approach']}",
                        f"  假设：{'；'.join(selected['assumptions']) or '（无）'}",
                        f"  验证：{selected['verification'] or '（无）'}",
                        f"  状态：{selected['status']}　sha256：{selected['sha256'][:16]}…",
                    ]
                )
        if not lines:
            raise protocol.ProtocolError("request_evidence produced no content")
        body = "\n".join(lines)
        with self.store.tx() as conn:
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind="evidence_excerpt",
                from_hub=None,
                to=[hub["hub_id"]],
                payload={
                    "kind": "evidence_excerpt",
                    "text": body,
                    "evidence_ids": action["evidence_ids"],
                    "proposal_id": action.get("proposal_id"),
                    "version": action.get("version"),
                    "fields": action["fields"],
                    "note": action.get("note"),
                },
                dedupe_key=dedupe,
                card={"headline": f"证据回查：{len(action['evidence_ids'])} 条 / {body[:60]}"},
                full_chars=len(body),
            )
            self.store.emit(
                conn,
                run_id,
                "evidence_excerpt",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "evidence_ids": action["evidence_ids"],
                    "proposal_id": action.get("proposal_id"),
                    "chars": len(body),
                    "turn_id": turn_id,
                },
            )
        return {"kind": "request_evidence", "message_id": message_id, "chars": len(body)}

    def _evidence_excerpt(self, record: dict[str, Any], quote_chars: int) -> list[str]:
        lines = [
            f"[{record['evidence_id']}] 状态={record['status']} 来源={record['source_kind']}"
            f"({record['source_ref'] or '-'})"
            + (f" 目标={record['target_proposal_id']} v{record['target_version']}"
               if record.get("target_proposal_id") else "")
        ]
        lines.append(f"  结论：{record['summary']}")
        if record.get("conditions"):
            lines.append(f"  适用条件：{record['conditions']}")
        if record.get("numbers"):
            lines.append(f"  数值（含单位）：{'、'.join(record['numbers'])}")
        detail = record.get("detail") or {}
        if detail.get("numbers"):
            lines.append(f"  原始数值描述：{detail['numbers']}")
        if record.get("sha256"):
            lines.append(f"  工件哈希：{record['sha256']}")
        path = record.get("path")
        if path:
            lines.append(f"  路径：{path}")
            try:
                content = pathlib.Path(path).read_bytes()
            except OSError:
                content = b""
            expected = record.get("sha256") or ""
            if len(expected) == 64 and hashlib.sha256(content).hexdigest() != expected:
                lines.append("  工件当前内容与登记哈希不符，原文片段需要重新取证。")
            elif content:
                snippet = content.decode("utf-8", errors="replace")[:int(quote_chars)]
                lines.append("  原文片段：")
                lines.extend(f"    {line}" for line in snippet.splitlines()[:12])
        return lines

    def _commit_message(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        kind: str,
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        exploring: bool,
        others: Sequence[str],
        *,
        target: str | None = None,
        about: str | None = None,
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        recipients = list(others)
        if target:
            latest = self.store.latest_proposal_versions(run_id).get(target)
            if latest is None:
                raise protocol.ProtocolError(f"{kind} targets unknown proposal {target!r}")
            declared = action.get("target_version")
            if declared is not None and int(declared) != int(latest["version"]):
                raise protocol.ProtocolError(
                    f"{kind} targets {target} v{declared} but current version is v{latest['version']}"
                )
        if about:
            known = self.store.latest_proposal_versions(run_id)
            if about not in known and not about.startswith("ev-"):
                raise protocol.ProtocolError(f"resolution references unknown id {about!r}")
        with self.store.tx() as conn:
            message_id, _ = self.store.add_message(
                conn,
                run_id=run_id,
                kind=kind,
                from_hub=hub["hub_id"],
                to=[] if exploring else recipients,
                payload=payload,
                thread_id=target or about,
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            self.store.emit(
                conn,
                run_id,
                f"message_{kind}",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "target": target,
                    "about": about,
                    "card": card,
                    "turn_id": turn_id,
                },
            )
        return {"kind": kind, "message_id": message_id}

    def _commit_task_request(
        self,
        run: dict[str, Any],
        hub: dict[str, Any],
        action: dict[str, Any],
        card: dict[str, Any],
        payload: dict[str, Any],
        full_chars: int,
        dedupe: str,
        others: Sequence[str],
        turn_id: str,
    ) -> dict[str, Any]:
        run_id = run["run_id"]
        with self.store.tx() as conn:
            challenge_id = action.get("challenge_id")
            challenge = self.store.challenge(run_id, challenge_id) if challenge_id else None
            if challenge_id and not challenge:
                raise protocol.ProtocolError(f"unknown challenge {challenge_id}")
            recheck_id = action.get("rechecks_evidence_id")
            if recheck_id:
                prior = self.store.evidence(run_id, recheck_id)
                detail = (prior or {}).get("detail") or {}
                if (not challenge or not prior or not detail.get("violated_constraint_ids")
                        or prior["target_proposal_id"] != challenge["target_proposal_id"]
                        or (prior["target_version"] or 0) >= challenge["target_version"]
                        or not set(detail["violated_constraint_ids"]) <= set(challenge.get("constraint_refs") or [])
                        or not detail["repro_receipt"]["checks"] or action["checks"] != detail["repro_receipt"]["checks"]):
                    raise protocol.ProtocolError("复核请求必须重放原命令并覆盖同一约束和当前候选版本")
                action = {**action, "version_bound": True}
                payload = {**payload, "version_bound": True}
            message_id, created = self.store.add_message(
                conn,
                run_id=run_id,
                kind="task_request",
                from_hub=hub["hub_id"],
                to=list(others),
                payload={**payload, "status": "requested", "challenge_snapshot": challenge},
                dedupe_key=dedupe,
                card=card,
                full_chars=full_chars,
            )
            self.store.emit(
                conn,
                run_id,
                "task_requested",
                hub_id=hub["hub_id"],
                message_id=message_id,
                data={
                    "question": action["question"],
                    "purpose": action["purpose"],
                    "outputs": action["expected_outputs"],
                    "risk": action["risk"],
                    "turn_id": turn_id,
                },
            )
            request = {"kind": "task_request", "message_id": message_id, "action": action,
                       "challenge_snapshot": challenge, "duplicate": not created}
            if created:
                self.store.queue_verification(conn, run_id, hub["hub_id"], request)
            return request

    def _launch_dispatch_request(
        self, run: dict[str, Any], hub: dict[str, Any], request: dict[str, Any]
    ) -> None:
        # The bridge persists its request before starting the native child. Only
        # one seat may decide to launch an equivalent verification at a time.
        try:
            if request.get("duplicate") or self._is_run_cancelled(run["run_id"]):
                return
            with session_lock(f"verification-message:{request['message_id']}"):
                if self._is_run_cancelled(run["run_id"]):
                    return
                self._submit_hub_dispatch(run, hub, request)
                with self.store.tx() as conn:
                    self.store.finish_verification(conn, request["message_id"])
        finally:
            if (
                threading.current_thread() is not threading.main_thread()
                and getattr(self.store._local, "depth", 0) == 0
            ):
                self.store.close_thread()

    def _submit_hub_dispatch(
        self, run: dict[str, Any], hub: dict[str, Any], request: dict[str, Any]
    ) -> None:
        run_id = run["run_id"]
        if self._is_run_cancelled(run_id):
            return
        action = dict(request["action"])
        project_mode = self._tooling(run, role="sub")["mode"]
        requested = action.get("permissions") or project_mode
        levels = protocol.PERMISSION_LEVELS
        action["permissions"] = min(project_mode, requested, key=levels.index)
        if action["permissions"] == "readonly" and action["expected_outputs"]:
            self.store.emit_now(
                run_id, "dispatch_launch_error", hub_id=hub["hub_id"],
                data={"message_id": request["message_id"],
                      "error": "声明的产物需要 workspace 或 full 工具权限"},
            )
            return
        roles = run.get("roles") or {}
        sub_route = roles.get("sub") or roles.get("hub") or {}
        use_adms = sub_uses_adms(str(sub_route.get("adapter") or "dsh"), sub_route)
        target_root = pathlib.Path(hub["workdir"]) / ("adms" if use_adms else "direct")
        evidence_lines: list[str] = []
        evidence_files: list[dict[str, Any]] = []
        input_snapshots = []
        for evidence_id in action.get("input_evidence_ids") or []:
            record = self.store.evidence(run_id, evidence_id)
            if record is None:
                evidence_lines.append(f"{evidence_id}（平台未登记该证据）")
                input_snapshots.append((evidence_id, None))
                continue
            evidence_lines.append(
                f"{evidence_id}：{record['summary']}（条件：{record['conditions']}；"
                f"状态：{record['status']}）"
            )
            if record.get("path"):
                evidence_files.append({"evidence_id": evidence_id, "path": record["path"], "sha256": record["sha256"]})
            digest = record["sha256"]
            if record.get("path") and not digest:
                try:
                    digest = hashlib.sha256(pathlib.Path(record["path"]).read_bytes()).hexdigest()
                except OSError:
                    digest = None
            input_snapshots.append((evidence_id, digest, record["conditions"], record["status"]))
        challenge_id = action.get("challenge_id")
        challenge = request.get("challenge_snapshot") if challenge_id else None
        if challenge_id and not challenge:
            self.store.emit_now(
                run_id, "dispatch_launch_error", hub_id=hub["hub_id"],
                data={"message_id": request["message_id"], "error": "未知的反例编号"},
            )
            return
        if challenge:
            action["question"] += (
                f"\n验证反例 {challenge_id}，目标 {challenge['target_proposal_id']} "
                f"v{challenge['target_version']}。陈述：{challenge['claim']}。"
                f"条件：{challenge['conditions']}。明确给出反例成立或被反证的结论。"
            )
        ref_stage_ctx = tempfile.TemporaryDirectory(
            prefix="multi-hub-ref-stage-", ignore_cleanup_errors=True
        )
        try:
            ref_stage_dir = pathlib.Path(ref_stage_ctx.name)
            _staged_refs, ref_manifest = stage_reference_snapshot(run, ref_stage_dir)
            if declared_anchor := action.get("recheck_anchor"):
                available = dict(ref_manifest)
                anchor_path = self._target_path(declared_anchor["path"])
                runtime_files = [self._target_path(path) for path in declared_anchor["runtime_files"]]
                if any(path not in available for path in (anchor_path, *runtime_files)):
                    raise protocol.ProtocolError("证据锚点和运行期依赖须位于授权的冻结参考资料中")
                action["version_anchor"] = {
                    "path": anchor_path, "sha256": available[anchor_path],
                    "runtime_files": {path: available[path] for path in runtime_files},
                }
            if name := action.get("replay_verifier"):
                constraint_ids = sorted(set((challenge or {}).get("constraint_refs") or [])
                                        | set(action.get("constraint_refs") or []))
                action["frozen_replay"] = evidence_replay.freeze_replay(self.config, name, constraint_ids)
            verification_key = protocol.canonical_sha256({
                "action": {key: value for key, value in action.items() if key not in {"to", "card", "kind"}},
                "inputs": input_snapshots, "route": sub_route,
                "review": (run.get("roles") or {}).get("checker"),
                "verifiers": self.config.get("verifiers") or [],
                "reference": ref_manifest,
            })
            with session_lock(f"verification:{run_id}:{verification_key}"), session_lock(f"dispatch-project:{target_root}"):
                self._prepare_hub_dispatch(
                    run, hub, request, action, target_root, sub_route, evidence_files,
                    evidence_lines, challenge, verification_key,
                    use_adms=use_adms,
                    reference_stage_dir=ref_stage_dir,
                )
        finally:
            ref_stage_ctx.cleanup()

    def _prepare_hub_dispatch(
        self,
        run,
        hub,
        request,
        action,
        project_dir,
        sub_route,
        evidence_files,
        evidence_lines,
        challenge,
        verification_key,
        *,
        use_adms: bool | None = None,
        reference_stage_dir: pathlib.Path | None = None,
    ) -> None:
        run_id = run["run_id"]
        if self._is_run_cancelled(run_id):
            return
        if use_adms is None:
            use_adms = sub_uses_adms(str(sub_route.get("adapter") or "dsh"), sub_route)
        challenge_id = action.get("challenge_id")
        with self.store.tx() as conn:
            if self._is_run_cancelled(run_id):
                return
            for existing in self.store.dispatches(run_id):
                metadata = existing["request"]
                if request["message_id"] == metadata.get("message_id") or request["message_id"] in metadata.get("subscriber_messages", []):
                    return
                if metadata.get("verification_key") != verification_key:
                    continue
                if existing["state"] not in {"launching", "launched", "collected", "uncertain"}:
                    continue
                evidence = (
                    self.store.evidence(run_id, existing["evidence_id"])
                    if existing["evidence_id"] else None
                )
                if evidence:
                    artifacts = (evidence.get("detail") or {}).get("artifacts") or []
                    if evidence["status"] != "verified" or any(
                        not _matches_artifact(item) for item in artifacts
                    ):
                        continue
                subscribers = list(metadata.get("subscribers") or [existing["hub_id"]])
                subscriber_messages = list(metadata.get("subscriber_messages") or []) + [request["message_id"]]
                self.store.update_dispatch(conn, existing["request_key"],
                    request_json={**metadata, "subscribers": list(dict.fromkeys([*subscribers, hub["hub_id"]])),
                                  "subscriber_messages": subscriber_messages})
                if hub["hub_id"] not in subscribers:
                    if evidence:
                        self.store.add_message(
                            conn, run_id=run_id, kind="evidence", from_hub=None, to=[hub["hub_id"]],
                            payload={"evidence_id": evidence["evidence_id"], "summary": evidence["summary"],
                                     "conditions": evidence["conditions"], "status": evidence["status"]},
                            thread_id=challenge_id,
                            dedupe_key=f"{existing['request_key']}:reuse:{hub['hub_id']}",
                            card={"headline": evidence["summary"]},
                        )
                self.store.emit(
                    conn, run_id, "dispatch_reused", hub_id=hub["hub_id"],
                    data={"request_key": existing["request_key"], "message_id": request["message_id"]},
                )
                return
            seq = self.store.next_seq(conn, f"dispatch_{hub['hub_id']}")
            request_key = f"req-{hub['hub_id']}-{seq:03d}"
        try:
            if use_adms:
                self.bridge.ensure_project(project_dir, owner=f"hub-{hub['hub_id'].lower()}")
            else:
                project_dir.mkdir(parents=True, exist_ok=True)
            staged, staged_records = self.bridge.stage_inputs(
                project_dir, request_key, evidence_files
            )
            workspace = f"subagent-{self._next_workspace_number(project_dir)}"
            workspace_dir = project_dir / workspace
            workspace_dir.mkdir(parents=True, exist_ok=True)
            if adaptive(run):
                project_inputs = (
                    install_reference_snapshot(reference_stage_dir, workspace_dir)
                    if reference_stage_dir is not None
                    else stage_reference(run, workspace_dir)
                )
            else:
                project_inputs = []
            staged.extend(f"{workspace}/{item}" for item in project_inputs)
            job = build_job(
                action=action,
                request_key=request_key,
                input_names=staged,
                evidence_lines=evidence_lines,
                route=sub_route,
                mock_route=(self.config.get("adms") or {}).get("mock_route"),
                workspace=workspace,
                tooling_lines=self._job_tooling_lines(
                    run, scope=f"{workspace}/（本任务范围）", permissions=action["permissions"]
                ),
                platform_review=(self.config.get("review") or {}).get("enabled", True),
            )
            if adaptive(run):
                job.update(adms_limits(run))
                if project_inputs:
                    job["task"] += "\n当前子任务工作目录下有 reference/ 副本，可直接读取。"
            request_meta = {
                "message_id": request["message_id"],
                "action": action,
                "challenge_snapshot": challenge,
                "verification_key": verification_key,
                "subscribers": [hub["hub_id"]],
                "staged_inputs": staged_records,
                "stored_inputs": [item["name"] for item in staged_records],
                "auto_recover": adaptive(run),
            }
            if use_adms:
                self.bridge.submit(
                    run_id=run_id,
                    hub_id=hub["hub_id"],
                    project_dir=project_dir,
                    request_key=request_key,
                    purpose="hub_task_request",
                    job=job,
                    request=request_meta,
                )
            else:
                from .direct_sub_runner import _copy_verified, register_direct_dispatch

                direct_job = {**job, "workspace": workspace}
                perm_mode = {
                    "readonly": "read-only",
                    "workspace": "workspace-write",
                    "full": "danger-full-access",
                }[action["permissions"]]

                def _copy_staged(ws: pathlib.Path, _job: dict[str, Any]) -> None:
                    for item in staged_records:
                        src = project_dir / "inputs" / request_key / item["name"]
                        if not src.is_file():
                            raise AdapterError(f"缺少暂存输入文件 {item['name']}", kind="input_missing")
                        dst = ws / "inputs" / item["name"]
                        sha = item.get("sha256")
                        if sha:
                            _copy_verified(src, dst, sha)
                        else:
                            dst.parent.mkdir(parents=True, exist_ok=True)
                            shutil.copyfile(src, dst)

                # Persist dispatch row BEFORE submitting to background pool and BEFORE
                # clearing verification_intents so a write/startup failure or crash
                # never loses a promised verification.
                register_direct_dispatch(
                    store=self.store,
                    run_id=run_id,
                    hub_id=hub["hub_id"],
                    purpose="hub_task_request",
                    request_key=request_key,
                    project_dir=project_dir,
                    route=sub_route,
                    jobs=[direct_job],
                    request_meta=request_meta,
                )

                caller_thread = threading.current_thread()

                def _on_direct_done(done_fut) -> None:
                    try:
                        try:
                            exc = done_fut.exception()
                        except Exception:
                            exc = None
                        if exc is not None:
                            with self.store.tx() as conn:
                                cur = self.store.dispatch(request_key)
                                if cur is not None and cur["state"] in {"launching", "launched"}:
                                    self.store.update_dispatch(
                                        conn, request_key, state="failed", error=str(exc)[:1000]
                                    )
                                    self.store.emit(
                                        conn,
                                        run_id,
                                        "dispatch_failed",
                                        hub_id=hub["hub_id"],
                                        data={"request_key": request_key, "error": str(exc)[:1000]},
                                    )
                        self.store.notify_change()
                    finally:
                        if threading.current_thread() is not caller_thread:
                            self.store.close_thread()

                fut = self._sub_pool.submit(
                    run_direct_jobs,
                    store=self.store,
                    config=self.config,
                    run=run,
                    run_dir=self.run_dir(run_id),
                    mock_runtime=self._mock_runtime(run),
                    hub_id=hub["hub_id"],
                    purpose="hub_task_request",
                    request_key=request_key,
                    project_dir=project_dir,
                    route=sub_route,
                    jobs=[direct_job],
                    request_meta=request_meta,
                    permission_mode=perm_mode,
                    copy_inputs=_copy_staged,
                )
                fut.add_done_callback(_on_direct_done)
        except (AdapterError, BridgeError, OSError, ValueError) as exc:
            err_msg = str(exc)[:1000]
            with self.store.tx() as conn:
                cur = self.store.dispatch(request_key)
                if cur is None:
                    self.store.create_dispatch(
                        conn,
                        request_key=request_key,
                        run_id=run_id,
                        hub_id=hub["hub_id"],
                        purpose="hub_task_request",
                        state="failed",
                        project_dir=str(project_dir),
                        jobs_path=str(project_dir / "jobs" / f"{request_key}.failed.json"),
                        jobs_sha256="failed",
                        request={
                            "message_id": request["message_id"],
                            "action": action,
                            "verification_key": verification_key,
                            "subscribers": [hub["hub_id"]],
                            **({} if use_adms else {"direct_adapter": sub_route.get("adapter"), "direct_route": sub_route}),
                        },
                    )
                    self.store.update_dispatch(conn, request_key, state="failed", error=err_msg)
                elif cur["state"] in {"launching", "launched"}:
                    self.store.update_dispatch(conn, request_key, state="failed", error=err_msg)
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_failed",
                    hub_id=hub["hub_id"],
                    data={"request_key": request_key, "error": err_msg},
                )
                self.store.update_hub(
                    conn, run_id, hub["hub_id"], last_error=f"dispatch failed: {exc}"[:1000]
                )

    def _unresolved_challenges(
        self, run_id: str, body: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Counterexamples still open against the versions this plan adopts."""
        adopted = {(item["proposal_id"], int(item["version"])) for item in body.get("items") or []}
        proposal_versions = {(item["proposal_id"], int(item["version"])): item for item in self.store.proposals(run_id)}
        lineage = set(adopted)
        pending = list(adopted)
        while pending:
            node = pending.pop()
            for citation in (proposal_versions.get(node) or {}).get("cites") or []:
                parent, sep, version = citation.rpartition("@")
                if sep and version.isdigit() and (parent, int(version)) not in lineage:
                    lineage.add((parent, int(version)))
                    pending.append((parent, int(version)))
        out: list[dict[str, Any]] = []
        constraint_count = len(self.store.run(run_id)["constraints"])
        for challenge in self.store.challenges(run_id):
            key = (challenge["target_proposal_id"], int(challenge["target_version"]))
            hard_refs = [index for index in challenge.get("constraint_refs") or []
                         if 1 <= index <= constraint_count]
            inherited = hard_refs and (key in lineage or
                challenge["state"] == "orphaned" and any(seat == key[0] and ver > key[1] for seat, ver in lineage))
            if (key not in adopted and not inherited) or challenge["state"] == "closed":
                continue
            out.append(
                {
                    "challenge_id": challenge["challenge_id"],
                    "target": challenge["target_proposal_id"],
                    "target_version": challenge["target_version"],
                    "claim": challenge["claim"],
                    "changes_judgement": challenge["changes_judgement"],
                    "constraint_refs": hard_refs,
                    "state": challenge["state"],
                }
            )
        return out

    def _hard_constraint_violations(
        self, run_id: str, body: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Failed evidence bound to a hard constraint, against an adopted version.

        A failed dispatch or a failed check that names the constraint it breaks
        is proof enough to forbid formal execution of that version.
        """
        adopted = {(item["proposal_id"], int(item["version"])) for item in body.get("items") or []}
        violations: list[dict[str, Any]] = []
        for record in self.store.evidence_list(run_id, limit=-1):
            details = record.get("detail") or {}
            explicitly_confirmed = (
                record["status"] == "verified" and details.get("challenge_outcome") == "confirmed"
            )
            # A failed worker or checker is not proof against the design.
            proven_failure = record["status"] == "failed" and record["source_kind"] != "dispatch"
            if not (proven_failure or explicitly_confirmed):
                continue
            refs = details.get("constraint_refs") or []
            if not refs:
                continue
            key = (record.get("target_proposal_id"), record.get("target_version"))
            if key not in adopted:
                continue
            violations.append(
                {
                    "evidence_id": record["evidence_id"],
                    "target": record["target_proposal_id"],
                    "target_version": record["target_version"],
                    "constraints": refs,
                    "summary": record["summary"],
                }
            )
        return violations

    @staticmethod
    def _validate_execution_tasks(tasks: Sequence[dict[str, Any]]) -> None:
        """Every normalized delivery target has a single owner."""
        seen: dict[str, int] = {}
        for index, task in enumerate(tasks):
            for target in task["target_files"]:
                normalised = Scheduler._target_path(target).casefold()
                if normalised in seen:
                    raise protocol.ProtocolError(
                        f"target file {target!r} is claimed by tasks {seen[normalised]} and {index}"
                    )
                seen[normalised] = index

    @staticmethod
    def _target_path(target: str) -> str:
        path = pathlib.PurePosixPath(str(target).replace("\\", "/"))
        if not path.parts or path.is_absolute() or ".." in path.parts or ":" in str(path):
            raise protocol.ProtocolError(f"delivery target {target!r} must be run-relative")
        if path.as_posix().casefold() == "integration/approval.md":
            raise protocol.ProtocolError("integration/APPROVAL.md is reserved for the signed plan")
        return path.as_posix()

    def _joint_verifiers(self, names: Sequence[str]) -> list[dict]:
        available = {item["name"]: item for item in self.config.get("verifiers") or []
                     if item.get("name") and item.get("stage") == "delivery" and item.get("argv")}
        missing = set(names) - set(available)
        if missing:
            raise protocol.ProtocolError("unknown delivery verifier: " + ", ".join(sorted(missing)))
        return [available[name] for name in dict.fromkeys(names)]

    def _run_verifiers(
        self, run: dict[str, Any], action: dict[str, Any], proposals: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Run the configured deterministic verifiers for this plan candidate."""
        run_id = run["run_id"]
        verifiers = [
            item for item in self.config.get("verifiers") or []
            if item.get("stage") not in {"delivery", "diagnostic", "recheck", "reuse"}
        ]
        if not verifiers:
            return []
        workdir = self.run_dir(run_id) / "integration"
        workdir.mkdir(parents=True, exist_ok=True)
        log_dir = self.run_dir(run_id) / "verification"
        log_dir.mkdir(parents=True, exist_ok=True)
        candidate = {"task": run["task_body"], "constraints": run["constraints"],
                     "synthesis": action, "proposals": proposals}
        candidate_sha = protocol.canonical_sha256(candidate)
        candidate_file = log_dir / f"candidate-{candidate_sha}.json"
        candidate_file.write_text(dumps(candidate), encoding="utf-8")
        env = {**os.environ, "MULTI_HUB_VERIFICATION_INPUT": str(candidate_file)}
        results: list[dict[str, Any]] = []
        for verifier in verifiers:
            name = str(verifier.get("name") or "verifier")
            argv = [str(item) for item in (verifier.get("argv") or [])]
            if not argv:
                continue
            timeout = None if adaptive(run) else float(verifier.get("timeout_seconds") or 120)
            cwd = workdir
            if verifier.get("cwd"):
                candidate = pathlib.Path(str(verifier["cwd"]))
                cwd = candidate if candidate.is_absolute() else self.run_dir(run_id) / candidate
            try:
                proc = run_quiet(
                    argv,
                    cwd=str(cwd),
                    env=env,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout,
                )
                exit_code = proc.returncode
                stdout, stderr = proc.stdout or "", proc.stderr or ""
            except (OSError, subprocess.TimeoutExpired) as exc:
                exit_code = -1
                stdout = ""
                stderr = f"{type(exc).__name__}: {exc}"
            status = "verified" if exit_code == 0 else "failed"
            log_path = log_dir / f"{_slug(name)}-{candidate_sha[:16]}.log"
            log_path.write_text(
                f"$ {' '.join(argv)}\nexit={exit_code}\n--- stdout ---\n{stdout}\n"
                f"--- stderr ---\n{stderr}\n",
                encoding="utf-8",
            )
            with self.store.tx() as conn:
                evidence_id = self.store.alloc(conn, "evidence", "ev-", 4)
                self.store.add_evidence(
                    conn,
                    run_id=run_id,
                    evidence_id=evidence_id,
                    hub_id=None,
                    summary=f"验证器 {name} 退出码 {exit_code}",
                    conditions=f"cwd={cwd}",
                    status=status,
                    source_kind="verifier",
                    source_ref=str(log_path),
                    path=str(log_path),
                    sha256=protocol.file_sha256(str(log_path)),
                    detail={
                        "verifier": name,
                        "argv": argv,
                        "exit_code": exit_code,
                        "stdout": stdout[-2000:],
                        "stderr": stderr[-2000:],
                        "blocking": bool(verifier.get("blocking")),
                        **({"global_exclusions": verifier["global_exclusions"]}
                           if status == "verified" and isinstance(verifier.get("global_exclusions"), list) else {}),
                    },
                )
                self.store.emit(
                    conn,
                    run_id,
                    "evidence_verified" if status == "verified" else "evidence_failed",
                    data={
                        "evidence_id": evidence_id,
                        "verifier": name,
                        "exit_code": exit_code,
                        "log": str(log_path),
                    },
                )
            results.append(
                {
                    "name": name,
                    "status": status,
                    "exit_code": exit_code,
                    "evidence_id": evidence_id,
                    "log_path": str(log_path),
                    "blocking": bool(verifier.get("blocking")),
                    "stdout_head": stdout.strip().splitlines()[:5],
                }
            )
        return results

    # --------------------------------------------------------------- approve

    def preview_handoff(
        self, run_id: str, *, plan_id: str, version: int, plan_sha256: str, branches: list[str]
    ) -> dict:
        run = self.store.run(run_id)
        if not branched(run) or run["phase"] != protocol.PHASE_AWAITING_APPROVAL:
            raise RunStateError("当前阶段不能生成待签发交接")
        plan = self.store.plan_version(run_id, plan_id, version)
        if not plan or plan["sha256"] != plan_sha256 or plan["status"] != "candidate":
            raise RunStateError("卷宗版本已变更，请重新打开候选")
        validity = self._plan_validity(run_id, plan)
        if not validity["valid"]:
            raise RunStateError("；".join(validity["reasons"]))
        return self._sign_branch_plan(run, plan, branches)["handoff_manifest"]

    def approve(
        self,
        run_id: str,
        *,
        plan_id: str,
        version: int,
        plan_sha256: str,
        approver: str,
        note: str | None = None,
        branches: list[str] | None = None,
        handoff_sha256: str | None = None,
    ) -> dict[str, Any]:
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            raise RunStateError(f"run {run_id} is {run['phase']}")
        target = self.store.plan_version(run_id, plan_id, int(version))
        if target is None:
            raise RunStateError(
                f"plan {plan_id} v{version} does not exist; re-read the candidate list"
            )
        if target["sha256"] != plan_sha256:
            raise RunStateError(
                "plan_sha256 does not match the stored plan; the plan changed after review"
            )
        if target["status"] not in {"candidate", "approved"}:
            raise RunStateError(
                f"plan {plan_id} v{version} is {target['status']}, not approvable"
            )
        if branched(run) and run["phase"] not in {protocol.PHASE_AWAITING_APPROVAL, protocol.PHASE_EXECUTING}:
            raise RunStateError("请等待当前卷宗表决完成")
        with self.store.tx() as conn:
            current = self.store.run(run_id)
            if current["phase"] in protocol.TERMINAL_PHASES:
                raise RunStateError(f"run {run_id} is {current['phase']}")
            existing = self.store.granted_approval(run_id)
            if existing is not None:
                if (existing["plan_id"], existing["version"], existing["plan_sha256"]) == (
                    plan_id, int(version), plan_sha256,
                ):
                    if branched(current):
                        selected = self.store.execution_manifest(run_id)["signed"]["selected_branches"]
                        if (not isinstance(branches, list) or any(not isinstance(item, str) for item in branches)
                                or set(branches) != set(selected)):
                            raise RunStateError("该版本已签发另一组分支")
                    return self.run_view(run_id)
                raise RunStateError("a different plan version has already been approved")
            validity = self._plan_validity(run_id, target)
            if not validity["valid"]:
                raise RunStateError(
                    "this plan version is no longer valid: " + "；".join(validity["reasons"])
                )
            if (branched(current) or target["body"].get("execution_tasks")) and self._tooling(current, role="sub")["mode"] == "readonly":
                raise RunStateError("正式交付需要可写的项目权限档")
            snapshot = (self._sign_branch_plan(current, target, branches) if branched(current)
                        else self._execution_snapshot(target))
            manifest = snapshot.get("handoff_manifest")
            if handoff_sha256 is not None and (
                manifest is None or manifest["manifest_sha256"] != handoff_sha256
            ):
                raise RunStateError("签发交接预览已变更，请重新预览并核对")
            approval_id = self.store.add_approval(
                conn,
                run_id=run_id,
                plan_id=plan_id,
                version=int(version),
                plan_sha256=plan_sha256,
                approver=approver,
                status="granted",
                note=note,
            )
            if manifest is not None:
                snapshot["handoff_manifest"] = handoff.seal(manifest, approval_id=approval_id)
            self.store.set_plan_status(conn, run_id, plan_id, int(version), "approved")
            self.store.update_run(
                conn,
                run_id,
                approved_plan_id=plan_id,
                approved_version=int(version),
                approved_sha256=plan_sha256,
            )
            self.store.pin_execution(conn, run_id, approval_id, snapshot)
            self.store.emit(
                conn,
                run_id,
                "approval_granted",
                data={
                    "approval_id": approval_id,
                    "plan_id": plan_id,
                    "version": int(version),
                    "plan_sha256": plan_sha256,
                    "approver": approver,
                    "note": note,
                    "selected_branches": snapshot.get("selected_branches"),
                    "handoff_sha256": (snapshot.get("handoff_manifest") or {}).get("manifest_sha256"),
                },
            )
        self._start_execution(run_id)
        return self.run_view(run_id)

    # -------------------------------------------------------------- execution

    def _start_execution(self, run_id: str) -> None:
        lock = session_lock(f"approval-execution:{self.run_dir(run_id)}")
        if not lock.acquire(blocking=False):
            return
        try:
            self._prepare_execution(run_id)
        finally:
            lock.release()

    def _prepare_execution(self, run_id: str) -> None:
        run = self.store.run(run_id)
        if run["paused"] or run["pause_requested"] or run["phase"] in protocol.TERMINAL_PHASES:
            return
        approval = self.store.granted_approval(run_id)
        if approval is None:
            raise RunStateError("cannot execute without a granted approval")
        plan = self.store.plan_version(run_id, approval["plan_id"], approval["version"])
        if plan is None:
            raise RunStateError("approved plan version is missing")
        if plan["sha256"] != approval["plan_sha256"]:
            raise RunStateError("approved plan hash no longer matches the stored plan")
        snapshot = self.store.execution_manifest(run_id)
        if snapshot and snapshot["signed"].get("workflow") == "branched":
            self._start_branch_execution(run, snapshot, approval)
            return
        self._prepare_legacy_execution(run, plan, approval, snapshot)

    @staticmethod
    def _next_workspace_number(project_dir: pathlib.Path) -> int:
        state_path = project_dir / "main" / "multi-state.json"
        next_num = 1
        try:
            state = loads(state_path.read_text(encoding="utf-8-sig"), {})
            next_num = max(1, int((state or {}).get("next_subagent") or 1))
        except (OSError, ValueError):
            next_num = 1
        max_existing = 0
        try:
            if project_dir.is_dir():
                for child in project_dir.iterdir():
                    if child.is_dir():
                        m = re.fullmatch(r"subagent-(\d+)", child.name)
                        if m:
                            max_existing = max(max_existing, int(m.group(1)))
        except OSError:
            pass
        return max(next_num, max_existing + 1)

    def _tick_executing(self, run: dict[str, Any]) -> None:
        run_id = run["run_id"]
        if run["phase"] != protocol.PHASE_EXECUTING or run["paused"] or run["pause_requested"]:
            return
        snapshot = self.store.execution_manifest(run_id)
        if snapshot and snapshot["signed"].get("workflow") == "branched":
            lock = session_lock(f"approval-execution:{self.run_dir(run_id)}")
            if lock.acquire(blocking=False):
                try:
                    self._tick_branch_execution(run, snapshot)
                finally:
                    lock.release()
            return
        self._tick_legacy_executing(run, snapshot)

    def _fail_execution(self, run_id: str, reason: str) -> None:
        with self.store.tx() as conn:
            if self.store.run(run_id)["phase"] in protocol.TERMINAL_PHASES:
                return
            self.store.update_run(conn, run_id, error=reason[:1000])
            self.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason=reason[:1000])
            self.store.emit(conn, run_id, "execution_failed", data={"reason": reason[:2000]})

    # -------------------------------------------------------- limits & failure

    def _soft_pause_run(self, run_id: str, *, reason: str, detail: dict[str, Any] | None = None) -> None:
        """Pause a run cleanly for operator review without killing healthy work."""
        run = self.store.run_or_none(run_id)
        if run is None or run["phase"] in protocol.TERMINAL_PHASES or run["paused"] or run["pause_requested"]:
            return
        with self.store.tx() as conn:
            self.store.update_run(conn, run_id, pause_requested=1)
            self.store.emit(
                conn,
                run_id,
                "soft_pause_triggered",
                data={"reason": reason, "phase": run["phase"], **(detail or {})},
            )

    def _check_adaptive_progress(self, run: dict[str, Any]) -> None:
        """Record elapsed time and silence without interrupting live work."""
        if not adaptive(run) or run["paused"] or run["pause_requested"]:
            return
        run_id = run["run_id"]
        if run["phase"] in {protocol.PHASE_EXPLORING, protocol.PHASE_EXCHANGING,
                            protocol.PHASE_VOTING, protocol.PHASE_EXECUTING}:
            threshold = float(self._limits(run)["long_running_warning_seconds"])
            last = self.store.conn.execute(
                "SELECT type, ts FROM events WHERE run_id=? "
                "AND type IN ('phase_changed', 'resumed', 'long_running_warning') ORDER BY event_id DESC LIMIT 1",
                (run_id,),
            ).fetchone()
            if threshold > 0 and (last is None or last["type"] != "long_running_warning"):
                started = _parse_ts(last["ts"] if last else run["created_at"])
                elapsed = (_utcnow() - started).total_seconds() if started else 0
                if elapsed >= threshold:
                    self.store.emit_now(run_id, "long_running_warning", data={
                        "phase": run["phase"], "elapsed_seconds": round(elapsed, 1),
                        "threshold_seconds": threshold,
                        "reason": f"当前阶段已运行 {elapsed / 60:.1f} 分钟，仍在继续",
                    })
        silence_limit = float(self._limits(run).get("adaptive_silence_seconds") or 900)
        if silence_limit <= 0:
            return
        now_mono = time.monotonic()
        with self._lock:
            entries = [
                (turn_id, since)
                for (rid, turn_id), (_sig, since) in self._turn_activity.items()
                if rid == run_id
            ]
        for turn_id, since in entries:
            silent_for = now_mono - since
            if silent_for < silence_limit:
                continue
            key = (run_id, turn_id)
            with self._lock:
                if key in self._silence_warned:
                    continue
                self._silence_warned.add(key)
            self.store.emit_now(
                run_id,
                "progress_warning",
                data={
                    "turn_id": turn_id,
                    "kind": "turn_silence",
                    "silent_seconds": round(silent_for, 1),
                    "limit": silence_limit,
                    "reason": f"轮次 {turn_id} 已连续 {silent_for:.0f} 秒无实质输出，仍在等待",
                },
            )

    def _check_limits(self, run: dict[str, Any]) -> None:
        run_id = run["run_id"]
        fresh_run = self.store.run_or_none(run_id)
        if fresh_run is None or fresh_run["phase"] in protocol.TERMINAL_PHASES:
            return
        run = fresh_run
        if adaptive(run):
            self._check_adaptive_progress(run)
            return
        limits = self._limits(run)
        budget = limits.get("budget_max_total_tokens")
        if budget and int(budget) > 0:
            budget_int = int(budget)
            role_usage = self.usage_by_role(run_id)
            used = int(role_usage["budget_used_tokens"])
            scope_mode = role_usage["budget_scope_mode"]
            ratio = used / float(budget_int)
            warn_ratio = float(limits.get("budget_warn_ratio") or 0.70)
            soft_pause_ratio = float(limits.get("budget_soft_pause_ratio") or 0.90)
            if used > budget_int:
                if run["phase"] == protocol.PHASE_AWAITING_APPROVAL:
                    if (run_id, "exceeded") not in self._budget_warned:
                        self._budget_warned.add((run_id, "exceeded"))
                        self.store.emit_now(
                            run_id,
                            "budget_exceeded",
                            data={
                                "used": used,
                                "budget": budget_int,
                                "ratio": round(ratio, 3),
                                "scope": scope_mode,
                                "note": "already awaiting_approval; preserved candidate plan",
                            },
                        )
                    return
                if (
                    branched(run)
                    and run["phase"] in {protocol.PHASE_EXPLORING, protocol.PHASE_EXCHANGING, protocol.PHASE_VOTING}
                    and self.store.proposals(run_id)
                    and self.store.latest_plan(run_id) is None
                ):
                    if self._busy_count(run_id) > 0:
                        return
                    from .branch_workflow import proposal_ref

                    docket = self._branch_docket(run_id) or self._build_branch_docket(run)
                    votes = {seat: {} for seat in docket["seats"]}
                    for row in self._branch_messages(run_id, "ballot_vote"):
                        if row["payload"].get("docket_sha256") == docket["sha256"]:
                            votes.setdefault(row["from_hub"], {}).update(
                                {proposal_ref(v): v for v in (row["payload"].get("votes") or [])}
                            )
                    self._compile_branch_plan(run, docket, votes)
                    self._budget_warned.add((run_id, "exceeded"))
                    self.store.emit_now(
                        run_id,
                        "budget_exceeded",
                        data={
                            "used": used,
                            "budget": budget_int,
                            "ratio": round(ratio, 3),
                            "scope": scope_mode,
                            "action": "froze_proposals_to_awaiting_approval",
                        },
                    )
                    return
                self._budget_warned.add((run_id, "exceeded"))
                self._fail_with_detail(
                    run,
                    f"token budget exceeded ({scope_mode}): used {used} > {budget_int}",
                    event="budget_exceeded",
                )
                return
            if ratio >= warn_ratio and (run_id, "warn") not in self._budget_warned:
                self._budget_warned.add((run_id, "warn"))
                self.store.emit_now(
                    run_id,
                    "budget_warning",
                    data={
                        "used": used,
                        "budget": budget_int,
                        "ratio": round(ratio, 3),
                        "scope": scope_mode,
                    },
                )
            if ratio >= soft_pause_ratio and (run_id, "soft_pause") not in self._budget_warned:
                self._budget_warned.add((run_id, "soft_pause"))
                self._soft_pause_run(
                    run_id,
                    reason=(
                        f"token 预算已使用 {used}/{budget_int}（{ratio * 100:.1f}%，口径={scope_mode}），"
                        "已软暂停待机主决定继续或收口"
                    ),
                    detail={
                        "kind": "budget_soft_pause",
                        "used": used,
                        "budget": budget_int,
                        "ratio": round(ratio, 3),
                        "scope": scope_mode,
                    },
                )
        stall = float(run["limits"].get("stall_seconds") or 0)
        if stall and run["phase"] in {protocol.PHASE_EXPLORING, protocol.PHASE_EXCHANGING}:
            placeholders = ",".join("?" for _ in _HEARTBEAT_EVENTS)
            last = self.store.conn.execute(
                f"SELECT MAX(ts) AS ts FROM events WHERE run_id=? AND type NOT IN ({placeholders})",
                (run_id, *_HEARTBEAT_EVENTS),
            ).fetchone()
            last_ts = _parse_ts(last["ts"] if last else None)
            if last_ts is not None:
                idle = (_utcnow() - last_ts).total_seconds()
                if idle > stall:
                    self._fail_with_detail(
                        run,
                        f"no progress for {idle:.0f}s (limit {stall:.0f}s)",
                        event="stalled",
                    )

    def _fail_with_detail(self, run: dict[str, Any], reason: str, *, event: str) -> None:
        run_id = run["run_id"]
        hubs = self.store.hubs(run_id)
        affected = [
            {
                "hub_id": hub["hub_id"],
                "status": hub["status"],
                "rounds": hub["rounds_completed"],
                "submitted": hub["submitted_first_draft"],
                "last_error": hub["last_error"],
            }
            for hub in hubs
            if not hub["submitted_first_draft"]
            or hub["status"] in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}
        ]
        plan = self.store.latest_plan(run_id)
        if plan is not None and plan["status"] == "candidate":
            self._enter_awaiting_approval(run, plan)
            self.store.emit_now(
                run_id,
                event,
                data={
                    "reason": reason,
                    "affected_hubs": affected,
                    "missing": self._missing_items(run, hubs),
                    "note": "a reviewable plan already exists; moved to awaiting_approval",
                },
            )
            return
        with self.store.tx() as conn:
            self.store.set_phase(conn, run_id, protocol.PHASE_FAILED, reason=reason)
            self.store.update_run(conn, run_id, error=reason)
            self.store.emit(
                conn,
                run_id,
                event,
                data={
                    "reason": reason,
                    "affected_hubs": affected,
                    "missing": self._missing_items(run, hubs),
                },
            )

    @staticmethod
    def _missing_items(run: dict[str, Any], hubs: Sequence[dict[str, Any]]) -> list[str]:
        missing: list[str] = []
        for hub in hubs:
            if not hub["submitted_first_draft"]:
                missing.append(f"席位 {hub['hub_id']} 未提交初稿")
            if hub["status"] in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}:
                missing.append(
                    f"席位 {hub['hub_id']} 不可用（{hub['status']}）：{hub['last_error'] or '未知原因'}"
                )
        if run["phase"] == protocol.PHASE_EXPLORING:
            missing.append("尚未进入证据交换阶段")
        return missing

    def _finalise_cancel(self, run: dict[str, Any]) -> None:
        run_id = run["run_id"]
        with session_lock(f"cancel:{run_id}"):
            running_turns: list[dict[str, Any]] = []
            active_dispatches: list[dict[str, Any]] = []
            turn_pids: list[tuple[int, float]] = []
            dispatch_pids: list[tuple[int, float]] = []

            def _collect_turn_pids(turn_rec: dict[str, Any]) -> None:
                progress = turn_rec.get("progress") or {}
                created = progress.get("process_created_at")
                if not isinstance(created, (int, float)):
                    return
                for candidate in (turn_rec.get("pid"), progress.get("pid")):
                    if isinstance(candidate, int) and candidate > 0:
                        turn_pids.append((candidate, float(created)))

            with self.store.tx() as conn:
                fresh = self.store.run_or_none(run_id)
                if fresh is None or fresh["phase"] == protocol.PHASE_CANCELLED:
                    return
                self.store.set_phase(conn, run_id, protocol.PHASE_CANCELLED, reason="operator cancelled")
                for hub in self.store.hubs(run_id):
                    self.store.update_hub(conn, run_id, hub["hub_id"], status=protocol.HUB_CANCELLED)
                running_turns = self.store.running_turns(run_id)
                for turn in running_turns:
                    _collect_turn_pids(turn)
                    self.store.finish_turn(
                        conn,
                        turn["turn_id"],
                        state="cancelled",
                        error="run cancelled",
                    )
                    self.store.requeue_deliveries_for_turn(conn, turn["turn_id"])
                active_dispatches = [
                    item
                    for item in self.store.dispatches(run_id)
                    if item["state"] in {"launching", "launched", "uncertain"}
                ]
                for record in active_dispatches:
                    dispatch_pids.extend(_dispatch_pids(record))
                    self.store.update_dispatch(
                        conn,
                        record["request_key"],
                        state="interrupted",
                        error="run cancelled",
                    )

            # Re-read PIDs after committing terminal/interrupted states in case a
            # turn progress update or worker lease landed right before commit.
            for turn in running_turns:
                latest_turn = self.store.turn(turn["turn_id"])
                if latest_turn is not None:
                    _collect_turn_pids(latest_turn)
            for record in active_dispatches:
                latest_dispatch = self.store.dispatch(record["request_key"]) or record
                dispatch_pids.extend(_dispatch_pids(latest_dispatch))

            all_pids = list(dict.fromkeys([*turn_pids, *dispatch_pids]))
            killed_pids = [pid for pid, created in all_pids if _kill_pid_tree(pid, created)]

            self.store.emit_now(
                run_id,
                "cancelled",
                data={
                    "in_flight_turns": self._busy_count(run_id),
                    "cancelled_turns": [t["turn_id"] for t in running_turns],
                    "dispatches": [item["request_key"] for item in active_dispatches],
                    "pids": [pid for pid, _ in all_pids],
                    "killed_pids": killed_pids,
                    "killed": killed_pids,
                },
            )

    # --------------------------------------------------------------- operator

    def pause(self, run_id: str, *, actor: str) -> dict[str, Any]:
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            raise RunStateError(f"run {run_id} is {run['phase']}")
        if run["paused"] or run["pause_requested"]:
            return self.run_view(run_id)
        with self.store.tx() as conn:
            self.store.update_run(conn, run_id, pause_requested=1)
            self.store.emit(
                conn,
                run_id,
                "pause_requested",
                data={"actor": actor, "phase": run["phase"], "in_flight_turns": self._busy_count(run_id)},
            )
        return self.run_view(run_id)

    def resume(self, run_id: str, *, actor: str) -> dict[str, Any]:
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            raise RunStateError(f"run {run_id} is {run['phase']}")
        for record in self.store.dispatches(run_id):
            if record["state"] == "interrupted" and not record["request"].get("direct_adapter"):
                try:
                    self.bridge.resume_interrupted(record)
                except (BridgeError, OSError, subprocess.TimeoutExpired) as exc:
                    raise RunStateError(f"cannot resume {record['request_key']}: {exc}") from exc
        with self._lock:
            self._no_progress_streak[run_id] = 0
            self._silence_warned = {k for k in self._silence_warned if k[0] != run_id}
        with self.store.tx() as conn:
            self.store.update_run(
                conn, run_id, pause_requested=0, paused=0, paused_phase=None
            )
            self.store.emit(
                conn, run_id, "resumed", data={"actor": actor, "phase": run["phase"]}
            )
        return self.run_view(run_id)

    def retry_branch_task(
        self,
        run_id: str,
        scope_id: str,
        task_id: str | None,
        *,
        actor: str,
        mode: str | None = None,
    ) -> dict:
        run = self.store.run(run_id)
        snapshot = self.store.execution_manifest(run_id)
        if not snapshot or snapshot["signed"].get("workflow") != "branched":
            raise RunStateError("此运行没有已签发的分支")
        handoff.validate_manifest(snapshot["signed"], approval_id=snapshot["approval_id"])
        if mode not in {None, "task", "retry_failed", "review_only", "rerun_scope"}:
            raise RunStateError(f"不支持的分支重试模式：{mode}")
        retry_failed = mode == "retry_failed"
        if retry_failed and task_id is not None:
            raise RunStateError("批量重试无需指定单个 task_id")
        scope, binding = handoff.binding_for_scope(snapshot, scope_id)
        handoff.validate_manifest(binding["signed"], approval_id=binding["approval_id"])
        if scope is None:
            raise RunStateError(f"找不到签发范围 {scope_id}")
        outcomes = (snapshot["published"] or {}).get("scopes") or {}
        for other, _ in handoff.execution_bindings(snapshot):
            if (other.get("repair_root_scope") == scope_id
                    and (other.get("repair") or {}).get("continuation") == "original_session"
                    and (outcomes.get(other["id"]) or {}).get("status") not in {"published", "failed", "partial", "blocked"}):
                raise RunStateError("该范围的原会话正在隔离返修")
        outcome = outcomes.get(scope_id, {})
        if outcome.get("status") not in ("failed", "partial") or run["paused"] or run["cancel_requested"]:
            raise RunStateError("只能对失败且未取消的范围重试")
        key = f"{run_id}:{scope_id}"
        record = self.store.dispatch(key)
        if retry_failed and (
            record is None or record["state"] != "collected"
            or not any(task.get("task_id") and task.get("status") != "approved"
                       for task in (record.get("result") or {}).get("tasks", []))
        ):
            raise RunStateError("该范围没有已收集的失败子任务可供批量重试")
        if record is None:
            if not outcome.get("launch_failed"):
                raise RunStateError("该范围没有已启动的派发")
            if mode == "review_only":
                raise RunStateError("建档前失败的范围尚未产出工件，无法仅重跑验收")
            if task_id:
                valid_task_ids = {
                    handoff.task_identity(scope_id, index, task)
                    for index, task in enumerate(scope["tasks"], 1)
                }
                if task_id not in valid_task_ids:
                    raise RunStateError("任务 ID 不属于该范围的签发任务清单")
            with session_lock(f"approval-execution:{self.run_dir(run_id)}"):
                fresh_snap = self.store.execution_manifest(run_id) or {}
                fresh_pub = dict(fresh_snap.get("published") or {})
                fresh_scopes = dict(fresh_pub.get("scopes") or {})
                fresh_outcome = fresh_scopes.get(scope_id) or {}
                current = self.store.dispatch(key)
                if current is not None or not fresh_outcome.get("launch_failed"):
                    raise RunStateError("该范围已重试或仍在执行")
                for pub_key in [k for k in list(self._scope_publishes) if k[0] == key]:
                    self._scope_publishes.pop(pub_key, None)
                pending = self._scope_launches.get(key)
                if pending is not None and pending.done():
                    self._scope_launches.pop(key, None)
                fresh_scopes[scope_id] = {"status": "starting"}
                fresh_pub["scopes"] = fresh_scopes
                fresh_pub["status"] = "running"
                with self.store.tx() as conn:
                    self.store.publish_execution(conn, run_id, fresh_pub)
                    self.store.update_run(conn, run_id, error=None)
                    self.store.set_phase(
                        conn, run_id, protocol.PHASE_EXECUTING, reason="owner retried launch-failed scope"
                    )
                    self.store.emit(
                        conn,
                        run_id,
                        "branch_retry",
                        data={
                            "scope": scope_id,
                            "task_id": task_id,
                            "mode": mode or "rerun_scope",
                            "actor": actor,
                            "relaunch_after_launch_failure": True,
                        },
                    )
            return self.run_view(run_id)
        if record["purpose"] != "branch_execution":
            raise RunStateError("该范围没有已启动的派发")
        tasks = (record["result"] or {}).get("tasks", [])

        if mode == "review_only":
            if task_id:
                raise RunStateError("仅重跑验收模式无需指定单个 task_id")
            if record["state"] != "collected":
                raise RunStateError("仅对已收集产物的派发支持仅重跑验收")
            if not any(t.get("status") == "approved" and t.get("review_approved") for t in tasks):
                raise RunStateError("该范围没有已通过检查的子任务产物，无法仅重跑验收")
            with session_lock(f"approval-execution:{self.run_dir(run_id)}"):
                current = self.store.dispatch(key)
                if current is None or current["state"] != "collected":
                    raise RunStateError("该范围已重试或仍在执行")
                for pub_key in [k for k in list(self._scope_publishes) if k[0] == key]:
                    self._scope_publishes.pop(pub_key, None)
                meta = dict(current.get("request") or {})
                next_nonce = int(meta.get("review_nonce") or 0) + 1
                meta["review_nonce"] = next_nonce
                with self.store.tx() as conn:
                    self.store.update_dispatch(conn, key, request_json=meta)
                    self.store.update_run(conn, run_id, error=None)
                    self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="owner retried scope review")
                    self.store.emit(
                        conn,
                        run_id,
                        "branch_retry",
                        data={
                            "scope": scope_id,
                            "task_id": None,
                            "mode": "review_only",
                            "review_nonce": next_nonce,
                            "actor": actor,
                        },
                    )
            return self.run_view(run_id)

        if record["request"].get("direct_adapter"):
            scope, binding = handoff.binding_for_scope(snapshot, scope_id)
            if scope is None:
                raise RunStateError(f"找不到签发范围 {scope_id}")
            rerun_all = mode == "rerun_scope"
            if not rerun_all and task_id and not any(task["task_id"] == task_id and task["status"] != "approved" for task in tasks):
                raise RunStateError("任务 ID 未出现在该范围的失败任务列表")
            with session_lock(f"approval-execution:{self.run_dir(run_id)}"):
                current = self.store.dispatch(key)
                if current is None or current["state"] not in {"collected", "interrupted", "failed"}:
                    raise RunStateError("该范围已重试或仍在执行")
                # Synchronously validate manifest and signed/upstream inputs BEFORE
                # transitioning state to launching so invalid retries never strand the dispatch.
                try:
                    prepared = self._prepare_direct_branch_retry(run, scope, current, rerun_all=rerun_all)
                except (BridgeError, OSError, ValueError) as exc:
                    raise RunStateError(str(exc)) from exc
                for pub_key in [k for k in list(self._scope_publishes) if k[0] == key]:
                    self._scope_publishes.pop(pub_key, None)
                with self.store.tx() as conn:
                    update_kw: dict[str, Any] = {
                        "state": "launching",
                        "dispatch_id": None,
                        "error": None,
                    }
                    if rerun_all:
                        update_kw["result_json"] = None
                    self.store.update_dispatch(conn, key, **update_kw)
                    self.store.update_run(conn, run_id, error=None)
                    self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="owner retried direct scope")
                    self.store.emit(
                        conn,
                        run_id,
                        "branch_retry",
                        data={
                            "scope": scope_id,
                            "task_id": None if rerun_all else task_id,
                            "mode": mode or "task",
                            "actor": actor,
                            "executor": "direct",
                            "incremental": not rerun_all,
                        },
                    )
                sub_pool = getattr(self, "_sub_pool", self._pool)
                retry_fut = sub_pool.submit(
                    self._retry_direct_branch_scope,
                    run,
                    scope,
                    current,
                    None if rerun_all else task_id,
                    rerun_all=rerun_all,
                    prepared=prepared,
                )

                caller_thread = threading.current_thread()

                def _on_retry_done(done_fut) -> None:
                    try:
                        try:
                            exc = done_fut.exception()
                        except Exception:
                            exc = None
                        if exc is not None:
                            cur_rec = self.store.dispatch(key)
                            if cur_rec is not None and cur_rec["state"] == "launching":
                                with self.store.tx() as conn:
                                    self.store.update_dispatch(
                                        conn, key, state="failed", error=str(exc)[:1000]
                                    )
                        self.store.notify_change()
                    finally:
                        if threading.current_thread() is not caller_thread:
                            self.store.close_thread()

                retry_fut.add_done_callback(_on_retry_done)
                self._scope_launches[key] = retry_fut
            return self.run_view(run_id)

        if mode == "rerun_scope":
            scope, binding = handoff.binding_for_scope(snapshot, scope_id)
            if scope is None:
                raise RunStateError(f"找不到签发范围 {scope_id}")
            try:
                with session_lock(f"approval-execution:{self.run_dir(run_id)}"):
                    current = self.store.dispatch(key)
                    if current is None or current["state"] not in {
                        "collected",
                        "interrupted",
                        "failed",
                        "confirmed_missing",
                    }:
                        raise RunStateError("该范围已重试或仍在执行")
                    fresh_snap = self.store.execution_manifest(run_id) or snapshot
                    published_scopes = (fresh_snap.get("published") or {}).get("scopes") or {}
                    common_scope = published_scopes.get("common") or {}
                    common_artifacts = {
                        item["path"].casefold(): item
                        for item in common_scope.get("artifacts", [])
                        if isinstance(item, dict) and item.get("path")
                    }
                    upstream_artifacts: dict[str, dict[str, dict[str, Any]]] = {}
                    upstream_results: dict[str, str] = {}
                    for task in scope["tasks"]:
                        for target in task.get("requires_common") or []:
                            try:
                                norm = self._target_path(target).casefold()
                            except protocol.ProtocolError as exc:
                                raise RunStateError(f"所需的共用输出路径非法 {target}：{exc}") from exc
                            if common_scope.get("status") not in ("published", "partial"):
                                raise RunStateError(f"所需的共用输出未通过验收 {target}")
                            artifact = common_artifacts.get(norm)
                            if artifact is None:
                                raise RunStateError(f"所需的共用输出未通过验收 {target}")
                            art_abs = str(artifact.get("absolute_path") or "")
                            art_sha = str(artifact.get("sha256") or "")
                            art_src = pathlib.Path(art_abs) if art_abs else None
                            if (
                                art_src is None
                                or not art_src.is_file()
                                or not art_sha
                                or protocol.file_sha256(str(art_src)) != art_sha
                            ):
                                raise RunStateError(f"所需的共用输出缺失或哈希已变更 {target}")
                            upstream_results["common"] = str(common_scope.get("result_sha256") or "")
                    req_scope_files = [
                        req
                        for task in scope["tasks"]
                        for req in (task.get("requires_scope_files") or [])
                    ]
                    req_scope_files.extend(scope.get("assembled_paths", []))
                    required_up_scopes = list(
                        dict.fromkeys(
                            [
                                *(str(up_id) for up_id in (scope.get("requires_scopes") or []) if up_id),
                                *(
                                    str(req["scope"])
                                    for req in req_scope_files
                                    if isinstance(req, dict) and req.get("scope")
                                ),
                            ]
                        )
                    )
                    for up_id in required_up_scopes:
                        up_scope = published_scopes.get(up_id) or {}
                        if up_scope.get("status") != "published":
                            raise RunStateError(f"所需的上游分支 {up_id} 未通过验收")
                        upstream_artifacts[up_id] = {
                            item["path"].casefold(): item
                            for item in up_scope.get("artifacts", [])
                            if isinstance(item, dict) and item.get("path")
                        }
                        upstream_results[up_id] = str(up_scope.get("result_sha256") or "")
                    for req in req_scope_files:
                        if not isinstance(req, dict) or not req.get("scope") or not req.get("path"):
                            raise RunStateError("所需的上游分支文件声明缺失 scope 或 path")
                        up_id = str(req["scope"])
                        try:
                            up_path = self._target_path(req["path"])
                        except protocol.ProtocolError as exc:
                            raise RunStateError(f"所需的上游分支产物路径非法 {req.get('path')}：{exc}") from exc
                        artifact = (upstream_artifacts.get(up_id) or {}).get(up_path.casefold())
                        if artifact is None:
                            raise RunStateError(f"所需的上游分支 {up_id} 产物未通过验收 {up_path}")
                        art_abs = str(artifact.get("absolute_path") or "")
                        art_sha = str(artifact.get("sha256") or "")
                        art_src = pathlib.Path(art_abs) if art_abs else None
                        if (
                            art_src is None
                            or not art_src.is_file()
                            or not art_sha
                            or protocol.file_sha256(str(art_src)) != art_sha
                        ):
                            raise RunStateError(f"所需的上游分支 {up_id} 产物缺失或哈希已变更 {up_path}")
                    prev_dispatch_id = current.get("dispatch_id")
                    for pub_key in [k for k in list(self._scope_publishes) if k[0] == key]:
                        self._scope_publishes.pop(pub_key, None)
                    self._submit_branch_scope(
                        run,
                        scope,
                        key,
                        pathlib.Path(str(current["project_dir"])),
                        common_artifacts,
                        upstream_artifacts,
                        resubmit_fresh=True,
                        upstream_results=upstream_results,
                        **({"review_context": binding["signed"]["review_context"]} if scope.get("task_review") else {}),
                        **({"handoff_manifest": binding["signed"]["handoff_manifest"]}
                           if binding["signed"].get("handoff_manifest") else {}),
                    )
                    updated = self.store.dispatch(key) or {}
                    with self.store.tx() as conn:
                        self.store.update_run(conn, run_id, error=None)
                        self.store.set_phase(
                            conn, run_id, protocol.PHASE_EXECUTING, reason="owner reran full ADMS scope"
                        )
                        self.store.emit(
                            conn,
                            run_id,
                            "branch_retry",
                            data={
                                "scope": scope_id,
                                "task_id": None,
                                "mode": "rerun_scope",
                                "executor": "adms",
                                "fresh_dispatch": True,
                                "previous_dispatch_id": prev_dispatch_id,
                                "dispatch_id": updated.get("dispatch_id"),
                                "actor": actor,
                            },
                        )
            except (BridgeError, OSError, subprocess.TimeoutExpired) as exc:
                raise RunStateError(f"ADMS 整范围重跑失败 {exc}") from exc
            return self.run_view(run_id)

        effective_task_id = task_id
        if effective_task_id and not any(task["task_id"] == effective_task_id and task["status"] != "approved" for task in tasks):
            raise RunStateError("任务 ID 未出现在该范围的失败任务列表")
        if not effective_task_id and not retry_failed and record["state"] != "interrupted":
            raise RunStateError("该范围需要指定失败任务的 ADMS task_id，或选择批量重试、重新验收或整范围重跑")
        try:
            with session_lock(f"approval-execution:{self.run_dir(run_id)}"):
                current = self.store.dispatch(key)
                if current["state"] not in {"collected", "interrupted"}:
                    raise RunStateError("该范围已重试或仍在执行")
                for pub_key in [k for k in list(self._scope_publishes) if k[0] == key]:
                    self._scope_publishes.pop(pub_key, None)
                if retry_failed:
                    self.bridge.resume_interrupted(current, retry_failed=True)
                else:
                    self.bridge.resume_interrupted(current, effective_task_id)
                with self.store.tx() as conn:
                    self.store.update_run(conn, run_id, error=None)
                    self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="owner retried scope")
                    self.store.emit(
                        conn,
                        run_id,
                        "branch_retry",
                        data={
                            "scope": scope_id,
                            "task_id": effective_task_id,
                            "mode": mode or "task",
                            "actor": actor,
                        },
                    )
        except (BridgeError, OSError, subprocess.TimeoutExpired) as exc:
            raise RunStateError(f"ADMS 重试失败 {exc}") from exc
        return self.run_view(run_id)

    def select_branch_result(self, run_id: str, scope_id: str, result_sha256: str, *, actor: str) -> dict:
        with self.store.tx() as conn:
            run = self.store.run(run_id)
            snapshot = self.store.execution_manifest(run_id) or {}
            publication = snapshot.get("published") or {}
            if run["phase"] != protocol.PHASE_COMPLETED or publication.get("workflow") != "branched":
                raise RunStateError("请在分支执行结束后选型")
            result = publication["scopes"].get(scope_id, {})
            if (result.get("status") != "published" or result.get("reconsideration_internal")
                    or result.get("result_sha256") != result_sha256):
                raise RunStateError("请选择一个已验收的交付范围及其结果哈希")
            for item in [*result["artifacts"], *result.get("shared_inputs", [])]:
                path = pathlib.Path(item["absolute_path"])
                if not path.is_file() or protocol.file_sha256(str(path)) != item["sha256"]:
                    raise RunStateError(f"交付文件与验收哈希不一致 {item['path']}")
            selection = {
                "scope": scope_id, "result_sha256": result_sha256, "selected_at": now_iso(),
                "approval_id": snapshot["approval_id"], "actor": actor,
                "artifacts": result["artifacts"],
                "shared_inputs": result.get("shared_inputs", []),
            }
            self.store.add_message(conn, run_id=run_id, kind="owner_selection", from_hub=None,
                                   to=[], payload=selection, card={"headline": scope_id})
        return selection

    def cancel(self, run_id: str, *, actor: str) -> dict[str, Any]:
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            return self.run_view(run_id)
        with self.store.tx() as conn:
            self.store.update_run(conn, run_id, cancel_requested=1)
            self.store.emit(conn, run_id, "cancel_requested", data={"actor": actor})
        self._finalise_cancel(self.store.run(run_id))
        return self.run_view(run_id)

    def append_user_message(
        self,
        run_id: str,
        *,
        text: str,
        kind: str = "note",
        actor: str = "owner",
        constraints: Sequence[str] | None = None,
        goal: str | None = None,
        acceptance: Sequence[str] | None = None,
        idempotency_key: str | None = None,
        request_sha256: str | None = None,
    ) -> dict[str, Any]:
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            raise RunStateError(f"run {run_id} is {run['phase']}")
        body = (text or "").strip()
        if not body:
            raise RunStateError("message text must not be empty")
        if constraints is not None and not all(isinstance(item, str) for item in constraints):
            raise RunStateError("constraints must be strings")
        if goal is not None and (not branched(run) or not isinstance(goal, str) or not goal.strip()):
            raise RunStateError("goal revision requires a branched run and nonempty text")
        if acceptance is not None and (goal is None or not isinstance(acceptance, list) or any(
            not isinstance(item, str) or not item.strip() for item in acceptance
        )):
            raise RunStateError("acceptance revision requires a goal and an array of nonempty strings")
        if idempotency_key:
            cached, conflict = self.store.idempotent_lookup(
                f"runs.{run_id}.messages", idempotency_key, request_sha256 or ""
            )
            if conflict:
                raise RunStateError("idempotency key reused with a different request body")
            if cached:
                return cached
        hubs = self._hub_ids(run)
        with self.store.tx() as conn:
            if idempotency_key:
                cached, conflict = self.store.idempotent_lookup(
                    f"runs.{run_id}.messages", idempotency_key, request_sha256 or "", conn=conn
                )
                if conflict:
                    raise RunStateError("idempotency key reused with a different request body")
                if cached:
                    return cached
            run = self.store.run(run_id)
            old_goal = run["limits"].get("goal") or {}
            revised = None
            if goal is not None:
                if self.store.granted_approval(run_id):
                    raise RunStateError("目标已绑定签发版本。另建运行可调整施工范围并保留本次工件。")
                revised = {"version": old_goal.get("version", 0) + 1, "objective": goal.strip(),
                           "acceptance": list(acceptance) if acceptance is not None else old_goal.get("acceptance", [])}
            message_id, created = self.store.add_message(
                conn,
                run_id=run_id,
                kind="operator" if kind == "note" else f"operator_{kind}",
                from_hub=None,
                to=hubs,
                payload={
                    "text": body,
                    "role": kind,
                    "actor": actor,
                    "constraints": list(constraints or []),
                    "goal": revised,
                },
                card={"headline": f"机主补充（{actor}）：{body.splitlines()[0][:120]}"},
                full_chars=len(body),
            )
            if constraints:
                merged = list(run["constraints"]) + [item for item in constraints if item not in run["constraints"]]
                self.store.update_run(conn, run_id, constraints_json=dumps(merged))
                self.store.emit(
                    conn,
                    run_id,
                    "constraints_updated",
                    data={"added": list(constraints), "total": len(merged), "actor": actor},
                )
            phase = run["phase"]
            if revised:
                self.store.update_run(conn, run_id, limits_json=dumps({**run["limits"], "goal": revised}))
                self.store.emit(conn, run_id, "goal_revised", data={"goal": revised, "actor": actor})
            if (constraints or revised) and phase in {
                protocol.PHASE_VOTING,
                protocol.PHASE_AWAITING_APPROVAL,
                protocol.PHASE_EXECUTING,
            }:
                # A new hard constraint invalidates every candidate: none of them
                # was written against it. A plain note does not.
                for plan in self.store.plans(run_id):
                    if plan["status"] in {"candidate", "approved"}:
                        self.store.set_plan_status(
                            conn, run_id, plan["plan_id"], plan["version"], "invalid"
                        )
                if phase == protocol.PHASE_AWAITING_APPROVAL:
                    self.store.set_phase(
                        conn, run_id, protocol.PHASE_EXCHANGING,
                        reason="owner updated the goal or a hard constraint; reopen discussion",
                    )
                if branched(run) and not adaptive(run) and phase != protocol.PHASE_EXECUTING:
                    next_round = max(hub["rounds_completed"] for hub in self.store.hubs(run_id)) + 2
                    limits = {**self.store.run(run_id)["limits"], "max_hub_rounds": max(
                        next_round, int(run["limits"].get("max_hub_rounds") or 4))}
                    self.store.update_run(conn, run_id, limits_json=dumps(limits))
            self.store.emit(
                conn,
                run_id,
                "operator_message",
                message_id=message_id,
                data={"kind": kind, "actor": actor, "chars": len(body), "constraints": list(constraints or [])},
            )
            response = {"message_id": message_id, "created": created, "run_id": run_id}
            if idempotency_key:
                self.store.idempotent_store(
                    conn,
                    f"runs.{run_id}.messages",
                    idempotency_key,
                    request_sha256 or "",
                    response,
                )
        return response

    def retry_hub(self, run_id: str, hub_id: str, *, actor: str) -> dict[str, Any]:
        """Put a failed / timed-out / unavailable seat back to work ("等待复试")."""
        run = self.store.run(run_id)
        if run["phase"] in protocol.TERMINAL_PHASES:
            raise RunStateError(f"run {run_id} is {run['phase']}")
        hub = self.store.hub(run_id, hub_id)
        retryable = {
            protocol.HUB_FAILED,
            protocol.HUB_TIMEOUT,
            protocol.HUB_UNAVAILABLE,
            protocol.HUB_CANCELLED,
        }
        if hub["status"] not in retryable:
            raise RunStateError(
                f"hub {hub_id} is {hub['status']}; only failed/timeout/unavailable seats retry"
            )
        round_limit = int(run["limits"].get("max_hub_rounds") or 4)
        rounds = int(hub["rounds_completed"])
        granted = not adaptive(run) and rounds >= round_limit
        with self.store.tx() as conn:
            reopening_explore = (
                adaptive(run)
                and run["phase"] in {protocol.PHASE_VOTING, protocol.PHASE_AWAITING_APPROVAL}
                and not self.store.granted_approval(run_id)
                and not hub["submitted_first_draft"]
            )
            restored_status = (
                protocol.HUB_PENDING
                if ((run["phase"] == protocol.PHASE_EXPLORING or reopening_explore) and not hub["submitted_first_draft"])
                else protocol.HUB_IDLE
            )
            self.store.update_hub(
                conn,
                run_id,
                hub_id,
                status=restored_status,
                failure_kind=None,
                last_error=None,
                detail={**(hub.get("detail") or {}), "retried_by": actor, "retried_at": now_iso()},
                **({"rounds_completed": round_limit - 1} if granted else {}),
            )
            if adaptive(run) and run["phase"] in {protocol.PHASE_VOTING, protocol.PHASE_AWAITING_APPROVAL} and not self.store.granted_approval(run_id):
                for plan in self._candidate_plans(run_id):
                    self.store.set_plan_status(conn, run_id, plan["plan_id"], plan["version"], "invalid")
                if branched(run):
                    next_phase = protocol.PHASE_VOTING if hub["submitted_first_draft"] else protocol.PHASE_EXPLORING
                else:
                    next_phase = protocol.PHASE_EXCHANGING if hub["submitted_first_draft"] else protocol.PHASE_EXPLORING
                self.store.set_phase(conn, run_id, next_phase, reason="owner retried a seat before signing")
            self.store.emit(
                conn,
                run_id,
                "hub_retry",
                hub_id=hub_id,
                data={
                    "actor": actor,
                    "previous_status": hub["status"],
                    "previous_failure": hub["failure_kind"],
                    "previous_error": (hub["last_error"] or "")[:500],
                    "extra_round_granted": granted,
                },
            )
        return self.run_view(run_id)

    def confirm_dispatch(self, request_key: str, *, launched: bool, actor: str) -> dict[str, Any]:
        return self.bridge.confirm(request_key, launched=launched, operator=actor)


def _matches_artifact(artifact: dict[str, Any]) -> bool:
    if not artifact.get("path") or not artifact.get("sha256"):
        return False
    try:
        return hashlib.sha256(pathlib.Path(artifact["path"]).read_bytes()).hexdigest() == artifact["sha256"]
    except OSError:
        return False


def _dispatch_pids(record: dict[str, Any]) -> list[tuple[int, float]]:
    """Process identities recorded by ADMS or direct-sub workers."""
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
    return list(dict.fromkeys(pids))


def _kill_pid_tree(pid: Any, created_at: Any) -> bool:
    """Kill one process tree; returns True when the kill was accepted."""
    if not isinstance(pid, int) or pid <= 0 or not isinstance(created_at, (int, float)):
        return False
    if os.name != "nt":  # pragma: no cover - target platform is Windows
        return False
    current = process_created_at(pid)
    if current is None or abs(current - created_at) > 0.05:
        return False
    completed = run_quiet(
        ["C:\\Windows\\System32\\taskkill.exe", "/T", "/F", "/PID", str(pid)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    return completed.returncode == 0
