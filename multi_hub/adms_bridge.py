"""Bridge to the existing ad-multi-sys (`multi.py`) sub/checker dispatcher.

The bridge owns exactly one thing: turning a hub's `task_request` into a real
local dispatch, then reading the *native* dispatch record back
(`main/dispatches/<id>/summary.json`, `task-results/*.json`). It never trusts a
hub's own claim that something was verified.

Ordering is deliberate (plan section 6.3): persist request key + jobs file,
*then* start the subprocess. Recovery reconciles by stable request key, recorded
task ids and the jobs hash, so a crash in the window between "jobs written" and
"dispatch id saved" resolves to a decision instead of a silent re-run.
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Sequence

from .protocol import canonical_sha256, file_sha256
from .proc import pid_alive as _pid_alive, run_quiet
from .store import Store, dumps, loads, now_iso

# Dispatch states.
D_PLANNED = "planned"
D_LAUNCHING = "launching"
D_LAUNCHED = "launched"
D_COLLECTED = "collected"
D_FAILED = "failed"
D_UNCERTAIN = "uncertain"
D_CONFIRMED_MISSING = "confirmed_missing"
D_INTERRUPTED = "interrupted"

TERMINAL_DISPATCH_STATES = frozenset({D_COLLECTED, D_FAILED, D_CONFIRMED_MISSING, D_INTERRUPTED})


@lru_cache(maxsize=256)
def _read_native_usage(path: pathlib.Path, size: int, mtime_ns: int, adapter: str = "dsh") -> dict[str, Any]:
    text = path.read_text(encoding="utf-8", errors="replace")
    if adapter == "codex":
        from .cli_adapters import parse_cli_events

        return parse_cli_events("codex", text).usage or {"source": "unknown"}
    if adapter == "antigravity":
        from .antigravity_adapter import parse_antigravity_events

        return parse_antigravity_events(text).usage or {"source": "unknown"}
    from .adapters import parse_headless_events

    return parse_headless_events(text)["usage"]


def _dedup_cumulative_usage(
    highwater: dict[tuple[str, str], dict[str, int]],
    adapter_name: str,
    session_id: str | None,
    raw_usage: dict[str, Any],
) -> dict[str, Any]:
    usage = dict(raw_usage or {})
    is_cumulative = bool(usage.pop("cumulative", False))
    if not (adapter_name == "codex" or is_cumulative) or usage.get("source") != "provider" or not session_id:
        return usage
    keys = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "thinking_tokens")
    current = {k: int(usage.get(k) or 0) for k in keys if k in usage or k != "thinking_tokens"}
    hkey = (adapter_name, str(session_id))
    prev = highwater.get(hkey)
    monotonic = isinstance(prev, dict) and all(current[k] >= int(prev.get(k) or 0) for k in current)
    highwater[hkey] = dict(current)
    if not monotonic or prev is None:
        return usage
    delta = dict(usage)
    for k, val in current.items():
        delta[k] = val - int(prev.get(k) or 0)
    return delta


def dispatch_usage_detailed(
    record: dict[str, Any],
    *,
    seen_dirs: set[pathlib.Path] | None = None,
    cumulative_highwater: dict[tuple[str, str], dict[str, int]] | None = None,
):
    """Yield ``(role, usage, route_meta)`` for native ADMS runs, hub-review-* and hub-repair-* attempts."""
    dispatch_ids: list[str] = []
    for prev_id in (record.get("request") or {}).get("previous_dispatch_ids") or []:
        if isinstance(prev_id, str) and prev_id and prev_id not in dispatch_ids:
            dispatch_ids.append(prev_id)
    cur_id = record.get("dispatch_id")
    if isinstance(cur_id, str) and cur_id and cur_id not in dispatch_ids:
        dispatch_ids.append(cur_id)
    if not dispatch_ids:
        return
    project = pathlib.Path(record["project_dir"]).resolve()
    seen: set[pathlib.Path] = seen_dirs if seen_dirs is not None else set()
    highwater: dict[tuple[str, str], dict[str, int]] = (
        cumulative_highwater if cumulative_highwater is not None else {}
    )
    workspaces: set[pathlib.Path] = set()
    ordered_execs: list[tuple[str, str, pathlib.Path]] = []
    for dispatch_id in dispatch_ids:
        directory = project / "main" / "dispatches" / dispatch_id
        for lease in sorted(directory.glob("workers/*.json")):
            try:
                info = loads(lease.read_text(encoding="utf-8-sig"), {})
                if "execution" not in info:
                    continue
                execution = pathlib.Path(info["execution"]).resolve()
                rel = execution.relative_to(project)
                scope = rel.parts[0]
            except (OSError, KeyError, ValueError, IndexError, TypeError):
                continue
            if not scope.startswith(("subagent-", "subc-", "check-agent-")) or execution in seen:
                continue
            seen.add(execution)
            workspaces.add(project / scope)
            ordered_execs.append((execution.name, scope, execution))

    ordered_execs.sort(key=lambda item: (item[0], str(item[2])))
    for _exec_name, scope, execution in ordered_execs:
        adapter_name = "dsh"
        route_meta: dict[str, Any] = {}
        session_id: str | None = None
        try:
            adapter_meta = loads((execution / "adapter.json").read_text(encoding="utf-8-sig"), {})
            if isinstance(adapter_meta, dict) and adapter_meta.get("adapter"):
                adapter_name = str(adapter_meta["adapter"]).strip().lower()
        except OSError:
            pass
        try:
            res_meta = loads((execution / "result.json").read_text(encoding="utf-8-sig"), {})
            if isinstance(res_meta, dict):
                session_id = res_meta.get("session_id")
                route_meta = {
                    "adapter": res_meta.get("adapter") or adapter_name,
                    "provider": res_meta.get("provider"),
                    "model": res_meta.get("model"),
                }
        except OSError:
            pass
        try:
            log = execution / "events.jsonl"
            stat = log.stat()
            raw_usage = _read_native_usage(log, stat.st_size, stat.st_mtime_ns, adapter_name)
            usage = _dedup_cumulative_usage(highwater, adapter_name, session_id, raw_usage)
        except OSError:
            usage = {"source": "unknown"}
        yield ("checker" if scope.startswith("check-agent-") else "sub"), usage, route_meta

        # Also harvest TaskReview per-task review folders under this execution (`hub-review-*`).
        for rev_dir in sorted(execution.glob("hub-review-*")):
            if not rev_dir.is_dir():
                continue
            resolved_rev = rev_dir.resolve()
            if resolved_rev in seen:
                continue
            seen.add(resolved_rev)
            try:
                rev_json = loads((rev_dir / "result.json").read_text(encoding="utf-8-sig"), {})
            except OSError:
                continue
            if not isinstance(rev_json, dict) or rev_json.get("short_circuited"):
                continue
            rev_usage = rev_json.get("usage") if isinstance(rev_json.get("usage"), dict) else {"source": "unknown"}
            rev_route = rev_json.get("route") if isinstance(rev_json.get("route"), dict) else {}
            rev_adapter = str(rev_route.get("adapter") or "")
            rev_usage = _dedup_cumulative_usage(highwater, rev_adapter, rev_json.get("session_id"), rev_usage)
            yield "checker", rev_usage, rev_route

    # Also harvest TaskReview escalated repair folders (`workspace/runs/hub-repair-*`) and any reviews beneath them.
    for ws in sorted(workspaces):
        runs_dir = ws / "runs"
        if not runs_dir.is_dir():
            continue
        for rep_dir in sorted(runs_dir.glob("hub-repair-*")):
            if not rep_dir.is_dir():
                continue
            resolved_rep = rep_dir.resolve()
            if resolved_rep in seen:
                continue
            seen.add(resolved_rep)
            try:
                rep_json = loads((rep_dir / "result.json").read_text(encoding="utf-8-sig"), {})
            except OSError:
                continue
            if not isinstance(rep_json, dict):
                continue
            rep_usage = rep_json.get("usage") if isinstance(rep_json.get("usage"), dict) else {"source": "unknown"}
            rep_route = rep_json.get("route") if isinstance(rep_json.get("route"), dict) else (
                {"route_name": rep_json.get("hub_repair_route")} if rep_json.get("hub_repair_route") else {}
            )
            rep_adapter = str(rep_route.get("adapter") or "")
            rep_usage = _dedup_cumulative_usage(highwater, rep_adapter, rep_json.get("session_id"), rep_usage)
            yield "sub", rep_usage, rep_route
            for rev_dir in sorted(rep_dir.glob("hub-review-*")):
                if not rev_dir.is_dir():
                    continue
                resolved_rev = rev_dir.resolve()
                if resolved_rev in seen:
                    continue
                seen.add(resolved_rev)
                try:
                    rev_json = loads((rev_dir / "result.json").read_text(encoding="utf-8-sig"), {})
                except OSError:
                    continue
                if not isinstance(rev_json, dict):
                    continue
                rev_usage = rev_json.get("usage") if isinstance(rev_json.get("usage"), dict) else {"source": "unknown"}
                rev_route = rev_json.get("route") if isinstance(rev_json.get("route"), dict) else {}
                rev_adapter = str(rev_route.get("adapter") or "")
                rev_usage = _dedup_cumulative_usage(highwater, rev_adapter, rev_json.get("session_id"), rev_usage)
                yield "checker", rev_usage, rev_route


def dispatch_usage(record: dict[str, Any]):
    """Yield provider usage for the actual attempts belonging to one native ADMS dispatch."""
    for role, usage, _route in dispatch_usage_detailed(record):
        yield role, usage


class BridgeError(RuntimeError):
    pass


@dataclass
class LaunchResult:
    request_key: str
    dispatch_id: str | None
    pid: int | None
    exit_code: int
    stdout: str
    stderr: str
    error: str | None = None


def _summary_state(summary: dict[str, Any] | None) -> str:
    if not summary:
        return "missing"
    counts = summary.get("counts") or {}
    running = {"pending", "running", "queued", "dispatched"}
    if any(key in running for key in counts):
        return "running"
    return "terminal"


class AdmsBridge:
    def __init__(self, config: dict[str, Any], store: Store):
        self.config = config
        self.store = store
        adms = config.get("adms") or {}
        configured = adms.get("skill_dir") or os.environ.get("MULTI_HUB_ADMS_DIR")
        self.skill_dir = (
            pathlib.Path(configured).expanduser().resolve()
            if configured else pathlib.Path(__file__).resolve().parents[1] / "vendor" / "ad-multi-sys"
        )
        python = adms.get("python")
        self.python = str(python) if python else sys.executable
        self.multi_py = self.skill_dir / "tools" / "multi.py"
        self.max_wait = float(adms.get("max_wait_seconds") or 1800)

    # ------------------------------------------------------------- preflight

    def preflight(self) -> dict[str, Any]:
        ok = self.multi_py.is_file()
        release = self.skill_dir / "release-manifest.json"
        return {
            "skill_dir": str(self.skill_dir),
            "multi_py": str(self.multi_py),
            "multi_py_present": ok,
            "release_manifest_present": release.is_file(),
            "python": self.python,
        }

    def _env(self) -> dict[str, str]:
        from .adapters import AdapterError, DshHeadlessAdapter, dsh_home, dsh_root
        from .local_tools import tool_path

        env = {key: value for key, value in os.environ.items()}
        # The official DeepSeek route must not be pinned to Radeon Cloud by a
        # leftover experiment profile in the parent environment.
        env.pop("ADMS_EXPERIMENT_PROFILE", None)
        env["MULTI_HUB_ADVISORY_RUNTIME"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        env["PYTHONUTF8"] = "1"
        if self.config.get("_config_path"):
            env["MULTI_HUB_REVIEW_HOME"] = str(pathlib.Path(__file__).resolve().parents[1])
            env["MULTI_HUB_REVIEW_CONFIG"] = self.config["_config_path"]
        env["PATH"] = tool_path(self.config, env.get("PATH"))
        dsh_cfg = self.config.get("dsh") or {}
        env["DSH_ROOT"] = str(dsh_root(dsh_cfg))
        env["DSH_HOME"] = str(dsh_home(dsh_cfg))
        try:
            node, binary = DshHeadlessAdapter({}, dsh_cfg, self.skill_dir).resolve_binaries()
        except AdapterError:
            pass
        else:
            env["DSH_NODE"] = node
            env["DSH_BIN"] = binary
        agy_cfg = self.config.get("antigravity") or {}
        if agy_cfg.get("bin"):
            env["ADMS_AGY_BIN"] = str(agy_cfg["bin"])
        codex_cfg = self.config.get("codex") or {}
        if codex_cfg.get("bin"):
            env["ADMS_CODEX_BIN"] = str(codex_cfg["bin"])
        if codex_cfg.get("standalone"):
            env["ADMS_CODEX_STANDALONE"] = "1"
        return env

    def _run(
        self, args: Sequence[str], *, cwd: str | pathlib.Path, timeout: float = 300,
        experiment_profile: str | None = None,
    ) -> tuple[int, str, str]:
        env = self._env()
        if experiment_profile == "radeon-cloud":
            env["ADMS_EXPERIMENT_PROFILE"] = experiment_profile
        proc = run_quiet(
            [self.python, "-B", str(self.multi_py), *args],
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        return proc.returncode, proc.stdout or "", proc.stderr or ""

    # --------------------------------------------------------------- project

    @staticmethod
    def project_ready(project_dir: pathlib.Path) -> bool:
        return (project_dir / "main" / "multi-state.json").is_file()

    def ensure_project(self, project_dir: pathlib.Path, owner: str) -> dict[str, Any]:
        """`multi.py init` once per hub workspace; idempotent."""
        project_dir.mkdir(parents=True, exist_ok=True)
        state_file = project_dir / "main" / "multi-state.json"
        if state_file.is_file():
            return {"created": False, "project": str(project_dir)}
        if not self.multi_py.is_file():
            raise BridgeError(f"multi.py not found: {self.multi_py}")
        code, out, err = self._run(["init", str(project_dir), "--owner", owner], cwd=project_dir)
        if code != 0:
            raise BridgeError(
                f"multi.py init failed for {project_dir} (exit {code}): "
                f"{(err or out).strip()[:400]}"
            )
        return {"created": True, "project": str(project_dir), "stdout": out.strip()[:1000]}

    # -------------------------------------------------------------- evidence

    def stage_inputs(
        self, project_dir: pathlib.Path, request_key: str, files: Sequence[dict[str, Any]]
    ) -> tuple[list[str], list[dict[str, Any]]]:
        """Copy referenced read-only evidence into the dispatch workspace."""
        if not files:
            return [], []
        target = project_dir / "inputs" / request_key
        target.mkdir(parents=True, exist_ok=True)
        staged: list[str] = []
        records: list[dict[str, Any]] = []
        for item in files:
            source = pathlib.Path(str(item.get("path") or ""))
            if not source.is_file():
                raise BridgeError(f"evidence {item.get('evidence_id')} is missing")
            name = f"{item.get('evidence_id', 'ev')}-{source.name}"
            destination = target / name
            shutil.copyfile(source, destination)
            digest = file_sha256(str(destination))
            if item.get("sha256") and digest != item["sha256"]:
                destination.unlink()
                raise BridgeError(f"evidence {item.get('evidence_id')} no longer matches its registered hash")
            staged.append(name)
            records.append(
                {
                    "evidence_id": item.get("evidence_id"),
                    "name": name,
                    "sha256": digest,
                    "source": str(source),
                }
            )
        return staged, records

    # ------------------------------------------------------------- submitting

    def submit(
        self,
        *,
        run_id: str,
        hub_id: str,
        project_dir: pathlib.Path,
        request_key: str,
        purpose: str,
        job: dict[str, Any] | list[dict[str, Any]],
        request: dict[str, Any],
    ) -> LaunchResult:
        """Persist, then launch. Never relaunch an existing request key."""
        jobs_document = job if isinstance(job, list) else [job]
        jobs_hash = canonical_sha256(jobs_document)
        attempt_id = uuid.uuid4().hex[:12]
        with self.store.tx() as conn:
            existing = self.store.dispatch(request_key)
            if existing is not None:
                if existing["jobs_sha256"] != jobs_hash:
                    raise BridgeError(f"dispatch {request_key} already owns a different job payload")
                return LaunchResult(request_key, existing.get("dispatch_id"), existing.get("pid"), 0, "", "", None)
            jobs_dir = project_dir / "jobs"
            jobs_dir.mkdir(parents=True, exist_ok=True)
            jobs_path = jobs_dir / f"{jobs_hash}.json"
            jobs_path.write_text(dumps(jobs_document) + "\n", encoding="utf-8")
            attempt_request = {**request, "attempt_id": attempt_id}
            self.store.create_dispatch(
                conn, request_key=request_key, run_id=run_id, hub_id=hub_id, purpose=purpose,
                state=D_LAUNCHING, project_dir=str(project_dir), jobs_path=str(jobs_path),
                jobs_sha256=jobs_hash, request=attempt_request,
            )
            self.store.emit(
                conn,
                run_id,
                "dispatch_requested",
                hub_id=hub_id,
                data={
                    "request_key": request_key,
                    "project": str(project_dir),
                    "jobs": str(jobs_path),
                    "jobs_sha256": jobs_hash,
                    "purpose": purpose,
                    "attempt_id": attempt_id,
                },
            )

        try:
            options = {"experiment_profile": request["adms_profile"]} if request.get("adms_profile") else {}
            code, out, err = self._run(
                ["start", str(project_dir), str(jobs_path)], cwd=project_dir, **options,
            )
        except subprocess.TimeoutExpired:
            with self.store.tx() as conn:
                current = self.store.dispatch(request_key)
                if (
                    current is None
                    or current["state"] not in {D_LAUNCHING, D_UNCERTAIN}
                    or current["jobs_sha256"] != jobs_hash
                    or (current.get("request") or {}).get("attempt_id") != attempt_id
                    or self._run_cancelled(run_id)
                ):
                    return LaunchResult(
                        request_key,
                        current.get("dispatch_id") if current else None,
                        current.get("pid") if current else None,
                        -1,
                        "",
                        "",
                        "start timed out",
                    )
                self.store.update_dispatch(
                    conn, request_key, state=D_UNCERTAIN, error="start timed out"
                )
            return LaunchResult(request_key, None, None, -1, "", "", "start timed out")

        receipt = loads(out.strip(), {})
        receipt_path = receipt.get("dispatch") if isinstance(receipt, dict) else None
        dispatch_id = None
        if isinstance(receipt_path, str) and receipt_path:
            folder = pathlib.Path(receipt_path).resolve()
            parent = (project_dir / "main" / "dispatches").resolve()
            if folder.parent == parent and self._jobs_match(folder, jobs_hash):
                dispatch_id = folder.name
        else:
            dispatch_id = self._adopt_by_hash(
                project_dir, jobs_hash, exclude_ids=request.get("previous_dispatch_ids") or ()
            )
        pid = self._read_dispatch_json(project_dir, dispatch_id).get("pid") if dispatch_id else None

        with self.store.tx() as conn:
            current = self.store.dispatch(request_key)
            if (
                current is None
                or current["state"] not in {D_LAUNCHING, D_UNCERTAIN}
                or current["jobs_sha256"] != jobs_hash
                or (current.get("request") or {}).get("attempt_id") != attempt_id
                or self._run_cancelled(run_id)
            ):
                return LaunchResult(
                    request_key,
                    current.get("dispatch_id") if current else None,
                    current.get("pid") if current else None,
                    code,
                    out,
                    err,
                )
            cur_prev = set((current.get("request") or {}).get("previous_dispatch_ids") or [])
            if dispatch_id and (
                dispatch_id in cur_prev
                or self._already_bound(conn, str(project_dir), dispatch_id, request_key)
            ):
                dispatch_id, pid = None, None
            if dispatch_id:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_LAUNCHED,
                    dispatch_id=dispatch_id,
                    pid=pid,
                    error=None if code == 0 else f"start exit {code}",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_started",
                    hub_id=hub_id,
                    data={
                        "request_key": request_key,
                        "dispatch_id": dispatch_id,
                        "pid": pid,
                        "exit_code": code,
                        "stdout": out.strip()[:800],
                    },
                )
            elif code == 0 or receipt_path:
                # `start` returned 0 but no dispatch directory appeared: we must
                # not guess. Leave it for reconciliation / operator confirmation.
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_UNCERTAIN,
                    error="native launch receipt is missing, ambiguous, or does not match the job hash",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_uncertain",
                    hub_id=hub_id,
                    data={"request_key": request_key, "stdout": out.strip()[:800]},
                )
            else:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_FAILED,
                    error=f"start exit {code}: {(err or out).strip()[:400]}",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_failed",
                    hub_id=hub_id,
                    data={
                        "request_key": request_key,
                        "exit_code": code,
                        "stderr": (err or out).strip()[:800],
                    },
                )
        return LaunchResult(request_key, dispatch_id, pid, code, out, err)

    def _run_cancelled(self, run_id: str | None) -> bool:
        if not run_id:
            return False
        fresh = self.store.run_or_none(run_id)
        return fresh is not None and (bool(fresh["cancel_requested"]) or fresh["phase"] == "cancelled")

    @staticmethod
    def _poll_attempt_matches(
        current: dict[str, Any] | None,
        *,
        dispatch_id: str | None,
        expected_jobs_sha: str,
        expected_attempt: Any,
    ) -> bool:
        if current is None or not dispatch_id:
            return False
        if current["state"] not in {D_LAUNCHED, D_UNCERTAIN}:
            return False
        if current.get("dispatch_id") != dispatch_id:
            return False
        if current["jobs_sha256"] != expected_jobs_sha:
            return False
        cur_req = current.get("request") or {}
        if cur_req.get("attempt_id") != expected_attempt:
            return False
        if dispatch_id in (cur_req.get("previous_dispatch_ids") or []):
            return False
        return True

    def _read_dispatch_json(self, project_dir: pathlib.Path, dispatch_id: str) -> dict[str, Any]:
        path = project_dir / "main" / "dispatches" / dispatch_id / "dispatch.json"
        if not path.is_file():
            return {}
        try:
            raw = path.read_text(encoding="utf-8-sig")
            data = loads(raw, {})
            return data if isinstance(data, dict) else {}
        except OSError:
            return {}

    @staticmethod
    def _already_bound(conn, project_dir: str, dispatch_id: str, request_key: str) -> bool:
        return conn.execute("SELECT 1 FROM dispatches WHERE project_dir=? AND dispatch_id=? AND request_key<>? LIMIT 1",
                            (project_dir, dispatch_id, request_key)).fetchone() is not None

    def _adopt_by_hash(
        self,
        project_dir: pathlib.Path,
        jobs_hash: str,
        exclude_ids: Sequence[str] = (),
    ) -> str | None:
        """Recover a dispatch created before the bridge recorded its id."""
        dispatches_dir = project_dir / "main" / "dispatches"
        if not dispatches_dir.is_dir():
            return None
        excluded = set(exclude_ids or ())
        matches = [
            entry.name
            for entry in dispatches_dir.iterdir()
            if entry.is_dir() and entry.name not in excluded and self._jobs_match(entry, jobs_hash)
        ]
        return matches[0] if len(matches) == 1 else None

    @staticmethod
    def _jobs_match(folder: pathlib.Path, jobs_hash: str) -> bool:
        try:
            data = loads((folder / "jobs.json").read_text(encoding="utf-8-sig"), None)
        except OSError:
            return False
        return data is not None and canonical_sha256(data) == jobs_hash

    # ---------------------------------------------------------------- polling

    def resubmit_fresh(
        self,
        *,
        run_id: str,
        hub_id: str,
        project_dir: pathlib.Path,
        request_key: str,
        purpose: str,
        job: dict[str, Any] | list[dict[str, Any]],
        request: dict[str, Any],
    ) -> LaunchResult:
        """Start a brand-new native ADMS dispatch for an existing settled request key.

        Unlike ``resume_interrupted(..., task_id)`` (which delegates to ADMS
        ``--retry-task`` and reuses unrelated approved tasks), this launches a
        completely fresh ``multi.py start`` dispatch in newly allocated workspaces
        so ``mode='rerun_scope'`` executes every task in the scope from scratch
        without touching ``ad-multi-sys``.
        """
        jobs_document = job if isinstance(job, list) else [job]
        jobs_hash = canonical_sha256(jobs_document)
        attempt_id = uuid.uuid4().hex[:12]
        jobs_dir = project_dir / "jobs"
        jobs_dir.mkdir(parents=True, exist_ok=True)
        jobs_path = jobs_dir / f"{jobs_hash}.json"
        jobs_path.write_text(dumps(jobs_document) + "\n", encoding="utf-8")

        with self.store.tx() as conn:
            existing = self.store.dispatch(request_key)
            if existing is None:
                raise BridgeError(f"unknown dispatch request: {request_key}")
            if existing["state"] not in {D_COLLECTED, D_INTERRUPTED, D_FAILED, D_CONFIRMED_MISSING}:
                raise BridgeError(f"dispatch {request_key} is {existing['state']}, cannot resubmit")
            prev_ids = list((existing.get("request") or {}).get("previous_dispatch_ids") or [])
            if existing.get("dispatch_id") and existing["dispatch_id"] not in prev_ids:
                prev_ids.append(existing["dispatch_id"])
            updated_request = {**request, "previous_dispatch_ids": prev_ids, "attempt_id": attempt_id}
            self.store.update_dispatch(
                conn,
                request_key,
                state=D_LAUNCHING,
                dispatch_id=None,
                pid=None,
                project_dir=str(project_dir),
                jobs_path=str(jobs_path),
                jobs_sha256=jobs_hash,
                request_json=updated_request,
                result_json=None,
                progress_json={},
                error=None,
                evidence_id=None,
            )
            self.store.emit(
                conn,
                run_id,
                "dispatch_requested",
                hub_id=hub_id,
                data={
                    "request_key": request_key,
                    "project": str(project_dir),
                    "jobs": str(jobs_path),
                    "jobs_sha256": jobs_hash,
                    "purpose": purpose,
                    "resubmit": True,
                    "previous_dispatch_ids": prev_ids,
                    "attempt_id": attempt_id,
                },
            )

        try:
            options = {"experiment_profile": request["adms_profile"]} if request.get("adms_profile") else {}
            code, out, err = self._run(
                ["start", str(project_dir), str(jobs_path)], cwd=project_dir, **options,
            )
        except subprocess.TimeoutExpired:
            with self.store.tx() as conn:
                current = self.store.dispatch(request_key)
                if (
                    current is None
                    or current["state"] not in {D_LAUNCHING, D_UNCERTAIN}
                    or current["jobs_sha256"] != jobs_hash
                    or (current.get("request") or {}).get("attempt_id") != attempt_id
                    or self._run_cancelled(run_id)
                ):
                    return LaunchResult(
                        request_key,
                        current.get("dispatch_id") if current else None,
                        current.get("pid") if current else None,
                        -1,
                        "",
                        "",
                        "start timed out",
                    )
                self.store.update_dispatch(
                    conn, request_key, state=D_UNCERTAIN, error="start timed out"
                )
            return LaunchResult(request_key, None, None, -1, "", "", "start timed out")

        receipt = loads(out.strip(), {})
        receipt_path = receipt.get("dispatch") if isinstance(receipt, dict) else None
        dispatch_id = None
        if isinstance(receipt_path, str) and receipt_path:
            folder = pathlib.Path(receipt_path).resolve()
            parent = (project_dir / "main" / "dispatches").resolve()
            if folder.parent == parent and self._jobs_match(folder, jobs_hash):
                dispatch_id = folder.name
        else:
            dispatch_id = self._adopt_by_hash(project_dir, jobs_hash, exclude_ids=prev_ids)
        pid = self._read_dispatch_json(project_dir, dispatch_id).get("pid") if dispatch_id else None

        with self.store.tx() as conn:
            current = self.store.dispatch(request_key)
            if (
                current is None
                or current["state"] not in {D_LAUNCHING, D_UNCERTAIN}
                or current["jobs_sha256"] != jobs_hash
                or (current.get("request") or {}).get("attempt_id") != attempt_id
                or self._run_cancelled(run_id)
            ):
                return LaunchResult(
                    request_key,
                    current.get("dispatch_id") if current else None,
                    current.get("pid") if current else None,
                    code,
                    out,
                    err,
                )
            cur_prev = set((current.get("request") or {}).get("previous_dispatch_ids") or [])
            if dispatch_id and (
                dispatch_id in cur_prev
                or self._already_bound(conn, str(project_dir), dispatch_id, request_key)
            ):
                dispatch_id, pid = None, None
            if dispatch_id:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_LAUNCHED,
                    dispatch_id=dispatch_id,
                    pid=pid,
                    error=None if code == 0 else f"start exit {code}",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_started",
                    hub_id=hub_id,
                    data={
                        "request_key": request_key,
                        "dispatch_id": dispatch_id,
                        "pid": pid,
                        "exit_code": code,
                        "resubmit": True,
                        "stdout": out.strip()[:800],
                    },
                )
            elif code == 0 or receipt_path:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_UNCERTAIN,
                    error="native launch receipt is missing, ambiguous, or does not match the job hash",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_uncertain",
                    hub_id=hub_id,
                    data={"request_key": request_key, "stdout": out.strip()[:800]},
                )
            else:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_FAILED,
                    error=f"start exit {code}: {(err or out).strip()[:400]}",
                )
                self.store.emit(
                    conn,
                    run_id,
                    "dispatch_failed",
                    hub_id=hub_id,
                    data={
                        "request_key": request_key,
                        "exit_code": code,
                        "stderr": (err or out).strip()[:800],
                    },
                )
        return LaunchResult(request_key, dispatch_id, pid, code, out, err)

    def resume_interrupted(
        self, record: dict[str, Any], task_id: str | None = None, *, retry_failed: bool = False,
    ) -> None:
        project = pathlib.Path(record["project_dir"])
        dispatch_id = record.get("dispatch_id")
        if not dispatch_id:
            raise BridgeError("cannot resume an interruption without a native dispatch ID")
        request_key = record["request_key"]
        expected_attempt = (record.get("request") or {}).get("attempt_id")
        expected_jobs_sha = record.get("jobs_sha256")
        expected_state = record.get("state")
        new_attempt_id = uuid.uuid4().hex[:12]
        control = ["--retry-task", task_id] if task_id else ["--resume-dispatch", dispatch_id]
        profile = (record.get("request") or {}).get("adms_profile")
        options = {"experiment_profile": profile} if profile else {}
        archived: list[tuple[pathlib.Path, pathlib.Path]] = []
        previous_generation = None
        try:
            if retry_failed:
                meta = self._read_dispatch_json(project, dispatch_id)
                if meta.get("status") in {"starting", "running"}:
                    raise BridgeError("ADMS 派发尚未退出，暂时无法批量重试")
                previous_generation = meta.get("generation")
                folder = project / "main" / "dispatches" / dispatch_id
                task_map = loads((folder / "task-map.json").read_text(encoding="utf-8-sig"), {})
                failed_ids = {
                    task["task_id"] for task in (record.get("result") or {}).get("tasks", [])
                    if task.get("task_id") and task.get("status") != "approved"
                }
                indices = {row["task_id"]: row["index"] for row in task_map.get("tasks", [])
                           if row.get("task_id") in failed_ids and type(row.get("index")) is int and row["index"] >= 0}
                if not failed_ids or indices.keys() != failed_ids:
                    raise BridgeError("失败任务与原 ADMS 派发清单不一致")
                archive = folder / "previous-review-checkpoints" / new_attempt_id
                # Native single-task retry clears its stale review checkpoint. Batch resume
                # needs the same reset for failed tasks while keeping approved task results.
                for index in indices.values():
                    checkpoint = folder / "task-results" / f"{index}.awaiting-review.json"
                    if checkpoint.is_file():
                        archive.mkdir(parents=True, exist_ok=True)
                        backup = archive / checkpoint.name
                        checkpoint.replace(backup)
                        archived.append((checkpoint, backup))
            code, out, err = self._run(["start", str(project), *control], cwd=project, **options)
            if code != 0:
                raise BridgeError((err or out).strip() or f"resume exited {code}")
        except (BridgeError, OSError, subprocess.TimeoutExpired):
            if archived and self._read_dispatch_json(project, dispatch_id).get("generation") == previous_generation:
                for checkpoint, backup in archived:
                    if not checkpoint.exists():
                        backup.replace(checkpoint)
            raise
        meta = self._read_dispatch_json(project, dispatch_id)
        with self.store.tx() as conn:
            current = self.store.dispatch(request_key)
            cur_req = (current.get("request") or {}) if current else {}
            if (
                current is None
                or current["state"] not in {D_INTERRUPTED, D_COLLECTED}
                or (expected_state is not None and current["state"] != expected_state)
                or current.get("dispatch_id") != dispatch_id
                or (expected_jobs_sha is not None and current["jobs_sha256"] != expected_jobs_sha)
                or cur_req.get("attempt_id") != expected_attempt
                or dispatch_id in (cur_req.get("previous_dispatch_ids") or [])
                or self._run_cancelled(current.get("run_id"))
            ):
                return
            self.store.update_dispatch(
                conn,
                request_key,
                state=D_LAUNCHED,
                pid=meta.get("pid"),
                request_json={**cur_req, "attempt_id": new_attempt_id},
                error=None,
                evidence_id=None,
                result_json=None,
                progress_json={},
            )

    def poll(self, request_key: str) -> dict[str, Any]:
        record = self.store.dispatch(request_key)
        if record is None:
            raise BridgeError(f"unknown dispatch request: {request_key}")
        state = record["state"]
        if state in TERMINAL_DISPATCH_STATES:
            return record
        expected_attempt = (record.get("request") or {}).get("attempt_id")
        expected_jobs_sha = record["jobs_sha256"]
        prev_ids = set((record.get("request") or {}).get("previous_dispatch_ids") or [])
        project_dir = pathlib.Path(record["project_dir"])
        dispatch_id = record["dispatch_id"]
        if not dispatch_id:
            adopted = self._adopt_by_hash(project_dir, expected_jobs_sha, exclude_ids=prev_ids)
            if adopted:
                dispatch_id = adopted
                with self.store.tx() as conn:
                    current = self.store.dispatch(request_key)
                    cur_req = (current.get("request") or {}) if current else {}
                    cur_prev = set(cur_req.get("previous_dispatch_ids") or [])
                    if (
                        current is None
                        or current["state"] not in {D_LAUNCHING, D_LAUNCHED, D_UNCERTAIN}
                        or current.get("dispatch_id")
                        or current["jobs_sha256"] != expected_jobs_sha
                        or cur_req.get("attempt_id") != expected_attempt
                        or dispatch_id in cur_prev
                    ):
                        return current or record
                    if self._already_bound(conn, record["project_dir"], dispatch_id, request_key):
                        return record
                    self.store.update_dispatch(
                        conn, request_key, state=D_LAUNCHED, dispatch_id=dispatch_id
                    )
                record["dispatch_id"] = dispatch_id
                record["state"] = D_LAUNCHED
            else:
                return record
        dispatch_dir = project_dir / "main" / "dispatches" / dispatch_id
        summary_path = dispatch_dir / "summary.json"
        summary: dict[str, Any] | None = None
        if summary_path.is_file():
            try:
                summary = loads(summary_path.read_text(encoding="utf-8-sig"), None)
            except OSError:
                summary = None
        # Read dispatch.json AFTER summary.json so terminal `finished` timestamp is never stale.
        dispatch_json = self._read_dispatch_json(project_dir, dispatch_id)
        observed = _summary_state(summary)
        alive = _pid_alive(dispatch_json.get("pid"))
        if observed == "terminal" and summary is not None:
            try:
                summary_mtime = summary_path.stat().st_mtime_ns
            except OSError:
                summary_mtime = 0
            finished = (
                dispatch_json.get("finished")
                or summary.get("finished")
                or summary.get("created")
                or f"gen-{dispatch_json.get('generation') or 0}-{summary_mtime}"
            )
            result = {
                "dispatch_id": dispatch_id,
                "dispatch_state": dispatch_json.get("status"),
                "counts": summary.get("counts") or {},
                "tasks": summary.get("tasks") or [],
                "delivery": summary.get("delivery") or [],
                "gate": summary.get("gate") or {},
                "summary_path": str(summary_path),
                "finished": finished,
            }
            with self.store.tx() as conn:
                current = self.store.dispatch(request_key)
                if not self._poll_attempt_matches(
                    current,
                    dispatch_id=dispatch_id,
                    expected_jobs_sha=expected_jobs_sha,
                    expected_attempt=expected_attempt,
                ):
                    return current or record
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_COLLECTED,
                    result_json=result,
                    error=None,
                )
                self.store.emit(
                    conn,
                    record["run_id"],
                    "dispatch_collected",
                    hub_id=record["hub_id"],
                    data={
                        "request_key": request_key,
                        "dispatch_id": dispatch_id,
                        "counts": result["counts"],
                        "summary_path": str(summary_path),
                    },
                )
            refreshed = self.store.dispatch(request_key)
            return refreshed or record
        if not alive and summary is None:
            # The supervisor that writes summary.json is gone and there is no
            # record to collect. Require the dispatch to also look stale: a
            # single `tasklist` call can miss a live PID under load, and a
            # dispatch that just started has no summary yet.
            supervisor = dispatch_json.get("pid")
            try:
                age = time.time() - dispatch_dir.stat().st_mtime
            except OSError:
                age = 0.0
            if age < 120:
                return record
            reason = (
                f"dispatch {dispatch_id} supervisor (pid {supervisor}) exited without summary.json"
                if supervisor
                else f"dispatch {dispatch_id} has no live supervisor and no summary.json"
            )
            with self.store.tx() as conn:
                current = self.store.dispatch(request_key)
                if not self._poll_attempt_matches(
                    current,
                    dispatch_id=dispatch_id,
                    expected_jobs_sha=expected_jobs_sha,
                    expected_attempt=expected_attempt,
                ):
                    return current or record
                recovery = current["request"].get("auto_recover")
                self.store.update_dispatch(
                    conn, request_key, state=D_INTERRUPTED if recovery else D_FAILED, error=reason,
                    request_json={**current["request"], "native_supervisor_lost": bool(recovery)},
                )
                self.store.emit(
                    conn,
                    record["run_id"],
                    "dispatch_failed",
                    hub_id=record["hub_id"],
                    data={
                        "request_key": request_key,
                        "dispatch_id": dispatch_id,
                        "reason": reason,
                    },
                )
            return self.store.dispatch(request_key) or record
        return record

    def reconcile(self, run_id: str) -> list[dict[str, Any]]:
        """Restart scan: re-read native dispatch records for this run."""
        notes: list[dict[str, Any]] = []
        for record in self.store.dispatches(run_id):
            if record["state"] in TERMINAL_DISPATCH_STATES:
                continue
            if (record.get("request") or {}).get("direct_adapter"):
                continue
            before = record["state"]
            refreshed = self.poll(record["request_key"])
            if refreshed["state"] == D_LAUNCHING and not refreshed.get("dispatch_id"):
                reason = "native launch could not be uniquely confirmed after restart"
                expected_attempt = (refreshed.get("request") or {}).get("attempt_id")
                expected_jobs_sha = refreshed["jobs_sha256"]
                with self.store.tx() as conn:
                    current = self.store.dispatch(record["request_key"])
                    if (
                        current is not None
                        and current["state"] == D_LAUNCHING
                        and not current.get("dispatch_id")
                        and current["jobs_sha256"] == expected_jobs_sha
                        and (current.get("request") or {}).get("attempt_id") == expected_attempt
                    ):
                        self.store.update_dispatch(conn, record["request_key"], state=D_UNCERTAIN, error=reason)
                        self.store.emit(conn, run_id, "dispatch_uncertain", hub_id=record["hub_id"],
                                        data={"request_key": record["request_key"], "reason": reason})
                refreshed = self.store.dispatch(record["request_key"])
            if refreshed["state"] != before:
                notes.append(
                    {
                        "request_key": record["request_key"],
                        "from": before,
                        "to": refreshed["state"],
                        "dispatch_id": refreshed.get("dispatch_id"),
                    }
                )
        return notes

    def confirm(
        self, request_key: str, *, launched: bool, operator: str
    ) -> dict[str, Any]:
        """Close the crash window: an operator says whether the dispatch started."""
        record = self.store.dispatch(request_key)
        if record is None:
            raise BridgeError(f"unknown dispatch request: {request_key}")
        if record["state"] != D_UNCERTAIN:
            raise BridgeError(
                f"dispatch {request_key} is {record['state']}, only 'uncertain' needs confirmation"
            )
        with self.store.tx() as conn:
            current = self.store.dispatch(request_key)
            if current is None or current["state"] != D_UNCERTAIN:
                state_str = current["state"] if current else "missing"
                raise BridgeError(
                    f"dispatch {request_key} is {state_str}, only 'uncertain' needs confirmation"
                )
            if launched:
                cur_prev = set((current.get("request") or {}).get("previous_dispatch_ids") or [])
                dispatch_id = self._adopt_by_hash(
                    pathlib.Path(current["project_dir"]),
                    current["jobs_sha256"],
                    exclude_ids=cur_prev,
                )
                if (
                    not dispatch_id
                    or dispatch_id in cur_prev
                    or self._already_bound(conn, current["project_dir"], dispatch_id, request_key)
                ):
                    raise BridgeError(f"dispatch {request_key} has no uniquely attributable native receipt")
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_LAUNCHED,
                    dispatch_id=dispatch_id,
                    error=None,
                    result_json=None,
                )
            else:
                self.store.update_dispatch(
                    conn,
                    request_key,
                    state=D_CONFIRMED_MISSING,
                    error=f"operator {operator} confirmed no dispatch was created",
                )
            self.store.emit(
                conn,
                current["run_id"],
                "dispatch_confirmed",
                hub_id=current["hub_id"],
                data={"request_key": request_key, "launched": launched, "operator": operator},
            )
        return self.store.dispatch(request_key) or record


def build_job(
    *,
    action: dict[str, Any],
    request_key: str,
    input_names: Sequence[str],
    evidence_lines: Sequence[str],
    route: dict[str, Any],
    mock_route: dict[str, Any] | None = None,
    workspace: str | None = None,
    tooling_lines: Sequence[str] = (),
    platform_review: bool = False,
) -> dict[str, Any]:
    """Translate a validated `task_request` action into one ADMS job.

    The old dispatcher allocates a fresh `subagent-N` workspace per task and
    lints declared outputs against it, so every output and every check cwd is
    rebased onto that workspace here. A hub says "out/report.md"; the job says
    "subagent-3/out/report.md" and runs its checks with `cwd=subagent-3`.
    """
    adapter = route.get("adapter") or "dsh"
    if adapter == "mock" and mock_route:
        provider, model = mock_route.get("provider"), mock_route.get("model")
    else:
        provider, model = route.get("provider"), route.get("model")

    def rebase(path: str) -> str:
        cleaned = re.sub(r"^(?:\./)+", "", str(path).replace("\\", "/"))
        if not workspace:
            return cleaned
        prefix = workspace.rstrip("/") + "/"
        if cleaned == workspace.rstrip("/") or cleaned.startswith(prefix) or re.match(r"^subagent-\d+(?:/|$)", cleaned):
            return cleaned
        return prefix + cleaned

    outputs = [rebase(item) for item in action["expected_outputs"]]
    checks: list[dict[str, Any]] = []
    for check in action.get("checks") or []:
        entry = dict(check)
        if workspace:
            cwd = re.sub(r"^(?:\./)+", "", str(entry.get("cwd") or "").replace("\\", "/")).rstrip("/")
            entry["cwd"] = rebase(cwd) if cwd and cwd != "." else workspace
        checks.append(entry)

    permissions = (action.get("permissions") or "readonly").lower()
    if permissions == "readonly" and outputs:
        # A named deliverable has to be written somewhere; `workspace` keeps that
        # write inside the task's own subagent-N directory.
        permissions = "workspace"

    task_lines = [
        action["question"].strip(),
        "",
        f"目的：{action['purpose'].strip()}",
    ]
    if evidence_lines:
        task_lines.append("")
        task_lines.append("相关证据（只读，按 id 引用；原文请读工作区 inputs/ 下的副本）：")
        task_lines.extend(f"- {line}" for line in evidence_lines)
    if input_names:
        task_lines.append("")
        task_lines.append("输入文件（位于本任务工作区）：" + "、".join(input_names))
    if tooling_lines:
        task_lines.append("")
        task_lines.append("## 工具与权限（本任务实际生效）")
        task_lines.extend(tooling_lines)
    task_lines.append("")
    task_lines.append(
        "只做这个任务范围内的事；不要修改本任务工作区以外的文件。"
        "完成后按 acceptance 逐条报告结果。"
    )
    job: dict[str, Any] = {
        "id": request_key,
        "provider": provider,
        "model": model,
        "task": "\n".join(task_lines),
        "outputs": outputs,
        "acceptance": list(action["acceptance"]),
        "timeout_seconds": int(action.get("timeout_seconds") or 600),
        "permissions": permissions,
        "risk": action.get("risk") or "low",
        "kind": "research",
        "adapter": adapter,
    }
    if route.get("reasoning"):
        job["reasoning_effort"] = route["reasoning"]
    if checks:
        job["checks"] = checks
    if input_names:
        job["inputs"] = list(input_names)
    if job["risk"] != "high":
        # Hub-requested verifications are small but the sub needs room to write
        # the artifact and run the check; the default sub cap is 24 calls.
        job["max_tool_calls"] = 30
    # Default is the old worker+checker path. A hub may ask for `checks_only`,
    # which the plan allows only for low-risk work whose acceptance a script
    # covers completely.
    if platform_review and outputs:
        # ADMS produces and checks the artifacts; the platform performs the
        # only model review with its independently constructed assignment.
        paths = [
            str(pathlib.PurePosixPath(item).relative_to(workspace)) if workspace else item
            for item in outputs
        ]
        script = ("from pathlib import Path; import sys; "
                  "sys.exit(0 if all(Path(item).is_file() for item in sys.argv[1:]) else 1)")
        job["checks"] = [*checks, {
            "argv": [sys.executable, "-c", script, *paths],
            **({"cwd": workspace} if workspace else {}),
        }]
        job["risk"] = "low"  # required by the legacy deterministic-only gate
        job["review_mode"] = "checks_only"
    elif (action.get("review_mode") or "checker") == "checks_only":
        if job["risk"] == "low" and job.get("checks") and job["outputs"]:
            job["review_mode"] = "checks_only"
    return job
