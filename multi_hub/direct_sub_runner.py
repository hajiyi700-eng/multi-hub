"""Direct sub-task runner for non-ADMS adapters (Codex, Claude, Antigravity).

Keeps ``ad-multi-sys`` completely untouched while letting any registered adapter
execute isolated sub-tasks (both hub ``task_request`` verifications and signed
branch scopes) and emit an ADMS-compatible receipt so ``review.py`` and
``joint_verifiers`` treat ADMS and direct-sub deliveries identically.
"""

from __future__ import annotations

import graphlib
import json
import pathlib
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from typing import Any, Callable, Sequence

from . import protocol
from .adapter_registry import build_registered_adapter
from .adapters import AdapterError, MockAdapter, TurnRequest, _kill_tree
from .adms_bridge import D_COLLECTED, D_FAILED, D_INTERRUPTED, D_LAUNCHED, D_LAUNCHING
from .config import route_is_mock
from .local_tools import (
    is_allowed_check_executable,
    is_python_executable,
    python_check_bypasses_sitecustomize,
    sanitized_check_env,
    tool_path,
    write_python_workspace_guard,
)
from .model_catalog import check_effective_model
from .proc import kill_pid_tree, popen_quiet, process_created_at
from .run_policy import adaptive
from .store import Store, dumps, now_iso

_PERM_RANK = {"read-only": 0, "workspace-write": 1, "danger-full-access": 2}
_SHORT_TO_PERM = {
    "readonly": "read-only",
    "read-only": "read-only",
    "workspace": "workspace-write",
    "workspace-write": "workspace-write",
    "full": "danger-full-access",
    "danger-full-access": "danger-full-access",
}


def _effective_permission_mode(base_mode: str, job_perm: Any) -> str:
    """Intersect dispatch-level permission_mode with any stricter job-level permissions."""
    base = _SHORT_TO_PERM.get(str(base_mode or "workspace-write"), "workspace-write")
    if not job_perm:
        return base
    req = _SHORT_TO_PERM.get(str(job_perm), base)
    return base if _PERM_RANK[base] <= _PERM_RANK[req] else req


def _direct_aborted(
    store: Store,
    run_id: str,
    request_key: str,
    dispatch_id: str | None = None,
) -> str | None:
    """Return ``'superseded'``, ``'interrupted'``, or ``'cancelled'`` if this direct dispatch must stop."""
    record = store.dispatch(request_key)
    if record is not None:
        if dispatch_id is not None and record.get("dispatch_id") and record["dispatch_id"] != dispatch_id:
            return "superseded"
        if record["state"] == D_INTERRUPTED:
            return "interrupted"
    fresh_run = store.run_or_none(run_id)
    if (
        fresh_run is None
        or fresh_run["cancel_requested"]
        or fresh_run["phase"] == protocol.PHASE_CANCELLED
    ):
        return "cancelled"
    return None


def _dispatch_superseded(
    cur: dict[str, Any] | None,
    dispatch_id: str,
    *,
    require_claimed: bool = False,
) -> bool:
    """Return True when another dispatch attempt now owns *request_key*."""
    if cur is None:
        return require_claimed
    cur_id = cur.get("dispatch_id")
    if cur_id and cur_id != dispatch_id:
        return True
    if require_claimed and (cur_id != dispatch_id or cur["state"] == D_LAUNCHING):
        return True
    return False


def _drain_pipe(stream: Any, out: list[str], *, max_chars: int = 16384) -> None:
    """Drain a subprocess text pipe in a daemon thread without blocking or unbounded RAM."""
    buf = ""
    try:
        while True:
            chunk = stream.read(4096)
            if not chunk:
                break
            buf = (buf + chunk)[-max_chars:]
    except Exception:
        pass
    finally:
        try:
            stream.close()
        except Exception:
            pass
        out.append(buf)


def _run_checks(
    checks: Sequence[dict[str, Any]],
    workspace: pathlib.Path,
    *,
    permission_mode: str = "workspace-write",
    env_path: str | None = None,
    protected_paths: dict[str, str] | None = None,
    is_interrupted: Callable[[], bool] | None = None,
    is_aborted: Callable[[], bool] | None = None,
    on_check_process: Callable[[int | None, float | None, list[str] | None], None] | None = None,
) -> tuple[bool, list[dict[str, Any]]]:
    executed: list[dict[str, Any]] = []
    all_ok = True
    ws_root = workspace.resolve()
    eff_mode = _SHORT_TO_PERM.get(str(permission_mode or "workspace-write"), "workspace-write")
    ws_tmp = (ws_root / ".multi_hub_tmp") if eff_mode == "workspace-write" else None

    guard_ctx = (
        tempfile.TemporaryDirectory(prefix="multi-hub-pyguard-", ignore_cleanup_errors=True)
        if eff_mode == "workspace-write"
        else None
    )
    guard_dir: pathlib.Path | None = None
    if guard_ctx is not None:
        guard_dir = pathlib.Path(guard_ctx.name)
        write_python_workspace_guard(guard_dir, ws_root)

    try:
        for check in checks:
            if is_aborted is not None and is_aborted():
                all_ok = False
                break
            argv = [str(item) for item in (check.get("argv") or [])]
            if not argv:
                continue
            cwd_raw = check.get("cwd")
            cwd = ws_root
            if cwd_raw:
                candidate = pathlib.Path(cwd_raw)
                if candidate.is_absolute():
                    cwd = candidate.resolve()
                else:
                    parts = candidate.parts
                    if parts and parts[0] == workspace.name:
                        rest = parts[1:]
                        cwd = (ws_root.joinpath(*rest) if rest else ws_root).resolve()
                    else:
                        cwd = (ws_root / candidate).resolve()

            is_py = is_python_executable(argv[0], env_path=env_path)
            if eff_mode == "read-only":
                isolation_level = "read_only_deny"
            elif eff_mode == "workspace-write":
                isolation_level = (
                    "python_audit_hook+cwd_allowlist+env_sanitized"
                    if is_py
                    else "cwd_allowlist+env_sanitized+source_integrity_only"
                )
            else:
                isolation_level = "full_unrestricted"

            policy_denied = False
            deny_reason = ""
            if eff_mode == "read-only":
                policy_denied = True
                deny_reason = "permission denied: check command execution is forbidden in read-only mode"
            elif eff_mode == "workspace-write":
                if not cwd.is_relative_to(ws_root):
                    policy_denied = True
                    deny_reason = f"permission denied: check cwd {cwd} escapes workspace {ws_root}"
                elif not is_allowed_check_executable(argv[0], env_path=env_path):
                    policy_denied = True
                    deny_reason = f"permission denied: command {argv[0]!r} is outside workspace check allowlist"
                elif is_py and python_check_bypasses_sitecustomize(argv):
                    policy_denied = True
                    deny_reason = "permission denied: python flags (-I/-S/-E) bypass workspace audit_hook"

            if policy_denied:
                executed.append({
                    "command": argv,
                    "argv": argv,
                    "cwd": str(cwd),
                    "exit_code": 126,
                    "stdout": "",
                    "stderr": deny_reason,
                    "permission_mode": eff_mode,
                    "isolation_level": isolation_level,
                    "policy_checked": True,
                    "policy_denied": True,
                })
                all_ok = False
                continue

            check_env = sanitized_check_env(
                permission_mode=eff_mode,
                env_path=env_path,
                workspace_tmp=ws_tmp,
                prepend_pythonpath=(guard_dir if (eff_mode == "workspace-write" and is_py) else None),
            )
            timeout = check.get("timeout_seconds")
            timeout_val = float(timeout) if timeout else None
            interrupted = False
            timed_out = False
            stdout = ""
            stderr = ""
            code = 0
            proc: subprocess.Popen[str] | None = None
            try:
                exec_argv = list(argv)
                if not pathlib.Path(exec_argv[0]).is_absolute():
                    resolved_exe = shutil.which(exec_argv[0], path=check_env.get("PATH"))
                    if resolved_exe:
                        exec_argv[0] = resolved_exe
                proc = popen_quiet(
                    exec_argv,
                    cwd=str(cwd),
                    env=check_env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
                created_at = process_created_at(proc.pid)
                if on_check_process is not None:
                    on_check_process(proc.pid, created_at, argv)

                stdout_buf: list[str] = []
                stderr_buf: list[str] = []
                t_out = threading.Thread(
                    target=_drain_pipe, args=(proc.stdout, stdout_buf), daemon=True
                )
                t_err = threading.Thread(
                    target=_drain_pipe, args=(proc.stderr, stderr_buf), daemon=True
                )
                t_out.start()
                t_err.start()

                deadline = (time.monotonic() + timeout_val) if timeout_val is not None else None
                while True:
                    if is_interrupted is not None and is_interrupted():
                        interrupted = True
                        _kill_tree(proc)
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
                        break
                    wait_step = 0.15
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            timed_out = True
                            _kill_tree(proc)
                            try:
                                proc.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                pass
                            break
                        wait_step = min(wait_step, remaining)
                    try:
                        proc.wait(timeout=wait_step)
                        break
                    except subprocess.TimeoutExpired:
                        continue

                t_out.join(timeout=2.0)
                t_err.join(timeout=2.0)
                if not interrupted and is_interrupted is not None and is_interrupted():
                    interrupted = True
                stdout = (stdout_buf[0] if stdout_buf else "")[-2000:]
                stderr = (stderr_buf[0] if stderr_buf else "")[-2000:]
                if interrupted:
                    code = 130
                    stderr = (
                        (stderr + "\n" if stderr else "") + "check interrupted by operator"
                    )[-2000:]
                elif timed_out:
                    code = 124
                    stderr = (
                        (stderr + "\n" if stderr else "") + f"check timed out after {timeout}s"
                    )[-2000:]
                else:
                    code = int(proc.returncode if proc.returncode is not None else 1)
            except OSError as exc:
                code = 127
                stdout = ""
                stderr = str(exc)
            finally:
                if on_check_process is not None:
                    on_check_process(None, None, None)

            if interrupted:
                executed.append({
                    "command": argv,
                    "argv": argv,
                    "cwd": str(cwd),
                    "exit_code": code,
                    "stdout": stdout,
                    "stderr": stderr,
                    "permission_mode": eff_mode,
                    "isolation_level": isolation_level,
                    "policy_checked": True,
                    "policy_denied": False,
                    "interrupted": True,
                })
                all_ok = False
                break

            # Verify no protected signed project source files outside workspace were altered.
            tampered_sources: list[str] = []
            if eff_mode == "workspace-write" and protected_paths:
                for src_path_str, expected_sha in protected_paths.items():
                    src_p = pathlib.Path(src_path_str)
                    if not src_p.is_file() or protocol.file_sha256(str(src_p)) != expected_sha:
                        tampered_sources.append(src_path_str)
            if tampered_sources:
                policy_denied = True
                code = 126
                stderr = (
                    (stderr + "\n" if stderr else "")
                    + "integrity violation: check modified signed source file outside workspace: "
                    + ", ".join(tampered_sources)
                )[-2000:]

            executed.append({
                "command": argv,
                "argv": argv,
                "cwd": str(cwd),
                "exit_code": code,
                "stdout": stdout,
                "stderr": stderr,
                "permission_mode": eff_mode,
                "isolation_level": isolation_level,
                "policy_checked": True,
                "policy_denied": policy_denied,
            })
            if code != 0:
                all_ok = False
    finally:
        if guard_ctx is not None:
            guard_ctx.cleanup()
    return all_ok, executed


def _copy_verified(source: pathlib.Path, destination: pathlib.Path, sha: str) -> None:
    if protocol.file_sha256(str(source)) != sha:
        raise AdapterError(f"输入哈希已变更 {source}", kind="input_changed")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    if protocol.file_sha256(str(destination)) != sha:
        raise AdapterError(f"输入复制后哈希不匹配 {destination}", kind="input_changed")


def _artifact_hashes_intact(task_result: dict[str, Any]) -> bool:
    """Return True when every approved artifact from a prior task still matches its SHA-256."""
    approved = task_result.get("approved_artifacts")
    if not isinstance(approved, list):
        return False
    for item in approved:
        if not isinstance(item, dict) or not item.get("path") or not item.get("sha256"):
            return False
        path = pathlib.Path(str(item["path"]))
        if not path.is_file():
            return False
        try:
            if protocol.file_sha256(str(path)) != item["sha256"]:
                return False
        except OSError:
            return False
    return True


def _hash_tree(root: pathlib.Path) -> list[list[str]]:
    """Return sorted ``[[rel_posix, sha256], ...]`` for all files under *root*."""
    if not root.is_dir():
        return []
    entries: list[list[str]] = []
    for path in sorted(root.rglob("*")):
        if path.is_file():
            try:
                rel = path.relative_to(root).as_posix()
                entries.append([rel, protocol.file_sha256(str(path))])
            except OSError:
                entries.append([path.name, "UNREADABLE"])
    return entries


def _compute_task_input_fingerprint(
    *,
    job: dict[str, Any],
    project_dir: pathlib.Path,
    workspace: pathlib.Path,
    workspace_name: str,
    route: dict[str, Any],
    permission_mode: str,
    upstream_hashes: dict[str, str],
) -> str:
    """Bind a direct sub-task's cache validity to its full definition and inputs."""
    declared_inputs: list[list[str]] = []
    prefix = workspace_name.rstrip("/") + "/"
    for raw_in in sorted(str(item) for item in (job.get("inputs") or [])):
        rel_norm = raw_in.replace("\\", "/")
        candidate = (
            (project_dir / rel_norm)
            if rel_norm.startswith(prefix)
            else (workspace / rel_norm)
        )
        if not candidate.is_file():
            alt = project_dir / rel_norm
            if alt.is_file():
                candidate = alt
        if candidate.is_file():
            try:
                digest = protocol.file_sha256(str(candidate))
            except OSError:
                digest = "UNREADABLE"
        else:
            digest = "MISSING"
        declared_inputs.append([rel_norm, digest])

    # Also verify copied upstream files inside workspace if present.
    workspace_upstream_copies: list[list[str]] = []
    for dep_out in sorted(
        (job.get("depends_on_outputs") or []),
        key=lambda item: str(item.get("target") or ""),
    ):
        target = str(dep_out.get("target") or "")
        dst = workspace / target
        if dst.is_file():
            try:
                digest = protocol.file_sha256(str(dst))
            except OSError:
                digest = "UNREADABLE"
        else:
            digest = "MISSING"
        workspace_upstream_copies.append([target, digest])

    normalized_job = {
        "id": job.get("id"),
        "workspace": workspace_name,
        "task": job.get("task"),
        "outputs": list(job.get("outputs") or []),
        "checks": list(job.get("checks") or []),
        "inputs": list(job.get("inputs") or []),
        "depends_on": list(job.get("depends_on") or []),
        "depends_on_outputs": [
            {"source": str(d.get("source") or ""), "target": str(d.get("target") or "")}
            for d in (job.get("depends_on_outputs") or [])
        ],
        "permissions": job.get("permissions"),
        "stage": job.get("stage"),
        **({"session_id": job["session_id"]} if job.get("session_id") else {}),
        "acceptance": list(job.get("acceptance") or []),
    }
    effective_route = {
        "adapter": route.get("adapter"),
        "provider": route.get("provider"),
        "model": route.get("model"),
        "reasoning": route.get("reasoning"),
        "permission_mode": permission_mode,
    }
    return protocol.canonical_sha256(
        {
            "project_dir": str(project_dir.resolve()),
            "job": normalized_job,
            "route": effective_route,
            "declared_inputs": declared_inputs,
            "inputs_tree": _hash_tree(workspace / "inputs"),
            "reference_tree": _hash_tree(workspace / "reference"),
            "upstream_hashes": sorted(upstream_hashes.items()),
            "workspace_upstream_copies": workspace_upstream_copies,
        }
    )


def _verify_upstream_outputs(
    job: dict[str, Any],
    deps: list[int],
    task_results: Sequence[dict[str, Any] | None],
) -> tuple[dict[str, str], str | None]:
    """Verify every declared upstream output exists and matches its approved SHA-256."""
    approved_by_path: dict[str, str] = {}
    for dep_idx in deps:
        dep_res = task_results[dep_idx] if 0 <= dep_idx < len(task_results) else None
        if not isinstance(dep_res, dict):
            continue
        for item in dep_res.get("approved_artifacts") or []:
            raw_path = item.get("path")
            sha = item.get("sha256")
            if raw_path and sha:
                try:
                    resolved_key = str(pathlib.Path(str(raw_path)).resolve()).casefold()
                except OSError:
                    resolved_key = str(raw_path).replace("\\", "/").casefold()
                approved_by_path[resolved_key] = str(sha)

    verified: dict[str, str] = {}
    for dep_out in job.get("depends_on_outputs") or []:
        source_raw = str(dep_out.get("source") or "")
        target_raw = str(dep_out.get("target") or source_raw)
        src = pathlib.Path(source_raw)
        if not src.is_file():
            return {}, f"上游产物缺失：{target_raw}"
        try:
            resolved_key = str(src.resolve()).casefold()
            actual_sha = protocol.file_sha256(str(src))
        except OSError as exc:
            return {}, f"无法读取上游产物 {target_raw}：{exc}"
        expected_sha = dep_out.get("sha256") or approved_by_path.get(resolved_key)
        if expected_sha is None and deps:
            return {}, f"上游产物未在已验收产物清单中登记：{target_raw}"
        if expected_sha is not None and actual_sha != expected_sha:
            return {}, f"上游产物哈希校验失败：{target_raw}"
        verified[target_raw] = actual_sha
    return verified, None


def _merge_direct_request_meta(
    existing_req: dict[str, Any] | None,
    request_meta: dict[str, Any],
    route: dict[str, Any],
) -> dict[str, Any]:
    """Merge caller metadata with concurrent subscribers recorded after registration."""
    merged = {
        **request_meta,
        "direct_adapter": route.get("adapter"),
        "direct_route": route,
    }
    if isinstance(existing_req, dict):
        if "subscribers" in existing_req or "subscribers" in request_meta:
            merged["subscribers"] = list(
                dict.fromkeys([
                    *(request_meta.get("subscribers") or []),
                    *(existing_req.get("subscribers") or []),
                ])
            )
        if "subscriber_messages" in existing_req or "subscriber_messages" in request_meta:
            merged["subscriber_messages"] = list(
                dict.fromkeys([
                    *(request_meta.get("subscriber_messages") or []),
                    *(existing_req.get("subscriber_messages") or []),
                ])
            )
    return merged


def register_direct_dispatch(
    *,
    store: Store,
    run_id: str,
    hub_id: str,
    purpose: str,
    request_key: str,
    project_dir: pathlib.Path,
    route: dict[str, Any],
    jobs: Sequence[dict[str, Any]],
    request_meta: dict[str, Any],
    resubmit: bool = False,
) -> tuple[list[dict[str, Any]], str, pathlib.Path]:
    """Persist a direct dispatch row in ``launching`` state before background execution."""
    jobs_list = list(jobs)
    jobs_hash = protocol.canonical_sha256(jobs_list)
    jobs_path = project_dir / "jobs" / f"{jobs_hash}.json"
    with store.tx() as conn:
        fresh_run = store.run_or_none(run_id)
        if (
            fresh_run is None
            or fresh_run["cancel_requested"]
            or fresh_run["phase"] == protocol.PHASE_CANCELLED
        ):
            return jobs_list, jobs_hash, jobs_path
        existing = store.dispatch(request_key)
        if existing is None:
            store.create_dispatch(
                conn,
                request_key=request_key,
                run_id=run_id,
                hub_id=hub_id,
                purpose=purpose,
                state=D_LAUNCHING,
                project_dir=str(project_dir),
                jobs_path=str(jobs_path),
                jobs_sha256=jobs_hash,
                request=_merge_direct_request_meta(None, request_meta, route),
            )
            store.emit(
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
                    "executor": f"direct:{route.get('adapter')}",
                },
            )
        elif resubmit and existing["state"] in {D_COLLECTED, D_FAILED, D_INTERRUPTED}:
            store.update_dispatch(
                conn,
                request_key,
                state=D_LAUNCHING,
                dispatch_id=None,
                project_dir=str(project_dir),
                jobs_path=str(jobs_path),
                jobs_sha256=jobs_hash,
                request_json=_merge_direct_request_meta(existing.get("request"), request_meta, route),
                error=None,
                result_json=None,
                evidence_id=None,
            )
            store.emit(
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
                    "executor": f"direct:{route.get('adapter')}",
                    "resubmit": True,
                },
            )
    return jobs_list, jobs_hash, jobs_path


def run_direct_jobs(
    *,
    store: Store,
    config: dict[str, Any],
    run: dict[str, Any],
    run_dir: pathlib.Path,
    mock_runtime: Any,
    hub_id: str,
    purpose: str,
    request_key: str,
    project_dir: pathlib.Path,
    route: dict[str, Any],
    jobs: Sequence[dict[str, Any]],
    request_meta: dict[str, Any],
    permission_mode: str,
    copy_inputs: Callable[[pathlib.Path, dict[str, Any]], None] | None = None,
    retry_task_id: str | None = None,
    prior_tasks: Sequence[dict[str, Any]] | None = None,
    invalidate_task_ids: Sequence[str] | set[str] | None = None,
    resubmit: bool = False,
) -> dict[str, Any]:
    """Persist, execute topologically in isolated workspaces, and record receipt."""
    run_id = run["run_id"]
    dispatch_id = f"direct-{uuid.uuid4().hex[:10]}"
    jobs_list, jobs_hash, jobs_path = register_direct_dispatch(
        store=store,
        run_id=run_id,
        hub_id=hub_id,
        purpose=purpose,
        request_key=request_key,
        project_dir=project_dir,
        route=route,
        jobs=jobs,
        request_meta=request_meta,
        resubmit=resubmit,
    )
    aborted = _direct_aborted(store, run_id, request_key)
    if aborted is not None:
        return store.dispatch(request_key) or {"dispatch_id": dispatch_id, "dispatch_state": aborted}

    claimed = False
    try:
        project_dir.mkdir(parents=True, exist_ok=True)
        jobs_path.parent.mkdir(parents=True, exist_ok=True)
        jobs_path.write_text(dumps(jobs_list) + "\n", encoding="utf-8")

        with store.tx() as conn:
            aborted = _direct_aborted(store, run_id, request_key)
            if aborted is not None:
                return store.dispatch(request_key) or {"dispatch_id": dispatch_id, "dispatch_state": aborted}
            existing = store.dispatch(request_key)
            merged_request = _merge_direct_request_meta(
                existing.get("request") if existing else None,
                request_meta,
                route,
            )
            update_kwargs: dict[str, Any] = {
                "state": D_LAUNCHED,
                "dispatch_id": dispatch_id,
                "project_dir": str(project_dir),
                "jobs_path": str(jobs_path),
                "jobs_sha256": jobs_hash,
                "request_json": merged_request,
                "error": None,
            }
            if resubmit or prior_tasks is None:
                update_kwargs["result_json"] = None
            store.update_dispatch(conn, request_key, **update_kwargs)
            store.emit(
                conn,
                run_id,
                "dispatch_started",
                hub_id=hub_id,
                data={"request_key": request_key, "dispatch_id": dispatch_id, "executor": f"direct:{route.get('adapter')}"},
            )
            claimed = True

        return _execute_direct_jobs(
            store=store,
            config=config,
            run=run,
            run_dir=run_dir,
            mock_runtime=mock_runtime,
            hub_id=hub_id,
            request_key=request_key,
            dispatch_id=dispatch_id,
            project_dir=project_dir,
            route=route,
            jobs_list=jobs_list,
            permission_mode=permission_mode,
            copy_inputs=copy_inputs,
            retry_task_id=retry_task_id,
            prior_tasks=prior_tasks,
            invalidate_task_ids=invalidate_task_ids,
        )
    except Exception as exc:
        err_text = str(exc)[:1000] or exc.__class__.__name__
        with store.tx() as conn:
            cur = store.dispatch(request_key)
            if cur is not None and cur["state"] == D_INTERRUPTED:
                return cur
            if _dispatch_superseded(cur, dispatch_id, require_claimed=claimed):
                return cur or {
                    "dispatch_id": dispatch_id,
                    "dispatch_state": "superseded",
                    "error": err_text,
                }
            if cur is None:
                store.create_dispatch(
                    conn,
                    request_key=request_key,
                    run_id=run_id,
                    hub_id=hub_id,
                    purpose=purpose,
                    state=D_FAILED,
                    project_dir=str(project_dir),
                    jobs_path=str(jobs_path),
                    jobs_sha256=jobs_hash,
                    request={**request_meta, "direct_adapter": route.get("adapter"), "direct_route": route},
                )
            store.update_dispatch(
                conn,
                request_key,
                state=D_FAILED,
                error=err_text,
            )
            store.emit(
                conn,
                run_id,
                "dispatch_failed",
                hub_id=hub_id,
                data={
                    "request_key": request_key,
                    "dispatch_id": dispatch_id,
                    "error": err_text,
                    "executor": f"direct:{route.get('adapter')}",
                },
            )
        return store.dispatch(request_key) or {
            "dispatch_id": dispatch_id,
            "dispatch_state": "failed",
            "error": err_text,
        }


def _execute_direct_jobs(
    *,
    store: Store,
    config: dict[str, Any],
    run: dict[str, Any],
    run_dir: pathlib.Path,
    mock_runtime: Any,
    hub_id: str,
    request_key: str,
    dispatch_id: str,
    project_dir: pathlib.Path,
    route: dict[str, Any],
    jobs_list: list[dict[str, Any]],
    permission_mode: str,
    copy_inputs: Callable[[pathlib.Path, dict[str, Any]], None] | None = None,
    retry_task_id: str | None = None,
    prior_tasks: Sequence[dict[str, Any]] | None = None,
    invalidate_task_ids: Sequence[str] | set[str] | None = None,
) -> dict[str, Any]:
    run_id = run["run_id"]
    advisory_runtime = adaptive(run)
    invalidated_set = {str(item) for item in (invalidate_task_ids or ())}
    # Topological order by depends_on indices (matching branch_workflow jobs)
    sorter: graphlib.TopologicalSorter = graphlib.TopologicalSorter()
    for idx, job in enumerate(jobs_list):
        deps = [int(d) for d in (job.get("depends_on") or []) if isinstance(d, int)]
        sorter.add(idx, *deps)
    order = list(sorter.static_order())

    task_results: list[dict[str, Any] | None] = [None] * len(jobs_list)
    counts: dict[str, int] = {}

    prior_by_id: dict[str, dict[str, Any]] = {}
    if prior_tasks:
        for entry in prior_tasks:
            if isinstance(entry, dict) and entry.get("task_id"):
                prior_by_id[str(entry["task_id"])] = dict(entry)

    adapters_by_perm: dict[str, Any] = {}
    reran_indices: set[int] = set()
    aborted_reason: str | None = None
    workers_dir = project_dir / "main" / "dispatches" / dispatch_id / "workers"

    for idx in order:
        aborted_reason = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
        if aborted_reason is not None:
            break
        job = jobs_list[idx]
        workspace_name = str(job.get("workspace") or f"subagent-{idx + 1}")
        workspace = project_dir / workspace_name
        workspace.mkdir(parents=True, exist_ok=True)
        task_id = str(job.get("id") or f"task-{idx + 1}")
        deps = [int(d) for d in (job.get("depends_on") or []) if isinstance(d, int)]
        eff_perm = _effective_permission_mode(permission_mode, job.get("permissions"))

        # Verify upstream dependencies passed before evaluating reuse or running.
        if any(not (task_results[d] or {}).get("review_approved") for d in deps):
            reran_indices.add(idx)
            task_results[idx] = {
                "task_id": task_id,
                "workspace": str(workspace),
                "status": "blocked",
                "review_approved": False,
                "verified_by": "none",
                "approved_artifacts": [],
                "executed": [],
                "error": "上游依赖任务未通过",
            }
            counts["blocked"] = counts.get("blocked", 0) + 1
            continue

        # Strictly verify upstream outputs exist and match approved SHA-256.
        upstream_hashes, upstream_err = _verify_upstream_outputs(job, deps, task_results)
        if upstream_err is not None:
            reran_indices.add(idx)
            task_results[idx] = {
                "task_id": task_id,
                "workspace": str(workspace),
                "status": "blocked",
                "review_approved": False,
                "verified_by": "none",
                "approved_artifacts": [],
                "executed": [],
                "error": upstream_err,
            }
            counts["blocked"] = counts.get("blocked", 0) + 1
            continue

        if copy_inputs is not None:
            copy_inputs(workspace, job)

        # Compute fingerprint BEFORE copying fresh upstream outputs only if we
        # want to detect workspace-copy tampering; copy upstream outputs first
        # whenever the task will run, or check cached fingerprint when reusing.
        prev = prior_by_id.get(task_id)
        prev_ws_matches = False
        if isinstance(prev, dict) and prev.get("workspace"):
            try:
                prev_ws_matches = pathlib.Path(str(prev["workspace"])).resolve().parent == project_dir.resolve()
            except OSError:
                prev_ws_matches = False
        can_check_reuse = (
            prev is not None
            and prev_ws_matches
            and task_id not in invalidated_set
            and (retry_task_id is None or task_id != retry_task_id)
            and not any(d in reran_indices for d in deps)
            and prev.get("status") == "approved"
            and bool(prev.get("review_approved"))
            and _artifact_hashes_intact(prev)
        )
        if can_check_reuse:
            reuse_fp = _compute_task_input_fingerprint(
                job=job,
                project_dir=project_dir,
                workspace=workspace,
                workspace_name=workspace_name,
                route=route,
                permission_mode=eff_perm,
                upstream_hashes=upstream_hashes,
            )
            if prev.get("input_fingerprint") and prev.get("input_fingerprint") == reuse_fp:
                reused = dict(prev)
                reused["reused"] = True
                task_results[idx] = reused
                counts["approved"] = counts.get("approved", 0) + 1
                continue

        reran_indices.add(idx)

        # Copy verified upstream task outputs into this task's workspace.
        copy_err: str | None = None
        for dep_out in job.get("depends_on_outputs") or []:
            src = pathlib.Path(dep_out["source"])
            target_raw = str(dep_out["target"])
            dst = workspace / target_raw
            expected_sha = upstream_hashes.get(target_raw)
            try:
                if expected_sha:
                    _copy_verified(src, dst, expected_sha)
                else:
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(src, dst)
            except (AdapterError, OSError) as exc:
                copy_err = f"复制上游产物失败 {target_raw}：{exc}"
                break
        if copy_err is not None:
            task_results[idx] = {
                "task_id": task_id,
                "workspace": str(workspace),
                "status": "blocked",
                "review_approved": False,
                "verified_by": "none",
                "approved_artifacts": [],
                "executed": [],
                "error": copy_err,
            }
            counts["blocked"] = counts.get("blocked", 0) + 1
            continue

        current_fp = _compute_task_input_fingerprint(
            job=job,
            project_dir=project_dir,
            workspace=workspace,
            workspace_name=workspace_name,
            route=route,
            permission_mode=eff_perm,
            upstream_hashes=upstream_hashes,
        )

        adapter = adapters_by_perm.get(eff_perm)
        if adapter is None:
            adapter = build_registered_adapter(
                route, config, run_dir, mock_runtime, f"sub-{hub_id}", permission_mode=eff_perm
            )
            adapters_by_perm[eff_perm] = adapter

        # Clear any stale declared outputs before running a non-reused task so a worker
        # that fails to write fresh artifacts can never pass using leftover files from an earlier attempt.
        if not (
            isinstance(adapter, MockAdapter)
            and route_is_mock(route)
            and str(job.get("adapter") or "") == "mock"
        ):
            ws_resolved = workspace.resolve()
            for raw_out in job.get("outputs") or []:
                rel = str(raw_out).replace("\\", "/")
                prefix = workspace_name.rstrip("/") + "/"
                inside = rel[len(prefix) :] if rel.startswith(prefix) else rel
                stale_path = (workspace / inside).resolve()
                if stale_path.is_relative_to(ws_resolved) and (stale_path.is_file() or stale_path.is_symlink()):
                    stale_path.unlink(missing_ok=True)

        lease_path = workers_dir / f"{workspace_name}.json"
        caller_thread = threading.current_thread()

        def on_progress(state: dict[str, Any]) -> None:
            try:
                pid = state.get("pid")
                created_at = state.get("process_created_at")
                if _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id) is not None:
                    if isinstance(pid, int):
                        kill_pid_tree(pid, float(created_at) if isinstance(created_at, (int, float)) else None)
                    return
                if isinstance(pid, int) and isinstance(created_at, (int, float)):
                    workers_dir.mkdir(parents=True, exist_ok=True)
                    lease_path.write_text(
                        json.dumps(
                            {
                                "pid": pid,
                                "created_time": float(created_at),
                                "workspace": workspace_name,
                                "task_id": task_id,
                            },
                            ensure_ascii=False,
                        ),
                        encoding="utf-8",
                    )
                with store.tx() as conn:
                    cur = store.dispatch(request_key)
                    if (
                        cur is None
                        or cur["state"] != D_LAUNCHED
                        or _dispatch_superseded(cur, dispatch_id, require_claimed=True)
                    ):
                        return
                    progress_payload: dict[str, Any] = {
                        "phase": state.get("phase") or "waiting_model",
                        "workspace": workspace_name,
                        "task_id": task_id,
                        "tool": state.get("last_tool"),
                        "tool_calls": state.get("tool_calls") or 0,
                        "elapsed_ms": state.get("elapsed_ms") or 0,
                        "updated_at": now_iso(),
                    }
                    if state.get("thinking_excerpt"):
                        progress_payload["thinking_excerpt"] = state["thinking_excerpt"]
                    if state.get("tool_steps"):
                        progress_payload["tool_steps"] = state["tool_steps"]
                    if isinstance(pid, int):
                        progress_payload["pid"] = pid
                    if isinstance(created_at, (int, float)):
                        progress_payload["process_created_at"] = float(created_at)
                    store.update_dispatch_progress(conn, request_key, progress_payload)
            except Exception:
                pass
            finally:
                if threading.current_thread() is not caller_thread:
                    store.close_thread()

        event_log = workspace / "events.jsonl"
        try:
            turn = adapter.run(
                TurnRequest(
                    run_id=run_id,
                    hub_id=f"sub:{task_id}",
                    purpose="sub_execution",
                    prompt=str(job["task"]),
                    session_id=job.get("session_id"),
                    workdir=str(workspace),
                    timeout_seconds=None if advisory_runtime else job.get("timeout_seconds"),
                    route=route,
                    context={"task_id": task_id, "outputs": job.get("outputs") or []},
                    event_log=event_log,
                    fallback_prompt=str(job["task"]),
                ),
                on_progress=on_progress,
            )
        except (AdapterError, OSError, subprocess.SubprocessError) as exc:
            aborted_reason = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
            if aborted_reason is not None:
                break
            task_results[idx] = {
                "task_id": task_id,
                "workspace": str(workspace),
                "status": "worker_failed",
                "review_approved": False,
                "verified_by": "none",
                "approved_artifacts": [],
                "executed": [],
                "error": str(exc),
            }
            counts["worker_failed"] = counts.get("worker_failed", 0) + 1
            continue
        finally:
            try:
                if lease_path.is_file():
                    lease_path.unlink()
            except OSError:
                pass

        aborted_reason = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
        if aborted_reason is not None:
            break

        eff_perm = _effective_permission_mode(permission_mode, job.get("permissions"))
        protected_paths: dict[str, str] = {}
        raw_proj_dir = run.get("project_dir")
        if raw_proj_dir and isinstance(job.get("protected_sources"), dict):
            for abs_p, sha in job["protected_sources"].items():
                protected_paths[str(abs_p)] = str(sha)

        check_lease_path = workers_dir / f"{workspace_name}-check.json"

        def on_check_process(
            pid: int | None, created_at: float | None, argv: list[str] | None
        ) -> None:
            try:
                if isinstance(pid, int):
                    if _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id) is not None:
                        kill_pid_tree(pid, float(created_at) if isinstance(created_at, (int, float)) else None)
                        return
                    if isinstance(created_at, (int, float)):
                        workers_dir.mkdir(parents=True, exist_ok=True)
                        check_lease_path.write_text(
                            json.dumps(
                                {
                                    "pid": pid,
                                    "created_time": float(created_at),
                                    "workspace": workspace_name,
                                    "task_id": task_id,
                                    "kind": "check",
                                },
                                ensure_ascii=False,
                            ),
                            encoding="utf-8",
                        )
                    with store.tx() as conn:
                        cur = store.dispatch(request_key)
                        if (
                            cur is None
                            or cur["state"] != D_LAUNCHED
                            or _dispatch_superseded(cur, dispatch_id, require_claimed=True)
                        ):
                            return
                        progress_payload: dict[str, Any] = {
                            "phase": "running_check",
                            "workspace": workspace_name,
                            "task_id": task_id,
                            "tool": (argv[0] if argv else "check"),
                            "pid": pid,
                            "updated_at": now_iso(),
                        }
                        if isinstance(created_at, (int, float)):
                            progress_payload["process_created_at"] = float(created_at)
                        store.update_dispatch_progress(conn, request_key, progress_payload)
                else:
                    if check_lease_path.is_file():
                        check_lease_path.unlink()
                    with store.tx() as conn:
                        cur = store.dispatch(request_key)
                        if (
                            cur is None
                            or cur["state"] != D_LAUNCHED
                            or _dispatch_superseded(cur, dispatch_id, require_claimed=True)
                        ):
                            return
                        store.update_dispatch_progress(
                            conn,
                            request_key,
                            {
                                "phase": "post_check",
                                "workspace": workspace_name,
                                "task_id": task_id,
                                "updated_at": now_iso(),
                            },
                        )
            except Exception:
                pass
            finally:
                if threading.current_thread() is not caller_thread:
                    store.close_thread()

        def _snapshot_declared_outputs() -> tuple[list[dict[str, Any]], list[str]]:
            ws_res = workspace.resolve()
            snaps: list[dict[str, Any]] = []
            missing: list[str] = []
            prefix = workspace_name.rstrip("/") + "/"
            for raw_out in job.get("outputs") or []:
                rel = str(raw_out).replace("\\", "/")
                inside = rel[len(prefix) :] if rel.startswith(prefix) else rel
                artifact_path = (workspace / inside).resolve()
                if artifact_path.is_relative_to(ws_res) and artifact_path.is_file() and artifact_path.stat().st_size > 0:
                    snaps.append({
                        "path": str(artifact_path),
                        "relative": inside,
                        "sha256": protocol.file_sha256(str(artifact_path)),
                        "size": artifact_path.stat().st_size,
                    })
                else:
                    missing.append(inside)
            return snaps, missing

        mismatch = check_effective_model(route, turn.effective_model, turn.effective_effort)
        if mismatch is not None:
            try:
                with store.tx() as conn:
                    store.emit(
                        conn,
                        run_id,
                        "model_mismatch_warning",
                        hub_id=hub_id,
                        data={
                            "request_key": request_key,
                            "task_id": task_id,
                            "workspace": workspace_name,
                            **mismatch,
                        },
                    )
            except Exception:
                pass

        artifact_changed_during_checks = False
        if not turn.ok:
            checks_ok = False
            executed = []
            artifacts, missing_outputs = [], []
        else:
            pre_artifacts, pre_missing = _snapshot_declared_outputs()
            checks = job.get("checks") or []
            if advisory_runtime:
                checks = [{**check, "timeout_seconds": None} for check in checks]
            checks_ok, executed = _run_checks(
                checks,
                workspace,
                permission_mode=eff_perm,
                env_path=tool_path(config),
                protected_paths=protected_paths or None,
                is_interrupted=lambda: _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id) is not None,
                is_aborted=lambda: _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id) is not None,
                on_check_process=on_check_process,
            )
            aborted_reason = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
            if aborted_reason is not None:
                break
            artifacts, missing_outputs = _snapshot_declared_outputs()
            if pre_artifacts != artifacts or pre_missing != missing_outputs:
                artifact_changed_during_checks = True
                checks_ok = False

        passed = bool(turn.ok and checks_ok and not missing_outputs and not artifact_changed_during_checks)
        if passed:
            status = "approved"
        elif not turn.ok:
            status = "worker_failed"
        elif artifact_changed_during_checks:
            status = "artifact_changed_during_checks"
        else:
            status = "checks_failed"
        counts[status] = counts.get(status, 0) + 1
        err_msg = turn.error
        if not err_msg and artifact_changed_during_checks:
            err_msg = "声明产物在本地检查期间发生变化，拒绝签发通过。"
        elif not err_msg and missing_outputs:
            err_msg = f"缺少声明产物：{', '.join(missing_outputs)}"
        task_results[idx] = {
            "task_id": task_id,
            "workspace": str(workspace),
            "status": status,
            "review_approved": passed,
            "verified_by": "checks" if passed else "none",
            "approved_artifacts": artifacts if passed else [],
            "executed": executed,
            "artifact_changed_during_checks": artifact_changed_during_checks,
            "input_fingerprint": current_fp,
            "tool_calls": len(turn.tool_results or []),
            "usage": turn.usage,
            "effective_model": turn.effective_model,
            "effective_effort": turn.effective_effort,
            **({"session_binding": {
                **{key: route.get(key) for key in ("adapter", "provider", "model", "reasoning")},
                "session_id": turn.session_id,
            }} if passed and turn.session_id else {}),
            "model_mismatch": mismatch,
            "final_text": (turn.final_text or "")[-2000:],
            "error": err_msg,
        }

    if aborted_reason is None:
        aborted_reason = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
    if aborted_reason is not None:
        with store.tx() as conn:
            cur = store.dispatch(request_key)
            if _dispatch_superseded(cur, dispatch_id, require_claimed=True):
                return cur or {"dispatch_id": dispatch_id, "dispatch_state": "superseded"}
            if aborted_reason != "superseded" and cur is not None and cur["state"] != D_INTERRUPTED:
                store.update_dispatch(
                    conn,
                    request_key,
                    state=D_INTERRUPTED,
                    error="run cancelled" if aborted_reason == "cancelled" else cur.get("error"),
                )
        return store.dispatch(request_key) or {"dispatch_id": dispatch_id, "dispatch_state": aborted_reason}

    finished = now_iso()
    summary_dir = project_dir / "main" / "dispatches" / dispatch_id
    summary_path = summary_dir / "summary.json"
    summary_payload = {
        "dispatch_id": dispatch_id,
        "dispatch_state": "completed",
        "executor": f"direct:{route.get('adapter')}",
        "counts": counts,
        "tasks": [item for item in task_results if item is not None],
        "delivery": [],
        "gate": {},
        "summary_path": str(summary_path),
        "finished": finished,
    }

    with store.tx() as conn:
        cur = store.dispatch(request_key)
        if _dispatch_superseded(cur, dispatch_id, require_claimed=True):
            return cur or {"dispatch_id": dispatch_id, "dispatch_state": "superseded"}
        late_abort = _direct_aborted(store, run_id, request_key, dispatch_id=dispatch_id)
        if late_abort is not None or (cur is not None and cur["state"] != D_LAUNCHED):
            if (
                late_abort is not None
                and late_abort != "superseded"
                and cur is not None
                and cur["state"] == D_LAUNCHED
            ):
                store.update_dispatch(
                    conn,
                    request_key,
                    state=D_INTERRUPTED,
                    error="run cancelled" if late_abort == "cancelled" else cur.get("error"),
                )
            return store.dispatch(request_key) or {"dispatch_id": dispatch_id, "dispatch_state": late_abort or "aborted"}
        summary_dir.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(json.dumps(summary_payload, ensure_ascii=False, indent=2), encoding="utf-8")
        store.update_dispatch(
            conn,
            request_key,
            state=D_COLLECTED,
            result_json=summary_payload,
            error=None,
        )
        store.emit(
            conn,
            run_id,
            "dispatch_collected",
            hub_id=hub_id,
            data={
                "request_key": request_key,
                "dispatch_id": dispatch_id,
                "counts": counts,
                "summary_path": str(summary_path),
                "executor": f"direct:{route.get('adapter')}",
            },
        )
    return store.dispatch(request_key) or summary_payload
