"""Isolated subprocess adapter for Google Antigravity (agy CLI or Python SDK)."""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
from typing import Any, Callable

from .adapters import (
    AdapterError,
    TurnRequest,
    TurnResult,
    _kill_tree,
    append_tool_step,
    clip_thinking,
    extract_tool_target,
    has_tool_activity,
    is_session_unusable_error,
    prepare_attempt_event_log,
    provider_environment,
    session_lock,
)
from .proc import popen_quiet, process_created_at

DEFAULT_CLI_ARGS = [
    "--input-format",
    "stream-json",
    "--output-format",
    "stream-json",
    "--disable-slash-commands",
]

_EFFORT_SUFFIX_RE = re.compile(r"-(low|medium|high|xhigh|max|ultra)$", re.IGNORECASE)


def _apply_model_and_effort(
    cur_model: str | None,
    cur_effort: str | None,
    new_model: Any,
    new_effort: Any,
) -> tuple[str | None, str | None]:
    """Update effective model/effort while preventing stale earlier effort from masking a new model slug."""
    model_str = str(new_model).strip() if new_model else None
    effort_str = str(new_effort).strip() if new_effort else None
    if model_str:
        cur_model = model_str
        if effort_str:
            cur_effort = effort_str
        else:
            match = _EFFORT_SUFFIX_RE.search(model_str)
            cur_effort = match.group(1).lower() if match else None
    elif effort_str:
        cur_effort = effort_str
    return cur_model, cur_effort


def _sdk_available(python_bin: str | None = None) -> bool:
    if not python_bin or pathlib.Path(python_bin).resolve() == pathlib.Path(sys.executable).resolve():
        return importlib.util.find_spec("google.antigravity") is not None
    try:
        probe = subprocess.run(
            [python_bin, "-c", "import importlib.util,sys;sys.exit(0 if importlib.util.find_spec('google.antigravity') else 1)"],
            capture_output=True,
            timeout=10,
        )
        return probe.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _resolve_agy_binary(settings: dict[str, Any]) -> str | None:
    configured = (settings or {}).get("bin")
    if configured and pathlib.Path(configured).is_file():
        return str(pathlib.Path(configured))
    found = shutil.which("agy")
    if found:
        return found
    candidates: list[pathlib.Path] = []
    if os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app:
            candidates.append(pathlib.Path(local_app) / "agy" / "bin" / "agy.exe")
        candidates.append(pathlib.Path.home() / "AppData" / "Local" / "agy" / "bin" / "agy.exe")
    else:
        candidates.append(pathlib.Path.home() / ".local" / "bin" / "agy")
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return None


def _is_stream_json_cli(cli_args: list[str]) -> bool:
    for idx, token in enumerate(cli_args):
        if token == "--input-format" and idx + 1 < len(cli_args) and cli_args[idx + 1] == "stream-json":
            return True
        if token == "--input-format=stream-json":
            return True
    return False


def _resolve_agy_model_and_effort(model: str | None, effort: str | None) -> tuple[str | None, str | None]:
    """Combine model slug and reasoning effort cleanly for `agy --model / --effort`."""
    if not model or model == "default":
        return None, effort
    slug = str(model).strip()
    eff = str(effort).strip().lower() if effort else None
    if slug.startswith("gemini-pro-orchestrator"):
        # Orchestrator does not accept standalone --effort.
        return slug, None
    if eff:
        if _EFFORT_SUFFIX_RE.search(slug):
            return _EFFORT_SUFFIX_RE.sub(f"-{eff}", slug), None
        if slug.startswith(("gemini-4-", "gemini-3.", "gemini-3-", "claude-opus-", "claude-sonnet-")):
            return f"{slug}-{eff}", None
        return slug, eff
    return slug, None


def preflight_antigravity(config: dict[str, Any], route: dict[str, Any] | None = None) -> dict[str, Any]:
    """Check whether agy CLI or google-antigravity Python SDK is ready."""
    settings = dict(config.get("antigravity") or {})
    preferred = str((route or {}).get("backend") or settings.get("backend") or "auto").lower()
    cli_path = _resolve_agy_binary(settings)
    python_bin = settings.get("python") or sys.executable
    sdk_ready = _sdk_available(python_bin)

    selected: str | None = None
    if preferred == "cli" and cli_path:
        selected = "cli"
    elif preferred == "sdk" and sdk_ready:
        selected = "sdk"
    elif preferred == "auto":
        if cli_path:
            selected = "cli"
        elif sdk_ready:
            selected = "sdk"

    missing: list[str] = []
    if not selected:
        if preferred == "cli":
            missing.append("未找到 agy CLI（可在 config.json 设置 antigravity.bin 或安装 agy）")
        elif preferred == "sdk":
            missing.append("未安装 google-antigravity SDK（可执行 pip install google-antigravity）")
        else:
            missing.append(
                "未检测到 agy CLI 或 google-antigravity SDK（可安装 agy CLI 或 pip install google-antigravity）"
            )
    return {
        "adapter": "antigravity",
        "available": bool(selected),
        "backend": selected,
        "preferred_backend": preferred,
        "cli_path": cli_path,
        "sdk_installed": sdk_ready,
        "python": str(python_bin),
        "missing": missing,
    }


def _normalise_usage(raw: dict[str, Any]) -> dict[str, Any]:
    input_t = raw.get("input_tokens", raw.get("inputTokens", raw.get("prompt_tokens")))
    output_t = raw.get("output_tokens", raw.get("outputTokens", raw.get("completion_tokens")))
    cache_read = raw.get("cache_read_tokens", raw.get("cacheReadTokens", raw.get("cached_input_tokens")))
    cache_write = raw.get("cache_write_tokens", raw.get("cacheWriteTokens"))
    thinking_t = raw.get("thinking_tokens", raw.get("thinkingTokens"))
    has_any = any(isinstance(v, int) for v in (input_t, output_t, cache_read, cache_write))
    if not has_any:
        return {"source": "unknown"}
    out = {
        "source": "provider",
        "input_tokens": int(input_t or 0),
        "output_tokens": int(output_t or 0),
        "cache_read_tokens": int(cache_read or 0) if cache_read is not None else 0,
        "cache_write_tokens": int(cache_write or 0) if cache_write is not None else 0,
    }
    if isinstance(thinking_t, int):
        out["thinking_tokens"] = thinking_t
    return out


def _sum_step_usages(step_usages: dict[int, dict[str, Any]]) -> dict[str, Any]:
    """Sum per-step provider usages emitted inside one agy turn (non-cumulative)."""
    totals = {
        "source": "provider",
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
    }
    thinking = 0
    has_thinking = False
    for entry in step_usages.values():
        if entry.get("source") != "provider":
            continue
        totals["input_tokens"] += int(entry.get("input_tokens") or 0)
        totals["output_tokens"] += int(entry.get("output_tokens") or 0)
        totals["cache_read_tokens"] += int(entry.get("cache_read_tokens") or 0)
        totals["cache_write_tokens"] += int(entry.get("cache_write_tokens") or 0)
        if isinstance(entry.get("thinking_tokens"), int):
            thinking += entry["thinking_tokens"]
            has_thinking = True
    if has_thinking:
        totals["thinking_tokens"] = thinking
    return totals


def parse_antigravity_events(stdout: str) -> TurnResult:
    """Parse NDJSON emitted by official `agy --output-format stream-json` or `multi_hub.antigravity_worker`."""
    answer = ""
    chunks: list[str] = []
    thoughts: list[str] = []
    session_id: str | None = None
    effective_model: str | None = None
    effective_effort: str | None = None
    error: str | None = None
    usage: dict[str, Any] = {}
    step_usages: dict[int, dict[str, Any]] = {}
    synthetic_step = -1
    tool_results: list[dict[str, Any]] = []
    tool_steps: list[dict[str, Any]] = []
    tool_started = False

    for raw in stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue

        # 1) Official `agy --output-format stream-json` envelope (`{"event": ...}`).
        agy_event = str(event.get("event") or "").lower()
        if agy_event:
            session_id = event.get("conversation_id") or session_id
            if agy_event == "init":
                init_body = event.get("init") or {}
                init_model = (init_body.get("model") if isinstance(init_body, dict) else None) or event.get("model")
                init_effort = (
                    (init_body.get("effort") or init_body.get("reasoning_effort"))
                    if isinstance(init_body, dict)
                    else None
                ) or event.get("effort") or event.get("reasoning_effort")
                if isinstance(init_body, dict):
                    session_id = init_body.get("conversation_id") or session_id
                effective_model, effective_effort = _apply_model_and_effort(
                    effective_model, effective_effort, init_model, init_effort
                )
            elif agy_event == "step_update":
                su = event.get("step_update") or {}
                if isinstance(su, dict):
                    session_id = su.get("conversation_id") or session_id
                    effective_model, effective_effort = _apply_model_and_effort(
                        effective_model,
                        effective_effort,
                        su.get("model"),
                        su.get("effort") or su.get("reasoning_effort"),
                    )
                    st = str(su.get("step_type") or "").lower()
                    delta = su.get("text_delta")
                    if st in {"thought", "thinking", "reasoning"}:
                        tchunk = su.get("thinking_delta") or su.get("thought") or delta or su.get("text")
                        if isinstance(tchunk, str) and tchunk:
                            thoughts.append(tchunk)
                    else:
                        if isinstance(delta, str) and delta:
                            chunks.append(delta)
                        tchunk = su.get("thinking_delta") or su.get("thought")
                        if isinstance(tchunk, str) and tchunk:
                            thoughts.append(tchunk)
                    if st == "tool":
                        tool_started = True
                        info = su.get("tool_info") if isinstance(su.get("tool_info"), dict) else {}
                        tool_name = str(su.get("tool_name") or info.get("name") or "agy-tool")
                        target = extract_tool_target(info.get("input") or info.get("args") or info)
                        state_up = str(su.get("state") or "").upper()
                        if state_up in {"DONE", "ERROR"}:
                            has_err = state_up == "ERROR" or bool(info.get("error"))
                            tool_results.append({"tool": tool_name, "status": "error" if has_err else "completed"})
                            append_tool_step(tool_steps, tool_name, target=target, status="error" if has_err else "completed")
                        else:
                            append_tool_step(tool_steps, tool_name, target=target, status="running")
                    if isinstance(su.get("usage"), dict):
                        norm = _normalise_usage(su["usage"])
                        if norm.get("source") == "provider":
                            raw_idx = su.get("step_index")
                            if isinstance(raw_idx, int):
                                key_idx = raw_idx
                            else:
                                key_idx = synthetic_step
                                synthetic_step -= 1
                            step_usages[key_idx] = norm
            elif agy_event == "result":
                res = event.get("result") if isinstance(event.get("result"), dict) else event
                session_id = res.get("conversation_id") or session_id
                final_model = res.get("model") or event.get("model")
                final_effort = (
                    res.get("effort")
                    or res.get("reasoning_effort")
                    or event.get("effort")
                    or event.get("reasoning_effort")
                )
                effective_model, effective_effort = _apply_model_and_effort(
                    effective_model, effective_effort, final_model, final_effort
                )
                resp_text = res.get("response")
                if isinstance(resp_text, str) and resp_text:
                    answer = resp_text
                # NOTE: In `agy --conversation` resumed sessions, `result.usage` is
                # session-cumulative; only use it as a fallback when no per-step
                # `step_update.usage` events were recorded for this turn.
                if isinstance(res.get("usage"), dict) and not step_usages:
                    usage = _normalise_usage(res["usage"])
                    if usage.get("source") == "provider":
                        usage["cumulative"] = True
                status = str(res.get("status") or "").upper()
                if res.get("error"):
                    error = str(res["error"])
                elif status and status != "SUCCESS":
                    error = f"antigravity ended with status {status}"
            continue

        # 2) Official `agy --output-format json` single-object envelope.
        if "status" in event and ("response" in event or "conversation_id" in event):
            session_id = event.get("conversation_id") or session_id
            effective_model, effective_effort = _apply_model_and_effort(
                effective_model,
                effective_effort,
                event.get("model"),
                event.get("effort") or event.get("reasoning_effort"),
            )
            if isinstance(event.get("response"), str):
                answer = event["response"]
            if isinstance(event.get("usage"), dict):
                usage = _normalise_usage(event["usage"])
                if usage.get("source") == "provider":
                    usage["cumulative"] = True
            status = str(event.get("status") or "").upper()
            if event.get("error"):
                error = str(event["error"])
            elif status and status != "SUCCESS":
                error = f"antigravity ended with status {status}"
            continue

        # 3) SDK worker JSONL (`multi_hub.antigravity_worker`) / legacy format (`{"type": ...}`).
        kind = str(event.get("type") or "").lower()
        session_id = (
            event.get("conversation_id")
            or event.get("session_id")
            or event.get("sessionId")
            or event.get("thread_id")
            or session_id
        )
        effective_model, effective_effort = _apply_model_and_effort(
            effective_model,
            effective_effort,
            event.get("model"),
            event.get("effort") or event.get("reasoning_effort"),
        )
        if kind == "text":
            chunk = event.get("text")
            if isinstance(chunk, str):
                chunks.append(chunk)
        elif kind in {"thought", "thinking"}:
            tchunk = event.get("text") or event.get("thought") or event.get("thinking")
            if isinstance(tchunk, str) and tchunk:
                thoughts.append(tchunk)
        elif kind == "tool_call":
            tool_started = True
            tname = str(event.get("tool") or "antigravity-tool")
            append_tool_step(tool_steps, tname, target=extract_tool_target(event.get("input") or event.get("args")), status="running")
        elif kind in {"final", "result"}:
            text = event.get("text") if event.get("text") is not None else event.get("result")
            if isinstance(text, str):
                answer = text
            if event.get("is_error"):
                error = answer or str(event.get("error") or "antigravity turn failed")
            if isinstance(event.get("usage"), dict):
                usage = _normalise_usage(event["usage"])
        elif kind == "usage" and isinstance(event.get("usage"), dict):
            usage = _normalise_usage(event["usage"])
        elif kind == "tool_result":
            tool_started = True
            tname = str(event.get("tool") or "antigravity-tool")
            st = str(event.get("status") or "completed")
            tool_results.append({"tool": tname, "status": st})
            append_tool_step(tool_steps, tname, status="error" if st.lower() == "error" else "completed")
        elif kind == "error":
            error = str(event.get("message") or event.get("error") or "antigravity error")

    if step_usages:
        usage = _sum_step_usages(step_usages)
    if not answer and chunks:
        answer = "".join(chunks).strip()
    if not usage:
        usage = {"source": "unknown"}
    return TurnResult(
        ok=bool(answer) and not error,
        final_text=answer,
        session_id=session_id,
        usage=usage,
        tool_results=tool_results,
        error=error,
        effective_model=effective_model,
        effective_effort=effective_effort,
        thinking_excerpt=clip_thinking("".join(thoughts)),
        tool_steps=tool_steps,
        tool_started=tool_started or bool(tool_results) or bool(tool_steps),
    )


class AntigravityAdapter:
    """Isolated subprocess runner for Antigravity seats and direct sub-tasks."""

    def __init__(self, route: dict[str, Any], settings: dict[str, Any], permission_mode: str):
        self.route = route
        self.settings = dict(settings or {})
        self.permission_mode = permission_mode

    def _workspace_settings_json(self, env_path: str | None) -> str:
        """Build an ephemeral session-only `--settings` policy for agy CLI."""
        from .local_tools import agy_workspace_permissions

        if self.permission_mode == "read-only":
            policy: dict[str, Any] = {
                "allowNonWorkspaceAccess": False,
                "enableTerminalSandbox": False,
                "toolPermission": "request-review",
                "permissions": {"deny": ["write_file(*)", "command(*)"]},
            }
        else:
            allow_rules = agy_workspace_permissions(env_path or os.environ.get("PATH") or os.defpath)
            extra_allow = self.settings.get("permissions_allow") or []
            for rule in extra_allow:
                if isinstance(rule, str) and rule and rule not in allow_rules:
                    allow_rules.append(rule)
            use_sandbox = bool(self.settings.get("sandbox", False))
            policy = {
                "allowNonWorkspaceAccess": False,
                "enableTerminalSandbox": use_sandbox,
                "toolPermission": "proceed-in-sandbox" if use_sandbox else "request-review",
                "permissions": {
                    "allow": allow_rules,
                    "deny": ["read_url(*)", "execute_url(*)", "download_url(*)"],
                },
            }
        return json.dumps(policy, ensure_ascii=False, separators=(",", ":"))

    def _resolve_backend(self, session_id: str | None, env_path: str | None = None) -> tuple[str, list[str], bool]:
        probe = preflight_antigravity({"antigravity": self.settings}, self.route)
        backend = probe["backend"]
        if not backend:
            raise AdapterError(
                "; ".join(probe["missing"]) or "antigravity runtime is unavailable",
                kind="route_unavailable",
            )
        if backend == "cli":
            raw_args = self.settings.get("cli_args")
            cli_args = list(raw_args) if raw_args is not None else list(DEFAULT_CLI_ARGS)
            stream_mode = _is_stream_json_cli(cli_args)
            cmd = [str(probe["cli_path"]), *cli_args]
            model_arg, effort_arg = _resolve_agy_model_and_effort(
                self.route.get("model"), self.route.get("reasoning")
            )
            if model_arg:
                cmd += ["--model", model_arg]
            if effort_arg:
                cmd += ["--effort", effort_arg]
            if stream_mode:
                explicit_mode = self.settings.get("mode")
                if self.permission_mode == "read-only":
                    # Read-only policy MUST hold regardless of any configured `antigravity.mode`.
                    cmd += ["--mode", "plan", "--settings", self._workspace_settings_json(env_path)]
                elif self.permission_mode == "workspace-write":
                    # Enforce workspace-only containment via ephemeral session settings
                    # (`allowNonWorkspaceAccess=false`, `toolPermission=request-review`,
                    # and explicit command allowlist matching Claude/Codex workspace mode).
                    safe_mode = (
                        str(explicit_mode)
                        if str(explicit_mode or "") in {"plan", "default", "accept-edits"}
                        else "accept-edits"
                    )
                    cmd += [
                        "--mode",
                        safe_mode,
                        "--settings",
                        self._workspace_settings_json(env_path),
                    ]
                    if self.settings.get("sandbox"):
                        cmd.append("--sandbox")
                elif self.permission_mode == "danger-full-access":
                    if explicit_mode:
                        cmd += ["--mode", str(explicit_mode)]
                    else:
                        cmd += ["--dangerously-skip-permissions"]
                elif explicit_mode:
                    cmd += ["--mode", str(explicit_mode)]
                if session_id:
                    cmd += ["--conversation", session_id]
            elif session_id:
                cmd += ["--conversation", session_id]
            return "cli", cmd, stream_mode
        python_bin = str(probe["python"])
        return "sdk", [python_bin, "-B", "-m", "multi_hub.antigravity_worker"], False

    def _build_stdin(self, backend: str, stream_mode: bool, request: TurnRequest) -> bytes:
        if backend == "cli":
            if stream_mode:
                envelope = {"event": "user", "message": {"content": request.prompt}}
                return (json.dumps(envelope, ensure_ascii=False) + "\n").encode("utf-8")
            return request.prompt.encode("utf-8")
        payload = {
            "prompt": request.prompt,
            "workdir": request.workdir,
            "session_id": request.session_id,
            "model": self.route.get("model"),
            "reasoning": self.route.get("reasoning"),
            "permission_mode": self.permission_mode,
            "purpose": request.purpose,
        }
        return json.dumps(payload, ensure_ascii=False).encode("utf-8")

    def _build_env(self) -> dict[str, str]:
        from .local_tools import tool_path

        env = provider_environment(self.route, self.settings)
        for parent_var in (
            "ANTIGRAVITY_CONVERSATION_ID",
            "ANTIGRAVITY_LS_ADDRESS",
            "ANTIGRAVITY_CSRF_TOKEN",
            "ANTIGRAVITY_PROJECT_ID",
        ):
            env.pop(parent_var, None)
        env["PATH"] = tool_path(self.settings, env.get("PATH"))
        if os.name == "nt" and self.route.get("windows_proxy", True):
            for scheme, proxy in urllib.request.getproxies_registry().items():
                if scheme in {"http", "https"}:
                    env.setdefault(f"{scheme.upper()}_PROXY", proxy)
            existing_np = env.get("NO_PROXY") or env.get("no_proxy") or ""
            env["NO_PROXY"] = ",".join(filter(None, (existing_np, "localhost", "127.0.0.1", "::1")))
        env.setdefault("PYTHONIOENCODING", "utf-8")
        env.setdefault("PYTHONUTF8", "1")
        pkg_root = str(pathlib.Path(__file__).resolve().parents[1])
        existing_py = env.get("PYTHONPATH") or ""
        if pkg_root not in existing_py.split(os.pathsep):
            env["PYTHONPATH"] = os.pathsep.join(filter(None, (pkg_root, existing_py)))
        return env

    def _run_once(
        self,
        request: TurnRequest,
        env: dict[str, str],
        on_progress: Callable[[dict[str, Any]], None] | None,
        started: float,
        *,
        session_id: str | None,
        prompt: str,
        attempt: int = 1,
    ) -> tuple[TurnResult, str, int]:
        backend, command, stream_mode = self._resolve_backend(session_id, env.get("PATH"))
        effective_request = TurnRequest(
            run_id=request.run_id,
            hub_id=request.hub_id,
            purpose=request.purpose,
            prompt=prompt,
            session_id=session_id,
            workdir=request.workdir,
            timeout_seconds=request.timeout_seconds,
            route=request.route,
            context=request.context,
            fallback_prompt=request.fallback_prompt,
            event_log=request.event_log,
        )
        stdin_bytes = self._build_stdin(backend, stream_mode, effective_request)
        tool_steps: list[dict[str, Any]] = []
        thoughts: list[str] = []
        tool_started_live = False
        event_log_path = prepare_attempt_event_log(request.event_log, attempt)
        with popen_quiet(
            command,
            cwd=request.workdir,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as proc:
            progress: dict[str, Any] = {
                "phase": "waiting_model",
                "pid": proc.pid,
                "process_created_at": process_created_at(proc.pid),
                "tool_calls": 0,
                "text_chars": 0,
                "last_tool": None,
                "thinking_excerpt": "",
                "tool_steps": [],
                "effective_model": None,
                "effective_effort": None,
                "session_id": session_id,
                "backend": backend,
            }
            if on_progress:
                on_progress(dict(progress))

            lines: list[str] = []
            stderr_chunks: list[str] = []
            log_stream = event_log_path.open("wb", buffering=0) if event_log_path else None
            try:
                def _read_stderr() -> None:
                    for raw in proc.stderr or ():
                        stderr_chunks.append(raw.decode("utf-8", "replace"))

                def _read_stdout() -> None:
                    nonlocal tool_started_live
                    seen_tools: set[int] = set()
                    for raw in proc.stdout or ():
                        if log_stream:
                            log_stream.write(raw)
                        text = raw.decode("utf-8", "replace").rstrip("\r\n")
                        if not text:
                            continue
                        lines.append(text)
                        try:
                            event = json.loads(text)
                        except ValueError:
                            continue
                        if not isinstance(event, dict):
                            continue
                        agy_event = str(event.get("event") or "").lower()
                        if agy_event:
                            sid = event.get("conversation_id")
                            if agy_event == "init":
                                init_body = event.get("init") or {}
                                if isinstance(init_body, dict):
                                    sid = init_body.get("conversation_id") or sid
                                init_model = (init_body.get("model") if isinstance(init_body, dict) else None) or event.get("model")
                                init_effort = (
                                    (init_body.get("effort") or init_body.get("reasoning_effort"))
                                    if isinstance(init_body, dict)
                                    else None
                                ) or event.get("effort") or event.get("reasoning_effort")
                                progress["effective_model"], progress["effective_effort"] = _apply_model_and_effort(
                                    progress.get("effective_model"),
                                    progress.get("effective_effort"),
                                    init_model,
                                    init_effort,
                                )
                            elif agy_event == "step_update":
                                su = event.get("step_update") or {}
                                if isinstance(su, dict):
                                    sid = su.get("conversation_id") or sid
                                    progress["effective_model"], progress["effective_effort"] = _apply_model_and_effort(
                                        progress.get("effective_model"),
                                        progress.get("effective_effort"),
                                        su.get("model"),
                                        su.get("effort") or su.get("reasoning_effort"),
                                    )
                                    st = str(su.get("step_type") or "").lower()
                                    state = str(su.get("state") or "").upper()
                                    idx = su.get("step_index")
                                    if st == "tool":
                                        tool_started_live = True
                                        info = su.get("tool_info") if isinstance(su.get("tool_info"), dict) else {}
                                        tname = str(su.get("tool_name") or info.get("name") or progress["last_tool"] or "agy-tool")
                                        target = extract_tool_target(info.get("input") or info.get("args") or info)
                                        if isinstance(idx, int) and idx not in seen_tools:
                                            seen_tools.add(idx)
                                            progress["tool_calls"] += 1
                                        progress["last_tool"] = tname
                                        if state in {"DONE", "ERROR"}:
                                            has_err = state == "ERROR" or bool(info.get("error"))
                                            append_tool_step(tool_steps, tname, target=target, status="error" if has_err else "completed")
                                            progress["phase"] = "waiting_model"
                                        else:
                                            append_tool_step(tool_steps, tname, target=target, status="running")
                                            progress["phase"] = "waiting_tool"
                                    elif st in {"thought", "thinking", "reasoning"}:
                                        tchunk = su.get("thinking_delta") or su.get("thought") or su.get("text_delta") or su.get("text")
                                        if isinstance(tchunk, str) and tchunk:
                                            thoughts.append(tchunk)
                                            if len(thoughts) > 40:
                                                thoughts[:] = ["".join(thoughts)[-2000:]]
                                            progress["thinking_excerpt"] = clip_thinking("".join(thoughts))
                                        progress["phase"] = "waiting_model"
                                    elif st == "agent_response":
                                        progress["phase"] = "waiting_model"
                                        delta = su.get("text_delta")
                                        if isinstance(delta, str):
                                            progress["text_chars"] += len(delta)
                                    tchunk = su.get("thinking_delta") or su.get("thought")
                                    if st not in {"thought", "thinking", "reasoning"} and isinstance(tchunk, str) and tchunk:
                                        thoughts.append(tchunk)
                                        progress["thinking_excerpt"] = clip_thinking("".join(thoughts[-20:]))
                            elif agy_event == "result":
                                res = event.get("result") or {}
                                if isinstance(res, dict):
                                    sid = res.get("conversation_id") or sid
                                    final_model = res.get("model") or event.get("model")
                                    final_effort = (
                                        res.get("effort")
                                        or res.get("reasoning_effort")
                                        or event.get("effort")
                                        or event.get("reasoning_effort")
                                    )
                                    progress["effective_model"], progress["effective_effort"] = _apply_model_and_effort(
                                        progress.get("effective_model"),
                                        progress.get("effective_effort"),
                                        final_model,
                                        final_effort,
                                    )
                            if sid:
                                progress["session_id"] = sid
                        else:
                            kind = str(event.get("type") or "").lower()
                            sid = event.get("conversation_id") or event.get("session_id") or event.get("sessionId")
                            if sid:
                                progress["session_id"] = sid
                            progress["effective_model"], progress["effective_effort"] = _apply_model_and_effort(
                                progress.get("effective_model"),
                                progress.get("effective_effort"),
                                event.get("model"),
                                event.get("effort") or event.get("reasoning_effort"),
                            )
                            if kind == "tool_call":
                                tool_started_live = True
                                progress["phase"] = "waiting_tool"
                                progress["tool_calls"] += 1
                                tname = str(event.get("tool") or "antigravity-tool")
                                progress["last_tool"] = tname
                                append_tool_step(tool_steps, tname, target=extract_tool_target(event.get("input") or event.get("args")), status="running")
                            elif kind == "tool_result":
                                tool_started_live = True
                                tname = str(event.get("tool") or progress["last_tool"] or "antigravity-tool")
                                st_val = str(event.get("status") or "completed")
                                append_tool_step(tool_steps, tname, status="error" if st_val.lower() == "error" else "completed")
                                progress["phase"] = "waiting_model"
                            elif kind in {"thought", "thinking"}:
                                tchunk = event.get("text") or event.get("thought") or event.get("thinking")
                                if isinstance(tchunk, str) and tchunk:
                                    thoughts.append(tchunk)
                                    progress["thinking_excerpt"] = clip_thinking("".join(thoughts[-20:]))
                                progress["phase"] = "waiting_model"
                            elif kind == "text":
                                progress["text_chars"] += len(str(event.get("text") or ""))
                        progress["tool_steps"] = [dict(s) for s in tool_steps]
                        progress["elapsed_ms"] = int((time.monotonic() - started) * 1000)
                        if on_progress:
                            on_progress(dict(progress))

                threads = [
                    threading.Thread(target=_read_stdout, daemon=True),
                    threading.Thread(target=_read_stderr, daemon=True),
                ]
                for t in threads:
                    t.start()
                if proc.stdin is not None:
                    try:
                        proc.stdin.write(stdin_bytes)
                    except (BrokenPipeError, OSError):
                        pass
                    finally:
                        try:
                            proc.stdin.close()
                        except OSError:
                            pass
                timed_out = False
                try:
                    proc.wait(timeout=request.timeout_seconds)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    _kill_tree(proc)
                    try:
                        proc.wait(timeout=10)
                    except subprocess.SubprocessError:
                        pass
                for t in threads:
                    t.join(timeout=5)
            finally:
                if log_stream:
                    log_stream.close()

            stdout = "\n".join(lines)
            stderr = "".join(stderr_chunks)[-4000:]
            result = parse_antigravity_events(stdout)
            result.stderr = stderr
            result.session_id = result.session_id or session_id
            result.elapsed_ms = int((time.monotonic() - started) * 1000)
            if not result.effective_model and progress.get("effective_model"):
                result.effective_model = progress["effective_model"]
            if not result.effective_effort and progress.get("effective_effort"):
                result.effective_effort = progress["effective_effort"]
            if not result.thinking_excerpt and progress.get("thinking_excerpt"):
                result.thinking_excerpt = progress["thinking_excerpt"]
            if not result.tool_steps and tool_steps:
                result.tool_steps = [dict(s) for s in tool_steps]
            result.tool_started = bool(
                result.tool_started or tool_started_live or result.tool_results or result.tool_steps
            )
            if timed_out or proc.returncode or not result.ok:
                result.ok = False
                result.failure_kind = "timeout" if timed_out else "process"
                if timed_out:
                    result.error = f"antigravity timed out after {request.timeout_seconds}s"
                elif not result.error:
                    tail = stderr.strip().splitlines()
                    result.error = tail[-1] if tail else "antigravity exited without a response"
            return result, backend, progress["text_chars"]

    def run(
        self,
        request: TurnRequest,
        on_progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> TurnResult:
        pathlib.Path(request.workdir).mkdir(parents=True, exist_ok=True)
        env = self._build_env()
        lock = session_lock(f"antigravity:{request.session_id}") if request.session_id else None
        if lock is not None and not lock.acquire(blocking=False):
            return TurnResult(
                ok=False,
                session_id=request.session_id,
                failure_kind="busy",
                error="antigravity session already in use",
            )
        started = time.monotonic()
        try:
            result, backend, text_chars = self._run_once(
                request,
                env,
                on_progress,
                started,
                session_id=request.session_id,
                prompt=request.prompt,
                attempt=1,
            )
            if (
                request.session_id
                and not result.ok
                and result.failure_kind != "timeout"
                and is_session_unusable_error(f"{result.error or ''}\n{result.stderr or ''}\n{result.final_text or ''}")
            ):
                if has_tool_activity(result):
                    result.notes.append(
                        "skipped automatic antigravity session-recovery replay because tool activity had already started; "
                        "inspect in-flight actions and workspace artifacts before retrying"
                    )
                else:
                    prior_err = (result.error or result.stderr or "")[:160]
                    fresh, backend, text_chars = self._run_once(
                        request,
                        env,
                        on_progress,
                        started,
                        session_id=None,
                        prompt=request.fallback_prompt or request.prompt,
                        attempt=2,
                    )
                    fresh.session_replaced = True
                    fresh.notes.append(
                        f"saved antigravity conversation {request.session_id} was unusable ({prior_err}); "
                        "rebuilt fresh conversation with structured recovery snapshot"
                    )
                    result = fresh
            if on_progress:
                on_progress({
                    "phase": "finished",
                    "elapsed_ms": result.elapsed_ms,
                    "session_id": result.session_id,
                    "tool_calls": len(result.tool_results),
                    "text_chars": text_chars,
                    "thinking_excerpt": result.thinking_excerpt,
                    "tool_steps": list(result.tool_steps),
                    "effective_model": result.effective_model,
                    "effective_effort": result.effective_effort,
                    "backend": backend,
                })
            return result
        finally:
            if lock is not None:
                lock.release()
