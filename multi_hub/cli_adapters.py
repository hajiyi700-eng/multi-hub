"""Native, resumable CLI transports for Codex and Claude Code."""

from __future__ import annotations

import json
import os
import pathlib
import shutil
import subprocess
import time
import urllib.request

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
from .config import allowed_api_key_envs
from .proc import popen_quiet, process_created_at

_CODEX_TOOL_ITEM_TYPES = frozenset({
    "command_execution",
    "mcp_tool_call",
    "collab_tool_call",
    "file_change",
    "web_search",
})


def _claude_tool_events(event: dict, event_type: str) -> list[dict]:
    message = event.get("message") or {}
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return []
    return [part for part in content if isinstance(part, dict) and part.get("type") == event_type]


def _codex_reasoning_text(item: dict) -> str:
    if isinstance(item.get("text"), str) and item["text"].strip():
        return item["text"]
    summary = item.get("summary")
    if isinstance(summary, str) and summary.strip():
        return summary
    if isinstance(summary, list):
        parts = [
            (s.get("text") if isinstance(s, dict) else str(s))
            for s in summary
            if s
        ]
        return " ".join(p for p in parts if p)
    return ""


def parse_cli_events(cli: str, stdout: str) -> TurnResult:
    answer, session, error = "", None, None
    usage: dict = {}
    results: list[dict] = []
    tool_steps: list[dict] = []
    thoughts: list[str] = []
    effective_model: str | None = None
    effective_effort: str | None = None
    tool_started = False
    tool_names = {}
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        kind = event.get("type")
        if cli == "codex":
            if event.get("model"):
                effective_model = str(event["model"])
            resp_obj = event.get("response") if isinstance(event.get("response"), dict) else {}
            if resp_obj.get("model"):
                effective_model = str(resp_obj["model"])
            if event.get("reasoning_effort") or event.get("effort"):
                effective_effort = str(event.get("reasoning_effort") or event.get("effort"))
            if resp_obj.get("reasoning_effort") or resp_obj.get("effort"):
                effective_effort = str(resp_obj.get("reasoning_effort") or resp_obj.get("effort"))
            if kind == "thread.started":
                session = event.get("thread_id")
            elif kind == "turn.completed":
                values = event.get("usage") or {}
                if values:
                    cached = values.get("cached_input_tokens") or 0
                    cache_write = values.get("cache_write_input_tokens") or 0
                    usage = {
                        "source": "provider",
                        "input_tokens": max(0, (values.get("input_tokens") or 0) - cached),
                        "cache_read_tokens": cached,
                        "cache_write_tokens": cache_write,
                        "output_tokens": values.get("output_tokens") or 0,
                    }
                    if isinstance(values.get("reasoning_output_tokens"), int):
                        usage["thinking_tokens"] = values["reasoning_output_tokens"]
            elif kind == "turn.failed":
                error = (event.get("error") or {}).get("message") or "Codex turn failed"
            elif kind in {"item.started", "item.updated"}:
                item = event.get("item") or {}
                item_type = item.get("type")
                if item.get("model"):
                    effective_model = str(item["model"])
                if item_type in _CODEX_TOOL_ITEM_TYPES:
                    tool_started = True
                    if kind == "item.started" or not tool_steps:
                        tname = str(item.get("tool") or item_type)
                        target = extract_tool_target(item.get("command") or item.get("arguments") or item)
                        append_tool_step(tool_steps, tname, target=target, status="running")
            elif kind == "item.completed":
                item = event.get("item") or {}
                item_type = item.get("type")
                if item.get("model"):
                    effective_model = str(item["model"])
                if item_type == "agent_message":
                    answer = item.get("text") or answer
                elif item_type in {"reasoning", "thought"}:
                    txt = _codex_reasoning_text(item)
                    if txt:
                        thoughts.append(txt)
                elif item_type in _CODEX_TOOL_ITEM_TYPES:
                    tool_started = True
                    success = item.get("status") == "completed" and item.get("exit_code", 0) == 0
                    tname = str(item.get("tool") or item_type)
                    target = extract_tool_target(item.get("command") or item.get("arguments") or item)
                    results.append({"tool": tname, "status": "completed" if success else "error"})
                    append_tool_step(tool_steps, tname, target=target, status="completed" if success else "error")
        else:
            session = event.get("session_id") or session
            if event.get("model"):
                effective_model = str(event["model"])
            if event.get("reasoning_effort") or event.get("effort"):
                effective_effort = str(event.get("reasoning_effort") or event.get("effort"))
            if kind == "result":
                answer = event.get("result") or answer
                if event.get("is_error") or event.get("subtype", "success") != "success":
                    error = answer or event.get("subtype") or "Claude Code turn failed"
                values = event.get("usage") or {}
                if values:
                    usage = {"source": "provider", "input_tokens": values.get("input_tokens") or 0,
                             "cache_read_tokens": values.get("cache_read_input_tokens") or 0,
                             "cache_write_tokens": values.get("cache_creation_input_tokens") or 0,
                             "output_tokens": values.get("output_tokens") or 0}
            elif kind == "assistant":
                msg = event.get("message") or {}
                if isinstance(msg, dict) and msg.get("model"):
                    effective_model = str(msg["model"])
                for part in _claude_tool_events(event, "thinking"):
                    txt = part.get("thinking") or part.get("text")
                    if isinstance(txt, str) and txt.strip():
                        thoughts.append(txt)
                for part in _claude_tool_events(event, "tool_use"):
                    tool_started = True
                    tname = str(part.get("name") or "claude-tool")
                    tool_names[part.get("id")] = tname
                    append_tool_step(tool_steps, tname, target=extract_tool_target(part.get("input")), status="running")
            elif kind == "user":
                for part in _claude_tool_events(event, "tool_result"):
                    tool_started = True
                    tname = tool_names.get(part.get("tool_use_id"), "claude-tool")
                    st = "error" if part.get("is_error") else "completed"
                    results.append({"tool": tname, "status": st})
                    append_tool_step(tool_steps, tname, status=st)
    return TurnResult(
        ok=bool(answer) and not error,
        final_text=answer,
        session_id=session,
        usage=usage,
        tool_results=results,
        error=error,
        effective_model=effective_model,
        effective_effort=effective_effort,
        thinking_excerpt=clip_thinking(" ".join(thoughts)),
        tool_steps=tool_steps,
        tool_started=tool_started or bool(results) or bool(tool_steps),
    )


def _resolve_cli_binary(cli: str, settings: dict) -> str | None:
    configured = (settings or {}).get("bin")
    if configured and pathlib.Path(configured).is_file():
        return str(pathlib.Path(configured))
    found = shutil.which(cli)
    if found:
        return found
    if os.name == "nt" and cli == "codex":
        windows_apps = pathlib.Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "WindowsApps"
        if windows_apps.is_dir():
            candidates = sorted(
                windows_apps.glob("OpenAI.Codex_*/app/resources/codex.exe"),
                reverse=True,
            )
            for candidate in candidates:
                if candidate.is_file():
                    return str(candidate)
    return None


class NativeCliAdapter:
    def __init__(self, cli: str, route: dict, settings: dict, permission_mode: str):
        self.cli = cli
        self.route = route
        self.settings = settings
        self.permission_mode = permission_mode

    def command(self, session_id: str | None) -> list[str]:
        binary = _resolve_cli_binary(self.cli, self.settings)
        if not binary:
            raise AdapterError(f"{self.cli} executable is unavailable", kind="route_unavailable")
        model = self.route["model"]
        effort = self.route.get("reasoning")
        profile = self.route.get("profile")
        if self.cli == "codex":
            args = [str(binary)]
            if profile:
                args += ["--profile", profile]
            args.append("exec")
            if session_id:
                args.append("resume")
            else:
                args += ["--color", "never"]
            args += ["--json", "--skip-git-repo-check",
                     "-c", f"sandbox_mode={json.dumps(self.permission_mode)}",
                     "-c", 'approval_policy="never"']
            if model != "default":
                args += ["--model", model]
            if effort:
                args += ["-c", f"model_reasoning_effort={json.dumps(effort)}"]
            if session_id:
                args.append(session_id)
            return args + ["-"]

        args = [str(binary), "--print", "--output-format", "stream-json", "--verbose", "--permission-prompts", "none"]
        mode = {"read-only": "dontAsk", "workspace-write": "acceptEdits", "danger-full-access": "bypassPermissions"}
        args += ["--permission-mode", mode[self.permission_mode]]
        if self.permission_mode == "read-only":
            args += ["--tools", "Read,Glob,Grep"]
        if model != "default":
            args += ["--model", model]
        if effort:
            args += ["--effort", effort]
        if self.route.get("settings_file"):
            args += ["--settings", self.route["settings_file"]]
        if session_id:
            args += ["--resume", session_id]
        return args

    def _logged_run(self, command, request, env, on_progress, started, *, prompt: str, session_id: str | None, attempt: int = 1):
        """Keep the provider's event stream on disk while the local CLI is alive."""
        log = prepare_attempt_event_log(request.event_log, attempt)
        stderr_path = log.with_suffix(".stderr.log")
        tool_steps: list[dict] = []
        thoughts: list[str] = []
        claude_tool_names: dict = {}
        with log.open("wb") as output, stderr_path.open("wb") as diagnostics:
            with popen_quiet(command, cwd=request.workdir, env=env, stdin=subprocess.PIPE,
                             stdout=output, stderr=diagnostics) as process:
                status = {"phase": "waiting_model", "pid": process.pid,
                          "process_created_at": process_created_at(process.pid), "tool_calls": 0,
                          "last_tool": None, "thinking_excerpt": "", "tool_steps": [],
                          "effective_model": None, "effective_effort": None,
                          "session_id": session_id}
                if on_progress:
                    on_progress(dict(status))
                try:
                    process.stdin.write(prompt.encode("utf-8"))
                except BrokenPipeError:
                    pass
                finally:
                    process.stdin.close()
                with log.open("rb") as stream:
                    partial = b""
                    while process.poll() is None:
                        delta = stream.read()
                        if delta:
                            parts = (partial + delta).split(b"\n")
                            partial = parts.pop()
                            for part in parts:
                                try:
                                    event = json.loads(part)
                                except ValueError:
                                    continue
                                if not isinstance(event, dict):
                                    continue
                                kind = event.get("type")
                                item = event.get("item") if isinstance(event.get("item"), dict) else {}
                                item_kind = item.get("type")
                                status["session_id"] = event.get("session_id") or event.get("thread_id") or status["session_id"]
                                if event.get("model"):
                                    status["effective_model"] = str(event["model"])
                                if event.get("reasoning_effort") or event.get("effort"):
                                    status["effective_effort"] = str(event.get("reasoning_effort") or event.get("effort"))
                                if kind in {"item.started", "item.updated"} and item_kind in _CODEX_TOOL_ITEM_TYPES:
                                    status["phase"] = "waiting_tool"
                                    tname = str(item.get("tool") or item_kind)
                                    status["last_tool"] = tname
                                    if kind == "item.started":
                                        status["tool_calls"] += 1
                                        append_tool_step(tool_steps, tname, target=extract_tool_target(item.get("command") or item.get("arguments") or item), status="running")
                                elif kind == "item.completed" and item_kind in _CODEX_TOOL_ITEM_TYPES:
                                    tname = str(item.get("tool") or item_kind)
                                    ok = item.get("status") == "completed" and item.get("exit_code", 0) == 0
                                    append_tool_step(tool_steps, tname, status="completed" if ok else "error")
                                    status["phase"] = "waiting_model"
                                elif kind in {"item.completed", "item.updated"} and item_kind in {"reasoning", "thought"}:
                                    txt = _codex_reasoning_text(item)
                                    if txt:
                                        thoughts.append(txt)
                                        status["thinking_excerpt"] = clip_thinking(" ".join(thoughts[-8:]))
                                    status["phase"] = "waiting_model"
                                elif self.cli == "claude" and kind == "assistant":
                                    msg = event.get("message") if isinstance(event.get("message"), dict) else {}
                                    if msg.get("model"):
                                        status["effective_model"] = str(msg["model"])
                                    for part_th in _claude_tool_events(event, "thinking"):
                                        txt = part_th.get("thinking") or part_th.get("text")
                                        if isinstance(txt, str) and txt.strip():
                                            thoughts.append(txt)
                                            status["thinking_excerpt"] = clip_thinking(" ".join(thoughts[-8:]))
                                    calls = _claude_tool_events(event, "tool_use")
                                    if calls:
                                        status["phase"] = "waiting_tool"
                                        status["tool_calls"] += len(calls)
                                        for call in calls:
                                            tname = str(call.get("name") or "claude-tool")
                                            claude_tool_names[call.get("id")] = tname
                                            status["last_tool"] = tname
                                            append_tool_step(tool_steps, tname, target=extract_tool_target(call.get("input")), status="running")
                                    else:
                                        status["phase"] = "waiting_model"
                                elif self.cli == "claude" and kind == "user":
                                    for part_res in _claude_tool_events(event, "tool_result"):
                                        tname = claude_tool_names.get(part_res.get("tool_use_id"), "claude-tool")
                                        append_tool_step(tool_steps, tname, status="error" if part_res.get("is_error") else "completed")
                                    status["phase"] = "waiting_model"
                                elif kind in {"item.completed", "assistant", "user", "turn.started"}:
                                    status["phase"] = "waiting_model"
                            status["tool_steps"] = [dict(s) for s in tool_steps]
                            status["elapsed_ms"] = int((time.monotonic() - started) * 1000)
                            if on_progress:
                                on_progress(dict(status))
                        try:
                            process.wait(timeout=0.75)
                        except subprocess.TimeoutExpired:
                            pass
                return process.returncode

    def _run_once(
        self,
        request: TurnRequest,
        env: dict[str, str],
        on_progress,
        started: float,
        *,
        session_id: str | None,
        prompt: str,
        attempt: int = 1,
    ) -> TurnResult:
        from .local_tools import claude_workspace_commands

        command = self.command(session_id)
        if self.cli == "claude" and self.permission_mode == "workspace-write":
            command.extend(["--allowedTools", *claude_workspace_commands(env["PATH"])])
        if request.timeout_seconds is None and request.event_log:
            code = self._logged_run(command, request, env, on_progress, started, prompt=prompt, session_id=session_id, attempt=attempt)
            stdout = request.event_log.read_text(encoding="utf-8", errors="replace")
            diagnostics = request.event_log.with_suffix(".stderr.log").read_text(encoding="utf-8", errors="replace")
            result = parse_cli_events(self.cli, stdout)
            result.stderr = diagnostics[-4000:]
            result.session_id = result.session_id or session_id
            result.elapsed_ms = int((time.monotonic() - started) * 1000)
            if code or not result.ok:
                result.ok = False
                result.failure_kind = "process"
                result.error = result.error or (result.stderr.strip().splitlines() or [f"{self.cli} returned no response"])[-1]
            return result
        with popen_quiet(command, cwd=request.workdir, env=env, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            if on_progress:
                on_progress({"phase": "waiting_model", "pid": process.pid, "session_id": session_id,
                             "process_created_at": process_created_at(process.pid)})
            timed_out = False
            try:
                stdout, stderr = process.communicate(prompt.encode("utf-8"), timeout=request.timeout_seconds)
            except subprocess.TimeoutExpired:
                timed_out = True
                _kill_tree(process)
                stdout, stderr = process.communicate()
            result = parse_cli_events(self.cli, stdout.decode("utf-8", "replace"))
            result.stderr = stderr.decode("utf-8", "replace")[-4000:]
            result.session_id = result.session_id or session_id
            result.elapsed_ms = int((time.monotonic() - started) * 1000)
            if timed_out or process.returncode or not result.ok:
                result.ok = False
                result.failure_kind = "timeout" if timed_out else "process"
                diagnostics = result.stderr.strip().splitlines()
                if timed_out:
                    result.error = f"{self.cli} timed out"
                elif not result.error:
                    result.error = diagnostics[-1] if diagnostics else f"{self.cli} exited without a response"
            return result

    def run(self, request: TurnRequest, on_progress=None) -> TurnResult:
        pathlib.Path(request.workdir).mkdir(parents=True, exist_ok=True)
        env = provider_environment(self.route, self.settings)
        if self.cli == "codex" and self.settings.get("home"):
            env["CODEX_HOME"] = str(pathlib.Path(self.settings["home"]).expanduser().resolve())
        if self.cli == "claude":
            env.pop("CLAUDECODE", None)
            env.pop("CLAUDE_CODE_ENTRYPOINT", None)
        if self.cli == "codex" and self.settings.get("standalone") and self.settings.get("bin"):
            for name in ("CODEX_WINDOWS_REGISTERED_CORE", "CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY",
                         "CODEX_APP_RUNTIME_CLI_PATH", "CODEX_APP_TOOLS_PIPE_PATH",
                         "CODEX_TASK_WORKSPACE_VERIFYING_IDENTITY", "CODEX_INTERNAL_ORIGINATOR_OVERRIDE"):
                env.pop(name, None)
        from .local_tools import tool_path

        env["PATH"] = tool_path(self.settings, env.get("PATH"))
        if os.name == "nt" and self.route.get("windows_proxy"):
            for scheme, proxy in urllib.request.getproxies_registry().items():
                if scheme in {"http", "https"}:
                    env.setdefault(f"{scheme.upper()}_PROXY", proxy)
            existing = env.get("NO_PROXY") or env.get("no_proxy") or ""
            env["NO_PROXY"] = ",".join(filter(None, (existing, "localhost", "127.0.0.1", "::1")))
        if self.cli == "claude" and self.route.get("base_url"):
            key_names = sorted(allowed_api_key_envs(self.route))
            key = next((env[name] for name in key_names if env.get(name)), None)
            if not key:
                raise AdapterError(f"missing route credential ({', '.join(key_names) or 'api_key_env'})",
                                   kind="route_unavailable")
            # An explicit gateway owns routing for this subprocess, including
            # when the user's normal Claude settings select a cloud provider.
            for name in (
                "ANTHROPIC_API_KEY",
                "CLAUDE_CODE_OAUTH_TOKEN",
                "CLAUDE_CODE_USE_ANTHROPIC_GOOGLE_CLOUD",
                "CLAUDE_CODE_USE_BEDROCK",
                "CLAUDE_CODE_USE_FOUNDRY",
                "CLAUDE_CODE_USE_MANTLE",
                "CLAUDE_CODE_USE_VERTEX",
            ):
                env.pop(name, None)
            route_headers = (self.route.get("extra_env") or {}).get("ANTHROPIC_CUSTOM_HEADERS")
            if route_headers is None:
                env.pop("ANTHROPIC_CUSTOM_HEADERS", None)
            env["CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST"] = "1"
            env["ANTHROPIC_AUTH_TOKEN"] = key
            env["ANTHROPIC_BASE_URL"] = self.route["base_url"]
            for role in ("OPUS", "SONNET", "HAIKU"):
                env[f"ANTHROPIC_DEFAULT_{role}_MODEL"] = self.route["model"]
            env["CLAUDE_CODE_SUBAGENT_MODEL"] = self.route["model"]
        lock = session_lock(f"{self.cli}:{request.session_id}") if request.session_id else None
        if lock is not None and not lock.acquire(blocking=False):
            return TurnResult(ok=False, session_id=request.session_id, failure_kind="busy", error="session already in use")
        started = time.monotonic()
        try:
            result = self._run_once(
                request, env, on_progress, started,
                session_id=request.session_id, prompt=request.prompt, attempt=1,
            )
            if (
                request.session_id
                and not result.ok
                and result.failure_kind != "timeout"
                and is_session_unusable_error(f"{result.error or ''}\n{result.stderr or ''}\n{result.final_text or ''}")
            ):
                if has_tool_activity(result):
                    result.notes.append(
                        f"skipped automatic {self.cli} session-recovery replay because tool activity had already started; "
                        "inspect in-flight actions and workspace artifacts before retrying"
                    )
                else:
                    prior_err = (result.error or result.stderr or "")[:160]
                    fresh = self._run_once(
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
                        f"saved {self.cli} session {request.session_id} was unusable ({prior_err}); "
                        "rebuilt fresh session with structured recovery snapshot"
                    )
                    result = fresh
            if on_progress:
                on_progress({
                    "phase": "finished",
                    "elapsed_ms": result.elapsed_ms,
                    "session_id": result.session_id,
                    "tool_calls": len(result.tool_results),
                    "thinking_excerpt": result.thinking_excerpt,
                    "tool_steps": list(result.tool_steps),
                    "effective_model": result.effective_model,
                    "effective_effort": result.effective_effort,
                })
            return result
        finally:
            if lock is not None:
                lock.release()


def preflight_cli(cli: str, config: dict, route: dict | None = None) -> dict:
    """Inspect local binary and credential availability for codex / claude CLI."""
    settings = dict(config.get(cli) or {})
    binary = _resolve_cli_binary(cli, settings)
    missing: list[str] = []
    if not binary:
        missing.append(f"未在 PATH 找到 {cli} 可执行文件（可在 config.json 设置 {cli}.bin）")
    if cli == "claude" and route and route.get("base_url"):
        key_names = sorted(allowed_api_key_envs(route))
        env = provider_environment(route, settings)
        if not any(env.get(name) for name in key_names):
            missing.append(f"缺少线路凭据（{', '.join(key_names) or 'api_key_env'}）")
    if cli == "claude" and route and route.get("settings_file"):
        settings_path = pathlib.Path(str(route["settings_file"]))
        if not settings_path.is_file():
            missing.append(f"缺少配置文件 {settings_path}")
    return {
        "adapter": cli,
        "available": not missing,
        "backend": f"{cli}-cli",
        "bin": binary,
        "standalone": bool(settings.get("standalone")) if cli == "codex" else None,
        "missing": missing,
    }


class CodexAdapter(NativeCliAdapter):
    def __init__(self, route: dict, settings: dict, permission_mode: str):
        super().__init__("codex", route, settings, permission_mode)


class ClaudeAdapter(NativeCliAdapter):
    def __init__(self, route: dict, settings: dict, permission_mode: str):
        super().__init__("claude", route, settings, permission_mode)
