"""Isolated subprocess worker for the Antigravity Python SDK backend.

Invoked as ``python -B -m multi_hub.antigravity_worker`` by ``AntigravityAdapter``.
Reads a JSON payload from stdin and emits normalized JSONL events to stdout so the
parent scheduler can monitor progress, persist ``events.jsonl`` for crash recovery,
and cleanly terminate the process tree on operator interrupt or timeout.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any


def _emit(event: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(event, ensure_ascii=False) + "\n")
    sys.stdout.flush()


async def _run_sdk(payload: dict[str, Any]) -> int:
    try:
        from google.antigravity import Agent, CapabilitiesConfig, LocalAgentConfig
    except ImportError as exc:
        _emit({"type": "error", "message": f"google-antigravity SDK is not installed: {exc}"})
        return 2

    prompt = str(payload.get("prompt") or "")
    workdir = payload.get("workdir")
    permission_mode = str(payload.get("permission_mode") or "workspace-write")
    model = payload.get("model")
    system_instructions = str(
        payload.get("system_instructions")
        or "Follow the user's structured JSON contract strictly and stay within the assigned workspace."
    )

    cfg_kwargs: dict[str, Any] = {"system_instructions": system_instructions}
    if permission_mode != "read-only":
        cfg_kwargs["capabilities"] = CapabilitiesConfig()
    if workdir:
        # Pass working_directory only when supported by the installed SDK signature.
        try:
            import inspect

            sig = inspect.signature(LocalAgentConfig)
            if "working_directory" in sig.parameters:
                cfg_kwargs["working_directory"] = workdir
            elif "cwd" in sig.parameters:
                cfg_kwargs["cwd"] = workdir
            if model and model != "default" and "model" in sig.parameters:
                cfg_kwargs["model"] = model
        except (TypeError, ValueError):
            pass

    config = LocalAgentConfig(**cfg_kwargs)
    chunks: list[str] = []
    session_id = payload.get("session_id")
    async with Agent(config) as agent:
        agent_sid = getattr(agent, "session_id", None) or getattr(agent, "id", None) or session_id
        if agent_sid:
            _emit({"type": "session", "session_id": str(agent_sid)})
        response = await agent.chat(prompt)

        async def _drain_thoughts() -> None:
            thoughts = getattr(response, "thoughts", None)
            if thoughts is None:
                return
            try:
                async for thought in thoughts:
                    _emit({"type": "thought", "text": str(thought)})
            except Exception:
                pass

        async def _drain_tools() -> None:
            tool_calls = getattr(response, "tool_calls", None)
            if tool_calls is None:
                return
            try:
                async for call in tool_calls:
                    name = getattr(call, "name", None) or "antigravity-tool"
                    _emit({"type": "tool_call", "tool": str(name)})
                    _emit({"type": "tool_result", "tool": str(name), "status": "completed"})
            except Exception:
                pass

        async def _drain_tokens() -> None:
            async for token in response:
                text = str(token)
                chunks.append(text)
                _emit({"type": "text", "text": text})

        await asyncio.gather(_drain_tokens(), _drain_thoughts(), _drain_tools())
        usage = getattr(response, "usage", None)
        if isinstance(usage, dict):
            _emit({"type": "usage", "usage": usage})
    _emit({"type": "final", "text": "".join(chunks), "session_id": agent_sid})
    return 0


def main() -> int:
    raw = sys.stdin.read()
    try:
        payload = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError as exc:
        _emit({"type": "error", "message": f"invalid worker payload: {exc}"})
        return 2
    try:
        return asyncio.run(_run_sdk(payload))
    except Exception as exc:
        _emit({"type": "error", "message": f"antigravity worker failed: {exc}"})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
