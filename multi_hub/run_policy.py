"""Run-level controls shared by the Hub and its dispatch bridge."""

from __future__ import annotations


def adaptive(run: dict) -> bool:
    return (run.get("limits") or {}).get("execution_policy") == "adaptive"


def turn_timeout(run: dict) -> float | None:
    limits = run.get("limits") or {}
    if adaptive(run):
        cap = limits.get("adaptive_turn_timeout_seconds")
        return float(cap) if cap else None
    return float(limits.get("turn_timeout_seconds") or 240)


def round_cap(run: dict) -> int | None:
    limits = run.get("limits") or {}
    if adaptive(run):
        cap = limits.get("adaptive_max_hub_rounds")
        if limits.get("max_hub_rounds_explicit"):
            cap = limits.get("max_hub_rounds")
        return int(cap) if cap else None
    return int(limits.get("max_hub_rounds") or 4)


def adms_limits(run: dict) -> dict:
    limits = run.get("limits") or {}
    if adaptive(run):
        cap_calls = limits.get("adaptive_max_tool_calls")
        return {
            "timeout_seconds": None,
            "checker_timeout_seconds": None,
            "stall_action": "warn",
            "max_tool_calls": int(cap_calls) if cap_calls else None,
        }
    return {"timeout_seconds": int(limits.get("execution_wait_seconds") or 1800)}
