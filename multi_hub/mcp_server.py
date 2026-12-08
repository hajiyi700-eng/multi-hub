"""Local stdio MCP server for orchestrating multi-hub from Antigravity.

Run as:
    python -B -m multi_hub.mcp_server --config ./config.json

Speaks newline-delimited JSON-RPC 2.0 over stdin/stdout and delegates all
stateful operations to the local multi-hub HTTP service using the machine's
``operator.token``. Diagnostics go strictly to stderr.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import sys
import urllib.parse
from typing import Any

from . import __version__
from .__main__ import Client, _pid_alive, _read_pid, read_operator_token, render_report_markdown
from .adapter_registry import preflight_all
from .adms_bridge import AdmsBridge
from .config import load_config, resolve_data_dir
from .proc import pid_matches as _pid_matches, run_quiet
from .store import Store

SUPPORTED_VERSIONS = {"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}
DEFAULT_VERSION = "2025-11-25"
PKG_ROOT = pathlib.Path(__file__).resolve().parents[1]
_PS_SAFE_ARG_RE = re.compile(r"^[A-Za-z0-9_./:\\-]+$")


def _ps_quote(arg: str) -> str:
    """Quote an argument safely for Windows PowerShell (single-quoted literal)."""
    if not arg:
        return "''"
    if _PS_SAFE_ARG_RE.match(arg):
        return arg
    return "'" + arg.replace("'", "''") + "'"


def _format_cli_command(parts: list[str], *, platform_name: str | None = None) -> tuple[str, str]:
    import shlex

    target = os.name if platform_name is None else platform_name
    if target == "nt":
        return " ".join(_ps_quote(part) for part in parts), "powershell"
    return " ".join(shlex.quote(part) for part in parts), "posix"


def _tool(
    name: str,
    description: str,
    properties: dict[str, Any],
    *,
    read_only: bool,
    required: tuple[str, ...] = (),
) -> dict[str, Any]:
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "additionalProperties": False,
            "required": list(required),
        },
        "annotations": {
            "readOnlyHint": read_only,
            "destructiveHint": False,
            "idempotentHint": read_only,
            "openWorldHint": not read_only,
        },
    }


TOOLS: list[dict[str, Any]] = [
    _tool(
        "hub_preflight",
        "Check local multi-hub daemon health, ADMS integrity, and readiness of every configured seat/sub adapter (dsh, codex, claude, antigravity, mock).",
        {},
        read_only=True,
    ),
    _tool(
        "hub_up",
        "Start or reuse the detached local multi-hub background daemon and return its PID, API URL, and browser board URL.",
        {"port": {"type": "integer", "description": "Optional HTTP port override"}},
        read_only=False,
    ),
    _tool(
        "hub_list",
        "List recent multi-hub collaboration runs with phase, pause state, profile and seat summaries.",
        {"limit": {"type": "integer", "minimum": 1, "maximum": 200}},
        read_only=True,
    ),
    _tool(
        "hub_create",
        "Create and start a new multi-hub branched collaboration run in a target project directory.",
        {
            "project_dir": {"type": "string", "description": "Absolute path to the existing task project directory"},
            "task": {"type": "string", "description": "Inline task body (provide either task or task_file)"},
            "task_file": {"type": "string", "description": "Absolute path to a UTF-8 task markdown/text file"},
            "title": {"type": "string"},
            "profile": {"type": "string", "description": "Configured profile (e.g. mock, official, hybrid, hybrid-agy, radeon)"},
            "goal": {"type": "string", "description": "Durable exploration objective"},
            "acceptance": {"type": "array", "items": {"type": "string"}},
            "constraints": {"type": "array", "items": {"type": "string"}},
            "preferences": {"type": "array", "items": {"type": "string"}},
            "hubs": {"type": "array", "items": {"type": "string"}, "description": "Seat IDs such as ['A','B','C','D']"},
            "seat_routes": {"type": "object", "description": "Map of seat ID -> route name or {route, reasoning}"},
            "sub_route": {
                "type": "string",
                "description": (
                    "Optional ADMS subagent model route (high reasoning): "
                    "official-flash-high (default, DeepSeek Flash via dsh), "
                    "antigravity-hydrogen (Gemini Hydrogen via agy CLI), or "
                    "codex-sol (Codex Sol via codex CLI). Omit to use profile default (DeepSeek Flash)."
                ),
            },
            "review_route": {"type": "object", "properties": {
                "route": {"type": "string", "enum": ["antigravity-neon", "codex-astra"]},
                "reasoning": {"type": "string"},
            }, "description": "Independent ADMS task reviewer. Defaults to AGY Neon high."},
            "branch_sub_routes": {"type": "object", "description": "Optional map of branch/scope ID -> sub route override"},
            "execution_policy": {"type": "string", "enum": ["adaptive", "fixed"]},
            "budget_max_total_tokens": {
                "type": "integer",
                "minimum": 1000,
                "description": "Hard token budget ceiling across the run (in branched mode covers hub+sub+checker; triggers 70% warn, 90% soft-pause, 100% stop).",
            },
            "budget_scope": {
                "type": "string",
                "enum": ["all_roles", "hub_only"],
                "description": "Whether budget_max_total_tokens counts all roles (default for branched) or hub turns only.",
            },
            "max_hub_rounds": {
                "type": "integer",
                "minimum": 1,
                "maximum": 20,
                "description": "Hard ceiling on rounds per hub seat (enforced even under adaptive policy as a safety cap).",
            },
            "adaptive_no_progress_rounds": {
                "type": "integer",
                "minimum": 1,
                "maximum": 20,
                "description": "Consecutive non-substantive exchange rounds before triggering soft-pause.",
            },
            "first_draft_deadline_seconds": {
                "type": "integer",
                "minimum": 10,
                "description": "Seconds to wait for initial drafts before opening exchange.",
            },
            "deliberation_mode": {
                "type": "string",
                "enum": ["standard", "fast_select"],
                "description": "standard: full explore->exchange->vote; fast_select: explore->at most 1 verification/challenge pass->vote.",
            },
            "blind_deliberation": {
                "type": "boolean",
                "description": "Anonymize seat identities and shuffle ballot candidate order per seat (default true in branched workflow).",
            },
            "idempotency_key": {"type": "string"},
        },
        read_only=False,
    ),
    _tool(
        "hub_status",
        "Inspect one run's live status: phase, pause state, seats, docket buckets (consensus/alternatives/attached_consensus/branches/pending/excluded), pending approval hash, delivery scopes, usage, and discussion.md path.",
        {"run_id": {"type": "string"}},
        required=("run_id",),
        read_only=True,
    ),
    _tool(
        "hub_report",
        "Fetch the full traceable markdown report for a run (optionally saving it to out_path).",
        {
            "run_id": {"type": "string"},
            "out_path": {"type": "string", "description": "Optional output file path to write the report"},
        },
        required=("run_id",),
        read_only=True,
    ),
    _tool(
        "hub_message",
        "Append an owner instruction, updated goal, acceptance criteria, or additional hard constraints to a run.",
        {
            "run_id": {"type": "string"},
            "text": {"type": "string"},
            "goal": {"type": "string"},
            "acceptance": {"type": "array", "items": {"type": "string"}},
            "constraints": {"type": "array", "items": {"type": "string"}},
        },
        required=("run_id", "text"),
        read_only=False,
    ),
    _tool(
        "hub_prepare_approval",
        "Validate a candidate branch-plan version and selected branches/alternatives, and prepare an owner-confirmation preview (board URL + exact CLI approve command). NEVER executes formal approval.",
        {
            "run_id": {"type": "string"},
            "plan_id": {"type": "string"},
            "version": {"type": "integer"},
            "plan_sha256": {"type": "string"},
            "branches": {"type": "array", "items": {"type": "string"}},
            "note": {"type": "string"},
        },
        required=("run_id", "plan_id", "version", "plan_sha256", "branches"),
        read_only=True,
    ),
    _tool(
        "hub_approve",
        "Prepare-only compatibility alias for hub_prepare_approval: validates plan_id, version, plan_sha256 and selected branches/alternatives and returns the owner confirmation preview + board URL + CLI approve command without signing off.",
        {
            "run_id": {"type": "string"},
            "plan_id": {"type": "string"},
            "version": {"type": "integer"},
            "plan_sha256": {"type": "string"},
            "branches": {"type": "array", "items": {"type": "string"}},
            "note": {"type": "string"},
        },
        required=("run_id", "plan_id", "version", "plan_sha256", "branches"),
        read_only=True,
    ),
    _tool(
        "hub_compare",
        "Optional read-only AB/BA order-swapped double-blind pairwise comparator for candidate branches (stage='docket' before approval, or stage='delivery' after branch execution). Advisory only: NEVER approves or selects a branch.",
        {
            "run_id": {"type": "string"},
            "stage": {
                "type": "string",
                "enum": ["docket", "delivery"],
                "description": "Comparison stage: 'docket' (before approval) or 'delivery' (after branch delivery).",
            },
            "candidates": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Optional subset of candidate branch/scope IDs to compare (max 6).",
            },
            "route": {
                "type": "string",
                "description": "Optional judge route name override.",
            },
        },
        required=("run_id",),
        read_only=True,
    ),
    _tool(
        "hub_retry_branch",
        "Retry a failed branch execution scope: pass task_id for one failed task, mode='retry_failed' for all failed tasks, mode='review_only' to re-run platform review and joint verifiers on existing artifacts, or mode='rerun_scope' to re-execute the scope workers.",
        {
            "run_id": {"type": "string"},
            "scope": {"type": "string"},
            "task_id": {"type": "string"},
            "mode": {"type": "string", "enum": ["task", "retry_failed", "review_only", "rerun_scope"]},
        },
        required=("run_id", "scope"),
        read_only=False,
    ),
    _tool(
        "hub_select_branch",
        "Record the owner's final delivery selection for a verified branch scope using its result_sha256.",
        {
            "run_id": {"type": "string"},
            "scope": {"type": "string"},
            "result_sha256": {"type": "string"},
        },
        required=("run_id", "scope", "result_sha256"),
        read_only=False,
    ),
    _tool(
        "hub_control",
        "Pause, resume, or cancel an active multi-hub run.",
        {
            "run_id": {"type": "string"},
            "action": {"type": "string", "enum": ["pause", "resume", "cancel"]},
        },
        required=("run_id", "action"),
        read_only=False,
    ),
    _tool(
        "hub_interrupt",
        "Interrupt an in-flight turn or dispatch, or put a failed/timed-out hub seat back into retry.",
        {
            "run_id": {"type": "string"},
            "target": {"type": "string", "enum": ["turn", "dispatch", "hub"]},
            "target_id": {"type": "string", "description": "turn_id, request_key, or hub_id"},
            "reason": {"type": "string"},
        },
        required=("run_id", "target", "target_id"),
        read_only=False,
    ),
]


class McpBridge:
    """Translates MCP tool calls into local multi-hub HTTP / CLI operations."""

    def __init__(
        self,
        *,
        config_path: pathlib.Path | None = None,
        data_dir: pathlib.Path | None = None,
        url_override: str | None = None,
        token_override: str | None = None,
    ):
        self.config_path = config_path
        self.data_dir_override = data_dir
        self.url_override = url_override
        self.token_override = token_override

    def _config(self) -> dict[str, Any]:
        if self.config_path and self.config_path.is_file():
            return load_config(self.config_path)
        for candidate in (PKG_ROOT / "config.json", PKG_ROOT / "config.example.json"):
            if candidate.is_file():
                return load_config(candidate)
        return load_config(None)

    def _data_dir(self, config: dict[str, Any]) -> pathlib.Path:
        if self.data_dir_override is not None:
            return self.data_dir_override.resolve()
        return resolve_data_dir(config)

    def _service_info(self, config: dict[str, Any]) -> dict[str, Any]:
        data_dir = self._data_dir(config)
        if self.url_override:
            return {"url": self.url_override.rstrip("/"), "running": True, "pid": None, "data_dir": str(data_dir)}
        pid_info = _read_pid(data_dir)
        if pid_info and _pid_matches(pid_info.get("pid"), pid_info.get("process_created_at")):
            return {
                "url": str(pid_info.get("url") or "").rstrip("/"),
                "running": True,
                "pid": pid_info.get("pid"),
                "data_dir": str(data_dir),
            }
        http = config.get("http") or {}
        url = f"http://{http.get('host') or '127.0.0.1'}:{int(http.get('port') or 8787)}"
        return {"url": url, "running": False, "pid": None, "data_dir": str(data_dir)}

    def _client(self, config: dict[str, Any]) -> tuple[Client, str]:
        data_dir = self._data_dir(config)
        info = self._service_info(config)
        token = self.token_override or read_operator_token(data_dir)
        return Client(info["url"], operator_token=token), info["url"]

    def call_tool(self, name: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
        args = dict(args or {})
        handler = getattr(self, f"_tool_{name}", None)
        if handler is None:
            raise ValueError(f"unknown tool: {name}")
        return handler(args)

    # -- tools -------------------------------------------------------------

    def _tool_hub_preflight(self, _args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        data_dir = self._data_dir(config)
        store = Store(data_dir / "multi_hub.sqlite3")
        try:
            adms_info = AdmsBridge(config, store).preflight()
        finally:
            store.close()
        service = self._service_info(config)
        health = None
        if service["running"]:
            try:
                client, _ = self._client(config)
                health = client.get("/api/health")
            except Exception as exc:
                health = {"ok": False, "error": str(exc)}
        return {
            "version": __version__,
            "config_path": config.get("_config_path"),
            "service": service,
            "health": health,
            "board_url": service["url"],
            "adms": adms_info,
            "preflight": preflight_all(config),
            "profiles": sorted((config.get("profiles") or {}).keys()),
        }

    def _tool_hub_up(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        cmd = [sys.executable, "-B", "-m", "multi_hub", "up"]
        if config.get("_config_path"):
            cmd += ["--config", str(config["_config_path"])]
        if self.data_dir_override is not None:
            cmd += ["--data-dir", str(self.data_dir_override)]
        if args.get("port") is not None:
            cmd += ["--port", str(int(args["port"]))]
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUTF8="1")
        proc = run_quiet(
            cmd,
            cwd=str(PKG_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        if proc.returncode != 0:
            raise RuntimeError((proc.stderr or proc.stdout or f"hub_up exited {proc.returncode}").strip())
        data = json.loads(proc.stdout.strip())
        data["board_url"] = data.get("url")
        return data

    def _tool_hub_list(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, url = self._client(config)
        limit = int(args.get("limit") or 30)
        payload = client.get(f"/api/runs?limit={limit}")
        return {"board_url": url, **payload}

    def _tool_hub_create(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, url = self._client(config)
        limits: dict[str, Any] = {"workflow": "branched"}
        if args.get("hubs"):
            limits["hubs"] = list(args["hubs"])
        if args.get("execution_policy"):
            limits["execution_policy"] = args["execution_policy"]
        if args.get("branch_sub_routes"):
            limits["branch_sub_routes"] = dict(args["branch_sub_routes"])
        for limit_key in (
            "budget_max_total_tokens",
            "budget_scope",
            "max_hub_rounds",
            "adaptive_no_progress_rounds",
            "first_draft_deadline_seconds",
            "deliberation_mode",
            "blind_deliberation",
        ):
            if args.get(limit_key) is not None:
                limits[limit_key] = args[limit_key]
        payload: dict[str, Any] = {
            "profile": args.get("profile") or "mock",
            "limits": limits,
        }
        for key in ("project_dir", "task", "task_file", "title", "goal", "acceptance",
                    "constraints", "preferences", "seat_routes", "sub_route", "review_route", "idempotency_key"):
            if args.get(key) is not None:
                payload[key] = args[key]
        headers = {}
        if args.get("idempotency_key"):
            headers["Idempotency-Key"] = str(args["idempotency_key"])
        view = client.post("/api/runs", payload, headers=headers)
        run = view["run"]
        run_limits = run.get("limits") or {}
        return {
            "run_id": run["run_id"],
            "phase": view["phase"],
            "profile": run["profile"],
            "sub_route": (run.get("roles") or {}).get("sub"),
            "review_route": run.get("review_route"),
            "workflow": run["workflow"],
            "execution_policy": run["execution_policy"],
            "deliberation_mode": run_limits.get("deliberation_mode", "standard"),
            "blind_deliberation": bool(run_limits.get("blind_deliberation", True)),
            "budget_max_total_tokens": run_limits.get("budget_max_total_tokens"),
            "run_dir": run["run_dir"],
            "discussion_md": str(pathlib.Path(run["run_dir"]) / "discussion.md"),
            "board_url": f"{url}/#/runs/{run['run_id']}",
            "hubs": [{"hub_id": h["hub_id"], "status": h["status"], "route": h["route"]} for h in view["hubs"]],
        }

    def _tool_hub_status(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, url = self._client(config)
        run_id = str(args["run_id"])
        view = client.get(f"/api/runs/{urllib.parse.quote(run_id, safe='')}")
        run = view["run"]
        latest_plan = view.get("latest_plan")
        docket_summary = None
        if latest_plan and (latest_plan.get("body") or {}).get("workflow") == "branched":
            body = latest_plan["body"]
            docket_summary = {
                "plan_id": latest_plan["plan_id"],
                "version": latest_plan["version"],
                "plan_sha256": latest_plan["sha256"],
                "approval_ready": latest_plan["validity"]["approval_ready"],
                "reasons": latest_plan["validity"]["reasons"],
                "consensus": [
                    {"id": item["id"], "proposal_id": item["proposal_id"], "version": item["version"],
                     "title": item["title"], "tasks": len(item.get("tasks") or []),
                     "vote_summary": item.get("vote_summary"),
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("consensus") or []
                ],
                "alternatives": [
                    {"id": item["id"], "proposal_id": item["proposal_id"], "version": item["version"],
                     "title": item["title"], "tasks": len(item.get("tasks") or []),
                     "attached_proposals": list(item.get("attached_proposals") or []),
                     "execution_error": item.get("execution_error"),
                     "vote_summary": item.get("vote_summary"),
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("alternatives") or []
                ],
                "attached_consensus": [
                    {"id": item["id"], "proposal_id": item["proposal_id"], "version": item["version"],
                     "title": item["title"], "attached_to": list(item.get("attached_to") or []),
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("attached_consensus") or []
                ],
                "cross_group_consensus": [
                    {"id": item["id"], "proposal_id": item["proposal_id"], "version": item["version"],
                     "title": item["title"], "required_groups": list(item.get("required_groups") or []),
                     "required_targets": list(item.get("required_targets") or []),
                     "execution_error": item.get("execution_error"),
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("cross_group_consensus") or []
                ],
                "alternative_groups": list(body.get("alternative_groups") or []),
                "branches": [
                    {"id": item["id"], "proposal_id": item["proposal_id"], "version": item["version"],
                     "title": item["title"], "tasks": len(item.get("tasks") or []),
                     "execution_error": item.get("execution_error"),
                     "vote_summary": item.get("vote_summary"),
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("branches") or []
                ],
                "pending": [
                    {"id": item["id"], "title": item["title"],
                     "votes": {s: (v or {}).get("verdict", "missing") for s, v in (item.get("votes") or {}).items()}}
                    for item in body.get("pending") or []
                ],
                "excluded": [
                    {"id": item["id"], "title": item["title"], "violations": item.get("violations") or []}
                    for item in body.get("excluded") or []
                ],
            }
            for bucket in ("consensus", "alternatives", "attached_consensus", "cross_group_consensus",
                           "branches", "pending", "excluded"):
                for summary, item in zip(docket_summary[bucket], body.get(bucket) or []):
                    summary["risk_level"] = (item.get("unverified_dependency_risk") or {}).get("risk_level")
        recent_key_events = [
            {"event_id": e["event_id"], "ts": e["ts"], "type": e["type"], "hub_id": e["hub_id"], "data": e["data"]}
            for e in (view.get("recent_events") or [])
            if e["type"] not in {"hub_turn_progress", "dispatch_progress"}
        ][-25:]
        return {
            "run_id": run["run_id"],
            "title": run["title"],
            "phase": view["phase"],
            "pause_state": view["pause_state"],
            "error": run["error"],
            "workflow": run["workflow"],
            "execution_policy": run["execution_policy"],
            "goal": run["goal"],
            "run_dir": run["run_dir"],
            "discussion_md": str(pathlib.Path(run["run_dir"]) / "discussion.md"),
            "board_url": f"{url}/#/runs/{run['run_id']}",
            "hubs": [
                {
                    "hub_id": h["hub_id"],
                    "status": h["status"],
                    "busy": h["busy"],
                    "rounds": h["rounds_completed"],
                    "turn_id": h["turn_id"],
                    "route": (h["route"] or {}).get("route_name") or (h["route"] or {}).get("model"),
                    "adapter": (h["route"] or {}).get("adapter"),
                    "progress": h["progress"],
                    "last_error": h["last_error"],
                }
                for h in view["hubs"]
            ],
            "docket": docket_summary,
            "pending_approval": view.get("pending_approval"),
            "approval": view.get("approval"),
            "delivery": view.get("delivery"),
            "selected_result": view.get("selected_result"),
            "counts": view.get("counts"),
            "usage_by_role": view.get("usage_by_role"),
            "collaboration_audit": view.get("collaboration_audit"),
            "propagation_risk": view.get("propagation_risk"),
            "recent_events": recent_key_events,
        }

    def _tool_hub_report(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = str(args["run_id"])
        text = render_report_markdown(client, urllib.parse.quote(run_id, safe=""))
        if args.get("out_path"):
            target = pathlib.Path(str(args["out_path"]))
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
            return {"report": str(target), "run_id": run_id, "bytes": len(text.encode("utf-8"))}
        return {"run_id": run_id, "markdown": text}

    def _tool_hub_message(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        payload = {k: args[k] for k in ("text", "goal", "acceptance", "constraints") if args.get(k) is not None}
        return client.post(f"/api/runs/{run_id}/messages", payload)

    def _tool_hub_prepare_approval(self, args: dict[str, Any]) -> dict[str, Any]:
        import shlex

        config = self._config()
        client, url = self._client(config)
        run_id = str(args["run_id"])
        plan_id = str(args["plan_id"])
        version = int(args["version"])
        plan_sha256 = str(args["plan_sha256"])
        selected = list(dict.fromkeys(str(item) for item in list(args["branches"])))
        note = str(args["note"]) if args.get("note") else None

        view = client.get(f"/api/runs/{urllib.parse.quote(run_id, safe='')}")
        if view.get("approval") is not None:
            raise ValueError(f"运行 {run_id} 已有正式签发记录，不可重复准备签发")
        if view.get("phase") != "awaiting_approval":
            raise ValueError(f"运行 {run_id} 当前阶段为 {view.get('phase')}，尚未处于 awaiting_approval")
        latest_plan = view.get("latest_plan")
        if not latest_plan:
            raise ValueError(f"运行 {run_id} 尚无候选卷宗")
        if (
            latest_plan.get("plan_id") != plan_id
            or int(latest_plan.get("version") or 0) != version
            or latest_plan.get("sha256") != plan_sha256
        ):
            raise ValueError(
                "签发请求与当前卷宗版本或哈希不匹配："
                f"期望 {latest_plan.get('plan_id')} v{latest_plan.get('version')} "
                f"({latest_plan.get('sha256')})"
            )
        validity = latest_plan.get("validity") or {}
        if not validity.get("approval_ready"):
            reasons = "；".join(str(r) for r in (validity.get("reasons") or []))
            raise ValueError(f"当前卷宗尚未满足签发条件：{reasons or 'approval_ready=false'}")

        body = latest_plan.get("body") or {}
        scopes_preview: list[dict[str, Any]] = []
        if body.get("workflow") == "branched":
            alt_items = {item["id"]: item for item in (body.get("alternatives") or [])}
            branch_items = {item["id"]: item for item in (body.get("branches") or [])}
            selectable = {**alt_items, **branch_items}
            invalid_ids = [bid for bid in selected if bid not in selectable]
            if invalid_ids:
                raise ValueError(f"包含不存在或不可签发的范围 ID：{', '.join(invalid_ids)}")
            for bid in selected:
                item = selectable[bid]
                if not item.get("tasks") or item.get("execution_error"):
                    raise ValueError(
                        f"所选范围 {bid} 不可执行：{item.get('execution_error') or '没有执行任务'}"
                    )
            common_tasks = list(body.get("execution_tasks") or [])
            if not common_tasks and not selected:
                raise ValueError("当前卷宗无共用任务，必须至少选择一个全票备选或分歧分支")
            if common_tasks:
                scopes_preview.append({
                    "id": "common",
                    "kind": "consensus",
                    "title": "共用共识任务",
                    "tasks": len(common_tasks),
                })
            for bid in selected:
                item = selectable[bid]
                scopes_preview.append({
                    "id": bid,
                    "kind": "alternative" if bid in alt_items else "branch",
                    "title": item.get("title"),
                    "tasks": len(item.get("tasks") or []),
                })
            from .branch_workflow import plan_cross_group_scopes
            from .scheduler import Scheduler

            for int_spec in plan_cross_group_scopes(body, selected, Scheduler._target_path):
                scopes_preview.append({
                    "id": int_spec["id"],
                    "kind": "integration",
                    "requires_scopes": list(int_spec["requires_scopes"]),
                    "source_proposals": list(int_spec.get("source_proposals") or []),
                    "tasks": len(int_spec.get("tasks") or []),
                })

        cli_parts = [
            "python", "-B", "-m", "multi_hub", "approve", run_id,
            "--plan", plan_id,
            "--version", str(version),
            "--sha256", plan_sha256,
        ]
        if selected:
            for bid in selected:
                cli_parts += ["--branch", bid]
        else:
            cli_parts.append("--common-only")
        if note:
            cli_parts += ["--note", note]
        if config.get("_config_path"):
            cli_parts += ["--config", str(config["_config_path"])]
        if self.data_dir_override is not None:
            cli_parts += ["--data-dir", str(self.data_dir_override.resolve())]
        if self.url_override:
            cli_parts += ["--url", self.url_override.rstrip("/")]
        cli_command, cli_shell = _format_cli_command(cli_parts)

        return {
            "prepared": True,
            "approved": False,
            "requires_owner_confirmation": True,
            "run_id": run_id,
            "plan_id": plan_id,
            "version": version,
            "plan_sha256": plan_sha256,
            "selected_branches": selected,
            "note": note,
            "scopes_preview": scopes_preview,
            "board_url": f"{url}/#/runs/{run_id}",
            "cli_args": cli_parts,
            "cli_shell": cli_shell,
            "cli_command": cli_command,
            "message": "MCP 仅准备并校验签发请求；请机主在桌面看板点击签发或自行执行上述 CLI approve 命令完成正式授权。",
        }

    def _tool_hub_approve(self, args: dict[str, Any]) -> dict[str, Any]:
        return self._tool_hub_prepare_approval(args)

    def _tool_hub_compare(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        payload: dict[str, Any] = {"stage": str(args.get("stage") or "docket")}
        if args.get("candidates") is not None:
            payload["candidates"] = list(args["candidates"])
        if args.get("route") is not None:
            payload["route"] = str(args["route"])
        return client.post(f"/api/runs/{run_id}/compare", payload)

    def _tool_hub_retry_branch(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        scope = urllib.parse.quote(str(args["scope"]), safe="")
        payload: dict[str, Any] = {"task_id": args.get("task_id")}
        if args.get("mode"):
            payload["mode"] = str(args["mode"])
        view = client.post(f"/api/runs/{run_id}/branches/{scope}/retry", payload)
        return {"run_id": view["run"]["run_id"], "phase": view["phase"], "delivery": view.get("delivery")}

    def _tool_hub_select_branch(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        scope = urllib.parse.quote(str(args["scope"]), safe="")
        return client.post(
            f"/api/runs/{run_id}/branches/{scope}/select",
            {"result_sha256": str(args["result_sha256"])},
        )

    def _tool_hub_control(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        action = str(args["action"])
        res = client.post(f"/api/runs/{run_id}/{action}", {"actor": "owner"})
        return {"run_id": res["run_id"], "phase": res["phase"], "pause_state": res.get("pause_state")}

    def _tool_hub_interrupt(self, args: dict[str, Any]) -> dict[str, Any]:
        config = self._config()
        client, _ = self._client(config)
        run_id = urllib.parse.quote(str(args["run_id"]), safe="")
        target = str(args["target"])
        tid = urllib.parse.quote(str(args["target_id"]), safe="")
        reason = str(args.get("reason") or "operator request")
        if target == "turn":
            return client.post(f"/api/runs/{run_id}/turns/{tid}/interrupt", {"reason": reason})
        if target == "dispatch":
            return client.post(f"/api/runs/{run_id}/dispatches/{tid}/interrupt", {"reason": reason})
        if target == "hub":
            res = client.post(f"/api/runs/{run_id}/hubs/{tid}/retry", {"actor": "owner"})
            return {"run_id": res["run_id"], "hub_id": res["hub_id"], "phase": res["phase"]}
        raise ValueError(f"unsupported interrupt target: {target}")


def handle_rpc(bridge: McpBridge, message: dict[str, Any]) -> dict[str, Any] | None:
    """Process one JSON-RPC 2.0 request and return a response (or None for notifications)."""
    msg_id = message.get("id")
    method = message.get("method")
    params = message.get("params") or {}
    if msg_id is None:
        return None
    try:
        if method == "initialize":
            req_ver = str(params.get("protocolVersion") or DEFAULT_VERSION)
            version = req_ver if req_ver in SUPPORTED_VERSIONS else DEFAULT_VERSION
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "multi-hub", "version": __version__},
                },
            }
        if method == "ping":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}}
        if method == "tools/call":
            name = str(params.get("name") or "")
            arguments = params.get("arguments") or {}
            try:
                result = bridge.call_tool(name, arguments)
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}],
                        "isError": False,
                    },
                }
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                        "isError": True,
                    },
                }
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }
    except Exception as exc:
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32603, "message": str(exc)},
        }


def serve_stdio(bridge: McpBridge) -> int:
    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError as exc:
            sys.stderr.write(f"[multi-hub-mcp] invalid JSON: {exc}\n")
            sys.stderr.flush()
            continue
        if not isinstance(message, dict):
            continue
        reply = handle_rpc(bridge, message)
        if reply is not None:
            sys.stdout.write(json.dumps(reply, ensure_ascii=False) + "\n")
            sys.stdout.flush()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -B -m multi_hub.mcp_server")
    parser.add_argument("--config", default=os.environ.get("MULTI_HUB_CONFIG"))
    parser.add_argument("--data-dir", default=os.environ.get("MULTI_HUB_DATA_DIR"))
    parser.add_argument("--url", default=os.environ.get("MULTI_HUB_URL"))
    args = parser.parse_args(argv)
    bridge = McpBridge(
        config_path=pathlib.Path(args.config) if args.config else None,
        data_dir=pathlib.Path(args.data_dir) if args.data_dir else None,
        url_override=args.url or None,
    )
    return serve_stdio(bridge)


if __name__ == "__main__":
    raise SystemExit(main())
