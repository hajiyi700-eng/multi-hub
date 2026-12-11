"""Read models (run_view, list_runs, usage_by_role) extracted from Scheduler."""

from __future__ import annotations

import pathlib
import re
from collections import Counter, defaultdict
from typing import Any

from .adms_bridge import dispatch_usage_detailed
from .branch_workflow import branched, proposal_ref

_PRICING_EFFORT_SUFFIX_RE = re.compile(r"-(low|medium|high|xhigh|max|ultra)$", re.IGNORECASE)


def merge_usage(target: dict[str, Any], extra: dict[str, Any] | None) -> None:
    if not extra:
        return
    for key in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "thinking_tokens"):
        value = extra.get(key)
        if isinstance(value, int):
            target[key] = int(target.get(key) or 0) + value
    if extra.get("source") and extra["source"] != "unknown":
        target["source"] = extra["source"]


def cache_hit_rate(tokens: dict[str, Any] | None) -> float | None:
    if not isinstance(tokens, dict):
        return None
    inp = int(tokens.get("input_tokens") or 0)
    cr = int(tokens.get("cache_read_tokens") or 0)
    cw = int(tokens.get("cache_write_tokens") or 0)
    denom = inp + cr + cw
    if denom <= 0:
        return None
    return round(100.0 * cr / denom, 1)


def _lookup_pricing(pricing_cfg: dict[str, Any], route: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(pricing_cfg, dict) or not pricing_cfg or not isinstance(route, dict):
        return None
    route_name = route.get("route_name")
    provider = route.get("provider")
    model = route.get("model")
    base_route = (
        _PRICING_EFFORT_SUFFIX_RE.sub("", route_name)
        if isinstance(route_name, str) and _PRICING_EFFORT_SUFFIX_RE.search(route_name)
        else None
    )
    base_model = route.get("base_model") or (
        _PRICING_EFFORT_SUFFIX_RE.sub("", model)
        if isinstance(model, str) and _PRICING_EFFORT_SUFFIX_RE.search(model)
        else None
    )
    candidates = [
        route_name,
        base_route,
        f"{provider}/{model}" if provider and model else None,
        f"{provider}/{base_model}" if provider and base_model else None,
        model,
        base_model,
    ]
    for key in candidates:
        if isinstance(key, str) and key in pricing_cfg and isinstance(pricing_cfg[key], dict):
            return pricing_cfg[key]
    return None


def _estimate_usage_cost(pricing_entry: dict[str, Any], usage: dict[str, Any]) -> tuple[str, float]:
    currency = str(pricing_entry.get("currency") or "USD").upper()
    in_rate = float(pricing_entry.get("input_per_1m") or 0.0)
    out_rate = float(pricing_entry.get("output_per_1m") or 0.0)
    cr_rate = float(pricing_entry.get("cache_read_per_1m") if pricing_entry.get("cache_read_per_1m") is not None else in_rate)
    cw_rate = float(pricing_entry.get("cache_write_per_1m") if pricing_entry.get("cache_write_per_1m") is not None else in_rate)
    inp = int(usage.get("input_tokens") or 0)
    out = int(usage.get("output_tokens") or 0)
    cr = int(usage.get("cache_read_tokens") or 0)
    cw = int(usage.get("cache_write_tokens") or 0)
    cost = (inp * in_rate + out * out_rate + cr * cr_rate + cw * cw_rate) / 1_000_000.0
    return currency, cost


def _new_cost_bucket() -> dict[str, Any]:
    return {"by_currency": {}, "priced_count": 0, "unpriced_count": 0, "unpriced_routes": []}


def _record_cost(bucket: dict[str, Any], pricing_cfg: dict[str, Any], route: dict[str, Any] | None, usage: dict[str, Any]) -> None:
    if usage.get("source") != "provider":
        return
    entry = _lookup_pricing(pricing_cfg, route)
    if entry is None:
        bucket["unpriced_count"] += 1
        label = (
            (route or {}).get("route_name")
            or (f"{route.get('provider')}/{route.get('model')}" if isinstance(route, dict) and route.get("model") else None)
            or "未命名线路"
        )
        if label not in bucket["unpriced_routes"]:
            bucket["unpriced_routes"].append(label)
        return
    currency, amount = _estimate_usage_cost(entry, usage)
    bucket["priced_count"] += 1
    bucket["by_currency"][currency] = round(float(bucket["by_currency"].get(currency) or 0.0) + amount, 6)


def _finalize_cost(bucket: dict[str, Any]) -> dict[str, Any]:
    priced = bucket["priced_count"]
    unpriced = bucket["unpriced_count"]
    if priced and not unpriced:
        status = "estimated"
    elif priced and unpriced:
        status = "partial"
    else:
        status = "unpriced"
    return {
        "status": status,
        "by_currency": {k: round(v, 4) for k, v in bucket["by_currency"].items()},
        "priced_attempts": priced,
        "unpriced_attempts": unpriced,
        "unpriced_routes": bucket["unpriced_routes"],
    }


class ReadModelMixin:
    def collaboration_audit(self, run_id: str) -> dict[str, Any]:
        proposals = self.store.proposals(run_id)
        evidence = self.store.evidence_list(run_id)
        challenges = self.store.challenges(run_id)
        plan = self.store.latest_plan(run_id)
        body = (plan or {}).get("body") or {}
        included = {
            item["proposal_id"]
            for bucket in ("items", "consensus", "alternatives", "branches",
                           "attached_consensus", "cross_group_consensus")
            for item in body.get(bucket, [])
        }
        authors = Counter(item["hub_id"] for item in proposals)
        revisions = Counter(item["hub_id"] for item in proposals if item["version"] > 1)
        included_hubs = {item["hub_id"] for item in proposals if item["proposal_id"] in included}
        adopted_citations = {
            ref for item in proposals if item["version"] > 1 for ref in item.get("cites") or []
        }
        verified_challenges = {
            (detail.get("challenge_id"), item.get("target_proposal_id"),
             item.get("target_version"), item.get("conditions"))
            for item in evidence if item["status"] == "verified"
            and (detail := item.get("detail") or {}).get("challenge_outcome") == "confirmed"
        }
        confirmed = Counter(
            item["from_hub"] for item in challenges
            if item["challenge_id"] in adopted_citations
            or (item["challenge_id"], item["target_proposal_id"], item["target_version"],
                item["conditions"]) in verified_challenges
        )
        verified_ids = {item["evidence_id"] for item in evidence if item["status"] == "verified"}
        requested_evidence: dict[str, set[str]] = defaultdict(set)
        for item in self.store.dispatches(run_id):
            if item["purpose"] == "hub_task_request" and item.get("evidence_id") in verified_ids:
                requested_evidence[item["hub_id"]].add(item["evidence_id"])
        resolutions = Counter(
            item["from_hub"] for item in self.store.messages(run_id, limit=-1, kinds=("resolution",))
            if item["payload"].get("closes")
        )
        usage = self.store.usage_summary(run_id)
        totals = usage["totals"]
        total_tokens = totals["input_tokens"] + totals["output_tokens"]
        per_hub = {}
        for hub in self.store.hubs(run_id):
            seat = hub["hub_id"]
            unique_evidence = len(requested_evidence[seat])
            changes = revisions[seat] + confirmed[seat] + unique_evidence + resolutions[seat]
            bystander = (hub["rounds_completed"] >= 2 and changes == 0
                         and seat not in included_hubs and (plan is not None or not authors[seat]))
            tokens = usage["per_hub"].get(seat, {})
            seat_tokens = tokens.get("input_tokens", 0) + tokens.get("output_tokens", 0)
            per_hub[seat] = {
                "proposals_submitted": authors[seat],
                "decision_changing_actions": changes,
                "challenges_confirmed_or_adopted": confirmed[seat],
                "unique_evidence_verified": unique_evidence,
                "token_share_pct": round(100 * seat_tokens / total_tokens, 1) if total_tokens else None,
                "bystander_flag": bystander,
                "note": "疑似高成本旁观者（建议下轮精简席位或换异构模型）" if bystander else None,
            }
        return {"per_hub": per_hub}

    def propagation_risk(self, run_id: str, *, candidates=None) -> dict[str, Any]:
        history = self.store.proposals(run_id)
        versions = {proposal_ref(item): item for item in history}
        latest = {item["proposal_id"]: item for item in history}
        originals = {
            proposal_ref(item["payload"]): item["payload"]
            for item in self.store.messages(run_id, limit=-1, kinds=("proposal", "revision"))
            if "proposal_id" in item["payload"] and "version" in item["payload"]
        }
        evidence = {item["evidence_id"]: item for item in self.store.evidence_list(run_id)}
        verified = {
            key
            for key, item in evidence.items()
            if item["status"] == "verified" or item.get("source_kind") == "verifier"
        }
        challenges: dict[str, list[str]] = defaultdict(list)
        for item in self.store.challenges(run_id):
            if item["state"] != "closed":
                challenges[f"{item['target_proposal_id']}@{item['target_version']}"].append(item["challenge_id"])

        by_proposal = {}
        for candidate in candidates if candidates is not None else latest.values():
            root = proposal_ref(candidate)
            seen, cited_evidence, missing = set(), set(), set()
            unverified_claims = 0
            pending = [(root, candidate)]
            while pending:
                ref, item = pending.pop()
                if ref in seen:
                    continue
                seen.add(ref)
                cited_evidence.update(item.get("evidence_ids") or [])
                original = originals.get(ref) or item.get("original") or {}
                for claim in original.get("claims") or item.get("claims") or []:
                    claim_refs = set(claim.get("evidence_ids") or [])
                    cited_evidence.update(claim_refs)
                    unverified_claims += not bool(claim_refs & verified)
                for citation in item.get("cites") or []:
                    if citation in evidence or citation.startswith("ev-"):
                        cited_evidence.add(citation)
                    elif citation in versions:
                        pending.append((citation, versions[citation]))
                    elif citation in latest:
                        parent = latest[citation]
                        pending.append((proposal_ref(parent), parent))
                    elif citation.startswith("proposal-"):
                        missing.add(citation)
            checked = cited_evidence & verified
            unchecked = (cited_evidence - verified) | missing
            open_ids = sorted({key for ref in seen for key in challenges[ref]})
            if open_ids or (not checked and (unverified_claims or len(unchecked) >= 2)):
                level = "high"
            elif unchecked or unverified_claims:
                level = "medium"
            else:
                level = "low"
            by_proposal[root] = {
                "risk_level": level,
                "verified_ancestors": len(checked),
                "unverified_ancestors": len(unchecked),
                "unverified_claims": unverified_claims,
                "open_challenges": len(open_ids),
                "open_challenge_ids": open_ids,
                "unverified_dependencies": sorted(unchecked),
            }
        return {
            "by_proposal": by_proposal,
            "high_risk_proposals": sorted(ref for ref, item in by_proposal.items() if item["risk_level"] == "high"),
        }

    def usage_by_role(self, run_id: str) -> dict[str, Any]:
        """Roll up measured usage across Hub, Sub (ADMS/Direct/Takeover), and Checker (Platform/ADMS/TaskReview)."""
        run = self.store.run(run_id)
        pricing_cfg = (getattr(self, "config", None) or {}).get("pricing") or {}
        hubs_by_id = {h["hub_id"]: h for h in self.store.hubs(run_id)}
        hub_usage = self.store.usage_summary(run_id)["per_hub"]
        sub_calls = 0
        checker_calls = 0
        dispatches = 0
        totals: dict[str, dict[str, Any]] = {"sub": {}, "checker": {}}
        measured = {"sub": 0, "checker": 0}
        unknown = {"sub": 0, "checker": 0}
        costs = {role: _new_cost_bucket() for role in ("hub", "sub", "checker")}

        def collect(role: str, usage: dict[str, Any], route: dict[str, Any] | None = None) -> None:
            if usage.get("source") == "provider":
                merge_usage(totals[role], usage)
                measured[role] += 1
                _record_cost(costs[role], pricing_cfg, route, usage)
            else:
                unknown[role] += 1

        # Hub role cost accounting from per-hub measured provider turns only.
        for hid, hstats in hub_usage.items():
            hub_route = (hubs_by_id.get(hid) or {}).get("route")
            if hstats.get("provider_turns", 0) > 0:
                _record_cost(
                    costs["hub"],
                    pricing_cfg,
                    hub_route,
                    {"source": "provider", **hstats},
                )
            if hstats.get("unknown_usage_turns", 0) > 0:
                costs["hub"]["unpriced_count"] += int(hstats["unknown_usage_turns"])

        checker_receipts: list[dict[str, Any]] = []
        seen_review_prompts: set[str] = set()
        seen_dispatch_dirs: set[pathlib.Path] = set()
        cumulative_highwater: dict[tuple[str, str], dict[str, int]] = {}

        def record_checker_review(
            entry: dict[str, Any], *, scope: str | None = None, request_key: str | None = None
        ) -> None:
            nonlocal checker_calls
            prompt_path = entry.get("prompt_path")
            if isinstance(prompt_path, str) and prompt_path:
                if prompt_path in seen_review_prompts:
                    return
                seen_review_prompts.add(prompt_path)
            usage = entry.get("usage")
            if isinstance(usage, dict):
                checker_calls += 1
                collect("checker", usage, entry.get("route"))
            if prompt_path or isinstance(usage, dict):
                checker_receipts.append({
                    "scope": scope,
                    "request_key": request_key or entry.get("request_key"),
                    "verdict": entry.get("verdict"),
                    "prompt_path": prompt_path,
                    "usage": usage,
                    "route": entry.get("route"),
                })

        for record in self.store.dispatches(run_id):
            dispatches += 1
            result = record.get("result") or {}
            direct_route = (record.get("request") or {}).get("direct_route") or (run.get("roles") or {}).get("sub")
            reported_checker_calls = 0
            for task in result.get("tasks") or []:
                sub_calls += int(task.get("tool_calls") or len(task.get("executed") or []))
                reported_checker_calls += int(task.get("checker_calls") or 0)
                if isinstance(task.get("usage"), dict):
                    collect("sub", task["usage"], direct_route)
            detailed_checker_calls = 0
            for role, usage, route_meta in dispatch_usage_detailed(
                record,
                seen_dirs=seen_dispatch_dirs,
                cumulative_highwater=cumulative_highwater,
            ):
                if role == "checker":
                    detailed_checker_calls += 1
                default_role_route = (run.get("roles") or {}).get("checker" if role == "checker" else "sub") or {}
                if route_meta:
                    eff_route = dict(route_meta)
                    if (
                        not eff_route.get("route_name")
                        and default_role_route.get("route_name")
                        and (eff_route.get("provider"), eff_route.get("model"))
                        == (default_role_route.get("provider"), default_role_route.get("model"))
                    ):
                        eff_route["route_name"] = default_role_route["route_name"]
                else:
                    eff_route = default_role_route
                collect(role, usage, eff_route)
            checker_calls += max(reported_checker_calls, detailed_checker_calls)
            if record["evidence_id"]:
                evidence = self.store.evidence(run_id, record["evidence_id"]) or {}
                assessment = (evidence.get("detail") or {}).get("platform_review") or {}
                if isinstance(assessment, dict) and (assessment.get("usage") is not None or assessment.get("prompt_path")):
                    record_checker_review(assessment, request_key=record["request_key"])

        manifest = self.store.execution_manifest(run_id) or {}
        published_scopes = ((manifest.get("published") or {}).get("scopes") or {})
        if isinstance(published_scopes, dict):
            for scope_id, outcome in published_scopes.items():
                if not isinstance(outcome, dict):
                    continue
                history = outcome.get("platform_review_history")
                if isinstance(history, list) and history:
                    entries = [item for item in history if isinstance(item, dict)]
                elif isinstance(outcome.get("platform_review"), dict):
                    entries = [outcome["platform_review"]]
                else:
                    entries = []
                for entry in entries:
                    record_checker_review(entry, scope=scope_id)

        hub_tokens = {
            "input_tokens": sum(item["input_tokens"] for item in hub_usage.values()),
            "output_tokens": sum(item["output_tokens"] for item in hub_usage.values()),
            "cache_read_tokens": sum(item["cache_read_tokens"] for item in hub_usage.values()),
            "cache_write_tokens": sum(item["cache_write_tokens"] for item in hub_usage.values()),
            "thinking_tokens": sum(item.get("thinking_tokens", 0) for item in hub_usage.values()),
        }
        hub_total_turns = sum(item["turns"] for item in hub_usage.values())
        hub_unknown_turns = sum(item["unknown_usage_turns"] for item in hub_usage.values())
        hub_provider_turns = sum(item.get("provider_turns", 0) for item in hub_usage.values())
        hub_source = (
            "unknown"
            if (hub_total_turns > 0 and hub_unknown_turns == hub_total_turns and hub_provider_turns == 0)
            else "provider"
        )

        def _io_tokens(bucket: dict[str, Any] | None) -> int:
            if not isinstance(bucket, dict):
                return 0
            return int(bucket.get("input_tokens") or 0) + int(bucket.get("output_tokens") or 0)

        hub_io = _io_tokens(hub_tokens)
        sub_io = _io_tokens(totals["sub"]) if measured["sub"] else 0
        checker_io = _io_tokens(totals["checker"]) if measured["checker"] else 0
        all_roles_io = hub_io + sub_io + checker_io

        limits = run.get("limits") or {}
        scope_mode = limits.get("budget_scope") or ("all_roles" if branched(run) else "hub_only")
        budget_used = all_roles_io if scope_mode == "all_roles" else hub_io
        budget_scope_text = (
            "budget_max_total_tokens 统计全角色（hub + sub + checker）已测得的 input + output。"
            if scope_mode == "all_roles"
            else "budget_max_total_tokens 只统计中枢轮次的 input + output。sub/checker 用量单独计入运行记录"
        )
        return {
            "hub": {
                "source": hub_source,
                **hub_tokens,
                "cache_hit_rate": cache_hit_rate(hub_tokens),
                "turns": hub_total_turns,
                "unknown_attempts": hub_unknown_turns,
                "cost": _finalize_cost(costs["hub"]),
            },
            "sub": {
                "source": "provider" if measured["sub"] else "not_reported_by_bridge",
                "tool_calls": sub_calls,
                "tokens": totals["sub"] if measured["sub"] else None,
                "cache_hit_rate": cache_hit_rate(totals["sub"]) if measured["sub"] else None,
                "unknown_attempts": unknown["sub"],
                "cost": _finalize_cost(costs["sub"]),
            },
            "checker": {
                "source": "provider" if measured["checker"] else "not_reported_by_bridge",
                "checker_calls": checker_calls,
                "tokens": totals["checker"] if measured["checker"] else None,
                "cache_hit_rate": cache_hit_rate(totals["checker"]) if measured["checker"] else None,
                "unknown_attempts": unknown["checker"],
                "receipts": checker_receipts,
                "cost": _finalize_cost(costs["checker"]),
            },
            "dispatches": dispatches,
            "budget_scope_mode": scope_mode,
            "budget_scope": budget_scope_text,
            "budget_used_tokens": budget_used,
            "all_roles_total_tokens": all_roles_io,
            "budget_max_total_tokens": limits.get("budget_max_total_tokens"),
        }

    def run_view(self, run_id: str) -> dict[str, Any]:
        run = self.store.run(run_id)
        hubs = self.store.hubs(run_id)
        deliveries = self.store.delivery_counts(run_id)
        plans = self.store.plans(run_id)
        latest_plan = self.store.latest_plan(run_id)
        approval = self.store.granted_approval(run_id)
        proposals = self.store.latest_proposal_versions(run_id)
        usage = self.store.usage_summary(run_id)
        messages = self.store.messages(run_id)
        pause_state = "paused" if run["paused"] else (
            "requested" if run["pause_requested"] else "none"
        )
        turns_by_hub: dict[str, dict[str, Any]] = {}
        for turn in self.store.running_turns(run_id):
            turns_by_hub[turn["hub_id"]] = turn
        latest_by_hub = self.store.latest_turns_by_hub(run_id)
        hub_views = []
        for hub in hubs:
            counts = deliveries.get(hub["hub_id"], {})
            active_turn = turns_by_hub.get(hub["hub_id"])
            latest_turn = active_turn or latest_by_hub.get(hub["hub_id"]) or {}
            hub_views.append(
                {
                    "hub_id": hub["hub_id"],
                    "status": hub["status"],
                    "route": hub["route"],
                    "session_id": hub["session_id"],
                    "workdir": hub["workdir"],
                    "rounds_completed": hub["rounds_completed"],
                    "submitted_first_draft": hub["submitted_first_draft"],
                    "failure_kind": hub["failure_kind"],
                    "last_error": hub["last_error"],
                    "detail": hub["detail"],
                    "pending_messages": counts.get("queued", 0),
                    "delivered_messages": counts.get("delivered", 0),
                    "processed_messages": counts.get("processed", 0),
                    "skipped_messages": counts.get("skipped", 0),
                    "busy": self._is_busy(run_id, hub["hub_id"]),
                    "turn_id": (active_turn or {}).get("turn_id"),
                    "progress": (active_turn or {}).get("progress") or {},
                    "latest_progress": latest_turn.get("progress") or {},
                }
            )
        snapshot = self.store.execution_manifest(run_id)
        selections = self._branch_messages(run_id, "owner_selection") if branched(run) else []
        return {
            "run": {
                "run_id": run["run_id"],
                "title": run["task_title"],
                "task_path": run["task_path"],
                "project_dir": run["project_dir"],
                "run_dir": str(self.run_dir(run_id)),
                "task_sha256": run["task_sha256"],
                "constraints": run["constraints"],
                "preferences": run["preferences"],
                "profile": run["profile"],
                "workflow": run["limits"].get("workflow", "legacy"),
                "execution_policy": run["limits"].get("execution_policy", "fixed"),
                "limits": run["limits"],
                "goal": run["limits"].get("goal"),
                "roles": run["roles"],
                "review_route": (run["limits"].get("task_review") or {}).get("reviewer"),
                "phase": run["phase"],
                "pause_state": pause_state,
                "paused_phase": run["paused_phase"],
                "error": run["error"],
                "created_at": run["created_at"],
                "updated_at": run["updated_at"],
                "approved_plan_id": run["approved_plan_id"],
                "approved_version": run["approved_version"],
                "approved_sha256": run["approved_sha256"],
            },
            "phase": run["phase"],
            "delivery": snapshot["published"] if snapshot else None,
            "handoff": ({
                "manifest_sha256": snapshot["signed"]["handoff_manifest"]["manifest_sha256"],
                "global_sha256": snapshot["signed"]["handoff_manifest"]["global_sha256"],
                "supplements": [
                    {"task_id": item["task_id"], "approval_id": item["approval_id"],
                     "manifest_sha256": item["signed"]["handoff_manifest"]["manifest_sha256"]}
                    for item in snapshot.get("supplements", [])
                ],
            } if snapshot and snapshot["signed"].get("handoff_manifest") else None),
            "selected_result": selections[-1]["payload"] if selections else None,
            "pause_state": pause_state,
            "hubs": hub_views,
            "proposals": [proposals[key] for key in sorted(proposals)],
            "proposal_history": self.store.proposals(run_id),
            "plans": [
                {
                    "plan_id": plan["plan_id"],
                    "version": plan["version"],
                    "status": plan["status"],
                    "sha256": plan["sha256"],
                    "author_hub": plan["author_hub"],
                    "created_at": plan["created_at"],
                    "approval_ready": bool(plan["body"].get("approval_ready")),
                    "blocking_failures": plan["body"].get("blocking_failures") or [],
                    "unresolved": plan["body"].get("unresolved") or [],
                    "execution_tasks": len(plan["body"].get("execution_tasks") or []),
                    "validity": self._plan_validity(run_id, plan),
                    "body": plan["body"],
                }
                for plan in plans
            ],
            "latest_plan": (
                {
                    **{
                        key: latest_plan[key]
                        for key in ("plan_id", "version", "status", "sha256", "author_hub", "created_at")
                    },
                    "body": latest_plan["body"],
                    "validity": self._plan_validity(run_id, latest_plan),
                }
                if latest_plan
                else None
            ),
            "pending_approvals": (
                [
                    {
                        "plan_id": plan["plan_id"],
                        "version": plan["version"],
                        "plan_sha256": plan["sha256"],
                        "author_hub": plan["author_hub"],
                        "approval_ready": True,
                        "reasons": [],
                    }
                    for plan in sorted(
                        self._valid_plans(run_id),
                        key=lambda item: (item["created_at"], item["version"]),
                        reverse=True,
                    )
                ]
                if approval is None
                else []
            ),
            "pending_approval": (
                next(
                    (
                        {
                            "plan_id": plan["plan_id"],
                            "version": plan["version"],
                            "plan_sha256": plan["sha256"],
                            "approval_ready": True,
                            "blocking_failures": [],
                        }
                        for plan in sorted(
                            self._valid_plans(run_id),
                            key=lambda item: (item["created_at"], item["version"]),
                            reverse=True,
                        )
                    ),
                    None,
                )
                if approval is None
                else None
            ),
            "approval": approval,
            "approvals": self.store.approvals(run_id),
            "evidence": (evidence_all := self.store.evidence_list(run_id, limit=-1)),
            "dispatches": self.store.dispatches(run_id),
            "messages": messages[-200:],
            "turns": self.store.turns(run_id, limit=500),
            "recent_events": self.store.recent_timeline_events(run_id, 200),
            "cursor": self.store.max_event_id(run_id),
            "usage": usage,
            "usage_by_role": self.usage_by_role(run_id),
            "collaboration_audit": self.collaboration_audit(run_id),
            "propagation_risk": self.propagation_risk(run_id),
            "counts": {
                "hubs": len(hubs),
                "proposals": len(proposals),
                "proposal_versions": sum(1 for _ in self.store.proposals(run_id)),
                "messages": len(messages),
                "evidence": len(evidence_all),
                "dispatches": len(self.store.dispatches(run_id)),
                "turns": sum(hub["rounds_completed"] for hub in hubs),
            },
            "server": {
                "started_at": self.started_at,
                "tick_count": self._tick_count,
                "busy_turns": self._busy_count(run_id),
            },
        }

    def list_runs(self, limit: int = 50) -> list[dict[str, Any]]:
        out = []
        for run in self.store.runs(limit):
            hubs = self.store.hubs(run["run_id"])
            out.append(
                {
                    "run_id": run["run_id"],
                    "title": run["task_title"],
                    "phase": run["phase"],
                    "profile": run["profile"],
                    "created_at": run["created_at"],
                    "paused": run["paused"],
                    "pause_requested": run["pause_requested"],
                    "hubs": [
                        {
                            "hub_id": hub["hub_id"],
                            "status": hub["status"],
                            "submitted_first_draft": hub["submitted_first_draft"],
                        }
                        for hub in hubs
                    ],
                    "approved_version": run["approved_version"],
                }
            )
        return out
