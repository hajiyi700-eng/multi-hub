"""Deterministic docket, explicit branch approval, unified review and isolated delivery."""

from __future__ import annotations

import copy
import graphlib
import itertools
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import uuid
from typing import Any

from . import diagnostic_probes, evidence_replay, handoff, prompts, protocol, reconsideration, review
from .adapter_registry import sub_uses_adms
from .adapters import AdapterError, TurnRequest, build_adapter, session_lock
from .adms_bridge import BridgeError
from .branch_validation import (
    DeliveryVerificationFailed, record_failed_delivery, select_repair_reviewer, validated_repair_paths,
)
from .config import resolve_route, resolve_tooling, route_is_mock, validate_route_reasoning
from .model_catalog import check_effective_model
from .direct_sub_runner import run_direct_jobs
from .local_tools import reference_manifest
from .proc import run_quiet
from .run_policy import adaptive, adms_limits, round_cap
from .store import dumps, loads


def branched(run: dict) -> bool:
    return run["limits"].get("workflow") == "branched"


def proposal_ref(proposal: dict) -> str:
    return f"{proposal['proposal_id']}@{proposal['version']}"


MAX_INTEGRATION_COMBOS = 16


def find_conflict_free_combos(
    candidate_order: list[str],
    candidate_outputs: dict[str, set[str]],
    req_deps: set[str],
    *,
    max_combos: int | None = MAX_INTEGRATION_COMBOS,
    raise_on_limit: bool = True,
) -> list[tuple[str, ...]]:
    """Return conflict-free subsets of *candidate_order* whose outputs cover *req_deps*."""
    order_index = {sid: idx for idx, sid in enumerate(candidate_order)}
    deps_sorted = sorted(req_deps)
    found: list[tuple[str, ...]] = []
    seen_combos: set[tuple[str, ...]] = set()

    def _dfs(idx: int, chosen: list[str], covered: set[str]) -> bool:
        if idx == len(deps_sorted):
            combo = tuple(sorted(chosen, key=lambda sid: order_index[sid]))
            if combo not in seen_combos:
                seen_combos.add(combo)
                found.append(combo)
                if max_combos is not None and len(found) > max_combos:
                    if raise_on_limit:
                        raise protocol.ProtocolError(
                            f"跨组联合验证组合数超过上限（{max_combos}），请缩小同时勾选的备选数量"
                        )
                    return True
            return False
        dep = deps_sorted[idx]
        if dep in covered:
            return _dfs(idx + 1, chosen, covered)
        for sid in candidate_order:
            outs = candidate_outputs.get(sid) or set()
            if dep not in outs or (outs & covered):
                continue
            chosen.append(sid)
            if _dfs(idx + 1, chosen, covered | outs):
                chosen.pop()
                return True
            chosen.pop()
        return False

    _dfs(0, [], set())
    return found


def _cluster_conflict_groups(
    items: list[dict[str, Any]],
    target_norm_fn,
) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, set[str]]]:
    """Partition selectable items into connected components by overlapping target_files."""
    item_targets: dict[str, set[str]] = {}
    by_target: dict[str, list[str]] = {}
    for item in items:
        targets: set[str] = set()
        for task in item.get("tasks") or []:
            for path in task.get("target_files") or []:
                try:
                    targets.add(target_norm_fn(path).casefold())
                except protocol.ProtocolError:
                    pass
        item_targets[item["id"]] = targets
        for t in targets:
            by_target.setdefault(t, []).append(item["id"])

    visited: set[str] = set()
    groups: list[dict[str, Any]] = []
    member_to_group: dict[str, str] = {}
    for item in items:
        root_id = item["id"]
        if root_id in visited:
            continue
        comp: list[str] = []
        queue = [root_id]
        visited.add(root_id)
        while queue:
            cur = queue.pop(0)
            comp.append(cur)
            for t in item_targets.get(cur, ()):
                for nxt in by_target.get(t, ()):
                    if nxt not in visited:
                        visited.add(nxt)
                        queue.append(nxt)
        # Keep deterministic order matching original selectable order.
        order_idx = {entry["id"]: idx for idx, entry in enumerate(items)}
        comp.sort(key=lambda mid: order_idx.get(mid, 0))
        gid = f"group-{len(groups) + 1}"
        union_targets = sorted(set().union(*(item_targets.get(mid, set()) for mid in comp)))
        groups.append({"id": gid, "members": comp, "targets": union_targets})
        for mid in comp:
            member_to_group[mid] = gid
    return groups, member_to_group, item_targets


def plan_cross_group_scopes(
    body: dict[str, Any],
    selected_ids: list[str],
    target_norm_fn,
) -> list[dict[str, Any]]:
    """Build downstream integration scope specs activated by *selected_ids*.

    Evaluates each cross-group consensus item (together with its transitive
    cross-group prerequisites) independently against conflict groups so that
    selecting mutually exclusive branches with distinct joint tests generates
    each branch combination's own integration scope instead of dropping all
    combinations.
    """
    cross_items = list(body.get("cross_group_consensus") or [])
    if not cross_items or not selected_ids:
        return []
    options = {item["id"]: item for item in [*body.get("alternatives", []), *body.get("branches", [])]
               if item.get("selection_reason") != "abstention"}
    common_outputs = {
        target_norm_fn(path).casefold()
        for task in (body.get("execution_tasks") or [])
        for path in (task.get("target_files") or [])
    }
    selected_order = [sid for sid in selected_ids if sid in options]
    if not selected_order:
        return []
    order_index = {sid: idx for idx, sid in enumerate(selected_order)}
    selected_outputs: dict[str, set[str]] = {
        sid: {
            target_norm_fn(path).casefold()
            for task in (options[sid].get("tasks") or [])
            for path in (task.get("target_files") or [])
        }
        for sid in selected_order
    }

    alt_groups = list(body.get("alternative_groups") or [])
    member_to_group: dict[str, str] = {}
    group_order: list[str] = []
    for g in alt_groups:
        gid = str(g["id"])
        group_order.append(gid)
        for mid in g.get("members") or []:
            member_to_group[mid] = gid
    for sid in selected_order:
        if sid not in member_to_group:
            gid = f"singleton-{sid}"
            member_to_group[sid] = gid
            group_order.append(gid)
    group_rank = {gid: idx for idx, gid in enumerate(group_order)}

    # Index cross-group consensus items by their own outputs to resolve cross-item chains.
    cross_by_id: dict[str, dict[str, Any]] = {item["id"]: item for item in cross_items}
    cross_own: dict[str, set[str]] = {}
    cross_deps: dict[str, set[str]] = {}
    cross_output_owner: dict[str, str] = {}
    for c_item in cross_items:
        cid = c_item["id"]
        own = {
            target_norm_fn(path).casefold()
            for task in (c_item.get("tasks") or [])
            for path in (task.get("target_files") or [])
        }
        deps = {
            target_norm_fn(path).casefold()
            for task in (c_item.get("tasks") or [])
            for key in ("depends_on", "requires_common")
            for path in (task.get(key) or [])
        }
        cross_own[cid] = own
        cross_deps[cid] = deps
        for target in own:
            cross_output_owner.setdefault(target, cid)

    def _closure(root_cid: str) -> list[str]:
        visited: set[str] = set()
        ordered: list[str] = []

        def _visit(cid: str) -> None:
            if cid in visited:
                return
            visited.add(cid)
            for dep in sorted(cross_deps[cid] - cross_own[cid]):
                owner = cross_output_owner.get(dep)
                if owner and owner != cid:
                    _visit(owner)
            ordered.append(cid)

        _visit(root_cid)
        return ordered

    def _find_combos(req_deps: set[str]) -> list[tuple[str, ...]]:
        return find_conflict_free_combos(
            selected_order,
            selected_outputs,
            req_deps,
            max_combos=MAX_INTEGRATION_COMBOS,
            raise_on_limit=True,
        )

    combo_to_cids: dict[tuple[str, ...], list[str]] = {}
    for c_item in cross_items:
        closure_cids = _closure(c_item["id"])
        closure_own = set().union(*(cross_own[cid] for cid in closure_cids))
        closure_deps = set().union(*(cross_deps[cid] for cid in closure_cids))
        needed_ext = closure_deps - closure_own - common_outputs
        if not needed_ext:
            continue
        for combo in _find_combos(needed_ext):
            bucket = combo_to_cids.setdefault(combo, [])
            for cid in closure_cids:
                if cid not in bucket:
                    bucket.append(cid)
            if len(combo_to_cids) > MAX_INTEGRATION_COMBOS:
                raise protocol.ProtocolError(
                    f"跨组联合验证组合数 {len(combo_to_cids)} 超过上限（{MAX_INTEGRATION_COMBOS}），请缩小同时勾选的备选数量"
                )

    if not combo_to_cids:
        return []

    planned: list[dict[str, Any]] = []
    used_scope_ids: set[str] = set()
    for combo, cids in combo_to_cids.items():
        activated = [cross_by_id[cid] for cid in cids]
        activated_outputs = set().union(*(cross_own[cid] for cid in cids))
        raw_id = "integrate-" + "__".join(combo)
        scope_id = raw_id if len(raw_id) <= 80 else f"integrate-{protocol.canonical_sha256(list(combo))[:12]}"
        if scope_id in used_scope_ids:
            scope_id = f"integrate-{protocol.canonical_sha256([*combo, *cids])[:12]}"
        used_scope_ids.add(scope_id)

        dep_provider: dict[str, str] = {}
        for sid in combo:
            for norm in selected_outputs[sid]:
                dep_provider.setdefault(norm, sid)
        tasks_spec: list[dict[str, Any]] = []
        for c_item in activated:
            ref_str = proposal_ref(c_item)
            for task in c_item.get("tasks") or []:
                new_deps: list[str] = []
                new_req_common: list[str] = []
                new_req_scope_files: list[dict[str, str]] = []
                seen_scope_file: set[tuple[str, str]] = set()
                for key in ("depends_on", "requires_common"):
                    for raw_p in task.get(key) or []:
                        norm_p = target_norm_fn(raw_p).casefold()
                        if norm_p in activated_outputs:
                            if raw_p not in new_deps:
                                new_deps.append(raw_p)
                        elif norm_p in common_outputs:
                            if raw_p not in new_req_common:
                                new_req_common.append(raw_p)
                        elif norm_p in dep_provider:
                            pair = (dep_provider[norm_p], raw_p)
                            if pair not in seen_scope_file:
                                seen_scope_file.add(pair)
                                new_req_scope_files.append({"scope": dep_provider[norm_p], "path": raw_p})
                        else:
                            if raw_p not in new_deps:
                                new_deps.append(raw_p)
                tasks_spec.append({
                    **task,
                    "depends_on": new_deps,
                    "requires_common": new_req_common,
                    "requires_scope_files": new_req_scope_files,
                    "proposal": task.get("proposal") or ref_str,
                    "approach": task.get("approach") or c_item["approach"],
                    "attached_from": ref_str,
                })
        planned.append({
            "id": scope_id,
            "kind": "integration",
            "requires_scopes": list(combo),
            "source_proposals": [proposal_ref(c) for c in activated],
            "tasks": tasks_spec,
        })
    return planned


class BranchWorkflow:
    def _branch_messages(self, run_id, *kinds):
        return self.store.messages(run_id, limit=-1, kinds=kinds)

    def _branch_docket(self, run_id):
        records = self._branch_messages(run_id, "ballot_open")
        return records[-1]["payload"] if records else None

    def _build_branch_docket(self, run) -> dict[str, Any]:
        run_id = run["run_id"]
        history = self._branch_messages(run_id, "proposal", "revision")
        payloads = {
            proposal_ref(row["payload"]): row["payload"]
            for row in history
            if "proposal_id" in row["payload"]
        }
        decision_keys = {}
        for row in history:
            payload = row["payload"]
            if payload.get("proposal_id") and payload.get("decision_key"):
                decision_keys.setdefault(payload["proposal_id"], payload["decision_key"])
        latest = self.store.latest_proposal_versions(run_id)
        fields = (
            "evidence_id", "summary", "conditions", "status", "source_kind",
            "target_proposal_id", "target_version", "path", "sha256",
        )
        records = self.store.evidence_list(run_id, limit=-1)
        evidence = [
            {key: record.get(key) for key in fields}
            for record in records
        ]
        global_exclusions = [
            {"evidence_id": record["evidence_id"], "summary": record["summary"],
             "paths": record["detail"]["global_exclusions"], "sha256": record["sha256"]}
            for record in records
            if not record.get("target_proposal_id") and record["source_kind"] == "verifier"
            and record["status"] in ("verified", "failed") and record["detail"].get("global_exclusions")
        ]
        archive = []
        by_evidence = {item["evidence_id"]: item for item in evidence}
        for proposal in sorted(
            self.store.proposals(run_id), key=lambda item: (item["proposal_id"], item["version"])
        ):
            item = dict(proposal, original=payloads.get(proposal_ref(proposal), {}))
            item["decision_key"] = decision_keys.get(item["proposal_id"]) or reconsideration.decision_key(run_id, item)
            item["claims"] = []
            for claim in item["original"].get("claims", []):
                receipts = [by_evidence[key] for key in claim["evidence_ids"] if key in by_evidence]
                item["claims"].append({**claim, "receipts": receipts})
            item["violations"] = self._branch_violations(run, item)
            carried = self._branch_mandatory_rechecks(run, item)
            item["violations"].extend(recheck for recheck in carried if recheck["state"] == "confirmed_unchanged")
            item["mandatory_rechecks"] = [recheck for recheck in carried if recheck["state"] == "needs_recheck"]
            item["eligible"] = (
                latest[item["proposal_id"]]["version"] == item["version"]
                and not item["violations"] and not item["mandatory_rechecks"]
            )
            archive.append(item)
        body = {
            "seats": list(self._hub_ids(run)),
            "constraints": run["constraints"],
            "goal": run["limits"].get("goal"),
            "proposals": archive,
            "evidence": evidence,
            **({"global_exclusions": global_exclusions} if global_exclusions else {}),
        }
        return {**body, "sha256": protocol.canonical_sha256(body)}

    def _start_branch_ballot(self, run):
        run_id = run["run_id"]
        if self._busy_count(run_id) or self.store.pending_verifications(run_id):
            return
        if any(
            record["purpose"] == "hub_task_request" and not record["evidence_id"]
            for record in self.store.dispatches(run_id)
        ):
            return
        round_limit = round_cap(run)
        if (run.get("limits") or {}).get("deliberation_mode") == "fast_select":
            round_limit = min(round_limit, 2) if round_limit is not None else 2
        if any(
            hub["status"] == protocol.HUB_IDLE
            and (round_limit is None or hub["rounds_completed"] < round_limit)
            and self.store.queued_deliveries(run_id, hub["hub_id"])
            for hub in self.store.hubs(run_id)
        ):
            return
        docket = self._build_branch_docket(run)
        if self._advance_frozen_rechecks(run, docket):
            return
        with self.store.tx() as conn:
            queued_recheck = False
            latest = self.store.latest_proposal_versions(run_id)
            for item in docket["proposals"]:
                if latest[item["proposal_id"]]["version"] != item["version"]:
                    continue
                for pending in item.get("mandatory_rechecks", []):
                    key = f"must-recheck:{proposal_ref(item)}:{pending['evidence_id']}"
                    if self.store.message_by_dedupe(run_id, key) is not None:
                        continue
                    evidence = self.store.evidence(run_id, pending["evidence_id"])
                    payload = {
                        **pending, "target": item["proposal_id"],
                        "class": "blocking_evidence_review",
                        "repro_receipt": evidence["detail"]["repro_receipt"],
                        "instruction": "派发复核时引用原证据 ID 并重放原命令。用新候选版本与原硬约束登记反例。",
                    }
                    self.store.add_message(
                        conn, run_id=run_id, kind="mandatory_recheck", from_hub=None,
                        to=list(self._hub_ids(run)), payload=payload, dedupe_key=key,
                        card={"headline": "签发前必审的历史阻塞证据", "changes_judgement": True},
                    )
                    self.store.emit(conn, run_id, "mandatory_recheck", data=payload)
                    queued_recheck = True
            if queued_recheck:
                return
            self.store.add_message(
                conn,
                run_id=run_id,
                kind="ballot_open",
                from_hub=None,
                to=[],
                payload=docket,
                dedupe_key=f"docket:{docket['sha256']}",
            )
            self.store.set_phase(
                conn, run_id, protocol.PHASE_VOTING, reason="platform froze the proposal docket"
            )

    def _branch_violations(self, run, proposal):
        verified = {
            e["evidence_id"]
            for e in self.store.evidence_list(run["run_id"], limit=-1)
            if e["status"] == "verified" or e["source_kind"] == "verifier"
        }
        return [
            hit
            for hit in self._hard_constraint_violations(run["run_id"], {"items": [proposal]})
            if hit["evidence_id"] in verified
            and all(
                isinstance(ref, int) and 1 <= ref <= len(run["constraints"])
                for ref in hit["constraints"]
            )
        ]

    def _branch_mandatory_rechecks(self, run, proposal):
        version = proposal["version"]
        relevant = [
            evidence for evidence in self.store.evidence_list(run["run_id"], limit=-1)
            if evidence["status"] == "verified" and evidence.get("target_proposal_id") == proposal["proposal_id"]
        ]
        reference = None
        if any(evidence["detail"].get("replayed_reference") for evidence in relevant):
            reference = dict(reference_manifest(run))
        cleared = {
            evidence["detail"].get("rechecks_evidence_id") for evidence in relevant
            if evidence["target_version"] == version and evidence["detail"].get("challenge_outcome") == "refuted"
            and (evidence["source_kind"] != "recheck" or evidence_replay.current_proof(
                evidence, run, proposal, reference, self.run_dir(run["run_id"]) / "rechecks"
            ))
        }
        outstanding = [
            evidence for evidence in relevant if (evidence.get("target_version") or 0) < version
            and evidence["evidence_id"] not in cleared and evidence["detail"].get("violated_constraint_ids")
        ]
        if not outstanding:
            return []
        declares_inputs = {
            self._target_path(path) for task in (proposal.get("original") or {}).get("execution_tasks", [])
            for path in task.get("inputs", [])
        }
        hashes = dict(reference_manifest(run)) if any(item["detail"].get("anchor") for item in outstanding) else {}
        result = []
        for evidence in outstanding:
            detail = evidence["detail"]
            anchor = detail.get("anchor") or {}
            path = anchor.get("path")
            unchanged = (
                path in declares_inputs and hashes.get(path) == anchor.get("sha256")
                and bool(anchor.get("runtime_files"))
                and all(hashes.get(name) == digest for name, digest in anchor["runtime_files"].items())
            )
            result.append({
                "evidence_id": evidence["evidence_id"], "state": "confirmed_unchanged" if unchanged else "needs_recheck",
                "target": proposal["proposal_id"], "target_version": version, "summary": evidence["summary"],
                "constraints": detail["violated_constraint_ids"],
                **({"retained_anchor": anchor} if unchanged else {}),
            })
        return result

    def _advance_frozen_rechecks(self, run, docket) -> bool:
        run_id = run["run_id"]
        key_pool = getattr(self, "_frozen_recheck_futures", None)
        if key_pool is None:
            key_pool = self._frozen_recheck_futures = {}
        receipts = self.run_dir(run_id) / "rechecks"
        failed = getattr(self, "_frozen_recheck_errors", None)
        if failed is None:
            failed = self._frozen_recheck_errors = set()
        latest = self.store.latest_proposal_versions(run_id)
        pending = False
        for proposal in docket["proposals"]:
            if latest[proposal["proposal_id"]]["version"] != proposal["version"]:
                continue
            for item in proposal.get("mandatory_rechecks", []):
                evidence = self.store.evidence(run_id, item["evidence_id"])
                candidate = evidence_replay.replay_candidate(run, proposal, evidence)
                if candidate is None:
                    continue
                key = candidate["replay_key"]
                if key in failed:
                    continue
                future = key_pool.get(key)
                if future is not None:
                    if not future.done():
                        pending = True
                        continue
                    del key_pool[key]
                    try:
                        future.result()
                    except (protocol.ProtocolError, OSError, ValueError) as exc:
                        failed.add(key)
                        self.store.emit_now(run_id, "frozen_recheck_unavailable", data={
                            "target": candidate["proposal_id"], "target_version": candidate["version"],
                            "evidence_id": candidate["old_evidence_id"], "error": str(exc),
                        })
                        continue
                    if not (receipts / f"{key}.json").is_file():
                        continue
                path = receipts / f"{key}.json"
                if path.is_file():
                    receipt = loads(path.read_text(encoding="utf-8"), {})
                    if receipt.get("binding") != candidate or receipt.get("status") != "passed":
                        continue
                    changed = self._commit_frozen_recheck(run, candidate, path)
                    pending = changed or pending
                    continue
                key_pool[key] = self._review_pool.submit(evidence_replay.run_replay, run, candidate, receipts)
                key_pool[key].add_done_callback(lambda _f: self.store.notify_change())
                pending = True
        return pending

    def _commit_frozen_recheck(self, run, candidate, path) -> bool:
        run_id = run["run_id"]
        key = candidate["replay_key"]
        current_reference = dict(reference_manifest(run))
        with self.store.tx() as conn:
            fresh = self.store.run(run_id)
            latest = self.store.latest_proposal_versions(run_id).get(candidate["proposal_id"]) or {}
            if (fresh["cancel_requested"] or fresh["phase"] != protocol.PHASE_EXCHANGING
                    or fresh["constraints"] != candidate["constraints"] or latest.get("version") != candidate["version"]
                    or current_reference != candidate["reference"]):
                return False
            if self.store.find_evidence_by_fingerprint(run_id, key):
                return False
            evidence_id = self.store.alloc(conn, "evidence", "ev-", 4)
            self.store.add_evidence(
                conn, run_id=run_id, evidence_id=evidence_id, hub_id=None, summary="冻结复核命令通过",
                conditions="当前候选与参考输入摘要", status="verified", source_kind="recheck",
                source_ref=str(path), path=str(path), sha256=protocol.file_sha256(str(path)),
                target_proposal_id=candidate["proposal_id"], target_version=candidate["version"], fingerprint=key,
                detail={"constraint_refs": candidate["constraint_ids"], "challenge_outcome": "refuted",
                        "rechecks_evidence_id": candidate["old_evidence_id"],
                        "replayed_reference": candidate["reference"], "target_tree_sha": key},
            )
            self.store.emit(conn, run_id, "frozen_recheck_passed", data={
                "evidence_id": evidence_id, "previous_evidence_id": candidate["old_evidence_id"],
                "target": candidate["proposal_id"], "target_version": candidate["version"], "receipt": str(path),
            })
        return True

    def _record_branch_vote(self, run, hub, action, turn_id):
        docket = self._branch_docket(run["run_id"])
        if not docket or action["docket_sha256"] != docket["sha256"]:
            raise protocol.ProtocolError("ballot does not match the current docket")
        eligible = {proposal_ref(item): item for item in docket["proposals"] if item["eligible"]}
        checkpoint = run["limits"].get("reconsideration") or {}
        evidence_ids = {item["evidence_id"] for item in docket["evidence"]}
        ballots = [row for row in self._branch_messages(run["run_id"], "ballot_vote")
                   if row["from_hub"] == hub["hub_id"]]
        previous = {
            proposal_ref(vote)
            for row in ballots if row["payload"]["docket_sha256"] == docket["sha256"]
            for vote in row["payload"]["votes"]
        }
        previous_versions = [
            {**vote, "message_id": row["message_id"], "docket_sha256": row["payload"]["docket_sha256"]}
            for row in ballots if row["payload"]["docket_sha256"] != docket["sha256"]
            for vote in row["payload"]["votes"]
        ]
        seen = set()
        for vote in action["votes"]:
            ref = proposal_ref(vote)
            if ref not in eligible or ref in seen:
                raise protocol.ProtocolError(f"unknown or duplicate ballot version {ref}")
            if set(vote["evidence_ids"]) - evidence_ids:
                raise protocol.ProtocolError(f"{ref} cites evidence outside the docket")
            change = vote.get("change")
            decision = eligible[ref].get("decision_key") or reconsideration.decision_key(run["run_id"], eligible[ref])
            inherited = (checkpoint.get("previous_ballots", {}).get(decision) or {}).get(hub["hub_id"])
            if change or checkpoint or previous_versions:
                older = next((old for old in reversed(previous_versions)
                              if old.get("decision_key") == decision or (
                                  old["proposal_id"] == vote["proposal_id"] and old["version"] <= vote["version"]
                              )), inherited)
                if older is None:
                    vote.pop("change", None)
                    vote["vote_stage"] = "first_vote"
                elif older["verdict"] != vote["verdict"] and not change:
                    raise protocol.ProtocolError(f"{ref} 的改票须说明事实反证或方案权衡")
                elif change and older["verdict"] != vote["verdict"] and change["kind"] == "empirical_refutation":
                    verified = any(
                        entry["evidence_id"] in vote["evidence_ids"] and entry["status"] == "verified"
                        and entry["target_proposal_id"] == vote["proposal_id"]
                        and entry["target_version"] == vote["version"]
                        for entry in docket["evidence"]
                    )
                    if not verified:
                        raise protocol.ProtocolError(f"{ref} 的事实改票缺少绑定当前版本的核验证据")
                elif change and set(change.get("constraint_refs", [])) - set(range(1, len(run["constraints"]) + 1)):
                    raise protocol.ProtocolError(f"{ref} 的权衡引用了不存在的硬约束")
                if older and older["verdict"] != vote["verdict"]:
                    if inherited and change["kind"] == "tradeoff_concession" and not change.get("cost"):
                        raise protocol.ProtocolError(f"{ref} 的跨轮权衡须说明代价")
                    vote["vote_stage"] = "changed"
                    vote["previous_vote"] = {
                        key: older.get(key) for key in (
                            "run_id", "docket_sha256", "proposal_id", "version", "message_id", "verdict", "reason",
                        )
                    }
                    vote["previous_vote"]["run_id"] = older.get("run_id") or run["run_id"]
                elif older:
                    vote["vote_stage"] = "reaffirmed"
            vote["decision_key"] = decision
            vote["run_id"] = run["run_id"]
            vote["docket_sha256"] = docket["sha256"]
            seen.add(ref)
        action = {
            **action,
            "votes": [vote for vote in action["votes"] if proposal_ref(vote) not in previous],
        }
        with self.store.tx() as conn:
            self.store.add_message(
                conn,
                run_id=run["run_id"],
                kind="ballot_vote",
                from_hub=hub["hub_id"],
                to=[],
                payload=action,
                dedupe_key=f"ballot:{turn_id}",
            )
        return {"kind": "ballot_vote"}

    def _tick_branch_ballot(self, run):
        run_id = run["run_id"]
        opened = self._branch_messages(run_id, "ballot_open")[-1]
        docket = opened["payload"]
        if self._busy_count(run_id):
            return
        if docket["constraints"] != run["constraints"] or docket.get("goal") != run["limits"].get("goal"):
            with self.store.tx() as conn:
                self.store.set_phase(
                    conn,
                    run_id,
                    protocol.PHASE_EXCHANGING,
                    reason="hard constraints changed during voting",
                )
            return
        eligible = {proposal_ref(item) for item in docket["proposals"] if item["eligible"]}
        packet = {**docket, "proposals": [item for item in docket["proposals"] if item["eligible"]]}
        votes = {seat: {} for seat in docket["seats"]}
        for row in self._branch_messages(run_id, "ballot_vote"):
            if row["payload"]["docket_sha256"] == docket["sha256"]:
                votes[row["from_hub"]].update({proposal_ref(vote): vote for vote in row["payload"]["votes"]})
        history = self.store.turns(run_id, limit=-1)
        prior = (run["limits"].get("reconsideration") or {}).get("previous_ballots", {})
        for row in self._branch_messages(run_id, "ballot_vote"):
            if row["payload"]["docket_sha256"] == docket["sha256"]:
                continue
            for vote in row["payload"]["votes"]:
                if key := vote.get("decision_key"):
                    prior = {**prior, key: {**prior.get(key, {}), row["from_hub"]: vote}}
        launched = False
        for hub in self.store.hubs(run_id):
            seat = hub["hub_id"]
            missing = sorted(eligible - votes[seat].keys())
            since = max(opened["created_at"], (hub.get("detail") or {}).get("retried_at") or "")
            attempts = sum(
                turn["hub_id"] == seat
                and turn["purpose"] == "vote"
                and turn["state"] != "interrupted"
                and turn["started_at"] >= since
                for turn in history
            )
            if not missing or attempts >= 2 or hub["status"] == protocol.HUB_UNAVAILABLE:
                continue
            codec = self._blind_codec(run, seat)
            if codec is not None:
                seat_packet, seat_missing = codec.mask_ballot_packet(docket, missing)
                ballot_contract = prompts.BALLOT_CONTRACT_BLIND
            else:
                seat_packet = packet
                seat_missing = missing
                ballot_contract = prompts.BALLOT_CONTRACT
            previous_choices = [
                {"decision_key": key, "verdict": records[seat]["verdict"],
                 "reason": codec.mask_text(records[seat]["reason"]) if codec else records[seat]["reason"]}
                for key, records in prior.items() if seat in records
            ]
            prompt = "\n".join([
                prompts.task_block(run),
                "只对下列投票候选里的精确版本表决，逐项给出理由。支持表示该版本可以实施。",
                "对明确指标给证据，对指标权衡保留分歧。弃权用 abstain。只返回 ballot，不修改方案。",
                ballot_contract,
                *(["同一 decision_key 的上一版投票如下。改票时提交 change.kind。事实型引用当前候选核验证据。"
                   "权衡型填写 dimension、cost、constraint_refs、acceptance。",
                   protocol.canonical_json(previous_choices)] if previous_choices else []),
                "本席缺票 " + ", ".join(seat_missing),
                protocol.canonical_json(seat_packet),
            ])
            launched |= self._launch_turn(
                run, hub, purpose="vote", prompt=prompt, cards=[], round_index=hub["rounds_completed"]
            )
        if launched or self._busy_count(run_id):
            return
        self._compile_branch_plan(run, docket, votes)

    def _compile_branch_plan(self, run, docket, votes):
        run_id = run["run_id"]
        project = pathlib.Path(run["project_dir"]).resolve() if run["project_dir"] else None
        buckets = {"consensus": [], "alternatives": [], "branches": [], "pending": [], "excluded": []}
        risks = self.propagation_risk(run_id, candidates=docket["proposals"])["by_proposal"]
        for proposal in docket["proposals"]:
            item = dict(proposal)
            ref = proposal_ref(item)
            item["unverified_dependency_risk"] = risks[ref]
            item["id"] = f"{item['proposal_id'].replace('proposal-', 'branch-', 1)}-v{item['version']}"
            item["votes"] = {seat: ballot.get(ref) for seat, ballot in votes.items()}
            conf_values = [
                v["confidence"]
                for v in item["votes"].values()
                if isinstance(v, dict) and isinstance(v.get("confidence"), int)
            ]
            evidence_backed_votes = sum(
                1
                for v in item["votes"].values()
                if isinstance(v, dict) and v.get("basis") == "verified_evidence" and bool(v.get("evidence_ids"))
            )
            item["vote_summary"] = {
                "mean_confidence": round(sum(conf_values) / len(conf_values), 1) if conf_values else None,
                "min_confidence": min(conf_values) if conf_values else None,
                "evidence_backed_votes": evidence_backed_votes,
                "total_votes": sum(1 for v in item["votes"].values() if v is not None),
            }
            item["tasks"] = [self._branch_task_inputs(task, project)
                             for task in item["original"].get("execution_tasks") or []]
            item["needs_detail"] = [
                {"title": task["title"], "reason": issue}
                for task in item["tasks"] if (issue := handoff.task_issue(task))
            ]
            if item["violations"]:
                buckets["excluded"].append(item)
            elif item.get("mandatory_rechecks"):
                buckets["pending"].append(item)
            elif item["eligible"]:
                verdicts = [v["verdict"] if v else "missing" for v in item["votes"].values()]
                if all(v == "support" for v in verdicts):
                    buckets["consensus"].append(item)
                elif "missing" not in verdicts and "object" in verdicts:
                    buckets["branches"].append(item)
                else:
                    buckets["pending"].append(item)
        claims: dict[str, set[str]] = {}
        for item in buckets["consensus"]:
            try:
                targets = {self._target_path(path).casefold()
                           for task in item["tasks"] for path in task["target_files"]}
            except protocol.ProtocolError:
                continue  # The scope validator reports the invalid target.
            for target in targets:
                claims.setdefault(target, set()).add(item["id"])
        overlapping = set().union(*(owners for owners in claims.values() if len(owners) > 1))
        buckets["alternatives"] = [item for item in buckets["consensus"] if item["id"] in overlapping]
        remaining_consensus = [item for item in buckets["consensus"] if item["id"] not in overlapping]

        selectable_all = [*buckets["alternatives"], *buckets["branches"]]
        alt_groups, member_to_group, item_targets = _cluster_conflict_groups(
            selectable_all, self._target_path
        )
        attached_consensus: list[dict[str, Any]] = []
        cross_group_consensus: list[dict[str, Any]] = []
        incompatible_integrations = set()

        if selectable_all and remaining_consensus:
            selectable_outputs: set[str] = set().union(*(item_targets.values())) if item_targets else set()
            moved_outputs = set(selectable_outputs)
            dependent_ids: set[str] = set()
            changed = True
            while changed:
                changed = False
                for item in remaining_consensus:
                    if item["id"] in dependent_ids:
                        continue
                    deps: set[str] = set()
                    for task in item["tasks"]:
                        for key in ("depends_on", "requires_common"):
                            for path in task.get(key) or []:
                                try:
                                    deps.add(self._target_path(path).casefold())
                                except protocol.ProtocolError:
                                    pass
                    if deps & moved_outputs:
                        dependent_ids.add(item["id"])
                        for task in item["tasks"]:
                            for path in task.get("target_files") or []:
                                try:
                                    moved_outputs.add(self._target_path(path).casefold())
                                except protocol.ProtocolError:
                                    pass
                        changed = True

            still_common = [item for item in remaining_consensus if item["id"] not in dependent_ids]
            dependent_items = [item for item in remaining_consensus if item["id"] in dependent_ids]
            still_common_outputs: set[str] = set()
            for item in still_common:
                for task in item["tasks"]:
                    for path in task.get("target_files") or []:
                        try:
                            still_common_outputs.add(self._target_path(path).casefold())
                        except protocol.ProtocolError:
                            pass

            # 1) Single-alternative attachment (existing behavior for single-group alternatives).
            attached_to_map: dict[str, list[str]] = {item["id"]: [] for item in dependent_items}
            for alt in buckets["alternatives"]:
                alt_tasks = list(alt["tasks"])
                alt_own_outputs = set(item_targets.get(alt["id"], set()))
                alt_attached_refs: list[str] = []
                attached_here: set[str] = set()
                progress = True
                while progress:
                    progress = False
                    for shared in dependent_items:
                        if shared["id"] in attached_here:
                            continue
                        try:
                            shared_own = {
                                self._target_path(path).casefold()
                                for task in shared["tasks"]
                                for path in task.get("target_files") or []
                            }
                            shared_deps = {
                                self._target_path(path).casefold()
                                for task in shared["tasks"]
                                for key in ("depends_on", "requires_common")
                                for path in task.get(key) or []
                            }
                        except protocol.ProtocolError:
                            continue
                        if shared_own & alt_own_outputs:
                            continue
                        external_deps = shared_deps - shared_own
                        if not (external_deps & alt_own_outputs):
                            continue
                        if not external_deps.issubset(alt_own_outputs | still_common_outputs):
                            continue
                        ref_str = proposal_ref(shared)
                        for task in shared["tasks"]:
                            new_deps: list[str] = []
                            new_req_common: list[str] = []
                            for key in ("depends_on", "requires_common"):
                                for raw_p in task.get(key) or []:
                                    norm_p = self._target_path(raw_p).casefold()
                                    if norm_p in still_common_outputs and norm_p not in (alt_own_outputs | shared_own):
                                        if raw_p not in new_req_common:
                                            new_req_common.append(raw_p)
                                    else:
                                        if raw_p not in new_deps:
                                            new_deps.append(raw_p)
                            alt_tasks.append({
                                **task,
                                "depends_on": new_deps,
                                "requires_common": new_req_common,
                                "proposal": task.get("proposal") or ref_str,
                                "approach": task.get("approach") or shared["approach"],
                                "attached_from": ref_str,
                            })
                        alt_own_outputs.update(shared_own)
                        attached_here.add(shared["id"])
                        alt_attached_refs.append(ref_str)
                        attached_to_map[shared["id"]].append(alt["id"])
                        progress = True
                alt["tasks"] = alt_tasks
                alt["attached_proposals"] = alt_attached_refs
                item_targets[alt["id"]] = set(alt_own_outputs)
                selectable_outputs.update(alt_own_outputs)
                alt_gid = member_to_group.get(alt["id"])
                if alt_gid:
                    for g in alt_groups:
                        if g["id"] == alt_gid:
                            g["targets"] = sorted(set(g["targets"]) | alt_own_outputs)
                            break

            # 2) Cross-group consensus items (depending on outputs across >=2 conflict groups,
            #    or depending on divergent branches) are orchestrated as on-demand downstream
            #    integration scopes without blocking single-module sign-off.
            unattached = [s for s in dependent_items if not attached_to_map[s["id"]]]
            selectable_order = [item["id"] for item in selectable_all]
            cross_ids: set[str] = set()
            cross_outputs: set[str] = set()
            cross_req_groups: dict[str, set[str]] = {}
            cross_all_sel_deps: dict[str, set[str]] = {}
            target_to_groups: dict[str, set[str]] = {}
            for g in alt_groups:
                for t in g["targets"]:
                    target_to_groups.setdefault(t, set()).add(g["id"])

            c_progress = True
            while c_progress:
                c_progress = False
                for shared in unattached:
                    if shared["id"] in cross_ids:
                        continue
                    try:
                        shared_own = {
                            self._target_path(path).casefold()
                            for task in shared["tasks"]
                            for path in task.get("target_files") or []
                        }
                        shared_deps = {
                            self._target_path(path).casefold()
                            for task in shared["tasks"]
                            for key in ("depends_on", "requires_common")
                            for path in task.get(key) or []
                        }
                    except protocol.ProtocolError:
                        continue
                    if shared_own & (selectable_outputs | still_common_outputs | cross_outputs):
                        continue
                    external_deps = shared_deps - shared_own
                    if not external_deps.issubset(still_common_outputs | selectable_outputs | cross_outputs):
                        continue
                    sel_deps = external_deps - still_common_outputs - cross_outputs
                    req_groups: set[str] = set()
                    total_sel_deps = set(sel_deps)
                    # Inherit required groups and selectable deps from any cross-group item this one depends on.
                    for prev_c in cross_group_consensus:
                        prev_own = {
                            self._target_path(path).casefold()
                            for task in prev_c["tasks"]
                            for path in task.get("target_files") or []
                        }
                        if external_deps & prev_own:
                            req_groups.update(cross_req_groups.get(prev_c["id"], set()))
                            total_sel_deps.update(cross_all_sel_deps.get(prev_c["id"], set()))
                    for dep in total_sel_deps:
                        req_groups.update(target_to_groups.get(dep) or set())
                    if not total_sel_deps or not req_groups:
                        continue
                    # Reuse the exact same conflict-free combo solver as plan_cross_group_scopes
                    # so bridged conflict groups (where a conflict-free subset covers all deps) stay signable.
                    if not find_conflict_free_combos(
                        selectable_order,
                        item_targets,
                        total_sel_deps,
                        max_combos=1,
                        raise_on_limit=False,
                    ):
                        incompatible_integrations.add(shared["title"])
                        continue
                    cross_ids.add(shared["id"])
                    cross_outputs.update(shared_own)
                    cross_req_groups[shared["id"]] = req_groups
                    cross_all_sel_deps[shared["id"]] = total_sel_deps
                    cross_group_consensus.append({
                        **shared,
                        "required_groups": sorted(req_groups),
                        "required_targets": sorted(sel_deps),
                        "execution_error": self._branch_inputs_error(project, shared["tasks"]),
                    })
                    c_progress = True

            for shared in dependent_items:
                if attached_to_map[shared["id"]]:
                    attached_consensus.append({
                        **shared,
                        "attached_to": attached_to_map[shared["id"]],
                    })
                elif shared["id"] not in cross_ids:
                    still_common.append(shared)
            buckets["consensus"] = still_common
        else:
            buckets["consensus"] = remaining_consensus

        common_tasks = [task for item in buckets["consensus"] for task in item["tasks"]]
        common_error = self._branch_scope_error(common_tasks) or self._branch_inputs_error(project, common_tasks)
        if incompatible_integrations:
            common_error = "联合任务没有兼容的上游组合：" + "、".join(sorted(incompatible_integrations))
        if any(task["requires_common"] for task in common_tasks):
            common_error = "共用任务应通过 depends_on 声明同包依赖"
        selectable = [*buckets["alternatives"], *buckets["branches"]]
        for item in selectable:
            item["execution_error"] = (
                self._branch_scope_error(item["tasks"], common_tasks)
                or self._branch_inputs_error(project, item["tasks"])
            )
        executable = any(item["tasks"] and not item["execution_error"] for item in selectable)
        body = {
            "workflow": "branched",
            **buckets,
            "alternative_groups": alt_groups,
            "attached_consensus": attached_consensus,
            "cross_group_consensus": cross_group_consensus,
            "docket": docket,
            "title": "确定性计票与分支签发",
            "summary": "共用任务、全票备选、分歧、待确认和已证实排除项",
            "items": [
                {"proposal_id": item["proposal_id"], "version": item["version"]}
                for item in buckets["consensus"]
            ],
            "execution_tasks": common_tasks,
            "common_error": common_error,
            "approval_ready": bool(common_tasks or executable) and not common_error,
            "blocking_failures": [common_error] if common_error else [],
        }
        body = self._with_abstention_trials(body, project)
        with self.store.tx() as conn:
            fresh_run = self.store.run(run_id)
            if fresh_run["cancel_requested"] or fresh_run["phase"] in protocol.TERMINAL_PHASES:
                return
            if (
                fresh_run["constraints"] != docket["constraints"]
                or fresh_run["limits"].get("goal") != docket.get("goal")
            ):
                if fresh_run["phase"] == protocol.PHASE_VOTING:
                    self.store.set_phase(
                        conn,
                        run_id,
                        protocol.PHASE_EXCHANGING,
                        reason="goal or hard constraints changed before ballot finalized; reopen discussion",
                    )
                return
            version = self.store.next_seq(conn, f"branch-plan:{run_id}")
            self.store.add_plan(
                conn,
                run_id=run_id,
                plan_id="branch-plan",
                version=version,
                author_hub="platform",
                sha256=protocol.canonical_sha256(body),
                body=body,
            )
            self._enter_awaiting_approval(fresh_run, self.store.plan_version(run_id, "branch-plan", version))

    def _with_abstention_trials(self, body: dict, project: pathlib.Path | None) -> dict:
        """Offer independent trials without reassigning any consensus dependencies."""
        pending, trials = [], []
        common_tasks = body.get("execution_tasks") or []
        for item in body.get("pending") or []:
            verdicts = {vote["verdict"] if vote else "missing" for vote in item["votes"].values()}
            if item["eligible"] and verdicts == {"support", "abstain"}:
                trials.append({
                    **item, "selection_reason": "abstention",
                    "execution_error": self._branch_scope_error(item["tasks"], common_tasks)
                    or self._branch_inputs_error(project, item["tasks"]),
                })
            else:
                pending.append(item)
        if not trials:
            return body
        return {
            **body, "pending": pending, "branches": [*body["branches"], *trials],
            "approval_ready": not body["common_error"] and (
                body["approval_ready"] or any(item["tasks"] and not item["execution_error"] for item in trials)
            ),
        }

    def compare_candidates(
        self,
        run_id: str,
        *,
        stage: str = "docket",
        candidates: Sequence[str] | None = None,
        route: str | dict[str, Any] | None = None,
        judge_fn=None,
    ) -> dict[str, Any]:
        from .comparator import PairwiseComparator
        from .scheduler import RunStateError

        run = self.store.run(run_id)
        if not branched(run):
            raise RunStateError("pairwise branch comparison is only supported for branched workflow runs")
        author_adapters = {
            str((h.get("route") or {}).get("adapter") or "")
            for h in self.store.hubs(run_id)
            if (h.get("route") or {}).get("adapter")
        }
        try:
            judge_route = PairwiseComparator.resolve_judge_route(
                self.config, run, author_adapters, route_override=route
            )
            comp = PairwiseComparator(
                self.config,
                self.store,
                self.run_dir(run_id),
                judge_route=judge_route,
                judge_fn=judge_fn,
            )
            return comp.compare(run, stage=stage, candidates=candidates)
        except ValueError as exc:
            raise RunStateError(str(exc)) from exc

    def _tick_branch_awaiting_approval(self, run):
        """Reopen discussion if the latest awaiting-approval docket fell behind current goal/constraints."""
        run_id = run["run_id"]
        if self.store.granted_approval(run_id) is not None:
            return
        plan = self.store.latest_plan(run_id)
        docket = (plan.get("body") or {}).get("docket") if plan else None
        stale = (
            plan is None
            or plan.get("status") != "candidate"
            or not isinstance(docket, dict)
            or docket.get("constraints") != run["constraints"]
            or docket.get("goal") != run["limits"].get("goal")
        )
        if not stale:
            project = pathlib.Path(run["project_dir"]).resolve() if run["project_dir"] else None
            body = self._with_abstention_trials(plan["body"], project)
            if body is plan["body"]:
                return
            with self.store.tx() as conn:
                fresh = self.store.run(run_id)
                if (
                    fresh["phase"] != protocol.PHASE_AWAITING_APPROVAL
                    or fresh["cancel_requested"]
                    or self.store.granted_approval(run_id) is not None
                    or self.store.latest_plan(run_id)["sha256"] != plan["sha256"]
                    or fresh["constraints"] != docket["constraints"]
                    or fresh["limits"].get("goal") != docket.get("goal")
                ):
                    return
                version = self.store.next_seq(conn, f"branch-plan:{run_id}")
                digest = protocol.canonical_sha256(body)
                self.store.set_plan_status(conn, run_id, plan["plan_id"], plan["version"], "invalid")
                self.store.add_plan(conn, run_id=run_id, plan_id=plan["plan_id"], version=version,
                                    author_hub="platform", sha256=digest, body=body)
                self.store.emit(conn, run_id, "approval_requested", data={
                    "plan_id": plan["plan_id"], "version": version, "plan_sha256": digest,
                    "reason": "abstention trials available",
                })
            return
        with self.store.tx() as conn:
            fresh = self.store.run(run_id)
            if (
                fresh["phase"] != protocol.PHASE_AWAITING_APPROVAL
                or fresh["cancel_requested"]
                or self.store.granted_approval(run_id) is not None
            ):
                return
            if plan is not None and plan.get("status") == "candidate":
                self.store.set_plan_status(
                    conn, run_id, plan["plan_id"], plan["version"], "invalid"
                )
            if not adaptive(fresh):
                next_round = max((hub["rounds_completed"] for hub in self.store.hubs(run_id)), default=0) + 2
                limits = {
                    **fresh["limits"],
                    "max_hub_rounds": max(next_round, int(fresh["limits"].get("max_hub_rounds") or 4)),
                }
                self.store.update_run(conn, run_id, limits_json=dumps(limits))
            self.store.set_phase(
                conn,
                run_id,
                protocol.PHASE_EXCHANGING,
                reason="awaiting-approval docket is stale after goal or constraint update; reopen discussion",
            )

    def _branch_task_inputs(self, task, project):
        try:
            generated = {
                self._target_path(path).casefold()
                for key in ("depends_on", "requires_common") for path in task[key]
            }
            inputs = []
            for path in task.get("inputs", []):
                relative = self._target_path(path)
                if relative.casefold() not in generated or (project and (project / relative).exists()):
                    inputs.append(path)
        except protocol.ProtocolError:
            return task  # Preserve malformed declarations for validation.
        return {**task, "inputs": inputs}

    def _branch_scope_error(self, tasks, common=()):
        try:
            self._validate_execution_tasks(tasks)
            for task in tasks:
                handoff.task_paths(task, self._target_path)
            owners = {
                self._target_path(path).casefold(): i
                for i, task in enumerate(tasks)
                for path in task["target_files"]
            }
            graph = graphlib.TopologicalSorter()
            for i, task in enumerate(tasks):
                keys = [self._target_path(path).casefold() for path in task["depends_on"]]
                for path in task["requires_common"]:
                    self._target_path(path)
                deps = {owners[key] for key in keys if key in owners}
                if any(tasks[j]["stage"] > task["stage"] for j in deps):
                    return f"{task['title']} 的依赖与阶段顺序冲突"
                graph.add(i, *deps)
            graph.prepare()
        except (protocol.ProtocolError, graphlib.CycleError) as exc:
            return str(exc)
        return None

    def _branch_input_files(self, project, inputs):
        for path in inputs:
            relative = self._target_path(path)
            leaf = project / relative if project else None
            source = leaf.resolve() if leaf else None
            if source and not source.is_relative_to(project):
                raise protocol.ProtocolError(f"项目输入已离开工作区 {path}")
            if not source or not source.exists():
                raise handoff.InputUnavailable(f"项目输入不可读取 {path}")
            files = [leaf] if source.is_file() else sorted(item for item in leaf.rglob("*") if item.is_file())
            if not files:
                raise handoff.InputUnavailable(f"项目输入目录没有文件 {path}")
            for item in files:
                resolved = item.resolve()
                if not resolved.is_relative_to(project):
                    raise protocol.ProtocolError(f"项目输入已离开工作区 {item.relative_to(project).as_posix()}")
                yield item.relative_to(project).as_posix(), resolved

    def _branch_inputs_error(self, project, tasks):
        try:
            for task in tasks:
                for path in task.get("inputs", []):
                    try:
                        list(self._branch_input_files(project, [path]))
                    except handoff.InputUnavailable:
                        continue
        except (protocol.ProtocolError, OSError) as exc:
            return str(exc)
        return None

    def _freeze_task_inputs(self, task, project, shared):
        declared = {}
        missing = []
        for path in task.get("inputs", []):
            try:
                for relative, source in self._branch_input_files(project, [path]):
                    if relative not in shared:
                        shared[relative] = protocol.file_sha256(str(source))
                    declared[relative] = shared[relative]
            except handoff.InputUnavailable as exc:
                missing.append(str(exc))
        if missing:
            return {**task, "project_inputs": declared,
                    "needs_detail": "；".join(filter(None, (task.get("needs_detail"), *missing)))}
        return {**task, "project_inputs": declared}

    def _branch_delivery_verifiers(self, run: dict) -> list[dict]:
        """Resolve delivery-stage joint verifiers frozen at approval time."""
        configured = [
            item
            for item in (self.config.get("verifiers") or [])
            if item.get("stage") == "delivery" and item.get("name")
        ]
        requested = (run.get("limits") or {}).get("joint_verifiers")
        if requested is not None:
            return self._joint_verifiers(list(requested))
        return [
            {
                "name": str(item["name"]),
                "argv": list(item["argv"]),
                "timeout_seconds": int(item.get("timeout_seconds") or 120),
            }
            for item in configured
            if isinstance(item.get("argv"), list) and item["argv"]
        ]

    def _branch_sub_route(
        self, run: dict, scope_id: str, scope: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if isinstance(scope, dict):
            frozen = scope.get("route")
            if isinstance(frozen, dict) and frozen.get("adapter"):
                return dict(frozen)
        overrides = (run.get("limits") or {}).get("branch_sub_routes") or {}
        override = overrides.get(scope_id)
        if isinstance(override, str) and override:
            return resolve_route(self.config, override)
        if isinstance(override, dict) and override.get("adapter"):
            return dict(override)
        return dict((run.get("roles") or {}).get("sub") or (run.get("roles") or {}).get("hub") or {})

    def _sign_branch_plan(self, run, plan, branches):
        body = plan["body"]
        if branches is None:
            raise protocol.ProtocolError("明确选择分支，或提交空数组签发共识")
        if not isinstance(branches, list) or any(not isinstance(item, str) for item in branches):
            raise protocol.ProtocolError("branches must be an array of branch IDs")
        ids = list(dict.fromkeys(branches))
        options = {item["id"]: item for item in [*body.get("alternatives", []), *body["branches"]]}
        if (
            body["common_error"]
            or body["docket"]["constraints"] != run["constraints"]
            or body["docket"].get("goal") != run["limits"].get("goal")
        ):
            raise protocol.ProtocolError(body["common_error"] or "硬约束已更新，请等待重新表决")
        if set(ids) - options.keys():
            raise protocol.ProtocolError("分支 ID 不属于此签发版本")
        attached_by_ref = {
            proposal_ref(item): item for item in (body.get("attached_consensus") or [])
        }
        scopes = []
        project = pathlib.Path(run["project_dir"]).resolve() if run["project_dir"] else None
        inputs = {}
        for scope, items in [("common", body["consensus"]), *((key, [options[key]]) for key in ids)]:
            tasks = []
            for item in items:
                if self._branch_violations(run, item):
                    raise protocol.ProtocolError(f"{proposal_ref(item)} 已证实违反硬约束")
                if self._branch_mandatory_rechecks(run, item):
                    raise protocol.ProtocolError(f"{proposal_ref(item)} 的历史阻塞证据待复核")
                for ref_str in item.get("attached_proposals") or []:
                    attached_item = attached_by_ref.get(ref_str)
                    if attached_item and self._branch_violations(run, attached_item):
                        raise protocol.ProtocolError(f"{ref_str} 已证实违反硬约束")
                    if attached_item and self._branch_mandatory_rechecks(run, attached_item):
                        raise protocol.ProtocolError(f"{ref_str} 的历史阻塞证据待复核")
                if item.get("execution_error"):
                    raise protocol.ProtocolError(item["execution_error"])
                if scope != "common" and not item["tasks"]:
                    raise protocol.ProtocolError(f"{scope} 缺少可执行任务")
                for task in item["tasks"]:
                    tasks.append({
                        **self._freeze_task_inputs(task, project, inputs),
                        "proposal": task.get("proposal") or proposal_ref(item),
                        "approach": task.get("approach") or item["approach"],
                    })
            if tasks:
                scopes.append({
                    "id": scope,
                    "tasks": tasks,
                    "integration_write_paths": [
                        path for item in items
                        for path in (item.get("original") or {}).get("integration_write_paths", [])
                    ],
                    "public_contracts": [
                        contract for item in items
                        for contract in (item.get("original") or {}).get("public_contracts", [])
                    ],
                    "artifact_dispositions": [
                        item for proposal in items
                        for item in (proposal.get("original") or {}).get("artifact_dispositions", [])
                    ],
                    **{
                        field: [value for proposal in items for value in (proposal.get("original") or {}).get(field, [])]
                        for field in ("changed_artifacts", "changed_contracts")
                    },
                    "route": self._branch_sub_route(run, scope),
                    "sha256": protocol.canonical_sha256(tasks),
                    **({"selection_reason": "abstention"}
                       if scope != "common" and items[0].get("selection_reason") == "abstention" else {}),
                })
        cross_by_ref = {
            proposal_ref(item): item for item in (body.get("cross_group_consensus") or [])
        }
        for int_spec in plan_cross_group_scopes(body, ids, self._target_path):
            for ref_str in int_spec.get("source_proposals") or []:
                c_item = cross_by_ref.get(ref_str)
                if c_item and self._branch_violations(run, c_item):
                    raise protocol.ProtocolError(f"{ref_str} 已证实违反硬约束")
                if c_item and self._branch_mandatory_rechecks(run, c_item):
                    raise protocol.ProtocolError(f"{ref_str} 的历史阻塞证据待复核")
                if c_item and c_item.get("execution_error"):
                    raise protocol.ProtocolError(c_item["execution_error"])
            scope_err = self._branch_scope_error(int_spec["tasks"], body.get("execution_tasks") or [])
            if scope_err:
                raise protocol.ProtocolError(scope_err)
            int_tasks = [self._freeze_task_inputs(task, project, inputs) for task in int_spec["tasks"]]
            if int_tasks:
                scopes.append({
                    "id": int_spec["id"],
                    "kind": "integration",
                    "requires_scopes": list(int_spec["requires_scopes"]),
                    "source_proposals": list(int_spec.get("source_proposals") or []),
                    "tasks": int_tasks,
                    "route": self._branch_sub_route(run, int_spec["id"]),
                    "sha256": protocol.canonical_sha256(int_tasks),
                })
        if not scopes:
            raise protocol.ProtocolError("签发范围没有可执行任务")
        scopes, deferred = handoff.ready_scopes(scopes, self._target_path)
        if not scopes:
            raise protocol.ProtocolError("所有选中任务仍须补细节：" + "；".join(
                f"{item['title']}：{item['reason']}" for item in deferred
            ))
        checkpoint = run["limits"].get("reconsideration")
        resolved = reconsideration.bind_scopes(scopes, checkpoint, self._target_path) if checkpoint else None
        if resolved is not None:
            scopes = resolved
            for scope in scopes:
                if error := self._branch_scope_error(scope["tasks"]):
                    raise protocol.ProtocolError(error)
        elif checkpoint:
            baseline = {path.casefold() for path in checkpoint["artifacts"]}
            common_outputs = {path for scope in scopes if scope["id"] == "common"
                              for task in scope["tasks"] for path in task["target_files"]}
            verifiers = {check["name"] for check in checkpoint["delivery_verifiers"]}
            required_scopes = {upstream for scope in scopes for upstream in scope.get("requires_scopes", [])}
            if len(scopes) > 1:
                required_scopes.add("common")
            for scope in scopes:
                if scope["id"] in required_scopes:
                    scope["reconsideration_intermediate"] = True
                    continue
                outputs = {path for task in scope["tasks"] for path in task["target_files"]}
                declared_common = {path for task in scope["tasks"] for path in task["requires_common"]}
                covers = {p.casefold() for p in outputs | (common_outputs & declared_common)}
                task_keys = {task["task_key"] for task in scope["tasks"]}
                removed = set()
                for disposition in scope.get("artifact_dispositions", []):
                    path = self._target_path(disposition["path"]).casefold()
                    if path not in baseline:
                        raise protocol.ProtocolError(f"旧工件核验指向未归档的文件：{path}")
                    if disposition["verification_task_key"] not in task_keys and disposition["verifier"] not in verifiers:
                        raise protocol.ProtocolError(f"旧工件缺少已签发的核验归属：{path}")
                    if disposition["state"] == "superseded_revert":
                        if path in covers:
                            raise protocol.ProtocolError(f"待淘汰工件仍被声明为发布输出：{path}")
                        removed.add(path)
                missing = baseline - covers - removed
                if missing:
                    raise protocol.ProtocolError(
                        f"{scope['id']} 尚有旧工件缺少显式核验或替代任务：" + ", ".join(sorted(missing))
                    )
        joint_verifiers = (checkpoint["delivery_verifiers"] if checkpoint
                           else self._branch_delivery_verifiers(run))
        task_review = run["limits"].get("task_review")
        if task_review:
            signed_context = {
                "plan_id": plan["plan_id"], "version": plan["version"], "sha256": plan["sha256"],
                "goal": run["limits"].get("goal"), "constraints": run["constraints"],
                "scopes": copy.deepcopy(scopes), "joint_verifiers": joint_verifiers,
            }
            for scope in scopes:
                if scope.get("kind") == "retained_artifact":
                    continue
                route = scope["route"]
                if not sub_uses_adms(route["adapter"], route) or route_is_mock(route):
                    raise protocol.ProtocolError(f"{scope['id']} 的子任务路线须由 ADMS 执行")
                scope["task_review"] = task_review
        snapshot = {
            "workflow": "branched",
            "plan_id": plan["plan_id"],
            "version": plan["version"],
            "sha256": plan["sha256"],
            "selected_branches": ids,
            "scopes": scopes,
            "joint_verifiers": joint_verifiers,
            "diagnostic_probes": [
                {"name": str(item["name"]), "argv": list(item["argv"]), "timeout_seconds": item.get("timeout_seconds")}
                for item in (self.config.get("verifiers") or [])
                if item.get("stage") == "diagnostic" and item.get("name") and item.get("argv")
            ],
            "goal": run["limits"].get("goal"),
            **({"review_context": signed_context} if task_review else {}),
        }
        if deferred:
            snapshot["needs_detail"] = deferred
        snapshot["handoff_manifest"] = handoff.compile_manifest(
            run, plan, snapshot, self._target_path, permissions=self._tooling(run, role="sub")["mode"]
        )
        return snapshot

    def _start_branch_execution(self, run, snapshot, approval):
        run_id = run["run_id"]
        folder = self.run_dir(run_id) / "branches"
        folder.mkdir(exist_ok=True)
        handoff.validate_manifest(snapshot["signed"], approval_id=approval["approval_id"])
        handoff.write_json(folder / "APPROVAL.json", snapshot)
        if snapshot["signed"].get("handoff_manifest"):
            handoff.write_json(folder / "handoff_manifest.json", snapshot["signed"]["handoff_manifest"])
        with self.store.tx() as conn:
            current = self.store.run(run_id)
            if current["phase"] not in (protocol.PHASE_AWAITING_APPROVAL, protocol.PHASE_EXECUTING):
                return
            if current["phase"] != protocol.PHASE_EXECUTING:
                self.store.set_phase(
                    conn,
                    run_id,
                    protocol.PHASE_EXECUTING,
                    reason="owner approved branch selection",
                    extra={
                        "approval_id": approval["approval_id"],
                        "scopes": [scope["id"] for scope in snapshot["signed"]["scopes"]],
                    },
                )

    def supplement_handoff(self, run_id: str, task_id: str, *, actor: str, parent_sha256: str,
                           clarification: str, acceptance: list[str] | None = None) -> dict:
        """Append a local approval while existing dispatches retain their own hashes."""
        if not isinstance(clarification, str) or not clarification.strip() or len(clarification) > 16000:
            raise protocol.ProtocolError("请提供明确的任务澄清")
        if acceptance is not None and (
            not isinstance(acceptance, list) or not acceptance
            or any(not isinstance(item, str) or not item.strip() for item in acceptance)
        ):
            raise protocol.ProtocolError("验收项必须是非空文本数组")
        details = {"clarification": clarification.strip(), "acceptance": acceptance}
        with self.store.tx() as conn:
            run = self.store.run(run_id)
            snapshot = self.store.execution_manifest(run_id)
            if not snapshot or run["phase"] not in {
                protocol.PHASE_EXECUTING, protocol.PHASE_COMPLETED, protocol.PHASE_FAILED,
            } or run["cancel_requested"]:
                raise protocol.ProtocolError("当前运行不能补签")
            signed = snapshot["signed"]
            parent = signed.get("handoff_manifest")
            if not parent or parent["manifest_sha256"] != parent_sha256:
                raise protocol.ProtocolError("父签发摘要已变更")
            handoff.validate_manifest(signed, approval_id=snapshot["approval_id"])
            if parent["global"]["constraints"] != [
                {"id": i, "text": text} for i, text in enumerate(run["constraints"], 1)
            ] or signed["goal"] != run["limits"].get("goal"):
                raise protocol.ProtocolError("全局约束或目标已变更，需要重新表决签发")
            for old in snapshot.get("supplements", []):
                if old["task_id"] == task_id:
                    if old["signed"]["supplement_details"] != details:
                        raise protocol.ProtocolError("此任务已有一份局部签发")
                    return self.run_view(run_id)
            deferred = next((item for item in signed.get("needs_detail", []) if item["task_id"] == task_id), None)
            if not deferred:
                raise protocol.ProtocolError("任务不属于待补签清单")
            base_scope_id = deferred["scope_id"]
            task = copy.deepcopy(deferred["task"])
            task.pop("needs_detail", None)
            task.update({
                "handoff_task_id": task_id, "task_version": task.get("task_version", 1) + 1,
                "execution_anchor": details["clarification"],
                "purpose": task["purpose"] + "\n签发澄清：" + details["clarification"],
                "acceptance": acceptance or task["acceptance"],
            })
            frozen_inputs = task.get("project_inputs") or {}
            project = pathlib.Path(run["project_dir"]).resolve() if run["project_dir"] else None
            task = self._freeze_task_inputs(task, project, {})
            if any(task["project_inputs"].get(path) != sha for path, sha in frozen_inputs.items()):
                raise protocol.ProtocolError("补签任务此前冻结的输入版本已改变")
            if handoff.task_issue(task):
                raise protocol.ProtocolError(handoff.task_issue(task))
            scope, _ = handoff.binding_for_scope(snapshot, base_scope_id)
            route = scope["route"] if scope else self._branch_sub_route(run, base_scope_id)
            if protocol.canonical_sha256(route) != deferred["route_sha256"]:
                raise protocol.ProtocolError("原签发线路已不可用")
            owners = {
                (existing.get("supplement_of", existing["id"]), self._target_path(path).casefold()): existing["id"]
                for existing, _binding in handoff.execution_bindings(snapshot)
                for approved_task in existing["tasks"] for path in approved_task["target_files"]
            }
            inputs = []
            declarations = [
                *((base_scope_id, path) for path in task["depends_on"]),
                *(("common", path) for path in task["requires_common"]),
                *((req["scope"], req["path"]) for req in task.get("requires_scope_files", [])),
            ]
            for old_scope, path in declarations:
                upstream = owners.get((old_scope, self._target_path(path).casefold()))
                if upstream is None:
                    raise protocol.ProtocolError(f"请先补签所需上游产物 {old_scope}/{path}")
                inputs.append({"scope": upstream, "path": path})
            checkpoint = run["limits"].get("reconsideration") or {}
            assembly = []
            if checkpoint.get("inventory"):
                if scope is None:
                    raise protocol.ProtocolError("该二期分支缺少已签发的工件组装范围")
                available = {
                    item["path"].casefold(): item for item in [
                        *scope.get("assembled_paths", []),
                        *({"scope": base_scope_id, "path": self._target_path(path)}
                          for approved_task in scope["tasks"] for path in approved_task["target_files"]),
                    ]
                }
                for path in task.get("requires_retained", []):
                    entry = available.get(self._target_path(path).casefold())
                    if not entry:
                        raise protocol.ProtocolError(f"旧工件 {path} 缺少已签发的核验或替代任务")
                    if entry not in inputs:
                        inputs.append(entry)
                if not scope.get("reconsideration_intermediate"):
                    assembly = list(available.values())
            task.update(depends_on=[], requires_common=[], requires_scope_files=inputs)
            scope_id = "supp-" + protocol.canonical_sha256(task_id)[:16]
            new_scope = {
                "id": scope_id, "kind": "supplement", "supplement_of": base_scope_id,
                "route": route, "tasks": [task], "requires_scopes": sorted({item["scope"] for item in inputs}),
                "sha256": protocol.canonical_sha256([task]),
            }
            if assembly:
                new_scope["assembled_paths"] = assembly
                new_scope["retirement_verifiers"] = scope.get("retirement_verifiers", [])
            elif scope and scope.get("reconsideration_intermediate"):
                new_scope["reconsideration_intermediate"] = True
            if task_review := (signed.get("review_context") and run["limits"].get("task_review")):
                new_scope["task_review"] = task_review
            plan = self.store.plan_version(run_id, signed["plan_id"], signed["version"])
            if not plan or plan["sha256"] != signed["sha256"] or plan["status"] != "approved":
                raise protocol.ProtocolError("父签发对应的计划已失效")
            original = next((item for item in plan["body"]["docket"]["proposals"]
                             if proposal_ref(item) == task.get("proposal")), None)
            if original and self._branch_violations(run, original):
                raise protocol.ProtocolError("任务所属提案已证实违反硬约束")
            approval_id = self.store.add_approval(
                conn, run_id=run_id, plan_id=plan["plan_id"], version=plan["version"],
                plan_sha256=plan["sha256"], approver=actor, status="supplement_granted",
                note=details["clarification"],
            )
            replacement = {
                key: signed[key] for key in ("workflow", "plan_id", "version", "sha256", "joint_verifiers", "goal")
            }
            replacement["diagnostic_probes"] = signed.get("diagnostic_probes", [])
            replacement.update(scopes=[new_scope], supplement_details=details)
            if task_review:
                replacement["review_context"] = {
                    **signed["review_context"], "scopes": [new_scope],
                }
            candidate = handoff.compile_manifest(run, plan, replacement, self._target_path, parent=parent,
                                                 permissions=self._tooling(run, role="sub")["mode"])
            replacement["handoff_manifest"] = handoff.seal(candidate, approval_id=approval_id)
            self.store.pin_supplement(conn, run_id, approval_id, task_id, replacement)
            self.store.update_run(conn, run_id, error=None)
            self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="owner granted local handoff supplement")
            self.store.emit(conn, run_id, "handoff_supplement", data={
                "approval_id": approval_id, "task_id": task_id, "scope": scope_id,
                "parent_sha256": parent_sha256, "manifest_sha256": replacement["handoff_manifest"]["manifest_sha256"],
            })
        return self.run_view(run_id)

    def _repair_session(self, run_id: str, scope: dict, task_id: str) -> str | None:
        route = scope["route"]
        if route_is_mock(route) or route.get("provider") == "radeon-cloud":
            return None
        record = self.store.dispatch(f"{run_id}:{scope['id']}") or {}
        if record.get("state") != "collected" or (record.get("request") or {}).get("scope_sha256") != scope["sha256"]:
            return None
        task = next((item for item in (record.get("result") or {}).get("tasks", [])
                     if item.get("task_id") == task_id and item.get("status") == "approved"), None)
        if not task:
            return None
        if (record.get("request") or {}).get("direct_adapter"):
            binding = task.get("session_binding") or {}
        else:
            if not task.get("execution") or not task.get("workspace"):
                return None
            project = pathlib.Path(record["project_dir"]).resolve()
            workspace = pathlib.Path(task["workspace"]).resolve()
            receipt = (pathlib.Path(task["execution"]) / "result.json").resolve()
            if workspace.parent != project or not receipt.is_relative_to(workspace / "runs"):
                return None
            try:
                binding = loads(receipt.read_text(encoding="utf-8-sig"), {})
            except OSError:
                return None
            if binding.get("task_id") != task_id or binding.get("status") != "completed":
                return None
            binding["reasoning"] = binding.get("reasoning_effort")
        if any(binding.get(key) != route.get(key) for key in ("adapter", "provider", "model", "reasoning")):
            return None
        session = binding.get("session_id")
        return session if isinstance(session, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", session) else None

    def queue_branch_repair(self, run_id: str, scope_id: str, *, actor: str, fingerprint: str,
                            kind: str, paths: list[str], rationale: str, task_id: str | None = None) -> dict:
        """Queue an isolated repair descended from a signed branch and its failed gate receipt."""
        if not isinstance(rationale, str) or not rationale.strip() or len(rationale) > 16000:
            raise protocol.ProtocolError("请给出修复归因和复现依据")
        with self.store.tx() as conn:
            run = self.store.run(run_id)
            snapshot = self.store.execution_manifest(run_id)
            if not snapshot or run["cancel_requested"] or run["paused"]:
                raise protocol.ProtocolError("运行没有可用的分支签发")
            origin, binding = handoff.binding_for_scope(snapshot, scope_id)
            origin_manifest = binding["signed"].get("handoff_manifest")
            if not origin or not origin_manifest:
                raise protocol.ProtocolError("该分支没有版本化签发可用于定向修复")
            handoff.validate_manifest(binding["signed"], approval_id=binding["approval_id"])
            if origin_manifest["global"]["constraints"] != [
                {"id": i, "text": value} for i, value in enumerate(run["constraints"], 1)
            ] or binding["signed"]["goal"] != run["limits"].get("goal"):
                raise protocol.ProtocolError("签发硬约束或目标已变更，需要重新表决")
            outcome = ((snapshot["published"] or {}).get("scopes") or {}).get(scope_id, {})
            evidence = outcome.get("delivery_failure") or {}
            if evidence.get("fingerprint") != fingerprint or evidence.get("classification") != "needs_attribution":
                raise protocol.ProtocolError("当前范围没有该版本的可修复联合验收回执")
            base_scope_id = origin.get("repair_root_scope", scope_id)
            root_scope, root_binding = handoff.binding_for_scope(snapshot, base_scope_id)
            if root_scope is None:
                raise protocol.ProtocolError("无法找到原分支的写入范围")
            root_manifest = root_binding["signed"]["handoff_manifest"]
            write_paths, local = validated_repair_paths(
                root_scope, root_manifest, kind=kind, paths=paths, task_id=task_id, target_path=self._target_path,
            )
            if origin.get("kind") == "repair" and kind == "targeted_subtask_repair":
                raise protocol.ProtocolError("单点修复未解决验收问题，请按集成故障重新归因")
            prior = [scope["repair"] for scope, _ in handoff.execution_bindings(snapshot)
                     if scope.get("repair_root_scope") == base_scope_id]
            if any(item["fingerprint"] == fingerprint for item in prior):
                return self.run_view(run_id)
            if len(prior) >= 2:
                raise protocol.ProtocolError("该分支的修复预算已用完，需要核对现有工件和回执")
            receipt_path = pathlib.Path(evidence["receipt_path"]).resolve()
            branch_root = (self.run_dir(run_id) / "branches" / scope_id / "validation").resolve()
            if not receipt_path.is_relative_to(branch_root):
                raise protocol.ProtocolError("验收回执已离开运行目录")
            if protocol.file_sha256(str(receipt_path)) != evidence.get("receipt_sha256"):
                raise protocol.ProtocolError("验收回执摘要不符")
            receipt = loads(receipt_path.read_text(encoding="utf-8"), {})
            tree = receipt.get("target_tree") or {}
            if (receipt.get("fingerprint") != fingerprint
                    or receipt.get("target_tree_sha") != evidence["target_tree_sha"]
                    or protocol.canonical_sha256(tree) != evidence["target_tree_sha"]):
                raise protocol.ProtocolError("验收回执或工件快照已被改动")
            repair_id = "repair-" + fingerprint[:16]
            task = {
                "task_key": "fix", "title": "验收返修",
                "purpose": rationale.strip(),
                "execution_anchor": f"验收证据 {fingerprint}；保留已签发接口契约",
                "target_files": write_paths, "write_paths": write_paths,
                "acceptance": local["acceptance"] if local else ["签发的完整交付联合验收通过"],
                "checks": local["checks"] if local else [], "stage": 0,
                "depends_on": [], "requires_common": [],
                "requires_scope_files": list({(r["scope"], r["path"]): r for item in origin["tasks"]
                                               for r in item.get("requires_scope_files", [])}.values()),
                "project_inputs": tree["project_inputs"],
                "proposal": "approved-delivery-repair", "approach": rationale.strip(),
            }
            task["requires_common"] = sorted({p for item in origin["tasks"] for p in item["requires_common"]})
            info = {"kind": kind, "fingerprint": fingerprint, "task_id": task_id, "paths": write_paths,
                    "target_tree_sha": evidence["target_tree_sha"], "receipt_path": str(receipt_path),
                    "receipt_sha256": protocol.file_sha256(str(receipt_path))}
            probe_path = receipt_path.with_name("generated-probes.json")
            if probe_path.is_file():
                probe_record = loads(probe_path.read_text(encoding="utf-8"), {})
                if (probe_record.get("fingerprint") != fingerprint
                        or probe_record.get("receipt_sha256") != info["receipt_sha256"]):
                    raise protocol.ProtocolError("诊断探针与当前返修证据不符")
                info["generated_probes"] = probe_record["specs"]
            if local:
                session = self._repair_session(run_id, root_scope, local["task_id"])
                if session:
                    task["resume_session_id"] = session
                info["continuation"] = "original_session" if session else "frozen_context"
            scope = {
                "id": repair_id, "kind": "repair", "repair_root_scope": base_scope_id,
                "repair_of": scope_id, "repair": info,
                "generated_probes": info.get("generated_probes", []),
                "retirement_verifiers": origin.get("retirement_verifiers", []),
                "route": root_scope["route"], "tasks": [task], "sha256": protocol.canonical_sha256([task]),
            }
            parent = snapshot["signed"]
            if root_scope.get("task_review"):
                scope["task_review"] = root_scope["task_review"]
            plan = self.store.plan_version(run_id, parent["plan_id"], parent["version"])
            if not plan or plan["sha256"] != parent["sha256"] or plan["status"] != "approved":
                raise protocol.ProtocolError("父签发对应的计划已失效")
            signed = {field: parent[field] for field in ("workflow", "plan_id", "version", "sha256",
                                                         "joint_verifiers", "goal")}
            signed["diagnostic_probes"] = parent.get("diagnostic_probes", [])
            signed["scopes"] = [scope]
            if scope.get("task_review"):
                signed["review_context"] = {**parent["review_context"], "scopes": [scope]}
            approval_id = self.store.add_approval(
                conn, run_id=run_id, plan_id=plan["plan_id"], version=plan["version"],
                plan_sha256=plan["sha256"], approver=actor, status="repair_authorized", note=rationale.strip(),
            )
            manifest = handoff.compile_manifest(run, plan, signed, self._target_path, permissions="workspace",
                                                parent=parent["handoff_manifest"])
            signed["handoff_manifest"] = handoff.seal(manifest, approval_id=approval_id)
            self.store.pin_supplement(conn, run_id, approval_id, repair_id, signed)
            self.store.update_run(conn, run_id, error=None)
            self.store.set_phase(conn, run_id, protocol.PHASE_EXECUTING, reason="queued isolated delivery repair")
            self.store.emit(conn, run_id, "branch_repair_queued", data={
                "scope": scope_id, "repair_scope": repair_id, "kind": kind, "fingerprint": fingerprint,
                "paths": write_paths, "approval_id": approval_id,
            })
        return self.run_view(run_id)

    def open_reconsideration(self, run_id: str, scope_id: str, *, fingerprint: str, assumption: str) -> dict:
        if not isinstance(assumption, str) or not assumption.strip() or len(assumption) > 16000:
            raise protocol.ProtocolError("请明确说明验收推翻了哪个设计假设")
        run = self.store.run(run_id)
        snapshot = self.store.execution_manifest(run_id)
        if not snapshot:
            raise protocol.ProtocolError("父运行没有已签发的执行范围")
        scope, binding = handoff.binding_for_scope(snapshot, scope_id)
        failure = ((snapshot["published"] or {}).get("scopes") or {}).get(scope_id, {}).get("delivery_failure")
        if not scope or not failure or failure["fingerprint"] != fingerprint:
            raise protocol.ProtocolError("重议必须引用该分支当前保留的失败证据")
        if failure["classification"] == "environment_blocked":
            raise protocol.ProtocolError("当前证据属于环境阻塞，无法证明设计假设被推翻")
        handoff.validate_manifest(binding["signed"], approval_id=binding["approval_id"])
        receipt = pathlib.Path(failure["receipt_path"]).resolve()
        scope_root = (self.run_dir(run_id) / "branches" / scope_id).resolve()
        if not receipt.is_relative_to(scope_root / "validation"):
            raise protocol.ProtocolError("重议证据已离开父分支")
        if protocol.file_sha256(str(receipt)) != failure.get("receipt_sha256"):
            raise protocol.ProtocolError("重议证据摘要不符")
        data = loads(receipt.read_text(encoding="utf-8"), {})
        tree = data.get("target_tree") or {}
        if (data.get("fingerprint") != fingerprint or
                protocol.canonical_sha256(tree) != failure["target_tree_sha"]):
            raise protocol.ProtocolError("重议证据版本不符")
        checkpoint = {
            "parent_run_id": run_id, "parent_scope": scope_id, "approval_id": binding["approval_id"],
            "plan_sha256": binding["signed"]["sha256"], "target_tree_sha": failure["target_tree_sha"],
            "receipt_sha256": protocol.file_sha256(str(receipt)), "assumption": assumption.strip(),
            "artifacts": tree["artifacts"], "baseline_inputs": tree["project_inputs"],
            "archived_inputs": tree.get("archived_inputs", {}),
            "delivery_verifiers": [*binding["signed"]["joint_verifiers"], *scope.get("retirement_verifiers", [])],
        }
        frozen_scopes = {item["id"]: item for item, _ in handoff.execution_bindings(snapshot)}
        checkpoint["inventory"] = reconsideration.baseline_inventory(tree, scope_id, frozen_scopes, self._target_path)
        parent_plan = self.store.plan_version(run_id, binding["signed"]["plan_id"], binding["signed"]["version"])
        checkpoint["previous_ballots"] = reconsideration.previous_ballots(
            run_id, (parent_plan["body"].get("docket") if parent_plan else None) or self._branch_docket(run_id),
            self._branch_messages(run_id, "ballot_vote"),
        )
        checkpoint["reuse_verifiers"] = [
            {"name": item["name"], "argv": list(item["argv"]), "timeout_seconds": item.get("timeout_seconds")}
            for item in self.config.get("verifiers", [])
            if item.get("stage") == "reuse" and item.get("name") and item.get("argv")
        ]
        inherited = run["limits"].get("reconsideration") or {}
        project_root = pathlib.Path(inherited.get("project_root") or run["project_dir"] or self.run_dir(run_id)).resolve()
        checkpoint["project_root"] = str(project_root)
        checkpoint["checkpoint_sha"] = protocol.canonical_sha256(checkpoint)
        project = project_root / "multi-hub-runs" / f"re-{checkpoint['checkpoint_sha'][:12]}"
        reference = project / "reference" / "phase-one"
        checkpoint_path = reference / "checkpoint.json"
        if checkpoint_path.is_file() and loads(checkpoint_path.read_text(encoding="utf-8"), {}) != checkpoint:
            raise protocol.ProtocolError("二期目录标识发生冲突")
        originals = (receipt.parent / "artifacts").resolve()
        reference.mkdir(parents=True, exist_ok=True)
        for name, digest in checkpoint["artifacts"].items():
            name = self._target_path(name)
            src = (originals / name).resolve()
            if not src.is_relative_to(originals):
                raise protocol.ProtocolError("阶段快照工件越界")
            self._copy_branch_input(src, reference / "artifacts" / name, digest)
        original_inputs = (receipt.parent / "inputs").resolve()
        for name, digest in checkpoint["archived_inputs"].items():
            name = self._target_path(name)
            src = (original_inputs / name).resolve()
            if not src.is_relative_to(original_inputs):
                raise protocol.ProtocolError("阶段快照输入越界")
            self._copy_branch_input(src, reference / "inputs" / name, digest)
        self._copy_branch_input(receipt, reference / "delivery_failure.json", checkpoint["receipt_sha256"])
        handoff.write_json(checkpoint_path, checkpoint)
        body = (
            run["task_body"] + "\n\n## 二期重议\n"
            f"原设计假设与失败原因：{checkpoint['assumption']}\n"
            "读取 reference/phase-one 中的审批绑定、失败回执和候选工件。"
            "新方案需声明整套交付、真正变化的工件和接口、依赖及核验条件。"
            "继续已有议题时，沿用 checkpoint.json 的 decision_key。"
        )
        return self.create_run(
            task_body=body, task_title=run["task_title"] + " · 二期重议", project_dir=str(project),
            goal=run["limits"]["goal"]["objective"], acceptance=run["limits"]["goal"]["acceptance"],
            constraints=run["constraints"], preferences=run["preferences"], profile=run["profile"],
            hub_roles=run["roles"],
            limits={"workflow": "branched", "hubs": [seat["hub_id"] for seat in self.store.hubs(run_id)]},
            reconsideration=checkpoint,
            idempotency_key=f"reconsideration:{run_id}:{checkpoint['checkpoint_sha']}",
            request_sha256=checkpoint["checkpoint_sha"],
        )

    def diagnose_branch_repair(self, run_id: str, scope_id: str, *, fingerprint: str,
                               diagnostic: bool = False) -> dict:
        """Use a read-only reviewer to propose an attribution against frozen evidence."""
        with session_lock(f"branch-review:{self.run_dir(run_id)}:{scope_id}:{fingerprint}:{diagnostic}"):
            return self._diagnose_branch_repair(run_id, scope_id, fingerprint=fingerprint, diagnostic=diagnostic)

    def _diagnose_branch_repair(self, run_id: str, scope_id: str, *, fingerprint: str, diagnostic: bool) -> dict:
        run = self.store.run(run_id)
        snapshot = self.store.execution_manifest(run_id)
        if not snapshot or run["cancel_requested"]:
            raise protocol.ProtocolError("该运行没有可审的交付证据")
        scope, binding = handoff.binding_for_scope(snapshot, scope_id)
        current = ((snapshot["published"] or {}).get("scopes") or {}).get(scope_id, {})
        failure = (next((item for item in current.get("diagnostic_probes", []) if item.get("fingerprint") == fingerprint), {})
                   if diagnostic else current.get("delivery_failure") or {})
        expected_class = "needs_probe_review" if diagnostic else "needs_attribution"
        if not scope or failure.get("fingerprint") != fingerprint or failure.get("classification") != expected_class:
            raise protocol.ProtocolError("当前没有该版本的待归因验收失败")
        manifest = binding["signed"].get("handoff_manifest")
        if not manifest:
            raise protocol.ProtocolError("该派发没有冻结范围，无法归因到已签发任务")
        path = pathlib.Path(failure["receipt_path"]).resolve()
        expected = (self.run_dir(run_id) / "branches" / scope_id / "validation").resolve()
        if not path.is_relative_to(expected):
            raise protocol.ProtocolError("验收回执不在对应的分支目录")
        if protocol.file_sha256(str(path)) != failure.get("receipt_sha256"):
            raise protocol.ProtocolError("待审回执摘要不符")
        receipt = loads(path.read_text(encoding="utf-8"), {})
        if (receipt.get("fingerprint") != fingerprint or
                protocol.canonical_sha256(receipt.get("target_tree")) != failure["target_tree_sha"]):
            raise protocol.ProtocolError("待审证据已变更")
        preferred = (scope.get("task_review") or {}).get("reviewer") or run["roles"].get("checker")
        candidates = [preferred] if preferred and not route_is_mock(preferred) else []
        for name, spec in (self.config.get("routes") or {}).items():
            if "branch_attribution" in (spec.get("review_capabilities") or []):
                route = validate_route_reasoning(self.config, resolve_route(self.config, name), label=name)
                if route.get("reasoning") and not route_is_mock(route) and route not in candidates:
                    candidates.append(route)
        route, coverage = select_repair_reviewer(
            candidates, [scope["route"]],
            strict=bool((self.config.get("review") or {}).get("strict_heterogeneous_branch_review")),
        )
        route_id = protocol.canonical_sha256({key: route.get(key) for key in ("adapter", "provider", "model", "reasoning")})
        prefix = "probe-attribution" if diagnostic else "attribution-v2"
        destination = path.parent / f"{prefix}-{route_id[:16]}.json"
        if destination.is_file():
            return loads(destination.read_text(encoding="utf-8"), {})
        gate_results = [{**entry, "stdout": entry["stdout"][-1800:], "stderr": entry["stderr"][-1800:]}
                        for entry in receipt["verifiers"]]
        anchor = {
            "fingerprint": fingerprint, "target_tree_sha": failure["target_tree_sha"],
            "global": manifest["global"], "scope": manifest["scopes"][scope_id],
            "tasks": [item["local"] for item in handoff.scope_handoff(manifest, scope)],
            "gate_results": gate_results,
        }
        runner_routes = (self.config.get("review") or {}).get("probe_runners") or {}
        contracts = {
            *manifest["global"].get("public_contracts", []),
            *(item["text"] for item in manifest["global"]["constraints"]),
            *((manifest["global"].get("goal") or {}).get("acceptance") or []),
            *(name for task in anchor["tasks"] for name in [*task["acceptance"], *task.get("interfaces", [])]),
            *(f"verifier:{check['name']}" for check in receipt["verifiers"]),
        }
        anchor["probe_contracts"] = sorted(contracts)
        anchor["probe_files"] = sorted({
            *receipt["target_tree"]["artifacts"],
            *(item["path"] for item in receipt["target_tree"].get("shared_inputs", [])),
            *receipt["target_tree"].get("project_inputs", {}),
        })
        prompt = (
            "独立归因签发分支的联合验收故障。基于冻结命令、工件和验收契约。"
            "路径均相对于工件根目录。不得执行修复或更改文件。"
            "只返回 JSON：kind（targeted_subtask_repair、branch_integration_repair、"
            "environment_blocked、design_assumption_invalid 或 needs_review）、"
            "paths（需写入的文件数组）、task_id（单点修复必填）、rationale（含证据依据）。\n"
            "附上能区分假设的 diagnostic_probes。每项包含 runner、files、contract（从 probe_contracts 逐字引用）、"
            "hypothesis。python_calls 还含 calls：[{module,function,args,kwargs,expect}]。"
            "可用 {\"result\":0} 引用第一步结果，只有断言步骤填 expect。text_contains 使用单文件和 expect。"
            "注册执行器 " + ", ".join(sorted(runner_routes)) + " 可接收 parameters。只提供数据，无需命令。\n"
            + protocol.canonical_json(anchor)
        )
        if diagnostic:
            prompt = (
                "正式交付门禁已通过。检查隔离副本中的诊断探针。只返回 JSON，"
                "verdict 指定 superseded、contract_regression 或 needs_review，"
                "rationale 写出可核验的依据。若判定 contract_regression，"
                "contract 须逐字引用受影响的 probe_contracts 中一条签发契约。"
                "如果探针依赖已变更的私有实现且外部契约仍满足，可判 superseded。\n"
                + protocol.canonical_json(anchor)
            )
        frozen_artifacts = self._repair_base({"repair": {"receipt_path": str(path), "target_tree_sha": failure["target_tree_sha"],
                                                        "receipt_sha256": protocol.file_sha256(str(path))}})
        adapter = build_adapter(route, self.config, self.run_dir(run_id), self._mock_runtime(run),
                                "branch-review", permission_mode=resolve_tooling(self.config, role="checker")["dsh_permission_mode"])
        with tempfile.TemporaryDirectory(prefix="mh-branch-review-") as temporary:
            workspace = pathlib.Path(temporary)
            for relative, source, sha, _ in frozen_artifacts:
                self._copy_branch_input(source, workspace / relative, sha)
            for relative, sha in receipt["target_tree"].get("archived_inputs", {}).items():
                relative = self._target_path(relative)
                self._copy_branch_input(path.parent / "inputs" / relative, workspace / "inputs" / relative, sha)
            turn = adapter.run(TurnRequest(
                run_id=run_id, hub_id="branch-review", purpose="review", prompt=prompt, session_id=None,
                workdir=str(workspace), timeout_seconds=None if adaptive(run) else 240, route=route,
            ))
        if not turn.ok or check_effective_model(route, turn.effective_model, turn.effective_effort):
            raise protocol.ProtocolError("审核线路未完成或实际模型与所选档位不符")
        answer = protocol.extract_json_object(turn.final_text)
        kind = answer.get("kind")
        if diagnostic:
            if answer.get("verdict") not in ("superseded", "contract_regression", "needs_review"):
                raise protocol.ProtocolError("探针复核结论无效")
            if answer["verdict"] == "contract_regression" and answer.get("contract") not in contracts:
                raise protocol.ProtocolError("探针发现的回归必须绑定受影响的签发契约")
        elif kind in ("targeted_subtask_repair", "branch_integration_repair"):
            root_scope, root_binding = handoff.binding_for_scope(snapshot, scope.get("repair_root_scope", scope_id))
            answer["paths"], _ = validated_repair_paths(
                root_scope, root_binding["signed"]["handoff_manifest"], kind=kind, paths=answer.get("paths"),
                task_id=answer.get("task_id"), target_path=self._target_path,
            )
        elif kind not in ("environment_blocked", "design_assumption_invalid", "needs_review"):
            raise protocol.ProtocolError("审核返回的归因类型无效")
        if not isinstance(answer.get("rationale"), str) or not answer["rationale"].strip():
            raise protocol.ProtocolError("审核缺少具体依据")
        if not diagnostic and kind not in ("environment_blocked",):
            rows = answer.pop("diagnostic_probes", [])
            try:
                specs = diagnostic_probes.compile_specs(rows, set(anchor["probe_files"]), runner_routes, self._target_path)
                if any(spec["contract"] not in contracts for spec in specs):
                    raise protocol.ProtocolError("诊断探针引用了未签发契约")
            except protocol.ProtocolError as exc:
                specs = []
                answer["probe_error"] = str(exc)
            if specs:
                baseline_inputs = path.parent / "inputs"
                upstream = [
                    {**item, "absolute_path": str(baseline_inputs / "shared" / (item.get("scope") or "common") / item["path"])}
                    for item in receipt["target_tree"].get("shared_inputs", [])
                ]
                probe_results = self._run_branch_joint_verifiers(
                    {**run, "project_dir": str(baseline_inputs / "source")},
                    {**scope, "generated_probes": specs},
                    {**binding, "signed": {**binding["signed"], "diagnostic_probes": []}},
                    frozen_artifacts,
                    self.run_dir(run_id) / "branches" / scope_id / "published",
                    shared_inputs=upstream, diagnostic=True,
                )
                answer["probe_observations"] = probe_results
                handoff.write_json(path.with_name("generated-probes.json"), {
                    "fingerprint": fingerprint, "receipt_sha256": failure["receipt_sha256"],
                    "specs": specs, "observations": probe_results,
                })
        result = {**answer, **coverage, "fingerprint": fingerprint, "target_tree_sha": failure["target_tree_sha"],
                  "receipt_sha256": failure["receipt_sha256"], "effective_model": turn.effective_model,
                  "effective_effort": turn.effective_effort, "usage": turn.usage,
                  "route": {key: route.get(key) for key in ("adapter", "provider", "model", "reasoning")}}
        handoff.write_json(destination, result)
        if diagnostic:
            handoff.write_json(path.with_name("probe-review.json"), result)
        self.store.emit_now(run_id, "branch_attribution", data={
            "scope": scope_id, "fingerprint": fingerprint, "review": str(destination), **coverage,
        })
        return result

    def _automatic_branch_repair(self, run, scope, outcome, review_pool):
        if not (self.config.get("review") or {}).get("auto_branch_repair") or route_is_mock(scope["route"]):
            return False
        failure = outcome.get("delivery_failure") or {}
        if failure.get("classification") != "needs_attribution":
            return False
        run_id, scope_id = run["run_id"], scope["id"]
        fingerprint = failure["fingerprint"]
        key = (run_id, scope_id, fingerprint)
        futures = getattr(self, "_branch_repair_reviews", None)
        if futures is None:
            futures = self._branch_repair_reviews = {}
        if pending := futures.get(key):
            if not pending.done():
                return True
            del futures[key]
            pending.result()
            return False
        status_path = pathlib.Path(failure["receipt_path"]).parent / "automatic-repair.json"
        resumes = 0
        if status_path.is_file():
            previous = loads(status_path.read_text(encoding="utf-8"), {})
            if (previous.get("state") != "review_started" or previous.get("pid") == os.getpid()
                    or previous.get("resume_count", 0) >= 1):
                return False
            resumes = 1
        handoff.write_json(status_path, {
            "state": "review_started", "fingerprint": fingerprint, "pid": os.getpid(), "resume_count": resumes,
        })

        def assess():
            try:
                result = self.diagnose_branch_repair(run_id, scope_id, fingerprint=fingerprint)
                repair_kind = result.get("kind")
                if repair_kind in ("targeted_subtask_repair", "branch_integration_repair"):
                    self.queue_branch_repair(
                        run_id, scope_id, actor="branch-review", fingerprint=fingerprint, kind=repair_kind,
                        paths=result["paths"], rationale=result["rationale"], task_id=result.get("task_id"),
                    )
                    state = "queued"
                else:
                    state = "needs_operator"
                handoff.write_json(status_path, {"state": state, **result})
            except (AdapterError, BridgeError, protocol.ProtocolError, OSError, ValueError) as exc:
                handoff.write_json(status_path, {"state": "needs_operator", "fingerprint": fingerprint, "error": str(exc)})

        futures[key] = review_pool.submit(assess)
        futures[key].add_done_callback(lambda _f: self.store.notify_change())
        return True

    @staticmethod
    def _copy_branch_input(source, path, sha):
        if protocol.file_sha256(str(source)) != sha:
            raise BridgeError(f"输入哈希已变更 {source}")
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, path)
        if protocol.file_sha256(str(path)) != sha:
            raise BridgeError(f"输入复制后哈希不匹配 {path}")

    def _repair_base(self, scope):
        repair = scope.get("repair")
        if not repair:
            return []
        receipt = pathlib.Path(repair["receipt_path"]).resolve()
        if protocol.file_sha256(str(receipt)) != repair["receipt_sha256"]:
            raise BridgeError("返修依赖的验收回执已改变")
        tree = loads(receipt.read_text(encoding="utf-8"), {}).get("target_tree") or {}
        if protocol.canonical_sha256(tree) != repair["target_tree_sha"]:
            raise BridgeError("返修依赖的工件版本已改变")
        original = (receipt.parent / "artifacts").resolve()
        artifacts = []
        for local, sha in tree["artifacts"].items():
            local = self._target_path(local)
            path = (original / local).resolve()
            if not path.is_relative_to(original) or not path.is_file() or protocol.file_sha256(str(path)) != sha:
                raise BridgeError(f"返修依赖的原工件缺失或哈希已变更：{local}")
            artifacts.append((local, path, sha, "frozen_repair_base"))
        return artifacts

    def _native_repair_workdir(self, run, scope):
        repair = scope.get("repair") or {}
        task = scope["tasks"][0]
        session = task.get("resume_session_id")
        if not session or not repair.get("task_id") or scope["route"].get("adapter") != "dsh":
            return None
        snapshot = self.store.execution_manifest(run["run_id"])
        if not snapshot:
            return None
        origin, _ = handoff.binding_for_scope(snapshot, scope["repair_root_scope"])
        if not origin or self._repair_session(run["run_id"], origin, repair["task_id"]) != session:
            return None
        record = self.store.dispatch(f"{run['run_id']}:{origin['id']}")
        if not record or record["request"].get("direct_adapter"):
            return None
        result = next((item for item in record["result"]["tasks"] if item["task_id"] == repair["task_id"]), None)
        if not result:
            return None
        return pathlib.Path(result["workspace"]).resolve()

    def _rebase_check_cwd(self, workspace: str, raw_cwd: Any) -> str:
        if raw_cwd is None:
            return workspace
        text = re.sub(r"^(?:\./)+", "", str(raw_cwd).strip().replace("\\", "/")).rstrip("/")
        if not text or text == "." or text == workspace:
            return workspace
        prefix = workspace + "/"
        try:
            sub = self._target_path(text[len(prefix):] if text.startswith(prefix) else text)
        except protocol.ProtocolError as exc:
            raise BridgeError(f"检查目录越界：{raw_cwd}") from exc
        return f"{workspace}/{sub}"

    def _submit_branch_scope(
        self,
        run,
        scope,
        key,
        project,
        common_artifacts,
        upstream_artifacts: dict[str, dict[str, dict[str, Any]]] | None = None,
        *,
        resubmit_fresh: bool = False,
        upstream_results: dict[str, str] | None = None,
        review_context: dict[str, Any] | None = None,
        handoff_manifest: dict[str, Any] | None = None,
    ):
        slices = handoff.scope_handoff(handoff_manifest, scope) if handoff_manifest else []
        route = self._branch_sub_route(run, scope["id"], scope=scope)
        adapter_name = str(route.get("adapter") or "dsh")
        use_adms = sub_uses_adms(adapter_name, route)
        task_review = scope.get("task_review") if use_adms else None
        use_platform_review = not task_review and bool((self.config.get("review") or {}).get("enabled", True))
        seed = route_is_mock(route)
        session_workspace = self._native_repair_workdir(run, scope) if use_adms and not seed else None
        authorized_prefix = f"repairs/{scope['id']}" if session_workspace else None
        if session_workspace:
            project = session_workspace.parent

        if use_adms:
            self.bridge.ensure_project(project, owner=scope["id"])
            adms_route = ((self.config.get("adms") or {}).get("mock_route") or route) if seed else route
            checker = run["roles"]["checker"]
            radeon = all(
                (item.get("provider"), item.get("model")) == ("radeon-cloud", "DeepSeek-V4.1-Flash")
                for item in (adms_route, checker)
            )
            start = self._next_workspace_number(project)
        else:
            if resubmit_fresh:
                project = project.parent / f"direct-{uuid.uuid4().hex[:8]}"
            project.mkdir(parents=True, exist_ok=True)
            adms_route = route
            radeon = False
            start = 1

        owners = {
            self._target_path(path).casefold(): i
            for i, task in enumerate(scope["tasks"])
            for path in task["target_files"]
        }
        jobs = []
        shared_inputs = {}
        tooling = self._job_tooling_lines(run, scope=str(project))
        repair_base = self._repair_base(scope)
        for i, task in enumerate(scope["tasks"]):
            workspace = session_workspace.name if session_workspace else f"subagent-{i + start}"
            staged = f"{workspace}/{authorized_prefix}" if authorized_prefix else workspace
            input_dir = f"{authorized_prefix}/inputs" if authorized_prefix else "inputs"
            if authorized_prefix and (project / staged).resolve() != session_workspace / authorized_prefix:
                raise BridgeError("原会话返修目录不能通过链接重定向")
            outputs = [f"{staged}/{self._target_path(path)}" for path in task["target_files"]]
            inputs = []
            protected_sources = {}
            if slices:
                manifest_rel = f"{staged}/inputs/handoff_manifest.json"
                manifest_path = project / manifest_rel
                manifest_path.parent.mkdir(parents=True, exist_ok=True)
                if not manifest_path.parent.resolve().is_relative_to(project.resolve()):
                    raise BridgeError("交接输入目录已离开执行区")
                handoff.write_json(manifest_path, handoff_manifest)
                inputs.append(manifest_rel)
                protected_sources[str(manifest_path)] = protocol.file_sha256(str(manifest_path))
            for relative, source, sha, _ in repair_base:
                local = f"{staged}/inputs/assembled/{relative}"
                self._copy_branch_input(source, project / local, sha)
                inputs.append(local)
                protected_sources[str(source)] = sha
                protected_sources[str(project / local)] = sha
            if repair_base:
                repair_info = scope["repair"]
                local = f"{staged}/inputs/delivery_failure.json"
                self._copy_branch_input(pathlib.Path(repair_info["receipt_path"]),
                                        project / local, repair_info["receipt_sha256"])
                inputs.append(local)
                protected_sources[str(project / local)] = repair_info["receipt_sha256"]
            for relative, sha in task.get("project_inputs", {}).items():
                local = f"{staged}/inputs/source/{relative}"
                source_root = pathlib.Path(run["project_dir"]).resolve()
                source = (source_root / relative).resolve()
                if not source.is_relative_to(source_root):
                    raise BridgeError(f"项目输入已离开项目目录 {relative}")
                self._copy_branch_input(source, project / local, sha)
                inputs.append(local)
                protected_sources[str(source)] = sha
            for target in task["requires_common"]:
                artifact = common_artifacts[self._target_path(target).casefold()]
                local = f"{staged}/inputs/shared/{artifact['path']}"
                self._copy_branch_input(
                    pathlib.Path(artifact["absolute_path"]), project / local, artifact["sha256"]
                )
                inputs.append(local)
                shared_inputs[artifact["path"]] = artifact
            for req in task.get("requires_scope_files") or []:
                up_scope = str(req["scope"])
                up_path = self._target_path(req["path"]).casefold()
                artifact = ((upstream_artifacts or {}).get(up_scope) or {})[up_path]
                local_shared = f"{staged}/inputs/shared/{artifact['path']}"
                local_direct = f"{staged}/{artifact['path']}"
                self._copy_branch_input(
                    pathlib.Path(artifact["absolute_path"]), project / local_shared, artifact["sha256"]
                )
                self._copy_branch_input(
                    pathlib.Path(artifact["absolute_path"]), project / local_direct, artifact["sha256"]
                )
                inputs.append(local_shared)
                shared_inputs[f"{up_scope}:{artifact['path']}"] = artifact
            check_files = (
                "from pathlib import Path;import sys;"
                "sys.exit(not all(Path(f).is_file() and Path(f).stat().st_size for f in "
                + repr([self._target_path(path) for path in task["target_files"]])
                + "))"
            )
            if seed:
                for output in outputs:
                    path = project / output
                    path.parent.mkdir(parents=True, exist_ok=True)
                    if not path.exists():
                        path.write_text(f"Mock artifact for {scope['id']} / {task['title']}\n", encoding="utf-8")

            dep_indices = sorted({owners[self._target_path(path).casefold()] for path in task["depends_on"]})
            depends_on_outputs = []
            if not use_adms:
                for dep_path in task["depends_on"]:
                    dep_key = self._target_path(dep_path)
                    dep_idx = owners[dep_key.casefold()]
                    dep_ws = f"subagent-{dep_idx + start}"
                    depends_on_outputs.append({
                        "source": str(project / dep_ws / dep_key),
                        "target": dep_key,
                    })

            rebased_checks = []
            for check in task["checks"]:
                rebased_cwd = self._rebase_check_cwd(staged, check.get("cwd"))
                if use_adms and check.get("readonly") is False:
                    (project / rebased_cwd).mkdir(parents=True, exist_ok=True)
                rebased_checks.append(
                    {**check, **({"timeout_seconds": None} if adaptive(run) else {}), "cwd": rebased_cwd}
                )
            rebased_checks.append({"argv": ["python", "-c", check_files], "cwd": staged,
                                   "timeout_seconds": None if adaptive(run) else 60})
            if session_workspace:
                original_paths = {
                    relative: sha for relative, _source, sha, _ in repair_base
                    if (session_workspace / relative).is_file()
                }
                if any(protocol.file_sha256(str(session_workspace / relative)) != sha
                       for relative, sha in original_paths.items()):
                    raise BridgeError("原会话的工作区文件已改变，无法在当前快照续接")
                if original_paths:
                    guard = (
                        "from pathlib import Path; import hashlib; "
                        f"assert all(Path(path).is_file() and hashlib.sha256(Path(path).read_bytes()).hexdigest() == sha "
                        f"for path, sha in {original_paths!r}.items()), 'original workspace files must be preserved'"
                    )
                    rebased_checks.append({"argv": ["python", "-B", "-c", guard], "cwd": workspace,
                                           "timeout_seconds": None if adaptive(run) else 60})

            job = {
                "id": handoff.task_identity(scope["id"], i + 1, task),
                "workspace": workspace,
                "task": "\n".join([
                    handoff.worker_text(handoff_manifest, slices[i], input_dir=input_dir) if slices else prompts.task_block(run),
                    f"签发范围 {scope['id']}",
                    *([] if slices else [f"方案 {task['proposal']}\n{task['approach']}"]),
                    task["title"],
                    task["purpose"],
                    f"指定输出路径 {', '.join(outputs)}",
                    f"{input_dir}/source 与 {input_dir}/shared 下的文件是只读输入。",
                    *([f"在 {input_dir}/assembled 读取原分支工件，在 {input_dir}/delivery_failure.json 查看复现。"
                       "只提交声明的文件，原分支会按文件组装后重跑门禁。"] if repair_base else []),
                    *([f"原会话只允许在当前目录的 {authorized_prefix}/ 下返修。"
                       f"读 {authorized_prefix}/inputs/handoff_manifest.json 和 "
                       f"{authorized_prefix}/inputs/delivery_failure.json。"
                       f"只写 {authorized_prefix}/ 下声明的输出，原工作目录的文件保持原样。"]
                      if authorized_prefix else []),
                    *(["发现方案缺陷或更好的方法时，在交付说明中标注【方案缺陷】或【改进建议】，并附验证证据。保持签发验收条件。"] if task_review else []),
                    *tooling,
                ]),
                "provider": adms_route["provider"],
                "model": adms_route["model"],
                "adapter": "mock" if seed else adapter_name,
                "outputs": outputs,
                "inputs": inputs,
                "protected_sources": protected_sources,
                "acceptance": task["acceptance"],
                "depends_on": dep_indices,
                "depends_on_outputs": depends_on_outputs,
                "stage": task["stage"],
                "kind": "code",
                "risk": "low" if (seed or use_platform_review) else "mid",
                "permissions": "full" if (
                    slices[i]["local"]["permissions"] if slices else self._tooling(run, role="sub")["mode"]
                ) == "full" else "workspace",
                "timeout_seconds": int(run["limits"].get("execution_wait_seconds") or 1800),
                "max_tool_calls": int(run["limits"].get("execution_max_tool_calls") or 40),
                "checks": rebased_checks,
                "review_mode": "checks_only" if (seed or use_platform_review) else "model",
                **adms_limits(run),
            }
            if adms_route.get("reasoning"):
                job["reasoning_effort"] = adms_route["reasoning"]
            if task.get("resume_session_id") and not seed and not radeon and (session_workspace or not use_adms):
                job["session_id"] = task["resume_session_id"]
            if task_review:
                job["hub_review"] = {
                    **task_review, "plan": review_context,
                    "run_dir": str(self.run_dir(run["run_id"]).resolve()),
                }
            jobs.append(job)

        for item in scope.get("assembled_paths", []):
            upstream = item["scope"]
            artifact = (upstream_artifacts or {}).get(upstream, {}).get(self._target_path(item["path"]).casefold())
            if artifact is None:
                raise BridgeError(f"最终组装缺少核验工件：{item['path']}")
            shared_inputs[f"{upstream}:{artifact['path']}"] = artifact

        request_meta = {
            "scope": scope["id"],
            "scope_sha256": scope["sha256"],
            **({"repair_workspace_prefix": authorized_prefix} if authorized_prefix else {}),
            **({"manifest_sha256": handoff_manifest["manifest_sha256"],
                "task_slice_sha256": {
                    entry["local"]["task_id"]: entry["task_slice_sha256"] for entry in slices
                }} if slices else {}),
            "seed": seed,
            "platform_review": use_platform_review,
            **({"task_review": task_review} if task_review else {}),
            "shared_inputs": list(shared_inputs.values()),
            "upstream_results": dict(upstream_results or {}),
            "auto_recover": adaptive(run) if use_adms else False,
            "adms_profile": "radeon-cloud" if radeon else None,
        }
        if use_adms:
            adms_jobs = [{k: v for k, v in j.items() if k not in {"depends_on_outputs", "protected_sources"}} for j in jobs]
            submit_fn = self.bridge.resubmit_fresh if resubmit_fresh else self.bridge.submit
            submit_fn(
                run_id=run["run_id"],
                hub_id="integration",
                project_dir=project,
                request_key=key,
                purpose="branch_execution",
                job=adms_jobs,
                request=request_meta,
            )
        else:
            permissions = slices[0]["local"]["permissions"] if slices else self._tooling(run, role="sub")["mode"]
            perm_mode = resolve_tooling({"tooling": {"mode": permissions}}, role="sub")["dsh_permission_mode"]
            run_direct_jobs(
                store=self.store,
                config=self.config,
                run=run,
                run_dir=self.run_dir(run["run_id"]),
                mock_runtime=self._mock_runtime(run),
                hub_id="integration",
                purpose="branch_execution",
                request_key=key,
                project_dir=project,
                route=route,
                jobs=jobs,
                request_meta=request_meta,
                permission_mode=perm_mode,
                resubmit=resubmit_fresh,
            )

    def _prepare_direct_branch_retry(
        self,
        run: dict[str, Any],
        scope: dict[str, Any],
        record: dict[str, Any],
        *,
        rerun_all: bool = False,
    ) -> tuple[list[dict[str, Any]], pathlib.Path, dict[str, dict[str, Any]], dict[str, str], set[str]]:
        """Validate manifest, signed inputs, and upstream artifacts before entering ``launching``."""
        jobs_path = pathlib.Path(str(record["jobs_path"]))
        if not jobs_path.is_file():
            raise BridgeError("原直连派发任务清单不存在，无法执行重试")
        jobs = loads(jobs_path.read_text(encoding="utf-8"), [])
        if not isinstance(jobs, list) or len(jobs) != len(scope["tasks"]):
            raise BridgeError("无法读取原直连派发任务清单，无法执行局部重试")
        expected_jobs_sha = record.get("jobs_sha256")
        if not expected_jobs_sha or protocol.canonical_sha256(jobs) != expected_jobs_sha:
            raise BridgeError("直连派发任务清单哈希与签发派发记录不符，拒绝执行重试")
        old_project = pathlib.Path(str(record["project_dir"]))
        target_project = (
            old_project.parent / f"direct-{uuid.uuid4().hex[:8]}"
            if rerun_all
            else old_project
        )
        attempt_jobs = copy.deepcopy(jobs) if rerun_all else jobs
        snapshot = self.store.execution_manifest(run["run_id"]) or {}
        published_scopes = (snapshot.get("published") or {}).get("scopes") or {}
        common_scope = published_scopes.get("common") or {}
        common_artifacts = {
            item["path"].casefold(): item for item in common_scope.get("artifacts", [])
        }
        shared_inputs: dict[str, dict[str, Any]] = {}
        upstream_results: dict[str, str] = {}
        invalidated_task_ids: set[str] = set()
        old_project_resolved = old_project.resolve()
        staged_copies: list[tuple[pathlib.Path, pathlib.Path, str]] = []
        repair_base = self._repair_base(scope)
        for i, (task, job) in enumerate(zip(scope["tasks"], attempt_jobs)):
            expected_id = handoff.task_identity(scope["id"], i + 1, task)
            if str(job.get("id") or "") != expected_id:
                raise BridgeError(f"直连任务清单编号与签发范围不符：{job.get('id')} != {expected_id}")
            workspace_name = str(job.get("workspace") or f"subagent-{i + 1}")
            expected_outputs = [f"{workspace_name}/{self._target_path(p)}" for p in task["target_files"]]
            if list(job.get("outputs") or []) != expected_outputs:
                raise BridgeError(f"直连任务清单声明产物与签发范围不符：{expected_id}")
            _, binding = handoff.binding_for_scope(snapshot, scope["id"])
            approval_manifest = (binding.get("signed") or {}).get("handoff_manifest")
            if approval_manifest:
                manifest_path = target_project / workspace_name / "inputs" / "handoff_manifest.json"
                if manifest_path.exists() and loads(manifest_path.read_text(encoding="utf-8"), {}) != approval_manifest:
                    invalidated_task_ids.add(expected_id)
                if rerun_all or not manifest_path.is_file() or expected_id in invalidated_task_ids:
                    manifest_path.parent.mkdir(parents=True, exist_ok=True)
                    if not manifest_path.parent.resolve().is_relative_to(target_project.resolve()):
                        raise BridgeError("交接输入目录已离开执行区")
                    handoff.write_json(manifest_path, approval_manifest)
                sources = job.setdefault("protected_sources", {})
                sources.pop(str(old_project / workspace_name / "inputs" / "handoff_manifest.json"), None)
                sources[str(manifest_path)] = protocol.file_sha256(str(manifest_path))
            if repair_base:
                repair = scope["repair"]
                fixture_inputs = [(f"assembled/{rel}", source, sha) for rel, source, sha, _ in repair_base]
                fixture_inputs.append(("delivery_failure.json", pathlib.Path(repair["receipt_path"]),
                                       repair["receipt_sha256"]))
                for rel, source, sha in fixture_inputs:
                    old = old_project / workspace_name / "inputs" / rel
                    dest = target_project / workspace_name / "inputs" / rel
                    sources = job.setdefault("protected_sources", {})
                    sources.pop(str(old), None)
                    sources[str(dest)] = sha
                    if rerun_all or not dest.is_file() or protocol.file_sha256(str(dest)) != sha:
                        invalidated_task_ids.add(expected_id)
                        staged_copies.append((source, dest, sha))
            if rerun_all:
                rewritten_deps: list[dict[str, Any]] = []
                for dep_out in job.get("depends_on_outputs") or []:
                    dep_copy = dict(dep_out)
                    src_raw = dep_copy.get("source")
                    if src_raw:
                        src_path = pathlib.Path(str(src_raw)).resolve()
                        if src_path.is_relative_to(old_project_resolved):
                            rel_dep = src_path.relative_to(old_project_resolved)
                            dep_copy["source"] = str(target_project / rel_dep)
                    rewritten_deps.append(dep_copy)
                job["depends_on_outputs"] = rewritten_deps
            for relative, sha in (task.get("project_inputs") or {}).items():
                source_root = pathlib.Path(run["project_dir"]).resolve()
                source = (source_root / relative).resolve()
                if not source.is_relative_to(source_root):
                    raise BridgeError(f"项目输入已离开项目目录 {relative}")
                if not source.is_file() or protocol.file_sha256(str(source)) != sha:
                    raise BridgeError(f"项目签发输入哈希已变更 {relative}")
                dst = target_project / workspace_name / "inputs" / "source" / relative
                if rerun_all or not dst.is_file() or protocol.file_sha256(str(dst)) != sha:
                    invalidated_task_ids.add(expected_id)
                    staged_copies.append((source, dst, sha))
            for target in task.get("requires_common") or []:
                norm = self._target_path(target).casefold()
                if common_scope.get("status") not in ("published", "partial"):
                    raise BridgeError(f"所需的共用输出未通过验收 {target}")
                artifact = common_artifacts.get(norm)
                if artifact is None:
                    raise BridgeError(f"所需的共用输出未通过验收 {target}")
                art_src = pathlib.Path(artifact["absolute_path"])
                if not art_src.is_file() or protocol.file_sha256(str(art_src)) != artifact["sha256"]:
                    raise BridgeError(f"所需的共用输出缺失或哈希已变更 {target}")
                dst = target_project / workspace_name / "inputs" / "shared" / artifact["path"]
                if rerun_all or not dst.is_file() or protocol.file_sha256(str(dst)) != artifact["sha256"]:
                    invalidated_task_ids.add(expected_id)
                    staged_copies.append((art_src, dst, artifact["sha256"]))
                shared_inputs[artifact["path"]] = artifact
                upstream_results["common"] = str(common_scope.get("result_sha256") or "")
            for req in task.get("requires_scope_files") or []:
                up_scope_id = str(req["scope"])
                up_path = self._target_path(req["path"])
                up_scope = published_scopes.get(up_scope_id) or {}
                if up_scope.get("status") != "published":
                    raise BridgeError(f"所需的上游分支 {up_scope_id} 产物未通过验收 {up_path}")
                up_arts = {
                    item["path"].casefold(): item
                    for item in up_scope.get("artifacts", [])
                }
                artifact = up_arts.get(up_path.casefold())
                if artifact is None:
                    raise BridgeError(f"所需的上游分支 {up_scope_id} 产物未通过验收 {up_path}")
                art_src = pathlib.Path(artifact["absolute_path"])
                if not art_src.is_file() or protocol.file_sha256(str(art_src)) != artifact["sha256"]:
                    raise BridgeError(f"所需的上游分支 {up_scope_id} 产物缺失或哈希已变更 {up_path}")
                for dst in (
                    target_project / workspace_name / "inputs" / "shared" / artifact["path"],
                    target_project / workspace_name / artifact["path"],
                ):
                    if rerun_all or not dst.is_file() or protocol.file_sha256(str(dst)) != artifact["sha256"]:
                        invalidated_task_ids.add(expected_id)
                        staged_copies.append((art_src, dst, artifact["sha256"]))
                shared_inputs[f"{up_scope_id}:{artifact['path']}"] = artifact
                upstream_results[up_scope_id] = str(up_scope.get("result_sha256") or "")
        for req in scope.get("assembled_paths", []):
            up_scope_id = req["scope"]
            up_scope = published_scopes.get(up_scope_id) or {}
            artifact = next((item for item in up_scope.get("artifacts", [])
                             if item["path"].casefold() == req["path"].casefold()), None)
            if up_scope.get("status") != "published" or not artifact or not self._branch_artifact_matches(artifact):
                raise BridgeError(f"最终组装缺少已核验版本：{req['path']}")
            shared_inputs[f"{up_scope_id}:{artifact['path']}"] = artifact
            upstream_results[up_scope_id] = str(up_scope.get("result_sha256") or "")
        for up_scope_id in scope.get("requires_scopes") or []:
            up_scope = published_scopes.get(up_scope_id) or {}
            if up_scope.get("status") != "published":
                raise BridgeError(f"所需的上游分支 {up_scope_id} 未通过验收")
            upstream_results[up_scope_id] = str(up_scope.get("result_sha256") or "")
        if rerun_all:
            target_project.mkdir(parents=True, exist_ok=True)
        for src, dst, sha in staged_copies:
            self._copy_branch_input(src, dst, sha)
        if rerun_all and record["request"].get("seed"):
            for task, job in zip(scope["tasks"], attempt_jobs):
                for output in job.get("outputs") or []:
                    seed_path = target_project / output
                    seed_path.parent.mkdir(parents=True, exist_ok=True)
                    if not seed_path.exists():
                        seed_path.write_text(f"Mock artifact for {scope['id']} / {task['title']}\n", encoding="utf-8")
        return attempt_jobs, target_project, shared_inputs, upstream_results, invalidated_task_ids

    def _retry_direct_branch_scope(
        self,
        run: dict[str, Any],
        scope: dict[str, Any],
        record: dict[str, Any],
        retry_task_id: str | None,
        *,
        rerun_all: bool = False,
        prepared: tuple[list[dict[str, Any]], pathlib.Path, dict[str, dict[str, Any]], dict[str, str], set[str]] | None = None,
    ) -> None:
        """Incrementally retry only the failed/stale task(s) of a direct-sub scope."""
        try:
            jobs, project, shared_inputs, upstream_results, invalidated_task_ids = (
                prepared
                if prepared is not None
                else self._prepare_direct_branch_retry(run, scope, record, rerun_all=rerun_all)
            )
            prior_tasks = None if rerun_all else ((record.get("result") or {}).get("tasks") or [])
            route = (
                dict(scope["route"])
                if isinstance(scope.get("route"), dict) and scope["route"].get("adapter")
                else (record["request"].get("direct_route") or self._branch_sub_route(run, scope["id"], scope=scope))
            )
            permissions = jobs[0]["permissions"] if jobs else self._tooling(run, role="sub")["mode"]
            perm_mode = resolve_tooling({"tooling": {"mode": permissions}}, role="sub")["dsh_permission_mode"]
            request_meta = {
                **dict(record.get("request") or {}),
                "shared_inputs": list(shared_inputs.values()),
                "upstream_results": upstream_results,
            }
            run_direct_jobs(
                store=self.store,
                config=self.config,
                run=run,
                run_dir=self.run_dir(run["run_id"]),
                mock_runtime=self._mock_runtime(run),
                hub_id="integration",
                purpose="branch_execution",
                request_key=record["request_key"],
                project_dir=project,
                route=route,
                jobs=jobs,
                request_meta=request_meta,
                permission_mode=perm_mode,
                retry_task_id=None if rerun_all else retry_task_id,
                prior_tasks=prior_tasks,
                invalidate_task_ids=invalidated_task_ids,
            )
        except Exception as exc:
            cur = self.store.dispatch(record["request_key"])
            if cur is not None and cur["state"] == "launching":
                with self.store.tx() as conn:
                    self.store.update_dispatch(
                        conn, record["request_key"], state="failed", error=str(exc)[:1000]
                    )
            raise

    @staticmethod
    def _upstream_hash_map(shared_inputs: Sequence[dict[str, Any]] | None) -> dict[str, str]:
        mapping: dict[str, str] = {}
        for item in shared_inputs or []:
            if not isinstance(item, dict) or not item.get("path") or not item.get("sha256"):
                continue
            scope_tag = str(item.get("scope") or "common")
            mapping[f"{scope_tag}:{item['path']}"] = str(item["sha256"])
        return mapping

    def _run_branch_joint_verifiers(
        self,
        run: dict[str, Any],
        scope: dict[str, Any],
        snapshot: dict[str, Any],
        artifacts: list[tuple[str, pathlib.Path, str, str]],
        destination: pathlib.Path,
        shared_inputs: Sequence[dict[str, Any]] | None = None,
        *,
        diagnostic: bool = False,
    ) -> list[dict[str, Any]]:
        gate = "diagnostic" if diagnostic else "delivery"
        verifiers = list((snapshot.get("signed") or {}).get("diagnostic_probes" if diagnostic else "joint_verifiers") or [])
        if not diagnostic:
            verifiers.extend(scope.get("retirement_verifiers", []))
        generated = scope.get("generated_probes", []) if diagnostic else []
        if not verifiers and not generated:
            return []
        destination.parent.mkdir(parents=True, exist_ok=True)
        results: list[dict[str, Any]] = []
        gate_results: list[dict[str, Any]] = []
        evidence = None
        with tempfile.TemporaryDirectory(prefix=".branch-stage-", dir=destination.parent) as tmp_dir:
            stage = pathlib.Path(tmp_dir)
            manifest_artifacts = []
            own_paths: set[str] = set()
            for local, source, sha, _stamp in artifacts:
                staged = stage / local
                staged.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, staged)
                if protocol.file_sha256(str(staged)) != sha:
                    raise BridgeError(f"联合验收暂存哈希不匹配 {local}")
                own_paths.add(local.casefold())
                manifest_artifacts.append({"target": local, "path": str(staged), "sha256": sha})

            # Stage upstream shared artifacts (requires_common & requires_scope_files) with SHA-256 verification.
            manifest_shared = []
            staged_integrity: list[tuple[str, pathlib.Path, str]] = []
            shared_rel_seen: set[str] = set()
            for item in shared_inputs or []:
                if not isinstance(item, dict) or not item.get("path") or not item.get("absolute_path") or not item.get("sha256"):
                    continue
                rel = self._target_path(item["path"])
                src = pathlib.Path(str(item["absolute_path"]))
                sha = str(item["sha256"])
                if not src.is_file() or protocol.file_sha256(str(src)) != sha:
                    raise BridgeError(f"联合验收依赖的上游工件缺失或哈希已变更：{rel}")
                staged_shared = stage / "inputs" / "shared" / rel
                self._copy_branch_input(src, staged_shared, sha)
                staged_integrity.append((f"inputs/shared/{rel}", staged_shared, sha))
                staged_direct: pathlib.Path | None = None
                if rel.casefold() not in own_paths and rel.casefold() not in shared_rel_seen:
                    staged_direct = stage / rel
                    self._copy_branch_input(src, staged_direct, sha)
                    staged_integrity.append((rel, staged_direct, sha))
                    shared_rel_seen.add(rel.casefold())
                manifest_shared.append({
                    "scope": item.get("scope") or "common",
                    "target": rel,
                    "path": str(staged_direct or staged_shared),
                    "shared_path": str(staged_shared),
                    "sha256": sha,
                })

            # Stage signed project_inputs so joint verifiers referencing signed project sources can read them.
            manifest_project_inputs = []
            project_root = pathlib.Path(run["project_dir"]).resolve() if run.get("project_dir") else None
            seen_proj: set[str] = set()
            if project_root is not None:
                for task in scope.get("tasks") or []:
                    for rel_raw, sha in (task.get("project_inputs") or {}).items():
                        rel = self._target_path(rel_raw)
                        if rel.casefold() in seen_proj:
                            continue
                        seen_proj.add(rel.casefold())
                        src = (project_root / rel).resolve()
                        if not src.is_relative_to(project_root) or not src.is_file() or protocol.file_sha256(str(src)) != sha:
                            raise BridgeError(f"联合验收依赖的签发项目输入缺失或哈希已变更：{rel}")
                        staged_src = stage / "inputs" / "source" / rel
                        self._copy_branch_input(src, staged_src, sha)
                        staged_integrity.append((f"inputs/source/{rel}", staged_src, sha))
                        staged_direct = None
                        if rel.casefold() not in own_paths and rel.casefold() not in shared_rel_seen:
                            staged_direct = stage / rel
                            if not staged_direct.exists():
                                self._copy_branch_input(src, staged_direct, sha)
                                staged_integrity.append((rel, staged_direct, sha))
                        manifest_project_inputs.append({
                            "target": rel,
                            "path": str(staged_direct or staged_src),
                            "source_path": str(staged_src),
                            "sha256": sha,
                        })

            manifest_file = stage / ".multi-hub-delivery.json"
            manifest_file.write_text(
                dumps({
                    "scope": scope["id"],
                    "scope_sha256": scope["sha256"],
                    "approval_id": snapshot.get("approval_id"),
                    "plan_sha256": (snapshot.get("signed") or {}).get("sha256"),
                    "artifacts": manifest_artifacts,
                    "shared_inputs": manifest_shared,
                    "project_inputs": manifest_project_inputs,
                }),
                encoding="utf-8",
            )
            env = {**os.environ, "MULTI_HUB_DELIVERY_MANIFEST": str(manifest_file)}
            for check in verifiers:
                receipt = {
                    "name": check["name"], "argv": check["argv"], "timeout_seconds": check.get("timeout_seconds"),
                    "stdout": "", "stderr": "", "exit_code": None,
                }
                try:
                    proc = run_quiet(
                        check["argv"],
                        cwd=stage,
                        env=env,
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=None if adaptive(run) else float(check.get("timeout_seconds") or 120),
                    )
                except subprocess.TimeoutExpired as exc:
                    for field in ("stdout", "stderr"):
                        output = getattr(exc, field) or ""
                        receipt[field] = output.decode("utf-8", "replace") if isinstance(output, bytes) else output
                    gate_results.append({**receipt, "status": "timeout"})
                    continue
                except OSError as exc:
                    gate_results.append({**receipt, "status": "environment_blocked", "stderr": str(exc)})
                    continue
                gate_results.append({
                    **receipt, "exit_code": proc.returncode, "stdout": proc.stdout or "",
                    "stderr": proc.stderr or "", "status": "contract_failed" if proc.returncode else "passed",
                })
                if proc.returncode:
                    continue
                results.append({
                    "name": check["name"],
                    "exit_code": 0,
                    "stdout": (proc.stdout or "")[-1000:],
                    "shared_inputs": [
                        {"scope": item["scope"], "target": item["target"], "sha256": item["sha256"]}
                        for item in manifest_shared
                    ],
                })
            for spec in generated:
                result = diagnostic_probes.execute(stage, spec, advisory=adaptive(run))
                gate_results.append(result)
                if result["status"] == "passed":
                    results.append(result)
            manifest_file.unlink(missing_ok=True)
            for local, _source, sha, _stamp in artifacts:
                if protocol.file_sha256(str(stage / local)) != sha:
                    raise BridgeError(f"分支联合验收期间工件被篡改：{local}")
            for label, staged_path, sha in staged_integrity:
                if not staged_path.is_file() or protocol.file_sha256(str(staged_path)) != sha:
                    raise BridgeError(f"分支联合验收期间上游输入被篡改：{label}")
            failures = [item for item in gate_results if item["status"] != "passed"]
            if failures:
                archived_inputs = [
                    *((f"source/{item['target']}", pathlib.Path(item["source_path"]), item["sha256"])
                      for item in manifest_project_inputs),
                    *((f"shared/{item['scope']}/{item['target']}", pathlib.Path(item["shared_path"]), item["sha256"])
                      for item in manifest_shared),
                ]
                evidence = record_failed_delivery(
                    destination.parent.parent, scope=scope, snapshot=snapshot,
                    artifacts=artifacts, shared_inputs=list(shared_inputs or []), results=gate_results, gate=gate,
                    archived_inputs=archived_inputs,
                )
        if evidence:
            if diagnostic:
                return [{"status": "needs_probe_review", **evidence}]
            detail = "；".join(
                f"{item['name']} ({item['exit_code'] if item['exit_code'] is not None else item['status']}) "
                + (item["stderr"] or item["stdout"])[-300:]
                for item in failures
            )
            raise DeliveryVerificationFailed(f"分支联合验收失败：{detail}", evidence)
        return results

    @staticmethod
    def _sync_latest_published_dir(
        version_dir: pathlib.Path,
        destination: pathlib.Path,
        *,
        dispatch_id: str | None = None,
    ) -> bool:
        """Atomically refresh convenience ``published/`` mirror from an immutable verified version dir.

        Preserves pre-V6 legacy ``published/`` directories (existing without a sibling
        ``.published-latest.json`` marker) untouched so older receipts remain intact.
        Always copies files independently via ``shutil.copyfile`` (no hardlinks) so mutating
        ``published/`` can never alter immutable ``published-<tag>-<nonce>/`` archives.
        """
        marker_path = destination.parent / ".published-latest.json"
        if (destination.exists() or destination.is_symlink()) and not marker_path.is_file():
            return False

        destination.parent.mkdir(parents=True, exist_ok=True)
        nonce = uuid.uuid4().hex[:8]
        mirror_tmp = destination.parent / f".latest-tmp-{nonce}"
        backup_dir = destination.parent / f".latest-old-{nonce}"
        marker_tmp = destination.parent / f".published-latest-{nonce}.tmp"
        marker_payload = dumps({"publish_dir": str(version_dir), "dispatch_id": dispatch_id}) + "\n"

        try:
            shutil.copytree(version_dir, mirror_tmp, copy_function=shutil.copyfile)
            marker_tmp.write_text(marker_payload, encoding="utf-8")
            moved_old = False
            swapped_new = False
            if destination.exists() or destination.is_symlink():
                destination.rename(backup_dir)
                moved_old = True
            try:
                mirror_tmp.rename(destination)
                swapped_new = True
                marker_tmp.replace(marker_path)
            except Exception:
                if swapped_new and destination.exists():
                    try:
                        destination.rename(mirror_tmp)
                    except OSError:
                        shutil.rmtree(destination, ignore_errors=True)
                if moved_old and backup_dir.exists() and not destination.exists():
                    backup_dir.rename(destination)
                raise
            if moved_old:
                shutil.rmtree(backup_dir, ignore_errors=True)
            return True
        except Exception:
            shutil.rmtree(mirror_tmp, ignore_errors=True)
            marker_tmp.unlink(missing_ok=True)
            raise

    def _publish_branch_scope(self, run, record, scope, destination, snapshot):
        tasks = (record["result"] or {}).get("tasks") or []
        if len(tasks) != len(scope["tasks"]):
            raise BridgeError("执行器返回的任务数与签发清单不符")
        artifacts = []
        task_failures = []
        gate_failures = []
        review_checks = []
        acceptance_items = []
        project = pathlib.Path(record["project_dir"]).resolve()
        is_direct = bool(record["request"].get("direct_adapter"))
        task_review = None if is_direct else (record["request"].get("task_review") or scope.get("task_review"))
        use_platform_review = not task_review and bool(
            record["request"].get("platform_review")
            or (self.config.get("review") or {}).get("enabled", True)
        )
        for index, (task, result) in enumerate(zip(scope["tasks"], tasks), start=1):
            if result.get("task_id") != handoff.task_identity(scope["id"], index, task):
                raise BridgeError("执行任务编号与签发清单不符")
            stamp = result.get("verified_by")
            valid_stamps = (
                {"checks", "checker", "final"}
                if (record["request"].get("seed") or use_platform_review or is_direct)
                else {"checker", "final"}
            )
            if result.get("status") != "approved" or not result.get("review_approved") or stamp not in valid_stamps:
                task_failures.append(f"{task['title']} · {result.get('status')} · {stamp}")
                continue
            workspace = pathlib.Path(result["workspace"]).resolve()
            if workspace.parent != project:
                raise BridgeError("工作目录与签发隔离区不一致")
            prefix = record["request"].get("repair_workspace_prefix")
            if prefix and (not scope.get("repair") or prefix != f"repairs/{scope['id']}"):
                raise BridgeError("返修输出目录与签发不一致")
            output_root = (workspace / prefix).resolve() if prefix else workspace
            if not output_root.is_relative_to(workspace):
                raise BridgeError("返修输出目录越界")
            expected_manifest = snapshot["signed"].get("handoff_manifest")
            if expected_manifest:
                path = output_root / "inputs" / "handoff_manifest.json"
                if (not path.is_file() or not path.resolve().is_relative_to(output_root)
                        or loads(path.read_text(encoding="utf-8"), {}) != expected_manifest):
                    raise BridgeError(f"任务交接输入不完整或已更改：{result['task_id']}")
            approved = {
                str(item["path"]).replace("\\", "/").casefold(): item["sha256"]
                for item in result["approved_artifacts"]
            }
            for target in task["target_files"]:
                local = self._target_path(target)
                source = (output_root / local).resolve()
                if not source.is_relative_to(output_root) or not source.is_file():
                    raise BridgeError(f"缺少已审查的输出 {local}")
                rel = source.relative_to(project).as_posix()
                sha = protocol.file_sha256(str(source))
                if sha != approved.get(rel.casefold()) and sha != approved.get(source.as_posix().casefold()):
                    raise BridgeError(f"输出与审查哈希相异 {local}")
                if local in task.get("preserve_outputs", {}) and task["preserve_outputs"][local] != sha:
                    raise BridgeError(f"承诺保留的一期工件字节已改变：{local}")
                artifacts.append((local, source, sha, stamp))
            acceptance_items.extend(task.get("acceptance") or [])
            for exec_idx, executed in enumerate(result.get("executed") or [], start=1):
                cmd = executed.get("command") or executed.get("argv") or ""
                argv = [str(x) for x in cmd] if isinstance(cmd, list) else [str(cmd)]
                review_checks.append({
                    "index": len(review_checks) + 1,
                    "argv": argv,
                    "exit_code": executed.get("exit_code"),
                    "cwd": executed.get("cwd"),
                    "stdout": executed.get("stdout") or "",
                })

        shared_inputs = record["request"].get("shared_inputs", [])
        if not task_failures and scope.get("assembled_paths"):
            by_path = {(item.get("scope") or "common", item["path"].casefold()): item for item in shared_inputs}
            for entry in scope["assembled_paths"]:
                artifact = by_path.get((entry["scope"], entry["path"].casefold()))
                if not artifact:
                    raise BridgeError(f"最终组装缺少已核验版本：{entry['path']}")
                source = pathlib.Path(artifact["absolute_path"])
                if not source.is_file() or protocol.file_sha256(str(source)) != artifact["sha256"]:
                    raise BridgeError(f"最终组装工件已改变：{entry['path']}")
                artifacts.append((entry["path"], source, artifact["sha256"], artifact["verified_by"]))
        platform_review_result = None
        if artifacts and scope.get("repair"):
            changed = {local.casefold() for local, _path, _sha, _stamp in artifacts}
            artifacts.extend(item for item in self._repair_base(scope) if item[0].casefold() not in changed)
        if artifacts and use_platform_review:
            signed = snapshot["signed"]
            review_facts = review.artifact_facts(
                [{"path": str(source), "sha256": sha} for _local, source, sha, _stamp in artifacts],
                limit=len(artifacts),
            )
            review_record = {
                "request_key": record["request_key"],
                "dispatch_id": record.get("dispatch_id"),
                "hub_id": record.get("hub_id"),
                "purpose": "execution",
                "request": {
                    "plan_sha256": signed["sha256"],
                    "approval_id": snapshot["approval_id"],
                    "scope": scope["id"],
                    "scope_sha256": scope["sha256"],
                    "action": {
                        "question": f"分支 {scope['id']} 签批交付复核",
                        "acceptance": acceptance_items,
                    },
                },
            }
            platform_review_result = self._platform_review(
                run, review_record, artifacts=review_facts, checks=review_checks
            )
            verdict = platform_review_result.get("verdict")
            if verdict not in {"pass", "skipped"}:
                gate_failures.append(
                    f"独立事实审查={verdict}：{platform_review_result.get('reason') or '未通过'}"
                )
            elif verdict == "pass":
                artifacts = [(local, source, sha, "platform_review") for local, source, sha, _ in artifacts]

        upstream_results = dict(record["request"].get("upstream_results") or {})
        joint_results: list[dict[str, Any]] = []
        probe_results: list[dict[str, Any]] = []
        failure_receipt = None
        if not task_failures and not gate_failures and artifacts and not scope.get("reconsideration_intermediate"):
            try:
                joint_results = self._run_branch_joint_verifiers(
                    run, scope, snapshot, artifacts, destination, shared_inputs=shared_inputs
                )
            except BridgeError as exc:
                gate_failures.append(str(exc))
                if isinstance(exc, DeliveryVerificationFailed):
                    failure_receipt = exc.receipt
        if (not task_failures and not gate_failures and artifacts and not scope.get("reconsideration_intermediate")
                and (snapshot["signed"].get("diagnostic_probes") or scope.get("generated_probes"))):
            probe_results = self._run_branch_joint_verifiers(
                run, scope, snapshot, artifacts, destination, shared_inputs=shared_inputs, diagnostic=True,
            )
            for item in probe_results:
                if item.get("status") != "needs_probe_review":
                    continue
                decision_file = pathlib.Path(item["receipt_path"]).with_name("probe-review.json")
                decision = loads(decision_file.read_text(encoding="utf-8"), {}) if decision_file.is_file() else {}
                if decision.get("fingerprint") == item["fingerprint"] and decision.get("receipt_sha256") == item["receipt_sha256"]:
                    item["review"] = decision
                if (item.get("review") or {}).get("verdict") == "contract_regression":
                    failure_receipt = {**item, "classification": "needs_attribution"}
                if (item.get("review") or {}).get("verdict") != "superseded":
                    gate_failures.append("交付门禁通过，失败的诊断探针需要契约复核")

        records = []
        publish_dir: pathlib.Path | None = None
        if not gate_failures and artifacts and (not task_review or not task_failures):
            pub_parent = destination.parent
            pub_parent.mkdir(parents=True, exist_ok=True)
            pub_tag = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(record.get("dispatch_id") or "pub")).strip("_") or "pub"
            nonce = uuid.uuid4().hex[:8]
            staging_dir = pub_parent / f".staging-{pub_tag}-{nonce}"
            version_dir = pub_parent / f"published-{pub_tag}-{nonce}"
            try:
                staging_dir.mkdir(parents=True, exist_ok=False)
                for local, source, sha, _stamp in artifacts:
                    staged = staging_dir / local
                    staged.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(source, staged)
                    if protocol.file_sha256(str(staged)) != sha:
                        raise BridgeError(f"交付复制过程中输出变更 {local}")
                for local, _source, sha, _stamp in artifacts:
                    staged = staging_dir / local
                    if not staged.is_file() or protocol.file_sha256(str(staged)) != sha:
                        raise BridgeError(f"交付二次校验失败 {local}")
                staging_dir.rename(version_dir)
                publish_dir = version_dir
            except Exception:
                shutil.rmtree(staging_dir, ignore_errors=True)
                raise
            self._sync_latest_published_dir(
                version_dir, destination, dispatch_id=record.get("dispatch_id")
            )
            for local, _source, sha, stamp in artifacts:
                records.append({
                    "path": local,
                    "absolute_path": str(version_dir / local),
                    "sha256": sha,
                    "scope": scope["id"],
                    "dispatch_id": record.get("dispatch_id"),
                    "verified_by": stamp,
                })
        failures = [*task_failures, *gate_failures]
        review_entry = (
            {
                "request_key": record["request_key"],
                "verdict": platform_review_result.get("verdict"),
                "reason": platform_review_result.get("reason"),
                "findings": platform_review_result.get("findings") or [],
                "prompt_path": platform_review_result.get("prompt_path"),
                "binding": platform_review_result.get("binding"),
                "usage": platform_review_result.get("usage"),
                "route": platform_review_result.get("route"),
                "session_id": platform_review_result.get("session_id"),
                "mock": platform_review_result.get("mock"),
            }
            if platform_review_result
            else None
        )
        prev_scope = ((snapshot.get("published") or {}).get("scopes") or {}).get(scope["id"]) or {}
        review_history = list(prev_scope.get("platform_review_history") or [])
        if not review_history and isinstance(prev_scope.get("platform_review"), dict):
            review_history.append(prev_scope["platform_review"])
        if review_entry is not None:
            seen_prompts = {item.get("prompt_path") for item in review_history if item.get("prompt_path")}
            if not review_entry.get("prompt_path") or review_entry["prompt_path"] not in seen_prompts:
                review_history.append(review_entry)
        return {
            "status": "published" if not failures else ("partial" if records else "failed"),
            "error": "；".join(failures) if failures else None,
            "task_failures": task_failures,
            "gate_failures": gate_failures,
            "artifacts": records,
            "publish_dir": str(publish_dir) if publish_dir is not None else None,
            "tasks": tasks,
            **({"plan_notes": [{"task_id": t["task_id"], **note} for t in tasks
                               for note in t.get("plan_notes", [])]} if task_review else {}),
            "dispatch_finished": record["result"].get("finished"),
            "summary_path": record["result"]["summary_path"],
            "shared_inputs": shared_inputs,
            "upstream_results": upstream_results,
            "platform_review": review_entry,
            "platform_review_history": review_history,
            "joint_verifiers": joint_results,
            **({"artifact_impact": scope["artifact_impact"]} if scope.get("artifact_impact") else {}),
            **({"reconsideration_internal": True} if scope.get("reconsideration_intermediate") else {}),
            **({"diagnostic_probes": probe_results} if probe_results else {}),
            **({"repair_of": scope["repair_of"], "repair": scope["repair"]} if scope.get("repair") else {}),
            **({"delivery_failure": failure_receipt} if failure_receipt else {}),
            "review_nonce": (record.get("request") or {}).get("review_nonce"),
            "result_sha256": protocol.canonical_sha256({
                "scope_sha256": scope["sha256"],
                "artifacts": records,
                "shared_inputs": shared_inputs,
                "upstream_results": upstream_results,
                "dispatch_id": record["dispatch_id"],
                "finished": record["result"].get("finished"),
            }),
        }

    def _verify_retained_scope(self, run, scope, root, snapshot, dependencies, upstream_results):
        retained = scope["retained"]
        path, old = retained["path"], retained["old"]
        archive = (pathlib.Path(run["project_dir"]) / "reference" / "phase-one").resolve()
        source = (archive / old["archive"]).resolve()
        if not source.is_relative_to(archive) or not source.is_file():
            raise BridgeError(f"一期工件的冻结副本不可读：{path}")
        scope_root = root / scope["id"]
        binding = {
            "approval_id": snapshot["approval_id"], "sha256": scope["sha256"],
            "upstream_results": upstream_results,
        }
        key = protocol.canonical_sha256(binding)
        receipt = scope_root / f"reuse-{key}.json"
        version_dir = scope_root / f"verified-{key[:16]}"
        destination = version_dir / path
        if receipt.is_file():
            saved = loads(receipt.read_text(encoding="utf-8"), {})
            if (saved.get("binding") == binding and source.is_file() and destination.is_file()
                    and protocol.file_sha256(str(source)) == old["sha256"]
                    and protocol.file_sha256(str(destination)) == old["sha256"]):
                return saved["result"]
            raise BridgeError(f"旧工件的签发或核验回执已经改变：{path}")
        if not destination.resolve().is_relative_to(version_dir.resolve()):
            raise BridgeError(f"旧工件复用目录越界：{path}")
        artifacts = [(path, source, old["sha256"], "retained_artifact")]
        checks = []
        if retained.get("verifier"):
            signed = {**snapshot["signed"], "joint_verifiers": [retained["verifier"]]}
            checks = self._run_branch_joint_verifiers(
                run, scope, {**snapshot, "signed": signed}, artifacts, scope_root / "published",
                shared_inputs=dependencies,
            )
        self._copy_branch_input(source, destination, old["sha256"])
        result = {
            "status": "published", "reconsideration_internal": True, "joint_verifiers": checks,
            "shared_inputs": dependencies, "upstream_results": upstream_results,
            "artifacts": [{"path": path, "absolute_path": str(destination), "scope": scope["id"],
                           "sha256": old["sha256"], "verified_by": "retained_artifact"}],
            "result_sha256": key, "publish_dir": str(version_dir), "tasks": [],
        }
        handoff.write_json(receipt, {"binding": binding, "result": result})
        return result

    @staticmethod
    def _branch_artifact_matches(artifact: dict[str, Any]) -> bool:
        try:
            path = pathlib.Path(artifact["absolute_path"])
            return path.is_file() and protocol.file_sha256(str(path)) == artifact["sha256"]
        except (KeyError, OSError):
            return False

    def _tick_branch_execution(self, run, snapshot):
        run_id = run["run_id"]
        if self._is_run_cancelled(run_id):
            return
        signed = snapshot["signed"]
        try:
            handoff.validate_manifest(signed, approval_id=snapshot["approval_id"])
            for supplement in snapshot.get("supplements", []):
                supplemental = supplement["signed"]
                handoff.validate_manifest(supplemental, approval_id=supplement["approval_id"])
                if supplemental["handoff_manifest"]["parent_manifest_sha256"] != signed["handoff_manifest"]["manifest_sha256"]:
                    raise protocol.ProtocolError("局部补签已离开原签发")
        except protocol.ProtocolError as exc:
            self._fail_execution(run_id, str(exc))
            return
        plan = self.store.plan_version(run_id, signed["plan_id"], signed["version"])
        if plan["status"] != "approved" or plan["sha256"] != signed["sha256"]:
            self._fail_execution(run_id, "签发已失效")
            return
        root = self.run_dir(run_id) / "branches"
        previous = (snapshot["published"] or {}).get("scopes") or {}
        outcomes = {}
        active = False
        sub_pool = getattr(self, "_sub_pool", self._pool)
        review_pool = getattr(self, "_review_pool", self._pool)
        publishes = getattr(self, "_scope_publishes", None)
        if publishes is None:
            publishes = {}
            self._scope_publishes = publishes
        bindings = list(handoff.execution_bindings(snapshot))
        for scope, binding in bindings:
            scope_id = scope["id"]
            key = f"{run_id}:{scope_id}"
            record = self.store.dispatch(key)
            manifest = binding["signed"].get("handoff_manifest")
            if record and (record["request"]["scope_sha256"] != scope["sha256"]
                           or (manifest and record["request"].get("manifest_sha256") != manifest["manifest_sha256"])):
                outcomes[scope_id] = {"status": "failed", "error": "派发不属于已签发的任务清单"}
                continue
            saved = previous.get(scope_id, {})
            if saved.get("launch_failed") and record is None:
                outcomes[scope_id] = saved
                continue
            # Always validate upstream scope state & artifact hashes BEFORE considering cached reuse.
            refs = {path for task in scope["tasks"] for path in task["requires_common"]}
            common = outcomes.get("common", {})
            common_artifacts = {item["path"].casefold(): item for item in common.get("artifacts", [])}
            common_status = common.get("status")
            if refs:
                if common_status not in ("published", "partial", "failed", "blocked"):
                    active = True
                    outcomes[scope_id] = {"status": "waiting_common"}
                    continue
                common_ready = common_status in ("published", "partial")
                if common_ready:
                    for path in refs:
                        art = common_artifacts.get(self._target_path(path).casefold())
                        if art is None:
                            common_ready = False
                            break
                        art_path = pathlib.Path(str(art.get("absolute_path") or ""))
                        if not art_path.is_file() or protocol.file_sha256(str(art_path)) != str(art.get("sha256") or ""):
                            common_ready = False
                            break
                if not common_ready:
                    outcomes[scope_id] = {"status": "blocked", "error": "所需的共用输出未通过验收"}
                    continue
            req_scope_files = [
                req for task in scope["tasks"] for req in (task.get("requires_scope_files") or [])
            ]
            req_scope_files.extend(scope.get("assembled_paths", []))
            required_up_scopes = list(
                dict.fromkeys([*(scope.get("requires_scopes") or []), *(r["scope"] for r in req_scope_files)])
            )
            upstream_artifacts: dict[str, dict[str, dict[str, Any]]] = {}
            upstream_blocked: str | None = None
            upstream_waiting = False
            for up_id in required_up_scopes:
                up_out = outcomes.get(up_id, {})
                up_arts = {item["path"].casefold(): item for item in up_out.get("artifacts", [])}
                upstream_artifacts[up_id] = up_arts
                needed_for_up = {
                    self._target_path(r["path"]).casefold()
                    for r in req_scope_files
                    if r["scope"] == up_id
                }
                if needed_for_up - up_arts.keys() or up_out.get("status") != "published":
                    if up_out.get("status") in ("published", "partial", "failed", "blocked"):
                        upstream_blocked = f"所需的上游分支 {up_id} 输出未通过验收"
                        break
                    upstream_waiting = True
                elif any(not self._branch_artifact_matches(up_arts[path]) for path in needed_for_up):
                    upstream_blocked = f"所需的上游分支 {up_id} 已验收工件缺失或哈希已变更"
                    break
            if upstream_blocked:
                outcomes[scope_id] = {"status": "blocked", "error": upstream_blocked}
                continue
            if upstream_waiting:
                active = True
                outcomes[scope_id] = {"status": "waiting_upstream"}
                continue

            expected_upstream_hashes: dict[str, str] = {}
            expected_upstream_results: dict[str, str] = {}
            if refs:
                expected_upstream_results["common"] = str(common.get("result_sha256") or "")
                for path in sorted(refs, key=lambda p: self._target_path(p).casefold()):
                    art = common_artifacts[self._target_path(path).casefold()]
                    expected_upstream_hashes[f"common:{art['path']}"] = str(art["sha256"])
            for up_id in required_up_scopes:
                expected_upstream_results[up_id] = str(outcomes[up_id].get("result_sha256") or "")
            for req in req_scope_files:
                up_id = str(req["scope"])
                up_art = upstream_artifacts[up_id][self._target_path(req["path"]).casefold()]
                expected_upstream_hashes[f"{up_id}:{up_art['path']}"] = str(up_art["sha256"])

            if scope.get("kind") == "retained_artifact":
                if saved.get("status") == "failed" and saved.get("upstream_results") == expected_upstream_results:
                    outcomes[scope_id] = saved
                    continue
                try:
                    verify_key = (key, protocol.canonical_sha256(expected_upstream_results), "retained")
                    future = publishes.get(verify_key)
                    if not future:
                        dependencies = [
                            upstream_artifacts[item["scope"]][self._target_path(item["path"]).casefold()]
                            for item in req_scope_files
                        ]
                        future = publishes[verify_key] = review_pool.submit(
                            self._verify_retained_scope, run, scope, root, binding, dependencies, expected_upstream_results,
                        )
                        future.add_done_callback(lambda _f: self.store.notify_change())
                    if future.done():
                        outcomes[scope_id] = future.result()
                    else:
                        active = True
                        outcomes[scope_id] = {"status": "reviewing", "reconsideration_internal": True}
                except (BridgeError, OSError, ValueError) as exc:
                    outcomes[scope_id] = {"status": "failed", "reconsideration_internal": True,
                                          "error": str(exc), "upstream_results": expected_upstream_results,
                                          "launch_failed": True}
                continue

            saved_upstream_hashes = self._upstream_hash_map(saved.get("shared_inputs"))
            saved_upstream_results = dict(saved.get("upstream_results") or {})
            saved_upstream_matches = (
                saved_upstream_hashes == expected_upstream_hashes
                and (not expected_upstream_results or saved_upstream_results == expected_upstream_results)
            )
            record_upstream_matches = True
            if record is not None and (expected_upstream_hashes or expected_upstream_results):
                rec_req = record.get("request") or {}
                rec_hashes = self._upstream_hash_map(rec_req.get("shared_inputs"))
                rec_up_results = dict(rec_req.get("upstream_results") or {})
                record_upstream_matches = (
                    rec_hashes == expected_upstream_hashes
                    and (not expected_upstream_results or rec_up_results == expected_upstream_results)
                )

            current_nonce = (record["request"] or {}).get("review_nonce") if record else None
            if (
                key not in self._scope_launches
                and saved_upstream_matches
                and record_upstream_matches
                and saved.get("status") in ("published", "partial", "failed")
                and record
                and record["state"] == "collected"
                and "dispatch_finished" in saved
                and saved["dispatch_finished"] is not None
                and saved["dispatch_finished"] == record["result"].get("finished")
                and saved.get("review_nonce") == current_nonce
            ):
                outcomes[scope_id] = saved
                active = self._automatic_branch_repair(run, scope, saved, review_pool) or active
                continue
            try:
                pending = self._scope_launches.get(key)
                if pending:
                    if not pending.done():
                        active = True
                        outcomes[scope_id] = {"status": "starting"}
                        continue
                    self._scope_launches.pop(key)
                    pending.result()
                    record = self.store.dispatch(key)
                if record is None or (not record_upstream_matches and record["state"] in ("collected", "failed", "interrupted")):
                    for pub_key in [k for k in list(publishes) if k[0] == key]:
                        publishes.pop(pub_key, None)
                    route = self._branch_sub_route(run, scope_id, scope=scope)
                    subdir = "adms" if sub_uses_adms(str(route.get("adapter") or "dsh"), route) else "direct"
                    if scope.get("kind") in ("supplement", "repair"):
                        scope_dir = root / scope_id
                        scope_dir.mkdir(parents=True, exist_ok=True)
                        handoff.write_json(scope_dir / "handoff_manifest.json", manifest)
                    launch_fut = sub_pool.submit(
                        self._submit_branch_scope,
                        run,
                        scope,
                        key,
                        root / scope_id / subdir,
                        common_artifacts,
                        upstream_artifacts,
                        resubmit_fresh=(record is not None),
                        upstream_results=expected_upstream_results,
                        **({"review_context": binding["signed"]["review_context"]} if scope.get("task_review") else {}),
                        **({"handoff_manifest": manifest} if manifest else {}),
                    )
                    launch_fut.add_done_callback(lambda _f: self.store.notify_change())
                    self._scope_launches[key] = launch_fut
                    active = True
                    outcomes[scope_id] = {"status": "starting"}
                    continue
                if not record["request"].get("direct_adapter"):
                    record = self.bridge.poll(key)
                if record["state"] == "collected":
                    pub_key = (key, record["result"].get("finished"), current_nonce)
                    pub_future = publishes.get(pub_key)
                    if pub_future is None:
                        pub_future = review_pool.submit(
                            self._publish_branch_scope,
                            run,
                            record,
                            scope,
                            root / scope_id / "published",
                            {**binding, "published": snapshot["published"]},
                        )
                        pub_future.add_done_callback(lambda _f: self.store.notify_change())
                        publishes[pub_key] = pub_future
                        active = True
                        outcomes[scope_id] = {"status": "reviewing"}
                        continue
                    if not pub_future.done():
                        active = True
                        outcomes[scope_id] = {"status": "reviewing"}
                        continue
                    publishes.pop(pub_key, None)
                    outcome = outcomes[scope_id] = pub_future.result()
                    failure = outcome.get("delivery_failure") or {}
                    if ((self.config.get("review") or {}).get("auto_branch_repair")
                            and not route_is_mock(scope["route"])
                            and failure.get("classification") == "needs_attribution"
                            and not pathlib.Path(failure["receipt_path"]).with_name("automatic-repair.json").is_file()):
                        # The reviewer must read the persisted receipt and its published identity.
                        active = True
                elif not record["request"].get("direct_adapter") and self._resume_unexpected_dispatch_exit(run, record):
                    active = True
                    outcomes[scope_id] = {"status": "recovering"}
                elif record["state"] in ("failed", "confirmed_missing", "interrupted"):
                    outcomes[scope_id] = {
                        "status": "failed",
                        "error": record["error"],
                        "dispatch_state": record["state"],
                    }
                else:
                    active = True
                    outcomes[scope_id] = {
                        "status": "waiting_receipt" if record["state"] == "uncertain" else "running"
                    }
            except (AdapterError, BridgeError, OSError, subprocess.TimeoutExpired, ValueError) as exc:
                outcomes[scope_id] = {
                    "status": "failed",
                    "error": str(exc),
                    "launch_failed": record is None,
                    "tasks": ((record or {}).get("result") or {}).get("tasks", []),
                }
        for scope, _binding in bindings:
            if scope.get("selection_reason") == "abstention":
                outcomes[scope["id"]]["selection_reason"] = "abstention"
        artifacts = [item for outcome in outcomes.values() if not outcome.get("reconsideration_internal")
                     for item in outcome.get("artifacts", [])]
        supplemented = {item["task_id"] for item in snapshot.get("supplements", [])}
        still_deferred = [item for item in signed.get("needs_detail", []) if item["task_id"] not in supplemented]
        status = (
            "running"
            if active
            else "failed"
            if not artifacts
            else "complete"
            if all(item["status"] == "published" for item in outcomes.values()) and not still_deferred
            else "partial"
        )
        delivery = {
            "workflow": "branched",
            "status": status,
            "approval_id": snapshot["approval_id"],
            "version": signed["version"],
            "plan_sha256": signed["sha256"],
            "scopes": outcomes,
            **({"needs_detail": still_deferred} if signed.get("needs_detail") else {}),
            "artifacts": artifacts,
            "root": str(root),
        }
        if self._is_run_cancelled(run_id):
            return
        if delivery != snapshot["published"]:
            stage_dir = root / f".delivery-{uuid.uuid4().hex[:8]}"
            stage_file = stage_dir / "DELIVERY.json"
            stage_dir.mkdir(parents=True, exist_ok=True)
            try:
                stage_file.write_text(protocol.canonical_json(delivery), encoding="utf-8")
                committed = False
                with self.store.tx() as conn:
                    fresh = self.store.run_or_none(run_id)
                    if (
                        fresh is None
                        or fresh["cancel_requested"]
                        or fresh["phase"] != protocol.PHASE_EXECUTING
                        or (self.store.execution_manifest(run_id) or {}).get("supplements", []) != snapshot.get("supplements", [])
                    ):
                        return
                    self.store.publish_execution(conn, run_id, delivery)
                    self.store.emit(
                        conn,
                        run_id,
                        "branch_delivery",
                        data={
                            "status": status,
                            "scopes": {key: value["status"] for key, value in outcomes.items()},
                        },
                    )
                    if not active:
                        phase = protocol.PHASE_COMPLETED if artifacts else protocol.PHASE_FAILED
                        self.store.set_phase(conn, run_id, phase, reason=f"branch delivery {status}")
                    committed = True
                if committed:
                    stage_file.replace(root / "DELIVERY.json")
            finally:
                shutil.rmtree(stage_dir, ignore_errors=True)
            return
        if not active:
            with self.store.tx() as conn:
                fresh = self.store.run_or_none(run_id)
                if (
                    fresh is None
                    or fresh["cancel_requested"]
                    or fresh["phase"] != protocol.PHASE_EXECUTING
                    or (self.store.execution_manifest(run_id) or {}).get("supplements", []) != snapshot.get("supplements", [])
                ):
                    return
                phase = protocol.PHASE_COMPLETED if artifacts else protocol.PHASE_FAILED
                self.store.set_phase(conn, run_id, phase, reason=f"branch delivery {status}")
