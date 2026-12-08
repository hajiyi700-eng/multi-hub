"""Read-only model review and escalated repair for a Hub-signed ADMS task."""

from __future__ import annotations

import json
import os
import pathlib
import re
import threading
import time
import uuid

from .adapters import AdapterError, TurnRequest, TurnResult, has_tool_activity
from .adapter_registry import build_registered_adapter
from .config import load_config
from .model_catalog import check_effective_model
from .protocol import ProtocolError, extract_json_object


_review_slot = threading.Lock()
_FAILURE_CLASSES = frozenset({"minor_fix", "capability_gap", "plan_defect"})


def _failed_local_checks_findings(evidence: dict) -> list[str]:
    if not isinstance(evidence, dict):
        return []
    checks = evidence.get("checks")
    artifacts = evidence.get("artifacts")
    findings: list[str] = []
    if isinstance(artifacts, list):
        for art in artifacts:
            if isinstance(art, dict) and art.get("exists") is False:
                findings.append(
                    f"声明产物缺失 · 依据 {art.get('path') or 'unknown'} 不存在 · 修改 在规定路径生成有效产物"
                )
    if isinstance(checks, dict) and checks.get("approved") is False:
        issues = "; ".join(str(i) for i in (checks.get("issues") or [])[:3] if i)
        reason = str(checks.get("reason") or checks.get("summary") or issues or "确定性检查未通过").strip()
        preview = str(checks.get("preview") or "")[:300].strip()
        ev_text = f"{reason} {preview}".strip()
        findings.append(
            f"确定性检查未通过 · 依据 {ev_text} · 修改 修复代码/产物直至全部确定性检查退出码为 0"
        )
    return findings


class TaskReview:
    def __init__(self, job: dict, root: pathlib.Path, progress):
        self.job = job
        self.root = root
        self.policy = dict(job["hub_review"])
        self.config = load_config(os.environ["MULTI_HUB_REVIEW_CONFIG"])
        self.run_dir = pathlib.Path(self.policy["run_dir"])
        self.progress = progress
        self._active_progress_cb = None

    def _lease_path(self, folder: pathlib.Path) -> pathlib.Path | None:
        checkpoint = self.job.get("_review_checkpoint")
        if not checkpoint:
            return None
        dispatch_dir = pathlib.Path(checkpoint).parent.parent
        if dispatch_dir.parent.name not in {"dispatches", "foreground-runs"}:
            return None
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{self.job['id']}-{folder.name}")
        return dispatch_dir / "workers" / f"hub-{safe}.json"

    def _make_progress_cb(
        self, workspace_name: str, phase: str, details: dict, *, lease_path: pathlib.Path | None = None
    ):
        state_box = {"last_emit": 0.0, "last_tool": None, "last_thinking": "", "pid": None}

        def _cb(state: dict) -> None:
            pid = state.get("pid")
            created_at = state.get("process_created_at")
            if lease_path is not None and isinstance(pid, int) and isinstance(created_at, (int, float)):
                if state_box["pid"] != pid:
                    try:
                        lease_path.parent.mkdir(parents=True, exist_ok=True)
                        lease_path.write_text(
                            json.dumps(
                                {
                                    "pid": pid,
                                    "created_time": float(created_at),
                                    "kind": phase,
                                    "task_id": self.job["id"],
                                    "workspace": workspace_name,
                                },
                                ensure_ascii=False,
                            ),
                            encoding="utf-8",
                        )
                        state_box["pid"] = pid
                    except OSError:
                        pass
            now_t = time.monotonic()
            tool = state.get("last_tool")
            thinking = str(state.get("thinking_excerpt") or "")
            changed = (tool and tool != state_box["last_tool"]) or (thinking and thinking != state_box["last_thinking"])
            if not changed and (now_t - state_box["last_emit"]) < 2.0:
                return
            state_box["last_emit"] = now_t
            state_box["last_tool"] = tool
            state_box["last_thinking"] = thinking
            steps = state.get("tool_steps") if isinstance(state.get("tool_steps"), list) else []
            self.progress(
                self.root,
                workspace_name,
                phase,
                **details,
                last_activity={
                    "tool": tool,
                    "phase": state.get("phase"),
                    "thinking_excerpt": thinking[:240],
                    "tool_steps": steps[-3:],
                },
            )

        return _cb

    def _turn(self, route: dict, purpose: str, prompt: str, workspace: pathlib.Path,
              permission: str, log: pathlib.Path, session_id: str | None = None) -> TurnResult:
        try:
            adapter = build_registered_adapter(route, self.config, self.run_dir, None,
                                               f"{purpose}:{self.job['id']}", permission_mode=permission)
            if hasattr(adapter, "permission_mode"):
                adapter.permission_mode = permission
            return adapter.run(
                TurnRequest(
                    run_id=self.run_dir.name, hub_id=f"{purpose}:{self.job['id']}", purpose=purpose,
                    prompt=prompt, session_id=session_id, workdir=str(workspace),
                    timeout_seconds=None, route=route, fallback_prompt=prompt, event_log=log,
                ),
                on_progress=self._active_progress_cb,
            )
        except (AdapterError, OSError) as exc:
            return TurnResult(ok=False, error=str(exc))

    def review(self, current: dict, evidence: dict, revision: int) -> dict:
        workspace = pathlib.Path(current["workspace"])
        folder = pathlib.Path(current["execution"]) / f"hub-review-{revision + 1}"
        folder.mkdir(parents=True, exist_ok=True)
        worker_report_raw = str(current.get("final") or "")[-6000:]
        if worker_report_raw:
            (folder / "worker_report.txt").write_text(worker_report_raw, encoding="utf-8")
        labels = {"方案缺陷": "defect", "改进建议": "improvement"}
        notes = [
            {"kind": labels[label], "text": detail.strip(), "source": "worker"}
            for label, detail in re.findall(
                r"(?m)^[ \t>*-]*【(方案缺陷|改进建议)】[：: \t]*([^\r\n]+)",
                worker_report_raw,
            )
            if detail.strip()
        ]
        route = self.policy["reviewer"]
        requested_route = {
            "route_name": route.get("route_name"),
            "adapter": route.get("adapter"),
            "provider": route.get("provider"),
            "model": route.get("model"),
            "reasoning": route.get("reasoning"),
        }
        details = {
            "role": "checker",
            "task_id": self.job["id"],
            "review_round": revision + 1,
            "model": route["model"],
        }
        short_findings = (
            _failed_local_checks_findings(evidence)
            if self.policy.get("short_circuit_failed_checks", True)
            else []
        )
        if short_findings:
            short_reason = "确定性检查或必需产物未通过，平台短路驳回（跳过大模型审校）"
            (folder / "short_circuit.json").write_text(
                json.dumps({"reason": short_reason, "findings": short_findings}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            result = {
                "status": "completed",
                "execution": str(folder),
                "valid": True,
                "short_circuited": True,
                "route": route,
                "requested_route": requested_route,
                "effective_model": None,
                "effective_effort": None,
                "model_mismatch": None,
                "usage": None,
                "plan_notes": notes,
                "verdict": {
                    "approved": False,
                    "reason": short_reason,
                    "guidance": short_reason + "：" + "；".join(short_findings),
                    "findings": short_findings,
                    "failure_class": "minor_fix",
                },
            }
            (folder / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
            self.progress(
                self.root,
                workspace.name,
                "hub_review_decided",
                **details,
                effective_model=None,
                effective_effort=None,
                model_mismatch=None,
                outcome="short_circuit_revise",
            )
            return result

        peers = []
        checkpoint = self.job.get("_review_checkpoint")
        if checkpoint:
            for file in sorted(pathlib.Path(checkpoint).parent.glob("[0-9]*.json")):
                if not file.stem.isdecimal():
                    continue
                try:
                    receipt = json.loads(file.read_text(encoding="utf-8-sig"))
                except (OSError, ValueError):
                    continue
                if receipt.get("task_id") != self.job["id"] and receipt.get("loop_status") == "approved":
                    peers.append({"task_id": receipt.get("task_id"), "artifacts": receipt.get("approved_artifacts")})
        facts = {
            "signed_plan": self.policy["plan"],
            "assignment": self.job["task"],
            "task_id": self.job["id"],
            "acceptance": self.job["acceptance"],
            "workspace": str(workspace),
            "dispatch_project": str(self.root),
            "local_checks_and_artifacts": evidence,
            "approved_peer_results": peers,
            "last_review": current.get("hub_prior_review"),
        }
        prompt = (
            "你负责本子任务的独立验证与验收。你看不到也不要采信生产者的自述报告，"
            "只依据原始签发方案、子任务范围、验收项、实际工作区文件与确定性检查结果，用只读工具独立核查。"
            "请勿编辑产物或代做子任务。不要把文件存在或关键词命中当作内容验收。其它任务仍在进行时，先审当前任务。"
            "只返回 JSON，字段 verdict 为 pass、revise 或 blocked；reason 说明依据。"
            "findings 数组中的每项给出 requirement、evidence 和具体 fix，revise 至少给出一项。"
            "当 verdict 为 revise 时，额外返回 failure_class，取值仅限："
            "minor_fix（局部格式、笔误、漏边角，原模型即可快速修复）、"
            "capability_gap（存在深层逻辑错误、架构/算法理解偏差或连续重复犯同类错误，建议直接升级强模型接力修复）、"
            "plan_defect（签发方案本身存在自相矛盾或不可实现缺陷；若无法合规交付则 verdict 应为 blocked）。"
            "pass 在 reason 中说明核查结果。确实没有合法可用的前置资料时用 blocked。"
            "在 plan_notes 中记录已证实的方案缺陷或潜在改进，格式 {kind: defect 或 improvement, text, evidence}。"
            "改进建议不构成对签发目标或验收条件的改写。\n" + json.dumps(facts, ensure_ascii=False)
        )
        (folder / "prompt.txt").write_text(prompt, encoding="utf-8")
        self.progress(self.root, workspace.name, "hub_review_queued", **details)
        with _review_slot:
            self.progress(self.root, workspace.name, "hub_task_review", **details)
            lease_path = self._lease_path(folder)
            self._active_progress_cb = self._make_progress_cb(
                workspace.name, "hub_task_review", details, lease_path=lease_path
            )
            try:
                turn = self._turn(route, "review", prompt, workspace, "read-only", folder / "events.jsonl")
            finally:
                self._active_progress_cb = None
                if lease_path is not None:
                    try:
                        lease_path.unlink(missing_ok=True)
                    except OSError:
                        pass
        parsed: dict = {}
        valid = False
        findings: list[str] = []
        reason = turn.error or "审核未返回可用意见"
        if turn.ok:
            try:
                parsed = extract_json_object(turn.final_text)
                reason = str(parsed.get("reason") or "").strip()
                findings = [f"{item['requirement']} · 依据 {item['evidence']} · 修改 {item['fix']}"
                            for item in (parsed.get("findings") or []) if isinstance(item, dict)
                            and all(str(item.get(k) or "").strip() for k in ("requirement", "evidence", "fix"))]
                notes.extend({"kind": item["kind"], "text": item["text"], "evidence": item.get("evidence"),
                              "source": "reviewer"} for item in (parsed.get("plan_notes") or [])
                             if isinstance(item, dict) and item.get("kind") in labels.values()
                             and isinstance(item.get("text"), str) and item["text"].strip())
                valid = bool(reason and (parsed.get("verdict") in ("pass", "blocked")
                                          or (parsed.get("verdict") == "revise" and findings)))
            except (ProtocolError, TypeError, ValueError) as exc:
                reason = str(exc)
        mismatch = check_effective_model(route, turn.effective_model, turn.effective_effort)
        reported_verdict = parsed.get("verdict") if valid else None
        if mismatch is not None:
            valid = False
            reason = f"审核模型/档位不匹配（{mismatch['reason']}），拒绝签发验收结论"
        failure_class: str | None = None
        escalated_early = False
        escalated_reason: str | None = None
        if valid and mismatch is None and parsed.get("verdict") == "revise":
            raw_fc = str(parsed.get("failure_class") or "minor_fix").strip().lower()
            failure_class = raw_fc if raw_fc in _FAILURE_CLASSES else "minor_fix"
            if self.policy.get("escalate_on_capability_gap", True) and failure_class == "capability_gap":
                prev_rounds = int(self.policy.get("primary_rounds") or 3)
                if revision + 1 < prev_rounds:
                    self.policy["primary_rounds"] = revision + 1
                    escalated_early = True
                    escalated_reason = "reviewer classified rejection as capability_gap"
        verdict_obj: dict = {
            "approved": valid and mismatch is None and parsed.get("verdict") == "pass",
            "reason": reason,
            "guidance": reason,
            "findings": findings,
        }
        if failure_class is not None:
            verdict_obj["failure_class"] = failure_class
        if mismatch is not None and reported_verdict:
            verdict_obj["reported_verdict"] = reported_verdict
        result = {
            "status": (
                "failed"
                if (mismatch is not None or not valid)
                else ("blocked" if parsed.get("verdict") == "blocked" else "completed")
            ),
            "execution": str(folder),
            "valid": valid,
            "route": route,
            "requested_route": requested_route,
            "effective_model": turn.effective_model,
            "effective_effort": turn.effective_effort,
            "model_mismatch": mismatch,
            "usage": turn.usage,
            "plan_notes": notes,
            "verdict": verdict_obj,
        }
        if escalated_early:
            result["escalated_early"] = True
            result["escalated_reason"] = escalated_reason
        (folder / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        self.progress(
            self.root,
            workspace.name,
            "hub_review_decided",
            **details,
            effective_model=turn.effective_model,
            effective_effort=turn.effective_effort,
            model_mismatch=mismatch,
            outcome="model_mismatch" if mismatch is not None else (parsed.get("verdict") if valid else "failed"),
        )
        return result

    def repair(self, current: dict, feedback: str, revision: int, workspace: pathlib.Path) -> dict:
        policy = self.policy
        limits = self.run_dir / "reviews" / "sol-rate-limits"
        use_carbon = (current.get("hub_repair_route") == policy["fallback"]["route_name"]
                      or len(list(limits.glob("*.json"))) >= 2)
        route = policy["fallback"] if use_carbon else policy["takeover"]
        routes = [route] if route == policy["fallback"] else [route, policy["fallback"]]
        work_permission = "danger-full-access" if self.job.get("permissions") == "full" else "workspace-write"
        prompt = (
            f"接续已签发的子任务 {self.job['id']}，同一工作区内已有上次产物。"
            "按审核意见修订并验证指定输出，保留签发边界。请标明方案缺陷或改进建议。\n"
            f"任务和历史审核意见\n{feedback}"
        )
        for route in routes:
            folder = workspace / "runs" / f"hub-repair-{uuid.uuid4().hex[:10]}"
            folder.mkdir(parents=True)
            name = route["route_name"]
            repair_details = {"role": "subagent", "task_id": self.job["id"], "review_round": revision, "model": route["model"]}
            self.progress(self.root, workspace.name, "hub_task_takeover", **repair_details)
            session = current.get("session_id") if current.get("hub_repair_route") == name else None
            lease_path = self._lease_path(folder)
            self._active_progress_cb = self._make_progress_cb(
                workspace.name, "hub_task_takeover", repair_details, lease_path=lease_path
            )
            try:
                turn = self._turn(route, "sub_execution", prompt, workspace, work_permission, folder / "events.jsonl", session)
            finally:
                self._active_progress_cb = None
                if lease_path is not None:
                    try:
                        lease_path.unlink(missing_ok=True)
                    except OSError:
                        pass
            repair_mismatch = check_effective_model(route, turn.effective_model, turn.effective_effort)
            result = {"status": "completed" if turn.ok else "failed", "workspace": str(workspace),
                      "task_id": self.job["id"], "execution": str(folder), "session_id": turn.session_id,
                      "final": turn.final_text, "usage": turn.usage, "error": turn.error,
                      "route": route,
                      "requested_route": {
                          "route_name": route.get("route_name"),
                          "adapter": route.get("adapter"),
                          "provider": route.get("provider"),
                          "model": route.get("model"),
                          "reasoning": route.get("reasoning"),
                      },
                      "effective_model": turn.effective_model,
                      "effective_effort": turn.effective_effort,
                      "model_mismatch": repair_mismatch,
                      "tool_started": has_tool_activity(turn),
                      "session_replaced": turn.session_replaced,
                      "hub_repair_route": name, "hub_plan_notes": current.get("hub_plan_notes", [])}
            is_rate_limit = bool(
                not turn.ok
                and route == policy["takeover"]
                and re.search(
                    r"\b429\b|rate.limit|too many requests|usage limit|限流",
                    f"{turn.failure_kind} {turn.error} {turn.stderr} {turn.final_text}",
                    re.I,
                )
            )
            if is_rate_limit and has_tool_activity(turn):
                result["rate_limited_after_tool_activity"] = True
                result["error"] = (
                    "Sol 接管修复已调用工具后遇到限流，为防止同目录重复改写未自动切 Carbon；"
                    f"请核查工作区产物后点击重试（原错：{turn.error or 'rate limit'}）"
                )
                (folder / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
                return result
            (folder / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
            if not is_rate_limit:
                return result
            limits.mkdir(parents=True, exist_ok=True)
            (limits / f"{self.job['id']}.json").write_text(json.dumps({"route": name, "error": turn.error}), encoding="utf-8")
        return result
