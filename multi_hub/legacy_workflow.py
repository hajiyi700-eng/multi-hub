"""Frozen legacy (single-synthesis / integration) workflow compatibility layer.

All new development targets ``branch_workflow.py`` (``workflow="branched"``).
This mixin keeps existing SQLite history, read/export paths and legacy
acceptance tests working while isolating legacy execution out of ``scheduler.py``.
"""

from __future__ import annotations

import pathlib
from typing import Any, Sequence

from . import prompts, protocol
from .adms_bridge import BridgeError
from .config import route_is_mock


class LegacyWorkflowMixin:
    def _stale_versions(self, run_id: str, plan: dict[str, Any]) -> list[dict[str, Any]]:
        """Candidates the plan cites that a later revision has replaced."""
        latest = self.store.latest_proposal_versions(run_id)
        stale: list[dict[str, Any]] = []
        for item in plan["body"].get("items") or []:
            current = latest.get(item["proposal_id"])
            if current is not None and int(current["version"]) > int(item["version"]):
                stale.append(
                    {
                        "proposal_id": item["proposal_id"],
                        "cited": item["version"],
                        "current": current["version"],
                    }
                )
        return stale

    def _tick_awaiting_approval(self, run: dict[str, Any]) -> None:
        """Retire invalid legacy candidates; reopen the exchange when none is left."""
        run_id = run["run_id"]
        if self._busy_count(run_id):
            return
        plans = [
            item
            for item in self.store.plans(run_id)
            if item["status"] == "candidate"
        ]
        if not plans:
            if self.store.granted_approval(run_id) is None:
                with self.store.tx() as conn:
                    self.store.set_phase(
                        conn,
                        run_id,
                        protocol.PHASE_EXCHANGING,
                        reason="no valid plan candidate remains",
                    )
            return
        if self.store.granted_approval(run_id) is not None:
            return
        if self._has_unread_verification(run):
            with self.store.tx() as conn:
                self.store.set_phase(
                    conn, run_id, protocol.PHASE_EXCHANGING, reason="new decision-relevant verification"
                )
            return
        valid = [item for item in plans if self._plan_validity(run_id, item)["valid"]]
        if valid:
            return
        stale_only = [item for item in plans if self._plan_validity(run_id, item)["stale_items"]]
        if len(stale_only) < len(plans):
            return
        max_plans = int(run["limits"].get("max_plan_versions") or 3)
        if len(self.store.plans(run_id)) >= max_plans:
            self.store.emit_now(
                run_id,
                "plan_stale_unresolved",
                data={
                    "plans": [
                        {
                            "plan_id": item["plan_id"],
                            "version": item["version"],
                            "reasons": self._plan_validity(run_id, item)["reasons"],
                        }
                        for item in plans
                    ],
                    "note": "reached max_plan_versions; the owner decides on these versions",
                },
            )
            return
        with self.store.tx() as conn:
            for item in plans:
                validity = self._plan_validity(run_id, item)
                self.store.set_plan_status(
                    conn, run_id, item["plan_id"], item["version"], "invalid"
                )
                self.store.emit(
                    conn,
                    run_id,
                    "plan_invalidated",
                    data={
                        "plan_id": item["plan_id"],
                        "version": item["version"],
                        "reasons": validity["reasons"],
                        "stale_items": validity["stale_items"],
                    },
                )
            self.store.set_phase(
                conn,
                run_id,
                protocol.PHASE_EXCHANGING,
                reason="every plan candidate cites a superseded version",
            )

    def _maybe_synthesize(self, run: dict[str, Any], *, refresh: bool = False) -> None:
        run_id = run["run_id"]
        if self.store.granted_approval(run_id) is not None:
            return
        if not refresh and self._candidate_plans(run_id):
            return
        max_plans = int(run["limits"].get("max_plan_versions") or 3)
        if len(self.store.plans(run_id)) >= max_plans:
            return
        with self._lock:
            if run_id in self._synth_inflight:
                return
        hubs = self.store.hubs(run_id)
        working = [
            hub
            for hub in hubs
            if hub["status"] not in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}
        ]
        if len(working) < 2:
            return
        if any(hub["rounds_completed"] < 1 for hub in hubs):
            if any(
                hub["rounds_completed"] < 1
                and hub["status"] not in {protocol.HUB_FAILED, protocol.HUB_TIMEOUT, protocol.HUB_UNAVAILABLE}
                for hub in hubs
            ):
                return
        candidates = self._candidate_cards(run)
        if not candidates:
            return
        if any(self._is_busy(run_id, hub["hub_id"]) for hub in working):
            return
        for hub in working:
            if self.store.queued_deliveries(run_id, hub["hub_id"]):
                return
        order = list(reversed(self._hub_ids(run)))
        rounds = {hub["hub_id"]: hub["rounds_completed"] for hub in working}
        lowest = min(rounds.values())
        host = next(
            hub
            for hub_id in order
            for hub in working
            if hub["hub_id"] == hub_id and hub["rounds_completed"] == lowest
        )
        with self._lock:
            self._synth_inflight.add(run_id)
        self._launch_synthesize(run, host, candidates)

    def _launch_synthesize(
        self, run: dict[str, Any], hub: dict[str, Any], candidates: list[dict[str, Any]]
    ) -> None:
        report, cards, _ = self._select_deliveries(run, hub)
        instruction = prompts.synthesize_instruction()
        joint = [
            item["name"]
            for item in self.config.get("verifiers") or []
            if item.get("stage") == "delivery" and item.get("name")
        ]
        if joint:
            instruction += " 可用于联合验收的验证器：" + "、".join(joint) + "。"
        last_reject = self._last_plan_rejection(run["run_id"])
        if last_reject:
            instruction += (
                "\n\n上一版综合方案被平台驳回，原因是：" + last_reject + "。"
                "请修正这一点再提交（例如让每个目标文件唯一，或只采用当前最新版本）。"
            )
        prompt = prompts.exchange_prompt(
            run,
            hub,
            run["limits"],
            cards=cards,
            phase=run["phase"],
            candidate_ids=[f"{item['proposal_id']} v{item['version']}" for item in candidates],
            unresolved=[],
            instruction=instruction,
            candidate_details=candidates,
            tooling=self._tooling(run),
        )
        started = self._launch_turn(
            run,
            hub,
            purpose="synthesize",
            prompt=prompt,
            cards=cards,
            round_index=hub["rounds_completed"],
            report=report,
        )
        if not started:
            with self._lock:
                self._synth_inflight.discard(run["run_id"])

    def _last_plan_rejection(self, run_id: str) -> str | None:
        rows = self.store.events(run_id, limit=2000, types=["plan_rejected"])
        if not rows:
            return None
        return str((rows[-1].get("data") or {}).get("error") or "")[:300] or None

    def _commit_plan(
        self, run: dict[str, Any], hub: dict[str, Any], action: dict[str, Any], turn_id: str
    ) -> None:
        run_id = run["run_id"]
        if run["phase"] not in {protocol.PHASE_EXCHANGING, protocol.PHASE_AWAITING_APPROVAL}:
            raise protocol.ProtocolError(
                f"cannot synthesize a plan while the run is {run['phase']}"
            )
        if self.store.granted_approval(run_id) is not None:
            raise protocol.ProtocolError("a plan has already been approved for this run")
        proposals = self.store.latest_proposal_versions(run_id)
        verifier_results = self._run_verifiers(run, action, proposals)
        challenges = [
            {
                "challenge_id": item["challenge_id"],
                "message_id": item["message_id"],
                "target": item["target_proposal_id"],
                "target_version": item["target_version"],
                "claim": item["claim"],
                "conditions": item["conditions"],
                "changes_judgement": item["changes_judgement"],
                "status": item["state"],
                "resolution_evidence": item["resolution_evidence"],
            }
            for item in self.store.challenges(run_id)
        ]
        resolutions = [
            {
                "about": item["about"],
                "about_kind": item["about_kind"],
                "status": item["status"],
                "reason": item["reason"],
                "hub_id": item["from_hub"],
                "evidence_ids": item["evidence_ids"],
            }
            for item in self.store.resolutions(run_id)
        ]
        body = protocol.build_plan_body(
            run_id=run_id,
            author_hub=hub["hub_id"],
            action=action,
            proposals=proposals,
            evidence=self.store.evidence_list(run_id),
            challenges=challenges,
            resolutions=resolutions,
            verifier_results=verifier_results,
        )
        body["unresolved_challenges"] = self._unresolved_challenges(run_id, body)
        violations = self._hard_constraint_violations(run_id, body)
        if violations:
            body["hard_constraint_violations"] = violations
            body["approval_ready"] = False
            body["blocking_failures"] = list(body.get("blocking_failures") or []) + [
                f"{item['evidence_id']} 证实违反硬约束 {item['constraints']}"
                f"（{item['target']} v{item['target_version']}）"
                for item in violations
            ]
        if body["unresolved_challenges"]:
            body["unresolved"] = list(body["unresolved"]) + [
                f"{item['challenge_id']} 仍未结案（{item['target']} v{item['target_version']}，"
                f"{item['state']}）：{item['claim'][:80]}"
                for item in body["unresolved_challenges"]
            ]
        self._validate_execution_tasks(body["execution_tasks"])
        self._joint_verifiers(body.get("joint_verifiers") or [])
        existing = self.store.plans(run_id)
        max_plans = int(run["limits"].get("max_plan_versions") or 3)
        if len(existing) >= max_plans:
            raise protocol.ProtocolError(
                f"already {len(existing)} plan versions (max_plan_versions={max_plans}); "
                "no further parallel plan is accepted"
            )
        with self.store.tx() as conn:
            seq = self.store.next_seq(conn, "plan")
            plan_id = f"plan_{seq:04d}"
            version = seq
            body["plan_id"] = plan_id
            body["version"] = version
            sha = protocol.plan_sha256(body)
            self.store.add_plan(
                conn,
                run_id=run_id,
                plan_id=plan_id,
                version=version,
                author_hub=hub["hub_id"],
                sha256=sha,
                body=body,
            )
            self.store.emit(
                conn,
                run_id,
                "plan_candidate",
                hub_id=hub["hub_id"],
                data={
                    "plan_id": plan_id,
                    "version": version,
                    "plan_sha256": sha,
                    "items": [
                        {"proposal_id": item["proposal_id"], "version": item["version"]}
                        for item in body["items"]
                    ],
                    "blocking_failures": body["blocking_failures"],
                    "unresolved": body["unresolved"],
                    "execution_tasks": len(body["execution_tasks"]),
                    "turn_id": turn_id,
                },
            )

    def _execution_snapshot(self, plan: dict) -> dict:
        tasks = plan["body"].get("execution_tasks") or []
        self._validate_execution_tasks(tasks)
        joint = self._joint_verifiers(plan["body"].get("joint_verifiers") or [])
        if joint and not tasks:
            raise protocol.ProtocolError("a delivery verifier requires at least one execution task")
        return {
            "plan_id": plan["plan_id"],
            "version": plan["version"],
            "sha256": plan["sha256"],
            "tasks": tasks,
            "joint_verifiers": joint,
        }

    def _prepare_legacy_execution(self, run: dict, plan: dict, approval: dict, snapshot: dict | None) -> None:
        from .scheduler import RunStateError

        run_id = run["run_id"]
        if self._hard_constraint_violations(run_id, plan["body"]):
            self._fail_execution(run_id, "收到适用于签批版本的硬约束反证")
            return
        if not snapshot:
            with self.store.tx() as conn:
                self.store.pin_execution(conn, run_id, approval["approval_id"], self._execution_snapshot(plan))
            snapshot = self.store.execution_manifest(run_id)
        tasks = snapshot["signed"]["tasks"]
        integration_dir = self.run_dir(run_id) / "integration"
        integration_dir.mkdir(parents=True, exist_ok=True)
        manifest = self._render_delivery_manifest(run, plan, approval)
        with self.store.tx() as conn:
            current = self.store.run(run_id)
            if current["phase"] in protocol.TERMINAL_PHASES:
                return
            if current["phase"] != protocol.PHASE_EXECUTING:
                (integration_dir / "APPROVAL.md").write_text(
                    self._render_approval_record(run, plan, approval), encoding="utf-8"
                )
                identity = {
                    "plan_id": plan["plan_id"],
                    "version": plan["version"],
                    "plan_sha256": plan["sha256"],
                    "approval_id": approval["approval_id"],
                }
                self.store.set_phase(
                    conn,
                    run_id,
                    protocol.PHASE_EXECUTING,
                    reason="owner approved the plan version",
                    extra={**identity, "execution_tasks": len(tasks)},
                )
                self.store.emit(
                    conn,
                    run_id,
                    "execution_started",
                    data={**identity, "tasks": [task["title"] for task in tasks]},
                )
        if not tasks:
            self._complete_without_tasks(run_id, plan)
            return
        project_dir = integration_dir / "adms"
        try:
            self.bridge.ensure_project(project_dir, owner="integration")
        except BridgeError as exc:
            self._fail_execution(run_id, f"integration init failed: {exc}")
            return
        seed = self._should_seed_artifacts(run)
        roles = run.get("roles") or {}
        sub_route = roles.get("sub") or roles.get("hub") or {}
        sub_adapter = sub_route.get("adapter") or "dsh"
        if sub_adapter == "mock":
            mock_route = (self.config.get("adms") or {}).get("mock_route") or {}
            sub_provider = mock_route.get("provider")
            sub_model = mock_route.get("model")
        else:
            sub_provider = sub_route.get("provider")
            sub_model = sub_route.get("model")
        for index, task in enumerate(tasks, start=1):
            request_key = f"exec-{index:02d}"
            existing = self.store.dispatch(f"{run_id}:{request_key}")
            if existing is not None:
                continue
            workspace = f"subagent-{index}"
            targets = [self._target_path(target) for target in task["target_files"]]
            outputs = [f"{workspace}/{target}" for target in targets]
            if seed:
                for output in outputs:
                    destination = project_dir / output
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        with destination.open("x", encoding="utf-8") as stream:
                            stream.write(manifest)
                    except FileExistsError:
                        pass
            job = {
                "id": request_key,
                "provider": sub_provider,
                "model": sub_model,
                "task": self._execution_task_text(run, plan, task, ", ".join(outputs)),
                "outputs": outputs,
                "acceptance": list(task["acceptance"]),
                "timeout_seconds": int(run["limits"].get("execution_wait_seconds") or 1800),
                "permissions": (
                    "full" if self._tooling(run, role="sub")["mode"] == "full" else "workspace"
                ),
                "risk": "low",
                "kind": "doc",
                "adapter": sub_adapter,
                "checks": self._execution_checks(task, outputs[0], plan, approval, seeded=seed)
                + [self._execution_checks({}, output, plan, approval, seeded=seed)[-1] for output in outputs[1:]],
            }
            if sub_route.get("reasoning"):
                job["reasoning_effort"] = sub_route["reasoning"]
            if not seed:
                job["max_tool_calls"] = int(
                    run["limits"].get("execution_max_tool_calls") or 40
                )
            if job["provider"] is None or job["model"] is None:
                raise RunStateError("execution route is missing provider/model")
            review_mode = self._execution_review_mode(seed)
            if review_mode:
                job["review_mode"] = review_mode
            try:
                self.bridge.submit(
                    run_id=run_id,
                    hub_id=task.get("owner_hub") or "integration",
                    project_dir=project_dir,
                    request_key=f"{run_id}:{request_key}",
                    purpose="execution",
                    job=job,
                    request={
                        "plan_id": plan["plan_id"],
                        "version": plan["version"],
                        "plan_sha256": plan["sha256"],
                        "approval_id": approval["approval_id"],
                        "task_index": index,
                        "workspace": workspace,
                        "manifest_seeded": seed,
                        "action": {
                            "question": task["title"],
                            "purpose": task.get("purpose"),
                            "acceptance": list(task["acceptance"]),
                            "expected_outputs": targets,
                            "risk": "low",
                        },
                    },
                )
            except (BridgeError, OSError) as exc:
                self._fail_execution(run_id, f"execution dispatch {request_key} failed: {exc}")
                return

    def _execution_review_mode(self, seed: bool) -> str | None:
        return "checks_only" if seed or (self.config.get("review") or {}).get("enabled", True) else None

    def _should_seed_artifacts(self, run: dict[str, Any]) -> bool:
        configured = (self.config.get("defaults") or {}).get("seed_execution_artifacts")
        if configured is not None:
            return bool(configured)
        roles = run.get("roles") or {}
        return all(route_is_mock(roles.get(role) or {}) for role in ("hub", "sub", "checker"))

    def _render_delivery_manifest(
        self, run: dict[str, Any], plan: dict[str, Any], approval: dict[str, Any]
    ) -> str:
        body = plan["body"]
        lines = [
            f"# 交付清单 · {run['task_title']}",
            "",
            f"- run_id: {run['run_id']}",
            f"- plan_id: {plan['plan_id']}",
            f"- version: {plan['version']}",
            f"- plan_sha256: {plan['sha256']}",
            f"- approval_id: {approval['approval_id']}",
            f"- approver: {approval['approver']}",
            f"- 题面 SHA-256: {run['task_sha256']}",
            "",
            "## 采用的候选及版本",
        ]
        for item in body.get("items") or []:
            lines.append(
                f"- {item['proposal_id']} v{item['version']} — {item['title']}（席位 {item['hub_id']}）"
            )
        lines.append("")
        lines.append("## 关键差异")
        for entry in body.get("key_differences") or []:
            lines.append(f"- {entry}")
        lines.append("")
        lines.append("## 证据（保留原始数值、单位与成立条件）")
        for entry in body.get("evidence") or []:
            lines.append(
                f"- {entry['evidence_id']} [{entry['status']}] {entry['summary']} "
                f"（条件：{entry['conditions']}）"
            )
        lines.append("")
        lines.append("## 未决分歧")
        if body.get("unresolved"):
            for entry in body["unresolved"]:
                lines.append(f"- {entry}")
        else:
            lines.append("- （无）")
        lines.append("")
        lines.append("## 验证器")
        for entry in body.get("verifier_results") or []:
            lines.append(
                f"- {entry['name']}: {entry['status']}（exit={entry['exit_code']}，"
                f"{entry['evidence_id']}）"
            )
        lines.append("")
        lines.append("## 正式执行任务")
        for entry in body.get("execution_tasks") or []:
            lines.append(
                f"- [{entry['owner_hub']}] {entry['title']} → {', '.join(entry['target_files'])}"
            )
        lines.append("")
        return "\n".join(lines)

    @staticmethod
    def _execution_task_text(
        run: dict[str, Any],
        plan: dict[str, Any],
        task: dict[str, Any],
        workspace_rel: str,
    ) -> str:
        return (
            f"{task['title']}\n\n"
            f"这是机主已批准的 {plan['plan_id']} v{plan['version']} 的正式执行任务。\n"
            f"批准哈希：{plan['sha256']}\n"
            f"产物路径：{workspace_rel}\n"
            f"用途：{task.get('purpose') or '按批准范围产出交付物'}\n\n"
            f"产物第一行必须原样写明：plan {plan['plan_id']} v{plan['version']}\n"
            "按 acceptance 逐条报告结果，不要超出批准范围。"
        )

    def _execution_checks(
        self,
        task: dict[str, Any],
        target_rel: str,
        plan: dict[str, Any],
        approval: dict[str, Any],
        *,
        seeded: bool = False,
    ) -> list[dict[str, Any]]:
        workspace = target_rel.split("/")[0]
        inside = target_rel.split("/", 1)[1]
        checks: list[dict[str, Any]] = []
        for check in task.get("checks") or []:
            entry = dict(check)
            entry["cwd"] = workspace
            checks.append(entry)
        if seeded:
            need = [plan["plan_id"], str(plan["version"]), plan["sha256"]]
        else:
            need = [plan["plan_id"], f"v{plan['version']}"]
        guard = (
            "import pathlib,sys;"
            f"p=pathlib.Path({inside!r});"
            "t=p.read_text(encoding='utf-8',errors='replace') if p.is_file() else '';"
            f"need={need!r};"
            "missing=[n for n in need if n not in t];"
            "print('missing:',missing,'bytes:',len(t.encode('utf-8')));"
            "sys.exit(1 if missing or len(t.strip())<40 else 0)"
        )
        checks.append({"argv": ["python", "-c", guard], "cwd": workspace, "timeout_seconds": 60})
        return checks

    def _render_approval_record(
        self, run: dict[str, Any], plan: dict[str, Any], approval: dict[str, Any]
    ) -> str:
        return "\n".join(
            [
                f"# 批准记录 · {run['task_title']}",
                "",
                f"- run_id: {run['run_id']}",
                f"- plan_id: {plan['plan_id']}",
                f"- version: {plan['version']}",
                f"- plan_sha256: {plan['sha256']}",
                f"- approval_id: {approval['approval_id']}",
                f"- approver: {approval['approver']}",
                f"- approved_at: {approval['created_at']}",
                f"- task_sha256: {run['task_sha256']}",
                "",
                "这个文件由平台在批准后写入，是 `runs/<run_id>/` 下唯一由平台直接"
                "生成的整合记录；正式执行的产物另存于同目录的其他文件。",
                "",
            ]
        )

    def _tick_legacy_executing(self, run: dict[str, Any], snapshot: dict[str, Any] | None) -> None:
        run_id = run["run_id"]
        approval = self.store.granted_approval(run_id)
        if not approval:
            return
        plan = self.store.plan_version(run_id, approval["plan_id"], approval["version"])
        if not plan or plan["sha256"] != approval["plan_sha256"]:
            self._fail_execution(run_id, "签批版本或哈希无法核对")
            return
        violations = self._hard_constraint_violations(run_id, plan["body"])
        if violations:
            self._fail_execution(
                run_id,
                "签批方案违反硬约束：" + ", ".join(item["evidence_id"] for item in violations),
            )
            return
        records = [item for item in self.store.dispatches(run_id) if item["purpose"] == "execution"]
        if snapshot is None or len(records) < len(snapshot["signed"]["tasks"]):
            self._start_execution(run_id)
            return
        expected_keys = {f"{run_id}:exec-{index:02d}" for index in range(1, len(snapshot["signed"]["tasks"]) + 1)}
        if {item["request_key"] for item in records} != expected_keys:
            self._fail_execution(run_id, "派发清单与签批任务不一致")
            return
        for record in records:
            if record["state"] in {"failed", "confirmed_missing", "interrupted", "collected"}:
                continue
            try:
                self.bridge.poll(record["request_key"])
            except BridgeError:
                continue
        records = [item for item in self.store.dispatches(run_id) if item["purpose"] == "execution"]
        for record in records:
            if record["state"] == "collected" and not record.get("evidence_id"):
                self._schedule_review(run, record)
        records = [item for item in self.store.dispatches(run_id) if item["purpose"] == "execution"]
        if any(item["state"] == "interrupted" for item in records):
            if not run["paused"] and not run["pause_requested"]:
                self.pause(run_id, actor="scheduler")
            return
        active = [item for item in records if item["state"] not in {"collected", "failed", "confirmed_missing"}]
        if active:
            return
        if any(item["state"] == "collected" and not item.get("evidence_id") for item in records):
            return
        failed = [item for item in records if item["state"] != "collected"]
        if failed:
            reason = "; ".join(
                f"{item['request_key']}: {item['state']} ({item['error'] or 'no detail'})"[:300]
                for item in failed
            )
            self._fail_execution(run_id, reason)
            return
        unapproved: list[str] = []
        for item in records:
            result = item.get("result") or {}
            counts = result.get("counts") or {}
            total = sum(int(value) for value in counts.values()) if counts else 0
            approved = int(counts.get("approved") or 0)
            evidence = (
                self.store.evidence(run_id, item["evidence_id"])
                if item.get("evidence_id")
                else None
            )
            verdict = (
                (evidence.get("detail") or {}).get("platform_review", {}).get("verdict")
                if evidence
                else None
            )
            if total == 0 or approved != total:
                unapproved.append(f"{item['request_key']}: {counts}")
            elif evidence is None or evidence["status"] != "verified" or verdict != "pass":
                unapproved.append(
                    f"{item['request_key']}: 独立审查={verdict or 'missing'}（证据 "
                    f"{evidence['evidence_id'] if evidence else '-'} 状态 "
                    f"{evidence['status'] if evidence else '-'}）"
                )
        if unapproved:
            self._fail_execution(run_id, "execution tasks were not all approved: " + "; ".join(unapproved))
            return
        self._settle_delivery(run, plan, records)

    def _settle_delivery(
        self, run: dict[str, Any], plan: dict[str, Any] | None, records: Sequence[dict[str, Any]]
    ) -> None:
        from .delivery import stage_bundle

        run_id = run["run_id"]
        directory = self.run_dir(run_id)
        snapshot = self.store.execution_manifest(run_id)
        if not snapshot or not plan or snapshot["signed"]["sha256"] != plan["sha256"]:
            self._fail_execution(run_id, "结算无法核对签批清单")
            return
        try:
            with stage_bundle(self.store, run, snapshot, records, directory) as bundle:
                with self.store.tx() as conn:
                    current = self.store.run(run_id)
                    if (
                        current["phase"] != protocol.PHASE_EXECUTING
                        or current["paused"]
                        or current["pause_requested"]
                        or current["cancel_requested"]
                    ):
                        return
                    if self.store.execution_manifest(run_id)["published"]:
                        return
                    if self._hard_constraint_violations(run_id, plan["body"]):
                        raise protocol.ProtocolError("结算前收到适用于该签批版本的硬约束反证")
                    publication = bundle.publish()
                    self.store.publish_execution(conn, run_id, publication)
                    self.store.emit(conn, run_id, "delivery_settled", data=publication)
                    self.store.set_phase(
                        conn,
                        run_id,
                        protocol.PHASE_COMPLETED,
                        reason="approved delivery verified and published",
                    )
                    self.store.emit(conn, run_id, "completed", data=publication)
        except (OSError, protocol.ProtocolError) as exc:
            self._fail_execution(run_id, str(exc))

    def _complete_without_tasks(self, run_id: str, plan: dict[str, Any]) -> None:
        with self.store.tx() as conn:
            current = self.store.run(run_id)
            if current["phase"] != protocol.PHASE_EXECUTING or current["cancel_requested"]:
                return
            snapshot = self.store.execution_manifest(run_id)
            if snapshot:
                if snapshot["signed"]["joint_verifiers"]:
                    raise protocol.ProtocolError("a delivery verifier requires at least one execution task")
                self.store.publish_execution(
                    conn,
                    run_id,
                    {
                        "plan_id": plan["plan_id"],
                        "version": plan["version"],
                        "plan_sha256": plan["sha256"],
                        "approval_id": snapshot["approval_id"],
                        "artifacts": [],
                    },
                )
            self.store.set_phase(
                conn, run_id, protocol.PHASE_COMPLETED, reason="approved plan had no execution tasks"
            )
            self.store.emit(
                conn,
                run_id,
                "completed",
                data={"plan_id": plan["plan_id"], "version": plan["version"], "artifacts": []},
            )
