"""Readable copy of the Hub's platform-visible discussion, stored with the task."""

from __future__ import annotations

import json
import pathlib
import tempfile
from urllib.parse import quote


def resolve_project_dir(value: str) -> pathlib.Path:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("请提供任务工作目录")
    path = pathlib.Path(value.strip())
    if not path.is_absolute() or not path.is_dir():
        raise ValueError(f"任务工作目录必须是服务端已有文件夹的绝对路径：{path}")
    return path.resolve()


def _replace_text(path: pathlib.Path, text: str) -> None:
    stream = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    temporary = pathlib.Path(stream.name)
    try:
        with stream:
            stream.write(text)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def write_discussion(store, run: dict, directory: pathlib.Path) -> pathlib.Path:
    run_id = run["run_id"]
    snapshot = store.execution_manifest(run_id)
    history = {
        "run_id": run_id,
        "title": run["task_title"],
        "task": run["task_body"],
        "goal": (run.get("limits") or {}).get("goal"),
        "project_dir": run["project_dir"],
        "phase": run["phase"],
        "paused": run["paused"],
        "updated_at": run["updated_at"],
        "error": run["error"],
        "hubs": store.hubs(run_id),
        "messages": store.messages(run_id, limit=-1),
        "proposals": store.proposals(run_id),
        "evidence": store.evidence_list(run_id, limit=-1),
        "challenges": store.challenges(run_id),
        "resolutions": store.resolutions(run_id),
        "plans": store.plans(run_id),
        "approvals": store.approvals(run_id),
        "execution": snapshot["signed"] if snapshot else None,
        "execution_supplements": snapshot.get("supplements", []) if snapshot else [],
        "reconsideration": (run.get("limits") or {}).get("reconsideration"),
        "delivery": snapshot["published"] if snapshot else None,
    }
    lines = [
        f"# 多中枢讨论 · {history['title']}", "",
        f"- 运行编号 `{run_id}`",
        f"- 阶段 `{history['phase']}`" + ("（已暂停）" if history["paused"] else ""),
        f"- 更新于 {history['updated_at']}",
        "- [结构化讨论记录](discussion.json)",
    ]
    if history["error"]:
        lines.append(f"- 执行错误：{history['error']}")
    for hub in history["hubs"]:
        route = hub["route"]
        lines.append(f"- 席位 {hub['hub_id']} · {route.get('adapter')}/{route.get('provider')}/{route.get('model')}")
    lines.extend(["", "## 任务", "", history["task"], "", "## 方案与签批", ""])
    if history["goal"]:
        goal = history["goal"]
        lines.extend([f"目标 v{goal['version']} · {goal['objective']}", ""])
        lines.extend(f"- {item}" for item in goal["acceptance"])
        lines.append("")
    for plan in history["plans"]:
        body = plan["body"]
        lines.extend([f"### {plan['plan_id']} v{plan['version']} · {plan['status']}", "",
                      body.get("title") or "", "", body.get("summary") or "", ""])
        lines.extend(f"- 待解决：{item}" for item in body.get("unresolved") or [])
        for key, title in (
            ("consensus", "共用任务"),
            ("alternatives", "全票备选（独立交付）"),
            ("attached_consensus", "随备选挂载的共用任务"),
            ("cross_group_consensus", "跨分歧组联合验证（按所选组合自动触发）"),
            ("branches", "分歧"),
            ("pending", "待确认"),
            ("excluded", "已证实排除"),
        ):
            for item in body.get(key) or []:
                lines.extend([f"- {title} · `{item['id']}` · {item['title']}", ""])
                lines.extend(f"  - {seat} · {vote['verdict']} · {vote['reason']}" if vote
                             else f"  - {seat} · 缺票" for seat, vote in item["votes"].items())
        lines.append("")
    for approval in history["approvals"]:
        lines.append(f"- `{approval['approval_id']}` · {approval['status']} · `{approval['plan_id']}` v{approval['version']}")
    lines.extend(["", "## 正式交付", ""])
    delivery = history["delivery"] or {}
    if delivery.get("workflow") == "branched":
        lines.append(f"- 总体状态 `{delivery['status']}`")
        for scope, result in delivery["scopes"].items():
            lines.append(f"- `{scope}` · {result['status']} {result.get('error') or ''}")
        selections = [row["payload"] for row in history["messages"] if row["kind"] == "owner_selection"]
        if selections:
            choice = selections[-1]
            lines.append(f"- 机主选型 `{choice['scope']}` · SHA-256 `{choice['result_sha256']}`")
    artifacts = (history["delivery"] or {}).get("artifacts", [])
    for artifact in artifacts:
        source = pathlib.Path(artifact.get("absolute_path") or artifact["path"])
        path = (quote(source.relative_to(directory).as_posix()) if source.is_relative_to(directory)
                else source.as_uri())
        target = artifact.get("target") or f"{artifact.get('scope', '')}/{artifact['path']}"
        lines.append(f"- [{target}]({path}) · SHA-256 `{artifact['sha256']}`")
    if not artifacts:
        lines.append("暂无正式交付文件。")
    lines.extend(["", "## 提案版本", ""])
    for proposal in history["proposals"]:
        lines.extend([f"### {proposal['proposal_id']} v{proposal['version']} · {proposal['hub_id']}", "",
                      proposal["title"], "", proposal["approach"], ""])
    lines.extend(["## 验证证据", ""])
    for evidence in history["evidence"]:
        lines.append(f"- `{evidence['evidence_id']}` · {evidence['status']} · {evidence['summary']}")
    lines.extend(["", "## 交锋消息", ""])
    for message in history["messages"]:
        sender = message["from_hub"] or "平台/机主"
        recipients = "、".join(message["to"]) or "全体"
        lines.extend([f"### {message['message_id']} · {sender} → {recipients} · {message['kind']}",
                      "", message["created_at"], ""])
        if message["kind"] == "ballot_open":
            lines.extend([f"原文卷宗 SHA-256 `{message['payload']['sha256']}`，详见结构化讨论记录。", ""])
            continue
        for key, value in message["payload"].items():
            if value is not None and value != "":
                body = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
                lines.extend([f"**{key}**", "", body, ""])

    directory.mkdir(parents=True, exist_ok=True)
    _replace_text(directory / "discussion.json", json.dumps(history, ensure_ascii=False, indent=2) + "\n")
    report = directory / "discussion.md"
    _replace_text(report, "\n".join(lines) + "\n")
    return report
