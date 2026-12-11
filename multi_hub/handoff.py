"""Canonical, versioned data delivered to a worker after owner approval."""

from __future__ import annotations

import json
import os
import pathlib
import re
import tempfile
from typing import Any

from . import protocol


SCHEMA_VERSION = 1


class InputUnavailable(protocol.ProtocolError):
    """An in-scope declared input needs to be provided before signing."""


def _normal_paths(values: list[str], target_path) -> list[str]:
    paths = {}
    for value in values:
        path = target_path(value)
        parts = path.split("/")
        if parts[0].casefold() in ("inputs", ".multi-hub-delivery.json"):
            raise protocol.ProtocolError(f"输入目录不能作为写入范围：{path}")
        if any(part.endswith((".", " ")) or re.fullmatch(
            r"(?i)(con|prn|aux|nul|com[1-9¹²³]|lpt[1-9¹²³])(?:\..*)?", part
        ) for part in parts):
            raise protocol.ProtocolError(f"写入路径含 Windows 保留名称或别名：{path}")
        previous = paths.setdefault(path.casefold(), path)
        if previous != path:
            raise protocol.ProtocolError(f"写入范围大小写冲突：{previous} / {path}")
    return sorted(paths.values(), key=str.casefold)


def task_paths(task: dict, target_path) -> list[str]:
    outputs = _normal_paths(task["target_files"], target_path)
    declared = _normal_paths(task.get("write_paths", outputs), target_path)
    if {path.casefold() for path in outputs} != {path.casefold() for path in declared}:
        raise protocol.ProtocolError("任务的 write_paths 必须对应其声明的可验收输出文件")
    return declared


def task_identity(scope: str, index: int, task: dict) -> str:
    if task.get("handoff_task_id"):
        return task["handoff_task_id"]
    key = task.get("task_key")
    return f"{scope}-task-{key if key else index}"


def _evidence_slice(task: dict, evidence: list[dict]) -> list[dict]:
    explicit = set(task.get("evidence_ids") or [])
    related = {path.casefold() for path in (
        list(task["target_files"]) + list(task.get("inputs") or [])
        + list(task.get("depends_on") or []) + list(task.get("requires_common") or [])
    )}
    result = []
    for item in evidence:
        if item["evidence_id"] in explicit or str(item.get("path") or "").casefold() in related:
            result.append({
                key: item.get(key)
                for key in ("evidence_id", "summary", "conditions", "sha256", "status", "source_kind",
                            "target_proposal_id", "target_version")
            })
    found = {item["evidence_id"] for item in result}
    if explicit - found:
        raise protocol.ProtocolError("交接证据不存在：" + ", ".join(sorted(explicit - found)))
    return sorted(result, key=lambda item: item["evidence_id"])


def task_issue(task: dict) -> str | None:
    placeholders = {"", "待定", "tbd", "todo", "完成", "正常", "通过"}
    if task.get("needs_detail"):
        return task["needs_detail"]
    if str(task.get("purpose") or "").strip().casefold() in placeholders:
        return "缺少具体交付目标"
    if not task.get("target_files"):
        return "缺少可验收输出路径"
    criteria = [str(item).strip() for item in task.get("acceptance") or []]
    if not any(item.casefold() not in placeholders for item in criteria):
        return "缺少可观察验收项"
    if "execution_anchor" in task and task["execution_anchor"].strip().casefold() in placeholders:
        return "缺少具体执行落点"
    return None


def ready_scopes(scopes: list[dict], target_path) -> tuple[list[dict], list[dict]]:
    """Keep stable IDs and defer only tasks with missing details or blocked inputs."""
    entries = []
    owners = {}
    reasons: dict[tuple[str, str], str] = {}
    keys = set()
    for scope in scopes:
        scope_id = scope["id"]
        for index, task in enumerate(scope["tasks"], 1):
            item = {**task, "task_key": task.get("task_key") or str(index)}
            key = (scope_id, item["task_key"])
            if key in keys:
                raise protocol.ProtocolError(f"同一签发范围不能重复使用任务标识：{scope_id}/{key[1]}")
            keys.add(key)
            entries.append((key, item))
            for path in item["target_files"]:
                owner_key = (scope_id, target_path(path).casefold())
                if owner_key in owners:
                    raise protocol.ProtocolError(f"同一签发范围的输出有多个所有者：{scope_id}/{path}")
                owners[owner_key] = key
            if issue := task_issue(item):
                reasons[key] = issue
    dependencies = {}
    for key, task in entries:
        scope_id, _ = key
        paths = [
            *((scope_id, path) for path in task["depends_on"]),
            *(("common", path) for path in task["requires_common"]),
            *((item["scope"], item["path"]) for item in task.get("requires_scope_files", [])),
        ]
        dependencies[key] = []
        for scope, path in paths:
            dependency = owners.get((scope, target_path(path).casefold()))
            if dependency is None:
                message = f"缺少已声明的上游输出 {scope}/{path}"
                reasons[key] = "；".join(filter(None, (reasons.get(key), message)))
            else:
                dependencies[key].append(dependency)
    while True:
        waiting = {
            key: "依赖任务待补细节：" + ", ".join(f"{scope}/{task}" for scope, task in blocked)
            for key, refs in dependencies.items() if key not in reasons
            if (blocked := [ref for ref in refs if ref in reasons])
        }
        if not waiting:
            break
        reasons.update(waiting)
    by_scope = {scope["id"]: scope for scope in scopes}
    deferred = [
        {"scope_id": key[0], "task_id": task_identity(key[0], 0, task),
         "title": task["title"], "reason": reasons[key], "task": task,
         "route_sha256": protocol.canonical_sha256(by_scope[key[0]]["route"])}
        for key, task in entries if key in reasons
    ]
    ready = []
    for scope in scopes:
        tasks = [task for key, task in entries if key[0] == scope["id"] and key not in reasons]
        if tasks:
            ready.append({**scope, "tasks": tasks, "sha256": protocol.canonical_sha256(tasks)})
    return ready, deferred


def compile_manifest(run: dict, plan: dict, snapshot: dict, target_path, *, permissions: str,
                     parent: dict | None = None) -> dict:
    docket = plan["body"]["docket"]
    global_layer = {
        "protocol_version": SCHEMA_VERSION,
        "task": run.get("task_body") or "",
        "goal": snapshot["goal"],
        "constraints": [
            {"id": index, "text": value}
            for index, value in enumerate(run.get("constraints") or [], 1)
        ],
        "constraint_version": protocol.canonical_sha256(run.get("constraints") or []),
        "public_contracts": sorted({contract for scope in snapshot["scopes"]
                                    for contract in scope.get("public_contracts", [])}),
        "global_exclusions": list(docket.get("global_exclusions") or []),
    }
    if parent:
        global_layer = parent["global"]
    global_sha = protocol.canonical_sha256(global_layer)
    scopes: dict[str, Any] = {}
    slices: dict[str, Any] = {}
    for scope in snapshot["scopes"]:
        scope_id = scope["id"]
        write_paths = list(scope.get("integration_write_paths") or [])
        task_ids = []
        for index, task in enumerate(scope["tasks"], 1):
            task_id = task_identity(scope_id, index, task)
            if task_id in slices:
                raise protocol.ProtocolError(f"重复任务 ID：{task_id}")
            local_paths = task_paths(task, target_path)
            write_paths.extend(local_paths)
            local = {
                "task_id": task_id,
                "scope_id": scope_id,
                "task_version": task.get("task_version", 1),
                "title": task["title"],
                "objective": task["purpose"],
                "execution_anchor": task.get("execution_anchor") or {
                    "outputs": local_paths,
                    "inputs": sorted(task.get("project_inputs", {})),
                    "interfaces": task.get("interfaces") or [],
                    "acceptance": task["acceptance"],
                },
                "write_paths": local_paths,
                "project_inputs": task.get("project_inputs", {}),
                "depends_on": task.get("depends_on", []),
                "requires_common": task.get("requires_common", []),
                "requires_scope_files": task.get("requires_scope_files", []),
                "requires_retained": task.get("requires_retained", []),
                "interfaces": task.get("interfaces", []),
                "evidence": _evidence_slice(task, docket.get("evidence", [])),
                "acceptance": task["acceptance"],
                "checks": task["checks"],
                "stage": task["stage"],
                "permissions": permissions,
            }
            slices[task_id] = {
                "local": local,
                "task_slice_sha256": protocol.canonical_sha256({"global_sha256": global_sha, "local": local}),
            }
            task_ids.append(task_id)
        scopes[scope_id] = {
            "write_paths": _normal_paths(write_paths, target_path),
            "task_ids": task_ids,
            "execution_sha256": protocol.canonical_sha256(scope),
            **({"artifact_impact": scope["artifact_impact"]} if scope.get("artifact_impact") else {}),
        }
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "plan": {"run_id": run["run_id"], "plan_id": plan["plan_id"],
                 "version": plan["version"], "plan_sha256": plan["sha256"]},
        "global": global_layer,
        "global_sha256": global_sha,
        "scopes": scopes,
        "task_slices": slices,
        "delivery_verifiers": snapshot["joint_verifiers"],
        "diagnostic_probes": snapshot.get("diagnostic_probes", []),
        "needs_detail": snapshot.get("needs_detail", []),
    }
    if parent:
        manifest["parent_manifest_sha256"] = parent["manifest_sha256"]
    return seal(manifest)


def seal(manifest: dict, *, approval_id: str | None = None) -> dict:
    body = {key: value for key, value in manifest.items() if key != "manifest_sha256"}
    if approval_id is not None:
        body["approval_id"] = approval_id
    return {**body, "manifest_sha256": protocol.canonical_sha256(body)}


def validate_manifest(snapshot: dict, *, approval_id: str) -> None:
    manifest = snapshot.get("handoff_manifest")
    if manifest is None:  # Older approvals retain their original execution contract.
        return
    if manifest.get("approval_id") != approval_id or manifest != seal(manifest):
        raise protocol.ProtocolError("交接清单与签发记录不符")
    if manifest["global_sha256"] != protocol.canonical_sha256(manifest["global"]):
        raise protocol.ProtocolError("签发全局摘要不符")
    if manifest["delivery_verifiers"] != snapshot["joint_verifiers"]:
        raise protocol.ProtocolError("签发交付门禁已改变")
    if manifest.get("diagnostic_probes", []) != snapshot.get("diagnostic_probes", []):
        raise protocol.ProtocolError("签发诊断探针已改变")
    for scope in snapshot["scopes"]:
        scope_handoff(manifest, scope)
    if set(manifest["scopes"]) != {scope["id"] for scope in snapshot["scopes"]}:
        raise protocol.ProtocolError("执行范围与签发交接清单不符")


def scope_handoff(manifest: dict, scope: dict) -> list[dict]:
    frozen = manifest["scopes"].get(scope["id"])
    if frozen is None or frozen["execution_sha256"] != protocol.canonical_sha256(scope):
        raise protocol.ProtocolError("执行范围或任务内容已偏离签发交接")
    result = []
    ids = [task_identity(scope["id"], index, task) for index, task in enumerate(scope["tasks"], 1)]
    if frozen["task_ids"] != ids:
        raise protocol.ProtocolError("执行任务 ID 已偏离签发交接")
    for task_id in ids:
        entry = manifest["task_slices"][task_id]
        local = entry["local"]
        if local["task_id"] != task_id or entry["task_slice_sha256"] != protocol.canonical_sha256(
            {"global_sha256": manifest["global_sha256"], "local": local}
        ):
            raise protocol.ProtocolError(f"任务切片摘要不符：{task_id}")
        result.append(entry)
    return result


def worker_text(manifest: dict, task_slice: dict, *, input_dir: str = "inputs") -> str:
    return "\n".join((
        "## 已签发交接",
        f"全局摘要 {manifest['global_sha256']}",
        f"任务切片摘要 {task_slice['task_slice_sha256']}",
        f"只按冻结的验收条件与写入范围执行。完整交接清单位于 {input_dir}/handoff_manifest.json。",
        protocol.canonical_json({"global": manifest["global"], "local": task_slice["local"]}),
    ))


def write_json(path: pathlib.Path, data: dict) -> None:
    """Replace complete UTF-8 JSON files without exposing half-written manifests."""
    body = json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    temp = pathlib.Path(temporary)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def execution_bindings(snapshot: dict):
    """Yield each runtime scope with the specific approval that froze it."""
    for binding in (snapshot, *snapshot.get("supplements", [])):
        for scope in (binding.get("signed") or {}).get("scopes", []):
            yield scope, binding


def binding_for_scope(snapshot: dict, scope_id: str) -> tuple[dict | None, dict]:
    return next(((scope, binding) for scope, binding in execution_bindings(snapshot)
                 if scope["id"] == scope_id), (None, snapshot))
