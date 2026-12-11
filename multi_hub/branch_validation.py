"""Versioned receipts and repair boundaries for assembled branch validation."""

from __future__ import annotations

import pathlib
import shutil
from typing import Sequence

from . import handoff, protocol
from .adms_bridge import BridgeError


def model_family(route: dict) -> str:
    explicit = route.get("model_family")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip().casefold()
    model = str(route.get("model") or "").casefold().rsplit("/", 1)[-1]
    if model.startswith(("gpt-", "o3", "o4", "codex")):
        return "openai"
    if model.startswith(("deepseek", "deep-seek")):
        return "deepseek"
    if model.startswith("claude"):
        return "anthropic"
    if model.startswith(("gemini", "agy-neon", "agy-carbon")):
        return "google"
    if model.startswith("kimi"):
        return "moonshot"
    if model.startswith("qwen"):
        return "qwen"
    return "unknown"


def select_repair_reviewer(candidates: list[dict], participants: list[dict], *, strict: bool = False) -> tuple[dict, dict]:
    coverage = sorted({model_family(route) for route in participants})
    for candidate in candidates:
        family = model_family(candidate)
        if family != "unknown" and all(item != "unknown" and item != family for item in coverage):
            return candidate, {"reviewer_family": family, "worker_families": coverage, "heterogeneous": True}
    if strict or not candidates:
        raise protocol.ProtocolError("没有满足审核能力与异构要求的审核线路")
    preferred = candidates[0]
    return preferred, {"reviewer_family": model_family(preferred), "worker_families": coverage,
                       "heterogeneous": False}


class DeliveryVerificationFailed(BridgeError):
    def __init__(self, message: str, receipt: dict):
        super().__init__(message)
        self.receipt = receipt


def record_failed_delivery(
    root: pathlib.Path, *, scope: dict, snapshot: dict, artifacts: Sequence[tuple],
    shared_inputs: list[dict], results: list[dict], gate: str = "delivery",
    archived_inputs: list[tuple[str, pathlib.Path, str]] | None = None,
) -> dict:
    """Retain a failed assembled version for review without marking it deliverable."""
    files = {relative: digest for relative, _path, digest, _stamp in artifacts}
    shared = sorted(
        ({"scope": item.get("scope"), "path": item["path"], "sha256": item["sha256"]}
         for item in shared_inputs),
        key=lambda item: (str(item["scope"]), item["path"]),
    )
    target = {
        "type": "frozen_file_manifest",
        "artifacts": files,
        "shared_inputs": shared,
        "project_inputs": {
            input_path: sha for task in scope["tasks"]
            for input_path, sha in task.get("project_inputs", {}).items()
        },
        "archived_inputs": {relative: digest for relative, _path, digest in (archived_inputs or [])},
    }
    tree_sha = protocol.canonical_sha256(target)
    signed = snapshot["signed"]
    manifest = signed.get("handoff_manifest") or {}
    verifiers_sha = protocol.canonical_sha256(
        [*(signed.get("diagnostic_probes") or []), *scope.get("generated_probes", [])]
        if gate == "diagnostic"
        else [*(signed.get("joint_verifiers") or []), *scope.get("retirement_verifiers", [])]
    )
    fingerprint = protocol.canonical_sha256({
        "approval_id": snapshot["approval_id"], "scope_id": scope["id"], "tree_sha": tree_sha,
        "verifiers_sha256": verifiers_sha, "gate": gate,
        "failures": [
            {"name": entry["name"], "status": entry["status"], "exit_code": entry["exit_code"]}
            for entry in results if entry["status"] != "passed"
        ],
    })
    archive = root / scope["id"] / "validation" / fingerprint
    archive.mkdir(parents=True, exist_ok=True)
    files_to_keep = [
        *((f"artifacts/{relative}", source, sha) for relative, source, sha, _stamp in artifacts),
        *((f"inputs/{relative}", source, sha) for relative, source, sha in (archived_inputs or [])),
    ]
    for relative, source, sha in files_to_keep:
        path = archive / relative
        if not path.resolve().is_relative_to(archive.resolve()):
            raise BridgeError(f"诊断工件路径越界：{relative}")
        if protocol.file_sha256(str(source)) != sha:
            raise BridgeError(f"诊断归档前工件已改变：{relative}")
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, path)
        if not path.is_file() or protocol.file_sha256(str(path)) != sha:
            raise BridgeError(f"诊断文件校验失败：{relative}")
    receipt_path = archive / "receipt.json"
    failures = [entry for entry in results if entry["status"] != "passed"]
    infrastructure = any(entry["status"] != "contract_failed" for entry in failures)
    receipt = {
        "fingerprint": fingerprint,
        "target_plan_version": {"plan_id": signed["plan_id"], "version": signed["version"],
                                "sha256": signed["sha256"], "approval_id": snapshot["approval_id"]},
        "scope": scope["id"],
        "target_tree_sha": tree_sha,
        "target_tree": target,
        "verifiers_sha256": verifiers_sha,
        "handoff_sha256": manifest.get("manifest_sha256"),
        "classification": ("needs_probe_review" if gate == "diagnostic"
                           else "environment_blocked" if infrastructure else "needs_attribution"),
        "gate": gate,
        "verifiers": results,
    }
    if not receipt_path.exists():
        handoff.write_json(receipt_path, receipt)
    return {
        "fingerprint": fingerprint, "target_tree_sha": tree_sha, "receipt_path": str(receipt_path),
        "receipt_sha256": protocol.file_sha256(str(receipt_path)),
        "classification": receipt["classification"],
        "checks": [{key: item[key] for key in ("name", "status", "exit_code")} for item in results],
    }


def validated_repair_paths(
    scope: dict, manifest: dict, *, kind: str, paths: list[str], task_id: str | None, target_path
) -> tuple[list[str], dict | None]:
    if kind not in {"targeted_subtask_repair", "branch_integration_repair"}:
        raise protocol.ProtocolError("修复类型必须是单任务修复或分支集成修复")
    if not isinstance(paths, list) or not paths or any(not isinstance(p, str) or not p.strip() for p in paths):
        raise protocol.ProtocolError("修复必须声明具体写入文件")
    local = None
    if kind == "targeted_subtask_repair":
        entry = manifest["task_slices"].get(task_id) if isinstance(task_id, str) else None
        if not entry or entry["local"]["scope_id"] != scope["id"]:
            raise protocol.ProtocolError("单点修复必须对应当前范围内已签发的任务")
        local = entry["local"]
    allowed = {path.casefold(): path for path in (
        local["write_paths"] if local else manifest["scopes"][scope["id"]]["write_paths"]
    )}
    selected = set()
    for raw in paths:
        path = target_path(raw).casefold()
        if path not in allowed:
            raise protocol.ProtocolError(f"需超范围干预：{raw} 未列入本次签发的修复范围")
        selected.add(path)
    return [allowed[path] for path in sorted(selected)], local
