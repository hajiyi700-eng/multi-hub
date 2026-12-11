"""Replay an operator-configured hard-constraint check against a candidate snapshot."""

from __future__ import annotations

import os
import pathlib
import subprocess
import tempfile

from . import handoff, protocol
from .local_tools import reference_manifest, stage_reference_snapshot
from .proc import run_quiet
from .run_policy import adaptive
from .store import loads


def freeze_replay(config: dict, name: str, constraint_ids: list[int]) -> dict:
    matches = [item for item in config.get("verifiers", [])
               if item.get("stage") == "recheck" and item.get("name") == name]
    if len(matches) != 1:
        raise protocol.ProtocolError("自动重放必须引用唯一的机主配置复核命令")
    check = matches[0]
    argv = check.get("argv")
    timeout = check.get("timeout_seconds", 120)
    if (not isinstance(argv, list) or not argv or not all(isinstance(arg, str) and arg for arg in argv)
            or type(timeout) not in (int, float) or not 0 < timeout <= 3600
            or not constraint_ids or not set(constraint_ids) <= set(check.get("satisfies_constraints") or [])):
        raise protocol.ProtocolError("复核命令必须指明成功时已满足的硬约束与有效时限")
    return {"name": name, "argv": list(argv), "timeout_seconds": timeout,
            "satisfies_constraints": sorted(set(constraint_ids))}


def replay_candidate(run: dict, proposal: dict, evidence: dict) -> dict | None:
    detail = evidence["detail"]
    replay = (detail.get("repro_receipt") or {}).get("replay")
    anchor = detail.get("anchor") or {}
    if not replay or not anchor.get("path") or not anchor.get("runtime_files") or not run.get("project_dir"):
        return None
    necessary = {anchor["path"], *anchor["runtime_files"]}
    declared = {
        str(path).replace("\\", "/").rstrip("/")
        for task in (proposal.get("original") or {}).get("execution_tasks", []) for path in task.get("inputs", [])
    }
    if not all(any(path == item or path.startswith(item + "/") for item in declared) for path in necessary):
        return None
    reference = dict(reference_manifest(run))
    if not necessary <= reference.keys():
        return None
    identity = {
        "run_id": run["run_id"], "proposal_id": proposal["proposal_id"], "version": proposal["version"],
        "proposal_sha256": protocol.canonical_sha256(proposal.get("original") or {}),
        "old_evidence_id": evidence["evidence_id"], "constraints": run["constraints"],
        "constraint_ids": detail["violated_constraint_ids"], "reference": reference, "replay": replay,
    }
    return {**identity, "replay_key": protocol.canonical_sha256(identity)}


def run_replay(run: dict, candidate: dict, receipts: pathlib.Path) -> dict:
    """Archive one check per candidate and input digest; the caller commits evidence separately."""
    path = receipts / f"{candidate['replay_key']}.json"
    if path.is_file():
        cached = loads(path.read_text(encoding="utf-8"), {})
        if cached.get("binding") == candidate:
            return cached
        raise protocol.ProtocolError("自动复核回执绑定不符")
    receipts.mkdir(parents=True, exist_ok=True)
    check = candidate["replay"]
    env = {key: value for key, value in os.environ.items()
           if key.upper() in {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT"}}
    status = "needs_review"
    result = {"exit_code": None, "stdout": "", "stderr": ""}
    with tempfile.TemporaryDirectory(prefix="hub-recheck-", ignore_cleanup_errors=True) as tmp:
        workspace = pathlib.Path(tmp)
        _, staged = stage_reference_snapshot(run, workspace)
        if dict(staged) != candidate["reference"]:
            result["stderr"] = "复核准备后参考输入发生变化"
        else:
            env.update(TEMP=tmp, TMP=tmp, PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1")
            try:
                proc = run_quiet(check["argv"], cwd=workspace, env=env, text=True, encoding="utf-8", errors="replace",
                                 capture_output=True, timeout=None if adaptive(run) else check["timeout_seconds"])
                result = {"exit_code": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr}
                if proc.returncode == 0 and dict(reference_manifest({"project_dir": tmp})) == candidate["reference"]:
                    status = "passed"
            except (OSError, subprocess.TimeoutExpired) as exc:
                result["stderr"] = str(exc)
    receipt = {"binding": candidate, "status": status, **result}
    handoff.write_json(path, receipt)
    return receipt


def current_proof(
    evidence: dict, run: dict, proposal: dict, reference: dict | None, receipts: pathlib.Path
) -> bool:
    if not evidence.get("path") or reference is None:
        return False
    path = pathlib.Path(evidence["path"]).resolve()
    if not path.is_relative_to(receipts.resolve()):
        return False
    try:
        if protocol.file_sha256(str(path)) != evidence["sha256"]:
            return False
        receipt = loads(path.read_text(encoding="utf-8"), {})
    except (OSError, UnicodeError):
        return False
    binding = receipt.get("binding") or {}
    return (
        receipt.get("status") == "passed" and binding.get("reference") == reference
        and binding.get("constraints") == run["constraints"]
        and binding.get("proposal_sha256") == protocol.canonical_sha256(proposal.get("original") or {})
    )
