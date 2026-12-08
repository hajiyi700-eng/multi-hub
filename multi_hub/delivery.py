"""Stage the bytes the independent checker actually reviewed."""

from __future__ import annotations

import os
import pathlib
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass

from . import protocol
from .proc import run_quiet
from .store import dumps


@dataclass
class Bundle:
    stage: pathlib.Path
    destination: pathlib.Path
    run_dir: pathlib.Path
    manifest: dict

    def publish(self) -> dict:
        if not self.destination.exists():
            self.stage.replace(self.destination)
        for item in self.manifest["artifacts"]:
            path = self.destination / item["target"]
            if not path.is_file() or protocol.file_sha256(str(path)) != item["sha256"]:
                raise protocol.ProtocolError(f"已暂存工件无法核对：{item['target']}")
        # The conventional single-file path remains a convenience mirror.
        # API readers use the publication record, and multi-file sets use one directory.
        if len(self.manifest["artifacts"]) == 1:
            item = self.manifest["artifacts"][0]
            parts = pathlib.PurePosixPath(item["target"]).parts
            if parts[0] == "integration" and len(parts) > 1 and parts[1] != "adms":
                mirror = self.run_dir / item["target"]
                mirror.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=mirror.parent, delete=False) as stream:
                    temp = pathlib.Path(stream.name)
                try:
                    shutil.copyfile(item["path"], temp)
                    temp.replace(mirror)
                finally:
                    temp.unlink(missing_ok=True)
        return self.manifest


def _targets(store, run_id: str, snapshot: dict, records: list[dict], project: pathlib.Path) -> list[dict]:
    signed = snapshot["signed"]
    resolved_project = project.resolve()
    approved = []
    for record in records:
        request = record["request"]
        expected_task = signed["tasks"][int(request["task_index"]) - 1]
        expected = {pathlib.PurePosixPath(path.replace("\\", "/")).as_posix() for path in expected_task["target_files"]}
        evidence = store.evidence(run_id, record["evidence_id"])
        review = (evidence or {}).get("detail", {}).get("platform_review", {})
        binding = review.get("binding") or {}
        if (review.get("verdict") != "pass" or binding.get("approval_id") != snapshot["approval_id"] or
                binding.get("plan_sha256") != signed["sha256"] or binding.get("dispatch_id") != record["dispatch_id"] or
                binding.get("request_key") != record["request_key"]):
            raise protocol.ProtocolError(f"派发 {record['request_key']} 缺少绑定到签批的独立复核")
        received = set()
        for task in record["result"].get("tasks") or []:
            for artifact in task.get("approved_artifacts") or []:
                path = pathlib.Path(artifact["path"]).resolve()
                relative = path.relative_to(resolved_project / request["workspace"]) if path.is_relative_to(
                    resolved_project / request["workspace"]) else None
                target = relative.as_posix() if relative else ""
                digest = artifact.get("sha256")
                if target not in expected or target in received or not digest or binding["artifacts"].get(str(path)) != digest:
                    raise protocol.ProtocolError(f"工件、签批范围或复核哈希不符：{path}")
                received.add(target)
                approved.append({"target": target, "source": path, "sha256": digest})
        if received != expected:
            raise protocol.ProtocolError(f"签批工件缺失：{', '.join(sorted(expected - received))}")
    return approved


@contextmanager
def stage_bundle(store, run: dict, snapshot: dict, records: list[dict], run_dir: pathlib.Path):
    signed = snapshot["signed"]
    root = run_dir / "published"
    root.mkdir(parents=True, exist_ok=True)
    destination = root / snapshot["approval_id"]
    targets = _targets(store, run["run_id"], snapshot, records, run_dir / "integration" / "adms")
    with tempfile.TemporaryDirectory(prefix=".stage-", dir=root) as temporary:
        stage = pathlib.Path(temporary)
        artifacts = []
        for item in targets:
            published_path = destination / item["target"]
            source = published_path if destination.exists() else item["source"]
            frozen = stage / item["target"]
            frozen.parent.mkdir(parents=True, exist_ok=True)
            if not source.is_file():
                raise protocol.ProtocolError(f"签批工件缺失：{item['target']}")
            shutil.copyfile(source, frozen)
            if protocol.file_sha256(str(frozen)) != item["sha256"]:
                raise protocol.ProtocolError(f"工件在独立复核后变更：{item['target']}")
            artifacts.append({"target": item["target"], "path": str(published_path), "sha256": item["sha256"],
                              "recorded_sha256": item["sha256"], "matches": True})
        manifest = {"plan_id": signed["plan_id"], "version": signed["version"], "plan_sha256": signed["sha256"],
                    "approval_id": snapshot["approval_id"], "artifacts": artifacts, "joint_verifiers": []}
        if signed["joint_verifiers"]:
            facts = stage / ".multi-hub-delivery.json"
            facts.write_text(dumps({**manifest, "artifacts": [{**item, "path": str(stage / item["target"])}
                                                              for item in artifacts]}), encoding="utf-8")
            env = {**os.environ, "MULTI_HUB_DELIVERY_MANIFEST": str(facts)}
            for check in signed["joint_verifiers"]:
                try:
                    result = run_quiet(check["argv"], cwd=stage, env=env, capture_output=True, text=True,
                                       encoding="utf-8", errors="replace", timeout=float(check.get("timeout_seconds") or 120))
                except subprocess.TimeoutExpired as exc:
                    raise protocol.ProtocolError(f"联合验收超时：{check['name']}") from exc
                if result.returncode:
                    raise protocol.ProtocolError(f"联合验收失败：{check['name']} ({result.returncode}) "
                                                 + (result.stderr or result.stdout or "")[-300:])
                manifest["joint_verifiers"].append({"name": check["name"], "exit_code": 0,
                                                    "stdout": (result.stdout or "")[-1000:]})
            facts.unlink(missing_ok=True)
            for item in artifacts:
                if protocol.file_sha256(str(stage / item["target"])) != item["sha256"]:
                    raise protocol.ProtocolError(f"联合验收期间工件变更：{item['target']}")
        yield Bundle(stage, destination, run_dir, manifest)
