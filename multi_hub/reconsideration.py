"""Freeze predecessor evidence and resolve dependencies for reconsidered delivery."""

from __future__ import annotations

import graphlib

from . import protocol


def baseline_inventory(tree, source_scope, scopes, target_path):
    locations = {
        target_path(path): {"sha256": digest, "scope": source_scope, "archive": f"artifacts/{path}"}
        for path, digest in tree["artifacts"].items()
    }
    for item in tree.get("shared_inputs", []):
        path = target_path(item["path"])
        owner = item.get("scope") or "common"
        archive = f"inputs/shared/{owner}/{path}"
        digest = tree.get("archived_inputs", {}).get(f"shared/{owner}/{path}")
        if digest != item["sha256"]:
            continue
        previous = locations.get(path)
        if previous and previous["sha256"] != digest:
            raise protocol.ProtocolError(f"一期组装含有冲突的同名工件：{path}")
        locations.setdefault(path, {"sha256": digest, "scope": owner, "archive": archive})
    for path, location in locations.items():
        scope = scopes.get(location["scope"]) or {}
        matches = [task for task in scope.get("tasks", [])
                   if path.casefold() in {target_path(p).casefold() for p in task["target_files"]}]
        location["known_owner"] = len(matches) == 1
        if not matches:
            location.update(depends_on=[], contracts=[])
            continue
        task = matches[0]
        location.update(
            depends_on=sorted({target_path(p) for p in [
                *task.get("depends_on", []), *task.get("requires_common", []), *task.get("project_inputs", {}),
                *(item["path"] for item in task.get("requires_scope_files", []))]}),
            contracts=sorted(set(task.get("interfaces", [])) | set(scope.get("public_contracts", []))),
        )
    return locations


def affected_artifacts(inventory, changed_paths, changed_contracts):
    impact = {
        path.casefold(): set()
        for path in inventory
    }
    for path, record in inventory.items():
        key = path.casefold()
        if key in changed_paths:
            impact[key].add(f"工件改动 {path}")
        if not record.get("known_owner"):
            impact[key].add("一期缺少可证明的工件归属")
        for dep in record.get("depends_on", []):
            if dep.casefold() in changed_paths:
                impact[key].add(f"依赖改动 {dep}")
        for contract in set(record.get("contracts", [])) & changed_contracts:
            impact[key].add(f"接口契约改动 {contract}")
    pending = {key for key, reasons in impact.items() if reasons}
    while pending:
        next_pending = set()
        for path, record in inventory.items():
            key = path.casefold()
            for dep in record.get("depends_on", []):
                if dep.casefold() in pending:
                    reason = f"上游待核验 {dep}"
                    if not impact[key]:
                        next_pending.add(key)
                    impact[key].add(reason)
        pending = next_pending
    return {key: sorted(reasons) for key, reasons in impact.items() if reasons}


def decision_key(run_id, proposal):
    return (proposal.get("decision_key") or (proposal.get("original") or {}).get("decision_key")
            or "decision-" + protocol.canonical_sha256([run_id, proposal["proposal_id"]])[:20])


def previous_ballots(run_id, docket, rows):
    if not docket:
        return {}
    proposals = {(item["proposal_id"], item["version"]): item for item in docket["proposals"]}
    ledger = {}
    for row in rows:
        if row["payload"]["docket_sha256"] != docket["sha256"]:
            continue
        seat = row["from_hub"]
        for vote in row["payload"]["votes"]:
            proposal = proposals.get((vote["proposal_id"], vote["version"]))
            if proposal:
                key = decision_key(run_id, proposal)
                seat_votes = ledger.setdefault(key, {})
                if seat in seat_votes:
                    raise protocol.ProtocolError(f"同一议题不能绑定多张一期票：{key}/{seat}")
                seat_votes[seat] = {
                    **vote, "run_id": run_id, "docket_sha256": docket["sha256"],
                    "decision_key": key, "message_id": row["message_id"],
                }
    return ledger


def bind_scopes(scopes, checkpoint, target_path):
    """Attach a signed verification scope to each file carried from Phase I."""
    inventory = checkpoint.get("inventory") or {}
    if not inventory:
        return None  # Earlier checkpoints retain their original signing contract.
    by_id = {scope["id"]: scope for scope in scopes}
    delivery_names = {item["name"] for item in checkpoint["delivery_verifiers"]}
    verifiers = {item["name"]: item for item in [
        *checkpoint.get("reuse_verifiers", []), *checkpoint["delivery_verifiers"],
    ]}

    def scope_dependencies(scope):
        return list(dict.fromkeys([
            *scope.get("requires_scopes", []),
            *(req["scope"] for task in scope["tasks"] for req in task.get("requires_scope_files", [])),
            *(["common"] if scope["id"] != "common" and "common" in by_id else []),
        ]))

    required = {dep for scope in scopes for dep in scope_dependencies(scope)}
    for scope in scopes:
        if scope["id"] in required:
            scope["reconsideration_intermediate"] = True

    carried = {}
    for scope in scopes:
        sid = scope["id"]
        if sid in required:
            continue
        lineage = [sid]
        for parent in lineage:
            for dep in scope_dependencies(by_id[parent]):
                if dep not in lineage:
                    lineage.append(dep)
        tasks = {parent: by_id[parent]["tasks"] for parent in lineage}
        outputs = {
            target_path(path).casefold(): (parent, task, target_path(path))
            for parent in reversed(lineage) for task in tasks[parent] for path in task["target_files"]
        }
        dispositions = {}
        for parent in reversed(lineage):
            for record in by_id[parent].get("artifact_dispositions", []):
                path = target_path(record["path"]).casefold()
                if path in dispositions and dispositions[path] != record:
                    raise protocol.ProtocolError(f"旧工件核验归属冲突：{path}")
                dispositions[path] = record
        known = {path.casefold() for path in inventory}
        if dispositions.keys() - known:
            raise protocol.ProtocolError("旧工件核验指向未归档的文件：" + ", ".join(sorted(dispositions.keys() - known)))
        changed = {target_path(path).casefold() for parent in lineage for path in by_id[parent].get("changed_artifacts", [])}
        changed |= {path for path in outputs if dispositions.get(path, {}).get("state") != "kept_valid"}
        changed |= {path for path, record in dispositions.items() if record["state"] == "superseded_revert"}
        baseline_inputs = {path.casefold(): sha for path, sha in checkpoint.get("baseline_inputs", {}).items()}
        for batch in tasks.values():
            for task in batch:
                changed.update(path.casefold() for path, sha in task.get("project_inputs", {}).items()
                               if path.casefold() in baseline_inputs and baseline_inputs[path.casefold()] != sha)
        changed_contracts = {contract for parent in lineage for contract in by_id[parent].get("changed_contracts", [])}
        impact = affected_artifacts(inventory, changed, changed_contracts)
        assembly = []
        retirement_verifiers = {}
        scope["artifact_impact"] = {}
        local_carry = {}
        carry_refs = {
            path.casefold(): {"scope": "carry-" + protocol.canonical_sha256([sid, path, old["sha256"]])[:16], "path": path}
            for path, old in inventory.items() if path.casefold() not in outputs
            and dispositions.get(path.casefold(), {}).get("state") not in {"needs_delta", "superseded_revert"}
        }
        for path, old in sorted(inventory.items()):
            key = path.casefold()
            record = dispositions.get(key) or {}
            state = record.get("state") or ("needs_delta" if key in outputs else "kept_valid")
            verifier = record.get("verifier")
            task_key = record.get("verification_task_key")
            if (verifier and verifier not in verifiers) or (task_key and not any(
                task.get("task_key") == task_key and task.get("checks") for batch in tasks.values() for task in batch
            )):
                raise protocol.ProtocolError(f"旧工件的核验归属不可执行：{path}")
            if state == "superseded_revert":
                if key in outputs or not (verifier or task_key):
                    raise protocol.ProtocolError(f"淘汰旧工件需明确核验归属，且该文件不能继续发布：{path}")
                if verifier and verifier not in delivery_names:
                    retirement_verifiers[verifier] = verifiers[verifier]
            elif key in outputs:
                owner, task, output_path = outputs[key]
                if state == "kept_valid" and (
                    not task_key or task.get("task_key") != task_key or not task.get("checks")
                ):
                    raise protocol.ProtocolError(f"保留旧工件须绑定其原字节和产物核验任务：{path}")
                if state == "kept_valid":
                    preserved = task.setdefault("preserve_outputs", {})
                    if preserved.setdefault(output_path, old["sha256"]) != old["sha256"]:
                        raise protocol.ProtocolError(f"旧工件版本不一致：{path}")
                if owner != sid:
                    assembly.append({"scope": owner, "path": output_path})
            else:
                if state == "needs_delta" or task_key or (key in impact and not verifier):
                    raise protocol.ProtocolError(f"{sid} 的旧工件缺少有效核验或替代任务：{path}")
                refs = [
                    ({"scope": outputs[dep.casefold()][0], "path": outputs[dep.casefold()][2]}
                     if dep.casefold() in outputs else carry_refs[dep.casefold()])
                    for dep in old["depends_on"] if dep.casefold() in outputs or dep.casefold() in carry_refs
                ]
                if key in impact:
                    unresolved = [dep for dep in old["depends_on"]
                                  if dep.casefold() in impact and dep.casefold() not in outputs
                                  and dep.casefold() not in carry_refs]
                    if unresolved:
                        raise protocol.ProtocolError(f"旧工件核验缺少更新后的上游：{path} ← {', '.join(unresolved)}")
                identity = {"path": path, "old": old, "verifier": verifiers.get(verifier), "refs": refs}
                carry_id = carry_refs[key]["scope"]
                if carry_id in by_id:
                    raise protocol.ProtocolError("旧工件核验范围与用户分支同名")
                carry_task = {
                    "task_key": "verify", "title": f"核验旧工件 {path}", "purpose": "绑定一期工件并核验复用",
                    "target_files": [path], "acceptance": ["一期工件摘要与签发核验结果相符"],
                    "checks": [], "stage": 0, "depends_on": [], "requires_common": [], "requires_scope_files": refs,
                }
                carried[carry_id] = {
                    "id": carry_id, "kind": "retained_artifact", "route": scope["route"],
                    "sha256": protocol.canonical_sha256(identity), "retained": identity,
                    "tasks": [carry_task], "reconsideration_intermediate": True,
                }
                local_carry[key] = {"scope": carry_id, "path": path}
                assembly.append(local_carry[key])
            scope["artifact_impact"][path] = {
                "state": state, "reasons": impact.get(key, []), "old_sha256": old["sha256"],
                "verifier": verifier, "verification_task_key": task_key,
                "verification_scope": (local_carry.get(key) or {}).get("scope"),
            }
        for parent in lineage:
            for task in tasks[parent]:
                for path in task.get("requires_retained", []):
                    key = target_path(path).casefold()
                    item = local_carry.get(key)
                    if item is None:
                        replacement = outputs.get(key)
                        if not replacement:
                            raise protocol.ProtocolError(f"任务引用待淘汰或未知的旧工件：{path}")
                        if replacement[0] == parent:
                            task["depends_on"] = list(dict.fromkeys([*task["depends_on"], replacement[2]]))
                            continue
                        item = {"scope": replacement[0], "path": replacement[2]}
                    refs = task.setdefault("requires_scope_files", [])
                    if any(other["path"].casefold() == item["path"].casefold() and other != item for other in refs):
                        raise protocol.ProtocolError(f"共用任务对旧工件 {path} 的核验版本不一致")
                    if item not in refs:
                        refs.append(item)
        scope["assembled_paths"] = assembly
        if retirement_verifiers:
            scope["retirement_verifiers"] = list(retirement_verifiers.values())
    all_scopes = {**carried, **by_id}
    try:
        order = graphlib.TopologicalSorter({
            sid: [*scope.get("requires_scopes", []),
                  *(item["scope"] for task in scope["tasks"] for item in task.get("requires_scope_files", [])),
                  *(item["scope"] for item in scope.get("assembled_paths", []))]
            for sid, scope in all_scopes.items()
        }).static_order()
        result = [all_scopes[sid] for sid in order]
    except graphlib.CycleError as exc:
        raise protocol.ProtocolError("旧工件核验和下游任务形成循环，需先把核验放进独立任务") from exc
    for scope in result:
        if scope["id"] in by_id:
            scope["sha256"] = protocol.canonical_sha256(scope["tasks"])
    return result
