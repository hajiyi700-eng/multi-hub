"""Independent review input for the checker role.

The old bridge hands the checker `job["task"]`, which for hub-requested work
contains the requesting seat's own argument. That makes the reviewer a
re-reader of the producer's case. This module builds a separate review input
from facts only:

* the original task and its hard constraints,
* acceptance items that could be *bound* to a constraint, a plan item or a
  registered verifier (unbound items are kept for humans but excluded),
* artifact paths with SHA-256 and sizes,
* deterministic check results.

The producer's narrative stays in the dispatch record for appeal, reachable by
id, and is deliberately absent from the prompt. Each review writes its exact
prompt to disk so the separation is checkable rather than asserted.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
from typing import Any, Sequence

VERDICTS = ("pass", "reject", "incomplete")

# "约束1：..." / "[约束2] ..." / "constraint 3: ..."
_REF_PREFIX = re.compile(r"^\s*[\[【]?\s*(?:约束|constraint)\s*([0-9]+)\s*[\]】]?\s*[:：]?", re.I)


def _normalise(text: Any) -> str:
    if not isinstance(text, str):
        return ""
    return re.sub(r"\s+", " ", text).strip()


def bind_acceptance_items(
    items: Sequence[str],
    *,
    constraints: Sequence[str],
    plan_items: Sequence[dict[str, Any]] = (),
    verifier_names: Sequence[str] = (),
    approved_plan_source: str | None = None,
) -> list[dict[str, Any]]:
    """Attach every acceptance item to a source, or record why it has none.

    Binding rules, in order:
      1. the item came from a plan the owner approved (`approved_plan_source`),
         so the owner already accepted it as the scoring sheet;
      2. explicit `约束N:` / `[约束 N]` prefix;
      3. the item quotes a hard constraint (its first 16 normalised chars);
      4. the item names a registered verifier;
      5. the item names an adopted plan item.
    Anything left is `unbound`: still shown to a human, never used to judge.
    """
    bound: list[dict[str, Any]] = []
    constraint_texts = [_normalise(item) for item in constraints]
    for raw in items:
        text = _normalise(raw)
        if not text:
            continue
        entry: dict[str, Any] = {"text": text, "adopted": False, "source": "unbound", "reason": ""}
        if approved_plan_source:
            entry.update(
                adopted=True,
                source=f"plan:{approved_plan_source}",
                reason="机主已批准的计划条目",
            )
            bound.append(entry)
            continue
        match = _REF_PREFIX.match(text)
        if match:
            index = int(match.group(1))
            if 1 <= index <= len(constraint_texts):
                entry.update(adopted=True, source=f"constraint:{index}", reason="显式引用")
                bound.append(entry)
                continue
            entry["reason"] = f"引用了不存在的约束编号 {index}"
            bound.append(entry)
            continue
        for index, constraint in enumerate(constraint_texts, start=1):
            if not constraint:
                continue
            probe = constraint[:16]
            if probe and probe in text:
                entry.update(adopted=True, source=f"constraint:{index}", reason="引用原文")
                break
        if entry["adopted"]:
            bound.append(entry)
            continue
        lowered = text.lower()
        for name in verifier_names:
            if name and name.lower() in lowered:
                entry.update(adopted=True, source=f"verifier:{name}", reason="点名验证器")
                break
        if entry["adopted"]:
            bound.append(entry)
            continue
        for item in plan_items:
            title = _normalise(item.get("title"))
            if title and title[:12] in text:
                entry.update(
                    adopted=True,
                    source=f"plan:{item.get('proposal_id')}@{item.get('version')}",
                    reason="引用计划条目",
                )
                break
        if not entry["adopted"]:
            entry["reason"] = "无法绑定到原题约束、已登记验证器或计划条目"
        bound.append(entry)
    return bound


def artifact_facts(paths: Sequence[str | dict[str, Any]], *, limit: int = 20) -> list[dict[str, Any]]:
    """Paths plus hashes, computed here rather than trusted from the producer."""
    facts: list[dict[str, Any]] = []
    for entry in list(paths)[:limit]:
        if isinstance(entry, dict):
            path = pathlib.Path(str(entry.get("path") or ""))
            declared = entry.get("sha256")
        else:
            path = pathlib.Path(str(entry))
            declared = None
        record: dict[str, Any] = {"path": str(path)}
        if path.is_file():
            data = path.read_bytes()
            record["sha256"] = hashlib.sha256(data).hexdigest()
            record["bytes"] = len(data)
            record["exists"] = True
            if declared and declared != record["sha256"]:
                record["declared_sha256"] = declared
                record["hash_matches"] = False
        else:
            record.update(exists=False, declared_sha256=declared)
        facts.append(record)
    return facts


def build_review_prompt(
    *,
    task_body: str,
    constraints: Sequence[str],
    acceptance: Sequence[dict[str, Any]],
    artifacts: Sequence[dict[str, Any]],
    checks: Sequence[dict[str, Any]],
    subject: dict[str, Any],
) -> str:
    """Prompt containing facts only — no producer narrative, no plan rhetoric."""
    lines = [
        "你是独立审查员。你不参与这场讨论，也不采信生产者自己的解释。",
        "只依据下面的事实判断被审查产物是否满足可核查的验收项。",
        "",
        "## 原题",
        task_body.strip(),
        "",
        "## 硬约束",
    ]
    if constraints:
        lines.extend(f"{index}. {item}" for index, item in enumerate(constraints, 1))
    else:
        lines.append("（本运行未登记硬约束）")
    lines += ["", "## 被审查对象", f"- 请求键：{subject.get('request_key')}",
              f"- 派发：{subject.get('dispatch_id')}",
              f"- 用途：{subject.get('purpose')}"]
    lines += ["", "## 产物（哈希由平台计算，不采信声明值）"]
    if artifacts:
        for item in artifacts:
            if item.get("exists"):
                lines.append(
                    f"- {item['path']} sha256={item.get('sha256')} bytes={item.get('bytes')}"
                )
                if item.get("hash_matches") is False:
                    lines.append(
                        f"  注意：生产者声明的哈希 {item.get('declared_sha256')} 与实际不符"
                    )
            else:
                lines.append(f"- {item['path']}（不存在）")
    else:
        lines.append("（未声明产物）")
    lines += ["", "## 确定性检查结果"]
    if checks:
        for index, check in enumerate(checks, 1):
            lines.append(
                f"{index}. exit={check.get('exit_code')} cwd={check.get('cwd')} "
                f"argv={' '.join(str(x) for x in (check.get('argv') or []))}"
            )
            tail = _normalise(check.get("stdout") or "")
            if tail:
                lines.append(f"   stdout: {tail[:400]}")
    else:
        lines.append("（没有可复用的确定性检查）")
    adopted = [item for item in acceptance if item.get("adopted")]
    unbound = [item for item in acceptance if not item.get("adopted")]
    lines += ["", "## 验收项（只采纳已绑定来源的项）"]
    if adopted:
        for index, item in enumerate(adopted, 1):
            lines.append(f"{index}. [{item['source']}] {item['text']}")
    else:
        lines.append("（没有可采纳的验收项）")
    if unbound:
        lines += ["", "## 未采用的验收项（不参与判定，仅供人核对）"]
        for item in unbound:
            lines.append(f"- {item['text']}　未采用原因：{item.get('reason') or '未绑定'}")
    lines += [
        "",
        "## 输出要求",
        "只输出一个 JSON 对象，前后不要有解释文字：",
        '{"verdict":"pass|reject|incomplete",'
        '"findings":[{"item":<验收项编号>,"problem":"...","evidence":"..."}],'
        '"verified_items":[{"item":<验收项编号>,"evidence":"工件或检查依据"}],"reason":"一句话结论"}',
        "判定口径：",
        "- pass：verified_items 逐条列齐已采纳的验收项和对应工件或检查依据；",
        "- reject：至少一条已采纳验收项被证据证伪；",
        "- incomplete：你无法在本次预算内完成核对（不要猜 pass）。",
    ]
    if subject and subject.get("challenge"):
        challenge = subject["challenge"]
        lines += [
            "",
            f"核对反例 {challenge['challenge_id']}：{challenge['claim']}",
            f"适用条件：{challenge['conditions']}",
            "另在同一个 JSON 对象写 challenge_outcome。用 refuted 表示产物反证了反例，"
            "confirmed 表示产物证实了反例，undetermined 表示证据不足。"
            "另写 challenge_evidence，引用实际工件或检查结果及其成立条件。",
        ]
    return "\n".join(lines)


def parse_review_output(text: str) -> dict[str, Any]:
    """Extract the reviewer's verdict from model output."""
    from .protocol import ProtocolError, extract_json_object

    payload = extract_json_object(text)
    verdict = str(payload.get("verdict") or "").strip().lower()
    if verdict not in VERDICTS:
        raise ProtocolError(
            f"review verdict {verdict!r} is not one of {', '.join(VERDICTS)}"
        )
    findings = payload.get("findings") or []
    if not isinstance(findings, list):
        raise ProtocolError("review findings must be a list")
    normalised: list[dict[str, Any]] = []
    for index, item in enumerate(findings):
        if not isinstance(item, dict):
            raise ProtocolError(f"findings[{index}] must be an object")
        normalised.append(
            {
                "item": item.get("item"),
                "problem": str(item.get("problem") or "")[:600],
                "evidence": str(item.get("evidence") or "")[:600],
            }
        )
    if verdict == "reject" and not normalised:
        # A rejection without any finding is not evidence; treat it as incomplete.
        return {
            "verdict": "incomplete",
            "findings": [],
            "reason": "审查员给出 reject 但没有列出任何依据",
        }
    outcome = payload.get("challenge_outcome")
    if outcome in ("refuted", "confirmed") and not str(payload.get("challenge_evidence") or "").strip():
        outcome = "undetermined"
    verified_items = payload.get("verified_items") or []
    if not isinstance(verified_items, list) or any(not isinstance(item, dict) for item in verified_items):
        raise ProtocolError("review verified_items must be a list of objects")
    return {
        "verdict": verdict,
        "findings": normalised,
        "reason": str(payload.get("reason") or "")[:800],
        "verified_items": [{"item": item.get("item"), "evidence": str(item.get("evidence") or "")[:600]}
                           for item in verified_items],
        **({"challenge_outcome": outcome} if outcome in ("refuted", "confirmed", "undetermined") else {}),
    }


class MockReviewer:
    """Deterministic reviewer for offline runs and tests.

    Rules mirror the prompt's contract so the offline path exercises the same
    three verdicts: missing artifact → reject, failing check → reject, an
    adopted item with no supporting artifact or check → incomplete, else pass.
    """

    def __init__(self, settings: dict[str, Any] | None = None):
        self.settings = settings or {}

    def review(
        self,
        *,
        prompt: str,
        task_body: str,
        constraints: Sequence[str],
        acceptance: Sequence[dict[str, Any]],
        artifacts: Sequence[dict[str, Any]],
        checks: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        forced = self.settings.get("verdict")
        if forced in VERDICTS:
            return {"verdict": forced, "findings": [], "reason": "mock: forced verdict"}
        adopted = [item for item in acceptance if item.get("adopted")]
        failing = [check for check in checks if int(check.get("exit_code") or 0) != 0]
        if not adopted:
            return {
                "verdict": "incomplete",
                "findings": [],
                "reason": "mock: 没有可采纳的验收项",
            }
        if failing:
            return {
                "verdict": "reject",
                "findings": [
                    {
                        "item": failing[0].get("index"),
                        "problem": "确定性检查未通过",
                        "evidence": f"exit={failing[0].get('exit_code')}",
                    }
                ],
                "reason": "mock: 检查失败",
            }
        if artifacts and any(not item.get("exists") for item in artifacts):
            return {
                "verdict": "reject",
                "findings": [{"item": 1, "problem": "声明产物不存在", "evidence": ""}],
                "reason": "mock: 产物缺失",
            }
        if not artifacts and not checks:
            return {
                "verdict": "incomplete",
                "findings": [],
                "reason": "mock: 既无产物也无检查证据",
            }
        return {"verdict": "pass", "findings": [], "reason": "mock: 证据齐备"}
