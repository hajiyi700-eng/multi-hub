"""Run state machine, hub action schema and canonical hashing.

Everything a hub says is untrusted model output. It is parsed here, validated
field by field, and only then turned into rows. A hub claiming "approved" or
"verified" in prose changes nothing: only a successful verifier run or an owner
approval can move those states.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Iterable, Sequence

# --------------------------------------------------------------------- states

PHASE_CREATED = "created"
PHASE_EXPLORING = "exploring"
PHASE_EXCHANGING = "exchanging"
PHASE_VOTING = "voting"
PHASE_AWAITING_APPROVAL = "awaiting_approval"
PHASE_EXECUTING = "executing"
PHASE_COMPLETED = "completed"
PHASE_FAILED = "failed"
PHASE_CANCELLED = "cancelled"

PHASES: tuple[str, ...] = (
    PHASE_CREATED,
    PHASE_EXPLORING,
    PHASE_EXCHANGING,
    PHASE_VOTING,
    PHASE_AWAITING_APPROVAL,
    PHASE_EXECUTING,
    PHASE_COMPLETED,
    PHASE_FAILED,
    PHASE_CANCELLED,
)

TERMINAL_PHASES = frozenset({PHASE_COMPLETED, PHASE_FAILED, PHASE_CANCELLED})
ACTIVE_PHASES = frozenset(
    {PHASE_CREATED, PHASE_EXPLORING, PHASE_EXCHANGING, PHASE_VOTING, PHASE_AWAITING_APPROVAL, PHASE_EXECUTING}
)

PHASE_ORDER: dict[str, int] = {
    PHASE_CREATED: 0,
    PHASE_EXPLORING: 1,
    PHASE_EXCHANGING: 2,
    PHASE_VOTING: 2,
    PHASE_AWAITING_APPROVAL: 3,
    PHASE_EXECUTING: 4,
    PHASE_COMPLETED: 5,
}

# Hub-level status. `no_draft` / `failed` / `timeout` are what the dashboard must
# distinguish; `unavailable` means the configured route could not be used yet.
HUB_PENDING = "pending"
HUB_RUNNING = "running"
HUB_IDLE = "idle"
HUB_FAILED = "failed"
HUB_TIMEOUT = "timeout"
HUB_UNAVAILABLE = "unavailable"
HUB_DONE = "done"
HUB_CANCELLED = "cancelled"

HUB_STATUSES: tuple[str, ...] = (
    HUB_PENDING,
    HUB_RUNNING,
    HUB_IDLE,
    HUB_FAILED,
    HUB_TIMEOUT,
    HUB_UNAVAILABLE,
    HUB_DONE,
    HUB_CANCELLED,
)

# Delivery states used by the dashboard (queued -> delivered -> processed).
DELIVERY_QUEUED = "queued"
DELIVERY_DELIVERED = "delivered"
DELIVERY_PROCESSED = "processed"
DELIVERY_SKIPPED = "skipped"

# ---------------------------------------------------------------- action kinds

KIND_PROPOSAL = "proposal"
KIND_CHALLENGE = "challenge"
KIND_EVIDENCE = "evidence"
KIND_REVISION = "revision"
KIND_TASK_REQUEST = "task_request"
KIND_RESOLUTION = "resolution"
KIND_SYNTHESIZE = "synthesize"
KIND_REQUEST_EVIDENCE = "request_evidence"
KIND_NO_FINDINGS = "no_new_findings"
KIND_BALLOT = "ballot"

ACTION_KINDS: tuple[str, ...] = (
    KIND_PROPOSAL,
    KIND_CHALLENGE,
    KIND_EVIDENCE,
    KIND_REVISION,
    KIND_TASK_REQUEST,
    KIND_RESOLUTION,
    KIND_SYNTHESIZE,
    KIND_REQUEST_EVIDENCE,
    KIND_NO_FINDINGS,
    KIND_BALLOT,
)

# Messages that can change whether a candidate survives. These keep their
# qualifiers, numbers, units and check status when delivered.
DECISION_CHANGING_KINDS = frozenset({KIND_CHALLENGE, KIND_REVISION, KIND_SYNTHESIZE})

RISK_LEVELS = ("low", "mid", "high")
PERMISSION_LEVELS = ("readonly", "workspace", "full")


class ProtocolError(ValueError):
    """Model output did not match the action contract."""


# --------------------------------------------------------------------- hashing


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def file_sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def plan_sha256(body: dict[str, Any]) -> str:
    return canonical_sha256(body)


# ----------------------------------------------------------- evidence identity

# A number with its unit, as it appears in prose: "3.2 MB", "8 KB", "4079 req/s",
# "P99 5 ms". The unit run is deliberately short so it never swallows the next
# sentence; case is folded because "KiB" and "kib" mean the same thing here.
_NUM_UNIT = re.compile(
    r"(?<![\w.])(\d+(?:\.\d+)?)\s*([A-Za-zµμ%][A-Za-z0-9µμ%/*^.\-]{0,9})?"
)


def extract_numbers(*texts: Any) -> list[str]:
    """Unit-bearing numeric tokens, normalised.

    Two evidences that read the same but measured different values (8 KiB vs
    12 KiB) must not be merged, so the numbers are part of the identity.
    """
    found: list[str] = []
    for text in texts:
        if isinstance(text, (list, tuple)):
            found.extend(extract_numbers(*text))
            continue
        if not isinstance(text, str):
            continue
        for match in _NUM_UNIT.finditer(text):
            unit = (match.group(2) or "").rstrip(".").strip().lower()
            found.append(f"{match.group(1).rstrip('.')}{unit}")
    # Stable order, deduplicated: extraction order is not part of the identity.
    return sorted(set(found))


def evidence_fingerprint(
    *,
    summary: str,
    conditions: str | None,
    source_kind: str,
    source_ref: str | None,
    target_proposal_id: str | None,
    target_version: int | None,
    numbers: Sequence[str],
    artifact_sha256: str | None = None,
) -> str:
    """Content-based identity for one evidence record.

    Includes the declared source, the target candidate version and the measured
    numbers so "same wording, different measurement" stays two evidences. It
    deliberately does *not* include the relaying seat: if B measures something
    and A re-reports the same measurement from the same source, that is one
    evidence, not two.
    """
    from .pruning import normalise

    return canonical_sha256(
        {
            "summary": normalise(summary),
            "conditions": normalise(conditions or ""),
            "source_kind": source_kind,
            "source_ref": source_ref or "",
            "target": target_proposal_id or "",
            "target_version": int(target_version) if target_version is not None else None,
            "numbers": list(numbers),
            "artifact_sha256": artifact_sha256 or "",
        }
    )


# -------------------------------------------------------------------- parsing

_FENCE = re.compile(r"```(?:json|JSON)?\s*(.*?)```", re.S)


def _balanced_objects(text: str) -> Iterable[str]:
    """Yield every top-level balanced ``{...}`` block, ignoring strings."""
    depth = 0
    start = -1
    in_string = False
    escaped = False
    for index, char in enumerate(text):
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            if depth == 0:
                start = index
            depth += 1
        elif char == "}":
            if depth:
                depth -= 1
                if depth == 0 and start >= 0:
                    yield text[start : index + 1]
                    start = -1


def extract_json_object(text: str) -> dict[str, Any]:
    """Find the first balanced JSON object in model output.

    Tolerates fenced blocks, leading prose and trailing commentary, which is
    what a chatty model actually returns.
    """
    if not isinstance(text, str):
        raise ProtocolError("model output is not text")
    stripped = text.strip()
    if not stripped:
        raise ProtocolError("model output is empty")
    for candidate in [stripped, *(m.group(1).strip() for m in _FENCE.finditer(stripped))]:
        if not candidate:
            continue
        try:
            parsed = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            return parsed
    for block in _balanced_objects(stripped):
        try:
            parsed = json.loads(block)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            return parsed
    raise ProtocolError("no parseable JSON object found in model output")


def _require_str(value: Any, field: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise ProtocolError(f"field {field!r} must be a string")
    text = value.strip()
    if not text and not allow_empty:
        raise ProtocolError(f"field {field!r} must not be empty")
    return text


def _optional_str(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ProtocolError(f"field {field!r} must be a string when present")
    text = value.strip()
    return text or None


def _str_list(value: Any, field: str, *, required: bool = False) -> list[str]:
    if value is None:
        if required:
            raise ProtocolError(f"field {field!r} is required")
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list):
        raise ProtocolError(f"field {field!r} must be a list of strings")
    out: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ProtocolError(f"field {field!r} must only contain strings")
        cleaned = item.strip()
        if cleaned:
            out.append(cleaned)
    if required and not out:
        raise ProtocolError(f"field {field!r} must contain at least one entry")
    return out


def _int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError(f"field {field!r} must be an integer")
    return value


def _bool(value: Any, field: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
        return value.strip().lower() == "true"
    raise ProtocolError(f"field {field!r} must be a boolean")


def _card(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ProtocolError("field 'card' must be an object")
    headline = _require_str(value.get("headline"), "card.headline")
    detail = _optional_str(value.get("detail"), "card.detail")
    card = {"headline": headline}
    if detail:
        card["detail"] = detail
    return card


BASIS_VALUES = ("verified_evidence", "inference", "tradeoff_preference")


def _optional_confidence(value: Any, field: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtocolError(f"{field} must be a number in 0..100")
    val = float(value)
    if 0.0 <= val <= 1.0 and isinstance(value, float):
        val = round(val * 100)
    ival = int(round(val))
    if not (0 <= ival <= 100):
        raise ProtocolError(f"{field} must be between 0 and 100")
    return ival


def _optional_basis(value: Any, field: str) -> str | None:
    if value is None:
        return None
    text = _require_str(value, field).lower()
    if text not in BASIS_VALUES:
        raise ProtocolError(f"{field} must be one of {', '.join(BASIS_VALUES)}")
    return text


def _apply_calibration(target: dict[str, Any], source: dict[str, Any], where: str) -> None:
    conf = _optional_confidence(source.get("confidence"), f"{where}.confidence")
    basis = _optional_basis(source.get("basis"), f"{where}.basis")
    if conf is not None:
        target["confidence"] = conf
    if basis is not None:
        has_ev = bool(target.get("evidence_ids")) or any(
            bool(c.get("evidence_ids")) for c in (target.get("claims") or []) if isinstance(c, dict)
        )
        if basis == "verified_evidence" and not has_ev:
            target["basis"] = "inference"
            target["basis_downgraded"] = True
        else:
            target["basis"] = basis


def _constraint_refs(value: Any, where: str) -> list[int]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ProtocolError(f"{where} must be a list of integers")
    refs = sorted({_int(item, where) for item in value})
    if refs and refs[0] < 1:
        raise ProtocolError(f"{where} entries must be >= 1")
    return refs


def _checks(value: Any) -> list[dict[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ProtocolError("field 'checks' must be a list")
    out: list[dict[str, Any]] = []
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            raise ProtocolError(f"checks[{index}] must be an object")
        argv = item.get("argv")
        if not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
            raise ProtocolError(f"checks[{index}].argv must be a non-empty array of strings")
        record: dict[str, Any] = {"argv": list(argv)}
        cwd = _optional_str(item.get("cwd"), f"checks[{index}].cwd")
        if cwd:
            record["cwd"] = cwd
        timeout = item.get("timeout_seconds")
        if timeout is not None:
            record["timeout_seconds"] = _int(timeout, f"checks[{index}].timeout_seconds")
        out.append(record)
    return out


def validate_action(action: Any, index: int) -> dict[str, Any]:
    """Validate and normalise one hub action."""
    where = f"actions[{index}]"
    if not isinstance(action, dict):
        raise ProtocolError(f"{where} must be an object")
    kind = _require_str(action.get("kind"), f"{where}.kind").lower()
    if kind not in ACTION_KINDS:
        raise ProtocolError(
            f"{where}.kind {kind!r} is not one of {', '.join(ACTION_KINDS)}"
        )
    record: dict[str, Any] = {"kind": kind, "card": _card(action.get("card"))}
    if kind in (KIND_PROPOSAL, KIND_REVISION) and "claims" in action:
        if not isinstance(action["claims"], list) or any(not isinstance(item, dict) for item in action["claims"]):
            raise ProtocolError(f"{where}.claims must be a list of objects")
        record["claims"] = [{
            "statement": _require_str(item.get("statement"), "statement"),
            "conditions": _require_str(item.get("conditions"), "conditions"),
            "falsifier": _require_str(item.get("falsifier"), "falsifier"),
            "evidence_ids": _str_list(item.get("evidence_ids"), "evidence_ids"),
        } for item in action["claims"]]
    if kind in (KIND_PROPOSAL, KIND_REVISION) and "execution_tasks" in action:
        tasks = action["execution_tasks"]
        if not isinstance(tasks, list):
            raise ProtocolError(f"{where}.execution_tasks must be a list")
        record["execution_tasks"] = []
        for task in tasks:
            if not isinstance(task, dict):
                raise ProtocolError(f"{where}.execution_tasks entries must be objects")
            stage = _int(task.get("stage", 0), "stage")
            if stage < 0:
                raise ProtocolError("stage must be nonnegative")
            entry = {
                "title": _require_str(task.get("title"), "title"),
                "purpose": _require_str(task.get("purpose"), "purpose"),
                "target_files": _str_list(task.get("target_files"), "target_files", required=True),
                "acceptance": _str_list(task.get("acceptance"), "acceptance"),
                "checks": _checks(task.get("checks")),
                "inputs": _str_list(task.get("inputs"), "inputs"),
                "depends_on": _str_list(task.get("depends_on"), "depends_on"),
                "requires_common": _str_list(task.get("requires_common"), "requires_common"),
                "stage": stage,
            }
            for field in ("write_paths", "interfaces", "evidence_ids", "requires_retained"):
                if field in task:
                    entry[field] = _str_list(task[field], field, required=field == "write_paths")
            for field in ("execution_anchor", "needs_detail"):
                if field in task:
                    entry[field] = _require_str(task[field], field)
            if "task_key" in task:
                key = _require_str(task["task_key"], "task_key")
                if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,63}", key):
                    raise ProtocolError("task_key must be a stable ASCII identifier")
                entry["task_key"] = key
            record["execution_tasks"].append(entry)
    if kind in (KIND_PROPOSAL, KIND_REVISION):
        for field in ("integration_write_paths", "public_contracts", "changed_artifacts", "changed_contracts"):
            if field in action:
                record[field] = _str_list(action[field], field)
        if "decision_key" in action:
            key = _require_str(action["decision_key"], "decision_key")
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", key):
                raise ProtocolError("decision_key must be a stable ASCII identifier")
            record["decision_key"] = key
        if "artifact_dispositions" in action:
            dispositions = action["artifact_dispositions"]
            if not isinstance(dispositions, list) or any(not isinstance(item, dict) for item in dispositions):
                raise ProtocolError("artifact_dispositions must be an array of objects")
            record["artifact_dispositions"] = []
            for item in dispositions:
                state = item.get("state")
                if state not in ("kept_valid", "needs_delta", "superseded_revert"):
                    raise ProtocolError("unknown old artifact disposition")
                record["artifact_dispositions"].append({
                    "path": _require_str(item.get("path"), "artifact_dispositions.path"),
                    "state": state,
                    "verification_task_key": _optional_str(item.get("verification_task_key"), "verification_task_key"),
                    "verifier": _optional_str(item.get("verifier"), "artifact_dispositions.verifier"),
                })

    if kind == KIND_PROPOSAL:
        record["title"] = _require_str(action.get("title"), f"{where}.title")
        record["approach"] = _require_str(action.get("approach"), f"{where}.approach")
        record["assumptions"] = _str_list(
            action.get("assumptions"), f"{where}.assumptions", required=True
        )
        record["verification"] = _require_str(
            action.get("verification"), f"{where}.verification"
        )
        record["evidence_ids"] = _str_list(action.get("evidence_ids"), f"{where}.evidence_ids")
        record["cites"] = _str_list(action.get("cites"), f"{where}.cites")
        record["analysis"] = _optional_str(action.get("analysis"), f"{where}.analysis")
        _apply_calibration(record, action, where)

    elif kind == KIND_REVISION:
        record["target"] = _require_str(action.get("target"), f"{where}.target")
        record["change_note"] = _require_str(
            action.get("change_note"), f"{where}.change_note"
        )
        record["approach"] = _require_str(action.get("approach"), f"{where}.approach")
        record["title"] = _optional_str(action.get("title"), f"{where}.title")
        record["assumptions"] = _str_list(action.get("assumptions"), f"{where}.assumptions")
        record["verification"] = _optional_str(
            action.get("verification"), f"{where}.verification"
        )
        record["evidence_ids"] = _str_list(action.get("evidence_ids"), f"{where}.evidence_ids")
        record["cites"] = _str_list(action.get("cites"), f"{where}.cites")
        # Challenges that still apply to the new version must be re-attached
        # explicitly; anything not carried stays pointed at the old version.
        record["carries_challenges"] = _str_list(
            action.get("carries_challenges"), f"{where}.carries_challenges"
        )
        if action.get("target_version") is not None:
            record["target_version"] = _int(action["target_version"], f"{where}.target_version")
        _apply_calibration(record, action, where)

    elif kind == KIND_CHALLENGE:
        record["target"] = _require_str(action.get("target"), f"{where}.target")
        record["target_version"] = _int(
            action.get("target_version"), f"{where}.target_version"
        )
        record["claim"] = _require_str(action.get("claim"), f"{where}.claim")
        record["conditions"] = _require_str(action.get("conditions"), f"{where}.conditions")
        record["changes_judgement"] = _bool(
            action.get("changes_judgement"), f"{where}.changes_judgement"
        )
        record["evidence_ids"] = _str_list(action.get("evidence_ids"), f"{where}.evidence_ids")
        record["requested_check"] = _optional_str(
            action.get("requested_check"), f"{where}.requested_check"
        )
        record["constraint_refs"] = _constraint_refs(action.get("constraint_refs"), f"{where}.constraint_refs")
        _apply_calibration(record, action, where)

    elif kind == KIND_EVIDENCE:
        record["summary"] = _require_str(action.get("summary"), f"{where}.summary")
        record["conditions"] = _require_str(action.get("conditions"), f"{where}.conditions")
        record["source"] = _optional_str(action.get("source"), f"{where}.source")
        record["target"] = _optional_str(action.get("target"), f"{where}.target")
        target_version = action.get("target_version")
        record["target_version"] = (
            _int(target_version, f"{where}.target_version") if target_version is not None else None
        )
        detail = action.get("detail")
        if detail is not None and not isinstance(detail, dict):
            raise ProtocolError(f"{where}.detail must be an object when present")
        record["detail"] = dict(detail or {})
        # Unit-bearing values may be declared explicitly; otherwise they are
        # extracted from the prose so two "same wording, different number"
        # measurements stay two evidences.
        declared = _str_list(action.get("numbers"), f"{where}.numbers")
        if declared:
            record["numbers"] = declared
        else:
            record["numbers"] = extract_numbers(
                record["summary"],
                record["conditions"],
                record["detail"].get("numbers"),
            )
        # 1-based indices into the run's hard-constraint list; a failed evidence
        # bound this way is a proven constraint violation, not just a hiccup.
        record["constraint_refs"] = _constraint_refs(action.get("constraint_refs"), f"{where}.constraint_refs")

    elif kind == KIND_TASK_REQUEST:
        record["question"] = _require_str(action.get("question"), f"{where}.question")
        record["purpose"] = _require_str(action.get("purpose"), f"{where}.purpose")
        record["challenge_id"] = _optional_str(action.get("challenge_id"), f"{where}.challenge_id")
        if "rechecks_evidence_id" in action:
            record["rechecks_evidence_id"] = _require_str(action["rechecks_evidence_id"], "rechecks_evidence_id")
        if "replay_verifier" in action:
            record["replay_verifier"] = _require_str(action["replay_verifier"], "replay_verifier")
        if "version_bound" in action:
            if not isinstance(action["version_bound"], bool):
                raise ProtocolError("version_bound must be a boolean")
            record["version_bound"] = action["version_bound"]
        if "recheck_anchor" in action:
            anchor = action["recheck_anchor"]
            if not isinstance(anchor, dict):
                raise ProtocolError("recheck_anchor must be an object")
            record["recheck_anchor"] = {
                "path": _require_str(anchor.get("path"), "recheck_anchor.path"),
                "runtime_files": _str_list(anchor.get("runtime_files"), "recheck_anchor.runtime_files", required=True),
            }
            record["version_bound"] = True
        if record.get("replay_verifier") and not record.get("recheck_anchor"):
            raise ProtocolError("自动重放必须绑定参考资料中的锚点和运行期依赖")
        record["constraint_refs"] = _constraint_refs(action.get("constraint_refs"), f"{where}.constraint_refs")
        record["input_evidence_ids"] = _str_list(
            action.get("input_evidence_ids"), f"{where}.input_evidence_ids"
        )
        record["expected_outputs"] = _str_list(
            action.get("expected_outputs"), f"{where}.expected_outputs", required=True
        )
        record["acceptance"] = _str_list(
            action.get("acceptance"), f"{where}.acceptance", required=True
        )
        record["checks"] = _checks(action.get("checks"))
        risk = (_optional_str(action.get("risk"), f"{where}.risk") or "low").lower()
        if risk not in RISK_LEVELS:
            raise ProtocolError(f"{where}.risk must be one of {', '.join(RISK_LEVELS)}")
        record["risk"] = risk
        permissions = _optional_str(action.get("permissions"), f"{where}.permissions")
        if permissions is not None and permissions.lower() not in PERMISSION_LEVELS:
            raise ProtocolError(
                f"{where}.permissions must be one of {', '.join(PERMISSION_LEVELS)}"
            )
        record["permissions"] = permissions.lower() if permissions else None
        timeout = action.get("timeout_seconds")
        record["timeout_seconds"] = _int(timeout, f"{where}.timeout_seconds") if timeout else 600
        review_mode = (_optional_str(action.get("review_mode"), f"{where}.review_mode") or "checker").lower()
        if review_mode not in {"checker", "checks_only"}:
            raise ProtocolError(
                f"{where}.review_mode must be 'checker' or 'checks_only'"
            )
        if review_mode == "checks_only" and record["risk"] != "low":
            raise ProtocolError(
                f"{where}.review_mode='checks_only' requires risk='low'"
            )
        record["review_mode"] = review_mode

    elif kind == KIND_RESOLUTION:
        record["about"] = _require_str(action.get("about"), f"{where}.about")
        status = _require_str(action.get("status"), f"{where}.status").lower()
        if status not in {"resolved", "pending"}:
            raise ProtocolError(f"{where}.status must be 'resolved' or 'pending'")
        record["status"] = status
        record["reason"] = _require_str(action.get("reason"), f"{where}.reason")
        # A resolution must be able to point at the counterexample it closes,
        # and closing it requires evidence ids rather than a verbal claim.
        record["evidence_ids"] = _str_list(action.get("evidence_ids"), f"{where}.evidence_ids")
        record["about_kind"] = (
            "challenge"
            if record["about"].startswith("chg_")
            else "evidence"
            if record["about"].startswith("ev-")
            else "proposal"
        )

    elif kind == KIND_REQUEST_EVIDENCE:
        record["evidence_ids"] = _str_list(
            action.get("evidence_ids"), f"{where}.evidence_ids"
        )
        record["proposal_id"] = _optional_str(action.get("proposal_id"), f"{where}.proposal_id")
        version = action.get("version")
        record["version"] = _int(version, f"{where}.version") if version is not None else None
        if not record["evidence_ids"] and not record["proposal_id"]:
            raise ProtocolError(
                f"{where} must ask for something: give evidence_ids and/or proposal_id"
            )
        record["fields"] = _str_list(action.get("fields"), f"{where}.fields")
        record["quote_chars"] = (
            _int(action["quote_chars"], f"{where}.quote_chars")
            if action.get("quote_chars") is not None
            else 600
        )
        record["note"] = _optional_str(action.get("note"), f"{where}.note")

    elif kind == KIND_SYNTHESIZE:
        record["title"] = _require_str(action.get("title"), f"{where}.title")
        record["summary"] = _require_str(action.get("summary"), f"{where}.summary")
        items = action.get("items")
        if not isinstance(items, list) or not items:
            raise ProtocolError(f"{where}.items must be a non-empty list")
        normalised_items: list[dict[str, Any]] = []
        for item_index, item in enumerate(items):
            if not isinstance(item, dict):
                raise ProtocolError(f"{where}.items[{item_index}] must be an object")
            normalised_items.append(
                {
                    "proposal_id": _require_str(
                        item.get("proposal_id"), f"{where}.items[{item_index}].proposal_id"
                    ),
                    "version": _int(
                        item.get("version"), f"{where}.items[{item_index}].version"
                    ),
                    "note": _optional_str(item.get("note"), f"{where}.items[{item_index}].note"),
                }
            )
        record["items"] = normalised_items
        record["key_differences"] = _str_list(
            action.get("key_differences"), f"{where}.key_differences"
        )
        record["unresolved"] = _str_list(action.get("unresolved"), f"{where}.unresolved")
        tasks = action.get("execution_tasks")
        if tasks is None:
            tasks = []
        if not isinstance(tasks, list):
            raise ProtocolError(f"{where}.execution_tasks must be a list")
        execution_tasks: list[dict[str, Any]] = []
        for task_index, task in enumerate(tasks):
            if not isinstance(task, dict):
                raise ProtocolError(f"{where}.execution_tasks[{task_index}] must be an object")
            label = f"{where}.execution_tasks[{task_index}]"
            execution_tasks.append(
                {
                    "title": _require_str(task.get("title"), f"{label}.title"),
                    "owner_hub": _require_str(task.get("owner_hub"), f"{label}.owner_hub"),
                    "target_files": _str_list(
                        task.get("target_files"), f"{label}.target_files", required=True
                    ),
                    "acceptance": _str_list(
                        task.get("acceptance"), f"{label}.acceptance", required=True
                    ),
                    "checks": _checks(task.get("checks")),
                    "purpose": _optional_str(task.get("purpose"), f"{label}.purpose"),
                }
            )
        record["execution_tasks"] = execution_tasks
        record["joint_verifiers"] = _str_list(action.get("joint_verifiers"), f"{where}.joint_verifiers")

    elif kind == KIND_BALLOT:
        record["docket_sha256"] = _require_str(action.get("docket_sha256"), "docket_sha256")
        votes = action.get("votes")
        if not isinstance(votes, list) or not votes:
            raise ProtocolError("votes must be a nonempty list")
        record["votes"] = []
        for v_idx, vote in enumerate(votes):
            if not isinstance(vote, dict) or vote.get("verdict") not in ("support", "object", "abstain"):
                raise ProtocolError("each vote requires a support, object or abstain verdict")
            vote_rec: dict[str, Any] = {
                "proposal_id": _require_str(vote.get("proposal_id"), "proposal_id"),
                "version": _int(vote.get("version"), "version"),
                "verdict": vote["verdict"],
                "reason": _require_str(vote.get("reason"), "reason"),
                "evidence_ids": _str_list(vote.get("evidence_ids"), "evidence_ids"),
            }
            _apply_calibration(vote_rec, vote, f"{where}.votes[{v_idx}]")
            change = vote.get("change")
            if change is not None:
                if not isinstance(change, dict) or change.get("kind") not in {
                    "empirical_refutation", "tradeoff_concession",
                }:
                    raise ProtocolError("改票须声明事实反证或方案权衡")
                if change["kind"] == "empirical_refutation":
                    vote_rec["change"] = {"kind": change["kind"]}
                    if not vote_rec["evidence_ids"]:
                        raise ProtocolError("事实改票须引用核验证据")
                else:
                    vote_rec["change"] = {
                        "kind": change["kind"],
                        "dimension": _require_str(change.get("dimension"), "change.dimension"),
                        "constraint_refs": _constraint_refs(change.get("constraint_refs"), "change.constraint_refs"),
                        "acceptance": _require_str(change.get("acceptance"), "change.acceptance"),
                    }
                    if change.get("cost"):
                        vote_rec["change"]["cost"] = _require_str(change["cost"], "change.cost")
            record["votes"].append(vote_rec)
    elif kind == KIND_NO_FINDINGS:
        record["reason"] = _require_str(action.get("reason"), f"{where}.reason")

    return record


def parse_hub_output(text: str, *, max_actions: int = 24) -> list[dict[str, Any]]:
    """Parse the final text of one hub turn into validated actions."""
    payload = extract_json_object(text)
    raw_actions = payload.get("actions")
    if raw_actions is None and "kind" in payload:
        raw_actions = [payload]
    if not isinstance(raw_actions, list):
        raise ProtocolError("model output must contain an 'actions' array")
    if not raw_actions:
        raise ProtocolError("'actions' must not be empty; use kind 'no_new_findings'")
    if len(raw_actions) > max_actions:
        raise ProtocolError(f"'actions' has {len(raw_actions)} entries, limit is {max_actions}")
    return [validate_action(action, index) for index, action in enumerate(raw_actions)]


# ----------------------------------------------------------------- plan shape

PLAN_ITEM_FIELDS = ("proposal_id", "version", "title", "hub_id", "status")


def build_plan_body(
    *,
    run_id: str,
    author_hub: str,
    action: dict[str, Any],
    proposals: dict[str, dict[str, Any]],
    evidence: Sequence[dict[str, Any]],
    challenges: Sequence[dict[str, Any]],
    resolutions: Sequence[dict[str, Any]],
    verifier_results: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble the versioned plan document that approval binds to."""
    items: list[dict[str, Any]] = []
    for item in action["items"]:
        proposal_id = item["proposal_id"]
        record = proposals.get(proposal_id)
        if record is None:
            raise ProtocolError(f"synthesis cites unknown proposal {proposal_id!r}")
        if record["version"] != item["version"]:
            raise ProtocolError(
                f"synthesis cites {proposal_id} v{item['version']} but v{record['version']} exists"
            )
        items.append(
            {
                "proposal_id": proposal_id,
                "version": record["version"],
                "title": record["title"],
                "hub_id": record["hub_id"],
                "status": record["status"],
                "note": item.get("note"),
                "evidence_ids": record["evidence_ids"],
                "sha256": record["sha256"],
            }
        )
    blocking_failures = [
        result
        for result in verifier_results
        if result.get("blocking") and result.get("status") != "verified"
    ]
    body: dict[str, Any] = {
        "plan_id": None,  # filled by the scheduler before hashing
        "run_id": run_id,
        "version": None,  # filled by the scheduler before hashing
        "author_hub": author_hub,
        "title": action["title"],
        "summary": action["summary"],
        "items": items,
        "key_differences": list(action["key_differences"]),
        "unresolved": list(action["unresolved"]),
        "execution_tasks": list(action["execution_tasks"]),
        **({"joint_verifiers": list(action["joint_verifiers"])} if action.get("joint_verifiers") else {}),
        "evidence": [
            {
                "evidence_id": item["evidence_id"],
                "status": item["status"],
                "summary": item["summary"],
                "conditions": item["conditions"],
                "sha256": item["sha256"],
            }
            for item in evidence
        ],
        "open_challenges": [
            {
                "message_id": item["message_id"],
                "target": item["target"],
                "target_version": item["target_version"],
                "claim": item["claim"],
                "conditions": item["conditions"],
                "changes_judgement": item["changes_judgement"],
            }
            for item in challenges
            if item.get("status") != "resolved"
        ],
        "resolutions": [
            {
                "about": item["about"],
                "status": item["status"],
                "reason": item["reason"],
                "hub_id": item.get("hub_id"),
            }
            for item in resolutions
        ],
        "verifier_results": list(verifier_results),
        "blocking_failures": [item.get("name") for item in blocking_failures],
        "approval_ready": not blocking_failures,
    }
    return body
