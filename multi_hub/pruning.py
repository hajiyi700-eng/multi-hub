"""Recipient-side message pruning (plan section 5.2).

The platform never re-summarises with an extra model call: hubs already publish
a forwardable card in their structured output, and the raw output stays in the
store. This module picks, per recipient, which card slices to send, keeps the
qualifiers/numbers/units on anything that can change a candidate's fate, and
records the full-vs-delivered character ledger so the pruning cost is auditable.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

from .protocol import DECISION_CHANGING_KINDS

# A message longer than this is delivered as headline + ids, and the hub must
# ask for the exact excerpt by evidence id.
LONG_MESSAGE_CHARS = 1200

_NOISE_PATTERNS = (
    re.compile(r"^\s*(我)?(又)?(通读|重读|复查)了?一遍.*(没有|无)(问题|进展|发现)"),
    re.compile(r"^\s*(继续推进|一切正常|no\s*progress|nothing\s*new)", re.I),
)

_WS = re.compile(r"\s+")


def normalise(text: Any) -> str:
    if not isinstance(text, str):
        return ""
    return _WS.sub(" ", text).strip().lower()


def fingerprint(payload: dict[str, Any]) -> str:
    """Identify a duplicate finding: same evidence, target version, conditions."""
    basis = "|".join(
        normalise(payload.get(key))
        for key in ("summary", "claim", "target", "target_version", "conditions")
    )
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]


def _body_hash(payload: dict[str, Any], keys: Sequence[str]) -> str:
    basis = "|".join(normalise(payload.get(key)) for key in keys)
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:12]


def notification_key(item: dict[str, Any]) -> str:
    """Identity of one *notification*, not of its wording.

    Two seats may measure the same thing and word it identically; both cards
    must still arrive. What may be merged is the same evidence, at the same
    version, in the same state, already delivered to the same seat.
    """
    kind = item.get("kind")
    payload = item.get("payload") or {}
    if kind == "evidence":
        version = payload.get("target_version")
        return "ev:{}|t:{}|v:{}|s:{}".format(
            payload.get("evidence_id") or "",
            payload.get("target") or payload.get("target_proposal_id") or "",
            "" if version is None else version,
            payload.get("status") or "reported",
        )
    if kind == "evidence_excerpt":
        return "excerpt:" + _body_hash(payload, ("text",))
    if kind == "challenge":
        return "ch:{}|v:{}|from:{}|c:{}".format(
            payload.get("challenge_id") or payload.get("target") or "",
            payload.get("target_version"),
            item.get("from_hub"),
            _body_hash(payload, ("claim", "conditions")),
        )
    if kind == "revision":
        return "rev:{}|v:{}|from:{}".format(
            payload.get("proposal_id") or "", payload.get("version"), item.get("from_hub")
        )
    if kind == "proposal":
        return "prop:{}|v:{}".format(payload.get("proposal_id") or "", payload.get("version"))
    if kind == "resolution":
        return "res:{}|from:{}|s:{}".format(
            payload.get("about") or "", item.get("from_hub"), payload.get("status") or ""
        )
    if kind == "task_request":
        return "task:" + _body_hash(payload, ("question", "purpose"))
    return "{}:{}".format(kind, item.get("message_id"))


def is_pointless(item: dict[str, Any]) -> bool:
    if item.get("kind") == "no_new_findings":
        return True
    card = item.get("card") or {}
    payload = item.get("payload") or {}
    for text in (card.get("headline"), payload.get("summary"), payload.get("claim")):
        if isinstance(text, str):
            for pattern in _NOISE_PATTERNS:
                if pattern.search(text):
                    return True
    return False


def is_decision_changing(item: dict[str, Any]) -> bool:
    """True when the message may change whether a candidate survives."""
    payload = item.get("payload") or {}
    if item.get("kind") in DECISION_CHANGING_KINDS:
        return True
    if payload.get("changes_judgement") is True:
        return True
    detail = payload.get("detail") or {}
    if isinstance(detail, dict) and detail.get("numbers"):
        return True
    if payload.get("status") in {"failed", "stale"}:
        return True
    return False


def is_relevant(item: dict[str, Any], hub_id: str, subscriptions: Iterable[str]) -> tuple[bool, str]:
    to = item.get("to") or []
    if hub_id in to:
        return True, "direct"
    subs = set(subscriptions or ())
    thread = item.get("thread_id")
    if thread and thread in subs:
        return True, "thread"
    if not to:
        return True, "broadcast"
    return False, "not_addressed"


@dataclass
class Decision:
    message_id: str
    action: str  # deliver | skip
    reason: str
    include_detail: bool
    full_chars: int
    delivered_chars: int
    card: dict[str, Any] = field(default_factory=dict)
    fingerprint: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "action": self.action,
            "reason": self.reason,
            "include_detail": self.include_detail,
            "full_chars": self.full_chars,
            "delivered_chars": self.delivered_chars,
            "fingerprint": self.fingerprint,
        }


@dataclass
class PruneReport:
    hub_id: str
    decisions: list[Decision] = field(default_factory=list)

    @property
    def deliver(self) -> list[Decision]:
        return [item for item in self.decisions if item.action == "deliver"]

    @property
    def skipped(self) -> list[Decision]:
        return [item for item in self.decisions if item.action == "skip"]

    @property
    def deferred(self) -> list[Decision]:
        return [item for item in self.decisions if item.action == "defer"]

    @property
    def full_chars(self) -> int:
        return sum(item.full_chars for item in self.decisions)

    @property
    def delivered_chars(self) -> int:
        return sum(item.delivered_chars for item in self.decisions)

    def as_dict(self) -> dict[str, Any]:
        return {
            "hub_id": self.hub_id,
            "full_chars": self.full_chars,
            "delivered_chars": self.delivered_chars,
            "delivered": [item.message_id for item in self.deliver],
            "skipped": [item.as_dict() for item in self.skipped],
            "deferred": [item.as_dict() for item in self.deferred],
            "decisions": [item.as_dict() for item in self.decisions],
        }


def _card_text(card: dict[str, Any]) -> str:
    parts = [str(card.get("headline") or "")]
    if card.get("detail"):
        parts.append(str(card["detail"]))
    return "\n".join(part for part in parts if part)


def _payload_text(payload: dict[str, Any]) -> str:
    fields = []
    for key in (
        "claim",
        "summary",
        "conditions",
        "requested_check",
        "approach",
        "change_note",
        "verification",
        "source",
    ):
        value = payload.get(key)
        if value:
            fields.append(f"{key}={value}")
    assumptions = payload.get("assumptions") or []
    if assumptions:
        fields.append("assumptions=" + ";".join(str(item) for item in assumptions))
    return "\n".join(fields)


def estimate_full_chars(item: dict[str, Any]) -> int:
    stored = item.get("full_chars")
    if isinstance(stored, int) and stored > 0:
        return stored
    return len(_card_text(item.get("card") or {})) + len(_payload_text(item.get("payload") or {}))


def deliverable_chars(item: dict[str, Any], *, include_detail: bool) -> int:
    """Characters actually put in front of the model for this message."""
    card = item.get("card") or {}
    payload = item.get("payload") or {}
    text = str(card.get("headline") or payload.get("claim") or payload.get("summary") or "")
    if include_detail:
        text += "\n" + str(card.get("detail") or "")
        text += "\n" + _payload_text(payload)
    else:
        target = payload.get("target")
        if target:
            text += f"\ntarget={target} v{payload.get('target_version')}"
    return len(text)


def message_tier(item: dict[str, Any]) -> int:
    kind = item.get("kind")
    payload = item.get("payload") or {}
    has_constraints = bool(payload.get("constraint_refs"))
    if kind in {"evidence_excerpt", "operator_constraint"}:
        return 5
    if kind == "challenge" and has_constraints:
        return 5
    if kind == "evidence" and has_constraints and payload.get("status") in {"verified", "failed"}:
        return 5
    if is_decision_changing(item):
        return 4
    if kind == "evidence" and payload.get("status") == "verified":
        return 3
    if kind in {"proposal", "resolution"}:
        return 2
    return 1


def message_priority(
    item: dict[str, Any],
    citation_counts: dict[str, int] | None = None,
    *,
    index: int = 0,
) -> tuple[int, int, int]:
    """Return (tier, peer_citation_count, -queue_index) so higher tuples sort first."""
    tier = message_tier(item)
    counts = citation_counts or {}
    payload = item.get("payload") or {}
    candidate_keys: list[str] = []
    for id_key in ("evidence_id", "proposal_id", "challenge_id"):
        val = payload.get(id_key)
        if isinstance(val, str) and val:
            candidate_keys.append(val.split("@", 1)[0].split(" ", 1)[0])
    cite_score = max((int(counts.get(k, 0)) for k in candidate_keys), default=0)
    return (tier, cite_score, -index)


def prune_for_hub(
    hub_id: str,
    queued: Sequence[dict[str, Any]],
    *,
    processed_keys: set[str],
    subscriptions: Sequence[str] = (),
    seen_message_ids: set[str] | None = None,
    citation_counts: dict[str, int] | None = None,
    max_deliver: int | None = None,
) -> PruneReport:
    """Choose what to send this hub and record why everything else was skipped or deferred.

    Deduplication is per *notification* (see `notification_key`): the same
    evidence at the same version in the same state is delivered once to one
    seat, while the same sentence with a different measurement, source or
    status is a different notification and goes through.
    """
    report = PruneReport(hub_id=hub_id)
    seen = set(seen_message_ids or ())
    local_keys = set(processed_keys or ())
    candidates: list[tuple[tuple[int, int, int], int, Decision]] = []

    for idx, item in enumerate(queued):
        message_id = item["message_id"]
        full_chars = estimate_full_chars(item)
        card = item.get("card") or {}
        key = notification_key(item)

        if message_id in seen:
            report.decisions.append(
                Decision(message_id, "skip", "already_delivered", False, full_chars, 0, card, key)
            )
            continue
        relevant, reason = is_relevant(item, hub_id, subscriptions)
        if not relevant:
            report.decisions.append(
                Decision(message_id, "skip", reason, False, full_chars, 0, card, key)
            )
            continue
        decision_changing = is_decision_changing(item) or item.get("kind") == "evidence_excerpt"
        if not decision_changing and is_pointless(item):
            report.decisions.append(
                Decision(message_id, "skip", "no_progress", False, full_chars, 0, card, key)
            )
            continue
        if key and key in local_keys:
            report.decisions.append(
                Decision(message_id, "skip", "duplicate", False, full_chars, 0, card, key)
            )
            continue

        long_message = full_chars > LONG_MESSAGE_CHARS
        # Relevance decides delivery; risk decides detail. Anything that can
        # change a verdict keeps qualifiers, numbers, units and check status,
        # even when the message is long.
        include_detail = decision_changing or (not long_message)
        reason_out = "decision_changing" if decision_changing else (
            "long_message_reference_only" if long_message else "card"
        )
        delivered = deliverable_chars(item, include_detail=include_detail)
        prio = message_priority(item, citation_counts, index=idx)
        candidates.append(
            (
                prio,
                prio[0],
                Decision(
                    message_id,
                    "deliver",
                    reason_out,
                    include_detail,
                    full_chars,
                    delivered,
                    card,
                    key,
                ),
            )
        )
        if key:
            local_keys.add(key)

    if citation_counts is not None or (max_deliver is not None and max_deliver > 0):
        candidates.sort(key=lambda entry: entry[0], reverse=True)

    if max_deliver is not None and max_deliver > 0 and len(candidates) > max_deliver:
        tier5 = [entry for entry in candidates if entry[1] == 5]
        others = [entry for entry in candidates if entry[1] < 5]
        budget_left = max(int(max_deliver) - len(tier5), 0)
        selected = [*tier5, *others[:budget_left]]
        deferred_entries = others[budget_left:]
        for _prio, _tier, dec in selected:
            report.decisions.append(dec)
        for _prio, _tier, dec in deferred_entries:
            report.decisions.append(
                Decision(
                    dec.message_id,
                    "defer",
                    "deferred_by_budget",
                    False,
                    dec.full_chars,
                    0,
                    dec.card,
                    dec.fingerprint,
                )
            )
    else:
        for _prio, _tier, dec in candidates:
            report.decisions.append(dec)

    return report


def full_baseline_chars(queued: Sequence[dict[str, Any]]) -> int:
    """Offline control: what full untruncated delivery to every recipient costs."""
    return sum(estimate_full_chars(item) for item in queued)
