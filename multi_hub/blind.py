"""Deterministic bidirectional blind codec for double-blind deliberation and ballot shuffling.

Outbound (Platform -> Model): masks seat identities (including the viewer's own seat) into
neutral ``peer-N`` labels, maps ``proposal-<seat>-<nn>`` IDs into stable non-drifting
``cand-<hex>`` tokens scoped to ``(run_id, viewer_hub)``, and shuffles ballot candidates
deterministically per seat so no fixed first-position bias survives.

Inbound (Model -> Platform): translates ``cand-<hex>`` tokens back into canonical
``proposal-<seat>-<nn>`` IDs while remaining backwards-compatible with canonical IDs
returned by offline ``MockAdapter`` fixtures.
"""

from __future__ import annotations

import copy
import hashlib
import re
from dataclasses import dataclass
from typing import Any, Sequence

_PROPOSAL_TOKEN_RE = re.compile(r"\bproposal-[A-Za-z][A-Za-z0-9_-]{0,31}-\d+\b")
_VERSIONED_AT_RE = re.compile(r"^([A-Za-z0-9_-]+)@(\d+)$")
_VERSIONED_V_RE = re.compile(r"^([A-Za-z0-9_-]+)\s+v(\d+)$")


def _sha_hex(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def is_blind(run: dict[str, Any]) -> bool:
    limits = run.get("limits") or {}
    if "blind_deliberation" in limits and limits["blind_deliberation"] is not None:
        return bool(limits["blind_deliberation"])
    return limits.get("workflow") == "branched"


@dataclass(frozen=True)
class BlindCodec:
    run_id: str
    viewer_hub: str
    hub_ids: tuple[str, ...]
    hub_to_alias: dict[str, str]
    prop_to_alias: dict[str, str]
    alias_to_prop: dict[str, str]

    @classmethod
    def for_run(
        cls,
        run_id: str,
        viewer_hub: str,
        hub_ids: Sequence[str],
        proposal_ids: Sequence[str],
    ) -> "BlindCodec":
        unique_hubs = list(dict.fromkeys(str(h) for h in hub_ids if str(h)))
        if viewer_hub and viewer_hub not in unique_hubs:
            unique_hubs.append(viewer_hub)
        sorted_hubs = sorted(
            unique_hubs,
            key=lambda h: (_sha_hex(f"{run_id}:hub:{viewer_hub}:{h}"), h),
        )
        hub_to_alias = {h: f"peer-{idx}" for idx, h in enumerate(sorted_hubs, 1)}

        prop_to_alias: dict[str, str] = {}
        alias_to_prop: dict[str, str] = {}
        for pid in sorted({str(p) for p in proposal_ids if str(p)}):
            digest = _sha_hex(f"{run_id}:{viewer_hub}:{pid}")
            width = 6
            alias = f"cand-{digest[:width]}"
            while alias in alias_to_prop and alias_to_prop[alias] != pid and width < 32:
                width += 2
                alias = f"cand-{digest[:width]}"
            prop_to_alias[pid] = alias
            alias_to_prop[alias] = pid

        return cls(
            run_id=run_id,
            viewer_hub=viewer_hub,
            hub_ids=tuple(unique_hubs),
            hub_to_alias=hub_to_alias,
            prop_to_alias=prop_to_alias,
            alias_to_prop=alias_to_prop,
        )

    def mask_hub(self, hub_id: str | None) -> str:
        if not hub_id or hub_id == "platform":
            return "平台"
        if hub_id in self.hub_to_alias:
            return self.hub_to_alias[hub_id]
        return f"peer-{_sha_hex(f'{self.run_id}:hub:{self.viewer_hub}:{hub_id}')[:4]}"

    def mask_proposal_id(self, token: str) -> str:
        if not isinstance(token, str) or not token:
            return token
        raw = token.strip()
        if raw in self.prop_to_alias:
            return self.prop_to_alias[raw]
        m_at = _VERSIONED_AT_RE.match(raw)
        if m_at:
            return f"{self.mask_proposal_id(m_at.group(1))}@{m_at.group(2)}"
        m_v = _VERSIONED_V_RE.match(raw)
        if m_v:
            return f"{self.mask_proposal_id(m_v.group(1))} v{m_v.group(2)}"
        if _PROPOSAL_TOKEN_RE.fullmatch(raw):
            digest = _sha_hex(f"{self.run_id}:{self.viewer_hub}:{raw}")
            return f"cand-{digest[:6]}"
        return self.mask_text(token)

    def unmask_proposal_id(self, token: str) -> str:
        if not isinstance(token, str) or not token:
            return token
        raw = token.strip()
        if raw in self.alias_to_prop:
            return self.alias_to_prop[raw]
        m_at = _VERSIONED_AT_RE.match(raw)
        if m_at and m_at.group(1) in self.alias_to_prop:
            return f"{self.alias_to_prop[m_at.group(1)]}@{m_at.group(2)}"
        m_v = _VERSIONED_V_RE.match(raw)
        if m_v and m_v.group(1) in self.alias_to_prop:
            return f"{self.alias_to_prop[m_v.group(1)]} v{m_v.group(2)}"
        return token

    def mask_text(self, text: str) -> str:
        if not isinstance(text, str) or not text:
            return text
        return _PROPOSAL_TOKEN_RE.sub(lambda m: self.mask_proposal_id(m.group(0)), text)

    def _mask_value(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.mask_text(value)
        if isinstance(value, list):
            return [self._mask_value(v) for v in value]
        if isinstance(value, dict):
            out: dict[str, Any] = {}
            for k, v in value.items():
                if k in {"hub_id", "author_hub", "from_hub", "owner_hub"}:
                    continue
                if k in {"proposal_id", "target", "target_proposal_id", "about"} and isinstance(v, str):
                    out[k] = self.mask_proposal_id(v)
                elif k in {"evidence_ids", "cites"} and isinstance(v, list):
                    out[k] = [self.mask_proposal_id(x) if isinstance(x, str) else x for x in v]
                else:
                    out[k] = self._mask_value(v)
            return out
        return value

    def mask_card(self, item: dict[str, Any]) -> dict[str, Any]:
        cloned = copy.deepcopy(item)
        if cloned.get("from_hub"):
            cloned["from_hub"] = self.mask_hub(str(cloned["from_hub"]))
        if cloned.get("thread_id"):
            cloned["thread_id"] = self.mask_proposal_id(str(cloned["thread_id"]))
        if isinstance(cloned.get("card"), dict):
            cloned["card"] = self._mask_value(cloned["card"])
        if isinstance(cloned.get("payload"), dict):
            cloned["payload"] = self._mask_value(cloned["payload"])
        return cloned

    def mask_ballot_packet(
        self,
        docket: dict[str, Any],
        missing_refs: Sequence[str] = (),
    ) -> tuple[dict[str, Any], list[str]]:
        docket_sha = str(docket.get("sha256") or "")
        eligible_items = [copy.deepcopy(p) for p in (docket.get("proposals") or []) if p.get("eligible")]
        base_ordered = sorted(
            eligible_items,
            key=lambda p: (
                _sha_hex(f"{self.run_id}:docket_base:{docket_sha}:{p.get('proposal_id')}@{p.get('version')}"),
                str(p.get("proposal_id")),
            ),
        )
        seats = list(dict.fromkeys([*(str(s) for s in (docket.get("seats") or self.hub_ids)), self.viewer_hub]))
        ranked_seats = sorted(seats, key=lambda s: (_sha_hex(f"{self.run_id}:seat_rank:{docket_sha}:{s}"), s))
        seat_rank = ranked_seats.index(self.viewer_hub) if self.viewer_hub in ranked_seats else 0
        if len(base_ordered) >= 2:
            shift = seat_rank % len(base_ordered)
            ordered_items = base_ordered[shift:] + base_ordered[:shift]
        else:
            ordered_items = base_ordered

        masked_proposals: list[dict[str, Any]] = []
        for item in ordered_items:
            masked_item = self._mask_value(item)
            masked_proposals.append(masked_item)

        masked_evidence: list[dict[str, Any]] = []
        for ev in docket.get("evidence") or []:
            masked_ev = self._mask_value(copy.deepcopy(ev))
            masked_evidence.append(masked_ev)

        masked_packet = {
            "constraints": copy.deepcopy(docket.get("constraints") or []),
            "goal": copy.deepcopy(docket.get("goal")),
            "proposals": masked_proposals,
            "evidence": masked_evidence,
            "sha256": docket_sha,
        }

        missing_set = {self.mask_proposal_id(ref) for ref in missing_refs}
        ordered_missing: list[str] = []
        for mp in masked_proposals:
            ref = f"{mp.get('proposal_id')}@{mp.get('version')}"
            if ref in missing_set:
                ordered_missing.append(ref)
                missing_set.discard(ref)
        ordered_missing.extend(sorted(missing_set))
        return masked_packet, ordered_missing

    def unmask_actions(self, actions: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for raw in actions:
            action = copy.deepcopy(raw)
            kind = action.get("kind")
            if kind in {"revision", "challenge", "evidence"} and isinstance(action.get("target"), str):
                action["target"] = self.unmask_proposal_id(action["target"])
            if kind == "request_evidence" and isinstance(action.get("proposal_id"), str):
                action["proposal_id"] = self.unmask_proposal_id(action["proposal_id"])
            if kind == "resolution" and isinstance(action.get("about"), str):
                unmasked_about = self.unmask_proposal_id(action["about"])
                if unmasked_about != action["about"]:
                    action["about"] = unmasked_about
                    action["about_kind"] = "proposal"
            for list_key in ("evidence_ids", "cites", "input_evidence_ids"):
                if isinstance(action.get(list_key), list):
                    action[list_key] = [
                        self.unmask_proposal_id(x) if isinstance(x, str) else x
                        for x in action[list_key]
                    ]
            if isinstance(action.get("claims"), list):
                for claim in action["claims"]:
                    if isinstance(claim, dict) and isinstance(claim.get("evidence_ids"), list):
                        claim["evidence_ids"] = [
                            self.unmask_proposal_id(x) if isinstance(x, str) else x
                            for x in claim["evidence_ids"]
                        ]
            if kind == "ballot" and isinstance(action.get("votes"), list):
                for vote in action["votes"]:
                    if isinstance(vote, dict):
                        if isinstance(vote.get("proposal_id"), str):
                            vote["proposal_id"] = self.unmask_proposal_id(vote["proposal_id"])
                        if isinstance(vote.get("evidence_ids"), list):
                            vote["evidence_ids"] = [
                                self.unmask_proposal_id(x) if isinstance(x, str) else x
                                for x in vote["evidence_ids"]
                            ]
            if kind == "synthesize" and isinstance(action.get("items"), list):
                for item in action["items"]:
                    if isinstance(item, dict) and isinstance(item.get("proposal_id"), str):
                        item["proposal_id"] = self.unmask_proposal_id(item["proposal_id"])
            out.append(action)
        return out
