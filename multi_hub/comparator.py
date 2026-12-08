"""Read-only AB/BA order-swapped double-blind pairwise comparator (WP-07).

Assists the human owner during ``awaiting_approval`` (``stage="docket"``) or
multi-branch delivery review (``stage="delivery"``) by evaluating candidate pairs
twice in swapped order (Option X vs Option Y, then Option Y vs Option X) with
all seat identities stripped and ``session_id=None``.

A candidate wins a pair ONLY when both orderings agree; contradictory orderings
are flagged ``tie_position_sensitive``. Strictly advisory — never signs off or
selects a branch on the owner's behalf.
"""

from __future__ import annotations

import json
import pathlib
import re
from typing import Any, Callable, Sequence

from .adapters import AdapterError, TurnRequest
from .adapter_registry import build_registered_adapter
from .config import resolve_route, route_is_mock
from .protocol import ProtocolError, canonical_sha256, extract_json_object

MAX_COMPARE_CANDIDATES = 6
_SEAT_ID_LEAK_RE = re.compile(
    r"\b(?:proposal|branch)-[A-Za-z][A-Za-z0-9_-]{0,31}-\d+(?:-v\d+|@\d+)?\b"
)


def _scrub(text: Any, seat_ids: Sequence[str] = ()) -> str:
    if not isinstance(text, str) or not text:
        return ""
    cleaned = _SEAT_ID_LEAK_RE.sub("candidate", text)
    for sid in seat_ids:
        if not sid:
            continue
        cleaned = re.sub(rf"(?:席位|来自|seat)\s*{re.escape(str(sid))}\b", "匿名席位", cleaned, flags=re.I)
    return cleaned


def _select_pairs(candidate_ids: Sequence[str]) -> list[tuple[str, str]]:
    ids = list(candidate_ids)
    n = len(ids)
    if n < 2:
        return []
    if n <= 4:
        return [(ids[i], ids[j]) for i in range(n) for j in range(i + 1, n)]
    # K in {5, 6}: compact 2-regular circle pairing (K or 2K pairs capped cleanly without O(K^2) blowup)
    seen: set[tuple[str, str]] = set()
    pairs: list[tuple[str, str]] = []
    for step in (1, 2):
        for i in range(n):
            a, b = ids[i], ids[(i + step) % n]
            if a == b:
                continue
            key = (a, b) if ids.index(a) < ids.index(b) else (b, a)
            if key not in seen:
                seen.add(key)
                pairs.append(key)
    return pairs


class PairwiseComparator:
    def __init__(
        self,
        config: dict[str, Any],
        store: Any,
        run_dir: pathlib.Path,
        *,
        judge_route: dict[str, Any],
        judge_fn: Callable[[str], dict[str, Any] | str] | None = None,
    ):
        self.config = config
        self.store = store
        self.run_dir = pathlib.Path(run_dir)
        self.judge_route = judge_route
        self.judge_fn = judge_fn

    @classmethod
    def resolve_judge_route(
        cls,
        config: dict[str, Any],
        run: dict[str, Any],
        author_adapters: set[str],
        route_override: str | dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if isinstance(route_override, dict):
            return dict(route_override)
        if isinstance(route_override, str) and route_override.strip():
            return resolve_route(config, route_override.strip())
        checker = ((run.get("roles") or {}).get("checker")) or {}
        if route_is_mock(checker):
            return dict(checker)
        task_rev = ((run.get("limits") or {}).get("task_review") or {}).get("reviewer")
        base = dict(task_rev) if isinstance(task_rev, dict) else dict(checker)
        # Prefer a different model family from candidate authors when possible
        if base.get("adapter") in author_adapters and len(author_adapters) == 1:
            routes = config.get("routes") or {}
            for alt_name in ("antigravity-neon", "codex-astra", "official-flash-max"):
                cand = routes.get(alt_name)
                if isinstance(cand, dict) and cand.get("adapter") not in author_adapters:
                    try:
                        return resolve_route(config, alt_name)
                    except Exception:
                        continue
        return base

    def compare(
        self,
        run: dict[str, Any],
        *,
        stage: str = "docket",
        candidates: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        if stage not in {"docket", "delivery"}:
            raise ValueError("stage must be 'docket' or 'delivery'")
        run_id = run["run_id"]
        seat_ids = [h["hub_id"] for h in self.store.hubs(run_id)]

        if stage == "docket":
            cand_facts = self._collect_docket_facts(run, seat_ids, candidates)
        else:
            cand_facts = self._collect_delivery_facts(run, seat_ids, candidates)

        if len(cand_facts) > MAX_COMPARE_CANDIDATES:
            raise ValueError(
                f"候选数量为 {len(cand_facts)}（上限 {MAX_COMPARE_CANDIDATES}），请通过 candidates 指定最多 {MAX_COMPARE_CANDIDATES} 个候选子集"
            )

        reviews_dir = self.run_dir / "reviews"
        reviews_dir.mkdir(parents=True, exist_ok=True)
        cache_seed = {
            "run_id": run_id,
            "stage": stage,
            "judge": self.judge_route.get("route_name") or self.judge_route.get("model"),
            "facts": cand_facts,
        }
        cache_hash = canonical_sha256(cache_seed)[:16]
        cache_path = reviews_dir / f"compare-{stage}-{cache_hash}.json"
        if self.judge_fn is None and cache_path.is_file():
            try:
                cached = json.loads(cache_path.read_text(encoding="utf-8-sig"))
                if isinstance(cached, dict) and cached.get("advisory_only") is True:
                    return {**cached, "cached": True, "cache_path": str(cache_path)}
            except (OSError, ValueError):
                pass

        by_id = {item["candidate_id"]: item for item in cand_facts}
        ordered_ids = [item["candidate_id"] for item in cand_facts]
        stats = {
            cid: {
                "candidate_id": cid,
                "wins": 0,
                "losses": 0,
                "ties": 0,
                "position_inconsistent_ties": 0,
                "verified_evidence_count": int(by_id[cid].get("verified_evidence_count") or 0),
                **(
                    {"declared_checks": int(by_id[cid].get("declared_checks") or 0)}
                    if stage == "docket"
                    else {"checks_passed": int(by_id[cid].get("checks_passed") or 0)}
                ),
                "mean_confidence": by_id[cid].get("mean_confidence"),
            }
            for cid in ordered_ids
        }

        pair_results: list[dict[str, Any]] = []
        for id_a, id_b in _select_pairs(ordered_ids):
            facts_a = by_id[id_a]
            facts_b = by_id[id_b]
            prompt_ab = self._build_pair_prompt(run, stage, facts_a, facts_b, seat_ids)
            pass_ab = self._call_judge(prompt_ab, facts_a, facts_b, stage=stage)
            prompt_ba = self._build_pair_prompt(run, stage, facts_b, facts_a, seat_ids)
            pass_ba = self._call_judge(prompt_ba, facts_b, facts_a, stage=stage)

            win_ab = self._map_winner(pass_ab.get("winner"), id_a, id_b)
            win_ba = self._map_winner(pass_ba.get("winner"), id_b, id_a)

            if win_ab == id_a and win_ba == id_a:
                eff_winner = id_a
                consistent = True
                stats[id_a]["wins"] += 1
                stats[id_b]["losses"] += 1
            elif win_ab == id_b and win_ba == id_b:
                eff_winner = id_b
                consistent = True
                stats[id_b]["wins"] += 1
                stats[id_a]["losses"] += 1
            elif win_ab == "tie" and win_ba == "tie":
                eff_winner = "tie"
                consistent = True
                stats[id_a]["ties"] += 1
                stats[id_b]["ties"] += 1
            else:
                eff_winner = "tie_position_sensitive"
                consistent = False
                stats[id_a]["position_inconsistent_ties"] += 1
                stats[id_b]["position_inconsistent_ties"] += 1

            tradeoffs: list[str] = []
            for src in (pass_ab.get("key_tradeoffs") or [], pass_ba.get("key_tradeoffs") or []):
                if isinstance(src, list):
                    for item in src:
                        s = str(item).strip()
                        if s and s not in tradeoffs:
                            tradeoffs.append(s)
            reason_ab = str(pass_ab.get("reason") or "").strip()
            reason_ba = str(pass_ba.get("reason") or "").strip()
            combined_reason = (
                f"正序与反序不一致（AB={win_ab}, BA={win_ba}），判定受位置偏置影响，请机主人工权衡。"
                if not consistent
                else (reason_ab or reason_ba or "AB/BA 双向换序结果一致")
            )
            pair_results.append(
                {
                    "a": id_a,
                    "b": id_b,
                    "ab_winner": win_ab,
                    "ba_winner": win_ba,
                    "effective_winner": eff_winner,
                    "position_consistent": consistent,
                    "key_tradeoffs": tradeoffs[:6],
                    "reason": combined_reason[:600],
                }
            )

        ranking = sorted(
            stats.values(),
            key=lambda s: (
                s["wins"],
                -s["losses"],
                s["verified_evidence_count"],
                s.get("checks_passed", s.get("declared_checks", 0)),
                float(s["mean_confidence"] or 0.0),
            ),
            reverse=True,
        )
        output = {
            "run_id": run_id,
            "stage": stage,
            "advisory_only": True,
            "judge_route": {
                "route_name": self.judge_route.get("route_name"),
                "adapter": self.judge_route.get("adapter"),
                "provider": self.judge_route.get("provider"),
                "model": self.judge_route.get("model"),
            },
            "ranking": ranking,
            "pairs": pair_results,
            "cache_path": str(cache_path),
            "cached": False,
        }
        try:
            cache_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError:
            pass
        return output

    @staticmethod
    def _map_winner(raw: Any, x_id: str, y_id: str) -> str:
        val = str(raw or "").strip().upper()
        if val in {"X", "OPTION X", "A"}:
            return x_id
        if val in {"Y", "OPTION Y", "B"}:
            return y_id
        return "tie"

    def _collect_docket_facts(
        self,
        run: dict[str, Any],
        seat_ids: Sequence[str],
        wanted: Sequence[str] | None,
    ) -> list[dict[str, Any]]:
        run_id = run["run_id"]
        plan = self.store.latest_plan(run_id)
        if not plan or (plan.get("body") or {}).get("workflow") != "branched":
            raise ValueError(f"运行 {run_id} 尚无 branched 候选卷宗可供比较")
        body = plan["body"]
        pool = [*(body.get("alternatives") or []), *(body.get("branches") or [])]
        if not pool:
            pool = list(body.get("consensus") or [])
        by_id = {item["id"]: item for item in pool if isinstance(item, dict) and item.get("id")}
        if wanted:
            missing = [cid for cid in wanted if cid not in by_id]
            if missing:
                raise ValueError(f"未找到待比较候选 ID：{', '.join(missing)}")
            selected_items = [by_id[cid] for cid in dict.fromkeys(wanted)]
        else:
            selected_items = list(by_id.values())

        ev_map = {e["evidence_id"]: e for e in self.store.evidence_list(run_id, limit=-1)}
        facts_list: list[dict[str, Any]] = []
        for idx, item in enumerate(selected_items):
            cited_ev_ids: set[str] = set(item.get("evidence_ids") or [])
            for claim in item.get("claims") or []:
                if isinstance(claim, dict):
                    cited_ev_ids.update(claim.get("evidence_ids") or [])
            for vote in (item.get("votes") or {}).values():
                if isinstance(vote, dict):
                    cited_ev_ids.update(vote.get("evidence_ids") or [])
            verified_evs = [
                {
                    "evidence_id": eid,
                    "summary": _scrub(ev_map[eid].get("summary"), seat_ids)[:240],
                    "conditions": _scrub(ev_map[eid].get("conditions"), seat_ids)[:160],
                }
                for eid in sorted(cited_ev_ids)
                if eid in ev_map and (ev_map[eid].get("status") == "verified" or ev_map[eid].get("source_kind") == "verifier")
            ]
            v_sum = item.get("vote_summary") or {}
            tasks = item.get("tasks") or []
            facts_list.append(
                {
                    "candidate_id": item["id"],
                    "_order": idx,
                    "title": _scrub(item.get("title"), seat_ids),
                    "approach": _scrub(item.get("approach"), seat_ids)[:1200],
                    "assumptions": [_scrub(a, seat_ids)[:240] for a in (item.get("assumptions") or [])[:8]],
                    "verification": _scrub(item.get("verification"), seat_ids)[:400],
                    "verified_evidence": verified_evs,
                    "verified_evidence_count": len(verified_evs),
                    "declared_checks": sum(len(t.get("checks") or []) for t in tasks if isinstance(t, dict)),
                    "mean_confidence": v_sum.get("mean_confidence"),
                    "task_count": len(tasks),
                    "execution_error": item.get("execution_error"),
                    "target_files": sorted(
                        {p for t in tasks if isinstance(t, dict) for p in (t.get("target_files") or [])}
                    )[:20],
                }
            )
        return facts_list

    def _collect_delivery_facts(
        self,
        run: dict[str, Any],
        seat_ids: Sequence[str],
        wanted: Sequence[str] | None,
    ) -> list[dict[str, Any]]:
        run_id = run["run_id"]
        manifest = self.store.execution_manifest(run_id) or {}
        published = manifest.get("published") or {}
        scopes = published.get("scopes") or {}
        if not scopes:
            raise ValueError(f"运行 {run_id} 尚无已发布的分支交付可供比较")
        if wanted:
            missing = [cid for cid in wanted if cid not in scopes]
            if missing:
                raise ValueError(f"未找到待比较交付分支：{', '.join(missing)}")
            scope_ids = list(dict.fromkeys(wanted))
        else:
            non_common = [sid for sid, out in scopes.items() if sid != "common" and isinstance(out, dict)]
            scope_ids = non_common if non_common else list(scopes.keys())

        facts_list: list[dict[str, Any]] = []
        for idx, sid in enumerate(scope_ids):
            outcome = scopes[sid] or {}
            art_facts: list[dict[str, Any]] = []
            for art in (outcome.get("artifacts") or [])[:12]:
                if not isinstance(art, dict):
                    continue
                abs_path = art.get("absolute_path")
                size = 0
                snippet = ""
                if abs_path and pathlib.Path(abs_path).is_file():
                    try:
                        raw = pathlib.Path(abs_path).read_bytes()
                        size = len(raw)
                        snippet = _scrub(raw.decode("utf-8", errors="replace")[:3000], seat_ids)
                    except OSError:
                        snippet = ""
                art_facts.append(
                    {
                        "path": art.get("path"),
                        "size": size,
                        "sha256": art.get("sha256"),
                        "verified_by": art.get("verified_by"),
                        "excerpt": snippet,
                    }
                )
            tasks = outcome.get("tasks") or []
            checks_total = 0
            checks_passed = 0
            for t in tasks:
                if not isinstance(t, dict):
                    continue
                for ex in t.get("executed") or []:
                    if isinstance(ex, dict):
                        checks_total += 1
                        if ex.get("exit_code") == 0:
                            checks_passed += 1
            plat_rev = outcome.get("platform_review") or {}
            notes = [
                {"kind": n.get("kind"), "text": _scrub(n.get("text"), seat_ids)[:240]}
                for n in (outcome.get("plan_notes") or [])[:10]
                if isinstance(n, dict) and n.get("source") != "worker"
            ]
            facts_list.append(
                {
                    "candidate_id": sid,
                    "_order": idx,
                    "delivery_status": outcome.get("status"),
                    "artifacts": art_facts,
                    "verified_evidence_count": len(art_facts),
                    "checks_total": checks_total,
                    "checks_passed": checks_passed,
                    "checks_pass_rate": round(checks_passed / checks_total, 3) if checks_total else 1.0,
                    "platform_review_verdict": plat_rev.get("verdict"),
                    "platform_review_reason": _scrub(plat_rev.get("reason"), seat_ids)[:400],
                    "plan_notes": notes,
                    "mean_confidence": None,
                }
            )
        return facts_list

    @staticmethod
    def _public_facts(facts: dict[str, Any]) -> dict[str, Any]:
        return {
            k: v
            for k, v in facts.items()
            if k not in {"candidate_id", "_order"}
        }

    def _build_pair_prompt(
        self,
        run: dict[str, Any],
        stage: str,
        opt_x: dict[str, Any],
        opt_y: dict[str, Any],
        seat_ids: Sequence[str],
    ) -> str:
        payload = {
            "stage": stage,
            "task": _scrub(run.get("task_body") or "", seat_ids)[:3000],
            "goal": (run.get("limits") or {}).get("goal"),
            "hard_constraints": list(run.get("constraints") or []),
            "owner_preferences": list(run.get("preferences") or []),
            "Option_X": self._public_facts(opt_x),
            "Option_Y": self._public_facts(opt_y),
        }
        return (
            "你是独立的双盲方案比较裁判。以下 Option X 与 Option Y 已彻底匿名化，请勿猜测来源或偏袒排在前面的选项。\n"
            "只依据共同硬约束、已验证证据、确定性检查与可核查工件质量做客观对比；任何违反硬约束的选项不得判胜。\n"
            '只输出一个 JSON 对象：{"winner": "X" | "Y" | "tie", "dimensions": ["对比维度"], '
            '"key_tradeoffs": ["核心权衡差异"], "reason": "简洁客观依据"}。\n'
            + json.dumps(payload, ensure_ascii=False)
        )

    def _call_judge(
        self,
        prompt: str,
        opt_x: dict[str, Any],
        opt_y: dict[str, Any],
        *,
        stage: str,
    ) -> dict[str, Any]:
        if self.judge_fn is not None:
            raw = self.judge_fn(prompt)
            if isinstance(raw, dict):
                return raw
            return extract_json_object(str(raw))

        if route_is_mock(self.judge_route):
            return self._mock_judge(opt_x, opt_y, stage=stage)

        try:
            adapter = build_registered_adapter(
                self.judge_route,
                self.config,
                self.run_dir,
                None,
                "pairwise_compare",
                permission_mode="read-only",
            )
            if hasattr(adapter, "permission_mode"):
                adapter.permission_mode = "read-only"
            res = adapter.run(
                TurnRequest(
                    run_id=self.run_dir.name,
                    hub_id="comparator",
                    purpose="compare",
                    prompt=prompt,
                    session_id=None,
                    workdir=str(self.run_dir),
                    timeout_seconds=float((self.config.get("review") or {}).get("timeout_seconds") or 240),
                    route=self.judge_route,
                    fallback_prompt=prompt,
                )
            )
            if not res.ok:
                return {"winner": "tie", "key_tradeoffs": [], "reason": f"裁判调用失败：{res.error or 'unknown'}"}
            return extract_json_object(res.final_text)
        except (AdapterError, ProtocolError, OSError, ValueError) as exc:
            return {"winner": "tie", "key_tradeoffs": [], "reason": f"裁判解析失败：{exc}"}

    @staticmethod
    def _mock_judge(opt_x: dict[str, Any], opt_y: dict[str, Any], *, stage: str) -> dict[str, Any]:
        def score_key(item: dict[str, Any]) -> tuple[int, int, int, float, int]:
            no_err = 1 if not item.get("execution_error") and item.get("delivery_status", "published") == "published" else 0
            ev_cnt = int(item.get("verified_evidence_count") or 0)
            chk = int(
                item["checks_passed"]
                if item.get("checks_passed") is not None
                else (item.get("declared_checks") or 0)
            )
            conf = float(item.get("mean_confidence") or 0.0)
            tasks = int(item.get("task_count") or len(item.get("artifacts") or []))
            return (no_err, ev_cnt, chk, conf, tasks)

        kx = score_key(opt_x)
        ky = score_key(opt_y)
        if kx > ky:
            winner = "X"
        elif ky > kx:
            winner = "Y"
        else:
            winner = "tie"
        return {
            "winner": winner,
            "dimensions": ["verified_evidence", "deterministic_checks", "confidence"],
            "key_tradeoffs": [f"{stage} 实证与检查指标对比：X={kx[1:4]} vs Y={ky[1:4]}"],
            "reason": f"按已验证证据数、确定性检查通过数与置信度客观比较（winner={winner}）",
        }
