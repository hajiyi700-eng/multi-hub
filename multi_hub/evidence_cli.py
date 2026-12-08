"""Local read-only CLI for synchronous within-turn evidence and proposal lookup.

Reads only the seat-scoped, blind-masked snapshot written by the platform at
``<hub_workdir>/.multi_hub_context/index.json``. Never opens SQLite or accesses
peer workspaces, and strictly bounds output to <= 4,000 characters.

Usage:
    python -B -m multi_hub.evidence_cli --index .multi_hub_context/index.json search "<query>" [--limit 5]
    python -B -m multi_hub.evidence_cli --index .multi_hub_context/index.json visit <id> [--max-chars 2400]
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any

MAX_OUTPUT_CHARS = 4000
_TOKEN_RE = re.compile(r"[A-Za-z0-9_.-]+|[\u4e00-\u9fff]")


def _query_terms(query: str) -> list[str]:
    q = (query or "").strip().lower()
    if not q or q == "*":
        return []
    raw_tokens = _TOKEN_RE.findall(q)
    terms: list[str] = []
    cjk_run: list[str] = []
    for tok in raw_tokens:
        if len(tok) == 1 and "\u4e00" <= tok <= "\u9fff":
            cjk_run.append(tok)
            terms.append(tok)
        else:
            if len(cjk_run) >= 2:
                for i in range(len(cjk_run) - 1):
                    terms.append(cjk_run[i] + cjk_run[i + 1])
            cjk_run = []
            terms.append(tok)
    if len(cjk_run) >= 2:
        for i in range(len(cjk_run) - 1):
            terms.append(cjk_run[i] + cjk_run[i + 1])
    if q not in terms:
        terms.append(q)
    return list(dict.fromkeys(terms))


def _searchable_blob(entry: dict[str, Any]) -> str:
    parts = [
        str(entry.get("id") or ""),
        str(entry.get("ref") or ""),
        str(entry.get("title") or ""),
        str(entry.get("summary") or ""),
        str(entry.get("approach") or ""),
        str(entry.get("conditions") or ""),
        str(entry.get("verification") or ""),
        " ".join(str(x) for x in (entry.get("numbers") or [])),
        " ".join(str(x) for x in (entry.get("assumptions") or [])),
        str(entry.get("excerpt") or "")[:600],
    ]
    return " ".join(parts).lower()


def _bounded_json(payload: dict[str, Any]) -> str:
    rendered = json.dumps(payload, ensure_ascii=False, indent=2)
    if len(rendered) <= MAX_OUTPUT_CHARS:
        return rendered
    compact = json.dumps(payload, ensure_ascii=False)
    if len(compact) <= MAX_OUTPUT_CHARS:
        return compact
    return compact[: MAX_OUTPUT_CHARS - 24] + '..."truncated":true}'


def load_snapshot(index_path: pathlib.Path) -> dict[str, Any]:
    if not index_path.is_file():
        raise FileNotFoundError(f"snapshot index not found: {index_path}")
    data = json.loads(index_path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("snapshot index root must be a JSON object")
    return data


def search_snapshot(snapshot: dict[str, Any], query: str, *, limit: int = 5) -> dict[str, Any]:
    cap = max(1, min(int(limit or 5), 8))
    terms = _query_terms(query)
    entries: list[dict[str, Any]] = [
        *(snapshot.get("evidence") or []),
        *(snapshot.get("proposals") or []),
    ]
    scored: list[tuple[tuple[int, int, int], dict[str, Any]]] = []
    for idx, entry in enumerate(entries):
        if not isinstance(entry, dict):
            continue
        blob = _searchable_blob(entry)
        hits = sum(1 for t in terms if t in blob) if terms else 1
        if terms and hits == 0:
            continue
        verified_bonus = 3 if entry.get("status") == "verified" else 0
        cites = min(int(entry.get("citation_count") or 0), 20)
        score = hits * 10 + verified_bonus + cites * 2
        scored.append(((score, cites, -idx), entry))

    scored.sort(key=lambda pair: pair[0], reverse=True)
    results: list[dict[str, Any]] = []
    for _rank, entry in scored[:cap]:
        brief = str(entry.get("summary") or entry.get("title") or entry.get("approach") or "")[:200]
        if entry.get("type") == "proposal" and entry.get("approach"):
            brief = f"{entry.get('title') or ''}：{str(entry.get('approach'))[:160]}".strip("：")[:200]
        results.append(
            {
                "id": entry.get("ref") or entry.get("id"),
                "type": entry.get("type") or "item",
                "status": entry.get("status"),
                "citation_count": int(entry.get("citation_count") or 0),
                "summary": brief,
            }
        )
    return {"query": query, "count": len(results), "results": results}


def visit_snapshot(snapshot: dict[str, Any], target_id: str, *, max_chars: int = 2400) -> dict[str, Any]:
    clip = max(200, min(int(max_chars or 2400), 3400))
    needle = (target_id or "").strip()
    if not needle:
        return {"found": False, "error": "empty id"}

    norm = needle.replace(" v", "@")
    entries: list[dict[str, Any]] = [
        *(snapshot.get("evidence") or []),
        *(snapshot.get("proposals") or []),
    ]
    exact_matches: list[dict[str, Any]] = []
    base_matches: list[dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        eid = str(entry.get("id") or "")
        eref = str(entry.get("ref") or "")
        if norm in {eid, eref}:
            exact_matches.append(entry)
        elif eid == norm.split("@", 1)[0]:
            base_matches.append(entry)

    chosen: dict[str, Any] | None = None
    if exact_matches:
        chosen = max(exact_matches, key=lambda e: int(e.get("version") or 0))
    elif base_matches:
        chosen = max(base_matches, key=lambda e: int(e.get("version") or 0))

    if chosen is None:
        return {"found": False, "id": target_id, "error": f"item {target_id!r} not found in authorized snapshot"}

    item_out: dict[str, Any] = {
        "found": True,
        "id": chosen.get("id"),
        "ref": chosen.get("ref") or chosen.get("id"),
        "type": chosen.get("type"),
        "version": chosen.get("version"),
        "status": chosen.get("status"),
        "citation_count": int(chosen.get("citation_count") or 0),
    }
    for field in ("title", "summary", "conditions", "numbers", "target", "target_version", "assumptions", "verification", "evidence_ids"):
        val = chosen.get(field)
        if val not in (None, "", []):
            item_out[field] = val
    body_text = str(chosen.get("excerpt") or chosen.get("approach") or "")
    if body_text:
        item_out["excerpt"] = body_text[:clip]
    return item_out


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -B -m multi_hub.evidence_cli")
    parser.add_argument(
        "--index",
        default=".multi_hub_context/index.json",
        help="Path to the seat's read-only .multi_hub_context/index.json snapshot",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_search = sub.add_parser("search", help="Search authorized evidence and candidate proposals")
    p_search.add_argument("query", help="Search keywords (or '*' to list top cited/verified items)")
    p_search.add_argument("--limit", type=int, default=5)

    p_visit = sub.add_parser("visit", help="Inspect full bounded details of one evidence or proposal ID")
    p_visit.add_argument("target_id", help="Evidence ID (ev-xxxx) or candidate ID (cand-xxxxxx[@v])")
    p_visit.add_argument("--max-chars", type=int, default=2400)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    index_path = pathlib.Path(args.index)
    try:
        snapshot = load_snapshot(index_path)
        if args.subcommand == "search":
            payload = search_snapshot(snapshot, args.query, limit=args.limit)
        else:
            payload = visit_snapshot(snapshot, args.target_id, max_chars=args.max_chars)
    except Exception as exc:
        sys.stdout.write(_bounded_json({"ok": False, "error": str(exc)}) + "\n")
        return 1
    sys.stdout.write(_bounded_json(payload) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
