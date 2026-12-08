"""Dynamic local CLI model & reasoning-effort catalog discovery and anti-downgrade checks.

Reads real local catalogs without invoking any LLM inference:
- Codex: ``$CODEX_HOME/models_cache.json`` (fallback ``~/.codex/models_cache.json``)
- Antigravity: ``agy models`` (only when a real ``agy`` binary is present or explicitly enabled)
- DSH: built-in DeepSeek Flash and providers from the active profile and DSH home
- Claude: static fallback unless explicitly configured

Results are cached with a short TTL and can be force-refreshed from the dashboard or API.
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import threading
import time
import urllib.request
from typing import Any

from .adapters import dsh_home
from .proc import run_quiet

EFFORT_ORDER = ("low", "medium", "high", "xhigh", "max", "ultra")
_EFFORT_RANK = {name: idx for idx, name in enumerate(EFFORT_ORDER)}
_EFFORT_SUFFIX_RE = re.compile(r"-(low|medium|high|xhigh|max|ultra)$", re.IGNORECASE)
_DEFAULT_TTL_SECONDS = 60.0

_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}


def clear_catalog_cache() -> None:
    with _CACHE_LOCK:
        _CACHE.clear()


def _sort_efforts(values: list[str] | set[str] | tuple[str, ...]) -> list[str]:
    cleaned = [str(v).strip().lower() for v in values if isinstance(v, str) and str(v).strip()]
    unique = list(dict.fromkeys(cleaned))
    unique.sort(key=lambda item: (_EFFORT_RANK.get(item, 99), item))
    return unique


def _split_agy_slug(slug: str) -> tuple[str, str | None]:
    raw = str(slug or "").strip()
    match = _EFFORT_SUFFIX_RE.search(raw)
    if not match:
        return raw, None
    return raw[: match.start()], match.group(1).lower()


def _cache_key(config: dict[str, Any]) -> str:
    codex_cfg = config.get("codex") or {}
    agy_cfg = config.get("antigravity") or {}
    dsh_cfg = config.get("dsh") or {}
    routes_sig = sorted(
        (str(name), str(r.get("adapter") or ""), str(r.get("model") or ""))
        for name, r in (config.get("routes") or {}).items()
        if isinstance(r, dict)
    )
    return json.dumps(
        {
            "codex_home": codex_cfg.get("home") or os.environ.get("CODEX_HOME") or "",
            "agy_bin": agy_cfg.get("bin") or "",
            "agy_probe": bool(agy_cfg.get("probe_models", False)),
            "dsh_home": str(dsh_home(dsh_cfg)),
            "dsh_profile": dsh_cfg.get("profile") or "headless",
            "routes": routes_sig,
            "disabled": os.environ.get("MULTI_HUB_DISABLE_LIVE_CATALOG") or "",
        },
        sort_keys=True,
    )


def _probe_codex_catalog(config: dict[str, Any]) -> dict[str, Any]:
    codex_cfg = config.get("codex") or {}
    explicit_home = codex_cfg.get("home")
    if os.environ.get("MULTI_HUB_DISABLE_LIVE_CATALOG") == "1" and not explicit_home:
        return {"adapter": "codex", "calibrated": False, "source": "disabled", "models": {}, "error": None}
    home_raw = explicit_home or os.environ.get("CODEX_HOME")
    codex_home = pathlib.Path(home_raw).expanduser() if home_raw else (pathlib.Path.home() / ".codex")
    cache_file = codex_home / "models_cache.json"
    if not cache_file.is_file():
        return {"adapter": "codex", "calibrated": False, "source": str(cache_file), "models": {}, "error": None}
    try:
        raw = json.loads(cache_file.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        return {"adapter": "codex", "calibrated": False, "source": str(cache_file), "models": {}, "error": str(exc)}
    entries = raw.get("models") if isinstance(raw, dict) else None
    if not isinstance(entries, list):
        return {"adapter": "codex", "calibrated": False, "source": str(cache_file), "models": {}, "error": "invalid models_cache.json"}

    models: dict[str, dict[str, Any]] = {}
    for item in entries:
        if not isinstance(item, dict):
            continue
        slug = str(item.get("slug") or "").strip()
        if not slug or item.get("visibility") == "hide":
            continue
        levels = item.get("supported_reasoning_levels") or []
        efforts = _sort_efforts(
            [
                (lv.get("effort") if isinstance(lv, dict) else lv)
                for lv in levels
                if isinstance(lv, (dict, str))
            ]
        )
        raw_default = item.get("default_reasoning_level")
        if isinstance(raw_default, str):
            raw_default = raw_default.strip().lower() or None
        else:
            raw_default = None
        if "high" in efforts:
            default_effort = "high"
        elif raw_default and (not efforts or raw_default in efforts):
            default_effort = raw_default
        else:
            default_effort = efforts[-1] if efforts else None
        models[slug] = {
            "slug": slug,
            "base_model": slug,
            "display_name": str(item.get("display_name") or slug),
            "efforts": efforts,
            "default_effort": default_effort,
            "provider": "codex-local",
            "adapter": "codex",
        }
    return {
        "adapter": "codex",
        "calibrated": bool(models),
        "source": str(cache_file),
        "models": models,
        "error": None,
    }


def _should_probe_agy_binary(agy_bin: str | None, agy_cfg: dict[str, Any]) -> bool:
    if not agy_bin:
        return False
    if agy_cfg.get("probe_models") is True:
        return True
    if agy_cfg.get("probe_models") is False:
        return False
    if os.environ.get("MULTI_HUB_DISABLE_LIVE_CATALOG") == "1":
        return False
    # Avoid executing synthetic test stubs like fake_agy.cmd during catalog discovery.
    path = pathlib.Path(agy_bin)
    return path.stem.lower() == "agy" and path.suffix.lower() in {"", ".exe"}


def _probe_antigravity_catalog(config: dict[str, Any]) -> dict[str, Any]:
    from .antigravity_adapter import _resolve_agy_binary

    agy_cfg = dict(config.get("antigravity") or {})
    agy_bin = _resolve_agy_binary(agy_cfg)
    if not _should_probe_agy_binary(agy_bin, agy_cfg):
        return {"adapter": "antigravity", "calibrated": False, "source": agy_bin, "models": {}, "aliases": {}, "error": None}

    env = dict(os.environ)
    for var in ("ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_PROJECT_ID"):
        env.pop(var, None)
    if os.name == "nt":
        for scheme, proxy in urllib.request.getproxies_registry().items():
            if scheme in {"http", "https"}:
                env.setdefault(f"{scheme.upper()}_PROXY", proxy)
        existing = env.get("NO_PROXY") or env.get("no_proxy") or ""
        env["NO_PROXY"] = ",".join(filter(None, (existing, "localhost", "127.0.0.1", "::1")))

    try:
        proc = run_quiet(
            [str(agy_bin), "models"],
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
        )
    except Exception as exc:
        return {"adapter": "antigravity", "calibrated": False, "source": agy_bin, "models": {}, "aliases": {}, "error": str(exc)}

    if proc.returncode != 0:
        return {
            "adapter": "antigravity",
            "calibrated": False,
            "source": agy_bin,
            "models": {},
            "aliases": {},
            "error": f"agy models exited with code {proc.returncode}",
        }

    grouped: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}
    for raw_line in (proc.stdout or "").splitlines():
        line = raw_line.strip()
        if not line or "\t" not in line:
            continue
        slug, _, display = line.partition("\t")
        slug = slug.strip()
        display = display.strip() or slug
        if not slug or " " in slug:
            continue
        base, eff = _split_agy_slug(slug)
        if base not in grouped:
            clean_name = re.sub(r"\s*\((Low|Medium|High|XHigh|Max|Ultra)\)\s*$", "", display, flags=re.IGNORECASE).strip()
            grouped[base] = {
                "slug": base,
                "base_model": base,
                "display_name": clean_name or base,
                "efforts": [],
                "variants": {},
                "provider": "antigravity",
                "adapter": "antigravity",
            }
        entry = grouped[base]
        if eff:
            if eff not in entry["efforts"]:
                entry["efforts"].append(eff)
            entry["variants"][eff] = slug
            aliases[slug] = base
        else:
            entry["variants"][""] = slug
            aliases[slug] = base

    for entry in grouped.values():
        entry["efforts"] = _sort_efforts(entry["efforts"])
        efforts = entry["efforts"]
        if "high" in efforts:
            entry["default_effort"] = "high"
            entry["default_slug"] = entry["variants"].get("high") or entry["slug"]
        elif efforts:
            entry["default_effort"] = efforts[-1]
            entry["default_slug"] = entry["variants"].get(efforts[-1]) or entry["slug"]
        else:
            entry["default_effort"] = None
            entry["default_slug"] = entry["variants"].get("") or entry["slug"]

    return {
        "adapter": "antigravity",
        "calibrated": bool(grouped),
        "source": agy_bin,
        "models": grouped,
        "aliases": aliases,
        "error": None,
    }


def _dsh_patch_providers(rows: Any):
    """Read provider declarations from the two supported DSH patch formats."""
    if not isinstance(rows, list):
        return
    for row in rows:
        if not isinstance(row, dict):
            continue
        settings = row.get("config")
        if isinstance(settings, dict):
            providers = settings.get("providers")
            if row.get("id") == "llm-pi-ai" and isinstance(providers, dict):
                yield from providers.items()
            if row.get("name") == "@deepseek-ai/dsh-llm-pi-ai/provider" and settings.get("provider"):
                yield settings["provider"], settings
        yield from _dsh_patch_providers(row.get("insert"))


def _probe_dsh_catalog(config: dict[str, Any]) -> dict[str, Any]:
    models = {
        "deepseek-flash": {
            "slug": "deepseek-flash", "base_model": "deepseek-flash", "display_name": "DeepSeek Flash",
            "efforts": ["low", "high", "max"], "default_effort": "high",
            "provider": "deepseek-official", "adapter": "dsh",
        }
    }
    settings = config.get("dsh") or {}
    home = dsh_home(settings)
    profile = str(settings.get("profile") or "headless")
    candidates = (home / "profiles" / profile / "cordis.patch.yml", home / "cordis.patch.yml")
    sources = []
    errors = []
    providers = {}
    if os.environ.get("MULTI_HUB_DISABLE_LIVE_CATALOG") != "1":
        for patch_file in candidates:
            if not patch_file.is_file():
                continue
            try:
                import yaml

                document = yaml.safe_load(patch_file.read_text(encoding="utf-8-sig"))
                providers.update(_dsh_patch_providers(document))
                sources.append(str(patch_file))
            except ImportError:
                errors.append("Install PyYAML to read DSH provider patches")
                break
            except (OSError, UnicodeError, yaml.YAMLError):
                errors.append(f"Could not read DSH provider patch: {patch_file}")
    for provider, definition in providers.items():
        if not isinstance(provider, str) or not isinstance(definition, dict):
            continue
        key = definition.get("apiKeyEnv")
        for model in definition.get("models") or []:
            if not isinstance(model, dict) or not isinstance(model.get("id"), str):
                continue
            model_id = model["id"].strip()
            if not model_id:
                continue
            efforts_map = model.get("reasoningEfforts")
            efforts = _sort_efforts(list(efforts_map)) if isinstance(efforts_map, dict) else []
            models[f"{provider}/{model_id}"] = {
                "slug": model_id, "base_model": model_id, "display_name": str(model.get("name") or model_id),
                "efforts": efforts, "default_effort": "high" if "high" in efforts else (efforts[-1] if efforts else None),
                "provider": provider, "adapter": "dsh",
                "api_key_env": key if isinstance(key, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) else None,
            }
    return {"adapter": "dsh", "calibrated": True, "source": ", ".join(sources) or "builtin",
            "models": models, "error": "; ".join(errors) or None}


def _probe_claude_catalog(_config: dict[str, Any]) -> dict[str, Any]:
    return {
        "adapter": "claude",
        "calibrated": False,
        "source": "static",
        "models": {},
        "error": None,
    }


def discover_catalog(config: dict[str, Any], *, force_refresh: bool = False) -> dict[str, Any]:
    """Return cached or freshly probed local model catalog for all adapters."""
    ttl = float(config.get("catalog_ttl_seconds") or _DEFAULT_TTL_SECONDS)
    key = _cache_key(config)
    now = time.monotonic()
    if not force_refresh:
        with _CACHE_LOCK:
            cached = _CACHE.get(key)
            if cached and (now - cached[0]) < ttl:
                return cached[1]

    adapters = {
        "codex": _probe_codex_catalog(config),
        "antigravity": _probe_antigravity_catalog(config),
        "dsh": _probe_dsh_catalog(config),
        "claude": _probe_claude_catalog(config),
    }

    # Build deduplicated list of dynamic routes for models not already named in config["routes"].
    preset_pairs: set[tuple[str, str, str]] = set()
    for route in (config.get("routes") or {}).values():
        if not isinstance(route, dict):
            continue
        adp = str(route.get("adapter") or "")
        mdl = str(route.get("model") or "")
        if not adp or not mdl or mdl == "default":
            continue
        provider = str(route.get("provider") or "") if adp == "dsh" else ""
        if adp == "antigravity":
            base, _ = _split_agy_slug(mdl)
            preset_pairs.add((adp, provider, base))
        preset_pairs.add((adp, provider, mdl))

    dynamic_routes: list[dict[str, Any]] = []
    for adp_name in ("codex", "antigravity", "dsh"):
        info = adapters[adp_name]
        if not info.get("calibrated"):
            continue
        for slug, entry in (info.get("models") or {}).items():
            provider = entry["provider"] if adp_name == "dsh" else ""
            if (adp_name, provider, entry["slug"]) in preset_pairs:
                continue
            route_id = f"catalog:{adp_name}:{slug}"
            dynamic_routes.append(
                {
                    "route_name": route_id,
                    "adapter": adp_name,
                    "provider": entry["provider"],
                    "model": entry.get("default_slug") or entry["slug"],
                    "base_model": entry["slug"],
                    "display_name": entry.get("display_name") or slug,
                    "efforts": list(entry.get("efforts") or []),
                    "default_effort": entry.get("default_effort"),
                    "calibrated": True,
                }
            )

    result = {
        "adapters": adapters,
        "calibrated": {name: bool(info.get("calibrated")) for name, info in adapters.items()},
        "dynamic_routes": dynamic_routes,
        "refreshed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with _CACHE_LOCK:
        _CACHE[key] = (time.monotonic(), result)
    return result


def lookup_catalog_model(
    config: dict[str, Any],
    adapter: str,
    model: str,
    *,
    catalog: dict[str, Any] | None = None,
    provider: str | None = None,
) -> tuple[dict[str, Any] | None, bool]:
    """Look up (entry, adapter_is_calibrated) for an (adapter, model) pair."""
    cat = catalog if catalog is not None else discover_catalog(config)
    info = (cat.get("adapters") or {}).get(str(adapter or ""))
    if not info:
        return None, False
    calibrated = bool(info.get("calibrated"))
    models = info.get("models") or {}
    raw = str(model or "").strip()
    if adapter == "dsh" and provider and f"{provider}/{raw}" in models:
        return models[f"{provider}/{raw}"], calibrated
    if raw in models and (not provider or models[raw].get("provider") == provider):
        return models[raw], calibrated
    if adapter == "dsh" and not provider:
        matches = [entry for entry in models.values() if entry["slug"] == raw]
        if len(matches) == 1:
            return matches[0], calibrated
    if adapter == "antigravity":
        aliases = info.get("aliases") or {}
        base = aliases.get(raw) or _split_agy_slug(raw)[0]
        if base in models:
            return models[base], calibrated
    return None, calibrated


def static_reasoning_choices(route: dict[str, Any]) -> list[str]:
    if "reasoning_options" in route:
        return list(route["reasoning_options"])
    if route.get("provider") == "deepseek-official":
        return ["low", "high", "max"]
    if route.get("adapter") == "antigravity":
        model_l = str(route.get("model") or "").lower()
        if "gemini-4-neon" in model_l or "gemini-4-hydrogen" in model_l:
            return ["low", "medium", "high", "xhigh"]
        return ["low", "medium", "high", "xhigh", "max"]
    if route.get("adapter") in {"codex", "claude"}:
        return ["low", "medium", "high", "xhigh", "max"]
    return []


def catalog_reasoning_choices(
    config: dict[str, Any],
    route: dict[str, Any],
    *,
    catalog: dict[str, Any] | None = None,
) -> tuple[list[str], bool]:
    """Return ``(efforts, calibrated)`` for a route, calibrating against local CLI catalog."""
    if not isinstance(route, dict):
        return [], False
    if "reasoning_options" in route:
        return list(route["reasoning_options"]), True
    adapter = str(route.get("adapter") or "")
    model = str(route.get("model") or "")
    if adapter == "mock" or not model or model == "default":
        return static_reasoning_choices(route), False
    entry, calibrated = lookup_catalog_model(config, adapter, model, catalog=catalog, provider=route.get("provider") if adapter == "dsh" else None)
    if calibrated and entry is not None:
        return list(entry.get("efforts") or []), True
    return static_reasoning_choices(route), False


def resolve_dynamic_route(
    config: dict[str, Any],
    route_name: str,
    *,
    catalog: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Resolve a dynamic ``catalog:<adapter>:<slug>`` identifier into a route dict."""
    if not isinstance(route_name, str) or not route_name.startswith("catalog:"):
        return None
    parts = route_name.split(":", 2)
    if len(parts) != 3 or not parts[1] or not parts[2]:
        return None
    adapter, slug = parts[1].strip(), parts[2].strip()
    entry, calibrated = lookup_catalog_model(config, adapter, slug, catalog=catalog)
    if entry is None:
        if calibrated:
            return None
        # Offline fallback only if adapter is known and non-empty slug.
        provider_map = {"codex": "codex-local", "antigravity": "antigravity", "dsh": "deepseek-official", "claude": "claude-local"}
        if adapter not in provider_map:
            return None
        return {
            "adapter": adapter,
            "provider": provider_map[adapter],
            "model": slug,
            "reasoning": "high",
            "windows_proxy": adapter in {"codex", "antigravity", "claude"},
            **({"backend": "cli"} if adapter == "antigravity" else {}),
            "route_name": route_name,
            "dynamic": True,
            "calibrated": False,
        }
    return {
        "adapter": adapter,
        "provider": entry["provider"],
        "model": entry.get("default_slug") or entry["slug"],
        "base_model": entry["slug"],
        "reasoning": entry.get("default_effort"),
        "windows_proxy": adapter in {"codex", "antigravity", "claude"},
        **({"backend": "cli"} if adapter == "antigravity" else {}),
        **({"credential_source": "dsh", "sub_executor": "direct"} if adapter == "dsh" else {}),
        **({"api_key_env": entry["api_key_env"]} if entry.get("api_key_env") else {}),
        "route_name": route_name,
        "dynamic": True,
        "calibrated": True,
    }


def check_effective_model(
    requested_route: dict[str, Any],
    actual_model: str | None,
    actual_effort: str | None = None,
) -> dict[str, Any] | None:
    """Compare requested route vs CLI-reported effective model/effort; return mismatch details or None."""
    if not actual_model and not actual_effort:
        return None
    adapter = str((requested_route or {}).get("adapter") or "")
    req_model = str((requested_route or {}).get("model") or "").strip()
    req_effort = str((requested_route or {}).get("reasoning") or "").strip().lower() or None
    act_model = str(actual_model or "").strip() or None
    act_effort = str(actual_effort or "").strip().lower() or None

    if not req_model or req_model == "default":
        # User explicitly asked for CLI default; only check explicit effort mismatch if both reported.
        if req_effort and act_effort and req_effort != act_effort:
            return {
                "requested_model": req_model or "default",
                "actual_model": act_model,
                "requested_effort": req_effort,
                "actual_effort": act_effort,
                "reason": f"推理档不一致：请求 {req_effort}，实际生效 {act_effort}",
            }
        return None

    if adapter == "antigravity":
        from .antigravity_adapter import _resolve_agy_model_and_effort

        expected_slug, expected_eff = _resolve_agy_model_and_effort(req_model, req_effort)
        exp_base, exp_slug_eff = _split_agy_slug(expected_slug or req_model)
        exp_eff = expected_eff or exp_slug_eff
        if act_model:
            act_base, act_slug_eff = _split_agy_slug(act_model)
            if act_base.lower() != exp_base.lower():
                return {
                    "requested_model": expected_slug or req_model,
                    "actual_model": act_model,
                    "requested_effort": exp_eff,
                    "actual_effort": act_slug_eff or act_effort,
                    "reason": f"模型不一致：请求 {expected_slug or req_model}，实际生效 {act_model}",
                }
            if act_slug_eff and act_effort and act_slug_eff != act_effort:
                return {
                    "requested_model": expected_slug or req_model,
                    "actual_model": act_model,
                    "requested_effort": exp_eff,
                    "actual_effort": act_slug_eff,
                    "reason": f"推理档冲突：回执模型 {act_model} ({act_slug_eff}) 与上报档位 {act_effort} 不一致",
                }
            eff_actual = act_slug_eff or act_effort
            if exp_eff and eff_actual and exp_eff != eff_actual:
                return {
                    "requested_model": expected_slug or req_model,
                    "actual_model": act_model,
                    "requested_effort": exp_eff,
                    "actual_effort": eff_actual,
                    "reason": f"推理档不一致：请求 {exp_eff}，实际生效 {eff_actual}",
                }
        elif exp_eff and act_effort and exp_eff != act_effort:
            return {
                "requested_model": expected_slug or req_model,
                "actual_model": None,
                "requested_effort": exp_eff,
                "actual_effort": act_effort,
                "reason": f"推理档不一致：请求 {exp_eff}，实际生效 {act_effort}",
            }
        return None

    if act_model and act_model.lower() != req_model.lower():
        return {
            "requested_model": req_model,
            "actual_model": act_model,
            "requested_effort": req_effort,
            "actual_effort": act_effort,
            "reason": f"模型不一致：请求 {req_model}，实际生效 {act_model}",
        }
    if req_effort and act_effort and req_effort != act_effort:
        return {
            "requested_model": req_model,
            "actual_model": act_model,
            "requested_effort": req_effort,
            "actual_effort": act_effort,
            "reason": f"推理档不一致：请求 {req_effort}，实际生效 {act_effort}",
        }
    return None
