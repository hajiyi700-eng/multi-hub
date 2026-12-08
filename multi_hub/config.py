"""Configuration loading, defaults and route resolution.

One JSON document drives a deployment. `routes` name a concrete
(adapter, provider, model, reasoning) tuple; `profiles` map the three roles
(hub / sub / checker) onto route names. Keeping those two layers apart means a
run records the exact route it used, not just a profile label.
"""

from __future__ import annotations

import copy
import json
import os
import pathlib
from typing import Any, Sequence

# Roles a profile must answer for.
ROLES = ("hub", "sub", "checker")

PROVIDER_API_KEY_ENV = {
    "deepseek-official": ("DEEPSEEK_API_KEY",),
    "radeon-cloud": ("RADEON_CLOUD_API_KEY",),
    "bailian": ("DASHSCOPE_API_KEY",),
    "dashscope": ("DASHSCOPE_API_KEY",),
    "codex-local": ("OPENAI_API_KEY",),
    "claude-local": ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"),
    "antigravity": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
}
KNOWN_PROVIDER_API_KEYS = frozenset(key for keys in PROVIDER_API_KEY_ENV.values() for key in keys)


def allowed_api_key_envs(route: dict[str, Any], configured_keys: Sequence[str] = ()) -> set[str]:
    explicit = route.get("api_key_env")
    if explicit is not None:
        names = (explicit,) if isinstance(explicit, str) else explicit
    else:
        provider = str(route.get("provider") or "").strip().lower()
        for prefix, keys in PROVIDER_API_KEY_ENV.items():
            if provider == prefix or provider.startswith(prefix + "-"):
                return set(keys)
        names = configured_keys
    clean = {name.strip() for name in names if name.strip()}
    return {name.upper() for name in clean} if os.name == "nt" else clean


DEFAULT_CONFIG: dict[str, Any] = {
    "version": 1,
    "data_dir": "data",
    "http": {"host": "127.0.0.1", "port": 8787},
    "defaults": {
        "hubs": ["A", "B", "C"],
        "hub_timeout_seconds": 240,
        "turn_timeout_seconds": 240,
        "first_draft_deadline_seconds": 90,
        "max_hub_rounds": 4,
        "max_messages_per_turn": 8,
        "max_plan_versions": 3,
        "max_format_retries": 2,
        "stall_seconds": 900,
        "budget_max_total_tokens": None,
        "verify_timeout_seconds": 120,
        "execution_wait_seconds": 1800,
        "execution_max_tool_calls": 40,
        "idle_warning_seconds": 300,
        "adaptive_silence_seconds": 600,
        "adaptive_no_progress_rounds": 3,
        "adaptive_max_hub_rounds": 12,
        "adaptive_max_tool_calls": 120,
        "adaptive_turn_timeout_seconds": 1800,
        "budget_warn_ratio": 0.70,
        "budget_soft_pause_ratio": 0.90,
        "repeat_tool_warning": 3,
    },
    "routes": {
        "mock": {
            "adapter": "mock",
            "provider": "mock",
            "model": "mock-flash",
            "reasoning": None,
        },
        "official-flash": {
            "adapter": "dsh",
            "provider": "deepseek-official",
            "model": "deepseek-flash",
            "reasoning": "high",
            "sub_executor": "adms",
        },
        "official-flash-high": {
            "adapter": "dsh",
            "provider": "deepseek-official",
            "model": "deepseek-flash",
            "reasoning": "high",
            "sub_executor": "adms",
        },
        "official-flash-max": {
            "adapter": "dsh",
            "provider": "deepseek-official",
            "model": "deepseek-flash",
            "reasoning": "max",
        },
        "radeon-flash": {
            "adapter": "dsh",
            "provider": "radeon-cloud",
            "model": "DeepSeek-V4.1-Flash",
            "reasoning": None,
        },
        "codex-local": {"adapter": "codex", "provider": "codex-local", "model": "default", "windows_proxy": True},
        "codex-astra": {"adapter": "codex", "provider": "codex-local", "model": "gpt-6.2-astra", "windows_proxy": True},
        "codex-sol": {
            "adapter": "codex",
            "provider": "codex-local",
            "model": "gpt-6.2-sol",
            "reasoning": "high",
            "sub_executor": "adms",
            "windows_proxy": True,
        },
        "claude-local": {"adapter": "claude", "provider": "claude-local", "model": "default", "windows_proxy": True},
        "claude-deepseek": {
            "adapter": "claude", "provider": "deepseek-official", "model": "deepseek-flash",
            "base_url": "https://api.deepseek.com/anthropic", "api_key_env": "DEEPSEEK_API_KEY",
            "windows_proxy": True,
        },
        "antigravity-local": {
            "adapter": "antigravity",
            "provider": "antigravity",
            "model": "default",
            "backend": "auto",
            "windows_proxy": True,
            "reasoning": None,
        },
        "antigravity-hydrogen": {
            "adapter": "antigravity",
            "provider": "antigravity",
            "model": "gemini-4-hydrogen-high",
            "backend": "cli",
            "windows_proxy": True,
            "reasoning": "high",
            "sub_executor": "adms",
        },
        "antigravity-neon": {
            "adapter": "antigravity",
            "provider": "antigravity",
            "model": "gemini-4-neon-high",
            "backend": "cli",
            "windows_proxy": True,
            "reasoning": "high",
        },
        "antigravity-carbon": {
            "adapter": "antigravity",
            "provider": "antigravity",
            "model": "gemini-4-carbon-high",
            "backend": "cli",
            "windows_proxy": True,
            "reasoning": "high",
        },
    },
    "profiles": {
        "mock": {"hub": "mock", "sub": "mock", "checker": "mock"},
        "official": {
            "hub": "official-flash",
            "sub": "official-flash",
            "checker": "official-flash-max",
        },
        "radeon": {
            "hub": "radeon-flash",
            "sub": "radeon-flash",
            "checker": "radeon-flash",
        },
        "hybrid": {
            "hub": "official-flash", "sub": "official-flash", "checker": "official-flash-max",
            "seats": {"A": "codex-local", "B": "claude-local", "C": "official-flash"},
        },
        "hybrid-agy": {
            "hub": "official-flash", "sub": "official-flash", "checker": "official-flash-max",
            "seats": {"A": "codex-local", "B": "claude-local", "C": "antigravity-local", "D": "official-flash"},
        },
    },
    "tooling": {
        # Project-level DSH tools/permissions, shared by hubs and executors
        # (plan section 4). "full" maps to danger-full-access, "workspace" to
        # workspace-write inside each seat's own directory. The reviewer is
        # always read-only regardless of this setting.
        "mode": "workspace",
        "hub_disable_tools": [],
        "declare": True,
    },
    "dsh": {
        "root": None,
        "home": None,
        "node": None,
        "bin": None,
        "profile": "headless",
        "hub_permission_mode": "read-only",
        # Disabled in the generated hub patch: a seat reasons over delivered
        # cards, so a shell / web / subagent surface only lengthens turns and
        # opens side work outside the approval gate.
        "hub_disable_tools": [
            "tool-bash",
            "tool-pwsh",
            "tool-web",
            "tool-workflow",
            "tool-subagent",
            "tool-subagent-fork",
        ],
        "api_key_env": ["DEEPSEEK_API_KEY", "DASHSCOPE_API_KEY", "RADEON_CLOUD_API_KEY"],
        "extra_env": {},
    },
    "antigravity": {
        "bin": None,
        "python": None,
        "backend": "auto",
        "cli_args": ["--input-format", "stream-json", "--output-format", "stream-json", "--disable-slash-commands"],
        "extra_env": {},
    },
    "adms": {
        "skill_dir": None,
        "python": None,
        "max_wait_seconds": 1800,
        # The old dispatcher lints subagent jobs against its own known Flash
        # routes even when adapter=mock. Mock jobs declare this route so the
        # lint passes; adapter=mock means no model call is made.
        "mock_route": {"provider": "deepseek-official", "model": "deepseek-flash"},
    },
    "review": {
        # Independent review input for the checker role (plan section 3.2).
        "enabled": True,
        "timeout_seconds": 240,
        "mock_verdict": None,
    },
    "verifiers": [],
    "pricing": {},
    "mock": {
        "scenario": None,
        "block_until": 0,
        "hub_delay_seconds": 0,
        "fail_hubs": {},
    },
}


class ConfigError(RuntimeError):
    """Raised for a configuration document that cannot support a run."""


def _deep_merge(base: dict, overlay: dict) -> dict:
    out = copy.deepcopy(base)
    for key, value in (overlay or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


def load_config(path: str | os.PathLike[str] | None) -> dict[str, Any]:
    """Load a config file over the built-in defaults."""
    if path is None:
        return copy.deepcopy(DEFAULT_CONFIG)
    resolved = pathlib.Path(path).expanduser()
    if not resolved.is_file():
        raise ConfigError(f"config file not found: {resolved}")
    try:
        raw = json.loads(resolved.read_text(encoding="utf-8-sig"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"config file is not valid JSON: {resolved}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError(f"config root must be a JSON object: {resolved}")
    config = _deep_merge(DEFAULT_CONFIG, raw)
    config["_config_path"] = str(resolved.resolve())
    config["_config_root"] = str(resolved.resolve().parent)
    return config



MODE_TO_DSH = {
    "full": "danger-full-access",
    "workspace": "workspace-write",
    "readonly": "read-only",
}


def resolve_tooling(config: dict[str, Any], *, role: str = "sub") -> dict[str, Any]:
    """Resolve the platform permissions for an executing role."""
    tooling = dict(config.get("tooling") or {})
    mode = str(tooling.get("mode") or "workspace").lower()
    if mode not in MODE_TO_DSH:
        raise ConfigError(
            f"tooling.mode {mode!r} must be one of {', '.join(sorted(MODE_TO_DSH))}"
        )
    if role == "hub":
        default = "workspace" if mode == "full" else mode
        mode = str(tooling.get("hub_mode") or default).lower()
        if mode not in MODE_TO_DSH:
            raise ConfigError(f"invalid tooling.hub_mode {mode!r}")
    elif role == "checker":
        mode = "readonly"
    disable = tooling.get("hub_disable_tools")
    if disable is None:
        # Backwards compatibility with the pre-parity config key.
        disable = (config.get("dsh") or {}).get("hub_disable_tools") or []
    return {
        "mode": mode,
        "dsh_permission_mode": MODE_TO_DSH[mode],
        "disable_tools": [str(item) for item in disable],
        "declare": bool(tooling.get("declare", True)),
    }

def resolve_data_dir(config: dict[str, Any]) -> pathlib.Path:
    """Resolve data_dir against the config file's own directory."""
    data_dir = pathlib.Path(str(config.get("data_dir") or "data")).expanduser()
    if not data_dir.is_absolute():
        base = pathlib.Path(config.get("_config_root") or os.getcwd())
        data_dir = base / data_dir
    return data_dir.resolve()


def resolve_route(
    config: dict[str, Any],
    route_name: str,
    *,
    catalog: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return a fully-described route record for a preset or dynamic catalog route name."""
    routes = config.get("routes") or {}
    if route_name in routes:
        route = dict(routes[route_name])
    elif isinstance(route_name, str) and route_name.startswith("catalog:"):
        from .model_catalog import resolve_dynamic_route

        dynamic = resolve_dynamic_route(config, route_name, catalog=catalog)
        if dynamic is None:
            raise ConfigError(f"unknown or unavailable catalog route {route_name!r}")
        route = dict(dynamic)
    else:
        raise ConfigError(
            f"unknown route {route_name!r}; known routes: {', '.join(sorted(routes)) or '(none)'}"
        )
    missing = [key for key in ("adapter", "provider", "model") if not route.get(key)]
    if missing:
        raise ConfigError(f"route {route_name!r} is missing {', '.join(missing)}")
    route.setdefault("reasoning", None)
    from .adapter_registry import get_adapter_spec

    if get_adapter_spec(route["adapter"]) is None:
        raise ConfigError(f"route {route_name!r} uses unsupported adapter {route['adapter']!r}")
    for key in ("provider_patch", "settings_file"):
        if route.get(key):
            route[key] = str((pathlib.Path(config.get("_config_root") or os.getcwd()) / route[key]).resolve())
    route["route_name"] = route_name
    return route


def validate_route_reasoning(
    config: dict[str, Any],
    route: dict[str, Any],
    *,
    catalog: dict[str, Any] | None = None,
    label: str | None = None,
) -> dict[str, Any]:
    """Validate a resolved route's reasoning effort against calibrated catalog or static rules."""
    from .model_catalog import catalog_reasoning_choices

    checked = dict(route)
    allowed, calibrated = catalog_reasoning_choices(config, checked, catalog=catalog)
    checked["calibrated"] = calibrated
    effort = checked.get("reasoning")
    if effort is not None and effort not in allowed:
        cal_hint = "（本机目录强校验）" if calibrated else "（未校准静态规则）"
        prefix = f"{label}: " if label else ""
        route_label = checked.get("route_name") or checked.get("model") or "route"
        raise ConfigError(
            f"{prefix}effort {effort!r} is unavailable on {route_label}{cal_hint}; "
            f"allowed: {', '.join(allowed) or '(none)'}"
        )
    return checked


def resolve_profile(config: dict[str, Any], profile_name: str) -> dict[str, dict[str, Any]]:
    """Map a profile name onto one resolved route per role."""
    from .model_catalog import discover_catalog

    profiles = config.get("profiles") or {}
    if profile_name not in profiles:
        raise ConfigError(
            f"unknown profile {profile_name!r}; known profiles: {', '.join(sorted(profiles)) or '(none)'}"
        )
    entry = profiles[profile_name] or {}
    catalog = discover_catalog(config)
    roles: dict[str, dict[str, Any]] = {}
    for role in ROLES:
        route_name = entry.get(role)
        if not route_name:
            raise ConfigError(f"profile {profile_name!r} does not define role {role!r}")
        roles[role] = validate_route_reasoning(
            config,
            resolve_route(config, route_name, catalog=catalog),
            catalog=catalog,
            label=f"profile {profile_name}.{role}",
        )
    from .adapter_registry import get_adapter_spec

    sub_spec = get_adapter_spec(roles["sub"]["adapter"])
    if sub_spec is None or not sub_spec.supports_sub:
        raise ConfigError(f"sub adapter {roles['sub']['adapter']!r} does not support sub-task execution")
    return roles


def reasoning_choices(
    route: dict,
    config: dict[str, Any] | None = None,
    *,
    catalog: dict[str, Any] | None = None,
) -> list[str]:
    if config is not None:
        from .model_catalog import catalog_reasoning_choices

        choices, _calibrated = catalog_reasoning_choices(config, route, catalog=catalog)
        return choices
    if "reasoning_options" in route:
        return list(route["reasoning_options"])
    if route.get("provider") == "deepseek-official":
        return ["low", "high", "max"]
    if route.get("adapter") in {"codex", "claude", "antigravity"}:
        return ["low", "medium", "high", "xhigh", "max"]
    return []


TASK_REVIEW_ROUTES = ("antigravity-neon", "codex-astra")


def resolve_task_review(config: dict, selection: str | dict | None) -> dict:
    from .model_catalog import discover_catalog

    settings = (config.get("review") or {}).get("pipeline") or {}
    if isinstance(selection, str):
        selection = {"route": selection}
    if selection is not None and not isinstance(selection, dict):
        raise ConfigError("review_route must be a route name or {route, reasoning}")
    selection = selection or {}
    name = selection.get("route") or settings.get("reviewer") or "antigravity-neon"
    if name not in TASK_REVIEW_ROUTES:
        raise ConfigError("审核模型仅支持 AGY Neon 和 Codex Astra")
    catalog = discover_catalog(config)
    reviewer = resolve_route(config, name, catalog=catalog)
    effort = selection.get("reasoning") or (settings.get("reasoning") if name == settings.get("reviewer") else None)
    reviewer["reasoning"] = effort or reviewer.get("reasoning") or "high"
    reviewer = validate_route_reasoning(config, reviewer, catalog=catalog, label="review_route")
    takeover = validate_route_reasoning(
        config,
        {**resolve_route(config, "codex-sol", catalog=catalog), "route_name": "codex-sol-xhigh", "reasoning": "xhigh"},
        catalog=catalog,
        label="review_takeover",
    )
    fallback = validate_route_reasoning(
        config,
        {**resolve_route(config, "antigravity-carbon", catalog=catalog), "reasoning": "high"},
        catalog=catalog,
        label="review_fallback",
    )
    return {
        "reviewer": reviewer,
        "takeover": takeover,
        "fallback": fallback,
        "primary_rounds": int(settings.get("primary_rounds") or 3),
        "short_circuit_failed_checks": bool(settings.get("short_circuit_failed_checks", True)),
        "escalate_on_capability_gap": bool(settings.get("escalate_on_capability_gap", True)),
    }


def resolve_seats(config: dict, profile_name: str, overrides: dict | None, hub_ids: list[str], default: dict) -> dict:
    from .model_catalog import discover_catalog

    configured = (config.get("profiles") or {}).get(profile_name, {}).get("seats") or {}
    if overrides is not None and not isinstance(overrides, dict):
        raise ConfigError("seat_routes must map seat IDs to route selections")
    selected = {**{seat: name for seat, name in configured.items() if seat in hub_ids}, **(overrides or {})}
    unknown = set(overrides or {}) - set(hub_ids)
    if unknown:
        raise ConfigError(f"route overrides name unknown seats: {', '.join(sorted(unknown))}")
    catalog = discover_catalog(config)
    resolved = {}
    for seat in hub_ids:
        if seat not in selected:
            resolved[seat] = validate_route_reasoning(config, default, catalog=catalog, label=f"seat {seat}")
            continue
        selection = selected[seat]
        if isinstance(selection, str):
            route = resolve_route(config, selection, catalog=catalog)
            resolved[seat] = validate_route_reasoning(config, route, catalog=catalog, label=f"seat {seat}")
            continue
        if isinstance(selection, dict) and isinstance(selection.get("route"), str):
            route_key = selection["route"]
        elif isinstance(selection, dict) and isinstance(selection.get("adapter"), str) and isinstance(selection.get("model"), str):
            route_key = f"catalog:{selection['adapter'].strip()}:{selection['model'].strip()}"
        else:
            raise ConfigError(f"seat {seat}: expected a route name or a route selection")
        route = resolve_route(config, route_key, catalog=catalog)
        effort = selection.get("reasoning")
        if effort is not None:
            route["reasoning"] = effort
        resolved[seat] = validate_route_reasoning(config, route, catalog=catalog, label=f"seat {seat}")
    return resolved


ADMS_SUB_ROUTE_SPECS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("official-flash-high", ("official-flash-high", "official-flash"), "DeepSeek Flash · DSH · high"),
    ("antigravity-hydrogen", ("antigravity-hydrogen",), "Gemini Hydrogen · 反重力 CLI · high"),
    ("codex-sol", ("codex-sol",), "Codex Sol · Codex CLI · high"),
)

_ADMS_BUILTIN_SUB_PAIRS = frozenset({
    ("deepseek-official", "deepseek-flash"),
    ("antigravity", "gemini-4-hydrogen-high"),
    ("antigravity", "gemini-4-hydrogen"),
    ("codex-local", "gpt-6.2-sol"),
})


def adms_sub_choices(config: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the curated ADMS sub-agent model routes configured on this hub."""
    routes = config.get("routes") or {}
    choices: list[dict[str, Any]] = []
    for idx, (_key, candidates, label) in enumerate(ADMS_SUB_ROUTE_SPECS):
        route_name = next((name for name in candidates if name in routes), None)
        if not route_name:
            continue
        route = routes[route_name]
        choices.append({
            "route": route_name,
            "label": label,
            "adapter": route.get("adapter"),
            "provider": route.get("provider"),
            "model": route.get("model"),
            "reasoning": route.get("reasoning") or "high",
            "sub_executor": "adms",
            "default": idx == 0,
        })
    return choices


def resolve_sub_route(
    config: dict[str, Any],
    profile_name: str,
    selection: str | dict[str, Any] | None,
    default_route: dict[str, Any],
) -> dict[str, Any]:
    """Resolve an optional run-level ADMS/sub route override (defaults to profile sub)."""
    from .model_catalog import discover_catalog

    catalog = discover_catalog(config)
    if selection is None:
        return validate_route_reasoning(config, default_route, catalog=catalog, label="sub_route")
    if isinstance(selection, str):
        route_name = selection.strip()
        if not route_name:
            return validate_route_reasoning(config, default_route, catalog=catalog, label="sub_route")
        effort = None
    elif isinstance(selection, dict) and isinstance(selection.get("route"), str):
        route_name = selection["route"].strip()
        if not route_name:
            return validate_route_reasoning(config, default_route, catalog=catalog, label="sub_route")
        effort = selection.get("reasoning")
    else:
        raise ConfigError("sub_route must be a route name or {route, reasoning} object")
    route = resolve_route(config, route_name, catalog=catalog)
    from .adapter_registry import get_adapter_spec

    spec = get_adapter_spec(route["adapter"])
    if spec is None or not spec.supports_sub:
        raise ConfigError(f"sub adapter {route['adapter']!r} does not support sub-task execution")
    if effort is not None:
        route["reasoning"] = effort
    if (
        route.get("sub_executor") == "adms"
        or (route.get("provider"), route.get("model")) in _ADMS_BUILTIN_SUB_PAIRS
    ):
        route["sub_executor"] = "adms"
        if effort is None and route.get("reasoning") is None:
            route["reasoning"] = "high"
    return validate_route_reasoning(config, route, catalog=catalog, label="sub_route")


def route_is_mock(route: dict[str, Any]) -> bool:
    return (route or {}).get("adapter") == "mock"


def defaults(config: dict[str, Any]) -> dict[str, Any]:
    merged = _deep_merge(DEFAULT_CONFIG["defaults"], config.get("defaults") or {})
    return merged


def verifier_by_name(config: dict[str, Any], name: str) -> dict[str, Any] | None:
    for item in config.get("verifiers") or []:
        if item.get("name") == name:
            return dict(item)
    return None
