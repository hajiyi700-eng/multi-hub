"""Unified, extensible adapter registry for hub seats, sub-tasks and checkers.

Every transport (mock, dsh, codex, claude, antigravity, or future plugins)
registers one ``AdapterSpec`` declaring its capabilities, builder and preflight
health check. That removes hardcoded adapter branches from config, scheduler
and CLI diagnostics.
"""

from __future__ import annotations

import pathlib
import threading
from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class AdapterSpec:
    name: str
    label: str
    builder: Callable[..., Any]
    preflight: Callable[[dict[str, Any], dict[str, Any] | None], dict[str, Any]]
    supports_hub: bool = True
    supports_sub: bool = True
    supports_checker: bool = True
    uses_adms_for_sub: bool = False


_REGISTRY: dict[str, AdapterSpec] = {}
_BUILTINS_LOADED = False
_REGISTRY_LOCK = threading.Lock()


def register_adapter(spec: AdapterSpec) -> AdapterSpec:
    _REGISTRY[spec.name] = spec
    return spec


def _ensure_builtins() -> None:
    global _BUILTINS_LOADED
    if _BUILTINS_LOADED:
        return
    with _REGISTRY_LOCK:
        if _BUILTINS_LOADED:
            return
        _load_builtins_locked()
        _BUILTINS_LOADED = True


def _load_builtins_locked() -> None:
    from .adapters import AdapterError, DshHeadlessAdapter, MockAdapter
    from .antigravity_adapter import AntigravityAdapter, preflight_antigravity
    from .cli_adapters import ClaudeAdapter, CodexAdapter, preflight_cli
    from .config import allowed_api_key_envs, resolve_tooling

    def _build_mock(route, config, run_dir, mock_runtime, hub_id, permission_mode=None):
        if mock_runtime is None:
            raise AdapterError("mock route used without a mock runtime")
        return MockAdapter(route, (config.get("mock") or {}), mock_runtime)

    def _preflight_mock(config, route=None):
        return {
            "adapter": "mock",
            "available": True,
            "backend": "in-process",
            "missing": [],
        }

    def _build_dsh(route, config, run_dir, mock_runtime, hub_id, permission_mode=None):
        return DshHeadlessAdapter(
            route,
            {**(config.get("dsh") or {}), "tool_dirs": config.get("tool_dirs")},
            run_dir,
            permission_mode=permission_mode,
            tooling=resolve_tooling(config),
        )

    def _preflight_dsh(config, route=None):
        dsh_cfg = {**(config.get("dsh") or {}), "tool_dirs": config.get("tool_dirs")}
        adapter = DshHeadlessAdapter(
            route or {"provider": "deepseek-official", "model": "deepseek-flash"},
            dsh_cfg,
            pathlib.Path.cwd(),
            tooling=resolve_tooling(config),
        )
        missing: list[str] = []
        node, bin_path = None, None
        try:
            node, bin_path = adapter.resolve_binaries()
        except Exception as exc:
            missing.append(str(exc))
        required_keys = allowed_api_key_envs(route or {})
        credential = "harness-managed or unverified"
        if required_keys:
            env = adapter.build_env()
            if any(env.get(key) for key in required_keys):
                credential = "environment configured"
            elif (route or {}).get("credential_source") != "dsh":
                credential = "environment missing"
                missing.append(f"缺少线路凭据（{', '.join(sorted(required_keys))}）")
        return {
            "adapter": "dsh",
            "available": not missing,
            "backend": "dsh-headless",
            "node": node,
            "bin": bin_path,
            "profile": dsh_cfg.get("profile") or "headless",
            "credential": credential,
            "missing": missing,
        }

    def _build_codex(route, config, run_dir, mock_runtime, hub_id, permission_mode=None):
        settings = {**(config.get("codex") or {}), "tool_dirs": config.get("tool_dirs")}
        mode = permission_mode or resolve_tooling(config)["dsh_permission_mode"]
        return CodexAdapter(route, settings, mode)

    def _build_claude(route, config, run_dir, mock_runtime, hub_id, permission_mode=None):
        settings = {**(config.get("claude") or {}), "tool_dirs": config.get("tool_dirs")}
        mode = permission_mode or resolve_tooling(config)["dsh_permission_mode"]
        return ClaudeAdapter(route, settings, mode)

    def _build_antigravity(route, config, run_dir, mock_runtime, hub_id, permission_mode=None):
        settings = {**(config.get("antigravity") or {}), "tool_dirs": config.get("tool_dirs")}
        mode = permission_mode or resolve_tooling(config)["dsh_permission_mode"]
        return AntigravityAdapter(route, settings, mode)

    register_adapter(AdapterSpec(
        name="mock", label="离线", builder=_build_mock, preflight=_preflight_mock,
        uses_adms_for_sub=True,
    ))
    register_adapter(AdapterSpec(
        name="dsh", label="DSH", builder=_build_dsh, preflight=_preflight_dsh,
        uses_adms_for_sub=True,
    ))
    register_adapter(AdapterSpec(
        name="codex", label="Codex", builder=_build_codex,
        preflight=lambda cfg, route=None: preflight_cli("codex", cfg, route),
        uses_adms_for_sub=False,
    ))
    register_adapter(AdapterSpec(
        name="claude", label="Claude Code", builder=_build_claude,
        preflight=lambda cfg, route=None: preflight_cli("claude", cfg, route),
        uses_adms_for_sub=False,
    ))
    register_adapter(AdapterSpec(
        name="antigravity", label="Antigravity", builder=_build_antigravity,
        preflight=preflight_antigravity,
        uses_adms_for_sub=False,
    ))


def get_adapter_spec(name: str) -> AdapterSpec | None:
    _ensure_builtins()
    return _REGISTRY.get(str(name or ""))


def supported_adapters() -> tuple[str, ...]:
    _ensure_builtins()
    return tuple(_REGISTRY.keys())


def adapter_labels() -> dict[str, str]:
    _ensure_builtins()
    return {name: spec.label for name, spec in _REGISTRY.items()}


def sub_uses_adms(adapter_name: str, route: dict[str, Any] | None = None) -> bool:
    if isinstance(route, dict):
        executor = str(route.get("sub_executor") or "").strip().lower()
        if executor == "adms":
            return True
        if executor == "direct":
            return False
    spec = get_adapter_spec(adapter_name)
    return bool(spec and spec.uses_adms_for_sub)


def build_registered_adapter(
    route: dict[str, Any],
    config: dict[str, Any],
    run_dir: pathlib.Path,
    mock_runtime: Any,
    hub_id: str,
    *,
    permission_mode: str | None = None,
):
    from .adapters import AdapterError

    adapter_name = str((route or {}).get("adapter") or "")
    spec = get_adapter_spec(adapter_name)
    if spec is None:
        raise AdapterError(f"hub {hub_id}: unsupported adapter {adapter_name!r}", kind="route_unavailable")
    return spec.builder(route, config, run_dir, mock_runtime, hub_id, permission_mode=permission_mode)


def preflight_adapter(name: str, config: dict[str, Any], route: dict[str, Any] | None = None) -> dict[str, Any]:
    spec = get_adapter_spec(name)
    if spec is None:
        return {"adapter": name, "available": False, "missing": [f"未知适配器 {name!r}"]}
    info = dict(spec.preflight(config, route))
    info.setdefault("adapter", name)
    info["label"] = spec.label
    info["supports_hub"] = spec.supports_hub
    info["supports_sub"] = spec.supports_sub
    info["supports_checker"] = spec.supports_checker
    info["uses_adms_for_sub"] = spec.uses_adms_for_sub
    return info


def preflight_all(config: dict[str, Any]) -> dict[str, Any]:
    """Check every registered adapter and every configured route."""
    _ensure_builtins()
    adapters = {name: preflight_adapter(name, config, None) for name in _REGISTRY}
    routes: dict[str, dict[str, Any]] = {}
    for route_name, route in (config.get("routes") or {}).items():
        adapter_name = str((route or {}).get("adapter") or "")
        routes[route_name] = {
            **preflight_adapter(adapter_name, config, route),
            "route_name": route_name,
            "provider": (route or {}).get("provider"),
            "model": (route or {}).get("model"),
            "sub_executor": (route or {}).get("sub_executor"),
            "uses_adms_for_sub": sub_uses_adms(adapter_name, route),
        }
    return {"adapters": adapters, "routes": routes}
