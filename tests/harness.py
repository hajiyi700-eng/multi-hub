"""Shared test helpers: temp data dirs, an in-process platform, wait loops.

The tests drive the real scheduler, the real SQLite store and the real
ad-multi-sys CLI. Only the model seam is mocked.
"""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SKILL_DIR = ROOT / "vendor" / "ad-multi-sys"

from multi_hub.config import load_config  # noqa: E402
from multi_hub.scheduler import Scheduler  # noqa: E402
from multi_hub.store import Store  # noqa: E402

DEFAULT_TEST_CONFIG = {
    "data_dir": "data",
    "http": {"host": "127.0.0.1", "port": 0},
    "defaults": {
        "hubs": ["A", "B", "C"],
        "first_draft_deadline_seconds": 8,
        "turn_timeout_seconds": 20,
        "max_hub_rounds": 3,
        "max_format_retries": 1,
        "stall_seconds": 600,
        "execution_wait_seconds": 300,
    },
    "profiles": {"mock": {"hub": "mock", "sub": "mock", "checker": "mock"}},
    "adms": {"skill_dir": str(SKILL_DIR), "python": None, "max_wait_seconds": 300},
    "mock": {"block_until": 3},
    "verifiers": [],
}


def write_config(directory: pathlib.Path, **overrides) -> pathlib.Path:
    """Write a config file, deep-merging overrides onto the test defaults."""
    config = json.loads(json.dumps(DEFAULT_TEST_CONFIG))
    _deep_merge(config, overrides)
    path = pathlib.Path(directory) / "config.json"
    path.write_text(json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def _deep_merge(base: dict, overlay: dict) -> None:
    for key, value in (overlay or {}).items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value


class Platform:
    """A live scheduler bound to one temp data directory."""

    def __init__(self, config_path: pathlib.Path):
        self.config_path = pathlib.Path(config_path)
        self.config = load_config(self.config_path)
        from multi_hub.config import resolve_data_dir

        self.data_dir = resolve_data_dir(self.config)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.store = Store(self.data_dir / "multi_hub.sqlite3")
        self.scheduler = Scheduler(self.config, self.store, self.data_dir)

    def start(self) -> "Platform":
        self.scheduler.start()
        return self

    def stop(self) -> None:
        self.scheduler.stop()
        self.store.close()

    def restart(self) -> "Platform":
        """Simulate a service restart on the same data directory."""
        self.stop()
        revived = Platform(self.config_path)
        revived.start()
        return revived

    def events(self, run_id: str, types=None):
        return self.store.events(run_id, types=types)

    def event_types(self, run_id: str) -> list[str]:
        return [event["type"] for event in self.events(run_id)]

    def wait_phase(self, run_id: str, *phases: str, timeout: float = 120.0) -> dict:
        return wait_until(
            lambda: (self.store.run_or_none(run_id) or {}).get("phase")
            if (self.store.run_or_none(run_id) or {}).get("phase") in phases
            else None,
            timeout=timeout,
            message=f"run {run_id} reaches {phases}",
        )


def wait_until(predicate, *, timeout: float = 120.0, interval: float = 0.05, message: str = "condition"):
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            value = predicate()
        except Exception as exc:  # noqa: BLE001 - surfaced below
            last_error = exc
            value = None
        if value:
            return value
        time.sleep(interval)
    detail = f" (last error: {last_error})" if last_error else ""
    raise AssertionError(f"timed out after {timeout:.0f}s waiting for {message}{detail}")


def temp_dir() -> pathlib.Path:
    return pathlib.Path(tempfile.mkdtemp(prefix="multi-hub-test-"))


COLLABORATION_FIXTURE = """\
# 突发流量下的缓冲与准入

给定一个上游可突发、下游吞吐固定的管道，设计一套稳态开销低、突发不丢包的方案。

## 硬约束
1. 不允许丢包；溢出前必须触发背压或拒绝准入。
2. 固定缓冲不得低于 32 KB。
3. 任何结论都要给出适用条件和单位。

## 偏好
- 优先使用可复算的模型，而不是只给经验值。
"""


def write_fixture(directory: pathlib.Path, text: str = COLLABORATION_FIXTURE) -> pathlib.Path:
    path = pathlib.Path(directory) / "collaboration.md"
    path.write_text(text, encoding="utf-8")
    return path
