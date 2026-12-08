"""Tool capabilities discovered from each local adapter's actual command path."""

import hashlib
import os
import pathlib
import re
import shutil
import sys
from functools import lru_cache


WORKSPACE_CHECK_COMMANDS = frozenset({
    "python",
    "python3",
    "py",
    "node",
    "rg",
    "git",
    "iverilog",
    "vvp",
    "verilator",
    "vivado",
    "xvlog",
    "xelab",
    "xsim",
    "yosys",
    "pdftotext",
})

SENSITIVE_CHECK_ENV_KEYS = frozenset({
    "DEEPSEEK_API_KEY",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "DASHSCOPE_API_KEY",
    "RADEON_CLOUD_API_KEY",
    "MULTI_HUB_OPERATOR_TOKEN",
    "ANTIGRAVITY_CSRF_TOKEN",
    "ANTIGRAVITY_LS_ADDRESS",
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_PROJECT_ID",
})


TOOLS = {
    "python": "Python golden models and regression scripts. Use python -m unittest for Python suites.",
    "node": "JavaScript tooling. Use node --check FILE for syntax.",
    "rg": "Search source text or list files with rg --files.",
    "git": "Read repository state and diffs with git status --short and git diff.",
    "powershell": "Windows PowerShell. For trusted project scripts use -NoProfile -File.",
    "pwsh": "PowerShell. Pass native commands as separate arguments and inspect the exit code.",
    "iverilog": "SystemVerilog compile: -g2012 -s TEST_TOP -o OUTPUT sources...",
    "vvp": "Run an Icarus simulation executable and check the assertion/scoreboard result.",
    "verilator": "SystemVerilog lint with --lint-only, or build a compiled simulation.",
    "vivado": "Vivado batch: -mode batch -source SCRIPT -tclargs ...; use the requested part.",
    "xvlog": "Vivado simulator compile: -sv sources...",
    "xelab": "Elaborate a Vivado simulation top and select a snapshot with -s NAME.",
    "xsim": "Run a Vivado snapshot: SNAPSHOT -runall.",
    "yosys": "Run Verilog synthesis and supported RTL checks; preserve the selected target flow.",
    "pdftotext": "Extract text from a local PDF for requirement lookup.",
    "pandoc": "Convert documents between supported formats.",
    "7z": "List or extract explicitly named archives.",
    "ffmpeg": "Process local audio or video.",
}


def tool_path(config: dict, current_path: str | None = None) -> str:
    roots = list(config.get("tool_dirs") or [])
    if os.name == "nt":
        roots.append(r"C:\Xilinx\Vivado\2018.3\bin")
    existing = [str(pathlib.Path(root).resolve()) for root in roots if pathlib.Path(root).is_dir()]
    return os.pathsep.join([*dict.fromkeys(existing), current_path or os.defpath])


@lru_cache(maxsize=48)
def inventory(path: str) -> tuple[tuple[str, str, str], ...]:
    return tuple((name, found, purpose) for name, purpose in TOOLS.items()
                 if (found := shutil.which(name, path=path)))


def tool_facts(config: dict, adapter: str) -> list[str]:
    override = (config.get(adapter) or {}).get("extra_env") or {}
    path = next((value for key, value in override.items() if key.casefold() == "path"), os.environ.get("PATH"))
    return [f"- {name} · {location} · {purpose}" for name, location, purpose in inventory(tool_path(config, path))]


def reference_manifest(run: dict) -> list[list[str]]:
    """Deterministic sorted ``[[relative_posix, sha256], ...]`` for ``project_dir/reference``."""
    project = run.get("project_dir")
    if not project:
        return []
    root = pathlib.Path(project).resolve()
    source = root / "reference"
    if not source.is_dir():
        return []
    entries: list[list[str]] = []
    for path in sorted(source.rglob("*")):
        if not path.is_file():
            continue
        try:
            resolved = path.resolve()
            if not resolved.is_relative_to(source):
                continue
            rel = resolved.relative_to(root).as_posix()
            digest = hashlib.sha256(resolved.read_bytes()).hexdigest()
        except OSError:
            continue
        entries.append([rel, digest])
    entries.sort(key=lambda item: item[0])
    return entries


def stage_reference(run: dict, workspace: pathlib.Path) -> list[str]:
    """Mirror ``project_dir/reference`` into a workspace by SHA-256."""
    project = run.get("project_dir")
    if not project:
        return []
    root = pathlib.Path(project).resolve()
    source = root / "reference"
    target_root = workspace / "reference"
    if not source.is_dir():
        if target_root.exists():
            shutil.rmtree(target_root, ignore_errors=True)
        return []
    staged: list[str] = []
    expected_targets: set[pathlib.Path] = set()
    for path in sorted(source.rglob("*")):
        if not path.is_file():
            continue
        try:
            resolved = path.resolve()
            if not resolved.is_relative_to(source):
                continue
        except OSError:
            continue
        relative = resolved.relative_to(root)
        target = workspace / relative
        expected_targets.add(target.resolve(strict=False))
        needs_copy = not target.is_file()
        if not needs_copy:
            try:
                needs_copy = (
                    hashlib.sha256(resolved.read_bytes()).hexdigest()
                    != hashlib.sha256(target.read_bytes()).hexdigest()
                )
            except OSError:
                needs_copy = True
        if needs_copy:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(resolved, target)
        staged.append(relative.as_posix())
    if target_root.is_dir():
        for existing in sorted(target_root.rglob("*"), reverse=True):
            try:
                if existing.is_file() or existing.is_symlink():
                    if existing.resolve(strict=False) not in expected_targets:
                        existing.unlink(missing_ok=True)
                elif existing.is_dir():
                    if not any(existing.iterdir()):
                        existing.rmdir()
            except OSError:
                pass
    return staged


def stage_reference_snapshot(run: dict, stage_dir: pathlib.Path) -> tuple[list[str], list[list[str]]]:
    """Copy ``project_dir/reference`` into ``stage_dir/reference`` and hash the copied snapshot.

    Returns ``(staged_rel_paths, manifest)`` where ``staged_rel_paths`` is sorted
    ``["reference/...", ...]`` and ``manifest`` is sorted ``[["reference/...", sha256], ...]``
    computed strictly from the copied bytes in ``stage_dir/reference``.
    """
    stage_root = pathlib.Path(stage_dir)
    target_root = stage_root / "reference"
    if target_root.exists():
        shutil.rmtree(target_root, ignore_errors=True)
    project = run.get("project_dir")
    if not project:
        return [], []
    root = pathlib.Path(project).resolve()
    source = root / "reference"
    if not source.is_dir():
        return [], []
    staged: list[str] = []
    entries: list[list[str]] = []
    for path in sorted(source.rglob("*")):
        if not path.is_file():
            continue
        try:
            resolved = path.resolve()
            if not resolved.is_relative_to(source):
                continue
            relative = resolved.relative_to(root)
        except OSError:
            continue
        target = stage_root / relative
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(resolved, target)
            digest = hashlib.sha256(target.read_bytes()).hexdigest()
        except OSError:
            continue
        rel_posix = relative.as_posix()
        staged.append(rel_posix)
        entries.append([rel_posix, digest])
    staged.sort()
    entries.sort(key=lambda item: item[0])
    return staged, entries


def install_reference_snapshot(stage_dir: pathlib.Path, workspace: pathlib.Path) -> list[str]:
    """Copy a previously staged ``stage_dir/reference`` snapshot into ``workspace/reference``."""
    stage_root = pathlib.Path(stage_dir)
    source = stage_root / "reference"
    ws_root = pathlib.Path(workspace)
    target_root = ws_root / "reference"
    if not source.is_dir():
        if target_root.exists():
            shutil.rmtree(target_root, ignore_errors=True)
        return []
    staged: list[str] = []
    expected_targets: set[pathlib.Path] = set()
    for path in sorted(source.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(stage_root)
        target = ws_root / relative
        expected_targets.add(target.resolve(strict=False))
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        staged.append(relative.as_posix())
    if target_root.is_dir():
        for existing in sorted(target_root.rglob("*"), reverse=True):
            try:
                if existing.is_file() or existing.is_symlink():
                    if existing.resolve(strict=False) not in expected_targets:
                        existing.unlink(missing_ok=True)
                elif existing.is_dir():
                    if not any(existing.iterdir()):
                        existing.rmdir()
            except OSError:
                pass
    staged.sort()
    return staged


def claude_workspace_commands(path: str) -> list[str]:
    commands = {"python", "node", "rg", "git", "iverilog", "vvp", "verilator",
                "vivado", "xvlog", "xelab", "xsim", "yosys", "pdftotext"}
    rules = ["Read", "Glob", "Grep"]
    for name, location, _ in inventory(path):
        if name in commands:
            for shell in ("Bash", "PowerShell"):
                for invocation in dict.fromkeys((name, pathlib.Path(location).name)):
                    rules.append(f"{shell}({invocation} *)")
    return rules


def agy_workspace_permissions(path: str) -> list[str]:
    """Workspace-scoped command allowlist for Antigravity CLI (`--settings`).

    Each regex is anchored at start and end with a word boundary after the
    command name and blocks shell chaining, piping, redirection, subshells,
    and newline injection.
    """
    commands = {"python", "node", "rg", "git", "iverilog", "vvp", "verilator",
                "vivado", "xvlog", "xelab", "xsim", "yosys", "pdftotext"}
    rules: list[str] = []
    safe_tail = r"(?:\s+[^;&|<>`$\r\n]*)?$"
    for name, location, _ in inventory(path):
        if name in commands:
            loc_path = pathlib.Path(location)
            variants = (name, loc_path.stem.lower(), loc_path.name.lower(), loc_path.stem, loc_path.name)
            for invocation in dict.fromkeys(variants):
                rule = f"command(regex:^{re.escape(invocation)}{safe_tail})"
                if rule not in rules:
                    rules.append(rule)
    for safe_builtin in ("python3", "py", "Get-ChildItem", "Get-Content", "Test-Path", "Select-String"):
        rule = f"command(regex:^{re.escape(safe_builtin)}{safe_tail})"
        if rule not in rules:
            rules.append(rule)
    return rules


def is_allowed_check_executable(executable: str, env_path: str | None = None) -> bool:
    """Return True if *executable* is permitted for direct checks in workspace mode."""
    raw = str(executable or "").strip()
    if not raw:
        return False
    # Never allow shell command interpreters or network transfer tools via check argv[0].
    candidate = pathlib.Path(raw)
    stem = candidate.stem.casefold()
    name = candidate.name.casefold()
    if stem in WORKSPACE_CHECK_COMMANDS:
        return True
    try:
        sys_exe = pathlib.Path(sys.executable).resolve()
        if candidate.is_file() and candidate.resolve() == sys_exe:
            return True
    except OSError:
        pass
    resolved = shutil.which(raw, path=env_path) if not candidate.is_absolute() else (raw if candidate.is_file() else None)
    if resolved:
        try:
            rpath = pathlib.Path(resolved).resolve()
            if rpath == pathlib.Path(sys.executable).resolve():
                return True
            if rpath.stem.casefold() in WORKSPACE_CHECK_COMMANDS:
                return True
        except OSError:
            pass
    # Handle versioned python executables like python3.11 / python3.12.
    if re.fullmatch(r"python\d+(?:\.\d+)?(?:\.exe)?", name):
        return True
    return False


def is_python_executable(executable: str, env_path: str | None = None) -> bool:
    """Return True if *executable* refers to a Python interpreter."""
    raw = str(executable or "").strip()
    if not raw:
        return False
    candidate = pathlib.Path(raw)
    name = candidate.name.casefold()
    stem = candidate.stem.casefold()
    if stem in {"python", "python3", "py"} or re.fullmatch(r"python\d+(?:\.\d+)?(?:\.exe)?", name):
        return True
    try:
        sys_exe = pathlib.Path(sys.executable).resolve()
        if candidate.is_file() and candidate.resolve() == sys_exe:
            return True
    except OSError:
        pass
    resolved = shutil.which(raw, path=env_path) if not candidate.is_absolute() else None
    if resolved:
        try:
            rpath = pathlib.Path(resolved).resolve()
            if rpath == pathlib.Path(sys.executable).resolve():
                return True
            if rpath.stem.casefold() in {"python", "python3", "py"} or re.fullmatch(
                r"python\d+(?:\.\d+)?(?:\.exe)?", rpath.name.casefold()
            ):
                return True
        except OSError:
            pass
    return False


def python_check_bypasses_sitecustomize(argv: list[str]) -> bool:
    """Detect Python CLI flags (-I/-S/-E) that skip PYTHONPATH sitecustomize hooks."""
    for token in argv[1:]:
        if token in {"-c", "-m", "--"} or not token.startswith("-"):
            break
        if token.startswith("--"):
            continue
        flags = token[1:]
        if any(flag in flags for flag in ("I", "S", "E")):
            return True
    return False


def write_python_workspace_guard(guard_dir: pathlib.Path, workspace_root: pathlib.Path) -> pathlib.Path:
    """Create a temporary sitecustomize.py installing a sys.addaudithook workspace guard."""
    guard_dir.mkdir(parents=True, exist_ok=True)
    ws_resolved = str(workspace_root.resolve())
    allowed_cmds = sorted(WORKSPACE_CHECK_COMMANDS)
    script = f"""import os
import pathlib
import re
import sys

_WS_ROOT = pathlib.Path({ws_resolved!r}).resolve()
_ALLOWED_CMDS = frozenset({allowed_cmds!r})
_WRITE_FLAGS = (
    getattr(os, "O_WRONLY", 0)
    | getattr(os, "O_RDWR", 0)
    | getattr(os, "O_CREAT", 0)
    | getattr(os, "O_TRUNC", 0)
    | getattr(os, "O_APPEND", 0)
)
_SYS_EXE = None
try:
    _SYS_EXE = pathlib.Path(sys.executable).resolve()
except OSError:
    _SYS_EXE = None


def _check_write_path(raw_path, event):
    if raw_path is None or isinstance(raw_path, int):
        return
    try:
        text = os.fsdecode(raw_path)
    except (TypeError, ValueError):
        return
    if not text or text.casefold() in {{"nul", "/dev/null"}} or text.startswith("\\\\\\\\.\\\\"):
        return
    try:
        target = pathlib.Path(text).resolve()
    except OSError:
        return
    if not target.is_relative_to(_WS_ROOT):
        raise PermissionError(
            f"workspace-write audit_hook blocked {{event}} outside workspace: {{target}}"
        )


def _check_subprocess(exe_or_args):
    exe = None
    if isinstance(exe_or_args, (str, bytes, os.PathLike)):
        exe = os.fsdecode(exe_or_args)
    elif isinstance(exe_or_args, (list, tuple)) and exe_or_args:
        exe = os.fsdecode(exe_or_args[0])
    if not exe:
        return
    cand = pathlib.Path(exe)
    stem = cand.stem.casefold()
    name = cand.name.casefold()
    if stem in _ALLOWED_CMDS or re.fullmatch(r"python\\d+(?:\\.\\d+)?(?:\\.exe)?", name):
        return
    if _SYS_EXE is not None:
        try:
            if cand.is_file() and cand.resolve() == _SYS_EXE:
                return
        except OSError:
            pass
    raise PermissionError(
        f"workspace-write audit_hook blocked disallowed subprocess: {{exe!r}}"
    )


def _multi_hub_audit_hook(event, args):
    if event == "open":
        path, mode, flags = args
        mode_s = str(mode or "")
        is_write = any(ch in mode_s for ch in ("w", "a", "x", "+")) or (
            isinstance(flags, int) and bool(flags & _WRITE_FLAGS)
        )
        if is_write:
            _check_write_path(path, event)
    elif event in {{"os.remove", "os.unlink", "os.rmdir", "os.mkdir", "os.chmod", "os.truncate", "shutil.rmtree"}}:
        if args:
            _check_write_path(args[0], event)
    elif event in {{"os.rename", "os.replace", "os.link", "os.symlink"}}:
        if len(args) >= 1:
            _check_write_path(args[0], event)
        if len(args) >= 2:
            _check_write_path(args[1], event)
    elif event == "shutil.copyfile":
        if len(args) >= 2:
            _check_write_path(args[1], event)
    elif event == "subprocess.Popen":
        if args:
            _check_subprocess(args[0] or (args[1] if len(args) > 1 else None))


sys.addaudithook(_multi_hub_audit_hook)
"""
    path = guard_dir / "sitecustomize.py"
    path.write_text(script, encoding="utf-8")
    return path


def sanitized_check_env(
    *,
    permission_mode: str,
    env_path: str | None = None,
    workspace_tmp: pathlib.Path | None = None,
    prepend_pythonpath: pathlib.Path | None = None,
) -> dict[str, str]:
    """Build subprocess environment for direct checks, stripping API keys in restricted modes."""
    env = dict(os.environ)
    if permission_mode != "danger-full-access":
        for key in list(env):
            if key.upper() in SENSITIVE_CHECK_ENV_KEYS:
                env.pop(key, None)
        if workspace_tmp is not None:
            workspace_tmp.mkdir(parents=True, exist_ok=True)
            tmp_str = str(workspace_tmp.resolve())
            env["TEMP"] = tmp_str
            env["TMP"] = tmp_str
            env["TMPDIR"] = tmp_str
    if prepend_pythonpath is not None:
        existing_py = env.get("PYTHONPATH") or ""
        env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(prepend_pythonpath.resolve()), existing_py)))
    if env_path:
        env["PATH"] = env_path
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    return env
