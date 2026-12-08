#!/usr/bin/env python3
"""Aggregate deterministic checks into one JSON result (A4 / #36).

Example ``checks.json``::

    {
      "checks": [
        {"name": "compile", "argv": ["python", "-m", "py_compile", "tools/multi.py"]},
        {"name": "tests", "argv": ["python", "-B", "-m", "unittest", "discover", "-s", "tests"],
         "cwd": "tools", "timeout_seconds": 300}
      ]
    }

Usage::

    python tools/verify.py --project . --spec checks.json
    python tools/verify.py --project . --spec checks.json --output verify-result.json

Exit code: 0 when every command exits 0, 1 when any command fails, 2 for an
invalid specification.  Standard library only; this is a reference entry point,
not a hidden framework.
"""
import argparse
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile


def load_spec(path):
    data = json.loads(pathlib.Path(path).read_text(encoding="utf-8-sig"))
    if isinstance(data, dict):
        checks = data.get("checks")
    elif isinstance(data, list):
        checks = data
    else:
        checks = None
    if not isinstance(checks, list) or not checks:
        raise ValueError("spec must be a JSON array or an object with a nonempty 'checks' array")
    return checks


def run_check(project, spec, index):
    if not isinstance(spec, dict):
        return {
            "name": f"check-{index}",
            "argv": None,
            "readonly": True,
            "exit_code": None,
            "error": "check entry must be an object with an 'argv' array",
        }
    name = spec.get("name") or f"check-{index}"
    record = {"name": name, "argv": spec.get("argv"), "readonly": spec.get("readonly", True)}
    argv = spec.get("argv")
    if not isinstance(argv, list) or not argv or any(not isinstance(arg, str) or not arg for arg in argv):
        record.update(exit_code=None, error="argv must be a nonempty string array")
        return record
    cwd = project / str(spec.get("cwd") or ".")
    record["cwd"] = str(cwd)
    if not cwd.is_dir():
        record.update(exit_code=None, error=f"cwd is not a directory: {cwd}")
        return record
    timeout = spec.get("timeout_seconds", 300)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        timeout = 300
    # Keep Python bytecode caches out of the project, including ``py_compile``.
    env = os.environ.copy()
    key = hashlib.sha256(str(project).encode("utf-8")).hexdigest()[:16]
    env["PYTHONPYCACHEPREFIX"] = str(pathlib.Path(tempfile.gettempdir()) / "multi-sys-pycache" / key)
    try:
        completed = subprocess.run(
            argv,
            cwd=cwd,
            capture_output=True,
            timeout=timeout,
            env=env,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        record.update(exit_code=None, error=str(exc))
        return record
    record.update(
        exit_code=completed.returncode,
        stdout=completed.stdout.decode("utf-8", errors="replace")[-8000:],
        stderr=completed.stderr.decode("utf-8", errors="replace")[-8000:],
    )
    return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=".", help="project root (default: current directory)")
    parser.add_argument("--spec", required=True, help="JSON file containing the checks")
    parser.add_argument("--output", help="optional path for the JSON report")
    args = parser.parse_args(argv)
    project = pathlib.Path(args.project).expanduser().resolve()
    try:
        specs = load_spec(args.spec)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(json.dumps({"approved": False, "error": str(exc)}, ensure_ascii=False, indent=2))
        return 2
    records = [run_check(project, spec, index) for index, spec in enumerate(specs, 1)]
    failed = [record for record in records if record.get("exit_code") != 0]
    report = {
        "approved": not failed,
        "project": str(project),
        "total": len(records),
        "passed": len(records) - len(failed),
        "failed": len(failed),
        "checks": records,
    }
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        target = pathlib.Path(args.output)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if report["approved"] else 1


if __name__ == "__main__":
    sys.exit(main())
