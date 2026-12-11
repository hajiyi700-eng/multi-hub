"""Turn a reviewer's structured observations and assertions into diagnostic checks."""

from __future__ import annotations

import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

from . import protocol
from .local_tools import write_python_workspace_guard
from .proc import run_quiet


PYTHON_CALLS = """import importlib, json, os, pathlib, sys
spec = json.loads(os.environ["MULTI_HUB_PROBE_SPEC"])
sys.path.insert(0, str(pathlib.Path.cwd()))
results = []
for entry in spec["calls"]:
    def resolve(value):
        if isinstance(value, dict) and set(value) == {"result"}:
            return results[value["result"]]
        return value
    result = getattr(importlib.import_module(entry["module"]), entry["function"])(
        *[resolve(value) for value in entry["args"]],
        **{key: resolve(value) for key, value in entry["kwargs"].items()},
    )
    results.append(result)
    if "expect" in entry and json.dumps(result, sort_keys=True) != json.dumps(entry["expect"], sort_keys=True):
        print(json.dumps({"step":len(results), "expected":entry["expect"], "observed":result}, ensure_ascii=False))
        sys.exit(3)
print(json.dumps({"observed":results}, ensure_ascii=False))
"""


def compile_specs(rows, available, runners, target_path):
    if not isinstance(rows, list):
        raise protocol.ProtocolError("diagnostic_probes 必须是数组")
    compiled = []
    for spec in rows:
        if not isinstance(spec, dict):
            raise protocol.ProtocolError("诊断探针必须用结构化对象描述")
        runner = spec.get("runner")
        if not isinstance(runner, str) or runner not in {"python_calls", "text_contains", *runners}:
            raise protocol.ProtocolError("探针没有可用的注册执行器")
        contract = spec.get("contract")
        hypothesis = spec.get("hypothesis")
        if not all(isinstance(value, str) and value.strip() for value in (contract, hypothesis)):
            raise protocol.ProtocolError("探针缺少签发契约或待区分的故障假设")
        raw_files = spec.get("files")
        if not isinstance(raw_files, list) or not raw_files or any(not isinstance(p, str) for p in raw_files):
            raise protocol.ProtocolError("探针须声明所读工件")
        files = sorted({target_path(p) for p in raw_files})
        if any(path not in available for path in files):
            raise protocol.ProtocolError("探针读取范围超出失败快照")
        result = {"runner": runner, "files": files, "contract": contract.strip(), "hypothesis": hypothesis.strip()}
        if runner == "python_calls":
            calls = spec.get("calls")
            if not isinstance(calls, list) or not calls or not all(isinstance(item, dict) for item in calls):
                raise protocol.ProtocolError("Python 探针需要结构化调用步骤")
            result["calls"] = []
            for index, call in enumerate(calls):
                module, function = call.get("module"), call.get("function")
                if (not isinstance(module, str) or not isinstance(function, str)
                        or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)*", module)
                        or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", function)
                        or module.replace(".", "/") + ".py" not in files):
                    raise protocol.ProtocolError("探针只能调用声明的模块和公开函数")
                args, kwargs = call.get("args", []), call.get("kwargs", {})
                if not isinstance(args, list) or not isinstance(kwargs, dict):
                    raise protocol.ProtocolError("探针调用参数格式无效")
                for value in [*args, *kwargs.values()]:
                    if isinstance(value, dict) and set(value) == {"result"}:
                        if type(value["result"]) is not int or not 0 <= value["result"] < index:
                            raise protocol.ProtocolError("探针只能引用已经执行的步骤")
                result["calls"].append({"module": module, "function": function, "args": args, "kwargs": kwargs,
                                        **({"expect": call["expect"]} if "expect" in call else {})})
            if not any("expect" in call for call in result["calls"]):
                raise protocol.ProtocolError("Python 探针至少需要一条结果断言")
        elif runner == "text_contains":
            literal = spec.get("expect")
            if not isinstance(literal, str) or len(files) != 1 or not literal:
                raise protocol.ProtocolError("文本探针需要一个文件和非空的预期片段")
            result["expect"] = literal
        else:
            route = runners[runner]
            argv = route.get("argv")
            if not isinstance(argv, list) or not argv or not all(isinstance(arg, str) and arg for arg in argv):
                raise protocol.ProtocolError("注册探针执行器缺少固定 argv")
            result["argv"] = list(argv)
            result["timeout_seconds"] = route.get("timeout_seconds") or 120
            result["parameters"] = spec.get("parameters", {})
        result["id"] = "probe-" + protocol.canonical_sha256(result)[:16]
        if not any(item["id"] == result["id"] for item in compiled):
            compiled.append(result)
    return compiled


def execute(stage, spec, *, advisory=False):
    record = {"name": spec["id"], "spec": spec, "stdout": "", "stderr": "", "exit_code": None}
    try:
        for rel in spec["files"]:
            path = (stage / rel).resolve()
            if not path.is_relative_to(stage.resolve()) or not path.is_file():
                raise OSError(f"探针输入不可读：{rel}")
        if spec["runner"] == "text_contains":
            passed = spec["expect"] in (stage / spec["files"][0]).read_text(encoding="utf-8")
            record.update(exit_code=0 if passed else 1, stdout=f"expected text present={passed}",
                          status="passed" if passed else "contract_failed")
            return record
        with tempfile.TemporaryDirectory(prefix=".probe-guard-", dir=stage) as temporary:
            guard = pathlib.Path(temporary)
            env = {key: val for key, val in os.environ.items()
                   if key.upper() in {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT"}}
            env.update(MULTI_HUB_PROBE_SPEC=json.dumps(spec, ensure_ascii=False), TEMP=temporary, TMP=temporary,
                       PYTHONUTF8="1", PYTHONDONTWRITEBYTECODE="1")
            if spec["runner"] == "python_calls":
                write_python_workspace_guard(guard, stage)
                env["PYTHONPATH"] = str(guard)
                argv = [sys.executable, "-B", "-c", PYTHON_CALLS]
            else:
                argv = spec["argv"]
            proc = run_quiet(argv, cwd=stage, env=env, timeout=None if advisory else spec.get("timeout_seconds", 60),
                             capture_output=True, text=True, encoding="utf-8", errors="replace")
        if proc.returncode == 0:
            status = "passed"
        elif spec["runner"] != "python_calls" or proc.returncode == 3:
            status = "contract_failed"
        else:
            status = "environment_blocked"
        record.update(exit_code=proc.returncode, stdout=proc.stdout, stderr=proc.stderr, status=status)
    except (OSError, UnicodeError, subprocess.TimeoutExpired) as exc:
        record.update(status="environment_blocked", stderr=str(exc))
    return record
