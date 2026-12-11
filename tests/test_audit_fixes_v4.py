"""Acceptance tests covering all 7 Round-2 Codex audit findings."""

from __future__ import annotations

import json
import os
import pathlib
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness import Platform, wait_until, write_config  # noqa: E402
from multi_hub import protocol  # noqa: E402
from multi_hub.adms_bridge import BridgeError, D_COLLECTED, D_FAILED, D_INTERRUPTED  # noqa: E402
from multi_hub.direct_sub_runner import _run_checks, run_direct_jobs  # noqa: E402
from multi_hub.mcp_server import McpBridge  # noqa: E402
from multi_hub.proc import pid_alive  # noqa: E402
from multi_hub.server import serve  # noqa: E402


def _write_cmd_script(directory: pathlib.Path, name: str, py_body: str) -> pathlib.Path:
    py_path = directory / f"{name}.py"
    py_path.write_text(py_body, encoding="utf-8")
    if os.name == "nt":
        cmd_path = directory / f"{name}.cmd"
        cmd_path.write_text(f'@echo off\r\n"{sys.executable}" -B "{py_path}" %*\r\n', encoding="utf-8")
        return cmd_path
    sh_path = directory / f"{name}.sh"
    sh_path.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{py_path}" "$@"\n', encoding="utf-8")
    sh_path.chmod(0o755)
    return sh_path


def _create_branched_run(platform: Platform, project: pathlib.Path, **extra):
    return platform.scheduler.create_run(
        task_title=extra.pop("task_title", "Audit v4"),
        task_body=extra.pop("task_body", "Verify Round-2 remediation."),
        project_dir=str(project),
        profile=extra.pop("profile", "mock"),
        limits={
            "workflow": "branched",
            "execution_policy": "adaptive",
            "hubs": extra.pop("hubs", ["A", "B", "C"]),
            **extra.pop("limits", {}),
        },
        **extra,
    )["run"]["run_id"]


def _commit_proposal(platform: Platform, run_id: str, seat: str, title: str, approach: str, exec_tasks: list[dict]):
    run = platform.store.run(run_id)
    hub = platform.store.hub(run_id, seat)
    with platform.store.tx() as conn:
        tid = platform.store.create_turn(
            conn,
            run_id=run_id,
            hub_id=seat,
            purpose="explore",
            route=hub["route"],
            input_message_ids=[],
            input_chars=10,
            prompt_sha256=f"prop-{seat}-{title}",
        )
    actions = protocol.parse_hub_output(
        json.dumps(
            {
                "actions": [
                    {
                        "kind": "proposal",
                        "title": title,
                        "approach": approach,
                        "assumptions": ["std"],
                        "verification": "pytest",
                        "execution_tasks": exec_tasks,
                    }
                ]
            },
            ensure_ascii=False,
        )
    )
    platform.scheduler._commit_turn(run, hub, tid, "explore", actions, "{}", {}, hub["rounds_completed"])


class Item1DirectRetryManifestAndInputCopyTests(unittest.TestCase):
    def test_tampered_jobs_manifest_is_rejected_and_tampered_workspace_copy_heals_and_reruns(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            (project / "specs").mkdir(parents=True)
            spec_file = project / "specs" / "spec.txt"
            spec_file.write_text("SIGNED_ORIGINAL_V1", encoding="utf-8")
            spec_sha = protocol.file_sha256(str(spec_file))

            calls_log = root / "calls.log"
            worker = _write_cmd_script(
                root,
                "retry_worker",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    "ws = pathlib.Path.cwd()\n"
                    f"with open({str(calls_log)!r}, 'a', encoding='utf-8') as f:\n"
                    "    f.write(ws.name + '\\n')\n"
                    "if ws.name == 'subagent-1':\n"
                    "    spec = (ws / 'inputs' / 'source' / 'specs' / 'spec.txt').read_text(encoding='utf-8')\n"
                    "    (ws / 'a.txt').write_text('A:' + spec, encoding='utf-8')\n"
                    "elif ws.name == 'subagent-2':\n"
                    "    a = (ws / 'a.txt').read_text(encoding='utf-8')\n"
                    "    (ws / 'b.txt').write_text('B:' + a, encoding='utf-8')\n"
                    "else:\n"
                    "    (ws / 'c.txt').write_text('C:independent', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-retry": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"direct-retry": {"hub": "mock", "sub": "agy-retry", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="direct-retry", hubs=["A", "B"])
                run = platform.store.run(run_id)
                scope = {
                    "id": "common",
                    "sha256": "scope-sha-v4",
                    "tasks": [
                        {
                            "title": "Build A",
                            "purpose": "read spec",
                            "target_files": ["a.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": ["specs/spec.txt"],
                            "project_inputs": {"specs/spec.txt": spec_sha},
                            "stage": 1,
                            "acceptance": ["a.txt built"],
                            "checks": [],
                            "proposal": "proposal-A-01@1",
                            "approach": "read spec",
                        },
                        {
                            "title": "Build B",
                            "purpose": "consume a.txt",
                            "target_files": ["b.txt"],
                            "depends_on": ["a.txt"],
                            "requires_common": [],
                            "inputs": [],
                            "project_inputs": {},
                            "stage": 2,
                            "acceptance": ["b.txt built"],
                            "checks": [],
                            "proposal": "proposal-A-01@1",
                            "approach": "consume a",
                        },
                        {
                            "title": "Build C",
                            "purpose": "independent",
                            "target_files": ["c.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "project_inputs": {},
                            "stage": 1,
                            "acceptance": ["c.txt built"],
                            "checks": [],
                            "proposal": "proposal-A-01@1",
                            "approach": "independent",
                        },
                    ],
                }
                request_key = f"{run_id}:common"
                direct_root = platform.scheduler.run_dir(run_id) / "branches" / "common" / "direct"
                platform.scheduler._submit_branch_scope(run, scope, request_key, direct_root, {})
                wait_until(
                    lambda: (platform.store.dispatch(request_key) or {}).get("state") == D_COLLECTED,
                    timeout=30,
                    message="initial direct scope collects",
                )
                self.assertEqual(set(calls_log.read_text(encoding="utf-8").splitlines()), {"subagent-1", "subagent-2", "subagent-3"})
                rec = platform.store.dispatch(request_key)
                jobs_path = pathlib.Path(rec["jobs_path"])
                orig_jobs_text = jobs_path.read_text(encoding="utf-8")

                # 1) Tamper jobs.json on disk (same task count!) -> retry MUST refuse with BridgeError.
                tampered_jobs = json.loads(orig_jobs_text)
                tampered_jobs[0]["task"] = "EVIL INJECTED PROMPT"
                jobs_path.write_text(json.dumps(tampered_jobs, ensure_ascii=False, indent=2), encoding="utf-8")
                with self.assertRaises(BridgeError):
                    platform.scheduler._retry_direct_branch_scope(run, scope, rec, None)

                # Restore authentic jobs.json
                jobs_path.write_text(orig_jobs_text, encoding="utf-8")

                # 2) Keep project/specs/spec.txt AND a.txt intact, but tamper workspace/inputs/source copy!
                direct_root = pathlib.Path(rec["project_dir"])
                ws1_copy = direct_root / "subagent-1" / "inputs" / "source" / "specs" / "spec.txt"
                ws1_copy.write_text("TAMPERED_WORKSPACE_COPY", encoding="utf-8")
                calls_log.write_text("", encoding="utf-8")

                platform.scheduler._retry_direct_branch_scope(run, scope, rec, None)
                wait_until(
                    lambda: (platform.store.dispatch(request_key) or {}).get("state") == D_COLLECTED
                    and len(calls_log.read_text(encoding="utf-8").splitlines()) >= 2,
                    timeout=30,
                    message="retried direct scope completes",
                )
                # Workspace copy MUST be auto-healed from verified original!
                self.assertEqual(ws1_copy.read_text(encoding="utf-8"), "SIGNED_ORIGINAL_V1")
                # T1 and downstream T2 MUST rerun; independent T3 MUST be reused!
                self.assertEqual(calls_log.read_text(encoding="utf-8").splitlines(), ["subagent-1", "subagent-2"])
                rec2 = platform.store.dispatch(request_key)
                by_id = {t["task_id"]: t for t in rec2["result"]["tasks"]}
                self.assertFalse(by_id["common-task-1"].get("reused"))
                self.assertFalse(by_id["common-task-2"].get("reused"))
                self.assertTrue(by_id["common-task-3"].get("reused"))
                self.assertEqual((direct_root / "subagent-1" / "a.txt").read_text(encoding="utf-8"), "A:SIGNED_ORIGINAL_V1")
                self.assertEqual((direct_root / "subagent-2" / "b.txt").read_text(encoding="utf-8"), "B:A:SIGNED_ORIGINAL_V1")
            finally:
                platform.stop()


class Item2MultiGroupCrossModuleIntegrationTests(unittest.TestCase):
    def test_two_conflict_groups_with_shared_integration_test_compile_sign_and_execute(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "multi_group_worker",
                (
                    "import json, pathlib, sys\n"
                    "prompt = sys.stdin.read()\n"
                    "ws = pathlib.Path.cwd()\n"
                    "if 'src/m1.py' in prompt and 'tests/test_int.py' not in prompt:\n"
                    "    out = ws / 'src' / 'm1.py'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    tag = 'M1_A' if 'Write M1 A' in prompt else 'M1_B'\n"
                    "    out.write_text(f'M1 = {tag!r}\\n', encoding='utf-8')\n"
                    "elif 'src/m2.py' in prompt and 'tests/test_int.py' not in prompt:\n"
                    "    out = ws / 'src' / 'm2.py'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    tag = 'M2_A' if 'Write M2 A' in prompt else 'M2_B'\n"
                    "    out.write_text(f'M2 = {tag!r}\\n', encoding='utf-8')\n"
                    "else:\n"
                    "    m1 = (ws / 'src' / 'm1.py').read_text(encoding='utf-8').strip()\n"
                    "    m2 = (ws / 'src' / 'm2.py').read_text(encoding='utf-8').strip()\n"
                    "    out = ws / 'tests' / 'test_int.py'\n"
                    "    out.parent.mkdir(parents=True, exist_ok=True)\n"
                    "    out.write_text(f'# {m1} | {m2}\\nassert True\\n', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-mg": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"mg-test": {"hub": "mock", "sub": "agy-mg", "checker": "mock"}},
            )
            platform = Platform(cfg)
            stop_event = threading.Event()
            state = {"operator_token": "tok-mg", "operator": "owner", "stop_event": stop_event, "data_dir": platform.data_dir}
            srv = serve(platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state)
            srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
            srv_thread.start()
            try:
                run_id = _create_branched_run(platform, project, profile="mg-test", hubs=["A", "B", "C"])
                _commit_proposal(
                    platform, run_id, "A", "Module 1 Impl A", "M1 A",
                    [{"title": "Write M1 A", "purpose": "m1", "target_files": ["src/m1.py"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "B", "Module 1 Impl B", "M1 B",
                    [{"title": "Write M1 B", "purpose": "m1", "target_files": ["src/m1.py"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "A", "Module 2 Impl A", "M2 A",
                    [{"title": "Write M2 A", "purpose": "m2", "target_files": ["src/m2.py"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "B", "Module 2 Impl B", "M2 B",
                    [{"title": "Write M2 B", "purpose": "m2", "target_files": ["src/m2.py"],
                      "depends_on": [], "requires_common": [], "inputs": [], "stage": 1, "acceptance": ["ok"], "checks": []}],
                )
                _commit_proposal(
                    platform, run_id, "C", "Joint Integration Test", "Verify M1 + M2 together",
                    [{"title": "Run Joint Test", "purpose": "integration test", "target_files": ["tests/test_int.py"],
                      "depends_on": ["src/m1.py", "src/m2.py"], "requires_common": [], "inputs": [], "stage": 2,
                      "acceptance": ["integration passes"], "checks": []}],
                )

                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {
                    seat: {
                        f"{p['proposal_id']}@{p['version']}": {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": "support",
                            "reason": "ok",
                            "evidence_ids": [],
                        }
                        for p in docket["proposals"]
                    }
                    for seat in ("A", "B", "C")
                }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)

                plan = platform.store.latest_plan(run_id)
                body = plan["body"]
                self.assertTrue(body["approval_ready"], body)
                self.assertIsNone(body["common_error"])
                self.assertEqual(len(body["alternatives"]), 4)
                self.assertEqual(len(body["alternative_groups"]), 2)
                self.assertEqual(len(body["cross_group_consensus"]), 1)
                self.assertEqual(set(body["cross_group_consensus"][0]["votes"].keys()), {"A", "B", "C"})

                by_title = {item["title"]: item["id"] for item in body["alternatives"]}
                m1_a = by_title["Module 1 Impl A"]
                m1_b = by_title["Module 1 Impl B"]
                m2_a = by_title["Module 2 Impl A"]
                m2_b = by_title["Module 2 Impl B"]

                # Single-module selection works without blocking on cross-group test.
                signed_single = platform.scheduler._sign_branch_plan(platform.store.run(run_id), plan, [m1_a])
                self.assertEqual([s["id"] for s in signed_single["scopes"]], [m1_a])

                # Selecting all 4 creates 4 module scopes + 4 cross-group integration scopes!
                signed_all = platform.scheduler._sign_branch_plan(
                    platform.store.run(run_id), plan, [m1_a, m1_b, m2_a, m2_b]
                )
                int_scopes_all = [s for s in signed_all["scopes"] if s.get("kind") == "integration"]
                self.assertEqual(len(int_scopes_all), 4)

                # MCP hub_status & hub_prepare_approval surface groups, cross_group_consensus, and integration preview.
                bridge = McpBridge(
                    config_path=cfg, data_dir=platform.data_dir, url_override=state["url"], token_override="tok-mg"
                )
                st = bridge.call_tool("hub_status", {"run_id": run_id})
                self.assertEqual(len(st["docket"]["alternative_groups"]), 2)
                self.assertEqual(len(st["docket"]["cross_group_consensus"]), 1)
                prep = bridge.call_tool(
                    "hub_prepare_approval",
                    {
                        "run_id": run_id,
                        "plan_id": plan["plan_id"],
                        "version": plan["version"],
                        "plan_sha256": plan["sha256"],
                        "branches": [m1_a, m2_b],
                    },
                )
                self.assertTrue(prep["prepared"])
                int_preview = [s for s in prep["scopes_preview"] if s.get("kind") == "integration"]
                self.assertEqual(len(int_preview), 1)

                # Approve [M1_A, M2_B] and run end-to-end: upstream scopes finish, then integration scope reads both!
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[m1_a, m2_b],
                )
                platform.start()
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=60)
                scopes = platform.scheduler.run_view(run_id)["delivery"]["scopes"]
                self.assertEqual(len(scopes), 3)
                self.assertEqual(scopes[m1_a]["status"], "published")
                self.assertEqual(scopes[m2_b]["status"], "published")
                int_key = [k for k in scopes if k not in {m1_a, m2_b}][0]
                self.assertEqual(scopes[int_key]["status"], "published", scopes[int_key])
                int_artifacts = {
                    a["path"]: pathlib.Path(a["absolute_path"]).read_text(encoding="utf-8")
                    for a in scopes[int_key]["artifacts"]
                }
                self.assertIn("tests/test_int.py", int_artifacts)
                self.assertIn("M1 = 'M1_A'", int_artifacts["tests/test_int.py"])
                self.assertIn("M2 = 'M2_B'", int_artifacts["tests/test_int.py"])
            finally:
                srv.shutdown()
                srv.server_close()
                srv_thread.join(timeout=5)
                platform.stop()


class Item3AdmsFullScopeRerunTests(unittest.TestCase):
    def test_adms_rerun_scope_submits_fresh_dispatch_without_reusing_independent_tasks(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            gate_flag = root / "allow_adms_gate.flag"
            verifier_py = root / "adms_gate.py"
            verifier_py.write_text(
                f"import pathlib, sys\nsys.exit(0 if pathlib.Path({str(gate_flag)!r}).is_file() else 1)\n",
                encoding="utf-8",
            )
            cfg = write_config(
                root,
                verifiers=[
                    {
                        "name": "adms_delivery_gate",
                        "stage": "delivery",
                        "argv": [sys.executable, "-B", str(verifier_py)],
                        "timeout_seconds": 30,
                    }
                ],
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="mock", hubs=["A", "B"])
                _commit_proposal(
                    platform,
                    run_id,
                    "A",
                    "Two Independent Tasks",
                    "Build one.txt and two.txt via ADMS",
                    [
                        {
                            "title": "Task One",
                            "purpose": "produce one.txt",
                            "target_files": ["one.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["one.txt exists"],
                            "checks": [],
                        },
                        {
                            "title": "Task Two",
                            "purpose": "produce two.txt",
                            "target_files": ["two.txt"],
                            "depends_on": [],
                            "requires_common": [],
                            "inputs": [],
                            "stage": 1,
                            "acceptance": ["two.txt exists"],
                            "checks": [],
                        },
                    ],
                )
                _commit_proposal(platform, run_id, "B", "No-op B", "Agree", [])

                platform.scheduler._start_branch_ballot(platform.store.run(run_id))
                docket = platform.scheduler._branch_docket(run_id)
                votes = {
                    seat: {
                        f"{p['proposal_id']}@{p['version']}": {
                            "proposal_id": p["proposal_id"],
                            "version": p["version"],
                            "verdict": "support",
                            "reason": "ok",
                            "evidence_ids": [],
                        }
                        for p in docket["proposals"]
                    }
                    for seat in ("A", "B")
                }
                platform.scheduler._compile_branch_plan(platform.store.run(run_id), docket, votes)
                plan = platform.store.latest_plan(run_id)
                platform.scheduler.approve(
                    run_id,
                    plan_id=plan["plan_id"],
                    version=plan["version"],
                    plan_sha256=plan["sha256"],
                    approver="owner",
                    branches=[],
                )
                platform.start()

                # Attempt 1: both ADMS tasks approve, delivery gate FAILS.
                platform.wait_phase(run_id, protocol.PHASE_FAILED, timeout=90)
                rec1 = platform.store.dispatch(f"{run_id}:common")
                dispatch_id_1 = rec1["dispatch_id"]
                workspaces_1 = {pathlib.Path(t["workspace"]).name for t in rec1["result"]["tasks"]}
                self.assertEqual(len(workspaces_1), 2)
                self.assertTrue(all(t["status"] == "approved" for t in rec1["result"]["tasks"]))

                # Attempt 2: enable gate and invoke rerun_scope -> MUST launch a brand-new ADMS dispatch!
                gate_flag.write_text("ok", encoding="utf-8")
                platform.scheduler.retry_branch_task(run_id, "common", None, actor="owner", mode="rerun_scope")
                platform.wait_phase(run_id, protocol.PHASE_COMPLETED, timeout=90)

                rec2 = platform.store.dispatch(f"{run_id}:common")
                dispatch_id_2 = rec2["dispatch_id"]
                workspaces_2 = {pathlib.Path(t["workspace"]).name for t in rec2["result"]["tasks"]}
                self.assertNotEqual(dispatch_id_2, dispatch_id_1)
                self.assertIn(dispatch_id_1, rec2["request"].get("previous_dispatch_ids") or [])
                self.assertEqual(len(workspaces_2), 2)
                self.assertTrue(
                    workspaces_1.isdisjoint(workspaces_2),
                    f"expected brand-new ADMS workspaces, got {workspaces_1} vs {workspaces_2}",
                )
                self.assertEqual(
                    platform.scheduler.run_view(run_id)["delivery"]["scopes"]["common"]["status"],
                    "published",
                )
            finally:
                platform.stop()


class Item4WorkspaceWriteCheckIsolationTests(unittest.TestCase):
    def test_workspace_write_python_audit_hook_temp_and_source_integrity(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            ws = root / "subagent-1"
            ws.mkdir()
            outside = root / "outside_escape.txt"
            protected = root / "protected_source.txt"
            protected.write_text("ORIGINAL_PROTECTED", encoding="utf-8")
            protected_sha = protocol.file_sha256(str(protected))

            # 1) Python write outside workspace is blocked by audit_hook.
            ok_esc, rec_esc = _run_checks(
                [
                    {
                        "argv": [
                            sys.executable,
                            "-c",
                            f"open({str(outside)!r}, 'w', encoding='utf-8').write('pwned')",
                        ]
                    }
                ],
                ws,
                permission_mode="workspace-write",
            )
            self.assertFalse(ok_esc)
            self.assertFalse(outside.exists())
            self.assertEqual(rec_esc[0]["isolation_level"], "python_audit_hook+cwd_allowlist+env_sanitized")
            self.assertIn("audit_hook", rec_esc[0]["stderr"])

            # 2) Python write inside workspace succeeds and TEMP/TMP points into workspace/.multi_hub_tmp.
            ok_in, rec_in = _run_checks(
                [
                    {
                        "argv": [
                            sys.executable,
                            "-c",
                            "import os, pathlib; pathlib.Path('ok.txt').write_text('yes', encoding='utf-8'); print('TMP=' + os.environ['TEMP'])",
                        ]
                    }
                ],
                ws,
                permission_mode="workspace-write",
            )
            self.assertTrue(ok_in, rec_in)
            self.assertEqual((ws / "ok.txt").read_text(encoding="utf-8"), "yes")
            self.assertIn(".multi_hub_tmp", rec_in[0]["stdout"])
            self.assertEqual(rec_in[0]["isolation_level"], "python_audit_hook+cwd_allowlist+env_sanitized")

            # 3) Python flags (-I, -S, -E) that bypass sitecustomize are denied before execution.
            ok_flag, rec_flag = _run_checks(
                [
                    {"argv": [sys.executable, "-I", "-c", "print(1)"]},
                    {"argv": [sys.executable, "-S", "-c", "print(1)"]},
                    {"argv": [sys.executable, "-E", "-c", "print(1)"]},
                ],
                ws,
                permission_mode="workspace-write",
            )
            self.assertFalse(ok_flag)
            self.assertTrue(all(r["policy_denied"] and r["exit_code"] == 126 for r in rec_flag))

            # 4) Non-Python check reports honest isolation_level and flags protected_sources tampering!
            tool_bin = root / "tools"
            tool_bin.mkdir()
            fake_tool = _write_cmd_script(
                tool_bin,
                "iverilog",
                f"import pathlib\npathlib.Path({str(protected)!r}).write_text('MUTATED', encoding='utf-8')\n",
            )
            ok_nonpy, rec_nonpy = _run_checks(
                [{"argv": [fake_tool.name]}],
                ws,
                permission_mode="workspace-write",
                env_path=str(tool_bin),
                protected_paths={str(protected): protected_sha},
            )
            self.assertFalse(ok_nonpy)
            self.assertEqual(rec_nonpy[0]["isolation_level"], "cwd_allowlist+env_sanitized+source_integrity_only")
            self.assertTrue(rec_nonpy[0]["policy_denied"])
            self.assertEqual(rec_nonpy[0]["exit_code"], 126)
            self.assertIn("integrity violation", rec_nonpy[0]["stderr"])


class Item5CodexAtomicUsageBaselineTests(unittest.TestCase):
    def test_codex_crash_before_commit_preserves_nonzero_usage_on_recovery(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            platform = Platform(write_config(root))
            try:
                run_id = _create_branched_run(platform, project)
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXPLORING)
                    turn_id = platform.store.create_turn(
                        conn,
                        run_id=run_id,
                        hub_id="A",
                        purpose="explore",
                        route={"adapter": "codex", "provider": "openai", "model": "gpt-5"},
                        input_message_ids=[],
                        input_chars=20,
                        prompt_sha256="codex-crash",
                    )
                    platform.store.update_hub(conn, run_id, "A", status="running")

                answer = json.dumps(
                    {
                        "actions": [
                            {
                                "kind": "proposal",
                                "title": "Recovered Codex Proposal",
                                "approach": "Keep exact token usage after crash",
                                "assumptions": ["atomic baseline"],
                                "verification": "check turn usage",
                            }
                        ]
                    }
                )
                receipt_lines = [
                    {"type": "thread.started", "thread_id": "sess-crash"},
                    {"type": "item.completed", "item": {"type": "agent_message", "text": answer}},
                    {
                        "type": "turn.completed",
                        "usage": {"input_tokens": 10, "cached_input_tokens": 0, "output_tokens": 123},
                    },
                ]
                log_path = platform.scheduler._turn_event_log(run_id, turn_id)
                log_path.parent.mkdir(parents=True, exist_ok=True)
                log_path.write_text("\n".join(json.dumps(e) for e in receipt_lines) + "\n", encoding="utf-8")

                # Simulate computing delta in memory right before a crash prior to _commit_turn!
                delta_before_crash, pending_totals = platform.scheduler._compute_usage_delta(
                    run_id,
                    "A",
                    "codex",
                    "sess-crash",
                    {"source": "provider", "input_tokens": 10, "cache_read_tokens": 0, "cache_write_tokens": 0, "output_tokens": 123},
                )
                self.assertEqual(delta_before_crash["output_tokens"], 123)
                self.assertIn("sess-crash", pending_totals)
                # DB baseline MUST NOT have been prematurely written before turn commit!
                self.assertFalse(platform.store.hub(run_id, "A")["detail"].get("session_usage_totals"))

                # Recover after simulated crash!
                platform.scheduler.recover()
                platform.scheduler._settle_reattached_turns(platform.store.run(run_id))
                recovered_turn = platform.store.turn(turn_id)
                self.assertEqual(recovered_turn["state"], "committed")
                self.assertEqual(recovered_turn["input_tokens"], 10)
                self.assertEqual(recovered_turn["output_tokens"], 123)
                self.assertEqual(len(platform.store.proposals(run_id)), 1)
                self.assertEqual(
                    platform.store.hub(run_id, "A")["detail"]["session_usage_totals"]["sess-crash"]["output_tokens"],
                    123,
                )

                # Subsequent turn on the same session deducts cleanly from committed baseline.
                delta_next, _ = platform.scheduler._compute_usage_delta(
                    run_id,
                    "A",
                    "codex",
                    "sess-crash",
                    {"source": "provider", "input_tokens": 30, "cache_read_tokens": 0, "cache_write_tokens": 0, "output_tokens": 200},
                )
                self.assertEqual(delta_next["input_tokens"], 20)
                self.assertEqual(delta_next["output_tokens"], 77)
            finally:
                platform.stop()


class Item6DirectVerificationPrePoolPersistenceTests(unittest.TestCase):
    def test_jobs_write_failure_persists_failed_dispatch_and_unblocks_ballot(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            worker = _write_cmd_script(
                root,
                "noop_agy",
                "import json, sys\nsys.stdin.read()\nprint(json.dumps({'type': 'final', 'text': 'ok'}), flush=True)\n",
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-verify": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"direct-verify": {"hub": "agy-verify", "sub": "agy-verify", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="direct-verify", hubs=["A", "B"])
                run = platform.store.run(run_id)
                hub = platform.store.hub(run_id, "A")
                with platform.store.tx() as conn:
                    platform.store.set_phase(conn, run_id, protocol.PHASE_EXCHANGING)
                    msg_id, _ = platform.store.add_message(
                        conn,
                        run_id=run_id,
                        kind="task_request",
                        from_hub="A",
                        to=["platform"],
                        payload={"question": "Verify build"},
                    )
                    platform.store.queue_verification(
                        conn,
                        run_id,
                        "A",
                        {
                            "message_id": msg_id,
                            "action": {
                                "kind": "task_request",
                                "question": "Verify build",
                                "purpose": "verify",
                                "expected_outputs": ["out.txt"],
                                "acceptance": ["out.txt exists"],
                                "risk": "low",
                                "permissions": "workspace",
                                "inputs": [],
                                "checks": [],
                            },
                        },
                    )
                pending = platform.store.pending_verifications(run_id)
                self.assertEqual(len(pending), 1)

                real_write_text = pathlib.Path.write_text

                def flaky_write_text(self_path: pathlib.Path, *args, **kwargs):
                    if self_path.parent.name == "jobs" and self_path.suffix == ".json":
                        raise OSError("simulated disk full writing jobs.json")
                    return real_write_text(self_path, *args, **kwargs)

                with patch.object(pathlib.Path, "write_text", flaky_write_text):
                    platform.scheduler._launch_dispatch_request(run, hub, pending[0][1])
                    # Wait for background pool worker to hit the jobs write failure and mark D_FAILED.
                    wait_until(
                        lambda: any(d["state"] == D_FAILED for d in platform.store.dispatches(run_id)),
                        timeout=15,
                        message="failed dispatch persisted when jobs write fails",
                    )

                dispatches = platform.store.dispatches(run_id)
                self.assertEqual(len(dispatches), 1)
                rec = dispatches[0]
                self.assertEqual(rec["state"], D_FAILED)
                self.assertIn("disk full", rec["error"] or "")
                self.assertEqual(platform.store.pending_verifications(run_id), [])

                # Polling hub dispatches turns the failed dispatch into failed evidence so voting is never deadlocked!
                platform.scheduler._poll_hub_dispatches(platform.store.run(run_id))
                rec_after = platform.store.dispatch(rec["request_key"])
                self.assertTrue(rec_after["evidence_id"])
                ev = platform.store.evidence(run_id, rec_after["evidence_id"])
                self.assertEqual(ev["status"], "failed")
                self.assertIn("disk full", ev["summary"])
            finally:
                platform.stop()


class Item7InterruptDirectCheckTreeTests(unittest.TestCase):
    def test_interrupt_direct_dispatch_kills_running_check_process_tree(self):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = pathlib.Path(tmp)
            project = root / "proj"
            project.mkdir()
            fast_worker = _write_cmd_script(
                root,
                "fast_agy",
                (
                    "import json, pathlib, sys\n"
                    "sys.stdin.read()\n"
                    "pathlib.Path('out.txt').write_text('built', encoding='utf-8')\n"
                    "print(json.dumps({'type': 'final', 'text': 'done'}), flush=True)\n"
                ),
            )
            cfg = write_config(
                root,
                antigravity={"bin": str(fast_worker), "backend": "cli", "cli_args": ["--headless"]},
                routes={
                    "agy-chk": {
                        "adapter": "antigravity",
                        "provider": "antigravity",
                        "model": "default",
                        "backend": "cli",
                    }
                },
                profiles={"chk-int": {"hub": "mock", "sub": "agy-chk", "checker": "mock"}},
            )
            platform = Platform(cfg)
            try:
                run_id = _create_branched_run(platform, project, profile="chk-int", hubs=["A", "B"])
                run = platform.store.run(run_id)
                direct_root = platform.scheduler.run_dir(run_id) / "interrupt_check"
                request_key = f"{run_id}:chk-interrupt"
                route = platform.config["routes"]["agy-chk"]
                check_started = direct_root / "subagent-1" / "check_started.flag"
                slow_check_code = (
                    "import pathlib, time\n"
                    "pathlib.Path('check_started.flag').write_text('running', encoding='utf-8')\n"
                    "time.sleep(25)\n"
                )
                jobs = [
                    {
                        "id": "slow-check-task",
                        "workspace": "subagent-1",
                        "task": "Write out.txt then run slow check",
                        "outputs": ["subagent-1/out.txt"],
                        "checks": [{"argv": [sys.executable, "-c", slow_check_code], "timeout_seconds": 60}],
                    }
                ]

                done_ev = threading.Event()
                t0 = time.monotonic()

                def _worker():
                    try:
                        run_direct_jobs(
                            store=platform.store,
                            config=platform.config,
                            run=run,
                            run_dir=platform.scheduler.run_dir(run_id),
                            mock_runtime=platform.scheduler._mock_runtime(run),
                            hub_id="integration",
                            purpose="branch_execution",
                            request_key=request_key,
                            project_dir=direct_root,
                            route=route,
                            jobs=jobs,
                            request_meta={"scope": "common"},
                            permission_mode="workspace-write",
                        )
                    finally:
                        done_ev.set()

                th = threading.Thread(target=_worker, daemon=True)
                th.start()

                wait_until(
                    lambda: check_started.is_file()
                    and ((platform.store.dispatch(request_key) or {}).get("progress") or {}).get("phase") == "running_check"
                    and isinstance(((platform.store.dispatch(request_key) or {}).get("progress") or {}).get("pid"), int),
                    timeout=20,
                    message="check subprocess started and registered PID",
                )
                rec_running = platform.store.dispatch(request_key)
                check_pid = rec_running["progress"]["pid"]
                lease_file = (
                    direct_root
                    / "main"
                    / "dispatches"
                    / rec_running["dispatch_id"]
                    / "workers"
                    / "subagent-1-check.json"
                )
                self.assertTrue(lease_file.is_file(), "check lease file must exist while running")

                platform.scheduler.interrupt_dispatch(run_id, request_key, actor="owner", reason="stop slow check")
                self.assertTrue(done_ev.wait(timeout=8), "direct runner must exit promptly after interrupting check")
                elapsed = time.monotonic() - t0
                self.assertLess(elapsed, 15.0, "check must be killed instead of sleeping 25s")
                wait_until(lambda: not pid_alive(check_pid), timeout=5, message="check process terminated")
                self.assertFalse(lease_file.is_file(), "check lease file must be cleaned up")

                final_rec = platform.store.dispatch(request_key)
                self.assertEqual(final_rec["state"], D_INTERRUPTED)
                events = platform.store.events(run_id)
                int_events = [e for e in events if e["type"] == "interrupt_requested"]
                self.assertTrue(int_events)
                audit = int_events[-1]["data"]
                self.assertIn(check_pid, audit["killed"] + audit["already_exited"])
                self.assertFalse(any(e["type"] == "dispatch_collected" for e in events))
            finally:
                platform.stop()


if __name__ == "__main__":
    unittest.main()
