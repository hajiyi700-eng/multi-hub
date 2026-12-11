"""Command line for one deployment: service lifecycle, submission, control.

`up` starts a detached local service and returns its PID, URL and readiness.
Everything else is a thin client of that service, so the CLI and the browser
board share one source of truth.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterable

from . import __version__
from .config import ConfigError, load_config, resolve_data_dir
from .proc import pid_alive as _pid_alive, pid_matches as _pid_matches, process_created_at, run_quiet
from .scheduler import Scheduler
from .store import Store, dumps, loads, now_iso

PID_FILENAME = "multi_hub.pid"
DB_FILENAME = "multi_hub.sqlite3"
TOKEN_FILENAME = "operator.token"


def _token_path(data_dir: pathlib.Path) -> pathlib.Path:
    return data_dir / TOKEN_FILENAME


def ensure_operator_token(data_dir: pathlib.Path) -> dict[str, Any]:
    """Create (or read) the local operator credential.

    The token is a file on this machine: the CLI and the same-origin board use
    it, while model adapters and dispatched subprocesses never see it. It
    replaces trusting an `actor` field typed into the request body.
    """
    path = _token_path(data_dir)
    if path.is_file():
        try:
            record = loads(path.read_text(encoding="utf-8"), None)
        except OSError:
            record = None
        if isinstance(record, dict) and record.get("token"):
            return record
    record = {
        "token": os.urandom(24).hex(),
        "operator": "owner",
        "created_at": now_iso(),
    }
    data_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(path, 0o600)
    except OSError:  # pragma: no cover - Windows ACLs are not POSIX modes
        pass
    return record


def read_operator_token(data_dir: pathlib.Path) -> str | None:
    path = _token_path(data_dir)
    if not path.is_file():
        return None
    try:
        record = loads(path.read_text(encoding="utf-8"), None)
    except OSError:
        return None
    if isinstance(record, dict):
        return record.get("token")
    return None


# --------------------------------------------------------------------- helpers


def _fail(message: str, *, code: int = 1) -> int:
    print(f"error: {message}", file=sys.stderr)
    return code


def _pid_path(data_dir: pathlib.Path) -> pathlib.Path:
    return data_dir / PID_FILENAME


def _read_pid(data_dir: pathlib.Path) -> dict[str, Any] | None:
    path = _pid_path(data_dir)
    if not path.is_file():
        return None
    try:
        return loads(path.read_text(encoding="utf-8"), None)
    except OSError:
        return None


def _write_pid(data_dir: pathlib.Path, payload: dict[str, Any]) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    _pid_path(data_dir).write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _clear_pid(data_dir: pathlib.Path) -> None:
    try:
        _pid_path(data_dir).unlink()
    except OSError:
        pass


class Client:
    def __init__(self, base_url: str, *, timeout: float = 30.0, operator_token: str | None = None):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.operator_token = operator_token

    def _request(
        self,
        method: str,
        path: str,
        payload: Any = None,
        *,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, Any]:
        url = f"{self.base_url}{path}"
        data = None
        request_headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            request_headers["Content-Type"] = "application/json; charset=utf-8"
        if self.operator_token and method != "GET":
            request_headers["X-Operator-Token"] = self.operator_token
        request_headers.update(headers or {})
        request = urllib.request.Request(url, data=data, headers=request_headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                body = response.read()
                return response.status, _decode(body)
        except urllib.error.HTTPError as exc:
            body = exc.read()
            return exc.code, _decode(body)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"cannot reach {url}: {exc.reason}") from exc

    def get(self, path: str) -> Any:
        status, payload = self._request("GET", path)
        return _unwrap(status, payload)

    def post(self, path: str, payload: Any = None, *, headers: dict[str, str] | None = None) -> Any:
        status, body = self._request("POST", path, payload or {}, headers=headers)
        return _unwrap(status, body)

    def stream(self, run_id: str, after: int, printer) -> None:
        url = f"{self.base_url}/api/runs/{run_id}/events?after={after}"
        request = urllib.request.Request(url, headers={"Accept": "text/event-stream"})
        with urllib.request.urlopen(request, timeout=None) as response:
            event_id = None
            data_lines: list[str] = []
            event_type = "message"
            for raw in response:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not line:
                    if data_lines:
                        try:
                            payload = json.loads("\n".join(data_lines))
                        except json.JSONDecodeError:
                            payload = {"raw": "\n".join(data_lines)}
                        printer(event_type, event_id, payload)
                        if event_type == "stream_end":
                            return
                    data_lines = []
                    event_id = None
                    event_type = "message"
                    continue
                if line.startswith(":"):
                    continue
                field, _, value = line.partition(":")
                value = value[1:] if value.startswith(" ") else value
                if field == "data":
                    data_lines.append(value)
                elif field == "event":
                    event_type = value
                elif field == "id":
                    try:
                        event_id = int(value)
                    except ValueError:
                        event_id = None


def _decode(body: bytes) -> Any:
    if not body:
        return None
    try:
        return json.loads(body.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"raw": body.decode("utf-8", "replace")}


def _unwrap(status: int, payload: Any) -> Any:
    if 200 <= status < 300:
        return payload
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        message = payload["error"].get("message") or "request failed"
        detail = payload["error"].get("detail")
        raise RuntimeError(f"HTTP {status}: {message}" + (f"\n{detail}" if detail else ""))
    raise RuntimeError(f"HTTP {status}: {payload}")


# ------------------------------------------------------------------ resolution


def _resolve_config(args) -> dict[str, Any]:
    config_path = getattr(args, "config", None) or os.environ.get("MULTI_HUB_CONFIG") or None
    if config_path is None:
        candidates = (pathlib.Path.cwd() / name for name in ("config.json", "config.example.json"))
        config_path = next((str(candidate) for candidate in candidates if candidate.is_file()), None)
    return load_config(config_path)


def _resolve_data_dir(config: dict[str, Any], args) -> pathlib.Path:
    override = getattr(args, "data_dir", None)
    if override:
        return pathlib.Path(override).expanduser().resolve()
    return resolve_data_dir(config)


def _client_for(config: dict[str, Any], args) -> Client:
    url = getattr(args, "url", None) or os.environ.get("MULTI_HUB_URL")
    data_dir = _resolve_data_dir(config, args)
    token = read_operator_token(data_dir)
    if url:
        return Client(url, operator_token=token)
    record = _read_pid(data_dir)
    if record and record.get("url") and _pid_matches(record.get("pid"), record.get("process_created_at")):
        return Client(str(record["url"]), operator_token=token)
    raise ConnectionError(
        f"no running multi-hub service for data dir {data_dir}; start one with "
        f"`python -B -m multi_hub up --config <config.json>`"
    )


# ------------------------------------------------------------------- commands


def cmd_up(args) -> int:
    config = _resolve_config(args)
    data_dir = _resolve_data_dir(config, args)
    data_dir.mkdir(parents=True, exist_ok=True)
    existing = _read_pid(data_dir)
    if existing and existing.get("url") and _pid_matches(existing.get("pid"), existing.get("process_created_at")):
        client = Client(str(existing["url"]))
        try:
            health = client.get("/api/health")
            print(
                json.dumps(
                    {
                        "state": "already_running",
                        "pid": existing.get("pid"),
                        "url": existing.get("url"),
                        "ready": bool(health.get("ok")),
                        "data_dir": str(data_dir),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        except Exception:
            _clear_pid(data_dir)

    port = int(args.port) if getattr(args, "port", None) else int(config["http"].get("port") or 8787)
    host = str(config["http"].get("host") or "127.0.0.1")
    if not _port_free(host, port):
        return _fail(
            f"{host}:{port} is already in use; pick another port with --port or in the config",
            code=2,
        )
    log_dir = data_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = log_dir / "service.stdout.log"
    stderr_path = log_dir / "service.stderr.log"
    package_root = pathlib.Path(__file__).resolve().parents[1]
    command = [
        sys.executable,
        "-B",
        "-m",
        "multi_hub",
        "serve",
        "--config",
        str(config.get("_config_path") or (package_root / "config.example.json")),
        "--data-dir",
        str(data_dir),
        "--port",
        str(port),
    ]
    creationflags = 0
    if sys.platform == "win32":
        creationflags = 0x00000008 | 0x00000200  # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP
    with open(stdout_path, "ab") as out, open(stderr_path, "ab") as err:
        process = subprocess.Popen(
            command,
            cwd=str(package_root),
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=err,
            close_fds=True,
            creationflags=creationflags,
        )
    url = f"http://{host}:{port}"
    deadline = time.time() + float(getattr(args, "wait", 45) or 45)
    client = Client(url, timeout=5)
    while time.time() < deadline:
        if process.poll() is not None:
            tail = _tail(stderr_path)
            return _fail(f"service exited during startup (code {process.returncode})\n{tail}", code=1)
        try:
            health = client.get("/api/health")
            print(
                json.dumps(
                    {
                        "state": "started",
                        "pid": process.pid,
                        "url": url,
                        "ready": bool(health.get("ok")),
                        "data_dir": str(data_dir),
                        "log": str(stdout_path),
                        "stderr": str(stderr_path),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0
        except Exception:
            time.sleep(0.15)
    return _fail(
        f"service did not become ready within {getattr(args, 'wait', 45)}s; see {stderr_path}",
        code=1,
    )


def _tail(path: pathlib.Path, lines: int = 20) -> str:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(content[-lines:])


def _port_free(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.4)
        return probe.connect_ex((host, port)) != 0


def cmd_serve(args) -> int:
    config = _resolve_config(args)
    if getattr(args, "port", None):
        config["http"]["port"] = int(args.port)
    data_dir = _resolve_data_dir(config, args)
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "logs").mkdir(parents=True, exist_ok=True)
    existing = _read_pid(data_dir)
    if (
        existing
        and existing.get("pid") != os.getpid()
        and _pid_matches(existing.get("pid"), existing.get("process_created_at"))
    ):
        return _fail(
            f"another service already owns {data_dir} (pid {existing.get('pid')}); one scheduler per data dir",
            code=2,
        )
    store = Store(data_dir / DB_FILENAME)
    scheduler = Scheduler(config, store, data_dir)
    stop_event = threading.Event()
    operator = ensure_operator_token(data_dir)
    state: dict[str, Any] = {
        "pid": os.getpid(),
        "started_at": now_iso(),
        "data_dir": str(data_dir),
        "stop_event": stop_event,
        "version": __version__,
        "operator_token": operator["token"],
        "operator": operator.get("operator") or "owner",
    }
    from . import server as server_module

    ready = threading.Event()
    httpd = server_module.serve(
        scheduler,
        store,
        host=str(config["http"].get("host") or "127.0.0.1"),
        port=int(config["http"].get("port") or 8787),
        state=state,
        ready_event=ready,
    )
    log_path = data_dir / "logs" / "service.log"
    sink_lock = threading.Lock()

    def sink(line: str) -> None:
        with sink_lock:
            with open(log_path, "a", encoding="utf-8") as handle:
                handle.write(f"{now_iso()} {line}\n")

    httpd.log_sink = sink
    scheduler.start()
    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.3}, daemon=True)
    thread.start()
    _write_pid(
        data_dir,
        {
            "pid": os.getpid(),
            "process_created_at": process_created_at(os.getpid()),
            "url": state["url"],
            "started_at": state["started_at"],
            "data_dir": str(data_dir),
            "config_path": config.get("_config_path"),
            "port": state["port"],
        },
    )
    print(
        json.dumps(
            {
                "state": "serving",
                "pid": os.getpid(),
                "url": state["url"],
                "data_dir": str(data_dir),
                "ready": True,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    def _signal(_signum, _frame):
        stop_event.set()

    try:
        signal.signal(signal.SIGINT, _signal)
        signal.signal(signal.SIGTERM, _signal)
    except (ValueError, OSError):  # pragma: no cover - non-main thread
        pass
    try:
        while not stop_event.is_set():
            time.sleep(0.3)
    finally:
        httpd.shutdown()
        httpd.server_close()
        scheduler.stop()
        store.close()
        _clear_pid(data_dir)
        print(json.dumps({"state": "stopped", "pid": os.getpid()}), flush=True)
    return 0


def cmd_down(args) -> int:
    config = _resolve_config(args)
    data_dir = _resolve_data_dir(config, args)
    record = _read_pid(data_dir)
    if not record:
        print(json.dumps({"state": "not_running", "data_dir": str(data_dir)}, ensure_ascii=False))
        return 0
    url = record.get("url")
    stopped = False
    if url:
        try:
            Client(str(url), timeout=5, operator_token=read_operator_token(data_dir)).post("/api/shutdown")
            deadline = time.time() + 20
            while time.time() < deadline:
                if not _pid_alive(record.get("pid")):
                    stopped = True
                    break
                time.sleep(0.2)
        except Exception:
            pass
    if not stopped and _pid_alive(record.get("pid")):
        pid = int(record["pid"])
        if sys.platform == "win32":
            expected = record.get("process_created_at")
            current = process_created_at(pid)
            if not isinstance(expected, (int, float)) or current is None or abs(expected - current) > 0.05:
                print(json.dumps({"state": "unconfirmed", "pid": pid,
                                  "error": "cannot confirm the service process identity"}))
                return 1
            # No /T: in-flight ADMS supervisors are children of the service, and
            # the plan explicitly lets them finish their current boundary. They
            # are reconciled on the next start instead of being killed here.
            run_quiet(
                ["C:\\Windows\\System32\\taskkill.exe", "/F", "/PID", str(pid)],
                capture_output=True,
            )
        else:  # pragma: no cover
            os.kill(pid, signal.SIGTERM)
        deadline = time.time() + 10
        while time.time() < deadline and _pid_alive(pid):
            time.sleep(0.2)
        stopped = not _pid_alive(pid)
    if stopped or not _pid_alive(record.get("pid")):
        stopped = True
        _clear_pid(data_dir)
    print(
        json.dumps(
            {"state": "stopped" if stopped else "unconfirmed", "pid": record.get("pid"),
             "url": url},
            ensure_ascii=False,
        )
    )
    return 0 if stopped else 1


def cmd_create(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    task_body = None
    task_path = None
    if args.task_file:
        path = pathlib.Path(args.task_file)
        if not path.is_file():
            return _fail(f"task file not found: {path}", code=2)
        task_body = path.read_text(encoding="utf-8-sig")
        task_path = str(path.resolve())
    elif args.task:
        task_body = args.task
    else:
        return _fail("provide --task-file or --task", code=2)
    limits: dict[str, Any] = {"workflow": args.workflow}
    for item in args.limit or []:
        key, _, value = item.partition("=")
        if not key:
            return _fail(f"bad --limit {item!r}; use key=value", code=2)
        lowered = value.strip().lower()
        if lowered in {"true", "false"}:
            limits[key] = lowered == "true"
        else:
            try:
                limits[key] = int(value)
            except ValueError:
                try:
                    limits[key] = float(value)
                except ValueError:
                    limits[key] = value
    seats = {}
    for item in args.seat or []:
        seat, _, route = item.partition("=")
        if not seat or not route or seat in seats:
            return _fail(f"bad --seat {item!r}; use a unique SEAT=route", code=2)
        seats[seat] = route
    if args.hub:
        limits["hubs"] = args.hub
    payload = {
        "task": task_body,
        "task_file": task_path,
        "project_dir": str(pathlib.Path(args.project_dir).resolve()) if args.project_dir else None,
        "profile": args.profile,
        "title": args.title,
        "goal": args.goal,
        "acceptance": args.acceptance or [],
        "constraints": args.constraint or [],
        "preferences": args.preference or [],
        "limits": limits,
        "seat_routes": seats,
        **({"sub_route": args.sub_route} if args.sub_route else {}),
        **({"review_route": {"route": args.review_route, "reasoning": args.review_reasoning}}
           if args.review_route or args.review_reasoning else {}),
    }
    headers = {}
    if args.idempotency_key:
        headers["Idempotency-Key"] = args.idempotency_key
    view = client.post("/api/runs", payload, headers=headers)
    run_id = view["run"]["run_id"]
    if args.json:
        print(json.dumps(view, ensure_ascii=False, indent=2))
    else:
        sub_info = (view["run"].get("roles") or {}).get("sub") or {}
        print(f"run_id: {run_id}")
        print(f"phase:  {view['phase']}")
        print(f"profile:{view['run']['profile']}")
        if sub_info:
            print(f"sub:    {sub_info.get('route_name') or sub_info.get('model')} ({sub_info.get('adapter')}/{sub_info.get('reasoning') or 'default'})")
        if view['run'].get('run_dir'):
            print(f"files:  {view['run']['run_dir']}")
        print(f"url:    {client.base_url}/#/runs/{run_id}")
    return 0


def cmd_list(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    payload = client.get("/api/runs?limit=%d" % args.limit)
    runs = payload.get("runs") or []
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0
    if not runs:
        print("(no runs)")
        return 0
    print(f"{'run_id':<12} {'phase':<18} {'profile':<10} {'hubs':<28} title")
    for run in runs:
        hubs = " ".join(f"{hub['hub_id']}:{hub['status']}" for hub in run["hubs"])
        print(
            f"{run['run_id']:<12} {run['phase']:<18} {run['profile']:<10} {hubs:<28} {run['title'][:40]}"
        )
    return 0


def cmd_status(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    view = client.get(f"/api/runs/{args.run_id}")
    if args.json:
        print(json.dumps(view, ensure_ascii=False, indent=2))
        return 0
    run = view["run"]
    print(f"run      : {run['run_id']}  {run['phase']}  pause={view['pause_state']}")
    print(f"title    : {run['title']}")
    print(f"profile  : {run['profile']}")
    if run.get("run_dir"):
        print(f"files    : {run['run_dir']}")
    if run.get("error"):
        print(f"error    : {run['error']}")
    print("hubs:")
    for hub in view["hubs"]:
        flag = []
        if hub["busy"]:
            flag.append("busy")
        if not hub["submitted_first_draft"]:
            flag.append("no-draft")
        if hub["failure_kind"]:
            flag.append(hub["failure_kind"])
        print(
            f"  {hub['hub_id']}  {hub['status']:<11} rounds={hub['rounds_completed']} "
            f"queued={hub['pending_messages']} delivered={hub['delivered_messages']} "
            f"processed={hub['processed_messages']} skipped={hub['skipped_messages']} "
            f"{' '.join(flag)}"
            + (f"  err={hub['last_error'][:80]}" if hub["last_error"] else "")
        )
    print("proposals:")
    for proposal in view["proposals"]:
        print(
            f"  {proposal['proposal_id']} v{proposal['version']} [{proposal['status']}] "
            f"{proposal['title'][:60]}"
        )
    if view.get("latest_plan"):
        plan = view["latest_plan"]
        print(
            f"plan     : {plan['plan_id']} v{plan['version']} [{plan['status']}] "
            f"sha256={plan['sha256'][:16]}… ready={plan['body'].get('approval_ready')}"
        )
        if plan["body"].get("blocking_failures"):
            print(f"  blocking: {plan['body']['blocking_failures']}")
        if plan["body"].get("workflow") == "branched":
            body = plan["body"]
            for key, label in (
                ("consensus", "consensus"),
                ("alternatives", "alternatives"),
                ("attached_consensus", "attached"),
                ("cross_group_consensus", "cross_group"),
                ("branches", "branches"),
            ):
                for item in body.get(key) or []:
                    extra = f" attached={item['attached_proposals']}" if item.get("attached_proposals") else ""
                    if item.get("attached_to"):
                        extra += f" -> {item['attached_to']}"
                    if item.get("required_groups"):
                        extra += f" groups={item['required_groups']}"
                    if item.get("execution_error"):
                        extra += f" err={item['execution_error']}"
                    print(f"  {label:<12}: {item['id']} ({len(item.get('tasks') or [])} tasks) {item['title']}{extra}")
        for item in plan["body"].get("unresolved") or []:
            print(f"  unresolved: {item}")
    if view.get("approval"):
        approval = view["approval"]
        print(
            f"approved : {approval['plan_id']} v{approval['version']} by {approval['approver']} "
            f"sha256={approval['plan_sha256'][:16]}…"
        )
    if view["dispatches"]:
        print("dispatches:")
        for dispatch in view["dispatches"]:
            counts = (dispatch.get("result") or {}).get("counts") or {}
            print(
                f"  {dispatch['request_key']:<22} {dispatch['state']:<10} "
                f"{dispatch['dispatch_id'] or '-'} {counts or ''}"
            )
    usage = view["usage"]["totals"]
    delivery = view["usage"]["delivery"]
    print(
        f"usage    : turns={usage['turns']} input={usage['input_tokens']} "
        f"output={usage['output_tokens']} cache_read={usage['cache_read_tokens']} "
        f"unknown={usage['unknown_usage_turns']}"
    )
    print(
        f"delivery : full={delivery['full_chars']} delivered={delivery['delivered_chars']} "
        f"rows={delivery['rows']}"
    )
    return 0


def cmd_watch(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)

    def printer(event_type: str, event_id: int | None, payload: dict[str, Any]) -> None:
        if event_type == "hello":
            print(
                f"-- attached run {payload.get('run_id')} from cursor {payload.get('cursor')} "
                f"(max event {payload.get('max_event_id')})"
            )
            return
        if event_type == "keep-alive":
            return
        if event_type == "stream_end":
            print(f"-- run {payload.get('phase')} (event stream closed)")
            return
        stamp = payload.get("ts", "")
        hub = payload.get("hub_id") or "-"
        data = payload.get("data") or {}
        summary = _event_summary(event_type, data)
        print(f"{event_id:>5} {stamp} {event_type:<22} {hub:<2} {summary}")

    client.stream(args.run_id, int(args.after or 0), printer)
    return 0


def _event_summary(event_type: str, data: dict[str, Any]) -> str:
    for key in ("reason", "summary", "claim", "question", "title", "error", "phase"):
        if data.get(key):
            return str(data[key])[:110]
    if event_type == "phase_changed":
        return f"{data.get('from')} -> {data.get('to')}"
    if data.get("card"):
        return str(data["card"].get("headline", ""))[:110]
    return ""


def _control(args, action: str) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    payload = client.post(
        f"/api/runs/{args.run_id}/{action}", {"actor": args.actor}, headers={"X-Actor": args.actor}
    )
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(f"{action}: run={payload['run_id']} phase={payload.get('phase')} "
              f"pause={payload.get('pause_state')}")
    return 0


def cmd_pause(args) -> int:
    return _control(args, "pause")


def cmd_resume(args) -> int:
    return _control(args, "resume")


def cmd_cancel(args) -> int:
    return _control(args, "cancel")


def cmd_approve(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    view = client.get(f"/api/runs/{args.run_id}")
    plan_id = args.plan
    version = args.version
    sha = args.sha256
    if view["run"].get("workflow") == "branched" and (not plan_id or version is None or not sha):
        return _fail("branch approval requires --plan, --version and --sha256 from the reviewed docket", code=2)
    latest = view.get("latest_plan")
    if not plan_id:
        if not latest:
            return _fail("this run has no plan candidate yet", code=1)
        plan_id = latest["plan_id"]
    if version is None:
        if not latest or latest["plan_id"] != plan_id:
            return _fail(f"provide --version for {plan_id}", code=2)
        version = latest["version"]
    if not sha:
        if latest and latest["plan_id"] == plan_id and int(latest["version"]) == int(version):
            sha = latest["sha256"]
        else:
            plans = {(item["plan_id"], int(item["version"])): item for item in view.get("plans") or []}
            match = plans.get((plan_id, int(version)))
            if match is not None:
                sha = match["sha256"]
    if not sha:
        return _fail(
            f"cannot resolve sha256 for {plan_id} v{version}; pass --sha256 explicitly", code=2
        )
    if args.preview:
        preview = client.post(f"/api/runs/{args.run_id}/handoff-preview", {
            "plan_id": plan_id, "version": int(version), "plan_sha256": sha,
            "branches": [] if args.common_only else args.branch,
        })
        print(json.dumps(preview, ensure_ascii=False, indent=2))
        return 0
    payload = client.post(
        f"/api/runs/{args.run_id}/approve",
        {
            "plan_id": plan_id,
            "version": int(version),
            "plan_sha256": sha,
            "approver": args.actor,
            "note": args.note,
            "branches": [] if args.common_only else args.branch,
            "handoff_sha256": args.handoff_sha256,
        },
        headers={"X-Actor": args.actor},
    )
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(
            f"approved: run={args.run_id} plan={plan_id} v{version} phase={payload['phase']}"
        )
    return 0


def cmd_supplement_handoff(args) -> int:
    client = _client_for(_resolve_config(args), args)
    view = client.post(f"/api/runs/{args.run_id}/handoff-supplement", {
        "task_id": args.task, "parent_sha256": args.parent_sha256,
        "clarification": args.clarification, "acceptance": args.acceptance,
    })
    print(json.dumps(view["handoff"], ensure_ascii=False, indent=2))
    return 0


def cmd_message(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    payload = client.post(
        f"/api/runs/{args.run_id}/messages",
        {
            "text": args.text,
            "kind": args.kind,
            "actor": args.actor,
            "constraints": args.constraint or [],
            "goal": args.goal,
            "acceptance": args.acceptance,
        },
        headers={"X-Actor": args.actor},
    )
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def cmd_retry_hub(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    payload = client.post(
        f"/api/runs/{args.run_id}/hubs/{args.hub_id}/retry",
        {"actor": args.actor},
        headers={"X-Actor": args.actor},
    )
    print(
        json.dumps(
            {"run_id": args.run_id, "hub_id": args.hub_id, "phase": payload["phase"]},
            ensure_ascii=False,
        )
    )
    return 0


def cmd_retry_branch(args) -> int:
    client = _client_for(_resolve_config(args), args)
    scope = urllib.parse.quote(args.scope, safe="")
    payload: dict[str, Any] = {"task_id": args.task}
    if getattr(args, "mode", None):
        payload["mode"] = args.mode
    view = client.post(f"/api/runs/{args.run_id}/branches/{scope}/retry", payload)
    print(json.dumps({"run_id": args.run_id, "phase": view["phase"], "scope": args.scope}, ensure_ascii=False))
    return 0


def cmd_select_branch(args) -> int:
    client = _client_for(_resolve_config(args), args)
    scope = urllib.parse.quote(args.scope, safe="")
    choice = client.post(f"/api/runs/{args.run_id}/branches/{scope}/select",
                         {"result_sha256": args.sha256})
    print(json.dumps(choice, ensure_ascii=False, indent=2))
    return 0


def cmd_evidence(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    payload = client.get(f"/api/runs/{args.run_id}/evidence/{args.evidence_id}")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def cmd_confirm_dispatch(args) -> int:
    config = _resolve_config(args)
    client = _client_for(config, args)
    launched = bool(args.launched)
    if not launched and not args.not_launched:
        return _fail("pass --launched or --not-launched", code=2)
    payload = client.post(
        f"/api/runs/{args.run_id}/dispatches/{urllib.parse.quote(args.request_key, safe='')}/confirm",
        {"launched": launched, "actor": args.actor},
        headers={"X-Actor": args.actor},
    )
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


KEY_EVENT_TYPES = {
    "run_created",
    "phase_changed",
    "hub_session",
    "proposal_created",
    "proposal_revised",
    "message_challenge",
    "message_synthesize",
    "evidence_created",
    "evidence_verified",
    "evidence_failed",
    "task_requested",
    "dispatch_started",
    "dispatch_collected",
    "dispatch_uncertain",
    "dispatch_confirmed",
    "plan_candidate",
    "approval_requested",
    "approval_granted",
    "execution_started",
    "delivery_settled",
    "completed",
    "failed",
    "cancelled",
    "recovery",
    "hub_turn_failed",
}


def _num(value: Any) -> str:
    return "-" if value is None else str(value)


def cmd_export_discussion(args) -> int:
    from .discussion import resolve_project_dir, write_discussion

    config = _resolve_config(args)
    try:
        project_dir = resolve_project_dir(str(pathlib.Path(args.project_dir).resolve()))
        store = Store(_resolve_data_dir(config, args) / DB_FILENAME)
        try:
            run = store.run(args.run_id)
            target = write_discussion(store, run, project_dir / "multi-hub-runs" / args.run_id)
        finally:
            store.close()
    except (ValueError, OSError) as exc:
        return _fail(str(exc))
    print(str(target))
    return 0


def render_report_markdown(client: Client, run_id: str) -> str:
    """Fetch a run view and render the owner traceability report as markdown."""
    view = client.get(f"/api/runs/{run_id}")
    run = view["run"]
    lines: list[str] = [
        f"# 可追溯清单 · {run['title']}",
        "",
        f"- run_id: `{run['run_id']}`",
        f"- profile: `{run['profile']}`",
        f"- 阶段: `{view['phase']}`（pause={view['pause_state']}）",
        f"- 创建时间: {run['created_at']}",
        f"- 题面 SHA-256: `{run['task_sha256']}`",
        f"- 硬约束: {'；'.join(run['constraints']) or '（无）'}",
        f"- 角色路由: "
        + "；".join(
            f"{role}={route.get('adapter')}/{route.get('provider')}/{route.get('model')}"
            for role, route in (run.get("roles") or {}).items()
        ),
        "",
        "## 各席会话",
        "",
        "| 席位 | 状态 | 会话 ID | 轮次 | 路由 | 工作区 | 最近错误 |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for hub in view["hubs"]:
        route = hub["route"] or {}
        lines.append(
            f"| {hub['hub_id']} | {hub['status']} | `{hub['session_id'] or '-'}` | "
            f"{hub['rounds_completed']} | {route.get('provider')}/{route.get('model')} | "
            f"`{hub['workdir']}` | {(hub['last_error'] or '-')[:80]} |"
        )
    audit = (view.get("collaboration_audit") or {}).get("per_hub") or {}
    lines += ["", "## 协作有效性审计", "",
              "| 席位 | 提案与修订 | 改变决策的动作 | 采纳或证实的反例 | 独立验证 | 用量占比 | 备注 |",
              "| --- | --- | --- | --- | --- | --- | --- |"]
    for seat, item in audit.items():
        share = item["token_share_pct"]
        lines.append(
            f"| {seat} | {item['proposals_submitted']} | {item['decision_changing_actions']} | "
            f"{item['challenges_confirmed_or_adopted']} | {item['unique_evidence_verified']} | "
            f"{f'{share}%' if share is not None else '—'} | {item['note'] or '—'} |"
        )
    risk = (view.get("propagation_risk") or {}).get("by_proposal") or {}
    lines += ["", "## 未验证依赖传播风险", "",
              "| 候选版本 | 风险 | 已验证依据 | 未验证依据 | 无实证断言 | 未关闭质询 |",
              "| --- | --- | --- | --- | --- | --- |"]
    for ref, item in risk.items():
        unchecked = ", ".join(item["unverified_dependencies"]) or "—"
        challenges = ", ".join(item["open_challenge_ids"]) or "—"
        lines.append(
            f"| `{ref}` | {item['risk_level']} | {item['verified_ancestors']} | "
            f"{unchecked} | {item['unverified_claims']} | {challenges} |"
        )
    lines += [
        "",
        "## 候选版本",
        "",
        "| 候选 | 版本 | 席位 | 状态 | sha256 | 标题 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for item in view["proposal_history"]:
        lines.append(
            f"| `{item['proposal_id']}` | v{item['version']} | {item['hub_id']} | "
            f"{item['status']} | `{(item['sha256'] or '')[:16]}…` | {item['title']} |"
        )
    lines += ["", "## 方案版本与批准", ""]
    for plan in view["plans"]:
        lines.append(
            f"- `{plan['plan_id']}` v{plan['version']} · {plan['status']} · "
            f"编制 {plan['author_hub']} · sha256 `{plan['sha256']}`"
        )
        if plan["body"].get("workflow") == "branched":
            body = plan["body"]
            for key, label in (
                ("consensus", "共用任务"),
                ("alternatives", "全票备选（独立交付）"),
                ("attached_consensus", "随备选挂载的共用任务"),
                ("cross_group_consensus", "跨分歧组联合验证（按所选组合自动触发）"),
                ("branches", "分歧"),
                ("pending", "待确认"),
                ("excluded", "排除"),
            ):
                for item in body.get(key, []):
                    lines.append(f"  - {label} `{item['id']}` · {item['title']}")
    if not view["plans"]:
        lines.append("- （无）")
    approval = view.get("approval")
    lines.append("")
    if approval:
        lines.append(
            f"**批准记录**：`{approval['approval_id']}` · 批准人 {approval['approver']} · "
            f"`{approval['plan_id']}` v{approval['version']} · sha256 `{approval['plan_sha256']}` "
            f"· {approval['created_at']}"
        )
    else:
        lines.append("**批准记录**：尚未批准")
    lines += ["", "## 已提交交付", ""]
    publication = view.get("delivery") or {}
    if publication:
        lines.append(f"`{publication['approval_id']}` · v{publication.get('version', '?')} · `{publication['plan_sha256']}`")
        for scope, outcome in publication.get("scopes", {}).items():
            lines.append(f"- `{scope}` · {outcome['status']} · {outcome.get('error') or ''}")
        for artifact in publication["artifacts"]:
            target = artifact.get("target") or f"{artifact.get('scope', '')}/{artifact['path']}"
            lines.append(f"- `{target}` · `{artifact['sha256']}` · `{artifact.get('absolute_path') or artifact['path']}`")
        if view.get("selected_result"):
            choice = view["selected_result"]
            lines.append(f"- 机主选型 `{choice['scope']}` · `{choice['result_sha256']}`")
    else:
        lines.append("（暂无提交清单）")
    lines += ["", "## 过程证据", "", "| 证据 | 状态 | 来源 | 结论 | 适用条件 | 哈希 / 路径 |",
              "| --- | --- | --- | --- | --- | --- |"]
    for item in view["evidence"]:
        source = f"{item['source_kind']}/{item['hub_id'] or '-'}"
        lines.append(
            f"| `{item['evidence_id']}` | {item['status']} | {source} | "
            f"{item['summary'][:90]} | {(item['conditions'] or '-')[:70]} | "
            f"`{(item['sha256'] or '')[:16]}…`{(chr(10) + item['path']) if item['path'] else ''} |"
        )
    if not view["evidence"]:
        lines.append("| - | - | - | - | - | - |")
    lines += ["", "## 子派发", "",
              "| 请求键 | 席位 | 用途 | 状态 | 派发 ID | counts | 摘要路径 |",
              "| --- | --- | --- | --- | --- | --- | --- |"]
    for item in view["dispatches"]:
        result = item.get("result") or {}
        counts = result.get("counts") or {}
        lines.append(
            f"| `{item['request_key']}` | {item['hub_id']} | {item['purpose']} | {item['state']} | "
            f"`{item['dispatch_id'] or '-'}` | {json.dumps(counts, ensure_ascii=False)} | "
            f"`{result.get('summary_path') or '-'}` |"
        )
    if not view["dispatches"]:
        lines.append("| - | - | - | - | - | - | - |")
    lines += ["", "## 用量与投递", "",
              "| 席位 | 轮次 | 输入 | 输出 | 缓存命中 | 缓存写入 | unknown 轮 |",
              "| --- | --- | --- | --- | --- | --- | --- |"]
    for hub_id, item in view["usage"]["per_hub"].items():
        lines.append(
            f"| {hub_id} | {item['turns']} | {item['input_tokens']} | {item['output_tokens']} | "
            f"{item['cache_read_tokens']} | {item['cache_write_tokens']} | "
            f"{item['unknown_usage_turns']} |"
        )
    totals = view["usage"]["totals"]
    delivery = view["usage"]["delivery"]
    lines += [
        "",
        f"合计：轮次 {totals['turns']}，输入 {totals['input_tokens']}，输出 "
        f"{totals['output_tokens']}，缓存命中 {totals['cache_read_tokens']}，"
        f"unknown 轮 {totals['unknown_usage_turns']}，在途轮 {view['usage'].get('turns_in_flight', 0)}。",
        "",
        f"投递账本：完整消息 {delivery['full_chars']} 字符 → 实际投递 "
        f"{delivery['delivered_chars']} 字符，共 {delivery['rows']} 条收件记录。",
        "",
        "## 逐轮用量（平台新增消息量 / 实际路由 / API 输入与缓存）",
        "",
        "| turn | 席位 | 用途 | 新增消息 | 送入字符 | 输入 tokens | 输出 tokens | "
        "缓存命中 | 缓存写入 | 实际路由 | 开始 | 结束 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for turn in view.get("turns") or []:
        route = turn.get("route") or {}
        lines.append(
            f"| {turn['turn_id']} | {turn['hub_id']} | {turn['purpose']} | "
            f"{len(turn['input_message_ids'])} | {turn['input_chars']} | "
            f"{_num(turn['input_tokens'])} | {_num(turn['output_tokens'])} | "
            f"{_num(turn['cache_read_tokens'])} | {_num(turn['cache_write_tokens'])} | "
            f"{route.get('provider')}/{route.get('model')} | "
            f"{turn['started_at'] or '-'} | {turn['finished_at'] or '-'} |"
        )
    if not view.get("turns"):
        lines.append("| - | - | - | - | - | - | - | - | - | - | - | - |")
    lines += [
        "",
        "## 关键事件",
        "",
        "| event_id | 时间 | 类型 | 席位 | 摘要 |",
        "| --- | --- | --- | --- | --- |",
    ]
    try:
        events_payload = client.get(f"/api/runs/{run_id}/events.json?after=0&limit=20000")
        raw = events_payload.get("events") or view.get("recent_events") or []
    except RuntimeError:
        # An older service build may not expose the JSON event dump; the run
        # view still carries the recent tail, and the stream has every event.
        raw = view.get("recent_events") or []
    for event in raw:
        if event["type"] not in KEY_EVENT_TYPES:
            continue
        detail = event["data"] or {}
        summary = ""
        for key in ("from", "to", "reason", "summary", "claim", "title", "proposal_id",
                    "plan_id", "evidence_id", "dispatch_id", "session_id", "kind"):
            if detail.get(key) not in (None, ""):
                summary += f"{key}={detail[key]}; "
        if event["type"] == "phase_changed":
            summary = f"{detail.get('from')} → {detail.get('to')}"
        lines.append(
            f"| {event['event_id']} | {event['ts']} | {event['type']} | "
            f"{event['hub_id'] or '-'} | {summary[:180]} |"
        )
    return "\n".join(lines) + "\n"


def cmd_report(args) -> int:
    """Render the traceability list the owner hands over for acceptance."""
    config = _resolve_config(args)
    client = _client_for(config, args)
    text = render_report_markdown(client, args.run_id)
    if args.out:
        target = pathlib.Path(args.out)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        print(json.dumps({"report": str(target), "run_id": args.run_id,
                          "bytes": len(text.encode("utf-8"))}, ensure_ascii=False))
    else:
        print(text)
    return 0


def cmd_compare(args) -> int:
    """Run read-only AB/BA double-blind pairwise comparison across candidate branches or deliveries."""
    import urllib.parse

    config = _resolve_config(args)
    client = _client_for(config, args)
    run_id = urllib.parse.quote(str(args.run_id), safe="")
    payload: dict[str, Any] = {"stage": args.stage}
    if args.candidate:
        payload["candidates"] = list(args.candidate)
    if args.route:
        payload["route"] = args.route
    result = client.post(f"/api/runs/{run_id}/compare", payload)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def cmd_env(args) -> int:
    from .adapter_registry import preflight_all
    from .adapters import DshHeadlessAdapter
    from .adms_bridge import AdmsBridge

    config = _resolve_config(args)
    store = Store(_resolve_data_dir(config, args) / DB_FILENAME)
    bridge = AdmsBridge(config, store)
    preflight = preflight_all(config)
    info: dict[str, Any] = {
        "python": sys.version,
        "executable": sys.executable,
        "version": __version__,
        "config_path": config.get("_config_path"),
        "data_dir": str(_resolve_data_dir(config, args)),
        "adms": bridge.preflight(),
        "preflight": preflight,
        "profiles": sorted((config.get("profiles") or {}).keys()),
        "routes": {
            name: {key: route.get(key) for key in ("adapter", "provider", "model", "reasoning")}
            for name, route in (config.get("routes") or {}).items()
        },
    }
    try:
        adapter = DshHeadlessAdapter(
            {"provider": "deepseek-official", "model": "deepseek-flash"},
            config.get("dsh") or {},
            pathlib.Path.cwd(),
        )
        node, bin_path = adapter.resolve_binaries()
        info["dsh"] = {"node": node, "bin": bin_path, "profile": config["dsh"].get("profile")}
    except Exception as exc:
        info["dsh"] = {"error": str(exc)}
    store.close()
    print(json.dumps(info, ensure_ascii=False, indent=2))
    return 0


def cmd_models(args) -> int:
    from .model_catalog import discover_catalog

    print(json.dumps(discover_catalog(_resolve_config(args), force_refresh=args.refresh),
                     ensure_ascii=False, indent=2))
    return 0


# --------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -B -m multi_hub",
        description="Local three-hub collaboration platform (independent drafts, evidence exchange, owner approval).",
    )
    parser.add_argument("--version", action="version", version=f"multi_hub {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(target: argparse.ArgumentParser, *, service: bool = True) -> None:
        target.add_argument("--config", help="path to config JSON (default: ./config.json or ./config.example.json)")
        target.add_argument("--data-dir", help="override the config data_dir")
        if service:
            target.add_argument("--url", help="service base URL (default: from the data dir pid file)")

    up = sub.add_parser("up", help="start the detached local service and wait until ready")
    common(up, service=False)
    up.add_argument("--port", type=int, help="override the configured port")
    up.add_argument("--wait", type=int, default=45, help="seconds to wait for readiness")
    up.set_defaults(func=cmd_up)

    serve = sub.add_parser("serve", help="run the service in the foreground (debugging)")
    common(serve, service=False)
    serve.add_argument("--port", type=int, help="override the configured port")
    serve.set_defaults(func=cmd_serve)

    down = sub.add_parser("down", help="stop the background service")
    common(down, service=False)
    down.set_defaults(func=cmd_down)

    create = sub.add_parser("create", help="submit a task and start a run")
    common(create)
    create.add_argument("--task-file", help="UTF-8 task file")
    create.add_argument("--task", help="inline task text")
    create.add_argument("--project-dir", help="existing project directory for this run and its deliverables")
    create.add_argument("--workflow", choices=["branched", "legacy"], default="branched")
    create.add_argument("--profile", default="mock", help="profile name from the config")
    create.add_argument("--hub", action="append", help="seat ID to create (repeatable)")
    create.add_argument("--seat", action="append", help="seat route override SEAT=route (repeatable)")
    create.add_argument("--sub-route", help="subagent route override (configured route or catalog route)")
    create.add_argument("--review-route", choices=["antigravity-neon", "codex-astra"], help="independent ADMS task reviewer")
    create.add_argument("--review-reasoning", help="task reviewer reasoning effort")
    create.add_argument("--title")
    create.add_argument("--goal", help="durable exploration objective")
    create.add_argument("--acceptance", action="append", help="expected acceptance evidence (repeatable)")
    create.add_argument("--constraint", action="append", help="hard constraint (repeatable)")
    create.add_argument("--preference", action="append", help="owner preference (repeatable)")
    create.add_argument("--limit", action="append", help="run limit override key=value (repeatable)")
    create.add_argument("--idempotency-key")
    create.add_argument("--json", action="store_true")
    create.set_defaults(func=cmd_create)

    listing = sub.add_parser("list", help="list runs")
    common(listing)
    listing.add_argument("--limit", type=int, default=50)
    listing.add_argument("--json", action="store_true")
    listing.set_defaults(func=cmd_list)

    status = sub.add_parser("status", help="show one run")
    common(status)
    status.add_argument("run_id")
    status.add_argument("--json", action="store_true")
    status.set_defaults(func=cmd_status)

    watch = sub.add_parser("watch", help="follow the run's event stream")
    common(watch)
    watch.add_argument("run_id")
    watch.add_argument("--after", type=int, default=0, help="resume from this event id")
    watch.set_defaults(func=cmd_watch)

    for name, func, help_text in (
        ("pause", cmd_pause, "safe pause: stop new model turns and new dispatches"),
        ("resume", cmd_resume, "resume a paused run"),
        ("cancel", cmd_cancel, "cancel the run"),
    ):
        node = sub.add_parser(name, help=help_text)
        common(node)
        node.add_argument("run_id")
        node.add_argument("--actor", default="owner")
        node.add_argument("--json", action="store_true")
        node.set_defaults(func=func)

    approve = sub.add_parser("approve", help="approve one exact plan version")
    common(approve)
    approve.add_argument("run_id")
    approve.add_argument("--plan", help="plan id (default: the current candidate)")
    approve.add_argument("--version", type=int, help="plan version")
    approve.add_argument("--sha256", help="plan sha256 (default: read from the current plan)")
    approve.add_argument("--preview", action="store_true", help="compile the selected handoff without approving")
    approve.add_argument("--handoff-sha256", help="require the exact previewed handoff digest")
    approve.add_argument("--actor", default="owner")
    approve.add_argument("--note")
    selection = approve.add_mutually_exclusive_group()
    selection.add_argument("--branch", action="append", help="approve this branch ID; repeat for multiple")
    selection.add_argument("--common-only", action="store_true", help="approve only consensus work")
    approve.add_argument("--json", action="store_true")
    approve.set_defaults(func=cmd_approve)

    supplement = sub.add_parser("supplement-handoff", help="sign a deferred task against an existing handoff")
    common(supplement)
    supplement.add_argument("run_id")
    supplement.add_argument("--task", required=True)
    supplement.add_argument("--parent-sha256", required=True)
    supplement.add_argument("--clarification", required=True)
    supplement.add_argument("--acceptance", action="append")
    supplement.set_defaults(func=cmd_supplement_handoff)

    message = sub.add_parser("message", help="append an owner instruction or fact")
    common(message)
    message.add_argument("run_id")
    message.add_argument("--text")
    message.add_argument("--goal", help="revise the exploration goal before approval")
    message.add_argument("--acceptance", action="append", help="replace the acceptance list (repeatable)")
    message.add_argument("--kind", default="note", choices=["note", "constraint", "fact"])
    message.add_argument("--constraint", action="append", help="also add a hard constraint")
    message.add_argument("--actor", default="owner")
    message.set_defaults(func=cmd_message)

    evidence = sub.add_parser("evidence", help="read one evidence record")
    common(evidence)
    evidence.add_argument("run_id")
    evidence.add_argument("evidence_id")
    evidence.set_defaults(func=cmd_evidence)

    retry = sub.add_parser("retry-hub", help="put a failed/timeout/unavailable seat back to work")
    common(retry)
    retry.add_argument("run_id")
    retry.add_argument("hub_id")
    retry.add_argument("--actor", default="owner")
    retry.set_defaults(func=cmd_retry_hub)

    retry_branch = sub.add_parser("retry-branch", help="retry one failed ADMS task or resume an interrupted scope")
    common(retry_branch)
    retry_branch.add_argument("run_id")
    retry_branch.add_argument("scope")
    retry_branch.add_argument("--task", help="native ADMS task_id; omit for an interrupted dispatch")
    retry_branch.add_argument(
        "--mode",
        choices=["task", "retry_failed", "review_only", "rerun_scope"],
        help="retry mode: task (single task), retry_failed (failed tasks), review_only (re-verify artifacts), or rerun_scope (fresh rerun)",
    )
    retry_branch.set_defaults(func=cmd_retry_branch)

    select_branch = sub.add_parser("select-branch", help="record the owner's choice of a verified result")
    common(select_branch)
    select_branch.add_argument("run_id")
    select_branch.add_argument("scope")
    select_branch.add_argument("--sha256", required=True, help="result_sha256 of the reviewed scope")
    select_branch.set_defaults(func=cmd_select_branch)

    confirm = sub.add_parser(
        "confirm-dispatch", help="resolve a dispatch whose launch could not be proven"
    )
    common(confirm)
    confirm.add_argument("run_id")
    confirm.add_argument("request_key")
    confirm.add_argument("--launched", action="store_true")
    confirm.add_argument("--not-launched", action="store_true")
    confirm.add_argument("--actor", default="owner")
    confirm.set_defaults(func=cmd_confirm_dispatch)

    env = sub.add_parser("env", help="print interpreter, DSH and ad-multi-sys inventory")
    common(env, service=False)
    env.set_defaults(func=cmd_env)

    models = sub.add_parser("models", help="list locally discoverable models and reasoning levels")
    common(models, service=False)
    models.add_argument("--refresh", action="store_true", help="bypass the catalog cache")
    models.set_defaults(func=cmd_models)

    report = sub.add_parser(
        "report", help="render the traceability list (sessions, candidates, approvals, dispatches)"
    )
    common(report)
    report.add_argument("run_id")
    report.add_argument("--out", help="write the Markdown report to this path")
    report.set_defaults(func=cmd_report)

    compare = sub.add_parser(
        "compare", help="read-only AB/BA double-blind pairwise comparison of candidate branches or deliveries"
    )
    common(compare)
    compare.add_argument("run_id")
    compare.add_argument("--stage", choices=["docket", "delivery"], default="docket")
    compare.add_argument("--candidate", action="append", help="candidate branch/scope ID (repeatable, max 6)")
    compare.add_argument("--route", help="optional judge route override")
    compare.set_defaults(func=cmd_compare)

    export = sub.add_parser("export-discussion", help="save an existing run's discussion into a project directory")
    common(export, service=False)
    export.add_argument("run_id")
    export.add_argument("--project-dir", required=True)
    export.set_defaults(func=cmd_export_discussion)

    return parser


def main(argv: Iterable[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        return int(args.func(args) or 0)
    except ConfigError as exc:
        return _fail(str(exc), code=2)
    except ConnectionError as exc:
        return _fail(str(exc), code=1)
    except RuntimeError as exc:
        return _fail(str(exc), code=1)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
