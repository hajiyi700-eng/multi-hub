"""Local HTTP API, SSE event stream and static dashboard.

Binds to 127.0.0.1 only and serves the same process the CLI talks to. The board
and the CLI are two clients of one service; neither holds state of its own.
"""

from __future__ import annotations

import hmac
import http.server
import json
import mimetypes
import pathlib
import socketserver
import threading
import time
import traceback
from typing import Any, Callable
from urllib.parse import unquote, unquote_plus

from .adms_bridge import BridgeError
from .config import ConfigError, adms_sub_choices, reasoning_choices
from .protocol import ProtocolError
from .scheduler import RunStateError
from .store import StoreError, dumps, loads, now_iso

STATIC_DIR = pathlib.Path(__file__).resolve().parent / "static"
MAX_BODY_BYTES = 4 * 1024 * 1024


class HttpError(Exception):
    def __init__(self, status: int, message: str, *, detail: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.detail = detail or {}


class Api:
    """Route table over the scheduler and the store."""

    def __init__(self, scheduler, store, server_state: dict[str, Any]):
        self.scheduler = scheduler
        self.store = store
        self.state = server_state

    # ------------------------------------------------------------- dispatch

    def handle(self, method: str, path: str, query: dict[str, str], head: dict[str, str], body: bytes):
        parts = [unquote(part) for part in path.split("/") if part]
        if parts[:1] != ["api"]:
            raise HttpError(404, f"no route for {path}")
        parts = parts[1:]
        if not parts:
            raise HttpError(404, "missing API path")
        if parts[0] == "health":
            return self.health()
        if parts[0] == "shutdown" and method != "POST":
            raise HttpError(405, "shutdown requires an authorized POST")
        if method != "GET":
            self._require_operator(head)
        if parts[0] == "runs":
            return self.runs(method, parts[1:], query, head, body)
        if parts[0] == "meta":
            return self.meta(query)
        if parts[0] == "shutdown":
            stop = self.state.get("stop_event")
            if stop is not None:
                stop.set()
            self.store.notify_change()
            return 200, {"ok": True, "stopping": True, "pid": self.state.get("pid")}
        raise HttpError(404, f"unknown API path /api/{'/'.join(parts)}")

    def _require_operator(self, head: dict[str, str]) -> None:
        """Every mutating call must carry the local operator credential.

        The `actor` field in a request body is a label for the audit trail, not
        an authorization: it is checked here, against a token that only this
        machine's CLI and the same-origin board hold.
        """
        expected = self.state.get("operator_token")
        if not expected:
            raise HttpError(
                503, "operator credential is not configured; restart the service"
            )
        presented = head.get("x-operator-token") or ""
        if not presented or not hmac.compare_digest(str(presented), str(expected)):
            raise HttpError(
                401,
                "missing or invalid operator credential",
                detail={"kind": "unauthorized"},
            )

    @property
    def operator_name(self) -> str:
        return str(self.state.get("operator") or "owner")

    def health(self) -> tuple[int, Any]:
        return 200, {
            "ok": True,
            "service": "multi-hub",
            "pid": self.state.get("pid"),
            "started_at": self.state.get("started_at"),
            "url": self.state.get("url"),
            "data_dir": str(self.state.get("data_dir")),
            "server_time": now_iso(),
            "scheduler": {
                "tick_count": getattr(self.scheduler, "_tick_count", None),
                "started_at": getattr(self.scheduler, "started_at", None),
            },
        }

    def meta(self, query: dict[str, str] | None = None) -> tuple[int, Any]:
        from .adapter_registry import adapter_labels, preflight_all
        from .config import TASK_REVIEW_ROUTES, resolve_task_review
        from .model_catalog import catalog_reasoning_choices, discover_catalog

        config = self.scheduler.config
        force = str((query or {}).get("refresh") or "").strip().lower() in {"1", "true", "yes"}
        catalog = discover_catalog(config, force_refresh=force)
        pipeline = (config.get("review") or {}).get("pipeline") or {}
        review_policy = None
        review_error: str | None = None
        if pipeline.get("enabled"):
            try:
                review_policy = resolve_task_review(config, None)
            except ConfigError as exc:
                review_error = str(exc)
        choices_map: dict[str, list[str]] = {}
        calibrated_map: dict[str, bool] = {}
        for name, route in (config.get("routes") or {}).items():
            efforts, calibrated = catalog_reasoning_choices(config, route, catalog=catalog)
            choices_map[name] = efforts
            calibrated_map[name] = calibrated
        for item in catalog.get("dynamic_routes") or []:
            rname = item["route_name"]
            choices_map[rname] = list(item.get("efforts") or [])
            calibrated_map[rname] = bool(item.get("calibrated", True))
        task_review_meta = None
        if pipeline.get("enabled"):
            task_review_meta = {
                "default": review_policy["reviewer"] if review_policy else None,
                "choices": [name for name in TASK_REVIEW_ROUTES if name in (config.get("routes") or {})],
                **({"error": review_error} if review_error else {}),
            }
        return 200, {
            "profiles": sorted((config.get("profiles") or {}).keys()),
            "routes": config.get("routes") or {},
            "adapter_labels": adapter_labels(),
            "preflight": preflight_all(config),
            "seat_defaults": {name: {"hub": profile["hub"], "seats": profile.get("seats") or {}}
                              for name, profile in (config.get("profiles") or {}).items()},
            "sub_defaults": {name: profile.get("sub")
                             for name, profile in (config.get("profiles") or {}).items()},
            "adms_sub_routes": adms_sub_choices(config),
            "task_review": task_review_meta,
            "reasoning_choices": choices_map,
            "reasoning_calibrated": calibrated_map,
            "model_catalog": {
                "calibrated": catalog.get("calibrated") or {},
                "dynamic_routes": catalog.get("dynamic_routes") or [],
                "refreshed_at": catalog.get("refreshed_at"),
            },
            "pricing_configured": sorted((config.get("pricing") or {}).keys()),
            "defaults": self.scheduler.limits_defaults,
            "adms": self.scheduler.bridge.preflight(),
            "config_path": config.get("_config_path"),
        }

    # ----------------------------------------------------------------- runs

    def runs(
        self,
        method: str,
        parts: list[str],
        query: dict[str, str],
        head: dict[str, str],
        body: bytes,
    ):
        if not parts:
            if method == "GET":
                limit = _parse_int(query.get("limit"), 50, name="limit", minimum=1)
                return 200, {"runs": self.scheduler.list_runs(limit)}
            if method == "POST":
                return self.create_run(head, body)
            raise HttpError(405, f"{method} not allowed on /api/runs")
        run_id = parts[0]
        rest = parts[1:]
        run = self.store.run_or_none(run_id)
        if run is None:
            raise HttpError(404, f"unknown run: {run_id}")
        if not rest:
            if method != "GET":
                raise HttpError(405, f"{method} not allowed")
            return 200, self.scheduler.run_view(run_id)
        action = rest[0]
        if action == "events":
            if method != "GET":
                raise HttpError(405, "events is read-only")
            raise _StreamEvents(run_id)
        if action == "events.json":
            if method != "GET":
                raise HttpError(405, "events is read-only")
            after = _parse_int(query.get("after"), 0, name="after", minimum=0)
            limit = min(20000, _parse_int(query.get("limit"), 2000, name="limit", minimum=1))
            events = self.store.events(run_id, after_id=after, limit=limit)
            return 200, {
                "run_id": run_id,
                "after": after,
                "count": len(events),
                "cursor": self.store.max_event_id(run_id),
                "events": events,
            }
        if action == "evidence":
            if method != "GET":
                raise HttpError(405, "evidence is read-only")
            if len(rest) < 2:
                return 200, {"evidence": self.store.evidence_list(run_id)}
            item = self.store.evidence(run_id, rest[1])
            if item is None:
                raise HttpError(404, f"unknown evidence: {rest[1]}")
            return 200, item
        if method != "POST":
            raise HttpError(405, f"{method} not allowed on /api/runs/{run_id}/{action}")
        if action == "messages":
            return self.post_message(run_id, head, body)
        if action == "pause":
            view = self.scheduler.pause(run_id, actor=self.operator_name)
            return 200, {"run_id": run_id, "phase": view["phase"], "pause_state": view["pause_state"], "view": view}
        if action == "resume":
            view = self.scheduler.resume(run_id, actor=self.operator_name)
            return 200, {"run_id": run_id, "phase": view["phase"], "pause_state": view["pause_state"], "view": view}
        if action == "cancel":
            view = self.scheduler.cancel(run_id, actor=self.operator_name)
            return 200, {"run_id": run_id, "phase": view["phase"], "view": view}
        if action == "approve":
            return self.approve(run_id, head, body)
        if action == "handoff-preview":
            payload = _json_body(body)
            return 200, self.scheduler.preview_handoff(
                run_id,
                plan_id=str(payload.get("plan_id") or ""),
                version=_parse_int(payload.get("version"), None, name="version", minimum=1),
                plan_sha256=str(payload.get("plan_sha256") or ""),
                branches=payload.get("branches"),
            )
        if action == "handoff-supplement":
            payload = _json_body(body)
            return 200, self.scheduler.supplement_handoff(
                run_id, str(payload.get("task_id") or ""), actor=self.operator_name,
                parent_sha256=str(payload.get("parent_sha256") or ""),
                clarification=payload.get("clarification"), acceptance=payload.get("acceptance"),
            )
        if action == "compare":
            payload = _json_body(body)
            candidates = payload.get("candidates")
            if candidates is not None and (
                not isinstance(candidates, list) or any(not isinstance(x, str) for x in candidates)
            ):
                raise HttpError(400, "'candidates' must be an array of strings")
            result = self.scheduler.compare_candidates(
                run_id,
                stage=str(payload.get("stage") or "docket"),
                candidates=candidates,
                route=payload.get("route"),
            )
            return 200, result
        if action == "branches" and len(rest) == 3 and rest[2] == "repair":
            payload = _json_body(body)
            return 200, self.scheduler.queue_branch_repair(
                run_id, rest[1], actor=self.operator_name, fingerprint=str(payload.get("fingerprint") or ""),
                kind=str(payload.get("kind") or ""), paths=payload.get("paths"),
                rationale=payload.get("rationale"), task_id=payload.get("task_id"),
            )
        if action == "branches" and len(rest) == 3 and rest[2] == "diagnose":
            payload = _json_body(body)
            fingerprint = str(payload.get("fingerprint") or "")
            result = self.scheduler.diagnose_branch_repair(run_id, rest[1], fingerprint=fingerprint)
            if payload.get("queue_repair") is True and result["kind"] in {
                "targeted_subtask_repair", "branch_integration_repair"
            }:
                self.scheduler.queue_branch_repair(
                    run_id, rest[1], actor="branch-review", fingerprint=fingerprint, kind=result["kind"],
                    paths=result["paths"], rationale=result["rationale"], task_id=result.get("task_id"),
                )
                result = {**result, "repair_queued": True}
            return 200, result
        if action == "branches" and len(rest) == 3 and rest[2] == "review-probe":
            payload = _json_body(body)
            result = self.scheduler.diagnose_branch_repair(
                run_id, rest[1], fingerprint=str(payload.get("fingerprint") or ""), diagnostic=True,
            )
            self.scheduler.retry_branch_task(run_id, rest[1], None, actor=self.operator_name, mode="review_only")
            return 200, result
        if action == "branches" and len(rest) == 3 and rest[2] == "reconsider":
            payload = _json_body(body)
            return 201, self.scheduler.open_reconsideration(
                run_id, rest[1], fingerprint=str(payload.get("fingerprint") or ""),
                assumption=payload.get("assumption"),
            )
        if action == "branches" and len(rest) == 3 and rest[2] == "retry":
            payload = _json_body(body)
            view = self.scheduler.retry_branch_task(
                run_id,
                rest[1],
                payload.get("task_id"),
                actor=self.operator_name,
                mode=payload.get("mode"),
            )
            return 200, view
        if action == "branches" and len(rest) == 3 and rest[2] == "select":
            payload = _json_body(body)
            result = self.scheduler.select_branch_result(run_id, rest[1], payload.get("result_sha256"),
                                                         actor=self.operator_name)
            return 200, result
        if action == "dispatches" and len(rest) >= 3 and rest[2] == "confirm":
            request_key = rest[1]
            payload = _json_body(body)
            dispatch_rec = self.store.dispatch(request_key)
            if dispatch_rec is None or dispatch_rec["run_id"] != run_id:
                raise HttpError(404, f"dispatch {request_key} does not belong to {run_id}")
            if not isinstance(payload.get("launched"), bool):
                raise HttpError(400, "confirm requires boolean 'launched'")
            result = self.scheduler.confirm_dispatch(
                request_key,
                launched=payload["launched"],
                actor=_actor(head, body, payload),
            )
            return 200, {"request_key": request_key, "dispatch": result}
        if action == "turns" and len(rest) >= 3 and rest[2] == "interrupt":
            payload = _json_body(body)
            view = self.scheduler.interrupt_turn(
                run_id, rest[1], actor=self.operator_name, reason=payload.get("reason")
            )
            return 200, {"run_id": run_id, "turn_id": rest[1], "phase": view["phase"]}
        if action == "dispatches" and len(rest) >= 3 and rest[2] == "interrupt":
            payload = _json_body(body)
            view = self.scheduler.interrupt_dispatch(
                run_id, rest[1], actor=self.operator_name, reason=payload.get("reason")
            )
            return 200, {"run_id": run_id, "request_key": rest[1], "phase": view["phase"]}
        if action == "hubs" and len(rest) >= 3 and rest[2] == "retry":
            hub_id = rest[1]
            view = self.scheduler.retry_hub(run_id, hub_id, actor=_actor(head, body))
            return 200, {"run_id": run_id, "hub_id": hub_id, "phase": view["phase"], "view": view}
        raise HttpError(404, f"unknown action: {action}")

    def create_run(self, head: dict[str, str], body: bytes):
        payload = _json_body(body)
        task_body = payload.get("task") or payload.get("task_body")
        task_path = payload.get("task_file") or payload.get("task_path")
        project_dir = payload.get("project_dir")
        if not task_body and task_path:
            path = pathlib.Path(str(task_path))
            if path.is_dir():
                raise HttpError(400, "任务文件路径需要具体文件。工作文件夹请填到「任务工作目录」。")
            if not path.is_file():
                raise HttpError(400, f"task file not found: {path}")
            task_body = path.read_text(encoding="utf-8-sig")
        if project_dir is None and task_path and pathlib.Path(str(task_path)).is_file():
            project_dir = str(pathlib.Path(str(task_path)).resolve().parent)
        if not task_body:
            raise HttpError(400, "provide 'task' or 'task_file'")
        constraints = payload.get("constraints") or []
        if isinstance(constraints, str):
            constraints = [constraints]
        preferences = payload.get("preferences") or []
        if isinstance(preferences, str):
            preferences = [preferences]
        idempotency_key = head.get("idempotency-key") or payload.get("idempotency_key")
        import hashlib

        digest = hashlib.sha256(dumps(payload).encode("utf-8")).hexdigest() if idempotency_key else None
        view = self.scheduler.create_run(
            task_body=task_body,
            task_title=payload.get("title"),
            task_path=str(task_path) if task_path else None,
            project_dir=project_dir,
            goal=payload.get("goal"),
            acceptance=payload.get("acceptance"),
            constraints=list(constraints),
            preferences=list(preferences),
            profile=payload.get("profile") or "mock",
            limits=payload.get("limits") or {},
            seat_routes=payload.get("seat_routes"),
            sub_route=payload.get("sub_route"),
            review_route=payload.get("review_route"),
            idempotency_key=idempotency_key,
            request_sha256=digest,
        )
        return 201, view

    def post_message(self, run_id: str, head: dict[str, str], body: bytes):
        payload = _json_body(body)
        text = payload.get("text") or payload.get("body") or payload.get("goal")
        if not text:
            raise HttpError(400, "message 'text' is required")
        constraints = payload.get("constraints")
        if constraints is not None:
            if not isinstance(constraints, list) or any(not isinstance(item, str) for item in constraints):
                raise HttpError(400, "'constraints' must be an array of strings")
        idempotency_key = head.get("idempotency-key") or payload.get("idempotency_key")
        import hashlib

        digest = hashlib.sha256(dumps(payload).encode("utf-8")).hexdigest() if idempotency_key else None
        result = self.scheduler.append_user_message(
            run_id,
            text=str(text),
            kind=str(payload.get("kind") or "note"),
            actor=_actor(head, body, payload),
            constraints=constraints if constraints else None,
            goal=payload.get("goal"),
            acceptance=payload.get("acceptance"),
            idempotency_key=idempotency_key,
            request_sha256=digest,
        )
        return 201, result

    def approve(self, run_id: str, head: dict[str, str], body: bytes):
        payload = _json_body(body)
        for field in ("plan_id", "version", "plan_sha256"):
            if payload.get(field) in (None, ""):
                raise HttpError(400, f"approve requires {field!r}")
        version = _parse_int(payload.get("version"), None, name="version", minimum=1)
        view = self.scheduler.approve(
            run_id,
            plan_id=str(payload["plan_id"]),
            version=version,
            plan_sha256=str(payload["plan_sha256"]),
            approver=self.operator_name,
            note=payload.get("note"),
            branches=payload.get("branches"),
            handoff_sha256=payload.get("handoff_sha256"),
        )
        return 200, {
            "run_id": run_id,
            "phase": view["phase"],
            "approval": view.get("approval"),
            "view": view,
        }


class _StreamEvents(Exception):
    """Control-flow marker: the handler should switch to SSE mode."""

    def __init__(self, run_id: str):
        super().__init__("stream")
        self.run_id = run_id


def _parse_int(
    raw: Any,
    default: int | None,
    *,
    name: str,
    minimum: int | None = None,
) -> int:
    if raw is None or raw == "":
        if default is None:
            raise HttpError(400, f"invalid {name}: expected integer")
        value = default
    elif isinstance(raw, bool):
        raise HttpError(400, f"invalid {name}: expected integer")
    elif isinstance(raw, int):
        value = raw
    elif isinstance(raw, str):
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise HttpError(400, f"invalid {name}: expected integer") from exc
    else:
        raise HttpError(400, f"invalid {name}: expected integer")
    if minimum is not None and value < minimum:
        raise HttpError(400, f"invalid {name}: must be >= {minimum}")
    return value


def _json_body(body: bytes) -> dict[str, Any]:
    if not body:
        return {}
    try:
        payload = json.loads(body.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HttpError(400, f"request body is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise HttpError(400, "request body must be a JSON object")
    return payload


def _actor(head: dict[str, str], body: bytes, payload: dict[str, Any] | None = None) -> str:
    if payload and payload.get("actor"):
        return str(payload["actor"])
    if head.get("x-actor"):
        return head["x-actor"]
    return "owner"


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "multi-hub/0.1"
    protocol_version = "HTTP/1.1"

    # -- plumbing ---------------------------------------------------------

    def log_message(self, fmt: str, *args: Any) -> None:  # quieter default
        line = f"{self.address_string()} {fmt % args}"
        sink = getattr(self.server, "log_sink", None)
        if sink:
            sink(line)

    def handle(self) -> None:
        """A client that walks away mid-stream is normal, not an error."""
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
            pass
        finally:
            store = getattr(self.server, "store", None)
            if store is not None:
                store.close_thread()

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        self._dispatch("POST")

    def do_OPTIONS(self) -> None:  # noqa: N802 - http.server API
        self._send_json(204, {})

    # -- request handling -------------------------------------------------

    def _dispatch(self, method: str) -> None:
        path, _, raw_query = self.path.partition("?")
        query = _parse_query(raw_query)
        head = {key.lower(): value for key, value in self.headers.items()}
        try:
            if path.startswith("/api/"):
                body = self._read_body()
                api: Api = self.server.api
                try:
                    status, payload = api.handle(method, path, query, head, body)
                except _StreamEvents as stream:
                    self._serve_events(stream.run_id, query, head)
                    return
                self._send_json(status, payload)
                return
            if method == "GET":
                self._serve_static(path)
                return
            self._send_json(405, {"error": {"message": f"{method} not allowed"}})
        except HttpError as exc:
            self._send_json(exc.status, {"error": {"message": exc.message, **exc.detail}})
        except (RunStateError, BridgeError) as exc:
            self._send_json(409, {"error": {"message": str(exc), "kind": "conflict"}})
        except (ProtocolError, ConfigError) as exc:
            self._send_json(400, {"error": {"message": str(exc), "kind": "protocol"}})
        except StoreError as exc:
            self._send_json(404, {"error": {"message": str(exc), "kind": "not_found"}})
        except (BrokenPipeError, ConnectionResetError):  # pragma: no cover
            pass
        except Exception:  # pragma: no cover - surfaced to the client
            detail = traceback.format_exc()
            self._send_json(500, {"error": {"message": "internal error", "detail": detail[-2000:]}})

    def _read_body(self) -> bytes:
        raw_values = self.headers.get_all("content-length") if hasattr(self.headers, "get_all") else None
        if raw_values is not None:
            if not raw_values:
                return b""
            if len(raw_values) > 1:
                self.close_connection = True
                raise HttpError(400, "invalid Content-Length")
            raw_length = raw_values[0]
        else:
            raw_length = self.headers.get("content-length")
            if raw_length is None:
                return b""
        text = str(raw_length).strip()
        if not text or not (text.isascii() and text.isdigit()):
            self.close_connection = True
            raise HttpError(400, "invalid Content-Length")
        length = int(text)
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            raise HttpError(413, "request body too large")
        return self.rfile.read(length) if length else b""

    def _send_json(self, status: int, payload: Any) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):  # pragma: no cover
            pass

    def _serve_static(self, path: str) -> None:
        relative = path.lstrip("/") or "index.html"
        if relative in {"", "/"}:
            relative = "index.html"
        candidate = (STATIC_DIR / relative).resolve()
        try:
            candidate.relative_to(STATIC_DIR.resolve())
        except ValueError:
            raise HttpError(403, "path escapes the static root") from None
        if not candidate.is_file():
            raise HttpError(404, f"not found: /{relative}")
        raw = candidate.read_bytes()
        if candidate.name == "index.html":
            # The board is same-origin, so it gets the operator credential from
            # this injected meta tag; a cross-origin page cannot read it.
            token = str(self.server.api.state.get("operator_token") or "")
            raw = raw.replace(b"__OPERATOR_TOKEN__", token.encode("utf-8"))
        mime, _ = mimetypes.guess_type(str(candidate))
        if not mime:
            mime = {
                ".js": "text/javascript",
                ".css": "text/css",
                ".html": "text/html",
                ".json": "application/json",
                ".svg": "image/svg+xml",
            }.get(candidate.suffix.lower(), "application/octet-stream")
        if mime.startswith("text/") or mime in {
            "application/json",
            "text/javascript",
            "image/svg+xml",
        }:
            mime += "; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    # -- SSE --------------------------------------------------------------

    def _serve_events(self, run_id: str, query: dict[str, str], head: dict[str, str]) -> None:
        store = self.server.store
        cursor = 0
        raw_cursor = head.get("last-event-id") or query.get("after") or query.get("cursor") or "0"
        try:
            cursor = max(0, int(raw_cursor))
        except ValueError:
            cursor = 0
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        self.close_connection = True
        stop = threading.Event()
        server_stop = self.server.api.state.get("stop_event")
        try:
            self._write_event(
                "hello",
                {
                    "run_id": run_id,
                    "cursor": cursor,
                    "max_event_id": store.max_event_id(),
                    "server_time": now_iso(),
                },
                event_id=None,
            )
            last_beat = time.time()
            seq = store.change_seq()
            while not stop.is_set() and not (server_stop is not None and server_stop.is_set()):
                events = store.events(run_id, after_id=cursor, limit=200)
                for event in events:
                    cursor = event["event_id"]
                    self._write_event(event["type"], event, event_id=event["event_id"])
                if events:
                    last_beat = time.time()
                elif time.time() - last_beat > 12:
                    self._write_comment("keep-alive")
                    last_beat = time.time()
                run = store.run_or_none(run_id)
                if run is not None and run["phase"] in {"completed", "failed", "cancelled"} and not events:
                    self._write_event(
                        "stream_end",
                        {"run_id": run_id, "phase": run["phase"], "cursor": cursor},
                        event_id=None,
                    )
                    break
                seq = store.wait_for_change(seq, timeout=0.5)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            store.close_thread()

    def _write_event(self, event_type: str, payload: Any, *, event_id: int | None) -> None:
        lines = []
        if event_id is not None:
            lines.append(f"id: {event_id}")
        lines.append(f"event: {event_type}")
        body = json.dumps(payload, ensure_ascii=False)
        for chunk in body.splitlines() or [""]:
            lines.append(f"data: {chunk}")
        lines.append("")
        lines.append("")
        self.wfile.write("\n".join(lines).encode("utf-8"))
        self.wfile.flush()

    def _write_comment(self, text: str) -> None:
        self.wfile.write(f": {text}\n\n".encode("utf-8"))
        self.wfile.flush()


def _parse_query(raw: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for pair in raw.split("&"):
        if not pair:
            continue
        key, _, value = pair.partition("=")
        out[unquote_plus(key)] = unquote_plus(value)
    return out


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, scheduler, store, state: dict[str, Any]):
        self.api = Api(scheduler, store, state)
        self.store = store
        self.log_sink: Callable[[str], None] | None = None
        super().__init__(address, Handler)

    def shutdown(self) -> None:
        stop = self.api.state.get("stop_event")
        if stop is not None:
            stop.set()
        self.store.notify_change()
        super().shutdown()


def serve(
    scheduler,
    store,
    *,
    host: str = "127.0.0.1",
    port: int = 8787,
    state: dict[str, Any] | None = None,
    ready_event: threading.Event | None = None,
) -> Server:
    state = state if state is not None else {}
    server = Server((host, port), scheduler, store, state)
    state["url"] = f"http://{host}:{server.server_address[1]}"
    state["port"] = server.server_address[1]
    if ready_event is not None:
        ready_event.set()
    return server
