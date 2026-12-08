"""A06: HTTP surface, SSE replay without duplicates, static board."""

from __future__ import annotations

import json
import pathlib
import threading
import time
import unittest
import urllib.error
import urllib.request

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub import server as server_module


class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = temp_dir()
        cls.config_path = write_config(cls.tmp, mock={"block_until": 0})
        cls.fixture = write_fixture(cls.tmp)
        cls.platform = Platform(cls.config_path)
        cls.state = {
            "pid": 0,
            "started_at": "test",
            "data_dir": str(cls.platform.data_dir),
            "operator_token": "test-operator-token",
            "operator": "owner",
        }
        cls.httpd = server_module.serve(
            cls.platform.scheduler,
            cls.platform.store,
            host="127.0.0.1",
            port=0,
            state=cls.state,
        )
        cls.thread = threading.Thread(
            target=cls.httpd.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True
        )
        cls.thread.start()
        cls.base = cls.state["url"]
        cls.platform.scheduler.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.platform.stop()

    def _request(self, method, path, payload=None, headers=None):
        data = None
        request_headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            request_headers["Content-Type"] = "application/json; charset=utf-8"
        if method != "GET":
            request_headers.setdefault("X-Operator-Token", "test-operator-token")
        request_headers.update(headers or {})
        request = urllib.request.Request(
            f"{self.base}{path}", data=data, headers=request_headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8") or "{}")

    def test_health(self):
        status, payload = self._request("GET", "/api/health")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])

    def test_static_board_is_served(self):
        with urllib.request.urlopen(f"{self.base}/", timeout=10) as response:
            body = response.read().decode("utf-8")
        self.assertEqual(response.status, 200)
        self.assertIn("multi-hub", body)
        with urllib.request.urlopen(f"{self.base}/app.js", timeout=10) as response:
            js = response.read().decode("utf-8")
        self.assertIn("startStream", js)

    def test_create_and_read_back(self):
        status, view = self._request(
            "POST",
            "/api/runs",
            {"task": "接口测试任务", "profile": "mock", "constraints": ["c1"]},
            headers={"Idempotency-Key": "http-1"},
        )
        self.assertEqual(status, 201)
        run_id = view["run"]["run_id"]
        status, again = self._request(
            "POST",
            "/api/runs",
            {"task": "接口测试任务", "profile": "mock", "constraints": ["c1"]},
            headers={"Idempotency-Key": "http-1"},
        )
        self.assertEqual(again["run"]["run_id"], run_id, "idempotency key must replay")
        status, fetched = self._request("GET", f"/api/runs/{run_id}")
        self.assertEqual(status, 200)
        self.assertEqual(fetched["run"]["run_id"], run_id)
        self.assertIn("recent_events", fetched)
        self.assertIn("cursor", fetched)

    def test_unknown_run_is_404(self):
        status, payload = self._request("GET", "/api/runs/run_9999")
        self.assertEqual(status, 404)
        self.assertIn("message", payload["error"])

    def test_project_directory_holds_seats_and_discussion(self):
        project = self.tmp / "实际项目 路径"
        project.mkdir()
        status, view = self._request("POST", "/api/runs", {
            "task_file": str(self.fixture), "project_dir": str(project), "profile": "mock",
        })
        self.assertEqual(status, 201, view)
        run_id = view["run"]["run_id"]
        folder = project / "multi-hub-runs" / run_id
        self.assertEqual(pathlib.Path(view["run"]["run_dir"]), folder)
        self.assertTrue((folder / "task.json").is_file())
        self.assertTrue(all(pathlib.Path(hub["workdir"]).is_relative_to(folder) for hub in view["hubs"]))
        self.assertFalse((self.platform.data_dir / "runs" / run_id).exists())

        note = "项目讨论文件应包含这条追加意见。"
        status, _ = self._request("POST", f"/api/runs/{run_id}/messages", {"text": note})
        self.assertEqual(status, 201)
        wait_until(lambda: note in (folder / "discussion.md").read_text(encoding="utf-8"), timeout=20)
        history = json.loads((folder / "discussion.json").read_text(encoding="utf-8"))
        self.assertTrue(any(note in str(message["payload"]) for message in history["messages"]))

    def test_bad_json_is_400(self):
        request = urllib.request.Request(
            f"{self.base}/api/runs",
            data=b"{not json",
            # Authorised first: credential checks precede body parsing.
            headers={"Content-Type": "application/json", "X-Operator-Token": "test-operator-token"},
            method="POST",
        )
        try:
            urllib.request.urlopen(request, timeout=10)
            self.fail("expected HTTPError")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 400)

    def test_sse_replay_is_complete_and_ordered(self):
        status, view = self._request(
            "POST", "/api/runs", {"task": "事件流测试", "profile": "mock"}
        )
        run_id = view["run"]["run_id"]
        wait_until(
            lambda: self.platform.store.run(run_id)["phase"] in {"exchanging", "awaiting_approval"},
            timeout=120,
            message="run produces events",
        )
        ids = self._collect_sse(run_id, after=0, stop_after=20)
        self.assertTrue(ids)
        self.assertEqual(ids, sorted(ids), "event ids must be increasing")
        self.assertEqual(len(ids), len(set(ids)), "each event id must appear once")
        midpoint = ids[len(ids) // 2]
        tail = self._collect_sse(run_id, after=midpoint, stop_after=5)
        self.assertTrue(all(event_id > midpoint for event_id in tail))
        self.assertFalse(set(tail) & set(ids[: ids.index(midpoint) + 1]))

    def _collect_sse(self, run_id, *, after: int, stop_after: int) -> list[int]:
        request = urllib.request.Request(
            f"{self.base}/api/runs/{run_id}/events?after={after}",
            headers={"Accept": "text/event-stream"},
        )
        ids: list[int] = []
        with urllib.request.urlopen(request, timeout=20) as response:
            event_id = None
            for raw in response:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not line:
                    if event_id is not None:
                        ids.append(event_id)
                        if len(ids) >= stop_after:
                            break
                    event_id = None
                    continue
                if line.startswith("id:"):
                    try:
                        event_id = int(line[3:].strip())
                    except ValueError:
                        event_id = None
        return ids

    def test_control_endpoints(self):
        status, view = self._request(
            "POST", "/api/runs", {"task": "控制接口测试", "profile": "mock"}
        )
        run_id = view["run"]["run_id"]
        status, payload = self._request("POST", f"/api/runs/{run_id}/pause", {"actor": "owner"})
        self.assertEqual(status, 200)
        self.assertIn(payload["pause_state"], {"requested", "paused"})
        status, payload = self._request("POST", f"/api/runs/{run_id}/resume", {"actor": "owner"})
        self.assertEqual(status, 200)
        self.assertEqual(payload["pause_state"], "none")

    def test_mutating_call_without_a_token_is_unauthorized(self):
        request = urllib.request.Request(
            f"{self.base}/api/runs",
            data=json.dumps({"task": "x", "profile": "mock"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            urllib.request.urlopen(request, timeout=10)
            self.fail("expected HTTPError")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 401)
            payload = json.loads(exc.read().decode("utf-8"))
            self.assertEqual(payload["error"]["kind"], "unauthorized")

    def test_mutating_call_with_a_wrong_token_is_unauthorized(self):
        status, payload = self._request(
            "POST",
            "/api/runs",
            {"task": "x", "profile": "mock"},
            headers={"X-Operator-Token": "not-the-token"},
        )
        self.assertEqual(status, 401)

    def test_board_carries_the_operator_credential(self):
        with urllib.request.urlopen(f"{self.base}/", timeout=10) as response:
            body = response.read().decode("utf-8")
        self.assertIn('content="test-operator-token"', body)

    def test_health_needs_no_token(self):
        status, payload = self._request("GET", "/api/health")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])

    def test_shutdown_is_not_a_read_operation(self):
        status, _ = self._request("GET", "/api/shutdown")
        self.assertEqual(status, 405)
        self.assertEqual(self._request("GET", "/api/health")[0], 200)

    def test_approve_without_plan_is_conflict(self):
        status, view = self._request(
            "POST", "/api/runs", {"task": "无方案批准测试", "profile": "mock"}
        )
        run_id = view["run"]["run_id"]
        status, payload = self._request(
            "POST",
            f"/api/runs/{run_id}/approve",
            {"plan_id": "plan_9999", "version": 1, "plan_sha256": "0" * 64},
        )
        self.assertEqual(status, 409)
        self.assertEqual(payload["error"]["kind"], "conflict")


if __name__ == "__main__":
    unittest.main()
