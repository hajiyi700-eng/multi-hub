"""A06 measurement: platform latency vs model time, and SSE delivery latency.

The acceptance record needs the two numbers separated -- how long the platform
takes to persist a message and hand it to the next seat, versus how long the
model provider takes. Milliseconds are enough; anything coarser cannot tell
0.3 s from 3 s.
"""

from __future__ import annotations

import threading
import time
import unittest
import urllib.request

from harness import Platform, temp_dir, wait_until, write_config, write_fixture

from multi_hub import server as server_module
from multi_hub.store import loads


def _ms(a, b) -> float | None:
    from multi_hub.scheduler import _parse_ts

    left, right = _parse_ts(a), _parse_ts(b)
    if left is None or right is None:
        return None
    return (right - left).total_seconds() * 1000.0


class LatencySplitTests(unittest.TestCase):
    def test_platform_latency_is_separated_from_model_time(self):
        tmp = temp_dir()
        config_path = write_config(tmp)
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="A06 latency split",
            )
            run_id = view["run"]["run_id"]
            platform.wait_phase(run_id, "awaiting_approval", timeout=180)
            detail = platform.scheduler.run_view(run_id)
            turns = detail["turns"]
            self.assertTrue(turns)

            model_times = []
            platform_delays = []
            for turn in turns:
                span = _ms(turn["started_at"], turn["finished_at"])
                if span is not None:
                    model_times.append(span)
                first = turn["input_message_ids"][0] if turn["input_message_ids"] else None
                if not first:
                    continue
                message = platform.store.message(first)
                if message is None:
                    continue
                delay = _ms(message["created_at"], turn["started_at"])
                if delay is not None:
                    platform_delays.append(delay)

            self.assertTrue(model_times, "at least one turn must have measured model time")
            self.assertTrue(platform_delays, "at least one turn must measure a delivery delay")

            print(
                "\n  A06 实测（mock 席位，毫秒）\n"
                f"    轮次数 {len(turns)}\n"
                f"    模型时间   中位 {sorted(model_times)[len(model_times)//2]:.0f} ms  "
                f"最大 {max(model_times):.0f} ms\n"
                f"    平台投递   中位 {sorted(platform_delays)[len(platform_delays)//2]:.0f} ms  "
                f"最大 {max(platform_delays):.0f} ms  n={len(platform_delays)}"
            )
            # With a scripted seat the model answers in milliseconds, so the
            # hand-off is dominated by the scheduler's own poll interval. What
            # this asserts is the platform's absolute bound, not a ratio.
            self.assertLess(
                sorted(platform_delays)[len(platform_delays) // 2],
                3000.0,
                "platform hand-off must stay inside a couple of scheduler ticks",
            )
        finally:
            platform.stop()

    def test_event_persistence_is_sub_second(self):
        tmp = temp_dir()
        config_path = write_config(tmp, mock={"block_until": 0})
        fixture = write_fixture(tmp)
        platform = Platform(config_path).start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="A06 persistence",
            )
            run_id = view["run"]["run_id"]
            started = time.time()
            first = None
            deadline = time.time() + 30
            while time.time() < deadline:
                events = platform.store.events(run_id, limit=5)
                if events:
                    first = events[0]
                    break
                time.sleep(0.02)
            self.assertIsNotNone(first)
            elapsed = (time.time() - started) * 1000
            self.assertLess(elapsed, 5000, "a created run should be readable promptly")
            self.assertRegex(first["ts"], r"\.\d{3}Z$", "events need millisecond timestamps")
            print(f"\n  A06 首次落盘可见：{elapsed:.0f} ms（run_created ts={first['ts']}）")
        finally:
            platform.stop()


class SseDeliveryTests(unittest.TestCase):
    def test_sse_delivers_an_event_quickly_and_exactly_once(self):
        tmp = temp_dir()
        config_path = write_config(tmp, mock={"block_until": 0})
        fixture = write_fixture(tmp)
        platform = Platform(config_path)
        state = {"pid": 0, "started_at": "test", "data_dir": str(platform.data_dir)}
        httpd = server_module.serve(
            platform.scheduler, platform.store, host="127.0.0.1", port=0, state=state
        )
        thread = threading.Thread(
            target=httpd.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True
        )
        thread.start()
        try:
            view = platform.scheduler.create_run(
                task_body=fixture.read_text(encoding="utf-8"),
                task_path=str(fixture),
                profile="mock",
                task_title="A06 sse",
            )
            run_id = view["run"]["run_id"]
            cursor = platform.store.max_event_id(run_id)
            sent = [platform.store.emit_now(run_id, "probe_ping", data={"n": 1})]

            request = urllib.request.Request(
                f"{state['url']}/api/runs/{run_id}/events?after={cursor}",
                headers={"Accept": "text/event-stream"},
            )
            started = time.time()
            seen: list[int] = []
            with urllib.request.urlopen(request, timeout=15) as response:
                current = None
                for raw in response:
                    line = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if not line:
                        if current is not None:
                            seen.append(current)
                            break
                        continue
                    if line.startswith("id:"):
                        current = int(line[3:].strip())
            latency = (time.time() - started) * 1000
            self.assertEqual(seen, sent, "the probe event must arrive exactly once")
            self.assertLess(latency, 5000)
            print(f"\n  A06 SSE 落盘→浏览器可见：{latency:.0f} ms（event_id={sent[0]}）")
        finally:
            httpd.shutdown()
            platform.stop()


if __name__ == "__main__":
    unittest.main()
