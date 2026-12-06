from __future__ import annotations

import importlib.util
import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
FUTURES_DIR = ROOT / "get_futures_data"
if str(FUTURES_DIR) not in sys.path:
    sys.path.insert(0, str(FUTURES_DIR))


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


bybit = load_module("test_bybit_rate_limit_module", FUTURES_DIR / "01_futures_bybit.py")
import futures_common
from futures_rate_limit import CrossProcessRollingRateLimiter, cancellable_rate_waits


class BybitRateLimitTests(unittest.TestCase):
    def test_wait_for_bybit_slot_enforces_minimum_interval(self):
        temp_dir = ROOT / "tests" / "_bybit_rate_limit"
        if temp_dir.exists():
            shutil.rmtree(temp_dir)
        temp_dir.mkdir()

        current_time = [10.0]
        sleeps = []

        def fake_monotonic() -> float:
            return current_time[0]

        def fake_sleep(seconds: float) -> None:
            sleeps.append(seconds)
            current_time[0] += seconds

        try:
            with (
                patch.object(bybit, "STATE_FILE", temp_dir / "state"),
                patch.object(bybit, "LOCK_FILE", temp_dir / "lock"),
                patch.object(bybit.time, "monotonic", fake_monotonic),
                patch.object(bybit.time, "sleep", fake_sleep),
            ):
                bybit.wait_for_bybit_slot(0.25)
                current_time[0] = 10.1
                bybit.wait_for_bybit_slot(0.25)
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)

        self.assertEqual(len(sleeps), 1)
        self.assertAlmostEqual(sleeps[0], 0.15)

    def test_is_bybit_rate_limit_response_matches_retcode(self):
        self.assertTrue(bybit.is_bybit_rate_limit_response({"retCode": 10006}))
        self.assertFalse(bybit.is_bybit_rate_limit_response({"retCode": 0}))
        self.assertFalse(bybit.is_bybit_rate_limit_response(None))

    def test_body_throttles_across_symbols_share_adaptive_cooldown_and_reset_headers(self):
        with tempfile.TemporaryDirectory() as directory:
            now = [100.0]
            sleeps = []

            def sleep(seconds):
                sleeps.append(seconds)
                now[0] += seconds

            path = Path(directory) / "bybit.json"
            first, second = [CrossProcessRollingRateLimiter(path, 4, 1,
                        clock=lambda: now[0], sleeper=sleep) for _ in range(2)]

            def response(code, headers=None, status=200):
                result = Mock(status_code=status, headers=headers or {}, text="limited")
                result.json.return_value = {"retCode": code}
                return result

            with cancellable_rate_waits(threading.Event()), patch.object(
                futures_common, "_request", side_effect=[
                    response(10006, {"X-Bapi-Limit-Reset-Timestamp": "110000"}), response(0),
                    response(10006), response(0),
                    response(10006, {"Retry-After": "1", "X-Bapi-Limit-Reset-Timestamp": "120000"}, 429),
                ],
            ):
                self.assertTrue(bybit.request_bybit_kline("AAA", {}, sleeper=sleep,
                    wall_clock=lambda: now[0], rate_limiter=first).succeeded)
                self.assertTrue(bybit.request_bybit_kline("BBB", {}, sleeper=sleep,
                    wall_clock=lambda: now[0], rate_limiter=second).succeeded)
                self.assertEqual(sleeps, [10.0, 2.0])
                result = futures_common.request_json_result(
                    bybit.KLINE_URL, rate_limiter=first, max_retries=1,
                    sleep_func=sleep, wall_clock=lambda: now[0])
                self.assertFalse(result.succeeded)
                self.assertEqual(result.status_code, 429)
            # Final failed request must also block another process / worker.
            second.acquire()
            self.assertEqual(now[0], 120.0)
            self.assertEqual(sleeps, [10.0, 2.0, 8.0])
            now[0] += 121
            self.assertEqual(first.register_throttle(), 1.0)

    def test_throttle_escalation_caps_locally_and_honors_longer_provider_delay(self):
        with tempfile.TemporaryDirectory() as directory:
            now = [100.0]
            limiter = CrossProcessRollingRateLimiter(Path(directory) / "bybit.json",
                        4, 1, clock=lambda: now[0], sleeper=lambda _: None)
            self.assertEqual([limiter.register_throttle() for _ in range(8)],
                             [1, 2, 4, 8, 16, 32, 60, 60])
            self.assertEqual(limiter.register_throttle(95), 95)
            self.assertEqual(limiter.register_throttle(), 95)


if __name__ == "__main__":
    unittest.main()
