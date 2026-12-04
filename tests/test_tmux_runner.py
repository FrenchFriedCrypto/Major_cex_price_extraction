"""Check the launcher contract without a live tmux server or collector data."""

import importlib.util
import os
from pathlib import Path
import signal
import subprocess
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "run_tmux", Path(__file__).resolve().parents[1] / "deploy/run_tmux.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
signal_collector = runner.signal_collector


class TmuxRunnerTests(unittest.TestCase):
    def setUp(self):
        self.repo = runner.REPO / "collector checkout"
        self.python = self.repo / ".venv/bin/python"
        self.invoking_python = self.repo / "system python/bin/python3"
        self.addCleanup(patch.stopall)
        patch.object(runner, "REPO", self.repo).start()
        patch.object(runner.sys, "executable", str(self.invoking_python)).start()
        self.is_file = patch.object(Path, "is_file", autospec=True,
                                    side_effect=lambda path: path in {self.python, self.invoking_python}).start()
        patch.object(runner.os, "geteuid", return_value=1000, create=True).start()
        self.access = patch.object(runner.os, "access", return_value=True).start()
        patch.object(runner.shutil, "which", return_value="available").start()
        self.run = patch.object(runner.subprocess, "run", side_effect=self.command).start()
        self.signal = patch.object(runner, "signal_collector", side_effect=self.signal_process).start()
        self.calls = []
        self.sessions = []
        self.service = "inactive"
        self.preflight_status = 0
        self.exit_on_start = False
        self.exit_on_signal = True
        self.dead_pane = False

    def signal_process(self, pid):
        if self.exit_on_signal:
            self.sessions.remove(runner.SESSION)

    def command(self, args, **kwargs):
        self.calls.append((args, kwargs))
        code, output = 0, ""
        if args[:2] == ["tmux", "has-session"]:
            code = int(runner.SESSION not in self.sessions)
        elif args[:2] == ["tmux", "list-sessions"]:
            output = "\n".join(self.sessions)
        elif args[:2] == ["tmux", "display-message"] and kwargs.get("capture_output"):
            code = int(runner.SESSION not in self.sessions)
            if not code:
                output = f"%3\t{'1234' if not self.dead_pane else ''}\t{int(self.dead_pane)}\n"
        elif args[:2] == ["tmux", "if-shell"]:
            self.assertTrue(self.dead_pane)
            self.sessions.remove(runner.SESSION)
        elif args[0] == "systemctl":
            output = self.service + "\n"
        elif args[-1] == "preflight":
            code = self.preflight_status
        elif args[:2] == ["tmux", "new-session"] and not self.exit_on_start:
            self.sessions.append(runner.SESSION)
        if code and kwargs.get("check"):
            raise subprocess.CalledProcessError(code, args)
        return subprocess.CompletedProcess(args, code, output, "")

    def test_start_preflights_and_launches_one_unified_collector(self):
        self.assertEqual(runner.main([]), 0)
        preflight, launch = [call for call in self.calls if call[0][-1] in {"preflight", "run-collector"}]
        self.assertEqual(preflight[0][0], str(self.invoking_python))
        self.assertEqual(preflight[1]["cwd"], self.repo)
        self.assertIn(str(self.repo / "get_futures_data/collector.toml"), launch[0])
        self.assertIn(f"FUTURES_RATE_LIMIT_STATE_DIR={self.repo / '.futures_rate_limits'}", launch[0])
        self.assertEqual(launch[0][-7:], [str(self.invoking_python), "-u", "-B",
                         str(self.repo / "get_futures_data/futures_collector.py"),
                         "--config", str(self.repo / "get_futures_data/collector.toml"), "run-collector"])
        self.assertEqual(runner.main(["start"]), 0)
        self.assertEqual(sum(args[:2] == ["tmux", "new-session"] for args, _ in self.calls), 1)

    def test_refuses_active_systemd_or_legacy_collectors(self):
        self.service = "activating"
        self.assertEqual(runner.main(["start"]), 1)
        self.service = "inactive"
        self.sessions = ["futures-klines-bybit"]
        self.assertEqual(runner.main(["start"]), 1)
        self.assertFalse(any(args[-1] == "run-collector" for args, _ in self.calls))

    def test_preflight_failure_prevents_start(self):
        self.preflight_status = 1
        self.assertEqual(runner.main(["start"]), 1)
        self.assertFalse(any(args[-1] == "run-collector" for args, _ in self.calls))

    def test_standalone_is_explicit_and_still_requires_preflight(self):
        self.preflight_status = 1
        self.assertEqual(runner.main(["start", "--standalone"]), 1)
        self.assertFalse(any(args[-1] == "run-collector" for args, _ in self.calls))
        self.preflight_status = 0
        self.assertEqual(runner.main(["start", "--standalone"]), 0)
        preflights = [args for args, _ in self.calls if args[-1] == "preflight"]
        self.assertTrue(all("--standalone" in args for args in preflights))
        launch = next(args for args, _ in self.calls if args[-1] == "run-collector")
        self.assertNotIn("--standalone", launch)

    def test_immediate_exit_reports_failure(self):
        self.exit_on_start = True
        self.assertEqual(runner.main(["start"]), 1)

    def test_missing_virtual_environment_uses_invoking_python(self):
        self.is_file.side_effect = lambda path: path == self.invoking_python
        self.assertEqual(runner.main(["start"]), 0)
        preflight, launch = [args for args, _ in self.calls if args[-1] in {"preflight", "run-collector"}]
        self.assertEqual(preflight[0], str(self.invoking_python))
        self.assertEqual(launch[-7], str(self.invoking_python))

    def test_missing_invoking_interpreter_does_not_fall_back_to_venv(self):
        self.is_file.side_effect = lambda path: path == self.python
        self.assertEqual(runner.main(["start"]), 1)
        self.assertFalse(any(args[-1] == "preflight" for args, _ in self.calls))

    def test_non_executable_invoking_python_prevents_start(self):
        self.access.return_value = False
        self.assertEqual(runner.main(["start"]), 1)
        self.assertFalse(any(args[-1] == "preflight" for args, _ in self.calls))

    def test_missing_executable_path_prevents_start(self):
        with patch.object(runner.sys, "executable", ""):
            self.assertEqual(runner.main(["start"]), 1)
        self.assertFalse(any(args[-1] == "preflight" for args, _ in self.calls))

    def test_missing_session_and_graceful_stop(self):
        self.assertEqual(runner.main(["status"]), 0)
        self.assertEqual(runner.main(["attach"]), 1)
        self.assertEqual(runner.main(["logs"]), 1)
        self.sessions = [runner.SESSION]
        self.assertEqual(runner.main(["status"]), 0)
        self.assertEqual(self.calls[-1][0][:2], ["tmux", "display-message"])
        self.assertEqual(runner.main(["logs"]), 0)
        self.assertEqual(self.calls[-1][0][:2], ["tmux", "capture-pane"])
        self.assertEqual(runner.main(["attach"]), 0)
        self.assertEqual(self.calls[-1][0], ["tmux", "attach-session", "-t", f"={runner.SESSION}"])
        self.assertEqual(runner.main(["stop"]), 0)
        self.signal.assert_called_once_with(1234)
        self.assertNotIn(runner.SESSION, self.sessions)

    def test_stop_removes_dead_retained_pane_without_signalling(self):
        self.sessions = [runner.SESSION]
        self.dead_pane = True
        self.assertEqual(runner.main(["stop"]), 0)
        self.signal.assert_not_called()
        self.assertIn(["tmux", "if-shell", "-F", "-t", "%3", "#{pane_dead}", "kill-pane -t %3"],
                      [args for args, _ in self.calls])
        self.assertEqual(self.sessions, [])

    def test_stop_removes_pane_that_exits_during_wait(self):
        self.sessions = [runner.SESSION]
        self.signal.side_effect = lambda _pid: setattr(self, "dead_pane", True)
        self.assertEqual(runner.main(["stop"]), 0)
        self.signal.assert_called_once_with(1234)
        self.assertEqual(self.sessions, [])

    def test_stop_waits_for_running_collector_and_leaves_other_sessions(self):
        self.sessions = [runner.SESSION, "unrelated"]
        self.exit_on_signal = False
        now = [0.0]

        def sleep(seconds):
            now[0] += seconds
            if now[0] >= 2:
                self.sessions.remove(runner.SESSION)

        with patch.object(runner.time, "monotonic", side_effect=lambda: now[0]), \
                patch.object(runner.time, "sleep", side_effect=sleep):
            self.assertEqual(runner.main(["stop", "--timeout", "5"]), 0)
        self.assertEqual(now[0], 2)
        self.assertEqual(self.sessions, ["unrelated"])

    def test_stop_timeout_never_kills_running_pane(self):
        self.sessions = [runner.SESSION]
        self.exit_on_signal = False
        now = [0.0]

        def sleep(seconds):
            now[0] += seconds

        with patch.object(runner.time, "monotonic", side_effect=lambda: now[0]), \
                patch.object(runner.time, "sleep", side_effect=sleep):
            self.assertEqual(runner.main(["stop", "--timeout", "2"]), 1)
        self.assertEqual(self.sessions, [runner.SESSION])
        self.assertFalse(any(args[:2] == ["tmux", "if-shell"] for args, _ in self.calls))

    def test_signal_only_actual_collector_process(self):
        script = os.fsencode(self.repo / "get_futures_data/futures_collector.py")
        with patch.object(runner.os, "pidfd_open", return_value=77, create=True), \
                patch.object(runner.signal, "pidfd_send_signal", create=True) as send, \
                patch.object(runner.os, "close") as close, \
                patch.object(Path, "read_bytes", return_value=b"python3\0" + script + b"\0run-collector\0") as cmdline:
            signal_collector(1234)
            send.assert_called_once_with(77, signal.SIGTERM)
            close.assert_called_once_with(77)
            send.reset_mock()
            cmdline.return_value = b"unrelated\0"
            with self.assertRaisesRegex(RuntimeError, "not the collector"):
                signal_collector(1234)
            send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
