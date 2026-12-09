import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


REPO = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(REPO / "get_futures_data"), str(REPO / "deploy"), *sys.path]):
    from collector_state import Registry
    import send_collector_status as sender


class SendCollectorStatusTests(unittest.TestCase):
    def test_sends_full_status_from_configured_catalog(self):
        run = subprocess.run
        with tempfile.TemporaryDirectory() as data:
            with Registry(Path(data) / "metadata/state.sqlite"):
                pass

            def run_with_test_pc(command, **kwargs):
                if command[0] != "sftp":
                    return run(command, **kwargs)
                self.assertEqual(command[-1], "windows-user@test-pc:Downloads/")
                self.assertTrue(kwargs["check"])
                self.assertEqual(command[command.index("-b") + 1], "-")
                self.scratch = Path(kwargs["cwd"])
                put, rename = kwargs["input"].splitlines()
                _, local_name, partial_name = put.split()
                self.assertEqual(rename, f"rename {partial_name} {partial_name.removesuffix('.part')}")
                self.assertRegex(partial_name, r"^collector-status-\d{8}T\d{6}Z-[a-f0-9]+\.json\.part$")
                report = json.loads((self.scratch / local_name).read_bytes())
                self.assertEqual(report["collector"]["state"], "not_started")
                self.assertIn("archive", report)
                self.assertIn("5m", report["exchanges"]["bybit"]["intervals"])

            with patch.object(subprocess, "run", side_effect=run_with_test_pc), \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                code = sender.main(["windows-user@test-pc", "--data-directory", data])
            self.assertEqual(code, 0)
            self.assertIn("Saved windows-user@test-pc:Downloads/collector-status-", output.getvalue())
            self.assertFalse(self.scratch.exists())

    def test_generation_failure_skips_transfer(self):
        failure = subprocess.CalledProcessError(1, ["python", "collector-status"])
        with patch.object(subprocess, "run", side_effect=failure) as run, \
                contextlib.redirect_stderr(io.StringIO()) as error:
            self.assertEqual(sender.main(["test-pc", "--config", "custom.toml"]), 1)
        run.assert_called_once()
        self.assertEqual(run.call_args.args[0][-3:], ["--config", "custom.toml", "collector-status"])
        self.assertIn("generation failed", error.getvalue())

    def test_transfer_failure_is_reported_and_temporary_report_removed(self):
        failure = subprocess.CalledProcessError(255, ["sftp"])
        with patch.object(subprocess, "run", side_effect=[None, failure]) as run, \
                contextlib.redirect_stderr(io.StringIO()) as error, \
                contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(sender.main(["test-pc"]), 1)
        self.assertIn("SFTP transfer failed", error.getvalue())
        self.assertEqual(output.getvalue(), "")
        self.assertFalse(Path(run.call_args.kwargs["cwd"]).exists())


if __name__ == "__main__":
    unittest.main()
