"""Run on the collector VM to send its current JSON status to your PC's Downloads folder."""

import argparse
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
import tempfile
from uuid import uuid4


COLLECTOR = Path(__file__).resolve().parents[1] / "get_futures_data/futures_collector.py"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pc", help="Windows user@hostname or an SSH host alias reachable from the VM")
    parser.add_argument("--config", type=Path, help="same collector TOML used by the running service")
    parser.add_argument("--data-directory", type=Path, help="override the collector data root")
    args = parser.parse_args(argv)

    command = [sys.executable, str(COLLECTOR)]
    if args.config is not None:
        command.extend(["--config", str(args.config)])
    if args.data_directory is not None:
        command.extend(["--data-directory", str(args.data_directory)])
    command.append("collector-status")

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = f"collector-status-{timestamp}-{uuid4().hex[:12]}.json"
    destination = f"{args.pc}:Downloads/"
    action = "Collector status generation"
    try:
        with tempfile.TemporaryDirectory(prefix="collector-status-") as scratch:
            with (Path(scratch) / "report.json").open("wb") as report:
                subprocess.run(command, stdout=report, check=True)
            # Batch mode checks both operations. SSH can still prompt on the VM terminal.
            action = "SFTP transfer"
            subprocess.run(
                ["sftp", "-oBatchMode=no", "-oConnectTimeout=15", "-b", "-", "--", destination],
                cwd=scratch, text=True, check=True,
                input=f"put report.json {name}.part\nrename {name}.part {name}\n",
            )
    except subprocess.CalledProcessError as exc:
        print(f"{action} failed (exit {exc.returncode}).", file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"Could not send collector status: {exc}", file=sys.stderr)
        return 1

    print(f"Saved {destination}{name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
