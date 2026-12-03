"""Launch the unified Python futures collector in a detached VM tmux session."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys


REPO = Path(__file__).resolve().parents[1]
SESSION = "futures-collector"
TARGET = f"={SESSION}:collector.0"
LEGACY_PREFIX = "futures-klines-"


def tmux(*args, check=True, capture=False):
    return subprocess.run(["tmux", *args], check=check, text=True,
                          capture_output=capture)


def session_exists():
    return tmux("has-session", "-t", f"={SESSION}", check=False,
                capture=True).returncode == 0


def check_other_launchers():
    if shutil.which("systemctl"):
        service = subprocess.run(
            ["systemctl", "show", "--property=ActiveState", "--value",
             "futures-collector.service"], text=True, capture_output=True,
        )
        if service.stdout.strip() in {"active", "activating", "reloading", "deactivating"}:
            raise RuntimeError("Stop futures-collector.service before starting tmux.")
    sessions = tmux("list-sessions", "-F", "#{session_name}", check=False, capture=True)
    legacy = [name for name in sessions.stdout.splitlines() if name.startswith(LEGACY_PREFIX)]
    if legacy:
        raise RuntimeError("Stop the legacy collector sessions first: " + ", ".join(legacy))


def start(*, standalone=False):
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        raise RuntimeError("Run as the existing non-root collector/SSH user, not with sudo.")
    if session_exists():
        print(f"Session {SESSION} already exists; not starting another collector.")
        return
    check_other_launchers()
    if not sys.executable:
        raise RuntimeError("No invoking Python interpreter found.")
    python = Path(sys.executable)
    app = REPO / "get_futures_data"
    config = app / "collector.toml"
    if not python.is_file() or not os.access(python, os.X_OK):
        raise RuntimeError(f"Python interpreter is not executable: {python}")
    print(f"Using Python interpreter: {python}", flush=True)

    # Match the systemd service's production deployment guard and rate state.
    env = {"PYTHONUNBUFFERED": "1", "PYTHONDONTWRITEBYTECODE": "1",
           "FUTURES_RATE_LIMIT_STATE_DIR": str(REPO / ".futures_rate_limits")}
    preflight = [str(python), "-B", str(app / "collector_deploy.py"), "--config", str(config)]
    if standalone:
        preflight.append("--standalone")
    subprocess.run([*preflight, "preflight"], check=True, cwd=REPO,
                   env={**os.environ, **env})
    options = [item for key, value in env.items() for item in ("-e", f"{key}={value}")]
    # An existing tmux server may have a different umask. Set it in the pane,
    # then exec Python so Ctrl-C reaches its graceful shutdown handler.
    tmux("new-session", "-d", "-s", SESSION, "-n", "collector", "-c", str(REPO),
         *options, "--", "sh", "-c", 'umask 077; exec "$@"', "sh",
         str(python), "-u", "-B", str(app / "futures_collector.py"),
         "--config", str(config), "run-collector")
    if not session_exists():
        raise RuntimeError("Collector session exited during startup; check the collector directly.")
    print(f"Started {SESSION}. Attach with: tmux attach -t {SESSION}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", default="start",
                        choices=("start", "status", "attach", "logs", "stop"))
    parser.add_argument("--standalone", action="store_true",
                        help="start a clean or previously non-migrated collector without a historical baseline")
    args = parser.parse_args(argv)
    if args.standalone and args.action != "start":
        parser.error("--standalone is only valid with start")
    if not shutil.which("tmux"):
        parser.exit(1, "tmux is required (sudo apt install tmux).\n")
    try:
        if args.action == "start":
            start(standalone=args.standalone)
        elif not session_exists():
            print(f"Session {SESSION} is not running.")
            return 1 if args.action in {"attach", "logs"} else 0
        elif args.action == "status":
            tmux("display-message", "-p", "-t", TARGET,
                 "#{session_name}:#{window_name} pid=#{pane_pid} command=#{pane_current_command} dead=#{pane_dead}")
        elif args.action == "attach":
            tmux("attach-session", "-t", f"={SESSION}")
        elif args.action == "logs":
            tmux("capture-pane", "-p", "-S", "-1000", "-t", TARGET)
        elif args.action == "stop":
            tmux("send-keys", "-t", TARGET, "C-c")
            print("Graceful shutdown requested; check status until the session exits.")
    except (RuntimeError, OSError, subprocess.CalledProcessError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
