"""Launch the unified Python futures collector in a detached VM tmux session."""

import argparse
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time


REPO = Path(__file__).resolve().parents[1]
SESSION = "futures-collector"
TARGET = f"={SESSION}:collector.0"
LEGACY_PREFIX = "futures-klines-"
STOP_TIMEOUT_SECONDS = 900


def tmux(*args, check=True, capture=False):
    return subprocess.run(["tmux", *args], check=check, text=True,
                          capture_output=capture)


def session_exists():
    return tmux("has-session", "-t", f"={SESSION}", check=False,
                capture=True).returncode == 0


def collector_pane():
    result = tmux("display-message", "-p", "-t", TARGET,
                  "#{pane_id}\t#{pane_pid}\t#{pane_dead}", check=False, capture=True)
    if result.returncode != 0:
        if not session_exists():
            return None
        raise RuntimeError("Collector pane cannot be located; inspect the tmux session.")
    fields = result.stdout.rstrip("\r\n").split("\t")
    if (len(fields) != 3 or not fields[0].startswith("%") or not fields[0][1:].isdigit()
            or (fields[1] and (not fields[1].isdigit() or int(fields[1]) <= 0))
            or fields[2] not in {"0", "1"}):
        raise RuntimeError("Invalid collector pane details returned by tmux.")
    # tmux can omit pane_pid once its process has exited, including retained
    # dead panes. Keep the pane ID so it can be cleaned up safely.
    return fields[0], int(fields[1]) if fields[1] else None, fields[2] == "1"


def signal_collector(pid):
    """Send SIGTERM to the actual collector, not a terminal's copy mode."""
    pidfd = None
    try:
        if hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"):
            pidfd = os.pidfd_open(pid)
        args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        expected = os.fsencode(REPO / "get_futures_data/futures_collector.py")
        if expected not in args or b"run-collector" not in args:
            raise RuntimeError(f"Pane PID {pid} is not the collector from this checkout; refusing to signal it.")
        if pidfd is not None:
            signal.pidfd_send_signal(pidfd, signal.SIGTERM)
        else:
            os.kill(pid, signal.SIGTERM)
    except (FileNotFoundError, ProcessLookupError):
        pass  # Already exiting; the tmux pane is checked below.
    finally:
        if pidfd is not None:
            os.close(pidfd)


def stop(timeout_seconds):
    original = collector_pane()
    if original is None:
        print(f"Session {SESSION} is not running.")
        return
    pane_id, pid, dead = original
    if not dead and pid is not None:
        signal_collector(pid)
        print(f"Graceful shutdown requested (SIGTERM, PID {pid}); waiting for outstanding work.", flush=True)
    deadline = time.monotonic() + timeout_seconds
    next_report = time.monotonic() + 15
    while True:
        current = collector_pane()
        if current is None:
            print(f"Stopped {SESSION}.")
            return
        if current[0] != pane_id or (current[1] is not None and current[1] != pid):
            raise RuntimeError("Collector pane changed during shutdown; refusing to terminate another process.")
        if current[2]:
            # Handle remain-on-exit without forcibly closing a live pane.
            # Recheck the dead flag inside tmux before closing, in case the
            # operator respawned the pane between the two requests.
            tmux("if-shell", "-F", "-t", pane_id, "#{pane_dead}", f"kill-pane -t {pane_id}")
            if session_exists():
                remaining = tmux("display-message", "-p", "-t", pane_id, "#{pane_dead}",
                                 check=False, capture=True)
                if remaining.returncode == 0:
                    raise RuntimeError("Collector pane still exists; it was not forcibly terminated.")
                print("Collector stopped; other panes in the session were left untouched.")
            else:
                print(f"Stopped {SESSION}.")
            return
        now = time.monotonic()
        if now >= deadline:
            raise RuntimeError("Graceful shutdown is still in progress; no forced termination was performed.")
        if now >= next_report:
            print("Waiting for the collector to finish outstanding work...", flush=True)
            next_report = now + 15
        time.sleep(min(1.0, deadline - now))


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
    parser.add_argument("--timeout", type=int, default=STOP_TIMEOUT_SECONDS,
                        help="maximum seconds to wait for graceful stop (default: 900)")
    args = parser.parse_args(argv)
    if args.standalone and args.action != "start":
        parser.error("--standalone is only valid with start")
    if not 1 <= args.timeout <= 3600:
        parser.error("--timeout must be between 1 and 3600 seconds")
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
            stop(args.timeout)
    except (RuntimeError, OSError, subprocess.CalledProcessError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
