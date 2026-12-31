#!/usr/bin/env python3
"""Start the independent local Research Lab (default http://127.0.0.1:8777)."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def use_prepared_python():
    executable = Path("Scripts/python.exe") if os.name == "nt" else Path("bin/python")
    for root in (ROOT / ".venv", ROOT.parent / "dashboard" / ".venv"):
        path = root / executable
        if path.is_file():
            if path.resolve() != Path(sys.executable).resolve():
                # Windows execv can lose quoting in paths containing spaces;
                # subprocess supplies the correctly escaped argument vector.
                raise SystemExit(subprocess.call([str(path), str(Path(__file__).resolve()), *sys.argv[1:]]))
            return


@contextmanager
def instance_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / "instance.lock").open("a+b") as file:
        if file.tell() == 0:
            file.write(b"0")
            file.flush()
        file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise SystemExit("Research Lab data directory is already in use; open the existing Lab.") from exc
        try:
            yield
        finally:
            file.seek(0)
            if os.name == "nt":
                msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(file.fileno(), fcntl.LOCK_UN)


def main():
    use_prepared_python()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    from lab import artifacts
    from lab.store import Store

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="?", choices=["serve", "import-existing"], default="serve")
    parser.add_argument("--port", type=int, default=8777)
    parser.add_argument("--data-root", type=Path, default=artifacts.DEFAULT_DATA_ROOT)
    parser.add_argument("--no-import", action="store_true", help="Do not scan existing research output on startup")
    args = parser.parse_args()
    if not 1024 <= args.port <= 65535:
        parser.error("--port must be between 1024 and 65535")
    with instance_lock(args.data_root.resolve()):
        store = Store(args.data_root)
        store.interrupt_previous()
        for issue in store.recover_deletions():
            print(f"WARNING: {issue}", flush=True)
        store.purge_retired_studies()
        if args.command == "import-existing" or not args.no_import:
            for result in store.import_existing():
                print(f"{result['status']}: {result['source']} {result.get('detail', '')}", flush=True)
        if args.command == "import-existing":
            return
        import uvicorn
        from lab.app import create_app
        print(f"Research Lab: http://127.0.0.1:{args.port}/", flush=True)
        uvicorn.run(create_app(args.data_root), host="127.0.0.1", port=args.port, workers=1, access_log=False)


if __name__ == "__main__":
    main()
