"""Owned, read-only market calculation child. Never constructs a Store."""

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import threading

from core.study_catalog import STUDY_CATALOG
from .contracts import digest
from .registry import APP_ROOT, REPO_ROOT
from .simulation_adapters import ADAPTERS
from .simulation_adapters.crash_twap import dated_crash_result as dated_crash_result
from .simulation_adapters.intraday import dated_dip_bars as dated_dip_bars, dip_complete_days as dip_complete_days
from .simulation_adapters.spikescope import dated_spikescope_daily as dated_spikescope_daily
from .simulation_contracts import CalculationRequest, CalculationResult
from .simulation_market import CandleSession, price_answers, source_location as source_location


def calculate(request):
    # Producer/library imports happen only in calculation work, never page rendering.
    for root in (REPO_ROOT, APP_ROOT.parent):
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
    producer = STUDY_CATALOG[request.app_id].load_calculation()
    completed = request.assessment_at.astimezone(timezone.utc).date() - timedelta(days=1)
    if any(scope.day > completed for scope in request.scopes):
        raise ValueError("requested strategy day is not complete")
    with CandleSession(request) as market:
        strategies = tuple(ADAPTERS[request.app_id].evaluate_scopes(request, market, producer))
        prices = tuple(price_answers(request, completed, market, producer))
    return CalculationResult(
        attempt_id=request.attempt_id,
        request_digest=digest(request),
        processed_at=datetime.now(timezone.utc),
        interpreter=str(Path(sys.executable).resolve()),
        strategies=strategies,
        prices=prices,
    )


def parent_pipe_open():
    """Check the owned stdin pipe without leaving a blocked native reader at exit."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        import msvcrt

        peek = ctypes.WinDLL("kernel32", use_last_error=True).PeekNamedPipe
        peek.argtypes = (wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
                         wintypes.LPDWORD, wintypes.LPDWORD, wintypes.LPDWORD)
        peek.restype = wintypes.BOOL
        # The coordinator never writes to stdin. A broken/invalid handle means
        # lifetime ownership is gone; no producer work may continue.
        return bool(peek(msvcrt.get_osfhandle(sys.stdin.fileno()), None, 0, None, None, None))
    import select

    ready, _, _ = select.select([sys.stdin.fileno()], [], [], 0)
    return not ready or bool(os.read(sys.stdin.fileno(), 1))


def main():
    # No market/source IO occurs until positive parent ownership is established.
    import numpy  # noqa: F401
    import pandas  # noqa: F401
    import duckdb  # noqa: F401
    # A joinable poller avoids Windows access violations during interpreter
    # teardown with a daemon blocked in the C runtime's pipe read.
    finished = threading.Event()

    def parent_watch():
        while not finished.is_set():
            if not parent_pipe_open():
                os._exit(70)
            finished.wait(0.1)

    if not parent_pipe_open():
        raise SystemExit(70)
    watcher = threading.Thread(target=parent_watch, name="parent-eof")
    watcher.start()
    try:
        request_path = Path(sys.argv[1])
        pipe_output = sys.argv[2] == '--stdout'
        if request_path.stat().st_size > 32_000_000:
            raise ValueError("oversized simulation request")
        request = CalculationRequest.model_validate_json(request_path.read_bytes())
        # The parent owns the result pipe. Producer diagnostics must not be
        # mixed into the single result frame on that pipe.
        from contextlib import redirect_stdout
        if pipe_output:
            with redirect_stdout(sys.stderr):
                result = calculate(request)
        else:
            result = calculate(request)
        text = result.model_dump_json()
        data = text.encode("utf-8")
        if len(data) > 32_000_000:
            raise ValueError("oversized simulation output")
        if not parent_pipe_open():
            raise SystemExit(70)
        if pipe_output:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
            return
        output_path = Path(sys.argv[2])
        temporary = output_path.with_suffix(".partial")
        with temporary.open("x", encoding="utf-8") as stream:
            stream.write(text)
        if not parent_pipe_open():
            raise SystemExit(70)
        os.replace(temporary, output_path)
    finally:
        finished.set()
        watcher.join()


if __name__ == "__main__":
    main()
