"""Test-only source-call counter around the unmodified calculation worker."""

from collections import Counter
import json
from pathlib import Path
import sys

from engine.registry import REPO_ROOT
from engine import simulation_worker

sys.path.insert(0, str(REPO_ROOT))
import lib_candle


if __name__ == '__main__':
    request, output, report = sys.argv[1:]
    calls = Counter()
    for name in ('load_raw_candles', 'open_database_for_read'):
        original = getattr(lib_candle, name)

        def counted(*args, _name=name, _original=original, **kwargs):
            calls[_name] += 1
            return _original(*args, **kwargs)

        setattr(lib_candle, name, counted)
    sys.argv = [sys.argv[0], request, output]
    simulation_worker.main()
    Path(report).write_text(json.dumps(dict(calls)), encoding='utf-8')
