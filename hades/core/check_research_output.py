"""Validate a new Hades research artifact without starting a dashboard."""
import argparse
import json
import sys
from pathlib import Path

import duckdb

HADES_ROOT = Path(__file__).resolve().parents[1]
if str(HADES_ROOT) not in sys.path:
    sys.path.insert(0, str(HADES_ROOT))

from core.research_artifact import validate_artifact  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--companion", type=Path)
    args = parser.parse_args()
    try:
        receipt = validate_artifact(args.artifact, args.companion)
    except (OSError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Invalid Hades output: {exc}\n")
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
