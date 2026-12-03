"""Persistent default paths must stay in the collector checkout."""
from pathlib import Path
import os
import sys
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "get_futures_data"))

from collector_config import load_config
from collector_migration import DEFAULT_SOURCE
import futures_common
from get_spot_data import spot_common
import download_price_history


class RepositoryLayoutTests(unittest.TestCase):
    def test_defaults_do_not_depend_on_working_directory(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as outside:
            try:
                os.chdir(outside)
                config = load_config(REPO / "get_futures_data/collector.toml")
                self.assertEqual(config.data_directory, REPO / "data/collector")
                self.assertEqual(futures_common.get_output_folder("5m", "bybit", create=False),
                                 REPO / "data/legacy-prices/futures/bybit/5m")
                self.assertEqual(spot_common.SPOT_DATA_DIR, REPO / "data/legacy-prices/spot")
                self.assertEqual(DEFAULT_SOURCE, REPO / "data/legacy-prices/futures")
                self.assertEqual(download_price_history.parse_args([]).local_dir, REPO / "data/data_vm")
            finally:
                os.chdir(original)


if __name__ == "__main__":
    unittest.main()
