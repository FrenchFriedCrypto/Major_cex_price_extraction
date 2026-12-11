from __future__ import annotations

import unittest
from unittest.mock import patch

from futures_reconcile import reconcile_weex


class WeexSleepTests(unittest.TestCase):
    def test_reconcile_main_uses_weex_specific_sleep(self):
        reconcile_calls = []

        def fake_reconcile_existing_csvs(**kwargs):
            reconcile_calls.append(kwargs)

        with patch.object(reconcile_weex, "reconcile_existing_csvs", fake_reconcile_existing_csvs):
            reconcile_weex.main()

        self.assertEqual(reconcile_calls[0]["sleep_between_calls"], reconcile_weex.WEEX_SLEEP_BETWEEN_CALLS)


if __name__ == "__main__":
    unittest.main()
