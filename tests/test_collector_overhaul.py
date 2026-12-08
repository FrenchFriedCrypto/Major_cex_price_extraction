"""Offline tests for the staged Python collector, using isolated SQLite roots."""

from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "get_futures_data"))

from collector_config import load_config
from collector_markets import (
    Market, DiscoveryError, fetch_bybit_instruments, bybit_markets,
    mexc_markets, bitget_markets,
)
from collector_state import Registry, latest_refresh_due_ms, valid_opening_hints
from collector_storage import HotStore
from futures_collector import DiscoveryScheduler, main
from futures_common import FetchResult, FetchWindowError, KlineValidationError, request_json_result
from futures_rate_limit import CrossProcessRollingRateLimiter
import futures_common


CONFIG = ROOT / "get_futures_data" / "collector.toml"
STEP = 300000
BASE = int(datetime(2026, 11, 30, tzinfo=timezone.utc).timestamp() * 1000)
RETRY = 5000


def market(symbol, **kwargs):
    return Market(symbol, symbol, **kwargs)


def row(open_ms, close=10.0):
    return [open_ms, 10.0, 12.0, 9.0, close, 1.5]


class ConfigTests(unittest.TestCase):
    def test_defaults_and_config_does_not_create_state(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "new"
            config = load_config(CONFIG, data_directory=root)
            self.assertEqual(config.exchanges, ("bybit", "mexc", "bitget", "hyperliquid"))
            self.assertEqual(config.intervals, ("5m", "4h"))
            self.assertEqual(config.settlement_delay_seconds, 30)
            self.assertEqual(config.scheduling.workers["bitget"], 3)
            self.assertEqual(config.scheduling.rate_budgets["bybit"], 4)
            self.assertEqual(config.scheduling.rate_budgets["bitget"], 4)
            self.assertEqual(config.scheduling.historical_empty_retry_max_seconds, 86400)
            self.assertFalse(root.exists())
            self.assertEqual(main(["--data-directory", str(root), "status"]), 0)
            self.assertFalse(root.exists())

    def test_invalid_intervals_or_duplicate_names(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.toml"
            for intervals in ('["2h"]', '["5m", "5m"]'):
                path.write_text(f'[collector]\nintervals={intervals}\n[storage]\ndata_directory="test"\n',
                                encoding="utf-8")
                with self.assertRaises(ValueError):
                    load_config(path)

    def test_omitted_rate_settings_use_conservative_defaults(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "minimal.toml"
            path.write_text('[collector]\nexchanges=["bitget"]\n[storage]\ndata_directory="data"\n',
                            encoding="utf-8")
            config = load_config(path)
            self.assertEqual(config.scheduling.workers["bitget"], 3)
            self.assertEqual(config.scheduling.rate_budgets["bybit"], 4)
            self.assertEqual(config.scheduling.rate_budgets["bitget"], 4)

    def test_historical_empty_retry_ceiling_cannot_be_below_normal_ceiling(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.toml"
            path.write_text('[storage]\ndata_directory="data"\n[scheduling]\n'
                            'historical_empty_retry_max_seconds=3599\n', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "historical_empty_retry_max_seconds"):
                load_config(path)


class DiscoveryTests(unittest.TestCase):
    @staticmethod
    def bybit_row(symbol, kind="LinearPerpetual", **kwargs):
        return {"symbol": symbol, "quoteCoin": "USDT", "settleCoin": "USDT",
                "status": "Trading", "contractType": kind, **kwargs}

    def test_complete_pagination_filters_dated_contracts_and_keeps_native_id(self):
        pages = [
            {"retCode": 0, "result": {"list": [self.bybit_row("BTCUSDT", symbolId=5),
              self.bybit_row("DATEDUSDT", kind="LinearFutures")], "nextPageCursor": "next"}},
            {"retCode": 0, "result": {"list": [self.bybit_row("ETHUSDT")], "nextPageCursor": ""}},
        ]
        request = Mock(side_effect=pages)
        found = bybit_markets(fetch_bybit_instruments(request, "url"))
        self.assertEqual([(m.native_id, m.symbol) for m in found],
                         [("5", "BTCUSDT"), ("ETHUSDT", "ETHUSDT")])
        self.assertEqual(request.call_args.kwargs["params"]["cursor"], "next")

    def test_partial_pagination_or_malformed_page_rejected(self):
        first = {"retCode": 0, "result": {"list": [self.bybit_row("BTCUSDT")],
                                         "nextPageCursor": "next"}}
        for second in (None, first, {"retCode": 0, "result": {"list": [None], "nextPageCursor": ""}},
                       {"retCode": 0, "result": {"list": [self.bybit_row("ETHUSDT")]}}):
            with self.subTest(second=second):
                with self.assertRaises(DiscoveryError):
                    fetch_bybit_instruments(Mock(side_effect=[first, second]), "url")

    def test_malformed_records_and_empty_snapshots_are_rejected(self):
        for function, payload in (
            (mexc_markets, {"success": True, "data": []}),
            (mexc_markets, {"success": True, "data": [{"symbol": "BTC_USDT"}]}),
            (bitget_markets, {"code": "00000", "data": [None]}),
            (bybit_markets, [{"symbol": "BTCUSDT", "quoteCoin": "USDT"}]),
        ):
            with self.subTest(function=function):
                with self.assertRaises(DiscoveryError):
                    function(payload)

    def test_exchange_explicit_delisting_and_maintenance(self):
        def mexc(symbol, state):
            return {"symbol": symbol, "quoteCoin": "USDT", "settleCoin": "USDT", "state": state}
        found = mexc_markets({"success": True, "data": [
            mexc("ACTIVE_USDT", 0), mexc("OLD_USDT", 3), mexc("PAUSED_USDT", 4),
        ]})
        self.assertEqual([(m.symbol, m.delisted) for m in found], [
            ("ACTIVE_USDT", False), ("OLD_USDT", True), ("PAUSED_USDT", False)
        ])

    def test_mexc_opening_hint_preserves_creation_identity(self):
        base = {"symbol": "A_USDT", "quoteCoin": "USDT", "settleCoin": "USDT",
                "state": 0, "createTime": BASE}
        for opening, expected in ((BASE + STEP, BASE + STEP), (0, None),
                                  (BASE - STEP, None), (BASE + 2 * 86400000, None),
                                  ("invalid", None)):
            with self.subTest(opening=opening):
                result = mexc_markets({"success": True, "data": [dict(base, openingTime=opening)]})[0]
                self.assertEqual(result.listing_ms, BASE)
                self.assertEqual(result.raw_listing, BASE)
                self.assertEqual(result.opening_ms, expected)


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.config = load_config(CONFIG, data_directory=Path(self.directory.name))
        self.registry = Registry(self.config.state_path)
        self.addCleanup(lambda: self.registry.db.close())

    def snapshot(self, markets, when, change=100, exchange="bybit"):
        return self.registry.apply_snapshot(exchange, markets, when, retry_ms=RETRY,
                                            change_percent=change)

    def test_refresh_schedule_and_restart_catchup(self):
        self.assertTrue(self.registry.is_refresh_due("bybit", BASE - 1000, self.config))
        self.snapshot([market("BTC")], BASE - 1000)
        self.assertFalse(self.registry.is_refresh_due("bybit", BASE - 1, self.config))
        self.assertTrue(self.registry.is_refresh_due("bybit", BASE, self.config))
        self.snapshot([market("BTC")], BASE)
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.assertFalse(self.registry.is_refresh_due("bybit", BASE + 1000, self.config))
        self.assertTrue(self.registry.is_refresh_due("bybit", BASE + 86400000, self.config))
        self.assertEqual(latest_refresh_due_ms(BASE, self.config.timezone, self.config.refresh_time), BASE)

    def test_missing_market_confirmed_only_on_second_valid_snapshot(self):
        self.snapshot([market("BTC"), market("ETH")], BASE)
        eth_id = next(m["id"] for m in self.registry.active_markets("bybit") if m["symbol"] == "ETH")
        self.snapshot([market("BTC")], BASE + 1000)
        self.assertEqual(self.registry.active_markets("bybit")[1]["status"], "suspect")
        self.assertFalse(self.registry.is_refresh_due("bybit", BASE + 5999, self.config))
        self.assertTrue(self.registry.is_refresh_due("bybit", BASE + 6000, self.config))
        self.registry.record_failure("bybit", BASE + 2000, RETRY, "network error")
        self.assertEqual(len(self.registry.active_markets("bybit")), 2)
        self.assertEqual(self.registry.discovery_state("bybit")["version"], 2)
        self.snapshot([market("BTC")], BASE + 8000)
        self.assertEqual(len(self.registry.active_markets("bybit")), 1)
        self.assertEqual(self.registry.db.execute("SELECT status FROM markets WHERE id=?", (eth_id,)).fetchone()[0],
                         "delisted")

    def test_early_refresh_is_durable_rate_limited_and_does_not_override_errors(self):
        self.snapshot([market("BTC")], BASE, exchange="mexc")
        self.assertFalse(self.registry.request_early_refresh("mexc", BASE + 3599999))
        now = BASE + 3600000
        self.assertTrue(self.registry.request_early_refresh("mexc", now))
        self.assertFalse(self.registry.request_early_refresh("mexc", now + 1))
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.assertTrue(self.registry.is_refresh_due("mexc", now, self.config))
        self.registry.record_failure("mexc", now, RETRY, "network error")
        self.assertFalse(self.registry.request_early_refresh("mexc", now + 1))
        self.assertFalse(self.registry.is_refresh_due("mexc", now + RETRY - 1, self.config))
        self.assertTrue(self.registry.is_refresh_due("mexc", now + RETRY, self.config))
        self.snapshot([market("BTC")], now + RETRY, exchange="mexc")
        self.assertFalse(self.registry.is_refresh_due("mexc", now + RETRY + 1, self.config))

    def test_prompt_confirmation_can_restore_temporarily_missing_market(self):
        markets = [market("BTC"), market("ETH")]
        self.snapshot(markets, BASE, exchange="mexc")
        self.snapshot(markets[:1], BASE + 1000, exchange="mexc")
        original = self.registry.active_markets("mexc")[1]["id"]
        now = BASE + 1000 + RETRY
        config = replace(self.config, exchanges=("mexc",))
        scheduler = DiscoveryScheduler(config, self.registry, discover_fn=lambda _: markets,
                                       clock=lambda: now)
        self.assertEqual(scheduler.run(once=True), {"mexc": True})
        restored = self.registry.active_markets("mexc")[1]
        self.assertEqual((restored["id"], restored["status"], restored["missing_count"]),
                         (original, "active", 0))
        self.assertFalse(self.registry.is_refresh_due("mexc", now + 1, config))

    def test_opening_hint_additive_schema_upgrade_preserves_existing_catalog(self):
        self.snapshot([market("BTC", listing_ms=BASE)], BASE, exchange="mexc")
        mid = self.registry.active_markets("mexc")[0]["id"]
        self.registry.db.execute("DROP TABLE market_opening_hints")
        self.registry.db.close()
        with Registry(self.config.state_path, read_only=True) as old:
            self.assertEqual(valid_opening_hints(old.db, "mexc"), {})
        self.registry = Registry(self.config.state_path)
        self.assertEqual(self.registry.active_markets("mexc")[0]["id"], mid)
        self.snapshot([market("BTC", listing_ms=BASE, opening_ms=BASE + STEP)],
                      BASE + 2 * STEP, exchange="mexc")
        self.assertEqual(valid_opening_hints(self.registry.db, "mexc"), {mid: BASE + STEP})
        self.assertEqual(self.registry.active_markets("mexc")[0]["listing_ms"], BASE)
        self.assertEqual(self.registry.db.execute("PRAGMA user_version").fetchone()[0], 4)

    def test_suspicious_snapshot_requires_same_independent_confirmation(self):
        self.snapshot([market("BTC"), market("ETH"), market("SOL")], BASE)
        pending = self.snapshot([market("BTC")], BASE + 1000, change=20)
        self.assertFalse(pending.accepted)
        self.assertEqual(self.registry.discovery_state("bybit")["version"], 1)
        self.assertEqual(len(self.registry.active_markets("bybit")), 3)
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        self.assertFalse(self.registry.is_refresh_due("bybit", BASE + 5999, self.config))
        self.assertTrue(self.registry.is_refresh_due("bybit", BASE + 6000, self.config))
        confirmed = self.snapshot([market("BTC")], BASE + 6000, change=20)
        self.assertTrue(confirmed.accepted)
        self.assertEqual(self.registry.discovery_state("bybit")["version"], 2)

    def test_explicit_delist_relisting_and_symbol_reuse(self):
        first = market("BTC", listing_ms=BASE - STEP)
        self.snapshot([first, market("ETH")], BASE)
        first_id = self.registry.active_markets("bybit")[0]["id"]
        self.snapshot([replace(first, delisted=True), market("ETH")], BASE + 1000)
        self.assertEqual([m["symbol"] for m in self.registry.active_markets("bybit")], ["ETH"])
        self.snapshot([first, market("ETH")], BASE + 2000)
        self.assertEqual(self.registry.active_markets("bybit")[0]["id"], first_id)
        self.snapshot([replace(first, listing_ms=BASE + STEP), market("ETH")], BASE + STEP)
        newest = self.registry.active_markets("bybit")[0]
        self.assertNotEqual(newest["id"], first_id)
        self.assertEqual(newest["lifecycle"], 2)

    def test_rejected_snapshot_rolls_back_and_valid_other_exchange_commits(self):
        self.snapshot([market("BTC")], BASE)
        with self.assertRaises(DiscoveryError):
            self.snapshot([], BASE + 1000)
        self.assertEqual(self.registry.discovery_state("bybit")["version"], 1)

        def discover(exchange):
            if exchange == "mexc":
                raise DiscoveryError("broken response")
            return [market(exchange)]

        scheduler = DiscoveryScheduler(self.config, self.registry, discover_fn=discover,
                                       clock=lambda: BASE + 1000)
        results = scheduler.run(once=True)
        self.assertEqual(results, {"mexc": False, "bitget": True, "hyperliquid": True})
        self.assertEqual(self.registry.discovery_state("bitget")["version"], 1)
        self.assertEqual(self.registry.discovery_state("hyperliquid")["version"], 1)
        self.assertEqual(self.registry.discovery_state("mexc")["version"], 0)
        self.assertFalse(self.registry.is_refresh_due("mexc", BASE + 1001, self.config))

    def test_hot_store_contiguous_commits_and_preserved_gap(self):
        self.snapshot([market("BTC")], BASE)
        market_id = self.registry.active_markets("bybit")[0]["id"]
        store = HotStore(self.registry)

        def commit(start, end, rows):
            return store.commit_window(market_id, "BTC", "5m", start, end,
                                       FetchResult.success(rows), now_ms=BASE + 10 * STEP)

        self.assertEqual(commit(BASE, BASE + STEP, [row(BASE)]), 1)
        self.assertEqual(commit(BASE + 2 * STEP, BASE + 3 * STEP, [row(BASE + 2 * STEP)]), 2)
        self.assertEqual(store.gaps(market_id, "5m", BASE, BASE + 3 * STEP),
                         [(BASE + STEP, BASE + 2 * STEP)])
        with self.assertRaises(KlineValidationError):
            commit(BASE + STEP, BASE + 2 * STEP, [])
        self.assertEqual(store.coverage(market_id, "5m"),
                         [(BASE, BASE + STEP), (BASE + 2 * STEP, BASE + 3 * STEP)])
        self.assertEqual(commit(BASE + STEP, BASE + 2 * STEP, [row(BASE + STEP)]), 3)
        self.assertEqual(store.coverage(market_id, "5m"), [(BASE, BASE + 3 * STEP)])
        self.assertEqual(commit(BASE, BASE + STEP, [row(BASE, close=11.0)]), 4)
        self.registry.db.close()
        self.registry = Registry(self.config.state_path)
        store = HotStore(self.registry)
        self.assertEqual(store.coverage(market_id, "5m"), [(BASE, BASE + 3 * STEP)])
        self.assertEqual(self.registry.db.execute("SELECT close,close_ms FROM hot_candles WHERE open_ms=?",
                                                 (BASE,)).fetchone()[:], (11.0, BASE + STEP - 1))
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 3)

    def test_failed_partial_unsettled_and_off_grid_never_commit(self):
        self.snapshot([market("BTC")], BASE)
        market_id = self.registry.active_markets("bybit")[0]["id"]
        store = HotStore(self.registry)
        for payload, error, now in (
            (FetchResult.retryable_failure("rate limit"), FetchWindowError, BASE + 3 * STEP),
            (FetchResult.success([row(BASE)]), KlineValidationError, BASE + 3 * STEP),
            (FetchResult.success([row(BASE), row(BASE + STEP)]), KlineValidationError, BASE + 2 * STEP),
            (FetchResult.success([row(BASE + 0.5), row(BASE + STEP)]), KlineValidationError, BASE + 3 * STEP),
            (FetchResult.success([row(BASE), row(BASE, 11.0), row(BASE + STEP)]),
             KlineValidationError, BASE + 3 * STEP),
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(error):
                    store.commit_window(market_id, "BTC", "5m", BASE, BASE + 2 * STEP,
                                        payload, now_ms=now)
        self.assertEqual(store.coverage(market_id, "5m"), [])
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 0)
        self.assertEqual(self.registry.db.execute("SELECT revision FROM candle_revision").fetchone()[0], 0)

    def test_native_four_hour_candles_have_separate_coverage(self):
        self.snapshot([market("BTC")], BASE)
        market_id = self.registry.active_markets("bybit")[0]["id"]
        store = HotStore(self.registry)
        four_hours = 14400000
        store.commit_window(market_id, "BTC", "4h", BASE, BASE + four_hours,
                            FetchResult.success([row(BASE)]), now_ms=BASE + four_hours + 30000)
        store.commit_window(market_id, "BTC", "5m", BASE, BASE + STEP,
                            FetchResult.success([row(BASE)]), now_ms=BASE + STEP + 30000)
        self.assertEqual(store.coverage(market_id, "4h"), [(BASE, BASE + four_hours)])
        self.assertEqual(store.coverage(market_id, "5m"), [(BASE, BASE + STEP)])
        with Registry(self.config.state_path, read_only=True) as reader:
            self.assertEqual(reader.status(["bybit"])["bybit"]["version"], 1)
            self.assertEqual(reader.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 2)

    def test_database_failure_rolls_back_rows_and_revision(self):
        self.snapshot([market("BTC")], BASE)
        market_id = self.registry.active_markets("bybit")[0]["id"]
        self.registry.db.execute("""CREATE TRIGGER refuse_coverage BEFORE INSERT ON verified_coverage
                                 BEGIN SELECT RAISE(ABORT, 'simulated write failure'); END""")
        import sqlite3
        with self.assertRaises(sqlite3.IntegrityError):
            HotStore(self.registry).commit_window(market_id, "BTC", "5m", BASE, BASE + STEP,
                                                 FetchResult.success([row(BASE)]), now_ms=BASE + 2 * STEP)
        self.assertEqual(self.registry.db.execute("SELECT COUNT(*) FROM hot_candles").fetchone()[0], 0)
        self.assertEqual(self.registry.db.execute("SELECT revision FROM candle_revision").fetchone()[0], 0)


class HttpTests(unittest.TestCase):
    def test_bitget_429_without_retry_after_blocks_all_workers_and_backs_off(self):
        response = Mock(status_code=429, headers={}, text="Too Many Requests")
        shared = Mock()
        sleep = Mock()
        with patch.object(futures_common, "_request", return_value=response):
            result = request_json_result("https://api.bitget.com/api/v2/mix/market/history-candles",
                                         rate_limiter=shared, sleep_func=sleep)
        self.assertFalse(result.succeeded)
        self.assertEqual(result.status_code, 429)
        self.assertEqual(shared.acquire.call_count, 3)
        self.assertEqual([call.args[0] for call in shared.block_for.call_args_list], [30, 60, 120])
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [30, 60])

    def test_bitget_honors_longer_retry_after(self):
        throttled = Mock(status_code=429, headers={"Retry-After": "35"}, text="limited")
        success = Mock(status_code=200, headers={})
        success.json.return_value = {"code": "00000", "data": []}
        limiter = Mock()
        sleep = Mock()
        with patch.object(futures_common, "_request", side_effect=[throttled, success]):
            result = request_json_result("https://api.bitget.com/api/v2/mix/market/history-candles",
                                         rate_limiter=limiter, sleep_func=sleep)
        self.assertTrue(result.succeeded)
        limiter.block_for.assert_called_once_with(35.0)
        sleep.assert_called_once_with(35.0)

    def test_bitget_final_429_cooldown_is_shared_with_next_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "bitget.json"
            now = Mock(return_value=100.0)

            def sleep(seconds):
                now.return_value += seconds

            shared = CrossProcessRollingRateLimiter(state, 8, 1.0, clock=now, sleeper=sleep)
            second_worker = CrossProcessRollingRateLimiter(state, 8, 1.0, clock=now, sleeper=sleep)
            response = Mock(status_code=429, headers={}, text="limited")
            with patch.object(futures_common, "_request", return_value=response):
                result = request_json_result("https://api.bitget.com/api/v2/mix/market/history-candles",
                                             rate_limiter=shared, sleep_func=sleep, max_retries=1)
            self.assertFalse(result.succeeded)
            self.assertEqual(now(), 100.0)
            second_worker.acquire()
            self.assertEqual(now(), 130.0)

    def test_retry_after_and_endpoint_budget_each_attempt(self):
        response = Mock(status_code=429, headers={"Retry-After": "7"}, text="limited")
        success = Mock(status_code=200, headers={})
        success.json.return_value = {"success": True}
        shared = Mock()
        endpoint = Mock()
        sleep = Mock()
        with (
            patch.object(futures_common, "_request", side_effect=[response, success]),
            patch.object(futures_common, "get_exchange_rate_limiter", return_value=shared),
            patch.object(futures_common, "get_endpoint_rate_limiter", return_value=endpoint),
        ):
            result = request_json_result("https://contract.mexc.com/api/v1/contract/detail",
                                         sleep_func=sleep)
        self.assertTrue(result.succeeded)
        self.assertEqual(shared.acquire.call_count, 2)
        self.assertEqual(endpoint.acquire.call_count, 2)
        sleep.assert_called_once_with(7.0)
        shared.block_for.assert_called_once_with(7.0)


if __name__ == "__main__":
    unittest.main()
