"""Resolve physical candle bindings for one owned dashboard runtime."""

import json
from pathlib import Path

from core.combined_twap_identity import APPS as COMBINED_APPS
from core.study_catalog import EXACT_ID_STUDIES

from .intraday_apps import INTRADAY_APPS
from .market_updater import legacy_low_volatility_sources
from .registry import REPO_ROOT
from .trade_viewer import CandleRepository


def _saved_bindings(store):
    with store.connection() as connection:
        saved = {
            row["app_id"]: json.loads(row["source_json"])
            for row in connection.execute("SELECT app_id,source_json FROM sim_app_config")
        }
        restored = {
            row["app_id"]: row["physical_root"]
            for row in connection.execute("SELECT app_id,logical_source_json,physical_root FROM sim_restore_alias")
            if json.loads(row["logical_source_json"]) == saved.get(row["app_id"])
        }
        backup = connection.execute("SELECT body FROM sim_backup_status WHERE id=1").fetchone()
        if backup and json.loads(backup[0]).get("restored_from_bundle_id"):
            for app_id, source in saved.items():
                restored.setdefault(app_id, source["declared_root"])
    return saved, restored


def resolve_candles(store, overrides):
    saved, restored = _saved_bindings(store)
    futures_root = REPO_ROOT / "Strategies" / "data"
    spot_root = (futures_root / "spot").resolve()

    def configured(app_id):
        value = overrides.get(app_id)
        return restored.get(app_id) if value is None else value

    candles = {
        "spikescope": CandleRepository(configured("spikescope")),
        "dip": CandleRepository(configured("dip") or futures_root),
        "crash-twap": CandleRepository(configured("crash-twap") or futures_root),
    }
    daily = candles["spikescope"]
    dip_root = candles["dip"].data_dir
    previous = saved.get("low-volatility", {})
    volatility_root = (configured("low-volatility") if previous.get("market_type") == "perpetual"
                       else overrides.get("low-volatility"))
    volatility = candles["low-volatility"] = CandleRepository(volatility_root or daily.data_dir)
    if volatility.data_dir.is_relative_to(spot_root):
        raise ValueError("Low Volatility requires a Futures candle root separate from the Spot store")
    if previous.get("market_type") == "spot":
        declared = previous["declared_root"]
        if volatility.data_dir in {Path(declared).resolve(), Path(restored.get("low-volatility", declared)).resolve()}:
            raise ValueError("Low Volatility Futures source must not reuse the legacy Spot candle root")
    _, legacy_roots = legacy_low_volatility_sources(store)
    if volatility.data_dir in {Path(path).resolve() for path in legacy_roots.values()}:
        raise ValueError("Low Volatility Futures source must not reuse an outstanding Spot position's candle root")

    for app_id in INTRADAY_APPS:
        if app_id != "dip":
            candles[app_id] = CandleRepository(overrides.get(app_id) or restored.get(app_id) or dip_root)
    for app_id in COMBINED_APPS:
        candles[app_id] = CandleRepository(overrides.get(app_id) or restored.get(app_id) or daily.data_dir)
        if candles[app_id].data_dir == spot_root:
            raise ValueError("Combined TWAP requires futures candle data")
    for app_id, study in EXACT_ID_STUDIES.items():
        default = dip_root if study.timeframe == "5m" else daily.data_dir
        source = CandleRepository(overrides.get(app_id) or restored.get(app_id) or default)
        if source.data_dir == spot_root:
            raise ValueError("Standalone studies require Futures candle roots separate from Spot")
        candles[app_id] = daily if study.timeframe == "1d" and source.data_dir == daily.data_dir else source
    return candles
