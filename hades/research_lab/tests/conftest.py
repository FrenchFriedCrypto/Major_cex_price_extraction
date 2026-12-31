"""Shared isolated native Dip artifact fixture."""

import importlib
from contextlib import closing
import sqlite3
import json
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
import pytest


@pytest.fixture
def dip_source(tmp_path, monkeypatch):
    from core import dip_study
    producer = dip_study.IntradaySweep()
    rows = []
    for day, close in zip(pd.date_range("2024-01-01", periods=5), [10, 10, 12, 10, 15]):
        for bar, stamp in enumerate(pd.date_range(day, periods=288, freq="5min")):
            rows.append((stamp, 10, max(10, close), .5 if bar == 5 and day.day == 1 else 9, close))
    raw = pd.DataFrame(rows, columns=["Open time", "Open", "High", "Low", "Close"])
    root = tmp_path / "dip-output"
    for key, value in {
        "OUTPUT_DIR": root, "SOURCE_CUTOFF_UTC": "2024-01-05T23:55:00Z",
        "THRESHOLDS": (.05, .99), "HORIZON_DAYS": (2,),  # Second threshold never touches.
        "MAX_WORKERS": 1, "MIN_CLOSED_TRADES": 0,
    }.items():
        monkeypatch.setattr(producer, key, value)
    monkeypatch.setattr(producer, "select_source_symbols", lambda *_: (["AAAUSDT", "MISSINGUSDT"], 2))

    def histories(*_):
        yield raw
        yield FileNotFoundError("No history")

    monkeypatch.setattr(producer, "iter_research_histories", histories)
    producer.main()
    return root / producer.ARTIFACT_OUTPUT_FILENAME


@pytest.fixture
def volatility_sources(tmp_path, monkeypatch):
    """Produce all three volatility artifacts, including mixed-side trades."""
    return make_volatility_sources(tmp_path, monkeypatch, pooled=False)


@pytest.fixture
def pooled_volatility_sources(tmp_path, monkeypatch):
    """Produce native pooled outputs with unequal market histories."""
    return make_volatility_sources(tmp_path, monkeypatch, pooled=True)


def make_volatility_sources(tmp_path, monkeypatch, *, pooled):
    targets = [100., 100., 100., 90., 100., 100., 120., 110., 100., 80.]
    closes = [target * (1.01 if bar % 2 else .99) if bar != 287 else target
              for target in targets for bar in range(288)]
    raw = pd.DataFrame({
        "Open time": pd.date_range("2024-01-01", periods=len(closes), freq="5min"),
        "Open": 100., "High": [max(100., close) + 5 for close in closes],
        "Low": [min(100., close) - 5 for close in closes], "Close": closes,
    })
    # A post-entry high makes short losses beyond -100% observable.
    raw.loc[4 * 288 + 10, "High"] = 300.
    root = tmp_path / ("pooled-volatility-output" if pooled else "volatility-output")
    sources = {}
    from core import dip_study
    current_sweep = importlib.import_module("02z_vol_threshold_all_markets").Sweep
    for analysis in ("vol-threshold", "vol-threshold-short", "vol-threshold-directional"):
        if pooled and analysis != "vol-threshold-short":
            module = "02z_" + analysis.replace("-", "_") + "_all_markets"
            sweep = importlib.import_module(module).Sweep()
        else:
            # Generate the historical artifact contract using the retained core,
            # rather than importing the deleted standalone entrypoints.
            class HistoricalSweep(current_sweep):
                @property
                def analysis(self):
                    return analysis

            sweep = HistoricalSweep()
            scope = "_all_markets" if pooled else ""
            sweep.ARTIFACT_OUTPUT_FILENAME = analysis.replace("-", "_") + scope + "_parameter_sweep.duckdb"
            if not pooled:
                sweep.DipSweepStore = dip_study.VolThresholdSweepStore
                sweep.create_store = dip_study.DipSweep.create_store.__get__(sweep)
                sweep.report_results = dip_study.DipSweep.report_results.__get__(sweep)
        for key, value in {
            "OUTPUT_DIR": root, "SOURCE_CUTOFF_UTC": "2024-01-10T23:55:00Z",
            "THRESHOLDS": (.05, 100.), "HORIZON_DAYS": (1,),
            "SIGNAL_MODES": ("day-close", "intraday-max"), "CROSSINGS_OPTIONS": (False, True),
            "MAX_WORKERS": 1, "MIN_CLOSED_TRADES": 0,
        }.items():
            monkeypatch.setattr(sweep, key, value)
        histories = {"AAAUSDT": raw}
        if pooled:
            histories["BBBUSDT"] = raw.iloc[:7*288].copy()
        monkeypatch.setattr(sweep, "select_source_symbols", lambda *_: (list(histories), len(histories)))
        monkeypatch.setattr(sweep, "iter_research_histories", lambda *_: (frame for frame in histories.values()))
        sweep.main()
        sources[sweep.analysis] = root / sweep.ARTIFACT_OUTPUT_FILENAME
    return sources


def make_low_volatility_source(tmp_path, *, grouped, spike=False, short=False, directional=False):
    """Real daily candle store -> native percentile producer -> completed artifact."""
    import lib_candle
    from dataclasses import replace
    from core import volatility_study

    data_dir = tmp_path / "candles"
    batches = tmp_path / "batches.db"
    with closing(sqlite3.connect(batches)) as db:
        db.execute("CREATE TABLE batch_top_symbols(symbol TEXT)")
        symbols = [("AAAUSDT", 125 if grouped else 60), ("SHORTUSDT", 3)]
        if grouped:
            symbols.append(("BBBUSDT", 74))
        db.executemany("INSERT INTO batch_top_symbols VALUES(?)", [(symbol,) for symbol, _ in symbols])
        db.commit()
    with closing(lib_candle.initialize_database("1d", data_dir=data_dir)) as db:
        for symbol, count in symbols:
            days = pd.date_range("2024-01-01", periods=count)
            prices = ([100. + i * 2 + i % 4 * 3 for i in range(count)] if symbol == "BBBUSDT"
                      else [100. + i % 3 * 10 for i in range(count)])
            opens = ([prices[min(i+3, count-1)] * (1.2 if (i+3)%2 else .8) for i in range(count)]
                     if directional else prices)
            raw = pd.DataFrame({"Open time": days, "Open": opens, "High": [max(p,o)*3 if short or directional else max(p,o)+1 for p,o in zip(prices,opens)],
                                "Low": [min(p,o)*.1 for p,o in zip(prices,opens)], "Close": prices, "Volume": 1.,
                                "Close time": days + pd.Timedelta(86399, unit="s")})
            lib_candle.append_candles("1d", symbol, raw, connection=db)
        lib_candle.set_migration_complete(db, True)
    output = tmp_path / "low-volatility-output"
    args = ["--data-dir", str(data_dir), "--batches-db", str(batches),
            "--window-days-grid", "2,3", "--min-history-windows", "1",
            "--percentile-threshold", "85,97,100" if spike else "0,100",
            "--workers", "1", "--output-dir", str(output)]
    if spike:
        upper = importlib.import_module("03b_high_volotile_short")
        study = (volatility_study.VOLATILITY_SPIKE_DIRECTIONAL_STUDY if directional else
                 volatility_study.VOLATILITY_SPIKE_SHORT_STUDY if short else volatility_study.VOLATILITY_SPIKE_STUDY)
        if grouped and short:
            assert upper.main(args) == 0
        else:
            assert volatility_study.run_sweep(
                args, study=replace(study, pool_markets=grouped),
                history_loader=upper.load_research_histories,
            ) == 0
        return output / study.artifact_filename
    if directional:
        producer = importlib.import_module("03_low_volatile")
        study = replace(volatility_study.LOW_VOLATILITY_DIRECTIONAL_STUDY, minimum_closed_trades=0,
                        pool_markets=grouped)
        assert volatility_study.run_sweep(args, study=study, history_loader=producer.load_research_histories) == 0
        return output / study.artifact_filename
    producer = importlib.import_module("03_low_volatile")
    assert producer.main(args, study=replace(producer.LOW_VOLATILITY_STUDY, minimum_closed_trades=0,
                                             pool_markets=grouped)) == 0
    return output / producer.LOW_VOLATILITY_STUDY.artifact_filename


@pytest.fixture
def low_volatility_source(tmp_path):
    return make_low_volatility_source(tmp_path, grouped=False)


@pytest.fixture
def pooled_low_volatility_source(tmp_path):
    return make_low_volatility_source(tmp_path, grouped=True)


@pytest.fixture
def high_volatility_source(tmp_path):
    root = tmp_path / "high-volatility-source"
    root.mkdir()
    return make_low_volatility_source(root, grouped=False, spike=True)


@pytest.fixture
def pooled_high_volatility_source(tmp_path):
    root = tmp_path / "pooled-high-volatility-source"
    root.mkdir()
    return make_low_volatility_source(root, grouped=True, spike=True)


@pytest.fixture
def pooled_high_volatility_short_source(tmp_path):
    root = tmp_path / "pooled-high-volatility-short-source"
    root.mkdir()
    return make_low_volatility_source(root, grouped=True, spike=True, short=True)


@pytest.fixture
def pooled_low_volatility_directional_source(tmp_path):
    root = tmp_path / "pooled-low-volatility-directional-source"
    root.mkdir()
    return make_low_volatility_source(root, grouped=True, directional=True)


@pytest.fixture
def pooled_high_volatility_directional_source(tmp_path):
    root = tmp_path / "pooled-high-volatility-directional-source"
    root.mkdir()
    return make_low_volatility_source(root, grouped=True, spike=True, directional=True)


@pytest.fixture
def price_spike_source(tmp_path):
    producer = importlib.import_module("05_spike_price")
    prices = tmp_path / "spike-prices.csv"
    close = [10.*1.2**i for i in range(25)]
    pd.DataFrame({"date": pd.date_range("2024-01-01", periods=25), "close": close,
                  "low": [p*.1 for p in close]}).to_csv(prices, index=False)
    path = tmp_path / "reports" / "spike_price_parameter_sweep_trades.duckdb"
    assert producer.main(["sweep", str(prices), "--symbol", "AAAUSDT", "--window-days", "3,5",
                          "--target-return-pcts", "10,9999", "--horizons", "2,3",
                          "--minimum-mean-return-pct=-100", "--minimum-median-return-pct=-100",
                          "--minimum-worst-return-pct=-100", "--output", str(path.with_suffix('.json')),
                          "--trades-output", str(path)]) == 0
    return path


@pytest.fixture
def pooled_price_spike_inputs(tmp_path):
    import lib_candle

    data_dir, batches = tmp_path / "price-futures", tmp_path / "price-batches.db"
    with closing(sqlite3.connect(batches)) as db:
        db.execute("CREATE TABLE batch_top_symbols(symbol TEXT)")
        db.executemany("INSERT INTO batch_top_symbols VALUES(?)", [(s,) for s in ("AAAUSDT", "BBBUSDT", "MISSINGUSDT")])
        db.commit()
    with closing(lib_candle.initialize_database("1d", data_dir=data_dir)) as db:
        for symbol, prices in (("AAAUSDT", [10.*1.2**i for i in range(25)]), ("BBBUSDT", [10., 12., 9., 8.] * 4)):
            days = pd.date_range("2024-01-01", periods=len(prices))
            raw = pd.DataFrame({"Open time": days, "Open": prices, "High": prices, "Low": [p*.1 for p in prices],
                                "Close": prices, "Volume": 1., "Close time": days+pd.Timedelta(86399, unit="s")})
            lib_candle.append_candles("1d", symbol, raw, connection=db)
        lib_candle.set_migration_complete(db, True)
    return ["sweep", "--data-dir", str(data_dir), "--batches-db", str(batches), "--workers", "1",
            "--window-days", "2,3,4", "--target-return-pcts", "5,10", "--horizons", "1,2,3,100"]


@pytest.fixture
def pooled_price_spike_source(tmp_path, pooled_price_spike_inputs):
    producer = importlib.import_module("05_spike_price")
    path = tmp_path / "pooled-price" / "spike_price_parameter_sweep_trades.duckdb"
    assert producer.main([*pooled_price_spike_inputs, "--output", str(path.with_suffix('.json')), "--trades-output", str(path)]) == 0
    return path


@pytest.fixture
def pooled_price_spike_short_source(tmp_path, pooled_price_spike_inputs):
    import lib_candle
    producer = importlib.import_module("05a_spike_price_short")
    data_dir = Path(pooled_price_spike_inputs[pooled_price_spike_inputs.index("--data-dir")+1])
    with closing(duckdb.connect(str(lib_candle.db_path_for_interval("1d", data_dir=data_dir)))) as db:
        db.execute("UPDATE candles SET high=close*3")
    path = tmp_path / "pooled-short-price" / "spike_price_short" / "spike_price_short_parameter_sweep_trades.duckdb"
    assert producer.main([*pooled_price_spike_inputs, "--output", str(path.with_suffix('.json')),
                          "--trades-output", str(path)]) == 0
    return path


@pytest.fixture
def price_spike_short_source(tmp_path):
    producer = importlib.import_module("05a_spike_price_short")
    prices = tmp_path / "short-spike-prices.csv"
    close = [10.*1.2**i for i in range(25)]
    pd.DataFrame({"date": pd.date_range("2024-01-01", periods=25), "close": close,
                  "high": [p*3 for p in close]}).to_csv(prices, index=False)
    path = tmp_path / "single-short-price" / "spike_price_short" / "spike_price_short_parameter_sweep_trades.duckdb"
    assert producer.main(["sweep", str(prices), "--symbol", "AAAUSDT", "--window-days", "3,5",
                          "--target-return-pcts", "10", "--horizons", "2,5",
                          "--minimum-mean-return-pct=-100000", "--minimum-median-return-pct=-100000",
                          "--minimum-worst-return-pct=-100000", "--output", str(path.with_suffix('.json')),
                          "--trades-output", str(path)]) == 0
    return path


@pytest.fixture
def btc_atr_source(tmp_path):
    return make_btc_atr_source(tmp_path, "top")


@pytest.fixture
def btc_atr_bottom_source(tmp_path):
    return make_btc_atr_source(tmp_path, "bottom")


@pytest.fixture
def btc_atr_short_source(tmp_path):
    return make_btc_atr_source(tmp_path, "top", "short")


@pytest.fixture
def btc_atr_bottom_short_source(tmp_path):
    return make_btc_atr_source(tmp_path, "bottom", "short")


@pytest.fixture
def btc_atr_source_factory():
    return make_btc_atr_source


def make_btc_atr_source(tmp_path, rank_tail, position_side="long", minimum_closed_trades=0):
    import lib_candle
    producer = importlib.import_module("06_btc_alt_atr")
    repo = Path(__file__).resolve().parents[4]
    reference = json.loads((repo / "tests/fixtures/btc_atr_alt_reference.json").read_text(encoding="utf-8"))
    data_dir, batches = tmp_path / f"futures-{rank_tail}-{position_side}", tmp_path / f"atr-batches-{rank_tail}-{position_side}.db"
    with closing(sqlite3.connect(batches)) as db:
        db.execute("CREATE TABLE date_batches(batch_id INTEGER,real_start_date TEXT,real_end_date TEXT)")
        db.execute("INSERT INTO date_batches VALUES(1,'2023-01-01','2025-01-01')")
        db.execute("CREATE TABLE batch_top_symbols(batch_id INTEGER,symbol TEXT)")
        db.executemany("INSERT INTO batch_top_symbols VALUES(1,?)", [(s,) for s in reference['histories']])
        db.commit()
    with closing(lib_candle.initialize_database('1d', data_dir=data_dir)) as db:
        for symbol, records in reference['histories'].items():
            raw = pd.DataFrame(records).rename(columns={'time':'Open time','close_time':'Close time',
                'open':'Open','high':'High','low':'Low','close':'Close'})
            raw[['Open time','Close time']] = raw[['Open time','Close time']].apply(pd.to_datetime)
            raw['Low'] = raw['Close']*.1
            if position_side == "short" and symbol != "BTCUSDT":
                raw['High'] = raw['Close']*3
            raw['Volume'] = 1.
            lib_candle.append_candles('1d', symbol, raw[list(lib_candle.RAW_COLUMNS)], connection=db)
        lib_candle.set_migration_complete(db, True)
    artifact = producer.run_grid(data_dir, tmp_path / 'reports', batches_db=batches,
        top_counts=(1,2), lookbacks=(3,30), horizons=(3,90), as_of=date.fromisoformat(reference['cutoff']),
        clock=lambda: datetime(2024, 2, 1, tzinfo=timezone.utc), minimum_closed_trades=minimum_closed_trades, rank_tail=rank_tail, position_side=position_side)
    return artifact.path


@pytest.fixture
def spike_atr_source(tmp_path):
    from dataclasses import replace
    import math
    producer = importlib.import_module('07_spike_atr')
    records = []
    for symbol, scale in [('BTCUSDT',1.),('AAAUSDT',2.),('BBBUSDT',3.)]:
        for i, day in enumerate(pd.date_range('2024-01-01',periods=150)):
            opening=(100+i*.2+10*math.sin(i/3))*scale
            close=opening+(1 if i%3 else -1)*scale
            spread=(2+i%9)*scale
            records.append(dict(symbol=symbol,time=day,open=opening,close=close,
                                high=max(opening,close)+spread,low=min(opening,close)-spread))
    prices=tmp_path/'atr-adx-prices.csv'
    pd.DataFrame(records).to_csv(prices,index=False)
    batches=tmp_path/'adx-batches.db'
    with closing(sqlite3.connect(batches)) as db:
        db.execute('CREATE TABLE date_batches(batch_id INTEGER,real_start_date TEXT,real_end_date TEXT)')
        db.execute("INSERT INTO date_batches VALUES(1,'2024-01-01','2024-12-31')")
        db.execute('CREATE TABLE batch_top_symbols(batch_id INTEGER,symbol TEXT)')
        db.executemany('INSERT INTO batch_top_symbols VALUES(1,?)',[('AAAUSDT',),('BBBUSDT',)])
        db.commit()
    config=replace(producer.StudyConfig(),input_file=prices,batches_db=batches,output_dir=tmp_path/'reports',
        atr_periods=(7,),atr_percentile_lookback=(10,),atr_top_pcts=(10.,50.),adx_periods=(7,),
        adx_high_mins=(0.,),doji_max_body_pcts=(0.,),horizons=(7,200),minimum_review_setups=1)
    _, path=producer.run(config)
    return path


@pytest.fixture
def market_group_sources(tmp_path, monkeypatch):
    """Unequal market trade counts distinguish pooled metrics from symbol averages."""
    raw = pd.DataFrame({
        "Open time": pd.date_range("2024-01-01", periods=7*288, freq="5min"),
        "Open": 100., "High": 105., "Low": 95., "Close": 100.,
    })
    raw.loc[5, "High"] = 115.
    raw.loc[10, "Low"] = 80.
    raw.loc[288+5, "Low"] = 80.
    raw.loc[2*288+5, "High"] = 120.
    raw.loc[2*288+10, "Low"] = 80.
    raw.loc[3*288-1, ["High", "Close"]] = [132., 132.]
    raw.loc[3*288+5, "Low"] = 85.
    raw.loc[3*288+10, "High"] = 120.
    raw.loc[4*288+11, "Low"] = 5.  # A selected trade reaches every supported stop.
    raw.loc[6*288-1, ["Low", "Close"]] = [72., 72.]
    raw.loc[6*288+5, ["Low", "High"]] = [85., 115.]
    flat = raw.copy()
    flat[["High", "Low", "Close"]] = [105., 95., 100.]
    histories = {"AAAUSDT": raw, "BBBUSDT": raw.iloc[:3*288].copy(),
                 "FLATUSDT": flat, "MISSINGUSDT": FileNotFoundError("No history")}
    root = tmp_path / "all-market-output"
    sources = {}
    for module in ("02e_intraday_dip_all_markets", "02f_intraday_dip_spike_combined_all_markets"):
        study = importlib.import_module(module).Sweep()
        for name, value in {
            "OUTPUT_DIR": root, "SOURCE_CUTOFF_UTC": "2024-01-07T23:55:00Z",
            "THRESHOLDS": (.1, .99), "HORIZON_DAYS": (2, 10), "MIN_CLOSED_TRADES": 3,
            "MAX_WORKERS": 1,
        }.items():
            monkeypatch.setattr(study, name, value)
        monkeypatch.setattr(study, "select_source_symbols", lambda *_: (list(histories), len(histories)))
        monkeypatch.setattr(study, "iter_research_histories", lambda *_: (frame for frame in histories.values()))
        study.main()
        sources[study.analysis] = root / study.ARTIFACT_OUTPUT_FILENAME
    return sources


