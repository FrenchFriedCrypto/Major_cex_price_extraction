"""Independent combined lower/upper-tail TWAP study and dated selection engine.

The directional studies and their output artifacts are deliberately not imported.
Signal selection depends only on completed candles and scheduled reservations.
"""

from __future__ import annotations

import argparse
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import hashlib
import itertools
import json
import math
from pathlib import Path
import sqlite3
import sys
from time import monotonic
from uuid import uuid4

import duckdb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lib_candle import CandleStoreError, open_database_for_read  # noqa: E402
from core.research_trade_output import (  # noqa: E402
    EMPTY_METRICS,
    METRIC_COLUMNS,
    TRADE_COLUMNS,
    populate_metrics,
    publication_lock,
)
from core.transaction_csv import FILL_CORE_COLUMNS, empty_trade_record, stable_id  # noqa: E402
from core.combined_twap_identity import (  # noqa: E402
    APPS,
    METHODOLOGY,
    Parameter,
    DATA_ROOT,
    output_path,
)

COLUMNS = ["open", "high", "low", "close", "volume"]
GRID = {
    "event_window_days": [30, 60],
    "threshold": [0.25, 0.35, 0.5],
    "volume_top_n": [10, 20],
    "retest_window_days": [60, 90],
    "retest_tolerance": [0.02, 0.05],
    "breadth_threshold": [0.6],
    "admission_days": [3, 7],
    "entry_delay_days": [1, 3],
    "entry_split_days": [1, 3, 7],
    "horizon_days": [60, 90],
}
DAY = timedelta(days=1)
WRITE_BATCH_ROWS = 8192
PROGRESS_INTERVAL_SECONDS = 5


def yesterday():
    return datetime.now(timezone.utc).date() - DAY


def batch_universe(path, benchmarks, excluded):
    with closing(
        sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        symbols = {
            r[0].strip().upper()
            for r in db.execute("SELECT DISTINCT symbol FROM batch_top_symbols")
        }
    return tuple(sorted(symbols - set(benchmarks) - set(excluded)))


def load_candles(data_dir, symbols, start, end):
    """One bounded, read-only market snapshot, with no forward filling."""
    if Path(data_dir).resolve().is_relative_to((DATA_ROOT / "spot").resolve()):
        raise ValueError("combined TWAP requires futures candles")
    if end > yesterday() or end < start:
        raise ValueError("invalid completed UTC date range")
    index = pd.date_range(start, end, freq="D")
    symbols = sorted(set(symbols))
    with closing(open_database_for_read("1d", data_dir=data_dir)) as connection:
        history = connection.execute(
            "SELECT symbol, open_time, open, high, low, close, volume FROM candles "
            "WHERE symbol IN (" + ",".join("?" for _ in symbols) + ") "
            "AND open_time >= ? AND open_time < ? AND close_time < ? ORDER BY symbol,open_time",
            [*symbols, start, end + DAY, end + DAY],
        ).fetchdf()
    frames = {}
    for symbol, group in history.groupby("symbol"):
        times = pd.to_datetime(group.open_time, utc=True).dt.tz_localize(None)
        if times.duplicated().any() or not times.eq(times.dt.normalize()).all():
            raise ValueError(f"{symbol}: duplicate or off-grid daily candles")
        frame = group[COLUMNS].astype(float)
        frame.index = pd.DatetimeIndex(times)
        frames[symbol] = frame.reindex(index)
    return {
        symbol: frames.get(
            symbol, pd.DataFrame(index=index, columns=COLUMNS, dtype=float)
        )
        for symbol in symbols
    }


def positive(value):
    return bool(pd.notna(value) and math.isfinite(value) and value > 0)


def valid_rows(frame):
    values = frame[COLUMNS].to_numpy(dtype=float)
    return pd.Series(
        np.isfinite(values).all(axis=1)
        & (values[:, :4] > 0).all(axis=1)
        & (values[:, 4] >= 0)
        & (values[:, 1] >= values[:, 2]),
        index=frame.index,
    )


class Engine:
    """Cache trigger, rank, eligibility and first-retest work across exact grids."""

    def __init__(self, frames, cutoff):
        self.cutoff = pd.Timestamp(cutoff)
        if not frames or not any(len(frame) for frame in frames.values()):
            raise ValueError("no input candle dates")
        start = min(
            pd.Timestamp(frame.index.min()) for frame in frames.values() if len(frame)
        )
        index = pd.date_range(start, self.cutoff)
        self.frames = {s: f.reindex(index) for s, f in frames.items()}
        self.valid = {s: valid_rows(f) for s, f in self.frames.items()}
        self.first_valid = {
            s: flags.index[flags][0] if flags.any() else None
            for s, flags in self.valid.items()
        }
        for name, limit in (
            ("triggers", 1024),
            ("ranks", 8192),
            ("extreme", 32768),
            ("retest", 65536),
            ("entries", 32768),
            ("mae", 32768),
        ):
            setattr(self, name, lru_cache(maxsize=limit)(getattr(self, name)))

    def triggers(self, benchmark, start, window, threshold, overlap, direction):
        close = self.frames[benchmark].close.where(self.valid[benchmark])
        values = close / close.shift(window) - 1
        candidates = values.loc[pd.Timestamp(start) : self.cutoff]
        candidates = (
            candidates[candidates <= -threshold]
            if direction == "crash"
            else candidates[candidates >= threshold]
        )
        selected, next_date = [], pd.Timestamp.min
        for day in candidates.index:
            if overlap or day >= next_date:
                selected.append(day)
                next_date = day + window * DAY
        return tuple(selected)

    def ranks(self, universe, day):
        pairs = [(s, self.frames[s].volume.get(day)) for s in universe]
        return tuple(
            s
            for s, v in sorted(
                ((s, v) for s, v in pairs if positive(v)),
                key=lambda row: (-row[1], row[0]),
            )
        )

    def extreme(self, symbol, day, window, direction):
        dates = pd.date_range(day - window * DAY, day)
        if not self.valid[symbol].reindex(dates, fill_value=False).all():
            return None
        frame = self.frames[symbol].loc[dates]
        return float(frame.low.min() if direction == "crash" else frame.high.max())

    def retest(self, symbol, trigger, end, extreme, tolerance, direction):
        frame = self.frames[symbol].loc[trigger + DAY : end]
        series = frame.low if direction == "crash" else frame.high
        valid = series.map(positive) & self.valid[symbol].reindex(
            series.index, fill_value=False
        )
        hits = valid & (
            series <= extreme * (1 + tolerance)
            if direction == "crash"
            else series >= extreme * (1 - tolerance)
        )
        return hits.index[hits.argmax()] if hits.any() else None

    def decisions(self, p):
        """Chronological, inclusive reservation. Never look at execution prices."""
        stream = []
        parameter_id = p.parameter_id
        for direction in ("crash", "spike"):
            for trigger in self.triggers(
                p.benchmark_symbol,
                p.replay_start_date,
                p.event_window_days,
                p.threshold,
                p.allow_overlapping_events,
                direction,
            ):
                eligible = {}
                for symbol in self.ranks(p.altcoins, trigger)[: p.volume_top_n]:
                    extreme = self.extreme(
                        symbol, trigger, p.event_window_days, direction
                    )
                    if extreme is not None:
                        eligible[symbol] = extreme
                if not eligible:
                    continue
                end = min(trigger + p.retest_window_days * DAY, self.cutoff)
                retests = {
                    s: self.retest(s, trigger, end, e, p.retest_tolerance, direction)
                    for s, e in eligible.items()
                }
                found = sorted(day for day in retests.values() if day is not None)
                required = max(
                    1, math.ceil(p.breadth_threshold * len(eligible) - 1e-12)
                )
                if len(found) < required:
                    continue
                signal = found[required - 1]
                admission = min(
                    signal + p.admission_days * DAY,
                    trigger + p.retest_window_days * DAY,
                )
                event_id = stable_id(
                    p.app_id + "-event", parameter_id, direction, trigger.date()
                )
                side = (
                    "short" if direction == "spike" and p.app_id == APPS[1] else "long"
                )
                candidates = []
                for symbol, retest in sorted(retests.items()):
                    if retest is None or retest > admission:
                        continue
                    activation = max(signal, retest)
                    opens = tuple(
                        activation + (p.entry_delay_days + i) * DAY
                        for i in range(p.entry_split_days)
                    )
                    candidates.append(
                        dict(
                            symbol=symbol,
                            retest_date=retest.date(),
                            activation_date=activation.date(),
                            opens=tuple(d.date() for d in opens),
                            exit_date=(opens[-1] + p.horizon_days * DAY).date(),
                        )
                    )
                busy = max([admission.date(), *(c["exit_date"] for c in candidates)])
                stream.append(
                    dict(
                        event_id=event_id,
                        parameter_id=parameter_id,
                        direction=direction,
                        position_side=side,
                        trigger_date=trigger.date(),
                        signal_date=signal.date(),
                        admission_end=admission.date(),
                        busy_until=busy,
                        candidates=candidates,
                        denominator_count=len(eligible),
                        retested_count=sum(d <= signal for d in found),
                    )
                )
        stream.sort(
            key=lambda s: (
                s["signal_date"],
                s["trigger_date"],
                s["direction"],
                s["event_id"],
            )
        )
        active = None
        for signal in stream:
            accepted = active is None or signal["signal_date"] > active["busy_until"]
            signal.update(
                accepted=accepted,
                blocking_event_id=None if accepted else active["event_id"],
                blocking_until=None if accepted else active["busy_until"],
            )
            if accepted:
                active = signal
        return stream

    def live_issues(self, p):
        """Check only material selection inputs; execution gaps do not revoke admissions."""
        start = pd.Timestamp(p.replay_start_date - p.event_window_days * DAY)
        if p.replay_start_date > self.cutoff.date():
            return ["Replay start follows cutoff"]
        days = pd.date_range(start, self.cutoff)
        if not self.valid[p.benchmark_symbol].reindex(days, fill_value=False).all():
            return [f"{p.benchmark_symbol}: incomplete benchmark history"]
        issues = set()
        for direction in ("crash", "spike"):
            for trigger in self.triggers(
                p.benchmark_symbol,
                p.replay_start_date,
                p.event_window_days,
                p.threshold,
                p.allow_overlapping_events,
                direction,
            ):
                ranks = self.ranks(p.altcoins, trigger)
                earliest = trigger - p.event_window_days * DAY
                for symbol in p.altcoins:
                    flags = self.valid[symbol]
                    first = self.first_valid[symbol]
                    if first is None or (
                        first <= trigger
                        and not positive(self.frames[symbol].volume.get(trigger))
                        and not self.frames[symbol].volume.get(trigger) == 0
                    ):
                        issues.add(
                            f"{symbol}: missing trigger-day volume on {trigger.date()}"
                        )
                    elif first <= trigger and not flags.get(trigger, False):
                        issues.add(
                            f"{symbol}: invalid trigger-day candle on {trigger.date()}"
                        )
                for symbol in ranks[: p.volume_top_n]:
                    flags = self.valid[symbol]
                    first = self.first_valid[symbol]
                    if first is None or first > earliest:
                        continue  # known listing after the required window
                    extreme = self.extreme(
                        symbol, trigger, p.event_window_days, direction
                    )
                    if extreme is None:
                        issues.add(
                            f"{symbol}: incomplete event window on {trigger.date()}"
                        )
                        continue
                    end = min(trigger + p.retest_window_days * DAY, self.cutoff)
                    hit = self.retest(
                        symbol, trigger, end, extreme, p.retest_tolerance, direction
                    )
                    required_end = hit if hit is not None else end
                    if not flags.reindex(
                        pd.date_range(trigger + DAY, required_end), fill_value=False
                    ).all():
                        issues.add(
                            f"{symbol}: incomplete retest evidence after {trigger.date()}"
                        )
        return sorted(issues)

    def entries(self, symbol, opens):
        """Immutable execution prices shared by trades and candidate audit rows."""
        prices = self.frames[symbol].open
        return tuple(
            (d, float(price))
            for d in opens
            if pd.Timestamp(d) <= self.cutoff
            if positive(price := prices.get(pd.Timestamp(d)))
        )

    def mae(self, symbol, entries, exit_day, notional, sign, gross_return_pct):
        """Reuse identical excursions across configurations with the same execution."""
        path = self.frames[symbol].loc[
            pd.Timestamp(entries[0][0]) : pd.Timestamp(exit_day),
            "low" if sign == 1 else "high",
        ]
        dates = pd.date_range(entries[0][0], exit_day)
        if not path.reindex(dates).map(positive).all():
            return None
        q = cost = 0.0
        entry_by_day = dict(entries)
        adverse = [0.0, gross_return_pct]
        for day, mark in path.items():
            if day.date() in entry_by_day:
                q += notional / entry_by_day[day.date()]
                cost += notional
            adverse.append(sign * 100 * (mark * q / cost - 1))
        return min(adverse)

    def trade(self, p, signal, candidate):
        symbol = candidate["symbol"]
        frame = self.frames[symbol]
        entries = self.entries(symbol, tuple(candidate["opens"]))
        if not entries:
            return None, []
        notional = 100 / p.entry_split_days
        quantity = math.fsum(notional / price for _, price in entries)
        deployed = notional * len(entries)
        price = deployed / quantity
        exit_day = candidate["exit_date"]
        exit_price = (
            frame.close.get(pd.Timestamp(exit_day))
            if pd.Timestamp(exit_day) <= self.cutoff
            else None
        )
        closed = positive(exit_price)
        side = signal["position_side"]
        sign = 1 if side == "long" else -1
        gross = sign * (float(exit_price) * quantity - deployed) if closed else None
        parameter_id = p.parameter_id
        trade_id = stable_id(
            p.app_id + "-trade", parameter_id, signal["event_id"], symbol
        )
        # Entry date records the last actual filled slice; horizon is scheduled from the last planned slice.
        entry_date = entries[-1][0]
        row = empty_trade_record(
            trade_id=trade_id,
            strategy_id=p.app_id,
            run_id=parameter_id,
            source_event_id=signal["event_id"],
            record_type="research",
            symbol=symbol,
            market_id="binance_usdt_m_futures",
            position_side=side,
            entry_side="buy" if sign == 1 else "sell",
            exit_side=("sell" if sign == 1 else "buy") if closed else None,
            status="closed" if closed else "open",
            entry_time_precision="date",
            entry_date=entry_date,
            entry_price=price,
            exit_time_precision="date" if closed else None,
            exit_date=exit_day if closed else None,
            exit_price=float(exit_price) if closed else None,
            quantity=quantity,
            quantity_unit="base_asset",
            entry_notional=deployed,
            notional_currency="USDT",
            holding_period_days=(exit_day - entry_date).days if closed else None,
            holding_period_bars=(exit_day - entry_date).days if closed else None,
            research_horizon_days=p.horizon_days,
            exit_reason="research_horizon" if closed else None,
            gross_pnl=gross,
            pnl_currency="USDT" if closed else None,
            gross_return_fraction=gross / deployed if closed else None,
            gross_return_pct=100 * gross / deployed if closed else None,
            parameter_id=parameter_id,
            expected_exit_date=exit_day,
            outcome_status="closed"
            if closed
            else "pending_horizon"
            if pd.Timestamp(exit_day) > self.cutoff
            else "missing_exit_candle",
            mae_pct=None,
            direction=signal["direction"],
            first_entry_date=entries[0][0],
        )
        if closed:
            row["mae_pct"] = self.mae(
                symbol, entries, exit_day, notional, sign, row["gross_return_pct"]
            )
        fills = []

        def append(role, sequence, count, day, fill_price, qty, value):
            fills.append(
                dict(
                    schema_version="1.0",
                    trade_id=trade_id,
                    fill_id=stable_id("combined-twap-fill", trade_id, role, sequence),
                    strategy_id=p.app_id,
                    run_id=parameter_id,
                    source_event_id=signal["event_id"],
                    record_type="research",
                    symbol=symbol,
                    market_id=row["market_id"],
                    position_side=side,
                    fill_role=role,
                    execution_side=row["entry_side"]
                    if role == "entry"
                    else row["exit_side"],
                    fill_sequence=sequence,
                    fill_count=count,
                    time_precision="date",
                    fill_date=day,
                    price=fill_price,
                    quantity=qty,
                    quantity_unit="base_asset",
                    notional=value,
                    notional_currency="USDT",
                    venue="binance",
                )
            )

        for i, (day, fill_price) in enumerate(entries, 1):
            append(
                "entry",
                i,
                len(entries),
                day,
                fill_price,
                notional / fill_price,
                notional,
            )
        if closed:
            append(
                "exit",
                1,
                1,
                exit_day,
                float(exit_price),
                quantity,
                quantity * float(exit_price),
            )
        return row, fills


def json_text(value):
    return json.dumps(value, default=str, sort_keys=True, allow_nan=False)


def fingerprint(frames):
    sha = hashlib.sha256()
    for symbol in sorted(frames):
        sha.update(symbol.encode())
        sha.update(
            pd.util.hash_pandas_object(frames[symbol], index=True).to_numpy().tobytes()
        )
    return sha.hexdigest()


def publish(
    app, parameters, engine, destination, *, settings=None, workers=1, progress=None
):
    """Validate a staged artifact before the single authoritative file switch.

    The optional progress callback receives human-readable phase and sweep updates.
    """
    from core.research_artifact import (
        COVERAGE,
        META,
        RESULT,
        validate_artifact,
    )

    destination = Path(destination).resolve()
    if not 1 <= workers <= 20:
        raise ValueError("workers must be between 1 and 20")
    if not parameters or any(p.app_id != app for p in parameters):
        raise ValueError("empty or mixed parameter grid")
    destination.parent.mkdir(parents=True, exist_ok=True)
    staged = destination.with_name(
        "." + destination.stem + "-" + uuid4().hex + ".duckdb"
    )
    extra = {"direction": "VARCHAR", "first_entry_date": "DATE"}
    fill_columns = {
        key: (
            "DATE"
            if key == "fill_date"
            else "BIGINT"
            if key in ("fill_count", "fill_sequence")
            else "DOUBLE"
            if key in ("price", "quantity", "notional", "fee")
            else "VARCHAR"
        )
        for key in FILL_CORE_COLUMNS
    }
    result_columns = {
        **RESULT,
        **METRIC_COLUMNS,
        "accepted_signals": "BIGINT",
        "blocked_signals": "BIGINT",
        "accepted_crash_signals": "BIGINT",
        "accepted_spike_signals": "BIGINT",
        "closed_baskets": "BIGINT",
        "mean_basket_return_pct": "DOUBLE",
        "closed_long_count": "BIGINT",
        "closed_short_count": "BIGINT",
        "mean_long_return_pct": "DOUBLE",
        "mean_short_return_pct": "DOUBLE",
    }

    def create(db, table, cols):
        db.execute(
            f"CREATE TABLE {table} ("
            + ", ".join(f"{k} {v}" for k, v in cols.items())
            + ")"
        )

    pending = {}

    def flush(db, table):
        schema, statement, rows = pending[table]
        if not rows:
            return
        # Bind a typed list per column in a single statement. The explicit
        # destination types also cover batches containing only NULL values.
        values = []
        for name, kind in schema:
            column = [row.get(name) for row in rows]
            if kind == "DOUBLE" and any(
                v is not None and math.isnan(v) for v in column
            ):
                # DuckDB's Python list binder otherwise turns NaN into NULL;
                # retain scalar binding semantics for validation of bad values.
                column = [None if v is None else str(v) for v in column]
            values.append(column)
        db.execute(statement, values)
        rows.clear()

    def insert(db, table, columns, rows):
        if not rows:
            return
        if table not in pending:
            names = ", ".join(columns)
            schema = [
                (name, str(kind))
                for name, kind, *_ in db.execute(
                    f"SELECT {names} FROM {table} LIMIT 0"
                ).description
            ]
            arguments = ", ".join(f"unnest(?::{kind}[])" for _, kind in schema)
            statement = f"INSERT INTO {table} ({names}) SELECT {arguments}"
            pending[table] = (schema, statement, [])
        _, _, buffer = pending[table]
        offset = 0
        while offset < len(rows):
            count = min(WRITE_BATCH_ROWS - len(buffer), len(rows) - offset)
            buffer.extend(rows[offset : offset + count])
            offset += count
            if len(buffer) == WRITE_BATCH_ROWS:
                flush(db, table)

    def report(message):
        if progress is not None:
            progress(message)

    def evaluate(p):
        if not engine.valid[p.benchmark_symbol].any():
            status, reason, decisions = "skipped", "No valid benchmark candles", []
        else:
            status, reason, decisions = "evaluated", None, engine.decisions(p)
        accepted = [s for s in decisions if s["accepted"]]
        closed_baskets = []
        trades, fills = [], []
        for signal in accepted:
            basket = []
            for candidate in signal["candidates"]:
                trade, execution = engine.trade(p, signal, candidate)
                if trade:
                    basket.append(trade)
                    trades.append(trade)
                    fills.extend(execution)
            if (
                basket
                and signal["admission_end"] <= engine.cutoff.date()
                and all(t["status"] == "closed" for t in basket)
                and all(
                    c["exit_date"] <= engine.cutoff.date() for c in signal["candidates"]
                )
            ):
                closed_baskets.append(
                    float(np.mean([t["gross_return_pct"] for t in basket]))
                )
        return p, status, reason, decisions, accepted, trades, fills, closed_baskets

    try:
        with publication_lock(destination):
            if destination.exists():
                try:
                    with closing(
                        duckdb.connect(str(destination), read_only=True)
                    ) as existing:
                        rows = existing.execute(
                            "SELECT app_id FROM sweep_metadata"
                        ).fetchall()
                except duckdb.Error as exc:
                    raise ValueError(
                        "Refusing to replace an unrelated or unreadable artifact; select a new output path"
                    ) from exc
                if rows != [(app,)]:
                    raise ValueError("Refusing to replace another study's artifact")
            with closing(duckdb.connect(str(staged))) as db:
                create(db, "sweep_metadata", META)
                create(
                    db,
                    "source_coverage",
                    {
                        **COVERAGE,
                        "valid_bar_count": "BIGINT",
                        "missing_day_count": "BIGINT",
                    },
                )
                create(db, "parameter_results", result_columns)
                create(db, "parameter_trades", {**TRADE_COLUMNS, **extra})
                create(db, "fills", fill_columns)
                db.execute(
                    "CREATE TABLE signal_decisions(parameter_id VARCHAR,event_id VARCHAR,direction VARCHAR,position_side VARCHAR,trigger_date DATE,signal_date DATE,admission_end DATE,busy_until DATE,accepted BOOLEAN,blocking_event_id VARCHAR,blocking_until DATE,denominator_count BIGINT,retested_count BIGINT,candidates JSON)"
                )
                db.execute(
                    "CREATE TABLE candidate_decisions(parameter_id VARCHAR,event_id VARCHAR,symbol VARCHAR,activation_date DATE,scheduled_opens JSON,scheduled_exit DATE,position_side VARCHAR,accepted BOOLEAN,filled_slices BIGINT,outcome VARCHAR)"
                )
                coverage = [
                    dict(
                        symbol=s,
                        status="included" if engine.valid[s].any() else "skipped",
                        reason=None
                        if engine.valid[s].any()
                        else "No valid candles in study period",
                        valid_bar_count=int(engine.valid[s].sum()),
                        missing_day_count=int((~engine.valid[s]).sum()),
                    )
                    for s in sorted(engine.frames)
                ]
                insert(
                    db,
                    "source_coverage",
                    {
                        **COVERAGE,
                        "valid_bar_count": "BIGINT",
                        "missing_day_count": "BIGINT",
                    },
                    coverage,
                )
                trade_count = 0
                failed = False
                completed = 0
                sweep_started = last_report = monotonic()
                report(
                    f"Evaluating {len(parameters):,} parameter combinations with {workers} worker(s)"
                )
                # One writer; at most workers results are calculated concurrently.
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    for start in range(0, len(parameters), workers):
                        for (
                            p,
                            status,
                            reason,
                            decisions,
                            accepted,
                            trades,
                            fills,
                            closed_baskets,
                        ) in pool.map(evaluate, parameters[start : start + workers]):
                            failed |= status != "evaluated"
                            insert(
                                db,
                                "parameter_trades",
                                {**TRADE_COLUMNS, **extra},
                                trades,
                            )
                            insert(db, "fills", fill_columns, fills)
                            trade_count += len(trades)
                            columns = (
                                "parameter_id",
                                "event_id",
                                "direction",
                                "position_side",
                                "trigger_date",
                                "signal_date",
                                "admission_end",
                                "busy_until",
                                "accepted",
                                "blocking_event_id",
                                "blocking_until",
                                "denominator_count",
                                "retested_count",
                                "candidates",
                            )
                            insert(
                                db,
                                "signal_decisions",
                                columns,
                                [
                                    dict(s, candidates=json_text(s["candidates"]))
                                    for s in decisions
                                ],
                            )
                            candidate_rows = []
                            for signal in decisions:
                                for candidate in signal["candidates"]:
                                    symbol = candidate["symbol"]
                                    n = (
                                        len(engine.entries(symbol, candidate["opens"]))
                                        if signal["accepted"]
                                        else 0
                                    )
                                    status_ = (
                                        "blocked"
                                        if not signal["accepted"]
                                        else "complete_entry"
                                        if n == p.entry_split_days
                                        else "pending_or_partial_entry"
                                        if pd.Timestamp(candidate["opens"][-1])
                                        > engine.cutoff
                                        else "partial_entry"
                                        if n
                                        else "unfilled"
                                    )
                                    candidate_rows.append(
                                        dict(
                                            parameter_id=signal["parameter_id"],
                                            event_id=signal["event_id"],
                                            symbol=symbol,
                                            activation_date=candidate[
                                                "activation_date"
                                            ],
                                            scheduled_opens=json_text(
                                                candidate["opens"]
                                            ),
                                            scheduled_exit=candidate["exit_date"],
                                            position_side=signal["position_side"],
                                            accepted=signal["accepted"],
                                            filled_slices=int(n),
                                            outcome=status_,
                                        )
                                    )
                            insert(
                                db,
                                "candidate_decisions",
                                (
                                    "parameter_id",
                                    "event_id",
                                    "symbol",
                                    "activation_date",
                                    "scheduled_opens",
                                    "scheduled_exit",
                                    "position_side",
                                    "accepted",
                                    "filled_slices",
                                    "outcome",
                                ),
                                candidate_rows,
                            )
                            insert(
                                db,
                                "parameter_results",
                                result_columns,
                                [
                                    dict(
                                        parameter_id=p.parameter_id,
                                        parameters=p.model_dump_json(),
                                        status=status,
                                        reason=reason,
                                        **EMPTY_METRICS,
                                        accepted_signals=len(accepted),
                                        blocked_signals=len(decisions) - len(accepted),
                                        accepted_crash_signals=sum(
                                            s["direction"] == "crash" for s in accepted
                                        ),
                                        accepted_spike_signals=sum(
                                            s["direction"] == "spike" for s in accepted
                                        ),
                                        closed_baskets=len(closed_baskets),
                                        mean_basket_return_pct=float(
                                            np.mean(closed_baskets)
                                        )
                                        if closed_baskets
                                        else None,
                                    )
                                ],
                            )
                            completed += 1
                            now = monotonic()
                            if (
                                completed == 1
                                or completed == len(parameters)
                                or now - last_report >= PROGRESS_INTERVAL_SECONDS
                            ):
                                elapsed = now - sweep_started
                                rate = completed / max(elapsed, 1e-9)
                                eta = (len(parameters) - completed) / rate
                                report(
                                    f"{completed:,}/{len(parameters):,} parameters "
                                    f"({100 * completed / len(parameters):.1f}%) | "
                                    f"{trade_count:,} trades | {rate:.1f} params/s | "
                                    f"elapsed {timedelta(seconds=round(elapsed))} | "
                                    f"sweep ETA {timedelta(seconds=round(eta))}"
                                )
                                last_report = now
                report("Flushing remaining trade and decision batches")
                for table in pending:
                    flush(db, table)
                report("Calculating parameter metrics and source fingerprint")
                populate_metrics(db, "parameter_results", ("parameter_id",))
                db.execute(
                    "UPDATE parameter_results SET closed_long_count=0,closed_short_count=0"
                )
                db.execute("""UPDATE parameter_results r SET closed_long_count=t.longs,closed_short_count=t.shorts,
                    mean_long_return_pct=t.mean_long, mean_short_return_pct=t.mean_short FROM (
                    SELECT parameter_id,count(*) FILTER(WHERE position_side='long') longs,count(*) FILTER(WHERE position_side='short') shorts,
                    avg(gross_return_pct) FILTER(WHERE position_side='long') mean_long,
                    avg(gross_return_pct) FILTER(WHERE position_side='short') mean_short
                    FROM parameter_trades WHERE status='closed' GROUP BY parameter_id) t WHERE t.parameter_id=r.parameter_id""")
                now = datetime.now(timezone.utc)
                cutoff = datetime.combine(
                    engine.cutoff.date() + DAY, datetime.min.time(), timezone.utc
                ) - timedelta(microseconds=1)
                insert(
                    db,
                    "sweep_metadata",
                    META,
                    [
                        dict(
                            contract_version=1,
                            app_id=app,
                            sweep_id=uuid4().hex,
                            methodology_version=METHODOLOGY[app],
                            source_kind="binance-usdt-m-futures",
                            timeframe="1d",
                            cutoff_utc=cutoff,
                            generated_at_utc=now,
                            universe_id=stable_id(
                                "combined-universe", sorted(engine.frames)
                            ),
                            resolved_settings=json_text(
                                dict(
                                    settings or {},
                                    source_fingerprint=fingerprint(engine.frames),
                                    allocation_usdt=100,
                                    return_mode="simple",
                                    minimum_display_closed_trades=100,
                                )
                            ),
                            completion_status="complete_with_issues"
                            if failed
                            or any(c["status"] != "included" for c in coverage)
                            else "complete",
                            has_trades=True,
                            parameter_count=len(parameters),
                            trade_count=trade_count,
                        )
                    ],
                )
                flush(db, "sweep_metadata")
            report("Validating staged DuckDB artifact")
            receipt = validate_artifact(staged)
            report("Publishing validated artifact")
            staged.replace(destination)
            return receipt
    finally:
        staged.unlink(missing_ok=True)
        staged.with_name(staged.name + ".wal").unlink(missing_ok=True)


def main(app_id, argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if argv and argv[0] == "live":
        return live_main(app_id, argv[1:])
    parser = argparse.ArgumentParser(
        description="Standalone independent combined TWAP sweep"
    )
    parser.add_argument(
        "--start-date", type=date.fromisoformat, default=date(2020, 1, 1)
    )
    parser.add_argument("--end-date", type=date.fromisoformat, default=yesterday())
    parser.add_argument("--benchmarks", default="BTCUSDT,ETHUSDT")
    parser.add_argument("--exclude-symbols", default="")
    parser.add_argument("--batches-db", type=Path, default=ROOT / "batches.db")
    parser.add_argument("--data-dir", type=Path, default=DATA_ROOT)
    parser.add_argument("--artifact-path", type=Path)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--allow-overlapping-events", action="store_true")
    parser.add_argument(
        "--workers", type=int, default=1, choices=range(1, 21), metavar="1-20"
    )
    for key, values in GRID.items():
        parser.add_argument(
            "--" + key.replace("_", "-"), default=",".join(map(str, values))
        )
    args = parser.parse_args(argv)
    started = monotonic()

    def progress(message):
        print(f"[{app_id}] {message}", file=sys.stderr, flush=True)

    try:
        if args.end_date < args.start_date or args.end_date > yesterday():
            raise ValueError("study must end on a completed UTC day")
        benchmarks = tuple(
            sorted(
                set(s.strip().upper() for s in args.benchmarks.split(",") if s.strip())
            )
        )
        excluded = tuple(
            sorted(
                set(
                    s.strip().upper()
                    for s in args.exclude_symbols.split(",")
                    if s.strip()
                )
            )
        )
        universe = batch_universe(args.batches_db, benchmarks, excluded)
        grid = {
            key: list(
                dict.fromkeys(
                    type(default[0])(v) for v in getattr(args, key).split(",")
                )
            )
            for key, default in GRID.items()
        }
        parameters = [
            Parameter(
                app_id=app_id,
                benchmark_symbol=b,
                altcoins=universe,
                replay_start_date=args.start_date,
                allow_overlapping_events=args.allow_overlapping_events,
                **dict(zip(grid, values)),
            )
            for b in benchmarks
            for values in itertools.product(*grid.values())
        ]
        if not parameters:
            raise ValueError("empty parameter grid")
        progress(
            f"Loading completed daily candles for {len(benchmarks)} benchmark(s), "
            f"{len(universe):,} altcoins and {len(parameters):,} parameter combinations"
        )
        frames = load_candles(
            args.data_dir,
            (*benchmarks, *universe),
            args.start_date - max(grid["event_window_days"]) * DAY,
            args.end_date,
        )
        artifact = args.artifact_path or (
            args.output_dir / "sweep.duckdb" if args.output_dir else output_path(app_id)
        )
        receipt = publish(
            app_id,
            parameters,
            Engine(frames, args.end_date),
            artifact,
            workers=args.workers,
            progress=progress,
            settings={
                "grid": grid,
                "benchmarks": benchmarks,
                "exclude_symbols": excluded,
                "data_dir": str(args.data_dir.resolve()),
                "start_date": args.start_date,
                "end_date": args.end_date,
            },
        )
        progress(
            f"Completed in {timedelta(seconds=round(monotonic() - started))}: {artifact}"
        )
        print(json_text(receipt), flush=True)
    except (ValueError, OSError, sqlite3.Error, duckdb.Error, CandleStoreError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


def live_main(app, argv):
    from core.combined_twap_contracts import (
        CombinedShortlist,
        CombinedSnapshot,
        CombinedRequest,
        result_for,
    )
    from core.research_trade_output import write_json_atomic

    parser = argparse.ArgumentParser(
        description="Evaluate published combined parameters"
    )
    parser.add_argument("--shortlist", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--request-id", required=True)
    args = parser.parse_args(argv)
    try:
        manifest = CombinedShortlist.model_validate_json(args.shortlist.read_bytes())
        if manifest.app_id != app:
            raise ValueError("shortlist belongs to another combined strategy")
        started = datetime.now(timezone.utc)
        day = started.date() - DAY
        symbols = {
            symbol
            for p in manifest.parameters
            for symbol in (p.benchmark_symbol, *p.altcoins)
        }
        start = min(
            p.replay_start_date - p.event_window_days * DAY for p in manifest.parameters
        )
        engine = Engine(load_candles(args.data_dir, symbols, start, day), day)
        results = [result_for(engine, p, day) for p in manifest.parameters]
        unavailable = sum(r.state == "UNAVAILABLE" for r in results)
        snapshot = CombinedSnapshot(
            run_id=uuid4().hex,
            request=CombinedRequest(
                app_id=app,
                request_id=args.request_id,
                shortlist_version=manifest.shortlist_version,
                requested_at=started,
            ),
            shortlist=manifest,
            methodology_version=METHODOLOGY[app],
            calculated_at=datetime.now(timezone.utc),
            cutoff_date=day,
            completion_status="failed"
            if unavailable == len(results)
            else "partial"
            if unavailable
            else "complete",
            results=results,
        )
        write_json_atomic(args.output, snapshot.model_dump(mode="json"))
    except (ValueError, OSError, duckdb.Error, CandleStoreError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0
