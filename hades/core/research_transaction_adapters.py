#!/usr/bin/env python3
"""Semantic adapters from research-native result tables to canonical trades."""

from __future__ import annotations

import math
from dataclasses import asdict, is_dataclass
from typing import Any, Mapping, Sequence

import pandas as pd

from core.transaction_csv import (
    empty_fill_record,
    empty_trade_record,
    stable_id,
    stable_run_id,
)


CRASH_TRADE_EXTENSIONS = (
    "signal_id",
    "crash_event_id",
    "benchmark_symbol",
    "crash_trigger_date",
    "retest_tolerance_fraction",
    "breadth_threshold_fraction",
    "signal_date",
    "entry_start_date",
    "entry_end_date",
    "entry_filled_days",
    "strategy_return_mode",
    "strategy_return_pct",
    "candidate_notional",
    "filled_basket_notional",
    "expected_exit_date",
    "outcome_status",
    "mae_pct",
)

CRASH_FILL_EXTENSIONS = (
    "candidate_notional",
    "filled_basket_notional",
    "arithmetic_mean_open_price",
)

BUY_DIP_TRADE_EXTENSIONS = (
    "analysis",
    "signal_threshold_fraction",
    "signal_mode",
    "day_open",
    "day_high",
    "day_low",
    "day_close",
    "intraday_drop_pct",
    "event_daily_vol_pct",
    "day_close_return_from_buy_pct",
    "event_day_bars",
    "expected_exit_date",
    "forward_price_diff",
    "sale_proceeds",
)

BUY_SPIKE_TRADE_EXTENSIONS = (*BUY_DIP_TRADE_EXTENSIONS, "intraday_spike_pct")
BUY_DIP_SPIKE_TRADE_EXTENSIONS = (*BUY_SPIKE_TRADE_EXTENSIONS, "trigger_type")

MOMENTUM_TRADE_EXTENSIONS = (
    "batch_id",
    "eligible_real_start_date",
    "eligible_real_end_date",
    "signal_timestamp_utc",
    "lookback_start_timestamp_utc",
    "signal_bar_index",
    "entry_bar_index",
    "exit_bar_index",
    "observed_bars",
    "lookback_bars",
    "lookback_start_open",
    "signal_bar_open",
    "signal_bar_high",
    "signal_bar_low",
    "signal_bar_close",
    "trigger_return_pct",
    "take_profit_price",
    "stop_loss_price",
    "both_tp_sl_touched",
    "trade_notional",
    "mark_timestamp_utc",
    "mark_bar_index",
    "mark_price",
    "mark_reason",
    "unrealized_pnl",
    "unrealized_return_pct",
)


LOW_VOLATILITY_TRADE_EXTENSIONS = (
    "annualized_realized_volatility_pct",
    "prior_volatility_windows",
    "prior_median_volatility_pct",
    "volatility_vs_prior_median_pct",
    "volatility_history_percentile_pct",
    "excess_return_percentage_points",
    "expected_exit_date",
    "has_complete_return",
)

DOUBLING_TRADE_EXTENSIONS = (
    "legacy_selection_id",
    "legacy_candidate_id",
    "representative_window_id",
    "qualifying_windows_at_hit",
    "earliest_window_start_date",
    "latest_window_start_date",
    "target_hit_date",
    "target_hit_close",
    "price_change_quote_currency",
    "quote_currency",
    "expected_exit_date",
)


def _null(value: Any) -> bool:
    if value is None or value is pd.NA:
        return True
    if isinstance(value, str):
        return not value.strip()
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _value(value: Any) -> Any:
    return None if _null(value) else value


def _float(value: Any) -> float | None:
    if _null(value) or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _int(value: Any) -> int | None:
    number = _float(value)
    if number is None or not number.is_integer():
        return None
    return int(number)


def _date(value: Any) -> str | None:
    if _null(value):
        return None
    parsed = pd.Timestamp(value)
    if pd.isna(parsed):
        return None
    return parsed.date().isoformat()


def _utc(value: Any) -> str | None:
    """Serialize timestamps known by their producer to originate in UTC."""
    if _null(value):
        return None
    parsed = pd.Timestamp(value)
    if pd.isna(parsed):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.tz_localize("UTC")
    else:
        parsed = parsed.tz_convert("UTC")
    return parsed.isoformat().replace("+00:00", "Z")


def _base_asset(symbol: str, quote_currency: str | None) -> str | None:
    if not quote_currency:
        return None
    upper_symbol = symbol.upper()
    upper_quote = quote_currency.upper()
    if upper_symbol.endswith(upper_quote) and len(upper_symbol) > len(upper_quote):
        return upper_symbol[: -len(upper_quote)]
    return None


def _crash_market_assets(symbol: str) -> tuple[str, str]:
    """Split the stablecoin-quoted spot markets used by the crash studies."""
    upper_symbol = symbol.upper()
    for quote_currency in ("USDT", "USDC"):
        base_asset = _base_asset(upper_symbol, quote_currency)
        if base_asset is not None:
            return base_asset, quote_currency
    raise ValueError(
        f"unsupported crash-study market {symbol!r}; expected a USDT or USDC quote"
    )


def _config_mapping(config: Any) -> dict[str, Any]:
    if is_dataclass(config):
        raw = asdict(config)
    elif isinstance(config, Mapping):
        raw = dict(config)
    else:
        raw = dict(vars(config))
    return {
        key: value
        for key, value in raw.items()
        if key != "output_dir"
        and not key.endswith("_filename")
        and key not in {"sanity_check", "sanity_check_rows", "top", "workers"}
    }


def _run_id(strategy_id: str, config: Any) -> str:
    return stable_run_id(strategy_id, _config_mapping(config))


def _simple_return(entry_price: float, exit_price: float, side: str = "long") -> float:
    multiplier = 1.0 if side == "long" else -1.0
    return (exit_price / entry_price - 1.0) * multiplier


def canonical_crash_trades(
    entries: pd.DataFrame,
    returned_trades: pd.DataFrame,
    config: Any,
    *,
    strategy_id: str,
    split_entry: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build one lifecycle row per filled candidate/horizon and linked split fills."""
    run_id = _run_id(strategy_id, config)
    horizons = tuple(int(value) for value in config.forward_windows)
    return_lookup: dict[tuple[str, str, int], Mapping[str, Any]] = {}
    for row in returned_trades.to_dict("records"):
        key = (
            str(row["signal_id"]),
            str(row["altcoin_symbol"]).upper(),
            int(row["forward_window_days"]),
        )
        if key in return_lookup:
            raise ValueError(f"duplicate crash return row for {key}")
        return_lookup[key] = row

    trade_rows: list[dict[str, Any]] = []
    fill_rows: list[dict[str, Any]] = []
    if entries.empty:
        return trade_rows, fill_rows

    filled = entries.loc[entries["fill_status"].eq("filled")].copy()
    filled = filled.sort_values(["altcoin_symbol", "entry_date", "signal_id"], kind="stable")
    for entry in filled.to_dict("records"):
        symbol = str(entry["altcoin_symbol"]).upper()
        base_asset, quote_currency = _crash_market_assets(symbol)
        signal_id = str(entry["signal_id"])
        entry_date = _date(entry["entry_date"])
        entry_price = _float(entry["entry_price"])
        if not entry_date or entry_price is None:
            raise ValueError("filled crash entry lacks a valid date or price")
        notional = _float(entry.get("filled_basket_notional"))
        quantity = notional / entry_price if notional is not None else None
        source_event_id = signal_id
        # Each horizon has its own trade ID but shares the same entry slices.
        # Calculate the slice schedule, quantities and metadata only once.
        fill_specs = None
        entry_timestamp = pd.Timestamp(entry_date)
        for horizon in horizons:
            legacy = return_lookup.get((signal_id, symbol, horizon))
            expected_exit = (
                entry_timestamp + pd.Timedelta(horizon, unit="D")
            ).date().isoformat()
            exit_price = _float(legacy.get("exit_close")) if legacy else None
            exit_date = _date(legacy.get("exit_date")) if legacy else None
            closed = exit_price is not None and exit_date is not None
            outcome_status = (
                "closed" if closed else
                "pending_horizon" if pd.Timestamp(expected_exit).date() > pd.Timestamp(config.end_date).date()
                else "missing_exit_candle"
            )
            simple_return = _simple_return(entry_price, exit_price) if closed else None
            strategy_return_pct = _float(legacy.get("return_pct")) if legacy else None
            trade_id = stable_id(
                strategy_id,
                signal_id,
                symbol,
                entry_date,
                horizon,
            )
            row = empty_trade_record(
                trade_id=trade_id,
                strategy_id=strategy_id,
                run_id=run_id,
                source_event_id=source_event_id,
                record_type="research",
                symbol=symbol,
                market_id=None,
                position_side="long",
                entry_side="buy",
                exit_side="sell" if closed else None,
                status="closed" if closed else "open",
                entry_time_precision="date",
                entry_date=entry_date,
                entry_timestamp_utc=None,
                entry_price=entry_price,
                exit_time_precision="date" if closed else None,
                exit_date=exit_date if closed else None,
                exit_timestamp_utc=None,
                exit_price=exit_price if closed else None,
                quantity=quantity,
                quantity_unit=base_asset,
                entry_notional=notional,
                notional_currency=quote_currency if notional is not None else None,
                holding_period_days=horizon if closed else None,
                holding_period_bars=None,
                research_horizon_days=horizon,
                exit_reason="research_horizon" if closed else None,
                gross_pnl=None,
                net_pnl=None,
                pnl_currency=None,
                fees=None,
                fee_currency=None,
                gross_return_fraction=simple_return,
                gross_return_pct=simple_return * 100.0 if simple_return is not None else None,
                net_return_fraction=None,
                net_return_pct=None,
            )
            row.update(
                {
                    "signal_id": signal_id,
                    "crash_event_id": _value(entry.get("crash_event_id")),
                    "benchmark_symbol": _value(entry.get("benchmark_symbol")),
                    "crash_trigger_date": _date(entry.get("crash_trigger_date")),
                    "retest_tolerance_fraction": _float(entry.get("retest_tolerance")),
                    "breadth_threshold_fraction": _float(entry.get("breadth_threshold")),
                    "signal_date": _date(entry.get("signal_date")),
                    "entry_start_date": _date(entry.get("entry_start_date")) if split_entry else entry_date,
                    "entry_end_date": _date(entry.get("entry_end_date")) if split_entry else entry_date,
                    "entry_filled_days": _int(entry.get("entry_filled_days")) if split_entry else 1,
                    "strategy_return_mode": str(config.return_mode),
                    "strategy_return_pct": strategy_return_pct,
                    "candidate_notional": _float(entry.get("candidate_notional")),
                    "filled_basket_notional": notional,
                    "expected_exit_date": expected_exit,
                    "outcome_status": outcome_status,
                    "mae_pct": _float(legacy.get("mae_pct")) if legacy else None,
                }
            )
            trade_rows.append(row)

            if split_entry:
                if fill_specs is None:
                    prices = [
                        float(value)
                        for value in str(entry.get("entry_open_prices") or "").replace(",", ";").split(";")
                        if value.strip()
                    ]
                    start_date = row["entry_start_date"]
                    if not prices or start_date is None or notional is None:
                        raise ValueError("filled split entry lacks prices, start date, or notional")
                    slice_notional = notional / len(prices)
                    fill_candidate_notional = row["candidate_notional"]
                    arithmetic_mean_open_price = _float(entry.get("entry_avg_open"))
                    start_timestamp = pd.Timestamp(start_date)
                    fill_specs = [
                        (sequence, price, (start_timestamp + pd.Timedelta(sequence - 1, unit="D")).date().isoformat(),
                         slice_notional / price)
                        for sequence, price in enumerate(prices, start=1)
                    ]
                for sequence, price, fill_date, slice_quantity in fill_specs:
                    fill = empty_fill_record(
                        trade_id=trade_id,
                        fill_id=stable_id("fill", trade_id, "entry", sequence),
                        strategy_id=strategy_id,
                        run_id=run_id,
                        source_event_id=source_event_id,
                        record_type="research",
                        symbol=symbol,
                        market_id=None,
                        position_side="long",
                        fill_role="entry",
                        execution_side="buy",
                        fill_sequence=sequence,
                        fill_count=len(fill_specs),
                        time_precision="date",
                        fill_date=fill_date,
                        fill_timestamp_utc=None,
                        price=price,
                        quantity=slice_quantity,
                        quantity_unit=base_asset,
                        notional=slice_notional,
                        notional_currency=quote_currency,
                        fee=None,
                        fee_currency=None,
                        venue=None,
                        order_type="market_at_daily_open",
                    )
                    fill.update(
                        {
                            "candidate_notional": fill_candidate_notional,
                            "filled_basket_notional": notional,
                            "arithmetic_mean_open_price": arithmetic_mean_open_price,
                        }
                    )
                    fill_rows.append(fill)
    return trade_rows, fill_rows


def canonical_buy_dip_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return _canonical_dip_trades(events, symbol=symbol, config_identity=config_identity, short=False)


def canonical_short_dip_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return _canonical_dip_trades(events, symbol=symbol, config_identity=config_identity, short=True)


def canonical_vol_threshold_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Apply the existing gross accounting contract to each event's direction."""
    if not events["position_side"].isin(("long", "short")).all():
        raise ValueError("volatility event must declare a long or short position")
    rows = []
    for short in (False, True):
        side = "short" if short else "long"
        rows.extend(_canonical_dip_trades(
            events.loc[events["position_side"].eq(side)], symbol=symbol,
            config_identity=config_identity, short=short,
        ))
    return sorted(rows, key=lambda row: row["entry_date"])


def canonical_buy_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return _canonical_dip_trades(events, symbol=symbol, config_identity=config_identity, short=False, spike=True)


def canonical_short_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return _canonical_dip_trades(events, symbol=symbol, config_identity=config_identity, short=True, spike=True)


def canonical_buy_dip_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
) -> list[dict[str, Any]]:
    return _canonical_dip_trades(events, symbol=symbol, config_identity=config_identity, short=False, combined=True)


def _canonical_dip_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    short: bool,
    spike: bool = False,
    combined: bool = False,
) -> list[dict[str, Any]]:
    direction = "short" if short else "buy"
    signal = "spike" if spike else "dip"
    strategy_id = f"{direction}_{'dip_spike' if combined else signal}_percentage"
    run_id = stable_run_id(strategy_id, config_identity)
    rows: list[dict[str, Any]] = []
    for event in events.to_dict("records"):
        if event.get("selection_status") == "suppressed":
            continue
        event_symbol = str(event.get("symbol") or symbol).upper()
        analysis = str(event.get("analysis") or "")
        trigger_type = _value(event.get("trigger_type")) if combined else signal
        if trigger_type not in {"dip", "spike"}:
            raise ValueError("combined intraday event lacks a valid trigger type")
        entry_date = _date(event.get("event_date"))
        entry_column = "sell_price" if short else "buy_price" if combined or spike or analysis == "intraday-drop" else "event_close"
        entry_price = _float(event.get(entry_column))
        horizon = _int(event.get("horizon_days"))
        if not entry_date or entry_price is None or horizon is None:
            raise ValueError("dip event lacks entry date, entry price, or horizon")
        has_exit = bool(event.get("has_forward_close"))
        exit_date = _date(event.get("forward_date")) if has_exit else None
        exit_price = _float(event.get("forward_close")) if has_exit else None
        closed = exit_date is not None and exit_price is not None
        if has_exit != closed or (not has_exit and _float(event.get("forward_close")) is not None):
            raise ValueError("dip has_forward_close disagrees with forward candle")
        outcome_status = _value(event.get("outcome_status"))
        if outcome_status is not None:
            if outcome_status not in {"closed", "pending", "missing_forward_candle"}:
                raise ValueError(f"invalid dip outcome_status: {outcome_status}")
            if (outcome_status == "closed") != closed:
                raise ValueError("dip outcome_status disagrees with forward close")
        trade_status = "closed" if closed else "open"
        declared_trade_status = _value(event.get("trade_status"))
        if declared_trade_status is not None and declared_trade_status != trade_status:
            raise ValueError("dip trade_status disagrees with forward close")
        notional = _float(event.get("trade_notional"))
        quantity = _float(event.get("quantity_sold" if short else "quantity_bought"))
        gross_return_pct = _float(event.get("forward_return_pct")) if closed else None
        gross_pnl = _float(event.get("trade_pnl")) if closed else None
        threshold = _float(event.get("threshold"))
        expected_event_id = stable_id(
            f"{direction}-{trigger_type}-event",
            event_symbol, analysis, threshold, horizon,
            entry_date, _value(event.get("signal_mode")),
            _value(event.get("crossings_only")),
            *((trigger_type,) if combined else ()),
        )
        source_event_id = _value(event.get("event_id")) or expected_event_id
        if source_event_id != expected_event_id:
            raise ValueError("dip event_id disagrees with event identity")
        trade_id = stable_id(strategy_id, source_event_id)
        row = empty_trade_record(
            trade_id=trade_id,
            strategy_id=strategy_id,
            run_id=run_id,
            source_event_id=source_event_id,
            record_type="simulated",
            symbol=event_symbol,
            market_id=None,
            position_side="short" if short else "long",
            entry_side="sell" if short else "buy",
            exit_side=("buy" if short else "sell") if closed else None,
            status=trade_status,
            entry_time_precision="date",
            entry_date=entry_date,
            entry_timestamp_utc=None,
            entry_price=entry_price,
            exit_time_precision="date" if closed else None,
            exit_date=exit_date if closed else None,
            exit_timestamp_utc=None,
            exit_price=exit_price if closed else None,
            quantity=quantity,
            quantity_unit=_base_asset(event_symbol, "USDT"),
            entry_notional=notional,
            notional_currency="USDT" if notional is not None else None,
            holding_period_days=horizon if closed else None,
            holding_period_bars=None,
            research_horizon_days=horizon,
            exit_reason="research_horizon" if closed else None,
            gross_pnl=gross_pnl,
            net_pnl=None,
            pnl_currency="USDT" if gross_pnl is not None else None,
            fees=None,
            fee_currency=None,
            gross_return_fraction=gross_return_pct / 100.0 if gross_return_pct is not None else None,
            gross_return_pct=gross_return_pct,
            net_return_fraction=None,
            net_return_pct=None,
        )
        row.update(
            {
                "analysis": analysis,
                "signal_threshold_fraction": _float(event.get("threshold")),
                "signal_mode": _value(event.get("signal_mode")),
                "day_open": _float(event.get("day_open")),
                "day_high": _float(event.get("day_high")),
                "day_low": _float(event.get("day_low")),
                "day_close": _float(event.get("day_close")),
                "intraday_drop_pct": _float(event.get("intraday_drop_pct")),
                "event_daily_vol_pct": _float(event.get("event_daily_vol_pct")),
                "day_close_return_from_buy_pct": _float(event.get("day_close_return_from_buy_pct")),
                "event_day_bars": _int(event.get("event_day_bars")),
                "expected_exit_date": _date(event.get("forward_date")),
                "forward_price_diff": _float(event.get("forward_price_diff")),
                "sale_proceeds": _float(event.get("sale_proceeds")) if closed else None,
            }
        )
        if spike or combined:
            row["intraday_spike_pct"] = _float(event.get("intraday_spike_pct"))
        if combined:
            row["trigger_type"] = trigger_type
        rows.append(row)
    return rows


def canonical_momentum_trades(
    trades: Sequence[Mapping[str, Any]], config: Any
) -> list[dict[str, Any]]:
    strategy_id = "rolling_momentum_tp_sl"
    run_id = _run_id(strategy_id, config)
    rows: list[dict[str, Any]] = []
    for legacy in trades:
        symbol = str(legacy.get("symbol") or "").upper()
        entry_timestamp = _utc(legacy.get("entry_time"))
        entry_price = _float(legacy.get("entry_price"))
        closed = bool(legacy.get("is_closed"))
        exit_timestamp = _utc(legacy.get("exit_time")) if closed else None
        exit_price = _float(legacy.get("exit_price")) if closed else None
        if not symbol or not entry_timestamp or entry_price is None:
            raise ValueError("momentum trade lacks symbol, entry timestamp, or entry price")
        trade_id = stable_id(
            strategy_id,
            symbol,
            legacy.get("batch_id"),
            entry_timestamp,
            legacy.get("signal_time"),
        )
        row = empty_trade_record(
            trade_id=trade_id,
            strategy_id=strategy_id,
            run_id=run_id,
            source_event_id=stable_id("momentum-signal", symbol, legacy.get("signal_time")),
            record_type="simulated",
            symbol=symbol,
            market_id=None,
            position_side="long",
            entry_side="buy",
            exit_side="sell" if closed else None,
            status="closed" if closed else "open",
            entry_time_precision="timestamp",
            entry_date=None,
            entry_timestamp_utc=entry_timestamp,
            entry_price=entry_price,
            exit_time_precision="timestamp" if closed else None,
            exit_date=None,
            exit_timestamp_utc=exit_timestamp if closed else None,
            exit_price=exit_price if closed else None,
            quantity=_float(legacy.get("quantity")),
            quantity_unit=_base_asset(symbol, "USDT"),
            entry_notional=_float(legacy.get("trade_notional")),
            notional_currency="USDT",
            holding_period_days=None,
            holding_period_bars=_int(legacy.get("bars_held")) if closed else None,
            research_horizon_days=None,
            exit_reason=str(legacy.get("exit_reason")) if closed else None,
            gross_pnl=_float(legacy.get("pnl_usdt")) if closed else None,
            net_pnl=None,
            pnl_currency="USDT" if closed else None,
            fees=None,
            fee_currency=None,
            gross_return_fraction=(
                _float(legacy.get("pnl_pct")) / 100.0 if closed else None
            ),
            gross_return_pct=_float(legacy.get("pnl_pct")) if closed else None,
            net_return_fraction=None,
            net_return_pct=None,
        )
        row.update(
            {
                "batch_id": _int(legacy.get("batch_id")),
                "eligible_real_start_date": _date(legacy.get("eligible_real_start_date")),
                "eligible_real_end_date": _date(legacy.get("eligible_real_end_date")),
                "signal_timestamp_utc": _utc(legacy.get("signal_time")),
                "lookback_start_timestamp_utc": _utc(legacy.get("lookback_start_time")),
                "signal_bar_index": _int(legacy.get("signal_bar_index")),
                "entry_bar_index": _int(legacy.get("entry_bar_index")),
                "exit_bar_index": _int(legacy.get("exit_bar_index")) if closed else None,
                "observed_bars": _int(legacy.get("bars_held")),
                "lookback_bars": _int(legacy.get("lookback_bars")),
                "lookback_start_open": _float(legacy.get("lookback_start_open")),
                "signal_bar_open": _float(legacy.get("signal_bar_open")),
                "signal_bar_high": _float(legacy.get("signal_bar_high")),
                "signal_bar_low": _float(legacy.get("signal_bar_low")),
                "signal_bar_close": _float(legacy.get("signal_bar_close")),
                "trigger_return_pct": _float(legacy.get("trigger_return_pct")),
                "take_profit_price": _float(legacy.get("take_profit_price")),
                "stop_loss_price": _float(legacy.get("stop_loss_price")),
                "both_tp_sl_touched": bool(legacy.get("both_tp_sl_touched")),
                "trade_notional": _float(legacy.get("trade_notional")),
                "mark_timestamp_utc": _utc(legacy.get("exit_time")) if not closed else None,
                "mark_bar_index": _int(legacy.get("exit_bar_index")) if not closed else None,
                "mark_price": _float(legacy.get("exit_price")) if not closed else None,
                "mark_reason": str(legacy.get("exit_reason")) if not closed else None,
                "unrealized_pnl": _float(legacy.get("pnl_usdt")) if not closed else None,
                "unrealized_return_pct": _float(legacy.get("pnl_pct")) if not closed else None,
            }
        )
        rows.append(row)
    return rows


def canonical_low_volatility_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    market_id: str = "binance_usdt_m_futures",
) -> list[dict[str, Any]]:
    return _canonical_volatility_trades(
        events, symbol=symbol, config_identity=config_identity,
        strategy_id="historic_low_volatility_forward_returns",
        event_namespace="low-volatility-event",
        market_id=market_id,
    )


def canonical_volatility_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    market_id: str = "binance_usdt_m_futures",
) -> list[dict[str, Any]]:
    return _canonical_volatility_trades(
        events, symbol=symbol, config_identity=config_identity,
        strategy_id="historic_volatility_spike_forward_returns",
        event_namespace="volatility-spike-event",
        market_id=market_id,
    )


def canonical_short_volatility_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    market_id: str = "binance_usdt_m_futures",
) -> list[dict[str, Any]]:
    return _canonical_volatility_trades(
        events, symbol=symbol, config_identity=config_identity,
        strategy_id="historic_volatility_spike_short_forward_returns",
        event_namespace="volatility-spike-short-event",
        market_id=market_id,
        short=True,
    )


def canonical_directional_low_volatility_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    market_id: str = "binance_usdt_m_futures",
) -> list[dict[str, Any]]:
    return _canonical_volatility_trades(
        events, symbol=symbol, config_identity=config_identity,
        strategy_id="historic_low_volatility_directional_forward_returns",
        event_namespace="low-volatility-directional-event",
        market_id=market_id,
        directional=True,
    )


def canonical_directional_volatility_spike_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    market_id: str = "binance_usdt_m_futures",
) -> list[dict[str, Any]]:
    return _canonical_volatility_trades(
        events, symbol=symbol, config_identity=config_identity,
        strategy_id="historic_volatility_spike_directional_forward_returns",
        event_namespace="volatility-spike-directional-event",
        market_id=market_id,
        directional=True,
        upper_tail=True,
    )


def _canonical_volatility_trades(
    events: pd.DataFrame,
    *,
    symbol: str,
    config_identity: Mapping[str, Any],
    strategy_id: str,
    event_namespace: str,
    market_id: str,
    short: bool = False,
    directional: bool = False,
    upper_tail: bool = False,
) -> list[dict[str, Any]]:
    # Compact artifact IDs drop the namespace, so variant identity must also
    # enter the hashed identity. Leave existing long digests unchanged.
    identity_suffix = (
        ("spike-directional",) if directional and upper_tail else
        ("directional",) if directional else ("short",) if short else ()
    )
    if directional:
        config_identity = {**config_identity, "position_side": "directional", "reference_open_days": 3}
    elif short:
        config_identity = {**config_identity, "position_side": "short"}
    run_id = stable_run_id(strategy_id, config_identity)
    rows: list[dict[str, Any]] = []
    for event in events.to_dict("records"):
        entry_date = _date(event.get("event_date"))
        exit_date = _date(event.get("exit_date"))
        entry_price = _float(event.get("entry_close_usdt"))
        exit_price = _float(event.get("exit_close_usdt"))
        horizon = _int(event.get("horizon_days"))
        if not all((entry_date, entry_price, horizon)):
            raise ValueError("volatility event lacks entry date, price, or horizon")
        if directional:
            reference_open = _float(event.get("reference_open"))
            side = event.get("position_side")
            if reference_open is None or reference_open <= 0 or side != ("short" if reference_open > entry_price else "long"):
                raise ValueError("directional volatility event lacks valid reference open or direction")
            is_short = side == "short"
        else:
            is_short = short
        closed = exit_date is not None and exit_price is not None
        return_pct = _float(event.get("forward_return_pct")) if closed else None
        row = empty_trade_record(
            trade_id=stable_id(strategy_id, symbol.upper(), entry_date, horizon, *identity_suffix),
            strategy_id=strategy_id,
            run_id=run_id,
            source_event_id=stable_id(event_namespace, symbol.upper(), entry_date, *identity_suffix),
            record_type="research",
            symbol=symbol.upper(),
            market_id=market_id,
            position_side="short" if is_short else "long",
            entry_side="sell" if is_short else "buy",
            exit_side=("buy" if is_short else "sell") if closed else None,
            status="closed" if closed else "open",
            entry_time_precision="date",
            entry_date=entry_date,
            entry_timestamp_utc=None,
            entry_price=entry_price,
            exit_time_precision="date" if closed else None,
            exit_date=exit_date if closed else None,
            exit_timestamp_utc=None,
            exit_price=exit_price if closed else None,
            quantity=None,
            quantity_unit=None,
            entry_notional=None,
            notional_currency=None,
            holding_period_days=horizon if closed else None,
            holding_period_bars=None,
            research_horizon_days=horizon,
            exit_reason="research_horizon" if closed else None,
            gross_pnl=None,
            net_pnl=None,
            pnl_currency=None,
            fees=None,
            fee_currency=None,
            gross_return_fraction=return_pct / 100.0 if return_pct is not None else None,
            gross_return_pct=return_pct,
            net_return_fraction=None,
            net_return_pct=None,
        )
        row.update(
            {
                "annualized_realized_volatility_pct": _float(event.get("annualized_realized_volatility_pct")),
                "prior_volatility_windows": _int(event.get("prior_volatility_windows")),
                "prior_median_volatility_pct": _float(event.get("prior_median_volatility_pct")),
                "volatility_vs_prior_median_pct": _float(event.get("volatility_vs_prior_median_pct")),
                "volatility_history_percentile_pct": _float(event.get("volatility_history_percentile_pct")),
                "excess_return_percentage_points": _float(event.get("excess_return_percentage_points")),
                "expected_exit_date": exit_date,
                "has_complete_return": closed,
            }
        )
        if directional:
            row.update(reference_open_date=_date(event.get("reference_open_date")),
                       reference_open=reference_open,
                       entry_minus_reference_open=_float(event.get("entry_minus_reference_open")))
        rows.append(row)
    return rows


def canonical_doubling_trades(
    events: pd.DataFrame,
    *,
    config_identity: Mapping[str, Any],
    short: bool = False,
) -> list[dict[str, Any]]:
    strategy_id = (
        "rolling_doubling_initial_hit_short_forward_returns"
        if short else "rolling_doubling_initial_hit_forward_returns"
    )
    run_id = stable_run_id(strategy_id, config_identity)
    rows: list[dict[str, Any]] = []
    for event in events.to_dict("records"):
        if event.get("is_selected") is False or event.get("is_overlap_suppressed") is True:
            continue
        symbol = str(event.get("symbol") or "").upper()
        entry_date = _date(event.get("target_hit_date"))
        expected_exit_date = _date(event.get("exit_date"))
        entry_price = _float(event.get("target_hit_close"))
        exit_price = _float(event.get("exit_close"))
        horizon = _int(event.get("horizon_days"))
        complete = bool(event.get("has_complete_return"))
        closed = complete and expected_exit_date is not None and exit_price is not None
        if not symbol or not entry_date or entry_price is None or horizon is None:
            raise ValueError("doubling event lacks symbol, entry, or horizon")
        return_pct = (
            100.0 * _simple_return(entry_price, exit_price, "short") if short
            else _float(event.get("price_change_pct"))
        ) if closed else None
        source_event_id = stable_id("target-hit-short-event" if short else "target-hit-event", symbol, entry_date)
        row = empty_trade_record(
            trade_id=stable_id(strategy_id, symbol, entry_date, horizon),
            strategy_id=strategy_id,
            run_id=run_id,
            source_event_id=source_event_id,
            record_type="research",
            symbol=symbol,
            market_id=None,
            position_side="short" if short else "long",
            entry_side="sell" if short else "buy",
            exit_side=("buy" if short else "sell") if closed else None,
            status="closed" if closed else "open",
            entry_time_precision="date",
            entry_date=entry_date,
            entry_timestamp_utc=None,
            entry_price=entry_price,
            exit_time_precision="date" if closed else None,
            exit_date=expected_exit_date if closed else None,
            exit_timestamp_utc=None,
            exit_price=exit_price if closed else None,
            quantity=None,
            quantity_unit=None,
            entry_notional=None,
            notional_currency=None,
            holding_period_days=horizon if closed else None,
            holding_period_bars=None,
            research_horizon_days=horizon,
            exit_reason="research_horizon" if closed else None,
            gross_pnl=None,
            net_pnl=None,
            pnl_currency=None,
            fees=None,
            fee_currency=None,
            gross_return_fraction=return_pct / 100.0 if return_pct is not None else None,
            gross_return_pct=return_pct,
            net_return_fraction=None,
            net_return_pct=None,
        )
        row.update(
            {
                "legacy_selection_id": _int(event.get("selection_id")),
                "legacy_candidate_id": _int(event.get("candidate_id")),
                "representative_window_id": _int(event.get("representative_window_id")),
                "qualifying_windows_at_hit": _int(event.get("qualifying_windows_at_hit")),
                "earliest_window_start_date": _date(event.get("earliest_window_start_date")),
                "latest_window_start_date": _date(event.get("latest_window_start_date")),
                "target_hit_date": entry_date,
                "target_hit_close": entry_price,
                "price_change_quote_currency": (
                    entry_price - exit_price if short else _float(event.get("price_change_usdt"))
                ) if closed else None,
                "quote_currency": "USDT" if symbol.endswith("USDT") else None,
                "expected_exit_date": expected_exit_date,
            }
        )
        rows.append(row)
    return rows


__all__ = [
    "BUY_DIP_TRADE_EXTENSIONS",
    "BUY_DIP_SPIKE_TRADE_EXTENSIONS",
    "BUY_SPIKE_TRADE_EXTENSIONS",
    "CRASH_FILL_EXTENSIONS",
    "CRASH_TRADE_EXTENSIONS",
    "DOUBLING_TRADE_EXTENSIONS",
    "LOW_VOLATILITY_TRADE_EXTENSIONS",
    "MOMENTUM_TRADE_EXTENSIONS",
    "canonical_buy_dip_trades",
    "canonical_buy_dip_spike_trades",
    "canonical_buy_spike_trades",
    "canonical_short_dip_trades",
    "canonical_short_spike_trades",
    "canonical_vol_threshold_trades",
    "canonical_crash_trades",
    "canonical_doubling_trades",
    "canonical_low_volatility_trades",
    "canonical_volatility_spike_trades",
    "canonical_short_volatility_spike_trades",
    "canonical_directional_low_volatility_trades",
    "canonical_directional_volatility_spike_trades",
    "canonical_momentum_trades",
]
