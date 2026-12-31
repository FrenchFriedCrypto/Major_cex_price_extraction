"""Signed, raw-price maximum adverse excursion for completed trades."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd


class _CandlePath:
    """Lookup an exact, contiguous interval of candle extremes without gaps."""

    def __init__(self, candles: pd.DataFrame, *, column, time_column=None, step="1D"):
        # The vectorized parser avoids pandas' generic-unit scalar string path.
        self.step = pd.to_timedelta([step])[0] if isinstance(step, str) else pd.Timedelta(step)
        dates = pd.DatetimeIndex(pd.to_datetime(
            candles[time_column] if time_column else candles.index, utc=True
        )).as_unit("ns")
        extreme_column = next((c for c in candles if str(c).lower() == column), None)
        values = (pd.to_numeric(candles[extreme_column], errors="coerce").to_numpy(dtype=float)
                  if extreme_column is not None else np.full(len(dates), np.nan))
        missing = candles.attrs.get("mae_missing_dates", ())
        if len(missing):
            values = values.copy()
            values[dates.isin(pd.to_datetime(missing, utc=True))] = np.nan
        if dates.is_monotonic_increasing:
            self.times, self.values = dates.asi8, values
        else:
            order = np.argsort(dates.asi8, kind="stable")
            self.times, self.values = dates.asi8[order], values[order]
        # Index missing/invalid bars once, instead of rescanning the full price
        # path for every parameter/horizon during a sweep.
        self.invalid = np.flatnonzero(~np.isfinite(self.values) | (self.values <= 0))
        self.breaks = np.flatnonzero(np.diff(self.times) != self.step.value) + 1

    def interval(self, first, last):
        if pd.isna(first) or pd.isna(last):
            return None
        start, end = pd.Timestamp(first).value, pd.Timestamp(last).value
        if end < start or (end - start) % self.step.value:
            return None
        left = self.times.searchsorted(start, side="left")
        right = self.times.searchsorted(end, side="right")
        times = self.times[left:right]
        values = self.values[left:right]
        expected = (end - start) // self.step.value + 1
        if (len(values) != expected or times[0] != start or times[-1] != end
                or self.breaks.searchsorted(left + 1) != self.breaks.searchsorted(right)
                or self.invalid.searchsorted(left) != self.invalid.searchsorted(right)):
            return None
        return values

    def _twap_mae(self, first_fill, exit_date, fill_prices, *, short):
        values = self.interval(first_fill, exit_date)
        prices = np.asarray(fill_prices, dtype=float)
        if (values is None or not len(prices) or len(values) < len(prices)
                or not np.all(np.isfinite(prices) & (prices > 0))):
            return None
        counts = np.minimum(np.arange(1, len(values) + 1), len(prices))
        quantity_per_cost = np.cumsum(1.0 / prices)[counts - 1] / counts
        signed_return = values * quantity_per_cost - 1.0
        if short:
            signed_return = -signed_return
        return float(100.0 * min(0.0, np.min(signed_return)))


class CandleLows(_CandlePath):
    """Use candle lows for adverse movement of long positions."""

    def __init__(self, candles: pd.DataFrame, *, time_column=None, step="1D"):
        super().__init__(candles, column="low", time_column=time_column, step=step)
        self.lows = self.values

    def trade_mae(self, trade, *, first_bar=None):
        """Close-to-close by default; first_bar overrides entry for intrabar fills."""
        if trade["status"] != "closed":
            return None
        first = (pd.Timestamp(trade["entry_date"]) + pd.Timedelta(1, unit="D")
                 if first_bar is None else pd.Timestamp(first_bar))
        last = pd.Timestamp(trade["exit_date"]) + pd.Timedelta(1, unit="D") - self.step
        lows = self.interval(first, last)
        if lows is None:
            return None
        entry, exit_price = float(trade["entry_price"]), float(trade["exit_price"])
        if not (math.isfinite(entry) and math.isfinite(exit_price) and entry > 0 and exit_price > 0):
            return None
        return 100.0 * (min(entry, float(lows.min()), exit_price) / entry - 1.0)

    def twap_mae(self, first_fill, exit_date, fill_prices):
        """Mark accumulated equal-notional slices against capital deployed so far."""
        return self._twap_mae(first_fill, exit_date, fill_prices, short=False)


class CandleHighs(_CandlePath):
    """Use candle highs for adverse movement of short positions."""

    def __init__(self, candles: pd.DataFrame, *, time_column=None, step="1D"):
        super().__init__(candles, column="high", time_column=time_column, step=step)

    def trade_mae(self, trade, *, first_bar=None):
        """Close-to-close by default; first_bar overrides entry for intrabar fills."""
        if trade["status"] != "closed":
            return None
        first = (pd.Timestamp(trade["entry_date"]) + pd.Timedelta(1, unit="D")
                 if first_bar is None else pd.Timestamp(first_bar))
        last = pd.Timestamp(trade["exit_date"]) + pd.Timedelta(1, unit="D") - self.step
        highs = self.interval(first, last)
        if highs is None:
            return None
        entry, exit_price = float(trade["entry_price"]), float(trade["exit_price"])
        if not (math.isfinite(entry) and math.isfinite(exit_price) and entry > 0 and exit_price > 0):
            return None
        return 100.0 * (1.0 - max(entry, float(highs.max()), exit_price) / entry)

    def twap_mae(self, first_fill, exit_date, fill_prices):
        return self._twap_mae(first_fill, exit_date, fill_prices, short=True)


def mae_summary(trades):
    values = [float(t["mae_pct"]) for t in trades
              if t.get("status", "closed") == "closed"
              and pd.notna(t.get("mae_pct")) and math.isfinite(t["mae_pct"])]
    return {"mae_count": len(values),
            "mean_mae_pct": math.fsum(values) / len(values) if values else None,
            "worst_mae_pct": min(values) if values else None}


def annotate_close_events(events, candle_lows, *, entry_date="event_date",
                          entry_price="entry_close", exit_price="exit_close"):
    """Attach MAE to event rows whose strategy enters and exits at closes."""
    events = events.copy()
    events["mae_pct"] = [
        candle_lows.trade_mae({"status": "closed", "entry_date": start,
                              "exit_date": end, "entry_price": price,
                              "exit_price": sale})
        if pd.notna(sale) and pd.notna(end) else None
        for start, end, price, sale in zip(
            events[entry_date], events["exit_date"], events[entry_price], events[exit_price])
    ]
    return events


def attach_event_maes(trades, events, *, entry_date="event_date"):
    """Carry already calculated event MAE through a canonical adapter."""
    lookup = {(pd.Timestamp(day).date().isoformat(), int(horizon)): float(value)
              for day, horizon, value in zip(events[entry_date], events["horizon_days"],
                                             events["mae_pct"])
              if pd.notna(value)} if "mae_pct" in events else {}
    for trade in trades:
        trade["mae_pct"] = (lookup.get((pd.Timestamp(trade["entry_date"]).date().isoformat(),
                                       int(trade["research_horizon_days"])))
                            if trade["status"] == "closed" else None)
    return trades
