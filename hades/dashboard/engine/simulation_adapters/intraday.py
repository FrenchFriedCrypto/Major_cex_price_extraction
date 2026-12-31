"""Completed five-minute grids, threshold touches and derived-day entries."""

from datetime import date, datetime, timedelta, timezone
from math import inf, nextafter

from core.intraday_apps import INTRADAY_ANALYSES
from core.output_contracts import DipLiveEvaluationResult
from ..portfolio_accounting import price_input
from ..portfolio_models import Reference
from ..simulation_contracts import dip_occurrence_id
from .base import SingleEntry


def dip_complete_days(raw, end_day, producer, *, strict=False):
    """Keep only valid raw 288-open UTC days, retaining the last raw close scalar."""
    import pandas as pd

    required = {"Open time", "Open", "High", "Low", "Close"}
    if not required.issubset(raw.columns):
        raise ValueError(f"Dip 5m source missing {sorted(required - set(raw.columns))}")
    if raw.empty:
        if strict:
            raise FileNotFoundError("Dip 5m source has no bars")
        return []
    stamps = pd.to_datetime(raw["Open time"], errors="coerce", utc=True)
    if stamps.isna().any():
        raise ValueError("Dip 5m source has invalid open time")
    bounded = raw.loc[stamps.lt(pd.Timestamp(end_day + timedelta(days=1), tz="UTC"))].copy()
    bounded["open_time"] = stamps.loc[bounded.index].dt.tz_localize(None)
    completed = []
    for day, group in bounded.groupby(bounded["open_time"].dt.date, sort=True):
        ordered = group.sort_values("open_time", kind="stable")
        times = ordered["open_time"]
        expected = pd.date_range(day, periods=288, freq="5min")
        # DuckDB returns second-resolution timestamps; Pandas date_range can
        # use a different resolution even when every instant is identical.
        valid_grid = len(ordered) == 288 and pd.DatetimeIndex(times).as_unit("ns").equals(
            expected.as_unit("ns")
        )
        if not valid_grid:
            if strict:
                raise ValueError(f"Dip 5m day {day} has an incomplete, duplicate or off-grid raw grid")
            continue
        bars = pd.DataFrame({"open_time": times.reset_index(drop=True)})
        for label in ("Open", "High", "Low", "Close"):
            bars[label.lower()] = pd.to_numeric(ordered[label], errors="coerce").reset_index(drop=True)
        try:
            producer._validate_live_bars(bars, "Dip")
        except (ValueError, producer.LiveInputUnavailable):
            if strict:
                raise ValueError(f"Dip 5m day {day} has invalid OHLC") from None
            continue
        completed.append((day, bars, ordered["Close"].iloc[-1]))
    if strict:
        if not completed or completed[-1][0] != end_day:
            raise FileNotFoundError(f"Dip 5m source has no complete day for {end_day}")
        expected_days = pd.date_range(completed[0][0], end_day, freq="D")
        if len(completed) != len(expected_days):
            raise FileNotFoundError("Dip 5m history has a missing UTC day")
    return completed


def dated_dip_bars(raw, day, producer):
    """Validate raw grids before the producer can normalize or drop duplicates."""
    import pandas as pd

    days = dip_complete_days(raw, day, producer, strict=True)
    return pd.concat([bars for _, bars, _ in days], ignore_index=True)


def valid_intraday_touch(parameter, evidence):
    trigger = evidence.get("trigger_type", "dip" if parameter.analysis == "intraday-drop" else None)
    if trigger not in ("dip", "spike"):
        return False
    if parameter.analysis != "intraday-dip-spike-combined" and trigger != (
        "spike" if parameter.analysis == "intraday-spike" else "dip"
    ):
        return False
    threshold = price_input(evidence["historical_threshold_entry_price"]).value
    day_open = price_input(evidence["day_open"]).value
    from decimal import Decimal

    expected = day_open * (
        Decimal(1) + (1 if trigger == "spike" else -1) * Decimal(str(parameter.threshold_fraction))
    )
    if abs(threshold - expected) > abs(expected) * Decimal("1e-12"):
        return False
    extreme = price_input(evidence["first_touch_high" if trigger == "spike" else "first_touch_low"]).value
    # Match the producer's one-ULP tolerance for exact upside threshold touches.
    return float(extreme) >= nextafter(float(threshold), -inf) if trigger == "spike" else extreme <= threshold


class Intraday(SingleEntry):
    result_type = DipLiveEvaluationResult
    allow_earlier_unavailable = True
    selected_field = "selection_status"
    selected_value = "selected"
    missing_messages = ("missing UTC day",)

    def entry_field(self, parameter):
        return "historical_threshold_entry_price" if parameter.analysis in INTRADAY_ANALYSES else "day_close"

    def horizon(self, parameter):
        return parameter.horizon_days

    def occurrence(self, scope, result):
        return dip_occurrence_id(scope.parameter, scope.day, result.evidence.get("trigger_type"))

    def evaluate(self, scope, raw, producer):
        bars = dated_dip_bars(raw, scope.day, producer)
        cutoff = datetime.combine(scope.day, datetime.min.time(), timezone.utc) + timedelta(
            hours=23, minutes=55
        )
        return producer.evaluate_live_symbol(bars, [scope.parameter], scope.day, cutoff)[0]

    def entry_reference(self, scope, evidence):
        if scope.parameter.analysis in INTRADAY_ANALYSES:
            return Reference(
                reference_date=scope.day,
                phase="threshold",
                precision="bar_open",
                bar_open_at=datetime.fromisoformat(
                    evidence["first_touch_bar_open_utc"].replace("Z", "+00:00")
                ),
            )
        return super().entry_reference(scope, evidence)

    def validate(self, scope, answer):
        observed_day = answer.result.latest_completed_candle_date
        if answer.result.state == "UNAVAILABLE":
            if (
                answer.result.reason_code == "stale_input"
                and (observed_day is None or observed_day >= scope.day)
                or answer.result.reason_code != "stale_input"
                and observed_day is not None
                and observed_day < scope.day
            ):
                raise ValueError("Dip unavailable date/reason mismatch")
        if answer.result.state != "UNAVAILABLE":
            evidence = answer.result.evidence
            cutoff = datetime.combine(scope.day, datetime.min.time(), timezone.utc)
            cutoff += timedelta(hours=23, minutes=55)
            if (
                evidence.get("evaluated_day") != scope.day.isoformat()
                or evidence.get("source_timeframe") != "5m"
                or evidence.get("source_cutoff_utc") != cutoff.isoformat().replace("+00:00", "Z")
                or evidence.get("required_day_bars") != 288
                or evidence.get("observed_day_bars") != 288
                or evidence.get("last_raw_bar_open_utc") != cutoff.isoformat().replace("+00:00", "Z")
                or evidence.get("last_complete_day") != scope.day.isoformat()
                or evidence.get("threshold_fraction") != scope.parameter.threshold_fraction
                or evidence.get("signal_mode") != scope.parameter.signal_mode
                or evidence.get("crossings_only") != scope.parameter.crossings_only
            ):
                raise ValueError("Dip source/day evidence mismatch")
            price_input(evidence["day_close"])
            if answer.result.state == "NO BUY":
                if (
                    answer.result.reason_code == "not_triggered"
                    and evidence.get("raw_condition") is not False
                    or answer.result.reason_code == "overlap_suppressed"
                    and (
                        evidence.get("raw_condition") is not True
                        or evidence.get("selection_status") != "suppressed"
                        or not isinstance(evidence.get("blocker_event_date"), str)
                        or not isinstance(evidence.get("blocked_through_date"), str)
                        or date.fromisoformat(evidence["blocker_event_date"]) >= scope.day
                        or date.fromisoformat(evidence["blocked_through_date"]) < scope.day
                        or evidence.get("expected_forward_date")
                        != (scope.day + timedelta(days=scope.parameter.horizon_days)).isoformat()
                    )
                ):
                    raise ValueError("Dip no-signal/suppression evidence mismatch")
        super().validate(scope, answer)
        if answer.result.state == "BUY":
            evidence = answer.result.evidence
            if evidence.get("raw_condition") is not True:
                raise ValueError("Dip selected event lacks raw condition")
            if scope.parameter.analysis in INTRADAY_ANALYSES:
                touch = evidence.get("first_touch_bar_open_utc")
                if not isinstance(touch, str):
                    raise ValueError("Dip selected threshold lacks first touch")
                instant = datetime.fromisoformat(touch.replace("Z", "+00:00"))
                cutoff = datetime.combine(scope.day, datetime.min.time(), timezone.utc)
                if (
                    instant.utcoffset() != timedelta(0)
                    or instant.date() != scope.day
                    or instant > cutoff + timedelta(hours=23, minutes=55)
                    or instant.minute % 5 != 0
                    or instant.second != 0
                    or instant.microsecond != 0
                    or not valid_intraday_touch(scope.parameter, evidence)
                ):
                    raise ValueError("invalid Dip threshold/first touch evidence")
            elif (
                evidence.get("raw_threshold_above") is not True
                or scope.parameter.crossings_only
                and evidence.get("prior_raw_state") is not False
            ):
                raise ValueError("Dip selected volatility lacks evidence")
            else:
                price_input(evidence["daily_volatility_fraction"])
