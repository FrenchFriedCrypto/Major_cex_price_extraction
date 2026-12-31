"""Dated SpikeScope target hits and first-hit close entries."""

from datetime import date, timedelta

from core.output_contracts import LiveEvaluationResult
from ..simulation_contracts import spikescope_occurrence_id
from .base import SingleEntry


def dated_spikescope_daily(raw, symbol, day, producer):
    """Apply the producer's normalization, then enforce the admitted day bound."""
    import pandas as pd

    daily = producer.prepare_daily_prices(raw, symbol)
    daily = daily.loc[daily["date"].le(pd.Timestamp(day))].reset_index(drop=True)
    if daily.empty or pd.Timestamp(daily["date"].iloc[-1]).date() != day:
        raise FileNotFoundError(f"{symbol}: no completed daily close for {day}")
    return daily


class SpikeScope(SingleEntry):
    result_type = LiveEvaluationResult
    selected_field = "hit_selected"
    missing_messages = ("has no rows", "At least two daily closes")

    def entry_field(self, parameter):
        return "first_hit_close"

    def horizon(self, parameter):
        return parameter.forward_days

    def occurrence(self, scope, result):
        return spikescope_occurrence_id(scope.parameter.symbol, scope.day)

    def evaluate(self, scope, raw, producer):
        daily = dated_spikescope_daily(raw, scope.parameter.symbol, scope.day, producer)
        return producer.evaluate_live_symbol(daily, [scope.parameter], scope.day)[0]

    def validate(self, scope, answer):
        if answer.result.state == "NO BUY":
            evidence = answer.result.evidence
            if evidence.get("hit_selected") is not False:
                raise ValueError("non-selected SpikeScope evidence is inconsistent")
            if answer.result.reason_code == "not_triggered":
                if evidence.get("first_hit_candidate_on_signal_date") is not False:
                    raise ValueError("non-selected SpikeScope evidence is inconsistent")
            elif (
                evidence.get("first_hit_candidate_on_signal_date") is not True
                or not isinstance(evidence.get("blocking_selected_hit_date"), str)
                or not isinstance(evidence.get("blocked_until_date"), str)
                or date.fromisoformat(evidence["blocking_selected_hit_date"]) >= scope.day
                or date.fromisoformat(evidence["blocked_until_date"]) <= scope.day
                or evidence.get("expected_forward_date")
                != (scope.day + timedelta(days=scope.parameter.forward_days)).isoformat()
            ):
                raise ValueError("suppressed SpikeScope evidence is inconsistent")
        super().validate(scope, answer)
        if answer.result.state == "BUY":
            evidence = answer.result.evidence
            start = evidence.get("representative_start_date")
            if (
                evidence.get("first_hit_candidate_on_signal_date") is not True
                or evidence.get("first_hit_close") != evidence.get("latest_close")
                or not isinstance(start, str)
                or date.fromisoformat(start) >= scope.day
                or not isinstance(evidence.get("qualifying_start_window_count"), int)
                or evidence["qualifying_start_window_count"] < 1
            ):
                raise ValueError("invalid SpikeScope representative hit evidence")
