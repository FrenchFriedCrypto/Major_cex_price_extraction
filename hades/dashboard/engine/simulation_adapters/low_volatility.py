"""Completed daily volatility ranks and selected close entries."""

from datetime import date
from pathlib import Path

from core.output_contracts import LowVolatilityLiveEvaluationResult
from ..simulation_contracts import low_volatility_occurrence_id
from .base import SingleEntry


class LowVolatility(SingleEntry):
    result_type = LowVolatilityLiveEvaluationResult
    exit_field = "expected_exit_date"
    selected_field = "selected_for_horizon"

    def entry_field(self, parameter):
        return "evaluated_close_usdt"

    def horizon(self, parameter):
        return parameter.forward_horizon_days

    def occurrence(self, scope, result):
        return low_volatility_occurrence_id(scope.parameter.symbol, scope.day)

    def evaluate(self, scope, raw, producer):
        daily = producer.database_history_to_candles(raw, scope.parameter.symbol, scope.day)
        source_path = Path(scope.source.declared_root) / "duckdb" / "klines_1d.duckdb"
        return producer.evaluate_live_symbol(daily, [scope.parameter], scope.day, source_path)[0]

    def validate(self, scope, answer):
        if answer.result.state != "UNAVAILABLE":
            evidence = answer.result.evidence
            expected_source = Path(scope.source.declared_root) / "duckdb" / "klines_1d.duckdb"
            history_end = evidence.get("history_end")
            if (
                evidence.get("source") != str(expected_source.resolve())
                or evidence.get("source_timeframe") != "1d"
                or evidence.get("evaluated_candle_date") != scope.day.isoformat()
                or not isinstance(history_end, str)
                or date.fromisoformat(history_end) > scope.day
            ):
                raise ValueError("Low Volatility source/day evidence mismatch")
            if answer.result.state == "NO BUY" and evidence.get("selected_for_horizon") is not False:
                raise ValueError("non-selected Low Volatility evidence is inconsistent")
        super().validate(scope, answer)
        if answer.result.state == "BUY" and answer.result.evidence.get("raw_condition_met") is not True:
            raise ValueError("invalid selected-event plan evidence")
