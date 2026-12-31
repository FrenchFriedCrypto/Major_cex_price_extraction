"""Exact-ID studies reuse the dated Signals evaluator and its typed candidates."""

from core.study_contracts import StudyResult
from ..portfolio_models import PlanInput, Reference
from ..simulation_contracts import StrategyAnswer
from .base import Capture, Family, symbol_source


class ExactStudy(Family):
    result_type = StudyResult
    allow_earlier_unavailable = True

    def evaluate_scopes(self, request, market, producer):
        from ..study_evaluator import evaluate

        previous_symbol = None
        for scope in sorted(request.scopes, key=lambda s: (s.parameter.symbol, s.day)):
            if scope.parameter.symbol != previous_symbol:
                market.clear_frames()
                previous_symbol = scope.parameter.symbol

            def raw(symbol, timeframe):
                return market.frame(symbol_source(scope, symbol), scope.day)

            result = evaluate(scope.parameter, scope.day, market.location(scope.source), raw)
            yield StrategyAnswer(
                work_key=scope.work_key,
                day=scope.day,
                result=result,
                input_fingerprint_sha256=result.input_fingerprint_sha256,
            )

    def validate(self, scope, answer):
        if (
            scope.parameter.app_id != self.app_id
            or answer.result.cutoff_date != scope.day
            or answer.source_occurrence_id is not None
            or answer.input_fingerprint_sha256 != answer.result.input_fingerprint_sha256
        ):
            raise ValueError("standalone study dated scope mismatch")
        StudyResult.model_validate(answer.result.model_dump(mode="json"))

    def selected(self, answer):
        return any(c.activation_date == answer.day for c in answer.result.candidates)

    def captures(self, scope, answer, context):
        if answer.result.state == "UNAVAILABLE":
            return
        for candidate in answer.result.candidates:
            if candidate.activation_date != answer.day:
                continue
            scheduled = self.app_id == "spike-twap"
            occurrence = (
                {"parent_event_id": candidate.event_id, "candidate_symbol": candidate.symbol}
                if scheduled
                else {"event_id": candidate.event_id, "event_date": answer.day.isoformat()}
            )
            plan = PlanInput(
                app_id=self.app_id,
                methodology_version=context.methodology_version,
                parameter=scope.parameter.model_dump(mode="json"),
                source=symbol_source(scope, candidate.symbol),
                source_occurrence=occurrence,
                signal_reference_date=answer.day,
                position_side=candidate.position_side,
                plan_schema_version=2,
                buys=tuple(
                    Reference(reference_date=day, phase="open" if scheduled else "close")
                    for day in candidate.entry_dates
                ),
                exit=Reference(reference_date=candidate.exit_date, phase="close"),
                provenance={
                    "attempt_id": context.attempt_id,
                    "manifest_id": context.manifest_id,
                    "membership_id": context.membership_id,
                    "candidate": candidate.model_dump(mode="json"),
                    "input_fingerprint_sha256": answer.input_fingerprint_sha256,
                },
            )
            yield Capture(
                plan,
                f"Selected {self.app_id} occurrence captured.",
                None if scheduled else candidate.entry_price,
            )
