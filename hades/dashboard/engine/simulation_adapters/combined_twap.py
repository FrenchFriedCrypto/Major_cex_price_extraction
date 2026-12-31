"""Combined TWAP preserves reservations across days and prices original opens."""

from datetime import timedelta
import json

from core.combined_twap_contracts import CombinedResult, result_for
from ..portfolio_models import PlanInput, Reference
from ..simulation_contracts import StrategyAnswer
from .base import Capture, Family, symbol_source, unavailable_fields


class CombinedTwap(Family):
    result_type = CombinedResult
    allow_earlier_unavailable = True

    def scope_options(self, connection, member, day, manifest):
        previous = connection.execute(
            """
            SELECT o.body FROM sim_outcome o JOIN sim_scope s ON s.work_key=o.work_key
            JOIN sim_membership m ON m.id=s.membership_id
            WHERE m.app_id=? AND m.parameter_key=? AND s.strategy_day<?
              AND o.disposition IN ('captured','no_signal')
            ORDER BY s.strategy_day DESC LIMIT 1
        """,
            (member["app_id"], member["parameter_key"], str(day)),
        ).fetchone()
        return {
            "prior_combined": CombinedResult.model_validate(json.loads(previous[0])["result"])
            if previous
            else None
        }

    def evaluate_scopes(self, request, market, producer):
        groups = {}
        for scope in request.scopes:
            groups.setdefault((scope.source.declared_root, scope.day), []).append(scope.parameter)
        inputs = {}
        for scope in request.scopes:
            key = (scope.source.declared_root, scope.day)
            fingerprint = None
            try:
                if key not in inputs:
                    parameters = groups[key]
                    symbols = {symbol for p in parameters for symbol in (p.benchmark_symbol, *p.altcoins)}
                    start = min(p.replay_start_date - timedelta(days=p.event_window_days) for p in parameters)
                    candles = producer.load_candles(market.location(scope.source), symbols, start, scope.day)
                    inputs[key] = producer.Engine(candles, scope.day), producer.fingerprint(candles)
                engine, fingerprint = inputs[key]
                result = result_for(engine, scope.parameter, scope.day, prior=scope.prior_combined)
            except Exception as exc:
                result = CombinedResult(**unavailable_fields(scope, exc), cutoff_date=scope.day, events=[])
            yield StrategyAnswer(
                work_key=scope.work_key, day=scope.day, result=result, input_fingerprint_sha256=fingerprint
            )

    def validate(self, scope, answer):
        if (
            answer.result.cutoff_date != scope.day
            or answer.source_occurrence_id is not None
            or answer.result.state != "UNAVAILABLE"
            and answer.input_fingerprint_sha256 is None
        ):
            raise ValueError("Combined TWAP dated scope mismatch")
        if scope.prior_combined is not None and answer.result.state != "UNAVAILABLE":
            previous = {e.event_id: e for e in scope.prior_combined.events}
            actual = {e.event_id: e for e in answer.result.events}
            for key, event in previous.items():
                new = actual.get(key)
                if (
                    new is None
                    or new.accepted != event.accepted
                    or not set(event.candidates).issubset(new.candidates)
                ):
                    raise ValueError("Combined TWAP changed committed decisions")

    @staticmethod
    def activations(answer):
        return (
            (event, candidate)
            for event in answer.result.events
            if event.accepted
            for candidate in event.candidates
            if candidate.activation_date == answer.day
        )

    def selected(self, answer):
        return any(self.activations(answer))

    def captures(self, scope, answer, context):
        if answer.result.state == "UNAVAILABLE":
            return
        for event, candidate in self.activations(answer):
            plan = PlanInput(
                app_id=self.app_id,
                methodology_version=context.methodology_version,
                parameter=scope.parameter.model_dump(mode="json"),
                source=symbol_source(scope, candidate.symbol),
                source_occurrence={
                    "parent_event_id": event.event_id,
                    "candidate_symbol": candidate.symbol,
                    "direction": event.direction,
                },
                signal_reference_date=candidate.activation_date,
                plan_schema_version=2,
                position_side=event.position_side,
                buys=tuple(Reference(reference_date=day, phase="open") for day in candidate.opens),
                exit=Reference(reference_date=candidate.exit_date, phase="close"),
                provenance={
                    "attempt_id": context.attempt_id,
                    "manifest_id": context.manifest_id,
                    "membership_id": context.membership_id,
                    "signal": event.model_dump(mode="json"),
                    "candidate": candidate.model_dump(mode="json"),
                    "input_fingerprint_sha256": answer.input_fingerprint_sha256,
                },
            )
            yield Capture(plan, "Combined TWAP candidate scheduled.")
