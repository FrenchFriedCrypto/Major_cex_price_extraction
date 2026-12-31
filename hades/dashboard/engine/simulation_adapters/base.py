"""Family contracts at the read-only worker and parent plan boundaries."""

from abc import ABC, abstractmethod
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from ..portfolio_accounting import price_input
from ..portfolio_models import PlanInput, Reference, SourceBinding
from ..simulation_contracts import StrategyAnswer


@dataclass(frozen=True)
class CaptureContext:
    attempt_id: str
    processed_at: datetime
    manifest_id: str | None
    activation_revision: int | None
    membership_id: str
    methodology_version: str
    membership_activation_revision: int


@dataclass(frozen=True)
class Capture:
    plan: PlanInput
    message: str
    entry_price: float | int | str | None = None


def symbol_source(scope, symbol):
    return SourceBinding(**scope.source.model_dump(), symbol=symbol)


def unavailable_fields(scope, exc, *, missing=False):
    return dict(
        parameter=scope.parameter,
        latest_completed_candle_date=scope.day,
        state="UNAVAILABLE",
        reason=str(exc)[:500],
        reason_code="missing_input" if missing or isinstance(exc, FileNotFoundError) else "evaluation_error",
    )


class Family(ABC):
    """Translate admitted work into dated answers and validated answers into immutable plans."""

    allow_earlier_unavailable = False

    def __init__(self, app_id):
        self.app_id = app_id

    @abstractmethod
    def evaluate_scopes(self, request, market, producer) -> Iterator[StrategyAnswer]:
        """Evaluate the admitted scopes using only their frozen inputs."""

    @abstractmethod
    def validate(self, scope, answer):
        """Check the family-specific evidence in the parent process."""

    @abstractmethod
    def captures(self, scope, answer, context: CaptureContext) -> Iterator[Capture]:
        """Describe the plans to post in the caller's ledger transaction."""

    def scope_options(self, connection, member, day, manifest):
        return {}

    def selected(self, answer):
        return answer.result.state == "BUY"


class SingleEntry(Family):
    """One selected occurrence opens one lot at its evidenced entry price."""

    exit_field = "expected_forward_date"
    selected_value = True
    missing_messages = ()

    def evaluate_scopes(self, request, market, producer):
        for scope in request.scopes:
            try:
                raw = market.frame(symbol_source(scope, scope.parameter.symbol), scope.day)
                result = self.evaluate(scope, raw, producer)
            except Exception as exc:
                missing = any(message in str(exc) for message in self.missing_messages)
                result = self.result_type(
                    **unavailable_fields(scope, exc, missing=missing),
                    evidence={"required_strategy_day": scope.day.isoformat()},
                )
            yield StrategyAnswer(
                work_key=scope.work_key,
                day=scope.day,
                result=result,
                source_occurrence_id=self.occurrence(scope, result) if result.state == "BUY" else None,
            )

    def validate(self, scope, answer):
        result = answer.result
        if result.state != "BUY":
            if answer.source_occurrence_id is not None:
                raise ValueError("non-selected scope cannot carry an occurrence")
            return
        if answer.source_occurrence_id != self.occurrence(scope, result):
            raise ValueError("Missing canonical producer occurrence")
        price_input(result.evidence[self.entry_field(scope.parameter)])
        exit_date = scope.day + timedelta(days=self.horizon(scope.parameter))
        if (
            result.evidence.get(self.exit_field) != exit_date.isoformat()
            or result.evidence.get(self.selected_field) != self.selected_value
        ):
            raise ValueError("invalid selected-event plan evidence")

    def entry_reference(self, scope, evidence):
        return Reference(reference_date=scope.day, phase="close")

    def captures(self, scope, answer, context):
        if not self.selected(answer):
            return
        parameter, evidence = scope.parameter, answer.result.evidence
        plan = PlanInput(
            app_id=self.app_id,
            methodology_version=context.methodology_version,
            parameter=parameter.model_dump(mode="json"),
            source_occurrence={"event_date": scope.day.isoformat(), "event_id": answer.source_occurrence_id},
            signal_reference_date=scope.day,
            source=symbol_source(scope, parameter.symbol),
            buys=(self.entry_reference(scope, evidence),),
            exit=Reference(reference_date=scope.day + timedelta(days=self.horizon(parameter)), phase="close"),
            provenance={
                "attempt_id": context.attempt_id,
                "processed_at": context.processed_at.isoformat(),
                "manifest_id": context.manifest_id,
                "activation_revision": context.activation_revision,
                "membership_id": context.membership_id,
                "membership_activation_revision": context.membership_activation_revision,
                "evidence": evidence,
            },
        )
        yield Capture(
            plan, f"Selected {self.app_id} occurrence captured.", evidence[self.entry_field(parameter)]
        )
