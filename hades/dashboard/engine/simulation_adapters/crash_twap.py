"""Crash TWAP replay, candidate activation and original slice schedules."""

from datetime import date, timedelta
from types import SimpleNamespace

from core.crash_twap_identity import event_id as crash_event_id
from core.output_contracts import CrashTwapLiveEvaluationResult
from ..portfolio_models import PlanInput, Reference
from ..simulation_contracts import StrategyAnswer
from .base import Capture, Family, symbol_source, unavailable_fields


def dated_crash_result(parameter, replay_start, day, root, producer):
    """Run the producer's completed-day dependency checks at the admitted date."""
    from core.output_contracts import CrashTwapParameterIdentity as ProducerParameter

    parameter = ProducerParameter.model_validate(parameter.model_dump(mode="json"))
    shortlist = SimpleNamespace(parameters=[parameter], replay_start_date=replay_start)
    native = producer.load_crash_twap_live_input(shortlist, root, day)
    benchmark = parameter.benchmark_symbol
    last = native.last_valid_dates[benchmark]
    if benchmark in native.errors:
        kind, detail = native.errors[benchmark]
        result = producer._live_unavailable(
            parameter,
            day,
            "missing_input" if kind == "missing" else "evaluation_error",
            detail,
            [producer._live_coverage(benchmark, kind, native, detail)],
            last,
        )
    elif last is None:
        result = producer._live_unavailable(
            parameter,
            day,
            "missing_input",
            "No valid completed benchmark candles.",
            [producer._live_coverage(benchmark, "missing", native, "No valid completed benchmark candles.")],
        )
    elif last < day:
        result = producer._live_unavailable(
            parameter,
            day,
            "stale_input",
            f"Last valid benchmark candle: {last}; need {day} UTC.",
            [
                producer._live_coverage(
                    benchmark, "stale", native, f"Last valid benchmark candle: {last}; need {day} UTC."
                )
            ],
            last,
        )
    else:
        warmup = replay_start - timedelta(days=parameter.crash_window_days)
        bad = producer._live_first_bad_day(native.frames[benchmark], warmup, day)
        if bad is not None:
            result = producer._live_unavailable(
                parameter,
                day,
                "missing_input",
                f"Missing/invalid benchmark candle: {bad}.",
                [
                    producer._live_coverage(
                        benchmark, "missing", native, f"Missing/invalid benchmark candle: {bad}."
                    )
                ],
                day,
            )
        else:
            dependency = producer._live_dependencies(parameter, shortlist, native, day, root)
            result = producer._live_result(parameter, shortlist, native, day, root, dependency)
    return CrashTwapLiveEvaluationResult.model_validate(
        result.model_dump(mode="json")
    ), native.fingerprint_sha256


def activated_crash_candidates(result, day):
    """Select candidate activations independently of the next-open headline."""
    if result.reason_code == "evaluation_error":
        return ()
    benchmark = next((item for item in result.coverage if item.symbol == result.benchmark_symbol), None)
    if benchmark is None or benchmark.status != "complete" or benchmark.last_completed_candle_date != day:
        return ()
    return tuple(
        (event, candidate)
        for event in result.events
        if event.coverage != "unavailable"
        for candidate in event.candidates
        if (
            candidate.activation_date == day
            and candidate.new_candidate_activation
            and candidate.coverage != "unavailable"
        )
    )


class CrashTwap(Family):
    result_type = CrashTwapLiveEvaluationResult
    allow_earlier_unavailable = True

    def scope_options(self, connection, member, day, manifest):
        return {"replay_start_date": date.fromisoformat(manifest["replay_start_date"])}

    def evaluate_scopes(self, request, market, producer):
        for scope in request.scopes:
            fingerprint = None
            try:
                if scope.replay_start_date is None:
                    raise ValueError("Crash TWAP replay start is required")
                result, fingerprint = dated_crash_result(
                    scope.parameter,
                    scope.replay_start_date,
                    scope.day,
                    market.location(scope.source),
                    producer,
                )
            except Exception as exc:
                result = self.result_type(
                    **unavailable_fields(scope, exc),
                    benchmark_symbol=scope.parameter.benchmark_symbol,
                    target_open_date=scope.day + timedelta(days=1),
                    coverage=[],
                    events=[],
                )
            yield StrategyAnswer(
                work_key=scope.work_key, day=scope.day, result=result, input_fingerprint_sha256=fingerprint
            )

    def validate(self, scope, answer):
        observed_day = answer.result.latest_completed_candle_date
        benchmark_coverage = next(
            (item for item in answer.result.coverage if item.symbol == scope.parameter.benchmark_symbol), None
        )
        if (
            scope.replay_start_date is None
            or scope.replay_start_date > scope.day
            or answer.result.benchmark_symbol != scope.parameter.benchmark_symbol
            or answer.result.target_open_date != scope.day + timedelta(days=1)
            or (answer.result.state != "UNAVAILABLE" or answer.result.events)
            and answer.input_fingerprint_sha256 is None
            or answer.result.state != "UNAVAILABLE"
            and (
                benchmark_coverage is None
                or benchmark_coverage.status != "complete"
                or benchmark_coverage.last_completed_candle_date != scope.day
            )
            or answer.source_occurrence_id is not None
        ):
            raise ValueError("Crash TWAP dated scope mismatch")
        if answer.result.state == "UNAVAILABLE":
            if (
                answer.result.reason_code == "stale_input"
                and (observed_day is None or observed_day >= scope.day)
                or answer.result.reason_code != "stale_input"
                and observed_day is not None
                and observed_day < scope.day
            ):
                raise ValueError("Crash TWAP unavailable date/reason mismatch")
        for event in answer.result.events:
            if (
                event.crash_trigger_date < scope.replay_start_date
                or event.crash_trigger_date > scope.day
                or event.denominator_count > scope.parameter.crash_day_volume_top_n
                or event.new_breadth_signal != (event.signal_date == scope.day)
                or event.signal_date is not None
                and event.signal_date
                > min(
                    event.crash_trigger_date + timedelta(days=scope.parameter.retest_window_days),
                    scope.day,
                )
                or event.event_id
                != crash_event_id(
                    scope.parameter.benchmark_symbol,
                    event.crash_trigger_date,
                    scope.parameter.crash_window_days,
                    scope.parameter.crash_threshold,
                )
            ):
                raise ValueError("Crash TWAP parent event identity mismatch")
            for candidate in event.candidates:
                if event.signal_date is None:
                    raise ValueError("Crash TWAP candidate lacks breadth signal")
                activation = max(event.signal_date, candidate.first_retest_date)
                first = activation + timedelta(days=scope.parameter.open_entry_delay_days)
                expected_slices = [
                    first + timedelta(days=i) for i in range(scope.parameter.open_entry_split_days)
                ]
                if (
                    candidate.activation_date != activation
                    or candidate.first_retest_date <= event.crash_trigger_date
                    or candidate.first_retest_date
                    > min(
                        event.crash_trigger_date + timedelta(days=scope.parameter.retest_window_days),
                        scope.day,
                    )
                    or activation
                    > min(
                        event.signal_date + timedelta(days=scope.parameter.post_signal_candidate_window_days),
                        scope.day,
                    )
                    or candidate.new_candidate_activation != (activation == scope.day)
                    or candidate.scheduled_slices != expected_slices
                    or candidate.expected_exit_date
                    != expected_slices[-1] + timedelta(days=scope.parameter.forward_window_days)
                    or candidate.target_open_date
                    != (
                        scope.day + timedelta(days=1)
                        if scope.day + timedelta(days=1) in expected_slices
                        else None
                    )
                    or any(item.open_date > scope.day for item in candidate.observed_slices)
                ):
                    raise ValueError("Crash TWAP candidate schedule mismatch")

    def selected(self, answer):
        return bool(activated_crash_candidates(answer.result, answer.day))

    def captures(self, scope, answer, context):
        # Partial coverage can activate a candidate even while the remaining scope waits.
        status = answer.result
        for event, candidate in activated_crash_candidates(status, answer.day):
            source = symbol_source(scope, candidate.altcoin_symbol)
            saved = PlanInput(
                app_id="crash-twap",
                methodology_version=context.methodology_version,
                parameter=status.parameter.model_dump(mode="json"),
                source_occurrence={
                    "parent_event_id": event.event_id,
                    "candidate_symbol": candidate.altcoin_symbol,
                },
                signal_reference_date=candidate.activation_date,
                source=source,
                buys=tuple(Reference(reference_date=day, phase="open") for day in candidate.scheduled_slices),
                exit=Reference(reference_date=candidate.expected_exit_date, phase="close"),
                provenance={
                    "attempt_id": context.attempt_id,
                    "processed_at": context.processed_at.isoformat(),
                    "manifest_id": context.manifest_id,
                    "activation_revision": context.activation_revision,
                    "membership_id": context.membership_id,
                    "membership_activation_revision": context.membership_activation_revision,
                    "parent_crash_date": event.crash_trigger_date.isoformat(),
                    "breadth_signal_date": event.signal_date.isoformat(),
                    "first_retest_date": candidate.first_retest_date.isoformat(),
                    "replay_start_date": scope.replay_start_date.isoformat(),
                    "input_fingerprint_sha256": answer.input_fingerprint_sha256,
                    "candidate": candidate.model_dump(mode="json"),
                },
            )
            yield Capture(saved, "Crash TWAP candidate scheduled.")
