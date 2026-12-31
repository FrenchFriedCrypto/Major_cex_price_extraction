"""Parent-side checks on untrusted calculation output before any ledger writes."""

from datetime import timedelta, timezone
from pathlib import Path

from core.intraday_apps import validate_app_parameter
from .contracts import digest
from .portfolio_accounting import Price, price_input
from .portfolio_models import FIVE_MINUTE_APPS, IDENTITIES, MARKETS
from .simulation_adapters import ADAPTERS


def validate_result_scope(request, result, interpreter):
    """Reject output outside the admitted dates, identities and price basis."""
    if (
        result.attempt_id != request.attempt_id
        or result.request_digest != digest(request)
        or Path(result.interpreter).resolve() != Path(interpreter).resolve()
    ):
        raise ValueError("simulation result request/interpreter identity mismatch")
    expected = {s.work_key: s for s in request.scopes}
    if len(result.strategies) != len(expected) or {s.work_key for s in result.strategies} != set(expected):
        raise ValueError("simulation strategy scope mismatch")
    completed = request.assessment_at.astimezone(timezone.utc).date() - timedelta(days=1)
    adapter = ADAPTERS[request.app_id]
    for answer in result.strategies:
        scope = expected[answer.work_key]
        validate_app_parameter(request.app_id, scope.parameter)
        observed_day = answer.result.latest_completed_candle_date
        dated_result = (
            observed_day == scope.day
            or adapter.allow_earlier_unavailable
            and answer.result.state == "UNAVAILABLE"
            and (observed_day is None or observed_day < scope.day)
        )
        if (
            answer.day != scope.day
            or answer.day > completed
            or type(scope.parameter) is not IDENTITIES[request.app_id]
            or type(answer.result) is not adapter.result_type
            or answer.result.parameter != scope.parameter
            or not dated_result
            or scope.source.market_type != MARKETS[request.app_id]
            or scope.source.source_timeframe != ("5m" if request.app_id in FIVE_MINUTE_APPS else "1d")
        ):
            raise ValueError("simulation date/parameter mismatch")
        adapter.validate(scope, answer)
    expected_prices = {(q.kind, q.key): q for q in request.prices}
    if len(result.prices) != len(expected_prices) or {(p.kind, p.key) for p in result.prices} != set(
        expected_prices
    ):
        raise ValueError("simulation price scope mismatch")
    for answer in result.prices:
        query = expected_prices[answer.kind, answer.key]
        if query.source != answer.source or query.basis_revision != answer.basis_revision:
            raise ValueError("simulation price/source/basis mismatch")
        if answer.price_text is None:
            if answer.reference_date is not None or answer.source_numeric_kind is not None:
                raise ValueError("unpriced simulation answer has a reference date")
            continue
        if (
            answer.reference_date is None
            or answer.reference_date > request.assessment_at.astimezone(timezone.utc).date()
            or query.kind == "leg"
            and (
                answer.reference_date != query.reference_date
                or answer.reference_date > completed
                and query.phase != "open"
            )
            or query.kind == "mark"
            and (
                answer.reference_date > completed
                or query.minimum_date is not None
                and answer.reference_date < query.minimum_date
            )
        ):
            raise ValueError("simulation price/source/basis mismatch")
        source_price(answer)


def source_price(answer):
    """Recover the validated source scalar provenance without binary rounding."""
    value = price_input(answer.price_text)
    kind = answer.source_numeric_kind
    if kind == "float":
        if price_input(float(answer.price_text)).source_value_text != answer.price_text:
            raise ValueError("source float text is not canonical")
    elif kind == "integer":
        if price_input(int(answer.price_text)).source_value_text != answer.price_text:
            raise ValueError("source integer text is not canonical")
    elif kind not in ("decimal", "string"):
        raise ValueError("missing source numeric kind")
    return Price(value.value, value.source_value_text, kind)
