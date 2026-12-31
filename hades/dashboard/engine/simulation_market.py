"""Read-only candle sessions and dated prices for a single worker request."""

from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .portfolio_accounting import price_input
from .simulation_adapters.intraday import dip_complete_days
from .simulation_contracts import PriceAnswer


def source_location(request, source):
    mapped = request.source_locations.get(source.declared_root, source.declared_root)
    if not Path(mapped).is_absolute():
        raise ValueError("restored source location must be absolute")
    return str(Path(mapped).resolve())


class CandleSession(ExitStack):
    def __init__(self, request):
        super().__init__()
        self.request = request
        self.connections = {}
        self.frames = {}

    def location(self, source):
        return Path(source_location(self.request, source))

    def clear_frames(self):
        self.frames.clear()

    def frame(self, source, end, start=None):
        import lib_candle

        if source.source_timeframe not in ("1d", "5m"):
            raise ValueError("saved source timeframe awaits its native integration")
        identity = (
            source.declared_root,
            source.source_timeframe,
            source.venue,
            source.market_type,
            source.quote_currency,
        )
        if identity not in self.connections:
            db = lib_candle.open_database_for_read(
                source.source_timeframe, data_dir=str(self.location(source))
            )
            self.connections[identity] = self.enter_context(closing(db))
        key = (*identity, source.symbol, end, start)
        if key not in self.frames:
            self.frames[key] = lib_candle.load_raw_candles(
                source.source_timeframe,
                source.symbol,
                start=datetime.combine(start, datetime.min.time()) if start else None,
                end=datetime.combine(end + timedelta(days=1), datetime.min.time()),
                data_dir=str(self.location(source)),
                connection=self.connections[identity],
            )
        return self.frames[key]


def price_answers(request, completed, market, producer):
    import pandas as pd

    for query in request.prices:
        answer = dict(
            key=query.key,
            kind=query.kind,
            basis_revision=query.basis_revision,
            source=query.source,
            evaluation_state="ok",
            reason=None,
        )
        try:
            end = completed if query.kind == "mark" else query.reference_date
            if (
                end is None
                or end > request.assessment_at.astimezone(timezone.utc).date()
                or (end > completed and query.phase != "open")
            ):
                raise ValueError("price reference is not eligible")
            raw = market.frame(
                query.source,
                end,
                query.minimum_date if query.kind == "mark" else query.reference_date,
            )
            usable = []
            if query.source.source_timeframe == "5m":
                if query.phase != "close":
                    raise ValueError("Dip derived-day price requires a close reference")
                for day, _, raw_close in dip_complete_days(raw, end, producer):
                    if (
                        query.kind == "leg"
                        and day != query.reference_date
                        or query.minimum_date
                        and day < query.minimum_date
                    ):
                        continue
                    try:
                        usable.append((day, price_input(raw_close)))
                    except (ValueError, TypeError, ArithmeticError):
                        continue
            else:
                for _, row in raw.iterrows():
                    stamp = pd.Timestamp(row["Open time"])
                    if stamp != stamp.normalize():
                        continue
                    day = stamp.date()
                    if query.kind == "leg" and day != query.reference_date:
                        continue
                    if query.minimum_date and day < query.minimum_date:
                        continue
                    try:
                        price = price_input(row["Open" if query.phase == "open" else "Close"])
                    except (ValueError, TypeError, ArithmeticError):
                        continue
                    usable.append((day, price))
            if usable:
                answer.update(
                    reference_date=usable[-1][0],
                    price_text=usable[-1][1].source_value_text,
                    source_numeric_kind=usable[-1][1].source_numeric_kind,
                )
            else:
                answer["reason"] = "missing_or_invalid_price"
        except Exception as exc:
            answer.update(evaluation_state="error", reason=str(exc)[:3000])
        yield PriceAnswer(**answer)
