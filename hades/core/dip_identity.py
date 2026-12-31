"""Canonical Dip research and publication parameter keys."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any

from .intraday_apps import INTRADAY_ANALYSES


def valid_symbol(symbol: object) -> bool:
    return (isinstance(symbol, str) and 2 <= len(symbol) <= 40
            and symbol.isalnum() and symbol == symbol.upper())


@dataclass(frozen=True, slots=True)
class DipParameterKey:
    symbol: str
    analysis: str
    threshold_fraction: float
    horizon_days: int
    signal_mode: str | None = None
    crossings_only: bool | None = None

    def __post_init__(self) -> None:
        if (not valid_symbol(self.symbol)
            or self.analysis not in INTRADAY_ANALYSES | {"vol-threshold"}
            or type(self.threshold_fraction) not in {int, float}
            or not math.isfinite(self.threshold_fraction)
            or self.threshold_fraction < 0
            or (self.analysis in {"intraday-drop", "intraday-dip-spike-combined"} and self.threshold_fraction >= 1)
            or type(self.horizon_days) is not int or self.horizon_days < 1
            or (self.analysis in INTRADAY_ANALYSES and (self.signal_mode is not None or self.crossings_only is not None))
            or (self.analysis == "vol-threshold" and (self.signal_mode not in {"day-close", "intraday-max"} or type(self.crossings_only) is not bool))):
            raise ValueError("invalid dip parameter identity")

    @property
    def token(self) -> str:
        mode = self.signal_mode or "-"
        crossing = "-" if self.crossings_only is None else str(int(self.crossings_only))
        return f"{self.symbol}|{self.analysis}|{self.threshold_fraction!r}|{self.horizon_days}|{mode}|{crossing}"

    @property
    def label(self) -> str:
        suffix = "" if self.signal_mode is None else f" · {self.signal_mode} · crossings {self.crossings_only}"
        return f"{self.symbol} · {self.analysis} · {self.threshold_fraction:g} · H{self.horizon_days}d{suffix}"

    @classmethod
    def parse(cls, token: str) -> "DipParameterKey":
        try:
            symbol, analysis, threshold, horizon, mode, crossing = token.split("|")
            if crossing not in {"-", "0", "1"}:
                raise ValueError
            return cls(symbol, analysis, float(threshold), int(horizon),
                       None if mode == "-" else mode,
                       None if crossing == "-" else crossing == "1")
        except (AttributeError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError("invalid dip parameter identity") from exc

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "DipParameterKey":
        return cls(row["symbol"], row["analysis"], row["threshold_fraction"],
                   row["horizon_days"], row["signal_mode"], row["crossings_only"])
