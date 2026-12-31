#!/usr/bin/env python3
"""Measure altcoin ATR and close-price changes after BTC ATR highs.

An event is a completed BTCUSDT candle whose raw ATR ranks among the configured
top count of the latest completed ATR readings, including itself. Ties at the
cutoff qualify. The companion 06a_btc_alt_atr_bottom.py ranks from lowest
ATR instead, with a distinct methodology and artifact. The 06b and 06c
short counterparts reuse the respective trigger and holding periods, but
enter with sell, exit with buy, and measure adverse excursion from highs.
For each horizon
independently, select the first qualifying event, then ignore events until
that horizon's interval ends.
An event exactly at the previous horizon's end is eligible. This selection
uses BTC timestamps alone, before examining any altcoin data. Indicators use
the same pandas Wilder-style EWM convention as 22_prediction_atr_adx.py and
reset after a missing bar.

Usage:
    python "regime research/hades/06_btc_alt_atr.py" sweep
    python "regime research/hades/06_btc_alt_atr.py" --symbols ETHUSDT,SOLUSDT
    python "regime research/hades/06_btc_alt_atr.py" sweep --top-count 5 --lookback 360
    python "regime research/hades/06_btc_alt_atr.py" list-parameters --artifact <duckdb>
    python "regime research/hades/06_btc_alt_atr.py" shortlist --artifact <duckdb> --parameter-id <id> --output <manifest.json>
    python "regime research/hades/06_btc_alt_atr.py" live --shortlist <manifest.json> --output <snapshot.json>

The default sweep publishes one complete DuckDB and compact JSON companion,
retaining only pooled strategies with at least 100 closed trades. Per-combination CSV exports require
--legacy-csv. Shortlist and live modes are standalone research indicators;
they do not register or activate anything in Hades or place orders.
The final strategy table ranks the published pooled parameter sets by mean
completed close-price return across the eligible altcoin trades, with their
median returns. Symbol-level evidence remains available for diagnostics.

The events CSV shows every qualifying BTC candle and which horizon schedules
selected it. The long-form detail CSV.gz contains one row per selected horizon
signal and coin with an entry close, raw ATR in quote-price units, ATR as a
percentage of that coin's close, and the exact timestamp-matched future ATR.
It also includes close_t0, close_future, and close_pct_change, calculated as
100 * (close_future / close_t0 - 1). ATR fields remain blank during warmup.
The per-coin, per-horizon summary counts missing entry and future observations.
Event percentage changes with an entry ATR at or below the numerical floor are left
undefined and counted separately. The first terminal table compares altcoin and
BTC ATR percentages and shows the median valid altcoin event change and the
change in mean altcoin ATR percentage across paired observations.
The second table shows alt_close and btc_close side by side:
the arithmetic means of valid close-price percentage changes for each
horizon, with equal weight per coin/signal pair for altcoins and per signal for
BTC. event_freq counts the valid BTC observations. ATR coverage is the
percentage of valid signal-day ATR readings with a valid horizon-day ATR.
The per-coin summary records their mean and available/missing counts.
Exact endpoint closes are required;
missing closes are never filled, and close changes do not require valid ATR.
The study loads the distinct symbol union across all batches and snapshots,
but measures an altcoin only if it belongs to the batch whose inclusive
real_start_date/real_end_date contains the BTC trigger date. Exits and ATR
warmup may extend outside that batch. lib_candle.list_symbols checks that the
selected symbols have candles in the configured timeframe's DuckDB store.
The default is the repository's crypto batches.db regardless of
main.py:DATA_SOURCE; --batches-db accepts another crypto batch database.
The optional --symbols argument restricts the run to a subset of the batch
symbols. Missing batch data or missing selected candle histories stop the run.
BTCUSDT supplies the trigger independently of batch membership and is excluded
as an altcoin. The terminal also shows BTCUSDT's own ATR percentage summary
using the same signals. Batch membership filters altcoin observations only;
it does not limit candle histories or change the global BTC schedules.
"""

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from itertools import product
from pathlib import Path
from time import perf_counter
from typing import Annotated, Literal, Self
from uuid import uuid4

import duckdb
import numpy as np
import pandas as pd
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


RESEARCH_DIR = Path(__file__).resolve().parent
ROOT = RESEARCH_DIR.parent
for import_root in (ROOT.parent, ROOT, RESEARCH_DIR):
    if str(import_root) not in sys.path:
        sys.path.insert(0, str(import_root))

from lib_candle import (  # noqa: E402
    DEFAULT_DATA_DIR,
    CandleStoreError,
    db_path_for_interval,
    list_symbols,
    load_raw_candles,
    normalize_symbol,
    open_database_for_read,
)
from source_profile import resolve_profile  # noqa: E402
from core.mae_metrics import CandleHighs, CandleLows  # noqa: E402
from core.parameter_preview import print_top_pooled_sets  # noqa: E402
from core.research_trade_output import (  # noqa: E402
    EMPTY_METRICS, METRIC_COLUMNS, TRADE_COLUMNS, close_trade, file_sha256,
    populate_metrics, publication_lock, validate_metrics, validate_trades, write_json_atomic,
)

APP_ID = "btc-atr-alt"
METHODOLOGY_VERSION = "btc-atr-alt.raw-atr-rank-independent-horizons.v1"
BOTTOM_METHODOLOGY_VERSION = "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.v1"
SHORT_METHODOLOGY_VERSION = "btc-atr-alt.raw-atr-rank-independent-horizons.short.v1"
BOTTOM_SHORT_METHODOLOGY_VERSION = "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.short.v1"
RankTail = Literal["top", "bottom"]
PositionSide = Literal["long", "short"]
MethodologyVersion = Literal[
    "btc-atr-alt.raw-atr-rank-independent-horizons.v1",
    "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.v1",
    "btc-atr-alt.raw-atr-rank-independent-horizons.short.v1",
    "btc-atr-alt.raw-atr-bottom-rank-independent-horizons.short.v1",
]
METHODOLOGIES = {
    ("top", "long"): METHODOLOGY_VERSION,
    ("bottom", "long"): BOTTOM_METHODOLOGY_VERSION,
    ("top", "short"): SHORT_METHODOLOGY_VERSION,
    ("bottom", "short"): BOTTOM_SHORT_METHODOLOGY_VERSION,
}
METHODOLOGY_SETTINGS = {method: settings for settings, method in METHODOLOGIES.items()}


def methodology_for_tail(rank_tail: RankTail, position_side: PositionSide = "long") -> MethodologyVersion:
    if rank_tail not in ("top", "bottom"):
        raise ValueError("rank_tail must be 'top' or 'bottom'")
    if position_side not in ("long", "short"):
        raise ValueError("position_side must be 'long' or 'short'")
    return METHODOLOGIES[rank_tail, position_side]


def strategy_for_methodology(methodology: MethodologyVersion) -> str:
    rank_tail, position_side = METHODOLOGY_SETTINGS[methodology]
    return "btc_atr_alt" + ("_bottom" if rank_tail == "bottom" else "") + ("_short" if position_side == "short" else "")


STORAGE_SCHEMA_VERSION = 4
SOURCE_KIND = "binance-usdt-m-futures"
BENCHMARK = "BTCUSDT"
TIMEFRAME = "1d"
PERIOD = 5
# Defaults for single-combination calls; the CLI runs the grid below.
LOOKBACK = 360
TOP_COUNT = 5
GRID_TOP_COUNTS = (3, 10, 15, 20)
GRID_LOOKBACKS = (90, 180, 360)
HORIZONS = (30, 60, 90)
BAR_LENGTH = pd.Timedelta(24, unit="h")
MIN_ENTRY_ATR_PCT = 1e-8  # Percentage points; excludes EWM residue after flat prices.
MINIMUM_CLOSED_TRADES = 100  # Applied to pooled altcoin trades, not each symbol.
DEFAULT_OUTPUT_DIR = ROOT / "output"
RESEARCH_PROFILE = resolve_profile("crypto")
DEFAULT_BATCHES_DB = RESEARCH_PROFILE.batch_db


# Parameter identities, shortlist manifests and live signal contracts

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
PositiveInt = Annotated[int, Field(strict=True, ge=1)]
Count = Annotated[int, Field(strict=True, ge=0)]
Symbol = Annotated[str, Field(pattern=r"^[^\W_]+$", min_length=2, max_length=40)]
State = Literal["BUY", "NO BUY", "SELL", "NO SELL", "UNAVAILABLE"]
Reason = Literal["triggered", "not_triggered", "overlap_suppressed", "stale_input", "missing_input", "evaluation_error"]


def entry_states(position_side: PositionSide) -> tuple[State, State]:
    return ("SELL", "NO SELL") if position_side == "short" else ("BUY", "NO BUY")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def latest_completed_day(at: datetime) -> date:
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("A timezone-aware UTC cutoff is required")
    return at.astimezone(timezone.utc).date() - timedelta(days=1)


def canonical_sha256(value: object) -> str:
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def universe_digest(symbols: tuple[str, ...]) -> str:
    return canonical_sha256([APP_ID, "universe", sorted(symbols)])


def trigger_digest(period: int, top_count: int, lookback: int, replay_anchor: date,
                   methodology: MethodologyVersion = METHODOLOGY_VERSION) -> str:
    return canonical_sha256([APP_ID, methodology, SOURCE_KIND, TIMEFRAME,
                             BENCHMARK, period, top_count, lookback, replay_anchor.isoformat()])


def parameter_digest(trigger_id: str, horizon: int, universe_id: str) -> str:
    return canonical_sha256([APP_ID, "parameter", trigger_id, horizon, universe_id])


def event_digest(trigger_id: str, day: date) -> str:
    return canonical_sha256([APP_ID, "event", trigger_id, day.isoformat()])


def observation_digest(parameter_id: str, event_id: str, symbol: str) -> str:
    return canonical_sha256([APP_ID, "observation", parameter_id, event_id, symbol])


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False, strict=True)


class ParameterIdentity(Contract):
    parameter_id: Sha256
    trigger_id: Sha256
    benchmark_symbol: Literal["BTCUSDT"] = BENCHMARK
    source_kind: Literal["binance-usdt-m-futures"] = SOURCE_KIND
    timeframe: Literal["1d"] = TIMEFRAME
    methodology_version: MethodologyVersion = METHODOLOGY_VERSION
    atr_period: PositiveInt
    top_count: PositiveInt
    lookback_bars: PositiveInt
    horizon_bars: PositiveInt
    universe_id: Sha256
    replay_anchor: date

    @classmethod
    def create(cls, *, period: int, top_count: int, lookback: int, horizon: int,
               universe_id: str, replay_anchor: date, rank_tail: RankTail = "top",
               position_side: PositionSide = "long") -> Self:
        methodology = methodology_for_tail(rank_tail, position_side)
        trigger_id = trigger_digest(period, top_count, lookback, replay_anchor, methodology)
        return cls(parameter_id=parameter_digest(trigger_id, horizon, universe_id),
                   methodology_version=methodology,
                   trigger_id=trigger_id, atr_period=period, top_count=top_count,
                   lookback_bars=lookback, horizon_bars=horizon, universe_id=universe_id,
                   replay_anchor=replay_anchor)

    @property
    def rank_tail(self) -> RankTail:
        return METHODOLOGY_SETTINGS[self.methodology_version][0]

    @property
    def position_side(self) -> PositionSide:
        return METHODOLOGY_SETTINGS[self.methodology_version][1]

    @model_validator(mode="after")
    def validate_identity(self) -> Self:
        if self.top_count > self.lookback_bars:
            raise ValueError("top_count must not exceed lookback_bars")
        if self.trigger_id != trigger_digest(self.atr_period, self.top_count, self.lookback_bars, self.replay_anchor, self.methodology_version):
            raise ValueError("trigger_id does not match its canonical fields")
        if self.parameter_id != parameter_digest(self.trigger_id, self.horizon_bars, self.universe_id):
            raise ValueError("parameter_id does not match its canonical fields")
        return self


class ArtifactProvenance(Contract):
    artifact_path: Annotated[str, Field(min_length=1)]
    artifact_sha256: Sha256
    sweep_id: Sha256
    artifact_schema_version: Literal[1, 2, 3, 4] = STORAGE_SCHEMA_VERSION
    generated_at: AwareDatetime
    candle_cutoff_date: date

    @model_validator(mode="after")
    def validate_cutoff(self) -> Self:
        if not Path(self.artifact_path).is_absolute() or self.generated_at.utcoffset() != timedelta(0):
            raise ValueError("Artifact provenance needs an absolute path and a UTC generation time")
        if self.candle_cutoff_date > latest_completed_day(self.generated_at):
            raise ValueError("Artifact cutoff must be a completed UTC day")
        return self


class PublishedShortlist(Contract):
    schema_version: Literal[1] = 1
    app_id: Literal["btc-atr-alt"] = APP_ID
    methodology_version: MethodologyVersion = METHODOLOGY_VERSION
    shortlist_version: Sha256
    created_at: AwareDatetime
    source_artifact: ArtifactProvenance
    benchmark_symbol: Literal["BTCUSDT"] = BENCHMARK
    source_kind: Literal["binance-usdt-m-futures"] = SOURCE_KIND
    timeframe: Literal["1d"] = TIMEFRAME
    replay_anchor: date
    altcoins: Annotated[tuple[Symbol, ...], Field(min_length=1)]
    universe_id: Sha256
    parameters: Annotated[tuple[ParameterIdentity, ...], Field(min_length=1)]

    @classmethod
    def publish(cls, *, created_at: datetime, source_artifact: ArtifactProvenance,
                replay_anchor: date, altcoins: tuple[str, ...],
                parameters: tuple[ParameterIdentity, ...]) -> Self:
        methodology = parameters[0].methodology_version if parameters else METHODOLOGY_VERSION
        fields = dict(schema_version=1, app_id=APP_ID, methodology_version=methodology,
                      created_at=created_at, source_artifact=source_artifact,
                      benchmark_symbol=BENCHMARK, source_kind=SOURCE_KIND, timeframe=TIMEFRAME,
                      replay_anchor=replay_anchor, altcoins=tuple(sorted(altcoins)),
                      universe_id=universe_digest(altcoins),
                      parameters=tuple(sorted(parameters, key=lambda item: item.parameter_id)))
        draft = cls.model_construct(**fields)
        version = canonical_sha256(draft.model_dump(mode="json", exclude={"shortlist_version"}))
        return cls(shortlist_version=version, **fields)

    @model_validator(mode="after")
    def validate_publication(self) -> Self:
        if self.created_at.utcoffset() != timedelta(0) or self.created_at < self.source_artifact.generated_at:
            raise ValueError("Shortlist cannot predate its artifact")
        if self.replay_anchor > self.source_artifact.candle_cutoff_date:
            raise ValueError("Replay anchor is after artifact cutoff")
        if (self.altcoins != tuple(sorted(set(self.altcoins))) or BENCHMARK in self.altcoins
                or any(symbol != symbol.upper() for symbol in self.altcoins)):
            raise ValueError("Shortlist altcoins must be unique, sorted, canonical and exclude BTC")
        if self.universe_id != universe_digest(self.altcoins):
            raise ValueError("Shortlist universe digest is invalid")
        keys = tuple(item.parameter_id for item in self.parameters)
        if keys != tuple(sorted(set(keys))):
            raise ValueError("Shortlist parameters must be unique and canonically sorted")
        if any(item.universe_id != self.universe_id or item.replay_anchor != self.replay_anchor
               or item.methodology_version != self.methodology_version for item in self.parameters):
            raise ValueError("Parameter universe, replay anchor or methodology differs from shortlist")
        if self.shortlist_version != canonical_sha256(self.model_dump(mode="json", exclude={"shortlist_version"})):
            raise ValueError("Shortlist version does not match immutable contents")
        return self


class SourceCoverage(Contract):
    source_path: str
    first_completed_date: date | None = None
    last_completed_date: date | None = None
    valid_candle_count: Count = 0
    missing_day_count: Count = 0
    anchor_present: bool = False
    status: Literal["complete", "stale", "missing", "error"]

    @model_validator(mode="after")
    def validate_dates(self) -> Self:
        if self.valid_candle_count:
            if self.first_completed_date is None or self.last_completed_date is None:
                raise ValueError("Observed candles require date bounds")
            if self.first_completed_date > self.last_completed_date:
                raise ValueError("Coverage date bounds are reversed")
            if self.missing_day_count != (self.last_completed_date - self.first_completed_date).days + 1 - self.valid_candle_count:
                raise ValueError("Coverage candle and missing-day counts disagree")
        elif self.first_completed_date is not None or self.last_completed_date is not None or self.anchor_present:
            raise ValueError("Empty coverage cannot have candle bounds or an anchor")
        return self


class SignalEvidence(Contract):
    raw_atr: float | None = None
    atr_pct: float | None = None
    rank: PositiveInt | None = None
    valid_lookback_readings: Count = 0
    lookback_start_date: date | None = None
    lookback_end_date: date | None = None
    candidate: bool | None = None
    selected: bool | None = None
    last_selected_event_id: Sha256 | None = None
    last_selected_date: date | None = None
    blocking_event_id: Sha256 | None = None
    blocking_date: date | None = None
    next_eligible_date: date | None = None
    active_window: bool | None = None
    horizon_end_date: date | None = None


class LiveEvaluationResult(Contract):
    parameter: ParameterIdentity
    latest_completed_candle_date: date | None = None
    state: State
    reason_code: Reason
    reason: Annotated[str, Field(min_length=1)]
    evidence: SignalEvidence = Field(default_factory=SignalEvidence)

    @model_validator(mode="after")
    def validate_result(self) -> Self:
        enter, no_entry = entry_states(self.parameter.position_side)
        allowed = {enter: {"triggered"}, no_entry: {"not_triggered", "overlap_suppressed"},
                   "UNAVAILABLE": {"stale_input", "missing_input", "evaluation_error"}}
        if self.reason_code not in allowed.get(self.state, set()):
            raise ValueError("Live state and reason code disagree")
        e, p, day = self.evidence, self.parameter, self.latest_completed_candle_date
        if (e.raw_atr is None) != (e.atr_pct is None) or any(v is not None and v < 0 for v in (e.raw_atr, e.atr_pct)):
            raise ValueError("Invalid raw/normalized ATR evidence")
        if e.lookback_end_date is not None:
            if (day is None or e.lookback_end_date != day
                    or e.lookback_start_date != day - timedelta(days=p.lookback_bars - 1)):
                raise ValueError("Lookback evidence must end on the observed candle")
        elif e.lookback_start_date is not None or e.valid_lookback_readings or e.rank is not None:
            raise ValueError("Lookback evidence requires date bounds")
        if e.valid_lookback_readings > p.lookback_bars or (e.rank is not None and e.rank > p.lookback_bars):
            raise ValueError("Rank evidence exceeds the parameter lookback")
        if self.state != "UNAVAILABLE":
            if (day is None or e.rank is None or e.raw_atr is None or e.atr_pct is None
                    or e.valid_lookback_readings != p.lookback_bars
                    or e.lookback_end_date != day
                    or e.lookback_start_date != day - timedelta(days=p.lookback_bars - 1)):
                raise ValueError("An evaluated decision needs full current rank evidence")
            qualifies = e.raw_atr > 0 and e.rank <= p.top_count
            if e.candidate != qualifies or e.selected != (self.state == enter):
                raise ValueError("Candidate or selection evidence disagrees with state")
            if (qualifies and self.state == no_entry) != (self.reason_code == "overlap_suppressed"):
                raise ValueError("Suppression reason disagrees with candidate evidence")
        elif e.selected is not None or e.candidate is not None:
            raise ValueError("Unavailable decision cannot claim a current candidate or selection")
        if e.last_selected_date is not None:
            end = e.last_selected_date + timedelta(days=p.horizon_bars)
            if (day is None or e.last_selected_date > day or e.last_selected_date < p.replay_anchor
                    or e.last_selected_event_id != event_digest(p.trigger_id, e.last_selected_date)
                    or e.next_eligible_date != end or e.horizon_end_date != end
                    or e.active_window != (day < end)):
                raise ValueError("Last-selected/active-window evidence is inconsistent")
        elif any(value is not None for value in (e.last_selected_event_id, e.next_eligible_date, e.horizon_end_date)) or e.active_window is True:
            raise ValueError("Last-selected identity is missing its date")
        if self.state == enter and e.last_selected_date != day:
            raise ValueError("A new selection must occur on the evaluated day")
        if self.reason_code == "overlap_suppressed":
            if (e.blocking_date is None or day is None or not e.blocking_date < day
                    or e.blocking_date != e.last_selected_date or not e.active_window
                    or e.blocking_event_id != event_digest(p.trigger_id, e.blocking_date)):
                raise ValueError("Suppression requires a prior blocking event inside its window")
        elif e.blocking_date is not None or e.blocking_event_id is not None:
            raise ValueError("Only suppressed candidates have a blocking event")
        return self


class LiveRequest(Contract):
    request_id: Annotated[str, Field(min_length=1, max_length=160)]
    app_id: Literal["btc-atr-alt"] = APP_ID
    shortlist_version: Sha256
    requested_at: AwareDatetime


class LiveSnapshot(Contract):
    schema_version: Literal[1] = 1
    app_id: Literal["btc-atr-alt"] = APP_ID
    methodology_version: MethodologyVersion = METHODOLOGY_VERSION
    run_id: Annotated[str, Field(min_length=1)]
    request: LiveRequest
    shortlist: PublishedShortlist
    calculated_at: AwareDatetime
    cutoff_date: date
    source_kind: Literal["binance-usdt-m-futures"] = SOURCE_KIND
    input_fingerprint_sha256: Sha256 | None = None
    coverage: SourceCoverage
    completion_status: Literal["complete", "partial", "failed"]
    unavailable_count: Count
    results: Annotated[tuple[LiveEvaluationResult, ...], Field(min_length=1)]

    @model_validator(mode="after")
    def validate_snapshot(self) -> Self:
        if (self.methodology_version != self.shortlist.methodology_version
                or self.request.shortlist_version != self.shortlist.shortlist_version
                or self.request.requested_at < self.shortlist.created_at
                or self.calculated_at < self.request.requested_at
                or self.calculated_at.utcoffset() != timedelta(0)
                or self.request.requested_at.utcoffset() != timedelta(0)):
            raise ValueError("Request, shortlist or snapshot timestamps/versions disagree")
        if (self.cutoff_date != latest_completed_day(self.request.requested_at)
                or self.cutoff_date != latest_completed_day(self.calculated_at)):
            raise ValueError("UTC completed-day cutoff changed during evaluation")
        if tuple(item.parameter for item in self.results) != self.shortlist.parameters:
            raise ValueError("Snapshot must contain each exact shortlisted identity once in canonical order")
        if self.coverage.last_completed_date is not None and self.coverage.last_completed_date > self.cutoff_date:
            raise ValueError("Source coverage references future input")
        if self.coverage.valid_candle_count and self.input_fingerprint_sha256 is None:
            raise ValueError("Observed source input needs a fingerprint")
        if self.coverage.anchor_present != (self.coverage.first_completed_date == self.shortlist.replay_anchor):
            raise ValueError("Coverage replay anchor differs from the manifest")
        if self.coverage.status == "complete" and (self.coverage.last_completed_date != self.cutoff_date or not self.coverage.anchor_present):
            raise ValueError("Complete coverage requires the anchor and current completed candle")
        if self.coverage.status == "stale" and (self.coverage.last_completed_date is None or self.coverage.last_completed_date >= self.cutoff_date):
            raise ValueError("Stale coverage requires an older completed candle")
        for item in self.results:
            day = item.latest_completed_candle_date
            if day is not None and day > self.cutoff_date:
                raise ValueError("Live result references a future candle")
            if item.state != "UNAVAILABLE" and (day != self.cutoff_date or self.coverage.status != "complete"
                                               or not self.coverage.anchor_present):
                raise ValueError("Available decision needs a fresh completed candle and replay anchor")
            if item.reason_code == "stale_input" and (day is None or day >= self.cutoff_date):
                raise ValueError("Stale result requires an older candle")
            if item.reason_code != "evaluation_error" and day != self.coverage.last_completed_date:
                raise ValueError("Result candle date differs from BTC dependency coverage")
        errors = sum(item.reason_code == "evaluation_error" for item in self.results)
        status = "failed" if errors == len(self.results) else "partial" if errors else "complete"
        if self.completion_status != status or self.unavailable_count != sum(item.state == "UNAVAILABLE" for item in self.results):
            raise ValueError("Snapshot status or unavailable count disagrees with results")
        return self


def load_shortlist(path: Path) -> PublishedShortlist:
    if path.name.lower() == "active.json":
        raise ValueError("Use an immutable shortlist manifest, not active.json")
    return PublishedShortlist.model_validate_json(path.read_bytes())


# DuckDB schema, artifact validation and publication

ARTIFACT_NAME = "btc_atr_alt_parameter_sweep.duckdb"
BOTTOM_ARTIFACT_NAME = "btc_atr_alt_bottom_parameter_sweep.duckdb"
SHORT_ARTIFACT_NAME = "btc_atr_alt_short_parameter_sweep.duckdb"
BOTTOM_SHORT_ARTIFACT_NAME = "btc_atr_alt_bottom_short_parameter_sweep.duckdb"

IDENTITY_COLUMNS = {
    "parameter_id": "VARCHAR NOT NULL", "trigger_id": "VARCHAR NOT NULL",
    "benchmark_symbol": "VARCHAR NOT NULL", "source_kind": "VARCHAR NOT NULL",
    "timeframe": "VARCHAR NOT NULL", "methodology_version": "VARCHAR NOT NULL",
    "atr_period": "INTEGER NOT NULL", "top_count": "INTEGER NOT NULL",
    "lookback_bars": "INTEGER NOT NULL", "horizon_bars": "INTEGER NOT NULL",
    "universe_id": "VARCHAR NOT NULL", "replay_anchor": "DATE NOT NULL",
}
SYMBOL_COUNT_COLUMNS = (
    "btc_candidate_events", "scheduled_signals", "baseline_available", "baseline_missing",
    "paired_available", "change_excluded_near_zero", "future_missing_from_baseline",
)
SYMBOL_ATR_COLUMNS = (
    "mean_atr_t0", "median_atr_t0", "mean_atr_future", "median_atr_future",
    "mean_atr_pct_t0", "mean_atr_pct_future", "mean_atr_pct_change", "median_atr_pct_change",
)
LEGACY_SUMMARY_COLUMNS = (
    "symbol", "horizon_bars", *SYMBOL_COUNT_COLUMNS, *SYMBOL_ATR_COLUMNS,
    "close_change_available", "close_change_missing", "mean_close_pct_change",
)
LEGACY_DETAIL_COLUMNS = (
    "symbol", "horizon_bars", "btc_open_time_utc", "btc_close_time_utc", "btc_atr",
    "future_open_time_utc", "atr_t0", "atr_pct_t0", "atr_future", "atr_pct_future",
    "atr_pct_change", "close_t0", "close_future", "close_pct_change",
)
OBSERVATION_METRICS = (
    "atr_t0", "atr_pct_t0", "atr_future", "atr_pct_future", "atr_pct_change",
    "close_t0", "close_future", "close_pct_change",
)
PARAMETER_COUNT_COLUMNS = (
    "ranked_day_count", "candidate_count", "selected_event_count", "event_freq", "alt_close_count",
    "base_freq", "paired", "near_zero_excluded", "btc_base_freq", "btc_paired", "btc_near_zero_excluded",
)
PARAMETER_METRICS = (
    "btc_entry_atr_pct", "btc_future_atr_pct", "alt_entry_atr_pct", "alt_future_atr_pct",
    "median_change_pct", "aggregate_change_pct", "coverage_pct", "btc_coverage_pct", "alt_close", "btc_close",
)

# Explicit column types and logical primary keys; no inference from an empty DataFrame.
SCHEMAS_V1 = {
    "sweep_metadata": ({
        "app_id": "VARCHAR NOT NULL", "storage_schema_version": "INTEGER NOT NULL",
        "methodology_version": "VARCHAR NOT NULL", "sweep_id": "VARCHAR NOT NULL",
        "generated_at_utc": "TIMESTAMPTZ NOT NULL", "candle_cutoff_date": "DATE NOT NULL",
        "source_kind": "VARCHAR NOT NULL", "timeframe": "VARCHAR NOT NULL",
        "candle_path": "VARCHAR NOT NULL", "batches_db_path": "VARCHAR NOT NULL",
        "input_fingerprint_sha256": "VARCHAR NOT NULL", "replay_anchor": "DATE NOT NULL",
        "universe_id": "VARCHAR NOT NULL", "requested_grid_json": "JSON NOT NULL",
        "evaluated_grid_json": "JSON NOT NULL", "algorithm_rule": "VARCHAR NOT NULL",
        "overlap_rule": "VARCHAR NOT NULL", "completion_status": "VARCHAR NOT NULL",
        "parameter_count": "BIGINT NOT NULL", "evaluated_parameter_count": "BIGINT NOT NULL",
        "zero_event_parameter_count": "BIGINT NOT NULL", "failed_parameter_count": "BIGINT NOT NULL",
        "symbol_count": "BIGINT NOT NULL", "table_counts_json": "JSON NOT NULL",
    }, "sweep_id"),
    "universe_symbols": ({"universe_id": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL",
                          "role": "VARCHAR NOT NULL"}, "symbol"),
    "symbol_coverage": ({
        "symbol": "VARCHAR NOT NULL", "first_completed_date": "DATE NOT NULL",
        "last_completed_date": "DATE NOT NULL", "valid_candle_count": "BIGINT NOT NULL",
        "missing_day_count": "BIGINT NOT NULL", "gap_count": "BIGINT NOT NULL",
        "atr_available_count": "BIGINT NOT NULL", "current_atr_available": "BOOLEAN NOT NULL",
        "load_status": "VARCHAR NOT NULL", "reason": "VARCHAR NOT NULL",
        "input_fingerprint_sha256": "VARCHAR NOT NULL",
    }, "symbol"),
    "parameter_results": ({
        **IDENTITY_COLUMNS, **{name: "BIGINT NOT NULL" for name in PARAMETER_COUNT_COLUMNS},
        **{name: "DOUBLE" for name in PARAMETER_METRICS},
        "first_selected_date": "DATE", "last_selected_date": "DATE", "status": "VARCHAR NOT NULL",
    }, "parameter_id"),
    "symbol_results": ({
        "parameter_id": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL", "role": "VARCHAR NOT NULL",
        "horizon_bars": "INTEGER NOT NULL",
        **{name: "BIGINT NOT NULL" for name in SYMBOL_COUNT_COLUMNS},
        **{name: "DOUBLE" for name in SYMBOL_ATR_COLUMNS},
        "close_change_available": "BIGINT NOT NULL", "close_change_missing": "BIGINT NOT NULL",
        "mean_close_pct_change": "DOUBLE",
    }, "parameter_id, symbol"),
    "btc_candidates": ({
        "candidate_event_id": "VARCHAR NOT NULL", "trigger_id": "VARCHAR NOT NULL",
        "atr_period": "INTEGER NOT NULL", "top_count": "INTEGER NOT NULL", "lookback_bars": "INTEGER NOT NULL",
        "btc_open_time_utc": "TIMESTAMP NOT NULL", "btc_close_time_utc": "TIMESTAMP NOT NULL",
        "btc_atr": "DOUBLE NOT NULL", "atr_rank": "INTEGER NOT NULL",
        "lookback_start_date": "DATE NOT NULL", "lookback_end_date": "DATE NOT NULL",
        "valid_lookback_readings": "INTEGER NOT NULL",
    }, "candidate_event_id"),
    "selection_decisions": ({
        "parameter_id": "VARCHAR NOT NULL", "candidate_event_id": "VARCHAR NOT NULL",
        "selected": "BOOLEAN NOT NULL", "status": "VARCHAR NOT NULL",
        "blocking_event_id": "VARCHAR", "blocking_date": "DATE", "next_eligible_date": "DATE NOT NULL",
        "expected_horizon_date": "DATE NOT NULL",
    }, "parameter_id, candidate_event_id"),
    "event_observations": ({
        "observation_id": "VARCHAR NOT NULL", "parameter_id": "VARCHAR NOT NULL",
        "candidate_event_id": "VARCHAR NOT NULL", "symbol": "VARCHAR NOT NULL", "role": "VARCHAR NOT NULL",
        "horizon_bars": "INTEGER NOT NULL", "btc_open_time_utc": "TIMESTAMP NOT NULL",
        "btc_close_time_utc": "TIMESTAMP NOT NULL", "btc_atr": "DOUBLE NOT NULL",
        "future_open_time_utc": "TIMESTAMP NOT NULL",
        **{name: "DOUBLE" for name in OBSERVATION_METRICS},
        "entry_status": "VARCHAR NOT NULL", "future_status": "VARCHAR NOT NULL",
        "entry_atr_status": "VARCHAR NOT NULL", "future_atr_status": "VARCHAR NOT NULL",
        "atr_change_status": "VARCHAR NOT NULL", "atr_pair_valid": "BOOLEAN NOT NULL",
        "near_zero_excluded": "BOOLEAN NOT NULL", "close_pair_valid": "BOOLEAN NOT NULL",
    }, "observation_id"),
}

SCHEMAS_V2 = {
    **SCHEMAS_V1,
    "parameter_results": ({**SCHEMAS_V1["parameter_results"][0], **METRIC_COLUMNS}, "parameter_id"),
    "symbol_results": ({**SCHEMAS_V1["symbol_results"][0], **METRIC_COLUMNS}, "parameter_id, symbol"),
    "parameter_trades": (TRADE_COLUMNS, "trade_id"),
}

SCHEMAS_V3 = {
    **SCHEMAS_V2,
    "batch_memberships": ({"batch_id": "BIGINT NOT NULL", "symbol": "VARCHAR NOT NULL",
                           "real_start_date": "DATE NOT NULL", "real_end_date": "DATE NOT NULL"},
                          "batch_id, symbol"),
}

SCHEMAS = {
    **SCHEMAS_V3,
    "sweep_metadata": ({**SCHEMAS_V3["sweep_metadata"][0],
                        "minimum_closed_trades": "BIGINT NOT NULL",
                        "generated_parameter_count": "BIGINT NOT NULL",
                        "discarded_parameter_count": "BIGINT NOT NULL"}, "sweep_id"),
}


def rows_as_dicts(cursor) -> list[dict]:
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def json_value(value):
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"Not JSON serializable: {type(value).__name__}")


def json_compatible(value):
    return json.loads(json.dumps(value, default=json_value, allow_nan=False))


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(f"Invalid BTC ATR research artifact: {message}")


def _same(actual, expected) -> bool:
    if actual is None or expected is None:
        return actual is None and expected is None
    if isinstance(expected, float) or isinstance(actual, float):
        return math.isfinite(actual) and math.isfinite(expected) and math.isclose(actual, expected, rel_tol=1e-10, abs_tol=1e-10)
    return actual == expected


@dataclass(frozen=True)
class ResearchArtifact:
    path: Path
    metadata: dict
    parameters: tuple[ParameterIdentity, ...]
    parameter_rows: list[dict]
    altcoins: tuple[str, ...]


def sweep_input_fingerprint(coverage, memberships=None) -> str:
    candle_hashes = sorted((r["symbol"], r["input_fingerprint_sha256"]) for r in coverage)
    if memberships is None:  # Schema 1/2 used the entire undated symbol union.
        return canonical_sha256(candle_hashes)
    dated_members = sorted((r["batch_id"], r["symbol"], r["real_start_date"].isoformat(),
                            r["real_end_date"].isoformat()) for r in memberships)
    return canonical_sha256([candle_hashes, dated_members])


def _validate_memberships(memberships, altcoins) -> None:
    _expect({r["symbol"] for r in memberships} == set(altcoins), "batch membership universe mismatch")
    intervals = {}
    for r in memberships:
        bounds = (r["real_start_date"], r["real_end_date"])
        _expect(bounds[0] <= bounds[1], "invalid batch date range")
        _expect(intervals.setdefault(r["batch_id"], bounds) == bounds, "inconsistent batch date ranges")
    previous_end = None
    for start, end in sorted(intervals.values()):
        _expect(previous_end is None or start > previous_end, "overlapping batch date ranges")
        previous_end = end


def _reconcile_metrics(connection, parameters: list[dict], universe: list[dict], *, dated_membership=False) -> None:
    # Recompute from stored observations, including the exact pair masks and denominators.
    aggregate = """
        count(*) AS observation_count,
        count(atr_t0) AS baseline_available,
        count(*) FILTER (WHERE atr_pair_valid) AS paired_available,
        count(*) FILTER (WHERE near_zero_excluded) AS change_excluded_near_zero,
        avg(atr_t0) FILTER (WHERE atr_pair_valid) AS mean_atr_t0,
        median(atr_t0) FILTER (WHERE atr_pair_valid) AS median_atr_t0,
        avg(atr_future) FILTER (WHERE atr_pair_valid) AS mean_atr_future,
        median(atr_future) FILTER (WHERE atr_pair_valid) AS median_atr_future,
        avg(atr_pct_t0) FILTER (WHERE atr_pair_valid) AS mean_atr_pct_t0,
        avg(atr_pct_future) FILTER (WHERE atr_pair_valid) AS mean_atr_pct_future,
        avg(atr_pct_change) AS mean_atr_pct_change,
        median(atr_pct_change) AS median_atr_pct_change,
        count(close_pct_change) AS close_change_available,
        avg(close_pct_change) AS mean_close_pct_change
    """
    by_symbol = {(r["parameter_id"], r["symbol"]): r for r in rows_as_dicts(connection.execute(
        f"SELECT parameter_id, symbol, {aggregate} FROM event_observations GROUP BY parameter_id, symbol"))}
    by_role = {(r["parameter_id"], r["role"]): r for r in rows_as_dicts(connection.execute(
        f"SELECT parameter_id, role, {aggregate} FROM event_observations GROUP BY parameter_id, role"))}
    expected_keys = {(p["parameter_id"], s["symbol"]) for p in parameters for s in universe}
    symbols = {s["symbol"]: s["role"] for s in universe}
    parameter_by_id = {p["parameter_id"]: p for p in parameters}
    symbol_rows = rows_as_dicts(connection.execute("SELECT * FROM symbol_results"))
    _expect({(r["parameter_id"], r["symbol"]) for r in symbol_rows} == expected_keys
            and len(symbol_rows) == len(expected_keys), "incomplete symbol-result grid")

    empty = dict(observation_count=0, baseline_available=0, paired_available=0,
                 change_excluded_near_zero=0, close_change_available=0)
    eligible_counts = {}
    if dated_membership:
        eligible_counts = {(r[0], r[1]): (r[2], r[3]) for r in connection.execute("""
            SELECT d.parameter_id, b.symbol, count(*), count(*) FILTER (WHERE d.selected)
            FROM selection_decisions d JOIN btc_candidates c USING (candidate_event_id)
            JOIN batch_memberships b ON c.btc_open_time_utc::DATE BETWEEN b.real_start_date AND b.real_end_date
            GROUP BY d.parameter_id, b.symbol
        """).fetchall()}
    metric_names = (*SYMBOL_ATR_COLUMNS, "mean_close_pct_change")
    for r in symbol_rows:
        p = parameter_by_id[r["parameter_id"]]
        stats = by_symbol.get((r["parameter_id"], r["symbol"]), empty)
        values = {name: stats.get(name) for name in metric_names}
        values.update({name: stats[name] for name in ("baseline_available", "paired_available",
                                                     "change_excluded_near_zero", "close_change_available")})
        candidates, scheduled = (eligible_counts.get((r["parameter_id"], r["symbol"]), (0, 0))
                                 if dated_membership and r["role"] == "altcoin"
                                 else (p["candidate_count"], p["selected_event_count"]))
        values.update(btc_candidate_events=candidates, scheduled_signals=scheduled,
                      baseline_missing=stats["observation_count"] - stats["baseline_available"],
                      close_change_missing=stats["observation_count"] - stats["close_change_available"],
                      future_missing_from_baseline=stats["baseline_available"] - stats["paired_available"])
        _expect(stats["observation_count"] == scheduled and r["role"] == symbols[r["symbol"]]
                and r["horizon_bars"] == p["horizon_bars"], "symbol observation grain or role mismatch")
        _expect(all(_same(r[name], value) for name, value in values.items()), "symbol metrics do not reconcile")

    for p in parameters:
        b = by_role.get((p["parameter_id"], "benchmark"), empty)
        a = by_role.get((p["parameter_id"], "altcoin"), empty)
        entry, future = a.get("mean_atr_pct_t0"), a.get("mean_atr_pct_future")
        expected = dict(
            event_freq=b["close_change_available"], alt_close_count=a["close_change_available"],
            base_freq=a["baseline_available"], paired=a["paired_available"],
            near_zero_excluded=a["change_excluded_near_zero"], btc_base_freq=b["baseline_available"],
            btc_paired=b["paired_available"], btc_near_zero_excluded=b["change_excluded_near_zero"],
            btc_entry_atr_pct=b.get("mean_atr_pct_t0"), btc_future_atr_pct=b.get("mean_atr_pct_future"),
            alt_entry_atr_pct=entry, alt_future_atr_pct=future, median_change_pct=a.get("median_atr_pct_change"),
            aggregate_change_pct=100 * (future / entry - 1) if entry is not None and entry > 1e-8 else None,
            coverage_pct=100 * a["paired_available"] / a["baseline_available"] if a["baseline_available"] else None,
            btc_coverage_pct=100 * b["paired_available"] / b["baseline_available"] if b["baseline_available"] else None,
            alt_close=a.get("mean_close_pct_change"), btc_close=b.get("mean_close_pct_change"),
        )
        _expect(all(_same(p[name], value) for name, value in expected.items()), "parameter metrics do not reconcile")


def validate_artifact(path: Path) -> ResearchArtifact:
    try:
        return _validate_artifact(path)
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError(f"Invalid BTC ATR research artifact metadata: {exc}") from exc


def _validate_artifact(path: Path) -> ResearchArtifact:
    """Open finalized data read-only; reconcile keys, grid, evidence and summary metrics."""
    path = path.expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Research artifact does not exist: {path}")
    with closing(duckdb.connect(str(path), read_only=True)) as con:
        con.execute("SET TimeZone='UTC'")
        versions = con.execute("SELECT storage_schema_version FROM sweep_metadata").fetchall()
        _expect(len(versions) == 1 and versions[0][0] in (1, 2, 3, STORAGE_SCHEMA_VERSION), "incompatible artifact schema")
        version = versions[0][0]
        schemas = {1: SCHEMAS_V1, 2: SCHEMAS_V2, 3: SCHEMAS_V3, 4: SCHEMAS}[version]
        for table, (columns, key) in schemas.items():
            info = con.execute(f"PRAGMA table_info('{table}')").fetchall()
            expected_types = {name: definition.split(" NOT NULL")[0].replace("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")
                              for name, definition in columns.items()}
            _expect({row[1]: row[2] for row in info} == expected_types, f"wrong schema for {table}")
            _expect({row[1] for row in info if row[5]} == set(key.split(", ")), f"wrong primary key for {table}")
            for row in info:
                if "NOT NULL" in columns[row[1]]:
                    _expect(row[3], f"missing NOT NULL for {table}.{row[1]}")
        metadata = rows_as_dicts(con.execute("SELECT * FROM sweep_metadata"))
        _expect(len(metadata) == 1, "expected one metadata row")
        m = metadata[0]
        _expect(m["app_id"] == APP_ID and m["storage_schema_version"] == version
                and m["methodology_version"] in METHODOLOGY_SETTINGS and m["source_kind"] == SOURCE_KIND
                and m["timeframe"] == TIMEFRAME and m["completion_status"] in {"complete", "complete_with_skips"}
                and m["failed_parameter_count"] == 0, "incompatible or incomplete sweep")
        _expect(all(re.fullmatch(r"[0-9a-f]{64}", m[name]) for name in ("sweep_id", "input_fingerprint_sha256", "universe_id")),
                "invalid provenance digest")
        ArtifactProvenance(artifact_path=str(path), artifact_sha256="0" * 64, sweep_id=m["sweep_id"],
                           generated_at=m["generated_at_utc"], candle_cutoff_date=m["candle_cutoff_date"],
                           artifact_schema_version=version)
        _expect(m["replay_anchor"] <= m["candle_cutoff_date"], "invalid replay anchor")
        counts = {table: con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in schemas}
        _expect(counts == json.loads(m["table_counts_json"]), "metadata table counts disagree")
        universe = rows_as_dicts(con.execute("SELECT * FROM universe_symbols ORDER BY symbol"))
        altcoins = tuple(r["symbol"] for r in universe if r["role"] == "altcoin")
        _expect(bool(altcoins) and all(s == s.upper() and s.isalnum() and s != BENCHMARK for s in altcoins)
                and [r["symbol"] for r in universe if r["role"] == "benchmark"] == [BENCHMARK]
                and len(universe) == len(altcoins) + 1 == m["symbol_count"]
                and universe_digest(altcoins) == m["universe_id"]
                and all(r["universe_id"] == m["universe_id"] for r in universe), "invalid frozen universe")
        coverage = rows_as_dicts(con.execute("SELECT * FROM symbol_coverage"))
        _expect({r["symbol"] for r in coverage} == {r["symbol"] for r in universe}, "missing symbol coverage")
        memberships = None
        if version >= 3:
            memberships = rows_as_dicts(con.execute("SELECT * FROM batch_memberships"))
            _validate_memberships(memberships, altcoins)
        _expect(all(re.fullmatch(r"[0-9a-f]{64}", r["input_fingerprint_sha256"]) for r in coverage)
                and sweep_input_fingerprint(coverage, memberships) == m["input_fingerprint_sha256"],
                "input fingerprints do not reconcile")
        for r in coverage:
            _expect(r["valid_candle_count"] > 0 and r["first_completed_date"] <= r["last_completed_date"] <= m["candle_cutoff_date"]
                    and r["missing_day_count"] == (r["last_completed_date"] - r["first_completed_date"]).days + 1 - r["valid_candle_count"]
                    and r["load_status"] == ("complete" if r["last_completed_date"] == m["candle_cutoff_date"] else "stale"),
                    "invalid symbol coverage")
        _expect(next(r for r in coverage if r["symbol"] == BENCHMARK)["first_completed_date"] == m["replay_anchor"],
                "benchmark coverage does not start at replay anchor")
        parameters = rows_as_dicts(con.execute("SELECT * FROM parameter_results ORDER BY top_count, lookback_bars, horizon_bars"))
        identities = tuple(ParameterIdentity.model_validate({key: r[key] for key in IDENTITY_COLUMNS}) for r in parameters)
        grid = json.loads(m["evaluated_grid_json"])
        _expect(grid == json.loads(m["requested_grid_json"]), "requested and evaluated grid differ")
        rank_tail, position_side = METHODOLOGY_SETTINGS[m["methodology_version"]]
        expected = {ParameterIdentity.create(period=grid["atr_period"], top_count=n, lookback=k, horizon=h,
                                             universe_id=m["universe_id"], replay_anchor=m["replay_anchor"], rank_tail=rank_tail, position_side=position_side)
                    for n, k, h in product(grid["top_counts"], grid["lookbacks"], grid["horizons"])}
        if version >= 4:
            minimum = m["minimum_closed_trades"]
            _expect(bool(expected) and set(identities).issubset(expected)
                    and len(set(identities)) == len(identities) == m["parameter_count"]
                    and m["generated_parameter_count"] == len(expected)
                    and m["discarded_parameter_count"] == len(expected) - len(identities)
                    and minimum >= 0, "retained parameter identities or qualification counts do not match the grid")
            _expect(all(row["closed_count"] >= minimum for row in parameters),
                    "retained parameter violates the minimum closed trades")
        else:
            _expect(bool(expected) and set(identities) == expected and len(identities) == len(expected) == m["parameter_count"],
                    "parameter identities do not match complete grid")
        discarded = m.get("discarded_parameter_count", 0)
        _expect(m["evaluated_parameter_count"] == sum(r["status"] == "evaluated" for r in parameters)
                and m["zero_event_parameter_count"] == sum(r["candidate_count"] == 0 for r in parameters)
                and m["completion_status"] == ("complete" if not discarded and all(r["status"] == "evaluated" for r in parameters) else "complete_with_skips"),
                "completion counts disagree")
        triggers = {p.trigger_id: p for p in identities}
        candidates = rows_as_dicts(con.execute("SELECT * FROM btc_candidates"))
        for r in candidates:
            p = triggers.get(r["trigger_id"])
            day = r["btc_open_time_utc"].date()
            _expect(p is not None and r["candidate_event_id"] == event_digest(r["trigger_id"], day)
                    and r["top_count"] == p.top_count and r["lookback_bars"] == p.lookback_bars
                    and r["atr_period"] == p.atr_period and 1 <= r["atr_rank"] <= p.top_count
                    and r["valid_lookback_readings"] == p.lookback_bars and r["btc_atr"] > 0
                    and math.isfinite(r["btc_atr"]) and m["replay_anchor"] <= day <= m["candle_cutoff_date"]
                    and r["btc_open_time_utc"].time().isoformat() == "00:00:00"
                    and r["btc_close_time_utc"] == r["btc_open_time_utc"] + timedelta(seconds=86399)
                    and r["lookback_start_date"] >= m["replay_anchor"]
                    and r["lookback_end_date"] == day and (day - r["lookback_start_date"]).days + 1 == p.lookback_bars,
                    "invalid candidate identity or evidence")
        # Check every candidate decision in chronological order against the exact greedy schedule.
        ordered_candidates = {key: [] for key in triggers}
        for r in sorted(candidates, key=lambda row: row["btc_open_time_utc"]):
            ordered_candidates[r["trigger_id"]].append(r)
        decisions = rows_as_dicts(con.execute("SELECT * FROM selection_decisions"))
        decision_by_key = {(r["parameter_id"], r["candidate_event_id"]): r for r in decisions}
        expected_decisions = 0
        for p in parameters:
            c = ordered_candidates[p["trigger_id"]]
            selected = []
            last = None
            for r in c:
                d = decision_by_key.get((p["parameter_id"], r["candidate_event_id"]))
                _expect(d is not None, "missing candidate decision")
                day = r["btc_open_time_utc"].date()
                horizon = timedelta(days=p["horizon_bars"])
                accept = last is None or day >= last["btc_open_time_utc"].date() + horizon
                blocking = None if accept else last
                if accept:
                    last = r
                    selected.append(day)
                _expect(d["selected"] == accept and d["status"] == ("selected" if accept else "overlap_suppressed")
                        and d["blocking_event_id"] == (blocking["candidate_event_id"] if blocking else None)
                        and d["blocking_date"] == (blocking["btc_open_time_utc"].date() if blocking else None)
                        and d["next_eligible_date"] == last["btc_open_time_utc"].date() + horizon
                        and d["expected_horizon_date"] == day + horizon, "candidate decision disagrees with schedule")
            expected_decisions += len(c)
            _expect(p["candidate_count"] == len(c) and p["selected_event_count"] == len(selected)
                    and p["ranked_day_count"] >= len(c)
                    and p["first_selected_date"] == (selected[0] if selected else None)
                    and p["last_selected_date"] == (selected[-1] if selected else None), "selection counts disagree")
            status = ("insufficient_history" if p["ranked_day_count"] == 0 else "no_events" if not c else
                      "no_usable_endpoints" if not p["event_freq"] and not p["alt_close_count"] else "evaluated")
            _expect(p["status"] == status, "parameter status disagrees with evidence")
        _expect(expected_decisions == len(decisions), "unexpected candidate decisions")
        if version < 3:
            _expect(counts["event_observations"] == sum(p["selected_event_count"] for p in parameters) * len(universe),
                    "observation count does not match selected events and universe")
        else:
            _expect(con.execute("""
                SELECT count(*) FROM event_observations o WHERE o.role='altcoin' AND NOT EXISTS (
                    SELECT 1 FROM batch_memberships b WHERE b.symbol=o.symbol
                    AND o.btc_open_time_utc::DATE BETWEEN b.real_start_date AND b.real_end_date)
            """).fetchone()[0] == 0, "observation outside active batch membership")
        # Exact endpoint and validity semantics, independent of per-symbol and parameter summaries.
        invalid = con.execute("""
            SELECT count(*) FROM event_observations o
            LEFT JOIN selection_decisions d USING (parameter_id, candidate_event_id)
            LEFT JOIN btc_candidates c USING (candidate_event_id)
            LEFT JOIN parameter_results p USING (parameter_id)
            LEFT JOIN universe_symbols u USING (symbol)
            WHERE d.selected IS DISTINCT FROM TRUE OR u.role IS DISTINCT FROM o.role
               OR p.horizon_bars IS DISTINCT FROM o.horizon_bars
               OR o.btc_open_time_utc IS DISTINCT FROM c.btc_open_time_utc
               OR o.btc_close_time_utc IS DISTINCT FROM c.btc_close_time_utc
               OR o.btc_atr IS DISTINCT FROM c.btc_atr
               OR o.future_open_time_utc::DATE IS DISTINCT FROM d.expected_horizon_date
               OR CAST(o.future_open_time_utc AS TIME) <> TIME '00:00:00'
               OR (o.atr_t0 IS NOT NULL AND (o.close_t0 IS NULL OR o.atr_t0 < 0))
               OR (o.atr_future IS NOT NULL AND (o.close_future IS NULL OR o.atr_future < 0))
               OR o.close_t0 <= 0 OR o.close_future <= 0
               OR o.atr_pair_valid IS DISTINCT FROM (o.atr_t0 IS NOT NULL AND o.atr_future IS NOT NULL)
               OR o.near_zero_excluded IS DISTINCT FROM (o.atr_pair_valid AND coalesce(o.atr_pct_t0 <= 1e-8, FALSE))
               OR o.close_pair_valid IS DISTINCT FROM (o.close_pct_change IS NOT NULL)
               OR o.entry_status IS DISTINCT FROM CASE WHEN o.close_t0 IS NULL THEN 'missing' ELSE 'observed' END
               OR o.future_status IS DISTINCT FROM CASE WHEN o.future_open_time_utc::DATE > ? THEN 'pending'
                    WHEN o.close_future IS NULL THEN 'missing' ELSE 'observed' END
               OR (o.future_status = 'pending' AND (o.close_future IS NOT NULL OR o.atr_future IS NOT NULL))
               OR o.entry_atr_status IS DISTINCT FROM CASE WHEN o.atr_t0 IS NOT NULL THEN 'observed'
                    WHEN o.close_t0 IS NULL THEN 'missing' ELSE 'warmup_or_gap' END
               OR o.future_atr_status IS DISTINCT FROM CASE WHEN o.future_status = 'pending' THEN 'pending'
                    WHEN o.atr_future IS NOT NULL THEN 'observed' WHEN o.close_future IS NULL THEN 'missing' ELSE 'warmup_or_gap' END
               OR o.atr_change_status IS DISTINCT FROM CASE WHEN o.atr_pct_change IS NOT NULL THEN 'valid'
                    WHEN o.near_zero_excluded THEN 'near_zero' ELSE 'unavailable' END
        """, [m["candle_cutoff_date"]]).fetchone()[0]
        _expect(invalid == 0, "invalid observation status or join")
        metrics = {
            "atr_pct_t0": "100 * atr_t0 / close_t0",
            "atr_pct_future": "100 * atr_future / close_future",
            "close_pct_change": "100 * (close_future / close_t0 - 1)",
            "atr_pct_change": "CASE WHEN atr_pair_valid AND NOT near_zero_excluded THEN 100 * (atr_pct_future / atr_pct_t0 - 1) END",
        }
        expressions = ", ".join(f"CASE WHEN isfinite({value}) THEN {value} END AS expected_{name}" for name, value in metrics.items())
        mismatch = " OR ".join(f"(({name} IS NULL) <> (expected_{name} IS NULL) OR "
                               f"abs({name} - expected_{name}) > 1e-10 * greatest(1, abs(expected_{name})))" for name in metrics)
        _expect(con.execute(f"SELECT count(*) FROM (SELECT *, {expressions} FROM event_observations) WHERE {mismatch}").fetchone()[0] == 0,
                "observation return or normalized ATR calculation disagrees with endpoint evidence")
        unique = con.execute("SELECT count(*) FROM (SELECT parameter_id, candidate_event_id, symbol FROM event_observations GROUP BY ALL HAVING count(*) <> 1)").fetchone()[0]
        _expect(unique == 0, "duplicate event observation grain")
        for table, columns in (("event_observations", OBSERVATION_METRICS), ("parameter_results", PARAMETER_METRICS),
                               ("symbol_results", (*SYMBOL_ATR_COLUMNS, "mean_close_pct_change"))):
            where = " OR ".join(f"({column} IS NOT NULL AND NOT isfinite({column}))" for column in columns)
            _expect(con.execute(f"SELECT count(*) FROM {table} WHERE {where}").fetchone()[0] == 0, "nonfinite stored metric")
        cursor = con.execute("SELECT observation_id, parameter_id, candidate_event_id, symbol FROM event_observations")
        while batch := cursor.fetchmany(8192):
            _expect(all(row[0] == observation_digest(*row[1:]) for row in batch), "invalid observation identity")
        _reconcile_metrics(con, parameters, universe, dated_membership=version >= 3)
        if version >= 2:
            validate_trades(con, position_side=position_side)
            _expect(con.execute("""
                SELECT count(*) FROM parameter_trades t
                FULL JOIN (SELECT * FROM event_observations WHERE role='altcoin' AND entry_status='observed') o
                  ON t.parameter_id=o.parameter_id AND t.source_event_id=o.candidate_event_id AND t.symbol=o.symbol
                WHERE t.trade_id IS NULL OR o.observation_id IS NULL
                   OR t.strategy_id IS DISTINCT FROM ? OR t.market_id IS DISTINCT FROM 'binance_usdt_m_futures'
                   OR t.entry_date IS DISTINCT FROM o.btc_open_time_utc::DATE
                   OR t.entry_price IS DISTINCT FROM o.close_t0
                   OR t.expected_exit_date IS DISTINCT FROM o.future_open_time_utc::DATE
                   OR t.exit_price IS DISTINCT FROM o.close_future
                   OR t.research_horizon_days IS DISTINCT FROM o.horizon_bars
                   OR t.outcome_status IS DISTINCT FROM CASE o.future_status WHEN 'observed' THEN 'closed' ELSE o.future_status END
            """, [strategy_for_methodology(m["methodology_version"])]).fetchone()[0] == 0, "trade rows disagree with altcoin observations")
            _expect(con.execute("SELECT count(*) FROM (SELECT parameter_id, source_event_id, symbol FROM parameter_trades GROUP BY ALL HAVING count(*) <> 1)").fetchone()[0] == 0,
                    "duplicate trade observation")
            validate_metrics(con, "parameter_results", ("parameter_id",))
            validate_metrics(con, "symbol_results", ("parameter_id", "symbol"))
    return ResearchArtifact(path, m, identities, parameters, altcoins)


class SweepWriter:
    """Own a staged database and publish only after a full read-only validation."""

    def __init__(self, destination: Path):
        self.destination = destination.expanduser().resolve()
        self.companion = self.destination.with_suffix(".json")
        self.stage = self.destination.with_name(f".{self.destination.stem}.{uuid4().hex}.tmp.duckdb")
        self.stage_companion = self.stage.with_suffix(".json")
        self.connection = None
        self.lock = publication_lock(self.destination)

    def __enter__(self):
        self.lock.__enter__()
        try:
            self.connection = duckdb.connect(str(self.stage))
            self.connection.execute("BEGIN TRANSACTION")
            for table, (columns, key) in SCHEMAS.items():
                definition = ", ".join(f"{column} {kind}" for column, kind in columns.items())
                self.connection.execute(f"CREATE TABLE {table} ({definition}, PRIMARY KEY ({key}))")
            self.connection.execute("CREATE UNIQUE INDEX observation_grain ON event_observations(parameter_id, candidate_event_id, symbol)")
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def append(self, table: str, rows) -> None:
        frame = rows if isinstance(rows, pd.DataFrame) else pd.DataFrame(rows)
        if frame.empty:
            return
        columns = SCHEMAS[table][0]
        if set(frame.columns) != set(columns):
            raise ValueError(f"Unexpected {table} columns: {set(frame.columns) ^ set(columns)}")
        self.connection.register("_incoming", frame)
        try:
            names = ", ".join(columns)
            self.connection.execute(f"INSERT INTO {table} ({names}) SELECT {names} FROM _incoming")
        finally:
            self.connection.unregister("_incoming")

    def publish(self, metadata: dict) -> ResearchArtifact:
        populate_metrics(self.connection, "parameter_results", ("parameter_id",))
        # Selection and statistics are per pooled parameter. Prune every child
        # row before publishing; candidates shared with a retained horizon stay.
        self.connection.execute("CREATE TEMP TABLE discarded_parameters AS SELECT parameter_id FROM parameter_results WHERE closed_count < ?",
                                [metadata["minimum_closed_trades"]])
        discarded = self.connection.execute("SELECT count(*) FROM discarded_parameters").fetchone()[0]
        if discarded:
            for table in ("parameter_trades", "event_observations", "symbol_results", "selection_decisions", "parameter_results"):
                self.connection.execute(f"DELETE FROM {table} WHERE parameter_id IN (SELECT parameter_id FROM discarded_parameters)")
            self.connection.execute("DELETE FROM btc_candidates WHERE trigger_id NOT IN (SELECT trigger_id FROM parameter_results)")
        self.connection.execute("DROP TABLE discarded_parameters")
        retained, evaluated, zero_events = self.connection.execute("""SELECT count(*),count(*) FILTER(WHERE status='evaluated'),
            count(*) FILTER(WHERE candidate_count=0) FROM parameter_results""").fetchone()
        metadata.update(parameter_count=retained, evaluated_parameter_count=evaluated, zero_event_parameter_count=zero_events,
                        discarded_parameter_count=discarded,
                        completion_status="complete" if not discarded and evaluated == retained else "complete_with_skips")
        populate_metrics(self.connection, "symbol_results", ("parameter_id", "symbol"))
        counts = {table: self.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in SCHEMAS}
        counts["sweep_metadata"] = 1
        self.append("sweep_metadata", [{**metadata, "table_counts_json": json.dumps(counts, sort_keys=True)}])
        self.connection.execute("COMMIT")
        self.connection.close()
        self.connection = None
        validated = validate_artifact(self.stage)
        digest = file_sha256(self.stage)
        companion = dict(app_id=APP_ID, storage_schema_version=STORAGE_SCHEMA_VERSION,
                         methodology_version=metadata["methodology_version"], sweep_id=metadata["sweep_id"],
                         generated_at_utc=metadata["generated_at_utc"], candle_cutoff_date=metadata["candle_cutoff_date"],
                         completion_status=metadata["completion_status"], artifact_path=str(self.destination),
                         minimum_closed_trades=metadata["minimum_closed_trades"],
                         generated_parameter_count=metadata["generated_parameter_count"],
                         discarded_parameter_count=metadata["discarded_parameter_count"],
                         artifact_sha256=digest, counts=counts, parameter_results=validated.parameter_rows)
        write_json_atomic(self.stage_companion, json_compatible(companion))
        os.replace(self.stage, self.destination)
        # The DB is authoritative. A companion replace failure cannot make an incomplete database current.
        try:
            os.replace(self.stage_companion, self.companion)
        except OSError as exc:
            raise OSError(f"Complete database published at {self.destination}, but companion publication failed: {exc}") from exc
        return ResearchArtifact(self.destination, validated.metadata, validated.parameters,
                                validated.parameter_rows, validated.altcoins)

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if self.connection is not None:
                self.connection.close()
                self.connection = None
            for path in (self.stage, Path(str(self.stage) + ".wal"), self.stage_companion):
                path.unlink(missing_ok=True)
        finally:
            self.lock.__exit__(exc_type, exc_value, traceback)


def validate_companion(path: Path) -> dict:
    artifact = validate_artifact(path)
    companion = json.loads(artifact.path.with_suffix(".json").read_text(encoding="utf-8"))
    _expect(companion["sweep_id"] == artifact.metadata["sweep_id"]
            and companion["artifact_sha256"] == file_sha256(artifact.path)
            and companion["counts"] == json.loads(artifact.metadata["table_counts_json"])
            and companion["parameter_results"] == json_compatible(artifact.parameter_rows)
            and companion["storage_schema_version"] == artifact.metadata["storage_schema_version"]
            and companion["methodology_version"] == artifact.metadata["methodology_version"]
            and companion["completion_status"] == artifact.metadata["completion_status"], "companion generation mismatch")
    if artifact.metadata["storage_schema_version"] >= 4:
        _expect(all(companion.get(key) == artifact.metadata[key] for key in
                    ("minimum_closed_trades", "generated_parameter_count", "discarded_parameter_count")), "companion qualification counts mismatch")
    return companion


def protect_output(destination: Path, *protected: Path) -> Path:
    destination = destination.expanduser().resolve()
    if (destination.suffix.lower() != ".json" or destination.name.lower() == "active.json"
            or destination in {path.expanduser().resolve() for path in protected}):
        raise ValueError(f"Unsafe JSON output destination: {destination}")
    runtime = Path(__file__).resolve().parent / "dashboard" / "data" / "runtime"
    if destination.is_relative_to(runtime.resolve()):
        raise ValueError("Standalone publication must not write Hades dashboard runtime state")
    return destination


def publish_shortlist(artifact_path: Path, parameter_ids: list[str], output: Path, *, clock=utcnow) -> PublishedShortlist:
    artifact_path = artifact_path.expanduser().resolve()
    output = protect_output(output, artifact_path, artifact_path.with_suffix(".json"))
    if not parameter_ids or len(parameter_ids) != len(set(parameter_ids)):
        raise ValueError("Select one or more unique parameter IDs")
    before = file_sha256(artifact_path)
    artifact = validate_artifact(artifact_path)
    candle_path = Path(artifact.metadata["candle_path"]).resolve()
    if output.is_relative_to(candle_path.parent.parent):
        raise ValueError("Shortlist output must be outside source candle data")
    by_id = {p.parameter_id: p for p in artifact.parameters}
    unknown = set(parameter_ids) - by_id.keys()
    if unknown:
        raise ValueError(f"Unknown parameter IDs: {', '.join(sorted(unknown))}")
    if file_sha256(artifact_path) != before:
        raise ValueError("Research artifact changed during shortlist review")
    m = artifact.metadata
    source = ArtifactProvenance(artifact_path=str(artifact.path), artifact_sha256=before, sweep_id=m["sweep_id"],
                                generated_at=m["generated_at_utc"], candle_cutoff_date=m["candle_cutoff_date"],
                                artifact_schema_version=m["storage_schema_version"])
    manifest = PublishedShortlist.publish(created_at=clock(), source_artifact=source, replay_anchor=m["replay_anchor"],
                                         altcoins=artifact.altcoins, parameters=tuple(by_id[i] for i in parameter_ids))
    manifest = PublishedShortlist.model_validate_json(manifest.model_dump_json())
    def check_source():
        if file_sha256(artifact_path) != before:
            raise ValueError("Research artifact changed before shortlist publication")
    write_json_atomic(output, manifest.model_dump(mode="json"), immutable=True, before_replace=check_source)
    return manifest


def verify_shortlist_artifact(manifest: PublishedShortlist) -> ResearchArtifact:
    """Verify the actual referenced generation and exact selected parameter identities."""
    path = Path(manifest.source_artifact.artifact_path)
    expected = manifest.source_artifact.artifact_sha256
    if file_sha256(path) != expected:
        raise ValueError("Shortlist research artifact fingerprint does not match")
    artifact = validate_artifact(path)
    m = artifact.metadata
    if (file_sha256(path) != expected or m["sweep_id"] != manifest.source_artifact.sweep_id
            or m["generated_at_utc"] != manifest.source_artifact.generated_at
            or m["candle_cutoff_date"] != manifest.source_artifact.candle_cutoff_date
            or m["storage_schema_version"] != manifest.source_artifact.artifact_schema_version
            or artifact.altcoins != manifest.altcoins or m["replay_anchor"] != manifest.replay_anchor
            or not set(manifest.parameters).issubset(artifact.parameters)):
        raise ValueError("Shortlist provenance or identities do not match its research artifact")
    return artifact


def parameter_observations(artifact: ResearchArtifact, parameter_id: str) -> pd.DataFrame:
    if parameter_id not in {p.parameter_id for p in artifact.parameters}:
        raise ValueError("Unknown parameter ID")
    with closing(duckdb.connect(str(artifact.path), read_only=True)) as con:
        if con.execute("SELECT sweep_id FROM sweep_metadata").fetchone() != (artifact.metadata["sweep_id"],):
            raise ValueError("Research generation changed; validate the new artifact before reading")
        return con.execute("SELECT * FROM event_observations WHERE parameter_id = ? ORDER BY btc_open_time_utc, symbol",
                           [parameter_id]).fetchdf()


# Historical and live calculations

def validate_trigger_parameters(top_count: int, lookback: int) -> None:
    if (
        not isinstance(top_count, int) or isinstance(top_count, bool)
        or not isinstance(lookback, int) or isinstance(lookback, bool)
        or not 1 <= top_count <= lookback
    ):
        raise ValueError("TOP_COUNT and LOOKBACK must be integers satisfying 1 <= TOP_COUNT <= LOOKBACK")


def load_batch_memberships(batches_db: Path) -> list[dict]:
    """Read the dated symbol union per batch from one consistent snapshot."""
    path = RESEARCH_PROFILE.require_batch_database(batches_db)
    if not path.is_file():
        raise FileNotFoundError(f"Batch database not found: {path}")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
            connection.execute("BEGIN")
            dates = connection.execute(
                "SELECT batch_id, real_start_date, real_end_date FROM date_batches"
            ).fetchall()
            members = connection.execute(
                "SELECT DISTINCT batch_id, symbol FROM batch_top_symbols"
            ).fetchall()
        intervals = {batch_id: (date.fromisoformat(start), date.fromisoformat(end))
                     for batch_id, start, end in dates}
        membership = {batch_id: set() for batch_id in intervals}
        for batch_id, symbol in members:
            if batch_id not in intervals:
                raise ValueError(f"Batch member refers to unknown batch ID {batch_id}")
            membership[batch_id].add(normalize_symbol(symbol))
    except (sqlite3.Error, TypeError, ValueError) as exc:
        raise ValueError(f"Cannot read dated batch membership from {path}: {exc}") from exc
    if not intervals:
        raise ValueError(f"No date_batches in {path}")
    rows = []
    for batch_id, (start, end) in sorted(intervals.items()):
        if not membership[batch_id]:
            raise ValueError(f"No symbols in batch {batch_id}")
        rows.extend(dict(batch_id=batch_id, symbol=symbol, real_start_date=start, real_end_date=end)
                    for symbol in sorted(membership[batch_id]))
    _validate_memberships(rows, {r["symbol"] for r in rows})
    return rows


def load_batch_symbols(batches_db: Path) -> list[str]:
    """Read the distinct symbol union across every dated batch and snapshot."""
    return sorted({r["symbol"] for r in load_batch_memberships(batches_db)})


def _price_history(raw: pd.DataFrame, symbol: str) -> pd.DataFrame:
    """Validate and normalize one stored symbol history."""
    frame = raw.rename(
        columns={
            "Open time": "time",
            "Close time": "close_time",
            "Open": "open",
            "High": "high",
            "Low": "low",
            "Close": "close",
        }
    )[["time", "close_time", "open", "high", "low", "close"]].copy()
    if frame.empty:
        return frame
    if frame["time"].isna().any() or frame["time"].duplicated().any():
        raise ValueError(f"{symbol} has missing or duplicate candle times")
    if not frame["time"].is_monotonic_increasing:
        raise ValueError(f"{symbol} candle times are not increasing")
    prices = frame[["open", "high", "low", "close"]].to_numpy(dtype=float)
    if (
        not np.isfinite(prices).all()
        or (prices <= 0).any()
        or (frame["high"] < frame[["low", "open", "close"]].max(axis=1)).any()
        or (frame["low"] > frame[["open", "close"]].min(axis=1)).any()
    ):
        raise ValueError(f"{symbol} has invalid OHLC prices")
    return frame.reset_index(drop=True)


def _segments(frame: pd.DataFrame):
    """Yield contiguous candle runs so indicators never bridge a missing bar."""
    if frame.empty:
        return
    breaks = np.flatnonzero(frame["time"].diff().iloc[1:].ne(BAR_LENGTH).to_numpy()) + 1
    for indices in np.split(np.arange(len(frame)), breaks):
        yield indices


def _true_range(frame: pd.DataFrame) -> pd.Series:
    previous_close = frame["close"].shift(1)
    return pd.concat(
        [
            frame["high"] - frame["low"],
            (frame["high"] - previous_close).abs(),
            (frame["low"] - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)


def calculate_atr(frame: pd.DataFrame, *, period: int = PERIOD) -> pd.Series:
    """Causal Wilder-style ATR(PERIOD), with a fresh warmup after every gap."""
    result = pd.Series(np.nan, index=frame.index, dtype=float)
    for indices in _segments(frame):
        segment = frame.iloc[indices].reset_index(drop=True)
        values = (
            _true_range(segment)
            .ewm(
                alpha=1 / period,
                adjust=False,
                min_periods=period,
            )
            .mean()
        )
        result.iloc[indices] = values.to_numpy()
    return result


def rank_btc_history(frame: pd.DataFrame, atr: pd.Series, lookback: int, *,
                     rank_tail: RankTail = "top") -> pd.DataFrame:
    """Competition ranks from highest or lowest, with a complete contiguous lookback."""
    methodology_for_tail(rank_tail)
    compare = np.greater if rank_tail == "top" else np.less
    ranked = frame[["time", "close_time"]].copy()
    ranked["btc_atr"] = atr.to_numpy()
    ranked["atr_rank"] = np.nan
    ranked["valid_lookback_readings"] = 0
    for indices in _segments(frame):
        segment = atr.iloc[indices]
        ranks = segment.rolling(lookback, min_periods=lookback).apply(
            lambda values: float(1 + np.count_nonzero(compare(values, values[-1]))),
            raw=True,
        )
        ranked.loc[ranked.index[indices], "atr_rank"] = ranks.to_numpy()
        ranked.loc[ranked.index[indices], "valid_lookback_readings"] = (
            segment.rolling(lookback, min_periods=0).count().to_numpy(dtype=int)
        )
    return ranked


def qualifying_candidates(ranked: pd.DataFrame, top_count: int) -> pd.DataFrame:
    return ranked.loc[ranked["atr_rank"].le(top_count) & ranked["btc_atr"].gt(0)].reset_index(drop=True)


def find_btc_events(frame: pd.DataFrame, *, top_count: int = TOP_COUNT, lookback: int = LOOKBACK,
                    period: int = PERIOD, rank_tail: RankTail = "top") -> pd.DataFrame:
    """Calculate the qualifying events for a single trigger configuration."""
    validate_trigger_parameters(top_count, lookback)
    ranked = rank_btc_history(frame, calculate_atr(frame, period=period), lookback, rank_tail=rank_tail)
    return qualifying_candidates(ranked, top_count)[["time", "close_time", "btc_atr"]]


def horizon_decisions(times: pd.DatetimeIndex, horizon: int):
    """Return (selected, blocking date, next eligible date) for each candidate."""
    last = None
    next_allowed = None
    for event_time in times:
        selected = next_allowed is None or event_time >= next_allowed
        blocking = None if selected else last
        if selected:
            last = event_time
            next_allowed = event_time + horizon * BAR_LENGTH
        yield selected, blocking, next_allowed


def schedule_non_overlapping_events(events: pd.DataFrame, *, horizons=None) -> pd.DataFrame:
    """Choose earliest eligible BTC event per horizon without overlapping windows."""
    times = pd.DatetimeIndex(events["time"])
    if times.hasnans or not times.is_monotonic_increasing or not times.is_unique:
        raise ValueError("BTC event times must be unique and increasing")
    scheduled = events.reset_index(drop=True).copy()
    for horizon in HORIZONS if horizons is None else horizons:
        scheduled[f"selected_t{horizon}"] = np.array([row[0] for row in horizon_decisions(times, horizon)], dtype=bool)
    return scheduled


def _matched_values(
    frame: pd.DataFrame, atr: np.ndarray, times: pd.DatetimeIndex
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Return ATR, ATR/close, and close only for exact candle timestamps."""
    positions = pd.DatetimeIndex(frame["time"]).get_indexer(times)
    close = np.full(len(times), np.nan)
    values = np.full(len(times), np.nan)
    percentages = np.full(len(times), np.nan)
    found = positions >= 0
    close[found] = frame["close"].to_numpy()[positions[found]]
    values[found] = atr[positions[found]]
    percentages[found] = 100 * values[found] / close[found]
    return values, percentages, close


def analyze_symbol(
    frame: pd.DataFrame, events: pd.DataFrame, *, horizons=None, atr=None, include_missing_entry=False
) -> tuple[pd.DataFrame, list[dict[str, object]]]:
    """Match one coin to each horizon's preselected BTC signal schedule."""
    atr = calculate_atr(frame).to_numpy() if atr is None else np.asarray(atr)
    details = []
    summaries = []
    for horizon in HORIZONS if horizons is None else horizons:
        selected = events.loc[events[f"selected_t{horizon}"]]
        event_times = pd.DatetimeIndex(selected["time"])
        future_times = event_times + horizon * BAR_LENGTH
        entry_atr, entry_pct, entry_close = _matched_values(frame, atr, event_times)
        future_atr, future_pct, future_close = _matched_values(frame, atr, future_times)
        detail = pd.DataFrame(
            {
                "horizon_bars": horizon,
                "btc_open_time_utc": event_times,
                "btc_close_time_utc": selected["close_time"].to_numpy(),
                "btc_atr": selected["btc_atr"].to_numpy(),
                "future_open_time_utc": future_times,
                "atr_t0": entry_atr,
                "atr_pct_t0": entry_pct,
                "atr_future": future_atr,
                "atr_pct_future": future_pct,
                "close_t0": entry_close,
                "close_future": future_close,
            }
        )
        baseline = detail["atr_t0"].notna()
        paired = baseline & detail["atr_future"].notna()
        near_zero_baseline = paired & detail["atr_pct_t0"].le(MIN_ENTRY_ATR_PCT)
        valid_change = paired & ~near_zero_baseline
        change = (
            detail.loc[valid_change, "atr_pct_future"]
            / detail.loc[valid_change, "atr_pct_t0"]
            - 1
        ) * 100
        finite_change = change.replace([np.inf, -np.inf], np.nan)
        detail["atr_pct_change"] = finite_change
        detail["close_pct_change"] = (
            100 * (detail["close_future"] / detail["close_t0"] - 1)
        ).replace([np.inf, -np.inf], np.nan)
        close_change = detail["close_pct_change"]
        summaries.append(
            {
                "horizon_bars": horizon,
                "btc_candidate_events": len(events),
                "scheduled_signals": len(selected),
                "baseline_available": int(baseline.sum()),
                "baseline_missing": int((~baseline).sum()),
                "paired_available": int(paired.sum()),
                "change_excluded_near_zero": int(near_zero_baseline.sum()),
                "future_missing_from_baseline": int((baseline & ~paired).sum()),
                "mean_atr_t0": detail.loc[paired, "atr_t0"].mean(),
                "median_atr_t0": detail.loc[paired, "atr_t0"].median(),
                "mean_atr_future": detail.loc[paired, "atr_future"].mean(),
                "median_atr_future": detail.loc[paired, "atr_future"].median(),
                "mean_atr_pct_t0": detail.loc[paired, "atr_pct_t0"].mean(),
                "mean_atr_pct_future": detail.loc[paired, "atr_pct_future"].mean(),
                "mean_atr_pct_change": finite_change.mean(),
                "median_atr_pct_change": finite_change.median(),
                "close_change_available": int(close_change.notna().sum()),
                "close_change_missing": int(close_change.isna().sum()),
                "mean_close_pct_change": close_change.mean(),
            }
        )
        details.append(detail.copy() if include_missing_entry else detail.loc[detail["close_t0"].notna()].copy())
    nonempty = [detail for detail in details if not detail.empty]
    return (pd.concat(nonempty, ignore_index=True) if nonempty else details[0]), summaries


def _weighted_mean(
    frame: pd.DataFrame, value_column: str, weight_column: str
) -> float:
    """Average per-symbol means without giving small samples extra weight."""
    valid = frame[value_column].notna() & frame[weight_column].gt(0)
    if not valid.any():
        return float("nan")
    values = frame.loc[valid, value_column].astype(float)
    weights = frame.loc[valid, weight_column].astype(float)
    return float((values * weights).sum() / weights.sum())


def build_terminal_summary(
    summary: pd.DataFrame, change_values: dict[int, list[float]]
) -> pd.DataFrame:
    """Aggregate ATR metrics and mean close changes across coin/signal pairs."""
    rows = []
    for horizon, group in summary.groupby("horizon_bars", sort=True):
        scheduled = int(group["scheduled_signals"].sum())
        baseline = int(group["baseline_available"].sum())
        paired = int(group["paired_available"].sum())
        entry_atr_pct = _weighted_mean(group, "mean_atr_pct_t0", "paired_available")
        future_atr_pct = _weighted_mean(
            group, "mean_atr_pct_future", "paired_available"
        )
        changes = change_values.get(int(horizon), [])
        rows.append(
            {
                "bars": int(horizon),
                "scheduled": scheduled,
                "baseline": baseline,
                "paired": paired,
                "coverage_pct": 100 * paired / baseline if baseline else np.nan,
                "entry_atr_pct": entry_atr_pct,
                "future_atr_pct": future_atr_pct,
                "change_excluded_near_zero": int(
                    group["change_excluded_near_zero"].sum()
                ),
                "median_change_pct": float(np.median(changes)) if changes else np.nan,
                "aggregate_change_pct": (
                    100 * (future_atr_pct / entry_atr_pct - 1)
                    if entry_atr_pct > MIN_ENTRY_ATR_PCT
                    else np.nan
                ),
                "close_change_available": int(group["close_change_available"].sum()),
                "mean_close_pct_change": _weighted_mean(
                    group, "mean_close_pct_change", "close_change_available"
                ),
            }
        )
    return pd.DataFrame(rows)


def print_terminal_summary(
    summary: pd.DataFrame,
    change_values: dict[int, list[float]],
    btc_summary: pd.DataFrame | None = None,
    btc_change_values: dict[int, list[float]] | None = None,
) -> None:
    """Print altcoin results and an optional BTC comparison after files are complete."""
    results = build_terminal_summary(summary, change_values).rename(
        columns={
            "baseline": "base_freq",
            "coverage_pct": "coverage_%",
            "entry_atr_pct": "alt_entry_ATR_%",
            "future_atr_pct": "alt_future_ATR_%",
            "change_excluded_near_zero": "near_zero_excluded",
            "median_change_pct": "median_change_%",
            "aggregate_change_pct": "aggregate_change_%",
            "mean_close_pct_change": "alt_close",
        }
    )
    if btc_summary is not None:
        if btc_change_values is None:
            raise ValueError("BTC event change values are required for its summary")
        btc_by_horizon = build_terminal_summary(btc_summary, btc_change_values).set_index("bars")
        for column, label in {
            "entry_atr_pct": "btc_entry_ATR_%",
            "future_atr_pct": "btc_future_ATR_%",
            "baseline": "btc_base_freq",
            "mean_close_pct_change": "btc_close",
            "close_change_available": "event_freq",
        }.items():
            results[label] = results["bars"].map(btc_by_horizon[column])
        for column in ("btc_base_freq", "event_freq"):
            results[column] = results[column].fillna(0).astype(int)

    tables = [
        (
            "ATR BY HORIZON (change and coverage columns refer to altcoins)",
            [
                "bars", "btc_entry_ATR_%", "btc_future_ATR_%",
                "alt_entry_ATR_%", "alt_future_ATR_%",
                "median_change_%", "aggregate_change_%", "coverage_%",
                "base_freq", "paired", "near_zero_excluded", "btc_base_freq",
            ],
        ),
        (
            "CLOSE PRICE CHANGE BY HORIZON (same selected BTC signals)",
            ["bars", "alt_close", "btc_close", "event_freq"],
        ),
    ]
    for title, column_order in tables:
        display = results[[column for column in column_order if column in results.columns]]
        print(f"\n{title}")
        print(display.to_string(index=False, float_format=lambda value: f"{value:.2f}"))
    print(
        "\nClose changes compare the trigger-day close with the horizon-day close. "
        "Altcoins average valid coin/signal pairs; BTC averages valid signals."
    )


def _grid_parameters(top_counts, lookbacks, horizons, period):
    top_counts, lookbacks, horizons = tuple(top_counts), tuple(lookbacks), tuple(horizons)
    if not top_counts or not lookbacks or not horizons:
        raise ValueError("Parameter grids must not be empty")
    for top_count, lookback in product(top_counts, lookbacks):
        validate_trigger_parameters(top_count, lookback)
    if any(type(value) is not int or value < 1 for value in (*horizons, period)):
        raise ValueError("ATR period and horizons must be positive integers")
    return tuple(dict.fromkeys(top_counts)), tuple(dict.fromkeys(lookbacks)), tuple(dict.fromkeys(horizons))


def futures_source_path(data_dir: Path) -> Path:
    """The shared candle schema is market-neutral; reject known non-futures roots."""
    data_dir = data_dir.expanduser().resolve()
    default = DEFAULT_DATA_DIR.resolve()
    if data_dir.is_relative_to(default):
        parts = data_dir.relative_to(default).parts
        if parts and (parts[0].lower() in {"spot", "tgcc"} or parts[0].lower().startswith("pair_trendiness")):
            raise ValueError(f"BTC ATR study requires Binance USDT-M futures candles, not {data_dir}")
    return db_path_for_interval(TIMEFRAME, data_dir=data_dir).resolve()


def read_completed_history(connection, symbol: str, cutoff: date, *, start: date | None = None) -> pd.DataFrame:
    end = datetime.combine(cutoff + timedelta(days=1), datetime.min.time())
    start_time = datetime.combine(start, datetime.min.time()) if start is not None else None
    raw = load_raw_candles(TIMEFRAME, symbol, start=start_time, end=end, connection=connection)
    frame = _price_history(raw, symbol)
    _validate_completed_frame(frame, symbol, cutoff)
    return frame


def _validate_completed_frame(frame: pd.DataFrame, symbol: str, cutoff: date) -> None:
    if frame.empty:
        return
    end = datetime.combine(cutoff + timedelta(days=1), datetime.min.time())
    if (frame["time"].isna().any() or frame["time"].duplicated().any() or not frame["time"].is_monotonic_increasing
            or frame["close_time"].isna().any() or not frame["time"].eq(frame["time"].dt.normalize()).all()
            or not frame["close_time"].eq(frame["time"] + BAR_LENGTH - pd.Timedelta(1, unit="s")).all()
            or not frame["close_time"].lt(end).all()):
        raise ValueError(f"{symbol}: invalid or incomplete UTC daily candle in completed-day history")


def history_fingerprint(symbol: str, frame: pd.DataFrame) -> str:
    digest = hashlib.sha256()
    digest.update((symbol + "\n").encode("utf-8"))
    for row in frame.itertuples(index=False):
        fields = (row.time.isoformat(), row.close_time.isoformat(),
                  *(float(getattr(row, name)).hex() for name in ("open", "high", "low", "close")))
        digest.update(("|".join(fields) + "\n").encode("utf-8"))
    return digest.hexdigest()


def _coverage_row(symbol, frame, atr, cutoff):
    first, last = frame["time"].iloc[0].date(), frame["time"].iloc[-1].date()
    fresh = last == cutoff
    return dict(symbol=symbol, first_completed_date=first, last_completed_date=last,
                valid_candle_count=len(frame), missing_day_count=(last - first).days + 1 - len(frame),
                gap_count=int(frame["time"].diff().iloc[1:].ne(BAR_LENGTH).sum()),
                atr_available_count=int(atr.notna().sum()), current_atr_available=bool(fresh and pd.notna(atr.iloc[-1])),
                load_status="complete" if fresh else "stale",
                reason="Latest completed candle present" if fresh else f"Last observed day {last}; cutoff {cutoff}",
                input_fingerprint_sha256=history_fingerprint(symbol, frame))


def collect_histories(data_dir, batches_db, selected_symbols, cutoff, period, *, batch_memberships=None):
    memberships = load_batch_memberships(batches_db) if batch_memberships is None else batch_memberships
    allowed = {r["symbol"] for r in memberships}
    requested = allowed - {BENCHMARK} if selected_symbols is None else {normalize_symbol(s) for s in selected_symbols}
    if BENCHMARK in requested:
        raise ValueError("BTCUSDT is the trigger and cannot be an altcoin")
    if requested - allowed:
        raise ValueError(f"Symbols absent from batches.db: {', '.join(sorted(requested - allowed))}")
    if not requested:
        raise ValueError("No altcoins selected from batches.db")
    altcoins = tuple(sorted(requested))
    histories, atrs, coverage = {}, {}, []
    with closing(open_database_for_read(TIMEFRAME, data_dir=data_dir)) as con:
        con.execute("BEGIN TRANSACTION")
        available = set(list_symbols(TIMEFRAME, connection=con))
        missing = ({BENCHMARK} | requested) - available
        if missing:
            raise ValueError(f"Symbols absent from the {TIMEFRAME} store: {', '.join(sorted(missing))}")
        symbols = (BENCHMARK, *altcoins)
        end = datetime.combine(cutoff + timedelta(days=1), datetime.min.time())
        raw = con.execute("""
            SELECT symbol, open_time AS "Open time", open AS "Open", high AS "High",
                   low AS "Low", close AS "Close", volume AS "Volume", close_time AS "Close time"
            FROM candles WHERE symbol IN (SELECT unnest(?::VARCHAR[])) AND open_time < ?
            ORDER BY symbol, open_time
        """, [list(symbols), end]).fetchdf()
        print(f"Daily data loaded:   {len(raw):,} candles across {raw['symbol'].nunique():,} symbols")
        grouped = raw.groupby("symbol", sort=False)
        for symbol in symbols:
            if symbol not in grouped.indices:
                raise ValueError(f"{symbol}: no completed {TIMEFRAME} candles through {cutoff}")
            frame = _price_history(grouped.get_group(symbol).drop(columns="symbol").reset_index(drop=True), symbol)
            _validate_completed_frame(frame, symbol, cutoff)
            if frame.empty:
                raise ValueError(f"{symbol}: no completed {TIMEFRAME} candles through {cutoff}")
            atr = calculate_atr(frame, period=period)
            histories[symbol], atrs[symbol] = frame, atr
            coverage.append(_coverage_row(symbol, frame, atr, cutoff))
        con.execute("COMMIT")
    print(f"Batch symbol universe: {len(allowed):,} distinct symbols; {len(altcoins):,} altcoins selected ({batches_db})")
    stale = [r["symbol"] for r in coverage if r["load_status"] == "stale"]
    if stale:
        print(f"Coverage: {len(stale)} histories end before {cutoff}; recorded as stale, with exact endpoint matching.")
    return altcoins, histories, atrs, coverage


def _candidate_rows(candidates, p):
    rows = []
    for row in candidates.itertuples(index=False):
        day = row.time.date()
        rows.append(dict(candidate_event_id=event_digest(p.trigger_id, day), trigger_id=p.trigger_id,
                         atr_period=p.atr_period, top_count=p.top_count, lookback_bars=p.lookback_bars,
                         btc_open_time_utc=row.time, btc_close_time_utc=row.close_time, btc_atr=row.btc_atr,
                         atr_rank=int(row.atr_rank), lookback_start_date=day - timedelta(days=p.lookback_bars - 1),
                         lookback_end_date=day, valid_lookback_readings=int(row.valid_lookback_readings)))
    return rows


def _decision_rows(candidates, parameter):
    times = pd.DatetimeIndex(candidates["time"])
    rows = []
    for day, (selected, blocking, next_allowed) in zip(times, horizon_decisions(times, parameter.horizon_bars)):
        rows.append(dict(parameter_id=parameter.parameter_id,
                         candidate_event_id=event_digest(parameter.trigger_id, day.date()), selected=selected,
                         status="selected" if selected else "overlap_suppressed",
                         blocking_event_id=event_digest(parameter.trigger_id, blocking.date()) if blocking is not None else None,
                         blocking_date=blocking.date() if blocking is not None else None,
                         next_eligible_date=next_allowed.date(),
                         expected_horizon_date=day.date() + timedelta(days=parameter.horizon_bars)))
    return rows


def _observation_frame(detail, symbol, parameters, cutoff):
    if detail.empty:
        return detail
    obs = detail.copy()
    obs["symbol"] = symbol
    obs["role"] = "benchmark" if symbol == BENCHMARK else "altcoin"
    obs["parameter_id"] = obs["horizon_bars"].map({h: p.parameter_id for h, p in parameters.items()})
    trigger_id = next(iter(parameters.values())).trigger_id
    event_ids = {t: event_digest(trigger_id, t.date()) for t in pd.DatetimeIndex(obs["btc_open_time_utc"].unique())}
    obs["candidate_event_id"] = obs["btc_open_time_utc"].map(event_ids)
    obs["observation_id"] = [observation_digest(p, e, symbol) for p, e in zip(obs.parameter_id, obs.candidate_event_id)]
    obs["entry_status"] = np.where(obs.close_t0.notna(), "observed", "missing")
    pending = obs.future_open_time_utc.dt.date.gt(cutoff)
    obs["future_status"] = np.select([pending, obs.close_future.notna()], ["pending", "observed"], default="missing")
    obs["entry_atr_status"] = np.select([obs.atr_t0.notna(), obs.close_t0.isna()], ["observed", "missing"], default="warmup_or_gap")
    obs["future_atr_status"] = np.select([pending, obs.atr_future.notna(), obs.close_future.isna()],
                                         ["pending", "observed", "missing"], default="warmup_or_gap")
    obs["atr_pair_valid"] = obs.atr_t0.notna() & obs.atr_future.notna()
    obs["near_zero_excluded"] = obs.atr_pair_valid & obs.atr_pct_t0.le(MIN_ENTRY_ATR_PCT)
    obs["close_pair_valid"] = obs.close_pct_change.notna()
    obs["atr_change_status"] = np.select([obs.atr_pct_change.notna(), obs.near_zero_excluded],
                                         ["valid", "near_zero"], default="unavailable")
    return obs


def _parameter_row(parameter, ranked_day_count, events, alt, btc):
    h = parameter.horizon_bars
    selected = events.loc[events[f"selected_t{h}"], "time"]
    status = ("insufficient_history" if not ranked_day_count else "no_events" if events.empty else
              "no_usable_endpoints" if not btc["close_change_available"] and not alt["close_change_available"] else "evaluated")
    return {**parameter.model_dump(), "ranked_day_count": ranked_day_count,
            "candidate_count": len(events), "selected_event_count": len(selected),
            "event_freq": int(btc["close_change_available"]), "alt_close_count": int(alt["close_change_available"]),
            "base_freq": int(alt["baseline"]), "paired": int(alt["paired"]),
            "near_zero_excluded": int(alt["change_excluded_near_zero"]), "btc_base_freq": int(btc["baseline"]),
            "btc_paired": int(btc["paired"]), "btc_near_zero_excluded": int(btc["change_excluded_near_zero"]),
            "btc_entry_atr_pct": btc["entry_atr_pct"], "btc_future_atr_pct": btc["future_atr_pct"],
            "alt_entry_atr_pct": alt["entry_atr_pct"], "alt_future_atr_pct": alt["future_atr_pct"],
            "median_change_pct": alt["median_change_pct"], "aggregate_change_pct": alt["aggregate_change_pct"],
            "coverage_pct": alt["coverage_pct"], "btc_coverage_pct": btc["coverage_pct"],
            "alt_close": alt["mean_close_pct_change"], "btc_close": btc["mean_close_pct_change"],
            "first_selected_date": selected.iloc[0].date() if len(selected) else None,
            "last_selected_date": selected.iloc[-1].date() if len(selected) else None, "status": status,
            **EMPTY_METRICS}


def _calculate_pair(writer, ranked, parameters, histories, atrs, cutoff, candle_paths, memberships_by_symbol):
    horizons = tuple(parameters)
    p = next(iter(parameters.values()))
    candidates = qualifying_candidates(ranked, p.top_count)
    events = schedule_non_overlapping_events(candidates, horizons=horizons)
    writer.append("btc_candidates", _candidate_rows(candidates, p))
    for parameter in parameters.values():
        writer.append("selection_decisions", _decision_rows(candidates, parameter))
    summaries = []
    changes = {h: [] for h in horizons}
    btc_changes = {h: [] for h in horizons}
    observation_batch = []
    trade_batch = []
    for symbol, frame in histories.items():
        role = "benchmark" if symbol == BENCHMARK else "altcoin"
        symbol_events = events
        if role == "altcoin":
            active = np.zeros(len(events), dtype=bool)
            for start, end in memberships_by_symbol[symbol]:
                active |= events["time"].between(pd.Timestamp(start), pd.Timestamp(end)).to_numpy()
            # Filter the already scheduled BTC events; never reschedule a coin independently.
            symbol_events = events.loc[active]
        detail, rows = analyze_symbol(frame, symbol_events, horizons=horizons, atr=atrs[symbol], include_missing_entry=True)
        for row in rows:
            row.update(symbol=symbol, role=role, parameter_id=parameters[row["horizon_bars"]].parameter_id,
                       **EMPTY_METRICS)
        summaries.extend(rows)
        values = btc_changes if role == "benchmark" else changes
        for h, group in detail.groupby("horizon_bars"):
            values[int(h)].extend(group.atr_pct_change.dropna().tolist())
        if not detail.empty:
            observations = _observation_frame(detail, symbol, parameters, cutoff)
            observation_batch.append(observations)
            if role == "altcoin":
                path_arg = {"candle_highs" if p.position_side == "short" else "candle_lows": candle_paths[symbol]}
                trade_batch.extend(close_trade(strategy_id=strategy_for_methodology(p.methodology_version), parameter_id=o.parameter_id,
                                      event_id=o.candidate_event_id, symbol=symbol,
                                      entry_date=o.btc_open_time_utc.date(), entry_price=float(o.close_t0),
                                      horizon=int(o.horizon_bars),
                                      exit_price=float(o.close_future) if o.future_status == "observed" else None,
                                      outcome_status="closed" if o.future_status == "observed" else o.future_status,
                                      position_side=p.position_side, market_id="binance_usdt_m_futures", **path_arg)
                          for o in observations.itertuples(index=False) if o.entry_status == "observed")
        if len(observation_batch) >= 16:
            writer.append("event_observations", pd.concat(observation_batch, ignore_index=True))
            writer.append("parameter_trades", trade_batch)
            observation_batch.clear()
            trade_batch.clear()
    if observation_batch:
        writer.append("event_observations", pd.concat(observation_batch, ignore_index=True))
        writer.append("parameter_trades", trade_batch)
    writer.append("symbol_results", summaries)
    summary = pd.DataFrame(summaries)
    alt_summary = summary[summary.role.eq("altcoin")]
    btc_summary = summary[summary.role.eq("benchmark")]
    alt_table = build_terminal_summary(alt_summary, changes).set_index("bars")
    btc_table = build_terminal_summary(btc_summary, btc_changes).set_index("bars")
    ranked_day_count = int(ranked.atr_rank.notna().sum())
    rows = [_parameter_row(parameters[h], ranked_day_count, events, alt_table.loc[h], btc_table.loc[h]) for h in horizons]
    writer.append("parameter_results", rows)
    print(f"BTC events: {len(events):,}; ranked days: {ranked_day_count:,}; altcoins: {len(histories)-1:,}")
    print("Non-overlapping BTC signals: " + ", ".join(f"+{h}={int(events[f'selected_t{h}'].sum()):,}" for h in horizons))
    print_terminal_summary(alt_summary, changes, btc_summary, btc_changes)
    if p.position_side == "short":
        print("Short trade returns reverse the underlying alt_close price change; the final strategy ranking uses short returns.")
    return rows


def export_legacy_csv(artifact: ResearchArtifact, output_dir: Path) -> None:
    """Read the published artifact rather than rerunning the calculation."""
    with closing(duckdb.connect(str(artifact.path), read_only=True)) as con:
        by_trigger = {}
        for parameter in artifact.parameters:
            by_trigger.setdefault(parameter.trigger_id, []).append(parameter)
        for trigger_id, parameters in by_trigger.items():
            p = parameters[0]
            suffix = "_short" if p.position_side == "short" else ""
            stem = output_dir / f"btc_atr{p.atr_period}_{p.rank_tail}{p.top_count}of{p.lookback_bars}_{TIMEFRAME}{suffix}"
            events = con.execute("""SELECT candidate_event_id, btc_open_time_utc AS time, btc_close_time_utc AS close_time, btc_atr FROM btc_candidates WHERE trigger_id=? ORDER BY time""", [trigger_id]).fetchdf()
            if events.empty:
                print(f"Legacy export skipped for {stem.name}: no qualifying events (retained in DuckDB).")
                continue
            for parameter in parameters:
                selected = con.execute("SELECT candidate_event_id, selected FROM selection_decisions WHERE parameter_id=?", [parameter.parameter_id]).fetchdf().set_index("candidate_event_id")["selected"]
                events[f"selected_t{parameter.horizon_bars}"] = events.candidate_event_id.map(selected)
            events.drop(columns="candidate_event_id").to_csv(str(stem) + "_events.csv", index=False, date_format="%Y-%m-%dT%H:%M:%SZ")
            fields = ", ".join(f"o.{name}" for name in LEGACY_DETAIL_COLUMNS)
            detail = con.execute(f"SELECT {fields} FROM event_observations o JOIN parameter_results p USING (parameter_id) WHERE p.trigger_id=? AND o.role='altcoin' AND o.close_t0 IS NOT NULL ORDER BY o.symbol, o.horizon_bars, o.btc_open_time_utc", [trigger_id]).fetchdf()
            detail.to_csv(str(stem) + "_alt_atr_details.csv.gz", index=False, date_format="%Y-%m-%dT%H:%M:%SZ", compression="gzip")
            fields = ", ".join(f"s.{name}" for name in LEGACY_SUMMARY_COLUMNS)
            summary = con.execute(f"SELECT {fields} FROM symbol_results s JOIN parameter_results p USING (parameter_id) WHERE p.trigger_id=? AND s.role='altcoin' ORDER BY s.symbol, s.horizon_bars", [trigger_id]).fetchdf()
            summary.to_csv(str(stem) + "_alt_atr_summary.csv", index=False)


def run_grid(data_dir: Path, output_dir: Path, selected_symbols: list[str] | None = None, *,
             batches_db: Path = DEFAULT_BATCHES_DB, top_counts=GRID_TOP_COUNTS, lookbacks=GRID_LOOKBACKS,
             horizons=None, period=PERIOD, as_of: date | None = None, legacy_csv=False, clock=utcnow,
             minimum_closed_trades: int = MINIMUM_CLOSED_TRADES, rank_tail: RankTail = "top",
             position_side: PositionSide = "long") -> ResearchArtifact:
    """Publish one complete, validated research generation from one frozen source read."""
    methodology = methodology_for_tail(rank_tail, position_side)
    started = perf_counter()
    if type(minimum_closed_trades) is not int or minimum_closed_trades < 0:
        raise ValueError("minimum_closed_trades must be a nonnegative integer")
    top_counts, lookbacks, horizons = _grid_parameters(top_counts, lookbacks, HORIZONS if horizons is None else horizons, period)
    required = latest_completed_day(clock())
    cutoff = required if as_of is None else as_of
    if cutoff > required:
        raise ValueError("Research cutoff must be a completed UTC day")
    data_dir = data_dir.expanduser().resolve()
    batches_db = RESEARCH_PROFILE.require_batch_database(batches_db)
    source_path = futures_source_path(data_dir)
    output_dir = output_dir.expanduser().resolve()
    destination = output_dir / f"{strategy_for_methodology(methodology)}_parameter_sweep.duckdb"
    runtime = RESEARCH_DIR / "dashboard" / "data" / "runtime"
    if destination.is_relative_to(data_dir) or destination.is_relative_to(runtime.resolve()) or destination == batches_db:
        raise ValueError("Research output must not be inside source data or dashboard runtime")
    batch_memberships = load_batch_memberships(batches_db)
    altcoins, histories, atrs, coverage = collect_histories(data_dir, batches_db, selected_symbols, cutoff, period,
                                                           batch_memberships=batch_memberships)
    memberships_by_symbol = {symbol: [] for symbol in altcoins}
    memberships = [r for r in batch_memberships if r["symbol"] in memberships_by_symbol]
    for r in memberships:
        memberships_by_symbol[r["symbol"]].append((r["real_start_date"], r["real_end_date"]))
    path_type = CandleHighs if position_side == "short" else CandleLows
    candle_paths = {symbol: path_type(histories[symbol], time_column="time") for symbol in altcoins}
    anchor = histories[BENCHMARK].time.iloc[0].date()
    universe_id = universe_digest(altcoins)
    input_fingerprint = sweep_input_fingerprint(coverage, memberships)
    grid = json.dumps(dict(atr_period=period, top_counts=sorted(top_counts), lookbacks=sorted(lookbacks), horizons=sorted(horizons)), sort_keys=True)
    ranked_by_lookback = {lookback: rank_btc_history(histories[BENCHMARK], atrs[BENCHMARK], lookback, rank_tail=rank_tail) for lookback in lookbacks}
    combinations = list(product(top_counts, lookbacks))
    results = []
    print(f"Position side: {position_side.upper()} | BTC ATR tail: {rank_tail.upper()}")
    with SweepWriter(destination) as writer:
        writer.append("universe_symbols", [dict(universe_id=universe_id, symbol=symbol, role="benchmark" if symbol == BENCHMARK else "altcoin") for symbol in histories])
        writer.append("symbol_coverage", coverage)
        writer.append("batch_memberships", memberships)
        for index, (top_count, lookback) in enumerate(combinations, 1):
            print(f"\n[{index}/{len(combinations)}] {rank_tail.upper()}_COUNT = {top_count} | LOOKBACK = {lookback}", flush=True)
            parameters = {h: ParameterIdentity.create(period=period, top_count=top_count, lookback=lookback, horizon=h,
                                                      universe_id=universe_id, replay_anchor=anchor, rank_tail=rank_tail, position_side=position_side) for h in horizons}
            results.extend(_calculate_pair(writer, ranked_by_lookback[lookback], parameters, histories, atrs, cutoff, candle_paths,
                                           memberships_by_symbol))
        generated = clock()
        metadata = dict(app_id=APP_ID, storage_schema_version=STORAGE_SCHEMA_VERSION, methodology_version=methodology,
                        sweep_id=canonical_sha256([APP_ID, uuid4().hex, input_fingerprint, grid]), generated_at_utc=generated,
                        candle_cutoff_date=cutoff, source_kind=SOURCE_KIND, timeframe=TIMEFRAME,
                        candle_path=str(source_path), batches_db_path=str(batches_db),
                        input_fingerprint_sha256=input_fingerprint, replay_anchor=anchor, universe_id=universe_id,
                        requested_grid_json=grid, evaluated_grid_json=grid,
                        algorithm_rule=f"raw positive Wilder EWM ATR, full contiguous rolling competition rank from {rank_tail} including current; ties qualify",
                        overlap_rule="earliest candidate per horizon; suppress strictly before prior selected date plus horizon",
                        completion_status="complete" if all(r["status"] == "evaluated" for r in results) else "complete_with_skips",
                        parameter_count=len(results), evaluated_parameter_count=sum(r["status"] == "evaluated" for r in results),
                        zero_event_parameter_count=sum(r["candidate_count"] == 0 for r in results), failed_parameter_count=0,
                        minimum_closed_trades=minimum_closed_trades, generated_parameter_count=len(results),
                        symbol_count=len(histories))
        artifact = writer.publish(metadata)
        # Publication already validated the exact pooled trade metrics used by
        # Research Lab. Reuse that snapshot rather than the per-symbol table.
        pooled_results = pd.DataFrame.from_records(artifact.parameter_rows).rename(columns={"closed_count": "completed_count"})
    if legacy_csv:
        export_legacy_csv(artifact, output_dir)
    print(f"\nSweep complete: {metadata['parameter_count']} retained strategy sets; "
          f"{metadata['discarded_parameter_count']} discarded (fewer than {minimum_closed_trades} closed trades); "
          f"{metadata['completion_status']} ({perf_counter()-started:.2f}s)")
    print(f"Research artifact: {artifact.path}\nConsolidated sweep summary: {artifact.path.with_suffix('.json')}")
    print_top_pooled_sets(pooled_results, {
        "atr_period": "ATR period",
        "top_count": f"{rank_tail.capitalize()} count",
        "lookback_bars": "Lookback (d)",
        "horizon_bars": "Forward (d)",
    }, generated_count=metadata["generated_parameter_count"])
    return artifact


def run(data_dir: Path, output_dir: Path, selected_symbols: list[str] | None = None, *,
        batches_db: Path = DEFAULT_BATCHES_DB, top_count: int = TOP_COUNT, lookback: int = LOOKBACK,
        legacy_csv: bool = False, as_of: date | None = None, rank_tail: RankTail = "top",
        position_side: PositionSide = "long") -> ResearchArtifact:
    """Single-combination convenience API using the same canonical publication."""
    return run_grid(data_dir, output_dir, selected_symbols, batches_db=batches_db,
                    top_counts=(top_count,), lookbacks=(lookback,), as_of=as_of, legacy_csv=legacy_csv,
                    rank_tail=rank_tail, position_side=position_side)


def _unavailable(parameter, code, reason, day=None, evidence=None):
    return LiveEvaluationResult(parameter=parameter, state="UNAVAILABLE", reason_code=code, reason=reason,
                                latest_completed_candle_date=day, evidence=evidence or SignalEvidence())


def evaluate_as_of(frame: pd.DataFrame, parameters: tuple[ParameterIdentity, ...], cutoff: date) -> tuple[LiveEvaluationResult, ...]:
    """Causal, anchored prefix evaluator shared by dated tests and current live mode."""
    if not parameters:
        raise ValueError("No parameters to evaluate")
    if len({p.replay_anchor for p in parameters}) != 1:
        raise ValueError("Live parameters must share a frozen replay anchor")
    anchor = parameters[0].replay_anchor
    prefix = frame.loc[frame.time.dt.date.ge(anchor) & frame.time.dt.date.le(cutoff)].reset_index(drop=True)
    if prefix.empty:
        return tuple(_unavailable(p, "missing_input", "No completed BTC candles in replay history") for p in parameters)
    try:
        _validate_completed_frame(prefix, BENCHMARK, cutoff)
        prices = prefix[["high", "low", "close"]].to_numpy(dtype=float)
        if (not np.isfinite(prices).all() or (prices <= 0).any()
                or (prefix.high < prefix[["low", "close"]].max(axis=1)).any() or (prefix.low > prefix.close).any()):
            raise ValueError("Invalid BTC OHLC values")
    except ValueError as exc:
        return tuple(_unavailable(p, "evaluation_error", str(exc)) for p in parameters)
    first, last = prefix.time.iloc[0].date(), prefix.time.iloc[-1].date()
    if last < cutoff:
        return tuple(_unavailable(p, "stale_input", f"Last BTC candle {last}; required {cutoff} UTC", last) for p in parameters)
    if first != anchor:
        return tuple(_unavailable(p, "missing_input", f"Frozen BTC replay anchor {anchor} is missing", last) for p in parameters)
    atrs, ranks, candidates_by_trigger = {}, {}, {}
    results = []
    for p in parameters:
        try:
            if p.atr_period not in atrs:
                atrs[p.atr_period] = calculate_atr(prefix, period=p.atr_period)
            key = (p.atr_period, p.lookback_bars, p.rank_tail)
            if key not in ranks:
                ranks[key] = rank_btc_history(prefix, atrs[p.atr_period], p.lookback_bars, rank_tail=p.rank_tail)
            ranked = ranks[key]
            current = ranked.iloc[-1]
            raw_atr = float(current.btc_atr) if pd.notna(current.btc_atr) else None
            evidence = dict(raw_atr=raw_atr, atr_pct=100 * raw_atr / float(prefix.close.iloc[-1]) if raw_atr is not None else None,
                            valid_lookback_readings=int(current.valid_lookback_readings),
                            lookback_start_date=cutoff - timedelta(days=p.lookback_bars - 1), lookback_end_date=cutoff)
            if p.trigger_id not in candidates_by_trigger:
                candidates_by_trigger[p.trigger_id] = qualifying_candidates(ranked, p.top_count)
            times = pd.DatetimeIndex(candidates_by_trigger[p.trigger_id].time)
            last_selected = blocking = None
            selected_today = False
            for event_time, (selected, blocked, _) in zip(times, horizon_decisions(times, p.horizon_bars)):
                if selected:
                    last_selected = event_time.date()
                if event_time.date() == cutoff:
                    selected_today = selected
                    blocking = blocked.date() if blocked is not None else None
            end = last_selected + timedelta(days=p.horizon_bars) if last_selected is not None else None
            evidence.update(last_selected_date=last_selected, last_selected_event_id=event_digest(p.trigger_id, last_selected) if last_selected else None,
                            blocking_date=blocking, blocking_event_id=event_digest(p.trigger_id, blocking) if blocking else None,
                            next_eligible_date=end, horizon_end_date=end, active_window=end is not None and cutoff < end)
            if pd.isna(current.atr_rank):
                results.append(_unavailable(p, "missing_input", "Insufficient contiguous valid ATR readings for full lookback", last, SignalEvidence(**evidence)))
                continue
            rank = int(current.atr_rank)
            qualifies = rank <= p.top_count and raw_atr > 0
            evidence.update(rank=rank, candidate=qualifies, selected=selected_today)
            enter, no_entry = entry_states(p.position_side)
            state, code, reason = ((enter, "triggered", "Current completed BTC candidate selected for this horizon") if selected_today else
                                   (no_entry, "overlap_suppressed", "Prior selected BTC event blocks this horizon") if qualifies else
                                   (no_entry, "not_triggered", "Current completed BTC ATR does not qualify"))
            results.append(LiveEvaluationResult(parameter=p, latest_completed_candle_date=last, state=state,
                                                reason_code=code, reason=reason, evidence=SignalEvidence(**evidence)))
        except Exception as exc:
            results.append(_unavailable(p, "evaluation_error", f"BTC parameter evaluation failed: {exc}", last))
    return tuple(results)


def evaluate_live_shortlist(shortlist: PublishedShortlist, *, data_dir: Path = DEFAULT_DATA_DIR,
                            request_id: str | None = None, clock=utcnow) -> LiveSnapshot:
    shortlist = PublishedShortlist.model_validate_json(shortlist.model_dump_json())
    requested = clock()
    cutoff = latest_completed_day(requested)
    source = futures_source_path(data_dir)
    fingerprint = None
    try:
        with closing(open_database_for_read(TIMEFRAME, data_dir=data_dir)) as con:
            frame = read_completed_history(con, BENCHMARK, cutoff, start=shortlist.replay_anchor)
        if frame.empty:
            coverage = SourceCoverage(source_path=str(source), status="missing")
        else:
            first, last = frame.time.iloc[0].date(), frame.time.iloc[-1].date()
            coverage = SourceCoverage(source_path=str(source), first_completed_date=first, last_completed_date=last,
                                      valid_candle_count=len(frame), missing_day_count=(last-first).days+1-len(frame),
                                      anchor_present=first == shortlist.replay_anchor,
                                      status="stale" if last < cutoff else "complete" if first == shortlist.replay_anchor else "missing")
            fingerprint = history_fingerprint(BENCHMARK, frame)
        results = evaluate_as_of(frame, shortlist.parameters, cutoff)
    except FileNotFoundError as exc:
        fingerprint = None
        coverage = SourceCoverage(source_path=str(source), status="missing")
        results = tuple(_unavailable(p, "missing_input", str(exc)) for p in shortlist.parameters)
    except Exception as exc:
        fingerprint = None
        coverage = SourceCoverage(source_path=str(source), status="error")
        results = tuple(_unavailable(p, "evaluation_error", f"Cannot read completed BTC futures data: {exc}") for p in shortlist.parameters)
    calculated = clock()
    if latest_completed_day(calculated) != cutoff:
        raise ValueError("UTC completed-day boundary changed during evaluation")
    errors = sum(r.reason_code == "evaluation_error" for r in results)
    status = "failed" if errors == len(results) else "partial" if errors else "complete"
    return LiveSnapshot(methodology_version=shortlist.methodology_version, run_id=f"btc-atr-alt-run-{uuid4().hex}",
                        request=LiveRequest(request_id=request_id or f"btc-atr-alt-live-{uuid4().hex}",
                                            shortlist_version=shortlist.shortlist_version, requested_at=requested),
                        shortlist=shortlist, calculated_at=calculated, cutoff_date=cutoff,
                        input_fingerprint_sha256=fingerprint, coverage=coverage, completion_status=status,
                        unavailable_count=sum(r.state == "UNAVAILABLE" for r in results), results=results)


def write_live_snapshot(snapshot: LiveSnapshot, destination: Path, *, clock=utcnow) -> Path:
    checked = LiveSnapshot.model_validate_json(snapshot.model_dump_json())
    source_artifact = Path(checked.shortlist.source_artifact.artifact_path)
    candle_path = Path(checked.coverage.source_path)
    destination = protect_output(destination, source_artifact, source_artifact.with_suffix(".json"), candle_path)
    if destination.is_relative_to(candle_path.resolve().parent.parent) or destination.is_relative_to(DEFAULT_DATA_DIR.resolve()):
        raise ValueError("Live output must be outside source candle data")
    # A new file may retain diagnostic error evidence; an existing successful
    # snapshot is never replaced by a failed or partial evaluation.
    def check():
        if latest_completed_day(clock()) != checked.cutoff_date:
            raise ValueError("UTC completed-day boundary changed before publication")
        if destination.exists():
            LiveSnapshot.model_validate_json(destination.read_bytes())
            if checked.completion_status != "complete":
                raise ValueError("Failed or partial evaluation cannot replace an existing snapshot")
    return write_json_atomic(destination, checked.model_dump(mode="json"), before_replace=check)


def run_live(shortlist_path, output, data_dir, *, request_id=None, clock=utcnow):
    shortlist_path = shortlist_path.expanduser().resolve()
    shortlist = load_shortlist(shortlist_path)
    artifact_path = Path(shortlist.source_artifact.artifact_path)
    data_dir = data_dir.expanduser().resolve()
    source = futures_source_path(data_dir)
    output = protect_output(output, shortlist_path, artifact_path, artifact_path.with_suffix(".json"), source)
    if output.is_relative_to(data_dir) or output.is_relative_to(DEFAULT_DATA_DIR.resolve()):
        raise ValueError("Live output must be outside source candle data")
    snapshot = evaluate_live_shortlist(shortlist, data_dir=data_dir, request_id=request_id, clock=clock)
    write_live_snapshot(snapshot, output, clock=clock)
    print(f"Live snapshot: {output} | cutoff {snapshot.cutoff_date} | {snapshot.completion_status}")
    enter, no_entry = entry_states(shortlist.parameters[0].position_side)
    print(f"{enter}: {sum(r.state == enter for r in snapshot.results)}; {no_entry}: {sum(r.state == no_entry for r in snapshot.results)}; UNAVAILABLE: {snapshot.unavailable_count}")
    return snapshot


def main(argv=None, *, rank_tail: RankTail = "top", position_side: PositionSide = "long") -> int:
    methodology_for_tail(rank_tail, position_side)
    argv = list(sys.argv[1:] if argv is None else argv)
    mode = argv.pop(0) if argv and argv[0] in {"sweep", "list-parameters", "shortlist", "live"} else "sweep"
    script = {("top", "long"): Path(__file__).name,
              ("bottom", "long"): "06a_btc_alt_atr_bottom.py",
              ("top", "short"): "06b_btc_alt_atr_short.py",
              ("bottom", "short"): "06c_btc_alt_atr_bottom_short.py"}[rank_tail, position_side]
    description = (__doc__ if (rank_tail, position_side) == ("top", "long") else
                   f"Measure {position_side} altcoin trades after BTC ATR {rank_tail} ranks.")
    parser = argparse.ArgumentParser(prog=f"{script} {mode}", description=description if mode == "sweep" else f"BTC ATR / altcoin standalone {mode}")
    if mode == "sweep":
        parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
        parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
        parser.add_argument("--batches-db", type=Path, default=DEFAULT_BATCHES_DB)
        parser.add_argument("--symbols", help="Optional comma-separated subset of batch altcoins")
        parser.add_argument(f"--{rank_tail}-count", dest="top_count", type=int, help=f"Run only this {rank_tail} count (default grid: {GRID_TOP_COUNTS})")
        parser.add_argument("--lookback", type=int, help=f"Run only this lookback (default grid: {GRID_LOOKBACKS})")
        parser.add_argument("--as-of", type=date.fromisoformat, help="Historical completed UTC cutoff (YYYY-MM-DD)")
        parser.add_argument("--legacy-csv", action="store_true", help="Also export per-combination legacy CSV files")
    elif mode in {"list-parameters", "shortlist"}:
        parser.add_argument("--artifact", type=Path, required=True)
        if mode == "shortlist":
            parser.add_argument("--parameter-id", action="append", required=True)
            parser.add_argument("--output", type=Path, required=True)
    else:
        parser.add_argument("--shortlist", type=Path, required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
        parser.add_argument("--request-id")
    args = parser.parse_args(argv)
    try:
        if mode == "sweep":
            symbols = None if args.symbols is None else [s.strip().upper() for s in args.symbols.split(",")]
            if symbols is not None and any(not s for s in symbols):
                parser.error("--symbols requires one or more comma-separated symbols")
            run_grid(args.data_dir, args.output_dir, symbols, batches_db=args.batches_db,
                     top_counts=(args.top_count,) if args.top_count is not None else GRID_TOP_COUNTS,
                     lookbacks=(args.lookback,) if args.lookback is not None else GRID_LOOKBACKS,
                     as_of=args.as_of, legacy_csv=args.legacy_csv, rank_tail=rank_tail, position_side=position_side)
        elif mode == "list-parameters":
            artifact = validate_artifact(args.artifact)
            artifact_tail, artifact_side = METHODOLOGY_SETTINGS[artifact.metadata["methodology_version"]]
            columns = ["parameter_id", "top_count", "lookback_bars", "horizon_bars", "status", "event_freq", "alt_close", "btc_close", "median_change_pct", "coverage_pct"]
            if artifact_side == "short":
                columns += ["mean_return_pct", "median_return_pct"]
            print(f"Sweep: {artifact.metadata['sweep_id']} | cutoff {artifact.metadata['candle_cutoff_date']} | {artifact_side.upper()}")
            table = pd.DataFrame(artifact.parameter_rows, columns=columns)
            if artifact_tail == "bottom":
                table = table.rename(columns={"top_count": "bottom_count"})
            print(table.to_string(index=False, float_format=lambda value: f"{value:.2f}"))
        elif mode == "shortlist":
            manifest = publish_shortlist(args.artifact, args.parameter_id, args.output)
            print(f"Shortlist: {args.output.resolve()} | {manifest.shortlist_version} | {len(manifest.parameters)} parameters")
        else:
            snapshot = run_live(args.shortlist, args.output, args.data_dir, request_id=args.request_id)
            return 0 if snapshot.completion_status == "complete" else 2
    except (CandleStoreError, duckdb.Error, FileNotFoundError, OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
