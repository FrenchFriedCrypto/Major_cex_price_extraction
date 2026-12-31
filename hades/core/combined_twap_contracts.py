"""Wire contracts for the two standalone combined TWAP applications."""

from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from core.combined_twap_identity import APPS, METHODOLOGY, Parameter
from core.transaction_csv import stable_id

CombinedAppId = Literal["combined-twap", "combined-twap-long-short"]


class Wire(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    schema_version: Literal[1] = 1


class CombinedSource(Wire):
    artifact_path: str
    artifact_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    artifact_schema_version: Literal[1] = 1
    generated_at: AwareDatetime
    sweep_id: str
    source_fingerprint: str = Field(pattern=r"^[a-f0-9]{64}$")


class CombinedShortlist(Wire):
    app_id: CombinedAppId
    methodology_version: str
    shortlist_version: str = Field(pattern=r"^[a-f0-9]{64}$")
    created_at: AwareDatetime
    source_artifact: CombinedSource
    parameters: list[Parameter] = Field(min_length=1, max_length=10000)

    @classmethod
    def publish(cls, app_id, source_artifact, parameters, created_at):
        fields = dict(
            schema_version=1,
            app_id=app_id,
            methodology_version=METHODOLOGY[app_id],
            created_at=created_at.isoformat(),
            source_artifact=source_artifact.model_dump(mode="json"),
            parameters=[p.model_dump(mode="json") for p in parameters],
        )
        fields["shortlist_version"] = cls.version(fields)
        return cls.model_validate(fields)

    @staticmethod
    def version(fields):
        # Normalize datetime representation to Pydantic JSON's UTC spelling.
        fields = dict(fields)
        fields["created_at"] = (
            datetime.fromisoformat(fields["created_at"])
            .astimezone(timezone.utc)
            .isoformat()
        )
        return sha256(
            json.dumps(
                fields, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        ).hexdigest()

    @model_validator(mode="after")
    def valid(self):
        if (
            self.methodology_version != METHODOLOGY[self.app_id]
            or self.created_at < self.source_artifact.generated_at
            or len({p.key for p in self.parameters}) != len(self.parameters)
            or any(p.app_id != self.app_id for p in self.parameters)
            or self.shortlist_version
            != self.version(self.model_dump(mode="json", exclude={"shortlist_version"}))
        ):
            raise ValueError("invalid combined publication identity")
        return self


class Candidate(Wire):
    symbol: str
    retest_date: date
    activation_date: date
    opens: tuple[date, ...] = Field(min_length=1, max_length=3650)
    exit_date: date


class Decision(Wire):
    event_id: str
    parameter_id: str
    direction: Literal["crash", "spike"]
    position_side: Literal["long", "short"]
    trigger_date: date
    signal_date: date
    admission_end: date
    busy_until: date
    candidates: list[Candidate]
    denominator_count: int = Field(ge=1)
    retested_count: int = Field(ge=1)
    accepted: bool
    blocking_event_id: str | None
    blocking_until: date | None


class CombinedResult(Wire):
    parameter: Parameter
    latest_completed_candle_date: date | None
    cutoff_date: date
    state: Literal["LONG", "SHORT", "NO SIGNAL", "UNAVAILABLE"]
    reason_code: Literal[
        "triggered", "not_triggered", "missing_input", "stale_input", "evaluation_error"
    ]
    reason: str = Field(min_length=1, max_length=500)
    events: list[Decision] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_decisions(self):
        p, cutoff = self.parameter, self.cutoff_date
        if self.state == "UNAVAILABLE":
            if self.events or self.reason_code not in {
                "missing_input",
                "stale_input",
                "evaluation_error",
            }:
                raise ValueError(
                    "unavailable combined result cannot authorize selection"
                )
            return self
        if self.latest_completed_candle_date != cutoff:
            raise ValueError("available result must use completed cutoff")
        keys = set()
        active = None
        if self.events != sorted(
            self.events,
            key=lambda e: (e.signal_date, e.trigger_date, e.direction, e.event_id),
        ):
            raise ValueError("unordered combined event stream")
        for e in self.events:
            expected_id = stable_id(
                p.app_id + "-event", p.parameter_id, e.direction, e.trigger_date
            )
            expected_side = (
                "short" if p.app_id == APPS[1] and e.direction == "spike" else "long"
            )
            admission = min(
                e.signal_date + timedelta(days=p.admission_days),
                e.trigger_date + timedelta(days=p.retest_window_days),
            )
            if (
                e.event_id in keys
                or e.event_id != expected_id
                or e.parameter_id != p.key
                or e.position_side != expected_side
                or not p.replay_start_date <= e.trigger_date < e.signal_date <= cutoff
                or e.admission_end != admission
                or e.signal_date > admission
                or not 1 <= e.retested_count <= e.denominator_count <= p.volume_top_n
                or e.retested_count / e.denominator_count < p.breadth_threshold - 1e-12
            ):
                raise ValueError("combined event identity or timing mismatch")
            keys.add(e.event_id)
            if (
                len({c.symbol for c in e.candidates}) != len(e.candidates)
                or len(e.candidates) > e.denominator_count
                or sum(c.retest_date <= e.signal_date for c in e.candidates)
                != e.retested_count
            ):
                raise ValueError("duplicate candidate")
            for c in e.candidates:
                if (
                    c.symbol not in p.altcoins
                    or not e.trigger_date < c.retest_date <= min(admission, cutoff)
                    or c.activation_date != max(c.retest_date, e.signal_date)
                    or c.opens
                    != tuple(
                        c.activation_date + timedelta(days=p.entry_delay_days + i)
                        for i in range(p.entry_split_days)
                    )
                    or c.exit_date != c.opens[-1] + timedelta(days=p.horizon_days)
                ):
                    raise ValueError("combined candidate schedule mismatch")
            if not e.candidates or e.busy_until != max(
                e.admission_end, *(c.exit_date for c in e.candidates)
            ):
                raise ValueError("combined basket reservation mismatch")
            accept = active is None or e.signal_date > active.busy_until
            if (
                e.accepted != accept
                or e.blocking_event_id != (None if accept else active.event_id)
                or e.blocking_until != (None if accept else active.busy_until)
            ):
                raise ValueError("combined overlap decision mismatch")
            if accept:
                active = e
        sides = {
            e.position_side
            for e in self.events
            if e.accepted
            for c in e.candidates
            if cutoff + timedelta(days=1) in c.opens
        }
        expected = (
            "LONG" if "long" in sides else "SHORT" if "short" in sides else "NO SIGNAL"
        )
        if self.state != expected or self.reason_code != (
            "not_triggered" if expected == "NO SIGNAL" else "triggered"
        ):
            raise ValueError("combined headline does not match scheduled opens")
        return self


class CombinedRequest(Wire):
    app_id: CombinedAppId
    request_id: str
    shortlist_version: str
    requested_at: AwareDatetime


class CombinedSnapshot(Wire):
    run_id: str
    request: CombinedRequest
    shortlist: CombinedShortlist
    methodology_version: str
    calculated_at: AwareDatetime
    cutoff_date: date
    completion_status: Literal["complete", "partial", "failed"]
    results: list[CombinedResult]

    @model_validator(mode="after")
    def valid(self):
        if (
            self.request.app_id != self.shortlist.app_id
            or self.request.shortlist_version != self.shortlist.shortlist_version
            or self.methodology_version != self.shortlist.methodology_version
            or not self.shortlist.created_at
            <= self.request.requested_at
            <= self.calculated_at
            or self.cutoff_date
            != self.calculated_at.astimezone(timezone.utc).date() - timedelta(days=1)
            or {r.parameter for r in self.results} != set(self.shortlist.parameters)
            or len(self.results) != len(self.shortlist.parameters)
            or any(r.cutoff_date != self.cutoff_date for r in self.results)
        ):
            raise ValueError("combined snapshot does not match publication or cutoff")
        unavailable = sum(r.state == "UNAVAILABLE" for r in self.results)
        expected = (
            "failed"
            if unavailable == len(self.results)
            else "partial"
            if unavailable
            else "complete"
        )
        if self.completion_status != expected:
            raise ValueError(
                "combined snapshot completion disagrees with result coverage"
            )
        return self

    @property
    def triggered_parameter_count(self):
        return sum(r.state == "LONG" for r in self.results)

    @property
    def short_parameter_count(self):
        return sum(r.state == "SHORT" for r in self.results)

    @property
    def short_market_count(self):
        return len(
            {
                c.symbol
                for r in self.results
                if r.state == "SHORT"
                for e in r.events
                if e.accepted
                for c in e.candidates
                if r.cutoff_date + timedelta(days=1) in c.opens
            }
        )

    @property
    def triggered_market_count(self):
        return len(
            {
                c.symbol
                for r in self.results
                if r.state == "LONG"
                for e in r.events
                if e.accepted
                for c in e.candidates
                if r.cutoff_date + timedelta(days=1) in c.opens
            }
        )


def result_for(engine, p, day, prior=None):
    issues = engine.live_issues(p)
    valid = engine.valid[p.benchmark_symbol]
    last = valid.index[valid][-1].date() if valid.any() else None
    if last is not None and last < day:
        return CombinedResult(
            parameter=p,
            latest_completed_candle_date=last,
            cutoff_date=day,
            state="UNAVAILABLE",
            reason_code="stale_input",
            reason=f"Benchmark last completed candle {last}; need {day}",
        )
    if issues:
        return CombinedResult(
            parameter=p,
            latest_completed_candle_date=None,
            cutoff_date=day,
            state="UNAVAILABLE",
            reason_code="missing_input",
            reason="; ".join(issues)[:500],
        )
    events = engine.decisions(p)
    if prior is not None:
        if (
            prior.parameter != p
            or prior.cutoff_date >= day
            or prior.state == "UNAVAILABLE"
        ):
            raise ValueError("invalid prior combined decision state")
        # Preserve every committed signal and candidate, adding only later causal
        # admissions. A historical candle correction is never a second capture.
        old = [e.model_dump(exclude={"schema_version"}) for e in prior.events]
        for event in old:
            event["candidates"] = [
                {k: v for k, v in c.items() if k != "schema_version"}
                for c in event["candidates"]
            ]
        fresh = {e["event_id"]: e for e in events}
        for event in old:
            current = fresh.get(event["event_id"])
            if current:
                known = {c["symbol"] for c in event["candidates"]}
                event["candidates"] += [
                    c
                    for c in current["candidates"]
                    if c["symbol"] not in known
                    and c["activation_date"] > prior.cutoff_date
                ]
                event["busy_until"] = max(
                    event["admission_end"],
                    *(c["exit_date"] for c in event["candidates"]),
                )
        events = old + [
            e
            for e in events
            if e["signal_date"] > prior.cutoff_date
            and e["event_id"] not in {r["event_id"] for r in old}
        ]
        events.sort(
            key=lambda e: (
                e["signal_date"],
                e["trigger_date"],
                e["direction"],
                e["event_id"],
            )
        )
        active = None
        for e in events:
            accepted = active is None or e["signal_date"] > active["busy_until"]
            e.update(
                accepted=accepted,
                blocking_event_id=None if accepted else active["event_id"],
                blocking_until=None if accepted else active["busy_until"],
            )
            if accepted:
                active = e
    sides = {
        e["position_side"]
        for e in events
        if e["accepted"]
        for c in e["candidates"]
        if day + timedelta(days=1) in c["opens"]
    }
    state = "LONG" if "long" in sides else "SHORT" if "short" in sides else "NO SIGNAL"
    return CombinedResult(
        parameter=p,
        latest_completed_candle_date=day,
        cutoff_date=day,
        state=state,
        reason_code="not_triggered" if state == "NO SIGNAL" else "triggered",
        reason="Scheduled next-open slices" if sides else "No next-open slices",
        events=events,
    )
