"""Owned portfolio lifecycle, durable scheduling and transactional result ingestion."""

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
from uuid import uuid4

from .contracts import digest
from .simulation_adapters import ADAPTERS
from .simulation_adapters.base import CaptureContext, SingleEntry
from .simulation_adapters.crash_twap import activated_crash_candidates as activated_crash_candidates
from .simulation_adapters.intraday import valid_intraday_touch as valid_intraday_touch
from .simulation_validation import source_price, validate_result_scope
from .output_contracts import LOW_VOLATILITY_METHODOLOGY_VERSION
from .portfolio import SimulationLedger, activity_text_code, encoded, utc_text
from .trade_history import CompletedTradeHistory
from .portfolio_models import (
    APP_IDS, FIVE_MINUTE_APPS, SIDE_APPS, side_policy,
    IDENTITIES,
    MARKETS,
    SourceBinding,
    SourceDescriptor,
    leg_key,
    strategy_work_key,
)
from .shortlists import ActiveShortlistPointer
from .simulation_contracts import (
    CalculationRequest,
    CalculationResult,
    PriceQuery,
    StrategyScope,
)

SIMULATED_APPS = APP_IDS
WORK_DUE = "(w.next_due_at IS NULL OR (w.next_due_at<=? AND (NOT ? OR w.state!='waiting_source')))"


def app_order(next_app):
    start = SIMULATED_APPS.index(next_app)
    return SIMULATED_APPS[start:] + SIMULATED_APPS[:start]


class SimulationConflict(ValueError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


def due_strategy_scopes(c, app, now, managed=False):
    """An older unresolved app day blocks later days, including during backoff."""
    oldest = c.execute(
        "SELECT MIN(s.strategy_day) FROM sim_work w JOIN sim_scope s USING(work_key) JOIN sim_membership m ON m.id=s.membership_id LEFT JOIN sim_outcome o USING(work_key) WHERE w.app_id=? AND o.work_key IS NULL AND m.removed_at IS NULL",
        (app,),
    ).fetchone()[0]
    if oldest is None:
        return []
    return c.execute(
        f"SELECT w.work_key,s.strategy_day,m.* FROM sim_work w JOIN sim_scope s USING(work_key) JOIN sim_membership m ON m.id=s.membership_id LEFT JOIN sim_outcome o USING(work_key) WHERE w.app_id=? AND s.strategy_day=? AND o.work_key IS NULL AND m.removed_at IS NULL AND {WORK_DUE} ORDER BY w.work_key LIMIT 10000",
        (app, oldest, now, managed),
    ).fetchall()


def discovery_due(now, next_discovery_at):
    return next_discovery_at is None or now >= next_discovery_at


def mark_refresh_due(mark, basis_revision, completed_day, now, market_update_at=None):
    if mark is None or mark["basis_revision"] != basis_revision:
        return True
    body = json.loads(mark["body"])
    if body["expected_completed_candle_date"] != completed_day:
        return True
    checked_at = datetime.fromisoformat(body["assessment_at"])
    if market_update_at is not None:
        return checked_at < market_update_at
    return (now - checked_at).total_seconds() >= 300


def selected_entry_field(app_id, parameter):
    adapter = ADAPTERS[app_id]
    if not isinstance(adapter, SingleEntry):
        raise KeyError(app_id)
    return adapter.entry_field(parameter)


class Simulation:
    def __init__(self, store, manifests, source_roots, runtime_session_id):
        self.store, self.manifests = store, manifests
        self.apps = tuple(app for app in APP_IDS if app in manifests)
        self.ledger = SimulationLedger(store)
        self.trade_history = CompletedTradeHistory(store)
        self.store.simulation_trade_closed = self.trade_history.notify
        self.source_roots = {app: Path(source_roots[app]).resolve() for app in self.apps}
        self.sources = {
            app: SourceDescriptor(
                venue="Binance",
                market_type=MARKETS[app],
                declared_root=str(Path(source_roots[app]).resolve()),
                source_timeframe="5m" if app in FIVE_MINUTE_APPS else "1d",
                mark_derivation="complete_5m_day_close"
                if app in FIVE_MINUTE_APPS
                else "native_daily_close",
            ).model_dump(mode="json")
            for app in self.apps
        }
        with store.connection() as c:
            aliases = c.execute(
                "SELECT app_id,logical_source_json,physical_root FROM sim_restore_alias"
            ).fetchall()
            saved_sources = {
                row["app_id"]: json.loads(row["source_json"])
                for row in c.execute("SELECT app_id,source_json FROM sim_app_config")
            }
        for alias in aliases:
            app = alias["app_id"]
            logical = SourceDescriptor.model_validate_json(alias["logical_source_json"])
            if (app in self.sources and logical.model_dump(mode="json") == saved_sources.get(app)
                    and logical.market_type == MARKETS[app]
                    and Path(source_roots[app]).resolve()
                    == Path(alias["physical_root"]).resolve()):
                self.sources[app] = logical.model_dump(mode="json")
        self.runtime_session_id, self.runtime_revision = runtime_session_id, 0
        self.phase, self.coordinator = "recovering", None
        self.next_app = SIMULATED_APPS[0]
        self._next_discovery_at = None
        self._market_idle_until = None
        self.wake = threading.Event()
        self.store.simulation_guard = self.guard
        for app, manifests_store in manifests.items():
            manifests_store.owner_store = store
            manifests_store.activation_handler = (
                lambda pointer, manifest, app=app: self.activate(app, pointer, manifest)
            )

    def now(self):
        return utc_text(self.store.clock())

    def today(self):
        return datetime.fromisoformat(self.now()).date()

    @property
    def managed_market_updates(self):
        updater = getattr(self, "updater", None)
        return updater is not None and updater.enabled

    def market_assessment_at(self):
        """Use the last finished acquisition as the eligibility cutoff."""
        return self.updater.completed_at if self.managed_market_updates else self.store.clock()

    @contextmanager
    def write(self):
        with self.ledger.atomic():
            with self.store.connection(True) as c:
                yield c

    def changed(self, c):
        self.store.simulation_changed(c)
        self.store.after_commit(self.request_discovery)

    def request_discovery(self):
        self._next_discovery_at = None
        self._market_idle_until = None
        self.wake.set()

    def _configuration_ready(self, c, app):
        config = c.execute(
            "SELECT source_json,pointer_json,projection_state,manifest_json FROM sim_app_config WHERE app_id=?",
            (app,),
        ).fetchone()
        if (config is None or config["projection_state"] != "complete"
                or json.loads(config["source_json"]) != self.sources[app]):
            return False
        if (app == "low-volatility" and config["manifest_json"] and
                json.loads(config["manifest_json"])["methodology_version"] != LOW_VOLATILITY_METHODOLOGY_VERSION):
            return False
        desired = c.execute(
            "SELECT pointer_json,projection_state FROM sim_publication WHERE mode=? AND app_id=?",
            (self.store.mode, app),
        ).fetchone()
        if desired is not None and desired["projection_state"] != "complete":
            return False
        try:
            pointer = self.manifests[app].pointer()
        except (OSError, ValueError):
            return False
        actual = pointer.model_dump(mode="json") if pointer else None
        saved = json.loads(config["pointer_json"]) if config["pointer_json"] else None
        committed = json.loads(desired["pointer_json"]) if desired else saved
        return actual == saved == committed

    def guard(self, c, *, capture=False, app=None):
        if self.phase != "ready":
            raise SimulationConflict(
                "runtime_unavailable",
                "Runtime is recovering or quiescing; financial acceptance is held.",
            )
        self.store.ownership.check(self.store.root, self.store.mode)
        if capture and c is not None:
            if app not in SIMULATED_APPS:
                raise SimulationConflict("configuration_unavailable", "Adapter is not implemented.")
            if not self._configuration_ready(c, app):
                raise SimulationConflict(
                    "configuration_unavailable",
                    "Source binding or publication projection must be reconciled.",
                )

    def activity(
        self,
        c,
        kind,
        message,
        *,
        origin=None,
        app=None,
        lot=None,
        attempt=None,
        reference=None,
    ):
        basket, symbol = None, None
        if lot:
            row = c.execute(
                "SELECT l.basket_id,s.body FROM sim_lot l JOIN sim_source_binding s ON s.id=l.source_binding_id WHERE l.id=?",
                (lot,),
            ).fetchone()
            if row:
                basket, symbol = row[0], json.loads(row[1])["symbol"]
        c.execute(
            """INSERT OR IGNORE INTO sim_activity
               (id,origin,kind,app_id,lot_id,basket_id,symbol,attempt_id,processed_at,reference_date,body,message_code)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                uuid4().hex,
                origin or uuid4().hex,
                kind,
                app,
                lot,
                basket,
                symbol,
                attempt,
                self.now(),
                reference,
                encoded({}),
                activity_text_code(c, message[:3000]),
            ),
        )

    def _settings(self, c):
        row = c.execute(
            "SELECT * FROM sim_operational_settings ORDER BY revision DESC LIMIT 1"
        ).fetchone()
        if row and (type(row["calculation_timeout_seconds"]) is not int
                    or not 1 <= row["calculation_timeout_seconds"] <= 900
                    or type(row["revision"]) is not int or row["revision"] < 1):
            raise SimulationConflict(
                "configuration_unavailable", "Saved calculation settings are invalid."
            )
        return (
            dict(
                calculation_timeout_seconds=row["calculation_timeout_seconds"],
                operational_revision=row["revision"],
                updated_at=row["updated_at"],
                persisted=True,
            )
            if row
            else dict(
                calculation_timeout_seconds=600,
                operational_revision=0,
                updated_at=None,
                persisted=False,
            )
        )

    def _control(self, c):
        row = c.execute(
            "SELECT * FROM sim_portfolio WHERE mode=?", (self.store.mode,)
        ).fetchone()
        state = row["control_state"] if row else "not_started"
        ready = self.phase == "ready"
        def accepted_at(command):
            result = c.execute(
                "SELECT json_extract(receipt_json,'$.accepted_at') FROM sim_command_receipt WHERE mode=? AND kind='control' AND json_extract(receipt_json,'$.command')=? AND json_extract(receipt_json,'$.outcome')='accepted' ORDER BY rowid DESC LIMIT 1",
                (self.store.mode, command),
            ).fetchone()
            return result[0] if result else None

        permits = dict(
            capture=ready and state == "running",
            saved_buys=ready and state in ("running", "paused"),
            exits=ready and state in ("running", "paused"),
            valuation=ready and state in ("running", "paused"),
        )
        return dict(
            portfolio_id=row["id"] if row else None,
            state=state,
            control_state=state,
            control_revision=row["control_revision"] if row else 0,
            lifecycle_version="c4.capture-pause.v1",
            started_at=row["started_at"] if row else None,
            first_eligible_strategy_day=row["first_eligible_strategy_day"]
            if row
            else None,
            runtime_phase=self.phase,
            process_online=ready,
            pause_started_at=accepted_at("pause") if state == "paused" else None,
            stop_requested_at=accepted_at("stop") if state in ("stopping", "stopped") else None,
            stopped_at=(c.execute(
                """SELECT processed_at FROM sim_activity a LEFT JOIN sim_activity_text t ON t.code=a.message_code
                   WHERE a.kind='control' AND COALESCE(t.text,json_extract(a.body,'$.message')) LIKE 'Simulator stopped%'
                   ORDER BY processed_at DESC LIMIT 1"""
            ).fetchone() or [None])[0] if state == "stopped" else None,
            permits=permits,
            effective_permits=permits,
        )

    def _receipt(self, c, kind, key, payload):
        row = c.execute(
            "SELECT * FROM sim_command_receipt WHERE mode=? AND kind=? AND request_key=?",
            (self.store.mode, kind, key),
        ).fetchone()
        if row and row["payload_json"] != encoded(payload):
            raise SimulationConflict(
                kind + "_request_conflict",
                "This request key already accepted different inputs.",
            )
        return json.loads(row["receipt_json"]) if row else None

    def _save_receipt(self, c, kind, key, payload, receipt):
        c.execute(
            "INSERT INTO sim_command_receipt VALUES(?,?,?,?,?)",
            (self.store.mode, kind, key, encoded(payload), encoded(receipt)),
        )

    def settings(self, payload):
        if (not isinstance(payload, dict)
                or set(payload) != {
                    "settings_request_key", "expected_operational_revision",
                    "calculation_timeout_seconds",
                }
                or not isinstance(payload["settings_request_key"], str)
                or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", payload["settings_request_key"])
                or type(payload["expected_operational_revision"]) is not int
                or payload["expected_operational_revision"] < 0
                or type(payload["calculation_timeout_seconds"]) is not int
                or not 1 <= payload["calculation_timeout_seconds"] <= 900):
            raise ValueError("invalid_settings")
        with self.write() as c:
            key = payload["settings_request_key"]
            receipt = self._receipt(c, "settings", key, payload)
            if receipt:
                return receipt, True
            current = self._settings(c)
            if (
                current["operational_revision"]
                != payload["expected_operational_revision"]
            ):
                raise SimulationConflict(
                    "settings_revision_conflict",
                    "Settings changed; review the current revision.",
                )
            changed = (
                not current["persisted"]
                or current["calculation_timeout_seconds"]
                != payload["calculation_timeout_seconds"]
            )
            revision = current["operational_revision"] + int(changed)
            if changed:
                c.execute(
                    "INSERT INTO sim_operational_settings VALUES(?,?,?)",
                    (revision, payload["calculation_timeout_seconds"], self.now()),
                )
                c.execute(
                    "UPDATE sim_portfolio SET operational_revision=?", (revision,)
                )
                self.activity(
                    c,
                    "settings",
                    "Calculation timeout applies to new physical admissions.",
                )
                self.changed(c)
            receipt = dict(
                request_key=key,
                payload=payload,
                accepted_revision=revision,
                accepted_at=self.now(),
                outcome="accepted" if changed else "no_op",
            )
            self._save_receipt(c, "settings", key, payload, receipt)
            return receipt, False

    def _baselines(self, c):
        result = {}
        for app in self.apps:
            manifest = self.manifests[app].active()
            if app == "low-volatility" and manifest and manifest.methodology_version != LOW_VOLATILITY_METHODOLOGY_VERSION:
                manifest = None
            result[app] = dict(
                source=self.sources[app],
                parameters=[p.model_dump(mode="json") for p in manifest.parameters]
                if manifest
                else [],
                manifest_id=manifest.shortlist_version if manifest else None,
            )
        return result

    def control(self, payload):
        self.guard(None)
        with self.write() as c:
            key = payload["control_request_key"]
            receipt = self._receipt(c, "control", key, payload)
            if receipt:
                return receipt, True
            current = self._control(c)
            state, command = current["state"], payload["command"]
            target = payload["portfolio_id"]
            no_op = (
                state == "not_started"
                and command == "stop"
                or state == "running"
                and command in ("start", "resume")
                or state == "paused"
                and command == "pause"
                or state in ("stopping", "stopped")
                and command == "stop"
            )
            if target != current["portfolio_id"] and not (
                target is None
                and (
                    state == "not_started" or state == "running" and command == "start"
                )
            ):
                raise SimulationConflict(
                    "control_target_conflict", "Use the current portfolio identity."
                )
            if (
                not no_op
                and payload["expected_control_revision"] != current["control_revision"]
            ):
                raise SimulationConflict(
                    "control_revision_conflict",
                    "Control intent changed; review current state.",
                )
            if not no_op:
                transitions = {
                    ("running", "pause"): "paused",
                    ("running", "stop"): "stopping",
                    ("paused", "resume"): "running",
                    ("paused", "stop"): "stopping",
                    ("stopped", "start"): "running",
                }
                if state == "not_started" and command == "start":
                    pending = c.execute(
                        "SELECT app_id FROM sim_publication WHERE mode=? AND projection_state!='complete' LIMIT 1",
                        (self.store.mode,),
                    ).fetchone()
                    if pending:
                        raise SimulationConflict(
                            "configuration_projection_pending",
                            "Reconcile committed publication before the first Start.",
                        )
                    settings = self._settings(c)
                    baseline = self._baselines(c)
                    portfolio = self.ledger.initialize(self.store.clock(), baseline)
                    revision = settings["operational_revision"] or 1
                    c.execute(
                        "UPDATE sim_portfolio SET operational_revision=?", (revision,)
                    )
                    for app in self.apps:
                        manifest = self.manifests[app].active()
                        if app == "low-volatility" and manifest and manifest.methodology_version != LOW_VOLATILITY_METHODOLOGY_VERSION:
                            manifest = None
                        pointer = self.manifests[app].pointer()
                        c.execute(
                            "INSERT INTO sim_app_config VALUES(?,?,?,?,?,?,?)",
                            (
                                portfolio["id"],
                                app,
                                1,
                                manifest.model_dump_json() if manifest else None,
                                encoded(self.sources[app]),
                                pointer.model_dump_json() if pointer else None,
                                "complete",
                            ),
                        )
                        self._members(
                            c,
                            portfolio["id"],
                            app,
                            manifest,
                            1,
                            self.today().isoformat(),
                        )
                    revision = 1
                elif (state, command) in transitions:
                    c.execute(
                        "UPDATE sim_portfolio SET control_state=?,control_revision=control_revision+1",
                        (transitions[state, command],),
                    )
                    revision = current["control_revision"] + 1
                else:
                    raise SimulationConflict(
                        "control_state_conflict",
                        "Command is not valid in the current state.",
                    )
                if command in ("pause", "stop"):
                    rows = c.execute(
                        "SELECT id FROM sim_attempt WHERE request_json IS NOT NULL AND state='pending'"
                        + (" AND kind='strategy'" if command == "pause" else "")
                    ).fetchall()
                    for row in rows:
                        self._failure(c, row[0], 'Queued calculation released by ' + command,
                                      control=True)
                self.activity(
                    c,
                    "control",
                    command
                    + ": "
                    + (
                        "Capture paused; saved buys/exits/marks continue."
                        if command == "pause"
                        else "Durable intent accepted."
                    ),
                )
                self.changed(c)
            else:
                revision = current["control_revision"]
            receipt = dict(
                request_key=key,
                command=command,
                portfolio_id=self._control(c)["portfolio_id"],
                accepted_revision=revision,
                accepted_at=self.now(),
                outcome="no_op" if no_op else "accepted",
            )
            self._save_receipt(c, "control", key, payload, receipt)
            return receipt, False

    def _members(self, c, portfolio, app, manifest, revision, first_day):
        desired = {encoded(p.key): p for p in manifest.parameters} if manifest else {}
        previous = {
            r["parameter_key"]: r
            for r in c.execute(
                "SELECT * FROM sim_membership WHERE portfolio_id=? AND app_id=? AND removed_at IS NULL",
                (portfolio, app),
            )
        }
        for key, row in previous.items():
            if key not in desired or row["methodology_version"] != manifest.methodology_version:
                c.execute(
                    "UPDATE sim_membership SET removed_at=? WHERE id=?",
                    (self.now(), row["id"]),
                )
                for work in c.execute(
                    "SELECT w.work_key FROM sim_work w JOIN sim_scope s USING(work_key) LEFT JOIN sim_outcome o USING(work_key) WHERE s.membership_id=? AND o.work_key IS NULL",
                    (row["id"],),
                ).fetchall():
                    self._skip(c, work[0])
                previous[key] = None
        for key, parameter in desired.items():
            if not previous.get(key):
                identity = digest(["sim-membership-v1", portfolio, app, key, revision])
                c.execute(
                    "INSERT INTO sim_membership VALUES(?,?,?,?,?,?,?,NULL,?)",
                    (
                        identity,
                        portfolio,
                        app,
                        key,
                        parameter.model_dump_json(),
                        manifest.methodology_version,
                        first_day,
                        revision,
                    ),
                )

    def activate(self, app, pointer, manifest):
        if app == "low-volatility" and manifest and manifest.methodology_version != LOW_VOLATILITY_METHODOLOGY_VERSION:
            raise ValueError("A legacy Spot shortlist cannot activate Futures simulation")
        with self.write() as c:
            previous = c.execute(
                "SELECT * FROM sim_publication WHERE mode=? AND app_id=?",
                (self.store.mode, app),
            ).fetchone()
            if previous and previous["projection_state"] != "complete":
                raise SimulationConflict(
                    "configuration_projection_pending",
                    "Reconcile the previous activation before another publication.",
                )
            if previous:
                current_pointer = self.manifests[app].pointer()
                if (current_pointer is None or current_pointer.model_dump(mode="json")
                        != json.loads(previous["pointer_json"])):
                    raise SimulationConflict(
                        "configuration_projection_pending",
                        "Published pointer differs from the committed activation.",
                    )
            if (
                previous
                and json.loads(previous["pointer_json"])["shortlist_version"]
                == pointer.shortlist_version
            ):
                return
            revision = previous["revision"] + 1 if previous else 1
            c.execute(
                "INSERT INTO sim_publication VALUES(?,?,?,?,?,?,?) ON CONFLICT(mode,app_id) DO UPDATE SET revision=excluded.revision,effective_at=excluded.effective_at,pointer_json=excluded.pointer_json,manifest_json=excluded.manifest_json,projection_state=excluded.projection_state",
                (
                    self.store.mode,
                    app,
                    revision,
                    self.now(),
                    pointer.model_dump_json(),
                    manifest.model_dump_json() if manifest else None,
                    "pending",
                ),
            )
            portfolio = c.execute("SELECT * FROM sim_portfolio").fetchone()
            if portfolio:
                config = c.execute(
                    "SELECT activation_revision,source_json FROM sim_app_config WHERE portfolio_id=? AND app_id=?",
                    (portfolio["id"], app),
                ).fetchone()
                if config is None and app in SIDE_APPS:
                    self._ensure_side_config(c,portfolio,app)
                    config = c.execute("SELECT activation_revision,source_json FROM sim_app_config WHERE portfolio_id=? AND app_id=?",(portfolio["id"],app)).fetchone()
                activation = config[0] + 1
                saved_source = json.loads(config["source_json"])
                source = saved_source
                if (app == "low-volatility" and saved_source["market_type"] == "spot"
                        and self.sources[app]["market_type"] == "perpetual"):
                    # A new explicit publication switches future capture only. Each
                    # existing lot keeps its immutable original Spot source binding.
                    source = self.sources[app]
                c.execute(
                    "INSERT INTO sim_activation VALUES(?,?,?,?,?,?)",
                    (
                        portfolio["id"],
                        app,
                        activation,
                        self.now(),
                        encoded(
                            {
                                "pointer": pointer.model_dump(mode="json"),
                                "manifest": manifest.model_dump(mode="json")
                                if manifest
                                else None,
                                **({"previous_source": saved_source, "source": source}
                                   if source != saved_source else {}),
                            }
                        ),
                        "pending",
                    ),
                )
                c.execute(
                    "UPDATE sim_app_config SET activation_revision=?,manifest_json=?,pointer_json=?,projection_state=?,source_json=? WHERE portfolio_id=? AND app_id=?",
                    (
                        activation,
                        manifest.model_dump_json() if manifest else None,
                        pointer.model_dump_json(),
                        "pending",
                        encoded(source),
                        portfolio["id"],
                        app,
                    ),
                )
                self._members(
                    c,
                    portfolio["id"],
                    app,
                    manifest,
                    activation,
                    max(
                        self.today().isoformat(),
                        portfolio["first_eligible_strategy_day"],
                    ),
                )
            self.activity(
                c,
                "publication",
                "Publication membership committed; pointer projection pending.",
                app=app,
            )
            self.changed(c)
            self.store.after_commit(lambda: self.project(app))

    def project(self, app):
        with self.manifests[app]._lock:
            self._project_locked(app)

    def _project_locked(self, app):
        with self.store.connection() as c:
            row = c.execute(
                "SELECT * FROM sim_publication WHERE mode=? AND app_id=?",
                (self.store.mode, app),
            ).fetchone()
        if row is None:
            return
        self.store.ownership.check(self.store.root, self.store.mode)
        pointer = ActiveShortlistPointer.model_validate_json(row["pointer_json"])
        if row["projection_state"] == "complete":
            try:
                actual = self.manifests[app].pointer()
            except (OSError, ValueError):
                actual = None
            if actual == pointer:
                return
        self.manifests[app]._atomic_write(
            self.manifests[app].active_path, pointer.model_dump_json(indent=2) + "\n"
        )
        if row["projection_state"] == "complete":
            return
        with self.write() as c:
            c.execute(
                "UPDATE sim_publication SET projection_state='complete' WHERE mode=? AND app_id=? AND revision=?",
                (self.store.mode, app, row["revision"]),
            )
            c.execute(
                "UPDATE sim_app_config SET projection_state='complete' WHERE app_id=?",
                (app,),
            )
            c.execute(
                "UPDATE sim_activation SET projection_state='complete' WHERE app_id=? AND projection_state='pending'",
                (app,),
            )
            self.changed(c)

    def _skip(self, c, work):
        c.execute(
            "INSERT OR IGNORE INTO sim_outcome VALUES(?,'skipped_configuration',?,?)",
            (work, encoded({"reason": "removed_before_capture"}), self.now()),
        )
        c.execute(
            "UPDATE sim_work SET state='completed',reason='removed_before_capture' WHERE work_key=?",
            (work,),
        )

    def _ensure_side_config(self,c,portfolio,app):
        # Extend an already-started portfolio without rewriting its frozen
        # policy/start/baselines. Membership still requires explicit publication.
        c.execute("INSERT OR IGNORE INTO sim_app_policy VALUES(?,?,?)",(portfolio["id"],app,encoded(side_policy(app))))
        c.execute("INSERT OR IGNORE INTO sim_progress VALUES(?,?,?,NULL,NULL,?)",(portfolio["id"],app,"app","{}"))
        c.execute("INSERT OR IGNORE INTO sim_app_config VALUES(?,?,1,NULL,?,NULL,'complete')",
                  (portfolio["id"],app,encoded(self.sources[app])))

    def recover(self):
        with self.write() as c:
            portfolio=c.execute("SELECT * FROM sim_portfolio").fetchone()
            if portfolio:
                for app in self.apps:
                    if app in SIDE_APPS:
                        self._ensure_side_config(c,portfolio,app)
        for app in self.apps:
            try:
                self.project(app)
            except (OSError, ValueError):
                logging.exception(
                    "Simulation publication projection remains pending for %s", app
                )
        with self.write() as c:
            # Older runtimes may contain registered held results. Under the
            # disposable calculation policy neither they nor unregistered
            # files are ingestion authority. Retain historical rows, but
            # retry unfinished logical work with a fresh owned child.
            abandoned = c.execute(
                "SELECT id FROM sim_attempt WHERE request_json IS NOT NULL AND state IN ('running','held')"
            ).fetchall()
            for row in abandoned:
                self._failure(
                    c,
                    row[0],
                    "Interrupted by the previous process shutdown.",
                    control=True,
                )
            if abandoned:
                self.activity(
                    c,
                    "recovery",
                    "Abandoned physical attempts retained; logical work is retryable.",
                )
                self.changed(c)
            if self.store.simulation_projection is not None:
                for row in c.execute(
                    "SELECT id FROM sim_lot WHERE id NOT IN (SELECT lot_id FROM sim_read_lot)"
                ).fetchall():
                    self.store.simulation_projection(c, row[0])
                    self.changed(c)
        self.phase = "ready"
        self.runtime_revision += 1
        self.finish_stop()

    def quiesce(self):
        self.phase = "quiescing"
        self.runtime_revision += 1
        self.wake.set()

    def finish_stop(self):
        if (
            self.coordinator
            and self.coordinator.domain == "simulation"
            and self.coordinator.child
            and self.coordinator.child.poll() is None
        ):
            return
        with self.write() as c:
            if (
                c.execute(
                    "SELECT 1 FROM sim_portfolio WHERE control_state='stopping'"
                ).fetchone()
                and not c.execute(
                    "SELECT 1 FROM sim_attempt WHERE request_json IS NOT NULL AND state='running'"
                ).fetchone()
            ):
                c.execute(
                    "UPDATE sim_portfolio SET control_state='stopped',control_revision=control_revision+1"
                )
                self.activity(
                    c,
                    "control",
                    "Simulator stopped; process and unrelated jobs remain available.",
                )
                self.changed(c)

    def _failure(self, c, attempt, error, *, control=False):
        c.execute(
            "UPDATE sim_attempt SET state=?,error=?,ended_at=? WHERE id=?",
            ("interrupted" if control else "failed", error[:3000], self.now(), attempt),
        )
        rows = c.execute(
            "SELECT w.* FROM sim_work w JOIN sim_attempt_work a ON a.work_key=w.work_key WHERE a.attempt_id=? AND w.state NOT IN ('completed','completed_no_exposure','sealed')",
            (attempt,),
        ).fetchall()
        for row in rows:
            count = row["failure_count"] + int(not control)
            delay = 0 if control else self.retry_delay(count)
            due = utc_text(
                datetime.fromisoformat(self.now()) + timedelta(seconds=delay)
            )
            c.execute(
                "UPDATE sim_work SET state=?,reason=?,failure_count=?,next_due_at=? WHERE work_key=?",
                (
                    "pending"
                    if control
                    else "retry"
                    if count < 5
                    else "blocked_retryable",
                    error[:3000],
                    count,
                    due,
                    row["work_key"],
                ),
            )

    @staticmethod
    def retry_delay(count):
        return (5, 15, 60, 300)[count - 1] if 1 <= count <= 4 else 900

    def failure(self, attempt, error, *, control=False):
        with self.write() as c:
            owner = c.execute("SELECT app_id FROM sim_attempt WHERE id=?", (attempt,)).fetchone()
            self._failure(c, attempt, error, control=control)
            self.activity(
                c,
                "recovery" if control else "retry",
                error,
                app=owner[0] if owner else None,
                attempt=attempt,
            )
            self.changed(c)

    def _advance(self, c, portfolio, app):
        progress = c.execute(
            "SELECT resolved_day FROM sim_progress WHERE portfolio_id=? AND app_id=? AND scope_key='app'",
            (portfolio["id"], app),
        ).fetchone()
        day = (
            date.fromisoformat(progress[0]) + timedelta(days=1)
            if progress[0]
            else date.fromisoformat(portfolio["first_eligible_strategy_day"])
        )
        assessment = self.market_assessment_at()
        if assessment is None:
            return
        completed = assessment.astimezone(timezone.utc).date() - timedelta(days=1)
        if not self._configuration_ready(c, app):
            return
        # Empty days are configuration dispositions, not fabricated no-signal runs.
        for _ in range(100):
            if day > completed:
                return
            memberships = c.execute(
                "SELECT * FROM sim_membership WHERE portfolio_id=? AND app_id=? AND first_day<=? AND (removed_at IS NULL OR substr(removed_at,1,10)>=?) ORDER BY removed_at IS NULL DESC,first_day DESC,activation_revision DESC",
                (portfolio["id"], app, day.isoformat(), day.isoformat()),
            ).fetchall()
            pending = False
            succeeded = False
            considered = set()
            for member in memberships:
                parameter = IDENTITIES[app].model_validate_json(
                    member["parameter_json"]
                )
                key = strategy_work_key(
                    portfolio["id"],
                    self.store.mode,
                    app,
                    member["methodology_version"],
                    parameter.key,
                    day,
                )
                # Removal and re-addition on the same still-incomplete UTC day
                # can produce overlapping membership rows for that identity.
                # The current interval owns the new day's one natural scope;
                # an older retired interval must not dispose of it first.
                if key in considered:
                    continue
                considered.add(key)
                if not c.execute(
                    "SELECT 1 FROM sim_work WHERE work_key=?", (key,)
                ).fetchone():
                    c.execute(
                        "INSERT INTO sim_work(work_key,portfolio_id,kind,app_id,natural_json,state,due_at) VALUES(?,?,?,?,?,?,?)",
                        (
                            key,
                            portfolio["id"],
                            "strategy",
                            app,
                            encoded(
                                {
                                    "day": day.isoformat(),
                                    "parameter": parameter.model_dump(mode="json"),
                                }
                            ),
                            "pending",
                            utc_text(
                                datetime.combine(
                                    day + timedelta(days=1),
                                    datetime.min.time(),
                                    tzinfo=timezone.utc,
                                )
                            ),
                        ),
                    )
                    c.execute(
                        "INSERT INTO sim_scope VALUES(?,?,?)",
                        (key, member["id"], day.isoformat()),
                    )
                    self.changed(c)
                if member["removed_at"]:
                    if not c.execute(
                        "SELECT 1 FROM sim_outcome WHERE work_key=?", (key,)
                    ).fetchone():
                        self._skip(c, key)
                        self.changed(c)
                outcome = c.execute(
                    "SELECT disposition FROM sim_outcome WHERE work_key=?", (key,)
                ).fetchone()
                pending |= outcome is None
                succeeded |= bool(outcome and outcome[0] in ("captured", "no_signal"))
            if pending:
                return
            c.execute(
                "UPDATE sim_progress SET resolved_day=?,last_success_day=CASE WHEN ? THEN ? ELSE last_success_day END WHERE portfolio_id=? AND app_id=? AND scope_key='app'",
                (day.isoformat(), succeeded, day.isoformat(), portfolio["id"], app),
            )
            self.changed(c)
            day += timedelta(days=1)

    def _price_queries(self, c, portfolio, app):
        queries, works = [], []
        now = datetime.fromisoformat(self.now())
        now_text = utc_text(now)
        assessment = self.market_assessment_at()
        if assessment is None:
            return queries, works
        market_day = assessment.astimezone(timezone.utc).date()
        today = market_day.isoformat()
        completed = (market_day - timedelta(days=1)).isoformat()
        managed = self.managed_market_updates
        market_update_at = assessment if managed else None
        # Only potentially due lots need per-leg reconciliation. The SQL
        # predicate is a conservative prefilter; exact mark/retry/basis and
        # lot-coherent exit rules below remain authoritative. A one-second
        # margin avoids dropping a boundary due to SQLite date rounding.
        earliest_refresh = utc_text(market_update_at or (now - timedelta(seconds=299)))
        due_args = (now_text, managed)
        lots = c.execute(
            f"""SELECT l.*,s.body source_json,p.body projection,b.app_id,
                      m.basis_revision mark_basis_revision,m.body mark_body
               FROM sim_lot l JOIN sim_source_binding s ON s.id=l.source_binding_id
               JOIN sim_projection p ON p.lot_id=l.id JOIN sim_basket b ON b.id=l.basket_id
               LEFT JOIN sim_mark m ON m.lot_id=l.id
               WHERE b.app_id=? AND p.position_state IN ('pending_entry','open') AND (
                 EXISTS(SELECT 1 FROM sim_leg g JOIN sim_work w ON w.leg_id=g.id
                        WHERE g.lot_id=l.id AND g.status='planned' AND g.reference_date<=?
                          AND (g.reference_date<=? OR json_extract(g.reference_json,'$.phase')='open')
                          AND {WORK_DUE})
                 OR (json_extract(p.body,'$.remaining_quantity')<>'0' AND (
                   m.lot_id IS NULL OR m.basis_revision<>l.basis_revision
                   OR json_extract(m.body,'$.expected_completed_candle_date') IS NOT ?
                   OR julianday(json_extract(m.body,'$.assessment_at')) IS NULL
                   OR julianday(json_extract(m.body,'$.assessment_at'))<=julianday(?))))
               ORDER BY EXISTS(SELECT 1 FROM sim_leg g JOIN sim_work w ON w.leg_id=g.id
                               WHERE g.lot_id=l.id AND g.role='exit' AND g.status='planned'
                                 AND g.reference_date<=? AND {WORK_DUE}) DESC,
                        (SELECT MIN(g.reference_date) FROM sim_leg g JOIN sim_work w ON w.leg_id=g.id
                         WHERE g.lot_id=l.id AND g.status='planned' AND {WORK_DUE}),l.id""",
            (app, today, completed, *due_args, completed, earliest_refresh, completed, *due_args, *due_args),
        )
        leg_lots = mark_lots = 0
        for lot in lots:
            source = SourceBinding.model_validate_json(lot["source_json"])
            has_due_leg = False
            legs = c.execute(
                "SELECT g.*,w.work_key,w.next_due_at,w.state work_state FROM sim_leg g JOIN sim_work w ON w.leg_id=g.id WHERE g.lot_id=? AND g.status='planned' ORDER BY g.reference_date,g.side,g.sequence",
                (lot["id"],),
            ).fetchall()
            def work_due(leg):
                return leg["next_due_at"] is None or (
                    leg["next_due_at"] <= now_text
                    and not (managed and leg["work_state"] == "waiting_source")
                )

            due_exit = any(
                leg["role"] == "exit" and leg["reference_date"] <= completed
                and work_due(leg)
                for leg in legs
            )
            for leg in legs:
                reference = json.loads(leg["reference_json"])
                if (
                    leg["reference_date"]
                    > (
                        today
                        if reference["phase"] == "open"
                        else completed
                    )
                    or not work_due(leg)
                    and not (due_exit and leg["role"] == "entry"
                             and leg["reference_date"] <= completed)
                ):
                    continue
                if not has_due_leg and leg_lots >= 100:
                    break
                if not has_due_leg:
                    leg_lots += 1
                    has_due_leg = True
                queries.append(
                    PriceQuery(
                        key=leg["id"],
                        kind="leg",
                        source=source,
                        reference_date=leg["reference_date"],
                        phase=reference["phase"],
                        basis_revision=lot["basis_revision"],
                    )
                )
                works.append(leg["work_key"])
            projection = json.loads(lot["projection"])
            if projection["remaining_quantity"] != "0" and mark_lots < 200:
                mark = (dict(basis_revision=lot['mark_basis_revision'], body=lot['mark_body'])
                        if lot['mark_body'] is not None else None)
                stale = mark_refresh_due(
                    mark, lot["basis_revision"], completed,
                    now, market_update_at,
                )
                if stale:
                    last_entry = c.execute(
                        "SELECT MAX(g.reference_date) FROM sim_leg g WHERE g.lot_id=? AND g.role='entry' AND g.status='filled'",
                        (lot["id"],),
                    ).fetchone()[0]
                    queries.append(
                        PriceQuery(
                            key=lot["id"],
                            kind="mark",
                            source=source,
                            minimum_date=last_entry,
                            basis_revision=lot["basis_revision"],
                        )
                    )
                    key = digest(
                        [
                            "sim-work-v1",
                            portfolio["id"],
                            self.store.mode,
                            "valuation",
                            lot["id"],
                        ]
                    )
                    c.execute(
                        "INSERT OR IGNORE INTO sim_work(work_key,portfolio_id,kind,app_id,natural_json,state,due_at) VALUES(?,?,?,?,?,'pending',?)",
                        (
                            key,
                            portfolio["id"],
                            "valuation",
                            app,
                            encoded({"lot_id": lot["id"]}),
                            now_text,
                        ),
                    )
                    work = c.execute(
                        "SELECT next_due_at FROM sim_work WHERE work_key=?", (key,)
                    ).fetchone()
                    if work[0] and work[0] > now_text:
                        queries.pop()
                    else:
                        works.append(key)
                        mark_lots += 1
        return queries, works

    def cycle(self):
        if self.phase != "ready":
            return
        self.trade_history.sync_due()
        for app in self.apps:
            try:
                self.project(app)
            except (OSError, ValueError):
                logging.exception("Pending activation projection for %s", app)
        self.finish_stop()
        assessment = self.market_assessment_at()
        if assessment is None:
            return
        now = datetime.fromisoformat(self.now())
        if (self.managed_market_updates and self._market_idle_until is not None
                and now < self._market_idle_until):
            return
        selected = None
        with self.write() as c:
            portfolio = c.execute("SELECT * FROM sim_portfolio").fetchone()
            if portfolio is None or portfolio["control_state"] not in (
                "running",
                "paused",
            ):
                return
            if (portfolio["control_state"] == "running"
                    and (self._next_discovery_at is None or
                         not self.managed_market_updates and discovery_due(now, self._next_discovery_at))):
                for app in self.apps:
                    self._advance(c, portfolio, app)
                self._next_discovery_at = now + timedelta(seconds=60)
            if self._capacity(c) >= 4:
                return
            admission_blocked = False
            for app in (a for a in app_order(self.next_app) if a in self.apps):
                if not self.admission_available(c, app):
                    admission_blocked = True
                    continue
                queries, works = self._price_queries(c, portfolio, app)
                scopes = []
                kind = "maintenance"
                if not queries and portfolio["control_state"] == "running":
                    if not self._configuration_ready(c, app):
                        continue
                    candidates = due_strategy_scopes(c, app, self.now(), self.managed_market_updates)
                    if candidates:
                        day = candidates[0]["strategy_day"]
                        config = c.execute(
                            "SELECT * FROM sim_app_config WHERE app_id=?", (app,)
                        ).fetchone()
                        if (config and config["projection_state"] == "complete"
                                and json.loads(config["source_json"]) == self.sources[app]):
                            adapter = ADAPTERS[app]
                            manifest = json.loads(config["manifest_json"])
                            scopes = [StrategyScope(
                                work_key=r["work_key"], membership_id=r["id"], day=day,
                                parameter=IDENTITIES[app].model_validate_json(r["parameter_json"]),
                                source=SourceDescriptor.model_validate_json(config["source_json"]),
                                **adapter.scope_options(c, r, day, manifest),
                            ) for r in candidates if r["strategy_day"] == day]
                            works = [s.work_key for s in scopes]
                            kind = "strategy"
                if not works:
                    continue
                provenance = {"kind": kind, "app_id": app}
                if scopes:
                    provenance.update(manifest_id=manifest["shortlist_version"],
                                      activation_revision=config["activation_revision"])
                attempt = self.ledger._admit(c, portfolio, works, provenance)
                request = CalculationRequest(
                    attempt_id=attempt, portfolio_id=portfolio["id"], mode=self.store.mode,
                    app_id=app, requested_at=self.store.clock(), assessment_at=assessment,
                    scopes=tuple(scopes), prices=tuple(queries),
                    source_locations={
                        json.loads(row["logical_source_json"])["declared_root"]: row["physical_root"]
                        for row in c.execute(
                            "SELECT logical_source_json,physical_root FROM sim_restore_alias WHERE app_id=?",
                            (app,),
                        )
                    },
                )
                c.execute(
                    "UPDATE sim_attempt SET app_id=?,kind=?,request_json=? WHERE id=?",
                    (app, kind, request.model_dump_json(), attempt),
                )
                self.activity(c, "attempt",
                              "Physical calculation admitted with its timeout/settings snapshot.",
                              app=app, attempt=attempt)
                self.changed(c)
                selected = (app, attempt, request)
                self.next_app = SIMULATED_APPS[
                    (SIMULATED_APPS.index(app) + 1) % len(SIMULATED_APPS)
                ]
                break
            if self.managed_market_updates and selected is None and not admission_blocked:
                # The acquisition's eligible work has drained. Do not rescan
                # positions until a new update, committed control/configuration
                # change, or an actual calculation failure's retry deadline.
                retry_at = c.execute(
                    "SELECT MIN(next_due_at) FROM sim_work "
                    "WHERE state IN ('retry','blocked_retryable') AND next_due_at>?",
                    (utc_text(now),),
                ).fetchone()[0]
                self._market_idle_until = (datetime.fromisoformat(retry_at) if retry_at else
                                           datetime.max.replace(tzinfo=timezone.utc))
        if selected is None:
            return
        app, attempt, request = selected
        folder = self.store.root / self.store.mode / "live" / app / "simulation"
        folder.mkdir(parents=True, exist_ok=True)
        request_path = folder / (attempt + ".request.json")
        try:
            with request_path.open("x", encoding="utf-8") as stream:
                stream.write(request.model_dump_json())
        except (OSError, ValueError) as exc:
            self.failure(attempt, str(exc))

    @staticmethod
    def _capacity(c):
        return (
            c.execute(
                "SELECT COUNT(*) FROM runs WHERE status IN ('pending','running')"
            ).fetchone()[0]
            + c.execute(
                "SELECT COUNT(*) FROM live_indicator_jobs WHERE status IN ('pending','running')"
            ).fetchone()[0]
            + c.execute(
                "SELECT COUNT(*) FROM sim_attempt WHERE request_json IS NOT NULL AND state IN ('pending','running')"
            ).fetchone()[0]
        )

    @classmethod
    def admission_available(cls, c, app):
        return (cls._capacity(c) < 4
                and not c.execute(
                    "SELECT 1 FROM live_indicator_jobs WHERE app_id=? AND status IN ('pending','running') UNION ALL SELECT 1 FROM sim_attempt WHERE app_id=? AND request_json IS NOT NULL AND state IN ('pending','running') LIMIT 1",
                    (app, app),
                ).fetchone())

    def pending(self):
        if self.market_assessment_at() is None:
            return None
        with self.store.connection() as c:
            return c.execute(
                "SELECT * FROM sim_attempt WHERE state='pending' AND request_json IS NOT NULL ORDER BY requested_at,id LIMIT 1"
            ).fetchone()

    def paths(self, attempt, app=None):
        if app is None:
            with self.store.connection() as c:
                row = c.execute("SELECT app_id FROM sim_attempt WHERE id=?", (attempt,)).fetchone()
            if row is None or row[0] not in SIMULATED_APPS:
                raise ValueError("unknown simulation attempt application")
            app = row[0]
        folder = self.store.root / self.store.mode / "live" / app / "simulation"
        return (
            folder / (attempt + ".request.json"),
            folder / (attempt + ".result.json"),
            folder / (attempt + ".log"),
        )

    def validate_output(self, attempt, data):
        with self.store.connection() as c:
            row = c.execute(
                "SELECT * FROM sim_attempt WHERE id=?", (attempt,)
            ).fetchone()
        if row is None or row["app_id"] not in SIMULATED_APPS or not row["request_json"]:
            raise ValueError("unknown simulation attempt application")
        request = CalculationRequest.model_validate_json(row["request_json"])
        if request.app_id != row["app_id"]:
            raise ValueError("simulation request application mismatch")
        if len(data) > 32_000_000:
            raise ValueError("simulation output exceeds 32 MB")
        result = CalculationResult.model_validate_json(data)
        validate_result_scope(request, result, sys.executable)
        return row, request, result

    def _accept_result(self, attempt, data):
        """Accept only a fresh result delivered directly by the owned worker."""
        row, request, result = self.validate_output(attempt, data)
        admission = json.loads(row["provenance_json"])
        with self.write() as c:
            self.guard(c)
            current = c.execute(
                "SELECT state FROM sim_attempt WHERE id=?", (attempt,)
            ).fetchone()
            if current is None or current["state"] != "running":
                return False
            portfolio = c.execute("SELECT * FROM sim_portfolio").fetchone()
            if (
                portfolio["control_state"] not in ("running", "paused")
                or request.scopes
                and portfolio["control_state"] != "running"
            ):
                return False
            if request.scopes:
                self.guard(c, capture=True, app=request.app_id)
            adapter = ADAPTERS[request.app_id]
            scopes = {scope.work_key: scope for scope in request.scopes}
            for answer in result.strategies:
                if c.execute(
                    "SELECT 1 FROM sim_outcome WHERE work_key=?", (answer.work_key,)
                ).fetchone():
                    continue
                member = c.execute(
                    "SELECT m.* FROM sim_scope s JOIN sim_membership m ON m.id=s.membership_id WHERE s.work_key=?",
                    (answer.work_key,),
                ).fetchone()
                if member["removed_at"]:
                    self._skip(c, answer.work_key)
                    continue
                status = answer.result
                context = CaptureContext(
                    attempt_id=attempt,
                    processed_at=result.processed_at,
                    manifest_id=admission.get("manifest_id"),
                    activation_revision=admission.get("activation_revision"),
                    membership_id=member["id"],
                    methodology_version=member["methodology_version"],
                    membership_activation_revision=member["activation_revision"],
                )
                lot_ids = []
                for capture in adapter.captures(scopes[answer.work_key], answer, context):
                    plan = capture.plan
                    lot_id = plan.keys(portfolio["id"], self.store.mode)["lot_id"]
                    if not c.execute("SELECT 1 FROM sim_lot WHERE id=?", (lot_id,)).fetchone():
                        self.ledger.create_plan(plan)
                        if capture.entry_price is not None:
                            side = "sell" if plan.position_side == "short" else "buy"
                            entry = leg_key(lot_id, side, 0)
                            work = c.execute(
                                "SELECT work_key FROM sim_work WHERE leg_id=?", (entry,)
                            ).fetchone()[0]
                            c.execute("INSERT OR IGNORE INTO sim_attempt_work VALUES(?,?)", (attempt, work))
                            self.ledger.post_buy(entry, capture.entry_price, attempt_id=attempt)
                        self.activity(
                            c, "capture", capture.message, origin="capture:" + lot_id,
                            app=request.app_id, lot=lot_id, attempt=attempt,
                            reference=plan.signal_reference_date.isoformat(),
                        )
                    lot_ids.append(lot_id)
                if status.state == "UNAVAILABLE":
                    self._waiting(c, answer.work_key, status.reason)
                    continue
                self.ledger.save_outcome(
                    answer.work_key,
                    "captured" if lot_ids else "no_signal",
                    {
                        "lot_ids": lot_ids,
                        "result": status.model_dump(mode="json"),
                        "processed_at": result.processed_at.isoformat(),
                    },
                )
            price_answers = {(a.kind, a.key): a for a in result.prices}
            for query in sorted(
                request.prices,
                key=lambda p: (
                    p.reference_date or self.today(),
                    p.phase != "open",
                    p.key,
                ),
            ):
                answer = price_answers[query.kind, query.key]
                if query.kind == "mark":
                    self._mark(c, query, answer, attempt, request.assessment_at)
                    continue
                leg = c.execute(
                    "SELECT * FROM sim_leg WHERE id=?", (query.key,)
                ).fetchone()
                if leg["status"] != "planned":
                    continue
                work = c.execute(
                    "SELECT work_key FROM sim_work WHERE leg_id=?", (leg["id"],)
                ).fetchone()[0]
                if leg["role"] == "exit":
                    self.ledger.reconcile_exit(
                        leg["lot_id"],
                        source_price(answer) if answer.price_text else None,
                        attempt_id=attempt,
                    )
                    exit_status = c.execute(
                        "SELECT status FROM sim_leg WHERE id=?", (leg["id"],)
                    ).fetchone()[0]
                    if exit_status == "completed_no_exposure":
                        self.activity(
                            c,
                            "completion",
                            "Original exit completed without acquired exposure.",
                            origin="no-exposure:" + leg["id"],
                            app=request.app_id,
                            lot=leg["lot_id"],
                            attempt=attempt,
                            reference=leg["reference_date"],
                        )
                        continue
                elif answer.price_text:
                    self.ledger.post_buy(leg["id"], source_price(answer), attempt_id=attempt)
                if not answer.price_text:
                    self._waiting(c, work, answer.reason or "missing_price")
            c.execute(
                "UPDATE sim_attempt SET state='completed',error=NULL,ended_at=? WHERE id=?",
                (self.now(), attempt),
            )
            self._record_source_state(c, request, result, admission)
            self._advance(c, portfolio, request.app_id)
            self.changed(c)
        self.trade_history.sync_due()
        return True

    def _record_source_state(self, c, request, result, admission):
        """Persist bounded checks from accepted calculation evidence, never from GET."""
        row = c.execute("SELECT source_state_json FROM sim_progress WHERE portfolio_id=? AND app_id=? AND scope_key='app'",
                        (request.portfolio_id, request.app_id)).fetchone()
        if row is None:
            return
        saved = json.loads(row[0])
        common = dict(attempt_id=request.attempt_id, checked_at=self.now(),
                      assessment_at=utc_text(request.assessment_at),
                      calculation_completed_at=utc_text(result.processed_at))
        if result.strategies:
            counts = {"selected": 0, "no_signal": 0, "unavailable": 0}
            issues, references = [], []
            for answer in result.strategies:
                status = answer.result
                selected = ADAPTERS[request.app_id].selected(answer)
                if status.state != "UNAVAILABLE" and status.latest_completed_candle_date:
                    references.append(status.latest_completed_candle_date.isoformat())
                if status.state == "UNAVAILABLE":
                    counts["unavailable"] += 1
                    if len(issues) < 20:
                        issues.append(dict(work_key=answer.work_key, day=answer.day.isoformat(),
                                           reason_code=status.reason_code, reason=status.reason))
                elif selected:
                    counts["selected"] += 1
                else:
                    counts["no_signal"] += 1
            saved["selection"] = dict(common, counts=counts, latest_reference_date=max(references, default=None),
                                      activation_revision=admission.get("activation_revision"),
                                      manifest_id=admission.get("manifest_id"),
                                      issues=issues, omitted_issue_count=counts["unavailable"] - len(issues))
        if result.prices:
            counts = {"available": 0, "missing": 0, "error": 0}
            issues, references = [], []
            for answer in result.prices:
                state = ("error" if answer.evaluation_state == "error" else
                         "available" if answer.price_text is not None else "missing")
                counts[state] += 1
                if answer.reference_date:
                    references.append(answer.reference_date.isoformat())
                if state != "available" and len(issues) < 20:
                    issues.append(dict(key=answer.key, kind=answer.kind, symbol=answer.source.symbol,
                                       state=state, reason=answer.reason))
            saved["saved_prices"] = dict(common, counts=counts, latest_reference_date=max(references, default=None),
                                         issues=issues, omitted_issue_count=counts["missing"] + counts["error"] - len(issues))
        c.execute("UPDATE sim_progress SET source_state_json=? WHERE portfolio_id=? AND app_id=? AND scope_key='app'",
                  (encoded(saved), request.portfolio_id, request.app_id))

    def _waiting(self, c, work, reason):
        due = (self.updater.status(c)["next_scheduled_update"] if self.managed_market_updates
               else utc_text(datetime.fromisoformat(self.now()) + timedelta(seconds=60)))
        c.execute(
            "UPDATE sim_work SET state='waiting_source',reason=?,next_due_at=? WHERE work_key=?",
            (reason[:3000], due, work),
        )

    def _mark(self, c, query, answer, attempt, assessment_at):
        lot = c.execute("SELECT * FROM sim_lot WHERE id=?", (query.key,)).fetchone()
        if lot["basis_revision"] != query.basis_revision:
            return  # Dirty basis is picked up by the next admitted maintenance pass.
        previous = c.execute(
            "SELECT * FROM sim_mark WHERE lot_id=?", (query.key,)
        ).fetchone()
        body = answer.model_dump(mode="json")
        body.update(
            assessment_at=self.now(),
            source_checked_at=self.now(),
            expected_completed_candle_date=(
                assessment_at.astimezone(timezone.utc).date() - timedelta(days=1)
            ).isoformat(),
            last_success_at=self.now()
            if answer.evaluation_state == "ok" and answer.price_text is not None
            else json.loads(previous["body"]).get("last_success_at")
            if previous
            else None,
        )
        if (
            answer.evaluation_state == "error"
            and previous
            and previous["basis_revision"] == query.basis_revision
        ):
            saved = json.loads(previous["body"])
            body["price_text"], body["reference_date"] = (
                saved["price_text"],
                saved["reference_date"],
            )
            body["source_numeric_kind"] = saved.get("source_numeric_kind")
        c.execute(
            "INSERT INTO sim_mark VALUES(?,?,?,?) ON CONFLICT(lot_id) DO UPDATE SET basis_revision=excluded.basis_revision,body=excluded.body",
            (query.key, query.basis_revision, lot["source_binding_id"], encoded(body)),
        )
        key = digest(
            [
                "sim-work-v1",
                lot["portfolio_id"],
                self.store.mode,
                "valuation",
                query.key,
            ]
        )
        c.execute(
            "UPDATE sim_work SET state='completed',reason=?,next_due_at=NULL WHERE work_key=?",
            (answer.reason, key),
        )
        if self.store.simulation_projection is not None:
            self.store.simulation_projection(c, query.key)

    def execute(self, attempt, coordinator):
        """Only the shared coordinator calls this method; there is one child slot."""
        attempt_id = attempt["id"]
        request_path, output_path, log_path = self.paths(attempt_id)
        with self.write() as c:
            state = c.execute(
                "SELECT state FROM sim_attempt WHERE id=?", (attempt_id,)
            ).fetchone()
            if state is None or state[0] != "pending":
                return
            control = self._control(c)
            if (
                not control["permits"]["saved_buys"]
                or attempt["kind"] == "strategy"
                and not control["permits"]["capture"]
            ):
                self._failure(c, attempt_id, 'Calculation released by control state.', control=True)
                self.changed(c)
                return
            c.execute(
                "UPDATE sim_attempt SET state='running',started_at=? WHERE id=?",
                (self.now(), attempt_id),
            )
            self.changed(c)
        env = dict(
            os.environ,
            OMP_NUM_THREADS="1",
            OPENBLAS_NUM_THREADS="1",
            MKL_NUM_THREADS="1",
            NUMEXPR_NUM_THREADS="1",
            PYTHONUTF8="1",
            PYTHONPATH=str(Path(__file__).resolve().parent.parent),
        )
        argv = [
            str(Path(sys.executable).resolve()),
            "-B",
            "-m",
            "engine.simulation_worker",
            str(request_path),
            '--stdout',
        ]
        started, stop_since = time.monotonic(), None
        controlled = False
        data = bytearray()
        pipe_error = []
        reader = None
        try:
            with log_path.open("xb") as diagnostics:
                coordinator.child = subprocess.Popen(
                    argv,
                    cwd=Path(__file__).resolve().parent.parent,
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=diagnostics,
                    shell=False,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
                # Read the owned anonymous result pipe concurrently so a large
                # response cannot deadlock the worker or exceed the byte bound.
                stream = coordinator.child.stdout
                def read_result():
                    try:
                        # read1 returns available pipe bytes instead of waiting
                        # for a full chunk (a child may still be running).
                        while chunk := stream.read1(64 * 1024):
                            if len(data) + len(chunk) > 32_000_000:
                                raise ValueError('Simulation output exceeds 32 MB.')
                            data.extend(chunk)
                    except (OSError, ValueError) as exc:
                        pipe_error.append(exc)
                reader = threading.Thread(target=read_result, name='simulation-result-reader', daemon=True)
                reader.start()
                while coordinator.child.poll() is None:
                    with self.store.connection() as c:
                        control = self._control(c)
                    if (
                        coordinator.stop_event.is_set()
                        or control["state"] == "stopping"
                    ):
                        controlled = True
                        stop_since = stop_since or time.monotonic()
                        if time.monotonic() - stop_since >= 6:
                            coordinator.stop_child()
                            break
                    elif time.monotonic() - started > attempt["timeout_seconds"]:
                        coordinator.stop_child()
                        raise TimeoutError(
                            "Simulation calculation timeout exceeded its admitted snapshot."
                        )
                    if (
                        log_path.stat().st_size > 512_000
                        or pipe_error
                    ):
                        coordinator.stop_child()
                        raise ValueError(
                            "Simulation output/diagnostics exceeded its bound."
                        )
                    coordinator.stop_event.wait(
                        0.1
                    ) if not coordinator.stop_event.is_set() else time.sleep(0.05)
            reader.join(timeout=3)
            if reader.is_alive() or pipe_error or log_path.stat().st_size > 512_000:
                raise ValueError('Simulation output/diagnostics exceeded its bound or could not be collected.')
            controlled = controlled or coordinator.stop_event.is_set()
            if coordinator.child.returncode == 0 and data and not controlled:
                if self._accept_result(attempt_id, bytes(data)):
                    # Optional diagnostic evidence, never an ingestion source.
                    # An interrupted write cannot affect a committed ledger.
                    try:
                        with output_path.open('xb') as stream:
                            stream.write(data)
                    except OSError:
                        logging.exception('Completed simulation diagnostic copy could not be saved')
                else:
                    self.failure(attempt_id, 'Result discarded by current control state; fresh calculation required.', control=True)
            elif controlled:
                self.failure(
                    attempt_id,
                    "Interrupted by simulator Stop or process shutdown; no financial acceptance.",
                    control=True,
                )
            else:
                raise ValueError(
                    f"Simulation worker exited without a validated result (exit code {coordinator.child.returncode})."
                )
        except Exception as exc:
            coordinator.stop_child()
            self.failure(attempt_id, str(exc), control=controlled)
        finally:
            if coordinator.child and coordinator.child.stdin:
                coordinator.child.stdin.close()
            if reader is not None:
                reader.join(timeout=3)
                if not reader.is_alive() and coordinator.child and coordinator.child.stdout:
                    coordinator.child.stdout.close()
            coordinator.child = None
            self.finish_stop()
