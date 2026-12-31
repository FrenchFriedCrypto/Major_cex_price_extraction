"""C6 read-only snapshot projections and exact Decimal aggregate queries."""

from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import math
import re

from .contracts import digest
from .portfolio import encoded
from .portfolio_accounting import (
    ZERO,
    canonical,
    display_significant,
    difference,
    divide50,
    exact_sum,
    price_input,
    product,
)
from .portfolio_models import APP_IDS, COMBINED_APPS, SimulationPolicy, combined_policy
from .portfolio_models import side_policy
from .study_contracts import STUDY_APPS
from .simulation import SimulationConflict


class DecimalSum:
    def __init__(self):
        self.value = ZERO

    def step(self, value):
        if value is not None:
            self.value = exact_sum((self.value, Decimal(value)))

    def finalize(self):
        return canonical(self.value)


class ExportLimit(ValueError):
    def __init__(self, count, detail):
        self.count = count
        super().__init__(detail)


class SimulationReads:
    def __init__(self, simulation):
        self.sim = simulation
        simulation.store.simulation_projection = self.project_lot

    def project_lot(self, c, lot):
        row = c.execute(
            "SELECT l.*,b.app_id,s.body source_json,p.body financial,pn.body plan_json FROM sim_lot l JOIN sim_basket b ON b.id=l.basket_id JOIN sim_source_binding s ON s.id=l.source_binding_id JOIN sim_projection p ON p.lot_id=l.id JOIN sim_plan pn ON pn.lot_id=l.id WHERE l.id=?",
            (lot,),
        ).fetchone()
        source, plan = json.loads(row["source_json"]), json.loads(row["plan_json"])
        mark = c.execute("SELECT * FROM sim_mark WHERE lot_id=?", (lot,)).fetchone()
        evidence = (
            json.loads(mark["body"])
            if mark and mark["basis_revision"] == row["basis_revision"]
            else {}
        )
        value = price_input(evidence["price_text"]) if evidence.get("price_text") else None
        financial = self.sim.ledger._totals(c, lot, value)
        financial.update(
            {
                key: value
                for key, value in json.loads(row["financial"]).items()
                if key.endswith("_count")
            }
        )
        reference = evidence.get("reference_date") if value else None
        latest = c.execute(
            "SELECT MAX(reference_date) FROM sim_leg WHERE lot_id=? AND role='entry' AND status='filled'",
            (lot,),
        ).fetchone()[0]
        if reference and (latest and reference < latest):
            evidence, reference, value = {}, None, None
            financial = self.sim.ledger._totals(c, lot)
        next_due = c.execute(
            "SELECT MIN(reference_date) FROM sim_leg WHERE lot_id=? AND status='planned'",
            (lot,),
        ).fetchone()[0]
        parameter_summary = ", ".join(
            f"{key}={value}"
            for key, value in plan["parameter"].items()
            if key != "schema_version"
        )
        financial.update(planned_entry_notional_usdt=financial["planned_buy_allocation_usdt"],
                         filled_entry_notional_usdt=financial["filled_buy_notional_usdt"],
                         remaining_entry_notional_usdt=financial["remaining_buy_cost_usdt"],
                         exit_notional_usdt=financial["sell_proceeds_usdt"])
        body = dict(
            financial,
            lot_id=lot,
            basket_event_id=row["basket_id"],
            app_id=row["app_id"],
            symbol=source["symbol"],
            venue=source["venue"],
            market_type=source["market_type"],
            quote_currency=source["quote_currency"],
            signal_reference_date=row["signal_reference_date"],
            parameter_summary=parameter_summary,
            parameter=plan["parameter"],
            position_side=plan.get("position_side","long"),
            source=source,
            source_binding_id=row["source_binding_id"],
            policy_ref=dict(mode=self.sim.store.mode,
                            portfolio_id=row["portfolio_id"],
                            policy_version=plan["policy"]["policy_version"]),
            quantity_basis_revision=row["basis_revision"],
            mark_reference_date=reference,
            mark_price=canonical(value.value) if value else None,
            mark_source_value_text=evidence.get("price_text") if value else None,
            mark_source_numeric_kind=evidence.get("source_numeric_kind") if value else None,
            mark_origin=("saved_validated_mark" if evidence.get("evaluation_state") == "error" else "local_source") if value else None,
            mark_rule_version="c2.daily-close.v1",
            mark_timeframe="1d",
            mark_derivation=source["mark_derivation"],
            latest_remaining_entry_reference_date=latest if financial["remaining_quantity"] != "0" else None,
            valuation_raw_minus_posted_residual_usdt=(canonical(difference(
                product(Decimal(financial["remaining_quantity"]), value.value),
                Decimal(financial["marked_value_usdt"]))) if value and financial["remaining_quantity"] != "0" else None),
            evaluation_state=evidence.get("evaluation_state", "not_run"),
            valuation_reason=evidence.get("reason"),
            source_checked_at=evidence.get("source_checked_at"),
            last_successful_valuation_at=evidence.get("last_success_at"),
            next_due=next_due,
        )
        body["plan_id"] = c.execute(
            "SELECT id FROM sim_plan WHERE lot_id=?", (lot,)
        ).fetchone()[0]
        capture_attempt = plan.get("provenance", {}).get("attempt_id")
        applied = (c.execute(
            "SELECT operational_revision,timeout_seconds FROM sim_attempt WHERE id=?",
            (capture_attempt,),
        ).fetchone() if capture_attempt else None)
        body["capture_attempt_id"] = capture_attempt
        body["capture_operational_revision"] = applied[0] if applied else None
        body["capture_timeout_seconds"] = applied[1] if applied else None
        body["captured_at"] = plan.get("provenance", {}).get("processed_at")
        body["entry_progress"] = {
            key: body[key] for key in (
                "scheduled_buy_count", "filled_buy_count", "pending_buy_count",
                "sealed_buy_count",
            )
        }
        for status, field in (("planned", "pending_buy_allocation_usdt"),
                              ("unfilled_at_exit", "sealed_unspent_allocation_usdt")):
            body[field] = canonical(exact_sum(
                Decimal(item[0]) for item in c.execute(
                    "SELECT allocation_usdt FROM sim_leg WHERE lot_id=? AND role='entry' AND status=?",
                    (lot, status),
                )
            ))
        body["executed_fees_usdt"] = canonical(exact_sum((
            Decimal(body["entry_fees_usdt"]), Decimal(body["exit_fees_usdt"])
        )))
        net = (
            None
            if body["net_unrealized_pnl_usdt"] is None
            else canonical(
                exact_sum(
                    (
                        Decimal(body["net_realized_pnl_usdt"]),
                        Decimal(body["net_unrealized_pnl_usdt"]),
                    )
                )
            )
        )
        body["total_net_pnl_usdt"] = net
        c.execute(
            "INSERT INTO sim_read_lot VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(lot_id) DO UPDATE SET position_state=excluded.position_state,mark_date=excluded.mark_date,evaluation_state=excluded.evaluation_state,next_due=excluded.next_due,net_pnl_total=excluded.net_pnl_total,body=excluded.body WHERE sim_read_lot.body!=excluded.body",
            (
                lot,
                row["app_id"],
                source["symbol"],
                source["market_type"],
                row["basket_id"],
                row["signal_reference_date"],
                body["position_state"],
                reference,
                body["evaluation_state"],
                next_due,
                net,
                json.dumps(body, sort_keys=True, allow_nan=False),
            ),
        )

    def rebuild_missing_read_fields(self):
        """One-time startup upgrade of disposable rows; no source or producer reads."""
        with self.sim.store.connection(True) as c:
            lots = [row[0] for row in c.execute(
                "SELECT l.id FROM sim_lot l LEFT JOIN sim_read_lot r ON r.lot_id=l.id "
                "WHERE r.lot_id IS NULL OR json_type(r.body,'$.entry_progress') IS NULL OR json_type(r.body,'$.mark_rule_version') IS NULL OR json_type(r.body,'$.position_side') IS NULL"
            )]
            for lot in lots:
                if c.execute("SELECT 1 FROM sim_projection WHERE lot_id=?", (lot,)).fetchone():
                    self.project_lot(c, lot)
                else:
                    self.sim.ledger._project(c, lot)
            if lots:
                self.sim.store.simulation_changed(c)
            return len(lots)

    def token(self, c, completed):
        revision = c.execute("SELECT state_revision FROM sim_state").fetchone()[0]
        return revision, digest(
            [
                "c6.portfolio-interfaces.v1",
                self.sim.store.mode,
                self.sim.runtime_session_id,
                self.sim.runtime_revision,
                revision,
                completed,
            ]
        )

    @staticmethod
    def validate_query(view, pairs):
        export = view.startswith("export_")
        if export:
            view = view.removeprefix("export_")
        params = {}
        common = {"expected_read_token"}
        lot = {
            "app_id",
            "symbol",
            "market_type",
            "basket_event_id",
            "lot_id",
            "position_state",
            "price_state",
            "q",
            "from",
            "to",
        }
        allowed = common | (
            lot | {"page", "page_size", "sort"}
            if view == "positions"
            else lot
            if view == "overview"
            else {
                "app_id",
                "symbol",
                "lot_id",
                "basket_event_id",
                "attempt_id",
                "kind",
                "from",
                "to",
                "date_basis",
                "page",
                "page_size",
                "sort",
            }
            if view == "activity"
            else set()
        )
        if export:
            allowed -= {"page", "page_size"}
        for key, value in pairs:
            if key not in allowed or key in params:
                raise ValueError("Unknown or repeated query field: " + key)
            params[key] = value
        for key, choices in {
            "app_id": APP_IDS,
            "market_type": ("spot", "perpetual"),
            "position_state": ("all", "pending_entry", "open", "closed", "unfilled"),
            "price_state": ("all", "current", "stale", "missing", "not_required"),
            "date_basis": ("processed", "reference"),
            "kind": (
                "all",
                "capture",
                "fill",
                "attempt",
                "waiting",
                "retry",
                "recovery",
                "control",
                "settings",
                "publication",
                "completion",
            ),
        }.items():
            if key in params and params[key] not in choices:
                raise ValueError("Invalid " + key)
        for key in ("lot_id", "basket_event_id", "expected_read_token", "attempt_id"):
            if key in params and not re.fullmatch(
                "[0-9a-f]{32}" if key == "attempt_id" else "[0-9a-f]{64}", params[key]
            ):
                raise ValueError("Malformed " + key)
        for key in ("from", "to"):
            if key in params:
                if date.fromisoformat(params[key]).isoformat() != params[key]:
                    raise ValueError("Use an ISO calendar date")
        if params.get("from", "") > params.get("to", "9999-12-31"):
            raise ValueError("Reversed date bounds")
        for key, default, upper in (("page", 1, 1_000_000_000), ("page_size", 20, 50)):
            raw = params.get(key, str(default))
            if not raw.isascii() or not raw.isdigit() or not 1 <= int(raw) <= upper:
                raise ValueError("Invalid " + key)
            if key in allowed:
                params[key] = int(raw)
        if "symbol" in params:
            params["symbol"] = params["symbol"].strip().upper()
            if not params["symbol"].isalnum() or not 2 <= len(params["symbol"]) <= 40:
                raise ValueError("Invalid symbol")
        if len(params.get("q", "").strip()) > 100:
            raise ValueError("Search exceeds 100 characters")
        if "q" in params:
            params["q"] = params["q"].strip()
        if "sort" in params and params["sort"] not in (
            ("processed_desc", "reference_desc")
            if view == "activity"
            else ("signal_date_desc", "symbol_asc", "next_due_asc", "net_pnl_desc")
        ):
            raise ValueError("Invalid sort")
        return params

    def read(self, view, params=None, identity=None):
        params = params or {}
        with self.sim.store.connection() as c:
            c.execute("BEGIN")
            c.create_aggregate("decimal_sum", 1, DecimalSum)
            c.create_collation(
                "DECIMAL",
                lambda a, b: (Decimal(a) > Decimal(b)) - (Decimal(a) < Decimal(b)),
            )
            assessment = self.sim.now()
            completed = (
                datetime.fromisoformat(assessment).date() - timedelta(days=1)
            ).isoformat()
            revision, token = self.token(c, completed)
            if params.get("expected_read_token") not in (None, token):
                raise SimulationConflict(
                    "read_revision_conflict",
                    "Portfolio changed; reload the same filters.",
                )
            control = self.sim._control(c)
            updater_service = getattr(self.sim, "updater", None)
            needs_updater = view in {"overview", "settings", "revision", "health", "export_positions", "export_activity"}
            updater = updater_service.status(c) if updater_service and needs_updater else {
                "enabled": False, "state": "disabled", "targets": [],
            }
            updater_notice = f"Daily market data updater: {updater['state']}"
            history_service = getattr(self.sim, "trade_history", None)
            trade_history = history_service.status() if history_service and view in {"revision", "health"} else None
            envelope = dict(
                read_schema_version=1,
                mode=self.sim.store.mode,
                simulation_label="Simulation",
                portfolio_id=control["portfolio_id"],
                state_revision=revision,
                read_token=token,
                assessment_at=assessment.replace("+00:00", "Z"),
                expected_completed_candle_date=completed,
                filters=params,
            )
            if view in ("positions", "overview", "export_positions"):
                data = self._positions(c, params, completed, view == "overview",
                                       export=view == "export_positions")
                if view == "overview":
                    data.update(
                        control=control,
                        health_summary={
                            "runtime_phase": self.sim.phase,
                            "updater_notice": updater_notice,
                            "market_updater": updater,
                        },
                    )
            elif view == "settings":
                settings = self.sim._settings(c)
                applications = [dict(row) for row in c.execute(
                    "SELECT app_id,activation_revision,projection_state,pointer_json,source_json "
                    "FROM sim_app_config ORDER BY app_id"
                )]
                data = dict(
                    fixed_policy=SimulationPolicy().model_dump(mode="json"),
                    combined_app_policies={a:combined_policy() for a in self.sim.apps if a in COMBINED_APPS},
                    standalone_app_policies={a:side_policy(a) for a in self.sim.apps if a in STUDY_APPS},
                    effective_application_scope=list(self.sim.apps),
                    operational_settings=settings,
                    operational=settings,
                    backup={"kind": "sqlite_only", "full_bundle": False},
                    control=control,
                    sources=self.sim.sources,
                    applications=applications,
                    cadence=dict(capture_poll_seconds=3, idle_poll_seconds=30,
                                 source_retry_seconds=None if self.sim.managed_market_updates else 60,
                                 source_retry_trigger="market_update" if self.sim.managed_market_updates else "interval",
                                 maximum_admitted_calculations=4,
                                 maximum_per_app=1),
                    extension_contract_version="c8.bounded-extensions.v1",
                    extensions=self.extensions(updater),
                    market_updater=updater,
                )
            elif view == "revision":
                admitted = self.sim._capacity(c)
                data = dict(
                    control=control, runtime_phase=self.sim.phase,
                    active_work=bool(admitted or control["state"] == "stopping"
                                     or self.sim.phase == "recovering"
                                     or updater["state"] == "running"),
                    market_updater=updater,
                    completed_trade_history=trade_history,
                )
            elif view == "health":
                admitted = self.sim._capacity(c)
                projections = c.execute(
                    "SELECT COUNT(*) FROM sim_publication WHERE projection_state!='complete'"
                ).fetchone()[0]
                applications = []
                progress_by_app = {r["app_id"]: r for r in c.execute(
                    "SELECT app_id,resolved_day,last_success_day,source_state_json FROM sim_progress WHERE scope_key='app'"
                )}
                config_by_app = {r["app_id"]: r for r in c.execute(
                    "SELECT app_id,source_json,pointer_json,projection_state,activation_revision FROM sim_app_config"
                )}
                unresolved = "state NOT IN ('completed','completed_no_exposure','sealed')"
                counts_by_app = {}
                waiting_by_app = {}
                for app_id, kind, state, count in c.execute(
                    f"SELECT app_id,kind,state,COUNT(*) FROM sim_work WHERE {unresolved} "
                    "GROUP BY app_id,kind,state ORDER BY app_id,kind,state"
                ):
                    counts = counts_by_app.setdefault(app_id, {})
                    if len(counts) < 30:
                        counts[kind + ":" + state] = count
                    if state == "waiting_source":
                        waiting_by_app[app_id] = waiting_by_app.get(app_id, 0) + count
                oldest_by_app = dict(c.execute(
                    "SELECT w.app_id,MIN(s.strategy_day) FROM sim_scope s JOIN sim_work w USING(work_key) "
                    "LEFT JOIN sim_outcome o USING(work_key) WHERE o.work_key IS NULL GROUP BY w.app_id"
                ))
                success_by_app = dict(c.execute(
                    "SELECT w.app_id,MAX(o.accepted_at) FROM sim_outcome o JOIN sim_work w USING(work_key) "
                    "WHERE o.disposition IN ('captured','no_signal') GROUP BY w.app_id"
                ))
                activity_by_app = dict(c.execute("SELECT app_id,MAX(processed_at) FROM sim_activity GROUP BY app_id"))
                lots_by_app = {}
                for app_id, state, count in c.execute(
                    "SELECT app_id,position_state,COUNT(*) FROM sim_read_lot GROUP BY app_id,position_state "
                    "ORDER BY app_id,position_state"
                ):
                    counts = lots_by_app.setdefault(app_id, {})
                    if len(counts) < 5:
                        counts[state] = count
                active_apps = {r[0] for r in c.execute(
                    "SELECT app_id FROM live_indicator_jobs WHERE status IN ('pending','running') UNION "
                    "SELECT app_id FROM sim_attempt WHERE request_json IS NOT NULL AND state IN ('pending','running')"
                )}
                for app in self.sim.apps:
                    progress = progress_by_app.get(app)
                    config = config_by_app.get(app)
                    # Keep the indexed, limited lookup for the next item in each queue.
                    work = c.execute(
                        f"SELECT work_key,kind,state,reason,due_at,next_due_at,failure_count FROM sim_work "
                        f"WHERE app_id=? AND {unresolved} ORDER BY COALESCE(next_due_at,due_at),due_at,work_key LIMIT 1",
                        (app,),
                    ).fetchone()
                    work_counts = counts_by_app.get(app, {})
                    oldest = oldest_by_app.get(app)
                    success_at = success_by_app.get(app)
                    source_waiting = waiting_by_app.get(app, 0)
                    latest_activity_at = activity_by_app.get(app)
                    lot_states = lots_by_app.get(app, {})
                    active_request = app in active_apps
                    source_matches = bool(config and json.loads(config["source_json"]) == self.sim.sources[app])
                    source_state = json.loads(progress["source_state_json"]) if progress else {}
                    version = (json.loads(config["pointer_json"]).get("shortlist_version")
                               if config and config["pointer_json"] else None)
                    selection = source_state.get("selection", {})
                    selection_counts = selection.get("counts", {}) if selection.get("manifest_id") == version else {}
                    selection_state = ("not_started" if not config else "no_publication" if not version else
                                       "unavailable" if selection_counts.get("unavailable") else
                                       "selected" if selection_counts.get("selected") else
                                       "no_signal" if selection_counts.get("no_signal") else "not_evaluated")
                    permits = control["permits"]
                    work_due = work["next_due_at"] or work["due_at"] if work else None
                    applications.append(dict(
                        app_id=app,
                        integration_state="implemented",
                        resolved_day=progress["resolved_day"] if progress else None,
                        last_completed_strategy_day=progress["resolved_day"] if progress else None,
                        last_success_day=progress["last_success_day"] if progress else None,
                        last_success_at=success_at,
                        oldest_unresolved_day=oldest,
                        oldest_unprocessed_day=oldest,
                        source_state=source_state,
                        selection_state=selection_state,
                        source_waiting_work_count=source_waiting,
                        latest_activity_at=latest_activity_at,
                        position_state_counts=lot_states,
                        source_binding_state="matched" if source_matches else "mismatch" if config else "not_started",
                        activation_revision=config["activation_revision"] if config else None,
                        active_shortlist_version=version,
                        projection_state=config["projection_state"] if config else None,
                        active_request=active_request,
                        unresolved_work_counts=work_counts,
                        next_work=dict(work) if work else None,
                        original_due_at=work["due_at"] if work else None,
                        effective_next_at=(work_due if work and permits["capture" if work["kind"] == "strategy" else "saved_buys"] else None),
                        blocked_reason=("Resume required" if work and work["kind"] == "strategy" and control["state"] == "paused"
                                        else "Start required" if work and control["state"] in ("stopped", "stopping")
                                        else "configuration_projection_pending" if config and config["projection_state"] != "complete"
                                        else "source_binding_mismatch" if config and not source_matches
                                        else "waiting_capacity" if work and admitted >= 4
                                        else work["reason"] if work else None),
                    ))
                pending_exits = c.execute(
                    "SELECT COUNT(*) FROM sim_leg l JOIN sim_read_lot r ON r.lot_id=l.lot_id "
                    "WHERE l.role='exit' AND l.status='planned' AND r.position_state='open'"
                ).fetchone()[0]
                blocked_legs = c.execute(
                    "SELECT COUNT(*) FROM sim_leg l JOIN sim_work w ON w.leg_id=l.id "
                    "WHERE l.status='planned' AND w.state='waiting_source'"
                ).fetchone()[0]
                issue_total = c.execute(
                    "SELECT COUNT(*) FROM sim_work WHERE reason IS NOT NULL "
                    "AND state NOT IN ('completed','completed_no_exposure','sealed')"
                ).fetchone()[0]
                recent_issues = [dict(row) for row in c.execute(
                    "SELECT work_key,app_id,kind,state,reason,due_at,next_due_at "
                    "FROM sim_work WHERE reason IS NOT NULL "
                    "AND state NOT IN ('completed','completed_no_exposure','sealed') "
                    "ORDER BY COALESCE(next_due_at,due_at),work_key LIMIT 20"
                )]
                next_run = min((item["effective_next_at"] for item in applications
                                if item["effective_next_at"]), default=None)
                data = dict(
                    control=control,
                    runtime_phase=self.sim.phase,
                    active_work=bool(admitted
                                     or control["state"] == "stopping"
                                     or self.sim.phase == "recovering"
                                     or updater["state"] == "running"),
                    admitted_count=admitted,
                    capacity=4,
                    waiting_capacity=admitted >= 4,
                    pending_projection_count=projections,
                    applications=applications,
                    apps=applications,
                    pending_exit_count=pending_exits,
                    blocked_price_leg_count=blocked_legs,
                    next_run_at=next_run,
                    recent_issues=recent_issues,
                    total_issue_count=issue_total,
                    omitted_issue_count=max(0, issue_total - len(recent_issues)),
                    recent_attempts=[dict(row) for row in c.execute(
                        "SELECT id,app_id,kind,state,operational_revision,timeout_seconds,requested_at,started_at,ended_at,error FROM sim_attempt WHERE request_json IS NOT NULL ORDER BY requested_at DESC,id DESC LIMIT 10"
                    )],
                    resources=dict(
                        sqlite_main_bytes=c.execute("PRAGMA page_count").fetchone()[0]
                        * c.execute("PRAGMA page_size").fetchone()[0],
                        source_bytes=None,
                        worker_memory_bytes=None,
                    ),
                    updater_notice=updater_notice,
                    market_updater=updater,
                    completed_trade_history=trade_history,
                    backup={"kind": "sqlite_only", "full_bundle": False},
                    extensions=self.extensions(updater),
                )
            elif view in ("activity", "export_activity"):
                data = self._activity(c, params, export=view == "export_activity")
                if view == "export_activity":
                    lot_scope = {key: params[key] for key in (
                        "app_id", "symbol", "lot_id", "basket_event_id") if key in params}
                    data["summary"] = (self._positions(c, lot_scope, completed, True)["summary"]
                                       if lot_scope else None)
                    data["summary_scope"] = ("current lifetime lots matching identity filters"
                                             if lot_scope else "mode activity; no lot financial scope")
            elif view == "lot":
                row = c.execute(
                    "SELECT body FROM sim_read_lot WHERE lot_id=?", (identity,)
                ).fetchone()
                if row is None:
                    raise LookupError("Position not found in this mode.")
                data = self._row(json.loads(row[0]), completed)
                data["next_step"] = self._next_step(c, identity)
                data["plan"] = json.loads(
                    c.execute(
                        "SELECT body FROM sim_plan WHERE lot_id=?", (identity,)
                    ).fetchone()[0]
                )
                data["legs"] = [
                    dict(r)
                    for r in c.execute(
                        "SELECT id,side,role,sequence,reference_json,allocation_usdt,status FROM sim_leg WHERE lot_id=? ORDER BY role,sequence",
                        (identity,),
                    )
                ]
                data["fills"] = [
                    json.loads(r[0])
                    for r in c.execute(
                        "SELECT body FROM sim_fill WHERE lot_id=? ORDER BY processed_at,id",
                        (identity,),
                    )
                ]
                basket = c.execute(
                    "SELECT natural_json FROM sim_basket WHERE id=?",
                    (data["basket_event_id"],),
                ).fetchone()
                data["source_occurrence"] = json.loads(basket[0]) if basket else None
                data["basket_member_count_total"] = c.execute(
                    "SELECT COUNT(*) FROM sim_lot WHERE basket_id=?",
                    (data["basket_event_id"],),
                ).fetchone()[0]
                data["policy"] = data["plan"]["policy"]
                data["activity_url"] = "/portfolio/activity?lot_id=" + identity
                data["basket_url"] = "/portfolio/baskets/" + data["basket_event_id"]
            else:
                raise ValueError("Unsupported portfolio read")
            if view in ("export_positions", "export_activity"):
                data["settings_snapshot"] = dict(
                    fixed_policy=SimulationPolicy().model_dump(mode="json"),
                    combined_app_policies={a:combined_policy() for a in self.sim.apps if a in COMBINED_APPS},
                    standalone_app_policies={a:side_policy(a) for a in self.sim.apps if a in STUDY_APPS},
                    effective_application_scope=list(self.sim.apps),
                    operational=self.sim._settings(c), sources=self.sim.sources,
                    extension_contract_version="c8.bounded-extensions.v1",
                    extensions=self.extensions(updater), market_updater=updater,
                    backup={"kind": "sqlite_only", "full_bundle": False},
                )
            envelope["data"] = data
            return envelope

    @staticmethod
    def extensions(updater=None):
        enabled = bool(updater and updater["enabled"])
        records = (
            ("C8-EXT01", "implemented", "enabled" if enabled else "disabled",
             "Daily market data updater",
             ["C2", "C3"], "Service-owned daily update at 08:10 Asia/Kuala_Lumpur. "
             "Execution status is independent of candle freshness; missing inputs remain pending."),
            ("C8-EXT02", "selected_optional_deferral", "deferred", "Advanced per-parameter scheduling deferred",
             ["C3"], "Later days wait behind this application's oldest unresolved day."),
            ("C8-EXT03", "selected_optional_deferral", "deferred", "Advanced manual recovery tools unavailable",
             ["C4", "C7"], "Normal owned retry and isolated restore remain available."),
            ("C8-EXT04", "selected_optional_deferral", "deferred", "Unattended startup not configured",
             ["C4"], "Start the dashboard manually; saved running intent catches up after launch."),
        )
        return [dict(extension_id=ident, classification=classification, status=status,
                     available=enabled if ident == "C8-EXT01" else False, label=label, owner_contracts=owners,
                     limitation=limitation, required_for_local_simulation=False)
                for ident, classification, status, label, owners, limitation in records]

    @staticmethod
    def _next_step(c, lot):
        row = c.execute(
            "SELECT l.id leg_id,l.side,l.sequence,l.reference_date,l.reference_json,"
            "w.state work_state,w.reason,w.due_at,w.next_due_at "
            "FROM sim_leg l LEFT JOIN sim_work w ON w.leg_id=l.id "
            "WHERE l.lot_id=? AND l.status='planned' "
            "ORDER BY l.reference_date,l.side,l.sequence,l.id LIMIT 1", (lot,)
        ).fetchone()
        return dict(row) if row else None

    @staticmethod
    def _row(body, completed):
        state = (
            "not_required"
            if body["remaining_quantity"] == "0"
            else "missing"
            if not body["mark_reference_date"]
            or body["mark_reference_date"] > completed
            else "current"
            if body["mark_reference_date"] == completed
            else "stale"
        )
        body["price_state"] = state
        body["price_available"] = state in ("current", "stale")
        body["mark_lag_days"] = ((date.fromisoformat(completed) - date.fromisoformat(body["mark_reference_date"])).days
                                 if body["price_available"] else None)
        body["remaining_quantity_display"] = display_significant(body["remaining_quantity"], 8)
        body["effective_entry_price_display"] = display_significant(body.get("effective_entry_price"), 12)
        if state == "missing":
            for key in (
                "marked_value_usdt",
                "gross_unrealized_pnl_usdt",
                "net_unrealized_pnl_usdt",
                "total_net_pnl_usdt",
                "mark_price", "mark_reference_date", "mark_source_value_text", "mark_source_numeric_kind",
                "mark_origin", "valuation_raw_minus_posted_residual_usdt",
            ):
                body[key] = None
        return body

    def _positions(self, c, p, completed, overview, *, export=False):
        price = "CASE WHEN json_extract(body,'$.remaining_quantity')='0' THEN 'not_required' WHEN mark_date IS NULL OR mark_date>? THEN 'missing' WHEN mark_date=? THEN 'current' ELSE 'stale' END"
        conditions, values = [], [completed, completed]
        for field, column in {
            "app_id": "app_id",
            "symbol": "symbol",
            "market_type": "market_type",
            "basket_event_id": "basket_id",
            "lot_id": "lot_id",
            "position_state": "position_state",
            "price_state": "price_state",
        }.items():
            if p.get(field) not in (None, "all"):
                conditions.append(column + "=?")
                values.append(p[field])
        for field, operator in (("from", ">="), ("to", "<=")):
            if field in p:
                conditions.append("signal_date" + operator + "?")
                values.append(p[field])
        if p.get("q"):
            conditions.append(
                "instr(lower(symbol||json_extract(body,'$.parameter_summary')),lower(?))>0"
            )
            values.append(p["q"])
        cte = (
            "WITH priced AS (SELECT *,"
            + price
            + " price_state FROM sim_read_lot), filtered AS (SELECT * FROM priced"
            + (" WHERE " + " AND ".join(conditions) if conditions else "")
            + ") "
        )
        if overview:
            summary, attribution = self._summary(c, cte, values, by_app=True)
            return dict(summary=summary, app_attribution=attribution)
        summary = self._summary(c, cte, values)
        total = summary["lot_count"]
        if export and total > 10_000:
            raise ExportLimit(total, "More than 10,000 matching positions; narrow the filters.")
        size = p.get("page_size", 20)
        pages = max(1, math.ceil(total / size))
        page = min(p.get("page", 1), pages)
        order = {
            "signal_date_desc": "signal_date DESC,lot_id",
            "symbol_asc": "symbol,lot_id",
            "next_due_asc": "next_due IS NULL,next_due,lot_id",
            "net_pnl_desc": "CASE WHEN price_state='missing' THEN NULL ELSE net_pnl_total END IS NULL,CASE WHEN price_state='missing' THEN NULL ELSE net_pnl_total END COLLATE DECIMAL DESC,lot_id",
        }[p.get("sort", "signal_date_desc")]
        rows = [
            dict(self._row(json.loads(r["body"]), completed),
                 next_step=self._next_step(c, r["lot_id"]))
            for r in c.execute(
                cte + "SELECT * FROM filtered ORDER BY " + order + " LIMIT ? OFFSET ?",
                values + ([total, 0] if export else [size, (page - 1) * size]),
            )
        ]
        return dict(
            rows=rows,
            summary=summary,
            pagination=dict(
                page=page,
                page_size=size,
                pages=pages,
                total_matching=total,
                has_previous=page > 1,
                has_next=page < pages,
            ),
        )

    @staticmethod
    def _summary(c, cte, values, *, by_app=False):
        fields = (
            "planned_buy_allocation_usdt",
            "pending_buy_allocation_usdt",
            "sealed_unspent_allocation_usdt",
            "unspent_allocation_usdt",
            "filled_buy_notional_usdt",
            "buy_notional_funding_usdt",
            "fee_funding_usdt",
            "total_funding_usdt",
            "sell_proceeds_usdt",
            "gross_realized_pnl_usdt",
            "net_realized_pnl_usdt",
            "entry_fees_usdt",
            "exit_fees_usdt",
            "remaining_buy_cost_usdt",
            "realized_buy_cost_usdt",
            "realized_entry_fees_usdt",
            "remaining_entry_fees_usdt",
        )
        selected = [
            "COUNT(*) lot_count",
            "COUNT(DISTINCT basket_id) basket_event_count",
            "SUM(position_state='pending_entry') pending_entry_lot_count",
            "SUM(position_state='closed') closed_lot_count",
            "SUM(position_state='unfilled') unfilled_lot_count",
            "SUM(json_extract(body,'$.remaining_quantity')!='0') n",
            "SUM(price_state IN ('current','stale')) k",
            "SUM(price_state='current') current_count",
            "SUM(price_state='stale') stale_count",
            "SUM(evaluation_state='error' AND json_extract(body,'$.remaining_quantity')!='0') error_count",
        ]
        selected += [
            "decimal_sum(json_extract(body,'$." + key + "')) " + key for key in fields
        ]
        selected.append(
            "decimal_sum(CASE WHEN position_state='open' THEN "
            "json_extract(body,'$.planned_buy_allocation_usdt') ELSE '0' END) "
            "open_planned_buy_allocation_usdt"
        )
        for key in (
            "marked_value_usdt",
            "gross_unrealized_pnl_usdt",
            "net_unrealized_pnl_usdt",
        ):
            selected.append(
                "decimal_sum(CASE WHEN price_state IN ('current','stale') THEN json_extract(body,'$."
                + key
                + "') ELSE '0' END) priced_"
                + key
            )
        for key in ("remaining_buy_cost_usdt", "remaining_entry_fees_usdt"):
            selected.append(
                "decimal_sum(CASE WHEN price_state='missing' THEN json_extract(body,'$."
                + key
                + "') ELSE '0' END) unpriced_"
                + key
            )
        query = cte + "SELECT " + ("app_id," if by_app else "") + ",".join(selected) + " FROM filtered"
        if by_app:
            grouped = {row["app_id"]: dict(row) for row in c.execute(query + " GROUP BY app_id", values)}
            if not grouped:
                return SimulationReads._summary(c, cte, values), []
            # Basket identity includes app_id. Hence each app's distinct basket
            # count is disjoint, and exact sums of raw group postings recover
            # the global counts/amounts before applying any null/coverage rules.
            raw = {}
            count_fields = {"lot_count", "basket_event_count", "pending_entry_lot_count",
                            "closed_lot_count", "unfilled_lot_count", "n", "k",
                            "current_count", "stale_count", "error_count"}
            for key in next(iter(grouped.values())):
                if key == "app_id":
                    continue
                parts = [row[key] for row in grouped.values()]
                raw[key] = (sum(part or 0 for part in parts) if key in count_fields else
                            canonical(exact_sum(Decimal(part or "0") for part in parts)))
            attribution = [SimulationReads._complete_summary(grouped[app], fields)
                           for app in APP_IDS if app in grouped]
            return SimulationReads._complete_summary(raw, fields), attribution
        row = dict(c.execute(query, values).fetchone())
        return SimulationReads._complete_summary(row, fields)

    @staticmethod
    def _complete_summary(row, fields):
        for key in (*fields, "open_planned_buy_allocation_usdt"):
            row[key] = row[key] or "0"
        for key in ("pending_entry_lot_count", "closed_lot_count", "unfilled_lot_count"):
            row[key] = row[key] or 0
        n, k = row.pop("n") or 0, row.pop("k") or 0
        errors, current, stale = (
            row.pop("error_count") or 0,
            row.pop("current_count") or 0,
            row.pop("stale_count") or 0,
        )
        fees = exact_sum(
            (Decimal(row["entry_fees_usdt"]), Decimal(row["exit_fees_usdt"]))
        )
        row.update(
            captured_lot_count=row["lot_count"],
            open_exposure_lot_count=n,
            open_lot_count=n,
            valued_open_lot_count=k,
            current_valued_lot_count=current,
            stale_valued_lot_count=stale,
            unpriced_lot_count=n - k,
            evaluation_error_lot_count=errors,
            valuation_complete=k == n,
            price_coverage_ratio=canonical(divide50(Decimal(k), Decimal(n)))
            if n
            else None,
            all_marks_current=(k == n and current == n and not errors) if n else None,
            executed_fees_usdt=canonical(fees),
        )
        for key in (
            "marked_value_usdt",
            "gross_unrealized_pnl_usdt",
            "net_unrealized_pnl_usdt",
        ):
            value = row.pop("priced_" + key) or "0"
            row[
                "priced_marked_value_usdt"
                if key == "marked_value_usdt"
                else key.replace("_usdt", "_priced_usdt")
            ] = value if k or not n else None
            row[key] = value if k == n else None
        for key in (
            "unpriced_remaining_buy_cost_usdt",
            "unpriced_remaining_entry_fees_usdt",
        ):
            row[key] = row[key] or "0"
        gross_real = Decimal(row["gross_realized_pnl_usdt"])
        priced_gross = Decimal(row["gross_unrealized_pnl_priced_usdt"] or "0")
        row["total_gross_pnl_usdt"] = (
            canonical(exact_sum((gross_real, priced_gross))) if k == n else None
        )
        row["total_net_pnl_usdt"] = (
            canonical(difference(exact_sum((gross_real, priced_gross)), fees))
            if k == n
            else None
        )
        row["partial_net_pnl_usdt"] = (
            canonical(difference(exact_sum((gross_real, priced_gross)), fees))
            if 0 < k < n
            else None
        )
        row["valuation_state"] = (
            "empty"
            if not row["lot_count"]
            else "no_open_exposure"
            if not n
            else "partial"
            if 0 < k < n
            else "error"
            if errors
            else "unavailable"
            if not k
            else "stale"
            if stale
            else "current"
        )
        return row

    @staticmethod
    def _activity(c, p, *, export=False):
        conditions, values = [], []
        for field, column in {
            "app_id": "app_id",
            "symbol": "symbol",
            "lot_id": "lot_id",
            "basket_event_id": "basket_id",
            "attempt_id": "attempt_id",
            "kind": "kind",
        }.items():
            if p.get(field) not in (None, "all"):
                conditions.append(column + "=?")
                values.append(p[field])
        column = (
            "reference_date"
            if p.get("date_basis") == "reference"
            else "substr(processed_at,1,10)"
        )
        for field, op in (("from", ">="), ("to", "<=")):
            if field in p:
                conditions.append(column + op + "?")
                values.append(p[field])
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        total = c.execute(
            "SELECT COUNT(*) FROM sim_activity" + where, values
        ).fetchone()[0]
        if export and total > 10_000:
            raise ExportLimit(total, "More than 10,000 matching activities; narrow the filters.")
        size = p.get("page_size", 20)
        pages = max(1, math.ceil(total / size))
        page = min(p.get("page", 1), pages)
        order = (
            "reference_date IS NULL,reference_date DESC,processed_at DESC,id"
            if p.get("sort") == "reference_desc"
            else "processed_at DESC,id"
        )
        rows = [dict(r) for r in c.execute(
            """SELECT a.*,m.text AS resolved_message,r.text AS resolved_reason
               FROM sim_activity a
               LEFT JOIN sim_activity_text m ON m.code=a.message_code
               LEFT JOIN sim_activity_text r ON r.code=a.reason_code""" + where + " ORDER BY " + order
            + " LIMIT ? OFFSET ?",
            values + ([total, 0] if export else [size, (page - 1) * size]),
        )]
        attempts = {}
        attempt_ids = sorted({row["attempt_id"] for row in rows if row["attempt_id"]})
        for start in range(0, len(attempt_ids), 500):
            group = attempt_ids[start:start + 500]
            attempts.update({row["id"]: row for row in c.execute(
                "SELECT id,operational_revision,timeout_seconds FROM sim_attempt WHERE id IN ("
                + ",".join("?" for _ in group) + ")", group,
            )})
        for row in rows:
            body = json.loads(row["body"])
            # Keep the existing API and HTML/export body contract. The compact
            # references are a storage detail, not a changed public message.
            restored = False
            for field in ("message", "reason"):
                code = row.pop(field + "_code")
                text = row.pop("resolved_" + field)
                if code is not None:
                    if text is None:
                        raise ValueError("Activity text reference is missing")
                    body[field] = text
                    restored = True
            if restored:
                row["body"] = encoded(body)
            attempt = attempts.get(row["attempt_id"])
            row.update(activity_id=row["id"], basket_event_id=row["basket_id"],
                       message=body.get("message"), state=body.get("state"),
                       reason=body.get("reason"),
                       reference_precision=body.get("reference_precision"),
                       operational_revision=attempt["operational_revision"] if attempt else None,
                       calculation_timeout_seconds=attempt["timeout_seconds"] if attempt else None)
            row.update({key: body.get(key) for key in ("plan_id", "leg_id", "fill_id", "side",
                                                      "quantity", "execution_price", "volume_usdt", "fee_usdt")})
        return dict(
            rows=rows,
            pagination=dict(
                page=page,
                page_size=size,
                pages=pages,
                total_matching=total,
                has_previous=page > 1,
                has_next=page < pages,
            ),
        )
