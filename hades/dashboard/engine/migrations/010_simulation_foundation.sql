-- Simulation has its own immutable policy/allocation basis; legacy tables are untouched.
CREATE TABLE sim_schema_metadata(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL CHECK(json_valid(body)));
CREATE TABLE sim_state(id INTEGER PRIMARY KEY CHECK(id=1), state_revision INTEGER NOT NULL CHECK(state_revision>=0));
INSERT INTO sim_state VALUES(1,0);
CREATE TABLE sim_operational_settings(
  revision INTEGER PRIMARY KEY CHECK(revision>0),
  calculation_timeout_seconds INTEGER NOT NULL CHECK(typeof(calculation_timeout_seconds)='integer' AND calculation_timeout_seconds BETWEEN 1 AND 900),
  updated_at TEXT NOT NULL
);
CREATE TABLE sim_portfolio(
  id TEXT PRIMARY KEY, mode TEXT NOT NULL UNIQUE CHECK(mode IN ('demo','real')),
  policy_json TEXT NOT NULL CHECK(json_valid(policy_json)),
  started_at TEXT NOT NULL, first_eligible_strategy_day TEXT NOT NULL,
  baselines_json TEXT NOT NULL CHECK(json_valid(baselines_json)),
  control_state TEXT NOT NULL CHECK(control_state IN ('running','paused','stopping','stopped')),
  control_revision INTEGER NOT NULL CHECK(control_revision>0),
  operational_revision INTEGER NOT NULL REFERENCES sim_operational_settings(revision)
);
CREATE TRIGGER sim_portfolio_frozen BEFORE UPDATE OF id,mode,policy_json,started_at,first_eligible_strategy_day,baselines_json
ON sim_portfolio BEGIN SELECT RAISE(ABORT,'simulation start and policy are immutable'); END;
CREATE TABLE sim_source_binding(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  body TEXT NOT NULL CHECK(json_valid(body)), UNIQUE(portfolio_id,id)
);
CREATE TABLE sim_basket(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('spikescope','low-volume','low-volatility','dip','crash-twap')),
  natural_json TEXT NOT NULL CHECK(json_valid(natural_json)), UNIQUE(portfolio_id,id)
);
CREATE TABLE sim_lot(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  basket_id TEXT NOT NULL, source_binding_id TEXT NOT NULL,
  signal_reference_date TEXT NOT NULL, created_at TEXT NOT NULL,
  basis_revision INTEGER NOT NULL DEFAULT 1 CHECK(basis_revision>0),
  FOREIGN KEY(portfolio_id,basket_id) REFERENCES sim_basket(portfolio_id,id),
  FOREIGN KEY(portfolio_id,source_binding_id) REFERENCES sim_source_binding(portfolio_id,id)
);
CREATE INDEX sim_lot_basket ON sim_lot(basket_id,id);
CREATE INDEX sim_lot_cohort ON sim_lot(portfolio_id,signal_reference_date,id);
CREATE TABLE sim_plan(
  id TEXT PRIMARY KEY, lot_id TEXT NOT NULL UNIQUE REFERENCES sim_lot(id),
  body TEXT NOT NULL CHECK(json_valid(body)), UNIQUE(id,lot_id)
);
CREATE TABLE sim_leg(
  id TEXT PRIMARY KEY, lot_id TEXT NOT NULL REFERENCES sim_lot(id), plan_id TEXT NOT NULL,
  side TEXT NOT NULL CHECK(side IN ('buy','sell')), sequence INTEGER NOT NULL CHECK(sequence>=0),
  reference_json TEXT NOT NULL CHECK(json_valid(reference_json)), reference_date TEXT NOT NULL,
  allocation_usdt TEXT,
  status TEXT NOT NULL CHECK(status IN ('planned','filled','unfilled_at_exit','completed_no_exposure')),
  UNIQUE(lot_id,side,sequence), UNIQUE(id,lot_id),
  FOREIGN KEY(plan_id,lot_id) REFERENCES sim_plan(id,lot_id),
  CHECK((side='buy' AND allocation_usdt IS NOT NULL) OR (side='sell' AND sequence=0 AND allocation_usdt IS NULL))
);
CREATE INDEX sim_leg_pending ON sim_leg(status,reference_date,lot_id);
CREATE TRIGGER sim_leg_frozen BEFORE UPDATE OF id,lot_id,plan_id,side,sequence,reference_json,reference_date,allocation_usdt
ON sim_leg BEGIN SELECT RAISE(ABORT,'simulation leg is immutable'); END;
CREATE TABLE sim_work(
  work_key TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  kind TEXT NOT NULL CHECK(kind IN ('strategy','leg','valuation')),
  app_id TEXT NOT NULL, natural_json TEXT NOT NULL CHECK(json_valid(natural_json)),
  leg_id TEXT UNIQUE REFERENCES sim_leg(id),
  state TEXT NOT NULL, reason TEXT, due_at TEXT NOT NULL, next_due_at TEXT,
  failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count>=0),
  result_json TEXT CHECK(result_json IS NULL OR json_valid(result_json))
);
CREATE INDEX sim_work_due ON sim_work(state,next_due_at,due_at,app_id);
CREATE TABLE sim_attempt(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  operational_revision INTEGER NOT NULL REFERENCES sim_operational_settings(revision),
  timeout_seconds INTEGER NOT NULL CHECK(typeof(timeout_seconds)='integer' AND timeout_seconds BETWEEN 1 AND 900),
  requested_at TEXT NOT NULL, started_at TEXT, ended_at TEXT, state TEXT NOT NULL,
  provenance_json TEXT NOT NULL CHECK(json_valid(provenance_json))
);
CREATE TABLE sim_attempt_work(
  attempt_id TEXT NOT NULL REFERENCES sim_attempt(id), work_key TEXT NOT NULL REFERENCES sim_work(work_key),
  PRIMARY KEY(attempt_id,work_key)
);
CREATE TABLE sim_fill(
  id TEXT PRIMARY KEY, leg_id TEXT NOT NULL UNIQUE, lot_id TEXT NOT NULL,
  attempt_id TEXT NOT NULL REFERENCES sim_attempt(id),
  immutable_payload_json TEXT NOT NULL CHECK(json_valid(immutable_payload_json)),
  body TEXT NOT NULL CHECK(json_valid(body)), processed_at TEXT NOT NULL,
  FOREIGN KEY(leg_id,lot_id) REFERENCES sim_leg(id,lot_id)
);
CREATE INDEX sim_fill_lot ON sim_fill(lot_id,leg_id);
CREATE TABLE sim_fee(
  fill_id TEXT PRIMARY KEY REFERENCES sim_fill(id), amount_usdt TEXT NOT NULL,
  raw_usdt TEXT NOT NULL, residual_usdt TEXT NOT NULL
);
CREATE TABLE sim_funding(
  fill_id TEXT PRIMARY KEY REFERENCES sim_fill(id), buy_notional_usdt TEXT NOT NULL, fee_usdt TEXT NOT NULL
);
CREATE TABLE sim_projection(
  lot_id TEXT PRIMARY KEY REFERENCES sim_lot(id), basis_revision INTEGER NOT NULL CHECK(basis_revision>0),
  position_state TEXT NOT NULL, body TEXT NOT NULL CHECK(json_valid(body))
);
CREATE INDEX sim_projection_state ON sim_projection(position_state,lot_id);
CREATE TABLE sim_outcome(
  work_key TEXT PRIMARY KEY REFERENCES sim_work(work_key), disposition TEXT NOT NULL,
  body TEXT NOT NULL CHECK(json_valid(body)), accepted_at TEXT NOT NULL
);
CREATE TABLE sim_progress(
  portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id), app_id TEXT NOT NULL, scope_key TEXT NOT NULL,
  resolved_day TEXT, last_success_day TEXT, source_state_json TEXT NOT NULL CHECK(json_valid(source_state_json)),
  PRIMARY KEY(portfolio_id,app_id,scope_key)
);
CREATE TABLE sim_receipt(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  kind TEXT NOT NULL, request_key TEXT NOT NULL, payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  result_json TEXT NOT NULL CHECK(json_valid(result_json)), accepted_at TEXT NOT NULL,
  UNIQUE(portfolio_id,kind,request_key)
);
CREATE TABLE sim_activation(
  portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id), app_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK(revision>0), effective_at TEXT NOT NULL,
  body TEXT NOT NULL CHECK(json_valid(body)), projection_state TEXT NOT NULL,
  PRIMARY KEY(portfolio_id,app_id,revision)
);
CREATE TABLE sim_file_reference(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL, role TEXT NOT NULL, relative_path TEXT NOT NULL UNIQUE,
  sha256 TEXT NOT NULL, size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
  schema_version INTEGER NOT NULL CHECK(schema_version>0), required INTEGER NOT NULL CHECK(required IN (0,1)),
  attempt_id TEXT REFERENCES sim_attempt(id)
);
-- Accepted economic/source evidence cannot be edited or deleted into a replay.
CREATE TRIGGER sim_plan_no_update BEFORE UPDATE ON sim_plan BEGIN SELECT RAISE(ABORT,'saved plan is immutable'); END;
CREATE TRIGGER sim_fill_no_update BEFORE UPDATE ON sim_fill BEGIN SELECT RAISE(ABORT,'saved fill is immutable'); END;
CREATE TRIGGER sim_fee_no_update BEFORE UPDATE ON sim_fee BEGIN SELECT RAISE(ABORT,'saved fee is immutable'); END;
CREATE TRIGGER sim_funding_no_update BEFORE UPDATE ON sim_funding BEGIN SELECT RAISE(ABORT,'saved funding is immutable'); END;
CREATE TRIGGER sim_source_no_update BEFORE UPDATE ON sim_source_binding BEGIN SELECT RAISE(ABORT,'saved source is immutable'); END;
CREATE TRIGGER sim_basket_no_update BEFORE UPDATE ON sim_basket BEGIN SELECT RAISE(ABORT,'saved occurrence is immutable'); END;
CREATE TRIGGER sim_fill_no_delete BEFORE DELETE ON sim_fill BEGIN SELECT RAISE(ABORT,'saved fill is immutable'); END;
CREATE TRIGGER sim_fee_no_delete BEFORE DELETE ON sim_fee BEGIN SELECT RAISE(ABORT,'saved fee is immutable'); END;
CREATE TRIGGER sim_funding_no_delete BEFORE DELETE ON sim_funding BEGIN SELECT RAISE(ABORT,'saved funding is immutable'); END;
CREATE TRIGGER sim_plan_no_delete BEFORE DELETE ON sim_plan BEGIN SELECT RAISE(ABORT,'saved plan is immutable'); END;
CREATE TRIGGER sim_source_no_delete BEFORE DELETE ON sim_source_binding BEGIN SELECT RAISE(ABORT,'saved source is immutable'); END;
CREATE TRIGGER sim_outcome_no_update BEFORE UPDATE ON sim_outcome BEGIN SELECT RAISE(ABORT,'saved outcome is immutable'); END;
CREATE TRIGGER sim_outcome_no_delete BEFORE DELETE ON sim_outcome BEGIN SELECT RAISE(ABORT,'saved outcome is immutable'); END;
CREATE TRIGGER sim_receipt_no_update BEFORE UPDATE ON sim_receipt BEGIN SELECT RAISE(ABORT,'saved receipt is immutable'); END;
CREATE TRIGGER sim_receipt_no_delete BEFORE DELETE ON sim_receipt BEGIN SELECT RAISE(ABORT,'saved receipt is immutable'); END;
CREATE TRIGGER sim_settings_no_update BEFORE UPDATE ON sim_operational_settings BEGIN SELECT RAISE(ABORT,'applied settings are immutable'); END;
