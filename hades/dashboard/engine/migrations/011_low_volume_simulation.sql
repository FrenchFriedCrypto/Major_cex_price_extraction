CREATE TABLE sim_publication(
 mode TEXT NOT NULL, app_id TEXT NOT NULL, revision INTEGER NOT NULL, effective_at TEXT NOT NULL,
 pointer_json TEXT NOT NULL CHECK(json_valid(pointer_json)),
 manifest_json TEXT CHECK(manifest_json IS NULL OR json_valid(manifest_json)), projection_state TEXT NOT NULL,
 PRIMARY KEY(mode,app_id)
);
CREATE TABLE sim_app_config(
 portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id), app_id TEXT NOT NULL,
 activation_revision INTEGER NOT NULL, manifest_json TEXT CHECK(manifest_json IS NULL OR json_valid(manifest_json)),
 source_json TEXT NOT NULL CHECK(json_valid(source_json)), pointer_json TEXT CHECK(pointer_json IS NULL OR json_valid(pointer_json)),
 projection_state TEXT NOT NULL, PRIMARY KEY(portfolio_id,app_id)
);
CREATE TABLE sim_membership(
 id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id), app_id TEXT NOT NULL,
 parameter_key TEXT NOT NULL, parameter_json TEXT NOT NULL CHECK(json_valid(parameter_json)),
 methodology_version TEXT NOT NULL, first_day TEXT NOT NULL, removed_at TEXT,
 activation_revision INTEGER NOT NULL
);
CREATE UNIQUE INDEX sim_membership_active ON sim_membership(portfolio_id,app_id,parameter_key) WHERE removed_at IS NULL;
CREATE TABLE sim_scope(
 work_key TEXT PRIMARY KEY REFERENCES sim_work(work_key), membership_id TEXT NOT NULL REFERENCES sim_membership(id),
 strategy_day TEXT NOT NULL
);
ALTER TABLE sim_attempt ADD COLUMN app_id TEXT;
ALTER TABLE sim_attempt ADD COLUMN kind TEXT;
ALTER TABLE sim_attempt ADD COLUMN request_json TEXT CHECK(request_json IS NULL OR json_valid(request_json));
ALTER TABLE sim_attempt ADD COLUMN output_path TEXT;
ALTER TABLE sim_attempt ADD COLUMN error TEXT;
CREATE UNIQUE INDEX sim_app_attempt ON sim_attempt(app_id) WHERE state IN ('pending','running') AND request_json IS NOT NULL;
CREATE TABLE sim_command_receipt(
 mode TEXT NOT NULL, kind TEXT NOT NULL, request_key TEXT NOT NULL,
 payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), receipt_json TEXT NOT NULL CHECK(json_valid(receipt_json)),
 PRIMARY KEY(mode,kind,request_key)
);
CREATE TABLE sim_mark(
 lot_id TEXT PRIMARY KEY REFERENCES sim_lot(id), basis_revision INTEGER NOT NULL,
 source_binding_id TEXT NOT NULL REFERENCES sim_source_binding(id),
 body TEXT NOT NULL CHECK(json_valid(body))
);
CREATE TABLE sim_activity(
 id TEXT PRIMARY KEY, origin TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, app_id TEXT,
 lot_id TEXT REFERENCES sim_lot(id), basket_id TEXT REFERENCES sim_basket(id), symbol TEXT, attempt_id TEXT REFERENCES sim_attempt(id),
 processed_at TEXT NOT NULL, reference_date TEXT, body TEXT NOT NULL CHECK(json_valid(body))
);
CREATE INDEX sim_activity_time ON sim_activity(processed_at DESC,id);
CREATE INDEX sim_scope_day ON sim_scope(strategy_day,work_key);
CREATE TABLE sim_read_lot(
 lot_id TEXT PRIMARY KEY REFERENCES sim_lot(id), app_id TEXT NOT NULL, symbol TEXT NOT NULL,
 market_type TEXT NOT NULL, basket_id TEXT NOT NULL, signal_date TEXT NOT NULL,
 position_state TEXT NOT NULL, mark_date TEXT, evaluation_state TEXT NOT NULL,
 next_due TEXT, net_pnl_total TEXT, body TEXT NOT NULL CHECK(json_valid(body))
);
CREATE INDEX sim_read_lot_filters ON sim_read_lot(app_id,symbol,position_state,signal_date,lot_id);
