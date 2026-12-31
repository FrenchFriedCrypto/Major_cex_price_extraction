CREATE TABLE tracker_settings(
  application_id TEXT PRIMARY KEY,
  buy_notional TEXT NOT NULL CHECK(length(buy_notional) > 0),
  currency TEXT NOT NULL CHECK(currency = 'USDT'),
  notional_basis TEXT NOT NULL CHECK(notional_basis = 'per_scheduled_buy_per_instrument'),
  version INTEGER NOT NULL CHECK(version > 0),
  updated_at TEXT NOT NULL
);

CREATE TABLE tracked_events(
  id TEXT PRIMARY KEY,
  application_id TEXT NOT NULL,
  title TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('active','completed')),
  snapshot_json TEXT NOT NULL CHECK(json_valid(snapshot_json)),
  snapshot_schema_version INTEGER NOT NULL CHECK(snapshot_schema_version > 0),
  buy_notional TEXT NOT NULL,
  currency TEXT NOT NULL CHECK(currency = 'USDT'),
  notional_basis TEXT NOT NULL CHECK(notional_basis = 'per_scheduled_buy_per_instrument'),
  settings_version INTEGER NOT NULL CHECK(settings_version > 0),
  source_job_id TEXT,
  source_run_id TEXT,
  parameter_identity_json TEXT CHECK(parameter_identity_json IS NULL OR json_valid(parameter_identity_json)),
  event_identity_json TEXT CHECK(event_identity_json IS NULL OR json_valid(event_identity_json)),
  main_notes TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  completed_at TEXT,
  edit_version INTEGER NOT NULL DEFAULT 1 CHECK(edit_version > 0),
  CHECK((status = 'active' AND completed_at IS NULL) OR
        (status = 'completed' AND completed_at IS NOT NULL))
);
CREATE INDEX tracked_events_status_created ON tracked_events(status,created_at DESC);
CREATE INDEX tracked_events_application_created ON tracked_events(application_id,created_at DESC);

CREATE TRIGGER tracked_events_immutable_snapshot BEFORE UPDATE OF
  snapshot_json,snapshot_schema_version,buy_notional,currency,notional_basis,settings_version
ON tracked_events WHEN NEW.snapshot_json IS NOT OLD.snapshot_json
  OR NEW.snapshot_schema_version IS NOT OLD.snapshot_schema_version
  OR NEW.buy_notional IS NOT OLD.buy_notional
  OR NEW.currency IS NOT OLD.currency
  OR NEW.notional_basis IS NOT OLD.notional_basis
  OR NEW.settings_version IS NOT OLD.settings_version
BEGIN
  SELECT RAISE(ABORT, 'tracked event snapshot is immutable');
END;

CREATE TABLE tracked_instruments(
  id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES tracked_events(id),
  symbol TEXT NOT NULL,
  market_type TEXT NOT NULL CHECK(market_type IN ('spot','perpetual')),
  quote_currency TEXT NOT NULL CHECK(quote_currency = 'USDT'),
  recommended_buy_total TEXT,
  display_order INTEGER NOT NULL CHECK(display_order >= 0),
  UNIQUE(event_id,id),
  UNIQUE(event_id,display_order)
);
CREATE INDEX tracked_instruments_event_order ON tracked_instruments(event_id,display_order);

CREATE TABLE tracked_steps(
  id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES tracked_events(id),
  instrument_id TEXT,
  type TEXT NOT NULL CHECK(type IN ('buy','sell','review')),
  instruction TEXT NOT NULL,
  due_date TEXT,
  due_time TEXT,
  recommended_notional TEXT,
  currency TEXT CHECK(currency IS NULL OR currency = 'USDT'),
  status TEXT NOT NULL CHECK(status IN ('pending','done','skipped')),
  notes TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  completed_at TEXT,
  UNIQUE(event_id,id),
  FOREIGN KEY(event_id,instrument_id) REFERENCES tracked_instruments(event_id,id),
  CHECK(due_time IS NULL OR due_date IS NOT NULL),
  CHECK((recommended_notional IS NULL) = (currency IS NULL)),
  CHECK((status = 'pending' AND completed_at IS NULL) OR
        (status IN ('done','skipped') AND completed_at IS NOT NULL))
);
CREATE INDEX tracked_steps_due ON tracked_steps(status,due_date,due_time);
CREATE INDEX tracked_steps_event ON tracked_steps(event_id,status);

CREATE TABLE tracked_actions(
  id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES tracked_events(id),
  instrument_id TEXT,
  step_id TEXT,
  type TEXT NOT NULL CHECK(type IN ('buy','sell','review')),
  actual_notional TEXT,
  currency TEXT CHECK(currency IS NULL OR currency = 'USDT'),
  actual_at TEXT NOT NULL,
  remarks TEXT NOT NULL DEFAULT '',
  recorded_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY(event_id,instrument_id) REFERENCES tracked_instruments(event_id,id),
  FOREIGN KEY(event_id,step_id) REFERENCES tracked_steps(event_id,id),
  CHECK((type = 'review' AND actual_notional IS NULL AND currency IS NULL) OR
        (type IN ('buy','sell') AND instrument_id IS NOT NULL AND
         actual_notional IS NOT NULL AND currency IS NOT NULL))
);
CREATE INDEX tracked_actions_event_history ON tracked_actions(event_id,actual_at DESC);
CREATE INDEX tracked_actions_instrument_history ON tracked_actions(instrument_id,actual_at DESC);
