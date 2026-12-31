-- A reference-only tracked result can have no proposed buys and no configured size.
-- Existing frozen records retain their copied amount and settings version.
PRAGMA defer_foreign_keys=ON;
CREATE TABLE tracked_events_new(
  id TEXT PRIMARY KEY,
  application_id TEXT NOT NULL,
  title TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('active','completed')),
  snapshot_json TEXT NOT NULL CHECK(json_valid(snapshot_json)),
  snapshot_schema_version INTEGER NOT NULL CHECK(snapshot_schema_version > 0),
  buy_notional TEXT,
  currency TEXT CHECK(currency IS NULL OR currency = 'USDT'),
  notional_basis TEXT CHECK(notional_basis IS NULL OR notional_basis = 'per_scheduled_buy_per_instrument'),
  settings_version INTEGER CHECK(settings_version IS NULL OR settings_version > 0),
  source_job_id TEXT,
  source_run_id TEXT,
  parameter_identity_json TEXT CHECK(parameter_identity_json IS NULL OR json_valid(parameter_identity_json)),
  event_identity_json TEXT CHECK(event_identity_json IS NULL OR json_valid(event_identity_json)),
  main_notes TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  completed_at TEXT,
  edit_version INTEGER NOT NULL DEFAULT 1 CHECK(edit_version > 0),
  CHECK((buy_notional IS NULL AND currency IS NULL AND notional_basis IS NULL AND settings_version IS NULL)
     OR (buy_notional IS NOT NULL AND currency IS NOT NULL AND notional_basis IS NOT NULL AND settings_version IS NOT NULL)),
  CHECK((status = 'active' AND completed_at IS NULL) OR
        (status = 'completed' AND completed_at IS NOT NULL))
);
INSERT INTO tracked_events_new SELECT * FROM tracked_events;
DROP TABLE tracked_events;
ALTER TABLE tracked_events_new RENAME TO tracked_events;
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
