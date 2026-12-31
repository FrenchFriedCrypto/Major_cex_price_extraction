CREATE TABLE sim_backup_status(
  id INTEGER PRIMARY KEY CHECK(id=1),
  body TEXT NOT NULL CHECK(json_valid(body))
);
CREATE TABLE sim_restore_alias(
  source_id TEXT PRIMARY KEY,
  app_id TEXT NOT NULL,
  logical_source_json TEXT NOT NULL CHECK(json_valid(logical_source_json)),
  physical_root TEXT NOT NULL
);
