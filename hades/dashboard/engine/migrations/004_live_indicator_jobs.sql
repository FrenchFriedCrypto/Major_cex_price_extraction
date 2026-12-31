CREATE TABLE live_indicator_jobs(
  id TEXT PRIMARY KEY,
  app_id TEXT NOT NULL,
  request_key TEXT NOT NULL,
  shortlist_version TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','running','completed','partial','failed','cancelled','interrupted')),
  requested_at TEXT NOT NULL,
  body TEXT NOT NULL,
  UNIQUE(app_id,request_key)
);
CREATE UNIQUE INDEX one_active_live_job_per_app
  ON live_indicator_jobs(app_id) WHERE status IN ('pending','running');
CREATE INDEX live_indicator_job_history
  ON live_indicator_jobs(app_id,requested_at DESC);
CREATE TABLE live_indicator_current(
  app_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES live_indicator_jobs(id),
  shortlist_version TEXT NOT NULL,
  snapshot_path TEXT NOT NULL,
  promoted_at TEXT NOT NULL
);
