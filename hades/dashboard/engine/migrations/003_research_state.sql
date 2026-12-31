CREATE TABLE research_parameter_annotation(
  symbol TEXT NOT NULL,
  window_days INTEGER NOT NULL,
  target_return_pct REAL NOT NULL,
  forward_days INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'candidate' CHECK(state IN ('candidate','reviewing','shortlisted','rejected')),
  note TEXT NOT NULL DEFAULT '',
  version INTEGER NOT NULL DEFAULT 1,
  artifact_generated_at TEXT,
  methodology_version TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(symbol,window_days,target_return_pct,forward_days)
);
CREATE INDEX research_annotation_state_updated ON research_parameter_annotation(state,updated_at DESC);
CREATE TABLE research_parameter_tag(
  symbol TEXT NOT NULL,
  window_days INTEGER NOT NULL,
  target_return_pct REAL NOT NULL,
  forward_days INTEGER NOT NULL,
  tag TEXT NOT NULL COLLATE NOCASE,
  PRIMARY KEY(symbol,window_days,target_return_pct,forward_days,tag),
  FOREIGN KEY(symbol,window_days,target_return_pct,forward_days)
    REFERENCES research_parameter_annotation(symbol,window_days,target_return_pct,forward_days) ON DELETE CASCADE
);
CREATE INDEX research_tag_lookup ON research_parameter_tag(tag);
CREATE TABLE research_saved_comparison(
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  parameter_keys_json TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
