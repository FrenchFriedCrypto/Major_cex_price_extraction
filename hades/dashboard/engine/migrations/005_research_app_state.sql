CREATE TABLE research_app_annotation(
  app_id TEXT NOT NULL,
  parameter_token TEXT NOT NULL,
  parameter_identity_json TEXT NOT NULL,
  symbol TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'candidate'
    CHECK(state IN ('candidate','reviewing','shortlisted','rejected')),
  note TEXT NOT NULL DEFAULT '',
  version INTEGER NOT NULL DEFAULT 1,
  artifact_generated_at TEXT,
  methodology_version TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(app_id,parameter_token)
);
CREATE INDEX research_app_annotation_state_updated
  ON research_app_annotation(app_id,state,updated_at DESC);

CREATE TABLE research_app_parameter_tag(
  app_id TEXT NOT NULL,
  parameter_token TEXT NOT NULL,
  tag TEXT NOT NULL COLLATE NOCASE,
  PRIMARY KEY(app_id,parameter_token,tag),
  FOREIGN KEY(app_id,parameter_token)
    REFERENCES research_app_annotation(app_id,parameter_token) ON DELETE CASCADE
);
CREATE INDEX research_app_tag_lookup
  ON research_app_parameter_tag(app_id,tag);

CREATE TABLE research_app_saved_comparison(
  app_id TEXT NOT NULL,
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  parameter_keys_json TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(app_id,id)
);
