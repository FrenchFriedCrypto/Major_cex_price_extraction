CREATE INDEX signals_history_time ON signals(json_extract(body,'$.computed_at') DESC,id);
CREATE INDEX actions_history_time ON actions(json_extract(body,'$.created_at') DESC,id);
