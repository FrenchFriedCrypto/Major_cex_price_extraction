-- Global action history paginates by actual action time, never planned due time.
CREATE INDEX tracked_actions_actual_history ON tracked_actions(actual_at DESC);
CREATE INDEX tracked_actions_type_history ON tracked_actions(type,actual_at DESC);
