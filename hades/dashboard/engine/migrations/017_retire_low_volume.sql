-- Retire the study from existing portfolios in the same transaction as its ledger cleanup.
CREATE TEMP TABLE retired_lots AS
SELECT id, source_binding_id FROM sim_lot
WHERE basket_id IN (SELECT id FROM sim_basket WHERE app_id='low-volume');
CREATE TEMP TABLE retired_attempts AS
SELECT id FROM sim_attempt WHERE app_id='low-volume'
UNION
SELECT aw.attempt_id FROM sim_attempt_work aw JOIN sim_work w USING(work_key)
GROUP BY aw.attempt_id HAVING MAX(w.app_id != 'low-volume')=0;

DROP TRIGGER sim_portfolio_frozen;
UPDATE sim_portfolio SET baselines_json=json_remove(baselines_json, '$."low-volume"'),
    policy_json=json_set(policy_json,'$.application_scope',json((
        SELECT json_group_array(value) FROM json_each(policy_json,'$.application_scope')
        WHERE value!='low-volume'
    )))
WHERE json_type(baselines_json,'$."low-volume"') IS NOT NULL
   OR EXISTS (SELECT 1 FROM json_each(policy_json,'$.application_scope') WHERE value='low-volume');
CREATE TRIGGER sim_portfolio_frozen BEFORE UPDATE OF id,mode,policy_json,started_at,first_eligible_strategy_day,baselines_json
ON sim_portfolio BEGIN SELECT RAISE(ABORT,'simulation start and policy are immutable'); END;

-- Keep immutable guarantees for surviving rows. Restore every affected guard before commit.
DROP TRIGGER sim_fee_no_delete;
DROP TRIGGER sim_funding_no_delete;
DROP TRIGGER sim_fill_no_delete;
DROP TRIGGER sim_plan_no_delete;
DROP TRIGGER sim_outcome_no_delete;
DROP TRIGGER sim_source_no_delete;
DROP TRIGGER sim_receipt_no_delete;

-- Saved plans embed the portfolio scope. Keep surviving captures replayable.
DROP TRIGGER sim_plan_no_update;
UPDATE sim_plan SET body=json_set(body,'$.policy.application_scope',json((
    SELECT json_group_array(value) FROM json_each(body,'$.policy.application_scope')
    WHERE value!='low-volume'
))) WHERE EXISTS (SELECT 1 FROM json_each(body,'$.policy.application_scope') WHERE value='low-volume')
    AND lot_id NOT IN (SELECT id FROM retired_lots);
CREATE TRIGGER sim_plan_no_update BEFORE UPDATE ON sim_plan BEGIN SELECT RAISE(ABORT,'saved plan is immutable'); END;

DELETE FROM sim_receipt WHERE json_extract(payload_json,'$.work_key') IN
    (SELECT work_key FROM sim_work WHERE app_id='low-volume')
    OR json_extract(result_json,'$.lot_id') IN (SELECT id FROM retired_lots);
DELETE FROM sim_fee WHERE fill_id IN (SELECT id FROM sim_fill WHERE lot_id IN (SELECT id FROM retired_lots));
DELETE FROM sim_funding WHERE fill_id IN (SELECT id FROM sim_fill WHERE lot_id IN (SELECT id FROM retired_lots));
DELETE FROM sim_fill WHERE lot_id IN (SELECT id FROM retired_lots);
DELETE FROM sim_mark WHERE lot_id IN (SELECT id FROM retired_lots);
DELETE FROM sim_projection WHERE lot_id IN (SELECT id FROM retired_lots);
DELETE FROM sim_read_lot WHERE app_id='low-volume';
DELETE FROM sim_outcome WHERE work_key IN (SELECT work_key FROM sim_work WHERE app_id='low-volume');
DELETE FROM sim_attempt_work WHERE work_key IN (SELECT work_key FROM sim_work WHERE app_id='low-volume');
DELETE FROM sim_scope WHERE work_key IN (SELECT work_key FROM sim_work WHERE app_id='low-volume');
DELETE FROM sim_work WHERE app_id='low-volume';
DELETE FROM sim_leg WHERE lot_id IN (SELECT id FROM retired_lots);
DELETE FROM sim_plan WHERE lot_id IN (SELECT id FROM retired_lots);
DELETE FROM sim_lot WHERE id IN (SELECT id FROM retired_lots);
DELETE FROM sim_source_binding WHERE id IN (SELECT source_binding_id FROM retired_lots)
    AND id NOT IN (SELECT source_binding_id FROM sim_lot);
DELETE FROM sim_file_reference WHERE app_id='low-volume';
DELETE FROM sim_activity WHERE app_id='low-volume' OR basket_id IN (SELECT id FROM sim_basket WHERE app_id='low-volume') OR lot_id IN (SELECT id FROM retired_lots)
    OR attempt_id IN (SELECT id FROM retired_attempts);
DELETE FROM sim_attempt WHERE id IN (SELECT id FROM retired_attempts);
DELETE FROM sim_progress WHERE app_id='low-volume';
DELETE FROM sim_activation WHERE app_id='low-volume';
DELETE FROM sim_restore_alias WHERE app_id='low-volume';
DELETE FROM sim_membership WHERE app_id='low-volume';
DELETE FROM sim_app_config WHERE app_id='low-volume';
DELETE FROM sim_publication WHERE app_id='low-volume';
DELETE FROM sim_receipt WHERE json_extract(payload_json,'$.app_id')='low-volume';
DROP TABLE retired_attempts;
DROP TABLE retired_lots;

CREATE TRIGGER sim_fill_no_delete BEFORE DELETE ON sim_fill BEGIN SELECT RAISE(ABORT,'saved fill is immutable'); END;
CREATE TRIGGER sim_fee_no_delete BEFORE DELETE ON sim_fee BEGIN SELECT RAISE(ABORT,'saved fee is immutable'); END;
CREATE TRIGGER sim_funding_no_delete BEFORE DELETE ON sim_funding BEGIN SELECT RAISE(ABORT,'saved funding is immutable'); END;
CREATE TRIGGER sim_plan_no_delete BEFORE DELETE ON sim_plan BEGIN SELECT RAISE(ABORT,'saved plan is immutable'); END;
CREATE TRIGGER sim_source_no_delete BEFORE DELETE ON sim_source_binding BEGIN SELECT RAISE(ABORT,'saved source is immutable'); END;
CREATE TRIGGER sim_outcome_no_delete BEFORE DELETE ON sim_outcome BEGIN SELECT RAISE(ABORT,'saved outcome is immutable'); END;
CREATE TRIGGER sim_receipt_no_delete BEFORE DELETE ON sim_receipt BEGIN SELECT RAISE(ABORT,'saved receipt is immutable'); END;

CREATE TABLE sim_basket_next(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('spikescope','low-volatility','dip','crash-twap','combined-twap','combined-twap-long-short','intraday-spike','intraday-dip-spike-combined','spike-twap','vol-threshold','vol-threshold-directional','high-volatility-short','spike-price-short')),
  natural_json TEXT NOT NULL CHECK(json_valid(natural_json)), UNIQUE(portfolio_id,id)
);
INSERT INTO sim_basket_next SELECT * FROM sim_basket WHERE app_id!='low-volume';
DROP TABLE sim_basket;
ALTER TABLE sim_basket_next RENAME TO sim_basket;
CREATE TRIGGER sim_basket_no_update BEFORE UPDATE ON sim_basket
BEGIN SELECT RAISE(ABORT,'saved occurrence is immutable'); END;

DELETE FROM tracked_actions WHERE event_id IN (SELECT id FROM tracked_events WHERE application_id='low-volume');
DELETE FROM tracked_steps WHERE event_id IN (SELECT id FROM tracked_events WHERE application_id='low-volume');
DELETE FROM tracked_instruments WHERE event_id IN (SELECT id FROM tracked_events WHERE application_id='low-volume');
DELETE FROM tracked_events WHERE application_id='low-volume';
DELETE FROM tracker_settings WHERE application_id='low-volume';
DELETE FROM research_app_parameter_tag WHERE app_id='low-volume';
DELETE FROM research_app_annotation WHERE app_id='low-volume';
DELETE FROM research_app_saved_comparison WHERE app_id='low-volume';
DELETE FROM live_indicator_current WHERE app_id='low-volume';
DELETE FROM live_indicator_jobs WHERE app_id='low-volume';
CREATE TEMP TABLE retired_instances AS SELECT id FROM instances WHERE strategy_id='low-volume';
DELETE FROM audit WHERE target IN (SELECT id FROM retired_instances)
    OR target IN (SELECT id FROM runs WHERE instance_id IN (SELECT id FROM retired_instances))
    OR target IN (SELECT id FROM actions WHERE instance_id IN (SELECT id FROM retired_instances));
DELETE FROM action_signals WHERE action_id IN (SELECT id FROM actions WHERE instance_id IN (SELECT id FROM retired_instances))
    OR signal_id IN (SELECT id FROM signals WHERE instance_id IN (SELECT id FROM retired_instances));
DELETE FROM run_signals WHERE run_id IN (SELECT id FROM runs WHERE instance_id IN (SELECT id FROM retired_instances))
    OR signal_id IN (SELECT id FROM signals WHERE instance_id IN (SELECT id FROM retired_instances));
DELETE FROM current_signals WHERE instance_id IN (SELECT id FROM retired_instances);
DELETE FROM evaluations WHERE instance_id IN (SELECT id FROM retired_instances);
DELETE FROM actions WHERE instance_id IN (SELECT id FROM retired_instances);
DELETE FROM signals WHERE instance_id IN (SELECT id FROM retired_instances);
DELETE FROM runs WHERE instance_id IN (SELECT id FROM retired_instances);
DELETE FROM instances WHERE id IN (SELECT id FROM retired_instances);
DELETE FROM configs WHERE strategy_id='low-volume';
DROP TABLE retired_instances;
DELETE FROM strategies WHERE id='low-volume';
UPDATE sim_state SET state_revision=state_revision+1 WHERE id=1 AND EXISTS (SELECT 1 FROM sim_portfolio);
