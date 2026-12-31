-- Add combined strategies without altering existing immutable plan/fill IDs.
-- Foreign keys are validated inside the migration transaction before committing.
CREATE TABLE sim_basket_next(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('spikescope','low-volume','low-volatility','dip','crash-twap','combined-twap','combined-twap-long-short')),
  natural_json TEXT NOT NULL CHECK(json_valid(natural_json)), UNIQUE(portfolio_id,id)
);
INSERT INTO sim_basket_next SELECT * FROM sim_basket;
DROP TABLE sim_basket;
ALTER TABLE sim_basket_next RENAME TO sim_basket;
CREATE TRIGGER sim_basket_no_update BEFORE UPDATE ON sim_basket BEGIN SELECT RAISE(ABORT,'saved occurrence is immutable'); END;

CREATE TABLE sim_leg_next(
  id TEXT PRIMARY KEY, lot_id TEXT NOT NULL REFERENCES sim_lot(id), plan_id TEXT NOT NULL,
  side TEXT NOT NULL CHECK(side IN ('buy','sell')), sequence INTEGER NOT NULL CHECK(sequence>=0),
  reference_json TEXT NOT NULL CHECK(json_valid(reference_json)), reference_date TEXT NOT NULL,
  allocation_usdt TEXT,
  status TEXT NOT NULL CHECK(status IN ('planned','filled','unfilled_at_exit','completed_no_exposure')),
  role TEXT NOT NULL CHECK(role IN ('entry','exit')),
  UNIQUE(lot_id,side,sequence), UNIQUE(lot_id,role,sequence), UNIQUE(id,lot_id),
  FOREIGN KEY(plan_id,lot_id) REFERENCES sim_plan(id,lot_id),
  CHECK((role='entry' AND allocation_usdt IS NOT NULL) OR (role='exit' AND sequence=0 AND allocation_usdt IS NULL))
);
INSERT INTO sim_leg_next SELECT *,CASE side WHEN 'buy' THEN 'entry' ELSE 'exit' END FROM sim_leg;
DROP TABLE sim_leg;
ALTER TABLE sim_leg_next RENAME TO sim_leg;
CREATE INDEX sim_leg_pending ON sim_leg(status,reference_date,lot_id);
CREATE TRIGGER sim_leg_frozen BEFORE UPDATE OF id,lot_id,plan_id,side,sequence,reference_json,reference_date,allocation_usdt,role
ON sim_leg BEGIN SELECT RAISE(ABORT,'simulation leg is immutable'); END;

-- Existing buy funding is retained verbatim. New short entry allocation has a
-- separate explicit field; legacy reads continue to derive entry funding from buys.
ALTER TABLE sim_funding ADD COLUMN short_entry_notional_usdt TEXT;
CREATE TABLE sim_app_policy(
  portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('combined-twap','combined-twap-long-short')),
  body TEXT NOT NULL CHECK(json_valid(body)),
  PRIMARY KEY(portfolio_id,app_id)
);
CREATE TRIGGER sim_app_policy_frozen BEFORE UPDATE ON sim_app_policy
BEGIN SELECT RAISE(ABORT,'simulation app policy is immutable'); END;
CREATE TRIGGER sim_app_policy_no_delete BEFORE DELETE ON sim_app_policy
BEGIN SELECT RAISE(ABORT,'simulation app policy is immutable'); END;
