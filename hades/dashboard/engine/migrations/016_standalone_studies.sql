-- Preserve all committed portfolio rows and add the five standalone owners.
CREATE TABLE sim_basket_next(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('spikescope','low-volume','low-volatility','dip','crash-twap','combined-twap','combined-twap-long-short','intraday-spike','intraday-dip-spike-combined','spike-twap','vol-threshold','vol-threshold-directional','high-volatility-short','spike-price-short')),
  natural_json TEXT NOT NULL CHECK(json_valid(natural_json)), UNIQUE(portfolio_id,id)
);
INSERT INTO sim_basket_next SELECT * FROM sim_basket;
DROP TABLE sim_basket;
ALTER TABLE sim_basket_next RENAME TO sim_basket;
CREATE TRIGGER sim_basket_no_update BEFORE UPDATE ON sim_basket
BEGIN SELECT RAISE(ABORT,'saved occurrence is immutable'); END;

CREATE TABLE sim_app_policy_next(
  portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('combined-twap','combined-twap-long-short','spike-twap','vol-threshold','vol-threshold-directional','high-volatility-short','spike-price-short')),
  body TEXT NOT NULL CHECK(json_valid(body)), PRIMARY KEY(portfolio_id,app_id)
);
INSERT INTO sim_app_policy_next SELECT * FROM sim_app_policy;
DROP TABLE sim_app_policy;
ALTER TABLE sim_app_policy_next RENAME TO sim_app_policy;
CREATE TRIGGER sim_app_policy_frozen BEFORE UPDATE ON sim_app_policy
BEGIN SELECT RAISE(ABORT,'simulation app policy is immutable'); END;
CREATE TRIGGER sim_app_policy_no_delete BEFORE DELETE ON sim_app_policy
BEGIN SELECT RAISE(ABORT,'simulation app policy is immutable'); END;
