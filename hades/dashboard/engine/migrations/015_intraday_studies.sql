-- Extend occurrence ownership while retaining all existing baskets and references.
-- Store.migrate checks foreign keys before committing this parent-table rebuild.
CREATE TABLE sim_basket_next(
  id TEXT PRIMARY KEY, portfolio_id TEXT NOT NULL REFERENCES sim_portfolio(id),
  app_id TEXT NOT NULL CHECK(app_id IN ('spikescope','low-volume','low-volatility','dip','crash-twap','combined-twap','combined-twap-long-short','intraday-spike','intraday-dip-spike-combined')),
  natural_json TEXT NOT NULL CHECK(json_valid(natural_json)), UNIQUE(portfolio_id,id)
);
INSERT INTO sim_basket_next SELECT * FROM sim_basket;
DROP TABLE sim_basket;
ALTER TABLE sim_basket_next RENAME TO sim_basket;
CREATE TRIGGER sim_basket_no_update BEFORE UPDATE ON sim_basket
BEGIN SELECT RAISE(ABORT,'saved occurrence is immutable'); END;
