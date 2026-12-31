"""Pool Dip evaluations by parameter settings across the complete market universe."""

from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path
from typing import Any, Mapping

import duckdb

from core import dip_study
from core.transaction_csv import stable_id


class MarketGroupSweepStore(dip_study.DipSweepStore):
    """Keep symbol evidence and expose one result per market-wide parameter set."""

    def __init__(self, output_path: Path, minimum_closed_trades: int) -> None:
        self.minimum_closed_trades = minimum_closed_trades
        super().__init__(output_path)

    def finalize(self, metadata: Mapping[str, Any]) -> None:
        metadata = dict(metadata)
        grid = json.loads(metadata["parameter_grid_json"])
        grid.update(grouping_scope="all_markets", minimum_group_closed_trades=self.minimum_closed_trades)
        metadata["parameter_grid_json"] = json.dumps(grid, allow_nan=False)
        self._create_market_groups()
        super().finalize(metadata)

    def _create_market_groups(self) -> None:
        db = self.connection
        db.execute("""CREATE TABLE market_groups (
            group_id VARCHAR PRIMARY KEY, parameter_set VARCHAR UNIQUE,
            analysis VARCHAR, threshold_fraction DOUBLE, horizon_days BIGINT,
            signal_mode VARCHAR, crossings_only BOOLEAN
        )""")
        settings = db.execute("""
            SELECT DISTINCT analysis, threshold_fraction, horizon_days, signal_mode, crossings_only
            FROM (
                SELECT analysis, threshold_fraction, horizon_days, signal_mode, crossings_only
                FROM parameter_results
                UNION ALL
                SELECT analysis, threshold_fraction, horizon_days, signal_mode, crossings_only
                FROM evaluation_issues
            ) ORDER BY analysis, threshold_fraction, horizon_days, signal_mode, crossings_only
        """).fetchall()
        for setting in settings:
            analysis, threshold, horizon, mode, crossing = setting
            parameter_set = (
                f"{analysis}|threshold={threshold!r}|horizon_days={horizon}"
                f"|signal_mode={json.dumps(mode)}|crossings_only={json.dumps(crossing)}"
            )
            db.execute("INSERT INTO market_groups VALUES (?, ?, ?, ?, ?, ?, ?)", [
                stable_id("dip-market-group", *setting), parameter_set, *setting,
            ])
        db.execute("""CREATE VIEW market_group_members AS
            WITH identities AS (
                SELECT parameter_id, symbol, analysis, threshold_fraction, horizon_days,
                       signal_mode, crossings_only, evaluation_status FROM parameter_results
                UNION ALL
                SELECT parameter_id, symbol, analysis, threshold_fraction, horizon_days,
                       signal_mode, crossings_only, evaluation_status FROM evaluation_issues
            )
            SELECT g.group_id, g.parameter_set, i.* FROM identities i JOIN market_groups g
              ON i.analysis=g.analysis AND i.threshold_fraction=g.threshold_fraction
             AND i.horizon_days=g.horizon_days
             AND i.signal_mode IS NOT DISTINCT FROM g.signal_mode
             AND i.crossings_only IS NOT DISTINCT FROM g.crossings_only
        """)
        db.execute("""CREATE VIEW market_group_trades AS
            SELECT m.group_id, m.parameter_set, t.* FROM parameter_trades t
            JOIN market_group_members m USING(parameter_id)
        """)
        # Compute distribution statistics from individual closed trades. Averaging
        # symbol means (or medians/stddevs) would give the wrong pooled result.
        db.execute("""CREATE VIEW market_group_results AS
            WITH markets AS (
                SELECT m.group_id, count(*) AS markets_in_scope,
                       count(r.parameter_id) AS markets_evaluated,
                       count(*) FILTER (WHERE m.evaluation_status='skipped') AS markets_skipped,
                       count(*) FILTER (WHERE m.evaluation_status='failed') AS markets_failed,
                       count(*) FILTER (WHERE r.selected_count>0) AS markets_with_trades,
                       count(*) FILTER (WHERE r.closed_count>0) AS markets_with_closed_trades,
                       min(r.history_start_date) AS history_start_date,
                       max(r.history_end_date) AS history_end_date,
                       coalesce(sum(r.history_complete_days), 0)::BIGINT AS history_complete_market_days,
                       coalesce(sum(r.candidate_count), 0)::BIGINT AS candidate_count,
                       coalesce(sum(r.selected_count), 0)::BIGINT AS selected_count,
                       coalesce(sum(r.suppressed_count), 0)::BIGINT AS suppressed_count,
                       coalesce(sum(r.pending_count), 0)::BIGINT AS pending_count,
                       coalesce(sum(r.missing_forward_candle_count), 0)::BIGINT AS missing_forward_candle_count
                FROM market_group_members m LEFT JOIN parameter_results r USING(parameter_id)
                GROUP BY m.group_id
            ), closed AS (
                SELECT group_id, count(*) AS closed_count,
                       avg(gross_return_pct) AS mean_return_pct,
                       median(gross_return_pct) AS median_return_pct,
                       min(gross_return_pct) AS min_return_pct,
                       max(gross_return_pct) AS max_return_pct,
                       stddev_samp(gross_return_pct) AS return_stddev_pct,
                       100.0 * count(*) FILTER (WHERE gross_return_pct>0) / count(*) AS win_rate_pct,
                       sum(entry_notional) AS total_spent_closed_usdt,
                       sum(sale_proceeds) AS total_sale_proceeds_usdt,
                       sum(gross_pnl) AS gross_pnl_usdt,
                       count(mae_pct) FILTER (WHERE isfinite(mae_pct)) AS mae_count,
                       avg(mae_pct) FILTER (WHERE isfinite(mae_pct)) AS mean_mae_pct,
                       min(mae_pct) FILTER (WHERE isfinite(mae_pct)) AS worst_mae_pct
                FROM market_group_trades WHERE status='closed' GROUP BY group_id
            ), pooled AS (
                SELECT g.*, s.source_timeframe, s.source_cutoff_utc,
                       s.return_basis, s.cost_treatment,
                       json_extract_string(s.parameter_grid_json, '$.trade_notional_usdt')::DOUBLE
                           AS trade_notional_usdt,
                       json_extract_string(s.parameter_grid_json, '$.minimum_group_closed_trades')::BIGINT
                           AS minimum_closed_trades,
                       m.* EXCLUDE(group_id),
                       coalesce(c.closed_count, 0) AS closed_count,
                       c.* EXCLUDE(group_id, closed_count, total_spent_closed_usdt,
                                   total_sale_proceeds_usdt, gross_pnl_usdt, mae_count),
                       coalesce(c.total_spent_closed_usdt, 0) AS total_spent_closed_usdt,
                       coalesce(c.total_sale_proceeds_usdt, 0) AS total_sale_proceeds_usdt,
                       coalesce(c.gross_pnl_usdt, 0) AS gross_pnl_usdt,
                       coalesce(c.mae_count, 0) AS mae_count
                FROM market_groups g JOIN markets m USING(group_id)
                LEFT JOIN closed c USING(group_id) CROSS JOIN sweep_metadata s
            )
            SELECT *,
                   100.0 * gross_pnl_usdt / nullif(total_spent_closed_usdt, 0)
                       AS gross_return_on_spent_capital_pct,
                   100.0 * closed_count / nullif(selected_count, 0) AS completion_rate_pct,
                   markets_evaluated>0 AND closed_count>=minimum_closed_trades AS eligible,
                   CASE WHEN markets_evaluated=0 THEN 'unavailable'
                        WHEN closed_count<minimum_closed_trades THEN 'insufficient_closed_trades'
                        ELSE 'completed' END AS evaluation_status,
                   CASE WHEN markets_failed>0 THEN 'partial'
                        WHEN markets_skipped>0 THEN 'completed_with_skips'
                        ELSE 'completed' END AS coverage_status
            FROM pooled
        """)

    @staticmethod
    def validate(connection: duckdb.DuckDBPyConnection) -> None:
        dip_study.DipSweepStore.validate(connection)
        metadata = connection.execute("SELECT * FROM sweep_metadata").df().iloc[0]
        grid = json.loads(metadata["parameter_grid_json"])
        minimum = grid.get("minimum_group_closed_trades")
        if (grid.get("grouping_scope") != "all_markets" or grid["minimum_closed_trades"] != 0
                or type(minimum) is not int or minimum < 0):
            raise ValueError("invalid all-market grouping policy")
        groups = connection.execute("SELECT * FROM market_group_results").df()
        if (len(groups) * metadata["symbols_in_scope"] != metadata["expected_evaluations"]
                or not groups["markets_in_scope"].eq(metadata["symbols_in_scope"]).all()):
            raise ValueError("market groups do not cover the complete parameter grid")
        for group_column, metadata_column in (
            ("selected_count", "selected_trade_count"), ("closed_count", "closed_trade_count"),
            ("candidate_count", "candidate_count"), ("suppressed_count", "suppressed_candidate_count"),
        ):
            if groups[group_column].sum() != metadata[metadata_column]:
                raise ValueError(f"market-group {group_column} does not reconcile with sweep metadata")


class CombinedMarketGroupSweepStore(MarketGroupSweepStore):
    """Retain both trigger types and their first-touch evidence when pooling."""

    trade_columns = dip_study.CombinedIntradaySweepStore.trade_columns
    audit_columns = dip_study.CombinedIntradaySweepStore.audit_columns


class VolThresholdMarketGroupSweepStore(MarketGroupSweepStore):
    """Keep position-side and reference-day evidence for volatility variants."""

    trade_columns = dip_study.VolThresholdSweepStore.trade_columns
    audit_columns = dip_study.VolThresholdSweepStore.audit_columns


class VolThresholdMarketGroupSweep(dip_study.VolThresholdSweep):
    """Run unchanged volatility signals, retaining every market before pooling."""

    DipSweepStore = MarketGroupSweepStore

    def minimum_symbol_closed_trades(self) -> int:
        return 0

    def create_store(self, artifact_path: Path) -> MarketGroupSweepStore:
        return self.DipSweepStore(artifact_path, self.MIN_CLOSED_TRADES)

    def report_results(self, artifact_path: Path, failed: int) -> None:
        report_market_groups(artifact_path)


def report_market_groups(artifact_path: Path) -> None:
    """Export every group and show an eligible-first performance table."""
    with closing(duckdb.connect(str(artifact_path), read_only=True)) as db:
        results = db.execute("""SELECT * FROM market_group_results
            ORDER BY eligible DESC, mean_return_pct DESC NULLS LAST,
                     closed_count DESC, parameter_set
        """).df()
    csv_path = artifact_path.with_suffix(".csv")
    results.to_csv(csv_path, index=False)
    print("\nAll-market parameter sets (gross closed-trade returns; minimum applied to pooled trades)")
    print("Concurrent trades in different markets are allowed; returns are not compounded portfolio returns.")
    if results["markets_skipped"].gt(0).any() or results["markets_failed"].gt(0).any():
        print("WARNING: Market coverage is incomplete; pooled metrics use available evaluations only.")
    columns = {"threshold_fraction": "Threshold", "horizon_days": "Days"}
    if results["signal_mode"].notna().any():
        columns.update({"signal_mode": "Signal mode", "crossings_only": "Crossings only"})
    columns.update({
        "markets_with_closed_trades": "Closed mkts",
        "closed_count": "Closed", "pending_count": "Pending", "missing_forward_candle_count": "Missing",
        "mean_return_pct": "Mean %", "median_return_pct": "Median %", "win_rate_pct": "Win %",
        "return_stddev_pct": "Std %", "gross_pnl_usdt": "PnL USDT",
        "gross_return_on_spent_capital_pct": "ROI %", "worst_mae_pct": "Worst MAE %",
        "eligible": "Eligible",
    })
    display = results[list(columns)].rename(columns=columns)
    display["Threshold"] = results["threshold_fraction"].map(lambda x: f"{x:.2%}")
    display.insert(2, "Coverage", results["markets_evaluated"].astype(str) + "/" + results["markets_in_scope"].astype(str))
    print(display.to_string(index=False, na_rep="N/A", float_format=lambda x: f"{x:.2f}"))
    print(f"Full grouped metrics: {csv_path.resolve()}")
