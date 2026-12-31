"""Complete trade-observation metrics from immutable research sweep artifacts."""

from contextlib import closing
from pathlib import Path

import duckdb

from core.artifacts.queries import (  # noqa: F401 - compatibility exports
    CORE_COLUMNS, COVERAGE_COLUMNS, RAW_METRICS, normalized_query,
)
from .artifacts import COMBINED_KINDS, IMPORTED_KINDS, PARAMETER_KEYS, finite, rows_from_cursor
from . import accounting, dip_artifacts, low_volatility_artifacts, market_group_artifacts, spike_atr_artifacts, study_artifacts


def read_page(path: Path, kind: str, *, benchmark="", sort="mean_return_pct", descending=True,
              min_closed=0, limit=50, offset=0, mode=accounting.ORIGINAL) -> dict:
    with closing(duckdb.connect(str(path), read_only=True, config={"threads": 4})) as db:
        query, columns = normalized_query(db, kind)
        if accounting.stop_threshold(mode) is not None:
            changed = [key for key, _, _ in columns if key in accounting.TRADE_METRIC_KEYS]
            replacements = ",".join((f"coalesce(a.{key},0) AS {key}" if key in accounting.ZERO_METRIC_KEYS else f"a.{key} AS {key}") for key in changed)
            if kind in low_volatility_artifacts.KINDS - low_volatility_artifacts.GROUPED_KINDS:
                replacements += ",a.mean_return_pct-p.baseline_mean_return_pct AS mean_excess_return_percentage_points"
            elif kind in low_volatility_artifacts.GROUPED_KINDS:
                replacements += ",a.mean_excess_return_percentage_points AS mean_excess_return_percentage_points"
            query = f"""WITH original_metrics AS ({query}), adjusted_metrics AS ({accounting.aggregate_query(kind, mode=mode)})
                SELECT p.* REPLACE ({replacements}),coalesce(a.stopped_trades,0) AS stopped_trades,
                       coalesce(a.unmeasured_mae_trades,0) AS unmeasured_mae_trades
                FROM original_metrics p LEFT JOIN adjusted_metrics a USING(parameter_id)"""
            after_closed = next(i for i, column in enumerate(columns) if column[0] == "closed_trades") + 1
            columns = [*columns[:after_closed], ("stopped_trades", f"Stopped {accounting.stop_label(mode)}", "count"), *columns[after_closed:],
                       ("unmeasured_mae_trades", "Unmeasured MAE", "count")]
        allowed = {key for key, _, _ in columns}
        if sort not in allowed:
            raise ValueError("Requested metric is not available for this run")
        where, args = "closed_trades>=?", [min_closed]
        if benchmark:
            where += " AND " + ("symbol" if kind in IMPORTED_KINDS else "benchmark_symbol") + "=?"
            args.append(benchmark.strip().upper())
        # Sorting is an allowlisted identifier, never arbitrary user SQL.
        relation = f"WITH metrics AS ({query})"
        total = db.execute(f"{relation} SELECT count(*) FROM metrics WHERE {where}", args).fetchone()[0]
        direction = "DESC" if descending else "ASC"
        rows = rows_from_cursor(db.execute(f"""{relation} SELECT * FROM metrics WHERE {where}
            ORDER BY {sort} {direction} NULLS LAST, median_return_pct DESC NULLS LAST,
                     closed_trades DESC,parameter_id LIMIT ? OFFSET ?""", [*args, limit, offset]))
    labels = ({"signals": "Candidate signals", "filled_count": "Selected trades",
               "blocked_signals": "Suppressed signals", "fill_rate_pct": "Selection %"}
              if kind in IMPORTED_KINDS else {"signals": "Accepted signals"} if kind in COMBINED_KINDS else {})
    if kind in study_artifacts.ATR_KINDS:
        labels.update(signals="BTC candidate events", accepted_signals="Selected BTC events",
                      blocked_signals="Suppressed BTC events", filled_count="Altcoin entries")
        if kind in study_artifacts.ATR_SHORT_KINDS:
            labels.update(alt_close="Altcoin close-price change %", btc_close="BTC close-price change %")
    elif kind == "spike_atr":
        labels.update(eligible="Meets review minimum", filled_count="Scheduled events")
    elif kind in study_artifacts.PRICE_GROUPED_KINDS:
        labels.update(eligible="Passes original return filters")
    return {
        "total": total,
        "columns": [{"key": key, "label": labels.get(key, label),
                     "format": fmt, "group": "strategy" if (key, label, fmt) in CORE_COLUMNS or key=="stopped_trades" else "coverage"}
                    for key, label, fmt in columns],
        "rows": [{"rank": offset + index + 1, "parameter_id": row["parameter_id"],
                  "settings": {key: finite(row[key]) for key in (study_artifacts.parameter_keys(kind) if kind in study_artifacts.METHODS else
                                                               spike_atr_artifacts.PARAMETER_KEYS if kind == "spike_atr" else
                                                               low_volatility_artifacts.parameter_keys(kind) if kind in low_volatility_artifacts.KINDS else
                                                               market_group_artifacts.PARAMETER_KEYS if kind == "dip_all_markets" else
                                                               dip_artifacts.PARAMETER_KEYS if kind == "dip" else
                                                               PARAMETER_KEYS)},
                  "metrics": {key: finite(row[key]) for key, _, _ in columns}}
                 for index, row in enumerate(rows)],
    }
