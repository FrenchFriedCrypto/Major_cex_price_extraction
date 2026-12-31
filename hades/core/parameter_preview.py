"""Terminal-only ranking of individual or pooled parameter sets."""

from collections.abc import Mapping

import numpy as np
import pandas as pd


def print_top_individual_sets(
    results: pd.DataFrame,
    identity_columns: Mapping[str, str],
    *,
    generated_count: int | None = None,
    limit: int = 10,
) -> None:
    """Rank individual market rows after any study-specific filters."""
    _print_top_sets(results, identity_columns, generated_count=generated_count, limit=limit, pooled=False)


def print_top_pooled_sets(
    results: pd.DataFrame,
    identity_columns: Mapping[str, str],
    *,
    generated_count: int | None = None,
    limit: int = 10,
) -> None:
    """Rank already-pooled parameter rows, not individual market statistics."""
    _print_top_sets(results, identity_columns, generated_count=generated_count, limit=limit, pooled=True)


def _print_top_sets(results: pd.DataFrame, identity_columns: Mapping[str, str], *,
                    generated_count: int | None, limit: int, pooled: bool) -> None:
    """Rank rows with finite completed-return statistics by mean.

    Callers supply the correct strategy grain. A separate count can include
    rows filtered out by the caller.
    """
    label = "all-market strategy sets" if pooled else "individual sets"
    count = len(results) if generated_count is None else generated_count
    count_label = "All-market strategy sets generated: " if pooled else "Individual sets generated:       "
    print(f"\n{count_label}{count:,}")
    metrics = ["mean_return_pct", "median_return_pct", "completed_count"]
    if results.empty:
        ranked = results
    else:
        eligible = (
            results["completed_count"].gt(0)
            & np.isfinite(pd.to_numeric(results["mean_return_pct"]))
            & np.isfinite(pd.to_numeric(results["median_return_pct"]))
        )
        ranked = results.loc[eligible].sort_values(
            [*metrics, *identity_columns],
            ascending=[False] * len(metrics) + [True] * len(identity_columns),
        )
    print(f"Sets with rankable returns:      {len(ranked):,}")
    print(f"\nTop {limit} {label} (highest mean completed-event return)")
    if ranked.empty:
        print(f"  No {label} with completed return statistics meeting the ranking criteria.")
        return

    display = ranked.head(limit)[[*identity_columns, "completed_count", *metrics[:2]]].rename(columns={
        **identity_columns,
        "completed_count": "Completed",
        "mean_return_pct": "Mean (%)",
        "median_return_pct": "Median (%)",
    })
    display.insert(0, "Rank", range(1, len(display) + 1))
    print(display.to_string(index=False, float_format=lambda value: f"{value:g}", formatters={
        "Mean (%)": lambda value: f"{value:.3f}",
        "Median (%)": lambda value: f"{value:.3f}",
    }))
