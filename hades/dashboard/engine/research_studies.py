"""Read-only artifact bindings and frozen publication inputs for standalone studies.

Use the shared native artifact validation and metric/trade queries. Live and
paper execution use the independent typed study contracts.
"""

from contextlib import closing, contextmanager
from hashlib import file_digest
from pathlib import Path
import os

import duckdb

from core.artifacts import reader as artifacts
from core.artifacts.queries import normalized_query, trade_source
from core.artifacts import (
    low_volatility_artifacts,
    market_group_artifacts,
    study_artifacts,
)

from core.study_catalog import EXACT_ID_STUDIES as STUDIES, OUTPUT_ROOT
from .research import ResearchUnavailable
from .study_contracts import (
    StudyParameter,
    StudySource,
    SpikeTwapSettings,
    ThresholdSettings,
    HighVolatilitySettings,
    PriceSpikeSettings,
)


PAGE_SIZE = 50


def _settings_keys(kind):
    if kind == "spike":
        return artifacts.PARAMETER_KEYS
    if kind == "dip_all_markets":
        return market_group_artifacts.PARAMETER_KEYS
    if kind in low_volatility_artifacts.KINDS:
        return low_volatility_artifacts.parameter_keys(kind)
    return study_artifacts.parameter_keys(kind)


class StudyRepository:
    def __init__(self, app_id, path=None):
        self.app_id = app_id
        self.study = STUDIES[app_id]
        self.path = Path(
            path
            or os.environ.get(self.study.environment)
            or OUTPUT_ROOT / self.study.filename
        ).resolve()
        self._validated = None

    def _marker(self):
        stat = self.path.stat()
        return stat.st_size, stat.st_mtime_ns, stat.st_ino

    @contextmanager
    def connection(self):
        try:
            marker = self._marker()
            if self._validated != marker:
                artifact = artifacts.inspect_artifact(self.path)
                if artifact.kind not in self.study.kinds or (
                    self.study.analysis is not None
                    and artifact.manifest["parameter_grid"]["analyses"]
                    != [self.study.analysis]
                ):
                    raise ValueError("Artifact belongs to a different study")
                if self._marker() != marker:
                    raise ValueError("Artifact changed during validation; reload")
                self._validated = marker
            with closing(duckdb.connect(str(self.path), read_only=True)) as db:
                db.execute("SET TimeZone='UTC'")
                manifest = artifacts.read_manifest(db)
                kind = artifacts.artifact_kind(manifest)
                yield db, manifest, kind
                if self._marker() != marker:
                    raise ValueError("Artifact changed during query; reload")
        except (OSError, duckdb.Error, KeyError, TypeError, ValueError) as exc:
            raise ResearchUnavailable(
                f"{self.study.label} artifact unavailable: {exc}"
            ) from exc

    def overview(self):
        with self.connection() as (db, manifest, kind):
            query, _ = normalized_query(db, kind)
            count, evaluated, best = db.execute(f"""SELECT count(*),
                count(*) FILTER (WHERE closed_trades>0), max(mean_return_pct)
                FROM ({query})""").fetchone()
            table, _ = trade_source(kind)
            trades = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            return {
                "available": True,
                "methodology": manifest["methodology_version"],
                "generated_at": manifest["generated_at_utc"],
                "status": manifest["status"],
                "scope": "All markets"
                if kind.endswith("all_markets")
                else "Native parameter scope",
                "return_mode": artifacts.return_mode(manifest),
                "parameters": count,
                "parameters_with_closed_trades": evaluated,
                "trade_count": trades,
                "best_mean_return_pct": artifacts.finite(best),
            }

    def results(self, *, page=1, minimum=0, tokens=()):
        with self.connection() as (db, _, kind):
            query, columns = normalized_query(db, kind)
            settings = _settings_keys(kind)
            where, args = "closed_trades>=?", [minimum]
            if tokens:
                where += " AND parameter_id IN (SELECT unnest(?::VARCHAR[]))"
                args.append(list(tokens))
            base = f"WITH metrics AS ({query})"
            total = db.execute(
                f"{base} SELECT count(*) FROM metrics WHERE {where}", args
            ).fetchone()[0]
            # Stable paging uses the producer's exact parameter ID as the final tie-breaker.
            rows = artifacts.rows_from_cursor(
                db.execute(
                    f"""{base} SELECT * FROM metrics WHERE {where}
                ORDER BY mean_return_pct DESC NULLS LAST, median_return_pct DESC NULLS LAST,
                closed_trades DESC,parameter_id LIMIT ? OFFSET ?""",
                    [*args, PAGE_SIZE, (page - 1) * PAGE_SIZE],
                )
            )
            return {
                "total": total,
                "page": page,
                "page_size": PAGE_SIZE,
                "settings": list(settings),
                "columns": [{"key": key, "label": label} for key, label, _ in columns],
                "rows": [
                    {
                        "parameter_id": row["parameter_id"],
                        "settings": {
                            key: artifacts.finite(row[key]) for key in settings
                        },
                        "metrics": {
                            key: artifacts.finite(row[key]) for key, _, _ in columns
                        },
                    }
                    for row in rows
                ],
            }

    def trades(self, *, page=1, parameter=""):
        with self.connection() as (db, _, kind):
            table, key = trade_source(kind)
            where, args = (f"WHERE {key}=?", [parameter]) if parameter else ("", [])
            total = db.execute(
                f"SELECT count(*) FROM {table} {where}", args
            ).fetchone()[0]
            rows = artifacts.rows_from_cursor(
                db.execute(
                    f"""SELECT {key} AS parameter_id,
                trade_id,symbol,position_side,entry_date,exit_date,entry_price,exit_price,
                outcome_status,strategy_return_pct AS return_pct,mae_pct
                FROM {table} {where} ORDER BY entry_date DESC,{key},trade_id
                LIMIT ? OFFSET ?""",
                    [*args, PAGE_SIZE, (page - 1) * PAGE_SIZE],
                )
            )
            return {
                "total": total,
                "page": page,
                "page_size": PAGE_SIZE,
                "rows": [
                    {key: artifacts.finite(value) for key, value in row.items()}
                    for row in rows
                ],
            }

    def publication_inputs(self, tokens):
        """Freeze the exact native grid identity and evaluated market coverage."""
        if not tokens or len(tokens) > 100 or len(set(tokens)) != len(tokens):
            raise ValueError("Select between one and 100 distinct research parameters")
        with self.connection() as (db, manifest, kind):
            query, _ = normalized_query(db, kind)
            rows = artifacts.rows_from_cursor(
                db.execute(
                    f"SELECT * FROM ({query}) WHERE parameter_id IN (SELECT unnest(?::VARCHAR[]))",
                    [list(tokens)],
                )
            )
            if len(rows) != len(tokens):
                raise ValueError(
                    "Selected parameters are missing from the current artifact"
                )
            parameters = []
            for row in rows:
                token = row["parameter_id"]
                if kind == "spike":
                    native = artifacts.rows_from_cursor(
                        db.execute(
                            """SELECT p.*, c.open_entry_split_days,c.open_entry_delay_days,
                        c.crash_threshold,c.crash_window_days,c.crash_day_volume_top_n,c.retest_window_days,
                        c.post_signal_candidate_window_days FROM parameter_results p JOIN configurations c USING(config_id)
                        WHERE p.parameter_id=?""",
                            [token],
                        )
                    )[0]
                    if native["status"] == "failed":
                        raise ValueError(
                            "Failed Spike TWAP parameter cannot be published"
                        )
                    fixed = manifest["resolved_settings"]
                    settings = SpikeTwapSettings.model_validate(
                        {
                            **{
                                key: native[key]
                                for key in SpikeTwapSettings.model_fields
                                if key in native
                            },
                            **{
                                key: fixed[key]
                                for key in (
                                    "allow_overlapping_events",
                                    "fill_missing_prices",
                                    "return_mode",
                                    "basket_notional",
                                    "include_activation_date_in_open_entry",
                                )
                            },
                            "altcoins": sorted(set(fixed["altcoins"])),
                            "exclude_symbols": sorted(set(fixed["exclude_symbols"])),
                            "replay_start_date": manifest["study_dates"]["start_date"],
                        }
                    )
                    symbols = [row["benchmark_symbol"]]
                elif kind == "dip_all_markets":
                    settings = ThresholdSettings.model_validate(
                        {key: row[key] for key in ThresholdSettings.model_fields}
                    )
                    symbols = [
                        r[0]
                        for r in db.execute(
                            """SELECT DISTINCT m.symbol FROM market_group_members m
                        JOIN parameter_results r USING(parameter_id) WHERE m.group_id=? ORDER BY m.symbol""",
                            [token],
                        ).fetchall()
                    ]
                elif kind in low_volatility_artifacts.KINDS:
                    settings = HighVolatilitySettings.model_validate(
                        {key: row[key] for key in HighVolatilitySettings.model_fields}
                    )
                    symbols = (
                        [
                            r[0]
                            for r in db.execute(
                                "SELECT symbol FROM market_group_members WHERE group_id=? AND evaluation_status='evaluated' ORDER BY symbol",
                                [token],
                            ).fetchall()
                        ]
                        if kind in low_volatility_artifacts.GROUPED_KINDS
                        else [row["symbol"]]
                    )
                else:
                    settings = PriceSpikeSettings.model_validate(
                        {key: row[key] for key in PriceSpikeSettings.model_fields}
                    )
                    symbols = (
                        [
                            r[0]
                            for r in db.execute(
                                """SELECT DISTINCT r.symbol FROM market_groups g JOIN parameter_results r
                        USING(window_days,target_return_pct,forward_days) WHERE group_id=? ORDER BY r.symbol""",
                                [token],
                            ).fetchall()
                        ]
                        if kind in study_artifacts.PRICE_GROUPED_KINDS
                        else [row["symbol"]]
                    )
                if not symbols:
                    raise ValueError(f"{token}: no evaluated market coverage")
                parameters.extend(
                    StudyParameter(
                        app_id=self.app_id,
                        parameter_id=token,
                        symbol=symbol,
                        settings=settings,
                    )
                    for symbol in symbols
                )
            if len(parameters) > 10000:
                raise ValueError(
                    "Selection exceeds 10,000 published strategy-market identities"
                )
            with self.path.open("rb") as f:
                sha = file_digest(f, "sha256").hexdigest()
            source = StudySource(
                artifact_path=str(self.path),
                artifact_sha256=sha,
                artifact_schema_version=manifest["schema_version"],
                generated_at=manifest["generated_at_utc"],
            )
            return tuple(
                sorted(parameters, key=lambda p: (p.parameter_id, p.symbol))
            ), source

    def historical_metrics(self, parameters):
        tokens = sorted({p.parameter_id for p in parameters})
        with self.connection() as (db, manifest, kind):
            table, key = trade_source(kind)
            market = "''" if kind == "spike" else "symbol"
            rows = db.execute(
                f"""SELECT {key}, {market}, count(*), median(strategy_return_pct),
                avg(strategy_return_pct), min(strategy_return_pct) FROM {table}
                WHERE {key} IN (SELECT unnest(?::VARCHAR[])) AND outcome_status='closed'
                GROUP BY ALL""",
                [tokens],
            ).fetchall()
            metrics = {(row[0], row[1]): row[2:] for row in rows}
            mode = artifacts.return_mode(manifest)
            return [
                dict(
                    parameter=p.model_dump(mode="json"),
                    availability="available",
                    completed_count=values[0],
                    median_return_pct=values[1],
                    average_return_pct=values[2],
                    minimum_return_pct=values[3],
                    return_mode=mode,
                    error=None,
                )
                for p in parameters
                for values in [
                    metrics.get(
                        (p.parameter_id, "" if kind == "spike" else p.symbol),
                        (0, None, None, None),
                    )
                ]
            ]
