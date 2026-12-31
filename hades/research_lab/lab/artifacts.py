"""Research Lab artifact discovery and experiment defaults."""

from pathlib import Path

from core.study_catalog import HADES_ROOT, OUTPUT_ROOT, STUDY_CATALOG
from core.artifacts.reader import (  # noqa: F401 - compatibility exports
    STANDALONE, COMBINED_KINDS, IMPORTED_KINDS, PARAMETER_KEYS, SCOPE_KEYS, METRIC_KEYS,
    canonical, digest, finite, rows_from_cursor, read_manifest, is_standalone,
    read_standalone_manifest, standalone_context, standalone_metrics_query, artifact_kind,
    source_fingerprint, return_mode, scope_settings, context_for, normalize_metrics, Artifact,
    inspect_artifact,
)

from .models import (CombinedSpec, COMBINED_GRID, COMBINED_METHODS, COMBINED_POLICY_APPS,
                     GRID_FIELDS, LIST_FIELDS, SweepSpec)
from . import dip_artifacts, low_volatility_artifacts, market_group_artifacts, study_artifacts, spike_atr_artifacts

LAB_ROOT = Path(__file__).resolve().parents[1]
PROJECT_ROOT = HADES_ROOT.parents[1]
DEFAULT_DATA_ROOT = LAB_ROOT / "data"


def storage_kind(run):
    return STANDALONE if run.get("methodology") in COMBINED_METHODS.values() else run["kind"]


def standalone_spec(manifest):
    settings = manifest["resolved_settings"]
    policy = next(policy for policy, app in COMBINED_POLICY_APPS.items() if app == manifest["app_id"])
    return CombinedSpec(position_policy=policy, start_date=manifest["study_dates"]["start_date"],
                        end_date=manifest["study_dates"]["end_date"], benchmark_symbols=settings["benchmarks"],
                        exclude_symbols=settings["exclude_symbols"], allow_overlapping_events=settings["allow_overlapping_events"],
                        **{field: settings["grid"][key] for field,key in COMBINED_GRID.items()})


def existing_sources(output_root: Path = OUTPUT_ROOT):
    """Only outputs from current Hades entrypoints, not retired producers."""
    for app_id in ("crash-twap", "spike-twap"):
        yield output_root / STUDY_CATALOG[app_id].filename
    for app_id in COMBINED_POLICY_APPS.values():
        candidate = output_root / STUDY_CATALOG[app_id].filename
        if candidate.is_file():
            yield candidate
    for filename in market_group_artifacts.FILENAMES:
        candidate = output_root / filename
        if candidate.is_file():
            yield candidate
    for filename in low_volatility_artifacts.FILENAMES:
        candidate = output_root / filename
        if candidate.is_file():
            yield candidate
    for filename in study_artifacts.FILENAMES:
        candidate = output_root / filename
        if candidate.is_file():
            yield candidate
    yield from sorted(output_root.glob(spike_atr_artifacts.PATTERN))


def seed_experiment(artifact: Artifact) -> tuple[str, str, dict]:
    """Build an editable definition from a historical manifest, not from filenames."""
    manifest = artifact.manifest
    kind = artifact.kind
    if kind in study_artifacts.SCRIPTS:
        return kind.replace('_', '-'), study_artifacts.TITLES[kind], {
            "kind": kind, "parameter_grid": manifest["parameter_grid"],
            "generated_at_utc": manifest["generated_at_utc"], "provenance": manifest["provenance"],
        }
    if kind in low_volatility_artifacts.KINDS:
        spike = kind in low_volatility_artifacts.SPIKE_KINDS
        short = kind in low_volatility_artifacts.SHORT_KINDS
        directional = kind in low_volatility_artifacts.DIRECTIONAL_KINDS
        grouped = kind in low_volatility_artifacts.GROUPED_KINDS
        experiment_id = ("high-volatility" if spike else "low-volatility") + ("-directional" if directional else "-short" if short else "") + ("-all-markets" if grouped else "")
        title = ("High Volatility" if spike else "Low Volatility") + (" · directional" if directional else " · short" if short else "") + (" · all markets" if grouped else "")
        return experiment_id, title, {
            "kind": kind, "parameter_grid": manifest["parameter_grid"],
            "source_cutoff_utc": manifest["source_cutoff_utc"], "universe": manifest["universe"],
            "symbols_in_scope": manifest["symbols_requested"],
        }
    if kind in {"dip", "dip_all_markets"}:
        analyses = manifest["parameter_grid"]["analyses"]
        experiments = market_group_artifacts.ANALYSIS_EXPERIMENTS if kind == "dip_all_markets" else dip_artifacts.ANALYSIS_EXPERIMENTS
        experiment_id, title = (experiments[analyses[0]] if len(analyses) == 1
                                else ("intraday-dip", "Intraday Dip"))
        return experiment_id, title, {
            "kind": kind, "parameter_grid": manifest["parameter_grid"],
            "source_cutoff_utc": manifest["source_cutoff_utc"],
            "universe_mode": manifest["universe_mode"],
            "symbols_in_scope": manifest["symbols_in_scope"],
        }
    if kind != "combined":
        values = manifest["resolved_settings"]
        config = {field: values[field] for field in ("start_date", "end_date", "benchmark_symbols",
                  "exclude_symbols", "allow_overlapping_events", "fill_missing_prices", "return_mode", "basket_notional", *LIST_FIELDS)}
        for field in GRID_FIELDS:
            values_grid = manifest["requested_grid"][field]
            config[field + "_grid"] = [abs(v) for v in values_grid] if field == "crash_threshold" else values_grid
        spec = SweepSpec(kind=kind, **config)
        return kind + "-long", f"{kind.title()} TWAP · long", spec.model_dump(mode="json")
    if is_standalone(manifest):
        spec = standalone_spec(manifest)
        title = "Combined · long only" if spec.position_policy == "long_only" else "Combined · crash long / spike short"
        return "standalone-" + spec.position_policy, title, spec.model_dump(mode="json")
    method = manifest["methodology_version"]
    days = manifest.get("open_lookback_days", 0)
    if method == "combined-twap-signal-no-overlap-1":
        policy, title = "long_only", "Combined · long only"
    elif method == "combined-twap-crash-long-spike-short-1":
        policy, title = "crash_long_spike_short", "Combined · crash long / spike short"
    elif "reverse-trigger-candle" in method:
        policy, title = "reverse_candle", "Combined · reverse candle"
    else:
        policy, title = "candle_direction", "Combined · candle direction"
    if days:
        title += f" · open {days}d earlier"
    # Historical archives are readable, but their original replay definitions
    # are explicitly retired; they cannot be scheduled by the new Lab.
    spec = {"kind": "combined", "crash_run_id": "unavailable-crash",
            "spike_run_id": "unavailable-spike",
            "position_policy": policy, "open_lookback_days": days}
    return f"combined-{policy}-{days}", title + " (historical)", spec
