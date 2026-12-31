#!/usr/bin/env python3
"""Build an offline, interactive explorer from a completed Fair Value publication.

    python "regime research/hades/core/fair_value_report.py"
    python "regime research/hades/core/fair_value_report.py" --input-dir PATH --output report.html
    python "regime research/hades/core/fair_value_report.py" --distribution --input-dir PATH

The default destination is output/fair_value_research/fair_value_results.html.
Distribution mode writes fair_value_return_distributions.html and requires
SciPy for the smoothed empirical histograms.
Reads current.json once, pins its immutable bundles, and opens DuckDB read-only.
No study is run, candles refreshed, or publication changed. Rebuild after a new
study run to refresh the HTML snapshot. Requires the repository's DuckDB and
Plotly dependencies; the generated file works offline in modern Edge/Chrome.
"""
from __future__ import annotations

import argparse
import base64
from datetime import date, datetime, timezone
import gzip
import json
import math
from pathlib import Path
import sys

import duckdb
import numpy as np
from plotly.offline import get_plotlyjs

HERE = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = HERE.parent / "output" / "fair_value_research"
ASSETS = HERE / "fair_value_report"
OUTCOME_COLUMNS = (
    "symbol", "label", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps",
    "date", "split", "purged", "outcome_status", "return_pct", "mae_pct", "mfe_pct",
    "entry_date", "exit_date", "exit_reason", "trade_id", "entry_price", "exit_price",
    "excursions_complete",
)
COMPARISON_COLUMNS = (
    "symbol", "control", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps",
    "scope", "control_excess_pp", "eligible_day_excess_pp", "combined_completed",
    "control_completed", "baseline_completed", "combined_label",
)


def json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def contained_path(root: Path, relative: str) -> Path:
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise ValueError("Publication paths must be relative to the input directory")
    path = (root / relative).resolve()
    if not path.is_relative_to(root):
        raise ValueError("Publication path escapes the input directory")
    return path


def default_identity(candidates=None):
    # Reuse the actual producer defaults, including its stable identity contract.
    import aa_fair_value as producer
    if candidates is not None and tuple(candidates) in producer.CANDIDATE_SCOPES[1:]:
        return producer.StudyConfig(switches=dict.fromkeys(candidates, True),
                                    variants=dict.fromkeys(candidates, 0),
                                    horizons=producer.default_horizons(tuple(candidates))).config_id
    return producer.StudyConfig().config_id


def rows_as_dicts(db, query):
    result = db.execute(query)
    columns = [c[0] for c in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def read_run(root, item, schema_version, default_id):
    artifact = contained_path(root, item["artifact"])
    bundle = contained_path(root, item["bundle"])
    if artifact.parent != bundle:
        raise ValueError("Artifact does not belong to its declared bundle")
    metadata = read_json(bundle / "metadata.json")
    report = read_json(bundle / "report.json")
    if (metadata.get("completion_status") != "complete"
            or metadata.get("config_id") != item["config_id"]
            or metadata.get("schema_version") != schema_version):
        raise ValueError("Manifest and completed bundle metadata do not agree")
    with duckdb.connect(str(artifact), read_only=True) as db:
        run = rows_as_dicts(db, "SELECT * FROM run_metadata")
        if len(run) != 1 or any(run[0][key] != metadata[key] for key in (
            "config_id", "schema_version", "artifact_generation_id", "completion_status",
        )):
            raise ValueError("Database and bundle metadata do not agree")
        definitions = rows_as_dicts(db, """
            SELECT DISTINCT label, study_role, switches, variants, resolved_parameters
            FROM configurations ORDER BY label
        """)
        for definition in definitions:
            for key in ("switches", "variants", "resolved_parameters"):
                definition[key] = json.loads(definition[key])
        if len({d["label"] for d in definitions}) != len(definitions):
            raise ValueError("Conflicting study definitions in the same configuration")
        horizons = [row[0] for row in db.execute(
            "SELECT DISTINCT horizon FROM parameter_definitions ORDER BY horizon").fetchall()]
        requested_horizons = sorted(metadata["config"]["horizons"])
        if metadata.get("min_total_trades"):
            if not set(horizons).issubset(requested_horizons):
                raise ValueError("Published holding horizons do not match configuration metadata")
            # Keep the requested filters usable even when an entire horizon
            # (or every scenario in the run) has been discarded.
            horizons = requested_horizons
        elif horizons != requested_horizons:
            raise ValueError("Published holding horizons do not match configuration metadata")
        outcomes = db.execute("""
            SELECT symbol, label, horizon, cohort, exit_mode, fee_bps, slippage_bps,
                date, split, purged, outcome_status,
                CASE WHEN cohort = 'event' THEN gross_return_pct ELSE net_return_pct END,
                mae_pct, mfe_pct, entry_date, exit_date, exit_reason, trade_id,
                entry_price, exit_price, excursions_complete
            FROM outcomes ORDER BY date, symbol, label, horizon, cohort, exit_mode,
                fee_bps, slippage_bps, trade_id
        """).fetchall()
        if len(outcomes) != metadata["counts"]["outcomes"]:
            raise ValueError("Outcome count does not reconcile with the completed run")
        for row in outcomes:
            value = row[11]
            if ((row[10] == "closed" and (value is None or not math.isfinite(value)))
                    or (row[10] != "closed" and value is not None)):
                raise ValueError("Outcome status and realized return do not reconcile")
        # The existing comparison identity already records the focal parameter.
        # Resolve its label for the explorer, including historical publications.
        comparisons = db.execute(f"""
            SELECT {', '.join('c.' + column for column in COMPARISON_COLUMNS[:-1])},
                   subject.label
            FROM comparisons c
            LEFT JOIN parameter_definitions p ON p.parameter_id = c.combined_parameter_id
            LEFT JOIN configurations subject ON subject.symbol = p.symbol AND subject.study_id = p.study_id
            WHERE c.control_excess_pp IS NOT NULL OR c.eligible_day_excess_pp IS NOT NULL
            ORDER BY c.symbol, subject.label, c.control, c.horizon, c.cohort, c.exit_mode,
                     c.fee_bps, c.slippage_bps, c.scope
        """).fetchall()
        if any(row[-1] is None for row in comparisons):
            raise ValueError("Comparison references an unknown study")
        coverage = rows_as_dicts(db, """
            SELECT symbol, history_start, history_end, calendar_days, observed_days,
                valid_days, evaluation_status FROM symbol_coverage ORDER BY symbol
        """)
        grid = [json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM parameter_grid ORDER BY candidate, variant").fetchall()]
        dependence = rows_as_dicts(db, """
            SELECT candidate_a, candidate_b, sum(both_yes) AS both_yes,
                sum(either_yes) AS either_yes, sum(days) AS days
            FROM vote_dependence GROUP BY candidate_a, candidate_b
            ORDER BY candidate_a, candidate_b
        """)
    # Keep uncertainty exactly as computed by the research script, never invent
    # an IID interval for overlapping symbols/dates or a filtered subpopulation.
    intervals = [{k: row.get(k) for k in (
        "label", "horizon", "cohort", "exit_mode", "fee_bps", "slippage_bps", "scope",
    )} | row["uncertainty"] for row in report["aggregates"]]
    return {
        "metadata": metadata, "artifact": str(artifact),
        "is_default": item["config_id"] in (default_id, default_identity(metadata["config"]["switches"])),
        "definitions": definitions, "horizons": horizons, "outcomes": outcomes, "comparisons": comparisons,
        "coverage": coverage, "parameter_grid": grid, "dependence": dependence,
        "intervals": intervals, "limitations": report["limitations"],
    }


def load_publication(input_dir):
    root = Path(input_dir).resolve()
    manifest = read_json(root / "current.json")
    if manifest.get("completion_status") != "complete" or manifest.get("schema_version") not in (2, 3, 4):
        raise ValueError("Expected a complete Fair Value schema 2, 3 or 4 publication")
    items = manifest.get("artifacts")
    if not isinstance(items, list) or not items:
        raise ValueError("Publication has no artifact bundles")
    if len({item["config_id"] for item in items}) != len(items):
        raise ValueError("Publication contains duplicate configuration identities")
    default_id = default_identity()
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "outcome_columns": OUTCOME_COLUMNS, "comparison_columns": COMPARISON_COLUMNS,
        "runs": [read_run(root, item, manifest["schema_version"], default_id) for item in items],
    }


def render_html(data):
    serialized = json.dumps(data, default=json_default, ensure_ascii=False,
                            allow_nan=False, separators=(",", ":")).encode("utf-8")
    encoded = base64.b64encode(gzip.compress(serialized, compresslevel=6, mtime=0)).decode("ascii")
    template = (ASSETS / "template.html").read_text(encoding="utf-8")
    for marker, value in (
        ("__REPORT_CSS__", (ASSETS / "report.css").read_text(encoding="utf-8")),
        ("__PLOTLY_JS__", get_plotlyjs()),
        ("__ANALYTICS_JS__", (ASSETS / "analytics.js").read_text(encoding="utf-8")),
        ("__REPORT_JS__", (ASSETS / "report.js").read_text(encoding="utf-8")),
        ("__REPORT_DATA__", encoded),
    ):
        if template.count(marker) != 1:
            raise ValueError(f"Missing or duplicate template marker: {marker}")
        template = template.replace(marker, value)
    return template


def report_destination(input_dir, output, filename):
    root = Path(input_dir).resolve()
    destination = Path(output).resolve() if output else root / filename
    if destination.suffix.lower() != ".html":
        raise ValueError("Report destination must have an .html extension")
    # Never write into any immutable publication bundle, even on explicit output.
    if any(parent.name.startswith(("run-fair-value-", ".staging-")) for parent in destination.parents):
        raise ValueError("Write the report outside immutable run bundles")
    return destination


def build_report(input_dir=DEFAULT_INPUT, output=None):
    destination = report_destination(input_dir, output, "fair_value_results.html")
    data = load_publication(input_dir)
    html = render_html(data)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(html, encoding="utf-8")
    return destination


def pretty(label: str, switches: dict) -> str:
    if label == "combined" or label.startswith("combo_"):
        return " + ".join(c for c, enabled in switches.items() if enabled) or "No enabled indicators"
    if label.startswith("solo_"):
        candidate, variant = label[5:].split("_")
        return f"{candidate} alone | {variant}"
    if label.startswith("without_"):
        return f"Configured rule without {label[8:]}"
    return {
        "same_estimator_dip": "Simple discount control",
        "existing_low_volatility": "Existing low-volatility control",
        "eligible_days": "Eligible-day baseline",
    }.get(label, label)


def scenario_key(horizon, cohort, exit_mode, fee, slip):
    return f"{horizon}|{cohort}|{exit_mode}|{fee}|{slip}"


def make_bins(pooled: np.ndarray) -> tuple[np.ndarray, list[float], list[float]]:
    if not len(pooled):
        edges = np.arange(-100., 105., 5.)
        return edges, [-100., 100.], [-100., 100.]
    p01, p99 = np.quantile(pooled, [.01, .99])
    lo, hi = float(pooled.min()), float(pooled.max())
    # Identical bins in every study chart within a horizon/exit scenario.
    # Keep sufficient resolution in the central view and bound full-tail bins.
    target = max((p99 - p01) / 54, (hi - lo) / 1800, .25)
    power = 10 ** math.floor(math.log10(target))
    width = next(f * power for f in (1, 2, 2.5, 5, 10) if f * power >= target)
    start = math.floor(lo / width) * width - width
    stop = math.ceil(hi / width) * width + width
    edges = start + np.arange(round((stop - start) / width) + 1) * width
    central = [math.floor(p01 / width) * width, math.ceil(p99 / width) * width]
    if central[1] <= central[0]:
        central = [central[0] - width, central[1] + width]
    return edges, central, [float(edges[0]), float(edges[-1])]


def distribution(values: np.ndarray, total: int, edges: np.ndarray, central: list[float]) -> dict:
    n = len(values)
    if not n:
        return {"n": 0, "total": total, "hist": [], "smooth": None}
    counts = np.histogram(values, bins=edges)[0]
    if int(counts.sum()) != n:
        raise ValueError("Histogram does not account for every completed return")
    hist = counts * 100. / n
    smooth = None
    if n >= 3 and float(np.ptp(values)) > 0:
        # Gaussian-smoothed empirical histogram with robust Silverman bandwidth
        # (not a fitted normal distribution). Bin width is a resolution floor.
        std = float(np.std(values, ddof=1))
        iqr = float(np.diff(np.quantile(values, [.25, .75]))[0])
        scale = min(std, iqr / 1.349) if iqr > 0 else std
        sigma_bins = max(.65, .9 * scale * n ** (-.2) / (edges[1] - edges[0]))
        from scipy.ndimage import gaussian_filter1d

        smoothed = gaussian_filter1d(hist, sigma_bins, mode="constant")
        smooth = (100. * smoothed / smoothed.sum()).round(6).tolist()
    return {
        "n": n, "total": total, "hist": hist.round(6).tolist(), "smooth": smooth,
        "mean": float(np.mean(values)), "median": float(np.median(values)),
        "win": float(100 * np.mean(values > 0)), "minimum": float(np.min(values)),
        "maximum": float(np.max(values)), "outside": int(np.sum((values < central[0]) | (values > central[1]))),
    }


def read_distributions(input_dir: Path) -> dict:
    root = input_dir.resolve()
    manifest = read_json(root / "current.json")
    if manifest.get("completion_status") != "complete" or len(manifest.get("artifacts", [])) != 1:
        raise ValueError("Expected a completed single-configuration Fair Value publication")
    item = manifest["artifacts"][0]
    meta = read_json(contained_path(root, item["bundle"]) / "metadata.json")
    artifact = contained_path(root, item["artifact"])
    if meta["config_id"] != item["config_id"] or meta["completion_status"] != "complete":
        raise ValueError("Publication manifest and metadata disagree")
    with duckdb.connect(str(artifact), read_only=True) as db:
        definitions = []
        for label, role, switches, variants, params in db.execute("""
            SELECT DISTINCT label, study_role, switches, variants, resolved_parameters
            FROM configurations ORDER BY label
        """).fetchall():
            switches, variants, params = map(json.loads, (switches, variants, params))
            group = ("core" if role == "combined" or
                     (role == "solo" and label.endswith(f"_v{meta['config']['variants'][label[5:9]]}"))
                     else "solo" if role == "solo" else "control")
            active = [c for c, enabled in switches.items() if enabled]
            details = []
            for c in active:
                p = params[c]
                details.append(f"{c} v{variants[c]}: {p['window']}d, {p['discount_pct']:g}% discount"
                               + (f", {100*p['bin_fraction']:g}% bins" if "bin_fraction" in p else ""))
            definitions.append({"label": label, "title": pretty(label, switches), "group": group,
                                "detail": " | ".join(details) or role, "active": len(active)})
        definitions.sort(key=lambda d: ({"core": 0, "solo": 1, "control": 2}[d["group"]],
                                        d["active"] if d["group"] == "core" else 0, d["title"]))
        settings = db.execute("""
            SELECT DISTINCT horizon, cohort, exit_mode, fee_bps, slippage_bps
            FROM parameter_definitions ORDER BY horizon, cohort, exit_mode, fee_bps, slippage_bps
        """).fetchall()
        result = {}
        for label, h, cohort, mode, fee, slip, total, returns in db.execute("""
            SELECT label, horizon, cohort, exit_mode, fee_bps, slippage_bps, count(*),
                list(CASE WHEN cohort='event' THEN gross_return_pct ELSE net_return_pct END)
                    FILTER (WHERE outcome_status='closed')
            FROM outcomes GROUP BY 1,2,3,4,5,6
        """).fetchall():
            a = np.asarray(returns or [], dtype=float)
            if not np.all(np.isfinite(a)):
                raise ValueError("A completed outcome has a nonfinite return")
            result.setdefault(scenario_key(h, cohort, mode, fee, slip), {})[label] = (a, total)
    scenarios = []
    completed = 0
    for h, cohort, mode, fee, slip in settings:
        key = scenario_key(h, cohort, mode, fee, slip)
        groups = result.get(key, {})
        arrays = [a for a, _ in groups.values() if len(a)]
        pooled = np.concatenate(arrays) if arrays else np.array([])
        edges, central, full = make_bins(pooled)
        studies = {}
        for d in definitions:
            a, total = groups.get(d["label"], (np.array([]), 0))
            studies[d["label"]] = distribution(a, total, edges, central)
            completed += len(a)
        scenarios.append({"key": key, "horizon": h, "cohort": cohort, "mode": mode,
                          "fees": fee, "slippage": slip, "central": central, "full": full,
                          "width": float(edges[1] - edges[0]),
                          "centers": ((edges[:-1] + edges[1:]) / 2).round(8).tolist(), "studies": studies})
    if completed != meta["counts"]["completed_outcomes"]:
        raise ValueError("Distribution count does not reconcile with publication")
    return {"config": meta["config_id"], "cutoff": meta["cutoff_utc"], "symbols": meta["symbols_processed"],
            "completed": completed, "definitions": definitions, "scenarios": scenarios}


DISTRIBUTION_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Fair Value | Return distributions</title>
<style>
:root{color-scheme:light;--ink:#172d32;--muted:#587077;--accent:#157f77;--line:#d8e4e3}
*{box-sizing:border-box}body{margin:0;background:#f3f7f6;color:var(--ink);font:15px/1.5 system-ui,Segoe UI,sans-serif}
header{background:#12383c;color:#fff;padding:34px max(4vw,24px) 26px}header h1{margin:4px 0 8px;font-size:clamp(28px,4vw,42px);letter-spacing:-1px}
.eyebrow{font-size:12px;letter-spacing:2px;text-transform:uppercase;color:#98d6ce;font-weight:700}
header p{max-width:1000px;margin:6px 0;color:#d4e7e5}.meta{font-size:13px;color:#b8d2d0;overflow-wrap:anywhere}
main{max-width:1560px;margin:auto;padding:0 24px 42px}.controls{position:sticky;top:0;z-index:10;display:flex;flex-wrap:wrap;gap:16px;align-items:end;background:#f3f7f6f5;padding:16px 0;border-bottom:1px solid var(--line)}
label{display:flex;flex-direction:column;font-size:12px;font-weight:700;color:#38565a;gap:4px;min-width:0;max-width:100%}select{font:inherit;font-size:14px;min-height:38px;max-width:100%;min-width:0;padding:6px 10px;background:#fff;color:var(--ink);border:1px solid #9fb9b6;border-radius:6px}
select:focus-visible,a:focus-visible{outline:3px solid #168b82;outline-offset:2px}.note{font-size:13px;color:var(--muted);margin:16px 0 10px}
.section-title{font-size:21px;margin:30px 0 12px;letter-spacing:-.5px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}
.card{background:white;border:1px solid var(--line);border-radius:12px;padding:15px 16px 10px;min-width:0;box-shadow:0 2px 4px #173a3c08}
.card h3{font-size:18px;line-height:1.2;margin:0 0 5px}.detail{font-size:12px;min-height:35px;color:var(--muted)}
.stats{display:flex;gap:12px;flex-wrap:wrap;border-top:1px solid #e9efee;padding-top:9px;margin-top:5px;font-size:12px}
.stats b{font-size:15px;color:var(--ink)}.stats span{display:flex;flex-direction:column;color:var(--muted)}
.chart{width:100%;height:292px}.tails{font-size:12px;color:var(--muted);min-height:22px}.empty{height:292px;display:grid;place-items:center;color:var(--muted);border:1px dashed var(--line);border-radius:6px;margin-top:8px}
.legend{display:flex;gap:18px;flex-wrap:wrap;font-size:13px;color:var(--muted);padding:8px 0}.legend i{display:inline-block;width:12px;height:12px;margin-right:5px;border-radius:2px}.bar{background:#b3d9d4}.curve{background:var(--accent)}.med{background:#bd8a36}.mean{background:#44679e}
@media(max-width:930px){.grid{grid-template-columns:1fr}.controls{position:static}main{padding:0 12px 24px}.card{padding:12px}}
@media(max-width:600px){.controls{flex-direction:column;align-items:stretch;gap:10px}.controls label,.controls select{width:100%}header{padding:22px 16px}}
@media print{.controls{position:static}.card{break-inside:avoid}.grid{grid-template-columns:1fr 1fr}}
</style><script>__PLOTLY__</script></head><body>
<header><div class="eyebrow">Research distribution explorer</div><h1>Fair value | Percentage returns</h1>
<p>One distribution chart per study iteration. Compare empirical outcome shapes, spread, asymmetry and tails using the same scenario and return bins.</p>
<div class="meta" id="meta"></div></header>
<main><div class="controls">
<label>Holding period<select id="horizon"></select></label>
<label>Backtest and exit scenario<select id="scenario"></select></label>
<label>Return axis<select id="range"><option value="central">Central 98% (shared axis)</option><option value="full">Full observed range (shared axis)</option></select></label>
</div><p class="note" id="status" aria-live="polite"></p>
<div class="legend"><span><i class="bar"></i>Observed histogram</span><span><i class="curve"></i>Gaussian-smoothed empirical distribution</span><span><i class="med"></i>Median</span><span><i class="mean"></i>Mean</span></div>
<p class="note">All completed returns contribute to the histogram and smoothing. The central view changes the horizontal axis only; switch to full range or zoom to inspect extreme outcomes. Curves are smoothed observed distributions, not an assumption of normal returns. Small samples may not support a meaningful bell shape.</p>
<div id="sections"></div></main><script type="application/json" id="dataset">__DATA__</script>
<script>
'use strict';
const D=JSON.parse(document.getElementById('dataset').textContent), $=id=>document.getElementById(id);
const fmt=n=>Number.isFinite(n)?n.toLocaleString('en-US',{maximumFractionDigits:2,minimumFractionDigits:2})+'%':'—';
const num=n=>n.toLocaleString('en-US');
const groupNames={core:'Indicator combinations and configured individual variants',solo:'Additional individual parameter variants',control:'Removals and comparison controls'};
const cards=new Map();
$('meta').textContent=`${D.symbols} batch symbols | ${D.definitions.length} studies | ${num(D.completed)} completed outcomes across all scenarios | Cutoff ${D.cutoff.slice(0,10)} UTC | ${D.config}`;
for(const group of ['core','solo','control']){
  const defs=D.definitions.filter(d=>d.group===group);if(!defs.length)continue;
  const section=document.createElement('section'), title=document.createElement('h2'), grid=document.createElement('div');
  title.className='section-title';title.textContent=`${groupNames[group]} (${defs.length})`;grid.className='grid';section.append(title,grid);$('sections').append(section);
  for(const d of defs){
    const card=document.createElement('article'), name=document.createElement('h3'), detail=document.createElement('div'), stats=document.createElement('div'), chart=document.createElement('div'), tails=document.createElement('div');
    card.className='card';name.textContent=d.title;detail.className='detail';detail.textContent=d.detail;stats.className='stats';chart.className='chart';chart.setAttribute('role','img');chart.setAttribute('aria-label',d.title+' return distribution');tails.className='tails';
    card.append(name,detail,stats,chart,tails);grid.append(card);cards.set(d.label,{stats,chart,tails});
  }
}
const scenarioName=s=>s.cohort==='event'?'Event study | Close-to-close':`${s.cohort==='matched_entries'?'Next-open backtest':'One-position replay'} | ${s.mode[0].toUpperCase()+s.mode.slice(1)} exit | ${s.fees}/${s.slippage} bp`;
function setOptions(el,options,selected){el.replaceChildren(...options.map(([v,t])=>{const o=new Option(t,v);return o;}));if(options.some(([v])=>v===selected))el.value=selected;}
setOptions($('horizon'),[...new Set(D.scenarios.map(s=>s.horizon))].sort((a,b)=>a-b).map(h=>[String(h),h+' days']),'90');
function scenarioOptions(){
  const h=Number($('horizon').value), prior=$('scenario').selectedOptions[0]?.text;
  const rows=D.scenarios.filter(s=>s.horizon===h), defaultScenario=rows.find(s=>s.cohort==='matched_entries'&&s.mode==='fixed')||rows[0];
  const selected=rows.find(s=>scenarioName(s)===prior)||defaultScenario;
  setOptions($('scenario'),rows.map(s=>[s.key,scenarioName(s)]),selected?.key);
}
scenarioOptions();
let generation=0;
async function render(){
  const token=++generation, scenario=D.scenarios.find(s=>s.key===$('scenario').value);
  if(!scenario){$('status').textContent='No trade scenarios met the publication minimum.';$('sections').hidden=true;return;}
  const central=$('range').value==='central', bounds=central?scenario.central:scenario.full;
  $('status').textContent=`${scenario.horizon}-day | ${scenarioName(scenario)} | Shared bin width ${scenario.width.toFixed(2)} percentage points | ${central?'Central view; tail observations retained':'Full observed range'} | ${num(Object.values(scenario.studies).reduce((a,b)=>a+b.n,0))} completed outcomes`;
  for(const d of D.definitions){
    if(token!==generation)return;
    const c=cards.get(d.label), s=scenario.studies[d.label];
    c.stats.replaceChildren();
    for(const [k,v] of [['Completed / total',num(s.n)+' / '+num(s.total)],['Mean',fmt(s.mean)],['Median',fmt(s.median)],['Win rate',fmt(s.win)]]){
      const span=document.createElement('span'),b=document.createElement('b');b.textContent=v;span.append(b,document.createTextNode(k));c.stats.append(span);
    }
    if(!s.n){Plotly.purge(c.chart);c.chart.replaceChildren();const el=document.createElement('div');el.className='empty';el.textContent='No completed returns for this iteration and scenario.';c.chart.append(el);c.tails.textContent='';continue;}
    c.chart.querySelector('.empty')?.remove();
    const traces=[{type:'bar',x:scenario.centers,y:s.hist,width:scenario.width*.93,marker:{color:'#b3d9d4',line:{width:0}},name:'Empirical histogram',hovertemplate:'Return: %{x:.2f}%<br>Share: %{y:.2f}%<extra></extra>'}];
    if(s.smooth)traces.push({type:'scatter',mode:'lines',x:scenario.centers,y:s.smooth,line:{color:'#157f77',width:2},name:'Smoothed empirical density',hovertemplate:'Return: %{x:.2f}%<br>Smoothed share: %{y:.2f}%<extra></extra>'});
    const line=(x,color,dash)=>({type:'line',xref:'x',yref:'paper',x0:x,x1:x,y0:0,y1:1,line:{color,width:1.5,dash}});
    const shapes=[line(0,'#8a999b','dot'),line(s.mean,'#44679e','dash'),line(s.median,'#bd8a36','dash')];
    const layout={height:292,margin:{l:47,r:12,t:10,b:43},showlegend:false,plot_bgcolor:'#fff',paper_bgcolor:'#fff',font:{size:11,color:'#38565a'},bargap:.05,shapes,
      xaxis:{title:{text:'Percentage return (%)'},range:bounds,gridcolor:'#eaf0ef',zeroline:false},yaxis:{title:{text:'Returns per bin (%)'},rangemode:'tozero',gridcolor:'#eaf0ef'}};
    c.tails.textContent=`Range: ${fmt(s.minimum)} to ${fmt(s.maximum)}${central?' | '+num(s.outside)+' returns outside the central axis':''}${s.n<30?' | Sparse sample (<30 completed)':''}`;
    await Plotly.react(c.chart,traces,layout,{responsive:true,displaylogo:false,scrollZoom:false,modeBarButtonsToRemove:['lasso2d','select2d']});
  }
}
function redraw(){render().catch(e=>{$('status').textContent='Chart error: '+e.message;});}
$('horizon').addEventListener('change',()=>{scenarioOptions();redraw();});$('scenario').addEventListener('change',redraw);$('range').addEventListener('change',redraw);
redraw();
</script></body></html>"""

def build_distribution_report(input_dir=DEFAULT_INPUT, output=None):
    destination = report_destination(input_dir, output, "fair_value_return_distributions.html")
    data = read_distributions(Path(input_dir))
    payload = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).replace("</", "<\\/")
    html = DISTRIBUTION_HTML.replace("__PLOTLY__", get_plotlyjs()).replace("__DATA__", payload)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(html, encoding="utf-8")
    return destination


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--distribution", action="store_true",
                        help="Build the per-study empirical return-distribution report")
    args = parser.parse_args(argv)
    try:
        builder = build_distribution_report if args.distribution else build_report
        print(f"Report written: {builder(args.input_dir, args.output)}")
    except (OSError, ValueError, KeyError, TypeError, duckdb.Error) as exc:
        print(f"Cannot build Fair Value report: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
