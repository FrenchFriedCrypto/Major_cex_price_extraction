"""Fair Value storage v4. This module contains no research calculations.

Dictionary assignments are an append-only public contract. Never renumber,
reuse or change an existing meaning, even when its producer stops emitting it.
Logical views retain the schema-2 columns; payloads are reconstructed on read.
"""
from __future__ import annotations

import pandas as pd

from core.transaction_csv import compact_stable_id

STORAGE_VERSION = 4
DICTIONARY_VERSION = 2

# The v4 logical views are a compatibility contract, including the IDs inside
# reconstructed JSON payloads. Store fixed-namespace IDs as their digest and
# restore the namespace when projecting those views. Event IDs have multiple
# namespaces and must retain their original form to avoid identity collisions.
FIXED_ID_NAMESPACES = {
    "config_id": "fair-value-config", "run_id": "fair-value-config",
    "study_id": "fv-study", "parameter_id": "fv-parameter-v2",
    "parameter_result_id": "fv-result-v2", "trade_id": "fv-trade",
    "source_event_id": "fv-source",
}


def _decoded_id(key):
    value = f'"{key}"'
    namespace = FIXED_ID_NAMESPACES[key]
    return (f"CASE WHEN regexp_full_match({value}, '[0-9a-f]{{20}}') "
            f"THEN '{namespace}-' || {value} ELSE {value} END")


def identity_expression(key):
    """Project a logical ID from storage without expanding the evidence views."""
    return _decoded_id(key) if key in FIXED_ID_NAMESPACES else f'"{key}"'
# Explicit IDs, not encounter order or a hash with possible collisions.
CATEGORIES = (
    (1, "missing_candle", "No observed candle at the required calendar date."),
    (2, "invalid_ohlc", "An OHLC value is nonfinite or nonpositive."),
    (3, "invalid_ohlc_order", "The observed OHLC prices violate low/open/close/high ordering."),
    (4, "insufficient_history", "The detector window has not warmed up."),
    (5, "invalid_input_window", "The detector window contains an invalid observed candle."),
    (6, "invalid_detector_denominator", "The detector median is not finite and positive."),
    (7, "insufficient_rank_history", "Fewer than 120 prior volatility windows are available."),
    (8, "invalid_reference", "The detector reference is not finite and positive."),
    (9, "detector_failed", "Available detector inputs do not pass its qualification tests."),
    (10, "broken_confirmation_evidence", "Confirmation evidence is incomplete or contains a rejected candle."),
    (11, "scale_disagreement", "Short and long references exceed the declared agreement tolerance."),
    (12, "median_mode_disagreement", "Median/modal agreement or modal occupancy fails."),
    (13, "insufficient_modal_occupancy", "Modal occupancy is below the declared minimum."),
    (14, "anchor_expired", "The frozen anchor exceeded its permitted age."),
    (15, "tracking_input_gap", "A rejected candle invalidated the tracking anchor."),
    (16, "expired_breach_missing_input", "A rejected candle ended the pending breach."),
    (17, "rearmed_above_discount_threshold", "Price is above the discount threshold; the breach is rearmed."),
    (18, "expired_breach", "The pending breach exhausted its uptick window."),
    (19, "uptick_vote", "A timely completed-close uptick supplied the vote."),
    (20, "breach_started", "A newly armed discount breach started its uptick window."),
    (21, "not_confirmed", "No usable confirmed anchor is available."),
    (22, "confirmation_bar", "The confirmation bar itself is not eligible to vote."),
    (23, "signal", "The candidate emitted a yes vote."),
    (24, "ema_tracking", "The EMA anchor is still tracking rather than frozen."),
    (25, "no_alarm", "The CUSUM alarm threshold has not been reached."),
    (26, "waiting_for_uptick_or_rearm", "A qualifying uptick or threshold rearm is pending."),
    (27, "discount_below_threshold", "The frozen reference discount is below its threshold."),
    (28, "zero_enabled", "No candidates are enabled in this study."),
    (29, "strict_majority", "The enabled votes form a strict majority."),
    (30, "no_majority", "The enabled votes do not form a strict majority."),
    (31, "control_signal", "The eligible-day or low-volatility control emitted a signal."),
    (32, "control_unavailable", "The control did not emit a signal."),
    (33, "selected", "The independent horizon scheduler admitted the signal."),
    (34, "overlapping_horizon", "An earlier admitted event blocks this horizon."),
    (35, "immature", "The required exit date is beyond the available calendar."),
    (36, "missing_exit_candle", "The required exit candle is absent."),
    (37, "invalid_exit_candle", "The required exit price or candle is invalid."),
    (38, "closed", "The outcome or canonical transaction has an observed valid exit."),
    (39, "research_horizon", "The research close mark reached its fixed horizon."),
    (40, "no_fill_missing_open", "The next required open is unavailable, including an immature open."),
    (41, "no_fill_invalid_open", "The next required open is invalid."),
    (42, "gap_above_threshold", "The next open no longer meets the reference discount threshold."),
    (43, "filled", "The admitted event filled at the required valid open."),
    (44, "fixed_horizon", "The executable fixed holding horizon scheduled the exit."),
    (45, "maximum_holding", "The maximum permitted holding period scheduled the exit."),
    (46, "close_stop", "A completed close triggered the declared stop rule."),
    (47, "anchor_expiry", "Anchor expiry scheduled the next-open exit."),
    (48, "close_reference_recovery", "A completed close recovered the reference and scheduled the exit."),
    (49, "position_open", "An existing replay position blocks this event."),
    (50, "cooldown", "The replay cooldown has not accumulated enough valid bars."),
    (51, "no_selected_or_filled_events", "This summary scope contains no selected or filled events."),
    (52, "fewer_than_three_calendar_blocks", "Too few observed calendar blocks for bootstrap uncertainty."),
    (53, "exploratory_joint_calendar_block_bootstrap", "Exploratory uncertainty from joint calendar-block resampling."),
    (54, "no_combined_signals", "The symbol produced no combined-study signals."),
    (55, "processed", "Symbol computation completed."),
    (56, "failed", "Computation or publication did not complete successfully."),
    (57, "complete", "The publication passed all completion checks."),
    (58, "open", "The canonical transaction has no available valid exit."),
    (59, "unavailable", "The long-scale detector has no more specific availability reason."),
    (60, "compute", "The worker failed during research computation."),
    (61, "stage", "The worker failed during compact database staging."),
    (62, "load", "Candle loading or normalization failed."),
    (63, "data", "The input candle loading or normalization stage failed."),
    (64, "worker", "The worker process could not return a completed task."),
    (65, "skipped", "Symbol evaluation was skipped because source history was unavailable."),
    (66, "missing_source_history", "There were no completed candles or no input snapshot for the symbol."),
    (101, "long_scale_insufficient_history", "Long-scale detector: insufficient_history."),
    (102, "long_scale_missing_candle", "Long-scale detector: missing_candle."),
    (103, "long_scale_invalid_input_window", "Long-scale detector: invalid_input_window."),
    (104, "long_scale_invalid_detector_denominator", "Long-scale detector: invalid_detector_denominator."),
    (105, "long_scale_insufficient_rank_history", "Long-scale detector: insufficient_rank_history."),
    (106, "long_scale_invalid_reference", "Long-scale detector: invalid_reference."),
    (107, "long_scale_unavailable", "Long-scale detector: unavailable."),
    (201, "event", "Close-mark event-study cohort."),
    (202, "matched_entries", "Executable entries matched to selected events."),
    (203, "one_position_replay", "Single-position executable replay cohort."),
    (204, "close_mark", "Research completed-close horizon mark."),
    (205, "fixed", "Executable fixed-horizon exit mode."),
    (206, "reference", "Executable reference-recovery exit mode."),
    (207, "risk", "Executable stop, anchor-expiry and reference-recovery exit mode."),
    (208, "development", "Declared development split."),
    (209, "validation", "Declared validation split."),
    (210, "held_out", "Declared held-out split."),
    (211, "gross", "Gross-return summary basis."),
    (212, "net", "Net-return summary basis."),
    (213, "candidate", "Candidate-based study kind."),
    (214, "dip", "Same-estimator dip control kind."),
    (215, "eligible", "Eligible-day control kind."),
    (216, "low_volatility", "Existing low-volatility control kind."),
    (217, "combined", "User-selected combined-study role."),
    (218, "solo", "Single-candidate study role."),
    (219, "candidate_removal", "One-candidate removal study role."),
    (220, "neighbor", "One-parameter neighboring study role."),
    (221, "control", "Comparator study role."),
    (222, "research", "Canonical research transaction record."),
    (223, "simulated", "Canonical simulated execution record."),
    (224, "long", "Long position direction."),
    (225, "buy", "Buy execution side."),
    (226, "sell", "Sell execution side."),
    (227, "date", "Calendar-date-only time precision."),
    (228, "timestamp", "UTC timestamp time precision."),
    (301, "FV01", "Volatility-rank candidate identity."),
    (302, "FV02", "Stable-zone candidate identity."),
    (303, "FV03", "True-range candidate identity."),
    (304, "FV04", "Tracking/frozen EMA candidate identity."),
    (305, "FV05", "Modal stable-zone candidate identity."),
    (306, "FV06", "CUSUM candidate identity."),
    (307, "FV07", "Two-scale volatility candidate identity."),
    (308, "FV08", "Median/modal volatility candidate identity."),
    (309, "FV09", "Post-breach uptick candidate identity."),
)
BY_KEY = {key: code for code, key, _ in CATEGORIES}
BY_CODE = {code: key for code, key, _ in CATEGORIES}
CATEGORICAL_FIELDS = frozenset((
    "reason", "availability_reason", "invalidation", "breach_status", "data_reason",
    "fill_status", "outcome_status", "exit_reason", "planned_exit_reason", "zero_reason",
    "uncertainty_reason", "evaluation_status", "failure_stage", "completion_status",
    "cohort", "exit_mode", "split", "return_basis", "kind", "study_role", "record_type",
    "status", "position_side", "entry_side", "exit_side", "entry_time_precision",
    "exit_time_precision", "candidate", "candidate_a", "candidate_b", "changed_candidate",
))

# These used to exist only in the full duplicate payload. All are now stored once.
EXTRA_COLUMNS = {
    "candidate_days": {"availability_reason": "VARCHAR", "alarm": "BOOLEAN",
        "below_q20": "BOOLEAN", "cusum": "DOUBLE", "detector": "JSON", "anchor": "JSON",
        "anchor_after_close": "JSON"},
    "combined_days": {"reference_spread_pct": "DOUBLE"},
    "outcomes": {"vote_vector": "JSON", "constituent_references": "JSON", "eligible": "BOOLEAN",
        "exit_open": "DOUBLE", "kind": "VARCHAR", "low_vol_rank_pct": "DOUBLE",
        "reason": "VARCHAR", "reference_spread": "DOUBLE", "reference_spread_pct": "DOUBLE",
        "signal": "BOOLEAN"},
    "config_settings": {"switches": "JSON", "variants": "JSON"},
}
AGGREGATE_ALIASES = {
    "event_weighted": {"mean_return_pct": "event_weighted_mean_pct",
                       "completed_count": "event_weighted_completed_count"},
    "equal_symbol": {"mean_return_pct": "equal_symbol_mean_pct",
                     "completed_count": "equal_symbol_completed_count"},
    "uncertainty": {key: key for key in ("ci_low_pct", "ci_high_pct", "calendar_blocks", "uncertainty_reason")},
}
EVIDENCE_POOLS = {"detector": "detectors", "anchor": "anchors", "anchor_after_close": "anchors"}
VOTE_KEYS = tuple(f"FV{i:02}" for i in range(1, 10))


def encode_votes(value):
    if value is None:
        return None
    if not isinstance(value, dict) or value.keys() != set(VOTE_KEYS) or any(
            type(v) is not int or v not in (0, 1) for v in value.values()):
        raise ValueError("Invalid Fair Value binary vote vector")
    return sum(value[key] << index for index, key in enumerate(VOTE_KEYS))


def encode(value):
    if value is None:
        return None
    try:
        return BY_KEY[value]
    except (KeyError, TypeError) as exc:
        raise ValueError(f"Unmapped Fair Value category: {value!r}") from exc


def decode(code):
    if code is None:
        return None
    if type(code) is not int or code not in BY_CODE:
        raise ValueError(f"Unknown Fair Value category code: {code!r}")
    return BY_CODE[code]


def physical(name):
    return f"storage_{name}"


def _literal(value):
    return "'" + value.replace("'", "''") + "'"


def initialize(db):
    db.execute("CREATE TABLE category_dictionary (dictionary_version USMALLINT NOT NULL, "
               "code USMALLINT PRIMARY KEY, original_key VARCHAR UNIQUE NOT NULL, explanation VARCHAR NOT NULL)")
    db.executemany("INSERT INTO category_dictionary VALUES (?, ?, ?, ?)",
                   [(DICTIONARY_VERSION, *row) for row in CATEGORIES])
    db.execute("CREATE MACRO fv_key(c) AS CASE WHEN c IS NULL THEN NULL ELSE "
               "coalesce((SELECT original_key FROM category_dictionary WHERE code=c), "
               "error('Unknown Fair Value category code: ' || CAST(c AS VARCHAR))) END")
    db.execute("CREATE MACRO fv_set(j, k, v) AS to_json(map_concat("
               "from_json(j, '\"MAP(VARCHAR, JSON)\"'), map([k], [CAST(v AS JSON)])))")
    db.execute("CREATE MACRO fv_without(j, ks) AS to_json(map_from_entries(list_filter("
               "map_entries(from_json(j, '\"MAP(VARCHAR, JSON)\"')), x -> NOT list_contains(ks, x.key))))")
    db.execute("CREATE MACRO fv_detector(j) AS CASE WHEN j IS NULL OR j='null' THEN j ELSE "
               "fv_set(CASE WHEN json_exists(j, '$.long') THEN fv_set(j, 'long', "
               "fv_set(json_extract(j, '$.long'), 'reason', to_json(fv_key("
               "CAST(json_extract(j, '$.long.reason') AS USMALLINT))))) ELSE j END, "
               "'reason', to_json(fv_key(CAST(json_extract(j, '$.reason') AS USMALLINT)))) END")
    db.execute("CREATE MACRO fv_evidence_id(j) AS CASE WHEN j IS NULL OR j='null' THEN NULL "
               "ELSE CAST('0x' || substr(sha256(CAST(j AS VARCHAR)), 1, 16) AS UBIGINT) END")
    for pool in sorted(set(EVIDENCE_POOLS.values())):
        db.execute(f"CREATE TABLE evidence_{pool} (id UBIGINT PRIMARY KEY, evidence JSON NOT NULL)")
    entries = ", ".join(f"{key}: ((v >> {i}) & 1)" for i, key in enumerate(VOTE_KEYS))
    db.execute("CREATE MACRO fv_votes(v) AS CASE WHEN v IS NULL THEN CAST('null' AS JSON) "
               "WHEN v<0 OR v>511 THEN error('Invalid Fair Value vote mask') ELSE "
               f"to_json({{{entries}}}) END")


def validate_dictionary(db, catalog=None):
    prefix = f'"{catalog}".' if catalog else ""
    try:
        types = [row[1] for row in db.execute(f"DESCRIBE SELECT dictionary_version, code, original_key, "
                                             f"explanation FROM {prefix}category_dictionary").fetchall()]
        if types != ["USMALLINT", "USMALLINT", "VARCHAR", "VARCHAR"]:
            raise ValueError("Invalid dictionary column types")
        rows = db.execute(f"SELECT dictionary_version, code, original_key, explanation "
                          f"FROM {prefix}category_dictionary ORDER BY code").fetchall()
    except Exception as exc:
        raise ValueError("Fair Value category dictionary is missing or invalid") from exc
    current = [(DICTIONARY_VERSION, *row) for row in CATEGORIES]
    legacy = [(1, *row) for row in CATEGORIES if row[0] not in (65, 66)]
    if rows not in (current, legacy):
        raise ValueError("Fair Value category dictionary version or assignments are incompatible")


def validate_references(db, catalog=None):
    """Inspect stored codes, including nested evidence, without decoding full rows."""
    validate_dictionary(db, catalog)
    prefix = f'"{catalog}".' if catalog else ""
    columns = db.execute("SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_catalog=coalesce(?, current_database()) AND table_schema='main' "
        "AND starts_with(table_name, 'storage_') AND data_type='USMALLINT'", [catalog]).fetchall()
    grouped = {}
    for table, field in columns:
        grouped.setdefault(table, []).append(field)
    for table, fields in grouped.items():
        tests = " OR ".join(f'"{field}" NOT IN (SELECT code FROM {prefix}category_dictionary)' for field in fields)
        if db.execute(f'SELECT count(*) FROM {prefix}"{table}" WHERE {tests}').fetchone()[0]:
            raise ValueError(f"Unknown Fair Value category code in {table}")
    normalized = bool(db.execute("SELECT count(*) FROM information_schema.columns WHERE "
        "table_catalog=coalesce(?, current_database()) AND table_name='storage_candidate_days' "
        "AND column_name='detector_id'", [catalog]).fetchone()[0])
    detector_source = (f"(SELECT evidence detector FROM {prefix}evidence_detectors)" if normalized
                       else f"{prefix}storage_candidate_days")
    # Schema 3 remains readable, including its original nested category checks.
    for path in ("$.reason", "$.long.reason"):
        query = (f"SELECT count(*) FROM {detector_source} WHERE "
                 f"json_type(detector, '{path}') NOT IN ('UBIGINT', 'BIGINT', 'NULL') OR "
                 f"(json_type(detector, '{path}') <> 'NULL' AND "
                 f"try_cast(json_extract(detector, '{path}') AS USMALLINT) IS NULL) OR "
                 f"try_cast(json_extract(detector, '{path}') AS USMALLINT) NOT IN "
                 f"(SELECT code FROM {prefix}category_dictionary)")
        if db.execute(query).fetchone()[0]:
            raise ValueError(f"Unknown or invalid Fair Value detector category code at {path}")
    if db.execute(f"SELECT count(*) FROM {detector_source} WHERE "
                  "(detector <> 'null' AND NOT json_exists(detector, '$.reason')) OR "
                  "(json_exists(detector, '$.long') AND NOT json_exists(detector, '$.long.reason'))").fetchone()[0]:
        raise ValueError("Missing Fair Value detector category reference")
    if db.execute(f"SELECT count(*) FROM {prefix}storage_symbol_coverage, json_each(rejections) "
                  f"WHERE try_cast(key AS USMALLINT) IS NULL OR try_cast(key AS USMALLINT) "
                  f"NOT IN (SELECT code FROM {prefix}category_dictionary)").fetchone()[0]:
        raise ValueError("Unknown Fair Value candle rejection category code")
    if normalized:
        for key, pool in EVIDENCE_POOLS.items():
            if db.execute(f"SELECT count(*) FROM {prefix}storage_candidate_days d LEFT JOIN "
                f"{prefix}evidence_{pool} e ON d.{key}_id=e.id WHERE d.{key}_id IS NOT NULL "
                "AND e.id IS NULL").fetchone()[0]:
                raise ValueError(f"Missing Fair Value {key} evidence reference")
        for pool in sorted(set(EVIDENCE_POOLS.values())):
            if db.execute(f"SELECT count(*)<>count(DISTINCT id) FROM {prefix}evidence_{pool}").fetchone()[0]:
                raise ValueError(f"Duplicate Fair Value {pool} content identity")
            if db.execute(f"SELECT count(*) FROM {prefix}evidence_{pool} WHERE id IS DISTINCT FROM "
                "CAST('0x' || substr(sha256(CAST(evidence AS VARCHAR)), 1, 16) AS UBIGINT) "
                "OR evidence='null'").fetchone()[0]:
                raise ValueError(f"Invalid Fair Value {pool} content identity")
        for name in ("combined_days", "outcomes"):
            if db.execute(f"SELECT count(*) FROM {prefix}storage_{name} WHERE vote_mask<0 OR vote_mask>511").fetchone()[0]:
                raise ValueError("Invalid Fair Value vote mask")


def columns_for(name, columns):
    return {"symbol": "VARCHAR", **columns, **EXTRA_COLUMNS.get(name, {})}


def _json_expression(key, kind, index):
    value = f'to_json("{key}")'
    if kind == "DOUBLE":
        value = f'CASE WHEN __integers & {1 << index} != 0 THEN to_json(CAST("{key}" AS BIGINT)) ELSE {value} END'
    return value


def create_table(db, name, columns, *, payload=True):
    fields = columns_for(name, columns) if payload else columns
    if len(fields) > 64:
        raise ValueError(f"Fair Value {name} exceeds its presence mask")
    stored_fields = physical_columns(name, fields)
    schema = ", ".join(f'"{key}" {kind}' for key, kind in stored_fields.items())
    suffix = ", __present UBIGINT NOT NULL, __integers UBIGINT NOT NULL" if payload else ""
    db.execute(f'CREATE TABLE "{physical(name)}" ({schema}{suffix})')
    expressions = []
    for key, kind in fields.items():
        value = f'"{key}"'
        if key in FIXED_ID_NAMESPACES:
            value = _decoded_id(key)
        elif key in CATEGORICAL_FIELDS:
            value = f'fv_key("{key}")'
        elif name == "candidate_days" and key in EVIDENCE_POOLS:
            value = evidence_expression(key)
            if key == "detector":
                value = f"fv_detector({value})"
        elif name == "candidate_days" and key == "reference":
            value = f"CAST(json_extract({evidence_expression('anchor')}, '$.reference') AS DOUBLE)"
        elif key == "vote_vector":
            value = "fv_votes(vote_mask)"
        elif name == "symbol_coverage" and key == "rejections":
            value = "(SELECT coalesce(json_group_object(fv_key(CAST(key AS USMALLINT)), value), '{}') FROM json_each(rejections))"
        elif name == "aggregates" and key in AGGREGATE_ALIASES:
            for nested, column in AGGREGATE_ALIASES[key].items():
                decoded = f'fv_key("{column}")' if column in CATEGORICAL_FIELDS else f'"{column}"'
                value = f"fv_set({value}, {_literal(nested)}, to_json({decoded}))"
        expressions.append(f'{value} AS "{key}"')
    decoded = (f'SELECT {", ".join(expressions)}'
               f'{", __present, __integers, r.rowid AS __rowid" if payload else ""} FROM "{physical(name)}" r')
    if name == "candidate_days":
        facts = [expression for key, expression in zip(fields, expressions) if key in ("symbol", *columns)]
        db.execute(f'CREATE VIEW facts_candidate_days AS SELECT {", ".join(facts)} FROM "{physical(name)}" r')
    if not payload:
        db.execute(f'CREATE VIEW "{name}" AS {decoded}')
        return
    entries = []
    for index, (key, kind) in enumerate(fields.items()):
        entries.append(f"struct_pack(key := {_literal(key)}, value := {_json_expression(key, kind, index)}, "
                       f"present := (__present & {1 << index}) != 0)")
    # Filter by presence rather than value: explicit JSON null is audit evidence.
    payload_sql = ("to_json(map_from_entries(list_sort(list_transform(list_filter([" + ",".join(entries) +
        "], x -> x.present), x -> struct_pack(key := x.key, value := x.value)))))")
    projection = ", ".join(f'"{key}"' for key in ("symbol", *columns))
    db.execute(f'CREATE VIEW "records_{name}" AS SELECT * EXCLUDE (__present, __integers), '
               f'{payload_sql} AS payload FROM ({decoded})')
    db.execute(f'CREATE VIEW "{name}" AS SELECT {projection}, payload FROM "records_{name}"')
    if name == "outcomes":
        db.execute(f'CREATE VIEW outcome_evidence AS SELECT {_decoded_id("trade_id")} AS trade_id, '
                   f'fv_votes(vote_mask) AS vote_vector, '
                   f'constituent_references FROM "{physical(name)}"')


def physical_columns(name, fields):
    result = {}
    for key, kind in fields.items():
        if name == "candidate_days" and key == "reference":
            continue
        if name == "candidate_days" and key in EVIDENCE_POOLS:
            result[key + "_id"] = "UBIGINT"
        elif key == "vote_vector":
            result["vote_mask"] = "SMALLINT"
        else:
            result[key] = "USMALLINT" if key in CATEGORICAL_FIELDS else kind
    return result


def evidence_expression(key):
    # Scalar lookups are pruned when their evidence is not projected. In
    # particular, count/filter scans must not join or decode all three pools.
    pool = EVIDENCE_POOLS[key]
    return (f"CASE WHEN {key}_id IS NULL THEN CAST('null' AS JSON) ELSE coalesce("
            f"(SELECT e.evidence FROM evidence_{pool} e WHERE e.id=r.{key}_id), "
            f"error('Missing Fair Value {key} evidence reference')) END")


def _detector_codes(value):
    if value is None:
        return None
    result = {**value, "reason": encode(value["reason"])}
    if "long" in value:
        result["long"] = _detector_codes(value["long"])
    return result


def compact_row(name, columns, row, clean, dumps, *, payload=True):
    fields = columns_for(name, columns) if payload else columns
    unknown = row.keys() - fields.keys()
    if unknown:
        raise ValueError(f"Unmapped Fair Value {name} evidence fields: {sorted(unknown)}")
    result = {}
    present = integers = 0
    for index, (key, kind) in enumerate(fields.items()):
        value = clean(row.get(key))
        if key in row:
            present |= 1 << index
        if kind == "DOUBLE" and type(value) is int:
            integers |= 1 << index
        if name == "candidate_days" and key == "reference":
            if value != (row.get("anchor") or {}).get("reference"):
                raise ValueError("Fair Value anchor reference does not match its typed reference")
            continue
        if key == "vote_vector":
            result["vote_mask"] = encode_votes(value)
            continue
        if key in FIXED_ID_NAMESPACES and isinstance(value, str) and value.startswith(FIXED_ID_NAMESPACES[key] + "-"):
            value = compact_stable_id(value)
        elif key in CATEGORICAL_FIELDS:
            value = encode(value)
        elif name == "candidate_days" and key == "detector":
            value = _detector_codes(value)
        elif name == "symbol_coverage" and key == "rejections" and value is not None:
            value = {str(encode(reason)): count for reason, count in value.items()}
        elif name == "aggregates" and key in AGGREGATE_ALIASES and value is not None:
            for nested, column in AGGREGATE_ALIASES[key].items():
                if value[nested] != row[column]:
                    raise ValueError(f"Fair Value aggregate alias mismatch: {key}.{nested}")
            value = {k: v for k, v in value.items() if k not in AGGREGATE_ALIASES[key]}
        result[key] = dumps(value) if kind == "JSON" else value
    if payload:
        result.update(__present=present, __integers=integers)
    return result


def insert_batch(db, name, rows):
    frame = pd.DataFrame(rows)
    for field in ("__present", "__integers"):
        if field in frame:
            frame[field] = frame[field].astype("uint64")
    db.register("compact_rows", frame)
    try:
        if name == "candidate_days":
            for pool in sorted(set(EVIDENCE_POOLS.values())):
                source = " UNION ".join(f"SELECT fv_evidence_id({key}) id, {key} evidence "
                    f"FROM compact_rows WHERE fv_evidence_id({key}) IS NOT NULL"
                    for key, target in EVIDENCE_POOLS.items() if target == pool)
                db.execute(f"CREATE TEMP TABLE evidence_batch AS {source}")
                try:
                    merge_pool(db, pool, "evidence_batch")
                finally:
                    db.execute("DROP TABLE evidence_batch")
            projection = ", ".join(f"fv_evidence_id({key})" if key in EVIDENCE_POOLS else f'"{key}"'
                                   for key in frame.columns)
        else:
            projection = "*"
        db.execute(f'INSERT INTO "{physical(name)}" SELECT {projection} FROM compact_rows')
    finally:
        db.unregister("compact_rows")


def merge_pool(db, pool, source):
    """Hash IDs never authorize merging different evidence, including across workers."""
    if db.execute(f"SELECT count(*) FROM (SELECT id FROM {source} GROUP BY id "
                  "HAVING count(DISTINCT evidence)>1)").fetchone()[0] or db.execute(
        f"SELECT count(*) FROM {source} s JOIN evidence_{pool} d USING(id) "
        "WHERE s.evidence IS DISTINCT FROM d.evidence").fetchone()[0]:
        raise ValueError(f"Fair Value {pool} evidence identity collision")
    db.execute(f"INSERT INTO evidence_{pool} SELECT DISTINCT id,evidence FROM {source} "
               "ON CONFLICT DO NOTHING")


def merge_evidence(db, catalog):
    for pool in sorted(set(EVIDENCE_POOLS.values())):
        merge_pool(db, pool, f'"{catalog}".evidence_{pool}')


def create_run_metadata(db):
    fields = {"schema_version": ("schema_version", "INTEGER"),
        "methodology_version": ("methodology", "VARCHAR"),
        "artifact_generation_id": ("artifact_generation_id", "VARCHAR"),
        "generated_at_utc": ("generated_at_utc", "TIMESTAMPTZ"),
        "config_id": ("config_id", "VARCHAR"), "source_timeframe": ("source_timeframe", "VARCHAR"),
        "cutoff_utc": ("cutoff_utc", "TIMESTAMPTZ"), "source": ("source", "VARCHAR"),
        "completion_status": ("completion_status", "VARCHAR"),
        "symbols_requested": ("symbols_requested", "INTEGER"),
        "symbols_processed": ("symbols_processed", "INTEGER"),
        "symbols_failed": ("symbols_failed", "INTEGER"),
        "symbols_skipped": ("symbols_skipped", "INTEGER")}
    projection = []
    for field, (path, kind) in fields.items():
        value = f"CAST(json_extract_string(residual, '$.{path}') AS {kind})"
        if field == "completion_status":
            value = f"fv_key(CAST(json_extract(residual, '$.{path}') AS USMALLINT))"
        elif field == "symbols_skipped":
            value = f"coalesce({value}, 0)"
        projection.append(f"{value} AS {field}")
    db.execute(f"CREATE VIEW run_metadata AS SELECT {', '.join(projection)} FROM storage_metadata")


def metadata_residual(metadata):
    """Encode the stored metadata fields independently of the logical views."""
    residual = {k: v for k, v in metadata.items() if k not in ("coverage", "config")}
    residual["completion_status"] = encode(metadata["completion_status"])
    residual["skips"] = [{**r, "reason": encode(r["reason"])} for r in metadata["skips"]]
    residual["failures"] = [{**r, "stage": encode(r["stage"])} if "stage" in r else r
                            for r in metadata["failures"]]
    return residual


def create_metadata(db, metadata, dumps):
    """Keep provenance once; derive its typed mirror, coverage and configuration."""
    residual = metadata_residual(metadata)
    db.execute("CREATE TABLE storage_metadata (residual JSON NOT NULL)")
    db.execute("INSERT INTO storage_metadata VALUES (?)", [dumps(residual)])
    value = "fv_set(residual, 'completion_status', to_json(fv_key(CAST(json_extract(residual, '$.completion_status') AS USMALLINT))))"
    for array, field in (("skips", "reason"), ("failures", "stage")):
        records = (f"(SELECT coalesce(to_json(list(CASE WHEN json_exists(value, '$.{field}') "
                   f"THEN fv_set(value, '{field}', to_json(fv_key(CAST(json_extract(value, '$.{field}') "
                   f"AS USMALLINT)))) ELSE value END ORDER BY CAST(key AS INTEGER))), '[]') "
                   f"FROM json_each(json_extract(residual, '$.{array}')))")
        value = f"fv_set({value}, '{array}', {records})"
    value = f"fv_set({value}, 'coverage', (SELECT coalesce(to_json(list(payload ORDER BY __rowid)), '[]') FROM records_symbol_coverage))"
    config = "fv_without(c.payload, ['symbol', 'config_id', 'methodology_rules'])"
    config = f"fv_set({config}, 'methodology', json_extract(residual, '$.methodology'))"
    config = f"fv_set({config}, 'rules', c.methodology_rules)"
    parameters = ("(SELECT json_group_object(candidate, parameters) FROM parameter_grid g "
                  "WHERE variant=CAST(json_extract(c.variants, '$.' || candidate) AS INTEGER))")
    config = f"fv_set({config}, 'parameters', {parameters})"
    value = f"fv_set({value}, 'config', {config})"
    db.execute(f"CREATE VIEW metadata AS SELECT {value} AS payload FROM storage_metadata CROSS JOIN records_config_settings c")
