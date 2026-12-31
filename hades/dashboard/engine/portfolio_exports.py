"""Bounded, lossless C6 Portfolio downloads from one read snapshot."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import io
import json

from fastapi.responses import Response

from .research_routes import escape_csv
from .simulation_reads import ExportLimit


ROW_LIMIT = 10_000
BYTE_LIMIT = 32_000_000
INTERFACE = "c6.portfolio-interfaces.v1"
COMMON = ("row_type", "export_schema_version", "simulation_label", "mode",
          "portfolio_id", "exported_at", "read_token", "metadata_json")
POSITION = (
    "lot_id", "basket_event_id", "plan_id", "capture_attempt_id",
    "capture_operational_revision", "capture_timeout_seconds", "captured_at",
    "app_id", "symbol", "venue",
    "market_type", "quote_currency", "signal_reference_date", "position_state", "position_side",
    "price_state", "evaluation_state", "mark_reference_date", "mark_price", "mark_lag_days",
    "mark_derivation", "mark_origin", "mark_source_value_text", "mark_source_numeric_kind", "next_due",
    "planned_buy_allocation_usdt", "pending_buy_allocation_usdt",
    "sealed_unspent_allocation_usdt", "filled_buy_notional_usdt",
    "unspent_allocation_usdt", "remaining_buy_cost_usdt", "sell_proceeds_usdt",
    "planned_entry_notional_usdt", "filled_entry_notional_usdt", "remaining_entry_notional_usdt", "exit_notional_usdt",
    "acquired_quantity", "closed_quantity", "remaining_quantity",
    "effective_entry_price", "marked_value_usdt", "gross_realized_pnl_usdt",
    "net_realized_pnl_usdt", "gross_unrealized_pnl_usdt",
    "net_unrealized_pnl_usdt", "total_net_pnl_usdt", "entry_fees_usdt",
    "exit_fees_usdt", "executed_fees_usdt", "total_funding_usdt",
    "source_checked_at", "last_successful_valuation_at", "valuation_reason",
    "parameter_json", "source_json", "entry_progress_json", "next_step_json",
    "policy_ref_json",
)
ACTIVITY = (
    "activity_id", "kind", "processed_at", "reference_date", "app_id",
    "symbol", "basket_event_id", "lot_id", "attempt_id", "message", "state",
    "reason", "reference_precision", "plan_id", "leg_id", "fill_id", "side", "quantity",
    "execution_price", "volume_usdt", "fee_usdt", "operational_revision", "calculation_timeout_seconds", "body_json",
)


def _json_bytes(payload, count):
    chunks, size = [], 0
    encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False,
                               sort_keys=True, separators=(",", ":"))
    for fragment in encoder.iterencode(payload):
        block = fragment.encode("utf-8")
        size += len(block)
        if size > BYTE_LIMIT:
            raise ExportLimit(count, "Export exceeds 32,000,000 UTF-8 bytes; narrow the filters.")
        chunks.append(block)
    return b"".join(chunks)


def _cell(value):
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False, allow_nan=False,
                           sort_keys=True, separators=(",", ":"))
    return escape_csv(value)


def _csv_bytes(metadata, rows, entity):
    columns = COMMON + (POSITION if entity == "positions" else ACTIVITY)
    output, parts, size = io.StringIO(newline=""), [], 0
    writer = csv.writer(output, lineterminator="\r\n")

    def write(values):
        nonlocal size
        writer.writerow([_cell(value) for value in values])
        block = output.getvalue().encode("utf-8")
        size += len(block)
        if size > BYTE_LIMIT:
            raise ExportLimit(len(rows), "Export exceeds 32,000,000 UTF-8 bytes; narrow the filters.")
        parts.append(block)
        output.seek(0)
        output.truncate(0)

    write(columns)
    meta = dict(row_type="metadata", export_schema_version=1,
                simulation_label="Simulation", mode=metadata["mode"],
                portfolio_id=metadata["portfolio_id"],
                exported_at=metadata["exported_at"], read_token=metadata["read_token"],
                metadata_json=metadata)
    write([meta.get(key) for key in columns])
    for row in rows:
        normalized = dict(row)
        if entity == "positions":
            for key in ("parameter", "source", "entry_progress", "next_step", "policy_ref"):
                normalized[key + "_json"] = normalized.pop(key, None)
        else:
            body = normalized.pop("body", {})
            body = json.loads(body) if isinstance(body, str) else body
            normalized.update(activity_id=normalized.get("id"),
                              basket_event_id=normalized.get("basket_id"),
                              message=body.get("message"), state=body.get("state"),
                              reason=body.get("reason"), body_json=body)
        normalized.update(row_type="position" if entity == "positions" else "activity",
                          export_schema_version=1, simulation_label="Simulation",
                          mode=metadata["mode"], portfolio_id=metadata["portfolio_id"],
                          exported_at=metadata["exported_at"],
                          read_token=metadata["read_token"], metadata_json=None)
        write([normalized.get(key) for key in columns])
    return b"".join(parts)


def export_payload(snapshot, entity, format_name, *, detail=False):
    """Return complete bytes or raise before an HTTP attachment exists."""
    if format_name not in ("csv", "json") or entity not in ("positions", "activity", "settings", "lot"):
        raise ValueError("Unsupported export entity or format")
    if (entity in ("lot", "settings") and format_name != "json"):
        raise ValueError("Detail and settings exports use JSON")
    data = snapshot["data"]
    rows = data.get("rows", []) if entity in ("positions", "activity") else []
    if len(rows) > ROW_LIMIT:
        raise ExportLimit(len(rows), "More than 10,000 matching rows; narrow the filters.")
    exported_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    metadata = dict(
        export_schema_version=1, interface_version=INTERFACE, entity=entity,
        simulation_label="Simulation", mode=snapshot["mode"],
        portfolio_id=snapshot["portfolio_id"], exported_at=exported_at,
        assessment_at=snapshot["assessment_at"],
        expected_completed_candle_date=snapshot["expected_completed_candle_date"],
        state_revision=snapshot["state_revision"], read_token=snapshot["read_token"],
        filters={key: value for key, value in snapshot["filters"].items()
                 if key != "expected_read_token"},
        total_matching=data.get("pagination", {}).get("total_matching", len(rows)),
        row_count=len(rows), export_limit=ROW_LIMIT, export_truncated=False,
        byte_limit=BYTE_LIMIT, units=dict(money="USDT", quantity="base asset",
                                     dates="UTC", timestamps="UTC"),
        summary_scope=data.get("summary_scope", "current lifetime matching lots"
                               if entity == "positions" else None),
    )
    settings = data.get("settings_snapshot", data if entity == "settings" else None)
    if settings:
        metadata["policy_version"] = settings["fixed_policy"]["policy_version"]
        metadata["operational_revision"] = settings["operational"]["operational_revision"]
    if entity == "settings":
        payload = dict(metadata=metadata, settings=data)
    elif entity == "lot":
        payload = dict(metadata=metadata, settings=None, summary=None, rows=[data])
        metadata["total_matching"] = metadata["row_count"] = 1
    else:
        if entity == "activity":
            rows = [dict(row, activity_id=row["id"],
                         body=json.loads(row["body"])) for row in rows]
        payload = dict(metadata=metadata, settings=settings,
                       summary=data.get("summary"), rows=rows)
    content = (_json_bytes(payload, len(rows)) if format_name == "json"
               else _csv_bytes(metadata, rows, entity))
    return content, metadata


def export_response(content, metadata, entity, format_name, *, suffix=""):
    when = datetime.fromisoformat(metadata["exported_at"].replace("Z", "+00:00")).strftime(
        "%Y%m%dT%H%M%SZ"
    )
    name = f"simulation-{metadata['mode']}-{entity}{suffix}-{when}.{format_name}"
    return Response(
        content=content,
        media_type="application/json; charset=utf-8" if format_name == "json"
        else "text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{name}"',
            "Cache-Control": "no-store",
            "X-Export-Total-Matching": str(metadata["total_matching"]),
            "X-Export-Limit": str(ROW_LIMIT),
            "X-Export-Truncated": "false",
        },
    )
