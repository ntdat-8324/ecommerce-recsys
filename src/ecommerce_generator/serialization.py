"""Serialize generated source artifacts locally for later MinIO and Kafka platform adapters.

The functions write deterministic Parquet/JSONL layouts and a JSON manifest to a local
directory.  They do not open a network connection; the infrastructure phase can upload
the same layout to MinIO or publish replay records through PostgreSQL/Debezium/Kafka.
"""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from datetime import date, datetime
from decimal import Decimal
import json
from pathlib import Path
import shutil
from typing import Any, Iterable, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from .faults import IssueInjectionResult
from .config import GeneratorConfig
from .schemas import PARTITION_SPECS, schema_for_table
from .validation import SourceDataset


def _json_value(value: Any) -> Any:
    """Convert dataclass values into stable JSON-compatible primitive representations."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if is_dataclass(value):
        return {name: _json_value(item) for name, item in asdict(value).items()}
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


def _rows(rows: Iterable[object]) -> list[dict[str, Any]]:
    """Convert source dataclasses into records suitable for Arrow without losing temporal types."""
    return [asdict(row) for row in rows]


def _write_parquet(rows: Sequence[object], output_path: Path, table_name: str) -> None:
    """Write non-empty rows with the table's explicit Arrow schema rather than inferred types."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(_rows(rows), schema=schema_for_table(table_name))
    pq.write_table(table, output_path, compression="snappy")


def _partition_spec(row: object, table_name: str) -> tuple[str, str] | None:
    """Return the partition-column name and UTC value for a dynamic source row, when available."""
    specification = PARTITION_SPECS.get(table_name)
    if specification is None:
        return None
    partition_name, attribute = specification
    value = getattr(row, attribute)
    partition_value = value.date().isoformat() if isinstance(value, datetime) else value.isoformat()
    return partition_name, partition_value


def _table_rows(dataset: SourceDataset, injected_events: Sequence[object]) -> dict[str, Sequence[object]]:
    """Map all ten source table names to their rows, replacing clean events with injected raw events."""
    return {
        "users": dataset.users,
        "user_preferences": dataset.preferences,
        "products": dataset.products,
        "product_snapshots": dataset.snapshots,
        "sessions": dataset.sessions,
        "recommendation_requests": dataset.requests,
        "recommendation_impressions": dataset.impressions,
        "behavior_events": injected_events,
        "orders": dataset.orders,
        "order_items": dataset.order_items,
    }


def _distinct_ratio(rows: Sequence[object], attribute: str) -> dict[str, float | int]:
    """Measure a key's distinct count and ratio without assuming raw events are duplicate-free."""
    total_count = len(rows)
    distinct_count = len({getattr(row, attribute) for row in rows})
    return {
        "row_count": total_count,
        "distinct_count": distinct_count,
        "distinct_ratio": round(distinct_count / total_count, 6) if total_count else 0.0,
    }


def _quality_summary(dataset: SourceDataset, injection: IssueInjectionResult, config: GeneratorConfig) -> dict[str, Any]:
    """Build rubric-oriented skew, cardinality, schema, and fault measurements for one artifact run."""
    hot_count = max(1, round(len(dataset.products) * config.hot_product_fraction))
    hot_product_ids = {
        product.product_id
        for product in sorted(dataset.products, key=lambda product: product.popularity_weight, reverse=True)[:hot_count]
    }
    offline_event_hot_share = (
        sum(event.product_id in hot_product_ids for event in injection.offline_events) / len(injection.offline_events)
        if injection.offline_events else 0.0
    )
    return {
        "cardinality": {
            "sessions": _distinct_ratio(dataset.sessions, "session_id"),
            "requests": _distinct_ratio(dataset.requests, "request_id"),
            "impressions": _distinct_ratio(dataset.impressions, "impression_id"),
            "orders": _distinct_ratio(dataset.orders, "order_id"),
            "clean_events": _distinct_ratio(dataset.events, "event_id"),
            "offline_raw_events": _distinct_ratio(injection.offline_events, "event_id"),
            "stream_raw_events": _distinct_ratio(injection.stream_events, "event_id"),
        },
        "skew": {
            "hot_product_fraction": config.hot_product_fraction,
            "hot_product_count": hot_count,
            "offline_event_hot_product_share": round(offline_event_hot_share, 6),
        },
        "schema_versions": {
            "v1_count": injection.report.schema_v1_count,
            "v2_count": injection.report.schema_v2_count,
        },
        "fault_counts": injection.report.as_dict(),
    }


def write_generator_artifacts(
    dataset: SourceDataset, injection: IssueInjectionResult, config: GeneratorConfig, output_root: str | Path, run_id: str,
) -> dict[str, Path]:
    """Write artifacts idempotently under one isolated run path, replacing only that prior run."""
    root = Path(output_root) / run_id
    if root.exists():
        shutil.rmtree(root)
    historical_root = root / "historical"
    manifest_tables: dict[str, list[dict[str, Any]]] = {}
    for table_name, rows in _table_rows(dataset, injection.offline_events).items():
        partitions: dict[tuple[str, str] | None, list[object]] = {}
        for row in rows:
            partitions.setdefault(_partition_spec(row, table_name), []).append(row)
        manifest_tables[table_name] = []
        for partition, partition_rows in partitions.items():
            directory = historical_root / f"table={table_name}"
            if partition is not None:
                directory = directory / f"{partition[0]}={partition[1]}"
            output_path = directory / "part-00000.parquet"
            _write_parquet(partition_rows, output_path, table_name)
            manifest_tables[table_name].append({
                "path": str(output_path.relative_to(root)),
                "row_count": len(partition_rows),
                "partition": {"column": partition[0], "value": partition[1]} if partition is not None else None,
            })
    stream_path = root / "stream_replay" / "behavior_events.jsonl"
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    with stream_path.open("w", encoding="utf-8") as stream_file:
        for delivery in injection.stream_deliveries:
            payload = {
                "delivery_timestamp": delivery.delivery_timestamp,
                "is_burst_delivery": delivery.is_burst_delivery,
                "event": delivery.event,
            }
            stream_file.write(json.dumps(_json_value(payload), ensure_ascii=False, sort_keys=True) + "\n")
    manifest = {
        "run_id": run_id,
        "config_fingerprint": config.fingerprint(),
        "random_seed": config.random_seed,
        "historical_layout": "historical/table=<name>/[event_date=<UTC-date>/]part-00000.parquet",
        "stream_replay_path": str(stream_path.relative_to(root)),
        "tables": manifest_tables,
        "issue_report": injection.report.as_dict(),
        "quality_summary": _quality_summary(dataset, injection, config),
    }
    manifest_path = root / "generator_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    issue_report_path = root / "issue_injection_report.json"
    issue_report_path.write_text(
        json.dumps(injection.report.as_dict(), ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8",
    )
    return {"root": root, "manifest": manifest_path, "stream_replay": stream_path, "issue_report": issue_report_path}
