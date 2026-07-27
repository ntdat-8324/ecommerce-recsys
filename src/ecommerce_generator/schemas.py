"""Physical PyArrow schemas and partition contracts for the ten generated source tables.

Dataclasses in :mod:`models` express domain records.  This module is the schema-as-code
contract used whenever those records become Parquet source artifacts, so downstream
MinIO/Spark consumers receive stable decimal, UTC timestamp, nullable, and key types.
"""

from __future__ import annotations

import pyarrow as pa


UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")
"""Canonical microsecond UTC timestamp used by all persisted source columns."""

MONEY = pa.decimal128(18, 2)
"""Canonical fixed-precision monetary type used by persisted source columns."""


def _required(name: str, data_type: pa.DataType) -> pa.Field:
    """Return one non-nullable physical field required by the source contract."""
    return pa.field(name, data_type, nullable=False)


def _optional(name: str, data_type: pa.DataType) -> pa.Field:
    """Return one nullable physical field allowed to be absent in a valid source row."""
    return pa.field(name, data_type, nullable=True)


SOURCE_SCHEMAS: dict[str, pa.Schema] = {
    "users": pa.schema([
        _required("user_id", pa.int64()),
        _required("signup_ts", UTC_TIMESTAMP),
        _required("city", pa.string()),
        _required("segment", pa.string()),
        _required("age_bucket", pa.int16()),
        _required("is_active", pa.bool_()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("updated_ts", UTC_TIMESTAMP),
    ]),
    "user_preferences": pa.schema([
        _required("user_preference_id", pa.string()),
        _required("user_id", pa.int64()),
        _required("preference_type", pa.string()),
        _required("preference_value", pa.string()),
        _required("preference_weight", pa.float64()),
        _required("source", pa.string()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("updated_ts", UTC_TIMESTAMP),
    ]),
    "products": pa.schema([
        _required("product_id", pa.int64()),
        _required("product_name", pa.string()),
        _required("category_id", pa.int64()),
        _required("category_name", pa.string()),
        _required("brand_id", pa.int64()),
        _required("brand_name", pa.string()),
        _required("base_price", MONEY),
        _required("current_price", MONEY),
        _required("price_bucket", pa.int16()),
        _required("popularity_weight", pa.float64()),
        _required("is_active", pa.bool_()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("updated_ts", UTC_TIMESTAMP),
    ]),
    "product_snapshots": pa.schema([
        _required("product_snapshot_id", pa.string()),
        _required("product_id", pa.int64()),
        _required("snapshot_timestamp", UTC_TIMESTAMP),
        _required("current_price", MONEY),
        _required("price_bucket", pa.int16()),
        _required("popularity_weight", pa.float64()),
        _required("is_active", pa.bool_()),
        _required("change_reason", pa.string()),
        _optional("campaign_id", pa.string()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("snapshot_date", pa.date32()),
    ]),
    "sessions": pa.schema([
        _required("session_id", pa.string()),
        _required("user_id", pa.int64()),
        _required("session_start_ts", UTC_TIMESTAMP),
        _required("session_end_ts", UTC_TIMESTAMP),
        _required("entry_source", pa.string()),
        _required("session_end_reason", pa.string()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("updated_ts", UTC_TIMESTAMP),
    ]),
    "recommendation_requests": pa.schema([
        _required("request_id", pa.string()),
        _required("user_id", pa.int64()),
        _required("session_id", pa.string()),
        _required("request_timestamp", UTC_TIMESTAMP),
        _required("surface", pa.string()),
        _optional("context_product_id", pa.int64()),
        _optional("context_category_id", pa.int64()),
        _required("device_type", pa.string()),
        _optional("campaign_id", pa.string()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("request_date", pa.date32()),
    ]),
    "recommendation_impressions": pa.schema([
        _required("impression_id", pa.string()),
        _required("request_id", pa.string()),
        _required("user_id", pa.int64()),
        _required("session_id", pa.string()),
        _required("impression_timestamp", UTC_TIMESTAMP),
        _required("candidate_product_id", pa.int64()),
        _required("rank_position", pa.int32()),
        _required("candidate_source", pa.string()),
        _required("surface", pa.string()),
        _required("retrieval_score", pa.float64()),
        _required("created_ts", UTC_TIMESTAMP),
    ]),
    "behavior_events": pa.schema([
        _required("event_id", pa.string()),
        _required("event_type", pa.string()),
        _required("event_timestamp", UTC_TIMESTAMP),
        _required("created_ts", UTC_TIMESTAMP),
        _required("ingestion_ts", UTC_TIMESTAMP),
        _required("user_id", pa.int64()),
        _required("session_id", pa.string()),
        _required("product_id", pa.int64()),
        _required("category_id", pa.int64()),
        _required("brand_id", pa.int64()),
        _optional("request_id", pa.string()),
        _optional("impression_id", pa.string()),
        _optional("order_id", pa.string()),
        _required("price", MONEY),
        _required("quantity", pa.int32()),
        _optional("page_context", pa.string()),
        _optional("rank_position", pa.int32()),
        _optional("device_type", pa.string()),
        _optional("campaign_id", pa.string()),
        _required("payload_hash", pa.string()),
        _required("event_date", pa.date32()),
        _required("schema_version", pa.int16()),
    ]),
    "orders": pa.schema([
        _required("order_id", pa.string()),
        _required("user_id", pa.int64()),
        _required("session_id", pa.string()),
        _required("order_timestamp", UTC_TIMESTAMP),
        _required("status", pa.string()),
        _required("gross_amount", MONEY),
        _required("discount_amount", MONEY),
        _required("net_amount", MONEY),
        _optional("coupon_code", pa.string()),
        _required("order_date", pa.date32()),
        _required("created_ts", UTC_TIMESTAMP),
        _required("updated_ts", UTC_TIMESTAMP),
    ]),
    "order_items": pa.schema([
        _required("order_item_id", pa.string()),
        _required("order_id", pa.string()),
        _required("product_id", pa.int64()),
        _required("quantity", pa.int32()),
        _required("unit_price", MONEY),
        _required("discount_amount", MONEY),
        _required("line_amount", MONEY),
        _required("created_ts", UTC_TIMESTAMP),
    ]),
}
"""Mapping of every persisted source table name to its explicit Arrow schema."""


PARTITION_SPECS: dict[str, tuple[str, str]] = {
    "product_snapshots": ("snapshot_date", "snapshot_date"),
    "recommendation_requests": ("request_date", "request_date"),
    "behavior_events": ("event_date", "event_date"),
    "orders": ("order_date", "order_date"),
    "order_items": ("created_date", "created_ts"),
    "sessions": ("session_date", "session_start_ts"),
    "recommendation_impressions": ("impression_date", "impression_timestamp"),
}
"""Mapping of dynamic table names to ``(directory_partition, source_attribute)``."""


def schema_for_table(table_name: str) -> pa.Schema:
    """Return the source schema for one known table or raise a clear contract error."""
    try:
        return SOURCE_SCHEMAS[table_name]
    except KeyError as error:
        raise ValueError(f"unknown source table schema: {table_name}") from error
