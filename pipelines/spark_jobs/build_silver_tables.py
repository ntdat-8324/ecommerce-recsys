"""Pure Spark transformations for the compact curated Silver layer.

The module follows the deliberately simple RecSys duplicate policy: for one
``event_id`` keep the newest ingestion and retain earlier copies as rejected
evidence.  Generator-side payload hashes still document exact versus conflicting
duplicates, while Silver uses one deterministic latest-ingestion rule.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any


BRONZE_TABLES = (
    "users", "user_preferences", "products", "product_snapshots", "sessions",
    "recommendation_requests", "recommendation_impressions", "behavior_events",
    "orders", "order_items",
)
SILVER_TABLES = (
    "stg_behavior_events",
    "stg_quarantine_events",
    "stg_recommendation_requests",
    "stg_recommendation_impressions",
    "fact_order_item",
    "dim_product",
    "stg_users",
    "stg_user_preferences",
)
def bronze_delta_path(lakehouse_bucket: str, bronze_prefix: str, table_name: str) -> str:
    """Return a checked direct Delta path for one Bronze source table."""
    if table_name not in BRONZE_TABLES:
        raise ValueError(f"unknown Bronze source table: {table_name}")
    return f"s3a://{lakehouse_bucket}/{bronze_prefix}/raw_{table_name}"


def silver_delta_path(lakehouse_bucket: str, silver_prefix: str, table_name: str) -> str:
    """Return a checked direct Delta path for one compact Silver output table."""
    if table_name not in SILVER_TABLES:
        raise ValueError(f"unknown Silver output table: {table_name}")
    return f"s3a://{lakehouse_bucket}/{silver_prefix}/{table_name}"


def _ensure_column(frame: Any, column: str, expression: Any) -> Any:
    """Add a compatible nullable/default column only when an old schema lacks it."""
    return frame if column in frame.columns else frame.withColumn(column, expression)


def _canonical_behavior_events(events: Any, pipeline_run_id: str, created_ts: datetime) -> Any:
    """Normalize event versions into one explicit contract before deduplication."""
    from pyspark.sql import functions as F

    invalid_versions = events.filter(~F.col("schema_version").isin(1, 2)).count()
    invalid_v1_rollout = events.filter(
        (F.col("schema_version") == 1)
        & (F.col("device_type").isNotNull() | F.col("campaign_id").isNotNull())
    ).count()
    if invalid_versions or invalid_v1_rollout:
        raise ValueError(
            f"event schema contract failed: invalid_versions={invalid_versions}, "
            f"invalid_v1_rollout={invalid_v1_rollout}"
        )
    selected = events.select(
        F.col("event_id").cast("string"), F.col("event_type").cast("string"),
        F.col("event_timestamp").cast("timestamp"), F.col("created_ts").cast("timestamp"),
        F.col("ingestion_ts").cast("timestamp"), F.col("user_id").cast("long"),
        F.col("session_id").cast("string"), F.col("product_id").cast("long"),
        F.col("category_id").cast("long"), F.col("brand_id").cast("long"),
        F.col("request_id").cast("string"), F.col("impression_id").cast("string"),
        F.col("order_id").cast("string"), F.col("price").cast("decimal(12,2)"),
        F.col("quantity").cast("int"), F.col("page_context").cast("string"),
        F.col("rank_position").cast("int"),
        F.when(F.col("schema_version") == 1, F.lit(None).cast("string")).otherwise(F.col("device_type")).alias("device_type"),
        F.when(F.col("schema_version") == 1, F.lit(None).cast("string")).otherwise(F.col("campaign_id")).alias("campaign_id"),
        F.col("payload_hash").cast("string"), F.col("event_date").cast("date"),
        F.col("schema_version").cast("smallint"), F.col("source_run_id"), F.col("source_file"),
        F.col("ingest_ts").cast("timestamp"), F.col("batch_id"),
    )
    return selected.withColumn("pipeline_run_id", F.lit(pipeline_run_id)).withColumn(
        "canonicalized_ts", F.lit(created_ts).cast("timestamp")
    )


def _clean_behavior_events(events: Any, sessions: Any, products: Any, pipeline_run_id: str, created_ts: datetime) -> tuple[Any, Any, dict[str, int]]:
    """Keep newest duplicate event and reject prior copies or broken relations.

    The deterministic latest-ingestion rule is intentionally compact for this
    mini coursework.  ``payload_hash`` remains in the raw contract/report as
    evidence that some rejected duplicates carried a conflicting payload.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    canonical = _canonical_behavior_events(events, pipeline_run_id, created_ts)
    rank = Window.partitionBy("event_id").orderBy(
        F.col("ingestion_ts").desc_nulls_last(), F.col("ingest_ts").desc_nulls_last(), F.col("payload_hash").desc()
    )
    ranked = canonical.withColumn("_rank", F.row_number().over(rank))
    deduplicated = ranked.filter(F.col("_rank") == 1).drop("_rank")
    duplicate_rejects = ranked.filter(F.col("_rank") > 1).drop("_rank").withColumn(
        "quality_reason", F.lit("duplicate_event_id")
    ).withColumn("rejected_ts", F.col("canonicalized_ts"))
    # Both are small reference lookups in the local historical run.  Broadcasting
    # them keeps the large behavior-event fact on its existing partitions rather
    # than creating two avoidable shuffle joins.  The transform remains correct
    # without the hint; revisit this choice if either lookup becomes large.
    session_lookup = F.broadcast(sessions.select(
        F.col("session_id").alias("_session_id"), F.col("user_id").alias("_session_user_id"),
        F.col("session_start_ts").alias("_session_start_ts"), F.col("session_end_ts").alias("_session_end_ts"),
    ))
    product_lookup = F.broadcast(products.select(F.col("product_id").alias("_product_id")))
    checked = deduplicated.join(session_lookup, deduplicated.session_id == session_lookup._session_id, "left").join(
        product_lookup, deduplicated.product_id == product_lookup._product_id, "left"
    ).withColumn(
        "quality_reason",
        F.when(F.col("_session_id").isNull(), F.lit("missing_session"))
        .when(F.col("_product_id").isNull(), F.lit("missing_product"))
        .when(F.col("user_id") != F.col("_session_user_id"), F.lit("session_user_mismatch"))
        .when((F.col("event_timestamp") < F.col("_session_start_ts")) | (F.col("event_timestamp") > F.col("_session_end_ts")), F.lit("timestamp_outside_session")),
    )
    event_columns = canonical.columns
    clean = checked.filter(F.col("quality_reason").isNull()).select(*event_columns)
    relationship_rejects = checked.filter(F.col("quality_reason").isNotNull()).select(
        *[F.col(column) for column in event_columns], "quality_reason"
    ).withColumn("rejected_ts", F.col("canonicalized_ts"))
    rejects = duplicate_rejects.select(*event_columns, "quality_reason", "rejected_ts").unionByName(relationship_rejects)
    source_rows = canonical.count()
    accepted_rows, rejected_rows = clean.count(), rejects.count()
    duplicate_rows_rejected = duplicate_rejects.count()
    residual_duplicates = clean.groupBy("event_id").count().filter(F.col("count") > 1).count()
    if source_rows != accepted_rows + rejected_rows or residual_duplicates:
        raise ValueError("behavior event reconciliation failed")
    return clean, rejects, {
        "behavior_source_rows": source_rows,
        "behavior_clean_rows": accepted_rows,
        "behavior_rejected_rows": rejected_rows,
        "behavior_duplicate_rows_rejected": duplicate_rows_rejected,
        "behavior_residual_duplicate_ids": residual_duplicates,
    }


def _build_product_scd(products: Any, snapshots: Any, pipeline_run_id: str, created_ts: datetime) -> Any:
    """Prepare effective-dated product history from baseline product and snapshot rows."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    baseline = products.select(
        "product_id", "product_name", "category_id", "category_name", "brand_id", "brand_name",
        F.col("created_ts").alias("valid_from_ts"), F.col("base_price").alias("current_price"),
        "price_bucket", "popularity_weight", "is_active", F.lit(0).alias("_priority"),
    )
    attributes = products.select("product_id", "product_name", "category_id", "category_name", "brand_id", "brand_name")
    changes = snapshots.join(attributes, "product_id").select(
        "product_id", "product_name", "category_id", "category_name", "brand_id", "brand_name",
        F.col("snapshot_timestamp").alias("valid_from_ts"), "current_price", "price_bucket", "popularity_weight", "is_active",
        F.lit(1).alias("_priority"),
    )
    same_time = Window.partitionBy("product_id", "valid_from_ts").orderBy(F.col("_priority").desc())
    history = Window.partitionBy("product_id").orderBy("valid_from_ts")
    return baseline.unionByName(changes).withColumn("_rank", F.row_number().over(same_time)).filter(F.col("_rank") == 1).drop(
        "_rank", "_priority"
    ).withColumn("valid_to_ts", F.lead("valid_from_ts").over(history)).withColumn(
        "is_current", F.col("valid_to_ts").isNull()
    ).withColumn("pipeline_run_id", F.lit(pipeline_run_id)).withColumn("silver_created_ts", F.lit(created_ts).cast("timestamp"))


def _build_order_item_fact(orders: Any, items: Any, pipeline_run_id: str, created_ts: datetime) -> Any:
    """Join order header fields onto each product-line order fact without double counting headers."""
    from pyspark.sql import functions as F

    headers = orders.select(
        "order_id", "user_id", "session_id", "order_timestamp", "status", "gross_amount",
        F.col("discount_amount").alias("order_discount_amount"), "net_amount", "coupon_code", "order_date",
    )
    return items.alias("item").join(headers.alias("order"), "order_id", "left").select(
        "order_item_id", "order_id", F.col("order.user_id").alias("user_id"), F.col("order.session_id").alias("session_id"),
        F.col("item.product_id").alias("product_id"), F.col("order.order_timestamp").alias("order_timestamp"),
        F.col("order.status").alias("order_status"), F.col("order.order_date").alias("order_date"),
        "quantity", "unit_price", F.col("item.discount_amount").alias("line_discount_amount"), "line_amount",
        F.col("order.gross_amount").alias("order_gross_amount"), F.col("order.order_discount_amount"),
        F.col("order.net_amount").alias("order_net_amount"), F.col("order.coupon_code"),
        F.col("item.source_run_id"), F.col("item.source_file"), F.col("item.ingest_ts"),
        F.lit(pipeline_run_id).alias("pipeline_run_id"), F.lit(created_ts).cast("timestamp").alias("silver_created_ts"),
    )


def build_silver_tables(raw: dict[str, Any], pipeline_run_id: str, created_ts: datetime) -> tuple[dict[str, Any], dict[str, int]]:
    """Build the compact eight-table Silver layer from the complete Bronze source contract."""
    from pyspark.sql import functions as F

    events, rejects, event_metrics = _clean_behavior_events(
        raw["behavior_events"], raw["sessions"], raw["products"], pipeline_run_id, created_ts
    )
    requests = _ensure_column(raw["recommendation_requests"], "request_context", F.lit("{}")).withColumn(
        "request_timestamp", F.to_timestamp("request_timestamp")
    ).withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    impressions = raw["recommendation_impressions"].withColumn(
        "impression_timestamp", F.to_timestamp("impression_timestamp")
    ).dropDuplicates(["impression_id"]).withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    outputs = {
        "stg_behavior_events": events,
        "stg_quarantine_events": rejects,
        "stg_recommendation_requests": requests,
        "stg_recommendation_impressions": impressions,
        "fact_order_item": _build_order_item_fact(raw["orders"], raw["order_items"], pipeline_run_id, created_ts),
        "dim_product": _build_product_scd(raw["products"], raw["product_snapshots"], pipeline_run_id, created_ts),
        "stg_users": raw["users"].withColumn("pipeline_run_id", F.lit(pipeline_run_id)),
        "stg_user_preferences": raw["user_preferences"].withColumn("pipeline_run_id", F.lit(pipeline_run_id)),
    }
    return outputs, event_metrics


def validate_silver_tables(outputs: dict[str, Any], event_metrics: dict[str, int]) -> dict[str, int | bool]:
    """Check the few Silver invariants needed before Gold consumes curated tables."""
    from pyspark.sql import functions as F

    duplicate_impressions = outputs["stg_recommendation_impressions"].groupBy("impression_id").count().filter(F.col("count") > 1).count()
    missing_order_headers = outputs["fact_order_item"].filter(F.col("order_timestamp").isNull()).count()
    duplicate_order_items = outputs["fact_order_item"].groupBy("order_item_id").count().filter(F.col("count") > 1).count()
    product_current_violations = outputs["dim_product"].groupBy("product_id").agg(F.sum(F.col("is_current").cast("int")).alias("current_count")).filter(
        F.col("current_count") != 1
    ).count()
    invalid_product_ranges = outputs["dim_product"].filter(
        F.col("valid_to_ts").isNotNull() & (F.col("valid_to_ts") <= F.col("valid_from_ts"))
    ).count()
    checks = (duplicate_impressions, missing_order_headers, duplicate_order_items, product_current_violations, invalid_product_ranges)
    if any(checks):
        raise ValueError(
            f"Silver validation failed: duplicate_impressions={duplicate_impressions}, "
            f"missing_order_headers={missing_order_headers}, duplicate_order_items={duplicate_order_items}, "
            f"product_current_violations={product_current_violations}, invalid_product_ranges={invalid_product_ranges}"
        )
    return {"passed": True, **event_metrics, "duplicate_impressions": duplicate_impressions, "missing_order_headers": missing_order_headers,
            "duplicate_order_items": duplicate_order_items, "product_current_violations": product_current_violations,
            "invalid_product_ranges": invalid_product_ranges}
