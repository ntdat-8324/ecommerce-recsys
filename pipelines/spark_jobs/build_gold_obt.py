"""Pure Spark transformations for the Gold product-discovery funnel OBT.

The OBT intentionally has a daily aggregate grain.  It is an analytical view of
recommendation exposure and conversion, not a point-in-time feature table for a
model. Offline features are derived from timestamp-level Curated Silver data.
"""

from __future__ import annotations

from typing import Any


GOLD_TABLES = ("obt_product_discovery_funnel",)
"""The compact Gold contract used for product-discovery funnel analytics."""


def gold_delta_path(lakehouse_bucket: str, gold_prefix: str, table_name: str) -> str:
    """Return a checked direct Delta path for one approved Gold OBT."""
    if table_name not in GOLD_TABLES:
        raise ValueError(f"unknown Gold output table: {table_name}")
    return f"s3a://{lakehouse_bucket}/{gold_prefix}/{table_name}"


def build_product_discovery_funnel(
    impressions: Any,
    behavior_events: Any,
    order_items: Any,
    pipeline_run_id: str,
) -> tuple[Any, dict[str, int]]:
    """Aggregate impression-attributed funnel and paid order outcomes by product/day/surface.

    An impression is the denominator.  A behavior row is attributed only when
    its ``impression_id``, user, and product agree with that denominator.  A
    purchase is attributed to revenue only when its order/product/user also
    resolves to one order-item fact.  These joins make the generator's causal
    funnel links visible without inventing a recommendation model.
    """
    from pyspark.sql import functions as F

    impression_columns = impressions.select(
        "impression_id", "user_id", "candidate_product_id", "surface",
        F.to_date("impression_timestamp").alias("funnel_date"),
    )
    funnel_events = behavior_events.filter(
        F.col("impression_id").isNotNull() & F.col("event_type").isin("view", "add_to_cart", "purchase")
    ).select("event_id", "event_type", "impression_id", "user_id", "product_id", "order_id")
    # Aliases keep the event and impression business keys explicit during
    # attribution validation; same-name joins would otherwise hide a mismatch.
    event_with_keys = funnel_events.alias("event").join(
        impression_columns.alias("impression"), F.col("event.impression_id") == F.col("impression.impression_id"), "left"
    ).select(
        F.col("event.event_id"), F.col("event.event_type"), F.col("event.impression_id"),
        F.col("event.user_id").alias("event_user_id"), F.col("event.product_id").alias("event_product_id"),
        F.col("event.order_id"), F.col("impression.user_id").alias("impression_user_id"),
        F.col("impression.candidate_product_id"), F.col("impression.surface"), F.col("impression.funnel_date"),
    )
    unmatched_event_impressions = event_with_keys.filter(F.col("candidate_product_id").isNull()).count()
    mismatched_event_relations = event_with_keys.filter(
        F.col("candidate_product_id").isNotNull()
        & ((F.col("event_user_id") != F.col("impression_user_id")) | (F.col("event_product_id") != F.col("candidate_product_id")))
    ).count()
    if unmatched_event_impressions or mismatched_event_relations:
        raise ValueError(
            "Gold attribution validation failed: "
            f"unmatched_event_impressions={unmatched_event_impressions}, "
            f"mismatched_event_relations={mismatched_event_relations}"
        )

    valid_events = event_with_keys.filter(F.col("candidate_product_id").isNotNull()).select(
        "event_id", "event_type", "impression_id", "event_user_id", "event_product_id", "order_id", "surface", "funnel_date"
    )
    paid_items = order_items.filter(F.col("order_status") == "PAID").select(
        "order_id", F.col("user_id").alias("order_user_id"), F.col("product_id").alias("order_product_id"),
        "order_item_id", "quantity", "line_amount",
    )
    purchases = valid_events.filter(F.col("event_type") == "purchase").alias("event").join(
        paid_items.alias("item"),
        (F.col("event.order_id") == F.col("item.order_id"))
        & (F.col("event.event_user_id") == F.col("item.order_user_id"))
        & (F.col("event.event_product_id") == F.col("item.order_product_id")),
        "left",
    ).select(
        F.col("event.impression_id"), F.col("item.order_item_id"), F.col("item.quantity"), F.col("item.line_amount"),
    )
    unmatched_purchase_items = purchases.filter(F.col("order_item_id").isNull()).count()
    if unmatched_purchase_items:
        raise ValueError(f"Gold purchase attribution failed: unmatched_purchase_items={unmatched_purchase_items}")

    event_rollup = valid_events.groupBy("impression_id", "event_product_id", "funnel_date", "surface").agg(
        F.max(F.when(F.col("event_type") == "view", F.lit(1)).otherwise(F.lit(0))).alias("view_count"),
        F.max(F.when(F.col("event_type") == "add_to_cart", F.lit(1)).otherwise(F.lit(0))).alias("add_to_cart_count"),
        F.max(F.when(F.col("event_type") == "purchase", F.lit(1)).otherwise(F.lit(0))).alias("purchase_count"),
    )
    purchase_rollup = purchases.groupBy("impression_id").agg(
        F.count("order_item_id").alias("attributed_order_item_count"),
        F.coalesce(F.sum("quantity"), F.lit(0)).cast("long").alias("attributed_unit_count"),
        F.coalesce(F.sum("line_amount"), F.lit(0)).cast("decimal(18,2)").alias("attributed_revenue"),
    )
    per_impression = impression_columns.alias("impression").join(
        event_rollup.alias("event"),
        (F.col("impression.impression_id") == F.col("event.impression_id"))
        & (F.col("impression.candidate_product_id") == F.col("event.event_product_id")),
        "left",
    ).join(
        purchase_rollup.alias("purchase"), F.col("impression.impression_id") == F.col("purchase.impression_id"), "left"
    ).select(
        F.col("impression.candidate_product_id").alias("product_id"), F.col("impression.funnel_date"), F.col("impression.surface"),
        F.lit(1).alias("impression_count"), F.coalesce(F.col("event.view_count"), F.lit(0)).alias("view_count"),
        F.coalesce(F.col("event.add_to_cart_count"), F.lit(0)).alias("add_to_cart_count"),
        F.coalesce(F.col("event.purchase_count"), F.lit(0)).alias("purchase_count"),
        F.coalesce(F.col("purchase.attributed_order_item_count"), F.lit(0)).alias("attributed_order_item_count"),
        F.coalesce(F.col("purchase.attributed_unit_count"), F.lit(0)).alias("attributed_unit_count"),
        F.coalesce(F.col("purchase.attributed_revenue"), F.lit(0)).cast("decimal(18,2)").alias("attributed_revenue"),
    )
    obt = per_impression.groupBy("product_id", "funnel_date", "surface").agg(
        F.sum("impression_count").cast("long").alias("impression_count"),
        F.sum("view_count").cast("long").alias("view_count"),
        F.sum("add_to_cart_count").cast("long").alias("add_to_cart_count"),
        F.sum("purchase_count").cast("long").alias("purchase_count"),
        F.sum("attributed_order_item_count").cast("long").alias("attributed_order_item_count"),
        F.sum("attributed_unit_count").cast("long").alias("attributed_unit_count"),
        F.sum("attributed_revenue").cast("decimal(18,2)").alias("attributed_revenue"),
    ).withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    return obt, {
        "source_impressions": impression_columns.count(),
        "attributed_funnel_events": valid_events.count(),
        "unmatched_event_impressions": unmatched_event_impressions,
        "mismatched_event_relations": mismatched_event_relations,
        "unmatched_purchase_items": unmatched_purchase_items,
    }


def validate_product_discovery_funnel(obt: Any, metrics: dict[str, int]) -> dict[str, int | bool | float]:
    """Enforce attribution, denominator reconciliation, and funnel monotonicity."""
    from pyspark.sql import functions as F

    funnel_integrity_gap_rows = obt.filter(
        (F.col("impression_count") < F.col("view_count"))
        | (F.col("view_count") < F.col("add_to_cart_count"))
        | (F.col("add_to_cart_count") < F.col("purchase_count"))
        | (F.col("purchase_count") < F.col("attributed_order_item_count"))
        | (F.col("attributed_order_item_count") < F.col("attributed_unit_count"))
        | (F.col("attributed_revenue") < F.lit(0)),
    ).count()
    totals = obt.agg(
        F.coalesce(F.sum("impression_count"), F.lit(0)).alias("output_impressions"),
        F.coalesce(F.sum("view_count"), F.lit(0)).alias("output_views"),
        F.coalesce(F.sum("add_to_cart_count"), F.lit(0)).alias("output_add_to_carts"),
        F.coalesce(F.sum("purchase_count"), F.lit(0)).alias("output_purchases"),
        F.coalesce(F.sum("attributed_order_item_count"), F.lit(0)).alias("output_order_items"),
        F.coalesce(F.sum("attributed_revenue"), F.lit(0)).cast("double").alias("output_attributed_revenue"),
    ).first()
    output_impressions = totals["output_impressions"]
    if funnel_integrity_gap_rows or output_impressions != metrics["source_impressions"]:
        raise ValueError(
            "Gold OBT validation failed: "
            f"funnel_integrity_gap_rows={funnel_integrity_gap_rows}, "
            f"source_impressions={metrics['source_impressions']}, output_impressions={output_impressions}"
        )
    return {
        "passed": True,
        **metrics,
        "funnel_monotonic_passed": funnel_integrity_gap_rows == 0,
        "funnel_integrity_gap_rows": funnel_integrity_gap_rows,
        **totals.asDict(),
    }
