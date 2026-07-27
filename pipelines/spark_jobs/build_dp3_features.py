"""Pure Spark transformations for compact offline recommendation features.

The job consumes only curated Silver data. It produces three point-in-time feature
families and one impression-conversion label table; it deliberately does not
train a model or build a serving feature store in the mini coursework.
"""

from __future__ import annotations

from typing import Any


FEATURE_TABLES = (
    "feat_user_behavior_sequence",
    "feat_user_engagement",
    "feat_product_discovery",
    "label_impression_conversion",
)
"""Approved Gold feature and label outputs for this project."""


def feature_delta_path(lakehouse_bucket: str, gold_prefix: str, table_name: str) -> str:
    """Return the direct Gold Delta path for one checked feature or label output."""
    if table_name not in FEATURE_TABLES:
        raise ValueError(f"unknown feature table: {table_name}")
    return f"s3a://{lakehouse_bucket}/{gold_prefix}/{table_name}"


def _events_with_timestamp(events: Any) -> Any:
    """Select the event fields shared by all feature transforms with typed timestamps."""
    from pyspark.sql import functions as F

    return events.select(
        "event_id", "user_id", "product_id", "category_id", "brand_id", "event_type",
        F.to_timestamp("event_timestamp").alias("event_timestamp"),
    ).withColumn("_event_seconds", F.col("event_timestamp").cast("long"))


def build_user_behavior_sequence(events: Any, pipeline_run_id: str, max_history_length: int = 50) -> Any:
    """Build a bounded ordered behavior history for every user-event snapshot.

    Each row is a snapshot *after* its anchor event has happened.  A later
    point-in-time join may select only snapshots whose ``feature_timestamp`` is
    no later than the prediction timestamp, preventing future-event leakage.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    source = _events_with_timestamp(events)
    history_window = Window.partitionBy("user_id").orderBy("event_timestamp", "event_id").rowsBetween(
        -max_history_length + 1, 0
    )
    ordered_history = F.sort_array(F.collect_list(F.struct(
        "event_timestamp", "event_id", "product_id", "event_type", "category_id", "brand_id"
    )).over(history_window))
    return source.withColumn("_history", ordered_history).select(
        "user_id", F.col("event_id").alias("feature_event_id"),
        F.col("event_timestamp").alias("feature_timestamp"), "event_timestamp",
        F.expr("transform(_history, x -> x.product_id)").alias("history_product_ids"),
        F.expr("transform(_history, x -> x.event_type)").alias("history_event_types"),
        F.expr("transform(_history, x -> x.category_id)").alias("history_category_ids"),
        F.expr("transform(_history, x -> x.brand_id)").alias("history_brand_ids"),
        F.size("_history").alias("history_length"), F.lit(max_history_length).alias("max_history_length"),
        F.current_timestamp().alias("created_ts"), F.lit("user_behavior_sequence_v1").alias("feature_version"),
        F.lit(pipeline_run_id).alias("pipeline_run_id"),
    )


def build_user_engagement(events: Any, pipeline_run_id: str) -> Any:
    """Build rolling user engagement aggregates at every canonical event time."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    source = _events_with_timestamp(events)
    by_user = Window.partitionBy("user_id").orderBy("_event_seconds")
    window_30m = by_user.rangeBetween(-30 * 60, 0)
    window_24h = by_user.rangeBetween(-24 * 60 * 60, 0)
    window_7d = by_user.rangeBetween(-7 * 24 * 60 * 60, 0)
    carts_7d = F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).over(window_7d)
    purchases_7d = F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).over(window_7d)
    return source.select(
        "user_id", F.col("event_id").alias("feature_event_id"),
        F.col("event_timestamp").alias("feature_timestamp"), "event_timestamp",
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).over(window_30m).alias("views_30m"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).over(window_30m).alias("carts_30m"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).over(window_24h).alias("purchases_24h"),
        F.size(F.array_distinct(F.collect_list("category_id").over(window_7d))).alias("distinct_categories_7d"),
        F.when(carts_7d > 0, purchases_7d / carts_7d).otherwise(F.lit(0.0)).cast("double").alias("cart_to_purchase_rate_7d"),
        F.current_timestamp().alias("created_ts"), F.lit("user_engagement_v1").alias("feature_version"),
        F.lit(pipeline_run_id).alias("pipeline_run_id"),
    )


def build_product_discovery(events: Any, product_scd: Any, pipeline_run_id: str) -> tuple[Any, int]:
    """Build rolling product signals enriched from the product SCD2 version in effect."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    source = _events_with_timestamp(events).alias("event")
    dimensions = product_scd.select(
        F.col("product_id").alias("dim_product_id"), F.col("category_id").alias("dim_category_id"),
        F.col("brand_id").alias("dim_brand_id"), "price_bucket", "is_active", "valid_from_ts", "valid_to_ts",
    ).alias("dim")
    effective = source.join(
        dimensions,
        (F.col("event.product_id") == F.col("dim.dim_product_id"))
        & (F.col("event.event_timestamp") >= F.col("dim.valid_from_ts"))
        & (F.col("dim.valid_to_ts").isNull() | (F.col("event.event_timestamp") < F.col("dim.valid_to_ts"))),
        "left",
    )
    unmatched_scd_rows = effective.filter(F.col("dim_product_id").isNull()).count()
    by_product = Window.partitionBy(F.col("event.product_id")).orderBy(F.col("event._event_seconds"))
    window_1h = by_product.rangeBetween(-60 * 60, 0)
    window_24h = by_product.rangeBetween(-24 * 60 * 60, 0)
    window_7d = by_product.rangeBetween(-7 * 24 * 60 * 60, 0)
    views_7d = F.sum(F.when(F.col("event.event_type") == "view", 1).otherwise(0)).over(window_7d)
    purchases_7d = F.sum(F.when(F.col("event.event_type") == "purchase", 1).otherwise(0)).over(window_7d)
    views_24h = F.sum(F.when(F.col("event.event_type") == "view", 1).otherwise(0)).over(window_24h)
    carts_24h = F.sum(F.when(F.col("event.event_type") == "add_to_cart", 1).otherwise(0)).over(window_24h)
    purchases_24h = F.sum(F.when(F.col("event.event_type") == "purchase", 1).otherwise(0)).over(window_24h)
    output = effective.select(
        F.col("event.product_id").alias("product_id"), F.col("event.event_id").alias("feature_event_id"),
        F.col("event.event_timestamp").alias("feature_timestamp"), F.col("event.event_timestamp").alias("event_timestamp"),
        F.coalesce(F.col("dim_category_id"), F.col("event.category_id")).alias("category_id"),
        F.coalesce(F.col("dim_brand_id"), F.col("event.brand_id")).alias("brand_id"), "price_bucket", "is_active",
        F.sum(F.when(F.col("event.event_type") == "view", 1).otherwise(0)).over(window_1h).alias("views_1h"),
        views_24h.alias("views_24h"), F.sum(F.when(F.col("event.event_type") == "add_to_cart", 1).otherwise(0)).over(window_1h).alias("carts_1h"),
        carts_24h.alias("carts_24h"), purchases_24h.alias("purchases_24h"), purchases_7d.alias("purchases_7d"),
        F.when(views_7d > 0, purchases_7d / views_7d).otherwise(F.lit(0.0)).cast("double").alias("conversion_rate_7d"),
        (views_24h + carts_24h * F.lit(3) + purchases_24h * F.lit(10)).cast("double").alias("popularity_score"),
        F.current_timestamp().alias("created_ts"), F.lit("product_discovery_v1").alias("feature_version"),
        F.lit(pipeline_run_id).alias("pipeline_run_id"),
    )
    return output, unmatched_scd_rows


def build_impression_conversion_labels(impressions: Any, events: Any, pipeline_run_id: str, label_window_hours: int = 24) -> Any:
    """Label every candidate impression from later same-user/product conversion events.

    A label is positive only for ``add_to_cart`` or ``purchase`` strictly after
    the impression and no later than its fixed label window.  This keeps the
    prediction boundary explicit and makes future training leakage auditable.
    """
    from pyspark.sql import functions as F

    candidates = impressions.select(
        "impression_id", "request_id", "user_id", F.col("candidate_product_id").alias("product_id"),
        "surface", "rank_position", F.to_timestamp("impression_timestamp").alias("prediction_timestamp"),
    ).withColumn("label_window_end", F.expr(f"prediction_timestamp + INTERVAL {int(label_window_hours)} HOURS"))
    positives = _events_with_timestamp(events).filter(F.col("event_type").isin("add_to_cart", "purchase")).select(
        F.col("user_id").alias("event_user_id"), F.col("product_id").alias("event_product_id"),
        F.col("event_type").alias("positive_event_type"), F.col("event_timestamp").alias("positive_event_timestamp"),
    )
    matched = candidates.alias("candidate").join(
        positives.alias("event"),
        (F.col("candidate.user_id") == F.col("event.event_user_id"))
        & (F.col("candidate.product_id") == F.col("event.event_product_id"))
        & (F.col("event.positive_event_timestamp") > F.col("candidate.prediction_timestamp"))
        & (F.col("event.positive_event_timestamp") <= F.col("candidate.label_window_end")),
        "left",
    )
    grouped = matched.groupBy(
        "impression_id", "request_id", "user_id", "product_id", "surface", "rank_position", "prediction_timestamp", "label_window_end"
    ).agg(
        F.min("positive_event_timestamp").alias("positive_event_timestamp"),
        F.min_by("positive_event_type", "positive_event_timestamp").alias("positive_event_type"),
    )
    return grouped.select(
        "impression_id", "request_id", "user_id", "product_id", "surface", "rank_position", "prediction_timestamp", "label_window_end",
        F.when(F.col("positive_event_timestamp").isNotNull(), F.lit(1)).otherwise(F.lit(0)).cast("tinyint").alias("conversion_label"),
        "positive_event_type", "positive_event_timestamp", F.current_timestamp().alias("created_ts"),
        F.lit("impression_conversion_v1").alias("label_version"), F.lit(pipeline_run_id).alias("pipeline_run_id"),
    )


def build_dp3_features(
    behavior_events: Any,
    impressions: Any,
    product_scd: Any,
    pipeline_run_id: str,
) -> tuple[dict[str, Any], dict[str, int]]:
    """Build all four bounded feature and label outputs from curated Silver inputs."""
    product_features, unmatched_scd_rows = build_product_discovery(behavior_events, product_scd, pipeline_run_id)
    outputs = {
        "feat_user_behavior_sequence": build_user_behavior_sequence(behavior_events, pipeline_run_id),
        "feat_user_engagement": build_user_engagement(behavior_events, pipeline_run_id),
        "feat_product_discovery": product_features,
        "label_impression_conversion": build_impression_conversion_labels(impressions, behavior_events, pipeline_run_id),
    }
    return outputs, {
        "source_behavior_events": behavior_events.count(),
        "source_impressions": impressions.count(),
        "product_feature_scd_unmatched_rows": unmatched_scd_rows,
    }


def validate_dp3_features(outputs: dict[str, Any], metrics: dict[str, int]) -> dict[str, int | bool]:
    """Validate feature keys, required time columns, SCD enrichment, and label causality."""
    from pyspark.sql import functions as F

    key_specs = {
        "feat_user_behavior_sequence": ["user_id", "feature_event_id"],
        "feat_user_engagement": ["user_id", "feature_event_id"],
        "feat_product_discovery": ["product_id", "feature_event_id"],
        "label_impression_conversion": ["impression_id"],
    }
    duplicate_key_rows = sum(
        frame.groupBy(*key_specs[name]).count().filter(F.col("count") > 1).count()
        for name, frame in outputs.items()
    )
    timestamp_null_rows = sum(
        frame.filter(F.col("created_ts").isNull() | (F.col("event_timestamp").isNull() if "event_timestamp" in frame.columns else F.col("prediction_timestamp").isNull())).count()
        for frame in outputs.values()
    )
    labels = outputs["label_impression_conversion"]
    invalid_labels = labels.filter(~F.col("conversion_label").isin(0, 1)).count()
    invalid_positive_windows = labels.filter(
        F.col("positive_event_timestamp").isNotNull()
        & ((F.col("positive_event_timestamp") <= F.col("prediction_timestamp")) | (F.col("positive_event_timestamp") > F.col("label_window_end")))
    ).count()
    output_labels = labels.count()
    checks = (metrics["product_feature_scd_unmatched_rows"], duplicate_key_rows, timestamp_null_rows, invalid_labels, invalid_positive_windows)
    if any(checks) or output_labels != metrics["source_impressions"]:
        raise ValueError(
            "feature validation failed: "
            f"product_feature_scd_unmatched_rows={metrics['product_feature_scd_unmatched_rows']}, "
            f"duplicate_key_rows={duplicate_key_rows}, timestamp_null_rows={timestamp_null_rows}, "
            f"invalid_labels={invalid_labels}, invalid_positive_windows={invalid_positive_windows}, "
            f"source_impressions={metrics['source_impressions']}, output_labels={output_labels}"
        )
    return {
        "passed": True,
        **metrics,
        "duplicate_key_rows": duplicate_key_rows,
        "timestamp_null_rows": timestamp_null_rows,
        "invalid_labels": invalid_labels,
        "invalid_positive_windows": invalid_positive_windows,
        "label_positive_rows": labels.filter(F.col("conversion_label") == 1).count(),
        "label_negative_rows": labels.filter(F.col("conversion_label") == 0).count(),
    }
