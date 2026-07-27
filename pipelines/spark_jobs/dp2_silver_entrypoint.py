"""Run the compact Bronze-to-Silver transformation and write its evidence report."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any

try:
    from pipelines.spark_jobs.build_silver_tables import (
        BRONZE_TABLES, SILVER_TABLES, bronze_delta_path, build_silver_tables,
        silver_delta_path, validate_silver_tables,
    )
except ModuleNotFoundError:
    from build_silver_tables import (  # type: ignore[no-redef]
        BRONZE_TABLES, SILVER_TABLES, bronze_delta_path, build_silver_tables,
        silver_delta_path, validate_silver_tables,
    )


def write_and_register_delta(spark: Any, dataframe: Any, table_name: str, path: str) -> None:
    """Overwrite one complete curated Silver Delta table and register its Hive location."""
    writer = dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if table_name == "stg_behavior_events":
        writer = writer.partitionBy("event_date")
    writer.save(path)
    spark.sql("CREATE DATABASE IF NOT EXISTS silver")
    spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{table_name} USING DELTA LOCATION '{path}'")


def write_report(report: dict[str, Any], report_root: str | Path, batch_id: str) -> Path:
    """Persist the generated Silver evidence report outside Delta data paths."""
    path = Path(report_root) / "dp2" / f"{batch_id}_silver.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return path


def _aggregate_signature(frame: Any) -> dict[str, int]:
    """Return a small deterministic reconciliation signature for one proof result."""
    from pyspark.sql import functions as F

    row = frame.agg(
        F.count("*").alias("product_groups"),
        F.coalesce(F.sum("event_count"), F.lit(0)).cast("long").alias("event_total"),
        F.coalesce(F.max("event_count"), F.lit(0)).cast("long").alias("max_product_events"),
        F.coalesce(F.sum(F.col("product_id") * F.col("event_count")), F.lit(0)).cast("long").alias("weighted_product_total"),
    ).first()
    return {name: int(value) for name, value in row.asDict().items()}


def run_aqe_proof(spark: Any, events: Any, products: Any, pause_for_ui_seconds: int = 0) -> dict[str, Any]:
    """Measure one Bronze join/aggregation with AQE skew handling off and on.

    The input is Bronze ``raw_behavior_events`` and ``raw_products``, before
    Silver is built or cached. Broadcast is disabled only inside the proof so
    Spark must expose the join/shuffle plan; normal Silver quality joins continue
    to broadcast small lookups. Settings are restored before Silver transforms.
    """
    from pyspark.sql import functions as F

    setting_names = (
        "spark.sql.adaptive.enabled",
        "spark.sql.adaptive.coalescePartitions.enabled",
        "spark.sql.adaptive.skewJoin.enabled",
        "spark.sql.autoBroadcastJoinThreshold",
    )
    previous = {name: spark.conf.get(name) for name in setting_names}
    product_keys = products.select("product_id")

    def execute(label: str, enabled: bool) -> dict[str, Any]:
        """Run the identical join/aggregate once under one AQE setting."""
        spark.conf.set("spark.sql.adaptive.enabled", str(enabled).lower())
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", str(enabled).lower())
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(enabled).lower())
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        started_at = time.perf_counter()
        output = events.join(product_keys, "product_id", "inner").groupBy("product_id").agg(
            F.count("event_id").alias("event_count")
        )
        signature = _aggregate_signature(output)
        runtime_seconds = round(time.perf_counter() - started_at, 6)
        result = {
            "label": label,
            "runtime_seconds": runtime_seconds,
            "signature": signature,
            "aqe_enabled": enabled,
            "aqe_skew_join_enabled": enabled,
            "broadcast_disabled_for_proof": True,
        }
        print(f"[aqe-proof] {label}: {result['runtime_seconds']:.3f}s; {result['signature']}")
        if pause_for_ui_seconds:
            print(f"[aqe-proof] pause {pause_for_ui_seconds}s for Spark UI: {label}")
            time.sleep(pause_for_ui_seconds)
        return result

    try:
        before = execute("before_aqe_off", False)
        after = execute("after_aqe_on", True)
    finally:
        for name, value in previous.items():
            spark.conf.set(name, value)
    if before["signature"] != after["signature"]:
        raise ValueError("AQE proof changed the product aggregation output")
    return {
        "workload": "Bronze raw_behavior_events join raw product keys then group by product_id",
        "before": before,
        "after": after,
        "output_reconciliation_passed": True,
        "interpretation": (
            "AQE skew-join handling applies to skewed join partitions. "
            "At laptop scale it may not cross Spark's skew threshold, so no speedup is promised."
        ),
    }


def profile_high_cardinality(spark: Any, events: Any) -> dict[str, Any]:
    """Profile exact and approximate distinct event IDs on the Bronze input.

    This does not replace deterministic event-id deduplication. It shows
    the cost/accuracy trade-off when a pipeline only needs a cardinality metric,
    while the transformation itself keeps Spark's normal hash partitioning for the many evenly
    distributed event IDs.
    """
    from pyspark.sql import functions as F

    started_at = time.perf_counter()
    exact_count = int(events.agg(F.countDistinct("event_id").alias("value")).first()["value"])
    exact_runtime = round(time.perf_counter() - started_at, 6)
    started_at = time.perf_counter()
    approximate_count = int(events.agg(F.approx_count_distinct("event_id", 0.05).alias("value")).first()["value"])
    approximate_runtime = round(time.perf_counter() - started_at, 6)
    relative_error = abs(approximate_count - exact_count) / max(exact_count, 1)
    return {
        "key": "event_id",
        "input_rows": int(events.count()),
        "exact_distinct": {"value": exact_count, "runtime_seconds": exact_runtime},
        "approx_distinct": {
            "value": approximate_count,
            "runtime_seconds": approximate_runtime,
            "relative_error": round(relative_error, 6),
            "relative_standard_deviation": 0.05,
        },
        "interpretation": (
            "Approximate distinct is an optional profiling estimator, not a replacement for "
            "the exact event_id key used by Silver deduplication."
        ),
    }


def run_silver(
    lakehouse_bucket: str,
    bronze_prefix: str,
    silver_prefix: str,
    pipeline_run_id: str,
    optimization_proof: bool = False,
    pause_for_ui_seconds: int = 0,
) -> dict[str, Any]:
    """Read Bronze, build compact Silver with AQE, validate, and register outputs.

    AQE is deliberately enabled on the actual transformation path rather than only in a
    benchmark.  It can coalesce small post-shuffle partitions and handle a
    future skewed join without changing Silver business semantics.
    """
    from pyspark.sql import SparkSession

    started_at = time.perf_counter()
    created_ts = datetime.now(timezone.utc)
    spark = (
        SparkSession.builder.appName("dp2-curated-silver")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "16777216")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    cached: list[Any] = []
    try:
        raw = {name: spark.read.format("delta").load(bronze_delta_path(lakehouse_bucket, bronze_prefix, name)) for name in BRONZE_TABLES}
        proof = (
            {
                "skew_aqe": run_aqe_proof(spark, raw["behavior_events"], raw["products"], pause_for_ui_seconds),
                "high_cardinality": profile_high_cardinality(spark, raw["behavior_events"]),
            }
            if optimization_proof else None
        )
        outputs, event_metrics = build_silver_tables(raw, pipeline_run_id, created_ts)
        cached = [frame.cache() for frame in outputs.values()]
        validation = validate_silver_tables(outputs, event_metrics)
        for name, frame in outputs.items():
            write_and_register_delta(spark, frame, name, silver_delta_path(lakehouse_bucket, silver_prefix, name))
        return {
            "pipeline_stage": "curated_silver",
            "mode": "curated_silver",
            "engine": "spark",
            "spark_version": spark.version,
            "spark_optimization": {
                "aqe_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
                "aqe_coalesce_enabled": spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled"),
                "aqe_skew_join_enabled": spark.conf.get("spark.sql.adaptive.skewJoin.enabled"),
            },
            "pipeline_run_id": pipeline_run_id,
            "input_paths": {name: bronze_delta_path(lakehouse_bucket, bronze_prefix, name) for name in BRONZE_TABLES},
            "output_paths": {name: silver_delta_path(lakehouse_bucket, silver_prefix, name) for name in SILVER_TABLES},
            "row_counts": {name: frame.count() for name, frame in outputs.items()},
            "validation": validation,
            "optimization_proof": proof,
            "total_runtime_seconds": round(time.perf_counter() - started_at, 6),
            "created_at_utc": created_ts.isoformat(),
        }
    finally:
        for frame in cached:
            frame.unpersist()
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line interface for the compact curated Silver run."""
    parser = argparse.ArgumentParser(description="Curated Bronze-to-Silver transformation.")
    parser.add_argument("--lakehouse-bucket", default="lakehouse")
    parser.add_argument("--bronze-prefix", default="bronze")
    parser.add_argument("--silver-prefix", default="silver")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--pipeline-run-id", default=None)
    parser.add_argument("--optimization-proof", action="store_true")
    parser.add_argument("--pause-for-ui-seconds", type=int, default=0)
    parser.add_argument("--report-root", type=Path, default=Path("/opt/reports"))
    return parser


def main() -> None:
    """Run one reproducible compact Silver build and print its report location."""
    arguments = build_parser().parse_args()
    if arguments.pause_for_ui_seconds < 0:
        raise ValueError("--pause-for-ui-seconds must be non-negative")
    report = run_silver(
        arguments.lakehouse_bucket, arguments.bronze_prefix, arguments.silver_prefix,
        arguments.pipeline_run_id or f"dp2-{arguments.batch_id}", arguments.optimization_proof,
        arguments.pause_for_ui_seconds,
    )
    report_path = write_report(report, arguments.report_root, arguments.batch_id)
    print(f"stg_behavior_events={report['row_counts']['stg_behavior_events']}")
    print(f"report={report_path}")


if __name__ == "__main__":
    main()
