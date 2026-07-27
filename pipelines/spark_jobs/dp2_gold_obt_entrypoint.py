"""Build and register the small Gold OBT from Curated Silver Delta tables."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any

try:
    from pipelines.spark_jobs.build_gold_obt import (
        GOLD_TABLES, build_product_discovery_funnel, gold_delta_path, validate_product_discovery_funnel,
    )
    from pipelines.spark_jobs.build_silver_tables import silver_delta_path
except ModuleNotFoundError:
    from build_gold_obt import GOLD_TABLES, build_product_discovery_funnel, gold_delta_path, validate_product_discovery_funnel  # type: ignore[no-redef]
    from build_silver_tables import silver_delta_path  # type: ignore[no-redef]


def write_and_register_gold(spark: Any, dataframe: Any, table_name: str, path: str) -> None:
    """Overwrite one complete Gold Delta OBT and expose it through Hive Metastore."""
    dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("funnel_date").save(path)
    spark.sql("CREATE DATABASE IF NOT EXISTS gold")
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{table_name} USING DELTA LOCATION '{path}'")


def write_report(report: dict[str, Any], report_root: str | Path, batch_id: str) -> Path:
    """Persist a small reproducible Gold OBT evidence report outside lakehouse data."""
    path = Path(report_root) / "dp2" / f"{batch_id}_gold_obt.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return path


def run_gold_obt(lakehouse_bucket: str, silver_prefix: str, gold_prefix: str, pipeline_run_id: str) -> dict[str, Any]:
    """Read the required Curated Silver tables, create Gold OBT, validate, and register it."""
    from pyspark.sql import SparkSession

    started_at = time.perf_counter()
    spark = SparkSession.builder.appName("dp2-gold-product-discovery-funnel").getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    try:
        inputs = {
            "impressions": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "stg_recommendation_impressions")),
            "behavior_events": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "stg_behavior_events")),
            "order_items": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "fact_order_item")),
        }
        obt, metrics = build_product_discovery_funnel(**inputs, pipeline_run_id=pipeline_run_id)
        obt = obt.cache()
        validation = validate_product_discovery_funnel(obt, metrics)
        table_name = GOLD_TABLES[0]
        output_path = gold_delta_path(lakehouse_bucket, gold_prefix, table_name)
        write_and_register_gold(spark, obt, table_name, output_path)
        return {
            "pipeline_stage": "gold_obt",
            "mode": "gold_obt",
            "engine": "spark",
            "spark_version": spark.version,
            "pipeline_run_id": pipeline_run_id,
            "input_paths": {name: silver_delta_path(lakehouse_bucket, silver_prefix, table_name) for name, table_name in {
                "impressions": "stg_recommendation_impressions", "behavior_events": "stg_behavior_events", "order_items": "fact_order_item",
            }.items()},
            "output_paths": {table_name: output_path},
            "row_counts": {table_name: obt.count()},
            "validation": validation,
            "total_runtime_seconds": round(time.perf_counter() - started_at, 6),
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        try:
            obt.unpersist()
        except UnboundLocalError:
            pass
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line interface for one reproducible Gold OBT run."""
    parser = argparse.ArgumentParser(description="Build Gold product discovery funnel OBT from Curated Silver.")
    parser.add_argument("--lakehouse-bucket", default="lakehouse")
    parser.add_argument("--silver-prefix", default="silver")
    parser.add_argument("--gold-prefix", default="gold")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--pipeline-run-id", default=None)
    parser.add_argument("--report-root", type=Path, default=Path("/opt/reports"))
    return parser


def main() -> None:
    """Run one Gold OBT build and print the persisted evidence-report location."""
    arguments = build_parser().parse_args()
    report = run_gold_obt(
        arguments.lakehouse_bucket, arguments.silver_prefix, arguments.gold_prefix,
        arguments.pipeline_run_id or f"dp2-gold-{arguments.batch_id}",
    )
    report_path = write_report(report, arguments.report_root, arguments.batch_id)
    print(f"obt_product_discovery_funnel={report['row_counts']['obt_product_discovery_funnel']}")
    print(f"report={report_path}")


if __name__ == "__main__":
    main()
