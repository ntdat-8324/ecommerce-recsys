"""Build and register compact offline feature and label Delta tables."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any

try:
    from pipelines.spark_jobs.build_dp3_features import FEATURE_TABLES, build_dp3_features, feature_delta_path, validate_dp3_features
    from pipelines.spark_jobs.build_silver_tables import silver_delta_path
except ModuleNotFoundError:
    from build_dp3_features import FEATURE_TABLES, build_dp3_features, feature_delta_path, validate_dp3_features  # type: ignore[no-redef]
    from build_silver_tables import silver_delta_path  # type: ignore[no-redef]


def write_and_register_feature(spark: Any, dataframe: Any, table_name: str, path: str) -> None:
    """Overwrite one full-history feature or label Delta table in the Gold schema."""
    dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("feature_date").save(path)
    spark.sql("CREATE DATABASE IF NOT EXISTS gold")
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{table_name} USING DELTA LOCATION '{path}'")


def write_report(report: dict[str, Any], report_root: str | Path, batch_id: str) -> Path:
    """Persist a concise reproducible feature evidence report outside the lakehouse."""
    path = Path(report_root) / "dp3" / f"{batch_id}_offline_features.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return path


def run_offline_features(lakehouse_bucket: str, silver_prefix: str, gold_prefix: str, pipeline_run_id: str) -> dict[str, Any]:
    """Read Silver, build and validate four feature outputs, then write Delta tables."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    started_at = time.perf_counter()
    spark = SparkSession.builder.appName("dp3-offline-recommendation-features").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    try:
        inputs = {
            "behavior_events": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "stg_behavior_events")),
            "impressions": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "stg_recommendation_impressions")),
            "product_scd": spark.read.format("delta").load(silver_delta_path(lakehouse_bucket, silver_prefix, "dim_product")),
        }
        outputs, metrics = build_dp3_features(**inputs, pipeline_run_id=pipeline_run_id)
        outputs = {
            name: dataframe.withColumn(
                "feature_date", F.to_date("event_timestamp" if "event_timestamp" in dataframe.columns else "prediction_timestamp")
            ).cache()
            for name, dataframe in outputs.items()
        }
        validation = validate_dp3_features(outputs, metrics)
        output_paths = {name: feature_delta_path(lakehouse_bucket, gold_prefix, name) for name in FEATURE_TABLES}
        for name in FEATURE_TABLES:
            write_and_register_feature(spark, outputs[name], name, output_paths[name])
        return {
            "pipeline_stage": "offline_features",
            "mode": "offline_features",
            "engine": "spark",
            "spark_version": spark.version,
            "pipeline_run_id": pipeline_run_id,
            "input_paths": {name: silver_delta_path(lakehouse_bucket, silver_prefix, table_name) for name, table_name in {
                "behavior_events": "stg_behavior_events", "impressions": "stg_recommendation_impressions", "product_scd": "dim_product",
            }.items()},
            "output_paths": output_paths,
            "row_counts": {name: outputs[name].count() for name in FEATURE_TABLES},
            "validation": validation,
            "total_runtime_seconds": round(time.perf_counter() - started_at, 6),
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        for dataframe in locals().get("outputs", {}).values():
            dataframe.unpersist()
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line interface for reproducible offline feature runs."""
    parser = argparse.ArgumentParser(description="Build compact offline recommendation features from Silver.")
    parser.add_argument("--lakehouse-bucket", default="lakehouse")
    parser.add_argument("--silver-prefix", default="silver")
    parser.add_argument("--gold-prefix", default="gold")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--pipeline-run-id", default=None)
    parser.add_argument("--report-root", type=Path, default=Path("/opt/reports"))
    return parser


def main() -> None:
    """Run offline feature generation and print row counts plus report path."""
    arguments = build_parser().parse_args()
    report = run_offline_features(
        arguments.lakehouse_bucket, arguments.silver_prefix, arguments.gold_prefix,
        arguments.pipeline_run_id or f"dp3-features-{arguments.batch_id}",
    )
    report_path = write_report(report, arguments.report_root, arguments.batch_id)
    print(f"feature_rows={report['row_counts']}")
    print(f"report={report_path}")


if __name__ == "__main__":
    main()
