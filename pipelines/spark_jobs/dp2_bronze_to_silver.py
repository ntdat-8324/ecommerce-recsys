"""Measure the read-only Bronze Spark baseline used by later optimization proof.

Curated Silver transformations live in ``dp2_silver_entrypoint.py`` and
``build_silver_tables.py``. Keeping this baseline separate makes before/after
Spark evidence independent from business transformation code.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import time
from typing import Any

try:
    from pipelines.spark_jobs.build_silver_tables import BRONZE_TABLES, bronze_delta_path
except ModuleNotFoundError:
    from build_silver_tables import BRONZE_TABLES, bronze_delta_path  # type: ignore[no-redef]


def profile_bronze_table(dataframe: Any) -> dict[str, Any]:
    """Return read-only row, schema, file, and partition metrics for one Bronze table."""
    return {
        "rows": dataframe.count(),
        "columns": [field.name for field in dataframe.schema.fields],
        "input_file_count": len(dataframe.inputFiles()),
        "partitions": dataframe.rdd.getNumPartitions(),
    }


def profile_event_baseline(events: Any) -> dict[str, Any]:
    """Measure an intentionally unoptimized behavior-event aggregation by product."""
    from pyspark.sql import functions as F

    started_at = time.perf_counter()
    aggregation = events.groupBy("product_id").agg(F.count("*").alias("event_count"))
    counts = aggregation.orderBy(F.desc("event_count"), F.asc("product_id")).collect()
    total = sum(row["event_count"] for row in counts)
    maximum = counts[0]["event_count"] if counts else 0
    return {
        "workload": "group behavior_events by product_id without optimization",
        "runtime_seconds": round(time.perf_counter() - started_at, 6),
        "distinct_product_count": len(counts),
        "max_product_event_count": maximum,
        "hot_product_event_share": round(maximum / total, 6) if total else 0.0,
        "physical_plan": aggregation._jdf.queryExecution().simpleString(),
    }


def run_bronze_baseline(lakehouse_bucket: str, bronze_prefix: str) -> dict[str, Any]:
    """Read all ten Bronze tables without mutation and return a reproducible Spark baseline."""
    from pyspark.sql import SparkSession

    started_at = time.perf_counter()
    spark = SparkSession.builder.appName("dp2-bronze-baseline").getOrCreate()
    try:
        frames = {name: spark.read.format("delta").load(bronze_delta_path(lakehouse_bucket, bronze_prefix, name)) for name in BRONZE_TABLES}
        return {
            "pipeline_stage": "bronze_baseline",
            "mode": "read_only_baseline",
            "engine": "spark",
            "spark_version": spark.version,
            "aqe_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "table_metrics": {name: profile_bronze_table(frame) for name, frame in frames.items()},
            "event_baseline": profile_event_baseline(frames["behavior_events"]),
            "total_runtime_seconds": round(time.perf_counter() - started_at, 6),
        }
    finally:
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    """Build the small CLI for a non-mutating Bronze baseline run."""
    parser = argparse.ArgumentParser(description="Read-only Bronze Spark baseline.")
    parser.add_argument("--lakehouse-bucket", default="lakehouse")
    parser.add_argument("--bronze-prefix", default="bronze")
    parser.add_argument("--batch-id", default="dp2-baseline")
    parser.add_argument("--report-root", type=Path, default=Path("/opt/reports"))
    return parser


def main() -> None:
    """Run the baseline and write a generated JSON report."""
    arguments = build_parser().parse_args()
    report = run_bronze_baseline(arguments.lakehouse_bucket, arguments.bronze_prefix)
    path = arguments.report_root / "dp2" / f"{arguments.batch_id}_baseline.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    print(f"event_baseline_seconds={report['event_baseline']['runtime_seconds']}")
    print(f"report={path}")


if __name__ == "__main__":
    main()
