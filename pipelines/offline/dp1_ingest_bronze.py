"""Copy one MinIO historical source run into raw Bronze Delta tables.

This is a lightweight Python pipeline, not generator code and not a Spark job.
It preserves raw business rows, including intentional duplicates/schema versions,
and adds only minimal ingestion provenance. Spark performs later curation.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake

from src.ecommerce_generator.schemas import SOURCE_SCHEMAS
from src.ecommerce_generator.source_loader import StorageConfig, create_minio_client, load_storage_config


SOURCE_TABLES = tuple(SOURCE_SCHEMAS)


def source_table_prefix(storage: StorageConfig, run_id: str, table_name: str) -> str:
    """Return the immutable MinIO prefix for one source table in one historical run."""
    _validate_table_name(table_name)
    return f"{storage.historical_prefix}/run_id={run_id}/table={table_name}"


def bronze_table_path(storage: StorageConfig, table_name: str) -> str:
    """Return the Delta path for one Bronze raw table."""
    _validate_table_name(table_name)
    return f"s3://{storage.lakehouse_bucket}/{storage.bronze_prefix}/raw_{table_name}"


def _validate_table_name(table_name: str) -> None:
    """Reject a table outside the generator's checked-in source contract."""
    if table_name not in SOURCE_TABLES:
        raise ValueError(f"unknown source table: {table_name}")


def _delta_storage_options() -> dict[str, str]:
    """Return local MinIO connection options understood by Delta-RS."""
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    return {
        "endpoint_url": endpoint if endpoint.startswith("http") else f"http://{endpoint}",
        "access_key_id": os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        "secret_access_key": os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        "allow_http": "true",
        "region": "us-east-1",
    }


def _add_audit_columns(source: pa.Table, run_id: str, batch_id: str, source_file: str, ingest_ts: datetime) -> pa.Table:
    """Append minimal ingestion provenance while leaving source business columns untouched."""
    row_count = source.num_rows
    for column_name, values in (
        ("source_run_id", pa.array([run_id] * row_count, type=pa.string())),
        ("source_file", pa.array([source_file] * row_count, type=pa.string())),
        ("ingest_ts", pa.array([ingest_ts] * row_count, type=pa.timestamp("us", tz="UTC"))),
        ("batch_id", pa.array([batch_id] * row_count, type=pa.string())),
    ):
        source = source.append_column(column_name, values)
    return source


def read_source_table(client: Any, storage: StorageConfig, run_id: str, batch_id: str, table_name: str, ingest_ts: datetime) -> tuple[pa.Table, int]:
    """Read all Parquet objects for a source table and return audited Arrow rows plus file count."""
    prefix = source_table_prefix(storage, run_id, table_name)
    object_names = sorted(
        item.object_name
        for item in client.list_objects(storage.source_bucket, prefix=prefix, recursive=True)
        if item.object_name.endswith(".parquet")
    )
    if not object_names:
        raise ValueError(f"no Parquet objects found below s3://{storage.source_bucket}/{prefix}")
    parts: list[pa.Table] = []
    for object_name in object_names:
        response = client.get_object(storage.source_bucket, object_name)
        try:
            source = pq.read_table(io.BytesIO(response.read()))
        finally:
            response.close()
            response.release_conn()
        parts.append(_add_audit_columns(source, run_id, batch_id, object_name, ingest_ts))
    return pa.concat_tables(parts), len(object_names)


def write_bronze_table(storage: StorageConfig, table_name: str, rows: pa.Table) -> int:
    """Overwrite one complete historical Bronze table and return the persisted row count.

    The ingest currently processes one complete historical run, so whole-table overwrite is
    intentionally simpler and makes retry idempotent. Incremental semantics belong
    to the later Airflow/CDC implementation.
    """
    path = bronze_table_path(storage, table_name)
    options = _delta_storage_options()
    write_deltalake(
        path,
        rows,
        mode="overwrite",
        partition_by=["source_run_id"],
        schema_mode="overwrite",
        storage_options=options,
    )
    return DeltaTable(path, storage_options=options).to_pyarrow_table().num_rows


def run_dp1(run_id: str, batch_id: str, storage: StorageConfig, report_root: str | Path) -> dict[str, Any]:
    """Ingest every source table for one historical run and persist a concise count report."""
    client = create_minio_client()
    ingest_ts = datetime.now(timezone.utc)
    tables: list[dict[str, Any]] = []
    for table_name in SOURCE_TABLES:
        rows, object_count = read_source_table(client, storage, run_id, batch_id, table_name, ingest_ts)
        bronze_rows = write_bronze_table(storage, table_name, rows)
        tables.append({
            "table": table_name,
            "source_object_count": object_count,
            "source_rows": rows.num_rows,
            "bronze_rows": bronze_rows,
        })
    report_path = Path(report_root) / "dp1" / f"{batch_id}.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "engine": "python-pyarrow-delta-rs",
        "run_id": run_id,
        "batch_id": batch_id,
        "ingest_ts_utc": ingest_ts.isoformat(),
        "write_mode": "overwrite complete historical run",
        "tables": tables,
        "report_path": str(report_path),
    }
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return report


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for a single historical ingest run."""
    parser = argparse.ArgumentParser(description="Source Parquet to raw Bronze Delta via Delta-RS.")
    parser.add_argument("--run-id", required=True, help="Historical source run ID to ingest.")
    parser.add_argument("--batch-id", default=None, help="Stable ID for this ingest report.")
    parser.add_argument("--storage-config", type=Path, default=Path("config/storage.yaml"), help="Source/lakehouse layout YAML.")
    parser.add_argument("--report-root", type=Path, default=Path("reports"), help="Generated report root.")
    return parser


def main() -> None:
    """Run the historical ingest and print source/Bronze row counts."""
    arguments = build_parser().parse_args()
    batch_id = arguments.batch_id or f"dp1-{arguments.run_id}"
    report = run_dp1(arguments.run_id, batch_id, load_storage_config(arguments.storage_config), arguments.report_root)
    for table in report["tables"]:
        print(f"{table['table']}: source={table['source_rows']} bronze={table['bronze_rows']}")
    print(f"report={report['report_path']}")


if __name__ == "__main__":
    main()
