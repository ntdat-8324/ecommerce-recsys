"""Contract tests for the lightweight Python Delta-RS DP1 job."""

from datetime import datetime, timezone
import unittest

import pyarrow as pa

from pipelines.offline.dp1_ingest_bronze import _add_audit_columns, bronze_table_path, source_table_prefix
from src.ecommerce_generator.source_loader import StorageConfig


class DP1BronzeTests(unittest.TestCase):
    """Require source/bronze mapping and raw audit metadata to remain explicit."""

    def setUp(self) -> None:
        """Create the checked-in lightweight MinIO layout used by DP1."""
        self.storage = StorageConfig("src-ecommerce-offline", "lakehouse", "offline", "streaming", "bronze", "silver")

    def test_paths_follow_source_and_lakehouse_boundaries(self) -> None:
        """Map one source table to its immutable source prefix and Bronze Delta location."""
        self.assertEqual(
            source_table_prefix(self.storage, "run-01", "users"),
            "offline/run_id=run-01/table=users",
        )
        self.assertEqual(bronze_table_path(self.storage, "users"), "s3://lakehouse/bronze/raw_users")
        with self.assertRaises(ValueError):
            bronze_table_path(self.storage, "unknown")

    def test_audit_columns_preserve_source_payload(self) -> None:
        """Append DP1 audit fields without renaming or dropping an original source field."""
        source = pa.table({"user_id": [1, 2], "city": ["Ha Noi", "Da Nang"]})
        audited = _add_audit_columns(
            source,
            "run-01",
            "batch-01",
            "offline/run_id=run-01/table=users/part-00000.parquet",
            datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        self.assertEqual(audited.column_names[:2], ["user_id", "city"])
        self.assertEqual(audited.num_rows, 2)
        self.assertEqual(audited.column("source_run_id").to_pylist(), ["run-01", "run-01"])
        self.assertEqual(audited.column("batch_id").to_pylist(), ["batch-01", "batch-01"])


if __name__ == "__main__":
    unittest.main()
