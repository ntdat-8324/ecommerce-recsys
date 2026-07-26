"""Contract tests for the separate read-only Bronze baseline job."""

import unittest

from pipelines.spark_jobs.build_silver_tables import BRONZE_TABLES, bronze_delta_path
from pipelines.spark_jobs.dp2_bronze_to_silver import build_parser


class BronzeBaselineContractTests(unittest.TestCase):
    """Keep baseline input coverage aligned with the ten-table Bronze contract."""

    def test_baseline_covers_every_bronze_table(self) -> None:
        """Optimization baseline must read the same raw contract as curated Silver."""
        self.assertEqual(len(BRONZE_TABLES), 10)
        self.assertIn("behavior_events", BRONZE_TABLES)
        self.assertEqual(bronze_delta_path("lakehouse", "bronze", "users"), "s3a://lakehouse/bronze/raw_users")

    def test_unknown_bronze_table_is_rejected(self) -> None:
        """A typo cannot silently point Spark at an uncontrolled source path."""
        with self.assertRaisesRegex(ValueError, "unknown Bronze source table"):
            bronze_delta_path("lakehouse", "bronze", "not_a_table")

    def test_baseline_cli_has_a_reproducible_report_identifier(self) -> None:
        """Every baseline report may be named explicitly for before/after comparison."""
        arguments = build_parser().parse_args(["--batch-id", "baseline-demo"])
        self.assertEqual(arguments.batch_id, "baseline-demo")
