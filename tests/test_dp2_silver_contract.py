"""Contract tests for the compact curated Silver DP2 implementation."""

import unittest

from pipelines.spark_jobs.build_silver_tables import SILVER_TABLES, silver_delta_path
from pipelines.spark_jobs.dp2_silver_entrypoint import build_parser, run_silver


class CuratedSilverContractTests(unittest.TestCase):
    """Assert the concise Silver inventory agreed before Gold OBT work."""

    def test_compact_silver_inventory(self) -> None:
        """Silver keeps only clean, fact, SCD, and cold-start tables used downstream."""
        self.assertEqual(
            SILVER_TABLES,
            (
                "stg_behavior_events", "stg_quarantine_events", "stg_recommendation_requests",
                "stg_recommendation_impressions", "fact_order_item", "dim_product",
                "stg_users", "stg_user_preferences",
            ),
        )

    def test_silver_paths_are_allow_listed(self) -> None:
        """Only the compact Silver contract can be written by this DP2 entrypoint."""
        self.assertEqual(silver_delta_path("lakehouse", "silver", "fact_order_item"), "s3a://lakehouse/silver/fact_order_item")
        with self.assertRaisesRegex(ValueError, "unknown Silver output table"):
            silver_delta_path("lakehouse", "silver", "fact_order")

    def test_cli_requires_batch_identifier(self) -> None:
        """A curated Silver report always identifies the run that created it."""
        arguments = build_parser().parse_args(["--batch-id", "silver-demo"])
        self.assertEqual(arguments.batch_id, "silver-demo")

    def test_cli_exposes_an_optional_in_pipeline_aqe_proof(self) -> None:
        """Keep before/after evidence in DP2 rather than a detached benchmark job."""
        arguments = build_parser().parse_args(["--batch-id", "aqe-demo", "--optimization-proof"])
        self.assertTrue(arguments.optimization_proof)
        self.assertEqual(arguments.pause_for_ui_seconds, 0)

    def test_production_entrypoint_declares_adaptive_execution(self) -> None:
        """Keep AQE on the real DP2 path, rather than only in an evidence job."""
        source = __import__(run_silver.__module__, fromlist=["run_silver"])
        with open(source.__file__, encoding="utf-8") as handle:
            implementation = handle.read()
        self.assertIn('config("spark.sql.adaptive.enabled", "true")', implementation)
        self.assertIn('config("spark.sql.adaptive.coalescePartitions.enabled", "true")', implementation)
