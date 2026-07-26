"""Tests for deterministic data-problem injection and local generator artifact serialization."""

from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow.parquet as pq

from src.ecommerce_generator.catalog import generate_catalog
from src.ecommerce_generator.config import load_generator_config
from src.ecommerce_generator.faults import inject_behavior_event_issues
from src.ecommerce_generator.funnel import generate_funnel_history
from src.ecommerce_generator.schemas import SOURCE_SCHEMAS
from src.ecommerce_generator.serialization import write_generator_artifacts
from src.ecommerce_generator.validation import SourceDataset, validate_source_dataset


ROOT = Path(__file__).resolve().parents[1]


def _dataset(catalog: object, days: tuple[object, ...]) -> SourceDataset:
    """Combine catalog and day chunks into a source dataset used by injection tests."""
    return SourceDataset(
        catalog.users,
        catalog.preferences,
        catalog.products,
        catalog.snapshots,
        tuple(row for day in days for row in day.sessions),
        tuple(row for day in days for row in day.requests),
        tuple(row for day in days for row in day.impressions),
        tuple(row for day in days for row in day.events),
        tuple(row for day in days for row in day.orders),
        tuple(row for day in days for row in day.order_items),
    )


class FaultInjectionTests(unittest.TestCase):
    """Verify reproducible issue rates, raw validity, burst schedule, and serialized artifacts."""

    def setUp(self) -> None:
        """Build a compact high-activity history that contains enough events for every injected issue."""
        base = load_generator_config(ROOT / "config/generator.yaml")
        self.config = replace(
            base,
            n_users=120,
            n_products=120,
            n_categories=12,
            n_brands=36,
            days_history=6,
            schema_evolution_offset_days=3,
            new_user_signup_window_days=2,
            daily_active_user_rate=0.80,
            sessions_per_active_user=(1, 1),
            requests_per_session=(1, 1),
            impressions_per_request=(5, 5),
            view_after_impression_base=0.90,
            cart_after_view_base=0.90,
            purchase_after_cart_base=0.90,
            duplicate_rate_offline=0.10,
            conflicting_duplicate_rate_offline=0.04,
            late_arrival_rate=0.10,
            out_of_order_rate=0.08,
            duplicate_rate_stream=0.10,
        )
        catalog = generate_catalog(self.config)
        self.dataset = _dataset(catalog, tuple(generate_funnel_history(catalog, self.config)))

    def test_injection_is_deterministic_and_reports_configured_counts(self) -> None:
        """Require same seed/config to reproduce issue rows and measured report totals exactly."""
        first = inject_behavior_event_issues(self.dataset.events, self.config)
        second = inject_behavior_event_issues(self.dataset.events, self.config)
        self.assertEqual(first, second)
        report = first.report
        self.assertEqual(report.offline_event_count, len(self.dataset.events) + round(len(self.dataset.events) * self.config.duplicate_rate_offline))
        self.assertEqual(report.stream_duplicate_count, round(len(self.dataset.events) * self.config.duplicate_rate_stream))
        self.assertEqual(report.late_event_count, round(len(self.dataset.events) * self.config.late_arrival_rate))
        self.assertEqual(report.schema_v1_count + report.schema_v2_count, len(self.dataset.events))
        self.assertGreaterEqual(report.observed_burst_multiplier, self.config.burst_multiplier)
        raw_dataset = SourceDataset(
            self.dataset.users, self.dataset.preferences, self.dataset.products, self.dataset.snapshots,
            self.dataset.sessions, self.dataset.requests, self.dataset.impressions, first.offline_events,
            self.dataset.orders, self.dataset.order_items,
        )
        validate_source_dataset(raw_dataset)

    def test_artifacts_write_partitioned_parquet_replay_and_manifest(self) -> None:
        """Require a local artifact run to contain readable Parquet, JSONL replay, and issue manifest."""
        injection = inject_behavior_event_issues(self.dataset.events, self.config)
        with TemporaryDirectory() as directory:
            outputs = write_generator_artifacts(self.dataset, injection, self.config, directory, "fault-test")
            self.assertTrue(outputs["manifest"].is_file())
            self.assertTrue(outputs["stream_replay"].is_file())
            self.assertTrue(outputs["issue_report"].is_file())
            manifest = json.loads(outputs["manifest"].read_text(encoding="utf-8"))
            self.assertEqual(manifest["random_seed"], self.config.random_seed)
            self.assertIn("cardinality", manifest["quality_summary"])
            self.assertIn("skew", manifest["quality_summary"])
            for table_name, expected_schema in SOURCE_SCHEMAS.items():
                table_files = tuple(outputs["root"].glob(f"historical/table={table_name}/**/part-00000.parquet"))
                self.assertTrue(table_files, msg=f"missing Parquet file for {table_name}")
                self.assertEqual(pq.read_schema(table_files[0]), expected_schema)
            event_files = tuple(outputs["root"].glob("historical/table=behavior_events/event_date=*/part-00000.parquet"))
            self.assertTrue(event_files)
            self.assertGreater(pq.read_table(event_files[0]).num_rows, 0)
            self.assertFalse(SOURCE_SCHEMAS["users"].field("user_id").nullable)
            self.assertTrue(SOURCE_SCHEMAS["behavior_events"].field("device_type").nullable)


if __name__ == "__main__":
    unittest.main()
