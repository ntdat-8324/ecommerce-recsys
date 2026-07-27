"""Tests for deterministic catalog, onboarding-preference, and snapshot generation."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from src.ecommerce_generator.catalog import brand_category_id, category_price_tier, generate_catalog
from src.ecommerce_generator.config import load_generator_config
from src.ecommerce_generator.catalog import write_catalog_report


ROOT = Path(__file__).resolve().parents[1]


class CatalogGenerationTests(unittest.TestCase):
    """Verify reproducibility, domain distributions, relationships, and report output."""

    def setUp(self) -> None:
        """Load a modest deterministic profile that is fast enough for unit tests."""
        base = load_generator_config(ROOT / "config/generator.yaml")
        self.config = replace(base, n_users=500, n_products=150, n_categories=15, n_brands=45)

    def test_same_seed_generates_identical_catalog(self) -> None:
        """Require same config and seed to produce the same records and quality report."""
        self.assertEqual(generate_catalog(self.config), generate_catalog(self.config))

    def test_different_seed_changes_generated_catalog(self) -> None:
        """Require a distinct seed to change deterministic generated values."""
        changed = generate_catalog(replace(self.config, random_seed=99))
        self.assertNotEqual(generate_catalog(self.config).users, changed.users)

    def test_volume_and_preference_relationships_follow_contract(self) -> None:
        """Check record counts and category-brand onboarding relationships."""
        result = generate_catalog(self.config)
        self.assertEqual(len(result.users), self.config.n_users)
        self.assertEqual(len(result.latent_user_traits), self.config.n_users)
        self.assertFalse(hasattr(result.users[0], "price_sensitivity"))
        self.assertEqual(len(result.products), self.config.n_products)
        by_user: dict[int, list[object]] = {}
        for preference in result.preferences:
            by_user.setdefault(preference.user_id, []).append(preference)
        self.assertEqual(len(by_user), self.config.n_users)
        for preferences in by_user.values():
            self.assertGreaterEqual(len(preferences), 2)
            self.assertLessEqual(len(preferences), 4)
            values = {preference.preference_type: preference.preference_value for preference in preferences}
            self.assertEqual(brand_category_id(int(values["brand"]), self.config.n_categories), int(values["category"]))

    def test_product_distribution_and_conditional_rules_hold(self) -> None:
        """Check city skew, segment tolerance, category prices, and hot-product popularity share."""
        result = generate_catalog(self.config)
        report = result.report
        self.assertAlmostEqual(report.city_distribution["Ho Chi Minh City"] / self.config.n_users, self.config.top_city_share, delta=0.07)
        for segment, expected_share in self.config.segment_weights.items():
            self.assertAlmostEqual(report.segment_distribution[segment] / self.config.n_users, expected_share, delta=0.07)
        self.assertAlmostEqual(report.hot_product_popularity_share, self.config.hot_product_interaction_share, delta=0.02)
        for product in result.products:
            self.assertEqual(brand_category_id(product.brand_id, self.config.n_categories), product.category_id)
            lower, upper = self.config.category_price_bands[category_price_tier(product.category_id)]
            self.assertGreaterEqual(float(product.base_price), lower)
            self.assertLessEqual(float(product.base_price), upper)

    def test_snapshots_and_report_are_valid(self) -> None:
        """Check changed-product rate, valid state transitions, and JSON report persistence."""
        result = generate_catalog(self.config)
        self.assertEqual(
            len({snapshot.product_id for snapshot in result.snapshots}),
            round(self.config.n_products * self.config.product_snapshot_change_rate),
        )
        self.assertEqual(result.report.snapshot_count, len(result.snapshots))
        self.assertEqual(
            result.report.snapshot_product_change_rate,
            round(len({snapshot.product_id for snapshot in result.snapshots}) / self.config.n_products, 6),
        )
        for snapshot in result.snapshots:
            self.assertEqual(snapshot.snapshot_date, snapshot.snapshot_timestamp.date())
            self.assertGreater(snapshot.current_price, 0)
        snapshots_by_product: dict[int, list[object]] = {}
        for snapshot in result.snapshots:
            snapshots_by_product.setdefault(snapshot.product_id, []).append(snapshot)
        for snapshots in snapshots_by_product.values():
            reasons = [snapshot.change_reason for snapshot in snapshots]
            if "reactivated" in reasons:
                self.assertIn("deactivated", reasons)
                self.assertLess(
                    next(snapshot.snapshot_timestamp for snapshot in snapshots if snapshot.change_reason == "deactivated"),
                    next(snapshot.snapshot_timestamp for snapshot in snapshots if snapshot.change_reason == "reactivated"),
                )
        with TemporaryDirectory() as temporary_directory:
            output_path = write_catalog_report(result.report, temporary_directory)
            self.assertTrue(output_path.is_file())
            self.assertIn(result.report.run_id, str(output_path))


if __name__ == "__main__":
    unittest.main()
