"""Tests for clean, causal, day-chunked recommendation funnel generation."""

from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from src.ecommerce_generator.catalog import generate_catalog
from src.ecommerce_generator.config import load_generator_config
from src.ecommerce_generator.funnel import (
    ProductStateResolver,
    _conversion_probabilities,
    generate_funnel_history,
)
from src.ecommerce_generator.funnel import write_funnel_reports


ROOT = Path(__file__).resolve().parents[1]


class FunnelGenerationTests(unittest.TestCase):
    """Verify clean funnel determinism, attribution, as-of state, and causal factors."""

    def setUp(self) -> None:
        """Create a compact, high-conversion profile so every contract is exercised quickly."""
        base = load_generator_config(ROOT / "config/generator.yaml")
        self.config = replace(
            base,
            n_users=100,
            n_products=100,
            n_categories=10,
            n_brands=30,
            days_history=5,
            schema_evolution_offset_days=2,
            new_user_signup_window_days=2,
            daily_active_user_rate=0.75,
            sessions_per_active_user=(1, 1),
            requests_per_session=(1, 1),
            impressions_per_request=(5, 5),
            view_after_impression_base=0.90,
            cart_after_view_base=0.90,
            purchase_after_cart_base=0.90,
        )
        self.catalog = generate_catalog(self.config)

    def test_same_seed_generates_identical_day_chunks(self) -> None:
        """Require a repeat run to return exactly equal clean funnel records and reports."""
        first = tuple(generate_funnel_history(self.catalog, self.config))
        second = tuple(generate_funnel_history(self.catalog, self.config))
        self.assertEqual(first, second)

    def test_relationships_ranks_and_funnel_arithmetic_hold(self) -> None:
        """Check per-request uniqueness, session chronology, and purchase-to-order attribution."""
        results = tuple(generate_funnel_history(self.catalog, self.config))
        self.assertGreater(sum(result.report.request_count for result in results), 0)
        self.assertGreater(sum(result.report.purchase_count for result in results), 0)
        for result in results:
            self.assertGreaterEqual(result.report.impression_count, result.report.view_count)
            self.assertGreaterEqual(result.report.view_count, result.report.cart_count)
            self.assertGreaterEqual(result.report.cart_count, result.report.purchase_count)
            self.assertLessEqual(result.report.order_count, result.report.purchase_count)
            request_candidates: dict[str, list[object]] = {}
            for impression in result.impressions:
                request_candidates.setdefault(impression.request_id, []).append(impression)
            for candidates in request_candidates.values():
                self.assertEqual(len(candidates), 5)
                self.assertEqual({row.rank_position for row in candidates}, set(range(1, 6)))
                self.assertEqual(len({row.candidate_product_id for row in candidates}), 5)
            orders = {order.order_id: order for order in result.orders}
            for event in result.events:
                if event.event_type == "purchase":
                    self.assertIn(event.order_id, orders)
            for order in result.orders:
                line_total = sum(item.line_amount for item in result.order_items if item.order_id == order.order_id)
                self.assertEqual(line_total, order.net_amount)
        with TemporaryDirectory() as temporary_directory:
            output = write_funnel_reports(tuple(result.report for result in results), temporary_directory, "funnel-test")
            self.assertTrue(output.is_file())

    def test_as_of_resolver_does_not_use_future_snapshot(self) -> None:
        """Require an event before a snapshot to retain baseline state and later event to use snapshot."""
        self.assertTrue(self.catalog.snapshots)
        snapshot = self.catalog.snapshots[0]
        base = next(product for product in self.catalog.products if product.product_id == snapshot.product_id)
        resolver = ProductStateResolver(self.catalog.products, self.catalog.snapshots)
        before = resolver.at(snapshot.product_id, snapshot.snapshot_timestamp - timedelta(seconds=1))
        after = resolver.at(snapshot.product_id, snapshot.snapshot_timestamp)
        self.assertIsNotNone(before)
        self.assertIsNotNone(after)
        self.assertEqual(before.current_price, base.base_price)
        self.assertEqual(after.current_price, snapshot.current_price)

    def test_preference_and_rank_change_structural_probability(self) -> None:
        """Show that matched preference and higher rank have stronger conversion probability."""
        resolver = ProductStateResolver(self.catalog.products, self.catalog.snapshots)
        state = resolver.at(self.catalog.products[0].product_id, self.catalog.products[0].created_ts)
        self.assertIsNotNone(state)
        user = next(user for user in self.catalog.users if user.segment == "regular")
        matched = {"category": {str(state.category_id)}, "price_bucket": {str(state.price_bucket)}}
        unmatched = {"category": {"999"}, "price_bucket": {"10" if state.price_bucket != 10 else "1"}}
        matched_probability = _conversion_probabilities(user, 0.4, state, matched, 1, "homepage", None, state.popularity_weight, self.config)
        unmatched_probability = _conversion_probabilities(user, 0.4, state, unmatched, 5, "homepage", None, state.popularity_weight, self.config)
        self.assertGreater(matched_probability[0], unmatched_probability[0])
        self.assertGreater(matched_probability[1], unmatched_probability[1])

    def test_qualified_vips_receive_minimum_historical_activity_and_purchase(self) -> None:
        """Require long-tenure VIPs to have spread-out activity and at least one historical purchase."""
        config = replace(
            self.config,
            n_users=120,
            days_history=30,
            schema_evolution_offset_days=15,
            new_user_signup_window_days=7,
            daily_active_user_rate=0.01,
            vip_min_history_active_days=3,
            vip_history_min_tenure_days=10,
        )
        catalog = generate_catalog(config)
        results = tuple(generate_funnel_history(catalog, config))
        history_end = config.history_start_date + timedelta(days=config.days_history - 1)
        qualified_vip_ids = {
            user.user_id for user in catalog.users
            if user.is_active and user.segment == "vip"
            and (history_end - user.signup_ts.date()).days + 1 >= config.vip_history_min_tenure_days
        }
        active_days_by_user: dict[int, set[object]] = {}
        purchase_user_ids: set[int] = set()
        for result in results:
            for session in result.sessions:
                active_days_by_user.setdefault(session.user_id, set()).add(result.event_date)
            purchase_user_ids.update(event.user_id for event in result.events if event.event_type == "purchase")
        self.assertTrue(qualified_vip_ids)
        self.assertTrue(qualified_vip_ids <= purchase_user_ids)
        for user_id in qualified_vip_ids:
            self.assertGreaterEqual(len(active_days_by_user.get(user_id, set())), config.vip_min_history_active_days)


if __name__ == "__main__":
    unittest.main()
