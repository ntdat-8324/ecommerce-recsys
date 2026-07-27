"""Tests for source-record and cross-table domain invariant validation."""

from datetime import datetime, timezone
from decimal import Decimal
import unittest

from src.ecommerce_generator.models import Product, ProductSnapshot, RecommendationRequest, Session, User, UserPreference
from src.ecommerce_generator.validation import (
    DomainValidationError,
    SourceDataset,
    validate_product,
    validate_snapshot,
    validate_source_dataset,
    validate_user_preference,
)


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class DomainValidationTests(unittest.TestCase):
    """Verify accepted records and intentional source-contract violations."""

    def test_valid_product_and_snapshot(self) -> None:
        """Accept an effective-dated snapshot with valid product references."""
        product = Product(1, "Product 1", 1, "Category 1", 1, "Brand 1", Decimal("10.00"), Decimal("10.00"), 2, 1.2, True, NOW, NOW)
        snapshot = ProductSnapshot("ps-1", 1, NOW, Decimal("9.00"), 2, 1.3, True, "price_update", None, NOW, NOW.date())
        validate_product(product)
        validate_snapshot(snapshot, product)

    def test_rejects_invalid_preference_weight(self) -> None:
        """Reject a preference whose weight lies outside the allowed range."""
        preference = UserPreference("up-1", 1, "category", "1", 1.1, "onboarding", NOW, NOW)
        with self.assertRaises(DomainValidationError):
            validate_user_preference(preference)

    def test_rejects_request_without_impression(self) -> None:
        """Reject a recommendation request that has no candidate exposure."""
        user = User(1, NOW, "HCM", "new", 3, True, NOW, NOW)
        session = Session("s-1", 1, NOW, NOW, "web", "browse", NOW, NOW)
        request = RecommendationRequest("r-1", 1, "s-1", NOW, "homepage", None, None, "mobile", None, NOW, NOW.date())
        dataset = SourceDataset((user,), (), (), (), (session,), (request,), (), (), (), ())
        with self.assertRaisesRegex(DomainValidationError, "request without impression"):
            validate_source_dataset(dataset)

    def test_rejects_duplicate_request_id(self) -> None:
        """Reject two recommendation requests that reuse one primary key."""
        user = User(1, NOW, "HCM", "new", 3, True, NOW, NOW)
        session = Session("s-1", 1, NOW, NOW, "web", "browse", NOW, NOW)
        request = RecommendationRequest("r-1", 1, "s-1", NOW, "homepage", None, None, "mobile", None, NOW, NOW.date())
        dataset = SourceDataset((user,), (), (), (), (session,), (request, request), (), (), (), ())
        with self.assertRaisesRegex(DomainValidationError, "duplicate request_id"):
            validate_source_dataset(dataset)


if __name__ == "__main__":
    unittest.main()
