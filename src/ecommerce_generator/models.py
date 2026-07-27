"""Typed records matching the published source schema contract."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Literal

PreferenceType = Literal["category", "brand", "price_bucket", "shopping_goal"]
PreferenceSource = Literal["onboarding", "inferred_behavior"]
Surface = Literal["homepage", "pdp", "cart"]
EventType = Literal["view", "add_to_cart", "purchase"]
OrderStatus = Literal["PAID", "CANCELLED", "REFUNDED"]


@dataclass(frozen=True)
class User:
    """Current profile of one synthetic e-commerce user."""
    user_id: int
    signup_ts: datetime
    city: str
    segment: Literal["new", "regular", "vip"]
    age_bucket: int
    is_active: bool
    created_ts: datetime
    updated_ts: datetime


@dataclass(frozen=True)
class UserPreference:
    """One declared onboarding or inferred preference for a user."""
    user_preference_id: str
    user_id: int
    preference_type: PreferenceType
    preference_value: str
    preference_weight: float
    source: PreferenceSource
    created_ts: datetime
    updated_ts: datetime


@dataclass(frozen=True)
class Product:
    """Baseline catalog version for one product, effective from its creation timestamp."""
    product_id: int
    product_name: str
    category_id: int
    category_name: str
    brand_id: int
    brand_name: str
    base_price: Decimal
    current_price: Decimal
    price_bucket: int
    popularity_weight: float
    is_active: bool
    created_ts: datetime
    updated_ts: datetime


@dataclass(frozen=True)
class ProductSnapshot:
    """Effective-dated product price, availability, and popularity state."""
    product_snapshot_id: str
    product_id: int
    snapshot_timestamp: datetime
    current_price: Decimal
    price_bucket: int
    popularity_weight: float
    is_active: bool
    change_reason: Literal["price_update", "flash_sale", "popularity_update", "deactivated", "reactivated"]
    campaign_id: str | None
    created_ts: datetime
    snapshot_date: date


@dataclass(frozen=True)
class Session:
    """One bounded browsing session for an active user."""
    session_id: str
    user_id: int
    session_start_ts: datetime
    session_end_ts: datetime
    entry_source: Literal["app", "web", "campaign"]
    session_end_reason: Literal["purchase", "browse", "abandon", "bounce"]
    created_ts: datetime
    updated_ts: datetime


@dataclass(frozen=True)
class RecommendationRequest:
    """One request for a recommendation list at a point in a session."""
    request_id: str
    user_id: int
    session_id: str
    request_timestamp: datetime
    surface: Surface
    context_product_id: int | None
    context_category_id: int | None
    device_type: Literal["mobile", "desktop", "tablet"]
    campaign_id: str | None
    created_ts: datetime
    request_date: date


@dataclass(frozen=True)
class RecommendationImpression:
    """One candidate product exposed within a recommendation request."""
    impression_id: str
    request_id: str
    user_id: int
    session_id: str
    impression_timestamp: datetime
    candidate_product_id: int
    rank_position: int
    candidate_source: Literal["preference", "popular", "similar_category"]
    surface: Surface
    retrieval_score: float
    created_ts: datetime


@dataclass(frozen=True)
class BehaviorEvent:
    """A raw client interaction event, including stream delivery metadata."""
    event_id: str
    event_type: EventType
    event_timestamp: datetime
    created_ts: datetime
    ingestion_ts: datetime
    user_id: int
    session_id: str
    product_id: int
    category_id: int
    brand_id: int
    request_id: str | None
    impression_id: str | None
    order_id: str | None
    price: Decimal
    quantity: int
    page_context: Surface | None
    rank_position: int | None
    device_type: Literal["mobile", "desktop", "tablet"] | None
    campaign_id: str | None
    payload_hash: str
    event_date: date
    schema_version: Literal[1, 2]


@dataclass(frozen=True)
class Order:
    """One order outcome generated after a purchase conversion."""
    order_id: str
    user_id: int
    session_id: str
    order_timestamp: datetime
    status: OrderStatus
    gross_amount: Decimal
    discount_amount: Decimal
    net_amount: Decimal
    coupon_code: str | None
    order_date: date
    created_ts: datetime
    updated_ts: datetime


@dataclass(frozen=True)
class OrderItem:
    """One product line contributing to an order total."""
    order_item_id: str
    order_id: str
    product_id: int
    quantity: int
    unit_price: Decimal
    discount_amount: Decimal
    line_amount: Decimal
    created_ts: datetime
