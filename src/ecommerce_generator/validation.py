"""Invariant validation shared by the generator and later pipeline tests."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Iterable

from .models import (
    BehaviorEvent, Order, OrderItem, Product, ProductSnapshot,
    RecommendationImpression, RecommendationRequest, Session, User, UserPreference,
)


class DomainValidationError(ValueError):
    """Raised when a source row or a relationship violates the source contract."""


def _require(condition: bool, message: str) -> None:
    """Raise DomainValidationError with a stable message when a condition fails."""
    if not condition:
        raise DomainValidationError(message)


def _require_unique(rows: tuple[object, ...], attribute: str, label: str) -> None:
    """Require every row in a source table to have a distinct primary key."""
    values = [getattr(row, attribute) for row in rows]
    _require(len(values) == len(set(values)), f"duplicate {label}")


def validate_user_preference(record: UserPreference) -> None:
    """Validate the row-level contract of a user preference record."""
    _require(record.user_id > 0 and bool(record.user_preference_id), "preference requires key and user")
    _require(0 <= record.preference_weight <= 1, "preference_weight must be in [0, 1]")
    _require(bool(record.preference_value), "preference_value cannot be empty")


def validate_product(record: Product) -> None:
    """Validate positive catalog keys, prices, bucket, and popularity weight."""
    _require(record.product_id > 0 and record.category_id > 0 and record.brand_id > 0, "product keys must be positive")
    _require(record.base_price > 0 and record.current_price > 0, "product price must be positive")
    _require(1 <= record.price_bucket <= 10 and record.popularity_weight > 0, "invalid product bucket or popularity")


def validate_snapshot(record: ProductSnapshot, product: Product) -> None:
    """Validate a product snapshot against its referenced product record."""
    _require(record.product_id == product.product_id, "snapshot product_id does not match product")
    _require(record.snapshot_timestamp >= product.created_ts, "snapshot precedes product creation")
    _require(record.current_price > 0 and 1 <= record.price_bucket <= 10, "invalid snapshot price")
    _require(record.popularity_weight > 0 and record.snapshot_date == record.snapshot_timestamp.date(), "invalid snapshot metadata")


@dataclass(frozen=True)
class SourceDataset:
    """Immutable in-memory collection of all ten source datasets for one run."""
    users: tuple[User, ...]
    preferences: tuple[UserPreference, ...]
    products: tuple[Product, ...]
    snapshots: tuple[ProductSnapshot, ...]
    sessions: tuple[Session, ...]
    requests: tuple[RecommendationRequest, ...]
    impressions: tuple[RecommendationImpression, ...]
    events: tuple[BehaviorEvent, ...]
    orders: tuple[Order, ...]
    order_items: tuple[OrderItem, ...]


def validate_source_dataset(dataset: SourceDataset) -> None:
    """Validate cross-table keys, chronology, conversion links, and order arithmetic."""
    _require_unique(dataset.users, "user_id", "user_id")
    _require_unique(dataset.preferences, "user_preference_id", "user_preference_id")
    _require_unique(dataset.products, "product_id", "product_id")
    _require_unique(dataset.sessions, "session_id", "session_id")
    _require_unique(dataset.requests, "request_id", "request_id")
    _require_unique(dataset.impressions, "impression_id", "impression_id")
    _require_unique(dataset.orders, "order_id", "order_id")
    _require_unique(dataset.order_items, "order_item_id", "order_item_id")
    users = {row.user_id: row for row in dataset.users}
    products = {row.product_id: row for row in dataset.products}
    sessions = {row.session_id: row for row in dataset.sessions}
    requests = {row.request_id: row for row in dataset.requests}
    impressions = {row.impression_id: row for row in dataset.impressions}
    orders = {row.order_id: row for row in dataset.orders}

    for preference in dataset.preferences:
        validate_user_preference(preference)
        _require(preference.user_id in users, "preference has unknown user")
    snapshot_keys: set[tuple[int, object]] = set()
    for snapshot in dataset.snapshots:
        _require(snapshot.product_id in products, "snapshot has unknown product")
        validate_snapshot(snapshot, products[snapshot.product_id])
        key = (snapshot.product_id, snapshot.snapshot_timestamp)
        _require(key not in snapshot_keys, "duplicate product snapshot timestamp")
        snapshot_keys.add(key)
    for session in dataset.sessions:
        _require(session.user_id in users and users[session.user_id].is_active, "session has unknown/inactive user")
        _require(session.session_end_ts >= session.session_start_ts, "session ends before start")
        _require(session.session_start_ts >= users[session.user_id].signup_ts, "session precedes user signup")
    for request in dataset.requests:
        _require(request.user_id in users and request.session_id in sessions, "request has unknown user/session")
        _require(sessions[request.session_id].user_id == request.user_id, "request user/session mismatch")
        _require(request.request_date == request.request_timestamp.date(), "invalid request_date")
        _require(
            sessions[request.session_id].session_start_ts <= request.request_timestamp <= sessions[request.session_id].session_end_ts,
            "request timestamp outside session",
        )
    request_impression_counts = {request_id: 0 for request_id in requests}
    request_ranks: dict[str, set[int]] = {request_id: set() for request_id in requests}
    request_products: dict[str, set[int]] = {request_id: set() for request_id in requests}
    for impression in dataset.impressions:
        _require(impression.request_id in requests and impression.candidate_product_id in products, "impression has unknown request/product")
        request = requests[impression.request_id]
        _require((impression.user_id, impression.session_id, impression.surface) == (request.user_id, request.session_id, request.surface), "impression/request mismatch")
        _require(impression.rank_position >= 1, "rank_position must be positive")
        _require(request.request_timestamp <= impression.impression_timestamp <= sessions[request.session_id].session_end_ts, "impression timestamp outside request/session")
        _require(impression.rank_position not in request_ranks[impression.request_id], "duplicate impression rank in request")
        _require(impression.candidate_product_id not in request_products[impression.request_id], "duplicate candidate product in request")
        request_ranks[impression.request_id].add(impression.rank_position)
        request_products[impression.request_id].add(impression.candidate_product_id)
        request_impression_counts[impression.request_id] += 1
    _require(all(count > 0 for count in request_impression_counts.values()), "request without impression")
    for order in dataset.orders:
        _require(order.user_id in users and order.session_id in sessions, "order has unknown user/session")
        _require(order.gross_amount - order.discount_amount == order.net_amount, "order arithmetic mismatch")
        _require(order.order_date == order.order_timestamp.date(), "invalid order_date")
        _require(sessions[order.session_id].user_id == order.user_id, "order user/session mismatch")
        _require(sessions[order.session_id].session_start_ts <= order.order_timestamp <= sessions[order.session_id].session_end_ts, "order timestamp outside session")
    item_total: dict[str, Decimal] = {order_id: Decimal("0") for order_id in orders}
    for item in dataset.order_items:
        _require(item.order_id in orders and item.product_id in products, "order item has unknown order/product")
        _require(item.quantity > 0 and item.unit_price > 0, "invalid order item quantity/price")
        _require(item.quantity * item.unit_price - item.discount_amount == item.line_amount, "order item arithmetic mismatch")
        item_total[item.order_id] += item.line_amount
    for order_id, total in item_total.items():
        _require(total == orders[order_id].net_amount, "order total does not match order items")
    purchase_order_ids: set[str] = set()
    for event in dataset.events:
        _require(event.user_id in users and event.session_id in sessions and event.product_id in products, "event has unknown FK")
        _require(event.created_ts >= event.event_timestamp and event.ingestion_ts >= event.event_timestamp, "event timestamps invalid")
        _require(event.event_date == event.event_timestamp.date() and event.quantity > 0 and event.price > 0, "event date/quantity/price invalid")
        _require(sessions[event.session_id].user_id == event.user_id, "event user/session mismatch")
        _require(sessions[event.session_id].session_start_ts <= event.event_timestamp <= sessions[event.session_id].session_end_ts, "event timestamp outside session")
        if event.request_id:
            _require(event.request_id in requests, "event has unknown request")
            request = requests[event.request_id]
            _require((request.user_id, request.session_id) == (event.user_id, event.session_id), "event/request user or session mismatch")
        if event.impression_id:
            _require(event.impression_id in impressions, "event has unknown impression")
            impression = impressions[event.impression_id]
            _require((event.product_id, event.user_id) == (impression.candidate_product_id, impression.user_id), "event/impression product or user mismatch")
            _require(event.request_id == impression.request_id and event.session_id == impression.session_id, "event/impression request or session mismatch")
        if event.event_type == "purchase":
            _require(event.order_id in orders, "purchase event requires order")
            _require(orders[event.order_id].user_id == event.user_id and orders[event.order_id].session_id == event.session_id, "purchase/order mismatch")
            purchase_order_ids.add(event.order_id)
    _require(set(orders) == purchase_order_ids, "order without purchase event")


def tupled(rows: Iterable[object]) -> tuple[object, ...]:
    """Small helper used by generator code to freeze a completed dataset."""
    return tuple(rows)
