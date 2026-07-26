"""Generate clean, deterministic e-commerce recommendation funnels by historical day.

This module deliberately creates only relationally valid business records.
Persistence, duplicate injection, schema evolution, and stream delivery are separate
concerns implemented after the clean causal funnel has been verified.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
from pathlib import Path
from typing import TYPE_CHECKING, Iterator, Sequence

from .config import GeneratorConfig
from .models import (
    BehaviorEvent,
    Order,
    OrderItem,
    Product,
    ProductSnapshot,
    RecommendationImpression,
    RecommendationRequest,
    Session,
    User,
    UserPreference,
)
from .randomness import SeededRandom
from .validation import SourceDataset, validate_source_dataset


if TYPE_CHECKING:
    from .catalog import CatalogGenerationResult


UTC = timezone.utc
SURFACES = ("homepage", "pdp", "cart")
DEVICES = ("mobile", "desktop", "tablet")


@dataclass(frozen=True)
class FunnelDayReport:
    """Summarize one clean historical funnel day before fault injection or persistence."""

    event_date: date
    session_count: int
    request_count: int
    impression_count: int
    view_count: int
    cart_count: int
    purchase_count: int
    order_count: int
    order_item_count: int
    click_through_rate: float
    purchase_conversion_rate: float
    active_user_count_by_segment: dict[str, int]
    purchase_user_count_by_segment: dict[str, int]

    def as_dict(self) -> dict[str, object]:
        """Return a JSON-serializable daily report with an ISO date."""
        payload = asdict(self)
        payload["event_date"] = self.event_date.isoformat()
        return payload


def write_funnel_reports(reports: tuple[FunnelDayReport, ...], report_root: str | Path, run_id: str) -> Path:
    """Persist ordered clean-funnel reports under the corresponding run directory."""
    destination = Path(report_root) / run_id
    destination.mkdir(parents=True, exist_ok=True)
    output_path = destination / "clean_funnel_report.json"
    output_path.write_text(
        json.dumps([report.as_dict() for report in reports], ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return output_path


@dataclass(frozen=True)
class ProductState:
    """Represent the product attributes effective at one recommendation/event timestamp."""

    product_id: int
    category_id: int
    brand_id: int
    current_price: Decimal
    price_bucket: int
    popularity_weight: float
    is_active: bool
    campaign_id: str | None


@dataclass(frozen=True)
class FunnelDayResult:
    """Hold the six clean funnel tables and a summary for one historical UTC date."""

    event_date: date
    sessions: tuple[Session, ...]
    requests: tuple[RecommendationRequest, ...]
    impressions: tuple[RecommendationImpression, ...]
    events: tuple[BehaviorEvent, ...]
    orders: tuple[Order, ...]
    order_items: tuple[OrderItem, ...]
    report: FunnelDayReport

    def as_source_dataset(self, catalog: "CatalogGenerationResult") -> SourceDataset:
        """Combine this day with catalog tables so the shared source validator can run."""
        return SourceDataset(
            catalog.users,
            catalog.preferences,
            catalog.products,
            catalog.snapshots,
            self.sessions,
            self.requests,
            self.impressions,
            self.events,
            self.orders,
            self.order_items,
        )


@dataclass(frozen=True)
class _PurchaseIntent:
    """Keep a successful conversion until its session-level order can be constructed."""

    impression: RecommendationImpression
    state: ProductState
    event_timestamp: datetime
    device_type: str
    campaign_id: str | None


@dataclass(frozen=True)
class LifecyclePlan:
    """Hold deterministic daily activity and minimum-history purchase commitments by user."""

    active_user_ids_by_date: dict[date, frozenset[int]]
    vip_purchase_priority_by_date: dict[date, frozenset[int]]


class ProductStateResolver:
    """Resolve a product's initial or latest snapshot state without reading future catalog data."""

    def __init__(self, base_products: Sequence[Product], snapshots: Sequence[ProductSnapshot]) -> None:
        """Index immutable baseline products and snapshots by product ID and effective timestamp."""
        self._base_products = {product.product_id: product for product in base_products}
        snapshots_by_product: dict[int, list[ProductSnapshot]] = defaultdict(list)
        for snapshot in snapshots:
            snapshots_by_product[snapshot.product_id].append(snapshot)
        self._snapshots_by_product = {
            product_id: tuple(sorted(rows, key=lambda row: row.snapshot_timestamp))
            for product_id, rows in snapshots_by_product.items()
        }

    def at(self, product_id: int, timestamp: datetime) -> ProductState | None:
        """Return state effective at ``timestamp``, or None before the product was created."""
        product = self._base_products[product_id]
        if timestamp < product.created_ts:
            return None
        latest: ProductSnapshot | None = None
        for snapshot in self._snapshots_by_product.get(product_id, ()):
            if snapshot.snapshot_timestamp > timestamp:
                break
            latest = snapshot
        if latest is None:
            return ProductState(
                product_id=product.product_id,
                category_id=product.category_id,
                brand_id=product.brand_id,
                current_price=product.base_price,
                price_bucket=product.price_bucket,
                popularity_weight=product.popularity_weight,
                is_active=product.is_active,
                campaign_id=None,
            )
        return ProductState(
            product_id=product.product_id,
            category_id=product.category_id,
            brand_id=product.brand_id,
            current_price=latest.current_price,
            price_bucket=latest.price_bucket,
            popularity_weight=latest.popularity_weight,
            is_active=latest.is_active,
            campaign_id=latest.campaign_id,
        )


def _history_end(config: GeneratorConfig) -> date:
    """Return the inclusive final date of the configured history."""
    return config.history_start_date + timedelta(days=config.days_history - 1)


def _money(value: Decimal) -> Decimal:
    """Quantize a Decimal amount to the source contract's two decimal places."""
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _clamp_probability(value: float) -> float:
    """Keep a structural conversion probability inside the valid closed interval."""
    return max(0.0, min(1.0, value))


def _payload_hash(event_id: str, event_type: str, timestamp: datetime) -> str:
    """Create a stable hash for a clean event payload without exposing implementation state."""
    return hashlib.sha256(f"{event_id}|{event_type}|{timestamp.isoformat()}".encode("utf-8")).hexdigest()


def _preferences_by_user(preferences: Sequence[UserPreference]) -> dict[int, dict[str, set[str]]]:
    """Index declared preference values by user and preference type for fast funnel lookup."""
    result: dict[int, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for preference in preferences:
        result[preference.user_id][preference.preference_type].add(preference.preference_value)
    return {user_id: {kind: set(values) for kind, values in kinds.items()} for user_id, kinds in result.items()}


def _state_matches_preferences(state: ProductState, preferences: dict[str, set[str]]) -> bool:
    """Return whether category or brand onboarding preference matches a candidate product."""
    return str(state.category_id) in preferences.get("category", set()) or str(state.brand_id) in preferences.get("brand", set())


def _price_compatibility(state: ProductState, preferences: dict[str, set[str]]) -> float:
    """Score how closely a product bucket matches the user's declared price bucket."""
    values = preferences.get("price_bucket", set())
    if not values:
        return 1.0
    desired = int(next(iter(values)))
    distance = abs(state.price_bucket - desired)
    return max(0.55, 1.15 - distance * 0.10)


def _choose_surface(rng: SeededRandom) -> str:
    """Draw a recommendation surface with homepage as the common entry point."""
    return rng.choices(SURFACES, (0.60, 0.28, 0.12))


def _choose_device(rng: SeededRandom) -> str:
    """Draw a realistic client device type for a recommendation request."""
    return rng.choices(DEVICES, (0.70, 0.25, 0.05))


def _available_states(
    resolver: ProductStateResolver, product_ids: Sequence[int], timestamp: datetime,
) -> tuple[ProductState, ...]:
    """Return only products created and active at the requested historical timestamp."""
    states = [resolver.at(product_id, timestamp) for product_id in product_ids]
    return tuple(state for state in states if state is not None and state.is_active)


def _weighted_pick_without_replacement(
    states: Sequence[ProductState], count: int, rng: SeededRandom,
) -> list[ProductState]:
    """Pick unique product states by popularity while retaining deterministic random behavior."""
    remaining = list(states)
    selected: list[ProductState] = []
    for _ in range(min(count, len(remaining))):
        chosen = rng.choices(remaining, [state.popularity_weight for state in remaining])
        selected.append(chosen)
        remaining.remove(chosen)
    return selected


def _select_candidates(
    states: Sequence[ProductState], preferences: dict[str, set[str]], context_category_id: int | None,
    candidate_count: int, rng: SeededRandom,
) -> list[tuple[ProductState, str]]:
    """Select unique preference, similar-category, and popular candidates for one request."""
    if len(states) < candidate_count:
        raise ValueError("not enough active products at request time to satisfy impressions_per_request")
    selected: list[tuple[ProductState, str]] = []
    chosen_ids: set[int] = set()
    sources: tuple[tuple[str, Sequence[ProductState]], ...] = (
        ("preference", tuple(state for state in states if _state_matches_preferences(state, preferences))),
        ("similar_category", tuple(state for state in states if state.category_id == context_category_id)),
        ("popular", states),
    )
    for source, pool in sources:
        if len(selected) >= candidate_count or not pool:
            continue
        remaining_slots = candidate_count - len(selected)
        target = remaining_slots if source == "popular" else max(1, round(candidate_count * (0.50 if source == "preference" else 0.25)))
        eligible = [state for state in pool if state.product_id not in chosen_ids]
        for state in _weighted_pick_without_replacement(eligible, min(target, remaining_slots), rng):
            selected.append((state, source))
            chosen_ids.add(state.product_id)
    if len(selected) < candidate_count:
        fallback = [state for state in states if state.product_id not in chosen_ids]
        for state in _weighted_pick_without_replacement(fallback, candidate_count - len(selected), rng):
            selected.append((state, "popular"))
            chosen_ids.add(state.product_id)
    return selected


def _conversion_probabilities(
    user: User, price_sensitivity: float, state: ProductState, preferences: dict[str, set[str]],
    rank_position: int, surface: str, campaign_id: str | None, max_popularity: float, config: GeneratorConfig,
    force_purchase: bool = False,
) -> tuple[float, float, float]:
    """Calculate dependent view, cart, and purchase probabilities from domain factors."""
    if force_purchase:
        return (1.0, 1.0, 1.0)
    segment_multiplier = {"new": 0.86, "regular": 1.0, "vip": 1.18}[user.segment]
    match_multiplier = 1.35 if _state_matches_preferences(state, preferences) else 0.82
    price_multiplier = _price_compatibility(state, preferences)
    rank_multiplier = max(0.55, 1.15 - (rank_position - 1) * 0.08)
    popularity_multiplier = 0.85 + 0.30 * (state.popularity_weight / max_popularity)
    surface_multiplier = {"homepage": 1.0, "pdp": 1.12, "cart": 1.22}[surface]
    campaign_multiplier = 1.15 if campaign_id else 1.0
    view = config.view_after_impression_base * segment_multiplier * match_multiplier * rank_multiplier * popularity_multiplier * surface_multiplier
    cart = config.cart_after_view_base * match_multiplier * price_multiplier * surface_multiplier * campaign_multiplier
    price_penalty = 1 - price_sensitivity * max(0, state.price_bucket - 4) * 0.055
    purchase = config.purchase_after_cart_base * segment_multiplier * price_multiplier * price_penalty * campaign_multiplier
    return (_clamp_probability(view), _clamp_probability(cart), _clamp_probability(purchase))


def _event(
    event_id: str, event_type: str, timestamp: datetime, user_id: int, session_id: str,
    request: RecommendationRequest, impression: RecommendationImpression, state: ProductState,
    order_id: str | None,
) -> BehaviorEvent:
    """Build one clean behavior event whose source and ingestion timestamps equal event time."""
    return BehaviorEvent(
        event_id=event_id,
        event_type=event_type,  # type: ignore[arg-type]
        event_timestamp=timestamp,
        created_ts=timestamp,
        ingestion_ts=timestamp,
        user_id=user_id,
        session_id=session_id,
        product_id=state.product_id,
        category_id=state.category_id,
        brand_id=state.brand_id,
        request_id=request.request_id,
        impression_id=impression.impression_id,
        order_id=order_id,
        price=state.current_price,
        quantity=1,
        page_context=request.surface,
        rank_position=impression.rank_position,
        device_type=request.device_type,
        campaign_id=request.campaign_id or state.campaign_id,
        payload_hash=_payload_hash(event_id, event_type, timestamp),
        event_date=timestamp.date(),
        schema_version=2,
    )


def _day_report(
    event_date: date, sessions: Sequence[Session], requests: Sequence[RecommendationRequest],
    impressions: Sequence[RecommendationImpression], events: Sequence[BehaviorEvent], orders: Sequence[Order],
    order_items: Sequence[OrderItem], users_by_id: dict[int, User],
) -> FunnelDayReport:
    """Calculate monotonic funnel counts and rates for one clean generation day."""
    view_count = sum(event.event_type == "view" for event in events)
    cart_count = sum(event.event_type == "add_to_cart" for event in events)
    purchase_count = sum(event.event_type == "purchase" for event in events)
    impression_count = len(impressions)
    active_user_ids = {session.user_id for session in sessions}
    purchase_user_ids = {event.user_id for event in events if event.event_type == "purchase"}
    segments = ("new", "regular", "vip")
    return FunnelDayReport(
        event_date=event_date,
        session_count=len(sessions),
        request_count=len(requests),
        impression_count=impression_count,
        view_count=view_count,
        cart_count=cart_count,
        purchase_count=purchase_count,
        order_count=len(orders),
        order_item_count=len(order_items),
        click_through_rate=round(view_count / impression_count, 6) if impression_count else 0.0,
        purchase_conversion_rate=round(purchase_count / impression_count, 6) if impression_count else 0.0,
        active_user_count_by_segment={
            segment: sum(users_by_id[user_id].segment == segment for user_id in active_user_ids) for segment in segments
        },
        purchase_user_count_by_segment={
            segment: sum(users_by_id[user_id].segment == segment for user_id in purchase_user_ids) for segment in segments
        },
    )


def generate_funnel_day(
    catalog: "CatalogGenerationResult", config: GeneratorConfig, event_date: date, rng: SeededRandom,
    resolver: ProductStateResolver | None = None, lifecycle_plan: LifecyclePlan | None = None,
) -> FunnelDayResult:
    """Generate and validate one clean, relationally correct funnel day from catalog inputs."""
    if not config.history_start_date <= event_date <= _history_end(config):
        raise ValueError("event_date must be inside the configured history window")
    resolver = resolver or ProductStateResolver(catalog.products, catalog.snapshots)
    preferences_by_user = _preferences_by_user(catalog.preferences)
    traits_by_user = {trait.user_id: trait for trait in catalog.latent_user_traits}
    product_ids = tuple(product.product_id for product in catalog.products)
    eligible_users = tuple(
        user for user in catalog.users if user.is_active and user.signup_ts.date() < event_date
    )
    if lifecycle_plan is None:
        activity_draws = rng.random_many(len(eligible_users))
        active_users = [
            user for user, activity_draw in zip(eligible_users, activity_draws, strict=True)
            if bool(activity_draw < min(1.0, config.daily_active_user_rate * config.segment_activity_multipliers[user.segment]))
        ]
        vip_purchase_priority: frozenset[int] = frozenset()
    else:
        active_ids = lifecycle_plan.active_user_ids_by_date.get(event_date, frozenset())
        active_users = [user for user in eligible_users if user.user_id in active_ids]
        vip_purchase_priority = lifecycle_plan.vip_purchase_priority_by_date.get(event_date, frozenset())

    sessions: list[Session] = []
    requests: list[RecommendationRequest] = []
    impressions: list[RecommendationImpression] = []
    events: list[BehaviorEvent] = []
    orders: list[Order] = []
    order_items: list[OrderItem] = []
    day_prefix = event_date.strftime("%Y%m%d")
    for user in active_users:
        base_session_count = rng.randint(*config.sessions_per_active_user)
        session_count = max(1, round(base_session_count * config.segment_session_multipliers[user.segment]))
        for session_number in range(1, session_count + 1):
            session_id = f"s-{day_prefix}-{user.user_id}-{session_number}"
            start_seconds = rng.randint(8 * 3600, 22 * 3600)
            session_start = datetime.combine(event_date, time.min, tzinfo=UTC) + timedelta(seconds=start_seconds)
            session_end = session_start + timedelta(seconds=rng.randint(10 * 60, 45 * 60))
            request_count = rng.randint(*config.requests_per_session)
            purchase_intents: list[_PurchaseIntent] = []
            purchased_product_ids: set[int] = set()
            session_has_view = False
            session_has_cart = False
            campaign_id = (
                f"campaign-{event_date.strftime('%Y%m')}"
                if (event_date - config.history_start_date).days % config.campaign_interval_days == 0
                else None
            )
            for request_number in range(1, request_count + 1):
                offset = max(30, int((session_end - session_start).total_seconds() * request_number / (request_count + 1)))
                request_timestamp = session_start + timedelta(seconds=offset)
                surface = _choose_surface(rng)
                available = _available_states(resolver, product_ids, request_timestamp)
                minimum_candidates = config.impressions_per_request[0]
                if len(available) < minimum_candidates:
                    continue
                context_state = rng.choices(available, [state.popularity_weight for state in available]) if surface == "pdp" else None
                context_category_id = context_state.category_id if context_state else None
                request_id = f"r-{day_prefix}-{user.user_id}-{session_number}-{request_number}"
                request = RecommendationRequest(
                    request_id=request_id,
                    user_id=user.user_id,
                    session_id=session_id,
                    request_timestamp=request_timestamp,
                    surface=surface,  # type: ignore[arg-type]
                    context_product_id=context_state.product_id if context_state else None,
                    context_category_id=context_category_id,
                    device_type=_choose_device(rng),  # type: ignore[arg-type]
                    campaign_id=campaign_id,
                    created_ts=request_timestamp,
                    request_date=event_date,
                )
                candidate_count = rng.randint(*config.impressions_per_request)
                candidate_count = min(candidate_count, len(available))
                candidates = _select_candidates(
                    available, preferences_by_user.get(user.user_id, {}), context_category_id, candidate_count, rng,
                )
                requests.append(request)
                max_popularity = max(state.popularity_weight for state in available)
                for rank_position, (state, source) in enumerate(candidates, 1):
                    impression_timestamp = request_timestamp + timedelta(seconds=rank_position * 2)
                    impression = RecommendationImpression(
                        impression_id=f"i-{day_prefix}-{user.user_id}-{session_number}-{request_number}-{rank_position}",
                        request_id=request.request_id,
                        user_id=user.user_id,
                        session_id=session_id,
                        impression_timestamp=impression_timestamp,
                        candidate_product_id=state.product_id,
                        rank_position=rank_position,
                        candidate_source=source,  # type: ignore[arg-type]
                        surface=request.surface,
                        retrieval_score=round(state.popularity_weight / max_popularity + (0.20 if source == "preference" else 0.0), 6),
                        created_ts=impression_timestamp,
                    )
                    impressions.append(impression)
                    view_probability, cart_probability, purchase_probability = _conversion_probabilities(
                        user,
                        traits_by_user[user.user_id].price_sensitivity,
                        state,
                        preferences_by_user.get(user.user_id, {}),
                        rank_position,
                        request.surface,
                        request.campaign_id or state.campaign_id,
                        max_popularity,
                        config,
                        user.user_id in vip_purchase_priority and not purchase_intents,
                    )
                    view_timestamp = impression_timestamp + timedelta(seconds=5)
                    if rng.random() >= view_probability:
                        continue
                    session_has_view = True
                    events.append(_event(
                        f"evt-{impression.impression_id}-view", "view", view_timestamp, user.user_id, session_id,
                        request, impression, state, None,
                    ))
                    cart_timestamp = view_timestamp + timedelta(seconds=5)
                    if rng.random() >= cart_probability:
                        continue
                    session_has_cart = True
                    events.append(_event(
                        f"evt-{impression.impression_id}-cart", "add_to_cart", cart_timestamp, user.user_id, session_id,
                        request, impression, state, None,
                    ))
                    purchase_timestamp = cart_timestamp + timedelta(seconds=5)
                    if state.product_id in purchased_product_ids or rng.random() >= purchase_probability:
                        continue
                    purchased_product_ids.add(state.product_id)
                    purchase_intents.append(_PurchaseIntent(
                        impression=impression,
                        state=state,
                        event_timestamp=purchase_timestamp,
                        device_type=request.device_type,
                        campaign_id=request.campaign_id or state.campaign_id,
                    ))
            if purchase_intents:
                order_id = f"o-{day_prefix}-{user.user_id}-{session_number}"
                order_timestamp = max(intent.event_timestamp for intent in purchase_intents)
                gross_amount = _money(sum((intent.state.current_price for intent in purchase_intents), Decimal("0")))
                discount_rate = Decimal("0.10") if campaign_id else Decimal("0")
                item_discounts = [_money(intent.state.current_price * discount_rate) for intent in purchase_intents]
                discount_amount = sum(item_discounts, Decimal("0"))
                net_amount = gross_amount - discount_amount
                orders.append(Order(
                    order_id=order_id,
                    user_id=user.user_id,
                    session_id=session_id,
                    order_timestamp=order_timestamp,
                    status="PAID",
                    gross_amount=gross_amount,
                    discount_amount=discount_amount,
                    net_amount=net_amount,
                    coupon_code="CAMPAIGN10" if campaign_id else None,
                    order_date=event_date,
                    created_ts=order_timestamp,
                    updated_ts=order_timestamp,
                ))
                for item_number, (intent, item_discount) in enumerate(zip(purchase_intents, item_discounts, strict=True), 1):
                    events.append(_event(
                        f"evt-{intent.impression.impression_id}-purchase", "purchase", intent.event_timestamp,
                        user.user_id, session_id,
                        next(request for request in requests if request.request_id == intent.impression.request_id),
                        intent.impression, intent.state, order_id,
                    ))
                    order_items.append(OrderItem(
                        order_item_id=f"oi-{order_id}-{item_number}",
                        order_id=order_id,
                        product_id=intent.state.product_id,
                        quantity=1,
                        unit_price=intent.state.current_price,
                        discount_amount=item_discount,
                        line_amount=intent.state.current_price - item_discount,
                        created_ts=order_timestamp,
                    ))
            end_reason = "purchase" if purchase_intents else "abandon" if session_has_cart else "browse" if session_has_view else "bounce"
            sessions.append(Session(
                session_id=session_id,
                user_id=user.user_id,
                session_start_ts=session_start,
                session_end_ts=session_end,
                entry_source="campaign" if campaign_id else rng.choices(("app", "web"), (0.65, 0.35)),  # type: ignore[arg-type]
                session_end_reason=end_reason,  # type: ignore[arg-type]
                created_ts=session_start,
                updated_ts=session_end,
            ))
    report = _day_report(
        event_date, sessions, requests, impressions, events, orders, order_items,
        {user.user_id: user for user in catalog.users},
    )
    _validate_funnel_monotonic(report)
    result = FunnelDayResult(event_date, tuple(sessions), tuple(requests), tuple(impressions), tuple(events), tuple(orders), tuple(order_items), report)
    validate_source_dataset(result.as_source_dataset(catalog))
    return result


def _validate_funnel_monotonic(report: FunnelDayReport) -> None:
    """Reject a generated report if its state-machine counts violate funnel ordering."""
    if not report.impression_count >= report.view_count >= report.cart_count >= report.purchase_count:
        raise ValueError("funnel counts must be monotonic from impression through purchase")
    if report.order_count > report.purchase_count:
        raise ValueError("order count cannot exceed purchase count")


def _history_dates(config: GeneratorConfig) -> tuple[date, ...]:
    """Return every UTC date in configured history for deterministic lifecycle planning."""
    return tuple(config.history_start_date + timedelta(days=offset) for offset in range(config.days_history))


def _build_lifecycle_plan(catalog: "CatalogGenerationResult", config: GeneratorConfig) -> LifecyclePlan:
    """Plan segment-aware activity and guarantee qualified VIPs meaningful prior history."""
    rng = SeededRandom(config.random_seed + 20_021)
    active_by_date: dict[date, set[int]] = {day: set() for day in _history_dates(config)}
    vip_purchase_by_date: dict[date, set[int]] = {day: set() for day in _history_dates(config)}
    history_end = _history_end(config)
    for user in catalog.users:
        if not user.is_active:
            continue
        eligible_days = tuple(day for day in _history_dates(config) if day > user.signup_ts.date())
        activity_probability = min(1.0, config.daily_active_user_rate * config.segment_activity_multipliers[user.segment])
        activity_draws = rng.random_many(len(eligible_days))
        active_days = [
            day for day, activity_draw in zip(eligible_days, activity_draws, strict=True)
            if bool(activity_draw < activity_probability)
        ]
        tenure_days = (history_end - user.signup_ts.date()).days + 1
        is_qualified_vip = user.segment == "vip" and tenure_days >= config.vip_history_min_tenure_days
        if is_qualified_vip and len(active_days) < config.vip_min_history_active_days:
            missing = config.vip_min_history_active_days - len(active_days)
            candidates = [day for day in eligible_days if day not in active_days]
            active_days.extend(rng.sample(candidates, min(missing, len(candidates))))
        for day in active_days:
            active_by_date[day].add(user.user_id)
        if is_qualified_vip and active_days:
            vip_purchase_by_date[rng.choices(active_days, [1.0] * len(active_days))].add(user.user_id)
    return LifecyclePlan(
        active_user_ids_by_date={day: frozenset(user_ids) for day, user_ids in active_by_date.items()},
        vip_purchase_priority_by_date={day: frozenset(user_ids) for day, user_ids in vip_purchase_by_date.items()},
    )


def generate_funnel_history(
    catalog: "CatalogGenerationResult", config: GeneratorConfig, start_date: date | None = None,
    end_date: date | None = None,
) -> Iterator[FunnelDayResult]:
    """Yield clean, deterministic day chunks across a validated inclusive historical date range."""
    start = start_date or config.history_start_date
    end = end_date or _history_end(config)
    if start > end or start < config.history_start_date or end > _history_end(config):
        raise ValueError("funnel date range must be inside configured history and ordered")
    rng = SeededRandom(config.random_seed + 10_031)
    resolver = ProductStateResolver(catalog.products, catalog.snapshots)
    lifecycle_plan = _build_lifecycle_plan(catalog, config)
    current = start
    while current <= end:
        yield generate_funnel_day(catalog, config, current, rng, resolver, lifecycle_plan)
        current += timedelta(days=1)
