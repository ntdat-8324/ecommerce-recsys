"""Generate deterministic user, onboarding-preference, product, and snapshot records."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
from pathlib import Path

from .config import GeneratorConfig
from .models import Product, ProductSnapshot, User, UserPreference
from .randomness import SeededRandom
from .validation import SourceDataset, validate_source_dataset


UTC = timezone.utc
CITIES = ("Ho Chi Minh City", "Ha Noi", "Da Nang", "Can Tho", "Hai Phong")
SHOPPING_GOALS = ("discovery", "best_value", "premium", "gift")
PRICE_TIERS = ("low", "medium", "high")


@dataclass(frozen=True)
class CatalogGenerationReport:
    """Summarize one deterministic catalog/user generation run for quality review."""

    run_id: str
    config_fingerprint: str
    random_seed: int
    history_start_date: date
    history_end_date: date
    row_counts: dict[str, int]
    city_distribution: dict[str, int]
    segment_distribution: dict[str, int]
    preference_count_distribution: dict[int, int]
    category_distribution: dict[int, int]
    price_bucket_distribution: dict[int, int]
    hot_product_popularity_share: float
    snapshot_product_change_rate: float
    snapshot_count: int
    active_status_change_count: int

    def as_dict(self) -> dict[str, object]:
        """Return a JSON-serializable report representation with ISO date strings."""
        payload = asdict(self)
        payload["history_start_date"] = self.history_start_date.isoformat()
        payload["history_end_date"] = self.history_end_date.isoformat()
        return payload


def write_catalog_report(report: CatalogGenerationReport, report_root: str | Path) -> Path:
    """Persist one catalog report beside the run it describes."""
    destination = Path(report_root) / report.run_id
    destination.mkdir(parents=True, exist_ok=True)
    output_path = destination / "catalog_generation_report.json"
    output_path.write_text(json.dumps(report.as_dict(), ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return output_path


@dataclass(frozen=True)
class CatalogGenerationResult:
    """Hold generated source tables where products is the baseline catalog version and one report."""

    users: tuple[User, ...]
    latent_user_traits: tuple["LatentUserTraits", ...]
    preferences: tuple[UserPreference, ...]
    products: tuple[Product, ...]
    snapshots: tuple[ProductSnapshot, ...]
    report: CatalogGenerationReport


@dataclass(frozen=True)
class LatentUserTraits:
    """Keep non-observable synthetic traits internal to generator behavior simulation."""

    user_id: int
    price_sensitivity: float


def category_price_tier(category_id: int) -> str:
    """Map a category deterministically to one of the configured price tiers."""
    return PRICE_TIERS[(category_id - 1) % len(PRICE_TIERS)]


def brand_category_id(brand_id: int, n_categories: int) -> int:
    """Map a catalog brand to exactly one category for consistent product preferences."""
    return ((brand_id - 1) % n_categories) + 1


def price_bucket(price: Decimal) -> int:
    """Convert a positive product price into a coarse global bucket from 1 through 10."""
    thresholds = (10, 25, 50, 100, 150, 250, 400, 600, 800)
    return next((index + 1 for index, threshold in enumerate(thresholds) if price <= threshold), 10)


def _money(value: float) -> Decimal:
    """Round a generated numeric price into the contract's two-decimal money format."""
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _timestamp_on_day(day: date, rng: SeededRandom) -> datetime:
    """Generate one UTC timestamp at a deterministic random second within a date."""
    seconds = rng.randint(0, 86_399)
    return datetime.combine(day, time.min, tzinfo=UTC) + timedelta(seconds=seconds)


def _history_end(config: GeneratorConfig) -> date:
    """Return the inclusive end date of the configured historical period."""
    return config.history_start_date + timedelta(days=config.days_history - 1)


def _city_weights(config: GeneratorConfig) -> tuple[float, ...]:
    """Build city weights whose first city owns the configured top-city share."""
    remainder = (1 - config.top_city_share) / (len(CITIES) - 1)
    return (config.top_city_share,) + (remainder,) * (len(CITIES) - 1)


def _category_weights(n_categories: int) -> tuple[float, ...]:
    """Create a Zipf-like category distribution so catalog has realistic concentration."""
    return tuple(1 / rank**1.15 for rank in range(1, n_categories + 1))


def _segment_signup_date(segment: str, config: GeneratorConfig, rng: SeededRandom) -> date:
    """Generate signup dates where new users are concentrated near history end."""
    history_end = _history_end(config)
    if segment == "new":
        earliest = max(config.history_start_date, history_end - timedelta(days=config.new_user_signup_window_days - 1))
    elif segment == "vip":
        earliest = config.history_start_date
        history_end = config.history_start_date + timedelta(days=max(1, config.days_history * 2 // 3))
    else:
        earliest = config.history_start_date
    return earliest + timedelta(days=rng.randint(0, (history_end - earliest).days))


def _price_sensitivity(segment: str, rng: SeededRandom) -> float:
    """Generate segment-dependent bounded price sensitivity for later conversion logic."""
    parameters = {"new": (3.5, 2.0), "regular": (2.5, 2.5), "vip": (1.5, 4.5)}
    alpha, beta = parameters[segment]
    return round(rng.betavariate(alpha, beta), 4)


def _brands_for_category(category_id: int, config: GeneratorConfig) -> tuple[int, ...]:
    """Return the deterministic subset of brand IDs assigned to a category."""
    return tuple(
        brand_id for brand_id in range(1, config.n_brands + 1)
        if brand_category_id(brand_id, config.n_categories) == category_id
    )


def _generate_users(config: GeneratorConfig, rng: SeededRandom) -> tuple[tuple[User, ...], tuple[LatentUserTraits, ...]]:
    """Generate observable user profiles and separate latent traits for later simulation."""
    segments = tuple(config.segment_weights)
    segment_weights = tuple(config.segment_weights[segment] for segment in segments)
    history_end = _history_end(config)
    users: list[User] = []
    latent_traits: list[LatentUserTraits] = []
    for user_id in range(1, config.n_users + 1):
        segment = rng.choices(segments, segment_weights)
        signup_date = _segment_signup_date(segment, config, rng)
        signup_ts = _timestamp_on_day(signup_date, rng)
        updated_ts = max(signup_ts, _timestamp_on_day(history_end, rng))
        users.append(User(
            user_id=user_id,
            signup_ts=signup_ts,
            city=rng.choices(CITIES, _city_weights(config)),
            segment=segment,
            age_bucket=rng.randint(2, 6),
            is_active=rng.random() < config.active_user_rate,
            created_ts=signup_ts,
            updated_ts=updated_ts,
        ))
        latent_traits.append(LatentUserTraits(user_id=user_id, price_sensitivity=_price_sensitivity(segment, rng)))
    return tuple(users), tuple(latent_traits)


def _generate_products(config: GeneratorConfig, rng: SeededRandom) -> tuple[Product, ...]:
    """Generate catalog products with category-bound brands/prices and hot-item weights."""
    categories = tuple(range(1, config.n_categories + 1))
    hot_count = max(1, round(config.n_products * config.hot_product_fraction))
    hot_ids = set(rng.sample(list(range(1, config.n_products + 1)), hot_count))
    raw_weights: dict[int, float] = {}
    for product_id in range(1, config.n_products + 1):
        raw_weights[product_id] = rng.uniform(1.0, 2.0) if product_id in hot_ids else rng.uniform(0.2, 1.0)
    hot_total = sum(raw_weights[product_id] for product_id in hot_ids)
    cold_ids = set(raw_weights) - hot_ids
    cold_total = sum(raw_weights[product_id] for product_id in cold_ids)
    products: list[Product] = []
    for product_id in range(1, config.n_products + 1):
        category_id = rng.choices(categories, _category_weights(config.n_categories))
        brand_id = rng.choices(_brands_for_category(category_id, config), [1.0] * len(_brands_for_category(category_id, config)))
        lower, upper = config.category_price_bands[category_price_tier(category_id)]
        base_price = _money(rng.uniform(lower, upper))
        popularity = raw_weights[product_id]
        if product_id in hot_ids:
            popularity = popularity / hot_total * config.hot_product_interaction_share
        else:
            popularity = popularity / cold_total * (1 - config.hot_product_interaction_share)
        created_date = config.history_start_date + timedelta(days=rng.randint(0, max(0, config.days_history // 3)))
        created_ts = _timestamp_on_day(created_date, rng)
        products.append(Product(
            product_id=product_id,
            product_name=f"Product {product_id:05d}",
            category_id=category_id,
            category_name=f"Category {category_id:02d}",
            brand_id=brand_id,
            brand_name=f"Brand {brand_id:03d}",
            base_price=base_price,
            current_price=base_price,
            price_bucket=price_bucket(base_price),
            popularity_weight=round(popularity, 8),
            is_active=True,
            created_ts=created_ts,
            updated_ts=created_ts,
        ))
    return tuple(products)


def _generate_preferences(
    users: tuple[User, ...], latent_traits_by_user_id: dict[int, LatentUserTraits], config: GeneratorConfig, rng: SeededRandom,
) -> tuple[UserPreference, ...]:
    """Generate onboarding preferences using internal latent traits without exposing them as source data."""
    categories = tuple(range(1, config.n_categories + 1))
    preferences: list[UserPreference] = []
    for user in users:
        count = rng.randint(*config.onboarding_preferences_per_user)
        category_id = rng.choices(categories, _category_weights(config.n_categories))
        brand_id = rng.choices(_brands_for_category(category_id, config), [1.0] * len(_brands_for_category(category_id, config)))
        desired_bucket = min(10, max(1, round(10 - latent_traits_by_user_id[user.user_id].price_sensitivity * 8)))
        goal_weights = {
            "new": (0.50, 0.25, 0.05, 0.20),
            "regular": (0.25, 0.45, 0.10, 0.20),
            "vip": (0.10, 0.20, 0.55, 0.15),
        }[user.segment]
        candidates = [
            ("category", str(category_id), 0.9),
            ("brand", str(brand_id), 0.7),
            ("price_bucket", str(desired_bucket), 0.6),
            ("shopping_goal", rng.choices(SHOPPING_GOALS, goal_weights), 0.5),
        ]
        for preference_type, value, weight in candidates[:count]:
            preferences.append(UserPreference(
                user_preference_id=f"up-{user.user_id}-{preference_type}-{value}-onboarding",
                user_id=user.user_id,
                preference_type=preference_type,
                preference_value=value,
                preference_weight=weight,
                source="onboarding",
                created_ts=user.signup_ts,
                updated_ts=user.signup_ts,
            ))
    return tuple(preferences)


def _snapshot_record(
    product: Product, timestamp: datetime, current_price: Decimal, popularity_weight: float,
    is_active: bool, change_reason: str, campaign_id: str | None,
) -> ProductSnapshot:
    """Build one effective-dated product state transition from validated synthetic values."""
    return ProductSnapshot(
        product_snapshot_id=f"ps-{product.product_id}-{timestamp.strftime('%Y%m%d%H%M%S')}",
        product_id=product.product_id,
        snapshot_timestamp=timestamp,
        current_price=current_price,
        price_bucket=price_bucket(current_price),
        popularity_weight=round(max(0.00000001, popularity_weight), 8),
        is_active=is_active,
        change_reason=change_reason,  # type: ignore[arg-type]
        campaign_id=campaign_id,
        created_ts=timestamp,
        snapshot_date=timestamp.date(),
    )


def _generate_snapshots(products: tuple[Product, ...], config: GeneratorConfig, rng: SeededRandom) -> tuple[ProductSnapshot, ...]:
    """Generate one or more valid product state transitions for a configured product subset."""
    change_count = round(len(products) * config.product_snapshot_change_rate)
    changed_products = rng.sample(list(products), change_count) if change_count else []
    snapshots: list[ProductSnapshot] = []
    history_end = _history_end(config)
    for product in changed_products:
        first_day = product.created_ts.date()
        change_day = first_day + timedelta(days=rng.randint(0, (history_end - first_day).days))
        scenario = rng.choices(
            ("price_update", "flash_sale", "popularity_update", "deactivated", "deactivate_reactivate"),
            (0.45, 0.20, 0.25, 0.05, 0.05),
        )
        change_fraction = rng.uniform(*config.price_change_min_max)
        changed_price = _money(float(product.current_price) * (1 + change_fraction))
        snapshot_ts = max(_timestamp_on_day(change_day, rng), product.created_ts)
        changed_popularity = product.popularity_weight * rng.uniform(0.7, 1.5)
        if scenario != "deactivate_reactivate" or change_day == history_end:
            snapshots.append(_snapshot_record(
                product,
                snapshot_ts,
                changed_price,
                changed_popularity,
                scenario not in {"deactivated", "deactivate_reactivate"},
                "deactivated" if scenario == "deactivate_reactivate" else scenario,
                "flash-sale-01" if scenario == "flash_sale" else None,
            ))
            continue
        deactivate_day = change_day
        reactivate_day = min(history_end, deactivate_day + timedelta(days=rng.randint(1, min(7, (history_end - deactivate_day).days))))
        deactivate_ts = snapshot_ts
        reactivate_ts = max(_timestamp_on_day(reactivate_day, rng), deactivate_ts + timedelta(seconds=1))
        snapshots.append(_snapshot_record(
            product, deactivate_ts, product.base_price, product.popularity_weight, False, "deactivated", None,
        ))
        snapshots.append(_snapshot_record(
            product, reactivate_ts, changed_price, changed_popularity, True, "reactivated", None,
        ))
    return tuple(snapshots)


def _build_report(
    config: GeneratorConfig,
    users: tuple[User, ...],
    preferences: tuple[UserPreference, ...],
    products: tuple[Product, ...],
    snapshots: tuple[ProductSnapshot, ...],
) -> CatalogGenerationReport:
    """Aggregate generated records into a reproducible catalog quality summary."""
    preference_counts = Counter(preference.user_id for preference in preferences)
    hot_count = max(1, round(len(products) * config.hot_product_fraction))
    popularity_sorted = sorted(products, key=lambda product: product.popularity_weight, reverse=True)
    total_popularity = sum(product.popularity_weight for product in products)
    hot_share = sum(product.popularity_weight for product in popularity_sorted[:hot_count]) / total_popularity
    return CatalogGenerationReport(
        run_id=f"catalog-{config.random_seed}-{config.fingerprint()[:12]}",
        config_fingerprint=config.fingerprint(),
        random_seed=config.random_seed,
        history_start_date=config.history_start_date,
        history_end_date=_history_end(config),
        row_counts={
            "users": len(users), "user_preferences": len(preferences), "products": len(products), "product_snapshots": len(snapshots),
        },
        city_distribution=dict(sorted(Counter(user.city for user in users).items())),
        segment_distribution=dict(sorted(Counter(user.segment for user in users).items())),
        preference_count_distribution=dict(sorted(Counter(preference_counts.values()).items())),
        category_distribution=dict(sorted(Counter(product.category_id for product in products).items())),
        price_bucket_distribution=dict(sorted(Counter(product.price_bucket for product in products).items())),
        hot_product_popularity_share=round(hot_share, 6),
        snapshot_product_change_rate=round(len({snapshot.product_id for snapshot in snapshots}) / len(products), 6),
        snapshot_count=len(snapshots),
        active_status_change_count=sum(snapshot.change_reason in {"deactivated", "reactivated"} for snapshot in snapshots),
    )


def generate_catalog(config: GeneratorConfig) -> CatalogGenerationResult:
    """Generate and validate the four catalog and user source tables."""
    rng = SeededRandom(config.random_seed)
    users, latent_user_traits = _generate_users(config, rng)
    base_products = _generate_products(config, rng)
    preferences = _generate_preferences(users, {trait.user_id: trait for trait in latent_user_traits}, config, rng)
    snapshots = _generate_snapshots(base_products, config, rng)
    validate_source_dataset(SourceDataset(users, preferences, base_products, snapshots, (), (), (), (), (), ()))
    report = _build_report(config, users, preferences, base_products, snapshots)
    return CatalogGenerationResult(users, latent_user_traits, preferences, base_products, snapshots, report)
