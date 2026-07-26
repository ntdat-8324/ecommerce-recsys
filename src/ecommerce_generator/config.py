"""Configuration contract and YAML loading for the synthetic data generator."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

import yaml


class ConfigError(ValueError):
    """Raised when generator configuration violates its contract."""


def load_yaml_mapping(path: str | Path) -> dict[str, Any]:
    """Load one YAML mapping safely and reject empty or non-mapping documents."""
    try:
        payload = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise ConfigError(f"invalid YAML in {path}: {error}") from error
    if not isinstance(payload, dict) or not all(isinstance(key, str) for key in payload):
        raise ConfigError(f"YAML document must be a non-empty string-key mapping: {path}")
    return payload


@dataclass(frozen=True)
class GeneratorConfig:
    """Hold validated scale, distribution, funnel, and fault-injection parameters."""

    profile: str
    random_seed: int
    timezone: str
    history_start_date: date
    days_history: int
    schema_evolution_offset_days: int
    n_users: int
    n_products: int
    n_categories: int
    n_brands: int
    segment_weights: dict[str, float]
    active_user_rate: float
    new_user_signup_window_days: int
    onboarding_preferences_per_user: tuple[int, int]
    category_price_bands: dict[str, tuple[float, float]]
    product_snapshot_change_rate: float
    price_change_min_max: tuple[float, float]
    hot_product_fraction: float
    hot_product_interaction_share: float
    top_city_share: float
    impressions_per_request: tuple[int, int]
    daily_active_user_rate: float
    sessions_per_active_user: tuple[int, int]
    requests_per_session: tuple[int, int]
    campaign_interval_days: int
    segment_activity_multipliers: dict[str, float]
    segment_session_multipliers: dict[str, float]
    vip_min_history_active_days: int
    vip_history_min_tenure_days: int
    view_after_impression_base: float
    cart_after_view_base: float
    purchase_after_cart_base: float
    duplicate_rate_offline: float
    conflicting_duplicate_rate_offline: float
    base_events_per_minute: int
    burst_multiplier: int
    burst_windows: tuple[str, ...]
    late_arrival_rate: float
    late_delay_min_max: tuple[int, int]
    out_of_order_rate: float
    duplicate_rate_stream: float
    source_bucket: str
    lakehouse_bucket: str
    kafka_topic: str

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "GeneratorConfig":
        """Construct and validate a config from a mapping with exactly known keys."""
        expected = set(cls.__dataclass_fields__)
        missing, unknown = expected - set(raw), set(raw) - expected
        if missing or unknown:
            raise ConfigError(f"config keys mismatch; missing={sorted(missing)}, unknown={sorted(unknown)}")
        try:
            config = cls(
                **{
                    **raw,
                    "history_start_date": date.fromisoformat(str(raw["history_start_date"])),
                    "segment_weights": dict(raw["segment_weights"]),
                    "onboarding_preferences_per_user": tuple(raw["onboarding_preferences_per_user"]),
                    "category_price_bands": {
                        name: tuple(bounds) for name, bounds in dict(raw["category_price_bands"]).items()
                    },
                    "price_change_min_max": tuple(raw["price_change_min_max"]),
                    "impressions_per_request": tuple(raw["impressions_per_request"]),
                    "sessions_per_active_user": tuple(raw["sessions_per_active_user"]),
                    "requests_per_session": tuple(raw["requests_per_session"]),
                    "segment_activity_multipliers": dict(raw["segment_activity_multipliers"]),
                    "segment_session_multipliers": dict(raw["segment_session_multipliers"]),
                    "burst_windows": tuple(raw["burst_windows"]),
                    "late_delay_min_max": tuple(raw["late_delay_min_max"]),
                }
            )
        except (TypeError, ValueError) as error:
            raise ConfigError(f"invalid config value: {error}") from error
        config.validate()
        return config

    def validate(self) -> None:
        """Raise ConfigError when a scale, rate, range, or required name is invalid."""
        if self.profile not in {"demo", "stress"}:
            raise ConfigError("profile must be demo or stress")
        if self.timezone != "UTC":
            raise ConfigError("timezone must be UTC")
        if self.random_seed < 0 or self.days_history <= 0:
            raise ConfigError("random_seed must be non-negative and days_history positive")
        if not 0 < self.schema_evolution_offset_days < self.days_history:
            raise ConfigError("schema_evolution_offset_days must be inside history window")
        if min(self.n_users, self.n_products, self.n_categories, self.n_brands, self.base_events_per_minute) <= 0:
            raise ConfigError("all count fields must be positive")
        if set(self.segment_weights) != {"new", "regular", "vip"}:
            raise ConfigError("segment_weights must define new, regular, and vip")
        if any(weight < 0 for weight in self.segment_weights.values()) or not 0.999 <= sum(self.segment_weights.values()) <= 1.001:
            raise ConfigError("segment_weights must be non-negative and sum to 1")
        if not 0 <= self.active_user_rate <= 1:
            raise ConfigError("active_user_rate must be in [0, 1]")
        if not 1 <= self.new_user_signup_window_days <= self.days_history:
            raise ConfigError("new_user_signup_window_days must be inside history window")
        if len(self.onboarding_preferences_per_user) != 2 or min(self.onboarding_preferences_per_user) < 2:
            raise ConfigError("onboarding_preferences_per_user must contain two values >= 2")
        if self.onboarding_preferences_per_user[0] > self.onboarding_preferences_per_user[1]:
            raise ConfigError("onboarding_preferences_per_user must be ordered")
        if set(self.category_price_bands) != {"low", "medium", "high"}:
            raise ConfigError("category_price_bands must define low, medium, and high")
        for name, bounds in self.category_price_bands.items():
            if len(bounds) != 2 or bounds[0] <= 0 or bounds[0] >= bounds[1]:
                raise ConfigError(f"category_price_bands[{name}] must be an ordered positive pair")
        for name in (
            "product_snapshot_change_rate", "hot_product_fraction", "hot_product_interaction_share",
            "top_city_share", "daily_active_user_rate", "view_after_impression_base", "cart_after_view_base",
            "purchase_after_cart_base", "duplicate_rate_offline", "conflicting_duplicate_rate_offline",
            "late_arrival_rate", "out_of_order_rate", "duplicate_rate_stream",
        ):
            if not 0 <= getattr(self, name) <= 1:
                raise ConfigError(f"{name} must be in [0, 1]")
        if self.conflicting_duplicate_rate_offline > self.duplicate_rate_offline:
            raise ConfigError("conflicting_duplicate_rate_offline cannot exceed duplicate_rate_offline")
        if len(self.price_change_min_max) != 2 or self.price_change_min_max[0] > self.price_change_min_max[1]:
            raise ConfigError("price_change_min_max must be an ordered pair")
        if len(self.impressions_per_request) != 2 or min(self.impressions_per_request) <= 0:
            raise ConfigError("impressions_per_request must contain two positive values")
        if self.impressions_per_request[0] > self.impressions_per_request[1]:
            raise ConfigError("impressions_per_request must be ordered")
        for name, bounds in (
            ("sessions_per_active_user", self.sessions_per_active_user),
            ("requests_per_session", self.requests_per_session),
        ):
            if len(bounds) != 2 or min(bounds) <= 0 or bounds[0] > bounds[1]:
                raise ConfigError(f"{name} must contain two ordered positive values")
        if self.campaign_interval_days <= 0:
            raise ConfigError("campaign_interval_days must be positive")
        for name, multipliers in (
            ("segment_activity_multipliers", self.segment_activity_multipliers),
            ("segment_session_multipliers", self.segment_session_multipliers),
        ):
            if set(multipliers) != {"new", "regular", "vip"} or any(value <= 0 for value in multipliers.values()):
                raise ConfigError(f"{name} must define positive new, regular, and vip values")
        if self.vip_min_history_active_days <= 0 or self.vip_history_min_tenure_days <= 0:
            raise ConfigError("VIP history minimums must be positive")
        if self.vip_min_history_active_days >= self.days_history or self.vip_history_min_tenure_days > self.days_history:
            raise ConfigError("VIP history minimums must fit inside days_history")
        if self.burst_multiplier < 1 or not self.burst_windows:
            raise ConfigError("burst_multiplier must be >= 1 and burst_windows cannot be empty")
        if len(self.late_delay_min_max) != 2 or min(self.late_delay_min_max) < 0:
            raise ConfigError("late_delay_min_max must contain two non-negative values")
        if self.late_delay_min_max[0] > self.late_delay_min_max[1]:
            raise ConfigError("late_delay_min_max must be ordered")
        if not all((self.source_bucket, self.lakehouse_bucket, self.kafka_topic)):
            raise ConfigError("storage/topic names cannot be empty")

    def fingerprint(self) -> str:
        """Return a stable SHA-256 fingerprint for run identity and report provenance."""
        payload = {
            name: value.isoformat() if isinstance(value, date) else value
            for name, value in self.__dict__.items()
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=list).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


def load_generator_config(path: str | Path) -> GeneratorConfig:
    """Load a YAML config file and return its validated domain object."""
    return GeneratorConfig.from_mapping(load_yaml_mapping(path))
