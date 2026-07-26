"""Inject deterministic offline and streaming data problems into clean behavior events.

The module intentionally keeps fault injection separate from the clean business funnel.
It returns raw records and delivery schedules for later storage or platform adapters;
it does not connect to MinIO, PostgreSQL, Kafka, Spark, or Flink.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
from typing import Sequence

from .config import GeneratorConfig
from .models import BehaviorEvent
from .randomness import SeededRandom


UTC = timezone.utc


@dataclass(frozen=True)
class StreamDelivery:
    """Pair one raw stream event with a deterministic producer delivery timestamp."""

    event: BehaviorEvent
    delivery_timestamp: datetime
    is_burst_delivery: bool


@dataclass(frozen=True)
class IssueInjectionReport:
    """Summarize observed fault counts and stream burst shape for one generator run."""

    input_event_count: int
    offline_event_count: int
    offline_exact_duplicate_count: int
    offline_conflicting_duplicate_count: int
    schema_v1_count: int
    schema_v2_count: int
    stream_event_count: int
    stream_duplicate_count: int
    late_event_count: int
    out_of_order_event_count: int
    burst_peak_events_per_minute: int
    burst_baseline_events_per_minute: int
    observed_burst_multiplier: float

    def as_dict(self) -> dict[str, int | float]:
        """Return a JSON-ready report dictionary without custom runtime types."""
        return self.__dict__.copy()


@dataclass(frozen=True)
class IssueInjectionResult:
    """Hold raw offline/stream event variants, delivery schedule, and one measured report."""

    offline_events: tuple[BehaviorEvent, ...]
    stream_events: tuple[BehaviorEvent, ...]
    stream_deliveries: tuple[StreamDelivery, ...]
    report: IssueInjectionReport


def _payload_hash(event: BehaviorEvent, price: Decimal) -> str:
    """Return a stable payload hash that changes when a conflicting duplicate changes price."""
    payload = f"{event.event_id}|{event.event_type}|{event.event_timestamp.isoformat()}|{price}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _schema_versioned(events: Sequence[BehaviorEvent], config: GeneratorConfig) -> list[BehaviorEvent]:
    """Apply the configured v1/v2 cutoff while preserving each event's business timestamp."""
    cutoff_date = config.history_start_date + timedelta(days=config.schema_evolution_offset_days)
    return [
        replace(event, device_type=None, campaign_id=None, schema_version=1)
        if event.event_date < cutoff_date
        else replace(event, schema_version=2)
        for event in events
    ]


def _offline_duplicates(events: Sequence[BehaviorEvent], config: GeneratorConfig, rng: SeededRandom) -> tuple[list[BehaviorEvent], int, int]:
    """Append configured exact and conflicting duplicates without modifying canonical source rows."""
    duplicate_count = round(len(events) * config.duplicate_rate_offline)
    conflicting_count = round(len(events) * config.conflicting_duplicate_rate_offline)
    selected = rng.sample(events, duplicate_count) if duplicate_count else []
    conflicts = {event.event_id for event in rng.sample(selected, min(conflicting_count, len(selected)))}
    duplicates: list[BehaviorEvent] = []
    for event in selected:
        if event.event_id not in conflicts:
            duplicates.append(event)
            continue
        changed_price = event.price + Decimal("0.01")
        duplicates.append(replace(
            event,
            price=changed_price,
            payload_hash=_payload_hash(event, changed_price),
            created_ts=event.created_ts + timedelta(seconds=1),
            ingestion_ts=event.ingestion_ts + timedelta(seconds=1),
        ))
    return list(events) + duplicates, len(duplicates) - len(conflicts), len(conflicts)


def _late_and_out_of_order(events: Sequence[BehaviorEvent], config: GeneratorConfig, rng: SeededRandom) -> tuple[list[BehaviorEvent], int, int]:
    """Delay source/ingestion timestamps while retaining immutable business event time and IDs."""
    late_count = round(len(events) * config.late_arrival_rate)
    late_event_ids = {event.event_id for event in rng.sample(events, late_count)} if late_count else set()
    delayed: list[BehaviorEvent] = []
    for event in events:
        if event.event_id not in late_event_ids:
            delayed.append(event)
            continue
        delay_minutes = rng.randint(*config.late_delay_min_max)
        delayed_timestamp = event.event_timestamp + timedelta(minutes=delay_minutes)
        delayed.append(replace(event, created_ts=delayed_timestamp, ingestion_ts=delayed_timestamp))
    remaining = [event for event in delayed if event.event_id not in late_event_ids]
    out_of_order_count = round(len(events) * config.out_of_order_rate)
    out_of_order_ids = {event.event_id for event in rng.sample(remaining, min(out_of_order_count, len(remaining)))} if remaining else set()
    output = [
        replace(event, ingestion_ts=event.ingestion_ts + timedelta(minutes=rng.randint(1, 10)))
        if event.event_id in out_of_order_ids
        else event
        for event in delayed
    ]
    return output, len(late_event_ids), len(out_of_order_ids)


def _stream_duplicates(events: Sequence[BehaviorEvent], config: GeneratorConfig, rng: SeededRandom) -> tuple[list[BehaviorEvent], int]:
    """Append replay records with the same event ID and a later ingestion timestamp for stateful dedup tests."""
    duplicate_count = round(len(events) * config.duplicate_rate_stream)
    selected = rng.sample(events, duplicate_count) if duplicate_count else []
    replays = [
        replace(
            event,
            created_ts=event.created_ts + timedelta(seconds=1),
            ingestion_ts=event.ingestion_ts + timedelta(seconds=1),
        )
        for event in selected
    ]
    return list(events) + replays, len(replays)


def _parse_window_start(window: str) -> time:
    """Parse the start portion of one configured HH:MM-HH:MM burst window."""
    start, _ = window.split("-", maxsplit=1)
    hour, minute = (int(part) for part in start.split(":"))
    return time(hour, minute, tzinfo=UTC)


def _schedule_bursts(events: Sequence[BehaviorEvent], config: GeneratorConfig, rng: SeededRandom) -> tuple[tuple[StreamDelivery, ...], int, int]:
    """Create a producer schedule whose per-day peak is the configured multiple of baseline rate.

    Delivery time is intentionally separate from event/ingestion time.  A producer can
    release a backlog in a flash-sale minute without rewriting the business event time.
    """
    by_date: dict[object, list[BehaviorEvent]] = {}
    for event in events:
        by_date.setdefault(event.event_date, []).append(event)
    deliveries: list[StreamDelivery] = []
    peak_count = 0
    baseline_count = 0
    for event_date, day_events in sorted(by_date.items()):
        ordered = sorted(day_events, key=lambda event: (event.ingestion_ts, event.event_id))
        baseline = max(1, min(config.base_events_per_minute, max(1, len(ordered) // 1_440)))
        target_peak = min(len(ordered), baseline * config.burst_multiplier)
        burst_events = ordered[:target_peak]
        remaining = ordered[target_peak:]
        burst_start = datetime.combine(event_date, _parse_window_start(config.burst_windows[0]))
        for event in burst_events:
            deliveries.append(StreamDelivery(
                event=event,
                delivery_timestamp=burst_start + timedelta(seconds=rng.randint(0, 59)),
                is_burst_delivery=True,
            ))
        cursor = datetime.combine(event_date, time.min, tzinfo=UTC)
        burst_minute = burst_start.replace(second=0, microsecond=0)
        for index, event in enumerate(remaining):
            candidate_minute = cursor + timedelta(minutes=index // baseline)
            # Do not let a normal baseline delivery share the flash-sale minute;
            # otherwise the persisted JSONL peak would exceed the configured target.
            if candidate_minute >= burst_minute:
                candidate_minute += timedelta(minutes=1)
            delivery_timestamp = candidate_minute + timedelta(seconds=index % baseline)
            deliveries.append(StreamDelivery(event=event, delivery_timestamp=delivery_timestamp, is_burst_delivery=False))
        peak_count = max(peak_count, len(burst_events))
        baseline_count = max(baseline_count, baseline)
    return tuple(sorted(deliveries, key=lambda delivery: (delivery.delivery_timestamp, delivery.event.event_id))), peak_count, baseline_count


def inject_behavior_event_issues(events: Sequence[BehaviorEvent], config: GeneratorConfig) -> IssueInjectionResult:
    """Create deterministic offline and streaming raw variants from clean funnel events.

    Offline output gets schema evolution plus exact/conflicting duplicate records.
    Streaming output gets schema evolution, late/out-of-order metadata, replay records,
    and an independent delivery schedule that produces a configurable burst.
    """
    rng = SeededRandom(config.random_seed + 30_031)
    versioned = _schema_versioned(events, config)
    offline_events, exact_duplicates, conflicting_duplicates = _offline_duplicates(versioned, config, rng)
    delayed_events, late_count, out_of_order_count = _late_and_out_of_order(versioned, config, rng)
    stream_events, stream_duplicate_count = _stream_duplicates(delayed_events, config, rng)
    deliveries, peak_count, baseline_count = _schedule_bursts(stream_events, config, rng)
    schema_counts = Counter(event.schema_version for event in versioned)
    report = IssueInjectionReport(
        input_event_count=len(events),
        offline_event_count=len(offline_events),
        offline_exact_duplicate_count=exact_duplicates,
        offline_conflicting_duplicate_count=conflicting_duplicates,
        schema_v1_count=schema_counts[1],
        schema_v2_count=schema_counts[2],
        stream_event_count=len(stream_events),
        stream_duplicate_count=stream_duplicate_count,
        late_event_count=late_count,
        out_of_order_event_count=out_of_order_count,
        burst_peak_events_per_minute=peak_count,
        burst_baseline_events_per_minute=baseline_count,
        observed_burst_multiplier=round(peak_count / baseline_count, 6) if baseline_count else 0.0,
    )
    return IssueInjectionResult(tuple(offline_events), tuple(stream_events), deliveries, report)
