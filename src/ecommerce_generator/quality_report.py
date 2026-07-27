"""Re-measure generated Parquet and JSONL artifacts and write a human-readable report.

This module deliberately reads only files under one generated run directory.  It does
not receive in-memory generator objects or reuse the injection report, so its metrics
represent what a downstream consumer can independently observe from stored output.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import median
from typing import Any, Iterable, Sequence

import pyarrow.parquet as pq

from .config import GeneratorConfig, load_generator_config


UTC = timezone.utc
PRIMARY_KEYS = {
    "users": "user_id",
    "sessions": "session_id",
    "recommendation_requests": "request_id",
    "recommendation_impressions": "impression_id",
    "behavior_events": "event_id",
    "orders": "order_id",
}


def _read_parquet_rows(run_root: Path, table_name: str) -> list[dict[str, Any]]:
    """Read every Parquet part of one generated source table into ordinary records."""
    files = sorted((run_root / "historical" / f"table={table_name}").rglob("*.parquet"))
    return [row for file_path in files for row in pq.read_table(file_path).to_pylist()]


def _read_stream_rows(run_root: Path) -> list[dict[str, Any]]:
    """Read replay JSONL in file order, which is the simulated producer arrival order."""
    stream_path = run_root / "stream_replay" / "behavior_events.jsonl"
    return [json.loads(line) for line in stream_path.read_text(encoding="utf-8").splitlines() if line]


def _as_datetime(value: Any) -> datetime:
    """Convert a Parquet datetime or ISO-8601 JSON value into a timezone-aware datetime."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(value)).astimezone(UTC)


def _percent(numerator: int | float, denominator: int | float) -> str:
    """Format a safe ratio as a percentage for the Markdown evidence tables."""
    return f"{numerator / denominator:.2%}" if denominator else "N/A"


def _distinct_measure(rows: Sequence[dict[str, Any]], key: str) -> tuple[int, int, float]:
    """Return row count, distinct-key count, and distinct ratio for one output table."""
    row_count = len(rows)
    distinct_count = len({row[key] for row in rows})
    return row_count, distinct_count, distinct_count / row_count if row_count else 0.0


def _offline_measurements(run_root: Path, config: GeneratorConfig) -> dict[str, Any]:
    """Measure cardinality, skew, schema evolution, and duplicate variants from Parquet only."""
    tables = {name: _read_parquet_rows(run_root, name) for name in PRIMARY_KEYS}
    events = tables["behavior_events"]
    products = _read_parquet_rows(run_root, "products")
    hot_product_count = max(1, round(len(products) * config.hot_product_fraction))
    hot_product_ids = {
        row["product_id"]
        for row in sorted(products, key=lambda row: row["popularity_weight"], reverse=True)[:hot_product_count]
    }
    by_event_id: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        by_event_id[event["event_id"]].append(event)
    exact_duplicates = 0
    conflicting_duplicates = 0
    for versions in by_event_id.values():
        if len(versions) < 2:
            continue
        payloads = {
            (row["event_type"], row["event_timestamp"], row["product_id"], row["price"], row["payload_hash"])
            for row in versions
        }
        if len(payloads) == 1:
            exact_duplicates += len(versions) - 1
        else:
            conflicting_duplicates += len(versions) - 1
    version_one = [row for row in events if row["schema_version"] == 1]
    version_two = [row for row in events if row["schema_version"] == 2]
    cardinality = {
        name: _distinct_measure(rows, PRIMARY_KEYS[name])
        for name, rows in tables.items()
    }
    return {
        "table_rows": {name: len(rows) for name, rows in tables.items()},
        "cardinality": cardinality,
        "event_rows": len(events),
        "unique_event_count": len(by_event_id),
        "exact_duplicates": exact_duplicates,
        "conflicting_duplicates": conflicting_duplicates,
        "hot_product_count": hot_product_count,
        "hot_product_interaction_share": (
            sum(row["product_id"] in hot_product_ids for row in events) / len(events) if events else 0.0
        ),
        "version_one_rows": len(version_one),
        "version_two_rows": len(version_two),
        "v1_missing_device": sum(row["device_type"] is None for row in version_one),
        "v1_missing_campaign": sum(row["campaign_id"] is None for row in version_one),
        "v2_missing_device": sum(row["device_type"] is None for row in version_two),
        "v2_missing_campaign": sum(row["campaign_id"] is None for row in version_two),
    }


def _stream_measurements(run_root: Path, config: GeneratorConfig) -> dict[str, Any]:
    """Measure stream faults from replay JSONL in its delivered arrival order."""
    rows = _read_stream_rows(run_root)
    events = [row["event"] for row in rows]
    event_ids = [event["event_id"] for event in events]
    late_rows = [
        event for event in events
        if (_as_datetime(event["created_ts"]) - _as_datetime(event["event_timestamp"])).total_seconds()
        >= config.late_delay_min_max[0] * 60
    ]
    out_of_order_count = sum(
        _as_datetime(events[index]["event_timestamp"]) < _as_datetime(events[index - 1]["event_timestamp"])
        for index in range(1, len(events))
    )
    per_minute: dict[datetime, int] = defaultdict(int)
    baseline_counts: list[int] = []
    burst_minutes: set[datetime] = set()
    for row in rows:
        minute = _as_datetime(row["delivery_timestamp"]).replace(second=0, microsecond=0)
        per_minute[minute] += 1
        if row["is_burst_delivery"]:
            burst_minutes.add(minute)
    for minute, count in per_minute.items():
        if minute not in burst_minutes:
            baseline_counts.append(count)
    baseline = int(median(baseline_counts)) if baseline_counts else 0
    peak = max(per_minute.values(), default=0)
    return {
        "row_count": len(rows),
        "unique_event_count": len(set(event_ids)),
        "duplicate_count": len(events) - len(set(event_ids)),
        "late_count": len(late_rows),
        "out_of_order_count": out_of_order_count,
        "peak_events_per_minute": peak,
        "baseline_events_per_minute": baseline,
        "burst_multiplier": peak / baseline if baseline else 0.0,
    }


def _file_summary(run_root: Path) -> tuple[int, int]:
    """Return Parquet part count and byte size directly from the generated artifact directory."""
    files = tuple(run_root.glob("historical/table=*/**/*.parquet"))
    return len(files), sum(file_path.stat().st_size for file_path in files)


def _table_rows(measured: dict[str, Any]) -> Iterable[str]:
    """Render cardinality evidence rows for the source IDs relevant to the rubric."""
    labels = {
        "sessions": "sessions / session_id",
        "recommendation_requests": "recommendation_requests / request_id",
        "recommendation_impressions": "recommendation_impressions / impression_id",
        "behavior_events": "behavior_events / event_id",
        "orders": "orders / order_id",
    }
    for table_name, label in labels.items():
        row_count, distinct_count, ratio = measured["cardinality"][table_name]
        yield f"| {label} | {row_count:,} | {distinct_count:,} | {ratio:.2%} |"


def render_quality_report(run_id: str, run_root: Path, config: GeneratorConfig) -> str:
    """Create a Vietnamese Markdown report from measurements independently read from output files."""
    offline = _offline_measurements(run_root, config)
    stream = _stream_measurements(run_root, config)
    parquet_files, parquet_bytes = _file_summary(run_root)
    return "\n".join([
        "# Báo cáo chất lượng dữ liệu synthetic",
        "",
        f"- **Run ID:** `{run_id}`",
        f"- **Nguồn đo:** `{run_root}` (đọc lại Parquet và JSONL đã ghi)",
        f"- **Cấu hình:** profile `{config.profile}`, seed `{config.random_seed}`, fingerprint `{config.fingerprint()[:12]}`",
        "",
        "> Báo cáo này không dùng object generator trong RAM hoặc `issue_injection_report.json`. "
        "Mọi chỉ số bên dưới được tính lại từ file output, theo góc nhìn của consumer downstream.",
        "",
        "## 1. Lưu trữ và volume",
        "",
        f"Historical output gồm **{parquet_files:,} Parquet part** (~{parquet_bytes / 1_048_576:.2f} MiB), "
        "theo layout `historical/table=<table>/[date-partition]/part-00000.parquet`.",
        "Stream output là `stream_replay/behavior_events.jsonl`, theo thứ tự simulated producer delivery.",
        "",
        "| Bảng quan trọng | Số row raw |",
        "|---|---:|",
        *[f"| {name} | {count:,} |" for name, count in offline["table_rows"].items()],
        "",
        "## 2. Offline data problems",
        "",
        "### 2.1 Skew và high cardinality",
        "",
        "| Kiểm tra skew | Thiết kế | Đo từ Parquet output |",
        "|---|---:|---:|",
        f"| Top {config.hot_product_fraction:.0%} hot product | {config.hot_product_interaction_share:.0%} popularity mass | "
        f"{offline['hot_product_count']} product tạo {_percent(offline['hot_product_interaction_share'], 1)} raw interaction |",
        "",
        "| ID / bảng | Số row raw | Distinct ID | Distinct ratio |",
        "|---|---:|---:|---:|",
        *list(_table_rows(offline)),
        "",
        "Hot-product interaction share không bắt buộc bằng đúng popularity mass: candidate còn bị ảnh hưởng bởi onboarding preference, rank, availability và funnel conversion. "
        "Giá trị đo được vẫn cho thấy concentration đủ mạnh để tạo skew cho Spark xử lý ở phase sau.",
        "",
        "### 2.2 Schema evolution và duplicate",
        "",
        "| Kiểm tra | Thiết kế | Đo từ Parquet output |",
        "|---|---:|---:|",
        f"| Event schema v1 / v2 | cutover sau {config.schema_evolution_offset_days} ngày | "
        f"{offline['version_one_rows']:,} / {offline['version_two_rows']:,} |",
        f"| `device_type` null ở v1 / v2 | 100% / ~0% | "
        f"{_percent(offline['v1_missing_device'], offline['version_one_rows'])} / "
        f"{_percent(offline['v2_missing_device'], offline['version_two_rows'])} |",
        f"| `campaign_id` null ở v1 / v2 | 100% / optional theo campaign context | "
        f"{_percent(offline['v1_missing_campaign'], offline['version_one_rows'])} / "
        f"{_percent(offline['v2_missing_campaign'], offline['version_two_rows'])} |",
        f"| Exact duplicate | {config.duplicate_rate_offline - config.conflicting_duplicate_rate_offline:.1%} của clean events | "
        f"{offline['exact_duplicates']:,} ({_percent(offline['exact_duplicates'], offline['unique_event_count'])}) |",
        f"| Conflicting duplicate | {config.conflicting_duplicate_rate_offline:.1%} của clean events | "
        f"{offline['conflicting_duplicates']:,} ({_percent(offline['conflicting_duplicates'], offline['unique_event_count'])}) |",
        "",
        "`device_type` là field bắt buộc ở v2 nên null-rate v1/v2 chứng minh cutover rõ ràng. `campaign_id` là context tùy chọn: "
        "null ở v2 không đồng nghĩa field không tồn tại. Duplicate được phân loại bằng `event_id` và payload "
        "(`event_type`, event time, product, price, payload hash), không dựa vào count do generator công bố. "
        "Khi run này được nạp vào pipeline, Spark Silver sẽ deduplicate exact replay và quarantine conflict.",
        "",
        "## 3. Streaming data problems",
        "",
        "| Kiểm tra | Thiết kế | Đo từ JSONL replay output |",
        "|---|---:|---:|",
        f"| Stream rows / distinct event ID | — | {stream['row_count']:,} / {stream['unique_event_count']:,} |",
        f"| Burst peak / baseline / multiplier | {config.burst_multiplier}× | "
        f"{stream['peak_events_per_minute']} / {stream['baseline_events_per_minute']} event/phút / {stream['burst_multiplier']:.2f}× |",
        f"| Late arrival | {config.late_arrival_rate:.1%}, delay {config.late_delay_min_max[0]}–{config.late_delay_min_max[1]} phút | "
        f"{stream['late_count']:,} ({_percent(stream['late_count'], stream['unique_event_count'])}) |",
        f"| Out-of-order theo delivery order | {config.out_of_order_rate:.1%} được inject metadata | "
        f"{stream['out_of_order_count']:,} inversion ({_percent(stream['out_of_order_count'], max(stream['row_count'] - 1, 1))}) |",
        f"| Stream duplicate replay | {config.duplicate_rate_stream:.1%} của clean events | "
        f"{stream['duplicate_count']:,} ({_percent(stream['duplicate_count'], stream['unique_event_count'])}) |",
        "",
        "Late arrival được đo bằng `created_ts - event_timestamp` lớn hơn hoặc bằng delay tối thiểu cấu hình. "
        "Out-of-order được đo lại bằng số lần business `event_timestamp` lùi khi đọc JSONL theo delivery order; vì burst và late cùng tác động arrival order, chỉ số này là hiện tượng consumer thật nhìn thấy, không nhất thiết bằng đúng tỷ lệ injection metadata.",
        "",
        "## 4. Cách tái lập và giới hạn hiện tại",
        "",
        "```bash",
        "uv run python -B -m src.ecommerce_generator.cli --checkpoint issues",
        "uv run python -m src.ecommerce_generator.source_loader --run-id <run_id>",
        f"uv run python -B -m src.ecommerce_generator.quality_report --run-id {run_id}",
        "```",
        "",
        "Báo cáo này chỉ đo lại local Parquet/JSONL đã ghi, không đo object MinIO. Historical landing được kiểm chứng riêng bằng object count, byte size và SHA-256 metadata; Kafka output thật, Spark/Flink mới là nơi chứng minh xử lý skew, canonical schema, duplicate, watermark và late sink.",
        "",
    ])


def write_quality_report(run_id: str, artifact_root: str | Path, config: GeneratorConfig, output_path: str | Path) -> Path:
    """Measure one generated run from files and write its Vietnamese Markdown evidence document."""
    run_root = Path(artifact_root) / run_id
    if not run_root.is_dir():
        raise FileNotFoundError(f"generated run does not exist: {run_root}")
    destination = Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(render_quality_report(run_id, run_root, config), encoding="utf-8")
    return destination


def build_parser() -> argparse.ArgumentParser:
    """Build CLI arguments for measuring a generated run and writing Markdown evidence."""
    parser = argparse.ArgumentParser(description="Re-measure generated artifacts and write a quality report.")
    parser.add_argument("--run-id", required=True, help="Generated run ID below the artifact root.")
    parser.add_argument("--artifact-root", type=Path, default=Path("data/generated"), help="Root containing generated runs.")
    parser.add_argument("--config", type=Path, default=Path("config/generator.yaml"), help="Generator config used as design target.")
    parser.add_argument("--output", type=Path, default=Path("docs/quality_report.md"), help="Markdown evidence destination.")
    return parser


def main() -> None:
    """Run the output-only quality measurement command-line workflow."""
    arguments = build_parser().parse_args()
    output_path = write_quality_report(
        arguments.run_id,
        arguments.artifact_root,
        load_generator_config(arguments.config),
        arguments.output,
    )
    print(f"quality_report={output_path}")


if __name__ == "__main__":
    main()
