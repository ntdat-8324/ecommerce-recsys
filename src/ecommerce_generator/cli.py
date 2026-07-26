"""Command-line entry point for running deterministic generator stages locally."""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from .catalog import generate_catalog, write_catalog_report
from .config import load_generator_config
from .faults import inject_behavior_event_issues
from .funnel import generate_funnel_history, write_funnel_reports
from .serialization import write_generator_artifacts
from .validation import SourceDataset


def _history_dataset(catalog: object, days: tuple[object, ...]) -> SourceDataset:
    """Combine generated daily funnel chunks with catalog tables into one source dataset for artifacts."""
    return SourceDataset(
        catalog.users,
        catalog.preferences,
        catalog.products,
        catalog.snapshots,
        tuple(row for day in days for row in day.sessions),
        tuple(row for day in days for row in day.requests),
        tuple(row for day in days for row in day.impressions),
        tuple(row for day in days for row in day.events),
        tuple(row for day in days for row in day.orders),
        tuple(row for day in days for row in day.order_items),
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for catalog, funnel, and issue-generation stages."""
    parser = argparse.ArgumentParser(description="Run synthetic e-commerce generator stages.")
    parser.add_argument("--checkpoint", choices=("catalog", "funnel", "issues"), default="catalog", help="Generation stage to run.")
    parser.add_argument("--config", type=Path, default=Path("config/generator.yaml"), help="Path to flat generator YAML config.")
    parser.add_argument("--report-root", type=Path, default=Path("reports"), help="Directory where the run-specific JSON report is written.")
    parser.add_argument("--artifact-root", type=Path, default=Path("data/generated"), help="Directory where local Parquet and JSONL artifacts are written.")
    parser.add_argument("--start-date", type=date.fromisoformat, help="Inclusive funnel start date in YYYY-MM-DD format.")
    parser.add_argument("--end-date", type=date.fromisoformat, help="Inclusive funnel end date in YYYY-MM-DD format.")
    return parser


def main() -> None:
    """Run the selected generator stage and print its reproducible report location."""
    arguments = build_parser().parse_args()
    config = load_generator_config(arguments.config)
    result = generate_catalog(config)
    if arguments.checkpoint == "catalog":
        output_path = write_catalog_report(result.report, arguments.report_root)
        print(f"run_id={result.report.run_id}")
        print(f"users={len(result.users)} products={len(result.products)} snapshots={len(result.snapshots)}")
        print(f"report={output_path}")
        return
    days = tuple(generate_funnel_history(result, config, arguments.start_date, arguments.end_date))
    output_path = write_funnel_reports(tuple(day.report for day in days), arguments.report_root, result.report.run_id)
    if arguments.checkpoint == "issues":
        dataset = _history_dataset(result, days)
        injection = inject_behavior_event_issues(dataset.events, config)
        artifact_paths = write_generator_artifacts(dataset, injection, config, arguments.artifact_root, result.report.run_id)
        print(f"offline_events={len(injection.offline_events)} stream_events={len(injection.stream_events)}")
        print(f"manifest={artifact_paths['manifest']}")
        print(f"issue_report={artifact_paths['issue_report']}")
    print(f"run_id={result.report.run_id}")
    print(f"funnel_days={len(days)} sessions={sum(len(day.sessions) for day in days)} events={sum(len(day.events) for day in days)}")
    print(f"report={output_path}")


if __name__ == "__main__":
    main()
