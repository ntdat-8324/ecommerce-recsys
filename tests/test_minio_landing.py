"""Tests for immutable transfer of a generated historical run into MinIO landing."""

from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from src.ecommerce_generator.source_loader import (
    HistoricalLandingConflictError,
    StorageConfig,
    historical_object_key,
    upload_historical_run,
)


@dataclass(frozen=True)
class _ObjectStat:
    """Represent the subset of MinIO object metadata consumed by the landing adapter."""

    size: int
    metadata: dict[str, str]


class _FakeMinio:
    """Keep uploaded object bytes and metadata in memory for deterministic adapter tests."""

    def __init__(self) -> None:
        """Initialize an empty object map keyed by bucket and object key."""
        self.objects: dict[tuple[str, str], tuple[bytes, dict[str, str]]] = {}

    def stat_object(self, bucket: str, object_key: str) -> _ObjectStat | None:
        """Return object metadata or None, matching the adapter's documented test seam."""
        value = self.objects.get((bucket, object_key))
        return None if value is None else _ObjectStat(len(value[0]), value[1])

    def fput_object(self, bucket: str, object_key: str, file_path: str, **kwargs: object) -> None:
        """Store file bytes and user metadata supplied by the adapter under a fake object key."""
        self.objects[(bucket, object_key)] = (Path(file_path).read_bytes(), dict(kwargs["metadata"]))


class HistoricalLandingTests(unittest.TestCase):
    """Require manifest validation, stable object keys and safe rerun behavior."""

    def setUp(self) -> None:
        """Create a small valid local run with two historical files and one manifest."""
        self.directory = TemporaryDirectory()
        self.artifact_root = Path(self.directory.name)
        self.run_id = "landing-test"
        self.run_root = self.artifact_root / self.run_id
        table_file = self.run_root / "historical/table=users/part-00000.parquet"
        event_file = self.run_root / "historical/table=behavior_events/event_date=2026-02-14/part-00000.parquet"
        table_file.parent.mkdir(parents=True)
        event_file.parent.mkdir(parents=True)
        table_file.write_bytes(b"users-parquet")
        event_file.write_bytes(b"events-parquet")
        (self.run_root / "generator_manifest.json").write_text(
            '{"run_id": "landing-test"}', encoding="utf-8",
        )
        self.storage = StorageConfig("src-ecommerce-offline", "lakehouse", "offline", "streaming", "bronze", "silver")
        self.client = _FakeMinio()

    def tearDown(self) -> None:
        """Remove the temporary local artifact run after each test."""
        self.directory.cleanup()

    def test_uploads_expected_files_and_rerun_skips_matching_objects(self) -> None:
        """Upload Parquet plus manifest once, then skip the immutable identical destination."""
        first = upload_historical_run(self.client, self.storage, self.artifact_root, self.run_id)
        second = upload_historical_run(self.client, self.storage, self.artifact_root, self.run_id)
        self.assertEqual((first.uploaded_count, first.skipped_count), (3, 0))
        self.assertEqual((second.uploaded_count, second.skipped_count), (0, 3))
        key = historical_object_key(self.storage, self.run_id, Path("historical/table=users/part-00000.parquet"))
        self.assertIn(("src-ecommerce-offline", key), self.client.objects)
        self.assertIn("sha256", self.client.objects[("src-ecommerce-offline", key)][1])

    def test_rejects_existing_destination_with_different_content(self) -> None:
        """Fail rather than overwrite a run object whose destination content differs."""
        upload_historical_run(self.client, self.storage, self.artifact_root, self.run_id)
        changed_file = self.run_root / "historical/table=users/part-00000.parquet"
        changed_file.write_bytes(b"different-users-parquet")
        with self.assertRaises(HistoricalLandingConflictError):
            upload_historical_run(self.client, self.storage, self.artifact_root, self.run_id)


if __name__ == "__main__":
    unittest.main()
