"""Load generated historical artifacts into the MinIO source boundary.

This module owns the complete source-loader concern: non-secret layout
validation, MinIO connection, immutable upload, and its command-line entry
point. Streaming JSONL remains a separate Kafka/Flink input artifact.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Iterable, Mapping

from minio import Minio
from minio.error import S3Error

from .config import ConfigError, load_yaml_mapping


_MANIFEST_NAME = "generator_manifest.json"
_MISSING_OBJECT_CODES = frozenset({"NoSuchKey", "NoSuchObject", "NoSuchBucket", "NotFound"})


def _valid_bucket(name: str) -> bool:
    """Return whether a bucket name is safe for this local S3-compatible stack."""
    return bool(name) and name == name.lower() and "/" not in name and " " not in name


def _valid_prefix(prefix: str) -> bool:
    """Return whether an object prefix is relative and contains no empty segment."""
    return bool(prefix) and not prefix.startswith("/") and not prefix.endswith("/") and "//" not in prefix


@dataclass(frozen=True)
class StorageConfig:
    """Hold non-secret names for the source boundary and Delta lakehouse layouts."""

    source_bucket: str
    lakehouse_bucket: str
    historical_prefix: str
    realtime_prefix: str
    bronze_prefix: str
    silver_prefix: str

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "StorageConfig":
        """Build the storage layout from exactly the declared YAML keys."""
        expected = set(cls.__dataclass_fields__)
        missing = expected - set(raw)
        unknown = set(raw) - expected
        if missing or unknown:
            raise ConfigError(f"storage config keys mismatch; missing={sorted(missing)}, unknown={sorted(unknown)}")
        config = cls(**dict(raw))
        config.validate()
        return config

    def validate(self) -> None:
        """Reject unsafe, duplicated, or ambiguous bucket and prefix values."""
        if not _valid_bucket(self.source_bucket) or not _valid_bucket(self.lakehouse_bucket):
            raise ConfigError("storage bucket names must be lowercase simple identifiers")
        if self.source_bucket == self.lakehouse_bucket:
            raise ConfigError("source_bucket and lakehouse_bucket must differ")
        prefixes = (self.historical_prefix, self.realtime_prefix, self.bronze_prefix, self.silver_prefix)
        if not all(_valid_prefix(prefix) for prefix in prefixes):
            raise ConfigError("storage prefixes must be non-empty relative paths")
        if len(set(prefixes)) != len(prefixes):
            raise ConfigError("storage prefixes must be distinct")


def load_storage_config(path: str | Path) -> StorageConfig:
    """Load and validate the non-secret source/lakehouse layout YAML."""
    return StorageConfig.from_mapping(load_yaml_mapping(path))


class HistoricalLandingError(RuntimeError):
    """Raised when a local historical run cannot be safely transferred to landing."""


class HistoricalLandingConflictError(HistoricalLandingError):
    """Raised when an existing destination object differs from the local run file."""


@dataclass(frozen=True)
class HistoricalLandingReport:
    """Summarize an immutable historical landing attempt for logs and tests."""

    run_id: str
    bucket: str
    prefix: str
    uploaded_count: int
    skipped_count: int
    total_bytes: int


def create_minio_client() -> Minio:
    """Create a local MinIO client, allowing Compose to override the service endpoint.

    Defaults match the coursework lab when the CLI runs on the host. The generator
    container supplies ``MINIO_ENDPOINT=minio:9000`` through Compose.
    """
    return Minio(
        os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        secure=False,
    )


def _sha256(path: Path) -> str:
    """Return the SHA-256 digest of one file without loading the whole file into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_manifest(run_root: Path, expected_run_id: str) -> dict[str, Any]:
    """Load and validate the minimum identity fields required from a generator manifest."""
    manifest_path = run_root / _MANIFEST_NAME
    if not manifest_path.is_file():
        raise HistoricalLandingError(f"missing generator manifest: {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise HistoricalLandingError(f"invalid generator manifest: {manifest_path}") from error
    if manifest.get("run_id") != expected_run_id:
        raise HistoricalLandingError("manifest run_id does not match the local run directory")
    return manifest


def _historical_files(run_root: Path) -> tuple[Path, ...]:
    """Return sorted historical Parquet files plus manifest, excluding streaming replay files."""
    historical_root = run_root / "historical"
    files = tuple(sorted(historical_root.rglob("*.parquet"))) if historical_root.is_dir() else ()
    if not files:
        raise HistoricalLandingError(f"no historical Parquet files found under {historical_root}")
    return (*files, run_root / _MANIFEST_NAME)


def historical_object_key(storage: StorageConfig, run_id: str, relative_path: Path) -> str:
    """Build an immutable source-object key in the separate offline source bucket."""
    if relative_path.is_absolute() or ".." in relative_path.parts:
        raise HistoricalLandingError(f"unsafe local relative path: {relative_path}")
    source_relative_path = relative_path.relative_to("historical") if relative_path.parts[0] == "historical" else relative_path
    return f"{storage.historical_prefix}/run_id={run_id}/{source_relative_path.as_posix()}"


def _existing_object(client: Any, bucket: str, object_key: str) -> Any | None:
    """Return existing metadata, treating only S3 not-found responses as absent."""
    try:
        return client.stat_object(bucket, object_key)
    except S3Error as error:
        if error.code in _MISSING_OBJECT_CODES:
            return None
        raise HistoricalLandingError(f"cannot inspect s3://{bucket}/{object_key}: {error}") from error


def _metadata_checksum(metadata: Any) -> str | None:
    """Read SHA-256 user metadata regardless of the HTTP header key's casing."""
    for key, value in dict(metadata or {}).items():
        if str(key).lower() in {"sha256", "x-amz-meta-sha256"}:
            return str(value)
    return None


def _content_type(path: Path) -> str:
    """Return the content type for historical Parquet or manifest JSON."""
    return "application/json" if path.suffix == ".json" else "application/vnd.apache.parquet"


def _upload_files(
    client: Any, storage: StorageConfig, run_id: str, run_root: Path, files: Iterable[Path],
) -> HistoricalLandingReport:
    """Upload files immutably, skipping only destinations identical by size and SHA-256."""
    uploaded_count = 0
    skipped_count = 0
    total_bytes = 0
    prefix = f"{storage.historical_prefix}/run_id={run_id}"
    for local_path in files:
        relative_path = local_path.relative_to(run_root)
        object_key = historical_object_key(storage, run_id, relative_path)
        file_size = local_path.stat().st_size
        checksum = _sha256(local_path)
        total_bytes += file_size
        existing = _existing_object(client, storage.source_bucket, object_key)
        if existing is not None:
            existing_size = getattr(existing, "size", None)
            existing_checksum = _metadata_checksum(getattr(existing, "metadata", None))
            if existing_size == file_size and existing_checksum == checksum:
                skipped_count += 1
                continue
            raise HistoricalLandingConflictError(
                f"destination conflict for s3://{storage.source_bucket}/{object_key}; "
                "existing object is not the same immutable historical artifact",
            )
        client.fput_object(
            storage.source_bucket,
            object_key,
            str(local_path),
            content_type=_content_type(local_path),
            metadata={"sha256": checksum},
        )
        uploaded_count += 1
    return HistoricalLandingReport(run_id, storage.source_bucket, prefix, uploaded_count, skipped_count, total_bytes)


def upload_historical_run(
    client: Any, storage: StorageConfig, artifact_root: str | Path, run_id: str,
) -> HistoricalLandingReport:
    """Validate and immutably upload one local generator run to the source landing bucket."""
    run_root = Path(artifact_root) / run_id
    if not run_root.is_dir():
        raise HistoricalLandingError(f"missing local generator run: {run_root}")
    _load_manifest(run_root, run_id)
    return _upload_files(client, storage, run_id, run_root, _historical_files(run_root))


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for loading one immutable historical run."""
    parser = argparse.ArgumentParser(description="Upload one generated run to the MinIO offline source bucket.")
    parser.add_argument("--run-id", required=True, help="Generator run ID located below artifact root.")
    parser.add_argument("--artifact-root", type=Path, default=Path("data/generated"), help="Local generator artifact root.")
    parser.add_argument("--storage-config", type=Path, default=Path("config/storage.yaml"), help="Non-secret MinIO layout YAML.")
    return parser


def main() -> None:
    """Upload one local run and print a compact, reproducible transfer summary."""
    arguments = build_parser().parse_args()
    report = upload_historical_run(
        create_minio_client(),
        load_storage_config(arguments.storage_config),
        arguments.artifact_root,
        arguments.run_id,
    )
    print(
        f"source_uri=s3://{report.bucket}/{report.prefix} "
        f"uploaded={report.uploaded_count} skipped={report.skipped_count} bytes={report.total_bytes}",
    )


if __name__ == "__main__":
    main()
