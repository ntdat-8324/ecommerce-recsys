"""Tests for the non-secret MinIO storage layout contract."""

from dataclasses import asdict
from pathlib import Path
import unittest

from src.ecommerce_generator.config import ConfigError
from src.ecommerce_generator.source_loader import StorageConfig, load_storage_config


ROOT = Path(__file__).resolve().parents[1]


class StorageConfigTests(unittest.TestCase):
    """Require source/lakehouse names and object prefixes to remain safe and distinct."""

    def test_checked_in_storage_layout_loads(self) -> None:
        """Load the tracked non-secret layout used by the Compose storage stack."""
        config = load_storage_config(ROOT / "config/storage.yaml")
        self.assertEqual(config.source_bucket, "src-ecommerce-offline")
        self.assertEqual(config.lakehouse_bucket, "lakehouse")
        self.assertEqual(config.historical_prefix, "offline")

    def test_rejects_secret_like_unknown_key_and_shared_bucket(self) -> None:
        """Reject undeclared credential keys and a layout that merges source with lakehouse."""
        base = asdict(load_storage_config(ROOT / "config/storage.yaml"))
        with_secret = {**base, "minio_root_password": "not-allowed"}
        with self.assertRaises(ConfigError):
            StorageConfig.from_mapping(with_secret)
        with self.assertRaises(ConfigError):
            StorageConfig.from_mapping({**base, "lakehouse_bucket": base["source_bucket"]})


if __name__ == "__main__":
    unittest.main()
