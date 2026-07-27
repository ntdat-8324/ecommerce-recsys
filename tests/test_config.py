"""Tests for YAML loading and generator configuration validation."""

from pathlib import Path
import unittest

from src.ecommerce_generator.config import ConfigError, load_generator_config


ROOT = Path(__file__).resolve().parents[1]


class GeneratorConfigTests(unittest.TestCase):
    """Verify that demo config is accepted and unexpected keys fail fast."""

    def test_demo_config_loads(self) -> None:
        """Load the checked-in demo profile with its intended typed values."""
        config = load_generator_config(ROOT / "config/generator.yaml")
        self.assertEqual(config.profile, "demo")
        self.assertEqual(config.n_users, 3_000)
        self.assertEqual(config.impressions_per_request, (5, 8))
        self.assertEqual(config.sessions_per_active_user, (1, 1))
        self.assertEqual(config.requests_per_session, (1, 1))

    def test_rejects_unknown_key(self) -> None:
        """Reject an otherwise valid configuration containing an undeclared key."""
        raw = (ROOT / "config/generator.yaml").read_text(encoding="utf-8")
        temporary = ROOT / "tests/.invalid_generator.yaml"
        self.addCleanup(temporary.unlink, missing_ok=True)
        temporary.write_text(raw + "\nunknown_key: 1\n", encoding="utf-8")
        with self.assertRaises(ConfigError):
            load_generator_config(temporary)


if __name__ == "__main__":
    unittest.main()
