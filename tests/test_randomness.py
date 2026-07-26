"""Tests for NumPy-backed reproducible scalar and vectorized random operations."""

import unittest

from src.ecommerce_generator.randomness import SeededRandom


class SeededRandomTests(unittest.TestCase):
    """Verify reproducibility, inclusive bounds, weighted choices, and batch shapes."""

    def test_same_seed_produces_same_scalar_and_vector_values(self) -> None:
        """Require independent generators with the same seed to emit equal sequences."""
        left, right = SeededRandom(42), SeededRandom(42)
        self.assertEqual(left.randint(1, 10), right.randint(1, 10))
        self.assertEqual(left.choices_many(("a", "b"), (0.2, 0.8), 12), right.choices_many(("a", "b"), (0.2, 0.8), 12))
        self.assertTrue((left.beta_many(2.0, 3.0, 8) == right.beta_many(2.0, 3.0, 8)).all())

    def test_batch_operations_respect_requested_shape_and_bounds(self) -> None:
        """Require vectorized draws to preserve count and inclusive integer bounds."""
        rng = SeededRandom(7)
        values = rng.randint_many(3, 5, 500)
        self.assertEqual(values.shape, (500,))
        self.assertTrue(((values >= 3) & (values <= 5)).all())
        self.assertEqual(len(rng.choices_many(("hot", "cold"), (0.7, 0.3), 500)), 500)


if __name__ == "__main__":
    unittest.main()
