"""NumPy-backed deterministic and vectorized random utilities for synthetic generation."""

from __future__ import annotations

from typing import Sequence, TypeVar

import numpy as np
from numpy.random import Generator


Value = TypeVar("Value")


class SeededRandom:
    """Wrap one NumPy Generator for reproducible scalar and batch random operations."""

    def __init__(self, seed: int) -> None:
        """Create an isolated NumPy pseudo-random generator from one configured seed."""
        self._generator: Generator = np.random.default_rng(seed)

    def random(self) -> float:
        """Return a deterministic scalar in the half-open interval [0, 1)."""
        return float(self._generator.random())

    def random_many(self, count: int) -> np.ndarray:
        """Return a vector of deterministic uniform values for batched generation."""
        return self._generator.random(count)

    def randint(self, lower: int, upper: int) -> int:
        """Return a deterministic integer including both supplied bounds."""
        return int(self._generator.integers(lower, upper + 1))

    def randint_many(self, lower: int, upper: int, count: int) -> np.ndarray:
        """Return a vector of deterministic integers including both supplied bounds."""
        return self._generator.integers(lower, upper + 1, size=count)

    def uniform(self, lower: float, upper: float) -> float:
        """Return a deterministic scalar between the two supplied bounds."""
        return float(self._generator.uniform(lower, upper))

    def uniform_many(self, lower: float, upper: float, count: int) -> np.ndarray:
        """Return a vector of deterministic uniform values between two bounds."""
        return self._generator.uniform(lower, upper, size=count)

    def betavariate(self, alpha: float, beta: float) -> float:
        """Return one beta-distributed value for a bounded latent affinity trait."""
        return float(self._generator.beta(alpha, beta))

    def beta_many(self, alpha: float, beta: float, count: int) -> np.ndarray:
        """Return beta-distributed values for a batch of users with the same segment."""
        return self._generator.beta(alpha, beta, size=count)

    def choices(self, population: Sequence[Value], weights: Sequence[float]) -> Value:
        """Choose one population value using deterministic weighted sampling."""
        return population[int(self._weighted_indices(len(population), weights, 1)[0])]

    def choices_many(self, population: Sequence[Value], weights: Sequence[float], count: int) -> list[Value]:
        """Choose many weighted values in one NumPy operation for vectorized entity batches."""
        return [population[int(index)] for index in self._weighted_indices(len(population), weights, count)]

    def sample(self, population: Sequence[Value], count: int) -> list[Value]:
        """Return a deterministic sample without replacement."""
        if not 0 <= count <= len(population):
            raise ValueError("sample count must be between zero and population size")
        indices = self._generator.choice(len(population), size=count, replace=False)
        return [population[int(index)] for index in np.atleast_1d(indices)]

    def shuffle(self, values: list[Value]) -> None:
        """Shuffle a mutable list in place using the configured NumPy generator."""
        permutation = self._generator.permutation(len(values))
        values[:] = [values[int(index)] for index in permutation]

    def _weighted_indices(self, population_size: int, weights: Sequence[float], count: int) -> np.ndarray:
        """Normalize validated weights and select zero-based indexes with replacement."""
        if population_size != len(weights) or population_size == 0:
            raise ValueError("population and weights must be non-empty and have equal length")
        normalized = np.asarray(weights, dtype=np.float64)
        if np.any(normalized < 0) or normalized.sum() <= 0:
            raise ValueError("weights must be non-negative with a positive total")
        normalized /= normalized.sum()
        return np.atleast_1d(self._generator.choice(population_size, size=count, replace=True, p=normalized))
