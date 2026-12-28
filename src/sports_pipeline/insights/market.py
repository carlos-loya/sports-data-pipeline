"""Turning bookmaker odds into probabilities, and checking how good they are."""

from __future__ import annotations

import math


def american_to_decimal(line: float | None) -> float | None:
    if line is None or math.isnan(line) or line == 0:
        return None
    return 1 + (line / 100 if line > 0 else 100 / -line)


def devig(odds: list[float | None]) -> tuple[list[float], float] | None:
    """Implied probabilities with the margin removed in proportion, plus the margin.

    1 / decimal odds sums to more than 1; the excess is the bookmaker's margin.
    """
    if not odds or any(o is None or not o > 1 for o in odds):
        return None
    raw = [1 / o for o in odds]
    total = sum(raw)
    return [r / total for r in raw], total - 1


def wilson(successes: float, n: int, z: float = 1.96) -> tuple[float, float]:
    """95% interval for a proportion; behaves at small n and near 0 or 1."""
    if n == 0:
        return 0.0, 1.0
    p = successes / n
    centre = p + z * z / (2 * n)
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    scale = 1 + z * z / n
    return max(0.0, (centre - spread) / scale), min(1.0, (centre + spread) / scale)


def noise_label(z: float | None) -> str:
    """How surprising a gap is if nothing but chance were going on."""
    if z is None or math.isnan(z) or abs(z) < 1:
        return "noise"
    return "solid" if abs(z) >= 2 else "maybe"
