"""Explicit, finite memory accounting for validator state."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .errors import MemoryLimitExceeded
from .models import MemoryLimits


@dataclass
class CategoryUsage:
    count: int = 0
    bytes: int = 0
    peak_count: int = 0
    peak_bytes: int = 0
    count_limit: int | None = None
    byte_limit: int | None = None

    def snapshot(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "bytes": self.bytes,
            "peakCount": self.peak_count,
            "peakBytes": self.peak_bytes,
            "countLimit": self.count_limit,
            "byteLimit": self.byte_limit,
        }


class MemoryBudget:
    """Tracks modeled object counts and bytes with hard category caps."""

    def __init__(self, limits: MemoryLimits | None = None) -> None:
        self.limits = limits or MemoryLimits()
        self.limits.validate()
        self.categories: dict[str, CategoryUsage] = {}
        self.rejections = 0

    def _category(self, name: str, count_limit: int | None, byte_limit: int | None) -> CategoryUsage:
        category = self.categories.get(name)
        if category is None:
            category = CategoryUsage(count_limit=count_limit, byte_limit=byte_limit)
            self.categories[name] = category
        else:
            if count_limit is not None:
                category.count_limit = count_limit
            if byte_limit is not None:
                category.byte_limit = byte_limit
        return category

    def reserve(
        self,
        category: str,
        count: int = 1,
        size_bytes: int = 0,
        *,
        count_limit: int | None = None,
        byte_limit: int | None = None,
    ) -> None:
        if count < 0 or size_bytes < 0:
            raise ValueError("reservation amounts must be non-negative")
        target = self._category(category, count_limit, byte_limit)
        if target.count_limit is not None and target.count + count > target.count_limit:
            self.rejections += 1
            raise MemoryLimitExceeded(
                f"{category} count limit exceeded: {target.count + count} > {target.count_limit}"
            )
        if target.byte_limit is not None and target.bytes + size_bytes > target.byte_limit:
            self.rejections += 1
            raise MemoryLimitExceeded(
                f"{category} byte limit exceeded: {target.bytes + size_bytes} > {target.byte_limit}"
            )
        total_bytes = sum(item.bytes for item in self.categories.values()) + size_bytes
        if total_bytes > self.limits.max_total_bytes:
            self.rejections += 1
            raise MemoryLimitExceeded(
                f"total memory limit exceeded: {total_bytes} > {self.limits.max_total_bytes}"
            )
        target.count += count
        target.bytes += size_bytes
        target.peak_count = max(target.peak_count, target.count)
        target.peak_bytes = max(target.peak_bytes, target.bytes)

    def release(self, category: str, count: int = 1, size_bytes: int = 0) -> None:
        target = self.categories.get(category)
        if target is None:
            return
        target.count = max(0, target.count - count)
        target.bytes = max(0, target.bytes - size_bytes)

    def snapshot(self) -> dict[str, Any]:
        return {
            "totalBytes": sum(item.bytes for item in self.categories.values()),
            "peakTotalBytes": max(
                (item.peak_bytes for item in self.categories.values()),
                default=0,
            ),
            "totalLimitBytes": self.limits.max_total_bytes,
            "rejections": self.rejections,
            "categories": {name: item.snapshot() for name, item in sorted(self.categories.items())},
        }


def percentile(values: list[float | int], percent: float) -> float:
    """Linear-interpolated percentile; empty input is zero."""

    if not values:
        return 0.0
    ordered = sorted(float(value) for value in values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * (percent / 100.0)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def ratio(numerator: float, denominator: float) -> float:
    if denominator <= 0:
        return 0.0 if numerator <= 0 else float("inf")
    return numerator / denominator
