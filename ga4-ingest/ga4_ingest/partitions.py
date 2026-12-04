"""Splitting a date window into independently retrievable partitions.

This is what lifts the ceiling the C# implementation ran into. It paged with
``offset``/``limit`` only, and the GA4 Data API caps ``offset + limit`` at
250,000 rows per request - so a window holding more than that could not be
retrieved at all, however long it ran.

Splitting on ``date`` instead gives each chunk its own 250k budget, and makes the
chunks independent units of work that can be fetched concurrently and resumed
individually.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Iterator


@dataclass(frozen=True, slots=True)
class Partition:
    """An inclusive date range that is fetched as one unit."""

    start: date
    end: date

    @property
    def key(self) -> str:
        """Stable identity, used for checkpointing and log correlation."""
        if self.start == self.end:
            return self.start.isoformat()
        return f"{self.start.isoformat()}..{self.end.isoformat()}"

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def __str__(self) -> str:  # pragma: no cover - trivial
        return self.key


def split_window(start: date, end: date, partition_days: int = 1) -> list[Partition]:
    """Split an inclusive window into consecutive partitions.

    ``partition_days`` is clamped to at least 1; a window of a single day yields
    a single partition.
    """
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    span = max(int(partition_days), 1)

    partitions: list[Partition] = []
    cursor = start
    while cursor <= end:
        chunk_end = min(cursor + timedelta(days=span - 1), end)
        partitions.append(Partition(start=cursor, end=chunk_end))
        cursor = chunk_end + timedelta(days=1)
    return partitions


def iter_partitions(start: date, end: date, partition_days: int = 1) -> Iterator[Partition]:
    """Streaming variant of :func:`split_window`."""
    yield from split_window(start, end, partition_days)
