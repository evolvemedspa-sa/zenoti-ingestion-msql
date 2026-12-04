"""Value types shared across the pipeline.

Rows are carried positionally, aligned with a ``columns`` tuple held on the
batch, because that is the shape both consumers want: ``csv.writer`` takes a
sequence, and ``pyodbc``'s ``executemany`` takes a sequence of sequences.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

Scalar = Any
Row = tuple[Scalar, ...]


@dataclass(frozen=True, slots=True)
class Batch:
    """A chunk of rows sharing one column layout."""

    columns: tuple[str, ...]
    rows: list[Row]

    def __len__(self) -> int:
        return len(self.rows)

    def __bool__(self) -> bool:
        return bool(self.rows)


@dataclass(slots=True)
class RunResult:
    """Outcome of one pipeline run.

    Replaces the C# ``FetchGA4Data``, which returned ``void`` and swallowed every
    exception - so the HTTP trigger answered ``200 OK`` whether the run had
    inserted a million rows or failed to authenticate against GA4 at all.
    Callers can now distinguish full success, partial success, and total failure.
    """

    run_id: str
    window_start: date
    window_end: date
    partitions_total: int = 0
    partitions_ok: int = 0
    partitions_failed: int = 0
    partitions_skipped: int = 0
    rows_fetched: int = 0
    rows_staged: int = 0
    rows_merged: int = 0
    rows_exported: int = 0
    # The optional second table. Carried separately rather than folded into the
    # counts above, so a one-table deployment's numbers keep meaning exactly what
    # they meant before the second table existed.
    rows_staged_extended: int = 0
    rows_merged_extended: int = 0
    export_blob: str | None = None
    failure_blob: str | None = None
    failure_rows: int = 0
    dry_run: bool = False
    duration_s: float = 0.0
    errors: list[str] = field(default_factory=list)

    @property
    def succeeded(self) -> bool:
        return self.partitions_failed == 0 and not self.errors

    @property
    def partial(self) -> bool:
        return self.partitions_failed > 0 and self.partitions_ok > 0

    @property
    def http_status(self) -> int:
        """200 on full success, 207 on partial, 502 when everything failed."""
        if self.succeeded:
            return 200
        if self.partitions_ok > 0:
            return 207
        return 502

    def to_dict(self) -> dict[str, Any]:
        """JSON-serialisable summary, for the HTTP response body and logs."""
        return {
            "runId": self.run_id,
            "status": "succeeded" if self.succeeded else ("partial" if self.partial else "failed"),
            "windowStart": self.window_start.isoformat(),
            "windowEnd": self.window_end.isoformat(),
            "dryRun": self.dry_run,
            "partitions": {
                "total": self.partitions_total,
                "ok": self.partitions_ok,
                "failed": self.partitions_failed,
                "skippedAlreadyDone": self.partitions_skipped,
            },
            "rows": {
                "fetched": self.rows_fetched,
                "staged": self.rows_staged,
                "merged": self.rows_merged,
                "extendedStaged": self.rows_staged_extended,
                "extendedMerged": self.rows_merged_extended,
                "exported": self.rows_exported,
                "failedToLoad": self.failure_rows,
            },
            "exportBlob": self.export_blob,
            "failureBlob": self.failure_blob,
            "durationSeconds": round(self.duration_s, 3),
            "errors": self.errors[:20],
            "errorCount": len(self.errors),
        }
