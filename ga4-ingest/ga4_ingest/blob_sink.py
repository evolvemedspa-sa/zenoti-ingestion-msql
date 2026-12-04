"""Blob storage: the CSV export, the failure file, and secret retrieval.

The CSV is streamed to a temporary file rather than assembled in memory, so peak
memory is independent of how much data a window holds. The C# version built the
whole export in a ``StringBuilder`` while simultaneously holding every row in a
``DataTable`` - two full copies of the result set in RAM.
"""

from __future__ import annotations

import csv
import logging
import os
import tempfile
import threading
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Sequence

from .models import Row
from .transforms import csv_cell

logger = logging.getLogger(__name__)


class BlobError(RuntimeError):
    """A blob operation failed."""


def _container_client(connection_string: str, container: str):
    from azure.storage.blob import BlobServiceClient

    return BlobServiceClient.from_connection_string(connection_string).get_container_client(
        container
    )


def download_secret_text(connection_string: str, container: str, blob_name: str) -> str:
    """Download a blob and decode it as UTF-8 text."""
    from azure.core.exceptions import ResourceNotFoundError

    try:
        client = _container_client(connection_string, container).get_blob_client(blob_name)
        return client.download_blob().readall().decode("utf-8")
    except ResourceNotFoundError as exc:
        raise BlobError(
            f"secret blob not found: {container}/{blob_name}. "
            "Check SECRETS_BLOB_CONTAINER_NAME and GA4_SERVICE_ACCOUNT_JSON_FILE_NAME."
        ) from exc
    except Exception as exc:  # noqa: BLE001 - surface a clear message either way
        raise BlobError(f"could not download {container}/{blob_name}: {exc}") from exc


class CsvFileWriter:
    """Thread-safe streaming CSV writer.

    Workers fetching partitions concurrently all append here; the lock is held
    only for the duration of one write, so there is no meaningful contention.
    """

    def __init__(self, columns: Sequence[str], prefix: str = "ga4-export-") -> None:
        self.columns = tuple(columns)
        self._lock = threading.Lock()
        self._count = 0
        self._closed = False

        handle, path = tempfile.mkstemp(prefix=prefix, suffix=".csv")
        self.path = Path(path)
        self._handle = os.fdopen(handle, "w", encoding="utf-8", newline="")
        self._writer = csv.writer(self._handle, lineterminator="\n")
        self._writer.writerow(list(self.columns))

    @property
    def count(self) -> int:
        with self._lock:
            return self._count

    def write_rows(self, rows: Sequence[Row]) -> int:
        with self._lock:
            if self._closed:
                raise RuntimeError("write_rows() called after close()")
            for row in rows:
                self._writer.writerow([csv_cell(value) for value in row])
            self._count += len(rows)
            return len(rows)

    def close(self) -> Path:
        with self._lock:
            if not self._closed:
                self._handle.close()
                self._closed = True
        return self.path

    def discard(self) -> None:
        """Close and delete the temporary file."""
        self.close()
        try:
            self.path.unlink()
        except OSError:  # pragma: no cover - best effort
            pass

    def __enter__(self) -> "CsvFileWriter":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


class BlobSink:
    """Uploads the run export and any rows that failed to load."""

    def __init__(
        self,
        connection_string: str,
        export_container: str,
        failure_container: str,
        checkpoint_container: str | None = None,
    ) -> None:
        self.connection_string = connection_string
        self.export_container = export_container
        self.failure_container = failure_container
        # Usually the export container, but GA4_CHECKPOINT_CONTAINER_NAME can
        # point it elsewhere. Without creating it here a separately-named
        # container never exists, and every checkpoint write fails into a
        # warning - so each run silently redoes the whole window.
        self.checkpoint_container = checkpoint_container

    def ensure_containers(self) -> None:
        containers = [self.export_container, self.failure_container]
        if self.checkpoint_container and self.checkpoint_container not in containers:
            containers.append(self.checkpoint_container)
        for container in containers:
            try:
                _container_client(self.connection_string, container).create_container()
                logger.info("created blob container %s", container)
            except Exception as exc:  # noqa: BLE001 - already-exists is not an error
                logger.debug("container %s not created (likely exists): %s", container, exc)

    def upload_export(
        self, csv_path: Path, window_start: date, window_end: date
    ) -> str:
        """Upload the run's CSV. Name pattern matches the C# original.

        ``ga4-transactioncomplete-full-<start>-<end>-<utcstamp>.csv`` is kept
        deliberately so that anything globbing for these files keeps working
        across the cutover.
        """
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        blob_name = (
            f"ga4-transactioncomplete-full-{window_start.isoformat()}-"
            f"{window_end.isoformat()}-{stamp}.csv"
        )
        client = _container_client(self.connection_string, self.export_container).get_blob_client(
            blob_name
        )
        with open(csv_path, "rb") as handle:
            client.upload_blob(handle, overwrite=True)
        logger.info(
            "CSV export saved: %s (%.1f KB)",
            blob_name,
            csv_path.stat().st_size / 1024,
        )
        return blob_name

    def upload_failure_rows(self, columns: Sequence[str], rows: Sequence[Row]) -> str | None:
        """Persist rows that could not be merged, using the same escaping as the export.

        The C# failure path joined values with a bare ``string.Join(",", ...)``
        and no escaping, so any comma inside a campaign name shifted every later
        column by one - in the very file you open to diagnose a bad load.
        """
        if not rows:
            return None

        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        blob_name = f"failed-inserts-{stamp}.csv"
        client = _container_client(self.connection_string, self.failure_container).get_blob_client(
            blob_name
        )

        writer = CsvFileWriter(columns, prefix="ga4-failed-")
        try:
            writer.write_rows(rows)
            path = writer.close()
            with open(path, "rb") as handle:
                client.upload_blob(handle, overwrite=True)
        finally:
            writer.discard()

        logger.warning(
            "uploaded %d failed row(s) to %s/%s", len(rows), self.failure_container, blob_name
        )
        return blob_name
