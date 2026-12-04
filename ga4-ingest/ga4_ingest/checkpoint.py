"""Blob-backed checkpointing, so an interrupted backfill resumes.

The C# implementation had none: a run that died at day 300 of 365 started again
from day 1, re-inserting everything it had already loaded. Combined with having
no dedup, that is how duplicate rows accumulated.

State is one JSON document per requested window, holding the partition keys
already completed. Writes are conditional on the ETag so that two scaled-out
instances finishing partitions at the same moment merge their progress rather
than overwriting each other.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timezone
from typing import Callable

logger = logging.getLogger(__name__)

STATE_VERSION = 1

# read_fn() -> (state, etag); state is {} when the document does not exist.
ReadFn = Callable[[], "tuple[dict, str | None]"]
# write_fn(state, etag) -> new etag. Must raise ConcurrencyError if the ETag moved.
WriteFn = Callable[[dict, "str | None"], "str | None"]


class ConcurrencyError(RuntimeError):
    """Another writer modified the checkpoint between our read and write."""


class CheckpointStore:
    """Tracks which partitions of a window have completed.

    ``read_fn``/``write_fn`` are injected so the store is testable without Azure,
    and so the same logic serves any backend that can do a conditional write.
    """

    def __init__(
        self,
        read_fn: ReadFn,
        write_fn: WriteFn,
        window_key: str,
        enabled: bool = True,
        max_write_attempts: int = 5,
    ) -> None:
        self._read_fn = read_fn
        self._write_fn = write_fn
        self._window_key = window_key
        self._enabled = enabled
        self._max_write_attempts = max_write_attempts

        self._lock = threading.Lock()
        self._completed: set[str] = set()
        self._loaded = False

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def completed(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._completed)

    def load(self) -> frozenset[str]:
        """Read existing state. A missing or unreadable document means 'start fresh'."""
        if not self._enabled:
            self._loaded = True
            return frozenset()
        try:
            state, _ = self._read_fn()
        except Exception as exc:  # noqa: BLE001 - checkpointing must never break a run
            logger.warning("could not read checkpoint for %s, starting fresh: %s", self._window_key, exc)
            state = {}
        with self._lock:
            self._completed = set(self._extract_keys(state))
            self._loaded = True
            found = len(self._completed)
        if found:
            logger.info("Resuming: %d date range(s) already done.", found)
            logger.debug(
                "checkpoint for %s holds %d completed partition(s)",
                self._window_key,
                found,
            )
        return frozenset(self._completed)

    def is_done(self, partition_key: str) -> bool:
        with self._lock:
            return partition_key in self._completed

    def mark_done(self, partition_key: str) -> None:
        with self._lock:
            self._completed.add(partition_key)

    def flush(self) -> None:
        """Merge local progress into the stored document.

        Read-modify-write under ETag retry, so concurrent instances union their
        completed partitions instead of last-writer-wins clobbering.
        """
        if not self._enabled:
            return

        with self._lock:
            local = set(self._completed)

        for attempt in range(1, self._max_write_attempts + 1):
            try:
                state, etag = self._read_fn()
                merged = set(self._extract_keys(state)) | local
                payload = {
                    "version": STATE_VERSION,
                    "window": self._window_key,
                    "completed": sorted(merged),
                    "updatedAt": datetime.now(timezone.utc).isoformat(),
                }
                self._write_fn(payload, etag)
                logger.debug(
                    "checkpoint %s flushed with %d completed partition(s)", self._window_key, len(merged)
                )
                return
            except ConcurrencyError:
                logger.debug(
                    "checkpoint %s write raced (attempt %d/%d), re-reading",
                    self._window_key,
                    attempt,
                    self._max_write_attempts,
                )
                continue
            except Exception as exc:  # noqa: BLE001 - never fail a successful load over bookkeeping
                logger.warning("could not write checkpoint for %s: %s", self._window_key, exc)
                return

        logger.warning(
            "gave up writing checkpoint for %s after %d attempts; the next run may redo partitions",
            self._window_key,
            self._max_write_attempts,
        )

    @staticmethod
    def _extract_keys(state: dict | None) -> list[str]:
        if not isinstance(state, dict):
            return []
        completed = state.get("completed")
        if not isinstance(completed, list):
            return []
        return [key for key in completed if isinstance(key, str)]


def blob_checkpoint_backend(
    connection_string: str, container: str, blob_name: str
) -> tuple[ReadFn, WriteFn]:
    """Build read/write closures over one blob, with ETag-conditional writes."""
    from azure.core import MatchConditions
    from azure.core.exceptions import ResourceModifiedError, ResourceNotFoundError
    from azure.storage.blob import BlobServiceClient

    container_client = BlobServiceClient.from_connection_string(
        connection_string
    ).get_container_client(container)
    blob_client = container_client.get_blob_client(blob_name)

    def read() -> tuple[dict, str | None]:
        try:
            download = blob_client.download_blob()
            text = download.readall().decode("utf-8")
            etag = download.properties.etag
        except ResourceNotFoundError:
            return {}, None
        if not text.strip():
            return {}, etag
        try:
            return json.loads(text), etag
        except json.JSONDecodeError:
            logger.warning("checkpoint blob %s is not valid JSON; ignoring it", blob_name)
            return {}, etag

    def write(state: dict, etag: str | None) -> str | None:
        payload = json.dumps(state, indent=2).encode("utf-8")
        kwargs: dict = {"overwrite": True}
        if etag is not None:
            kwargs["etag"] = etag
            kwargs["match_condition"] = MatchConditions.IfNotModified
        try:
            result = blob_client.upload_blob(payload, **kwargs)
        except ResourceModifiedError as exc:
            raise ConcurrencyError(str(exc)) from exc
        return getattr(result, "etag", None)

    return read, write
