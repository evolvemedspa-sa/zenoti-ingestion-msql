"""GA4 retrieval: authentication, paging, and quota-aware retries.

Two things here are worth drawing out, because both are departures from the C#
implementation and both matter for correctness.

**Deterministic ordering.** ``offset``/``limit`` paging is only sound if the
underlying result order is stable across requests - each page is a fresh query
with a new offset, so an unordered result set can return the same row on two
pages and miss another entirely. The C# helper sent no ``orderBys`` at all (its
unreferenced blob-export twin did, on ``date`` alone). Every report here is
ordered by the full dimension list, which makes the ordering total and the paging
correct.

**Retry on quota exhaustion.** The C# code had no retry: a transient 429 killed
the page, and because the loop ``break``s on error it silently truncated the pull
while reporting success. Parallel partition fetching burns quota faster than the
sequential original, so backoff is not optional.
"""

from __future__ import annotations

import json
import logging
import random
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Iterator, Sequence

from .config import Settings
from .models import Batch, Row
from .partitions import Partition
from .transforms import GA4_DATE_DIMENSIONS, coerce_metric_value, normalise_ga4_date

logger = logging.getLogger(__name__)

ANALYTICS_READONLY_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"

# One page of results: the rows, plus the total GA4 reports for the query when it
# chooses to supply one.
ReportPage = tuple[list[list[str]], int | None]

# (start_date, end_date, offset, limit) -> ReportPage
ReportRunner = Callable[[str, str, int, int], ReportPage]


class GA4Error(RuntimeError):
    """A GA4 report could not be retrieved."""


def _is_retryable(exc: BaseException) -> bool:
    """Decide whether an exception is worth retrying.

    Matched by class name and message text so that the google SDK need not be
    imported (or installed) just to classify an error. The tested-for names cover
    ``google.api_core.exceptions``: ResourceExhausted (429), TooManyRequests,
    ServiceUnavailable (503), InternalServerError (500), DeadlineExceeded (504),
    Aborted (409).
    """
    retryable_names = {
        "ResourceExhausted",
        "TooManyRequests",
        "ServiceUnavailable",
        "InternalServerError",
        "DeadlineExceeded",
        "Aborted",
        "RetryError",
    }
    if type(exc).__name__ in retryable_names:
        return True
    text = str(exc).lower()
    return any(
        marker in text
        for marker in ("429", "503", "resource_exhausted", "quota", "rate limit", "unavailable")
    )


@dataclass(slots=True)
class GA4Client:
    """Fetches report rows for a partition, paging until exhausted.

    ``runner`` is the injection seam: production leaves it ``None`` and the real
    SDK-backed runner is built lazily on first use, so importing this module (and
    therefore running the test suite) never needs the Google SDK or network.
    """

    property_id: str
    columns: tuple[str, ...]
    dimensions: tuple[str, ...]
    metrics: tuple[str, ...]
    event_filter: str
    page_size: int = 10000
    max_retries: int = 5
    retry_base_delay_s: float = 2.0
    runner: ReportRunner | None = None

    @classmethod
    def from_settings(
        cls, settings: Settings, runner: ReportRunner | None = None
    ) -> "GA4Client":
        return cls(
            property_id=settings.ga4_property_id,
            # The full request, which is the primary fields plus any extended ones.
            columns=settings.query_columns,
            dimensions=settings.query_dimensions,
            metrics=settings.query_metrics,
            event_filter=settings.ga4_event_filter,
            page_size=settings.ga4_page_size,
            max_retries=settings.ga4_max_retries,
            retry_base_delay_s=settings.ga4_retry_base_delay_s,
            runner=runner,
        )

    @classmethod
    def from_group(
        cls,
        settings: Settings,
        dimensions: tuple[str, ...],
        index: int,
        runner: ReportRunner | None = None,
    ) -> "GA4Client":
        """One request's share of the configured fields.

        Used only when the field set is too wide for a single request - see
        ``Settings.request_groups``. For a one-group configuration
        :meth:`from_settings` is the same client, so the common path builds
        nothing extra.

        **Only the first group carries metrics.** Requesting them in every group
        would return the same figure at several different grains, and nothing
        downstream could say which one the join should keep. The anchor group
        owns them instead, and because the MERGE sums them per business key
        (``build_merge_sql``) the total survives the coarser grouping.
        """
        metrics = settings.query_metrics if index == 0 else ()
        index_of = settings.query_field_index
        columns = tuple(
            settings.query_columns[index_of[field]] for field in dimensions + metrics
        )
        return cls(
            property_id=settings.ga4_property_id,
            columns=columns,
            dimensions=dimensions,
            metrics=metrics,
            event_filter=settings.ga4_event_filter,
            page_size=settings.ga4_page_size,
            max_retries=settings.ga4_max_retries,
            retry_base_delay_s=settings.ga4_retry_base_delay_s,
            runner=runner,
        )

    # ------------------------------------------------------------------ #
    # Fetching
    # ------------------------------------------------------------------ #

    def iter_batches(self, partition: Partition) -> Iterator[Batch]:
        """Yield one :class:`Batch` per page of this partition.

        A generator so that a partition's rows are handed to the sinks as they
        arrive instead of being accumulated. The C# implementation held every row
        for the whole window in one ``DataTable`` *plus* a second copy in a CSV
        ``StringBuilder`` - which is precisely what makes a multi-year backfill
        fall over.
        """
        runner = self.runner or self._build_runner()
        start = partition.start.isoformat()
        end = partition.end.isoformat()

        offset = 0
        page = 1
        total_rows = 0

        while True:
            rows, reported_total = self._page_with_retry(runner, start, end, offset, page)
            if not rows:
                if page == 1:
                    logger.info("No data for %s.", partition.key)
                break

            yield Batch(columns=self.columns, rows=[self._render_row(r) for r in rows])

            total_rows += len(rows)
            if len(rows) < self.page_size:
                break
            if reported_total is not None and offset + len(rows) >= reported_total:
                break

            offset += len(rows)
            page += 1

        logger.debug(
            "partition %s fetched %d row(s) over %d page(s)", partition.key, total_rows, page
        )

    def _page_with_retry(
        self, runner: ReportRunner, start: str, end: str, offset: int, page: int
    ) -> ReportPage:
        """Fetch one page, retrying transient/quota failures with jittered backoff."""
        attempt = 0
        while True:
            attempt += 1
            try:
                return runner(start, end, offset, self.page_size)
            except Exception as exc:
                if attempt > self.max_retries or not _is_retryable(exc):
                    raise GA4Error(
                        f"GA4 report failed for {start}..{end} at offset {offset} "
                        f"(page {page}) after {attempt} attempt(s): {exc}"
                    ) from exc
                # Exponential backoff with full jitter: parallel workers hitting a
                # quota wall should not all retry in lockstep.
                delay = self.retry_base_delay_s * (2 ** (attempt - 1))
                delay = min(delay, 60.0) * (0.5 + random.random() / 2)
                logger.warning(
                    "GA4 page %d (offset %d) attempt %d/%d failed, retrying in %.1fs: %s",
                    page,
                    offset,
                    attempt,
                    self.max_retries,
                    delay,
                    exc,
                )
                time.sleep(delay)

    def _render_row(self, raw: Sequence[str]) -> Row:
        """Map raw GA4 values onto SQL-typed values, positionally by field."""
        if len(raw) != len(self.dimensions) + len(self.metrics):
            raise GA4Error(
                f"GA4 returned {len(raw)} values but {len(self.dimensions)} dimensions and "
                f"{len(self.metrics)} metrics were requested. Check GA4_DIMENSIONS/GA4_METRICS."
            )

        # Every date-shaped dimension, not just the one called "date": GA4 returns
        # firstSessionDate in the same yyyyMMdd form, and it would otherwise reach
        # a DATE column as the literal string "20250131".
        date_indexes = {
            index
            for index, name in enumerate(self.dimensions)
            if name in GA4_DATE_DIMENSIONS
        }
        metric_start = len(self.dimensions)

        rendered: list[object] = []
        for index, value in enumerate(raw):
            if index in date_indexes:
                rendered.append(normalise_ga4_date(value))
            elif index >= metric_start:
                rendered.append(coerce_metric_value(value))
            else:
                rendered.append(None if value is None else str(value))
        return tuple(rendered)

    # ------------------------------------------------------------------ #
    # Real SDK wiring
    # ------------------------------------------------------------------ #

    def _build_runner(self) -> ReportRunner:
        from .secrets import load_service_account_credentials

        credentials = load_service_account_credentials()
        return self._sdk_runner(credentials)

    def _sdk_runner(self, credentials: Any) -> ReportRunner:
        """Build the runner backed by the official GA4 client."""
        from google.analytics.data_v1beta import BetaAnalyticsDataClient
        from google.analytics.data_v1beta.types import (
            DateRange,
            Dimension,
            Filter,
            FilterExpression,
            Metric,
            OrderBy,
            RunReportRequest,
        )

        client = BetaAnalyticsDataClient(credentials=credentials)
        property_path = f"properties/{self.property_id}"

        # DimensionOrderBy is nested on OrderBy in the protos, so it is reached
        # through OrderBy rather than imported by name - the C# original declares
        # it as a standalone type and there is no Python equivalent at that level.
        #
        # Order by every dimension: date is not unique, so ordering by it alone
        # still leaves ties that offset paging can straddle.
        order_bys = [
            OrderBy(dimension=OrderBy.DimensionOrderBy(dimension_name=name), desc=False)
            for name in self.dimensions
        ]

        def run(start: str, end: str, offset: int, limit: int) -> ReportPage:
            request = RunReportRequest(
                property=property_path,
                date_ranges=[DateRange(start_date=start, end_date=end)],
                dimensions=[Dimension(name=name) for name in self.dimensions],
                metrics=[Metric(name=name) for name in self.metrics],
                dimension_filter=FilterExpression(
                    filter=Filter(
                        field_name="eventName",
                        string_filter=Filter.StringFilter(value=self.event_filter),
                    )
                ),
                order_bys=order_bys,
                limit=limit,
                offset=offset,
                keep_empty_rows=False,
            )
            response = client.run_report(request)
            rows = [
                [value.value for value in row.dimension_values]
                + [value.value for value in row.metric_values]
                for row in response.rows
            ]
            return rows, (response.row_count or None)

        return run
