"""Pipeline orchestration: partitions in, rows loaded, one RunResult out.

The structural change from the C# implementation is that **all run state is
local**. The C# helper kept a static ``List<Task> insertTasks`` at class scope and
called ``insertTasks.Clear()`` at the start of every run. Because the timer
trigger and the HTTP trigger share that class, an on-demand run starting while the
nightly run was mid-flight cleared the nightly run's pending insert tasks - which
were then awaited by nobody - so those batches were neither awaited nor retried,
and the rows were silently lost.

Here each run owns its own executor, run identifier, and outcome list, so
overlapping runs cannot interfere.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date
from itertools import product
from typing import Any, Iterator, Sequence

from .blob_sink import BlobSink, CsvFileWriter
from .checkpoint import CheckpointStore, blob_checkpoint_backend
from .config import GA4_MAX_DIMENSIONS_PER_REQUEST, Settings, WindowError
from .ga4 import GA4Client
from .models import Batch, Row, RunResult
from .partitions import Partition, split_window
from .sql_sink import EXTENDED_DDL_SCRIPT, SqlSink, SqlSinkError

logger = logging.getLogger(__name__)

# Cap on rows buffered per partition purely so that a staging failure can still
# produce a diagnostic file. A deque with a maxlen needs no manual bookkeeping and
# cannot grow without bound, so peak memory stays predictable even on a backfill.
FAILURE_CAPTURE_LIMIT = 50_000


@dataclass(slots=True)
class PartitionOutcome:
    key: str
    rows: int = 0
    staged: int = 0
    staged_extended: int = 0
    skipped: bool = False
    error: str | None = None
    duration_s: float = 0.0
    captured: list[Row] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.error is None


def _build_sql_sink(settings: Settings) -> SqlSink:
    return SqlSink(
        connection_string=settings.resolved_sql_connection_string or "",
        target_table=settings.qualified_target_table,
        staging_table=settings.qualified_staging_table,
        columns=settings.columns,
        key_columns=settings.key_columns,
        metric_columns=settings.metric_columns,
        preferred_column=settings.preferred_column,
        driver=settings.sql_driver,
        batch_size=settings.ga4_batch_size,
        max_attempts=settings.sql_connect_max_attempts,
        base_delay_s=settings.sql_connect_base_delay_s,
    )


def _build_extended_sql_sink(settings: Settings) -> SqlSink:
    """The second table, fed a full fetched row rather than the primary projection.

    Same business key as the primary table - see ``GA4_EXTENDED_*``. Its columns
    are the primary ones plus every extended field, so ``query_columns`` is its
    column list, not ``columns``.
    """
    return SqlSink(
        connection_string=settings.resolved_sql_connection_string or "",
        target_table=settings.qualified_extended_target_table,
        staging_table=settings.qualified_extended_staging_table,
        columns=settings.query_columns,
        key_columns=settings.key_columns,
        metric_columns=settings.query_metric_columns,
        preferred_column=settings.query_preferred_column,
        driver=settings.sql_driver,
        batch_size=settings.ga4_batch_size,
        max_attempts=settings.sql_connect_max_attempts,
        base_delay_s=settings.sql_connect_base_delay_s,
        ddl_script=EXTENDED_DDL_SCRIPT,
    )


def _build_blob_sink(settings: Settings) -> BlobSink:
    return BlobSink(
        connection_string=settings.blob_storage_connection_string,
        export_container=settings.export_container_name,
        failure_container=settings.failure_container_name,
        checkpoint_container=settings.checkpoint_container_name,
    )


def _build_checkpoint(settings: Settings, window_key: str) -> CheckpointStore:
    blob_name = f"checkpoints/ga4-transactioncomplete-{window_key}.json"
    read_fn, write_fn = blob_checkpoint_backend(
        connection_string=settings.blob_storage_connection_string,
        container=settings.checkpoint_container_name,
        blob_name=blob_name,
    )
    return CheckpointStore(
        read_fn=read_fn,
        write_fn=write_fn,
        window_key=window_key,
        enabled=settings.ga4_checkpoint_enabled,
    )


def _project(batch: Batch, columns: tuple[str, ...], projection: tuple[int, ...]) -> Batch:
    """Re-shape one fetched batch into a sink's column layout.

    With no extended fields configured the projection is the identity and the
    batch is returned unchanged, so the single-table path does no per-row work.
    """
    if batch.columns == columns:
        return batch
    return Batch(
        columns=columns,
        rows=[tuple(row[index] for index in projection) for row in batch.rows],
    )


def _chunk(batch: Batch, size: int) -> list[Batch]:
    """Split a fetched page along the sink's batch size.

    ``stage_batches`` splits on ``batch_size`` itself, but only across the batches
    it is handed - so feeding it one page per call would let a page larger than
    ``batch_size`` reach ``executemany`` whole and quietly retire the setting.
    """
    if size <= 0 or len(batch) <= size:
        return [batch]
    rows = batch.rows
    return [
        Batch(columns=batch.columns, rows=rows[start : start + size])
        for start in range(0, len(rows), size)
    ]


def _stage_batch(sink: SqlSink, run_id: str, batch: Batch, size: int) -> int:
    """Stage one fetched page into one sink. Returns the rows staged."""
    return sink.stage_batches(run_id, _chunk(batch, size))


def _merge_sink(sink: SqlSink, *, run_id: str, staged: int, result: RunResult) -> int:
    """Fold one sink's staged rows into its target and report the collapse.

    Returns the merged row count - 0 when nothing was staged, or when the merge
    failed and the failure was recorded on ``result`` instead of raised, so a
    second sink still gets its turn.

    Every message names the target table. With two sinks in a run a bare "merge
    failed" no longer says which table is short of rows.
    """
    table = sink.target_table
    if staged <= 0:
        return 0
    try:
        merged = sink.merge(run_id)
    except SqlSinkError as exc:
        result.errors.append(f"could not save to {table}: {exc}")
        logger.error("Could not save data to %s: %s", table, exc)
        return 0

    # The merge emits one row per business key, so a booking that spanned several
    # sessions arrives as fewer rows than it staged. Worth saying out loud: it
    # means the site fired Transaction Complete more than once for the same
    # booking, and the collapsed rows differ in attribution rather than being
    # exact duplicates.
    collapsed = staged - merged
    if collapsed > 0:
        logger.debug(
            "run %s collapsed %d staged row(s) onto an existing key in %s "
            "(%d staged, %d merged): a booking spanning several sessions",
            run_id,
            collapsed,
            table,
            staged,
            merged,
        )
    return merged


def run_pipeline(
    settings: Settings,
    start: str | date | None = None,
    end: str | date | None = None,
    dry_run: bool = False,
    *,
    ga4_client: GA4Client | Sequence[GA4Client] | None = None,
    sql_sink: SqlSink | None = None,
    sql_sink_extended: SqlSink | None = None,
    blob_sink: BlobSink | None = None,
    checkpoint_store: CheckpointStore | None = None,
) -> RunResult:
    """Pull GA4 for a window and load it into SQL and/or blob storage.

    Any dependency may be injected, which is what lets the test suite exercise the
    whole orchestration - partitioning, resume, error isolation - against fakes,
    with no network and no database.

    ``ga4_client`` is one client, or one per request group once the configured
    field set outgrows a single GA4 request (see ``Settings.request_groups``).

    ``dry_run`` skips SQL entirely: GA4 credentials and blob access are still
    exercised (and the CSV is still written), which makes it the right way to
    separate an auth problem from a database problem.
    """
    started = time.monotonic()
    run_id = uuid.uuid4().hex[:16]

    window_start, window_end = settings.resolve_window(start, end)
    window_key = f"{window_start.isoformat()}..{window_end.isoformat()}"
    partitions = split_window(window_start, window_end, settings.ga4_partition_days)

    result = RunResult(
        run_id=run_id,
        window_start=window_start,
        window_end=window_end,
        partitions_total=len(partitions),
        dry_run=dry_run,
    )

    days = (window_end - window_start).days + 1
    logger.info(
        "Importing GA4 data for %s to %s (%d day%s)%s.",
        window_start.strftime("%b %d, %Y"),
        window_end.strftime("%b %d, %Y"),
        days,
        "" if days == 1 else "s",
        " — dry run" if dry_run else "",
    )
    logger.debug("run %s config: %s", run_id, settings.redacted_summary())

    use_sql = settings.ga4_enable_sql and not dry_run
    use_blob = settings.ga4_enable_blob_export

    clients = _clients_for(settings, ga4_client)
    if len(clients) > 1:
        logger.debug(
            "run %s: the field set exceeds GA4's %d-dimension ceiling, so each "
            "partition takes %d requests rejoined on %s",
            run_id,
            GA4_MAX_DIMENSIONS_PER_REQUEST,
            len(clients),
            list(settings.key_columns),
        )
    sink_sql = sql_sink if use_sql else None
    if use_sql and sink_sql is None:
        sink_sql = _build_sql_sink(settings)
    # The second table rides on the same fetch, so it is built only when at least
    # one extended field is configured - an unconfigured deployment never opens a
    # second connection or verifies a second schema.
    sink_sql_extended = sql_sink_extended if use_sql else None
    if use_sql and sink_sql_extended is None and settings.extended_enabled:
        sink_sql_extended = _build_extended_sql_sink(settings)
    sink_blob = blob_sink or (_build_blob_sink(settings) if use_blob else None)

    checkpoint = checkpoint_store
    if checkpoint is None:
        checkpoint = _build_checkpoint(settings, window_key)
    checkpoint.load()

    # The export stays the primary table's shape. It is deliberately
    # C#-compatible, and a column of extra values under the old header would be a
    # file that parses and means something different.
    csv_writer = CsvFileWriter(settings.columns) if use_blob else None
    failed_rows: list[Row] = []

    try:
        if sink_blob is not None:
            sink_blob.ensure_containers()
        if sink_sql is not None:
            sink_sql.verify_schema()
        if sink_sql_extended is not None:
            sink_sql_extended.verify_schema()

        outcomes = _run_partitions(
            partitions=partitions,
            settings=settings,
            run_id=run_id,
            clients=clients,
            sql_sink=sink_sql,
            sql_sink_extended=sink_sql_extended,
            csv_writer=csv_writer,
            checkpoint=checkpoint,
            dry_run=dry_run,
        )

        for outcome in outcomes:
            if outcome.skipped:
                result.partitions_skipped += 1
            elif outcome.ok:
                result.partitions_ok += 1
            else:
                result.partitions_failed += 1
                result.errors.append(f"partition {outcome.key}: {outcome.error}")
            result.rows_fetched += outcome.rows
            result.rows_staged += outcome.staged
            result.rows_staged_extended += outcome.staged_extended
            if outcome.captured:
                failed_rows.extend(outcome.captured)

        if sink_sql is not None:
            result.rows_merged = _merge_sink(
                sink_sql, run_id=run_id, staged=result.rows_staged, result=result
            )
        if sink_sql_extended is not None:
            result.rows_merged_extended = _merge_sink(
                sink_sql_extended,
                run_id=run_id,
                staged=result.rows_staged_extended,
                result=result,
            )

        if csv_writer is not None and csv_writer.count > 0:
            result.rows_exported = csv_writer.count
            try:
                path = csv_writer.close()
                if sink_blob is not None:
                    result.export_blob = sink_blob.upload_export(path, window_start, window_end)
            except Exception as exc:  # noqa: BLE001 - the load itself already succeeded
                result.errors.append(f"export upload failed: {exc}")
                logger.error("run %s export upload failed: %s", run_id, exc)
            finally:
                csv_writer.discard()
                csv_writer = None

        if failed_rows and sink_blob is not None:
            result.failure_rows = len(failed_rows)
            try:
                result.failure_blob = sink_blob.upload_failure_rows(settings.columns, failed_rows)
            except Exception as exc:  # noqa: BLE001
                result.errors.append(f"failure-row upload failed: {exc}")
                logger.error("run %s failure-row upload failed: %s", run_id, exc)

        if dry_run:
            logger.info("Dry run: database not touched, checkpoint not saved.")
        else:
            checkpoint.flush()
    finally:
        if csv_writer is not None:
            csv_writer.discard()
        if sink_sql is not None:
            sink_sql.close()
        if sink_sql_extended is not None:
            sink_sql_extended.close()

    result.duration_s = time.monotonic() - started
    log_summary(result)
    return result


def _run_partitions(
    *,
    partitions: list[Partition],
    settings: Settings,
    run_id: str,
    clients: Sequence[GA4Client],
    sql_sink: SqlSink | None,
    sql_sink_extended: SqlSink | None,
    csv_writer: CsvFileWriter | None,
    checkpoint: CheckpointStore,
    dry_run: bool = False,
) -> list[PartitionOutcome]:
    """Fetch every partition that is not already checkpointed, with bounded concurrency.

    ``dry_run`` still *reads* the checkpoint, so a preview reports which windows a
    real run would skip, but never writes to it: nothing was loaded, so recording
    the partition as done would make the next real run skip it and silently drop
    those rows.
    """
    todo: list[Partition] = []
    skipped: list[PartitionOutcome] = []
    for partition in partitions:
        if checkpoint.is_done(partition.key):
            logger.info("Skipping %s — already imported.", partition.key)
            skipped.append(PartitionOutcome(key=partition.key, skipped=True))
        else:
            todo.append(partition)

    outcomes: list[PartitionOutcome] = list(skipped)
    if not todo:
        return outcomes

    workers = max(1, min(settings.ga4_max_concurrency, len(todo)))
    logger.info("Fetching %d date range%s of data...", len(todo), "" if len(todo) == 1 else "s")

    completed = 0

    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ga4-partition") as pool:
        futures = {
            pool.submit(
                _process_partition,
                partition=partition,
                settings=settings,
                run_id=run_id,
                clients=clients,
                sql_sink=sql_sink,
                sql_sink_extended=sql_sink_extended,
                csv_writer=csv_writer,
            ): partition
            for partition in todo
        }
        for future in as_completed(futures):
            partition = futures[future]
            try:
                outcome = future.result()
            except Exception as exc:  # noqa: BLE001 - isolate one partition from the run
                logger.exception("Unexpected problem on %s", partition.key)
                outcome = PartitionOutcome(key=partition.key, error=f"{type(exc).__name__}: {exc}")
            completed += 1
            logger.info(
                "%d of %d: %s — %s, %d rows",
                completed,
                len(todo),
                partition.key,
                "done" if outcome.ok else "FAILED",
                outcome.rows,
            )
            if outcome.ok and not dry_run:
                checkpoint.mark_done(outcome.key)
                # Persist each partition as it finishes, so a killed process
                # resumes instead of redoing the whole window. Flush is an
                # ETag-merged read-modify-write, and runs serially here.
                checkpoint.flush()
            elif outcome.ok:
                logger.debug(
                    "dry run: not recording partition %s as complete", outcome.key
                )
            outcomes.append(outcome)
    return outcomes


def _clients_for(
    settings: Settings, injected: GA4Client | Sequence[GA4Client] | None
) -> tuple[GA4Client, ...]:
    """The GA4 clients a partition is fetched with - one per request group.

    ``injected`` is a single client, which is what the test suite passes for a
    field set that fits in one request, or one client per group for a field set
    that does not. Left out entirely, the clients are built from settings and the
    real SDK runner is wired lazily on first use - so nothing reaches the Google
    SDK until a partition is actually fetched.
    """
    groups = settings.request_groups

    if isinstance(injected, GA4Client):
        if len(groups) == 1:
            # The one-request path uses the injected client exactly as given, so a
            # test can pin its field set. Nothing is rebuilt.
            return (injected,)
        # One client cannot serve several different requests, so its runner is
        # shared out across the groups - which is what lets a single fake
        # transport drive every request the way the real one would.
        return tuple(
            GA4Client.from_group(settings, group, index, runner=injected.runner)
            for index, group in enumerate(groups)
        )

    if injected is not None:
        clients = tuple(injected)
        if len(clients) != len(groups):
            raise ValueError(
                f"{len(clients)} GA4 client(s) were injected for {len(groups)} request "
                "group(s); there has to be one client per group."
            )
        return clients

    if len(groups) == 1:
        return (GA4Client.from_settings(settings),)
    return tuple(
        GA4Client.from_group(settings, group, index)
        for index, group in enumerate(groups)
    )


def _sum_metrics(rows: Sequence[Row], positions: Sequence[int]) -> tuple[Any, ...]:
    """Total each metric column across one key's rows in a single group.

    ``None`` rather than ``0`` where no row supplied a value, so "GA4 did not
    report this" stays distinguishable from a genuine zero. The MERGE's own
    ``SUM`` ignores NULLs either way, so the total is unaffected.
    """
    totals: list[Any] = []
    for position in positions:
        total: Any = None
        for row in rows:
            value = row[position]
            if value is None:
                continue
            total = value if total is None else total + value
        totals.append(total)
    return tuple(totals)


def _ordered_keys(per_group: Sequence[dict[tuple, list[Row]]]) -> list[tuple]:
    """Every business key seen in any group, in the order it was first seen."""
    keys: list[tuple] = []
    seen: set[tuple] = set()
    for buckets in per_group:
        for key in buckets:
            if key not in seen:
                seen.add(key)
                keys.append(key)
    return keys


def _stitched_batches(
    settings: Settings,
    clients: Sequence[GA4Client],
    partition: Partition,
    outcome: PartitionOutcome,
) -> Iterator[Batch]:
    """Yield a partition's rows, with each request group's values joined on the key.

    With one request there is nothing to join and the batches go straight
    through. That is the path every field set under GA4's ceiling takes -
    including the original seven dimensions plus the event filter - so the common
    case does no extra work at all.
    """
    if len(clients) == 1:
        for batch in clients[0].iter_batches(partition):
            assert isinstance(batch, Batch)
            outcome.rows += len(batch)
            yield batch
        return

    yield from _stitch_groups(settings, clients, partition, outcome)


def _stitch_groups(
    settings: Settings,
    clients: Sequence[GA4Client],
    partition: Partition,
    outcome: PartitionOutcome,
) -> Iterator[Batch]:
    """Fetch every group, then emit the cross product of a key's rows across them.

    This is the one place the pipeline holds a whole partition in memory instead
    of streaming it: the join cannot emit a key's row until every group has
    reported that key. A key normally has exactly one row per group, so what is
    held is the partition's own size, not a multiple of it, and the cross product
    is a single row. It fans out only for a booking that spans several sessions -
    and the MERGE collapses that back to one row afterwards.
    """
    column_index = {column: i for i, column in enumerate(settings.query_columns)}
    key_indexes = tuple(column_index[column] for column in settings.key_columns)
    metric_positions = tuple(
        sorted(column_index[column] for column in settings.query_metric_columns)
    )
    metric_set = set(metric_positions)
    width = len(settings.query_columns)

    # One bucket of rows per group, each row spread across the full column
    # layout - the columns the group did not ask for stay NULL - so every group's
    # rows can be merged positionally with no mapping table.
    per_group: list[dict[tuple, list[Row]]] = []
    for client in clients:
        positions = tuple(column_index[column] for column in client.columns)
        buckets: dict[tuple, list[Row]] = {}
        for batch in client.iter_batches(partition):
            assert isinstance(batch, Batch)
            outcome.rows += len(batch)
            for row in batch.rows:
                spread = [None] * width
                for position, value in zip(positions, row):
                    spread[position] = value
                wide = tuple(spread)
                buckets.setdefault(tuple(wide[i] for i in key_indexes), []).append(wide)
        per_group.append(buckets)

    blank: Row = (None,) * width
    batch_size = max(1, settings.ga4_batch_size)
    buffer: list[Row] = []

    for key in _ordered_keys(per_group):
        # A group with no row for this key contributes one all-NULL row, so the
        # key still carries the other groups' values instead of disappearing.
        contributions = [buckets.get(key) or [blank] for buckets in per_group]
        anchor_totals = _sum_metrics(contributions[0], metric_positions)
        metrics_pending = True

        for combination in product(*contributions):
            merged = [None] * width
            for wide in combination:
                for position, value in enumerate(wide):
                    if value is not None and position not in metric_set:
                        merged[position] = value
            # The metrics ride exactly one stitched row per key. Copying them onto
            # every row would multiply them by the join, and the MERGE sums them
            # again - so a key with two rows in the anchor group would report
            # twice the events that actually fired.
            if metrics_pending:
                for position, value in zip(metric_positions, anchor_totals):
                    merged[position] = value
                metrics_pending = False

            buffer.append(tuple(merged))
            if len(buffer) >= batch_size:
                yield Batch(columns=settings.query_columns, rows=buffer)
                buffer = []

    if buffer:
        yield Batch(columns=settings.query_columns, rows=buffer)


def _process_partition(
    *,
    partition: Partition,
    settings: Settings,
    run_id: str,
    clients: Sequence[GA4Client],
    sql_sink: SqlSink | None,
    csv_writer: CsvFileWriter | None,
    sql_sink_extended: SqlSink | None = None,
) -> PartitionOutcome:
    """Fetch one partition and fan it out to the CSV writer and both SQL sinks.

    ``clients`` holds one client per request group - a single one while the field
    set fits in one GA4 request, more once the 9-dimension ceiling forces the
    fetch to be split and rejoined. Either way the batches arrive as one stream
    in the extended table's column order, so nothing below this point knows or
    cares how many requests it took.

    One generator feeds every destination, so rows are materialised once and the
    row count is computed in one place rather than four. The extended sink gets
    each batch whole; the primary sink, the CSV writer and the failure capture
    all get the *same* projected batch, because the request now carries more
    fields than the original table has columns.

    Both sinks are staged inside one loop, so a failure in either raises out of
    the same ``try``: the partition has one outcome and is marked done only when
    every group was fetched and every destination took its rows.
    """
    started = time.monotonic()
    outcome = PartitionOutcome(key=partition.key)
    captured: deque[Row] = deque(maxlen=FAILURE_CAPTURE_LIMIT)
    primary_columns = settings.columns
    projection = settings.column_projection
    batch_size = settings.ga4_batch_size

    def tee() -> Any:
        for batch in _stitched_batches(settings, clients, partition, outcome):
            # Projected once per batch, and shared by all three primary-shaped
            # consumers - computing it per consumer would walk every row again.
            primary = _project(batch, primary_columns, projection)
            if csv_writer is not None:
                csv_writer.write_rows(primary.rows)
            captured.extend(primary.rows)
            yield batch, primary

    try:
        for full, primary in tee():
            if sql_sink is not None:
                outcome.staged += _stage_batch(sql_sink, run_id, primary, batch_size)
            if sql_sink_extended is not None:
                outcome.staged_extended += _stage_batch(
                    sql_sink_extended, run_id, full, batch_size
                )
    except Exception as exc:  # noqa: BLE001 - record and let other partitions proceed
        outcome.error = f"{type(exc).__name__}: {exc}"
        outcome.captured = list(captured)
        logger.error("Problem on %s: %s", partition.key, exc)
    finally:
        outcome.duration_s = time.monotonic() - started
        if outcome.ok:
            # The orchestrator logs the user-facing progress line, which knows the
            # partition count; this one carries the same numbers at DEBUG.
            logger.debug(
                "partition %s done rows=%d staged=%d staged_extended=%d in %.2fs",
                partition.key,
                outcome.rows,
                outcome.staged,
                outcome.staged_extended,
                outcome.duration_s,
            )
    return outcome


def log_summary(result: RunResult) -> None:
    if result.succeeded:
        headline = "Finished successfully"
    elif result.partitions_ok > 0:
        headline = "Finished with problems"
    else:
        headline = "Failed"

    if result.dry_run:
        logger.info(
            "%s in %.1fs: %d rows read; CSV export saved. "
            "Database not touched (dry run).",
            headline,
            result.duration_s,
            result.rows_fetched,
        )
    else:
        logger.info(
            "%s in %.1fs: %d rows read, %d saved to the database, %d in the CSV export.",
            headline,
            result.duration_s,
            result.rows_fetched,
            result.rows_merged,
            result.rows_exported,
        )
    # Only when a second table was written: a one-table run's summary keeps the
    # exact shape it has always had.
    if result.rows_staged_extended or result.rows_merged_extended:
        logger.debug(
            "run %s extended table: staged=%d merged=%d",
            result.run_id,
            result.rows_staged_extended,
            result.rows_merged_extended,
        )
    for error in result.errors[:10]:
        logger.error("Problem: %s", error)
    if len(result.errors) > 10:
        logger.error("... and %d more problem(s).", len(result.errors) - 10)


__all__ = ["run_pipeline", "PartitionOutcome", "WindowError", "log_summary"]
