"""Azure SQL loading: batched staging inserts plus one idempotent MERGE.

Two defects from the C# implementation are fixed here, and the same design
choice fixes both.

The C# loader bulk-copied batches straight into the target table. When a bulk
copy failed part way through, ``SqlBulkCopy`` had already committed some rows;
the fallback then re-inserted row-wise **from row 1**, duplicating everything
that had landed. And because it was a plain ``INSERT`` with no key, re-running a
window or running two overlapping windows appended duplicates indefinitely.

Routing every batch through a staging table and collapsing it with a single
``MERGE`` on the business key removes both problems at once:

* A partially failed batch is harmless. The retry re-stages rows that may already
  be staged, and the ``MERGE`` folds them together, so the retry path cannot
  duplicate anything.
* Re-running a window converges on the same row set. Row *count* is unchanged by
  a repeat run, which is what the verification step in the README asserts.

``MERGE`` is fenced with ``HOLDLOCK``. SQL Server's ``MERGE`` is not safe under
concurrency without it - two concurrent merges can each fail to see the other's
uncommitted insert and both take the ``NOT MATCHED`` branch.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from typing import Iterable, Sequence

from .config import quote_identifier
from .models import Batch, Row

logger = logging.getLogger(__name__)

# GA4's synthesised "there was no campaign here" values. A booking that touched
# two sessions should take its attribution from the one that names a real
# campaign, so these are ranked last rather than treated as data.
DEFAULT_PREFERRED_PLACEHOLDERS = (
    "(not set)",
    "(referral)",
    "(organic)",
    "(none)",
    "(direct)",
)


class SqlSinkError(RuntimeError):
    """A SQL operation failed irrecoverably for this run."""


class StagingTableMissing(SqlSinkError):
    """The staging table does not exist. Points at the DDL script."""


class SchemaColumnMissing(SqlSinkError):
    """A configured column is absent from one of the tables. Points at the DDL script."""


# The schema-check messages name a DDL script, because that is the fix. Each table
# has its own: 001 creates the original table, 002 the extended one. Naming the
# wrong file is worse than naming none - it sends an operator to a script that
# cannot add the column the message just reported missing.
DEFAULT_DDL_SCRIPT = "sql/001_create_ga4_transaction_complete.sql"
EXTENDED_DDL_SCRIPT = "sql/002_create_ga4_transaction_complete_extended.sql"

# Native SQL Server error numbers worth retrying - carried over verbatim from the
# C# implementation, which had this part right. These are throttling, failover,
# and transient-connection conditions rather than query errors.
TRANSIENT_ERROR_NUMBERS = frozenset(
    {4060, 10928, 10929, 40197, 40501, 40613, 49918, 49919, 49920, 233, 64}
)

# SQLSTATEs for the same conditions: connection failure, deadlock, timeout.
TRANSIENT_SQLSTATES = frozenset(
    {"08S01", "08001", "08003", "08004", "08007", "40001", "HYT00", "HYT01"}
)

# Distinctive phrases that only appear in genuinely transient failures. SQLSTATE
# is the primary signal with ODBC; these cover the cases where a driver reports a
# generic state but an unmistakably transient message.
TRANSIENT_MARKERS = (
    "cannot open database",
    "not currently available",
    "deadlock victim",
    "timeout expired",
    "transport-level error",
    "network-related",
    "connection is busy",
    "server is not found",
    "database is being recovered",
    "resource limit",
    "too many connections",
)

# Native error numbers are only honoured in a bracketed or "Error N" form. A bare
# number search would match an innocuous count - the transient list contains 64 and
# 233, which turn up in ordinary messages - and retry a permanent failure.
_NUMBER_PATTERNS = (
    re.compile(r"\[(\d{1,6})\]"),
    re.compile(r"\berror[:\s]+(\d{1,6})\b", re.IGNORECASE),
)


def is_transient(exc: BaseException) -> bool:
    """Classify an ODBC error as retryable."""
    args = getattr(exc, "args", ())
    parts = [str(part) for part in args]
    sqlstate = parts[0].strip().upper() if parts else ""

    if sqlstate in TRANSIENT_SQLSTATES or sqlstate.startswith("08"):
        return True

    text = " ".join(parts)
    lowered = text.lower()
    if any(marker in lowered for marker in TRANSIENT_MARKERS):
        return True

    numbers: set[int] = set()
    for pattern in _NUMBER_PATTERNS:
        numbers.update(int(match) for match in pattern.findall(text))
    return bool(numbers & TRANSIENT_ERROR_NUMBERS)


def effective_connection_string(connection_string: str, driver: str) -> str:
    """Ensure the ODBC ``DRIVER=`` clause is present.

    The C# app handed its connection string to ``Microsoft.Data.SqlClient``, which
    has the driver compiled in. ``pyodbc`` needs it named explicitly, so an
    unchanged ``SQL_CONNECTION_STRING`` from the Function App would otherwise fail
    with "Invalid connection string attribute".
    """
    if "driver=" in connection_string.lower():
        return connection_string
    return f"DRIVER={{{driver}}};{connection_string}"


def _unquote(identifier: str) -> str:
    """Strip the quoting :func:`quote_identifier` added, for OBJECT_ID() lookups.

    ``OBJECT_ID`` takes a plain ``schema.table`` name, not a bracketed one.
    """
    return identifier.replace("[", "").replace("]", "")


def _object_exists(cursor) -> bool:
    """Whether the last ``OBJECT_ID`` query named an existing object."""
    row = cursor.fetchone()
    return row is not None and row[0] is not None


def missing_columns(available: Iterable[str], required: Sequence[str]) -> list[str]:
    """Required column names that the table does not have, in ``required`` order.

    Compared case-insensitively: SQL Server's default collation treats identifiers
    as case-insensitive, so a column configured as ``SessionDate`` is satisfied by
    a table column named ``sessiondate``. Returning the *configured* spelling keeps
    the error message pointing at the value the operator actually typed.
    """
    present = {name.lower() for name in available}
    return [name for name in required if name.lower() not in present]


def build_staging_insert_sql(
    staging_table: str, columns: Sequence[str]
) -> str:
    """INSERT for the staging table, RunId first."""
    names = [quote_identifier("RunId")] + [quote_identifier(c) for c in columns]
    placeholders = ", ".join("?" for _ in names)
    return (
        f"INSERT INTO {staging_table} ({', '.join(names)}) VALUES ({placeholders})"
    )


def _sql_string_literal(value: str) -> str:
    """Inline a value into SQL text, doubling any embedded quote."""
    return "'" + str(value).replace("'", "''") + "'"


def build_merge_sql(
    target_table: str,
    staging_table: str,
    columns: Sequence[str],
    key_columns: Sequence[str],
    metric_columns: Sequence[str] = (),
    preferred_column: str | None = None,
    preferred_placeholders: Sequence[str] = DEFAULT_PREFERRED_PLACEHOLDERS,
) -> str:
    """Build the staging -> target MERGE, collapsing to one row per business key.

    The source must yield **exactly one row per key**, or the ``MERGE`` attempts
    to update the same target row twice and SQL Server raises error 8672. Two
    different situations produce duplicate keys, and they need different answers:

    * A retried batch re-stages rows that already landed, identically. ``SELECT
      DISTINCT`` used to handle this - but it only collapses rows that match in
      *every* column.
    * One booking legitimately spans several sessions. GA4 then returns one row
      per session, all sharing ``(TransactionID, SessionDate)`` but differing in
      source, medium and campaign. These survive ``DISTINCT``, and they are the
      reason this is not a plain ``DISTINCT`` any more.

    So the source is ranked per key and only the winner is emitted:

    * ``preferred_column`` - the row whose value is *not* one of
      ``preferred_placeholders`` wins. That is what makes the collapse
      meaningful rather than arbitrary: when a booking touched both a direct
      session and an email campaign, the campaign session is the informative one.
    * Remaining ties break on the dimension columns in configured order, which is
      a total order over the row's own values. Re-running the same window
      therefore always picks the same row.
    * ``metric_columns`` are **summed** across every row for the key, not taken
      from the winner - an event that fired in three sessions fired three times,
      and dropping two of them would under-count.
    """
    column_list = [quote_identifier(c) for c in columns]
    key_set = set(key_columns)
    metric_set = set(metric_columns)

    unknown = sorted(metric_set - set(columns))
    if unknown:
        raise SqlSinkError(f"metric column(s) {unknown} are not in the column list")
    both = sorted(metric_set & key_set)
    if both:
        raise SqlSinkError(
            f"column(s) {both} are both business key and metric; a key cannot be summed"
        )
    if preferred_column is not None and preferred_column not in set(columns):
        raise SqlSinkError(
            f"preferred column {preferred_column!r} is not in the column list"
        )

    on_clause = " AND ".join(
        f"t.{quote_identifier(k)} = s.{quote_identifier(k)}" for k in key_columns
    )

    partition_by = ", ".join(quote_identifier(k) for k in key_columns)

    # Winner selection: informative value first, then a deterministic tie-break.
    order_terms: list[str] = []
    if preferred_column is not None:
        quoted = quote_identifier(preferred_column)
        placeholders = ", ".join(
            _sql_string_literal(v) for v in preferred_placeholders
        )
        is_placeholder = f"{quoted} IS NULL OR LTRIM(RTRIM({quoted})) = ''"
        if placeholders:
            is_placeholder += f" OR LTRIM(RTRIM({quoted})) IN ({placeholders})"
        order_terms.append(f"CASE WHEN {is_placeholder} THEN 1 ELSE 0 END")
    order_terms.extend(
        quote_identifier(c)
        for c in columns
        if c not in key_set and c not in metric_set
    )
    # A key is only ever one column here, so a bare value is enough to order by.
    order_by = ", ".join(order_terms) if order_terms else "(SELECT NULL)"

    ranked: list[str] = [
        quote_identifier(c) for c in columns if c not in metric_set
    ]
    for metric in columns:
        if metric in metric_set:
            ranked.append(
                f"SUM({quote_identifier(metric)}) OVER (PARTITION BY {partition_by}) "
                f"AS {quote_identifier('__sum_' + metric)}"
            )
    ranked.append(
        f"ROW_NUMBER() OVER (PARTITION BY {partition_by} ORDER BY {order_by}) AS [__rn]"
    )

    projection = ", ".join(
        (
            f"{quote_identifier('__sum_' + c)} AS {quote_identifier(c)}"
            if c in metric_set
            else quote_identifier(c)
        )
        for c in columns
    )
    source = (
        f"(SELECT {projection}\n"
        f"   FROM (SELECT {', '.join(ranked)}\n"
        f"           FROM {staging_table}\n"
        f"          WHERE RunId = ?) AS ranked\n"
        f"  WHERE [__rn] = 1) AS s"
    )

    update_columns = [c for c in columns if c not in key_set]
    clauses = []
    if update_columns:
        assignments = ", ".join(
            f"t.{quote_identifier(c)} = s.{quote_identifier(c)}" for c in update_columns
        )
        clauses.append(f"WHEN MATCHED THEN UPDATE SET {assignments}")

    insert_columns = ", ".join(column_list)
    insert_values = ", ".join(f"s.{quote_identifier(c)}" for c in columns)
    clauses.append(
        f"WHEN NOT MATCHED BY TARGET THEN INSERT ({insert_columns}) VALUES ({insert_values})"
    )

    return (
        f"MERGE {target_table} WITH (HOLDLOCK) AS t\n"
        f"USING {source}\n"
        f"  ON {on_clause}\n"
        + "\n".join(clauses)
        + ";"
    )


class SqlSink:
    """Loads batches into staging, then merges staging into the target.

    Connections are held per-thread: ``pyodbc`` connections are not thread-safe,
    and each partition worker needs its own. Staging connections run with
    ``autocommit`` on so that the rows are visible to the merge connection as
    soon as a batch completes.
    """

    def __init__(
        self,
        connection_string: str,
        target_table: str,
        staging_table: str,
        columns: Sequence[str],
        key_columns: Sequence[str],
        metric_columns: Sequence[str] = (),
        preferred_column: str | None = None,
        preferred_placeholders: Sequence[str] = DEFAULT_PREFERRED_PLACEHOLDERS,
        driver: str = "ODBC Driver 18 for SQL Server",
        batch_size: int = 5000,
        max_attempts: int = 5,
        base_delay_s: float = 1.5,
        ddl_script: str = DEFAULT_DDL_SCRIPT,
    ) -> None:
        if not key_columns:
            raise SqlSinkError("key_columns is empty; the MERGE needs a business key")

        self.connection_string = effective_connection_string(connection_string, driver)
        self.target_table = target_table
        self.staging_table = staging_table
        self.columns = tuple(columns)
        self.key_columns = tuple(key_columns)
        self.metric_columns = tuple(metric_columns)
        self.preferred_column = preferred_column
        self.batch_size = max(int(batch_size), 1)
        self.max_attempts = max(int(max_attempts), 1)
        self.base_delay_s = float(base_delay_s)
        # Which DDL file to name when the schema check fails. There are two tables
        # now and each has its own script; pointing at the wrong one sends an
        # operator to a file that will not fix what the message just reported.
        self.ddl_script = ddl_script

        self._insert_sql = build_staging_insert_sql(self.staging_table, self.columns)
        self._merge_sql = build_merge_sql(
            self.target_table,
            self.staging_table,
            self.columns,
            self.key_columns,
            metric_columns=self.metric_columns,
            preferred_column=self.preferred_column,
            preferred_placeholders=preferred_placeholders,
        )

        self._local = threading.local()
        self._connections: list = []
        self._connections_lock = threading.Lock()
        self._merge_connection = None

    # ------------------------------------------------------------------ #
    # Connections
    # ------------------------------------------------------------------ #

    def _open(self):
        import pyodbc

        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                connection = pyodbc.connect(self.connection_string, timeout=30)
                return connection
            except pyodbc.Error as exc:
                last_error = exc
                transient = is_transient(exc)
                logger.warning(
                    "SQL connect attempt %d/%d failed (transient=%s): %s",
                    attempt,
                    self.max_attempts,
                    transient,
                    exc,
                )
                if not transient or attempt == self.max_attempts:
                    break
                time.sleep(self.base_delay_s * attempt)

        raise SqlSinkError(
            f"could not open a SQL connection after {self.max_attempts} attempt(s): {last_error}"
        )

    def _staging_connection(self):
        connection = getattr(self._local, "connection", None)
        if connection is None:
            connection = self._open()
            connection.autocommit = True
            self._local.connection = connection
            with self._connections_lock:
                self._connections.append(connection)
        return connection

    def _get_merge_connection(self):
        if self._merge_connection is None:
            connection = self._open()
            connection.autocommit = False
            self._merge_connection = connection
        return self._merge_connection

    def close(self) -> None:
        for connection in list(self._connections):
            try:
                connection.close()
            except Exception:  # noqa: BLE001 - closing is best effort
                pass
        self._connections.clear()
        if self._merge_connection is not None:
            try:
                self._merge_connection.close()
            except Exception:  # noqa: BLE001
                pass
            self._merge_connection = None

    def __enter__(self) -> "SqlSink":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # ------------------------------------------------------------------ #
    # Schema check
    # ------------------------------------------------------------------ #

    def verify_schema(self) -> None:
        """Fail early, and with a useful message, if the DDL has not been applied.

        Checks columns as well as tables. Confirming only that the tables exist
        lets a newly configured dimension sail through startup and then fail
        inside the staging insert as an opaque "Invalid column name" that names
        neither the column nor the DDL file - which is exactly what an operator
        adding an attribute to GA4_COLUMN_MAP runs into.
        """
        connection = self._get_merge_connection()
        cursor = connection.cursor()
        try:
            staging_name = _unquote(self.staging_table)
            cursor.execute("SELECT OBJECT_ID(?, 'U')", staging_name)
            if not _object_exists(cursor):
                raise StagingTableMissing(
                    f"staging table {self.staging_table} does not exist. "
                    f"Run {self.ddl_script} against the target database."
                )

            target_name = _unquote(self.target_table)
            cursor.execute("SELECT OBJECT_ID(?, 'U')", target_name)
            if not _object_exists(cursor):
                raise SqlSinkError(
                    f"target table {self.target_table} does not exist. "
                    f"Run {self.ddl_script} against the target database."
                )

            # The staging table carries RunId plus every configured column; the
            # target carries the configured columns alone.
            self._verify_columns(cursor, staging_name, ("RunId", *self.columns), "staging", self.ddl_script)
            self._verify_columns(cursor, target_name, self.columns, "target", self.ddl_script)
        finally:
            cursor.close()

    @staticmethod
    def _verify_columns(
        cursor,
        table: str,
        required: Sequence[str],
        label: str,
        ddl_script: str = DEFAULT_DDL_SCRIPT,
    ) -> None:
        cursor.execute(
            "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(?)", table
        )
        missing = missing_columns({row[0] for row in cursor.fetchall()}, required)
        if missing:
            raise SchemaColumnMissing(
                f"{label} table {table} is missing column(s) {missing}. Every GA4 field "
                "reaches SQL through GA4_COLUMN_MAP, so each mapped column must exist in "
                f"both tables. Run {ddl_script} against the target database - see "
                "ATTRIBUTE-EXTENSION.md for the ALTER statements."
            )

    # ------------------------------------------------------------------ #
    # Loading
    # ------------------------------------------------------------------ #

    def stage_batches(self, run_id: str, batches: Iterable[Batch]) -> int:
        """Insert batches into staging, splitting on ``batch_size``.

        Returns the number of rows staged. A batch that fails transiently is
        retried with backoff; re-staging rows that already landed is safe because
        the merge de-duplicates. Non-transient failures propagate so the caller
        can mark just that partition as failed and carry on with the rest.
        """
        staged = 0
        pending: list[Row] = []
        columns = self.columns

        def flush(rows: list[Row]) -> None:
            nonlocal staged
            if not rows:
                return
            self._insert_rows_with_retry(run_id, rows)
            staged += len(rows)

        for batch in batches:
            if tuple(batch.columns) != tuple(columns):
                raise SqlSinkError(
                    f"batch columns {batch.columns} do not match the configured columns {columns}"
                )
            pending.extend(batch.rows)
            while len(pending) >= self.batch_size:
                flush(pending[: self.batch_size])
                del pending[: self.batch_size]
        flush(pending)
        return staged

    def _insert_rows_with_retry(self, run_id: str, rows: Sequence[Row]) -> None:
        connection = self._staging_connection()
        payload = [(run_id, *row) for row in rows]

        for attempt in range(1, self.max_attempts + 1):
            cursor = connection.cursor()
            try:
                cursor.fast_executemany = True
                cursor.executemany(self._insert_sql, payload)
                return
            except Exception as exc:  # noqa: BLE001 - classify below
                if attempt >= self.max_attempts or not is_transient(exc):
                    raise SqlSinkError(
                        f"staging insert of {len(rows)} row(s) failed on attempt "
                        f"{attempt}: {exc}"
                    ) from exc
                logger.warning(
                    "staging insert of %d row(s) attempt %d/%d failed, retrying: %s",
                    len(rows),
                    attempt,
                    self.max_attempts,
                    exc,
                )
                time.sleep(self.base_delay_s * attempt)
            finally:
                cursor.close()

    def merge(self, run_id: str) -> int:
        """Fold this run's staged rows into the target, then clean up staging."""
        connection = self._get_merge_connection()
        cursor = connection.cursor()
        try:
            cursor.execute(self._merge_sql, run_id)
            merged = cursor.rowcount
            cursor.execute(
                f"DELETE FROM {self.staging_table} WHERE RunId = ?", run_id
            )
            connection.commit()
            logger.info("merged %d row(s) into %s for run %s", merged, self.target_table, run_id)
            return max(merged, 0)
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, SqlSinkError):
                raise
            # The pipeline records a failed merge as a run error and keeps going;
            # a raw driver exception would instead escape run_pipeline entirely.
            raise SqlSinkError(
                f"merge into {self.target_table} failed for run {run_id}: {exc}"
            ) from exc
        finally:
            cursor.close()

    def discard_staged(self, run_id: str) -> None:
        """Drop this run's staging rows without merging (used by --dry-run)."""
        connection = self._get_merge_connection()
        cursor = connection.cursor()
        try:
            cursor.execute(f"DELETE FROM {self.staging_table} WHERE RunId = ?", run_id)
            connection.commit()
        finally:
            cursor.close()
