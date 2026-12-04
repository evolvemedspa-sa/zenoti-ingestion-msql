"""Load an exported GA4TransactionComplete CSV into the SQL table.

The pipeline only goes *out* of GA4; this goes the other way. It exists for the
case where a CSV was exported from the original table (the one the C# app wrote
to) and now needs to land in the table this app maintains.

It deliberately does not reimplement any loading logic. It builds the same
:class:`~ga4_ingest.sql_sink.SqlSink` the pipeline builds and drives it the same
way, so this inherits staging plus the idempotent MERGE:

* re-running the same file is safe - rows already present are updated, not
  duplicated;
* a failure part way through leaves only staging rows, which the next run
  collapses.

Two things about the export it expects, both checked rather than assumed:

* ``SessionDate`` is ``dd/MM/yyyy``. The same date written ``MM/dd/yyyy`` would
  be read as a different day, so the format is verified against the data before
  anything is written.
* ``CreateDateTime``, when present, is **ignored**. The app's field set has no
  such column; lineage comes from ``LoadedAtUtc``, which the target's DEFAULT
  fills on insert.

Usage::

    python load_csv_to_sql.py GA4TransactionComplete_.csv --dry-run
    python load_csv_to_sql.py GA4TransactionComplete_.csv
"""

from __future__ import annotations

import argparse
import csv
import sys
import uuid
from datetime import datetime
from typing import Iterator, Sequence

import pyodbc

from ga4_ingest.config import ConfigError, load_settings
from ga4_ingest.models import Batch, Row
from ga4_ingest.pipeline import _build_sql_sink
from ga4_ingest.sql_sink import SqlSinkError, effective_connection_string

# SQL column -> CSV header. Only the columns the export actually carries; any
# other configured column (EventCount) is loaded as NULL.
CSV_SOURCE = {
    "TransactionID": "TransactionID",
    "ServiceLine": "ServiceLine",
    "SessionSource": "SessionSource",
    "SessionMedium": "SessionMedium",
    "SessionCampaign": "SessionCampaign",
    "SessionAdContent": "SessionAdContent",
    "SessionDate": "SessionDate",
}

DATE_FORMAT = "%d/%m/%Y"


class CsvLoadError(RuntimeError):
    """The CSV is not shaped the way the loader requires."""


def _verify_date_format(values: Sequence[str]) -> None:
    """Fail unless the dates are unambiguously ``dd/MM/yyyy``.

    A day-of-month above 12 cannot be a month, so finding one proves the order.
    Without that proof the format is a guess, and a wrong guess moves rows by up
    to eleven months while still parsing cleanly - the one failure mode here
    that would otherwise pass unnoticed.
    """
    first_parts = [v.strip().split("/")[0] for v in values if "/" in v]
    if not any(p.isdigit() and int(p) > 12 for p in first_parts):
        raise CsvLoadError(
            "SessionDate is not provably dd/MM/yyyy: no day component exceeds 12, "
            "so the first field could be a month. Confirm the export's date order "
            "before loading, or the rows will land on the wrong days."
        )


def parse_rows(path: str, columns: Sequence[str], encoding: str) -> Iterator[Row]:
    """Yield one tuple per CSV row, in ``columns`` order.

    Order matters: the staging insert is positional, so a tuple built in the
    wrong order would put values in the wrong columns without erroring.
    """
    with open(path, newline="", encoding=encoding) as handle:
        reader = csv.DictReader(handle)
        header = reader.fieldnames or []

        missing = [c for c in CSV_SOURCE.values() if c not in header]
        if missing:
            raise CsvLoadError(
                f"{path} is missing expected column(s) {missing}. "
                f"Header is {header}."
            )

        # Buffer only the dates, which is small, so the format check happens
        # before the first row is yielded and therefore before any SQL write.
        dates: list[str] = []
        rows: list[Row] = []
        for record in reader:
            value = (record.get("SessionDate") or "").strip()
            dates.append(value)
            rows.append(_render(record, columns))

        _verify_date_format(dates)
        yield from rows


def _render(record: dict[str, str], columns: Sequence[str]) -> Row:
    rendered: list[object] = []
    for column in columns:
        source = CSV_SOURCE.get(column)
        if source is None:
            # A configured column the export does not carry - EventCount.
            # NULL rather than a guess, so "absent" stays distinguishable.
            rendered.append(None)
            continue
        raw = (record.get(source) or "").strip()
        if not raw:
            rendered.append(None)
        elif column == "SessionDate":
            rendered.append(datetime.strptime(raw, DATE_FORMAT).date().isoformat())
        else:
            rendered.append(raw)
    return tuple(rendered)


def _batched(rows: Sequence[Row], columns: Sequence[str], size: int) -> Iterator[Batch]:
    for start in range(0, len(rows), size):
        yield Batch(columns=tuple(columns), rows=list(rows[start : start + size]))


def _key_of(row: Row, key_indexes: Sequence[int]) -> tuple:
    return tuple(row[i] for i in key_indexes)


def apply_collision_policy(
    rows: list[Row],
    columns: Sequence[str],
    settings,
    mode: str,
) -> list[Row]:
    """Decide what happens to CSV rows whose key is already in the target.

    The MERGE updates *every* non-key column, including ones the CSV does not
    carry. Left alone, a row already loaded by the pipeline would have its
    ``EventCount`` - a value the CSV has no way to supply - overwritten with
    NULL. So the collision case has to be an explicit choice, not a side effect.

    ``preserve`` keeps the existing value for any column absent from the CSV;
    ``overwrite`` lets those columns go NULL; ``skip`` drops the row entirely.
    The collision count is reported in every mode, so the destructive one still
    says what it is about to do.
    """
    if not rows:
        return rows

    key_columns = [c for c in settings.key_columns]
    key_indexes = [list(columns).index(c) for c in key_columns]

    # Columns the export cannot supply. These are the ones at risk.
    absent = [c for c in columns if c not in CSV_SOURCE]

    csv_keys = {_key_of(row, key_indexes) for row in rows}

    connection = pyodbc.connect(
        effective_connection_string(settings.resolved_sql_connection_string, settings.sql_driver),
        timeout=30,
    )
    try:
        cursor = connection.cursor()
        quoted = ", ".join(f"[{c}]" for c in (*key_columns, *absent))
        dates = [row[key_indexes[key_columns.index("SessionDate")]] for row in rows]
        # Bounded by the CSV's own date range so this stays cheap on a large table.
        cursor.execute(
            f"SELECT {quoted} FROM {settings.qualified_target_table} "
            "WHERE SessionDate BETWEEN ? AND ?",
            min(dates),
            max(dates),
        )
        existing: dict[tuple, dict[str, object]] = {}

        def normalise(value: object) -> object:
            """Match the CSV's spelling, so keys from the two sides compare equal.

            A DATE comes back as a ``datetime.date``; the CSV row holds the ISO
            string ``_render`` produced. Without this the keys never intersect
            and the collision goes unnoticed - the exact silent failure this
            whole function exists to prevent.
            """
            if value is None:
                return None
            isoformat = getattr(value, "isoformat", None)
            return isoformat() if callable(isoformat) else str(value)

        for record in cursor.fetchall():
            key = tuple(normalise(v) for v in record[: len(key_columns)])
            existing[key] = dict(zip(absent, record[len(key_columns) :]))
    finally:
        connection.close()

    collided = csv_keys & set(existing)
    print(f"rows already present in the target: {len(collided)}")

    if mode == "skip":
        kept = [r for r in rows if _key_of(r, key_indexes) not in existing]
        print(f"  dropping {len(rows) - len(kept)} colliding row(s); nothing existing is touched")
        return kept

    if mode == "overwrite":
        # The MERGE updates every non-key column, so a column the export cannot
        # supply is written as NULL over whatever was there.
        print(f"  their {', '.join(absent)} would be set to NULL: the export has no such column")
        return rows

    print(f"  kept from the existing row where the CSV is silent: {', '.join(absent)}")

    index_of = {c: i for i, c in enumerate(columns)}
    restored = 0
    for position, row in enumerate(rows):
        found = existing.get(_key_of(row, key_indexes))
        if not found:
            continue
        values = list(row)
        changed = False
        for column in absent:
            # Only fill a gap. A value the CSV did supply wins, which is the
            # whole point of loading it.
            if values[index_of[column]] is None and found[column] is not None:
                values[index_of[column]] = found[column]
                changed = True
        if changed:
            rows[position] = tuple(values)
            restored += 1
    print(f"  restored a value on {restored} row(s)")
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__.splitlines()[0] if __doc__ else None
    )
    parser.add_argument("csv_path", help="The exported CSV to load.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse, validate and report what would change, but write nothing.",
    )
    parser.add_argument("--encoding", default="utf-8-sig", help="Default utf-8-sig.")
    parser.add_argument(
        "--on-collision",
        choices=("preserve", "overwrite", "skip"),
        default="preserve",
        help=(
            "What to do when a CSV row's key is already in the target. The MERGE "
            "updates every non-key column, so a column the CSV does not carry "
            "(EventCount) would otherwise be overwritten with NULL. "
            "preserve (default) keeps the existing value; overwrite lets it go "
            "NULL; skip drops the row and leaves the existing one untouched."
        ),
    )
    args = parser.parse_args(argv)

    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"Configuration error:\n{exc}", file=sys.stderr)
        return 3

    columns = settings.columns
    print(f"target   {settings.qualified_target_table}")
    print(f"staging  {settings.qualified_staging_table}")
    print(f"columns  {', '.join(columns)}")

    try:
        rows = list(parse_rows(args.csv_path, columns, args.encoding))
    except (CsvLoadError, ValueError) as exc:
        print(f"CSV error: {exc}", file=sys.stderr)
        return 3

    print(f"\nparsed {len(rows)} row(s) from {args.csv_path}")

    # Read-only, and deliberately before the dry-run exit: the collision report
    # is the one thing worth seeing before committing to the load.
    try:
        rows = apply_collision_policy(rows, columns, settings, args.on_collision)
    except Exception as exc:  # noqa: BLE001 - surface the driver's own message
        print(f"Could not inspect the target table: {exc}", file=sys.stderr)
        return 2

    print(f"\n{len(rows)} row(s) to load. sample:")
    for row in rows[:3]:
        print("  " + " | ".join("" if v is None else str(v) for v in row))

    if args.dry_run:
        print("\ndry run: nothing was written.")
        return 0

    sink = _build_sql_sink(settings)

    # Read-only pre-flight: fails before any write if a configured column is
    # missing from either table, naming it.
    try:
        sink.verify_schema()
    except SqlSinkError as exc:
        print(f"Schema error: {exc}", file=sys.stderr)
        sink.close()
        return 2

    run_id = uuid.uuid4().hex[:16]
    try:
        batches = _batched(rows, columns, settings.ga4_batch_size)
        staged = sink.stage_batches(run_id, batches)
        print(f"\nstaged {staged} row(s) under run {run_id}")
        merged = sink.merge(run_id)
        print(f"merged {merged} row(s) into {settings.qualified_target_table}")
    except SqlSinkError as exc:
        print(f"Load failed: {exc}", file=sys.stderr)
        return 2
    finally:
        sink.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
