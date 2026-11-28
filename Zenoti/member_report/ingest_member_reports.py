"""Load local Member Report_MM-DD-YYYY.csv files into the configured SQL Server table.

Run python ingest_member_reports.py "downloads/daily/Member Report_11-25-2026.csv"
to reload one file, or pass a folder to load its dated reports.
"""

import argparse
import csv
import os
import re
import sys
from contextlib import closing
from datetime import date, datetime
from itertools import chain
from pathlib import Path
from uuid import uuid4

import pyodbc
from dotenv import load_dotenv

if __package__:
    from .fetch_member_report_range import COLUMNS, DOWNLOADS, ZENOTI
else:
    from fetch_member_report_range import COLUMNS, DOWNLOADS, ZENOTI

# The shared connection helper lives one level above the standalone scripts.
if str(ZENOTI) not in sys.path:
    sys.path.insert(0, str(ZENOTI))
from db_helper import get_connection


REPORT_FILENAME = re.compile(r"Member[\s_-]+Report[\s_-]*(\d{1,2}-\d{1,2}-\d{4})\.csv", re.I)


def normalize_col(name):
    return name.strip().strip(".,").replace(" ", "").replace("-", "").replace("_", "").lower()


def extract_report_date(filename):
    match = REPORT_FILENAME.fullmatch(filename)
    if not match:
        raise ValueError(f"Expected Member Report_MM-DD-YYYY.csv, got {filename!r}")
    return datetime.strptime(match[1], "%m-%d-%Y").date()


def quote_identifier(name):
    return "[" + name.replace("]", "]]") + "]"


def public_error_message(error):
    # Driver diagnostics can include physical table names, SQL text, and row values.
    if isinstance(error, pyodbc.Error):
        state = error.args[0] if error.args else None
        if isinstance(state, str) and re.fullmatch(r"[A-Z0-9]{5}", state):
            return f"MEMBER Table SQL error (SQLSTATE {state})"
        return "MEMBER Table SQL error"
    return str(error)


def configured_table():
    setting = os.getenv("TABLE_MEMBER_REPORTS", "").strip()
    parts = [part.strip().removeprefix("[").removesuffix("]") for part in setting.split(".")]
    if not all(parts) or len(parts) > 2:
        raise ValueError("Set TABLE_MEMBER_REPORTS to a table name or schema.table in Zenoti/.env.")
    if len(parts) == 1:
        parts.insert(0, "dbo")
    return ".".join(quote_identifier(part) for part in parts)


def iso_date(value):
    if not value:
        return None
    if "/" in value:
        return datetime.strptime(value, "%m/%d/%Y").date().isoformat()
    return date.fromisoformat(value).isoformat()


def nonempty_reports(paths_by_date):
    """Validate each CSV header and keep its stream open while its rows are consumed."""
    for index, (report_date, path) in enumerate(paths_by_date.items(), start=1):
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream, strict=True)
            fields = [normalize_col(name) for name in (reader.fieldnames or [])]
            missing = [name for name in COLUMNS if normalize_col(name) not in fields]
            if missing or len(set(fields)) != len(fields):
                raise ValueError(f"{path.name}: missing or duplicate Member Report headers. Missing: {', '.join(missing)}")
            reader.fieldnames = fields
            first = next(reader, None)
            if first is None:
                print(f"Ingestion skipped | {report_date:%m/%d/%Y} | CSV has 0 records", flush=True)
                continue
            yield index, report_date, path, fields, chain((first,), reader)


def report_records(path, report_date, fields, rows, columns):
    timestamp = datetime.now().isoformat(timespec="milliseconds")
    metadata = {"reportdate": report_date.isoformat(), "sourcefile": path.name, "dateinserted": timestamp,
                "ingestiontimestamp": timestamp}
    available = set(fields) | metadata.keys() | {"rowid", "rowindex"}
    selected = [name for name in columns if normalize_col(name) in available]
    keys = [normalize_col(name) for name in selected]
    records = []
    for index, row in enumerate(rows, start=1):
        if None in row or None in row.values():
            raise ValueError(f"{path.name}: unexpected field count in CSV record {index}.")
        values = {key: value or None for key, value in row.items()}
        values.update(metadata, rowindex=index)
        if "rowid" in keys and not (values.get("rowid") or "").strip():
            values["rowid"] = str(uuid4())
        for key in ("saledate", "startdate"):
            try:
                values[key] = iso_date(values[key])
            except ValueError:
                raise ValueError(f"{path.name}: invalid {key} in CSV record {index}.") from None
        records.append(tuple(values[key] for key in keys))
    return selected, records


def insert_rows(cursor, table, columns, records):
    # Scalar parameter batches also work with the legacy Windows driver.
    # Stay below SQL Server's 2,100 parameters and 1,000 VALUES rows per statement.
    batch_size = min(1000, 2000 // len(columns))
    names = ", ".join(quote_identifier(name) for name in columns)
    row_params = "(" + ", ".join("?" for _ in columns) + ")"
    for offset in range(0, len(records), batch_size):
        batch = records[offset:offset + batch_size]
        placeholders = ", ".join([row_params] * len(batch))
        cursor.execute(f"INSERT INTO {table} ({names}) VALUES {placeholders}",
                       [value for row in batch for value in row])


def ingest_reports(paths):
    paths_by_date = {}
    for path in paths:
        report_date = extract_report_date(path.name)
        if report_date in paths_by_date:
            raise ValueError(f"Duplicate CSVs for {report_date}: {paths_by_date[report_date]} and {path}")
        paths_by_date[report_date] = path
    if not paths_by_date:
        print("No dated Member Report CSVs found.")
        return
    with closing(nonempty_reports(paths_by_date)) as reports:
        first = next(reports, None)
        if first is not None:
            load_reports(chain((first,), reports), len(paths_by_date))


def load_reports(reports, file_count):
    load_dotenv(Path(__file__).with_name(".env"))
    load_dotenv(ZENOTI / ".env")
    print("Ingest to SQL MEMBER Table", flush=True)
    table = configured_table()
    with closing(get_connection()) as conn, closing(conn.cursor()) as cursor:
        cursor.execute("""
            SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(?, 'U')
            AND is_identity = 0 AND is_computed = 0 AND generated_always_type = 0
            AND system_type_id <> 189 ORDER BY column_id
        """, table)
        columns = [row[0] for row in cursor.fetchall()]
        lookup = {normalize_col(name): name for name in columns}
        missing = [name for name in (*COLUMNS, "report_date") if normalize_col(name) not in lookup]
        if missing:
            raise ValueError(f"MEMBER Table is missing writable columns: {', '.join(missing)}.")
        date_column = lookup["reportdate"]
        # Include rows from older imports that stored a time along with the report date.
        same_day = f"CAST({quote_identifier(date_column)} AS date) = ?"
        delete_sql = f"DELETE FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE {same_day}"
        count_sql = f"SELECT COUNT_BIG(*) FROM {table} WHERE {same_day}"
        loaded_files = 0
        total_rows = 0
        for index, report_date, path, fields, rows in reports:
            # The legacy Windows SQL Server driver rejects native date parameters (HYC00).
            date_param = report_date.isoformat()
            selected, records = report_records(path, report_date, fields, rows, columns)
            try:
                # Hold the date's key range until commit, including on first load.
                cursor.execute(delete_sql, date_param)
                removed_count = cursor.rowcount
                insert_rows(cursor, table, selected, records)
                cursor.execute(count_sql, date_param)
                stored_count = cursor.fetchone()[0]
                if stored_count != len(records):
                    raise ValueError(f"SQL has {stored_count:,} rows for {report_date}, expected {len(records):,}.")
                conn.commit()
            except (pyodbc.Error, ValueError) as exc:
                conn.rollback()
                raise RuntimeError(f"SQL load failed for {path.name}: {public_error_message(exc)}") from None
            total_rows += stored_count
            loaded_files += 1
            progress = f"Verified file {index}/{file_count}" if file_count > 1 else "Done Ingestion"
            replaced = f" | replaced={removed_count:,}" if removed_count >= 0 else ""
            print(f"{progress} | {report_date:%m/%d/%Y} | verified={stored_count:,}{replaced}", flush=True)
        if file_count > 1:
            skipped = f" | skipped={file_count - loaded_files:,}" if loaded_files < file_count else ""
            print(f"Done Ingestion | files={loaded_files:,}{skipped} | verified={total_rows:,}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path, help="dated CSV or folder (default: downloads/daily)")
    args = parser.parse_args()
    load_dotenv(Path(__file__).with_name(".env"))
    load_dotenv(ZENOTI / ".env")
    source = args.source or Path(os.getenv("CSV_FILE_MEMBER_REPORTS") or DOWNLOADS / "daily")
    if source.is_dir():
        paths = sorted(path for path in source.iterdir() if path.is_file() and REPORT_FILENAME.fullmatch(path.name))
    elif source.is_file():
        paths = [source]
    else:
        parser.error(f"Local input does not exist: {source}")
    ingest_reports(paths)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, OSError, csv.Error, pyodbc.Error) as exc:
        sys.exit(f"Member Report ingestion failed: {public_error_message(exc)}")
