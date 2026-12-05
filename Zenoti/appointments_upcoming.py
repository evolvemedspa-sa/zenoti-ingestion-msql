"""Load the next-7-days appointment CSV into TABLE_APPOINTMENTS_UPCOMING.

The CSV has the same headers as the full appointment report and is read from
the Google Drive folder in GDRIVE_APPOINTMENTS_NEXT_7_DAYS. The destination is
created from TABLE_APPOINTMENTS on first run, then wiped and reloaded on every
run.

    python appointments_upcoming.py
    python appointments_upcoming.py --dry-run
"""

import argparse
import os
import re
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyodbc
from dotenv import load_dotenv

ZENOTI = Path(__file__).resolve().parent
if str(ZENOTI) not in sys.path:
    sys.path.insert(0, str(ZENOTI))

from db_helper import get_connection
from gdrive_helper import get_csv_from_gdrive

load_dotenv(ZENOTI / ".env")

MANUAL_MAP = {
    "Appointment Date": "appointment_date",
    "Booked Date": "booked_date",
    "Invoice No": "invoice_no",
    "Guest Name": "guest_name",
    "Service Name": "service_name",
    "Center Name": "center_name",
    "Start Time": "start_time",
    "End Time": "end_time",
    "Scheduled Service Duration": "scheduled_service_duration",
    "Scheduled Service and Recovery Duration": "scheduled_service_and_recovery_duration",
    "Recovery Time": "recovery_time",
    "Providers": "providers",
    "Room": "room",
    "Status": "status",
    "Guest Code": "guest_code",
    "Gender": "gender",
    "Email": "email",
    "Add-on": "add_on",
    "Checkin Time": "checkin_time",
    "Default Service Duration": "default_service_duration",
    "Default Service and Recovery Duration": "default_service_and_recovery_duration",
    "Providerss Code": "providerss_code",
    "Request Type": "request_type",
    "Service Category": "service_category",
    "Service Subcategory": "service_subcategory",
    "Day Package": "day_package",
    "Room Category": "room_category",
    "Equipment": "equipment",
    "Rebooked": "rebooked",
    "Rebooking Source": "rebooking_source",
    "Booking Source": "booking_source",
    "UTM Source": "utm_source",
    "UTM Medium": "utm_medium",
    "Appointment Category": "appointment_category",
    "Business Unit": "business_unit",
    "Appointment Notes": "appointment_notes",
    "Booked By": "booked_by",
    "Modified by": "modified_by",
    "Modified On": "modified_on",
    "Before Appointment": "before_appointment",
    "After Appointment": "after_appointment",
    "Reason": "reason",
    "Actual Start Time": "actual_starttime",
    "Actual StartTime": "actual_starttime",
    "Actual End Time": "actual_endtime",
    "Actual EndTime": "actual_endtime",
    "First Visit": "first_visit",
    "Surprise Visit": "surprise_visit",
    "Actual Duration": "actual_duration",
}

DATE_COLUMNS = ("appointment_date", "booked_date")
DATETIME_COLUMNS = ("actual_starttime", "actual_endtime", "modified_on",
                    "start_time", "end_time", "checkin_time")


def log(step, message=""):
    print(f"  ● {step:<10} {message}", flush=True)


def normalize_col(name):
    return name.strip().strip(".,").replace(" ", "_").replace("-", "_").lower()


def quote_identifier(name):
    return "[" + name.replace("]", "]]") + "]"


def public_error_message(error, label, *setting_names):
    """Driver text without the physical table names, so logs stay safe."""
    message = str(error)
    names = set()
    for setting in setting_names:
        raw = (os.getenv(setting) or "").strip()
        parts = [part.strip().strip("[]") for part in raw.split(".")]
        if not parts or not parts[0]:
            continue
        names.update({raw, ".".join(parts), parts[-1], f"[{parts[-1]}]"})
        if len(parts) > 1:
            names.add(".".join(parts[-2:]))
    for name in sorted((name for name in names if name), key=len, reverse=True):
        message = re.sub(re.escape(name), label, message, flags=re.IGNORECASE)
    return message


def configured_table(setting_name):
    setting = (os.getenv(setting_name) or "").strip()
    parts = [part.strip().strip("[]") for part in setting.split(".")]
    if not setting or not all(parts) or len(parts) > 2:
        raise ValueError(f"Set {setting_name} to a table name or schema.table in Zenoti/.env.")
    if len(parts) == 1:
        parts.insert(0, "dbo")
    return ".".join(quote_identifier(part) for part in parts)


def download_csvs(folder_setting, file_prefix=""):
    """Download the report CSVs from Drive and keep the ones matching the prefix."""
    folder_id = (os.getenv(folder_setting) or "").strip()
    if not folder_id:
        raise ValueError(f"Set {folder_setting} to a Google Drive folder ID in Zenoti/.env.")
    source = get_csv_from_gdrive(
        folder_id,
        credentials_json=os.getenv("GDRIVE_CREDENTIALS_JSON"),
        credentials_file=os.getenv("GDRIVE_CREDENTIALS_FILE", "service_account.json"),
    )
    if not source:
        return []
    source = Path(source)
    paths = sorted(source.iterdir()) if source.is_dir() else [source]
    paths = [path for path in paths if path.suffix.lower() == ".csv"]
    if file_prefix:
        paths = [path for path in paths if path.name.lower().startswith(file_prefix.lower())]
    return paths


def latest_csv(paths):
    """Keep the newest dated export when older files share the Drive folder."""
    if len(paths) < 2:
        return paths
    newest = max(paths, key=lambda path: path.name.lower())
    log("Select", f"{newest.name} | skipped {len(paths) - 1} older CSV(s)")
    return [newest]


def read_csvs(paths):
    frames = []
    for path in paths:
        frame = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
        frame["source_file"] = path.name
        frames.append(frame)
    return pd.concat(frames, ignore_index=True, sort=False) if frames else pd.DataFrame()


def ensure_table(conn, cursor, table, source_setting, label):
    """Create the destination as an empty copy of the matching history table."""
    if cursor.execute("SELECT OBJECT_ID(?, 'U')", table).fetchone()[0] is not None:
        return
    source = configured_table(source_setting)
    if cursor.execute("SELECT OBJECT_ID(?, 'U')", source).fetchone()[0] is None:
        raise ValueError(f"{label} table and its full-history source do not exist.")
    cursor.execute(f"SELECT TOP 0 * INTO {table} FROM {source}")
    conn.commit()
    log("Schema", f"Created empty {label} table from its full-history source")


def writable_columns(cursor, table):
    cursor.execute("""
        SELECT name FROM sys.columns
        WHERE object_id = OBJECT_ID(?, 'U')
          AND is_identity = 0 AND is_computed = 0 AND generated_always_type = 0
          AND system_type_id <> 189
        ORDER BY column_id
    """, table)
    return [row[0] for row in cursor.fetchall()]


def align_columns(frame, columns, required, label):
    """Rename normalized CSV headers to their SQL names and fill absent columns."""
    lookup = {normalize_col(column): column for column in columns}
    missing = [name for name in required if normalize_col(name) not in lookup]
    if missing:
        raise ValueError(f"{label} table is missing writable columns: {', '.join(missing)}.")
    rename = {}
    duplicate = []
    claimed = set()
    for name in frame.columns:
        target = lookup.get(normalize_col(name))
        if not target or target == name:
            continue
        # A derived column can share its SQL name with a raw CSV header
        # (for example "Date" beside the transformed "date"). Keep the derived.
        if target in frame.columns or target in claimed:
            duplicate.append(name)
        else:
            rename[name] = target
            claimed.add(target)
    frame = frame.drop(columns=duplicate).rename(columns=rename)
    for column in columns:
        if column not in frame.columns:
            frame[column] = None
    return frame[columns]


def replace_table(conn, cursor, table, frame, label, fast_executemany=True):
    """Delete the current snapshot and insert the incoming rows in one transaction."""
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    names = {normalize_col(column): column for column in frame.columns}
    if "ingestion_timestamp" in names:
        frame[names["ingestion_timestamp"]] = stamp
    if "source_file" in names:
        frame[names["source_file"]] = frame[names["source_file"]].where(
            frame[names["source_file"]].notnull(), "csv")

    columns = list(frame.columns)
    rows = frame.astype(object).where(frame.notnull(), None).values.tolist()
    insert_columns = ", ".join(quote_identifier(column) for column in columns)
    row_params = "(" + ", ".join("?" for _ in columns) + ")"

    def insert_rows(fast):
        # Fail instead of waiting forever if another session holds the table.
        cursor.execute("SET LOCK_TIMEOUT 60000")
        cursor.execute(f"DELETE FROM {table} WITH (TABLOCKX)")
        log("Delete", f"{cursor.rowcount:,} existing rows")
        cursor.fast_executemany = fast
        if rows and fast:
            cursor.executemany(
                f"INSERT INTO {table} ({insert_columns}) VALUES {row_params}", rows)
        elif rows:
            # Array binding rejected the values; batch under the 2,100-parameter cap.
            batch_size = max(1, 2000 // len(columns))
            for offset in range(0, len(rows), batch_size):
                batch = rows[offset:offset + batch_size]
                placeholders = ", ".join([row_params] * len(batch))
                cursor.execute(
                    f"INSERT INTO {table} ({insert_columns}) VALUES {placeholders}",
                    [value for row in batch for value in row])
                log("Insert", f"{min(offset + batch_size, len(rows)):,}/{len(rows):,} rows")
        stored = cursor.execute(f"SELECT COUNT_BIG(*) FROM {table}").fetchval()
        if stored != len(rows):
            raise ValueError(f"{label} table has {stored:,} rows, expected {len(rows):,}.")
        conn.commit()

    try:
        insert_rows(fast_executemany)
    except pyodbc.Error:
        if not (fast_executemany and rows):
            conn.rollback()
            raise
        conn.rollback()
        log("Insert", "array binding failed; retrying with batched INSERT")
        try:
            insert_rows(False)
        except (pyodbc.Error, ValueError):
            conn.rollback()
            raise
    log("Insert", f"{len(rows):,} rows")


def load(label, folder_setting, table_setting, source_setting, prepare,
         required=(), date_column=None, file_prefix="", dry_run=False,
         fast_executemany=True):
    paths = latest_csv(download_csvs(folder_setting, file_prefix))
    if not paths:
        print(f"SKIP: No {file_prefix or 'CSV'} files in {folder_setting}.", flush=True)
        return
    frame = read_csvs(paths)
    log("Load", f"{len(paths)} CSV(s) | {len(frame):,} rows")
    if not frame.empty:
        frame = prepare(frame)
    if date_column and date_column in frame.columns:
        days = pd.to_datetime(frame[date_column], errors="coerce").dropna()
        if len(days):
            log("Range", f"{days.min():%Y-%m-%d} to {days.max():%Y-%m-%d}")

    table = configured_table(table_setting)
    if dry_run:
        log("Dry run", f"{label} | {len(frame):,} rows | SQL skipped")
        return

    log("Connect", "Opening SQL connection")
    with closing(get_connection()) as conn, closing(conn.cursor()) as cursor:
        log("Connect", "Connected")
        ensure_table(conn, cursor, table, source_setting, label)
        columns = writable_columns(cursor, table)
        frame = align_columns(frame, columns, required, label)
        replace_table(conn, cursor, table, frame, label, fast_executemany)
    log("Done", f"{label} wiped and reloaded")


def prepare(frame):
    frame = frame.rename(columns={
        column: MANUAL_MAP.get(column) or normalize_col(column)
        for column in frame.columns
    })
    for column in DATE_COLUMNS:
        if column in frame.columns:
            frame[column] = pd.to_datetime(
                frame[column], errors="coerce", format="mixed").dt.strftime("%Y-%m-%d")
    for column in DATETIME_COLUMNS:
        if column in frame.columns:
            frame[column] = pd.to_datetime(
                frame[column], errors="coerce", format="mixed").dt.strftime("%Y-%m-%d %H:%M:%S")
    return frame


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="read and shape the CSV without touching SQL")
    args = parser.parse_args()
    load(
        label="APPOINTMENTS_UPCOMING",
        folder_setting="GDRIVE_APPOINTMENTS_NEXT_7_DAYS",
        table_setting="TABLE_APPOINTMENTS_UPCOMING",
        source_setting="TABLE_APPOINTMENTS",
        prepare=prepare,
        required=("appointment_date", "booked_date"),
        date_column="appointment_date",
        file_prefix="appointments_next_7_days_",
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    try:
        main()
    except pyodbc.Error as exc:
        sys.exit(public_error_message(
            exc, "APPOINTMENTS_UPCOMING",
            "TABLE_APPOINTMENTS_UPCOMING", "TABLE_APPOINTMENTS"))
