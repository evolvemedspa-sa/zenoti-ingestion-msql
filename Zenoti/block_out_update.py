import os
import pandas as pd
import pyodbc
import uuid
from dotenv import load_dotenv
from decimal import Decimal, InvalidOperation
from datetime import datetime


def log(step, msg=""):
    print(f"  ● {step:<10} {msg}", flush=True)

# Load environment variables from .env file
dotenv_path = os.path.join(os.path.dirname(__file__), ".env")
load_dotenv(dotenv_path)

# ==================================
# Read Config from .env file
# ==================================
SERVER = os.getenv("SERVER")
DATABASE = os.getenv("DATABASE")
TABLE = os.getenv("TABLE_BLOCK_OUT") # Assuming the table name is in .env
CSV_FILE = os.getenv("CSV_FILE_BLOCK_OUT") # Assuming the CSV file path is in .env
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

CSV_SOURCE = os.getenv("CSV_SOURCE", "local").lower()
if CSV_SOURCE == "gdrive":
    from gdrive_helper import get_csv_from_gdrive
    CSV_FILE = get_csv_from_gdrive(
        os.getenv("GDRIVE_FOLDER_BLOCK_OUT"),
        credentials_json=os.getenv("GDRIVE_CREDENTIALS_JSON"),
        credentials_file=os.getenv("GDRIVE_CREDENTIALS_FILE", "service_account.json"),
    )

if not CSV_FILE:
    print("SKIP: No CSV file available for block_out. Exiting.")
    exit(0)

if not all([SERVER, DATABASE, TABLE, CSV_FILE, DB_USER, DB_PASSWORD]):
    missing = [
        k
        for k, v in {
            "SERVER": SERVER,
            "DATABASE": DATABASE,
            "TABLE_BLOCK_OUT": TABLE,
            "CSV_FILE_BLOCK_OUT": CSV_FILE,
            "DB_USER": DB_USER,
            "DB_PASSWORD": DB_PASSWORD,
        }.items()
        if not v
    ]
    raise ValueError(f"Missing environment variables in .env file: {', '.join(missing)}")

# ==================================
# Build Connection String
# ==================================
conn_str = (
    f"DRIVER={{ODBC Driver 18 for SQL Server}};"
    f"SERVER={SERVER};"
    f"DATABASE={DATABASE};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
)


# ==================================
# Load and Process CSV
# ==================================
try:
    df = pd.read_csv(CSV_FILE, dtype=str, keep_default_na=False)
    log("Load", f"{os.path.basename(CSV_FILE)} → {len(df):,} rows")
except FileNotFoundError:
    raise FileNotFoundError(f"The specified CSV file was not found: {CSV_FILE}")

# --- Data Transformations ---

# 1. Split 'Schedule' into 'start_time' and 'end_time'
schedule_split = df["Schedule"].str.split(" - ", n=1, expand=True)
df["start_time"] = schedule_split[0]
df["end_time"] = schedule_split[1]

# 2. Convert times to 24-hour format (HH:MM:SS)
df["start_time"] = pd.to_datetime(df["start_time"], format="%I:%M %p").dt.strftime("%H:%M:%S")
df["end_time"] = pd.to_datetime(df["end_time"], format="%I:%M %p").dt.strftime("%H:%M:%S")

# 3. Convert 'Schedule Status' — "Working" → 0, all others → 1
STATUS_MAP = {"Working": 0}

def convert_status(status_str):
    return STATUS_MAP.get(status_str, 1)

df["status"] = df["Schedule Status"].apply(convert_status)

# 4. Convert Date format
df['Date'] = pd.to_datetime(df['Date']).dt.strftime('%Y-%m-%d')

# 5. Convert hour columns from HH:MM string to float
def convert_hours_to_float(time_str):
    """Converts a time string 'HH:MM' to a float."""
    try:
        if isinstance(time_str, str) and ':' in time_str:
            hours, minutes = map(int, time_str.split(':'))
            return hours + (minutes / 60.0)
        # If it's already a number or can be converted, use it directly
        return float(time_str)
    except (ValueError, TypeError):
        # Return 0.0 or another default if conversion fails
        return 0.0

def convert_minutes_to_hours_decimal(minutes_str):
    """Converts a string of minutes to a Decimal of hours with 2 decimal places."""
    try:
        minutes = Decimal(minutes_str)
        return (minutes / Decimal('60.0')).quantize(Decimal('0.01'))
    except (ValueError, TypeError, InvalidOperation):
        return Decimal('0.00')

df['Scheduled Hours'] = df['Scheduled Hours'].apply(convert_hours_to_float)
df['Booked Hours'] = df['Booked Hours'].apply(convert_hours_to_float)
df['Block Out Hours Paid'] = df['Block Out Hours Paid'].map(convert_minutes_to_hours_decimal)

def format_float_to_hhmm(hour_float):
    """Converts a float representing hours to an 'HH:MM' string format."""
    total_minutes = round(hour_float * 60)
    hours = total_minutes // 60
    minutes = total_minutes % 60
    return f"{hours:02d}:{minutes:02d}"


# ==================================
# Update Database
# ==================================
updated_rows = 0
inserted_rows = 0
deleted_rows = 0

min_date = pd.to_datetime(df['Date'], format='%Y-%m-%d').min().strftime('%Y-%m-%d')
max_date = pd.to_datetime(df['Date'], format='%Y-%m-%d').max().strftime('%Y-%m-%d')
csv_keys = set(
    (row["Date"], row["Employee Name"], row["Work Center"])
    for _, row in df.iterrows()
)

insert_columns = [
    "schedule_id", "date", "employee_name", "job_name", "status", "center_name",
    "start_time", "end_time", "scheduled_hours", "booked_hours",
    "block_out_hours_paid"
]
insert_sql = (
    f"INSERT INTO {TABLE} ([{'], ['.join(insert_columns)}]) "
    f"VALUES ({', '.join(['?'] * len(insert_columns))})"
)

try:
    with pyodbc.connect(conn_str) as conn:
        cursor = conn.cursor()
        # One prepared statement per batch instead of one round trip per row.
        cursor.fast_executemany = True
        log("Connect", "Connected to Evolve Med Spa Server")

        # Read the covered window once; used for both upserts and orphan cleanup.
        cursor.execute(
            f"SELECT [date], [employee_name], [center_name], [schedule_id], "
            f"[block_out_hours_paid], [job_name], [scheduled_hours], [booked_hours] "
            f"FROM {TABLE} WHERE [date] >= ? AND [date] <= ?",
            [min_date, max_date],
        )
        db_rows = cursor.fetchall()

        existing = {}
        db_keys = []
        for db_row in db_rows:
            db_date_raw, db_employee, db_center, db_schedule_id, current_paid, \
                current_job, current_scheduled, current_booked = db_row
            if isinstance(db_date_raw, datetime):
                db_date = db_date_raw.strftime('%Y-%m-%d')
            else:
                db_date = pd.to_datetime(str(db_date_raw)).strftime('%Y-%m-%d')
            key = (db_date, db_employee, db_center)
            db_keys.append((key, db_schedule_id))
            existing.setdefault(key, (current_paid, current_job,
                                      current_scheduled, current_booked))

        inserts = []
        updates = {}
        for _, row in df.iterrows():
            key = (row["Date"], row["Employee Name"], row["Work Center"])
            paid_value = row["Block Out Hours Paid"]
            job_value = row["Job"]
            scheduled_value = format_float_to_hhmm(row["Scheduled Hours"])
            booked_value = format_float_to_hhmm(row["Booked Hours"])

            if key in existing:
                current_paid, current_job, current_scheduled, current_booked = existing[key]
                set_parts = []
                set_params = []

                if (pd.isna(current_paid) or current_paid in [None, ""]) and not (pd.isna(paid_value) or paid_value in [None, ""]):
                    set_parts.append("[block_out_hours_paid] = ?")
                    set_params.append(str(paid_value))

                if (pd.isna(current_job) or (isinstance(current_job, str) and current_job.strip() == "")) and not (pd.isna(job_value) or (isinstance(job_value, str) and job_value.strip() == "")):
                    set_parts.append("[job_name] = ?")
                    set_params.append(job_value)

                if not (pd.isna(scheduled_value) or (isinstance(scheduled_value, str) and scheduled_value.strip() == "")):
                    set_parts.append("[scheduled_hours] = ?")
                    set_params.append(scheduled_value)

                if not (pd.isna(booked_value) or (isinstance(booked_value, str) and booked_value.strip() == "")):
                    set_parts.append("[booked_hours] = ?")
                    set_params.append(booked_value)

                if set_parts:
                    key_parts = []
                    key_params = []
                    for column, value in zip(("date", "employee_name", "center_name"), key):
                        if pd.isna(value) or value == '':
                            key_parts.append(f"[{column}] IS NULL")
                        else:
                            key_parts.append(f"[{column}] = ?")
                            key_params.append(value)
                    signature = (", ".join(set_parts), " AND ".join(key_parts))
                    updates.setdefault(signature, []).append(set_params + key_params)
            else:
                inserts.append([
                    f"{str(uuid.uuid4())}esg",
                    row["Date"],
                    row["Employee Name"],
                    row["Job"],
                    row["status"],
                    row["Work Center"],
                    row["start_time"],
                    row["end_time"],
                    scheduled_value,
                    booked_value,
                    str(paid_value),
                ])

        if inserts:
            cursor.executemany(insert_sql, inserts)
        for (set_sql, key_where), params in updates.items():
            cursor.executemany(f"UPDATE {TABLE} SET {set_sql} WHERE {key_where}", params)

        # Delete orphan DB records not in CSV (within CSV date range).
        orphan_ids = [(schedule_id,) for key, schedule_id in db_keys if key not in csv_keys]
        if orphan_ids:
            cursor.executemany(f"DELETE FROM {TABLE} WHERE [schedule_id] = ?", orphan_ids)

        conn.commit()
        inserted_rows = len(inserts)
        updated_rows = sum(len(params) for params in updates.values())
        deleted_rows = len(orphan_ids)

        log("Insert", f"Updated: {updated_rows:,} | Inserted: {inserted_rows:,} | Deleted: {deleted_rows:,}")
        log("Failed", "0 rows")
        log("Done")

except pyodbc.Error as ex:
    sqlstate = ex.args[0] if ex.args else "?"
    print(f"Database update failed (SQLSTATE {sqlstate}); transaction rolled back.")
    raise
