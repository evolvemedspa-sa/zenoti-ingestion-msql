r"""Export a date range from the Zenoti Member Report to one CSV or a CSV per day.

Run from the repository root in PowerShell.

Usage 1: Export yesterday's full report using the computer's local date.
    & .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py
    On November 28, 2026, this covers November 27 from 00:00:00 through 23:59:59.

Usage 2: Export a specific range, including both dates.
    & .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py --start-date 2026-10-01 --end-date 2026-10-31

Usage 3: Fetch each day separately and save a dated CSV before fetching the next day.
    & .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py --daily --start-date 2026-10-01 --end-date 2026-10-31
    The first file is downloads/daily/Member Report_10-01-2026.csv.
    Use --output-dir DIR to choose another folder.

The shared ZConnect login uses headless Google Chrome locally and Playwright Chromium
on Railway. Set MINER_USER and MINER_PASSWORD, or use --auth token with a valid HC_TOKEN
to skip browser login. For a single range CSV, the default location is
Zenoti/member_report/downloads/ with both dates in the filename. Use --output PATH.csv
to choose another file.
"""

import argparse
import csv
import os
import sys
from contextlib import contextmanager, redirect_stdout
from datetime import date, timedelta
from io import StringIO
from pathlib import Path
from tempfile import NamedTemporaryFile

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ZENOTI = Path(__file__).resolve().parents[1]
if str(ZENOTI) not in sys.path:
    sys.path.insert(0, str(ZENOTI))
from guest_form_retrieve._shared import load_zconnect_module

DOWNLOADS = Path(__file__).with_name("downloads")
API_URL = "https://apiamrs12.cu.zenoti.com/v1/reports/members/flat_file"

# Workbook column order and the corresponding report response properties.
COLUMNS = {
    "Sale Center": "sale_center_name",
    "Guest Name": "guest_name",
    "Payment Amount": "payment_amount",
    "Membership Name": "membership_name",
    "Membership Category": "membership_category",
    "Sale Date": "sale_date",
    "Start Date": "start_date",
    "Membership status on start date": "from_membership_status",
    "Recurring status on start date": "from_recurrence_status",
    "Membership status on end date": "to_membership_status",
    "Recurring status on end date": "to_recurrence_status",
    "Membership Type": "type",
    "Cancellation Reason": "cancellation_reason",
    "Action": "action",
    "Guest Code": "guest_code",
    "Member Code": "member_code",
    "Primary Employee": "primary_employee",
}

# English labels used by Zenoti's Member Report formatters.
MEMBERSHIP_STATUS = {
    1: "Active", 2: "Inactive", 3: "Frozen", 4: "Cancelled", 5: "Expired",
    6: "Closed", 7: "Not Started", 8: "Suspended", 12: "Failed",
    13: "Upgrade", 14: "Downgrade", 16: "Transferred",
}
RECURRENCE_STATUS = {**MEMBERSHIP_STATUS, -2: "N/A", 11: "Suspended(Pending Tries)"}
LABELS = {
    "from_membership_status": MEMBERSHIP_STATUS,
    "to_membership_status": MEMBERSHIP_STATUS,
    "from_recurrence_status": RECURRENCE_STATUS,
    "to_recurrence_status": RECURRENCE_STATUS,
    "type": {0: "Non-Recurring", 1: "Recurring", 2: "Setup Fee", 3: "Annual Fee", 4: "Decline Fee"},
    "action": {
        -1: "All", 1: "New Sales", 2: "Active Members", 3: "Frozen", 4: "Upgrades",
        5: "Downgrades", 6: "Cancellations", 7: "Expired", 8: "Suspended",
        9: "Undo Actions", 10: "Scheduled Cancellation", 11: "Scheduled Freeze",
    },
}


def report_body(start_date, end_date):
    return {
        "centers": {"ids": [], "is_all": True},
        "action": "-1",
        "from_recurrence_status": None,
        "to_recurrence_status": None,
        "from_membership_status": None,
        "to_membership_status": None,
        "start_date": f"{start_date.isoformat()} 00:00:00",
        "end_date": f"{end_date.isoformat()} 23:59:59",
        "membership_categories": {"ids": [], "is_all": True},
        "primary_employee_id": None,
    }


def member_rows(session, start_date, end_date):
    # page=-1 returns one snapshot. Separate numbered pages have unstable ordering
    # for tied sale dates and can omit or repeat members even when counts match.
    response = session.post(API_URL, params={"page": -1, "size": 100},
                            json=report_body(start_date, end_date), timeout=(10, 120), allow_redirects=False)
    if response.status_code in (401, 403):
        raise RuntimeError(f"Zenoti denied report access (HTTP {response.status_code}). "
                           "Run with --auth login and check the employee's Member Report permission.")
    if response.status_code != 200:
        raise RuntimeError(f"Member Report returned HTTP {response.status_code}.")
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("error"):
        raise RuntimeError("Zenoti returned an error in the report response.")
    rows = payload.get("members")
    info = payload.get("page_info")
    if not isinstance(rows, list) or not isinstance(info, dict) or info.get("page") != -1:
        raise ValueError("Zenoti did not return a whole-report response.")
    if type(info.get("total")) is not int or len(rows) != info["total"]:
        raise ValueError(f"Incomplete Member Report: received {len(rows)} rows, expected {info.get('total')}.")
    return rows


def report_value(field, value):
    if value is None or value == "":
        return None
    if field in LABELS:
        # Zenoti leaves unlabelled statuses (including -1) blank.
        return LABELS[field].get(value)
    if field in ("sale_date", "start_date"):
        day = date.fromisoformat(value.split("T")[0])
        return f"{day.month}/{day.day}/{day.year}"
    return value


def write_report(rows, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = NamedTemporaryFile(mode="w", dir=target.parent, suffix=".tmp",
                             newline="", encoding="utf-8", delete=False)
    temporary = Path(tmp.name)
    count = 0
    try:
        with tmp:
            writer = csv.writer(tmp)
            writer.writerow(COLUMNS.keys())
            for row in rows:
                if not isinstance(row, dict) or not {"guest_id", "membership_name", "action"} <= row.keys():
                    raise ValueError("Unexpected member row schema.")
                writer.writerow(report_value(field, row.get(field)) for field in COLUMNS.values())
                count += 1
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    return count


@contextmanager
def report_session(parser, auth):
    load_dotenv(ZENOTI / "zconnect" / ".env")
    load_dotenv(ZENOTI / ".env")
    if auth == "login":
        print("Signing in to Zenoti", flush=True)
        try:
            login = load_zconnect_module("login_headers")
            # The shared helper prints the account name and browser diagnostics.
            # Keep those out of the Member Report console and Drive run log.
            with redirect_stdout(StringIO()):
                token = login.capture_token(headed=False)
        except ImportError as exc:
            raise RuntimeError("Could not load the ZConnect login helper. Install the Member Report requirements.") from exc
        except SystemExit as exc:
            raise RuntimeError(f"ZConnect login failed: {exc}") from None
        except Exception as exc:
            raise RuntimeError(f"ZConnect login failed ({type(exc).__name__}). Check the browser installation "
                               "and login credentials, or use --auth token.") from None
        if not isinstance(token, str) or not token.strip():
            raise RuntimeError("ZConnect login did not return a bearer token.")
        token = token.strip()
    else:
        print("Using existing Zenoti token", flush=True)
        parts = os.getenv("HC_TOKEN", "").split()
        if parts and parts[0].casefold() == "bearer":
            parts = parts[1:]
        if len(parts) != 1:
            parser.error("--auth token requires one HC_TOKEN in the environment or Zenoti/.env "
                         "(optional Bearer prefix)")
        token = parts[0]
    with requests.Session() as session:
        session.headers.update({"Authorization": f"Bearer {token}", "Accept": "application/json"})
        retry = Retry(total=3, backoff_factor=1, allowed_methods={"POST"},
                      status_forcelist=(429, 500, 502, 503, 504), raise_on_status=False)
        session.mount(API_URL, HTTPAdapter(max_retries=retry))
        yield session


def export_period(session, start_date, end_date, target):
    print(f"Fetching data | {display_period(start_date, end_date)}", flush=True)
    rows = member_rows(session, start_date, end_date)
    count = write_report(rows, target)
    path = target.relative_to(DOWNLOADS.parent) if target.is_relative_to(DOWNLOADS) else target
    print(f"Done Fetching | rows={count:,} | {path}", flush=True)


def display_period(start, end):
    if start == end:
        return f"{start:%m/%d/%Y}"
    return f"{start:%m/%d/%Y} to {end:%m/%d/%Y}"


def dated_filename(day: date) -> str:
    return f"Member Report_{day:%m-%d-%Y}.csv"


def resolve_range(start: date | None, end: date | None, today: date) -> tuple[date, date]:
    if start is None and end is None:
        yesterday = today - timedelta(days=1)
        return yesterday, yesterday
    if start is None or end is None:
        raise ValueError("Supply both --start-date and --end-date for a custom range.")
    if start > end:
        raise ValueError("--start-date must be on or before --end-date.")
    return start, end


def daily_report_paths(start: date, end: date, folder: Path):
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        yield day, folder / dated_filename(day)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=date.fromisoformat, metavar="YYYY-MM-DD", help="first day, inclusive")
    parser.add_argument("--end-date", type=date.fromisoformat, metavar="YYYY-MM-DD", help="last day, inclusive")
    parser.add_argument("--daily", action="store_true", help="fetch and save a separate CSV for each day")
    parser.add_argument("--output-dir", type=Path, metavar="DIR", help="destination folder for --daily")
    parser.add_argument("--auth", choices=("login", "token"), default="login",
                        help="login uses the shared headless ZConnect login; token uses an existing HC_TOKEN")
    parser.add_argument("--output", type=Path, help="output .csv path")
    args = parser.parse_args()
    try:
        start, end = resolve_range(args.start_date, args.end_date, date.today())
    except ValueError as exc:
        parser.error(str(exc))
    if args.daily:
        if args.output is not None:
            parser.error("Use --output-dir with --daily to choose the folder for the dated CSVs.")
        folder = args.output_dir or DOWNLOADS / "daily"
        if folder.exists() and not folder.is_dir():
            parser.error("--output-dir must be a directory")
        print(f"Date to Fetch | {display_period(start, end)}", flush=True)
        with report_session(parser, args.auth) as session:
            for day, path in daily_report_paths(start, end, folder):
                try:
                    export_period(session, day, day, path)
                except (ValueError, RuntimeError, requests.RequestException, OSError) as exc:
                    raise RuntimeError(f"Daily CSV export stopped on {day}: {exc}") from exc
        return
    if args.output_dir is not None:
        parser.error("--output-dir requires --daily; use --output for a single range CSV.")
    target = args.output or DOWNLOADS / f"Member Report {start} to {end}.csv"
    if target.suffix.lower() != ".csv":
        parser.error("--output must be a .csv file")
    print(f"Date to Fetch | {display_period(start, end)}", flush=True)
    with report_session(parser, args.auth) as session:
        export_period(session, start, end, target)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, requests.RequestException, OSError) as exc:
        sys.exit(f"Member Report range export failed: {exc}")
