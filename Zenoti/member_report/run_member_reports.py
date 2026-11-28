"""Fetch daily Member Report CSVs, then load those dates into SQL Server.

From Zenoti/member_report with the virtual environment active:
    python run_member_reports.py
    python run_member_reports.py --start-date 2026-10-01 --end-date 2026-10-31

With no dates, the run fetches and loads yesterday's report using the local calendar date.
"""

import argparse
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import gettempdir, mkdtemp
from time import monotonic

from dotenv import dotenv_values, load_dotenv

if __package__:
    from . import fetch_member_report_range as fetch, ingest_member_reports as ingest
else:
    import fetch_member_report_range as fetch
    import ingest_member_reports as ingest

from PO_Transfer import service_log


def run_fetch(command):
    """Relay the child output to both the live console and this run's log."""
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                          text=True, encoding="utf-8", errors="replace") as process:
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="", flush=True)
        code = process.wait()
        if code:
            raise subprocess.CalledProcessError(code, command)


def upload_run_log(log):
    """Supply the local OAuth fallback to the shared uploader for this call only."""
    existing = os.getenv("GOOGLE_TOKEN_JSON")
    folder_id = os.getenv("GDRIVE_PARENT_FOLDER")
    fallback = None
    if not existing and folder_id:
        shared = dotenv_values(fetch.ZENOTI / "PO_Transfer" / ".env")
        if shared.get("GDRIVE_PARENT_FOLDER") == folder_id:
            fallback = shared.get("GOOGLE_TOKEN_JSON")
    if fallback:
        os.environ["GOOGLE_TOKEN_JSON"] = fallback
    try:
        return log.upload(credentials_dir=fetch.ZENOTI)
    finally:
        if fallback:
            if existing is None:
                os.environ.pop("GOOGLE_TOKEN_JSON", None)
            else:
                os.environ["GOOGLE_TOKEN_JSON"] = existing


def retain_run_log(path, output_dir):
    sys.stdout.flush()
    sys.stderr.flush()
    for folder in (output_dir / "pending_logs", Path(gettempdir())):
        try:
            folder.mkdir(parents=True, exist_ok=True)
            saved = folder / path.name
            shutil.copyfile(path, saved)
        except OSError as exc:
            print(f"Could not retain log in {folder}: {exc}", file=sys.stderr, flush=True)
        else:
            print(f"Log retained at {saved}", flush=True)
            return


def cleanup_work_folder(folder, processed_paths):
    try:
        if not processed_paths and any(folder.iterdir()):
            print(f"Cleanup | CSVs retained for recovery in {folder}", flush=True)
            return
        for path in processed_paths:
            path.unlink()
        folder.rmdir()
        if processed_paths:
            print(f"Cleanup | removed {len(processed_paths)} temporary CSV(s)", flush=True)
    except OSError as exc:
        print(f"Cleanup incomplete | {exc}", file=sys.stderr, flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--end-date", type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--output-dir", type=Path, default=fetch.DOWNLOADS / "daily",
                        help="folder for the daily CSVs (default: downloads/daily)")
    parser.add_argument("--keep-csv", action="store_true",
                        help="save the dated CSVs directly in the output folder after ingestion")
    parser.add_argument("--auth", choices=("login", "token"), default="login",
                        help="sign in with the shared ZConnect login or use an existing HC_TOKEN")
    args = parser.parse_args(argv)
    try:
        start, end = fetch.resolve_range(args.start_date, args.end_date, date.today())
    except ValueError as exc:
        parser.error(str(exc))

    filename = f"member_report_{datetime.now(timezone.utc):%Y%m%d_%H%M%S_%f}_UTC.txt"
    log = service_log.start(filename, timestamps=True)
    started = monotonic()
    work_folder = None
    processed_paths = []
    try:
        folder = args.output_dir
        if not args.keep_csv:
            folder.mkdir(parents=True, exist_ok=True)
            work_folder = Path(mkdtemp(prefix="member_run_", dir=folder))
            folder = work_folder
        run_fetch([
            sys.executable, str(Path(fetch.__file__).resolve()), "--daily",
            "--start-date", start.isoformat(), "--end-date", end.isoformat(),
            "--output-dir", str(folder), "--auth", args.auth,
        ])
        paths = [path for _, path in fetch.daily_report_paths(start, end, folder)]
        ingest.ingest_reports(paths)
        processed_paths = paths
        return 0
    except subprocess.CalledProcessError as exc:
        print(f"[failed] Fetch exited with code {exc.returncode}. SQL skipped. "
              f"Retry run_member_reports.py with --start-date {start} --end-date {end} "
              "and the same options.", file=sys.stderr, flush=True)
        return exc.returncode
    except Exception as exc:
        print(f"[failed] Member Report: {ingest.public_error_message(exc)}", file=sys.stderr, flush=True)
        return 1
    finally:
        uploaded = False
        try:
            if work_folder is not None:
                cleanup_work_folder(work_folder, processed_paths)
            elapsed_minutes = (monotonic() - started) / 60
            print(f"Report runtime | {elapsed_minutes:.2f} min", flush=True)
            # On fetch failure the SQL loader never had a chance to load local settings.
            load_dotenv(Path(__file__).with_name(".env"))
            load_dotenv(fetch.ZENOTI / ".env")
            uploaded = upload_run_log(log)
        except Exception as exc:
            print(f"Log upload setup failed | {type(exc).__name__}", file=sys.stderr, flush=True)
        finally:
            try:
                if not uploaded:
                    retain_run_log(log.path, args.output_dir)
            finally:
                log.close()


if __name__ == "__main__":
    sys.exit(main())
