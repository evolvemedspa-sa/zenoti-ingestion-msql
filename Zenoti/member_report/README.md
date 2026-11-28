# Member Report

Run from the repository root. The range exporter uses the shared ZConnect login to capture a fresh bearer in memory, then calls the regional Member Report API directly. Set `MINER_USER` and `MINER_PASSWORD` and install Google Chrome for local headless login. The Railway image includes Playwright Chromium.

```powershell
& .\.venv\Scripts\python.exe -m pip install -r Zenoti\member_report\requirements.txt
& .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py --daily --start-date 2026-11-27 --end-date 2026-11-27
```

This example saves the full day to `Zenoti/member_report/downloads/daily/Member Report_11-27-2026.csv`. The UTF-8 CSV starts with the 17 column headers in the same order as the Evolve Med Spa download.

To open the CSV in Excel, choose **Data → From Text/CSV**, select the file, set **Data Type Detection** to **Do not detect data types**, then choose **Load**. Importing as text preserves leading zeros in codes and displays guest-entered names and cancellation reasons literally, including values beginning with `=`. The CSV keeps the original text for ingestion.

To skip browser sign-in, supply a current report-authorized session bearer as `HC_TOKEN` and pass `--auth token`. A bare token or a full `Bearer <token>` value is accepted, regardless of the scheme’s capitalization. Process environment variables take precedence over `Zenoti/zconnect/.env` and `Zenoti/.env`. A fresh login keeps the bearer in memory.

The export requests `POST /v1/reports/members/flat_file?page=-1&size=100` and checks the returned row count against `page_info.total` before replacing the destination file. The whole-report request preserves duplicate rows and avoids inconsistent ordering across numbered pages.

## Date range export

Run the range script with no dates to fetch the previous local calendar day (T−1). On November 28, 2026, this selects November 27 from 00:00:00 through 23:59:59.

```powershell
& .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py
```

To fetch a calendar month or another inclusive period, supply both dates.

```powershell
& .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py --start-date 2026-10-01 --end-date 2026-10-31
```

The script fetches the entire period in one API request and writes the same 17 columns. The October example produces `downloads/Member Report 2026-10-01 to 2026-10-31.csv` in this folder. Use `--output PATH.csv` to choose the combined file’s destination.

### One CSV per day

Add `--daily` to sign in once and fetch each calendar day in chronological order. Each request covers 00:00:00 through 23:59:59 on that day. For October, this produces 31 files, from `downloads/daily/Member Report_10-01-2026.csv` through `downloads/daily/Member Report_10-31-2026.csv`.

```powershell
& .\.venv\Scripts\python.exe Zenoti\member_report\fetch_member_report_range.py --daily --start-date 2026-10-01 --end-date 2026-10-31
```

Use `--output-dir DIR` to choose the daily folder. A day with zero rows gets a header-only CSV. Each file is replaced after that day's export succeeds. If a day fails, earlier files remain available. Rerun with the failed date as `--start-date` and the original end date and output folder.

## Fetch and load daily reports into SQL Server

Set `SERVER`, `DATABASE`, `DB_USER`, `DB_PASSWORD` and `TABLE_MEMBER_REPORTS` in `Zenoti/.env`. The destination is an existing SQL Server table, optionally schema-qualified. Install the member report requirements above and a SQL Server ODBC driver. The loader uses the shared Zenoti database connection settings.

From `Zenoti\member_report` with the virtual environment active, run yesterday’s load or supply an inclusive range:

```powershell
python run_member_reports.py
python run_member_reports.py --start-date 2026-10-01 --end-date 2026-10-31
```

The runner fetches one CSV per day into a separate work folder under `downloads/daily/` or `--output-dir`. After each date has been loaded or skipped for having zero records, the runner removes that run’s CSVs and work folder. Historical files in the parent folder stay available. To keep dated exports there, run `python run_member_reports.py --keep-csv`.

Use `--auth token` to use a current report bearer. A failed fetch stops the run before SQL ingestion starts. A fetch or SQL failure retains completed CSVs and prints their folder. Retry with both dates printed in the fetch failure log and the original authentication and output options.

The loader checks that the destination has writable columns for all 17 report fields and `report_date` before replacing any rows. Each filename in a batch must identify a distinct calendar date. If two files identify the same date, the loader lists both paths and stops before opening SQL.

When `Member Report_11-25-2026.csv` contains records, the loader replaces the rows for November 25, 2026 in one transaction. It commits after verifying that the SQL row count for the date matches the CSV. A valid header-only CSV logs `Ingestion skipped` and preserves the existing rows for its date. If all reports are header-only, the loader completes without opening SQL. If the insert or count check fails, the transaction rolls back and the previous rows are preserved.

To load a saved CSV without fetching it again, run:

```powershell
python ingest_member_reports.py "downloads/daily/Member Report_11-25-2026.csv"
```

To load all locally saved daily reports, run `python ingest_member_reports.py "downloads/daily"`. The loader binds dates as ISO text and inserts rows in batches compatible with the built-in Windows `SQL Server` driver and the Railway image's ODBC Driver 18. With no argument, the standalone loader uses the local `CSV_FILE_MEMBER_REPORTS` path when configured, otherwise `downloads/daily/`.

## Deploy the daily job to Railway

1. Push the Member Report files, `Zenoti/db_helper.py`, `Zenoti/guest_form_retrieve/_shared.py`, `Zenoti/zconnect/login_headers.py` and the PO/Transfer log and Drive helpers to the deployment branch. In the same Railway project as ZConnect, create a separate service from that repository and branch.
2. In **Settings → Source**, leave **Root Directory** blank to build from the repository root. In **Variables**, set `RAILWAY_DOCKERFILE_PATH=Zenoti/member_report/Dockerfile` (capital `Z`). Leave the **Start Command** blank to use the image's `python -u member_report/run_member_reports.py`. Deploy the commit containing the repository-root Dockerfile. The image includes headless Chromium and Microsoft ODBC Driver 18.
3. Set the login variables `MINER_USER` and `MINER_PASSWORD` for an employee with Member Report access. Set `SERVER`, `DATABASE`, `DB_USER`, `DB_PASSWORD` and `TABLE_MEMBER_REPORTS`. You can reference existing shared Railway variables for credentials. The SQL account needs to read, delete and insert rows in the destination table.
4. Set a daily **Cron Schedule** in the service settings. Railway schedules use UTC. For example, `0 12 * * *` runs at 12:00 UTC (8:00 p.m. Manila). **`TZ` is optional.** Leave it unset to fetch the previous UTC calendar day. Set `TZ=Asia/Manila` if the report should use the previous Manila calendar day.
5. Deploy and check the run logs. `Date to Fetch` shows the requested dates in MM/DD/YYYY format, followed by the sign-in or token step. `Done Fetching` shows the saved file and row count. The SQL stage uses the label `MEMBER Table`. Each commit reports verified and replaced rows when the driver provides those counts. `Done Ingestion` marks a completed load. Mount a Railway volume at `/app/member_report/downloads/daily` to persist recovery files and any exports saved with `--keep-csv`.

### Google Drive run logs

Each console and Drive log line shows the local date, time and UTC offset. Railway uses the service's `TZ` setting (UTC by default). `Report runtime` includes fetch, ingestion and CSV cleanup. The Drive upload follows that measurement.

On the **Member Report service**, set `GDRIVE_PARENT_FOLDER` to the destination folder ID. Reference the same Drive credentials used by PO/Transfer: `GOOGLE_TOKEN_JSON` for OAuth, or `GDRIVE_CREDENTIALS_JSON` for a service account with write access. A service-account file can also be supplied through `GDRIVE_CREDENTIALS_FILE`. Relative credential paths resolve from `Zenoti/` locally and `/app/` in the image.

For a **My Drive** folder, set `GOOGLE_TOKEN_JSON` on the Railway Member Report service to the working PO/Transfer OAuth credential. A service account can receive `403 storageQuotaExceeded` even when the folder is shared with it. Locally, if the variable is unset, Member Report can use `Zenoti/PO_Transfer/.env`’s OAuth token when both services have the same folder ID. The Railway image gets this credential from service variables.

Each job creates a UTC-dated `member_report_*.txt` and attempts the upload on success or failure. A successful upload removes the temporary log. A failed or skipped upload saves the log in `pending_logs/` under the output directory and prints the path for recovery. The fetch or SQL exit status is preserved.
