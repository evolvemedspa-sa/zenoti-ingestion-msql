import subprocess
import sys
import os
from datetime import datetime

from dotenv import load_dotenv

dotenv_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
load_dotenv(dotenv_path)

SCRIPTS = {
    "sql_helper.py": "Report date cleanup",
    "appointments.py": "Appointments ingestion",
    "block_out_update.py": "Blockout and attendance",
    "cost_of_goods.py": "Cost of goods ingestion",
    "cash.py": "Cash ingestion",
    "memberships.py": "Membership ingestion",
    "employee_sales.py": "Employee sales ingestion",
    "feedback_report.py": "Feedback report ingestion",
    "stock_ledger.py": "Stock ledger ingestion",
    "business_kpi_v3.py": "Business KPI ingestion",
    "fb_google_ads_ingestion.py": "Facebook and Google Ads ingestion",
    # update_zenoti_cohort.py rebuilds the dashboard's customer-spend rollup from
    # the bronze tables, so it runs after the loads that feed it (cash.py provides
    # its ZEN leg; the SQ and BLVD legs read closed historical windows that no
    # pipeline step writes). Server-side INSERT..SELECT, one transaction -- a
    # failure rolls back and leaves the table as it was.
    "update_zenoti_cohort.py": "Customer spend cohort refresh",
    # stock_inventory.py runs late: it appends a full stock snapshot and is the
    # slowest step, so a failure here should not hold up the other loads.
    "stock_inventory.py": "Stock inventory ingestion",
    # This fetches the rolling birthday window and refreshes those guest keys in
    # SQL. Run it after the other database loads.
    "get_guest_birthday_v3.py": "Guest birthday ingestion",
    # Upcoming snapshots wipe and reload their own tables from separate Drive
    # folders. They feed nothing else in this run, so they come last.
    "appointments_upcoming.py": "Upcoming appointments ingestion",
    "attendance_upcoming.py": "Upcoming attendance ingestion",
}
# The separate PO_Transfer/run_all.py Railway service runs the order summary
# and both purchase/transfer product-detail loaders.

script_dir = os.path.dirname(os.path.abspath(__file__))
log_dir = os.path.join(script_dir, "logs")
os.makedirs(log_dir, exist_ok=True)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
log_filename = f"sql_ingestion_logs_{timestamp}.txt"
log_path = os.path.join(log_dir, log_filename)

start_time = datetime.now()
step_statuses = dict.fromkeys(SCRIPTS, "Skipped")
failed_scripts = []


def log(msg):
    line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def log_raw(text):
    print(text, end="", flush=True)
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(text)


log(f"Zenoti SQL Ingestion Pipeline — {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

for script in SCRIPTS:
    path = os.path.join(script_dir, script)
    log(f"[START] {script}")

    script_start = datetime.now()

    try:
        result = subprocess.run(
            [sys.executable, path],
            cwd=script_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
    except OSError as error:
        log(f"[FAILED] {script} could not start. {error}")
        step_statuses[script] = "Failed"
        failed_scripts.append(script)
        continue

    if result.stdout:
        log_raw(result.stdout)
        if not result.stdout.endswith("\n"):
            log_raw("\n")

    elapsed = (datetime.now() - script_start).total_seconds()

    if result.returncode != 0:
        log(f"[FAILED] {script} (exit code {result.returncode}, {elapsed:.1f}s)")
        step_statuses[script] = "Failed"
        failed_scripts.append(script)
        continue

    step_statuses[script] = "Success"
    log(f"[DONE] {script} ({elapsed:.1f}s)")

total_elapsed = (datetime.now() - start_time).total_seconds()

if not failed_scripts:
    log(f"Pipeline complete. Total time: {total_elapsed:.1f}s")
else:
    log(f"Pipeline finished with {len(failed_scripts)} failed step(s): {', '.join(failed_scripts)}. Total time: {total_elapsed:.1f}s")

log("Ingestion status summary")
for number, (script, label) in enumerate(SCRIPTS.items(), start=1):
    log(f"{number}. {label} - {step_statuses[script]}")

# Upload log to Google Drive
parent_folder = os.getenv("GDRIVE_PARENT_FOLDER")
credentials_json = os.getenv("GDRIVE_CREDENTIALS_JSON")
credentials_file = os.getenv("GDRIVE_CREDENTIALS_FILE", "service_account.json")

if parent_folder and (credentials_json or credentials_file):
    try:
        from gdrive_helper import upload_file_to_gdrive

        log(f"Uploading log to Google Drive...")
        upload_file_to_gdrive(
            log_path,
            parent_folder,
            credentials_json=credentials_json,
            credentials_file=credentials_file,
        )
        log(f"Log uploaded: {log_filename}")
    except Exception as e:
        log(f"Log upload failed: {e}")
else:
    log("GDRIVE_PARENT_FOLDER not set, skipping log upload.")

if failed_scripts:
    sys.exit(1)
