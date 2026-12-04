# ga4-ingest

Pulls Google Analytics 4 **Transaction Complete** events and loads them into Azure SQL
(`dbo.GA4TransactionComplete`), with a CSV export to Blob Storage.

This is a Python reimplementation of the C# `PBIIntegrations` Azure Functions app. It keeps the
same trigger contract and the same application-setting names, so it can replace the C# app rather
than run alongside it — but it fixes nine defects in the original that caused duplicate rows and
silently dropped batches, and it removes the 250,000-row ceiling the old paging strategy imposed.

Two functions, both defined in `function_app.py`:

| Function | Trigger | Schedule / route |
|---|---|---|
| `ga4_transaction_complete_timer` | TimerTrigger | `0 30 9 * * *` — daily 09:30 UTC (15:00 IST) |
| `ga4_transaction_complete_ondemand` | HttpTrigger | `GET/POST /api/ga4/ondemand`, function-key auth |

The same pipeline also runs without the Functions host as `python -m ga4_ingest`. That is the
Railway/cron entry point; see [Railway (cron)](#railway-cron).

---

## Layout

```
function_app.py            Azure Functions v2 entry points (timer + HTTP)
host.json                  Functions host config
local.settings.json.example  Every setting, with placeholder values
requirements.txt           Runtime dependencies
requirements-dev.txt       Test dependencies (pytest only)
pyproject.toml             pytest configuration
sql/001_create_ga4_transaction_complete.sql   Target + staging DDL
sql/002_create_ga4_transaction_complete_extended.sql  Optional second table (see below)

ga4_ingest/                Host-agnostic pipeline (imports no azure.functions)
  config.py       Validated settings; the customisation surface
  models.py       Batch, RunResult
  ga4.py          GA4 client: auth, deterministic paging, quota backoff
  secrets.py      Service-account credential loading
  transforms.py   Date normalisation, metric coercion, CSV rendering
  partitions.py   Window -> per-day chunks
  checkpoint.py   Blob-backed resume state with ETag-safe writes
  sql_sink.py     Staging inserts + one idempotent MERGE
  blob_sink.py    CSV export, failure file, secret download
  pipeline.py     Orchestration with bounded concurrency
  __main__.py     CLI

tests/                     227 tests; no network, no database, no Google SDK needed
```

---

## Quick start

```bash
python -m venv .venv && .venv/Scripts/activate     # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

cp local.settings.json.example local.settings.json  # then fill in real values
# Functions reads local.settings.json; the CLI reads .env or the real environment.

# 1. Unit tests need none of the runtime dependencies:
pip install -r requirements-dev.txt
pytest

# 2. Prove GA4 auth and blob access work, without touching SQL:
python -m ga4_ingest --start 2025-01-01 --end 2025-01-03 --dry-run

# 3. The real load:
python -m ga4_ingest --start 2025-01-01 --end 2025-01-03

# 4. Or run the functions locally:
func start
curl "http://localhost:7032/api/ga4/ondemand?startDate=2025-01-01&endDate=2025-01-03"
```

`python -m ga4_ingest --help` lists the CLI options. Exit codes: `0` success, `1` partial,
`2` failed, `3` bad configuration or date window.

---

## Configuration

Every setting is an environment variable. The names marked *(as C#)* are unchanged from the
original app, so existing Function App settings carry over as-is.

### Required

| Variable | Notes |
|---|---|
| `GA4_PROPERTY_ID` | *(as C#)* GA4 property numeric id |
| `GA4_SERVICE_ACCOUNT_JSON_FILE_NAME` | *(as C#)* blob name of the service-account JSON |
| `SECRETS_BLOB_CONTAINER_NAME` | *(as C#)* container holding that blob |
| `BLOB_STORAGE_CONNECTION_STRING` | *(as C#)* used for secrets, exports, failures, checkpoints |
| `SQL_CONNECTION_STRING` | *(as C#)* the whole connection string. Required unless `GA4_ENABLE_SQL=false` or the split form below supplies the parts |

### SQL connection: two accepted forms

Supply **either** a ready-made `SQL_CONNECTION_STRING`, **or** the parts listed below. Both are
accepted; `SQL_CONNECTION_STRING` is the *(as C#)* form. The parts are assembled into an ODBC string
on demand, because a .NET deployment configures the server and credentials as separate settings and
a `.env` written for one should carry over unchanged.

| Variable | Default | Notes |
|---|---|---|
| `SERVER` | *unset* | e.g. `sql-prod.database.windows.net` |
| `DATABASE` | *unset* | |
| `DB_USER` / `DB_PASSWORD` | *unset* | SQL authentication |
| `TRUSTED_CONNECTION` | `false` | Windows authentication instead. Cannot be combined with `DB_USER`/`DB_PASSWORD` — the pair is rejected rather than guessed at. |
| `SQL_ENCRYPT` | `true` | |
| `SQL_TRUST_SERVER_CERTIFICATE` | `false` | `true` for a local server with a self-signed certificate |

`SQL_CONNECTION_STRING` wins outright when set and is never merged with the parts. In both forms a
blank value means *unset*, not *configured but empty* — an empty `local.settings.json` entry must
not fail the load.

### Optional

| Variable | Default | Notes |
|---|---|---|
| `GA4_BATCH_SIZE` | `5000` | *(as C#)* rows per staging insert |
| `GA4_PAGE_SIZE` | `10000` | *(as C#)* GA4 rows per request |
| `GA4_EXPORT_BLOB_CONTAINER_NAME` | *follows the flag below* | *(as C#)* explicit name overrides the flag |
| `FAILURE_BLOB_CONTAINER_NAME` | *follows the flag below* | *(as C#)* explicit name overrides the flag |
| `GA4_CHECKPOINT_CONTAINER_NAME` | *the export container* | |
| `SHARE_BLOB_CONTAINERS_WITH_CSHARP` | `true` | see [Blob containers](#blob-containers-shared-or-isolated) |
| `START_DATE` / `END_DATE` | *unset* | *(as C#)* window bounds, `YYYY-MM-DD` |
| `GA4_PARTITION_DAYS` | `1` | days per retrievable chunk |
| `GA4_MAX_CONCURRENCY` | `8` | parallel partitions per instance |
| `GA4_LOOKBACK_DAYS` | `1` | default window length when no bounds given; `1` means yesterday only (T-1) |
| `GA4_ENABLE_SQL` | `true` | set `false` for blob-export-only |
| `GA4_ENABLE_BLOB_EXPORT` | `true` | write the CSV export |
| `GA4_CHECKPOINT_ENABLED` | `true` | resume instead of restarting |
| `GA4_DIMENSIONS` | *(the original seven)* | comma-separated GA4 dimensions |
| `GA4_METRICS` | `eventCount` | comma-separated; empty string disables metrics |
| `GA4_EVENT_FILTER` | `Transaction Complete` | `eventName` filter value |
| `GA4_COLUMN_MAP` | *(see below)* | JSON: GA4 field → SQL column |
| `GA4_KEY_COLUMNS` | `TransactionID,SessionDate` | the MERGE business key |
| `GA4_SERVICE_ACCOUNT_JSON` | *unset* | inline JSON, for hosts without blob access |
| `SQL_DRIVER` | `ODBC Driver 18 for SQL Server` | |
| `SQL_SCHEMA` | `dbo` | |
| `SQL_TARGET_TABLE` | `GA4TransactionComplete` | |
| `SQL_STAGING_TABLE` | `GA4TransactionComplete_Stage` | |
| `GA4_EXTENDED_DIMENSIONS` | *unset* | extra dimensions, written to the second table only |
| `GA4_EXTENDED_METRICS` | *unset* | extra metrics, written to the second table only |
| `GA4_EXTENDED_COLUMN_MAP` | *unset* | JSON: extended GA4 field → SQL column |
| `SQL_EXTENDED_TARGET_TABLE` | `GA4TransactionCompleteExtended` | |
| `SQL_EXTENDED_STAGING_TABLE` | `GA4TransactionCompleteExtended_Stage` | |
| `SQL_CONNECT_MAX_ATTEMPTS` | `5` | |
| `SQL_CONNECT_BASE_DELAY_S` | `1.5` | |
| `GA4_MAX_RETRIES` | `5` | per-page retries on quota/transient errors |
| `GA4_RETRY_BASE_DELAY_S` | `2.0` | |

Configuration is validated once at startup. If anything is missing or malformed, **every** problem
is reported in one message — you should never have to fix settings one deploy at a time.

### Blob containers: shared or isolated

The C# `GA4TransactionCompleteBlobHelper` defaults to the same two container names this app does, so
by default **both apps export into `ga4-transactioncomplete-exports`**. Nothing is overwritten — the
filenames differ (`ga4-transactioncomplete-full-<start>-<end>-<stamp>.csv` here, with no `-full-`
there) — but the CSV output is interleaved, and anything globbing that container sees both apps.

Set `SHARE_BLOB_CONTAINERS_WITH_CSHARP=false` to move this app to its own pair:

| | shared (`true`, default) | isolated (`false`) |
|---|---|---|
| exports | `ga4-transactioncomplete-exports` | `ga4-transactioncomplete-exports-py` |
| failures | `ga4-transactioncomplete-failures` | `ga4-transactioncomplete-failures-py` |
| checkpoints | follows the export container | `ga4-transactioncomplete-exports-py` |

Containers are created on first use, so switching needs no setup step. Naming one explicitly
(`GA4_EXPORT_BLOB_CONTAINER_NAME`, `FAILURE_BLOB_CONTAINER_NAME`, `GA4_CHECKPOINT_CONTAINER_NAME`)
overrides the flag, so the two mechanisms compose rather than conflict.

Two limits worth knowing:

- **The flag covers blob containers only.** SQL stays on whatever `SQL_TARGET_TABLE` and
  `SQL_STAGING_TABLE` say — those are plain settings, and unlike containers the tables are *not*
  created for you: `verify_schema` fails at startup, naming the DDL file, if they are missing.
- **`SECRETS_BLOB_CONTAINER_NAME` is never moved.** The service account is read from there and never
  written, so sharing it is safe.

The resolved names are logged at the start of every run, so a run log always shows where data
actually went.

---

## Customisation

Which GA4 fields are tracked is configuration, not code. The defaults reproduce the original field
set exactly:

```
GA4_DIMENSIONS   = customEvent:transaction_id, customEvent:service_line, sessionSource,
                   sessionMedium, sessionManualCampaignName, sessionManualAdContent, date
GA4_METRICS      = eventCount
GA4_COLUMN_MAP   = {"customEvent:transaction_id": "TransactionID",
                    "customEvent:service_line": "ServiceLine",
                    "sessionSource": "SessionSource",
                    "sessionMedium": "SessionMedium",
                    "sessionManualCampaignName": "SessionCampaign",
                    "sessionManualAdContent": "SessionAdContent",
                    "date": "SessionDate",
                    "eventCount": "EventCount"}
```

To track another dimension, add it to `GA4_DIMENSIONS` **and** add a mapping in
`GA4_COLUMN_MAP`, then **add the matching column to the SQL tables** — the staging table too,
not just the target. The SQL column set and the CSV header are both derived from `GA4_COLUMN_MAP`,
so a mismatch will surface as a load error rather than silent data loss.

For a catalogue of every attribute worth adding — the complete UTM set, the attribution and
first-touch dimensions, the row-grain trap that can break the MERGE, and why first name / last
name cannot come from the GA4 Data API at all — see
[ATTRIBUTE-EXTENSION.md](ATTRIBUTE-EXTENSION.md).

`GA4_KEY_COLUMNS` must name columns that exist in the derived column set, and it is what the MERGE
de-duplicates on. Changing it changes what "the same row" means.

---

## Schema

Apply `sql/001_create_ga4_transaction_complete.sql` before the first run. It creates the target
table, the staging table, and the filtered unique index the MERGE relies on.

Two differences from the C# table, both intentional:

* **`EventCount INT`** — the C# code requested `eventCount` from the GA4 API on every single page
  and then threw it away; nothing ever stored it. Set `GA4_METRICS=""` to suppress it.
* **`LoadedAtUtc DATETIME2`** — lineage, defaulted to `SYSUTCDATETIME()`.

If your table already exists with only the original seven columns, the SQL file has a commented
`ALTER` block to bring it up to date. Run that instead of the `CREATE`.

The unique index on `(TransactionID, SessionDate)` is **filtered** (`WHERE TransactionID IS NOT NULL
AND SessionDate IS NOT NULL`). SQL Server treats NULLs as equal in a unique index, so an unfiltered
one would allow only a single all-NULL-key row in the whole table.

---

## Two tables from one run

`dbo.GA4TransactionComplete` is live and other things read it, so adding columns to it means
altering a table you do not fully own. The alternative is a **second table** carrying the same
bookings widened with whatever extra attributes you want.

Both tables are written by the same run, from **one fetch**:

```
                ┌──────────────────────────┐
                │  GA4 RunReport           │  primary fields + GA4_EXTENDED_* fields
                └────────────┬─────────────┘
                             │  each fetched row
              ┌──────────────┴───────────────┐
              │                              │
   projection to GA4_COLUMN_MAP     the full row, as fetched
              │                              │
   ┌──────────▼──────────┐        ┌──────────▼──────────────────┐
   │ GA4TransactionComplete│      │ GA4TransactionCompleteExtended│
   │  (unchanged columns)  │      │  (every configured field)     │
   └───────────────────────┘      └───────────────────────────────┘
```

Nothing about the original path changes: with `GA4_EXTENDED_*` unset the pipeline behaves exactly
as it did before, opening one connection and verifying one schema.

**GA4 caps a request at nine dimensions, and the filter counts toward it.** Seven primary
dimensions plus `sessionDefaultChannelGroup` is eight; the `eventName` filter this app always sends
makes nine — exactly the ceiling, with nothing to spare. So the *first* extended dimension still
fits in the original request, and every one after it costs another request.

The pipeline works that out for itself from the configured fields. It splits them into requests GA4
will accept, repeating the business key in each so the results can be matched up, fetches them all
for a partition, and stitches them back together on `(TransactionID, SessionDate)` before either
table sees a row. The split is invisible downstream: both sinks, the CSV and the checkpoint receive
one stream of rows in the extended table's column order.

What it does cost is API calls — a four-request configuration costs four times as many per
partition. The count is logged at run start as `ga4_requests_per_partition`, so check it before
setting a wide field set loose on a long backfill.

Metrics are requested in the first request only. Asking for them in every request would return the
same figure at several different grains, with nothing to say which one the join should keep.
Instead the first request's totals are summed per key and attached to exactly one stitched row, so
the MERGE's `SUM` sees precisely what it saw before.

**Setting it up**

1. Apply `sql/002_create_ga4_transaction_complete_extended.sql`. It is a **template** — create the
   columns you are going to configure, not necessarily all of them. It ships the full catalogue
   from [ATTRIBUTE-EXTENSION.md](ATTRIBUTE-EXTENSION.md) plus a smaller starting set.
2. Configure the extra fields, which are *appended* to the GA4 request:

   ```dotenv
   GA4_EXTENDED_DIMENSIONS=sessionDefaultChannelGroup,sessionCampaignName,sessionSourceMedium,firstUserDefaultChannelGroup,firstSessionDate
   GA4_EXTENDED_METRICS=sessions
   GA4_EXTENDED_COLUMN_MAP={"sessionDefaultChannelGroup":"SessionChannelGroup","sessionCampaignName":"SessionCampaignAll","sessionSourceMedium":"SessionSourceMedium","firstUserDefaultChannelGroup":"FirstUserChannelGroup","firstSessionDate":"FirstSessionDate","sessions":"Sessions"}
   ```

   `GA4_EXTENDED_COLUMN_MAP` is a **separate** map from `GA4_COLUMN_MAP` and needs no entries for
   the primary fields — the extended table carries those automatically.

   That set is twelve dimensions in total, so it needs **two** requests per partition. Eight or
   fewer in total — which includes the seven primary ones plus one more — still need only one.

3. Optional: `SQL_EXTENDED_TARGET_TABLE` / `SQL_EXTENDED_STAGING_TABLE` to rename the tables
   (defaults `GA4TransactionCompleteExtended` / `GA4TransactionCompleteExtended_Stage`).

**What stays the same**

* **Grain and key.** The extended table uses `GA4_KEY_COLUMNS` too, so a booking is one row in both
  and the two join on `(TransactionID, SessionDate)` with no mapping table. It has the same filtered
  unique index.
* **The CSV export.** It keeps the primary columns. The file is deliberately C#-compatible, and
  extra values under the old header would parse fine and mean something different.
* **Idempotency.** Each table gets its own staging-then-MERGE load, so re-running a window converges
  in both.
* **The checkpoint.** One partition, one outcome, one done-flag — a partition counts as complete
  only when *both* tables took their rows, so a failure in either is retried next run.

**The one trade-off.** Asking GA4 for more dimensions can make it return a finer grain, which means
the original table's MERGE chooses its winner from a larger set of staged rows. Its values could
drift slightly. Verify before relying on it: run one window with `GA4_EXTENDED_*` unset, snapshot
the original table's rows, then set the extras and re-run the same window with
`GA4_CHECKPOINT_ENABLED=false` and diff. If it drifts and that matters, give the original table its
own query without the extra dimensions.

The stitch is where that finer grain comes from. A booking normally has exactly one row in each
request, so the join produces exactly one row; it fans out only when the requests disagree about a
booking's sessions — a booking that spans several. The MERGE collapses those back to one row, and
reports how many it collapsed, so the fan-out is visible rather than silent.

**Watch the log.** A run writes two row counts, and collapses are reported per table by name:

```
run a1b2c3 finished status=succeeded rows_fetched=4200 staged=4200 merged=4180 exported=4200 ...
run a1b2c3 extended table: staged=4200 merged=4180
```

A `collapsed N staged row(s) onto an existing key in [dbo].[GA4TransactionComplete]` line means the
site fired `Transaction Complete` more than once for one booking — the rows differ in attribution
rather than being exact duplicates.

---

## How it works

**Partitions.** The requested window is split into `GA4_PARTITION_DAYS`-sized chunks, which are
fetched concurrently by a bounded thread pool. This is what removes the old row ceiling: GA4 caps
`offset + limit` at 250,000 rows per request, and the C# version paged with offset alone, so a
window holding more than that could not be retrieved at all. Each partition now gets its own 250k
budget.

**Deterministic paging.** Every report is ordered by the full dimension list. Offset paging is only
sound when the result order is stable — each page is a fresh query with a new offset, so an
unordered result set can return one row twice and skip another. The C# helper sent no ordering at
all.

**Bounded memory.** Rows stream from GA4 through a single generator into both the CSV writer and the
staging table. Peak memory is independent of window size. The C# version held every row in a
`DataTable` *and* a second full copy in a CSV `StringBuilder`.

**Staging + MERGE.** Every batch goes into `GA4TransactionComplete_Stage` tagged with a `RunId`;
one `MERGE ... WITH (HOLDLOCK)` folds the run into the target and then deletes its own staging rows.
This is what makes the load idempotent, and it is also why a partially failed batch is harmless —
the retry re-stages rows that may already be staged and the MERGE collapses them. `HOLDLOCK` is
required: SQL Server's MERGE is not safe under concurrency without it. `SELECT DISTINCT` on the
source is required too, or duplicate staged keys raise error 8672.

**Checkpoints.** Completed partition keys are recorded in one JSON document per window in blob
storage, written under an ETag condition so that scaled-out instances merge their progress instead
of clobbering each other. The document is flushed after **each** completed partition, so a run that
is killed part way through resumes rather than restarting the window.

**Run isolation.** All state is per-run — executor, run id, outcome list. The C# helper kept a static
`List<Task>` and cleared it at the start of every run, so an on-demand run starting during the
nightly run discarded the nightly run's pending insert tasks.

---

## Deploying

### ODBC driver requirement — read this first

`pyodbc` needs **ODBC Driver 18 for SQL Server** on the host. That driver is **not** available on
Azure Functions **Linux Consumption**, so this app needs either:

* a **Windows plan**, where the driver is present, or
* a **custom container image** with `msodbcsql18` installed.

It is the default because `fast_executemany` is substantially faster than the alternative. If you
must run on Linux Consumption, swap the driver layer for `pymssql` (it ships wheels that work there)
and accept slower bulk loads. Everything above the driver — partitioning, staging, MERGE, the
checkpoint — is unaffected.

### Railway (cron)

Railway runs a container, not the Azure Functions host, so deploy the
host-agnostic CLI instead of `function_app.py`. The timer trigger's schedule becomes a Railway
cron; the pipeline, settings and exit codes are unchanged.

**Service settings**

| Field | Value |
|---|---|
| Source | this repository, deployment branch |
| Root Directory | `ga4-ingest` — required; the Dockerfile's `COPY` paths assume it |
| Builder | Dockerfile |
| Dockerfile path | `Dockerfile` |
| Start Command | `python -m ga4_ingest` (or blank — image `CMD`) |
| Cron Schedule | `30 9 * * *` (UTC; loads T-1 only) |
| Restart policy | `Never` — the cron job is meant to exit |

No port or healthcheck; this is a worker, not a web service.

**Required variables**

| Variable | Notes |
|---|---|
| `GA4_PROPERTY_ID` | numeric property id, not `G-XXXX` |
| `GA4_SERVICE_ACCOUNT_JSON` | full service-account JSON as one variable. **Or** use the blob route: upload the JSON and set `GA4_SERVICE_ACCOUNT_JSON_FILE_NAME` + `SECRETS_BLOB_CONTAINER_NAME` |
| `BLOB_STORAGE_CONNECTION_STRING` | Azure Storage connection string for CSV, failures and checkpoints. Required by validation even when both features are off |
| `SECRETS_BLOB_CONTAINER_NAME` | must be non-empty; a placeholder is accepted with inline JSON |
| `GA4_SERVICE_ACCOUNT_JSON_FILE_NAME` | same placeholder rule |
| `SQL_CONNECTION_STRING` | `Server=...;Database=...;UID=...;PWD=...;Encrypt=yes`. **Or** the split form below |

Split SQL form, used only when `SQL_CONNECTION_STRING` is unset:

| Variable |
|---|
| `SERVER` |
| `DATABASE` |
| `DB_USER` |
| `DB_PASSWORD` |

Do not add `DRIVER=` — the image's ODBC Driver 18 is prepended automatically. `TRUSTED_CONNECTION`
is not usable in the Linux container.

**Recommended variables**

| Variable | Value | Why |
|---|---|---|
| `SHARE_BLOB_CONTAINERS_WITH_CSHARP` | `false` | keeps exports in the `-py` containers |
| `GA4_ENABLE_BLOB_EXPORT` | `true` | writes the daily CSV |
| `GA4_CHECKPOINT_ENABLED` | `true` | resume after a crash; needs blob storage |
| `GA4_LOOKBACK_DAYS` | *omit* | default 1 = T-1. Set `2` if late GA4 attribution matters |
| `GA4_MAX_CONCURRENCY` | `8` default | lower to `4` if GA4 returns 429 quota errors |
| `GA4_BATCH_SIZE` | `5000` default | rows per staging insert |
| `GA4_EXTENDED_DIMENSIONS` / `GA4_EXTENDED_METRICS` / `GA4_EXTENDED_COLUMN_MAP` | *unset* | second table only; requires `sql/002` |
| `SQL_TARGET_TABLE` / `SQL_STAGING_TABLE` | defaults | change only if the tables are named differently |
| `APPLICATIONINSIGHTS_CONNECTION_STRING` | *unset* | optional telemetry |

Google Drive log variables are in [Run logs in Google Drive](#run-logs-in-google-drive).

If no Azure Storage account exists, set `GA4_ENABLE_BLOB_EXPORT=false` and
`GA4_CHECKPOINT_ENABLED=false`, and supply a syntactically valid placeholder
`BLOB_STORAGE_CONNECTION_STRING` plus non-empty placeholder secret names. Nothing reads them then.

**Deploy**

1. Apply `sql/001_create_ga4_transaction_complete.sql` (and `002` if using extended fields) to the
   target database. The image never creates tables; `verify_schema` fails at startup otherwise.
2. Allow Railway egress through the SQL firewall. Railway outbound IPs are shared/dynamic unless
   your plan provides static egress.
3. Deploy. For the first check, override the start command with
   `python -m ga4_ingest --start 2026-11-10 --end 2026-11-10 --dry-run` (GA4 + blob only), then
   without `--dry-run` to prove SQL. Restore `python -m ga4_ingest` afterwards.
4. Backfills use the same override with explicit bounds. Re-runs and overlapping windows converge
   through staging + MERGE, so they can run alongside the cron.

### Run logs in Google Drive

Every CLI run writes its console output to `ga4_ingest_<utc-stamp>.txt` and uploads it to Google
Drive, using the same variables and helper as the Zenoti services. The upload is best-effort and runs
from a `finally` block, so a failed run still produces its log. Drive is skipped silently when it is
not configured; the file stays in the temp directory (`LOG_DIR` overrides it).

| Variable | Notes |
|---|---|
| `GDRIVE_PARENT_FOLDER` | destination folder ID |
| `GDRIVE_CREDENTIALS_JSON` | service-account JSON with Drive access, or... |
| `GDRIVE_CREDENTIALS_FILE` | path to the JSON, default `service_account.json` |
| `GOOGLE_TOKEN_JSON` | optional OAuth fallback for My Drive, where a service account has no quota |
| `LOG_DIR` | optional local folder for the file, default the system temp directory |

The console shows `Log uploaded: ga4_ingest_...txt` on success or `Log upload failed: ...` when
Drive rejects it — neither changes the run's exit code.

### Azure Functions publish (legacy)

```bash
func azure functionapp publish fa-prod-cus-pbiintegrations --python
```

Application settings: copy across every variable from the table above. The names marked *(as C#)*
match the existing app, so those can be left untouched. A `SQL_CONNECTION_STRING` that omits
`DRIVER=` is fine — it is added from `SQL_DRIVER` automatically, since `pyodbc` needs the driver
named explicitly whereas `Microsoft.Data.SqlClient` had it compiled in. The split form omits
`DRIVER=` for the same reason and goes through the same path.

Pick **one** of the two SQL forms per deployment. If `SQL_CONNECTION_STRING` is set, the split
variables are ignored entirely — which is the safe way to leave stale `SERVER`/`DB_USER` values
behind in an app that has since moved to a single connection string.

---

## Verification

Run these in order. Steps 3 and 4 are the ones that actually prove the port is correct.

```bash
# 1. Unit tests — no network, no database, no Google SDK required.
pytest

# 2. Credentials and blob access, without touching SQL.
python -m ga4_ingest --start 2025-01-01 --end 2025-01-03 --dry-run

# 3. The real load.
python -m ga4_ingest --start 2025-01-01 --end 2025-01-03

# 4. IDEMPOTENCY PROOF — re-run the identical window and compare the count.
#    This number must be UNCHANGED. Re-run with GA4_CHECKPOINT_ENABLED=false so the
#    second run genuinely re-fetches rather than skipping already-complete partitions,
#    otherwise you are testing the checkpoint rather than the MERGE.
sqlcmd -Q "SELECT COUNT(*) FROM dbo.GA4TransactionComplete WHERE SessionDate BETWEEN '2025-01-01' AND '2025-01-03'"
python -m ga4_ingest --start 2025-01-01 --end 2025-01-03   # with GA4_CHECKPOINT_ENABLED=false
sqlcmd -Q "SELECT COUNT(*) FROM dbo.GA4TransactionComplete WHERE SessionDate BETWEEN '2025-01-01' AND '2025-01-03'"

# 5. Failure path — point SQL_CONNECTION_STRING at a bad server.
#    The HTTP endpoint should return 502 with a real error, not 200 OK.

# 6. Resume — interrupt a multi-partition backfill and re-run.
#    The log should report the finished partitions as "already completed".
```

---

## Troubleshooting

| Symptom | Cause |
|---|---|
| `staging table ... does not exist` | The DDL has not been applied. Run `sql/001_create_ga4_transaction_complete.sql`. |
| `GA4_COLUMN_MAP has no mapping for ...` | A field is in `GA4_DIMENSIONS`/`GA4_METRICS` with no column mapping. |
| `GA4_KEY_COLUMNS entry ... is not one of the selected columns` | The key changed but the column set did not, or vice versa. |
| `could not open a SQL connection after N attempt(s)` | Check the driver name and that ODBC Driver 18 is installed. |
| `TRUSTED_CONNECTION is enabled alongside DB_USER/DB_PASSWORD` | Two authentication modes at once. Drop `TRUSTED_CONNECTION` for SQL authentication, or drop the credentials for Windows authentication. |
| `DB_USER` / `DB_PASSWORD` `is required when SERVER and DATABASE are supplied` | The split form needs credentials unless `TRUSTED_CONNECTION=true`. |
| `secret blob not found` | `SECRETS_BLOB_CONTAINER_NAME` / `GA4_SERVICE_ACCOUNT_JSON_FILE_NAME` point at the wrong place. |
| Partitions keep re-running | They are failing, so they are deliberately not checkpointed. Check the per-partition errors in the log. |
| HTTP returns 207 | Some partitions failed; the rest loaded. The body lists the failures. |

---

## What changed from the C# implementation

The two dead helper files have no equivalent here — there is exactly one implementation.

| # | Defect in the C# code | Fix |
|---|---|---|
| 1 | Static `insertTasks` list, cleared per run: an on-demand run discarded the nightly run's pending batches | All run state is local to the run |
| 2 | `int.Parse(env["GA4_BATCH_SIZE"])` in a static initialiser → `TypeInitializationException` that broke the class for the process lifetime | Validated settings; all problems reported at once |
| 3 | Bulk-copy failure fell back to row-wise insert **from row 1**, duplicating committed rows | Staging + MERGE makes a partial batch retry-safe; no row-wise fallback needed |
| 4 | No dedup: re-runs and overlapping windows appended duplicates forever | Staging + `MERGE ... WITH (HOLDLOCK)` on the business key |
| 5 | `FetchGA4Data` returned `void` and swallowed everything; HTTP always answered `200 OK` | `RunResult` → 200 / 207 / 502 |
| 6 | `START_DATE` read and logged but never used; default window was a **single day** (`start == end == now-2`) | Window resolved properly to `[today - lookback, yesterday]`; both env bounds honoured |
| 7 | `eventCount` fetched on every page and discarded | Persisted as a real `EventCount` column |
| 8 | Failure CSV built with a bare `string.Join(",", ...)` and no escaping | One `csv`-based renderer shared by both export paths |
| 9 | App Insights configured in Azure but the worker SDK left commented out | `configure_azure_monitor()` when the connection string is present |

Also fixed, found while porting: offset paging with no `ORDER BY` (can duplicate and skip rows),
no retry on GA4 quota errors (a transient 429 silently truncated the pull while reporting success),
and no resume (an interrupted backfill restarted from day one).
