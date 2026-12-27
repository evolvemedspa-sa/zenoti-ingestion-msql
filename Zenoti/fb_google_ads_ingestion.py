r"""Update Google Ads and Facebook Ads in the database from CSV exports.

Run these commands from the repository root in PowerShell.

    # Preview both configured Google Drive downloads when CSV_SOURCE=gdrive.
    .\.venv\Scripts\python.exe .\Zenoti\fb_google_ads_ingestion.py --dry-run

    # Preview the default current-month reload for one Facebook Ads export.
    .\.venv\Scripts\python.exe .\Zenoti\fb_google_ads_ingestion.py --csv "C:\Users\User\Downloads\adds\FBAds_2026-12-10.csv" --dry-run

    # Preview changes for December 1 through December 11, including both dates.
    .\.venv\Scripts\python.exe .\Zenoti\fb_google_ads_ingestion.py --range 2026-12-01 2026-12-11 --csv "C:\Users\User\Downloads\adds\FBAds_2026-12-10.csv" --dry-run

    # Preview changes for every report date in a Google Ads export.
    .\.venv\Scripts\python.exe .\Zenoti\fb_google_ads_ingestion.py --all --csv "C:\Users\User\Downloads\adds\GoogleAds_2026-12-10.csv" --dry-run

Current-month mode is the default. It deletes and reloads from the first of the
month through the latest current-month CSV report date as of today. It also
updates and adds CSV rows from the last seven days of the previous month. Use
--overlap-days to adjust the overlap or set it to 0. Remove --dry-run to save.
The --all and --range modes update matching rows, add new rows, and keep
database rows missing from the CSV.

Use --csv for one file. Standard GoogleAds_YYYY-MM-DD.csv and
FBAds_YYYY-MM-DD.csv filenames select the platform automatically. Use
--platform google or --platform facebook for a custom filename.
Both platforms run by default with --csv-dir or the CSV source in Zenoti/.env.
With CSV_SOURCE=gdrive, each platform downloads from its configured Drive folder
and uses the newest export by filename date.
"""

import argparse
import json
import os
import re
import sys
from contextlib import closing
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from time import perf_counter
from typing import NamedTuple

import pandas as pd
from dotenv import load_dotenv

ZENOTI_DIR = Path(__file__).resolve().parent
if str(ZENOTI_DIR) not in sys.path:
    sys.path.insert(0, str(ZENOTI_DIR))

from db_helper import get_connection


COMMON_HEADERS = {
    "Account: Account name": "account_name",
    "Campaign: Campaign Id": "campaign_id",
    "Campaign: Campaign name": "campaign_name",
    "Report: Date": "report_date",
    "Cost: Amount spend": "amount_spend",
    "Performance: Clicks": "clicks",
    "Cost: CPC": "cpc",
    "Clicks: CTR": "ctr",
    "Performance: Impressions": "impressions",
}
GOOGLE_HEADERS = {
    "Conversions: All conversions": "all_conversions",
    "Conversions: Conversions": "conversions",
    "Cost: Cost per conversion": "cost_per_conversion",
    "Campaign: Campaign status": "campaign_status",
    "Campaign: Start date": "campaign_start_date",
    "Campaign: End date": "campaign_end_date",
    "Campaign: Advertising channel type": "advertising_channel_type",
    "Campaign: Tracking URL template": "tracking_url_template",
    "Campaign: Budget amount": "budget_amount",
}
FACEBOOK_HEADERS = {
    "Ad group: Ad group name": "ad_group_name",
    "Ad: Ad name": "ad_name",
    "Performance: Reach": "reach",
}
PLATFORMS = {
    "google": ("GOOGLE_ADS", "GoogleAds", GOOGLE_HEADERS, ()),
    "facebook": ("FB_ADS", "FBAds", FACEBOOK_HEADERS, ("ad_group_name", "ad_name")),
}
KEY_FIELDS = ("campaign_id", "report_date")
DATE_FIELDS = {"report_date", "campaign_start_date", "campaign_end_date"}
TEXT_TYPES = {"char", "varchar", "nchar", "nvarchar", "text", "ntext"}
INTEGER_TYPES = {"tinyint", "smallint", "int", "bigint"}
DECIMAL_TYPES = {"decimal", "numeric", "money", "smallmoney"}
DEFAULT_OVERLAP_DAYS = 7


class Column(NamedTuple):
    name: str
    data_type: str


def normalize(name):
    return name.strip().strip(".,").replace(" ", "_").replace("-", "_").lower()


def quote(name):
    return "[" + name.replace("]", "]]") + "]"


def export_pattern(prefix):
    return re.compile(rf"{re.escape(prefix)}_\d{{4}}-\d{{2}}-\d{{2}}\.csv", re.IGNORECASE)


def find_export(setting, prefix, csv_dir):
    source = csv_dir
    if source is None and os.getenv("CSV_SOURCE", "local").lower() == "gdrive":
        from gdrive_helper import get_csv_from_gdrive

        source = get_csv_from_gdrive(
            os.getenv(f"GDRIVE_FOLDER_{setting}"),
            credentials_json=os.getenv("GDRIVE_CREDENTIALS_JSON"),
            credentials_file=os.getenv("GDRIVE_CREDENTIALS_FILE", "service_account.json"),
        )
    elif source is None:
        source = os.getenv(f"CSV_FILE_{setting}")
    if not source:
        return None

    path = Path(source)
    pattern = export_pattern(prefix)
    if path.is_dir():
        candidates = (file for file in path.iterdir() if file.is_file() and pattern.fullmatch(file.name))
        return max(candidates, key=lambda file: file.name.lower(), default=None)
    if path.is_file() and pattern.fullmatch(path.name):
        return path
    raise ValueError(f"Expected a {prefix}_YYYY-MM-DD.csv export at {path}.")


def read_schema(cursor, setting):
    parts = [part.strip().strip("[]") for part in os.getenv(f"TABLE_{setting}", "").split(".")]
    if len(parts) > 2 or not all(parts):
        raise ValueError(f"Set TABLE_{setting} to the destination table or schema.table.")
    if len(parts) == 1:
        parts.insert(0, "dbo")
    table = ".".join(quote(part) for part in parts)
    schema = cursor.execute("""
        SELECT name, TYPE_NAME(system_type_id), is_identity
        FROM sys.columns
        WHERE object_id = OBJECT_ID(?, 'U')
          AND is_computed = 0 AND generated_always_type = 0 AND system_type_id <> 189
        ORDER BY column_id
    """, table).fetchall()
    identity = next((name for name, _, is_identity in schema if is_identity), None)
    if identity is None:
        raise ValueError(f"TABLE_{setting} must exist and have an identity column.")
    columns = {
        normalize(name): Column(name, data_type)
        for name, data_type, is_identity in schema
        if not is_identity
    }
    return table, identity, columns


def prepare_export(path, headers, columns, details, bounds, reload_from=None):
    frame = pd.read_csv(path, dtype=str, keep_default_na=False)
    labels = {name.lower(): target for name, target in headers.items()}
    frame = frame.rename(columns=lambda name: labels.get(name.strip().lower(), normalize(name)))
    required = set(KEY_FIELDS + details + ("amount_spend",))
    if missing := required - columns.keys():
        raise ValueError(f"SQL table is missing required columns: {', '.join(sorted(missing))}.")
    if missing := required - set(frame.columns):
        raise ValueError(f"{path.name} is missing required columns: {', '.join(sorted(missing))}.")
    fields = [field for field in headers.values() if field in columns and field in frame]
    if set(fields) & set(frame.columns[frame.columns.duplicated()]):
        raise ValueError(f"{path.name} contains ambiguous report headers.")

    days = pd.to_datetime(frame["report_date"], format="mixed", errors="coerce").dt.date
    if days.isna().any():
        raise ValueError(f"{path.name} contains a missing or invalid report date.")
    if bounds is not None:
        days = days[days.between(*bounds)]
    if days.empty:
        return {}, [], None
    if reload_from is not None and days.max() >= reload_from:
        if missing := (set(headers.values()) & columns.keys()) - set(frame.columns):
            raise ValueError(f"{path.name} is missing monthly reload columns: {', '.join(sorted(missing))}.")

    frame = frame.loc[days.index, fields].replace("", None)
    frame["campaign_id"] = frame["campaign_id"].str.strip()
    if (frame["campaign_id"].isna() | frame["campaign_id"].eq("")).any():
        raise ValueError(f"{path.name} contains a missing campaign ID in the selected dates.")

    for field in fields:
        data_type = columns[field].data_type
        values = frame[field]
        try:
            if field in DATE_FIELDS:
                dates = days if field == "report_date" else pd.to_datetime(
                    values, format="mixed", errors="coerce",
                ).dt.date
                fmt = "%Y/%m/%d" if data_type in TEXT_TYPES else "%Y%m%d"
                frame[field] = pd.to_datetime(dates).dt.strftime(fmt)
            elif data_type in DECIMAL_TYPES:
                # Stage plain decimal strings so SQL can round directly to its column scale.
                frame[field] = values.map(lambda value: format(Decimal(value), "f"), na_action="ignore")
            elif data_type in INTEGER_TYPES:
                numbers = pd.to_numeric(values, errors="raise").astype("Int64")
                frame[field] = numbers.astype("string")
        except (ValueError, TypeError, InvalidOperation) as exc:
            raise ValueError(f"{path.name} has invalid values in {field}.") from exc

    rows = frame.astype(object).where(frame.notna(), None).values.tolist()
    return {field: columns[field] for field in fields}, rows, (days.min(), days.max())


def stage_export(cursor, table, columns, rows):
    names = ", ".join(quote(column.name) for column in columns.values())
    cursor.execute(f"SELECT TOP (0) CAST(0 AS int) AS [__row], {names} INTO #ads_export FROM {table}")
    schema = ", ".join(
        f"{quote(column.name)} nvarchar(max) '$[{index}]'"
        for index, column in enumerate(columns.values(), start=1)
    )
    # Batch JSON preserves Unicode and avoids one bound parameter per cell.
    batch_size = 1000
    for offset in range(0, len(rows), batch_size):
        batch = [(index, *row) for index, row in enumerate(rows[offset:offset + batch_size], start=offset)]
        payload = json.dumps(batch, ensure_ascii=True, separators=(",", ":"))
        cursor.execute(f"""
            INSERT INTO #ads_export ([__row], {names})
            SELECT [__row], {names}
            FROM OPENJSON(CONVERT(nvarchar(max), ?)) WITH ([__row] int '$[0]', {schema})
        """, payload)
    keys = ", ".join(f"COUNT_BIG({quote(columns[field].name)})" for field in KEY_FIELDS)
    counts = tuple(cursor.execute(f"SELECT COUNT_BIG(*), {keys} FROM #ads_export").fetchone())
    if counts != (len(rows),) * 3:
        raise RuntimeError("The staged CSV row count or required keys did not match the input.")


def report_day_sql(columns, alias=""):
    column = columns["report_date"]
    name = f"{alias}.{quote(column.name)}" if alias else quote(column.name)
    return name if column.data_type == "date" else f"TRY_CONVERT(date, {name})"


def plan_matches(cursor, table, identity, columns, details, dry_run, before=None):
    keys = [quote(columns[field].name) for field in KEY_FIELDS]
    ad_names = [quote(columns[field].name) for field in details]
    key_list = ", ".join(keys)
    scope = " AND ".join(f"t.{key} = k.{key}" for key in keys)
    match = " AND ".join(
        [f"s.{key} = t.{key}" for key in keys]
        + [f"(s.{col} = t.{col} OR (s.{col} IS NULL AND t.{col} IS NULL))" for col in ad_names]
    )
    payload = [col for field, col in columns.items() if field not in KEY_FIELDS]

    def comparable(alias):
        return ", ".join(
            f"CONVERT(varbinary(max), {alias}.{quote(col.name)})" if col.data_type in TEXT_TYPES
            else f"{alias}.{quote(col.name)}"
            for col in payload
        )

    def partition(alias):
        return ", ".join(f"{alias}.{name}" for name in keys + ad_names)

    names = ", ".join("t." + quote(column.name) for column in columns.values())
    id_col = quote(identity)
    lock = "" if dry_run else "WITH (TABLOCKX, HOLDLOCK)"
    source_filter = f"WHERE {report_day_sql(columns, 's')} < ?" if before is not None else ""
    params = (before,) if before is not None else ()
    # Create the temporary table in the session before the parameterized query.
    cursor.execute(f"""
        SELECT TOP (0) CAST(0 AS int) AS [__row], NULLIF(t.{id_col}, t.{id_col}) AS [__id],
                       CAST(0 AS bit) AS [__changed]
        INTO #ads_match
        FROM {table} AS t
    """)
    # The ordinal keeps repeated Facebook ad names separate. Ordering by values
    # makes a rerun stable even when the export rearranges those duplicate names.
    cursor.execute(f"""
        WITH source_rows AS (
            SELECT s.*, ROW_NUMBER() OVER (
                PARTITION BY {partition("s")} ORDER BY {comparable("s")}, s.[__row]
            ) AS [__ordinal]
            FROM #ads_export AS s
            {source_filter}
        ),
        target_rows AS (
            SELECT t.{id_col} AS [__id], {names}, ROW_NUMBER() OVER (
                PARTITION BY {partition("t")} ORDER BY {comparable("t")}, t.{id_col}
            ) AS [__ordinal]
            FROM {table} AS t {lock}
            INNER JOIN (SELECT DISTINCT {key_list} FROM source_rows) AS k ON {scope}
        )
        INSERT INTO #ads_match ([__row], [__id], [__changed])
        SELECT s.[__row], t.[__id],
               CASE WHEN t.[__id] IS NOT NULL
                         AND EXISTS (SELECT {comparable("s")} EXCEPT SELECT {comparable("t")})
                    THEN 1 ELSE 0 END AS [__changed]
        FROM source_rows AS s
        LEFT JOIN target_rows AS t ON {match} AND s.[__ordinal] = t.[__ordinal]
    """, *params)
    return tuple(cursor.execute("""
        SELECT COUNT_BIG(CASE WHEN [__changed] = 1 THEN 1 END),
               COUNT_BIG(CASE WHEN [__id] IS NULL THEN 1 END)
        FROM #ads_match
    """).fetchone())


def insert_export(cursor, table, columns, date_inserted, scope, params=()):
    names = [quote(column.name) for column in columns.values()]
    values = [f"s.{name}" for name in names]
    if date_inserted:
        names.append(quote(date_inserted.name))
        values.append("SYSDATETIME()")
    cursor.execute(f"""
        INSERT INTO {table} ({", ".join(names)})
        SELECT {", ".join(values)}
        FROM #ads_export AS s
        {scope}
    """, *params)


def apply_matches(cursor, table, identity, columns, date_inserted, counts):
    updated, inserted = counts
    if updated:
        assignments = ", ".join(
            f"t.{quote(column.name)} = s.{quote(column.name)}"
            for field, column in columns.items() if field not in KEY_FIELDS
        )
        cursor.execute(f"""
            UPDATE t SET {assignments}
            FROM {table} AS t
            INNER JOIN #ads_match AS m ON t.{quote(identity)} = m.[__id]
            INNER JOIN #ads_export AS s ON s.[__row] = m.[__row]
            WHERE m.[__changed] = 1
        """)
    if inserted:
        insert_export(cursor, table, columns, date_inserted, """
            INNER JOIN #ads_match AS m ON s.[__row] = m.[__row]
            WHERE m.[__id] IS NULL
        """)


def reload_window(cursor, table, columns, date_inserted, span, dry_run):
    scope = f"WHERE {report_day_sql(columns)} BETWEEN ? AND ?"
    reloaded = cursor.execute(f"SELECT COUNT_BIG(*) FROM #ads_export {scope}", *span).fetchval()
    if not reloaded:
        raise RuntimeError("The staged CSV has no rows in the monthly reload window.")
    if dry_run:
        removed = cursor.execute(f"SELECT COUNT_BIG(*) FROM {table} {scope}", *span).fetchval()
    else:
        cursor.execute(f"DELETE FROM {table} WITH (TABLOCKX) {scope}", *span)
        removed = cursor.rowcount
        insert_export(cursor, table, columns, date_inserted, scope, span)
    return reloaded, removed


def reconcile(
    conn, cursor, table, identity, columns, date_inserted, rows, details, dry_run,
    reload_span=None, match_before=None,
):
    updated = added = reloaded = removed = 0
    try:
        stage_export(cursor, table, columns, rows)
        if reload_span is None or match_before is not None:
            updated, added = plan_matches(cursor, table, identity, columns, details, dry_run, before=match_before)
            if not dry_run:
                apply_matches(cursor, table, identity, columns, date_inserted, (updated, added))
                cursor.execute("DROP TABLE #ads_match")
        if reload_span is not None:
            reloaded, removed = reload_window(cursor, table, columns, date_inserted, reload_span, dry_run)
        if dry_run:
            conn.rollback()
        else:
            cursor.execute("DROP TABLE #ads_export")
            conn.commit()
        return updated, added, reloaded, removed
    except Exception:
        conn.rollback()
        raise


def parse_date(value):
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise argparse.ArgumentTypeError(f"Use YYYY-MM-DD for a valid calendar date, got {value!r}.")


def log(message, platform=""):
    stamp = datetime.now().astimezone().isoformat(sep=" ", timespec="seconds")
    label = f" [{platform}]" if platform else ""
    print(f"[{stamp}]{label} {message}", flush=True)


def elapsed_since(started):
    minutes, seconds = divmod(round(perf_counter() - started, 1), 60)
    if minutes:
        return f"{int(minutes)} min {seconds:.1f} sec"
    return f"{seconds:.1f} sec"


def select_platforms(
    parser: argparse.ArgumentParser, csv_path: Path | None, platform: str | None,
) -> tuple[str, ...]:
    if csv_path is None:
        if platform is None or platform == "both":
            return tuple(PLATFORMS)
        return (platform,)
    if not csv_path.is_file() or csv_path.suffix.lower() != ".csv":
        parser.error("--csv must point to an existing CSV file.")
    if platform == "both":
        parser.error("Use --csv-dir to select both platforms from a directory.")

    named_platform = next(
        (key for key, (_, prefix, _, _) in PLATFORMS.items()
         if export_pattern(prefix).fullmatch(csv_path.name)),
        None,
    )
    if named_platform is not None and platform not in (None, named_platform):
        parser.error(f"Use --platform {named_platform} for {csv_path.name}.")
    selected = platform or named_platform
    if selected is None:
        parser.error("Add --platform google or --platform facebook for a custom CSV filename.")
    return (selected,)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--all", action="store_true", help="Use all report dates in each selected CSV.")
    mode.add_argument("--range", nargs=2, type=parse_date, metavar=("START", "END"), help="Use an inclusive report date range.")
    mode.add_argument("--current-month", action="store_true",
                      help="Delete and reload from the first of the month through the latest CSV report date (default).")
    parser.add_argument("--overlap-days", type=int, default=DEFAULT_OVERLAP_DAYS,
                        help="Final days of the previous month to update or add in current-month mode (default 7).")
    parser.add_argument("--platform", choices=("both", *PLATFORMS),
                        help="Select a platform. A single CSV uses its filename by default.")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--csv", type=Path, help="Use one local CSV file.")
    source.add_argument("--csv-dir", type=Path, help="Use the newest matching export per platform in a local directory.")
    parser.add_argument("--dry-run", action="store_true", help="Show the changes this run would save.")
    args = parser.parse_args(argv)
    if args.range is not None and args.range[0] > args.range[1]:
        parser.error("The start of --range must be on or before the end.")
    if args.csv_dir is not None and not args.csv_dir.is_dir():
        parser.error("--csv-dir must be an existing directory.")
    if args.overlap_days < 0:
        parser.error("--overlap-days must be zero or greater.")
    platforms = select_platforms(parser, args.csv, args.platform)

    started = perf_counter()
    run_name = "Preview" if args.dry_run else "Database update"
    month_start = None
    bounds = args.range
    if args.current_month or (bounds is None and not args.all):
        today = date.today()
        month_start = today.replace(day=1)
        previous_month_end = month_start - timedelta(days=1)
        overlap_start = month_start - timedelta(days=min(args.overlap_days, previous_month_end.day))
        bounds = (overlap_start, today)
        scope = f"Monthly reload starts on {month_start} and uses the latest report date in this month as of {today}."
        if overlap_start < month_start:
            scope += f" Update or add previous-month CSV rows from {overlap_start} through {previous_month_end}."
    elif bounds is not None:
        scope = f"Check report dates from {bounds[0]} through {bounds[1]}, including both dates."
    else:
        scope = "Check every report date in the selected CSV files."
    log(f"{run_name} started. {scope}")
    if args.csv is not None:
        log(f"Using the CSV at {args.csv}.")
    elif args.csv_dir is not None:
        log(f"Looking for CSV files in {args.csv_dir}.")
    load_dotenv(ZENOTI_DIR / ".env")
    completed = 0
    failures = []
    for platform in platforms:
        setting, prefix, extra_headers, details = PLATFORMS[platform]
        label = "Google Ads" if platform == "google" else "Facebook Ads"
        platform_started = perf_counter()
        step = "looking for the report file"
        if args.csv is None:
            log("Looking for the latest report.", label)
        try:
            path = args.csv if args.csv is not None else find_export(setting, prefix, args.csv_dir)
            if path is None:
                log(f"Skipped after {elapsed_since(platform_started)}. No file matching {prefix}_YYYY-MM-DD.csv was found.", label)
                continue
            step = "connecting to the database"
            log(f"Using {path.name}. Connecting to the database.", label)
            with closing(get_connection()) as conn, closing(conn.cursor()) as cursor:
                step = "checking the report and dates"
                table, identity, available = read_schema(cursor, setting)
                columns, rows, span = prepare_export(
                    path, COMMON_HEADERS | extra_headers, available, details, bounds,
                    reload_from=month_start,
                )
                if span is None:
                    log(f"Skipped after {elapsed_since(platform_started)}. The file has no rows for the selected dates.", label)
                    continue
                log(f"Selected {len(rows):,} rows for report dates {span[0]} through {span[1]}.", label)
                step = "checking how many rows would change" if args.dry_run else "saving the report changes"
                log(f"Now {step}.", label)
                reload_span = None
                overlap_span = None
                if month_start is not None:
                    if span[0] < month_start:
                        overlap_span = (span[0], min(span[1], month_start - timedelta(days=1)))
                    if span[1] >= month_start:
                        reload_span = (month_start, span[1])
                updated, added, reloaded, removed = reconcile(
                    conn, cursor, table, identity, columns, available.get("date_inserted"), rows, details, args.dry_run,
                    reload_span=reload_span,
                    match_before=month_start if overlap_span is not None else None,
                )
        except Exception as error:
            log(f"Stopped after {elapsed_since(platform_started)} while {step}. {type(error).__name__}: {error}", label)
            failures.append(f"{label}: {type(error).__name__}: {error}")
            continue

        results = []
        if reload_span is None or overlap_span is not None:
            if updated or added:
                result = (
                    f"Would update {updated:,} rows and add {added:,} new rows."
                    if args.dry_run
                    else f"Updated {updated:,} rows and added {added:,} new rows."
                )
            else:
                result = "All rows in the selected CSV dates are up to date."
            if overlap_span is not None:
                result = f"Previous-month overlap from {overlap_span[0]} through {overlap_span[1]}. {result}"
            results.append(result)
        if reload_span is not None:
            action = "Would replace" if args.dry_run else "Replaced"
            results.append(f"{action} {removed:,} database rows from {reload_span[0]} through {reload_span[1]} "
                           f"with {reloaded:,} rows from the CSV.")
        result = " ".join(results)
        status = "Preview finished" if args.dry_run else "Finished"
        if not args.dry_run and (updated or added or reloaded or removed):
            result = f"Saved to the database. {result}"
        log(f"{status} in {elapsed_since(platform_started)}. {result}", label)
        completed += 1
    log(f"{run_name} finished in {elapsed_since(started)}. Processed {completed} of {len(platforms)} platforms.")
    if failures:
        log(f"{run_name} failed for {len(failures)} of {len(platforms)} platforms.")
        for failure in failures:
            log(f"[FAILED] {failure}")
        sys.exit(1)


if __name__ == "__main__":
    main()
