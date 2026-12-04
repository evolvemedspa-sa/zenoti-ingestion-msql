"""Command-line entry point.

    python -m ga4_ingest --start 2025-01-01 --end 2025-01-05
    python -m ga4_ingest --start 2025-01-01 --end 2025-01-05 --dry-run
    python -m ga4_ingest --json

Exit codes are meaningful so this is usable from a scheduler or CI:

    0  every partition succeeded
    1  partial success (some partitions failed; the rest were loaded)
    2  the run failed outright
    3  configuration or window is invalid
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from dotenv import load_dotenv

from . import run_log
from .config import ConfigError, Settings, WindowError, load_settings
from .pipeline import run_pipeline

EXIT_OK = 0
EXIT_PARTIAL = 1
EXIT_FAILED = 2
EXIT_BAD_INPUT = 3


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ga4_ingest",
        description="Pull GA4 Transaction Complete data into Azure SQL / Blob Storage.",
    )
    parser.add_argument("--start", help="Inclusive start date (YYYY-MM-DD).")
    parser.add_argument("--end", help="Inclusive end date (YYYY-MM-DD).")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from GA4 and write the CSV export, but do not touch SQL.",
    )
    parser.add_argument(
        "--partition-days",
        type=int,
        help="Days per retrievable chunk (default GA4_PARTITION_DAYS, 1).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        help="Parallel partitions (default GA4_MAX_CONCURRENCY, 8).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the run summary as JSON on stdout instead of a table.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Log verbosity (default INFO).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    detailed = args.log_level == "DEBUG"
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        # Plain messages for operators; full source/timestamp detail for DEBUG.
        format=(
            "%(asctime)s %(levelname)-8s %(name)s: %(message)s"
            if detailed
            else "%(message)s"
        ),
    )
    # azure-core logs every blob request and response at INFO, which buries the
    # useful lines. Silence the SDK unless DEBUG was asked for explicitly.
    if not detailed:
        for noisy in ("azure", "urllib3"):
            logging.getLogger(noisy).setLevel(logging.WARNING)

    # Settings reads .env into the model only; run_log and the inline
    # GA4_SERVICE_ACCOUNT_JSON path read os.environ directly, so load the same
    # file into the process. Real environment variables win.
    load_dotenv(override=False)

    # Mirror this run's console output to a file and upload it to Drive on the
    # way out — from the finally block, so a failed run still produces its log.
    log_path = run_log.start("ga4_ingest")
    try:
        return _execute(args)
    finally:
        run_log.finish(log_path)


def _execute(args: argparse.Namespace) -> int:
    overrides: dict[str, object] = {}
    if args.partition_days is not None:
        overrides["ga4_partition_days"] = args.partition_days
    if args.concurrency is not None:
        overrides["ga4_max_concurrency"] = args.concurrency

    try:
        settings: Settings = load_settings(**overrides)
    except ConfigError as exc:
        print(f"Configuration error:\n{exc}", file=sys.stderr)
        return EXIT_BAD_INPUT

    try:
        result = run_pipeline(settings, start=args.start, end=args.end, dry_run=args.dry_run)
    except WindowError as exc:
        print(f"Invalid date window: {exc}", file=sys.stderr)
        return EXIT_BAD_INPUT
    except Exception as exc:  # noqa: BLE001 - exit 2 means "failed outright"
        print(f"Run failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_FAILED

    if args.json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        _print_summary(result)

    if result.succeeded:
        return EXIT_OK
    return EXIT_PARTIAL if result.partitions_ok > 0 else EXIT_FAILED


def _print_summary(result) -> None:
    payload = result.to_dict()
    partitions = payload["partitions"]
    rows = payload["rows"]
    succeeded = payload["status"] == "succeeded"

    print()
    print("GA4 import " + ("finished successfully." if succeeded else "finished with problems."))
    print(f"  Reference    {payload['runId']}")
    print(f"  Dates        {payload['windowStart']} to {payload['windowEnd']}")
    print(
        f"  Days         {partitions['ok']} done, {partitions['failed']} failed, "
        f"{partitions['skippedAlreadyDone']} already done"
    )
    print(f"  Rows read    {rows['fetched']}")
    if payload["dryRun"]:
        print("  Database     not touched (dry run)")
    else:
        print(f"  Database     {rows['merged']} rows saved")
    if payload["exportBlob"]:
        print(f"  CSV file     {payload['exportBlob']}")
    if rows["extendedStaged"] or rows["extendedMerged"]:
        print(f"  Extra table  {rows['extendedMerged']} rows saved")
    if payload["failureBlob"]:
        print(f"  Problems     {rows['failedToLoad']} rows in {payload['failureBlob']}")
    print(f"  Time         {payload['durationSeconds']}s")
    if payload["errors"]:
        print("  Errors")
        for error in payload["errors"]:
            print(f"    - {error}")
    print()


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
