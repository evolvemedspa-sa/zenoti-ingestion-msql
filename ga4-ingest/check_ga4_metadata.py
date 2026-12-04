"""Probe the GA4 property's dimension and metric catalogue.

Answers the questions this repo's config cannot answer on its own - above all,
*which attributes this property can actually return*.

Three things it tells you:

1. Every registered custom definition, grouped by scope (``customEvent:``,
   ``customUser:``, ``customItem:``). This is what settles whether a user ID or
   a name-shaped parameter is reachable at all. GA4 has no ``userId`` dimension
   and no first/last/full-name dimension, so if it is not registered here, it
   cannot be requested - the API has no other door.

2. Whether every field *currently configured* in ``.env`` exists on the
   property. A configured field that is not registered fails the whole report
   request with a 400 naming nothing useful; this turns that into a startup
   check you can read.

3. With ``--all``, the complete catalogue - the raw material for choosing which
   UTM dimensions to spend the remaining request budget on.

Read-only. It issues one ``getMetadata`` call, touches no SQL, writes no
checkpoint, and uploads nothing.

    python check_ga4_metadata.py
    python check_ga4_metadata.py --all
    python check_ga4_metadata.py --search utm
    python check_ga4_metadata.py --json

Exit codes, matching ``python -m ga4_ingest``:

    0  ok
    2  the metadata call failed
    3  configuration or credentials are unusable
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import re
import sys

from ga4_ingest.config import ConfigError, load_settings
from ga4_ingest.secrets import CredentialError

EXIT_OK = 0
EXIT_FAILED = 2
EXIT_BAD_INPUT = 3

# The three scopes GA4 exposes custom definitions under. The prefix is the
# literal string that goes in a Data API request.
CUSTOM_SCOPES = (
    ("customEvent:", "event-scoped", "event parameter"),
    ("customUser:", "user-scoped", "user property"),
    ("customItem:", "item-scoped", "item parameter"),
)

# Heuristic only - it decides what gets a "?" marker, never what is shown.
# Deliberately narrow: a false positive costs one line of output, so it matches
# name-shaped tokens rather than the bare word "name", which would flag every
# campaign and audience dimension.
PII_HINT = re.compile(
    r"first_?name|last_?name|full_?name|given_?name|family_?name|sur_?name"
    r"|patient|customer_?name|client_?name|member_?name|user_?name|email|phone",
    re.IGNORECASE,
)

# Keyed by exception class name rather than imported, so this module does not
# need the google SDK importable merely to explain a failure. Same approach as
# ga4_ingest.ga4._is_retryable.
ERROR_HINTS = {
    "PermissionDenied": (
        "The service account is not a viewer on this property. Add its "
        "client_email (from the service-account JSON) under GA4 Admin -> "
        "Property access management."
    ),
    "NotFound": (
        "GA4_PROPERTY_ID may be wrong. It is the numeric property ID, not the "
        "measurement ID (G-XXXXXXX)."
    ),
    "Unauthenticated": (
        "The service-account key was rejected. Check that the blob holds an "
        "unexpired key and that GA4_SERVICE_ACCOUNT_JSON_FILE_NAME points at it."
    ),
    "InvalidArgument": (
        "GA4 rejected the request as malformed. GA4_PROPERTY_ID should be the "
        "numeric property ID, not the measurement ID (G-XXXXXXX)."
    ),
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python check_ga4_metadata.py",
        description="List the dimensions and metrics this GA4 property exposes.",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Print the full catalogue, not just custom definitions.",
    )
    parser.add_argument(
        "--search",
        help="Only show entries whose API name or UI name contains this text.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the result as JSON on stdout.",
    )
    return parser


def fetch_metadata(property_id: str):
    """Return the property's Metadata message.

    Imported here rather than at module scope so that ``--help`` and a missing
    SDK both behave sensibly without the SDK installed.
    """
    from google.analytics.data_v1beta import BetaAnalyticsDataClient

    from ga4_ingest.secrets import load_service_account_credentials

    client = BetaAnalyticsDataClient(credentials=load_service_account_credentials())
    # The resource name is properties/<id>/metadata, not properties/<id> - a bare
    # property name is rejected with "400 Expecting '/metadata' suffix". Built
    # through the SDK's own helper so the shape comes from the library.
    return client.get_metadata(name=client.metadata_path(property_id))


def _entry_name(entry) -> str:
    return entry.api_name


def _matches(entry, needle: str) -> bool:
    needle = needle.lower()
    return needle in entry.api_name.lower() or needle in entry.ui_name.lower()


def _print_entry(entry, indent: str = "    ", marker: str = "  ") -> None:
    """One catalogue line: marker, API name, UI name, and any deprecated aliases."""
    alias = ""
    if entry.deprecated_api_names:
        alias = f"  (also: {', '.join(entry.deprecated_api_names)})"
    print(f"{indent}{marker}{entry.api_name:<44} {entry.ui_name}{alias}")


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def report(metadata, settings, show_all: bool, search: str | None) -> dict:
    """Print the human-readable report and return the machine-readable one."""
    dimensions = {d.api_name for d in metadata.dimensions}
    metrics = {m.api_name for m in metadata.metrics}

    print()
    print(f"  GA4 catalogue - property {settings.ga4_property_id}")
    print(f"  {_plural(len(metadata.dimensions), 'dimension')}, "
          f"{_plural(len(metadata.metrics), 'metric')}")
    print()

    # ---------------------------------------------------------------- #
    # 1. Custom definitions - the answer to "can we get X from GA4?"
    # ---------------------------------------------------------------- #
    custom_found: dict[str, list[str]] = {}
    for prefix, label, _ in CUSTOM_SCOPES:
        entries = [e for e in metadata.dimensions if e.api_name.startswith(prefix)]
        custom_found[prefix] = [_entry_name(e) for e in entries]
        print(f"  {label} custom dimensions ({prefix})")
        if entries:
            for entry in sorted(entries, key=_entry_name):
                hint = "? " if PII_HINT.search(entry.api_name) else "  "
                _print_entry(entry, marker=hint)
        else:
            print("    (none registered)")
        print()

    print("  ('?' marks a name- or contact-shaped definition - a heuristic, not a finding)")
    print()

    user_scoped = custom_found["customUser:"]
    event_scoped = custom_found["customEvent:"]
    name_candidates = [
        n for n in user_scoped + event_scoped if PII_HINT.search(n)
    ]

    print("  What this means")
    if user_scoped:
        print("    user id    user-scoped custom dimensions exist - one of these may")
        print("               carry a user id. Check their names above.")
    else:
        print("    user id    CLOSED as things stand. No user-scoped custom dimension")
        print("               is registered, so `customUser:<param>` cannot be requested.")
        print("               GA4 has no `userId` dimension either; its own")
        print("               `signedInWithUserId` returns only yes/no and is not a key.")
    if name_candidates:
        print("    names      POSSIBLE - a name-shaped definition is registered:")
        for name in name_candidates:
            print(f"               {name}")
        print("               Confirm the site actually populates it before designing")
        print("               around it, and check the PII position with whoever owns")
        print("               your GA4 agreement.")
    else:
        print("    names      CLOSED. No name-shaped custom definition is registered.")
        print("               GA4's catalogue has no first/last/full-name dimension, so")
        print("               names have to come from the booking system or CRM instead")
        print("               (ATTRIBUTE-EXTENSION.md, section 7.4).")
    print()

    # ---------------------------------------------------------------- #
    # 2. Do the currently-configured fields exist here?
    # ---------------------------------------------------------------- #
    configured = list(settings.query_dimensions) + list(settings.query_metrics)
    missing = [f for f in configured if f not in dimensions and f not in metrics]

    print("  Configured fields")
    for field in configured:
        known = field in dimensions or field in metrics
        kind = "dimension" if field in dimensions else ("metric" if field in metrics else "-")
        print(f"    {'OK     ' if known else 'MISSING'} {field:<44} {kind}")
    if missing:
        print()
        print(f"    {len(missing)} configured field(s) are not on this property.")
        print("    Any one of these fails the whole report request with a 400.")
    else:
        print()
        print("    All configured fields exist on this property.")
    print()

    # ---------------------------------------------------------------- #
    # 3. Optionally, the rest of the catalogue
    # ---------------------------------------------------------------- #
    if show_all or search:
        entries = metadata.dimensions
        if search:
            entries = [e for e in entries if _matches(e, search)]
        print(f"  Dimensions{' matching ' + repr(search) if search else ''}")
        print("  ('C' marks a custom definition)")
        if entries:
            for entry in sorted(entries, key=_entry_name):
                marker = "C " if entry.custom_definition else "  "
                _print_entry(entry, marker=marker)
        else:
            print("    (no match)")
        print()

        if not search:
            print("  Metrics")
            for metric in sorted(metadata.metrics, key=_entry_name):
                marker = "C " if metric.custom_definition else "  "
                print(f"    {marker}{metric.api_name:<44} {metric.ui_name}")
            print()

    return {
        "propertyId": settings.ga4_property_id,
        "dimensionCount": len(metadata.dimensions),
        "metricCount": len(metadata.metrics),
        "customDimensions": custom_found,
        "nameCandidates": name_candidates,
        "configuredFields": configured,
        "missingFields": missing,
    }


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"Configuration error:\n{exc}", file=sys.stderr)
        return EXIT_BAD_INPUT

    try:
        metadata = fetch_metadata(settings.ga4_property_id)
    except CredentialError as exc:
        print(f"Credential error:\n{exc}", file=sys.stderr)
        return EXIT_BAD_INPUT
    except ImportError as exc:
        print(
            "The Google Analytics Data API client is not installed in this "
            f"environment:\n{exc}\n\nRun this from the activated .venv, or "
            r"invoke it as .\.venv\Scripts\python.exe check_ga4_metadata.py",
            file=sys.stderr,
        )
        return EXIT_BAD_INPUT
    except Exception as exc:  # noqa: BLE001 - the SDK raises a wide hierarchy
        print(f"Metadata request failed ({type(exc).__name__}): {exc}", file=sys.stderr)
        hint = ERROR_HINTS.get(type(exc).__name__)
        if hint:
            print(f"\n{hint}", file=sys.stderr)
        return EXIT_FAILED

    if args.json:
        # report() prints the human summary as it builds the payload; suppress
        # it so stdout is valid JSON and nothing else.
        with contextlib.redirect_stdout(io.StringIO()):
            payload = report(metadata, settings, args.all, args.search)
        print(json.dumps(payload, indent=2))
    else:
        report(metadata, settings, args.all, args.search)
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
