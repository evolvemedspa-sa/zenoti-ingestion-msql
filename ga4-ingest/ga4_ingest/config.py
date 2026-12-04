"""Configuration for the GA4 -> Azure SQL ingestion pipeline.

Every setting is read from an environment variable and keeps the *same name* as
the original C# Azure Functions app, so an existing Function App's application
settings can be reused unchanged. Settings that only exist in this Python port
are additive and all optional.

Two behaviours are deliberate, and both fix defects in the C# original:

* Validation happens once, up front, and reports *every* problem at once. The C#
  helper parsed ``GA4_BATCH_SIZE`` with ``int.Parse`` inside a static field
  initialiser, so a missing value threw a ``TypeInitializationException`` that
  permanently poisoned the class for the life of the process, and the logged
  message never said which setting was at fault.

* The GA4 field list is configuration, not code. Adding a tracked dimension is
  an env-var change (plus a matching column in SQL), not a code edit.

The SQL target accepts either a ready-made ``SQL_CONNECTION_STRING`` or its
parts - ``SERVER``, ``DATABASE``, and either ``DB_USER``/``DB_PASSWORD`` or
``TRUSTED_CONNECTION``. The split form is what a .NET deployment config uses, so
a ``.env`` written for one keeps working. See
:meth:`Settings.resolved_sql_connection_string`.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, ClassVar

from pydantic import ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# --------------------------------------------------------------------------- #
# Defaults, which reproduce the field set the C# implementation requested.
# --------------------------------------------------------------------------- #

DEFAULT_DIMENSIONS = (
    "customEvent:transaction_id",
    "customEvent:service_line",
    "sessionSource",
    "sessionMedium",
    "sessionManualCampaignName",
    "sessionManualAdContent",
    "date",
)

DEFAULT_METRICS = ("eventCount",)

DEFAULT_COLUMN_MAP = {
    "customEvent:transaction_id": "TransactionID",
    "customEvent:service_line": "ServiceLine",
    "sessionSource": "SessionSource",
    "sessionMedium": "SessionMedium",
    "sessionManualCampaignName": "SessionCampaign",
    "sessionManualAdContent": "SessionAdContent",
    "date": "SessionDate",
    "eventCount": "EventCount",
}

DEFAULT_KEY_COLUMNS = ("TransactionID", "SessionDate")

# The optional second table. It carries the same rows as the primary one plus
# every GA4_EXTENDED_* field, so the live table never has to be altered to gain
# an attribute. Same grain, same business key - just wider.
DEFAULT_EXTENDED_TARGET_TABLE = "GA4TransactionCompleteExtended"
DEFAULT_EXTENDED_STAGING_TABLE = "GA4TransactionCompleteExtended_Stage"

# Which dimension decides the winner when one booking spans several sessions
# (see build_merge_sql). Only the field name lives here; the placeholder values
# that rank last sit next to the SQL that uses them.
CAMPAIGN_FIELD = "sessionManualCampaignName"

# GA4's ceiling on one report request. Both are hard limits enforced by the API,
# and both count the *request*, not the response: a request over either one is
# rejected outright rather than degraded.
#
# The dimension limit is the one that shapes this pipeline. Dimensions named in a
# DimensionExpression or a DimensionFilter count toward it, so the eventName
# filter this app always sends occupies one of the nine - leaving eight
# requestable. The original field set is seven dimensions, and adding
# sessionDefaultChannelGroup takes it to exactly nine: at the ceiling, with not
# one slot to spare. That is why anything further has to be asked for in a second
# request and rejoined - see Settings.request_groups.
GA4_MAX_DIMENSIONS_PER_REQUEST = 9
GA4_MAX_METRICS_PER_REQUEST = 10
GA4_EVENT_FILTER_COST = 1

# The C# GA4TransactionCompleteBlobHelper uses these exact names, so they are
# what "shared" means. The "-py" pair is where SHARE_BLOB_CONTAINERS_WITH_CSHARP
# = false sends this app instead; both are created on demand.
SHARED_CONTAINERS = {
    "export": "ga4-transactioncomplete-exports",
    "failure": "ga4-transactioncomplete-failures",
}
ISOLATED_CONTAINERS = {
    "export": "ga4-transactioncomplete-exports-py",
    "failure": "ga4-transactioncomplete-failures-py",
}

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


class ConfigError(RuntimeError):
    """Configuration is missing, malformed, or internally inconsistent."""


class WindowError(ValueError):
    """A requested date window is invalid.

    Distinct from :class:`ConfigError` because it is caused by the caller
    (a bad ``startDate`` query parameter, say) rather than by deployment
    configuration, so the HTTP layer maps it to a 400 rather than a 502.
    """


def quote_identifier(name: str) -> str:
    """Bracket-quote a SQL identifier, refusing anything unexpected.

    Table and column names are configuration-driven, which means they are
    interpolated into SQL text. Validating the shape first is what keeps that
    from being an injection vector.
    """
    if not _IDENT_RE.match(name):
        raise ConfigError(f"unsafe SQL identifier in configuration: {name!r}")
    return f"[{name}]"


def _odbc_value(value: str) -> str:
    """Quote an ODBC connection-string value that needs it.

    ODBC ends a value at the first ``;``, so a value containing one has to be
    brace-wrapped - and a literal ``}`` inside braces must be doubled. Generated
    passwords routinely contain both. Without this, an assembled connection
    string would silently truncate and the failure would surface as a confusing
    "login failed" rather than a parse error.
    """
    if any(character in value for character in ";{}") or value != value.strip():
        return "{" + value.replace("}", "}}") + "}"
    return value


def compose_connection_string(
    server: str,
    database: str,
    user: str | None = None,
    password: str | None = None,
    trusted_connection: bool = False,
    encrypt: bool = True,
    trust_server_certificate: bool = False,
) -> str:
    """Assemble an ODBC connection string from its parts.

    ``DRIVER=`` is deliberately omitted: it is prepended downstream from
    ``SQL_DRIVER``, so an assembled string and a hand-written one behave
    identically.
    """
    parts = [f"SERVER={_odbc_value(server)}", f"DATABASE={_odbc_value(database)}"]
    if trusted_connection:
        parts.append("Trusted_Connection=yes")
    else:
        parts.append(f"UID={_odbc_value(user or '')}")
        parts.append(f"PWD={_odbc_value(password or '')}")
    # ODBC Driver 18 already encrypts by default, but 17 does not, and Azure SQL
    # requires it. Naming it explicitly makes the string driver-independent.
    parts.append(f"Encrypt={'yes' if encrypt else 'no'}")
    if trust_server_certificate:
        parts.append("TrustServerCertificate=yes")
    return ";".join(parts)


def _split_csv(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return default
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _parse_column_map(raw: str | None, env_name: str) -> dict[str, str]:
    """Parse a JSON field -> column map, naming the offending variable in any error.

    Two maps now share this shape (``GA4_COLUMN_MAP`` and ``GA4_EXTENDED_COLUMN_MAP``),
    so the messages have to name which one is wrong - otherwise a typo in the
    extended map reports itself against the primary one and sends the operator to
    the wrong line of ``.env``.
    """
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ConfigError(
            f"{env_name} is not valid JSON: {exc}. "
            'Expected an object such as {"sessionSource": "SessionSource"}.'
        ) from exc
    if not isinstance(parsed, dict):
        raise ConfigError(f"{env_name} must be a JSON object.")
    for key, value in parsed.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ConfigError(f"{env_name} keys and values must all be strings.")
    return parsed


def _parse_date(raw: str | None, label: str) -> date | None:
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        return date.fromisoformat(text)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%d-%m-%Y", "%m/%d/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise WindowError(f"{label} is not a recognised date: {raw!r}. Use YYYY-MM-DD.")


class Settings(BaseSettings):
    """Validated runtime configuration.

    Construct via :func:`load_settings`, which turns pydantic's
    ``ValidationError`` into a single readable :class:`ConfigError` listing
    every offending variable.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # -- GA4 source -------------------------------------------------------- #
    ga4_property_id: str
    ga4_service_account_json_file_name: str
    # Optional: inline service-account JSON, for hosts that cannot reach blob
    # storage. Prefer the blob-sourced file in Azure. Never commit either.
    ga4_service_account_json: str | None = None

    # -- Blob storage ------------------------------------------------------ #
    blob_storage_connection_string: str
    secrets_blob_container_name: str
    # Whether to write into the same containers the C# app uses. The C# blob
    # helper defaults to these names too, so sharing means both apps export into
    # one container (different filenames, so nothing is overwritten - but the two
    # apps' output is interleaved). Set SHARE_BLOB_CONTAINERS_WITH_CSHARP=false to
    # move to the "-py" containers instead. Naming a container explicitly below
    # always wins over this flag, whichever way it is set.
    share_blob_containers_with_csharp: bool = True
    # Blank means "decide from the flag above" - see export_container_name.
    ga4_export_blob_container_name: str = ""
    failure_blob_container_name: str = ""
    ga4_checkpoint_container_name: str | None = None  # defaults to export container

    # -- SQL target -------------------------------------------------------- #
    sql_connection_string: str | None = None
    # Alternative to SQL_CONNECTION_STRING: the parts, assembled on demand. A
    # .NET deployment configures the server and credentials separately, so a
    # .env written for one carries over unchanged. Ignored entirely when
    # SQL_CONNECTION_STRING is set.
    server: str | None = None
    database: str | None = None
    db_user: str | None = None
    db_password: str | None = None
    trusted_connection: bool = False
    sql_driver: str = "ODBC Driver 18 for SQL Server"
    sql_encrypt: bool = True
    sql_trust_server_certificate: bool = False
    sql_schema: str = "dbo"
    sql_target_table: str = "GA4TransactionComplete"
    sql_staging_table: str = "GA4TransactionComplete_Stage"
    # The optional second table, written by the same run from the same GA4
    # response. Only used when GA4_EXTENDED_* configures at least one field.
    sql_extended_target_table: str = DEFAULT_EXTENDED_TARGET_TABLE
    sql_extended_staging_table: str = DEFAULT_EXTENDED_STAGING_TABLE
    sql_connect_max_attempts: int = 5
    sql_connect_base_delay_s: float = 1.5

    # -- Throughput / window ----------------------------------------------- #
    ga4_batch_size: int = 5000
    ga4_page_size: int = 10000
    ga4_partition_days: int = 1
    ga4_max_concurrency: int = 8
    ga4_lookback_days: int = 1
    # Empty string in local.settings.json must mean "unset", not "invalid".
    start_date: str | None = None
    end_date: str | None = None

    # -- Feature switches -------------------------------------------------- #
    ga4_enable_sql: bool = True
    ga4_enable_blob_export: bool = True
    ga4_checkpoint_enabled: bool = True

    # -- Retrieval behaviour ----------------------------------------------- #
    ga4_max_retries: int = 5
    ga4_retry_base_delay_s: float = 2.0

    # -- Customisation: what gets pulled ----------------------------------- #
    # Comma-separated. Defaults reproduce the C# field set.
    ga4_dimensions: str | None = None
    ga4_metrics: str | None = None
    ga4_event_filter: str = "Transaction Complete"
    # JSON object mapping GA4 field name -> SQL column / CSV header.
    ga4_column_map: str | None = None
    # Comma-separated SQL columns forming the MERGE key.
    ga4_key_columns: str | None = None

    # -- Customisation: the second table ----------------------------------- #
    # Fields requested *in addition* to the ones above and written only to the
    # extended table. They are appended to the GA4 request, so the primary
    # table's columns are untouched - which is what lets the live table keep
    # being loaded exactly as it is today.
    ga4_extended_dimensions: str | None = None
    ga4_extended_metrics: str | None = None
    ga4_extended_column_map: str | None = None

    # ------------------------------------------------------------------ #
    # Derived, non-env state. Set by load_settings(); excluded from parsing.
    # ------------------------------------------------------------------ #

    # Blank resolves to each field's own default rather than to False, so an
    # empty SQL_ENCRYPT cannot quietly turn encryption off.
    _BOOL_DEFAULTS: ClassVar[dict[str, bool]] = {
        "trusted_connection": False,
        "sql_encrypt": True,
        "sql_trust_server_certificate": False,
        "share_blob_containers_with_csharp": True,
    }

    @field_validator(*_BOOL_DEFAULTS, mode="before")
    @classmethod
    def _blank_bool_means_unset(cls, value: Any, info: Any) -> Any:
        """An empty setting means "not set", not "invalid".

        The same rule START_DATE and END_DATE follow, and what an empty string in
        local.settings.json produces. pydantic would otherwise reject "" outright
        and fail the whole configuration load over an unset optional flag.
        """
        if isinstance(value, str) and not value.strip():
            return cls._BOOL_DEFAULTS[info.field_name]
        return value

    def _raw_column_map(self) -> dict[str, str]:
        if self.ga4_column_map is None or not self.ga4_column_map.strip():
            return dict(DEFAULT_COLUMN_MAP)
        return _parse_column_map(self.ga4_column_map, "GA4_COLUMN_MAP")

    def _raw_extended_column_map(self) -> dict[str, str]:
        """The extended map. Blank means "no extra fields", not the defaults."""
        return _parse_column_map(self.ga4_extended_column_map, "GA4_EXTENDED_COLUMN_MAP")

    @property
    def dimensions(self) -> tuple[str, ...]:
        return _split_csv(self.ga4_dimensions, DEFAULT_DIMENSIONS)

    @property
    def metrics(self) -> tuple[str, ...]:
        """Metrics to request. An explicitly empty ``GA4_METRICS`` disables them."""
        if self.ga4_metrics is not None and not self.ga4_metrics.strip():
            return ()
        return _split_csv(self.ga4_metrics, DEFAULT_METRICS)

    @property
    def fields(self) -> tuple[str, ...]:
        """GA4 fields in the order they appear in each returned row."""
        return self.dimensions + self.metrics

    @property
    def columns(self) -> tuple[str, ...]:
        """SQL column / CSV header names, aligned with :attr:`fields`."""
        mapping = self._raw_column_map()
        try:
            return tuple(mapping[field] for field in self.fields)
        except KeyError as exc:
            raise ConfigError(
                f"GA4_COLUMN_MAP has no mapping for GA4 field {exc.args[0]!r}. "
                "Every entry in GA4_DIMENSIONS and GA4_METRICS needs a column name."
            ) from exc

    @property
    def key_columns(self) -> tuple[str, ...]:
        return _split_csv(self.ga4_key_columns, DEFAULT_KEY_COLUMNS)

    @property
    def metric_columns(self) -> tuple[str, ...]:
        """SQL columns holding metrics rather than dimensions.

        ``columns`` is aligned with ``fields``, and ``fields`` is dimensions
        followed by metrics - so the metrics are simply the trailing slice.
        The MERGE sums these across a collapsed booking instead of picking one.
        """
        return self.columns[len(self.dimensions) :]

    @property
    def preferred_column(self) -> str | None:
        """The campaign column, or ``None`` when that dimension is not selected.

        The MERGE uses this to choose which of a booking's sessions wins when
        the booking spans more than one. Without it the merge still collapses -
        it just falls back to comparing the configured column order.
        """
        if CAMPAIGN_FIELD not in self.fields:
            return None
        return self.columns[self.fields.index(CAMPAIGN_FIELD)]

    # ------------------------------------------------------------------ #
    # The second table
    # ------------------------------------------------------------------ #

    @property
    def extended_dimensions(self) -> tuple[str, ...]:
        return _split_csv(self.ga4_extended_dimensions, ())

    @property
    def extended_metrics(self) -> tuple[str, ...]:
        return _split_csv(self.ga4_extended_metrics, ())

    @property
    def extended_fields(self) -> tuple[str, ...]:
        return self.extended_dimensions + self.extended_metrics

    @property
    def extended_columns(self) -> tuple[str, ...]:
        """SQL columns for the extended fields, aligned with :attr:`extended_fields`."""
        mapping = self._raw_extended_column_map()
        try:
            return tuple(mapping[field] for field in self.extended_fields)
        except KeyError as exc:
            raise ConfigError(
                f"GA4_EXTENDED_COLUMN_MAP has no mapping for GA4 field {exc.args[0]!r}. "
                "Every entry in GA4_EXTENDED_DIMENSIONS and GA4_EXTENDED_METRICS needs a "
                "column name."
            ) from exc

    @property
    def extended_enabled(self) -> bool:
        """Whether a second table should be written at all."""
        return bool(self.extended_fields)

    @property
    def query_dimensions(self) -> tuple[str, ...]:
        return self.dimensions + self.extended_dimensions

    @property
    def query_metrics(self) -> tuple[str, ...]:
        return self.metrics + self.extended_metrics

    @property
    def query_columns(self) -> tuple[str, ...]:
        """SQL columns for **every** fetched field, aligned with the request order.

        GA4 returns values in request order, and the request puts every dimension
        before every metric. So the extended *dimensions* land ahead of the
        primary *metrics* - concatenating the two column tuples would misalign
        every value from there on. This is also the extended table's column list.
        """
        primary_dimensions = len(self.dimensions)
        extended_dimensions = len(self.extended_dimensions)
        return (
            self.columns[:primary_dimensions]
            + self.extended_columns[:extended_dimensions]
            + self.columns[primary_dimensions:]
            + self.extended_columns[extended_dimensions:]
        )

    @property
    def query_fields(self) -> tuple[str, ...]:
        return self.query_dimensions + self.query_metrics

    @property
    def query_metric_columns(self) -> tuple[str, ...]:
        """The extended table's metrics, which it sums across a collapsed booking."""
        return self.query_columns[len(self.query_dimensions) :]

    @property
    def query_preferred_column(self) -> str | None:
        fields = self.query_fields
        if CAMPAIGN_FIELD not in fields:
            return None
        return self.query_columns[fields.index(CAMPAIGN_FIELD)]

    @property
    def column_projection(self) -> tuple[int, ...]:
        """Positions of the primary table's columns within a fetched row.

        The primary sink is fed a projection of each fetched row through this,
        so one GA4 request can populate both tables.
        """
        query = self.query_columns
        return tuple(query.index(column) for column in self.columns)

    # ------------------------------------------------------------------ #
    # Splitting the fetch across GA4's request ceiling
    # ------------------------------------------------------------------ #

    @property
    def query_field_index(self) -> dict[str, int]:
        """Position of each fetched field in :attr:`query_columns`."""
        return {field: index for index, field in enumerate(self.query_fields)}

    @property
    def key_fields(self) -> tuple[str, ...]:
        """The GA4 fields whose columns are :attr:`key_columns`.

        Every request carries these. They are what the split requests are
        rejoined on, so a request without them returns rows that cannot be
        matched to any other request's - which is why they are not merely
        ordered first but repeated in each group.
        """
        inverse = {
            column: field for field, column in self._raw_column_map().items()
        }
        missing = [column for column in self.key_columns if column not in inverse]
        if missing:
            raise ConfigError(
                f"GA4_KEY_COLUMNS entry/entries {missing} have no GA4 field in "
                "GA4_COLUMN_MAP, so a multi-request fetch could not be rejoined."
            )
        return tuple(inverse[column] for column in self.key_columns)

    @property
    def non_key_budget(self) -> int:
        """How many non-key dimensions fit in one request beside the filter."""
        return (
            GA4_MAX_DIMENSIONS_PER_REQUEST
            - GA4_EVENT_FILTER_COST
            - len(self.key_fields)
        )

    @property
    def request_groups(self) -> tuple[tuple[str, ...], ...]:
        """The fetched dimensions split into requests GA4 will accept.

        GA4 takes at most nine dimensions per request *including* the
        ``eventName`` filter, and the original field set plus
        ``sessionDefaultChannelGroup`` sits exactly on that ceiling. So every
        attribute beyond it costs another request, and the requests have to be
        rejoined on the business key.

        The configured order is preserved and the key comes first, so the primary
        dimensions land in the first group and the extended ones follow. **When
        everything fits, the single group is the dimension list unchanged** - the
        pipeline then makes exactly one request, as it always has, and the
        one-request path stays byte-for-byte what it was.
        """
        dimensions = self.query_dimensions
        if not dimensions:
            return ((),)

        budget = self.non_key_budget
        if budget < 1:
            raise ConfigError(
                f"GA4_KEY_COLUMNS selects {len(self.key_fields)} column(s), which leaves "
                "no room for a dimension beside the eventName filter in a GA4 request."
            )

        key_fields = self.key_fields
        key_set = set(key_fields)
        rest = [field for field in dimensions if field not in key_set]
        if len(rest) <= budget:
            return (dimensions,)

        return tuple(
            key_fields + tuple(rest[start : start + budget])
            for start in range(0, len(rest), budget)
        )

    @property
    def request_count(self) -> int:
        """How many GA4 requests one partition costs."""
        return len(self.request_groups)

    @property
    def _container_defaults(self) -> dict[str, str]:
        return (
            SHARED_CONTAINERS
            if self.share_blob_containers_with_csharp
            else ISOLATED_CONTAINERS
        )

    @property
    def export_container_name(self) -> str:
        """Where exports go: the explicit name, else the flag's choice."""
        return (
            (self.ga4_export_blob_container_name or "").strip()
            or self._container_defaults["export"]
        )

    @property
    def failure_container_name(self) -> str:
        return (
            (self.failure_blob_container_name or "").strip()
            or self._container_defaults["failure"]
        )

    @property
    def checkpoint_container_name(self) -> str:
        return self.ga4_checkpoint_container_name or self.export_container_name

    @property
    def sql_enabled(self) -> bool:
        return self.ga4_enable_sql

    @property
    def resolved_sql_connection_string(self) -> str | None:
        """The ODBC connection string handed to :class:`SqlSink`.

        ``SQL_CONNECTION_STRING`` wins whenever it holds a non-blank value.
        Otherwise the string is assembled from ``SERVER``/``DATABASE`` plus
        either ``DB_USER``/``DB_PASSWORD`` or ``TRUSTED_CONNECTION``.

        ``None`` means SQL is not configured, which :meth:`validate_derived`
        reports as an error unless ``GA4_ENABLE_SQL`` is false.

        Blank counts as unset throughout, because an empty ``local.settings.json``
        entry must not read as "configured but empty".
        """
        explicit = (self.sql_connection_string or "").strip()
        if explicit:
            return explicit

        server = (self.server or "").strip()
        database = (self.database or "").strip()
        if not server or not database:
            return None

        return compose_connection_string(
            server=server,
            database=database,
            user=(self.db_user or "").strip() or None,
            password=self.db_password,
            trusted_connection=self.trusted_connection,
            encrypt=self.sql_encrypt,
            trust_server_certificate=self.sql_trust_server_certificate,
        )

    @property
    def sql_connection_string_source(self) -> str | None:
        """Where the effective connection string came from - for logging only."""
        if (self.sql_connection_string or "").strip():
            return "SQL_CONNECTION_STRING"
        if self.resolved_sql_connection_string:
            return "assembled from SERVER/DATABASE"
        return None

    @property
    def qualified_target_table(self) -> str:
        return f"{quote_identifier(self.sql_schema)}.{quote_identifier(self.sql_target_table)}"

    @property
    def qualified_staging_table(self) -> str:
        return f"{quote_identifier(self.sql_schema)}.{quote_identifier(self.sql_staging_table)}"

    @property
    def qualified_extended_target_table(self) -> str:
        return (
            f"{quote_identifier(self.sql_schema)}."
            f"{quote_identifier(self.sql_extended_target_table)}"
        )

    @property
    def qualified_extended_staging_table(self) -> str:
        return (
            f"{quote_identifier(self.sql_schema)}."
            f"{quote_identifier(self.sql_extended_staging_table)}"
        )

    def validate_derived(self) -> None:
        """Cross-field checks that a per-field validator cannot express."""
        problems: list[str] = []

        if self.ga4_enable_sql and not self.resolved_sql_connection_string:
            problems.append(
                "SQL_CONNECTION_STRING is required when GA4_ENABLE_SQL is true - "
                "or supply SERVER and DATABASE, plus either DB_USER and DB_PASSWORD "
                "or TRUSTED_CONNECTION=true, to have it assembled "
                "(set GA4_ENABLE_SQL=false to run blob-export-only)."
            )

        # The split variables are only in play when no explicit connection string
        # shadows them; otherwise they are inert and checking them is just noise.
        if self.ga4_enable_sql and not (self.sql_connection_string or "").strip():
            has_server = bool((self.server or "").strip())
            has_database = bool((self.database or "").strip())
            has_credentials = bool(
                (self.db_user or "").strip() or (self.db_password or "").strip()
            )

            if has_server and has_database:
                if self.trusted_connection and has_credentials:
                    problems.append(
                        "TRUSTED_CONNECTION is enabled alongside DB_USER/DB_PASSWORD. "
                        "Those are two different authentication modes - keep one. "
                        "Remove TRUSTED_CONNECTION to authenticate with the SQL login."
                    )
                elif not self.trusted_connection:
                    # Reported per variable so the message names what is actually
                    # missing, rather than repeating the whole rule. Without this
                    # the string would carry a blank UID/PWD and fail at connect
                    # time as an opaque "login failed for user ''".
                    if not (self.db_user or "").strip():
                        problems.append(
                            "DB_USER is required when SERVER and DATABASE are supplied "
                            "without TRUSTED_CONNECTION=true."
                        )
                    if not (self.db_password or "").strip():
                        problems.append(
                            "DB_PASSWORD is required when SERVER and DATABASE are supplied "
                            "without TRUSTED_CONNECTION=true."
                        )

        if self.ga4_enable_blob_export and not (self.blob_storage_connection_string or "").strip():
            problems.append(
                "BLOB_STORAGE_CONNECTION_STRING is required when GA4_ENABLE_BLOB_EXPORT is true."
            )

        # pydantic only catches a *missing* variable. An empty string satisfies
        # `str`, so an .env with the keys present but unfilled would load cleanly
        # and then fail somewhere in GA4 or blob storage with a message that
        # names nothing useful. Reporting blanks here makes "present but empty"
        # read exactly like "absent", which is what a half-filled .env needs.
        for label, value in (
            ("GA4_PROPERTY_ID", self.ga4_property_id),
            ("GA4_SERVICE_ACCOUNT_JSON_FILE_NAME", self.ga4_service_account_json_file_name),
            ("SECRETS_BLOB_CONTAINER_NAME", self.secrets_blob_container_name),
        ):
            if not (value or "").strip():
                problems.append(
                    f"{label} is empty. Set it in .env for local runs, or in the "
                    "Function App's application settings when deployed."
                )
        if not self.fields:
            problems.append("GA4_DIMENSIONS and GA4_METRICS are both empty - nothing to pull.")

        # Raises ConfigError with a specific message on failure.
        try:
            columns = self.columns
            key_columns = self.key_columns
        except ConfigError as exc:
            problems.append(str(exc))
            columns, key_columns = (), ()

        if columns:
            if not key_columns:
                problems.append("GA4_KEY_COLUMNS is empty; the MERGE needs a business key.")
            for column in key_columns:
                if column not in columns:
                    problems.append(
                        f"GA4_KEY_COLUMNS entry {column!r} is not one of the selected "
                        f"columns {list(columns)}."
                    )
            duplicates = {c for c in columns if list(columns).count(c) > 1}
            if duplicates:
                problems.append(
                    f"GA4_COLUMN_MAP maps two different GA4 fields onto the same column(s): "
                    f"{sorted(duplicates)}."
                )
            for column in columns:
                if not _IDENT_RE.match(column):
                    problems.append(
                        f"Column name {column!r} is not a valid SQL identifier. "
                        "It arrives via GA4_COLUMN_MAP, so check that value."
                    )

        for name in (self.sql_target_table, self.sql_staging_table, self.sql_schema):
            if not _IDENT_RE.match(name):
                problems.append(f"{name!r} is not a valid SQL identifier.")

        if self.sql_target_table == self.sql_staging_table:
            problems.append("SQL_TARGET_TABLE and SQL_STAGING_TABLE must differ.")

        self._validate_extended(problems)
        self._validate_request_groups(problems)

        if problems:
            raise ConfigError(
                "Invalid configuration:\n" + "\n".join(f"  - {p}" for p in problems)
            )

    def _validate_extended(self, problems: list[str]) -> None:
        """Checks for the optional second table.

        Separate from :meth:`validate_derived` because it is self-contained, and
        because a deployment that never sets ``GA4_EXTENDED_*`` should pay nothing
        for it: every check past the table names is skipped when no extended field
        is configured.
        """
        for name in (self.sql_extended_target_table, self.sql_extended_staging_table):
            if not _IDENT_RE.match(name):
                problems.append(f"{name!r} is not a valid SQL identifier.")

        if self.sql_extended_target_table == self.sql_extended_staging_table:
            problems.append(
                "SQL_EXTENDED_TARGET_TABLE and SQL_EXTENDED_STAGING_TABLE must differ."
            )

        if not self.extended_enabled:
            return

        # Both tables are written from the same fetched rows. Sharing a table
        # would have two sinks MERGE two different column sets into one target.
        if self.sql_extended_target_table == self.sql_target_table:
            problems.append(
                "SQL_EXTENDED_TARGET_TABLE must differ from SQL_TARGET_TABLE; one run "
                "would otherwise merge two column sets into the same table."
            )
        if self.sql_extended_staging_table == self.sql_staging_table:
            problems.append(
                "SQL_EXTENDED_STAGING_TABLE must differ from SQL_STAGING_TABLE; the two "
                "loads would stage into one table under a shared RunId."
            )

        try:
            fields = self.fields
            columns = self.columns
            extended_fields = self.extended_fields
            extended_columns = self.extended_columns
            query_columns = self.query_columns
        except ConfigError as exc:
            problems.append(str(exc))
            return

        repeated = sorted(set(extended_fields) & set(fields))
        if repeated:
            problems.append(
                f"GA4_EXTENDED_DIMENSIONS/GA4_EXTENDED_METRICS repeat field(s) {repeated} "
                "that are already selected. The extended table carries the primary "
                "fields too, so listing them again would request them twice."
            )

        collisions = sorted(set(extended_columns) & set(columns))
        if collisions:
            problems.append(
                f"GA4_EXTENDED_COLUMN_MAP maps onto column(s) {collisions} that "
                "GA4_COLUMN_MAP already uses. The two tables would disagree about what "
                "those columns hold."
            )

        duplicates = {c for c in extended_columns if list(extended_columns).count(c) > 1}
        if duplicates:
            problems.append(
                "GA4_EXTENDED_COLUMN_MAP maps two different GA4 fields onto the same "
                f"column(s): {sorted(duplicates)}."
            )

        for column in extended_columns:
            if not _IDENT_RE.match(column):
                problems.append(
                    f"Column name {column!r} is not a valid SQL identifier. It arrives "
                    "via GA4_EXTENDED_COLUMN_MAP, so check that value."
                )

        # The extended table reuses GA4_KEY_COLUMNS - the same grain, a wider row -
        # so every key column has to exist in the wider column list.
        for column in self.key_columns:
            if column not in query_columns:
                problems.append(
                    f"GA4_KEY_COLUMNS entry {column!r} is not one of the extended table's "
                    f"columns {list(query_columns)}."
                )

    def _validate_request_groups(self, problems: list[str]) -> None:
        """Checks for the split fetch, and for GA4's two hard request ceilings.

        Worth having even though :attr:`request_groups` chunks the dimensions
        itself: the arithmetic is the kind that breaks quietly. A key column
        mapped to a metric, or a key added that the budget does not account for,
        would produce a request GA4 rejects - and it would be rejected at run
        time, against live data, naming nothing useful.
        """
        try:
            key_fields = self.key_fields
            groups = self.request_groups
        except ConfigError as exc:
            problems.append(str(exc))
            return

        for field in key_fields:
            if field not in self.dimensions:
                problems.append(
                    f"GA4_KEY_COLUMNS resolves to GA4 field {field!r}, which is a "
                    "metric. A business key has to be a dimension - GA4 cannot group "
                    "a report by a metric."
                )

        # Belt and braces: request_groups should make this unreachable, which is
        # exactly why a future edit that breaks it should say so here rather than
        # at the GA4 boundary.
        for index, group in enumerate(groups):
            width = len(group) + GA4_EVENT_FILTER_COST
            if width > GA4_MAX_DIMENSIONS_PER_REQUEST:
                problems.append(
                    f"request {index + 1} asks for {width} dimensions including the "
                    f"eventName filter; GA4 allows {GA4_MAX_DIMENSIONS_PER_REQUEST}."
                )
            if self.key_fields and not set(key_fields) <= set(group):
                problems.append(
                    f"request {index + 1} does not carry the business key "
                    f"{list(key_fields)}; its rows could not be rejoined."
                )

        if len(self.query_metrics) > GA4_MAX_METRICS_PER_REQUEST:
            problems.append(
                f"{len(self.query_metrics)} metrics are configured; GA4 allows "
                f"{GA4_MAX_METRICS_PER_REQUEST} per request."
            )

    def resolve_window(
        self, start: str | date | None = None, end: str | date | None = None
    ) -> tuple[date, date]:
        """Resolve the inclusive ``(start, end)`` window to pull.

        Precedence for each bound: explicit argument, then ``START_DATE`` /
        ``END_DATE``, then a default derived from ``GA4_LOOKBACK_DAYS``.

        The C# default is worth calling out, because it was wrong: it set
        ``start = end = UtcNow.AddDays(-2)``, pulling a *single day* two days
        back, and read ``START_DATE`` into a field it then never consulted. Here
        the default window is ``[today - lookback, yesterday]``, and the shipped
        lookback of 1 makes that **yesterday only (T-1)** - the day the cron is
        meant to load. Raise ``GA4_LOOKBACK_DAYS`` to re-fetch a trailing range
        and let the MERGE absorb the overlap.
        """
        explicit_start = start if isinstance(start, date) else _parse_date(start, "startDate")
        explicit_end = end if isinstance(end, date) else _parse_date(end, "endDate")

        today = datetime.now(timezone.utc).date()
        resolved_end = (
            explicit_end
            or _parse_date(self.end_date, "END_DATE")
            or (today - timedelta(days=1))
        )
        resolved_start = (
            explicit_start
            or _parse_date(self.start_date, "START_DATE")
            or (resolved_end - timedelta(days=max(self.ga4_lookback_days, 1) - 1))
        )

        if resolved_start > resolved_end:
            raise WindowError(
                f"startDate ({resolved_start.isoformat()}) is after "
                f"endDate ({resolved_end.isoformat()})."
            )
        return resolved_start, resolved_end

    def redacted_summary(self) -> dict[str, Any]:
        """Config snapshot safe to log - booleans and non-secret values only."""
        return {
            "ga4_property_id": self.ga4_property_id,
            "service_account_source": "inline"
            if self.ga4_service_account_json
            else f"blob:{self.secrets_blob_container_name}/{self.ga4_service_account_json_file_name}",
            "sql_enabled": self.ga4_enable_sql,
            "sql_target_table": self.qualified_target_table,
            "sql_staging_table": self.qualified_staging_table,
            # Logged only when it is actually written to, so a single-table
            # deployment's summary reads exactly as it did before.
            "sql_extended_target_table": (
                self.qualified_extended_target_table if self.extended_enabled else None
            ),
            "blob_export_enabled": self.ga4_enable_blob_export,
            # The resolved names, so a run log always shows where data actually
            # went - the flag below is otherwise an implicit rename.
            "export_container": self.export_container_name,
            "failure_container": self.failure_container_name,
            "checkpoint_container": self.checkpoint_container_name,
            "share_blob_containers_with_csharp": self.share_blob_containers_with_csharp,
            "checkpoint_enabled": self.ga4_checkpoint_enabled,
            "batch_size": self.ga4_batch_size,
            "page_size": self.ga4_page_size,
            "partition_days": self.ga4_partition_days,
            "max_concurrency": self.ga4_max_concurrency,
            "lookback_days": self.ga4_lookback_days,
            "event_filter": self.ga4_event_filter,
            "columns": list(self.columns),
            "key_columns": list(self.key_columns),
            # 1 while the field set fits in a single request; more once GA4's
            # 9-dimension ceiling forces the fetch to be split and rejoined.
            "ga4_requests_per_partition": self.request_count,
            # Presence flags, never the values.
            "sql_connection_string_present": bool(self.resolved_sql_connection_string),
            "sql_connection_string_source": self.sql_connection_string_source,
            "blob_connection_string_present": bool(
                (self.blob_storage_connection_string or "").strip()
            ),
        }


def _format_validation_error(exc: ValidationError) -> str:
    lines: list[str] = []
    for error in exc.errors():
        field = ".".join(str(part) for part in error["loc"]) or "<root>"
        lines.append(f"  - {field.upper()}: {error['msg']}")
    try:
        columns = exc.errors()
    except Exception:  # pragma: no cover - defensive
        columns = []
    if not lines and columns:
        lines.append(f"  - {exc}")
    return "Invalid configuration:\n" + "\n".join(lines)


def load_settings(**overrides: Any) -> Settings:
    """Build validated :class:`Settings`, or raise :class:`ConfigError`.

    Reports every bad setting in one message rather than failing on the first,
    so a misconfigured deployment can be fixed in a single pass.
    """
    try:
        settings = Settings(**overrides)
    except ValidationError as exc:
        raise ConfigError(_format_validation_error(exc)) from exc
    settings.validate_derived()
    return settings
