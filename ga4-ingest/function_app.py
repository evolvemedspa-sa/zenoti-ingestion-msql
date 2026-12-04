"""Azure Functions entry points (Python v2 programming model).

The trigger contract is deliberately identical to the C# app it replaces:

* the timer fires daily at 09:30 UTC (15:00 IST), same NCRONTAB expression;
* the HTTP trigger accepts the same ``startDate`` / ``endDate`` inputs, from
  either the query string or a JSON body, behind the same function-key auth.

What differs is the response. The C# handler called ``FetchGA4Data`` - which
returned ``void`` and caught every exception internally - and then unconditionally
returned ``200 OK``. A caller could not tell a successful million-row load from a
total authentication failure. Here the HTTP status reflects the outcome:
200 all good, 207 partial, 502 nothing loaded, 400 for a bad window.

Settings are re-read on each invocation rather than cached at import, so a slot
swap or a settings change takes effect without waiting for a cold start. The C#
code did this for the SQL connection string specifically; doing it for everything
is simpler and no more expensive.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

import azure.functions as func

from ga4_ingest import ConfigError, WindowError, load_settings, run_pipeline

logger = logging.getLogger(__name__)

app = func.FunctionApp()


def _configure_telemetry() -> None:
    """Wire up Application Insights when a connection string is present.

    The C# project configured Application Insights in Azure but left the worker
    packages commented out in the csproj, so request and dependency telemetry was
    never actually emitted. Failing to initialise here degrades to plain logging
    rather than taking the app down.
    """
    if not os.environ.get("APPLICATIONINSIGHTS_CONNECTION_STRING", "").strip():
        logger.info("APPLICATIONINSIGHTS_CONNECTION_STRING not set; telemetry disabled")
        return
    try:
        from azure.monitor.opentelemetry import configure_azure_monitor

        configure_azure_monitor(logger_name="ga4_ingest")
        logger.info("Application Insights telemetry enabled")
    except Exception as exc:  # noqa: BLE001 - observability must not break ingestion
        logger.warning("could not enable Application Insights telemetry: %s", exc)


_configure_telemetry()


@app.timer_trigger(
    schedule="0 30 9 * * *",  # NCRONTAB: 09:30 UTC = 15:00 IST, daily
    arg_name="timer",
    run_on_startup=False,
    use_monitor=False,
)
def ga4_transaction_complete_timer(timer: func.TimerRequest) -> None:
    """Scheduled pull over the default lookback window."""
    if timer.past_due:
        logger.warning("timer is past due; running anyway")

    try:
        settings = load_settings()
    except ConfigError as exc:
        # Nothing to run against. Log loudly; the timer will try again tomorrow.
        logger.error("configuration invalid, skipping scheduled run:\n%s", exc)
        return

    try:
        result = run_pipeline(settings)
    except WindowError as exc:
        logger.error("invalid window for scheduled run: %s", exc)
        return

    if result.succeeded:
        logger.info("scheduled run %s succeeded: %s", result.run_id, result.to_dict())
        return

    # Raise so the invocation is recorded as failed and the platform's alerting
    # can see it. The C# version could not do this: it swallowed the failure, so
    # a broken nightly load looked healthy in the function logs indefinitely.
    raise RuntimeError(
        f"scheduled run {result.run_id} did not fully succeed: "
        f"{result.partitions_failed} partition(s) failed, "
        f"{len(result.errors)} error(s). First: {result.errors[:1]}"
    )


def _looks_like_date(value: str) -> bool:
    from datetime import date

    try:
        date.fromisoformat(value.strip())
        return True
    except ValueError:
        return False


def _extract_window(req: func.HttpRequest) -> tuple[str | None, str | None, str | None]:
    """Read start/end from the query string, falling back to a JSON body.

    Returns ``(start, end, error)``. Invalid dates are reported rather than
    silently dropped: the C# handler called ``DateTime.TryParse`` and, on failure,
    set the value to ``null``, which quietly widened the pull to the default
    window - so a typo in a date meant you loaded the wrong data and still got a 200.
    """
    start = req.params.get("startDate")
    end = req.params.get("endDate")

    if not start or not end:
        try:
            body = req.get_body()
            if body:
                payload: Any = json.loads(body)
                if isinstance(payload, dict):
                    start = start or payload.get("startDate")
                    end = end or payload.get("endDate")
        except (ValueError, UnicodeDecodeError) as exc:
            return start, end, f"request body is not valid JSON: {exc}"

    for label, value in (("startDate", start), ("endDate", end)):
        if value is not None and not _looks_like_date(str(value)):
            return start, end, f"{label} must be a date in YYYY-MM-DD form, got {value!r}"

    return (str(start) if start else None), (str(end) if end else None), None


@app.route(route="ga4/ondemand", methods=["GET", "POST"], auth_level=func.AuthLevel.FUNCTION)
def ga4_transaction_complete_ondemand(req: func.HttpRequest) -> func.HttpResponse:
    """On-demand pull over an explicit or default window."""
    correlation_id = (
        req.headers.get("traceparent")
        or req.headers.get("x-ms-request-id")
        or req.headers.get("x-correlation-id")
    )
    logger.info("on-demand request received correlation_id=%s", correlation_id or "<none>")

    start, end, error = _extract_window(req)
    if error is not None:
        return _json_response(400, {"status": "badRequest", "error": error})

    try:
        settings = load_settings()
    except ConfigError as exc:
        logger.error("configuration invalid for on-demand run:\n%s", exc)
        return _json_response(502, {"status": "misconfigured", "error": str(exc)})

    try:
        result = run_pipeline(settings, start=start, end=end)
    except WindowError as exc:
        return _json_response(400, {"status": "badRequest", "error": str(exc)})

    payload = result.to_dict()
    payload["correlationId"] = correlation_id
    logger.info(
        "on-demand run %s finished with status=%s (correlation_id=%s)",
        result.run_id,
        payload["status"],
        correlation_id or "<none>",
    )
    return _json_response(result.http_status, payload)


def _json_response(status_code: int, payload: dict[str, Any]) -> func.HttpResponse:
    return func.HttpResponse(
        json.dumps(payload, indent=2),
        status_code=status_code,
        mimetype="application/json",
    )
