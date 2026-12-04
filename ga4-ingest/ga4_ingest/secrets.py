"""Credential loading for the GA4 service account.

The service-account JSON is downloaded from blob storage at runtime rather than
being read from disk or committed. That was the one unambiguously good property
of the C# implementation, and it is preserved here.
"""

from __future__ import annotations

import json
import logging
import os
from functools import lru_cache
from typing import Any

logger = logging.getLogger(__name__)

ANALYTICS_READONLY_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"


class CredentialError(RuntimeError):
    """The GA4 service-account credential could not be loaded."""


def _service_account_info_from_env() -> dict[str, Any] | None:
    """Fallback: read the JSON straight from an env var, if provided.

    Useful for hosts that cannot reach blob storage, and for local testing. The
    variable holds the JSON document itself, not a path.
    """
    raw = os.environ.get("GA4_SERVICE_ACCOUNT_JSON")
    if not raw or not raw.strip():
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise CredentialError(f"GA4_SERVICE_ACCOUNT_JSON is not valid JSON: {exc}") from exc


@lru_cache(maxsize=1)
def load_service_account_credentials() -> Any:
    """Return scoped Google credentials for the Analytics Data API.

    Prefers an inline ``GA4_SERVICE_ACCOUNT_JSON`` when set, otherwise downloads
    ``GA4_SERVICE_ACCOUNT_JSON_FILE_NAME`` from ``SECRETS_BLOB_CONTAINER_NAME``.

    Cached because one run builds a client per partition and per request group;
    without this every partition re-downloads the same secret and logs it again.
    """
    from google.oauth2 import service_account

    from .config import load_settings
    from .blob_sink import download_secret_text

    settings = load_settings()
    info = _service_account_info_from_env()
    if info is None:
        logger.debug(
            "downloading GA4 service account from blob %s/%s",
            settings.secrets_blob_container_name,
            settings.ga4_service_account_json_file_name,
        )
        raw = download_secret_text(
            connection_string=settings.blob_storage_connection_string,
            container=settings.secrets_blob_container_name,
            blob_name=settings.ga4_service_account_json_file_name,
        )
        try:
            info = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CredentialError(
                "The blob at "
                f"{settings.secrets_blob_container_name}/"
                f"{settings.ga4_service_account_json_file_name} is not valid JSON: {exc}"
            ) from exc

    for required in ("client_email", "private_key"):
        if required not in info:
            raise CredentialError(
                f"Service-account JSON is missing {required!r}. "
                "Confirm the blob holds a Google service-account key."
            )

    return service_account.Credentials.from_service_account_info(
        info, scopes=[ANALYTICS_READONLY_SCOPE]
    )
