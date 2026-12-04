"""Capture a run's log and upload it to Google Drive.

Same convention as the Zenoti services (``Zenoti/service_log.py``): a timestamped
plain-text file, uploaded to ``GDRIVE_PARENT_FOLDER``, best-effort so a Drive
failure never fails an otherwise successful load.

The difference is where output comes from. Those scripts report with ``print``,
so a tee on stdout catches everything. This app logs through ``logging``, so both
paths are captured: a ``FileHandler`` on the root logger for log records, and a
tee on stdout for the CLI summary.

    path = run_log.start("ga4_ingest")
    try:
        ...the run...
    finally:
        run_log.finish(path)

Credentials follow the Zenoti helpers exactly: ``GDRIVE_CREDENTIALS_JSON`` or
``GDRIVE_CREDENTIALS_FILE``, with the ``GOOGLE_TOKEN_JSON`` fallback that
``gdrive_helper`` applies when a service account has no Drive quota.
"""

from __future__ import annotations

import logging
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path


class _Tee:
    """sys.stdout that writes to the real stream and to the log file."""

    def __init__(self, stream, handle) -> None:
        self._stream = stream
        self._handle = handle

    def write(self, data):
        written = self._stream.write(data)
        self._handle.write(data)
        return written

    def flush(self) -> None:
        self._stream.flush()
        self._handle.flush()

    def __getattr__(self, name):
        return getattr(self._stream, name)


class _State:
    handle = None
    handler: logging.Handler | None = None
    original_stdout = None


_state = _State()


def configured() -> bool:
    """True when Drive is set up: a folder plus some usable credential.

    ``GDRIVE_CREDENTIALS_FILE`` is checked as *set*, not with the helper's
    ``service_account.json`` default — otherwise an unset variable would read as
    configured and the upload would fail looking for a file that is not there.
    """
    return bool(
        os.getenv("GDRIVE_PARENT_FOLDER")
        and (
            os.getenv("GDRIVE_CREDENTIALS_JSON")
            or os.getenv("GDRIVE_CREDENTIALS_FILE")
            or os.getenv("GOOGLE_TOKEN_JSON")
        )
    )


def start(prefix: str = "ga4_ingest") -> Path | None:
    """Begin capturing output. Returns the log path, or None if already started.

    ``LOG_DIR`` overrides the folder; the default is the temp directory, because
    this file exists to be uploaded, not to be kept.
    """
    if _state.handle is not None:
        return None

    folder = os.getenv("LOG_DIR") or tempfile.gettempdir()
    os.makedirs(folder, exist_ok=True)
    path = Path(folder) / f"{prefix}_{datetime.now():%Y%m%d_%H%M%S}.txt"

    handle = open(path, "w", encoding="utf-8")
    handler = logging.StreamHandler(handle)
    # Same plain wording as the console line the file is duplicating.
    handler.setFormatter(logging.Formatter("%(message)s"))
    logging.getLogger().addHandler(handler)

    _state.handle = handle
    _state.handler = handler
    _state.original_stdout = sys.stdout
    sys.stdout = _Tee(sys.stdout, handle)
    return path


def finish(path: Path | None) -> str | None:
    """Stop capturing and upload the log. Never raises.

    Upload happens from the caller's ``finally`` block, so a failed run still
    produces its log — that is the one worth having.
    """
    if _state.handle is None:
        return None

    try:
        sys.stdout.flush()
        logging.getLogger().removeHandler(_state.handler)
        _state.handler.flush()
        _state.handler.close()
        sys.stdout = _state.original_stdout
        _state.handle.close()
    except Exception as exc:  # noqa: BLE001 - logging must not fail the run
        print(f"Could not finish the log file: {exc}", file=sys.stderr)
    finally:
        _state.handle = None
        _state.handler = None
        _state.original_stdout = None

    if path is None:
        return None
    if not configured():
        print(f"Google Drive log upload not configured; log kept at {path}")
        return None

    try:
        from .gdrive_helper import _upload_via_oauth, upload_file_to_gdrive

        folder = os.getenv("GDRIVE_PARENT_FOLDER")
        credentials_json = os.getenv("GDRIVE_CREDENTIALS_JSON")
        credentials_file = os.getenv("GDRIVE_CREDENTIALS_FILE")

        if credentials_json or credentials_file:
            upload_file_to_gdrive(
                str(path),
                folder,
                credentials_json=credentials_json,
                credentials_file=credentials_file,
            )
        elif not _upload_via_oauth(str(path), folder):
            raise RuntimeError("GOOGLE_TOKEN_JSON is not set or the OAuth upload failed")

        print(f"Log uploaded: {path.name}")
        return str(path)
    except Exception as exc:  # noqa: BLE001 - best-effort by design
        print(f"Log upload failed: {exc}")
        return None


def _demo() -> None:
    """The tee and the logger handler are the parts that could silently stop
    logging. Pin both without Drive configured."""
    saved = {
        name: os.environ.get(name)
        for name in (
            "GDRIVE_PARENT_FOLDER",
            "GDRIVE_CREDENTIALS_JSON",
            "GDRIVE_CREDENTIALS_FILE",
            "GOOGLE_TOKEN_JSON",
            "LOG_DIR",
        )
    }
    for name in saved:
        os.environ.pop(name, None)

    path = start("ga4_ingest_selftest")
    assert path is not None
    try:
        print("printed line")
        logging.getLogger("demo").warning("logged line")
    finally:
        finish(path)

    try:
        text = Path(path).read_text(encoding="utf-8")
        assert "printed line" in text, text
        assert "logged line" in text, text
    finally:
        Path(path).unlink()

    for name, value in saved.items():
        if value is not None:
            os.environ[name] = value

    print("run_log self-check OK")


if __name__ == "__main__":  # pragma: no cover
    _demo()
