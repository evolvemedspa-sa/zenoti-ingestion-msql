"""Pure value transformations - no I/O, no configuration.

CSV rendering lives here rather than being hand-rolled per call site. In the C#
original the export path and the failure path had separate escapes, and the
failure path did not escape at all: it built rows with a bare
``string.Join(",", ...)``, so a single comma inside a campaign name silently
shifted every subsequent column by one in exactly the file you reach for when
diagnosing a bad load.

Delegating to :mod:`csv` removes the class of bug entirely - it handles commas,
embedded quotes, CR/LF, and the quote-doubling rule correctly.
"""

from __future__ import annotations

import csv
import io
from datetime import datetime
from typing import Iterable, Sequence

from .models import Row, Scalar

# GA4 dimensions the API returns as a bare ``yyyyMMdd`` string rather than an ISO
# date. Named here so the renderer does not have to hardcode the single dimension
# called "date" - adding firstSessionDate to a report should not quietly land an
# eight-digit string in a DATE column.
GA4_DATE_DIMENSIONS = frozenset({"date", "firstSessionDate"})


def normalise_ga4_date(value: Scalar) -> Scalar:
    """Convert GA4's ``yyyyMMdd`` date dimension to ISO ``yyyy-MM-dd``.

    GA4 returns the ``date`` dimension as ``20250131``; the warehouse column is a
    ``DATE``. Anything that is not a bare 8-digit date is passed through
    untouched, so an unexpected format surfaces as-is rather than being coerced
    into a wrong value. ``None`` is preserved so it lands as SQL NULL rather than
    the literal string ``"None"``.
    """
    if value is None:
        return None
    text = str(value).strip()
    if len(text) != 8 or not text.isdigit():
        return text
    try:
        return datetime.strptime(text, "%Y%m%d").date().isoformat()
    except ValueError:
        return text


def coerce_metric_value(value: Scalar) -> Scalar:
    """Cast a GA4 metric value from the string the API returns to a real number.

    Tries ``int`` first (``eventCount`` is a whole number), then ``float`` for
    metrics such as ``averageSessionDuration``, and finally hands back the
    original string. Returning the raw text rather than ``None`` on failure is
    deliberate: an unexpected value should be visible in the warehouse as
    something odd, not silently vanish into a NULL.
    """
    if value is None:
        return None
    text = str(value).strip()
    if text == "":
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return text


def csv_cell(value: Scalar) -> str:
    """Render one cell. ``None`` becomes empty, not the string ``"None"``."""
    if value is None:
        return ""
    return str(value)


def build_csv(columns: Sequence[str], rows: Iterable[Row]) -> str:
    """Render a complete CSV document, header included."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(list(columns))
    for row in rows:
        writer.writerow([csv_cell(value) for value in row])
    return buffer.getvalue()


def to_csv_row(values: Sequence[Scalar]) -> str:
    """Render a single CSV record, newline-terminated.

    Used by the streaming writer so that the export path and the failure path
    are guaranteed to escape identically.
    """
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerow([csv_cell(v) for v in values])
    return buffer.getvalue()
