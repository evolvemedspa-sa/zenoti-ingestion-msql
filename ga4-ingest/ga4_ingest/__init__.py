"""GA4 Transaction Complete ingestion.

A Python port of the C# ``PBIIntegrations`` Azure Functions app: pull "Transaction
Complete" events from Google Analytics 4 and load them into Azure SQL, with a CSV
export to Blob Storage.

The package is deliberately host-agnostic - nothing here imports
``azure.functions`` - so the same pipeline backs the timer trigger, the HTTP
trigger, the CLI, and the test suite.

Typical use::

    from ga4_ingest import load_settings, run_pipeline

    result = run_pipeline(load_settings(), start="2025-01-01", end="2025-01-31")
    if not result.succeeded:
        ...
"""

from .config import ConfigError, Settings, WindowError, load_settings
from .models import Batch, RunResult
from .pipeline import run_pipeline
from .partitions import Partition, split_window

__version__ = "1.0.0"

__all__ = [
    "Batch",
    "ConfigError",
    "Partition",
    "RunResult",
    "Settings",
    "WindowError",
    "load_settings",
    "run_pipeline",
    "split_window",
    "__version__",
]
