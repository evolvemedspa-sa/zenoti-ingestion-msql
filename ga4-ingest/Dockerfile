# GA4 -> SQL ingestion, Railway cron image.
#
# Railway: Root Directory blank (repository root), Dockerfile path
# "ga4-ingest/Dockerfile", Start Command "python -m ga4_ingest" (or leave blank),
# Cron "30 9 * * *" UTC. Same pattern as the other services in this repo.
#
# Local build from the repository root:
#   docker build -f ga4-ingest/Dockerfile -t ga4-ingest .
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=Etc/UTC

# pyodbc needs the Microsoft ODBC Driver 18, which Debian does not ship.
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl gnupg2 unixodbc && \
    curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg && \
    echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY ga4-ingest/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Only the runtime package. Tests, SQL DDL and the local .env are excluded by
# the repository-root .dockerignore; DDL is applied to the database separately,
# before the first run. The operator scripts (check_ga4_metadata.py,
# load_csv_to_sql.py) are deliberately not copied: the cron only runs
# `python -m ga4_ingest`.
COPY ga4-ingest/ga4_ingest ./ga4_ingest

RUN useradd --create-home --uid 10001 app && chown -R app:app /app
USER app

CMD ["python", "-m", "ga4_ingest"]
