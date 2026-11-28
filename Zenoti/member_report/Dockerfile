# Railway root directory: Zenoti. Dockerfile path: member_report/Dockerfile.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 TZ=Etc/UTC
WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl libatomic1 tzdata unixodbc && \
    curl -fsSLo /tmp/microsoft-prod.deb https://packages.microsoft.com/config/debian/12/packages-microsoft-prod.deb && \
    dpkg -i /tmp/microsoft-prod.deb && \
    rm /tmp/microsoft-prod.deb && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 && \
    rm -rf /var/lib/apt/lists/*

COPY member_report/requirements.txt ./member_report/
RUN python -m pip install --no-cache-dir -r member_report/requirements.txt && \
    python -m playwright install --with-deps chromium && \
    rm -rf /var/lib/apt/lists/*

COPY db_helper.py ./
COPY guest_form_retrieve/_shared.py ./guest_form_retrieve/
COPY PO_Transfer/service_log.py PO_Transfer/gdrive_helper.py ./PO_Transfer/
COPY zconnect/login_headers.py ./zconnect/
COPY member_report/*.py ./member_report/

CMD ["python", "-u", "member_report/run_member_reports.py"]
