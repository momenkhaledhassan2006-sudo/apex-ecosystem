FROM python:3.12-slim

WORKDIR /app

# 1. Copy and install shared contracts and telemetry packages
COPY packages/apex_contracts /app/packages/apex_contracts
COPY packages/apex_telemetry /app/packages/apex_telemetry
RUN pip install --no-cache-dir -e /app/packages/apex_contracts -e /app/packages/apex_telemetry

# 2. Copy service requirements and install dependencies
COPY services/core-ingest/requirements.txt /app/services/core-ingest/
RUN pip install --no-cache-dir -r /app/services/core-ingest/requirements.txt

# 3. Copy core-ingest service code
COPY services/core-ingest/ /app/services/core-ingest/

WORKDIR /app/services/core-ingest

# Run full core-ingest unit test suite by default
CMD ["python3", "-m", "pytest", "-v"]
