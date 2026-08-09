FROM python:3.12-slim

WORKDIR /app

# 1. Copy and install shared contracts package
COPY packages/apex_contracts /app/packages/apex_contracts
RUN pip install --no-cache-dir -e /app/packages/apex_contracts

# 2. Copy service requirements and install dependencies
COPY services/core-ingest/requirements.txt /app/services/core-ingest/
RUN pip install --no-cache-dir -r /app/services/core-ingest/requirements.txt

# 3. Copy core-ingest service code
COPY services/core-ingest/ /app/services/core-ingest/

WORKDIR /app/services/core-ingest

# Default test check
CMD ["python3", "-m", "pytest", "test_ingest.py", "-v"]