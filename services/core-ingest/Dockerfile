FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest.py test_ingest.py ./
COPY data/ ./data/

# Run the test suite by default so `docker run` doubles as a CI-style check;
# override the command to run ingest.py directly against a different file.
CMD ["python3", "-m", "pytest", "test_ingest.py", "-v"]
