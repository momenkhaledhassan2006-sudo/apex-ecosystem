from __future__ import annotations

import sys
import tempfile
import traceback
from pathlib import Path

from opentelemetry import trace

REPO_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO_ROOT / "services" / "core-ingest"))

from apex_telemetry import configure_otlp_tracing  # noqa: E402
from ingest import MalformedRowError, load_ticks  # noqa: E402


def run_failure_injection() -> None:
    print("Setting up telemetry...")
    configure_otlp_tracing("core-ingest-failure-test")

    bad_data = (
        "34200.000000,1,12345,100,500000,1\n"
        "34200.100000,1,12346,100,NOT_A_NUMBER,1\n"
    )

    with tempfile.TemporaryDirectory() as tmp_dir:
        test_file = Path(tmp_dir) / "FAIL_2026-08-09_message_1.csv"
        test_file.write_text(bad_data, encoding="utf-8")
        print(f"Created temporary corrupted test file: {test_file.name}")

        try:
            print("Running strict ingestion (expecting MalformedRowError)...")
            load_ticks(test_file, symbol="FAIL", date_str="2026-08-09", strict=True)
        except MalformedRowError as exc:
            print(f"\nSuccessfully caught expected error: {exc}")
        except Exception as exc:
            print(f"\nCaught unexpected error: {exc}")
            traceback.print_exc()
        finally:
            print("Flushing traces to Phoenix...")
            trace.get_tracer_provider().force_flush()
            print("Done. Check http://localhost:6006 for the captured error span.")


if __name__ == "__main__":
    run_failure_injection()
