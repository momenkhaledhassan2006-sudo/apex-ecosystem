"""Standalone OTLP smoke test for sending @traced spans to Arize Phoenix.

Moved out of test_*.py naming so pytest discovery does not execute module-level
OTLP provider registration during offline unit test runs.
"""

from __future__ import annotations

import time

from opentelemetry import trace

from apex_telemetry import configure_otlp_tracing, traced


@traced
def dummy_processing_task(x: int) -> int:
    print(f"Crunching number: {x}...")
    time.sleep(0.1)
    if x == 13:
        raise ValueError("Unlucky number 13!")
    return x * 2


if __name__ == "__main__":
    # Arize Phoenix exposes both its Web UI and OTLP/HTTP endpoint on port 6006 (/v1/traces)
    configure_otlp_tracing("apex-smoke-test")
    print("Sending traces to Phoenix...")
    dummy_processing_task(5)
    dummy_processing_task(10)
    try:
        dummy_processing_task(13)
    except ValueError:
        print("Caught the expected error.")

    trace.get_tracer_provider().force_flush()
    print("Done. Check http://localhost:6006")
