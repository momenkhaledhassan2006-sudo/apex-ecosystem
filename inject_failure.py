import sys
import traceback
from pathlib import Path

# Ensure Python can find our core-ingest modules
sys.path.insert(0, str(Path("services/core-ingest").resolve()))

from ingest import load_ticks, MalformedRowError

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource

def setup_telemetry() -> None:
    """Initialize OpenTelemetry to send data to the local Phoenix container."""
    resource = Resource(attributes={"service.name": "core-ingest-failure-test"})
    provider = TracerProvider(resource=resource)
    processor = BatchSpanProcessor(OTLPSpanExporter(endpoint="http://127.0.0.1:6006/v1/traces"))
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)

def run_failure_injection() -> None:
    print("🚀 Setting up telemetry...")
    setup_telemetry()
    
    # We create a temporary LOBSTER CSV file with deliberately corrupted data
    raw_dir = Path("services/core-ingest/data/raw")
    raw_dir.mkdir(parents=True, exist_ok=True)
    test_file = raw_dir / "FAIL_2026-08-09_message_1.csv"
    
    print(f"📝 Creating corrupted test file at {test_file.name}...")
    
    # Row 1: Clean, perfect row
    # Row 2: Corrupted row ('NOT_A_NUMBER' instead of a numeric price)
    bad_data = (
        "34200.000000,1,12345,100,500000,1\n"
        "34200.100000,1,12346,100,NOT_A_NUMBER,1\n" 
    )
    test_file.write_text(bad_data)
    
    try:
        print("💥 Running strict ingestion (expecting a violent crash)...")
        # strict=True forces the MalformedRowError to raise and crash the script[cite: 4, 10]
        load_ticks(test_file, symbol="FAIL", date_str="2026-08-09", strict=True)
    except MalformedRowError as e:
        print(f"\n✅ Successfully caught the expected error: {e}")
    except Exception as e:
        print(f"\n❌ Caught an unexpected error: {e}")
        traceback.print_exc()
    finally:
        print("🧹 Cleaning up test file...")
        if test_file.exists():
            test_file.unlink()
            
        print("📡 Flushing traces to Phoenix...")
        trace.get_tracer_provider().force_flush()
        print("Done! Check http://localhost:6006 for the red error span.")

if __name__ == "__main__":
    run_failure_injection()