import sys
import time
import re
from pathlib import Path

# Ensure Python can find our core-ingest modules
sys.path.insert(0, str(Path("services/core-ingest").resolve()))

from ingest import load_ticks
from partitioner import write_partitioned_parquet, LakeConfig

RAW_DIR = Path("services/core-ingest/data/raw")
LAKE_DIR = Path("services/core-ingest/data/lake")

# Regex to extract symbol and date from LOBSTER naming convention
# Matches: AAPL_2012-06-21_34200000_57600000_message_10.csv
FILENAME_PATTERN = re.compile(r"^([A-Z]+)_(\d{4}-\d{2}-\d{2})_.*_message_\d+\.csv$")

def process_file(file_path: Path):
    match = FILENAME_PATTERN.match(file_path.name)
    if not match:
        return # Skip orderbook files or misnamed files
        
    symbol, date_str = match.groups()
    print(f"\n🚀 Processing: {symbol} on {date_str} (File: {file_path.name})")
    
    start_time = time.perf_counter()
    
    try:
        # 1. Ingest (Strict)
        df = load_ticks(file_path, symbol=symbol, date_str=date_str, strict=True)
        
        # 2. Partition & Write
        config = LakeConfig(base_path=LAKE_DIR)
        write_partitioned_parquet(df, config)
        
        elapsed = time.perf_counter() - start_time
        print(f"✅ Success: {df.height:,} rows partitioned into lake in {elapsed:.4f}s")
        
    except Exception as e:
        print(f"❌ FAILED on {file_path.name}: {e}")

def main():
    if not RAW_DIR.exists():
        print(f"Error: {RAW_DIR} does not exist.")
        return

    message_files = list(RAW_DIR.glob("*_message_*.csv"))
    print(f"Found {len(message_files)} message files to process.")
    
    overall_start = time.perf_counter()
    
    for file_path in message_files:
        process_file(file_path)
        
    total_time = time.perf_counter() - overall_start
    print(f"\n🎉 Batch processing complete in {total_time:.2f} seconds!")

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource

def setup_telemetry():
    """Initialize OpenTelemetry to send data to the local Phoenix container."""
    resource = Resource(attributes={"service.name": "core-ingest-batch"})
    provider = TracerProvider(resource=resource)
    # Pointing to Phoenix's combined UI/OTLP port
    processor = BatchSpanProcessor(OTLPSpanExporter(endpoint="http://127.0.0.1:6006/v1/traces"))
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)

if __name__ == "__main__":
    setup_telemetry()
    main()
    # Force flush the telemetry data before the script exits
    trace.get_tracer_provider().force_flush()