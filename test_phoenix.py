import time
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource

from apex_telemetry import traced

# 1. Configure the Exporter to point to our local Phoenix container
resource = Resource(attributes={"service.name": "apex-test-script"})
provider = TracerProvider(resource=resource)
# Phoenix listens on 4318 for HTTP OTLP traces
processor = BatchSpanProcessor(OTLPSpanExporter(endpoint="http://127.0.0.1:6006/v1/traces"))
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)

# 2. Use our decorator
@traced
def dummy_processing_task(x: int) -> int:
    print(f"Crunching number: {x}...")
    time.sleep(0.5) # Simulate work
    if x == 13:
        raise ValueError("Unlucky number 13!")
    return x * 2

# 3. Run the tests
if __name__ == "__main__":
    print("Sending traces to Phoenix...")
    dummy_processing_task(5)
    dummy_processing_task(10)
    try:
        dummy_processing_task(13)
    except ValueError:
        print("Caught the expected error.")
    
    # Force flush the telemetry data over the network before exiting
    trace.get_tracer_provider().force_flush()
    print("Done! Check http://localhost:6006")