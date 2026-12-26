import pytest
from typing import Any
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.status import StatusCode

from apex_telemetry.tracing import traced

# Set up in-memory tracing for tests
@pytest.fixture(scope="module", autouse=True)
def setup_tracing():
    exporter = InMemorySpanExporter()
    processor = SimpleSpanProcessor(exporter)
    provider = TracerProvider()
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)
    yield exporter

@pytest.fixture(autouse=True)
def clear_exporter(setup_tracing: InMemorySpanExporter):
    setup_tracing.clear()
    yield setup_tracing

def test_sync_traced(clear_exporter: InMemorySpanExporter):
    @traced
    def sample_sync_func(x: int) -> int:
        return x * 2

    result = sample_sync_func(5)
    assert result == 10

    spans = clear_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    
    # Use __qualname__ to account for the function being defined inside a test
    assert span.name == f"{sample_sync_func.__module__}.{sample_sync_func.__qualname__}"
    assert "apex.duration_us" in span.attributes
    assert span.attributes["apex.duration_us"] >= 0.0
    assert span.status.status_code == StatusCode.UNSET 

@pytest.mark.asyncio
async def test_async_traced(clear_exporter: InMemorySpanExporter):
    @traced
    async def sample_async_func(text: str) -> str:
        return f"Hello, {text}"

    result = await sample_async_func("World")
    assert result == "Hello, World"

    spans = clear_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    
    assert span.name == f"{sample_async_func.__module__}.{sample_async_func.__qualname__}"
    assert "apex.duration_us" in span.attributes

def test_traced_error_handling(clear_exporter: InMemorySpanExporter):
    @traced
    def failing_func():
        raise ValueError("Expected failure")

    with pytest.raises(ValueError, match="Expected failure"):
        failing_func()

    spans = clear_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "Expected failure"
    # Verify exception is recorded exactly once (no duplicate OTel context-manager event)
    exc_events = [ev for ev in span.events if ev.name == "exception"]
    assert len(exc_events) == 1
    assert "apex.duration_us" in span.attributes
    assert span.attributes["apex.duration_us"] >= 0.0