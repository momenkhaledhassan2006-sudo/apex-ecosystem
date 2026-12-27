import functools
import inspect
import os
import time
from typing import Any, Callable, ParamSpec, TypeVar, cast

from opentelemetry import trace
from opentelemetry.trace.status import Status, StatusCode

P = ParamSpec("P")
T = TypeVar("T")

DEFAULT_OTLP_ENDPOINT = "http://127.0.0.1:6006/v1/traces"


def configure_otlp_tracing(service_name: str, endpoint: str | None = None) -> Any:
    """Configure an OTLP/HTTP TracerProvider targeting Arize Phoenix (or env override)."""
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    resolved_endpoint = endpoint or os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", DEFAULT_OTLP_ENDPOINT)
    resource = Resource(attributes={"service.name": service_name})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=resolved_endpoint)))
    trace.set_tracer_provider(provider)
    return provider


def traced(func: Callable[P, T]) -> Callable[P, T]:
    """Wrap a sync or async function in an OpenTelemetry span with microsecond timing.

    Disables automatic exception recording on ``start_as_current_span`` so that
    exceptions are recorded exactly once with our explicit error status before
    re-raising.
    """
    is_async = inspect.iscoroutinefunction(func)
    span_name = f"{func.__module__}.{func.__qualname__}"

    if is_async:
        @functools.wraps(func)
        async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
            tracer = trace.get_tracer(func.__module__)
            with tracer.start_as_current_span(
                span_name,
                record_exception=False,
                set_status_on_exception=False,
            ) as span:
                start_time = time.perf_counter_ns()
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    span.record_exception(e)
                    span.set_status(Status(StatusCode.ERROR, str(e)))
                    raise
                finally:
                    duration_us = (time.perf_counter_ns() - start_time) / 1000.0
                    span.set_attribute("apex.duration_us", duration_us)

        return cast(Callable[P, T], async_wrapper)

    @functools.wraps(func)
    def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        tracer = trace.get_tracer(func.__module__)
        with tracer.start_as_current_span(
            span_name,
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            start_time = time.perf_counter_ns()
            try:
                return func(*args, **kwargs)
            except Exception as e:
                span.record_exception(e)
                span.set_status(Status(StatusCode.ERROR, str(e)))
                raise
            finally:
                duration_us = (time.perf_counter_ns() - start_time) / 1000.0
                span.set_attribute("apex.duration_us", duration_us)

    return sync_wrapper
