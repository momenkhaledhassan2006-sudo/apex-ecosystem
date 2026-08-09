import functools
import inspect
import time
from typing import TypeVar, Callable, Any, cast

# typing_extensions needed for ParamSpec in older Python versions, 
# but strictly supported in 3.10+ via typing.
from typing import ParamSpec

from opentelemetry import trace
from opentelemetry.trace.status import Status, StatusCode

P = ParamSpec("P")
T = TypeVar("T")

# Get a tracer for the current module
tracer = trace.get_tracer(__name__)

def traced(func: Callable[P, T]) -> Callable[P, T]:
    """
    A decorator that wraps a function in an OpenTelemetry span.
    Supports both synchronous and asynchronous functions.
    Captures microsecond-precision execution duration.
    """
    is_async = inspect.iscoroutinefunction(func)

    if is_async:
        @functools.wraps(func)
        async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
            span_name = f"{func.__module__}.{func.__qualname__}"
            with tracer.start_as_current_span(span_name) as span:
                start_time = time.perf_counter_ns()
                try:
                    result = await func(*args, **kwargs)
                    return result
                except Exception as e:
                    span.record_exception(e)
                    span.set_status(Status(StatusCode.ERROR, str(e)))
                    raise
                finally:
                    duration_us = (time.perf_counter_ns() - start_time) / 1000.0
                    span.set_attribute("apex.duration_us", duration_us)
        return cast(Callable[P, T], async_wrapper)
    else:
        @functools.wraps(func)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            span_name = f"{func.__module__}.{func.__qualname__}"
            with tracer.start_as_current_span(span_name) as span:
                start_time = time.perf_counter_ns()
                try:
                    result = func(*args, **kwargs)
                    return result
                except Exception as e:
                    span.record_exception(e)
                    span.set_status(Status(StatusCode.ERROR, str(e)))
                    raise
                finally:
                    duration_us = (time.perf_counter_ns() - start_time) / 1000.0
                    span.set_attribute("apex.duration_us", duration_us)
        return sync_wrapper