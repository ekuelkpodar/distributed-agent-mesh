"""
Distributed Tracing with OpenTelemetry.

Provides distributed tracing capabilities for the agent mesh:
- Automatic span creation for agent operations
- Context propagation across agent boundaries
- Integration with Jaeger for visualization
"""

from __future__ import annotations

import functools
from contextlib import contextmanager
from typing import Any, Callable, Dict, Optional, TypeVar, Union

import structlog

try:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.jaeger.thrift import JaegerExporter
    from opentelemetry.sdk.resources import Resource, SERVICE_NAME
    from opentelemetry.trace import Status, StatusCode, Span, SpanKind
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
    from opentelemetry.context import Context

    OPENTELEMETRY_AVAILABLE = True
except ImportError:
    OPENTELEMETRY_AVAILABLE = False


logger = structlog.get_logger(__name__)


F = TypeVar("F", bound=Callable[..., Any])


class DistributedTracer:
    """
    OpenTelemetry-based distributed tracer for agent coordination.

    Provides automatic instrumentation of agent operations and
    context propagation across agent boundaries.

    Example:
        >>> tracer = DistributedTracer(service_name="agent-mesh")
        >>> tracer.setup()
        >>>
        >>> with tracer.start_span("coordination_request") as span:
        ...     span.set_attribute("target_agent", "agent-2")
        ...     await coordinate()
    """

    def __init__(
        self,
        service_name: str = "agent-mesh",
        jaeger_host: str = "localhost",
        jaeger_port: int = 6831,
        enabled: bool = True,
    ):
        """
        Initialize distributed tracer.

        Args:
            service_name: Name for this service in traces
            jaeger_host: Jaeger agent host
            jaeger_port: Jaeger agent UDP port
            enabled: Whether tracing is enabled
        """
        self.service_name = service_name
        self.jaeger_host = jaeger_host
        self.jaeger_port = jaeger_port
        self.enabled = enabled and OPENTELEMETRY_AVAILABLE

        self._tracer: Optional[Any] = None
        self._propagator: Optional[Any] = None

    def setup(self) -> bool:
        """
        Initialize OpenTelemetry tracing.

        Returns:
            True if setup successful, False otherwise
        """
        if not self.enabled:
            logger.info("tracing_disabled")
            return False

        try:
            # Create resource with service name
            resource = Resource(attributes={
                SERVICE_NAME: self.service_name,
                "service.namespace": "agent-mesh",
            })

            # Create tracer provider
            provider = TracerProvider(resource=resource)

            # Create Jaeger exporter
            jaeger_exporter = JaegerExporter(
                agent_host_name=self.jaeger_host,
                agent_port=self.jaeger_port,
            )

            # Add span processor
            processor = BatchSpanProcessor(jaeger_exporter)
            provider.add_span_processor(processor)

            # Set as global provider
            trace.set_tracer_provider(provider)

            # Get tracer and propagator
            self._tracer = trace.get_tracer(__name__)
            self._propagator = TraceContextTextMapPropagator()

            logger.info(
                "tracing_initialized",
                service=self.service_name,
                jaeger=f"{self.jaeger_host}:{self.jaeger_port}",
            )

            return True

        except Exception as e:
            logger.error("tracing_setup_failed", error=str(e))
            self.enabled = False
            return False

    @contextmanager
    def start_span(
        self,
        name: str,
        kind: Optional[Any] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ):
        """
        Start a new span as context manager.

        Args:
            name: Span name
            kind: Span kind (client, server, internal, etc.)
            attributes: Initial span attributes

        Yields:
            The created span
        """
        if not self.enabled or not self._tracer:
            # Return a no-op context manager
            yield NoOpSpan()
            return

        span_kind = kind or SpanKind.INTERNAL

        with self._tracer.start_as_current_span(
            name,
            kind=span_kind,
            attributes=attributes,
        ) as span:
            yield span

    def create_span(
        self,
        name: str,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """
        Create a span without context manager.

        Args:
            name: Span name
            attributes: Span attributes

        Returns:
            Created span or NoOpSpan if disabled
        """
        if not self.enabled or not self._tracer:
            return NoOpSpan()

        span = self._tracer.start_span(name)

        if attributes:
            for key, value in attributes.items():
                span.set_attribute(key, value)

        return span

    def inject_context(self, carrier: Dict[str, str]) -> Dict[str, str]:
        """
        Inject trace context into carrier for propagation.

        Args:
            carrier: Dictionary to inject context into

        Returns:
            Carrier with injected context
        """
        if not self.enabled or not self._propagator:
            return carrier

        self._propagator.inject(carrier)
        return carrier

    def extract_context(self, carrier: Dict[str, str]) -> Any:
        """
        Extract trace context from carrier.

        Args:
            carrier: Dictionary containing trace context

        Returns:
            Extracted context or None
        """
        if not self.enabled or not self._propagator:
            return None

        return self._propagator.extract(carrier)

    def trace_agent_operation(self, operation_name: str) -> Callable[[F], F]:
        """
        Decorator to trace agent operations.

        Args:
            operation_name: Name for the operation span

        Returns:
            Decorated function
        """
        def decorator(func: F) -> F:
            @functools.wraps(func)
            async def async_wrapper(*args, **kwargs):
                with self.start_span(operation_name) as span:
                    try:
                        # Add agent_id if available
                        if args and hasattr(args[0], "agent_id"):
                            span.set_attribute("agent.id", args[0].agent_id)

                        result = await func(*args, **kwargs)

                        if self.enabled:
                            span.set_status(Status(StatusCode.OK))

                        return result

                    except Exception as e:
                        if self.enabled:
                            span.set_status(Status(StatusCode.ERROR, str(e)))
                            span.record_exception(e)
                        raise

            @functools.wraps(func)
            def sync_wrapper(*args, **kwargs):
                with self.start_span(operation_name) as span:
                    try:
                        if args and hasattr(args[0], "agent_id"):
                            span.set_attribute("agent.id", args[0].agent_id)

                        result = func(*args, **kwargs)

                        if self.enabled:
                            span.set_status(Status(StatusCode.OK))

                        return result

                    except Exception as e:
                        if self.enabled:
                            span.set_status(Status(StatusCode.ERROR, str(e)))
                            span.record_exception(e)
                        raise

            # Check if function is async
            import asyncio
            if asyncio.iscoroutinefunction(func):
                return async_wrapper  # type: ignore
            return sync_wrapper  # type: ignore

        return decorator

    def record_event(
        self,
        name: str,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Record an event on the current span."""
        if not self.enabled:
            return

        span = trace.get_current_span()
        if span:
            span.add_event(name, attributes=attributes)


class NoOpSpan:
    """No-operation span for when tracing is disabled."""

    def set_attribute(self, key: str, value: Any) -> None:
        pass

    def set_status(self, status: Any) -> None:
        pass

    def add_event(self, name: str, attributes: Optional[Dict] = None) -> None:
        pass

    def record_exception(self, exception: Exception) -> None:
        pass

    def end(self) -> None:
        pass

    def __enter__(self) -> "NoOpSpan":
        return self

    def __exit__(self, *args) -> None:
        pass


# Global tracer instance
_global_tracer: Optional[DistributedTracer] = None


def init_tracing(
    service_name: str = "agent-mesh",
    jaeger_host: str = "localhost",
    jaeger_port: int = 6831,
) -> DistributedTracer:
    """
    Initialize global tracer.

    Args:
        service_name: Service name for traces
        jaeger_host: Jaeger agent host
        jaeger_port: Jaeger agent port

    Returns:
        Initialized tracer
    """
    global _global_tracer

    _global_tracer = DistributedTracer(
        service_name=service_name,
        jaeger_host=jaeger_host,
        jaeger_port=jaeger_port,
    )
    _global_tracer.setup()

    return _global_tracer


def get_tracer() -> DistributedTracer:
    """Get the global tracer instance."""
    global _global_tracer

    if _global_tracer is None:
        _global_tracer = DistributedTracer(enabled=False)

    return _global_tracer


def trace_operation(name: str) -> Callable[[F], F]:
    """
    Decorator to trace an operation using global tracer.

    Args:
        name: Operation name

    Returns:
        Decorated function
    """
    return get_tracer().trace_agent_operation(name)
