"""
Observability module for distributed agent mesh.

This module provides monitoring and debugging capabilities:
- Distributed tracing with OpenTelemetry
- Metrics collection with Prometheus
- Anomaly detection for emergent behavior
"""

from observability.tracing import DistributedTracer, trace_operation
from observability.metrics import MetricsCollector, AgentMetrics

__all__ = [
    "DistributedTracer",
    "trace_operation",
    "MetricsCollector",
    "AgentMetrics",
]
