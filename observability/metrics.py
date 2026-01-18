"""
Prometheus Metrics for Agent Mesh Monitoring.

Provides metrics collection and exposition for:
- Agent health and status
- Coordination performance
- Message throughput
- Resource utilization
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Dict, Optional

import structlog

try:
    from prometheus_client import (
        Counter,
        Gauge,
        Histogram,
        Info,
        start_http_server,
        REGISTRY,
        CollectorRegistry,
    )
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False


logger = structlog.get_logger(__name__)


@dataclass
class AgentMetrics:
    """
    Metrics for a single agent.

    Attributes:
        agent_id: Agent identifier
        status: Current status
        tasks_completed: Number of completed tasks
        tasks_failed: Number of failed tasks
        messages_sent: Messages sent
        messages_received: Messages received
        peers_count: Number of known peers
        uptime_seconds: Agent uptime
    """

    agent_id: str
    status: str = "unknown"
    tasks_completed: int = 0
    tasks_failed: int = 0
    messages_sent: int = 0
    messages_received: int = 0
    peers_count: int = 0
    uptime_seconds: float = 0.0
    vector_clock_sum: int = 0


class MetricsCollector:
    """
    Prometheus metrics collector for agent mesh.

    Exposes metrics via HTTP for Prometheus scraping.

    Example:
        >>> collector = MetricsCollector(port=8000)
        >>> collector.start()
        >>>
        >>> # Record metrics
        >>> collector.record_message_sent("agent-1")
        >>> collector.record_coordination_latency(0.05)
    """

    def __init__(
        self,
        port: int = 8000,
        namespace: str = "agent_mesh",
        enabled: bool = True,
    ):
        """
        Initialize metrics collector.

        Args:
            port: HTTP port for metrics endpoint
            namespace: Prometheus metric namespace
            enabled: Whether metrics collection is enabled
        """
        self.port = port
        self.namespace = namespace
        self.enabled = enabled and PROMETHEUS_AVAILABLE

        if not self.enabled:
            logger.warning("metrics_disabled", reason="prometheus_client not available")
            return

        # Agent metrics
        self.agent_info = Info(
            f"{namespace}_agent",
            "Agent information",
            ["agent_id"],
        )

        self.agent_status = Gauge(
            f"{namespace}_agent_status",
            "Agent status (1=healthy, 0=unhealthy)",
            ["agent_id", "status"],
        )

        self.agent_uptime = Gauge(
            f"{namespace}_agent_uptime_seconds",
            "Agent uptime in seconds",
            ["agent_id"],
        )

        self.agent_last_heartbeat = Gauge(
            f"{namespace}_agent_last_heartbeat_timestamp_seconds",
            "Timestamp of last heartbeat",
            ["agent_id"],
        )

        # Task metrics
        self.tasks_total = Counter(
            f"{namespace}_tasks_total",
            "Total tasks processed",
            ["agent_id", "status"],
        )

        self.task_duration = Histogram(
            f"{namespace}_task_duration_seconds",
            "Task execution duration",
            ["agent_id", "task_name"],
            buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0),
        )

        # Message metrics
        self.messages_sent = Counter(
            f"{namespace}_messages_sent_total",
            "Total messages sent",
            ["agent_id", "message_type"],
        )

        self.messages_received = Counter(
            f"{namespace}_messages_received_total",
            "Total messages received",
            ["agent_id", "message_type"],
        )

        self.message_size = Histogram(
            f"{namespace}_message_size_bytes",
            "Message size in bytes",
            ["agent_id", "message_type"],
            buckets=(64, 256, 1024, 4096, 16384, 65536, 262144),
        )

        # Coordination metrics
        self.coordination_requests = Counter(
            f"{namespace}_coordination_requests_total",
            "Total coordination requests",
            ["agent_id", "target_agent", "status"],
        )

        self.coordination_latency = Histogram(
            f"{namespace}_coordination_request_duration_seconds",
            "Coordination request latency",
            ["agent_id"],
            buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0),
        )

        # Consensus metrics
        self.pbft_consensus_rounds = Counter(
            f"{namespace}_pbft_consensus_rounds_total",
            "Total PBFT consensus rounds",
            ["node_id", "status"],
        )

        self.pbft_consensus_duration = Histogram(
            f"{namespace}_pbft_consensus_duration_seconds",
            "PBFT consensus round duration",
            ["node_id"],
            buckets=(0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
        )

        self.pbft_view_changes = Counter(
            f"{namespace}_pbft_view_change_total",
            "Total PBFT view changes",
            ["node_id"],
        )

        # State synchronization metrics
        self.state_conflicts = Counter(
            f"{namespace}_state_conflicts_total",
            "Total state conflicts detected",
            ["agent_id", "resolution_strategy"],
        )

        self.replication_lag = Gauge(
            f"{namespace}_couchdb_replication_lag_seconds",
            "CouchDB replication lag",
            ["source", "target"],
        )

        # Discovery metrics
        self.discovered_agents = Gauge(
            f"{namespace}_discovered_agents",
            "Number of discovered agents",
            ["status"],
        )

        self.capability_count = Gauge(
            f"{namespace}_capability_count",
            "Number of agents with capability",
            ["capability"],
        )

        # Vector clock metrics
        self.vector_clock_size = Gauge(
            f"{namespace}_vector_clock_size",
            "Number of entries in vector clock",
            ["agent_id"],
        )

        self.vector_clock_sum = Gauge(
            f"{namespace}_vector_clock_sum",
            "Sum of vector clock values",
            ["agent_id"],
        )

        # Anomaly detection
        self.anomaly_score = Gauge(
            f"{namespace}_agent_anomaly_score",
            "Anomaly score for agent behavior",
            ["agent_id"],
        )

        self.emergent_pattern_confidence = Gauge(
            f"{namespace}_emergent_pattern_confidence",
            "Confidence of detected emergent pattern",
            ["pattern_type"],
        )

        self._server_started = False

    def start(self) -> bool:
        """
        Start metrics HTTP server.

        Returns:
            True if started successfully
        """
        if not self.enabled:
            return False

        if self._server_started:
            return True

        try:
            start_http_server(self.port)
            self._server_started = True

            logger.info("metrics_server_started", port=self.port)
            return True

        except Exception as e:
            logger.error("metrics_server_failed", error=str(e))
            return False

    # Agent metrics methods

    def update_agent_info(self, agent_id: str, info: Dict[str, str]) -> None:
        """Update agent info metric."""
        if not self.enabled:
            return
        self.agent_info.labels(agent_id=agent_id).info(info)

    def update_agent_status(self, agent_id: str, status: str, healthy: bool) -> None:
        """Update agent status metric."""
        if not self.enabled:
            return
        self.agent_status.labels(agent_id=agent_id, status=status).set(1 if healthy else 0)

    def update_agent_uptime(self, agent_id: str, uptime_seconds: float) -> None:
        """Update agent uptime metric."""
        if not self.enabled:
            return
        self.agent_uptime.labels(agent_id=agent_id).set(uptime_seconds)

    def update_agent_heartbeat(self, agent_id: str, timestamp: float) -> None:
        """Update last heartbeat timestamp."""
        if not self.enabled:
            return
        self.agent_last_heartbeat.labels(agent_id=agent_id).set(timestamp)

    # Task metrics methods

    def record_task_completed(self, agent_id: str) -> None:
        """Record a completed task."""
        if not self.enabled:
            return
        self.tasks_total.labels(agent_id=agent_id, status="completed").inc()

    def record_task_failed(self, agent_id: str) -> None:
        """Record a failed task."""
        if not self.enabled:
            return
        self.tasks_total.labels(agent_id=agent_id, status="failed").inc()

    def record_task_duration(self, agent_id: str, task_name: str, duration: float) -> None:
        """Record task execution duration."""
        if not self.enabled:
            return
        self.task_duration.labels(agent_id=agent_id, task_name=task_name).observe(duration)

    # Message metrics methods

    def record_message_sent(self, agent_id: str, message_type: str = "unknown") -> None:
        """Record a sent message."""
        if not self.enabled:
            return
        self.messages_sent.labels(agent_id=agent_id, message_type=message_type).inc()

    def record_message_received(self, agent_id: str, message_type: str = "unknown") -> None:
        """Record a received message."""
        if not self.enabled:
            return
        self.messages_received.labels(agent_id=agent_id, message_type=message_type).inc()

    def record_message_size(self, agent_id: str, message_type: str, size: int) -> None:
        """Record message size."""
        if not self.enabled:
            return
        self.message_size.labels(agent_id=agent_id, message_type=message_type).observe(size)

    # Coordination metrics methods

    def record_coordination_request(
        self,
        agent_id: str,
        target_agent: str,
        success: bool,
    ) -> None:
        """Record a coordination request."""
        if not self.enabled:
            return
        status = "success" if success else "failure"
        self.coordination_requests.labels(
            agent_id=agent_id,
            target_agent=target_agent,
            status=status,
        ).inc()

    def record_coordination_latency(self, agent_id: str, latency: float) -> None:
        """Record coordination request latency."""
        if not self.enabled:
            return
        self.coordination_latency.labels(agent_id=agent_id).observe(latency)

    # Consensus metrics methods

    def record_consensus_round(self, node_id: str, success: bool) -> None:
        """Record a PBFT consensus round."""
        if not self.enabled:
            return
        status = "success" if success else "failure"
        self.pbft_consensus_rounds.labels(node_id=node_id, status=status).inc()

    def record_consensus_duration(self, node_id: str, duration: float) -> None:
        """Record consensus round duration."""
        if not self.enabled:
            return
        self.pbft_consensus_duration.labels(node_id=node_id).observe(duration)

    def record_view_change(self, node_id: str) -> None:
        """Record a PBFT view change."""
        if not self.enabled:
            return
        self.pbft_view_changes.labels(node_id=node_id).inc()

    # State synchronization metrics

    def record_state_conflict(self, agent_id: str, strategy: str) -> None:
        """Record a state conflict resolution."""
        if not self.enabled:
            return
        self.state_conflicts.labels(agent_id=agent_id, resolution_strategy=strategy).inc()

    def update_replication_lag(self, source: str, target: str, lag: float) -> None:
        """Update replication lag metric."""
        if not self.enabled:
            return
        self.replication_lag.labels(source=source, target=target).set(lag)

    # Discovery metrics

    def update_discovered_agents(self, status: str, count: int) -> None:
        """Update discovered agents count."""
        if not self.enabled:
            return
        self.discovered_agents.labels(status=status).set(count)

    def update_capability_count(self, capability: str, count: int) -> None:
        """Update capability count."""
        if not self.enabled:
            return
        self.capability_count.labels(capability=capability).set(count)

    # Vector clock metrics

    def update_vector_clock(self, agent_id: str, size: int, total: int) -> None:
        """Update vector clock metrics."""
        if not self.enabled:
            return
        self.vector_clock_size.labels(agent_id=agent_id).set(size)
        self.vector_clock_sum.labels(agent_id=agent_id).set(total)

    # Anomaly detection metrics

    def update_anomaly_score(self, agent_id: str, score: float) -> None:
        """Update agent anomaly score."""
        if not self.enabled:
            return
        self.anomaly_score.labels(agent_id=agent_id).set(score)

    def update_emergent_pattern(self, pattern_type: str, confidence: float) -> None:
        """Update emergent pattern detection."""
        if not self.enabled:
            return
        self.emergent_pattern_confidence.labels(pattern_type=pattern_type).set(confidence)

    def collect_agent_metrics(self, metrics: AgentMetrics) -> None:
        """Collect all metrics for an agent."""
        if not self.enabled:
            return

        self.update_agent_status(metrics.agent_id, metrics.status, metrics.status == "idle")
        self.update_agent_uptime(metrics.agent_id, metrics.uptime_seconds)
        self.update_vector_clock(
            metrics.agent_id,
            metrics.peers_count,
            metrics.vector_clock_sum,
        )


# Global metrics instance
_global_metrics: Optional[MetricsCollector] = None


def init_metrics(port: int = 8000) -> MetricsCollector:
    """Initialize global metrics collector."""
    global _global_metrics

    _global_metrics = MetricsCollector(port=port)
    _global_metrics.start()

    return _global_metrics


def get_metrics() -> MetricsCollector:
    """Get global metrics collector."""
    global _global_metrics

    if _global_metrics is None:
        _global_metrics = MetricsCollector(enabled=False)

    return _global_metrics
