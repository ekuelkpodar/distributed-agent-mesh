"""
Anomaly Detection for Emergent Behavior.

Detects anomalous patterns in agent behavior that may indicate:
- Emergent coordination patterns
- Unusual message flows
- Potential Byzantine behavior
- System-wide issues
"""

from __future__ import annotations

import asyncio
import math
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

import structlog

from observability.metrics import get_metrics


logger = structlog.get_logger(__name__)


class AnomalyType(Enum):
    """Types of detected anomalies."""

    MESSAGE_BURST = "message_burst"
    MESSAGE_DROUGHT = "message_drought"
    COORDINATION_SPIKE = "coordination_spike"
    HEARTBEAT_IRREGULAR = "heartbeat_irregular"
    STATE_DIVERGENCE = "state_divergence"
    CONSENSUS_TIMEOUT = "consensus_timeout"
    EMERGENT_CLUSTER = "emergent_cluster"
    BYZANTINE_SUSPECTED = "byzantine_suspected"


class PatternType(Enum):
    """Types of emergent patterns."""

    LEADER_EMERGENCE = "leader_emergence"
    CLUSTER_FORMATION = "cluster_formation"
    CASCADE_EFFECT = "cascade_effect"
    SYNCHRONIZATION = "synchronization"
    LOAD_BALANCING = "load_balancing"


@dataclass
class Anomaly:
    """
    Detected anomaly.

    Attributes:
        anomaly_id: Unique identifier
        anomaly_type: Type of anomaly
        agent_id: Affected agent (if specific)
        score: Anomaly score (0.0 to 1.0)
        description: Human-readable description
        metadata: Additional context
        detected_at: Detection timestamp
    """

    anomaly_id: str
    anomaly_type: AnomalyType
    agent_id: Optional[str]
    score: float
    description: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    detected_at: datetime = field(default_factory=datetime.utcnow)


@dataclass
class EmergentPattern:
    """
    Detected emergent behavior pattern.

    Attributes:
        pattern_id: Unique identifier
        pattern_type: Type of pattern
        confidence: Detection confidence (0.0 to 1.0)
        agents_involved: Agents participating in pattern
        description: Human-readable description
        metadata: Additional context
        first_detected: When pattern was first detected
        last_seen: When pattern was last observed
    """

    pattern_id: str
    pattern_type: PatternType
    confidence: float
    agents_involved: List[str]
    description: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    first_detected: datetime = field(default_factory=datetime.utcnow)
    last_seen: datetime = field(default_factory=datetime.utcnow)


@dataclass
class AgentBehaviorProfile:
    """Profile of an agent's normal behavior."""

    agent_id: str
    message_rate_mean: float = 0.0
    message_rate_std: float = 1.0
    heartbeat_interval_mean: float = 10.0
    heartbeat_interval_std: float = 1.0
    coordination_rate_mean: float = 0.0
    coordination_rate_std: float = 1.0
    sample_count: int = 0


class AnomalyDetector:
    """
    Detects anomalies and emergent patterns in agent behavior.

    Uses statistical analysis and pattern recognition to identify
    unusual behavior that may indicate issues or emergent patterns.

    Example:
        >>> detector = AnomalyDetector()
        >>> detector.start()
        >>>
        >>> # Record events
        >>> detector.record_message("agent-1")
        >>> detector.record_heartbeat("agent-1")
        >>>
        >>> # Check for anomalies
        >>> anomalies = detector.get_current_anomalies()
    """

    def __init__(
        self,
        window_size: int = 100,
        anomaly_threshold: float = 3.0,
        pattern_min_confidence: float = 0.7,
        check_interval: float = 30.0,
    ):
        """
        Initialize anomaly detector.

        Args:
            window_size: Size of sliding window for statistics
            anomaly_threshold: Z-score threshold for anomaly detection
            pattern_min_confidence: Minimum confidence to report pattern
            check_interval: Seconds between analysis runs
        """
        self.window_size = window_size
        self.anomaly_threshold = anomaly_threshold
        self.pattern_min_confidence = pattern_min_confidence
        self.check_interval = check_interval

        # Agent behavior tracking
        self._profiles: Dict[str, AgentBehaviorProfile] = {}
        self._message_windows: Dict[str, Deque[datetime]] = {}
        self._heartbeat_windows: Dict[str, Deque[datetime]] = {}
        self._coordination_windows: Dict[str, Deque[Tuple[datetime, str]]] = {}

        # Detected anomalies and patterns
        self._anomalies: Dict[str, Anomaly] = {}
        self._patterns: Dict[str, EmergentPattern] = {}

        # Running state
        self._running = False
        self._analysis_task: Optional[asyncio.Task] = None
        self._metrics = get_metrics()

    async def start(self) -> None:
        """Start anomaly detection."""
        self._running = True
        self._analysis_task = asyncio.create_task(self._analysis_loop())
        logger.info("anomaly_detector_started")

    async def stop(self) -> None:
        """Stop anomaly detection."""
        self._running = False

        if self._analysis_task:
            self._analysis_task.cancel()
            try:
                await self._analysis_task
            except asyncio.CancelledError:
                pass

        logger.info("anomaly_detector_stopped")

    def record_message(self, agent_id: str, message_type: str = "unknown") -> None:
        """Record a message event."""
        if agent_id not in self._message_windows:
            self._message_windows[agent_id] = deque(maxlen=self.window_size)

        self._message_windows[agent_id].append(datetime.utcnow())
        self._ensure_profile(agent_id)

    def record_heartbeat(self, agent_id: str) -> None:
        """Record a heartbeat event."""
        if agent_id not in self._heartbeat_windows:
            self._heartbeat_windows[agent_id] = deque(maxlen=self.window_size)

        self._heartbeat_windows[agent_id].append(datetime.utcnow())
        self._ensure_profile(agent_id)

    def record_coordination(self, agent_id: str, target_agent: str) -> None:
        """Record a coordination event."""
        if agent_id not in self._coordination_windows:
            self._coordination_windows[agent_id] = deque(maxlen=self.window_size)

        self._coordination_windows[agent_id].append((datetime.utcnow(), target_agent))
        self._ensure_profile(agent_id)

    def _ensure_profile(self, agent_id: str) -> None:
        """Ensure agent has a behavior profile."""
        if agent_id not in self._profiles:
            self._profiles[agent_id] = AgentBehaviorProfile(agent_id=agent_id)

    async def _analysis_loop(self) -> None:
        """Periodic analysis of agent behavior."""
        while self._running:
            try:
                await asyncio.sleep(self.check_interval)

                # Update behavior profiles
                self._update_profiles()

                # Detect anomalies
                self._detect_anomalies()

                # Detect emergent patterns
                self._detect_patterns()

                # Update metrics
                self._update_metrics()

                # Cleanup old anomalies
                self._cleanup_old_anomalies()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("analysis_error", error=str(e))

    def _update_profiles(self) -> None:
        """Update behavior profiles with current statistics."""
        for agent_id, window in self._message_windows.items():
            if len(window) < 2:
                continue

            profile = self._profiles.get(agent_id)
            if not profile:
                continue

            # Calculate message rate (messages per minute)
            time_span = (window[-1] - window[0]).total_seconds() / 60
            if time_span > 0:
                rate = len(window) / time_span

                # Update running average
                alpha = 0.1  # Smoothing factor
                profile.message_rate_mean = (
                    alpha * rate + (1 - alpha) * profile.message_rate_mean
                )
                profile.sample_count += 1

        for agent_id, window in self._heartbeat_windows.items():
            if len(window) < 2:
                continue

            profile = self._profiles.get(agent_id)
            if not profile:
                continue

            # Calculate heartbeat intervals
            intervals = []
            for i in range(1, len(window)):
                interval = (window[i] - window[i - 1]).total_seconds()
                intervals.append(interval)

            if intervals:
                mean_interval = sum(intervals) / len(intervals)
                std_interval = math.sqrt(
                    sum((x - mean_interval) ** 2 for x in intervals) / len(intervals)
                )

                alpha = 0.1
                profile.heartbeat_interval_mean = (
                    alpha * mean_interval + (1 - alpha) * profile.heartbeat_interval_mean
                )
                profile.heartbeat_interval_std = (
                    alpha * std_interval + (1 - alpha) * profile.heartbeat_interval_std
                )

    def _detect_anomalies(self) -> None:
        """Detect anomalies in agent behavior."""
        now = datetime.utcnow()
        cutoff = now - timedelta(minutes=5)

        for agent_id, profile in self._profiles.items():
            if profile.sample_count < 10:
                continue

            # Check message rate anomaly
            window = self._message_windows.get(agent_id, deque())
            recent_messages = [t for t in window if t > cutoff]

            if len(recent_messages) > 0:
                time_span = (now - cutoff).total_seconds() / 60
                current_rate = len(recent_messages) / time_span

                if profile.message_rate_std > 0:
                    z_score = abs(current_rate - profile.message_rate_mean) / profile.message_rate_std

                    if z_score > self.anomaly_threshold:
                        anomaly_type = (
                            AnomalyType.MESSAGE_BURST
                            if current_rate > profile.message_rate_mean
                            else AnomalyType.MESSAGE_DROUGHT
                        )

                        anomaly = Anomaly(
                            anomaly_id=f"{agent_id}-{anomaly_type.value}-{now.timestamp()}",
                            anomaly_type=anomaly_type,
                            agent_id=agent_id,
                            score=min(1.0, z_score / 10),
                            description=f"Agent {agent_id} showing unusual message rate",
                            metadata={
                                "current_rate": current_rate,
                                "expected_rate": profile.message_rate_mean,
                                "z_score": z_score,
                            },
                        )

                        self._anomalies[anomaly.anomaly_id] = anomaly
                        logger.warning("anomaly_detected", **anomaly.metadata)

            # Check heartbeat regularity
            hb_window = self._heartbeat_windows.get(agent_id, deque())
            if len(hb_window) >= 2:
                last_hb = hb_window[-1]
                time_since_hb = (now - last_hb).total_seconds()

                # If no heartbeat for 2x expected interval, flag it
                expected_interval = profile.heartbeat_interval_mean
                if time_since_hb > expected_interval * 2:
                    anomaly = Anomaly(
                        anomaly_id=f"{agent_id}-heartbeat-{now.timestamp()}",
                        anomaly_type=AnomalyType.HEARTBEAT_IRREGULAR,
                        agent_id=agent_id,
                        score=min(1.0, time_since_hb / (expected_interval * 5)),
                        description=f"Agent {agent_id} heartbeat delayed",
                        metadata={
                            "time_since_heartbeat": time_since_hb,
                            "expected_interval": expected_interval,
                        },
                    )

                    self._anomalies[anomaly.anomaly_id] = anomaly

    def _detect_patterns(self) -> None:
        """Detect emergent behavior patterns."""
        # Detect leader emergence
        self._detect_leader_emergence()

        # Detect cluster formation
        self._detect_cluster_formation()

        # Detect synchronization
        self._detect_synchronization()

    def _detect_leader_emergence(self) -> None:
        """Detect if an agent is emerging as a coordinator."""
        coordination_counts: Dict[str, int] = {}

        for agent_id, window in self._coordination_windows.items():
            targets = [t[1] for t in window]
            coordination_counts[agent_id] = len(targets)

        if not coordination_counts:
            return

        total = sum(coordination_counts.values())
        if total == 0:
            return

        # Check if any agent is receiving significantly more coordination
        max_agent = max(coordination_counts, key=coordination_counts.get)
        max_count = coordination_counts[max_agent]
        ratio = max_count / total

        if ratio > 0.5 and len(coordination_counts) > 2:
            pattern = EmergentPattern(
                pattern_id=f"leader-{max_agent}",
                pattern_type=PatternType.LEADER_EMERGENCE,
                confidence=min(1.0, ratio * 1.5),
                agents_involved=[max_agent],
                description=f"Agent {max_agent} emerging as coordinator",
                metadata={
                    "coordination_ratio": ratio,
                    "total_coordinations": total,
                },
            )

            self._patterns[pattern.pattern_id] = pattern

    def _detect_cluster_formation(self) -> None:
        """Detect if agents are forming clusters."""
        # Build coordination graph
        edges: Dict[str, set] = {}

        for agent_id, window in self._coordination_windows.items():
            if agent_id not in edges:
                edges[agent_id] = set()

            for _, target in window:
                edges[agent_id].add(target)
                if target not in edges:
                    edges[target] = set()
                edges[target].add(agent_id)

        # Simple cluster detection: find highly connected groups
        visited = set()
        clusters = []

        for agent_id in edges:
            if agent_id in visited:
                continue

            cluster = set()
            queue = [agent_id]

            while queue:
                current = queue.pop(0)
                if current in visited:
                    continue

                visited.add(current)
                cluster.add(current)

                for neighbor in edges.get(current, set()):
                    if neighbor not in visited:
                        queue.append(neighbor)

            if len(cluster) > 2:
                clusters.append(cluster)

        for i, cluster in enumerate(clusters):
            if len(cluster) >= 3:
                pattern = EmergentPattern(
                    pattern_id=f"cluster-{i}",
                    pattern_type=PatternType.CLUSTER_FORMATION,
                    confidence=min(1.0, len(cluster) / 10),
                    agents_involved=list(cluster),
                    description=f"Cluster of {len(cluster)} agents detected",
                    metadata={"cluster_size": len(cluster)},
                )

                self._patterns[pattern.pattern_id] = pattern

    def _detect_synchronization(self) -> None:
        """Detect if agents are synchronizing behavior."""
        # Check if heartbeats are becoming synchronized
        now = datetime.utcnow()
        recent_heartbeats = []

        for agent_id, window in self._heartbeat_windows.items():
            if window:
                last_hb = window[-1]
                if (now - last_hb).total_seconds() < 60:
                    recent_heartbeats.append((agent_id, last_hb))

        if len(recent_heartbeats) < 3:
            return

        # Calculate time differences between heartbeats
        timestamps = sorted([t for _, t in recent_heartbeats])
        intervals = []

        for i in range(1, len(timestamps)):
            interval = (timestamps[i] - timestamps[i - 1]).total_seconds()
            intervals.append(interval)

        if not intervals:
            return

        mean_interval = sum(intervals) / len(intervals)

        # If intervals are very small, agents are synchronized
        if mean_interval < 2.0:  # Within 2 seconds
            agents = [a for a, _ in recent_heartbeats]
            pattern = EmergentPattern(
                pattern_id="sync-heartbeat",
                pattern_type=PatternType.SYNCHRONIZATION,
                confidence=min(1.0, (2.0 - mean_interval) / 2.0),
                agents_involved=agents,
                description=f"{len(agents)} agents showing synchronized heartbeats",
                metadata={"mean_interval": mean_interval},
            )

            self._patterns[pattern.pattern_id] = pattern

    def _update_metrics(self) -> None:
        """Update Prometheus metrics."""
        for agent_id, profile in self._profiles.items():
            # Calculate overall anomaly score
            agent_anomalies = [
                a for a in self._anomalies.values() if a.agent_id == agent_id
            ]
            if agent_anomalies:
                max_score = max(a.score for a in agent_anomalies)
                self._metrics.update_anomaly_score(agent_id, max_score)
            else:
                self._metrics.update_anomaly_score(agent_id, 0.0)

        for pattern in self._patterns.values():
            self._metrics.update_emergent_pattern(
                pattern.pattern_type.value,
                pattern.confidence,
            )

    def _cleanup_old_anomalies(self, max_age_minutes: int = 15) -> None:
        """Remove old anomalies."""
        cutoff = datetime.utcnow() - timedelta(minutes=max_age_minutes)

        to_remove = [
            aid for aid, a in self._anomalies.items() if a.detected_at < cutoff
        ]

        for aid in to_remove:
            del self._anomalies[aid]

    def get_current_anomalies(self) -> List[Anomaly]:
        """Get current active anomalies."""
        return list(self._anomalies.values())

    def get_detected_patterns(self) -> List[EmergentPattern]:
        """Get detected emergent patterns."""
        return [
            p for p in self._patterns.values()
            if p.confidence >= self.pattern_min_confidence
        ]

    def get_agent_anomaly_score(self, agent_id: str) -> float:
        """Get anomaly score for a specific agent."""
        agent_anomalies = [
            a for a in self._anomalies.values() if a.agent_id == agent_id
        ]

        if not agent_anomalies:
            return 0.0

        return max(a.score for a in agent_anomalies)

    def get_status(self) -> Dict[str, Any]:
        """Get detector status."""
        return {
            "running": self._running,
            "agents_tracked": len(self._profiles),
            "active_anomalies": len(self._anomalies),
            "detected_patterns": len(self._patterns),
            "anomaly_types": [a.anomaly_type.value for a in self._anomalies.values()],
            "pattern_types": [p.pattern_type.value for p in self._patterns.values()],
        }
