"""
Causality Tracker for Distributed Event Ordering.

Provides higher-level abstractions on top of vector clocks for tracking
causal relationships between events in a distributed agent mesh.

Key features:
- Event registration with automatic vector clock management
- Causal dependency tracking
- Concurrent event detection
- Event history with causal graph construction
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from uuid import uuid4

from coordination.vector_clock import VectorClock, compare_clocks


class EventType(Enum):
    """Types of events that can be tracked."""

    LOCAL = "local"  # Local agent action
    SEND = "send"  # Message sent to another agent
    RECEIVE = "receive"  # Message received from another agent
    COORDINATION = "coordination"  # Coordination protocol event
    STATE_CHANGE = "state_change"  # Agent state modification
    CONSENSUS = "consensus"  # Consensus protocol event


@dataclass
class CausalEvent:
    """
    Represents an event in the distributed system with causal metadata.

    Attributes:
        event_id: Unique identifier for this event
        event_type: Type of the event
        agent_id: Agent that generated this event
        vector_clock: Vector clock at the time of the event
        timestamp: Wall-clock time of the event
        data: Event payload/data
        dependencies: Set of event IDs this event causally depends on
        metadata: Additional metadata
    """

    event_id: str
    event_type: EventType
    agent_id: str
    vector_clock: VectorClock
    timestamp: datetime
    data: Dict[str, Any]
    dependencies: Set[str] = field(default_factory=set)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize event to dictionary."""
        return {
            "event_id": self.event_id,
            "event_type": self.event_type.value,
            "agent_id": self.agent_id,
            "vector_clock": self.vector_clock.to_dict(),
            "timestamp": self.timestamp.isoformat(),
            "data": self.data,
            "dependencies": list(self.dependencies),
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> CausalEvent:
        """Deserialize event from dictionary."""
        return cls(
            event_id=data["event_id"],
            event_type=EventType(data["event_type"]),
            agent_id=data["agent_id"],
            vector_clock=VectorClock.from_dict(data["vector_clock"]),
            timestamp=datetime.fromisoformat(data["timestamp"]),
            data=data.get("data", {}),
            dependencies=set(data.get("dependencies", [])),
            metadata=data.get("metadata", {}),
        )


@dataclass
class CausalityTracker:
    """
    Tracks causal relationships between events in a distributed system.

    Maintains a vector clock and event history for an agent, providing
    methods to register events, detect concurrent events, and query
    causal relationships.

    Attributes:
        agent_id: ID of the agent this tracker belongs to
        vector_clock: Current vector clock state
        events: History of registered events
        pending_events: Events waiting for dependencies
    """

    agent_id: str
    vector_clock: VectorClock = field(default_factory=VectorClock)
    events: Dict[str, CausalEvent] = field(default_factory=dict)
    pending_events: Dict[str, CausalEvent] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)

    def __post_init__(self) -> None:
        """Initialize vector clock with agent ID."""
        if not self.vector_clock.agent_id:
            self.vector_clock = VectorClock(agent_id=self.agent_id)

    async def register_local_event(
        self,
        event_type: EventType,
        data: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None,
    ) -> CausalEvent:
        """
        Register a local event and increment the vector clock.

        Args:
            event_type: Type of the event
            data: Event payload
            metadata: Optional additional metadata

        Returns:
            The created CausalEvent
        """
        async with self._lock:
            # Increment clock for local event
            self.vector_clock.increment()

            # Create event
            event = CausalEvent(
                event_id=str(uuid4()),
                event_type=event_type,
                agent_id=self.agent_id,
                vector_clock=self.vector_clock.copy(),
                timestamp=datetime.utcnow(),
                data=data,
                dependencies=self._get_recent_dependencies(),
                metadata=metadata or {},
            )

            # Store event
            self.events[event.event_id] = event

            return event

    async def register_send_event(
        self, target_agent: str, message_data: Dict[str, Any]
    ) -> CausalEvent:
        """
        Register a message send event.

        Args:
            target_agent: ID of the receiving agent
            message_data: The message being sent

        Returns:
            The created CausalEvent with vector clock to include in message
        """
        return await self.register_local_event(
            event_type=EventType.SEND,
            data={"target": target_agent, "message": message_data},
            metadata={"target_agent": target_agent},
        )

    async def register_receive_event(
        self, sender_clock: VectorClock, message_data: Dict[str, Any]
    ) -> CausalEvent:
        """
        Register a message receive event and update vector clock.

        Args:
            sender_clock: Vector clock from the sending agent
            message_data: The received message

        Returns:
            The created CausalEvent
        """
        async with self._lock:
            # Update clock with sender's clock (merges and increments)
            self.vector_clock.update(sender_clock)

            # Create event
            event = CausalEvent(
                event_id=str(uuid4()),
                event_type=EventType.RECEIVE,
                agent_id=self.agent_id,
                vector_clock=self.vector_clock.copy(),
                timestamp=datetime.utcnow(),
                data={"message": message_data},
                dependencies=self._get_recent_dependencies(),
                metadata={"sender_clock": sender_clock.to_dict()},
            )

            # Store event
            self.events[event.event_id] = event

            return event

    def _get_recent_dependencies(self, max_deps: int = 10) -> Set[str]:
        """Get IDs of recent events as dependencies."""
        if not self.events:
            return set()

        # Get the most recent events by timestamp
        sorted_events = sorted(
            self.events.values(), key=lambda e: e.timestamp, reverse=True
        )
        return {e.event_id for e in sorted_events[:max_deps]}

    def get_causal_relationship(
        self, event_a_id: str, event_b_id: str
    ) -> Optional[str]:
        """
        Determine causal relationship between two events.

        Args:
            event_a_id: ID of first event
            event_b_id: ID of second event

        Returns:
            "before" if A -> B, "after" if B -> A, "concurrent" if neither,
            None if either event not found
        """
        event_a = self.events.get(event_a_id)
        event_b = self.events.get(event_b_id)

        if not event_a or not event_b:
            return None

        return compare_clocks(event_a.vector_clock, event_b.vector_clock)

    def find_concurrent_events(self, event_id: str) -> List[CausalEvent]:
        """
        Find all events that are concurrent with the given event.

        Args:
            event_id: ID of the event to compare against

        Returns:
            List of concurrent events
        """
        target_event = self.events.get(event_id)
        if not target_event:
            return []

        concurrent = []
        for event in self.events.values():
            if event.event_id != event_id:
                if target_event.vector_clock.concurrent(event.vector_clock):
                    concurrent.append(event)

        return concurrent

    def find_causal_predecessors(self, event_id: str) -> List[CausalEvent]:
        """
        Find all events that causally precede the given event.

        Args:
            event_id: ID of the event

        Returns:
            List of predecessor events in causal order
        """
        target_event = self.events.get(event_id)
        if not target_event:
            return []

        predecessors = []
        for event in self.events.values():
            if event.event_id != event_id:
                if event.vector_clock.happens_before(target_event.vector_clock):
                    predecessors.append(event)

        # Sort by sum of vector clock (approximates causal order)
        predecessors.sort(key=lambda e: e.vector_clock.sum_time)
        return predecessors

    def find_causal_successors(self, event_id: str) -> List[CausalEvent]:
        """
        Find all events that causally follow the given event.

        Args:
            event_id: ID of the event

        Returns:
            List of successor events in causal order
        """
        target_event = self.events.get(event_id)
        if not target_event:
            return []

        successors = []
        for event in self.events.values():
            if event.event_id != event_id:
                if target_event.vector_clock.happens_before(event.vector_clock):
                    successors.append(event)

        # Sort by sum of vector clock
        successors.sort(key=lambda e: e.vector_clock.sum_time)
        return successors

    def get_events_by_type(self, event_type: EventType) -> List[CausalEvent]:
        """Get all events of a specific type."""
        return [e for e in self.events.values() if e.event_type == event_type]

    def get_events_in_range(
        self, start: datetime, end: datetime
    ) -> List[CausalEvent]:
        """Get events within a time range."""
        return [
            e
            for e in self.events.values()
            if start <= e.timestamp <= end
        ]

    def prune_old_events(self, max_age_seconds: int = 3600) -> int:
        """
        Remove events older than the specified age.

        Args:
            max_age_seconds: Maximum age in seconds

        Returns:
            Number of events pruned
        """
        now = datetime.utcnow()
        to_remove = []

        for event_id, event in self.events.items():
            age = (now - event.timestamp).total_seconds()
            if age > max_age_seconds:
                to_remove.append(event_id)

        for event_id in to_remove:
            del self.events[event_id]

        return len(to_remove)

    def get_current_clock(self) -> VectorClock:
        """Get a copy of the current vector clock."""
        return self.vector_clock.copy()

    def get_event_count(self) -> int:
        """Get the total number of tracked events."""
        return len(self.events)

    def build_causal_graph(self) -> Dict[str, Set[str]]:
        """
        Build a graph of causal relationships between events.

        Returns:
            Dictionary mapping event IDs to sets of event IDs they causally precede
        """
        graph: Dict[str, Set[str]] = {e: set() for e in self.events}

        events_list = list(self.events.values())
        for i, event_a in enumerate(events_list):
            for event_b in events_list[i + 1 :]:
                if event_a.vector_clock.happens_before(event_b.vector_clock):
                    graph[event_a.event_id].add(event_b.event_id)
                elif event_b.vector_clock.happens_before(event_a.vector_clock):
                    graph[event_b.event_id].add(event_a.event_id)

        return graph

    def to_dict(self) -> Dict[str, Any]:
        """Serialize tracker state to dictionary."""
        return {
            "agent_id": self.agent_id,
            "vector_clock": self.vector_clock.to_dict(),
            "events": {k: v.to_dict() for k, v in self.events.items()},
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> CausalityTracker:
        """Deserialize tracker from dictionary."""
        tracker = cls(
            agent_id=data["agent_id"],
            vector_clock=VectorClock.from_dict(data["vector_clock"]),
        )
        tracker.events = {
            k: CausalEvent.from_dict(v) for k, v in data.get("events", {}).items()
        }
        return tracker
