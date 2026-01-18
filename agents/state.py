"""
Agent State Management.

Defines the state model for distributed agents, including:
- Agent status enumeration
- State serialization/deserialization
- State validation
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from coordination.vector_clock import VectorClock
from agents.capability import AgentCapability


class AgentStatus(Enum):
    """Status of an agent in the mesh."""

    INITIALIZING = "initializing"  # Agent is starting up
    IDLE = "idle"  # Ready to accept work
    WORKING = "working"  # Executing a task
    COORDINATING = "coordinating"  # Participating in coordination
    WAITING = "waiting"  # Waiting for dependencies
    FAILED = "failed"  # Agent has failed
    OFFLINE = "offline"  # Agent is offline
    SHUTTING_DOWN = "shutting_down"  # Agent is shutting down


@dataclass
class ResourceUsage:
    """Agent resource usage metrics."""

    cpu_percent: float = 0.0
    memory_mb: float = 0.0
    tasks_completed: int = 0
    tasks_failed: int = 0
    messages_sent: int = 0
    messages_received: int = 0

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "cpu_percent": self.cpu_percent,
            "memory_mb": self.memory_mb,
            "tasks_completed": self.tasks_completed,
            "tasks_failed": self.tasks_failed,
            "messages_sent": self.messages_sent,
            "messages_received": self.messages_received,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> ResourceUsage:
        """Deserialize from dictionary."""
        return cls(
            cpu_percent=data.get("cpu_percent", 0.0),
            memory_mb=data.get("memory_mb", 0.0),
            tasks_completed=data.get("tasks_completed", 0),
            tasks_failed=data.get("tasks_failed", 0),
            messages_sent=data.get("messages_sent", 0),
            messages_received=data.get("messages_received", 0),
        )


@dataclass
class CoordinationState:
    """Agent coordination-related state."""

    peers: List[str] = field(default_factory=list)
    pending_messages: int = 0
    last_coordination: Optional[datetime] = None
    consensus_view: int = 0
    is_primary: bool = False

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "peers": self.peers,
            "pending_messages": self.pending_messages,
            "last_coordination": (
                self.last_coordination.isoformat() if self.last_coordination else None
            ),
            "consensus_view": self.consensus_view,
            "is_primary": self.is_primary,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> CoordinationState:
        """Deserialize from dictionary."""
        last_coord = data.get("last_coordination")
        return cls(
            peers=data.get("peers", []),
            pending_messages=data.get("pending_messages", 0),
            last_coordination=(
                datetime.fromisoformat(last_coord) if last_coord else None
            ),
            consensus_view=data.get("consensus_view", 0),
            is_primary=data.get("is_primary", False),
        )


@dataclass
class AgentState:
    """
    Complete state of an agent in the distributed mesh.

    This state is synchronized across the cluster via CouchDB replication
    and includes all information needed to understand the agent's current
    status, capabilities, and coordination state.

    Attributes:
        agent_id: Unique identifier for the agent
        status: Current agent status
        capabilities: List of agent capabilities
        current_task: ID of current task (if any)
        vector_clock: Logical clock for causality tracking
        last_heartbeat: Time of last heartbeat
        resources: Resource usage metrics
        coordination: Coordination-related state
        metadata: Additional agent metadata
        created_at: Agent creation time
        updated_at: Last state update time
    """

    agent_id: str
    status: AgentStatus = AgentStatus.INITIALIZING
    capabilities: List[AgentCapability] = field(default_factory=list)
    current_task: Optional[str] = None
    vector_clock: VectorClock = field(default_factory=VectorClock)
    last_heartbeat: datetime = field(default_factory=datetime.utcnow)
    resources: ResourceUsage = field(default_factory=ResourceUsage)
    coordination: CoordinationState = field(default_factory=CoordinationState)
    metadata: Dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=datetime.utcnow)
    updated_at: datetime = field(default_factory=datetime.utcnow)

    def __post_init__(self) -> None:
        """Initialize vector clock with agent ID."""
        if not self.vector_clock.agent_id:
            self.vector_clock = VectorClock(agent_id=self.agent_id)

    def update_heartbeat(self) -> None:
        """Update heartbeat timestamp and vector clock."""
        self.last_heartbeat = datetime.utcnow()
        self.updated_at = datetime.utcnow()
        self.vector_clock.increment()

    def set_status(self, status: AgentStatus) -> None:
        """Update agent status."""
        self.status = status
        self.updated_at = datetime.utcnow()
        self.vector_clock.increment()

    def start_task(self, task_id: str) -> None:
        """Mark agent as working on a task."""
        self.current_task = task_id
        self.status = AgentStatus.WORKING
        self.updated_at = datetime.utcnow()
        self.vector_clock.increment()

    def complete_task(self, success: bool = True) -> None:
        """Mark current task as complete."""
        self.current_task = None
        self.status = AgentStatus.IDLE

        if success:
            self.resources.tasks_completed += 1
        else:
            self.resources.tasks_failed += 1

        self.updated_at = datetime.utcnow()
        self.vector_clock.increment()

    def add_capability(self, capability: AgentCapability) -> None:
        """Add a capability to the agent."""
        # Remove existing capability with same name
        self.capabilities = [c for c in self.capabilities if c.name != capability.name]
        self.capabilities.append(capability)
        self.updated_at = datetime.utcnow()
        self.vector_clock.increment()

    def remove_capability(self, name: str) -> bool:
        """Remove a capability by name."""
        original_len = len(self.capabilities)
        self.capabilities = [c for c in self.capabilities if c.name != name]

        if len(self.capabilities) < original_len:
            self.updated_at = datetime.utcnow()
            self.vector_clock.increment()
            return True

        return False

    def has_capability(self, name: str, min_version: Optional[str] = None) -> bool:
        """Check if agent has a specific capability."""
        for cap in self.capabilities:
            if cap.name == name:
                if min_version is None:
                    return True
                return cap.version >= min_version
        return False

    def add_peer(self, peer_id: str) -> None:
        """Add a known peer agent."""
        if peer_id not in self.coordination.peers:
            self.coordination.peers.append(peer_id)
            self.updated_at = datetime.utcnow()

    def remove_peer(self, peer_id: str) -> None:
        """Remove a peer agent."""
        if peer_id in self.coordination.peers:
            self.coordination.peers.remove(peer_id)
            self.updated_at = datetime.utcnow()

    def is_available(self) -> bool:
        """Check if agent is available to accept work."""
        return self.status in (AgentStatus.IDLE, AgentStatus.WAITING)

    def is_healthy(self, max_heartbeat_age_seconds: float = 60.0) -> bool:
        """Check if agent is healthy based on heartbeat."""
        if self.status in (AgentStatus.FAILED, AgentStatus.OFFLINE):
            return False

        age = (datetime.utcnow() - self.last_heartbeat).total_seconds()
        return age <= max_heartbeat_age_seconds

    def to_dict(self) -> Dict[str, Any]:
        """
        Serialize agent state to dictionary.

        Suitable for storage in CouchDB.
        """
        return {
            "agent_id": self.agent_id,
            "status": self.status.value,
            "capabilities": [c.to_dict() for c in self.capabilities],
            "current_task": self.current_task,
            "vector_clock": self.vector_clock.to_dict(),
            "last_heartbeat": self.last_heartbeat.isoformat(),
            "resources": self.resources.to_dict(),
            "coordination": self.coordination.to_dict(),
            "metadata": self.metadata,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> AgentState:
        """
        Deserialize agent state from dictionary.

        Suitable for loading from CouchDB.
        """
        capabilities = [
            AgentCapability.from_dict(c) for c in data.get("capabilities", [])
        ]

        return cls(
            agent_id=data["agent_id"],
            status=AgentStatus(data.get("status", "initializing")),
            capabilities=capabilities,
            current_task=data.get("current_task"),
            vector_clock=VectorClock.from_dict(data.get("vector_clock", {})),
            last_heartbeat=datetime.fromisoformat(data["last_heartbeat"]),
            resources=ResourceUsage.from_dict(data.get("resources", {})),
            coordination=CoordinationState.from_dict(data.get("coordination", {})),
            metadata=data.get("metadata", {}),
            created_at=datetime.fromisoformat(data.get("created_at", data["last_heartbeat"])),
            updated_at=datetime.fromisoformat(data.get("updated_at", data["last_heartbeat"])),
        )

    def merge_with(self, other: AgentState) -> AgentState:
        """
        Merge this state with another version.

        Uses vector clock to determine which values to keep.
        Returns a new merged state.
        """
        # Determine which state is more recent
        if self.vector_clock.happens_before(other.vector_clock):
            # Other is more recent, use its values
            return other
        elif other.vector_clock.happens_before(self.vector_clock):
            # Self is more recent
            return self
        else:
            # Concurrent - merge values
            merged = AgentState(agent_id=self.agent_id)
            merged.vector_clock = self.vector_clock.copy()
            merged.vector_clock.merge(other.vector_clock)

            # Use most recent timestamp
            if self.updated_at > other.updated_at:
                merged.status = self.status
                merged.current_task = self.current_task
            else:
                merged.status = other.status
                merged.current_task = other.current_task

            # Merge capabilities (union)
            cap_dict = {c.name: c for c in self.capabilities}
            for cap in other.capabilities:
                if cap.name not in cap_dict or cap.version > cap_dict[cap.name].version:
                    cap_dict[cap.name] = cap
            merged.capabilities = list(cap_dict.values())

            # Merge peers (union)
            merged.coordination.peers = list(
                set(self.coordination.peers) | set(other.coordination.peers)
            )

            # Use max heartbeat
            merged.last_heartbeat = max(self.last_heartbeat, other.last_heartbeat)
            merged.updated_at = datetime.utcnow()

            return merged
