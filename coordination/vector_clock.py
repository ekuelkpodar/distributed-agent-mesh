"""
Vector Clock Implementation for Distributed Causality Tracking.

Vector clocks provide a mechanism for tracking causality in distributed systems.
Each agent maintains a vector of logical timestamps, one for each known agent.
This allows determining if events are causally related or concurrent.

Key operations:
- increment(): Called on local events
- update(other): Called when receiving a message
- happens_before(other): Check if this event causally precedes another
- concurrent(other): Check if events are concurrent (no causal relationship)

References:
- Lamport, L. (1978). "Time, Clocks, and the Ordering of Events in a Distributed System"
- Fidge, C. J. (1988). "Timestamps in Message-Passing Systems That Preserve the Partial Ordering"
"""

from __future__ import annotations

import json
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, Optional, Set


@dataclass
class VectorClock:
    """
    Implements vector clocks for distributed causality tracking.

    Each agent maintains a vector of logical timestamps, one entry per known agent.
    The clock captures the "happened-before" relationship between distributed events.

    Attributes:
        clock: Dictionary mapping agent IDs to their logical timestamps
        agent_id: The ID of the agent owning this clock

    Example:
        >>> clock_a = VectorClock(agent_id="agent-1")
        >>> clock_a.increment()
        VectorClock(clock={'agent-1': 1}, agent_id='agent-1')

        >>> clock_b = VectorClock(agent_id="agent-2")
        >>> clock_b.increment()
        >>> clock_b.update(clock_a)  # agent-2 receives message from agent-1
        VectorClock(clock={'agent-1': 1, 'agent-2': 2}, agent_id='agent-2')
    """

    clock: Dict[str, int] = field(default_factory=dict)
    agent_id: str = ""

    def __post_init__(self) -> None:
        """Initialize the agent's own clock entry if not present."""
        if self.agent_id and self.agent_id not in self.clock:
            self.clock[self.agent_id] = 0

    def increment(self) -> VectorClock:
        """
        Increment this agent's logical clock on a local event.

        Should be called whenever the agent performs a local action
        that other agents might need to order causally.

        Returns:
            self for method chaining
        """
        self.clock[self.agent_id] = self.clock.get(self.agent_id, 0) + 1
        return self

    def update(self, other: VectorClock) -> VectorClock:
        """
        Merge with a received vector clock and increment own counter.

        Called when receiving a message from another agent. Takes the
        component-wise maximum of both clocks, then increments own counter.

        Args:
            other: The vector clock received from another agent

        Returns:
            self for method chaining
        """
        # Take max of each component
        all_agents = set(self.clock.keys()) | set(other.clock.keys())
        for agent in all_agents:
            self_time = self.clock.get(agent, 0)
            other_time = other.clock.get(agent, 0)
            self.clock[agent] = max(self_time, other_time)

        # Increment own counter (receiving is an event)
        self.increment()
        return self

    def merge(self, other: VectorClock) -> VectorClock:
        """
        Merge with another vector clock without incrementing.

        Useful for conflict resolution where we want to combine
        knowledge from multiple sources without counting it as a new event.

        Args:
            other: The vector clock to merge with

        Returns:
            self for method chaining
        """
        all_agents = set(self.clock.keys()) | set(other.clock.keys())
        for agent in all_agents:
            self_time = self.clock.get(agent, 0)
            other_time = other.clock.get(agent, 0)
            self.clock[agent] = max(self_time, other_time)
        return self

    def happens_before(self, other: VectorClock) -> bool:
        """
        Check if this clock causally precedes another.

        Returns True if and only if:
        - All components of self are <= corresponding components of other
        - At least one component of self is < corresponding component of other

        This means the event at self happened before the event at other,
        and potentially caused it.

        Args:
            other: The vector clock to compare against

        Returns:
            True if self happened before other (self -> other)
        """
        all_agents = set(self.clock.keys()) | set(other.clock.keys())

        all_le = all(
            self.clock.get(agent, 0) <= other.clock.get(agent, 0) for agent in all_agents
        )
        some_lt = any(
            self.clock.get(agent, 0) < other.clock.get(agent, 0) for agent in all_agents
        )

        return all_le and some_lt

    def concurrent(self, other: VectorClock) -> bool:
        """
        Check if two events are concurrent (no causal relationship).

        Events are concurrent if neither happened before the other.
        This indicates a potential conflict that needs resolution.

        Args:
            other: The vector clock to compare against

        Returns:
            True if the events are concurrent
        """
        return not self.happens_before(other) and not other.happens_before(self)

    def __eq__(self, other: object) -> bool:
        """Check if two vector clocks are equal."""
        if not isinstance(other, VectorClock):
            return NotImplemented

        all_agents = set(self.clock.keys()) | set(other.clock.keys())
        return all(
            self.clock.get(agent, 0) == other.clock.get(agent, 0) for agent in all_agents
        )

    def __le__(self, other: VectorClock) -> bool:
        """Check if self <= other (self happened before or equal to other)."""
        all_agents = set(self.clock.keys()) | set(other.clock.keys())
        return all(
            self.clock.get(agent, 0) <= other.clock.get(agent, 0) for agent in all_agents
        )

    def __lt__(self, other: VectorClock) -> bool:
        """Check if self < other (self happened strictly before other)."""
        return self.happens_before(other)

    def __ge__(self, other: VectorClock) -> bool:
        """Check if self >= other."""
        return other <= self

    def __gt__(self, other: VectorClock) -> bool:
        """Check if self > other."""
        return other < self

    def __hash__(self) -> int:
        """Make vector clock hashable for use in sets/dicts."""
        return hash(tuple(sorted(self.clock.items())))

    def get(self, agent_id: str) -> int:
        """Get the logical time for a specific agent."""
        return self.clock.get(agent_id, 0)

    def set(self, agent_id: str, time: int) -> None:
        """Set the logical time for a specific agent."""
        self.clock[agent_id] = time

    @property
    def agents(self) -> Set[str]:
        """Get the set of all agents known to this clock."""
        return set(self.clock.keys())

    @property
    def max_time(self) -> int:
        """Get the maximum logical time across all agents."""
        return max(self.clock.values()) if self.clock else 0

    @property
    def sum_time(self) -> int:
        """Get the sum of all logical times (total events seen)."""
        return sum(self.clock.values())

    def copy(self) -> VectorClock:
        """Create a deep copy of this vector clock."""
        return VectorClock(clock=deepcopy(self.clock), agent_id=self.agent_id)

    def to_dict(self) -> Dict[str, Any]:
        """
        Serialize vector clock to dictionary for storage/transmission.

        Returns:
            Dictionary representation of the vector clock
        """
        return {"clock": self.clock.copy(), "agent_id": self.agent_id}

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> VectorClock:
        """
        Deserialize vector clock from dictionary.

        Args:
            data: Dictionary containing clock and agent_id

        Returns:
            New VectorClock instance
        """
        return cls(clock=data.get("clock", {}), agent_id=data.get("agent_id", ""))

    def to_json(self) -> str:
        """Serialize to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> VectorClock:
        """Deserialize from JSON string."""
        return cls.from_dict(json.loads(json_str))

    def __repr__(self) -> str:
        """String representation for debugging."""
        return f"VectorClock(clock={self.clock}, agent_id='{self.agent_id}')"

    def __str__(self) -> str:
        """Human-readable string representation."""
        entries = ", ".join(f"{k}:{v}" for k, v in sorted(self.clock.items()))
        return f"VC[{entries}]"


def compare_clocks(clock_a: VectorClock, clock_b: VectorClock) -> str:
    """
    Compare two vector clocks and return their relationship.

    Args:
        clock_a: First vector clock
        clock_b: Second vector clock

    Returns:
        One of: "before", "after", "equal", "concurrent"
    """
    if clock_a == clock_b:
        return "equal"
    elif clock_a.happens_before(clock_b):
        return "before"
    elif clock_b.happens_before(clock_a):
        return "after"
    else:
        return "concurrent"


def merge_clocks(*clocks: VectorClock) -> VectorClock:
    """
    Merge multiple vector clocks into one.

    Creates a new clock with the component-wise maximum of all input clocks.

    Args:
        *clocks: Variable number of vector clocks to merge

    Returns:
        New VectorClock with merged timestamps
    """
    if not clocks:
        return VectorClock()

    result = VectorClock(agent_id=clocks[0].agent_id)
    for clock in clocks:
        result.merge(clock)

    return result
