"""
Conflict Resolution Strategies for Distributed State.

Provides multiple strategies for resolving conflicts when concurrent
updates occur in the distributed agent mesh. Supports:

- Last-Write-Wins (LWW): Simple timestamp-based resolution
- Vector Clock Based: Causality-aware merge
- Custom Merge Functions: Domain-specific resolution logic
- Multi-Value (CRDT-style): Preserve all concurrent values
"""

from __future__ import annotations

import hashlib
import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, Generic, List, Optional, TypeVar

from coordination.vector_clock import VectorClock


T = TypeVar("T")


class ConflictResolutionStrategy(Enum):
    """Available conflict resolution strategies."""

    LAST_WRITE_WINS = "lww"
    VECTOR_CLOCK = "vector_clock"
    CUSTOM_MERGE = "custom_merge"
    MULTI_VALUE = "multi_value"
    HIGHEST_PRIORITY = "highest_priority"


@dataclass
class ConflictingState:
    """
    Represents a state value with its metadata for conflict resolution.

    Attributes:
        value: The actual state value
        vector_clock: Vector clock at time of write
        timestamp: Wall-clock timestamp
        agent_id: Agent that made this write
        revision: Document revision (for CouchDB compatibility)
        priority: Optional priority for priority-based resolution
    """

    value: Any
    vector_clock: VectorClock
    timestamp: datetime
    agent_id: str
    revision: Optional[str] = None
    priority: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "value": self.value,
            "vector_clock": self.vector_clock.to_dict(),
            "timestamp": self.timestamp.isoformat(),
            "agent_id": self.agent_id,
            "revision": self.revision,
            "priority": self.priority,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> ConflictingState:
        """Deserialize from dictionary."""
        return cls(
            value=data["value"],
            vector_clock=VectorClock.from_dict(data["vector_clock"]),
            timestamp=datetime.fromisoformat(data["timestamp"]),
            agent_id=data["agent_id"],
            revision=data.get("revision"),
            priority=data.get("priority", 0),
            metadata=data.get("metadata", {}),
        )


@dataclass
class ResolutionResult:
    """
    Result of conflict resolution.

    Attributes:
        resolved_value: The final resolved value
        strategy_used: Which strategy was applied
        merged_clock: Combined vector clock after resolution
        conflict_detected: Whether a conflict was actually detected
        resolution_metadata: Additional info about the resolution
    """

    resolved_value: Any
    strategy_used: ConflictResolutionStrategy
    merged_clock: VectorClock
    conflict_detected: bool
    resolution_metadata: Dict[str, Any] = field(default_factory=dict)


class ConflictResolver:
    """
    Resolves conflicts between concurrent state updates.

    Supports multiple resolution strategies and custom merge functions.

    Example:
        >>> resolver = ConflictResolver(strategy=ConflictResolutionStrategy.LAST_WRITE_WINS)
        >>> result = resolver.resolve([state_a, state_b])
        >>> print(result.resolved_value)
    """

    def __init__(
        self,
        strategy: ConflictResolutionStrategy = ConflictResolutionStrategy.LAST_WRITE_WINS,
        custom_merge_fn: Optional[Callable[[List[ConflictingState]], Any]] = None,
    ):
        """
        Initialize conflict resolver.

        Args:
            strategy: Resolution strategy to use
            custom_merge_fn: Custom merge function for CUSTOM_MERGE strategy
        """
        self.strategy = strategy
        self.custom_merge_fn = custom_merge_fn

        # Strategy implementations
        self._strategies: Dict[
            ConflictResolutionStrategy, Callable[[List[ConflictingState]], ResolutionResult]
        ] = {
            ConflictResolutionStrategy.LAST_WRITE_WINS: self._resolve_lww,
            ConflictResolutionStrategy.VECTOR_CLOCK: self._resolve_vector_clock,
            ConflictResolutionStrategy.CUSTOM_MERGE: self._resolve_custom,
            ConflictResolutionStrategy.MULTI_VALUE: self._resolve_multi_value,
            ConflictResolutionStrategy.HIGHEST_PRIORITY: self._resolve_priority,
        }

    def resolve(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Resolve conflicts between multiple state versions.

        Args:
            states: List of conflicting states to resolve

        Returns:
            ResolutionResult with the resolved value
        """
        if not states:
            raise ValueError("Cannot resolve empty state list")

        if len(states) == 1:
            return ResolutionResult(
                resolved_value=states[0].value,
                strategy_used=self.strategy,
                merged_clock=states[0].vector_clock.copy(),
                conflict_detected=False,
            )

        # Check if there's actually a conflict (concurrent updates)
        conflict_detected = self._detect_conflict(states)

        # Apply resolution strategy
        resolver = self._strategies.get(self.strategy)
        if not resolver:
            raise ValueError(f"Unknown strategy: {self.strategy}")

        result = resolver(states)
        result.conflict_detected = conflict_detected

        return result

    def _detect_conflict(self, states: List[ConflictingState]) -> bool:
        """Check if any states are concurrent (actual conflict)."""
        for i, state_a in enumerate(states):
            for state_b in states[i + 1 :]:
                if state_a.vector_clock.concurrent(state_b.vector_clock):
                    return True
        return False

    def _merge_clocks(self, states: List[ConflictingState]) -> VectorClock:
        """Merge all vector clocks from the states."""
        if not states:
            return VectorClock()

        merged = states[0].vector_clock.copy()
        for state in states[1:]:
            merged.merge(state.vector_clock)

        return merged

    def _resolve_lww(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Last-Write-Wins resolution.

        Selects the state with the most recent timestamp.
        Ties are broken by agent_id hash for determinism.
        """
        # Sort by timestamp (descending), then by agent_id hash for deterministic tiebreaker
        def sort_key(s: ConflictingState) -> tuple:
            agent_hash = hashlib.sha256(s.agent_id.encode()).hexdigest()
            return (s.timestamp, agent_hash)

        sorted_states = sorted(states, key=sort_key, reverse=True)
        winner = sorted_states[0]

        return ResolutionResult(
            resolved_value=winner.value,
            strategy_used=ConflictResolutionStrategy.LAST_WRITE_WINS,
            merged_clock=self._merge_clocks(states),
            conflict_detected=True,
            resolution_metadata={
                "winner_agent": winner.agent_id,
                "winner_timestamp": winner.timestamp.isoformat(),
                "candidates": len(states),
            },
        )

    def _resolve_vector_clock(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Vector clock-based resolution.

        If one state causally follows all others, use it.
        Otherwise, falls back to LWW for concurrent states.
        """
        # Find state that happens after all others
        for candidate in states:
            is_latest = all(
                other.vector_clock.happens_before(candidate.vector_clock)
                or other.vector_clock == candidate.vector_clock
                for other in states
                if other is not candidate
            )
            if is_latest:
                return ResolutionResult(
                    resolved_value=candidate.value,
                    strategy_used=ConflictResolutionStrategy.VECTOR_CLOCK,
                    merged_clock=self._merge_clocks(states),
                    conflict_detected=False,
                    resolution_metadata={
                        "resolution_type": "causal_latest",
                        "winner_agent": candidate.agent_id,
                    },
                )

        # No clear causal winner, fall back to LWW
        result = self._resolve_lww(states)
        result.strategy_used = ConflictResolutionStrategy.VECTOR_CLOCK
        result.resolution_metadata["resolution_type"] = "lww_fallback"
        return result

    def _resolve_custom(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Custom merge function resolution.

        Applies user-provided merge function to resolve conflicts.
        """
        if not self.custom_merge_fn:
            raise ValueError("Custom merge function not provided")

        merged_value = self.custom_merge_fn(states)

        return ResolutionResult(
            resolved_value=merged_value,
            strategy_used=ConflictResolutionStrategy.CUSTOM_MERGE,
            merged_clock=self._merge_clocks(states),
            conflict_detected=True,
            resolution_metadata={"merge_type": "custom"},
        )

    def _resolve_multi_value(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Multi-value resolution (CRDT-style).

        Preserves all concurrent values instead of picking one.
        Useful when all values should be retained.
        """
        # Group by whether they're concurrent or causally related
        concurrent_values = []
        seen_clocks = []

        for state in states:
            is_concurrent = True
            for seen_clock in seen_clocks:
                if not state.vector_clock.concurrent(seen_clock):
                    is_concurrent = False
                    break

            if is_concurrent or not seen_clocks:
                concurrent_values.append(state.value)
                seen_clocks.append(state.vector_clock)

        # If only one distinct value, return it directly
        if len(concurrent_values) == 1:
            return ResolutionResult(
                resolved_value=concurrent_values[0],
                strategy_used=ConflictResolutionStrategy.MULTI_VALUE,
                merged_clock=self._merge_clocks(states),
                conflict_detected=False,
            )

        return ResolutionResult(
            resolved_value=concurrent_values,
            strategy_used=ConflictResolutionStrategy.MULTI_VALUE,
            merged_clock=self._merge_clocks(states),
            conflict_detected=True,
            resolution_metadata={"value_count": len(concurrent_values)},
        )

    def _resolve_priority(self, states: List[ConflictingState]) -> ResolutionResult:
        """
        Priority-based resolution.

        Selects state with highest priority value.
        Ties broken by LWW.
        """
        # Sort by priority (descending), then by timestamp
        def sort_key(s: ConflictingState) -> tuple:
            return (s.priority, s.timestamp)

        sorted_states = sorted(states, key=sort_key, reverse=True)
        winner = sorted_states[0]

        return ResolutionResult(
            resolved_value=winner.value,
            strategy_used=ConflictResolutionStrategy.HIGHEST_PRIORITY,
            merged_clock=self._merge_clocks(states),
            conflict_detected=True,
            resolution_metadata={
                "winner_agent": winner.agent_id,
                "winner_priority": winner.priority,
            },
        )


# Predefined merge functions for common use cases

def merge_counters(states: List[ConflictingState]) -> int:
    """Merge function for counter CRDTs - sum all increments."""
    return sum(s.value for s in states if isinstance(s.value, (int, float)))


def merge_sets(states: List[ConflictingState]) -> set:
    """Merge function for set CRDTs - union all sets."""
    result = set()
    for state in states:
        if isinstance(state.value, (set, list)):
            result.update(state.value)
    return result


def merge_dicts_shallow(states: List[ConflictingState]) -> dict:
    """Merge function for dictionaries - shallow merge, LWW per key."""
    # Sort states by timestamp
    sorted_states = sorted(states, key=lambda s: s.timestamp)

    result = {}
    for state in sorted_states:
        if isinstance(state.value, dict):
            result.update(state.value)

    return result


def merge_dicts_deep(states: List[ConflictingState]) -> dict:
    """Merge function for dictionaries - deep recursive merge."""

    def deep_merge(base: dict, update: dict) -> dict:
        result = base.copy()
        for key, value in update.items():
            if key in result and isinstance(result[key], dict) and isinstance(value, dict):
                result[key] = deep_merge(result[key], value)
            else:
                result[key] = value
        return result

    # Sort states by timestamp
    sorted_states = sorted(states, key=lambda s: s.timestamp)

    result = {}
    for state in sorted_states:
        if isinstance(state.value, dict):
            result = deep_merge(result, state.value)

    return result


def merge_max(states: List[ConflictingState]) -> Any:
    """Merge function that returns the maximum value."""
    values = [s.value for s in states if s.value is not None]
    return max(values) if values else None


def merge_min(states: List[ConflictingState]) -> Any:
    """Merge function that returns the minimum value."""
    values = [s.value for s in states if s.value is not None]
    return min(values) if values else None
