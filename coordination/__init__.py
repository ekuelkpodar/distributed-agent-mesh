"""
Coordination module for distributed agent mesh.

This module provides distributed coordination primitives:
- Vector clocks for causality tracking
- PBFT consensus for Byzantine fault tolerance
- Conflict resolution strategies
- Quorum management
"""

from coordination.vector_clock import VectorClock
from coordination.causality_tracker import CausalityTracker
from coordination.conflict_resolver import ConflictResolver, ConflictResolutionStrategy

__all__ = [
    "VectorClock",
    "CausalityTracker",
    "ConflictResolver",
    "ConflictResolutionStrategy",
]
