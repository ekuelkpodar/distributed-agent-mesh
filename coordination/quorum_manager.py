"""
Quorum Manager for Distributed Consensus.

Manages quorum calculations and membership for distributed consensus protocols.
Supports both crash fault tolerance (CFT) and Byzantine fault tolerance (BFT).

Key concepts:
- CFT Quorum: N/2 + 1 (tolerates f failures where N = 2f + 1)
- BFT Quorum: 2f + 1 (tolerates f Byzantine faults where N = 3f + 1)
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Dict, List, Optional, Set
from uuid import uuid4


class FaultToleranceMode(Enum):
    """Type of fault tolerance."""

    CRASH_FAULT_TOLERANT = "cft"  # Tolerates crash failures
    BYZANTINE_FAULT_TOLERANT = "bft"  # Tolerates Byzantine (malicious) failures


class NodeStatus(Enum):
    """Status of a node in the quorum."""

    ACTIVE = "active"
    SUSPECTED = "suspected"
    FAILED = "failed"
    JOINING = "joining"
    LEAVING = "leaving"


@dataclass
class QuorumNode:
    """
    Represents a node participating in quorum decisions.

    Attributes:
        node_id: Unique identifier for the node
        status: Current status of the node
        last_heartbeat: Time of last heartbeat received
        weight: Voting weight (default 1)
        metadata: Additional node information
    """

    node_id: str
    status: NodeStatus = NodeStatus.ACTIVE
    last_heartbeat: datetime = field(default_factory=datetime.utcnow)
    weight: int = 1
    metadata: Dict = field(default_factory=dict)

    def is_active(self) -> bool:
        """Check if node is active and can participate in quorum."""
        return self.status == NodeStatus.ACTIVE

    def to_dict(self) -> dict:
        """Serialize to dictionary."""
        return {
            "node_id": self.node_id,
            "status": self.status.value,
            "last_heartbeat": self.last_heartbeat.isoformat(),
            "weight": self.weight,
            "metadata": self.metadata,
        }


@dataclass
class QuorumDecision:
    """
    Result of a quorum vote.

    Attributes:
        decision_id: Unique identifier for this decision
        value: The decided value (if any)
        achieved: Whether quorum was achieved
        votes_for: Nodes that voted for
        votes_against: Nodes that voted against
        abstained: Nodes that abstained or didn't respond
        quorum_size: Required quorum size
        timestamp: When the decision was made
    """

    decision_id: str
    value: Optional[str]
    achieved: bool
    votes_for: Set[str]
    votes_against: Set[str]
    abstained: Set[str]
    quorum_size: int
    timestamp: datetime = field(default_factory=datetime.utcnow)

    @property
    def total_votes(self) -> int:
        """Total number of votes cast."""
        return len(self.votes_for) + len(self.votes_against)

    @property
    def approval_ratio(self) -> float:
        """Ratio of votes for vs total votes."""
        if self.total_votes == 0:
            return 0.0
        return len(self.votes_for) / self.total_votes


class QuorumManager:
    """
    Manages quorum membership and voting for distributed consensus.

    Supports both crash fault tolerance and Byzantine fault tolerance modes.

    Example:
        >>> manager = QuorumManager(mode=FaultToleranceMode.BYZANTINE_FAULT_TOLERANT)
        >>> manager.add_node("node-1")
        >>> manager.add_node("node-2")
        >>> manager.add_node("node-3")
        >>> manager.add_node("node-4")
        >>> print(f"Quorum size: {manager.get_quorum_size()}")  # 3 for 4 nodes in BFT
    """

    def __init__(
        self,
        mode: FaultToleranceMode = FaultToleranceMode.BYZANTINE_FAULT_TOLERANT,
        heartbeat_timeout: float = 30.0,
        failure_threshold: int = 3,
    ):
        """
        Initialize quorum manager.

        Args:
            mode: Fault tolerance mode (CFT or BFT)
            heartbeat_timeout: Seconds before node is suspected
            failure_threshold: Missed heartbeats before node is marked failed
        """
        self.mode = mode
        self.heartbeat_timeout = heartbeat_timeout
        self.failure_threshold = failure_threshold

        self.nodes: Dict[str, QuorumNode] = {}
        self.decisions: Dict[str, QuorumDecision] = {}
        self._lock = asyncio.Lock()

    @property
    def total_nodes(self) -> int:
        """Total number of nodes in the quorum."""
        return len(self.nodes)

    @property
    def active_nodes(self) -> int:
        """Number of currently active nodes."""
        return sum(1 for n in self.nodes.values() if n.is_active())

    def get_max_failures(self) -> int:
        """
        Calculate maximum failures that can be tolerated.

        For CFT: f where N = 2f + 1, so f = (N - 1) / 2
        For BFT: f where N = 3f + 1, so f = (N - 1) / 3
        """
        n = self.active_nodes
        if n == 0:
            return 0

        if self.mode == FaultToleranceMode.CRASH_FAULT_TOLERANT:
            return (n - 1) // 2
        else:  # BFT
            return (n - 1) // 3

    def get_quorum_size(self) -> int:
        """
        Calculate required quorum size.

        For CFT: N/2 + 1 (simple majority)
        For BFT: 2f + 1 where f is max Byzantine faults
        """
        n = self.active_nodes
        if n == 0:
            return 0

        if self.mode == FaultToleranceMode.CRASH_FAULT_TOLERANT:
            return (n // 2) + 1
        else:  # BFT
            f = self.get_max_failures()
            return 2 * f + 1

    def get_min_nodes_required(self) -> int:
        """
        Minimum nodes required for any fault tolerance.

        For CFT: 3 nodes (tolerates 1 failure)
        For BFT: 4 nodes (tolerates 1 Byzantine fault)
        """
        if self.mode == FaultToleranceMode.CRASH_FAULT_TOLERANT:
            return 3
        else:
            return 4

    def has_quorum(self) -> bool:
        """Check if we currently have enough active nodes for quorum."""
        return self.active_nodes >= self.get_quorum_size()

    def can_tolerate_failures(self, num_failures: int) -> bool:
        """Check if we can tolerate a given number of failures."""
        return num_failures <= self.get_max_failures()

    async def add_node(
        self, node_id: str, weight: int = 1, metadata: Optional[Dict] = None
    ) -> QuorumNode:
        """
        Add a new node to the quorum.

        Args:
            node_id: Unique identifier for the node
            weight: Voting weight
            metadata: Additional node information

        Returns:
            The created QuorumNode
        """
        async with self._lock:
            if node_id in self.nodes:
                raise ValueError(f"Node {node_id} already exists")

            node = QuorumNode(
                node_id=node_id,
                status=NodeStatus.JOINING,
                weight=weight,
                metadata=metadata or {},
            )
            self.nodes[node_id] = node

            # Immediately activate if we have capacity
            node.status = NodeStatus.ACTIVE

            return node

    async def remove_node(self, node_id: str) -> bool:
        """
        Remove a node from the quorum.

        Args:
            node_id: ID of node to remove

        Returns:
            True if removed, False if not found
        """
        async with self._lock:
            if node_id not in self.nodes:
                return False

            # Mark as leaving first
            self.nodes[node_id].status = NodeStatus.LEAVING
            del self.nodes[node_id]
            return True

    async def record_heartbeat(self, node_id: str) -> bool:
        """
        Record a heartbeat from a node.

        Args:
            node_id: ID of the node

        Returns:
            True if recorded, False if node not found
        """
        async with self._lock:
            if node_id not in self.nodes:
                return False

            node = self.nodes[node_id]
            node.last_heartbeat = datetime.utcnow()

            # Revive suspected/failed nodes
            if node.status in (NodeStatus.SUSPECTED, NodeStatus.FAILED):
                node.status = NodeStatus.ACTIVE

            return True

    async def check_node_health(self) -> List[str]:
        """
        Check health of all nodes based on heartbeat timeout.

        Returns:
            List of node IDs that changed status
        """
        async with self._lock:
            now = datetime.utcnow()
            changed = []

            for node_id, node in self.nodes.items():
                if node.status not in (NodeStatus.ACTIVE, NodeStatus.SUSPECTED):
                    continue

                age = (now - node.last_heartbeat).total_seconds()

                if age > self.heartbeat_timeout * self.failure_threshold:
                    if node.status != NodeStatus.FAILED:
                        node.status = NodeStatus.FAILED
                        changed.append(node_id)
                elif age > self.heartbeat_timeout:
                    if node.status != NodeStatus.SUSPECTED:
                        node.status = NodeStatus.SUSPECTED
                        changed.append(node_id)

            return changed

    async def vote(
        self,
        decision_id: str,
        value: str,
        votes_for: Set[str],
        votes_against: Optional[Set[str]] = None,
    ) -> QuorumDecision:
        """
        Record votes and determine if quorum is achieved.

        Args:
            decision_id: Unique ID for this decision
            value: The value being voted on
            votes_for: Set of node IDs voting for
            votes_against: Set of node IDs voting against

        Returns:
            QuorumDecision with the result
        """
        async with self._lock:
            votes_against = votes_against or set()

            # Filter to only active nodes
            active_node_ids = {n.node_id for n in self.nodes.values() if n.is_active()}
            valid_for = votes_for & active_node_ids
            valid_against = votes_against & active_node_ids

            # Calculate abstained
            all_voters = valid_for | valid_against
            abstained = active_node_ids - all_voters

            # Check if quorum achieved
            quorum_size = self.get_quorum_size()
            achieved = len(valid_for) >= quorum_size

            decision = QuorumDecision(
                decision_id=decision_id,
                value=value if achieved else None,
                achieved=achieved,
                votes_for=valid_for,
                votes_against=valid_against,
                abstained=abstained,
                quorum_size=quorum_size,
            )

            self.decisions[decision_id] = decision
            return decision

    def get_active_node_ids(self) -> Set[str]:
        """Get IDs of all active nodes."""
        return {n.node_id for n in self.nodes.values() if n.is_active()}

    def get_node(self, node_id: str) -> Optional[QuorumNode]:
        """Get a node by ID."""
        return self.nodes.get(node_id)

    def get_status_summary(self) -> Dict[str, int]:
        """Get count of nodes by status."""
        summary: Dict[str, int] = {}
        for node in self.nodes.values():
            status = node.status.value
            summary[status] = summary.get(status, 0) + 1
        return summary

    def to_dict(self) -> dict:
        """Serialize quorum state."""
        return {
            "mode": self.mode.value,
            "total_nodes": self.total_nodes,
            "active_nodes": self.active_nodes,
            "quorum_size": self.get_quorum_size(),
            "max_failures": self.get_max_failures(),
            "has_quorum": self.has_quorum(),
            "nodes": {k: v.to_dict() for k, v in self.nodes.items()},
        }
