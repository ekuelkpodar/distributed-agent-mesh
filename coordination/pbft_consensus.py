"""
Practical Byzantine Fault Tolerance (PBFT) Consensus Implementation.

Implements the PBFT consensus protocol for Byzantine fault-tolerant
coordination in the distributed agent mesh. Tolerates up to f Byzantine
(malicious/faulty) nodes where N >= 3f + 1.

The protocol has three phases:
1. PRE-PREPARE: Primary proposes a request
2. PREPARE: Replicas acknowledge the proposal
3. COMMIT: Nodes commit to the agreed value

References:
- Castro, M., & Liskov, B. (1999). "Practical Byzantine Fault Tolerance"
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set
from uuid import uuid4

import structlog

from messaging.nats_client import NATSClient, Message


logger = structlog.get_logger(__name__)


class PBFTMessageType(Enum):
    """Types of PBFT protocol messages."""

    REQUEST = "request"
    PRE_PREPARE = "pre-prepare"
    PREPARE = "prepare"
    COMMIT = "commit"
    REPLY = "reply"
    VIEW_CHANGE = "view-change"
    NEW_VIEW = "new-view"
    CHECKPOINT = "checkpoint"


class ConsensusState(Enum):
    """State of a consensus request."""

    PENDING = "pending"
    PRE_PREPARED = "pre-prepared"
    PREPARED = "prepared"
    COMMITTED = "committed"
    EXECUTED = "executed"
    FAILED = "failed"


@dataclass
class PBFTMessage:
    """
    PBFT protocol message.

    Attributes:
        type: Message type
        view: Current view number
        sequence: Sequence number
        digest: Hash of the request
        sender_id: Node that sent the message
        request_data: Original request (for PRE-PREPARE)
        timestamp: Message timestamp
        signature: Cryptographic signature (placeholder)
    """

    type: PBFTMessageType
    view: int
    sequence: int
    digest: str
    sender_id: str
    request_data: Optional[Dict[str, Any]] = None
    timestamp: datetime = field(default_factory=datetime.utcnow)
    signature: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "type": self.type.value,
            "view": self.view,
            "sequence": self.sequence,
            "digest": self.digest,
            "sender_id": self.sender_id,
            "request_data": self.request_data,
            "timestamp": self.timestamp.isoformat(),
            "signature": self.signature,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> PBFTMessage:
        """Deserialize from dictionary."""
        return cls(
            type=PBFTMessageType(data["type"]),
            view=data["view"],
            sequence=data["sequence"],
            digest=data["digest"],
            sender_id=data["sender_id"],
            request_data=data.get("request_data"),
            timestamp=datetime.fromisoformat(data["timestamp"]),
            signature=data.get("signature"),
        )


@dataclass
class ConsensusRequest:
    """
    Tracks state of a consensus request.

    Attributes:
        request_id: Unique request identifier
        sequence: Assigned sequence number
        request_data: The request being agreed upon
        digest: Hash of the request
        state: Current consensus state
        pre_prepare: PRE-PREPARE message received
        prepares: Set of PREPARE messages received
        commits: Set of COMMIT messages received
        result: Execution result
        created_at: When request was created
    """

    request_id: str
    sequence: int
    request_data: Dict[str, Any]
    digest: str
    state: ConsensusState = ConsensusState.PENDING
    pre_prepare: Optional[PBFTMessage] = None
    prepares: Set[str] = field(default_factory=set)  # Sender IDs
    commits: Set[str] = field(default_factory=set)  # Sender IDs
    result: Optional[Any] = None
    created_at: datetime = field(default_factory=datetime.utcnow)


class PBFTNode:
    """
    PBFT consensus node implementation.

    Implements the PBFT protocol for Byzantine fault-tolerant consensus.

    Example:
        >>> node = PBFTNode(
        ...     node_id="node-1",
        ...     total_nodes=4,
        ...     nats_client=nats,
        ...     execute_callback=execute_request,
        ... )
        >>> await node.start()
        >>> result = await node.propose_request({"action": "update", "value": 42})
    """

    def __init__(
        self,
        node_id: str,
        total_nodes: int,
        nats_client: NATSClient,
        execute_callback: Callable[[Dict[str, Any]], Awaitable[Any]],
        view_change_timeout: float = 30.0,
        checkpoint_interval: int = 100,
    ):
        """
        Initialize PBFT node.

        Args:
            node_id: Unique node identifier
            total_nodes: Total nodes in the network
            nats_client: NATS client for messaging
            execute_callback: Callback to execute agreed requests
            view_change_timeout: Timeout before triggering view change
            checkpoint_interval: Sequence interval for checkpoints
        """
        self.node_id = node_id
        self.total_nodes = total_nodes
        self.nats = nats_client
        self.execute_callback = execute_callback
        self.view_change_timeout = view_change_timeout
        self.checkpoint_interval = checkpoint_interval

        # Protocol state
        self.view = 0
        self.sequence = 0
        self.last_executed = 0

        # Byzantine fault tolerance parameters
        # f = max faults where N >= 3f + 1
        self.f = (total_nodes - 1) // 3

        # Request tracking
        self._requests: Dict[int, ConsensusRequest] = {}  # sequence -> request
        self._pending_proposals: Dict[str, asyncio.Future] = {}  # request_id -> future

        # View change state
        self._view_change_timer: Optional[asyncio.Task] = None
        self._view_change_votes: Dict[int, Set[str]] = {}  # view -> voters

        # Running state
        self._running = False
        self._lock = asyncio.Lock()

    @property
    def is_primary(self) -> bool:
        """Check if this node is the primary for current view."""
        # Primary is determined by view number modulo total nodes
        # Node IDs are assumed to be "node-0", "node-1", etc.
        try:
            node_num = int(self.node_id.split("-")[-1])
            return (self.view % self.total_nodes) == node_num
        except (ValueError, IndexError):
            # Fallback: hash-based selection
            node_hash = hash(self.node_id) % self.total_nodes
            return (self.view % self.total_nodes) == node_hash

    @property
    def quorum_size(self) -> int:
        """Minimum votes needed for quorum (2f + 1)."""
        return 2 * self.f + 1

    @property
    def primary_id(self) -> str:
        """Get ID of current primary node."""
        return f"node-{self.view % self.total_nodes}"

    async def start(self) -> None:
        """Start PBFT node."""
        self._running = True

        # Subscribe to consensus messages
        await self.nats.subscribe(
            "consensus.pre-prepare",
            handler=self._handle_pre_prepare,
        )
        await self.nats.subscribe(
            "consensus.prepare",
            handler=self._handle_prepare,
        )
        await self.nats.subscribe(
            "consensus.commit",
            handler=self._handle_commit,
        )
        await self.nats.subscribe(
            "consensus.view-change",
            handler=self._handle_view_change,
        )
        await self.nats.subscribe(
            "consensus.new-view",
            handler=self._handle_new_view,
        )

        logger.info(
            "pbft_node_started",
            node_id=self.node_id,
            is_primary=self.is_primary,
            f=self.f,
            quorum=self.quorum_size,
        )

    async def stop(self) -> None:
        """Stop PBFT node."""
        self._running = False

        if self._view_change_timer:
            self._view_change_timer.cancel()

        # Cancel pending proposals
        for future in self._pending_proposals.values():
            if not future.done():
                future.cancel()

        logger.info("pbft_node_stopped", node_id=self.node_id)

    async def propose_request(
        self,
        request_data: Dict[str, Any],
        timeout: float = 60.0,
    ) -> Optional[Any]:
        """
        Propose a request for consensus (client entry point).

        Only the primary can initiate proposals. Non-primaries
        forward to the primary.

        Args:
            request_data: Request to achieve consensus on
            timeout: Consensus timeout in seconds

        Returns:
            Execution result if consensus achieved, None otherwise
        """
        request_id = str(uuid4())

        if not self.is_primary:
            # Forward to primary (simplified - in practice would use client)
            logger.debug("forwarding_to_primary", request_id=request_id)
            await self.nats.publish(
                f"consensus.request.{self.primary_id}",
                {"request_id": request_id, "data": request_data},
            )
            return None

        # Primary initiates consensus
        async with self._lock:
            self.sequence += 1
            seq = self.sequence

        digest = self._compute_digest(request_data)

        # Create request record
        request = ConsensusRequest(
            request_id=request_id,
            sequence=seq,
            request_data=request_data,
            digest=digest,
        )
        self._requests[seq] = request

        # Create result future
        future: asyncio.Future = asyncio.Future()
        self._pending_proposals[request_id] = future

        # Send PRE-PREPARE
        pre_prepare = PBFTMessage(
            type=PBFTMessageType.PRE_PREPARE,
            view=self.view,
            sequence=seq,
            digest=digest,
            sender_id=self.node_id,
            request_data=request_data,
        )

        request.pre_prepare = pre_prepare
        request.state = ConsensusState.PRE_PREPARED

        await self._broadcast("consensus.pre-prepare", pre_prepare)

        logger.info(
            "pre_prepare_sent",
            sequence=seq,
            digest=digest[:16],
        )

        # Wait for consensus
        try:
            result = await asyncio.wait_for(future, timeout=timeout)
            return result
        except asyncio.TimeoutError:
            logger.warning("consensus_timeout", request_id=request_id)
            await self._start_view_change()
            return None
        finally:
            self._pending_proposals.pop(request_id, None)

    async def _handle_pre_prepare(self, msg: Message) -> None:
        """Handle PRE-PREPARE message from primary."""
        pbft_msg = PBFTMessage.from_dict(msg.data)

        # Validate message
        if not self._validate_pre_prepare(pbft_msg):
            return

        async with self._lock:
            seq = pbft_msg.sequence

            # Create or update request record
            if seq not in self._requests:
                self._requests[seq] = ConsensusRequest(
                    request_id=str(uuid4()),
                    sequence=seq,
                    request_data=pbft_msg.request_data or {},
                    digest=pbft_msg.digest,
                )

            request = self._requests[seq]
            request.pre_prepare = pbft_msg
            request.state = ConsensusState.PRE_PREPARED

        # Send PREPARE
        prepare = PBFTMessage(
            type=PBFTMessageType.PREPARE,
            view=pbft_msg.view,
            sequence=seq,
            digest=pbft_msg.digest,
            sender_id=self.node_id,
        )

        await self._broadcast("consensus.prepare", prepare)

        logger.debug(
            "prepare_sent",
            sequence=seq,
            in_response_to=pbft_msg.sender_id,
        )

    async def _handle_prepare(self, msg: Message) -> None:
        """Handle PREPARE message."""
        pbft_msg = PBFTMessage.from_dict(msg.data)

        if not self._validate_prepare(pbft_msg):
            return

        async with self._lock:
            seq = pbft_msg.sequence

            if seq not in self._requests:
                return

            request = self._requests[seq]
            request.prepares.add(pbft_msg.sender_id)

            # Check if we have quorum (2f + 1 PREPAREs including our own)
            if len(request.prepares) >= self.quorum_size:
                if request.state == ConsensusState.PRE_PREPARED:
                    request.state = ConsensusState.PREPARED

                    # Send COMMIT
                    commit = PBFTMessage(
                        type=PBFTMessageType.COMMIT,
                        view=self.view,
                        sequence=seq,
                        digest=request.digest,
                        sender_id=self.node_id,
                    )

                    await self._broadcast("consensus.commit", commit)

                    logger.debug(
                        "prepared_quorum_reached",
                        sequence=seq,
                        prepares=len(request.prepares),
                    )

    async def _handle_commit(self, msg: Message) -> None:
        """Handle COMMIT message."""
        pbft_msg = PBFTMessage.from_dict(msg.data)

        if not self._validate_commit(pbft_msg):
            return

        async with self._lock:
            seq = pbft_msg.sequence

            if seq not in self._requests:
                return

            request = self._requests[seq]
            request.commits.add(pbft_msg.sender_id)

            # Check if we have commit quorum (2f + 1 COMMITs)
            if len(request.commits) >= self.quorum_size:
                if request.state == ConsensusState.PREPARED:
                    request.state = ConsensusState.COMMITTED

                    # Execute in order
                    await self._try_execute_requests()

    async def _try_execute_requests(self) -> None:
        """Execute committed requests in sequence order."""
        while True:
            next_seq = self.last_executed + 1

            if next_seq not in self._requests:
                break

            request = self._requests[next_seq]

            if request.state != ConsensusState.COMMITTED:
                break

            # Execute the request
            try:
                result = await self.execute_callback(request.request_data)
                request.result = result
                request.state = ConsensusState.EXECUTED
                self.last_executed = next_seq

                logger.info(
                    "request_executed",
                    sequence=next_seq,
                    request_id=request.request_id,
                )

                # Resolve pending proposal future
                future = self._pending_proposals.get(request.request_id)
                if future and not future.done():
                    future.set_result(result)

            except Exception as e:
                logger.error(
                    "execution_failed",
                    sequence=next_seq,
                    error=str(e),
                )
                request.state = ConsensusState.FAILED

            # Checkpoint if needed
            if next_seq % self.checkpoint_interval == 0:
                await self._create_checkpoint(next_seq)

    async def _start_view_change(self) -> None:
        """Initiate view change protocol."""
        new_view = self.view + 1

        logger.warning(
            "starting_view_change",
            current_view=self.view,
            new_view=new_view,
        )

        view_change = PBFTMessage(
            type=PBFTMessageType.VIEW_CHANGE,
            view=new_view,
            sequence=self.last_executed,
            digest="",
            sender_id=self.node_id,
        )

        await self._broadcast("consensus.view-change", view_change)

    async def _handle_view_change(self, msg: Message) -> None:
        """Handle VIEW-CHANGE message."""
        pbft_msg = PBFTMessage.from_dict(msg.data)
        new_view = pbft_msg.view

        if new_view not in self._view_change_votes:
            self._view_change_votes[new_view] = set()

        self._view_change_votes[new_view].add(pbft_msg.sender_id)

        # Check if we have enough view change votes
        if len(self._view_change_votes[new_view]) >= self.quorum_size:
            # Adopt new view
            self.view = new_view

            # New primary sends NEW-VIEW
            if self.is_primary:
                new_view_msg = PBFTMessage(
                    type=PBFTMessageType.NEW_VIEW,
                    view=new_view,
                    sequence=self.last_executed,
                    digest="",
                    sender_id=self.node_id,
                )

                await self._broadcast("consensus.new-view", new_view_msg)

            logger.info(
                "view_changed",
                new_view=new_view,
                is_primary=self.is_primary,
            )

    async def _handle_new_view(self, msg: Message) -> None:
        """Handle NEW-VIEW message."""
        pbft_msg = PBFTMessage.from_dict(msg.data)

        # Validate it's from the new primary
        expected_primary = f"node-{pbft_msg.view % self.total_nodes}"
        if pbft_msg.sender_id != expected_primary:
            return

        # Adopt new view
        self.view = pbft_msg.view

        logger.info("new_view_adopted", view=self.view)

    async def _create_checkpoint(self, sequence: int) -> None:
        """Create a checkpoint for garbage collection."""
        checkpoint = PBFTMessage(
            type=PBFTMessageType.CHECKPOINT,
            view=self.view,
            sequence=sequence,
            digest=str(sequence),
            sender_id=self.node_id,
        )

        await self._broadcast("consensus.checkpoint", checkpoint)

        # Clean up old requests
        for seq in list(self._requests.keys()):
            if seq < sequence - self.checkpoint_interval:
                del self._requests[seq]

        logger.debug("checkpoint_created", sequence=sequence)

    def _validate_pre_prepare(self, msg: PBFTMessage) -> bool:
        """Validate PRE-PREPARE message."""
        # Must be from primary
        expected_primary = f"node-{msg.view % self.total_nodes}"
        if msg.sender_id != expected_primary:
            return False

        # View must match
        if msg.view != self.view:
            return False

        # Sequence must be reasonable
        if msg.sequence <= self.last_executed:
            return False

        # Verify digest
        if msg.request_data:
            expected_digest = self._compute_digest(msg.request_data)
            if msg.digest != expected_digest:
                return False

        return True

    def _validate_prepare(self, msg: PBFTMessage) -> bool:
        """Validate PREPARE message."""
        if msg.view != self.view:
            return False

        if msg.sequence <= self.last_executed:
            return False

        return True

    def _validate_commit(self, msg: PBFTMessage) -> bool:
        """Validate COMMIT message."""
        if msg.view != self.view:
            return False

        if msg.sequence <= self.last_executed:
            return False

        return True

    def _compute_digest(self, data: Dict[str, Any]) -> str:
        """Compute cryptographic digest of data."""
        json_str = json.dumps(data, sort_keys=True)
        return hashlib.sha256(json_str.encode()).hexdigest()

    async def _broadcast(self, subject: str, msg: PBFTMessage) -> None:
        """Broadcast message to all nodes."""
        await self.nats.publish(subject, msg.to_dict())

    def get_status(self) -> Dict[str, Any]:
        """Get current PBFT node status."""
        return {
            "node_id": self.node_id,
            "view": self.view,
            "sequence": self.sequence,
            "last_executed": self.last_executed,
            "is_primary": self.is_primary,
            "total_nodes": self.total_nodes,
            "f": self.f,
            "quorum_size": self.quorum_size,
            "pending_requests": len(self._requests),
        }
