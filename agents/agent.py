"""
Base Agent Implementation for Distributed Mesh.

Provides the core agent class with:
- State synchronization via CouchDB
- Event communication via NATS
- Heartbeat and health monitoring
- Coordination primitives integration
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional
from uuid import uuid4

import structlog

from agents.capability import AgentCapability
from agents.state import AgentState, AgentStatus
from coordination.vector_clock import VectorClock
from coordination.causality_tracker import CausalityTracker, EventType
from messaging.nats_client import NATSClient, Message
from storage.couchdb_client import CouchDBClient, Document


logger = structlog.get_logger(__name__)


# Type alias for event handlers
EventHandler = Callable[[Message], Awaitable[None]]


@dataclass
class AgentConfig:
    """
    Configuration for an agent.

    Attributes:
        agent_id: Unique agent identifier (auto-generated if not provided)
        heartbeat_interval: Seconds between heartbeats
        state_sync_interval: Seconds between state syncs
        discovery_timeout: Timeout for agent discovery
        max_concurrent_tasks: Maximum concurrent task execution
    """

    agent_id: Optional[str] = None
    heartbeat_interval: float = 10.0
    state_sync_interval: float = 30.0
    discovery_timeout: float = 5.0
    max_concurrent_tasks: int = 10

    def __post_init__(self) -> None:
        """Generate agent ID if not provided."""
        if not self.agent_id:
            self.agent_id = f"agent-{uuid4().hex[:8]}"


class Agent:
    """
    Base distributed agent implementation.

    Handles state synchronization, event communication, and coordination
    for agents in the distributed mesh.

    Example:
        >>> agent = Agent(
        ...     capabilities=[AgentCapability(name="data-processing", version="1.0")],
        ...     nats_client=nats_client,
        ...     couchdb_client=couchdb_client,
        ... )
        >>> await agent.start()
        >>> await agent.coordinate_with("other-agent", {"task": "process"})
        >>> await agent.stop()
    """

    def __init__(
        self,
        config: Optional[AgentConfig] = None,
        capabilities: Optional[List[AgentCapability]] = None,
        nats_client: Optional[NATSClient] = None,
        couchdb_client: Optional[CouchDBClient] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ):
        """
        Initialize agent.

        Args:
            config: Agent configuration
            capabilities: List of agent capabilities
            nats_client: NATS client for messaging
            couchdb_client: CouchDB client for state storage
            metadata: Additional agent metadata
        """
        self.config = config or AgentConfig()
        self.agent_id = self.config.agent_id

        # Initialize state
        self.state = AgentState(
            agent_id=self.agent_id,
            capabilities=capabilities or [],
            metadata=metadata or {},
        )

        # Clients
        self.nats = nats_client
        self.couchdb = couchdb_client

        # Causality tracking
        self.causality = CausalityTracker(agent_id=self.agent_id)

        # Event handlers
        self._event_handlers: Dict[str, List[EventHandler]] = {}

        # Background tasks
        self._running = False
        self._tasks: List[asyncio.Task] = []

        # Database name
        self._db_name = "agent_states"

    @property
    def is_running(self) -> bool:
        """Check if agent is running."""
        return self._running

    @property
    def vector_clock(self) -> VectorClock:
        """Get current vector clock."""
        return self.state.vector_clock

    async def start(self) -> None:
        """
        Start agent operations.

        Initializes connections, starts background tasks,
        and announces presence to the mesh.
        """
        if self._running:
            logger.warning("agent_already_running", agent_id=self.agent_id)
            return

        self._running = True
        self.state.set_status(AgentStatus.INITIALIZING)

        # Ensure database exists
        if self.couchdb:
            await self.couchdb.connect()
            await self.couchdb.create_database(self._db_name)

        # Connect to NATS
        if self.nats:
            await self.nats.connect()

        # Start background tasks
        self._tasks = [
            asyncio.create_task(self._heartbeat_loop()),
            asyncio.create_task(self._state_sync_loop()),
            asyncio.create_task(self._event_listener_loop()),
        ]

        # Set status to idle
        self.state.set_status(AgentStatus.IDLE)

        # Announce presence
        await self._publish_event("agent.joined", {
            "agent_id": self.agent_id,
            "capabilities": [c.to_dict() for c in self.state.capabilities],
            "status": self.state.status.value,
        })

        logger.info(
            "agent_started",
            agent_id=self.agent_id,
            capabilities=[c.name for c in self.state.capabilities],
        )

    async def stop(self) -> None:
        """
        Stop agent operations.

        Announces departure, cancels background tasks,
        and cleans up connections.
        """
        if not self._running:
            return

        self._running = False
        self.state.set_status(AgentStatus.SHUTTING_DOWN)

        # Announce departure
        await self._publish_event("agent.leaving", {
            "agent_id": self.agent_id,
        })

        # Cancel background tasks
        for task in self._tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        self._tasks.clear()

        # Set final status
        self.state.set_status(AgentStatus.OFFLINE)

        # Sync final state
        await self._save_state()

        logger.info("agent_stopped", agent_id=self.agent_id)

    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats."""
        while self._running:
            try:
                self.state.update_heartbeat()

                await self._publish_event("agent.heartbeat", {
                    "agent_id": self.agent_id,
                    "status": self.state.status.value,
                    "timestamp": self.state.last_heartbeat.isoformat(),
                    "current_task": self.state.current_task,
                })

                await asyncio.sleep(self.config.heartbeat_interval)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("heartbeat_error", agent_id=self.agent_id, error=str(e))
                await asyncio.sleep(1)

    async def _state_sync_loop(self) -> None:
        """Periodically sync state to CouchDB."""
        while self._running:
            try:
                await self._save_state()
                await asyncio.sleep(self.config.state_sync_interval)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("state_sync_error", agent_id=self.agent_id, error=str(e))
                await asyncio.sleep(5)

    async def _event_listener_loop(self) -> None:
        """Listen for events from other agents."""
        if not self.nats:
            return

        async def handle_message(msg: Message) -> None:
            """Process incoming message."""
            try:
                # Update vector clock if present
                if msg.vector_clock:
                    self.state.vector_clock.update(msg.vector_clock)

                # Track event
                await self.causality.register_receive_event(
                    sender_clock=msg.vector_clock or VectorClock(),
                    message_data=msg.data,
                )

                # Update stats
                self.state.resources.messages_received += 1

                # Call registered handlers
                event_type = msg.subject
                if event_type in self._event_handlers:
                    for handler in self._event_handlers[event_type]:
                        try:
                            await handler(msg)
                        except Exception as e:
                            logger.error(
                                "event_handler_error",
                                event_type=event_type,
                                error=str(e),
                            )

                # Handle built-in events
                await self._handle_builtin_event(msg)

            except Exception as e:
                logger.error("message_processing_error", error=str(e))

        # Subscribe to agent events
        await self.nats.subscribe(
            "agent.>",
            handler=handle_message,
            queue="agents",  # Load balance across agents
        )

        # Subscribe to coordination events
        await self.nats.subscribe(
            "coordination.>",
            handler=handle_message,
        )

        # Keep running
        while self._running:
            await asyncio.sleep(1)

    async def _handle_builtin_event(self, msg: Message) -> None:
        """Handle built-in agent events."""
        subject = msg.subject
        data = msg.data

        if subject == "agent.joined":
            # Add new peer
            peer_id = data.get("agent_id")
            if peer_id and peer_id != self.agent_id:
                self.state.add_peer(peer_id)
                logger.debug("peer_joined", peer_id=peer_id)

        elif subject == "agent.leaving":
            # Remove peer
            peer_id = data.get("agent_id")
            if peer_id and peer_id != self.agent_id:
                self.state.remove_peer(peer_id)
                logger.debug("peer_left", peer_id=peer_id)

        elif subject.startswith("coordination.request"):
            # Handle coordination request
            if data.get("to_agent") == self.agent_id:
                await self._handle_coordination_request(msg)

    async def _handle_coordination_request(self, msg: Message) -> None:
        """Handle incoming coordination request."""
        data = msg.data
        from_agent = data.get("from_agent")
        task_data = data.get("task", {})

        logger.info(
            "coordination_request_received",
            from_agent=from_agent,
            task=task_data,
        )

        # Emit coordination.response event
        await self._publish_event("coordination.response", {
            "from_agent": self.agent_id,
            "to_agent": from_agent,
            "request_id": data.get("request_id"),
            "status": "acknowledged",
        })

    async def _save_state(self) -> None:
        """Save current state to CouchDB."""
        if not self.couchdb:
            return

        try:
            await self.couchdb.save_document(
                db_name=self._db_name,
                doc_id=self.agent_id,
                data=self.state.to_dict(),
                vector_clock=self.state.vector_clock,
            )
        except Exception as e:
            logger.error("state_save_error", agent_id=self.agent_id, error=str(e))

    async def _load_state(self) -> Optional[AgentState]:
        """Load state from CouchDB."""
        if not self.couchdb:
            return None

        try:
            doc = await self.couchdb.get_document(self._db_name, self.agent_id)
            return AgentState.from_dict(doc.data)
        except Exception:
            return None

    async def _publish_event(self, event_type: str, data: Dict[str, Any]) -> None:
        """Publish an event to NATS."""
        if not self.nats:
            return

        # Increment clock for outgoing event
        self.state.vector_clock.increment()

        # Track event
        await self.causality.register_send_event(
            target_agent="broadcast",
            message_data=data,
        )

        # Update stats
        self.state.resources.messages_sent += 1

        # Publish
        await self.nats.publish(
            subject=event_type,
            data=data,
            vector_clock=self.state.vector_clock,
        )

    def on_event(self, event_type: str, handler: EventHandler) -> None:
        """
        Register an event handler.

        Args:
            event_type: Event type to handle (supports wildcards)
            handler: Async handler function
        """
        if event_type not in self._event_handlers:
            self._event_handlers[event_type] = []
        self._event_handlers[event_type].append(handler)

    def remove_handler(self, event_type: str, handler: EventHandler) -> bool:
        """Remove an event handler."""
        if event_type not in self._event_handlers:
            return False

        try:
            self._event_handlers[event_type].remove(handler)
            return True
        except ValueError:
            return False

    async def coordinate_with(
        self,
        target_agent: str,
        task_data: Dict[str, Any],
        timeout: float = 30.0,
    ) -> Optional[Dict[str, Any]]:
        """
        Initiate coordination with another agent.

        Args:
            target_agent: ID of the target agent
            task_data: Task/coordination data to send
            timeout: Response timeout in seconds

        Returns:
            Response data or None if timeout
        """
        self.state.set_status(AgentStatus.COORDINATING)
        self.state.coordination.last_coordination = datetime.utcnow()

        request_id = str(uuid4())

        # Create response future
        response_future: asyncio.Future = asyncio.Future()

        async def response_handler(msg: Message) -> None:
            """Handle coordination response."""
            data = msg.data
            if (
                data.get("request_id") == request_id
                and data.get("to_agent") == self.agent_id
            ):
                if not response_future.done():
                    response_future.set_result(data)

        # Register temporary handler
        self.on_event("coordination.response", response_handler)

        try:
            # Send coordination request
            await self._publish_event("coordination.request", {
                "request_id": request_id,
                "from_agent": self.agent_id,
                "to_agent": target_agent,
                "task": task_data,
                "timestamp": datetime.utcnow().isoformat(),
            })

            logger.info(
                "coordination_request_sent",
                target=target_agent,
                request_id=request_id,
            )

            # Wait for response
            try:
                response = await asyncio.wait_for(response_future, timeout=timeout)
                return response
            except asyncio.TimeoutError:
                logger.warning(
                    "coordination_timeout",
                    target=target_agent,
                    request_id=request_id,
                )
                return None

        finally:
            # Clean up handler
            self.remove_handler("coordination.response", response_handler)
            self.state.set_status(AgentStatus.IDLE)

    async def broadcast(self, event_type: str, data: Dict[str, Any]) -> None:
        """
        Broadcast an event to all agents.

        Args:
            event_type: Event type
            data: Event data
        """
        await self._publish_event(f"agent.{event_type}", data)

    def add_capability(self, capability: AgentCapability) -> None:
        """Add a capability to this agent."""
        self.state.add_capability(capability)

    def remove_capability(self, name: str) -> bool:
        """Remove a capability from this agent."""
        return self.state.remove_capability(name)

    def has_capability(self, name: str, min_version: Optional[str] = None) -> bool:
        """Check if agent has a capability."""
        return self.state.has_capability(name, min_version)

    async def get_peer_state(self, peer_id: str) -> Optional[AgentState]:
        """Get the state of a peer agent from CouchDB."""
        if not self.couchdb:
            return None

        try:
            doc = await self.couchdb.get_document(self._db_name, peer_id)
            return AgentState.from_dict(doc.data)
        except Exception:
            return None

    async def get_all_peer_states(self) -> Dict[str, AgentState]:
        """Get states of all known peers."""
        if not self.couchdb:
            return {}

        states = {}
        for peer_id in self.state.coordination.peers:
            state = await self.get_peer_state(peer_id)
            if state:
                states[peer_id] = state

        return states

    def get_metrics(self) -> Dict[str, Any]:
        """Get agent metrics."""
        return {
            "agent_id": self.agent_id,
            "status": self.state.status.value,
            "uptime_seconds": (
                datetime.utcnow() - self.state.created_at
            ).total_seconds(),
            "resources": self.state.resources.to_dict(),
            "peers_count": len(self.state.coordination.peers),
            "capabilities_count": len(self.state.capabilities),
            "vector_clock_sum": self.state.vector_clock.sum_time,
        }
