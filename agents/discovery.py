"""
Agent Discovery Service.

Provides agent discovery and capability-based routing in the mesh:
- Agent registration and deregistration
- Capability-based agent lookup
- Health-aware agent selection
- Load balancing across capable agents
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Set

import structlog

from agents.capability import AgentCapability, CapabilityMatcher, CapabilityRequirement
from agents.state import AgentState, AgentStatus
from messaging.nats_client import NATSClient, Message
from storage.couchdb_client import CouchDBClient


logger = structlog.get_logger(__name__)


@dataclass
class DiscoveredAgent:
    """
    Information about a discovered agent.

    Attributes:
        agent_id: Agent identifier
        capabilities: Agent capabilities
        status: Current agent status
        last_seen: When agent was last seen
        load: Current load estimate (0.0 to 1.0)
        metadata: Additional agent metadata
    """

    agent_id: str
    capabilities: List[AgentCapability]
    status: AgentStatus = AgentStatus.IDLE
    last_seen: datetime = field(default_factory=datetime.utcnow)
    load: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def is_healthy(self, max_age_seconds: float = 60.0) -> bool:
        """Check if agent is healthy based on last seen time."""
        age = (datetime.utcnow() - self.last_seen).total_seconds()
        return age <= max_age_seconds and self.status not in (
            AgentStatus.FAILED,
            AgentStatus.OFFLINE,
        )

    def is_available(self) -> bool:
        """Check if agent is available for work."""
        return self.is_healthy() and self.status in (
            AgentStatus.IDLE,
            AgentStatus.WAITING,
        )


class DiscoveryService:
    """
    Service for discovering and tracking agents in the mesh.

    Maintains a registry of known agents, their capabilities,
    and health status. Provides capability-based agent lookup.

    Example:
        >>> discovery = DiscoveryService(nats_client, couchdb_client)
        >>> await discovery.start()
        >>> agents = await discovery.find_agents_with_capability("ml-inference")
    """

    def __init__(
        self,
        nats_client: Optional[NATSClient] = None,
        couchdb_client: Optional[CouchDBClient] = None,
        local_agent_id: Optional[str] = None,
        health_check_interval: float = 30.0,
        stale_threshold: float = 90.0,
    ):
        """
        Initialize discovery service.

        Args:
            nats_client: NATS client for announcements
            couchdb_client: CouchDB client for state queries
            local_agent_id: ID of local agent (excluded from discovery)
            health_check_interval: Seconds between health checks
            stale_threshold: Seconds before agent considered stale
        """
        self.nats = nats_client
        self.couchdb = couchdb_client
        self.local_agent_id = local_agent_id
        self.health_check_interval = health_check_interval
        self.stale_threshold = stale_threshold

        self._agents: Dict[str, DiscoveredAgent] = {}
        self._capability_matcher = CapabilityMatcher()
        self._running = False
        self._health_check_task: Optional[asyncio.Task] = None
        self._db_name = "agent_states"

    @property
    def agent_count(self) -> int:
        """Number of discovered agents."""
        return len(self._agents)

    @property
    def healthy_agent_count(self) -> int:
        """Number of healthy agents."""
        return sum(1 for a in self._agents.values() if a.is_healthy())

    async def start(self) -> None:
        """Start discovery service."""
        self._running = True

        # Subscribe to agent announcements
        if self.nats:
            await self.nats.subscribe(
                "agent.joined",
                handler=self._handle_agent_joined,
            )
            await self.nats.subscribe(
                "agent.leaving",
                handler=self._handle_agent_leaving,
            )
            await self.nats.subscribe(
                "agent.heartbeat",
                handler=self._handle_heartbeat,
            )

            # Request discovery from existing agents
            await self.nats.publish(
                "discovery.request",
                {"requester": self.local_agent_id},
            )

        # Load existing agents from CouchDB
        await self._load_agents_from_db()

        # Start health check task
        self._health_check_task = asyncio.create_task(self._health_check_loop())

        logger.info("discovery_service_started")

    async def stop(self) -> None:
        """Stop discovery service."""
        self._running = False

        if self._health_check_task:
            self._health_check_task.cancel()
            try:
                await self._health_check_task
            except asyncio.CancelledError:
                pass

        logger.info("discovery_service_stopped")

    async def _handle_agent_joined(self, msg: Message) -> None:
        """Handle agent joined announcement."""
        data = msg.data
        agent_id = data.get("agent_id")

        if not agent_id or agent_id == self.local_agent_id:
            return

        capabilities = [
            AgentCapability.from_dict(c) for c in data.get("capabilities", [])
        ]

        agent = DiscoveredAgent(
            agent_id=agent_id,
            capabilities=capabilities,
            status=AgentStatus(data.get("status", "idle")),
            last_seen=datetime.utcnow(),
            metadata=data.get("metadata", {}),
        )

        self._agents[agent_id] = agent
        logger.info("agent_discovered", agent_id=agent_id)

    async def _handle_agent_leaving(self, msg: Message) -> None:
        """Handle agent leaving announcement."""
        data = msg.data
        agent_id = data.get("agent_id")

        if agent_id and agent_id in self._agents:
            del self._agents[agent_id]
            logger.info("agent_removed", agent_id=agent_id)

    async def _handle_heartbeat(self, msg: Message) -> None:
        """Handle agent heartbeat."""
        data = msg.data
        agent_id = data.get("agent_id")

        if not agent_id or agent_id == self.local_agent_id:
            return

        if agent_id in self._agents:
            agent = self._agents[agent_id]
            agent.last_seen = datetime.utcnow()
            agent.status = AgentStatus(data.get("status", "idle"))

            # Update load estimate based on current task
            if data.get("current_task"):
                agent.load = min(1.0, agent.load + 0.1)
            else:
                agent.load = max(0.0, agent.load - 0.05)

    async def _load_agents_from_db(self) -> None:
        """Load existing agents from CouchDB."""
        if not self.couchdb:
            return

        try:
            docs = await self.couchdb.all_docs(self._db_name, limit=1000)

            for doc in docs:
                if doc.id.startswith("_"):  # Skip design docs
                    continue

                if doc.id == self.local_agent_id:
                    continue

                try:
                    state = AgentState.from_dict(doc.data)

                    agent = DiscoveredAgent(
                        agent_id=state.agent_id,
                        capabilities=state.capabilities,
                        status=state.status,
                        last_seen=state.last_heartbeat,
                        metadata=state.metadata,
                    )

                    if agent.is_healthy():
                        self._agents[state.agent_id] = agent

                except Exception as e:
                    logger.warning(
                        "failed_to_parse_agent_state",
                        doc_id=doc.id,
                        error=str(e),
                    )

            logger.info("loaded_agents_from_db", count=len(self._agents))

        except Exception as e:
            logger.error("failed_to_load_agents", error=str(e))

    async def _health_check_loop(self) -> None:
        """Periodically check and remove stale agents."""
        while self._running:
            try:
                await asyncio.sleep(self.health_check_interval)

                now = datetime.utcnow()
                stale_agents = []

                for agent_id, agent in self._agents.items():
                    age = (now - agent.last_seen).total_seconds()
                    if age > self.stale_threshold:
                        stale_agents.append(agent_id)

                for agent_id in stale_agents:
                    del self._agents[agent_id]
                    logger.info("removed_stale_agent", agent_id=agent_id)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("health_check_error", error=str(e))

    def get_agent(self, agent_id: str) -> Optional[DiscoveredAgent]:
        """Get a specific agent by ID."""
        return self._agents.get(agent_id)

    def get_all_agents(self, healthy_only: bool = True) -> List[DiscoveredAgent]:
        """Get all discovered agents."""
        agents = list(self._agents.values())

        if healthy_only:
            agents = [a for a in agents if a.is_healthy()]

        return agents

    def find_agents_with_capability(
        self,
        capability_name: str,
        min_version: Optional[str] = None,
        available_only: bool = True,
    ) -> List[DiscoveredAgent]:
        """
        Find agents with a specific capability.

        Args:
            capability_name: Name of required capability
            min_version: Minimum version required
            available_only: Only return available agents

        Returns:
            List of matching agents
        """
        requirement = CapabilityRequirement(
            name=capability_name,
            min_version=min_version,
        )

        matching = []

        for agent in self._agents.values():
            if available_only and not agent.is_available():
                continue

            for cap in agent.capabilities:
                if cap.matches_requirement(requirement):
                    matching.append(agent)
                    break

        return matching

    def find_best_agent(
        self,
        requirements: List[CapabilityRequirement],
        available_only: bool = True,
    ) -> Optional[DiscoveredAgent]:
        """
        Find the best agent matching all requirements.

        Uses capability matching and load balancing to select
        the optimal agent.

        Args:
            requirements: Required capabilities
            available_only: Only consider available agents

        Returns:
            Best matching agent or None
        """
        candidates = []

        for agent in self._agents.values():
            if available_only and not agent.is_available():
                continue

            # Check if agent has all required capabilities
            if self._capability_matcher.can_fulfill_requirements(
                agent.capabilities, requirements
            ):
                candidates.append(agent)

        if not candidates:
            return None

        # Score candidates by capability match and load
        def score_agent(agent: DiscoveredAgent) -> float:
            # Base score from capability matching
            score = 0.0
            for req in requirements:
                match = self._capability_matcher.find_best_match(
                    agent.capabilities, req
                )
                if match:
                    score += match.score

            score /= len(requirements) if requirements else 1

            # Penalize for load
            score *= (1.0 - agent.load * 0.5)

            return score

        # Return highest scoring agent
        return max(candidates, key=score_agent)

    async def refresh_agent(self, agent_id: str) -> Optional[DiscoveredAgent]:
        """
        Refresh agent info from CouchDB.

        Args:
            agent_id: Agent to refresh

        Returns:
            Updated agent info or None
        """
        if not self.couchdb:
            return self._agents.get(agent_id)

        try:
            doc = await self.couchdb.get_document(self._db_name, agent_id)
            state = AgentState.from_dict(doc.data)

            agent = DiscoveredAgent(
                agent_id=state.agent_id,
                capabilities=state.capabilities,
                status=state.status,
                last_seen=state.last_heartbeat,
                metadata=state.metadata,
            )

            self._agents[agent_id] = agent
            return agent

        except Exception:
            return None

    def get_capabilities_summary(self) -> Dict[str, int]:
        """Get summary of capabilities across all agents."""
        summary: Dict[str, int] = {}

        for agent in self._agents.values():
            if not agent.is_healthy():
                continue

            for cap in agent.capabilities:
                summary[cap.name] = summary.get(cap.name, 0) + 1

        return summary

    def get_status_summary(self) -> Dict[str, int]:
        """Get summary of agent statuses."""
        summary: Dict[str, int] = {}

        for agent in self._agents.values():
            status = agent.status.value
            summary[status] = summary.get(status, 0) + 1

        return summary
