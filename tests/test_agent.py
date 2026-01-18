"""
Unit tests for agent implementation.
"""

import pytest
from unittest.mock import AsyncMock, MagicMock

from agents.agent import Agent, AgentConfig
from agents.capability import AgentCapability
from agents.state import AgentState, AgentStatus


class TestAgentConfig:
    """Tests for AgentConfig class."""

    def test_default_config(self):
        """Test default configuration."""
        config = AgentConfig()
        assert config.agent_id is not None
        assert config.agent_id.startswith("agent-")
        assert config.heartbeat_interval == 10.0
        assert config.state_sync_interval == 30.0

    def test_custom_config(self):
        """Test custom configuration."""
        config = AgentConfig(
            agent_id="my-agent",
            heartbeat_interval=5.0,
        )
        assert config.agent_id == "my-agent"
        assert config.heartbeat_interval == 5.0


class TestAgentState:
    """Tests for AgentState class."""

    def test_initial_state(self):
        """Test initial agent state."""
        state = AgentState(agent_id="agent-1")

        assert state.agent_id == "agent-1"
        assert state.status == AgentStatus.INITIALIZING
        assert state.capabilities == []
        assert state.current_task is None

    def test_update_heartbeat(self):
        """Test heartbeat update."""
        state = AgentState(agent_id="agent-1")
        initial_clock = state.vector_clock.get("agent-1")

        state.update_heartbeat()

        assert state.vector_clock.get("agent-1") == initial_clock + 1

    def test_set_status(self):
        """Test status change."""
        state = AgentState(agent_id="agent-1")
        state.set_status(AgentStatus.WORKING)

        assert state.status == AgentStatus.WORKING

    def test_start_task(self):
        """Test starting a task."""
        state = AgentState(agent_id="agent-1")
        state.start_task("task-123")

        assert state.current_task == "task-123"
        assert state.status == AgentStatus.WORKING

    def test_complete_task_success(self):
        """Test successful task completion."""
        state = AgentState(agent_id="agent-1")
        state.start_task("task-123")
        state.complete_task(success=True)

        assert state.current_task is None
        assert state.status == AgentStatus.IDLE
        assert state.resources.tasks_completed == 1

    def test_complete_task_failure(self):
        """Test failed task completion."""
        state = AgentState(agent_id="agent-1")
        state.start_task("task-123")
        state.complete_task(success=False)

        assert state.current_task is None
        assert state.resources.tasks_failed == 1

    def test_add_capability(self):
        """Test adding capability."""
        state = AgentState(agent_id="agent-1")
        cap = AgentCapability(name="test-cap", version="1.0")

        state.add_capability(cap)

        assert len(state.capabilities) == 1
        assert state.has_capability("test-cap")

    def test_remove_capability(self):
        """Test removing capability."""
        state = AgentState(
            agent_id="agent-1",
            capabilities=[AgentCapability(name="cap1", version="1.0")],
        )

        result = state.remove_capability("cap1")

        assert result is True
        assert len(state.capabilities) == 0

    def test_has_capability_with_version(self):
        """Test capability version check."""
        state = AgentState(
            agent_id="agent-1",
            capabilities=[AgentCapability(name="cap1", version="2.0")],
        )

        assert state.has_capability("cap1", min_version="1.0")
        assert state.has_capability("cap1", min_version="2.0")
        assert not state.has_capability("cap1", min_version="3.0")

    def test_is_available(self):
        """Test availability check."""
        state = AgentState(agent_id="agent-1")
        state.status = AgentStatus.IDLE

        assert state.is_available()

        state.status = AgentStatus.WORKING
        assert not state.is_available()

    def test_serialization(self):
        """Test state serialization."""
        state = AgentState(
            agent_id="agent-1",
            capabilities=[AgentCapability(name="cap1", version="1.0")],
        )
        state.set_status(AgentStatus.IDLE)

        data = state.to_dict()
        restored = AgentState.from_dict(data)

        assert restored.agent_id == state.agent_id
        assert restored.status == state.status
        assert len(restored.capabilities) == len(state.capabilities)


class TestAgent:
    """Tests for Agent class."""

    @pytest.mark.asyncio
    async def test_agent_creation(self, agent: Agent):
        """Test agent creation."""
        assert agent.agent_id == "test-agent"
        assert agent.state.status == AgentStatus.INITIALIZING

    @pytest.mark.asyncio
    async def test_agent_start(self, agent: Agent):
        """Test agent start."""
        await agent.start()

        assert agent.is_running
        assert agent.state.status == AgentStatus.IDLE

    @pytest.mark.asyncio
    async def test_agent_stop(self, agent: Agent):
        """Test agent stop."""
        await agent.start()
        await agent.stop()

        assert not agent.is_running
        assert agent.state.status == AgentStatus.OFFLINE

    @pytest.mark.asyncio
    async def test_add_capability(self, agent: Agent):
        """Test adding capability to agent."""
        cap = AgentCapability(name="new-cap", version="1.0")
        agent.add_capability(cap)

        assert agent.has_capability("new-cap")

    @pytest.mark.asyncio
    async def test_event_handler_registration(self, agent: Agent):
        """Test registering event handlers."""
        handler = AsyncMock()
        agent.on_event("test.event", handler)

        assert "test.event" in agent._event_handlers
        assert handler in agent._event_handlers["test.event"]

    @pytest.mark.asyncio
    async def test_remove_handler(self, agent: Agent):
        """Test removing event handlers."""
        handler = AsyncMock()
        agent.on_event("test.event", handler)

        result = agent.remove_handler("test.event", handler)

        assert result is True
        assert handler not in agent._event_handlers["test.event"]

    @pytest.mark.asyncio
    async def test_get_metrics(self, agent: Agent):
        """Test getting agent metrics."""
        metrics = agent.get_metrics()

        assert metrics["agent_id"] == "test-agent"
        assert "uptime_seconds" in metrics
        assert "resources" in metrics


class TestAgentCapability:
    """Tests for AgentCapability class."""

    def test_capability_creation(self):
        """Test capability creation."""
        cap = AgentCapability(
            name="test-cap",
            version="1.2.3",
            parameters={"key": "value"},
            confidence=0.9,
        )

        assert cap.name == "test-cap"
        assert cap.version == "1.2.3"
        assert cap.parameters == {"key": "value"}
        assert cap.confidence == 0.9

    def test_capability_validation(self):
        """Test capability validation."""
        with pytest.raises(ValueError):
            AgentCapability(name="", version="1.0")

        with pytest.raises(ValueError):
            AgentCapability(name="test", version="1.0", confidence=1.5)

    def test_capability_serialization(self):
        """Test capability serialization."""
        cap = AgentCapability(name="test", version="1.0")

        data = cap.to_dict()
        restored = AgentCapability.from_dict(data)

        assert restored.name == cap.name
        assert restored.version == cap.version

    def test_capability_equality(self):
        """Test capability equality."""
        cap1 = AgentCapability(name="test", version="1.0")
        cap2 = AgentCapability(name="test", version="1.0")
        cap3 = AgentCapability(name="test", version="2.0")

        assert cap1 == cap2
        assert cap1 != cap3

    def test_capability_hash(self):
        """Test capability hashability."""
        cap1 = AgentCapability(name="test", version="1.0")
        cap2 = AgentCapability(name="test", version="1.0")

        assert hash(cap1) == hash(cap2)

        cap_set = {cap1, cap2}
        assert len(cap_set) == 1
