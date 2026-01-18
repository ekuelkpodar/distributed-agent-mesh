"""
Pytest fixtures for distributed agent mesh tests.
"""

import asyncio
from typing import AsyncGenerator, Generator
from unittest.mock import AsyncMock, MagicMock

import pytest

from agents.agent import Agent, AgentConfig
from agents.capability import AgentCapability
from agents.state import AgentState, AgentStatus
from coordination.vector_clock import VectorClock
from messaging.nats_client import NATSClient, Message
from storage.couchdb_client import CouchDBClient, Document


@pytest.fixture(scope="session")
def event_loop() -> Generator:
    """Create event loop for async tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def vector_clock() -> VectorClock:
    """Create a test vector clock."""
    return VectorClock(agent_id="test-agent")


@pytest.fixture
def agent_capability() -> AgentCapability:
    """Create a test capability."""
    return AgentCapability(
        name="test-capability",
        version="1.0",
        parameters={"param1": "value1"},
        confidence=0.95,
    )


@pytest.fixture
def agent_state() -> AgentState:
    """Create a test agent state."""
    return AgentState(
        agent_id="test-agent",
        status=AgentStatus.IDLE,
        capabilities=[
            AgentCapability(name="cap1", version="1.0"),
            AgentCapability(name="cap2", version="2.0"),
        ],
    )


@pytest.fixture
def mock_nats_client() -> MagicMock:
    """Create a mock NATS client."""
    client = MagicMock(spec=NATSClient)
    client.connect = AsyncMock()
    client.close = AsyncMock()
    client.publish = AsyncMock()
    client.subscribe = AsyncMock(return_value="sub-id")
    client.is_connected = True
    return client


@pytest.fixture
def mock_couchdb_client() -> MagicMock:
    """Create a mock CouchDB client."""
    client = MagicMock(spec=CouchDBClient)
    client.connect = AsyncMock()
    client.close = AsyncMock()
    client.create_database = AsyncMock(return_value=True)
    client.save_document = AsyncMock(
        return_value=Document(id="test-doc", rev="1-abc", data={})
    )
    client.get_document = AsyncMock(
        return_value=Document(id="test-doc", rev="1-abc", data={"agent_id": "test"})
    )
    return client


@pytest.fixture
def agent_config() -> AgentConfig:
    """Create a test agent configuration."""
    return AgentConfig(
        agent_id="test-agent",
        heartbeat_interval=1.0,
        state_sync_interval=2.0,
    )


@pytest.fixture
async def agent(
    agent_config: AgentConfig,
    mock_nats_client: MagicMock,
    mock_couchdb_client: MagicMock,
) -> AsyncGenerator[Agent, None]:
    """Create a test agent with mock clients."""
    agent = Agent(
        config=agent_config,
        capabilities=[
            AgentCapability(name="test-cap", version="1.0"),
        ],
        nats_client=mock_nats_client,
        couchdb_client=mock_couchdb_client,
    )

    yield agent

    if agent.is_running:
        await agent.stop()


@pytest.fixture
def sample_message() -> Message:
    """Create a sample message."""
    return Message(
        subject="test.subject",
        data={"key": "value"},
        vector_clock=VectorClock(agent_id="sender"),
    )


# Markers for test categories
def pytest_configure(config):
    """Configure custom markers."""
    config.addinivalue_line(
        "markers", "integration: marks tests as integration tests"
    )
    config.addinivalue_line(
        "markers", "slow: marks tests as slow-running"
    )
    config.addinivalue_line(
        "markers", "requires_docker: marks tests that require Docker"
    )
