#!/usr/bin/env python3
"""
Run Coordinator Agent Example.

Starts a coordinator agent that:
- Discovers other agents
- Assigns tasks to workers
- Coordinates distributed operations

Usage:
    python examples/run_coordinator.py
"""

import asyncio
import os
import signal
import sys

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from agents.agent import Agent, AgentConfig
from agents.capability import AgentCapability, CAPABILITY_COORDINATION
from agents.discovery import DiscoveryService
from agents.task_coordinator import TaskCoordinator, Task
from messaging.nats_client import NATSClient
from storage.couchdb_client import CouchDBClient
from observability.tracing import init_tracing
from observability.metrics import init_metrics


# Configuration from environment
NATS_SERVERS = os.getenv("NATS_SERVERS", "nats://localhost:4222").split(",")
COUCHDB_URL = os.getenv("COUCHDB_URL", "http://localhost:5984")
COUCHDB_USER = os.getenv("COUCHDB_USER", "admin")
COUCHDB_PASSWORD = os.getenv("COUCHDB_PASSWORD", "password")


async def main():
    """Run the coordinator agent."""
    print("=" * 60)
    print("Starting Coordinator Agent")
    print("=" * 60)

    # Initialize observability
    tracer = init_tracing(service_name="coordinator-agent")
    metrics = init_metrics(port=8000)

    # Create clients
    nats = NATSClient(servers=NATS_SERVERS, name="coordinator")
    couchdb = CouchDBClient(
        url=COUCHDB_URL,
        username=COUCHDB_USER,
        password=COUCHDB_PASSWORD,
    )

    # Create agent with coordinator capabilities
    config = AgentConfig(
        agent_id="coordinator-1",
        heartbeat_interval=10.0,
        state_sync_interval=30.0,
    )

    agent = Agent(
        config=config,
        capabilities=[
            CAPABILITY_COORDINATION,
            AgentCapability(name="task-assignment", version="1.0"),
            AgentCapability(name="result-aggregation", version="1.0"),
        ],
        nats_client=nats,
        couchdb_client=couchdb,
    )

    # Create discovery service
    discovery = DiscoveryService(
        nats_client=nats,
        couchdb_client=couchdb,
        local_agent_id=agent.agent_id,
    )

    # Create task coordinator
    task_coordinator = TaskCoordinator(
        agent_id=agent.agent_id,
        nats_client=nats,
        discovery=discovery,
    )

    # Handle shutdown
    shutdown_event = asyncio.Event()

    def handle_signal(sig):
        print(f"\nReceived signal {sig}, shutting down...")
        shutdown_event.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig: handle_signal(s))

    try:
        # Start services
        print("\nStarting services...")
        await agent.start()
        await discovery.start()
        await task_coordinator.start()

        print(f"\nCoordinator agent started: {agent.agent_id}")
        print(f"  NATS: {NATS_SERVERS}")
        print(f"  CouchDB: {COUCHDB_URL}")
        print(f"  Metrics: http://localhost:8000/metrics")
        print("\nPress Ctrl+C to stop")

        # Main loop - periodically log status
        while not shutdown_event.is_set():
            # Log discovered agents
            agents = discovery.get_all_agents()
            print(f"\rDiscovered agents: {len(agents)}", end="", flush=True)

            # Check for tasks to assign
            await asyncio.sleep(5)

    except Exception as e:
        print(f"\nError: {e}")

    finally:
        print("\n\nStopping coordinator...")
        await task_coordinator.stop()
        await discovery.stop()
        await agent.stop()
        await nats.close()
        await couchdb.close()

        print("Coordinator stopped.")


if __name__ == "__main__":
    asyncio.run(main())
