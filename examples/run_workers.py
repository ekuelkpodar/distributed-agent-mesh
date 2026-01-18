#!/usr/bin/env python3
"""
Run Worker Agents Example.

Starts multiple worker agents that:
- Register capabilities
- Accept tasks from coordinator
- Execute tasks and report results

Usage:
    python examples/run_workers.py --count 10
"""

import argparse
import asyncio
import os
import signal
import sys
from typing import Dict, Any

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from agents.agent import Agent, AgentConfig
from agents.capability import AgentCapability, CAPABILITY_TASK_EXECUTION
from agents.task_coordinator import TaskCoordinator, Task
from agents.discovery import DiscoveryService
from messaging.nats_client import NATSClient
from storage.couchdb_client import CouchDBClient


# Configuration from environment
NATS_SERVERS = os.getenv("NATS_SERVERS", "nats://localhost:4222").split(",")
COUCHDB_URL = os.getenv("COUCHDB_URL", "http://localhost:5984")
COUCHDB_USER = os.getenv("COUCHDB_USER", "admin")
COUCHDB_PASSWORD = os.getenv("COUCHDB_PASSWORD", "password")


async def process_data_task(task: Task) -> Dict[str, Any]:
    """Handler for data processing tasks."""
    print(f"  Processing task: {task.task_id}")

    # Simulate work
    await asyncio.sleep(1)

    return {
        "status": "completed",
        "task_id": task.task_id,
        "result": "Data processed successfully",
    }


async def create_worker(worker_id: int, nats: NATSClient, couchdb: CouchDBClient) -> Agent:
    """Create a worker agent."""
    config = AgentConfig(
        agent_id=f"worker-{worker_id}",
        heartbeat_interval=10.0,
        state_sync_interval=30.0,
    )

    agent = Agent(
        config=config,
        capabilities=[
            CAPABILITY_TASK_EXECUTION,
            AgentCapability(name="data-processing", version="1.0"),
        ],
        nats_client=nats,
        couchdb_client=couchdb,
    )

    return agent


async def main():
    """Run worker agents."""
    parser = argparse.ArgumentParser(description="Run worker agents")
    parser.add_argument(
        "--count",
        type=int,
        default=3,
        help="Number of worker agents to start",
    )
    args = parser.parse_args()

    print("=" * 60)
    print(f"Starting {args.count} Worker Agents")
    print("=" * 60)

    # Create shared clients
    nats = NATSClient(servers=NATS_SERVERS, name="workers")
    couchdb = CouchDBClient(
        url=COUCHDB_URL,
        username=COUCHDB_USER,
        password=COUCHDB_PASSWORD,
    )

    # Connect clients
    print("\nConnecting to infrastructure...")
    await nats.connect()
    await couchdb.connect()

    # Create discovery service
    discovery = DiscoveryService(
        nats_client=nats,
        couchdb_client=couchdb,
    )

    # Create workers
    workers = []
    coordinators = []

    print("\nCreating workers...")
    for i in range(args.count):
        agent = await create_worker(i + 1, nats, couchdb)
        workers.append(agent)

        # Create task coordinator for each worker
        coordinator = TaskCoordinator(
            agent_id=agent.agent_id,
            nats_client=nats,
            discovery=discovery,
        )

        # Register task handlers
        coordinator.register_handler("process-data", process_data_task)

        coordinators.append(coordinator)

        print(f"  Created worker: {agent.agent_id}")

    # Handle shutdown
    shutdown_event = asyncio.Event()

    def handle_signal(sig):
        print(f"\nReceived signal {sig}, shutting down...")
        shutdown_event.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig: handle_signal(s))

    try:
        # Start all workers
        print("\nStarting workers...")
        await discovery.start()

        for agent, coordinator in zip(workers, coordinators):
            await agent.start()
            await coordinator.start()

        print(f"\n{len(workers)} workers started!")
        print(f"  NATS: {NATS_SERVERS}")
        print(f"  CouchDB: {COUCHDB_URL}")
        print("\nPress Ctrl+C to stop")

        # Main loop
        while not shutdown_event.is_set():
            # Log status
            active = sum(1 for w in workers if w.is_running)
            print(f"\rActive workers: {active}/{len(workers)}", end="", flush=True)
            await asyncio.sleep(5)

    except Exception as e:
        print(f"\nError: {e}")

    finally:
        print("\n\nStopping workers...")

        for coordinator in coordinators:
            await coordinator.stop()

        for agent in workers:
            await agent.stop()

        await discovery.stop()
        await nats.close()
        await couchdb.close()

        print("All workers stopped.")


if __name__ == "__main__":
    asyncio.run(main())
