#!/usr/bin/env python3
"""
Simple Coordination Example.

Demonstrates basic agent-to-agent coordination using the agent mesh.

Usage:
    python examples/simple_coordination.py
"""

import asyncio
import os
import sys

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from agents.agent import Agent, AgentConfig
from agents.capability import AgentCapability
from coordination.vector_clock import VectorClock
from messaging.nats_client import NATSClient, Message


async def main():
    """Run simple coordination example."""
    print("=" * 60)
    print("Simple Coordination Example")
    print("=" * 60)

    # Create NATS client
    nats = NATSClient(servers=["nats://localhost:4222"])

    try:
        await nats.connect()
        print("Connected to NATS")
    except Exception as e:
        print(f"Failed to connect to NATS: {e}")
        print("\nMake sure NATS is running:")
        print("  cd infrastructure/nats && docker-compose up -d")
        return

    # Create two agents
    agent_a = Agent(
        config=AgentConfig(agent_id="agent-A"),
        capabilities=[AgentCapability(name="sender", version="1.0")],
        nats_client=nats,
    )

    agent_b = Agent(
        config=AgentConfig(agent_id="agent-B"),
        capabilities=[AgentCapability(name="receiver", version="1.0")],
        nats_client=nats,
    )

    # Track received messages
    received_messages = []

    async def message_handler(msg: Message):
        """Handle received messages."""
        received_messages.append(msg)
        print(f"\n  Agent B received: {msg.data}")
        if msg.vector_clock:
            print(f"  Vector clock: {msg.vector_clock}")

    # Register handler on agent B
    agent_b.on_event("agent.custom", message_handler)

    try:
        # Start agents
        print("\nStarting agents...")
        await agent_a.start()
        await agent_b.start()

        print(f"  Agent A: {agent_a.agent_id}")
        print(f"  Agent B: {agent_b.agent_id}")

        # Wait for agents to discover each other
        await asyncio.sleep(2)

        # Agent A sends messages to Agent B
        print("\nAgent A sending messages...")

        for i in range(3):
            await agent_a._publish_event("agent.custom", {
                "from": agent_a.agent_id,
                "to": agent_b.agent_id,
                "message": f"Hello from Agent A (message {i + 1})",
                "sequence": i + 1,
            })
            print(f"  Sent message {i + 1}")
            await asyncio.sleep(1)

        # Wait for messages to be received
        await asyncio.sleep(2)

        # Print vector clock comparison
        print("\nVector clock comparison:")
        print(f"  Agent A clock: {agent_a.vector_clock}")
        print(f"  Agent B clock: {agent_b.vector_clock}")

        if agent_a.vector_clock.concurrent(agent_b.vector_clock):
            print("  Relationship: Concurrent (no direct causal link)")
        elif agent_a.vector_clock.happens_before(agent_b.vector_clock):
            print("  Relationship: Agent A -> Agent B (A caused B)")
        else:
            print("  Relationship: Agent B -> Agent A (B caused A)")

        # Show coordination
        print("\nAgent A coordinating with Agent B...")
        response = await agent_a.coordinate_with(
            agent_b.agent_id,
            {"action": "request_status"},
            timeout=5.0,
        )

        if response:
            print(f"  Received response: {response}")
        else:
            print("  No response (timeout or agent unavailable)")

        # Print summary
        print("\n" + "=" * 60)
        print("Summary:")
        print(f"  Messages sent: 3")
        print(f"  Messages received: {len(received_messages)}")
        print(f"  Agent A vector clock sum: {agent_a.vector_clock.sum_time}")
        print(f"  Agent B vector clock sum: {agent_b.vector_clock.sum_time}")
        print("=" * 60)

    finally:
        # Stop agents
        print("\nStopping agents...")
        await agent_a.stop()
        await agent_b.stop()
        await nats.close()

        print("Done!")


if __name__ == "__main__":
    asyncio.run(main())
