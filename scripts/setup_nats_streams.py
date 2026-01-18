#!/usr/bin/env python3
"""
NATS JetStream Setup Script.

Creates the required JetStream streams for the agent mesh.

Usage:
    python scripts/setup_nats_streams.py
"""

import asyncio
import os
import sys

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from messaging.nats_client import NATSClient
from messaging.stream_manager import StreamManager


# Default NATS servers
NATS_SERVERS = os.getenv(
    "NATS_SERVERS",
    "nats://localhost:4222,nats://localhost:4223,nats://localhost:4224"
).split(",")


async def main():
    """Set up NATS JetStream streams."""
    print("=" * 60)
    print("NATS JetStream Setup")
    print("=" * 60)

    # Connect to NATS
    print(f"\nConnecting to NATS: {NATS_SERVERS}")

    client = NATSClient(servers=NATS_SERVERS)

    try:
        await client.connect()
        print("  Connected successfully!")

        # Check health
        health = await client.health_check()
        print(f"  Server: {health.get('connected_url', 'unknown')}")
        print(f"  Client ID: {health.get('client_id', 'unknown')}")

    except Exception as e:
        print(f"  Failed to connect: {e}")
        print("\nMake sure NATS is running:")
        print("  cd infrastructure/nats && docker-compose up -d")
        return

    # Create stream manager
    manager = StreamManager(client)

    # Set up default streams
    print("\nCreating JetStream streams...")
    results = await manager.setup_default_streams()

    for stream_name, info in results.items():
        if "error" in info:
            print(f"  {stream_name}: Failed - {info['error']}")
        else:
            subjects = info.get("subjects", [])
            print(f"  {stream_name}: Created")
            print(f"    Subjects: {', '.join(subjects)}")
            print(f"    Messages: {info.get('messages', 0)}")

    # List all streams
    print("\nStream summary:")
    streams = await manager.list_streams()
    for stream in streams:
        print(f"  - {stream['name']}: {stream.get('messages', 0)} messages")

    # Close connection
    await client.close()

    print("\n" + "=" * 60)
    print("JetStream setup complete!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
