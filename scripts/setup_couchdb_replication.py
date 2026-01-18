#!/usr/bin/env python3
"""
CouchDB Replication Setup Script.

Sets up bidirectional continuous replication between CouchDB nodes
in the agent mesh cluster.

Usage:
    python scripts/setup_couchdb_replication.py
"""

import asyncio
import os
import sys

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from storage.couchdb_client import CouchDBClient
from storage.replication_manager import ReplicationManager


# Default node configuration
NODES = [
    {
        "id": "alpha",
        "url": os.getenv("COUCHDB_NODE_ALPHA", "http://localhost:5984"),
    },
    {
        "id": "beta",
        "url": os.getenv("COUCHDB_NODE_BETA", "http://localhost:5985"),
    },
    {
        "id": "gamma",
        "url": os.getenv("COUCHDB_NODE_GAMMA", "http://localhost:5986"),
    },
]

# Databases to replicate
DATABASES = [
    "agent_states",
    "coordination",
    "events",
]

USERNAME = os.getenv("COUCHDB_USER", "admin")
PASSWORD = os.getenv("COUCHDB_PASSWORD", "password")


async def main():
    """Set up CouchDB replication."""
    print("=" * 60)
    print("CouchDB Replication Setup")
    print("=" * 60)

    # Create replication manager
    manager = ReplicationManager(databases=DATABASES)

    # Add nodes
    print("\nAdding cluster nodes...")
    for node in NODES:
        try:
            manager.add_node(
                node_id=node["id"],
                url=node["url"],
                username=USERNAME,
                password=PASSWORD,
            )
            print(f"  Added node: {node['id']} ({node['url']})")
        except Exception as e:
            print(f"  Failed to add node {node['id']}: {e}")

    # Check node health
    print("\nChecking node health...")
    status = await manager.get_replication_status()

    for node_id, node_status in status["nodes"].items():
        health = "healthy" if node_status.get("healthy") else "unhealthy"
        print(f"  {node_id}: {health}")

    # Set up replication for each database
    print("\nSetting up replication...")
    for db_name in DATABASES:
        try:
            jobs = await manager.setup_replication(db_name, bidirectional=True)
            print(f"  {db_name}: {len(jobs)} replication jobs created")

            for job in jobs:
                print(f"    - {job.job_id}")

        except Exception as e:
            print(f"  {db_name}: Failed - {e}")

    # Get final status
    print("\nFinal replication status:")
    status = await manager.get_replication_status()

    print(f"  Nodes: {len(status['nodes'])}")
    print(f"  Replications: {len(status['replications'])}")
    print(f"  Healthy: {status['healthy']}")

    # Cleanup
    await manager.close()

    print("\n" + "=" * 60)
    print("Replication setup complete!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
