"""
Storage module for distributed agent mesh.

This module provides persistent storage capabilities:
- CouchDB client for multi-master document storage
- Replication manager for cluster synchronization
- Conflict resolution integrated with vector clocks
"""

from storage.couchdb_client import CouchDBClient
from storage.replication_manager import ReplicationManager

__all__ = [
    "CouchDBClient",
    "ReplicationManager",
]
