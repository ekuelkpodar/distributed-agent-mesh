"""
NATS JetStream Stream Manager.

Manages stream configuration, creation, and lifecycle for the agent mesh.
Provides predefined stream configurations for different event types.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

import structlog

from messaging.nats_client import NATSClient


logger = structlog.get_logger(__name__)


class RetentionPolicy(Enum):
    """Stream retention policy."""

    LIMITS = "limits"  # Retain until limits reached
    INTEREST = "interest"  # Retain while consumers interested
    WORKQUEUE = "workqueue"  # Remove after acknowledgment


class StorageType(Enum):
    """Stream storage type."""

    FILE = "file"  # Persistent file storage
    MEMORY = "memory"  # In-memory storage


class DiscardPolicy(Enum):
    """What to do when stream limits reached."""

    OLD = "old"  # Discard oldest messages
    NEW = "new"  # Reject new messages


@dataclass
class StreamConfig:
    """
    Configuration for a JetStream stream.

    Attributes:
        name: Stream name
        subjects: Subjects to capture
        description: Human-readable description
        retention: Retention policy
        storage: Storage type
        max_msgs: Maximum messages to retain
        max_bytes: Maximum bytes to retain
        max_age_seconds: Maximum age in seconds
        max_msg_size: Maximum message size
        replicas: Number of replicas
        discard: Discard policy when limits reached
        duplicate_window_seconds: Window for deduplication
    """

    name: str
    subjects: List[str]
    description: str = ""
    retention: RetentionPolicy = RetentionPolicy.LIMITS
    storage: StorageType = StorageType.FILE
    max_msgs: int = -1
    max_bytes: int = -1
    max_age_seconds: int = 0
    max_msg_size: int = -1
    replicas: int = 1
    discard: DiscardPolicy = DiscardPolicy.OLD
    duplicate_window_seconds: int = 120

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API calls."""
        return {
            "name": self.name,
            "subjects": self.subjects,
            "description": self.description,
            "retention": self.retention.value,
            "storage": self.storage.value,
            "max_msgs": self.max_msgs,
            "max_bytes": self.max_bytes,
            "max_age": self.max_age_seconds * 1_000_000_000 if self.max_age_seconds > 0 else 0,
            "max_msg_size": self.max_msg_size,
            "num_replicas": self.replicas,
            "discard": self.discard.value,
            "duplicate_window": self.duplicate_window_seconds * 1_000_000_000,
        }


# Predefined stream configurations for agent mesh

AGENT_EVENTS_STREAM = StreamConfig(
    name="AGENT_EVENTS",
    subjects=["agent.>"],
    description="All agent events (heartbeats, state changes, coordination)",
    retention=RetentionPolicy.LIMITS,
    storage=StorageType.FILE,
    max_msgs=1_000_000,
    max_bytes=1024 * 1024 * 1024,  # 1GB
    max_age_seconds=86400 * 7,  # 7 days
    replicas=3,
)

COORDINATION_STREAM = StreamConfig(
    name="COORDINATION",
    subjects=["coordination.>", "consensus.>"],
    description="Coordination and consensus protocol messages",
    retention=RetentionPolicy.WORKQUEUE,
    storage=StorageType.FILE,
    max_msgs=100_000,
    max_bytes=512 * 1024 * 1024,  # 512MB
    max_age_seconds=3600,  # 1 hour
    replicas=3,
)

TASK_STREAM = StreamConfig(
    name="TASKS",
    subjects=["task.>"],
    description="Task assignment and completion events",
    retention=RetentionPolicy.WORKQUEUE,
    storage=StorageType.FILE,
    max_msgs=500_000,
    max_bytes=2 * 1024 * 1024 * 1024,  # 2GB
    max_age_seconds=86400,  # 24 hours
    replicas=3,
)

DISCOVERY_STREAM = StreamConfig(
    name="DISCOVERY",
    subjects=["discovery.>"],
    description="Agent discovery and capability announcements",
    retention=RetentionPolicy.INTEREST,
    storage=StorageType.MEMORY,
    max_msgs=10_000,
    max_age_seconds=300,  # 5 minutes
    replicas=1,
)


class StreamManager:
    """
    Manages JetStream streams for the agent mesh.

    Provides stream creation, deletion, and monitoring capabilities.

    Example:
        >>> manager = StreamManager(client)
        >>> await manager.setup_default_streams()
        >>> info = await manager.get_stream_info("AGENT_EVENTS")
    """

    # Default streams to create
    DEFAULT_STREAMS = [
        AGENT_EVENTS_STREAM,
        COORDINATION_STREAM,
        TASK_STREAM,
        DISCOVERY_STREAM,
    ]

    def __init__(self, client: NATSClient):
        """
        Initialize stream manager.

        Args:
            client: Connected NATSClient instance
        """
        self.client = client
        self._streams: Dict[str, StreamConfig] = {}

    async def create_stream(self, config: StreamConfig) -> Dict[str, Any]:
        """
        Create a stream from configuration.

        Args:
            config: Stream configuration

        Returns:
            Stream info
        """
        info = await self.client.create_stream(
            name=config.name,
            subjects=config.subjects,
            max_msgs=config.max_msgs,
            max_bytes=config.max_bytes,
            max_age=float(config.max_age_seconds),
            replicas=config.replicas,
        )

        self._streams[config.name] = config
        logger.info(
            "stream_created",
            name=config.name,
            subjects=config.subjects,
            replicas=config.replicas,
        )

        return info

    async def delete_stream(self, name: str) -> bool:
        """Delete a stream by name."""
        result = await self.client.delete_stream(name)
        if result and name in self._streams:
            del self._streams[name]
        return result

    async def get_stream_info(self, name: str) -> Optional[Dict[str, Any]]:
        """Get information about a stream."""
        return await self.client.get_stream_info(name)

    async def setup_default_streams(self) -> Dict[str, Dict[str, Any]]:
        """
        Create all default streams for the agent mesh.

        Returns:
            Dictionary of stream names to their info
        """
        results = {}

        for config in self.DEFAULT_STREAMS:
            try:
                info = await self.create_stream(config)
                results[config.name] = info
            except Exception as e:
                logger.error(
                    "stream_creation_failed",
                    name=config.name,
                    error=str(e),
                )
                results[config.name] = {"error": str(e)}

        logger.info(
            "default_streams_setup_complete",
            streams=list(results.keys()),
        )

        return results

    async def list_streams(self) -> List[Dict[str, Any]]:
        """List all streams."""
        streams = []

        for name in self._streams:
            info = await self.get_stream_info(name)
            if info:
                streams.append(info)

        return streams

    async def purge_stream(self, name: str) -> bool:
        """
        Purge all messages from a stream.

        Args:
            name: Stream name

        Returns:
            True if purged successfully
        """
        if not self.client._js:
            return False

        try:
            await self.client._js.purge_stream(name)
            logger.info("stream_purged", name=name)
            return True
        except Exception as e:
            logger.error("stream_purge_failed", name=name, error=str(e))
            return False

    async def get_all_stream_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics for all streams."""
        stats = {}

        for name in self._streams:
            info = await self.get_stream_info(name)
            if info:
                stats[name] = {
                    "messages": info.get("messages", 0),
                    "bytes": info.get("bytes", 0),
                    "consumers": info.get("consumer_count", 0),
                    "first_seq": info.get("first_seq", 0),
                    "last_seq": info.get("last_seq", 0),
                }

        return stats

    def get_stream_for_subject(self, subject: str) -> Optional[StreamConfig]:
        """
        Find which stream captures a given subject.

        Args:
            subject: Subject to look up

        Returns:
            StreamConfig if found, None otherwise
        """
        for config in self._streams.values():
            for pattern in config.subjects:
                if self._subject_matches(subject, pattern):
                    return config
        return None

    @staticmethod
    def _subject_matches(subject: str, pattern: str) -> bool:
        """Check if subject matches pattern (supports wildcards)."""
        subject_parts = subject.split(".")
        pattern_parts = pattern.split(".")

        for i, pattern_part in enumerate(pattern_parts):
            if pattern_part == ">":
                # Match rest of subject
                return True
            if pattern_part == "*":
                # Match single token
                if i >= len(subject_parts):
                    return False
                continue
            if i >= len(subject_parts):
                return False
            if pattern_part != subject_parts[i]:
                return False

        return len(subject_parts) == len(pattern_parts)
