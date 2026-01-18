"""
Messaging module for distributed agent mesh.

This module provides event streaming and messaging capabilities:
- NATS JetStream client for durable messaging
- Stream management for event persistence
- Consumer groups for load balancing
"""

from messaging.nats_client import NATSClient, Message
from messaging.stream_manager import StreamManager, StreamConfig
from messaging.consumer_manager import ConsumerManager, ConsumerConfig

__all__ = [
    "NATSClient",
    "Message",
    "StreamManager",
    "StreamConfig",
    "ConsumerManager",
    "ConsumerConfig",
]
