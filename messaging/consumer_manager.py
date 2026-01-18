"""
NATS JetStream Consumer Manager.

Manages durable consumers for reliable message processing in the agent mesh.
Provides consumer creation, configuration, and monitoring capabilities.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional

import structlog

from messaging.nats_client import NATSClient, Message


logger = structlog.get_logger(__name__)


class AckPolicy(Enum):
    """Acknowledgment policy for consumers."""

    NONE = "none"  # No acknowledgment required
    ALL = "all"  # Ack all messages up to sequence
    EXPLICIT = "explicit"  # Explicit per-message ack


class DeliverPolicy(Enum):
    """Message delivery policy."""

    ALL = "all"  # Deliver all messages
    LAST = "last"  # Deliver last message only
    NEW = "new"  # Only new messages
    BY_START_SEQUENCE = "by_start_sequence"  # From specific sequence
    BY_START_TIME = "by_start_time"  # From specific time


class ReplayPolicy(Enum):
    """Message replay policy."""

    INSTANT = "instant"  # Replay as fast as possible
    ORIGINAL = "original"  # Replay at original rate


@dataclass
class ConsumerConfig:
    """
    Configuration for a JetStream consumer.

    Attributes:
        name: Consumer name (durable name)
        stream: Source stream name
        filter_subject: Subject filter pattern
        ack_policy: Acknowledgment policy
        deliver_policy: Delivery policy
        replay_policy: Replay policy
        ack_wait_seconds: Ack timeout in seconds
        max_deliver: Max redelivery attempts
        max_ack_pending: Max pending acks
        max_waiting: Max waiting pull requests
        description: Human-readable description
    """

    name: str
    stream: str
    filter_subject: Optional[str] = None
    ack_policy: AckPolicy = AckPolicy.EXPLICIT
    deliver_policy: DeliverPolicy = DeliverPolicy.ALL
    replay_policy: ReplayPolicy = ReplayPolicy.INSTANT
    ack_wait_seconds: int = 30
    max_deliver: int = 5
    max_ack_pending: int = 1000
    max_waiting: int = 512
    description: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API calls."""
        config = {
            "durable_name": self.name,
            "ack_policy": self.ack_policy.value,
            "deliver_policy": self.deliver_policy.value,
            "replay_policy": self.replay_policy.value,
            "ack_wait": self.ack_wait_seconds * 1_000_000_000,
            "max_deliver": self.max_deliver,
            "max_ack_pending": self.max_ack_pending,
            "max_waiting": self.max_waiting,
            "description": self.description,
        }

        if self.filter_subject:
            config["filter_subject"] = self.filter_subject

        return config


# Predefined consumer configurations

AGENT_HEARTBEAT_CONSUMER = ConsumerConfig(
    name="agent-heartbeat-processor",
    stream="AGENT_EVENTS",
    filter_subject="agent.heartbeat",
    ack_policy=AckPolicy.EXPLICIT,
    deliver_policy=DeliverPolicy.NEW,
    ack_wait_seconds=10,
    max_deliver=3,
    description="Processes agent heartbeat events",
)

COORDINATION_CONSUMER = ConsumerConfig(
    name="coordination-handler",
    stream="COORDINATION",
    filter_subject="coordination.>",
    ack_policy=AckPolicy.EXPLICIT,
    deliver_policy=DeliverPolicy.ALL,
    ack_wait_seconds=30,
    max_deliver=5,
    description="Handles coordination protocol messages",
)

TASK_WORKER_CONSUMER = ConsumerConfig(
    name="task-worker",
    stream="TASKS",
    filter_subject="task.assigned",
    ack_policy=AckPolicy.EXPLICIT,
    deliver_policy=DeliverPolicy.ALL,
    ack_wait_seconds=60,
    max_deliver=3,
    description="Processes task assignments",
)


@dataclass
class ConsumerState:
    """
    Tracks state of a consumer.

    Attributes:
        config: Consumer configuration
        pending_count: Number of pending messages
        ack_floor: Last acknowledged sequence
        delivered_count: Total delivered messages
        redelivered_count: Total redelivered messages
        last_activity: Last message activity time
    """

    config: ConsumerConfig
    pending_count: int = 0
    ack_floor: int = 0
    delivered_count: int = 0
    redelivered_count: int = 0
    last_activity: Optional[datetime] = None
    active: bool = False


class ConsumerManager:
    """
    Manages JetStream consumers for the agent mesh.

    Provides consumer creation, subscription management, and monitoring.

    Example:
        >>> manager = ConsumerManager(client)
        >>> await manager.create_consumer(AGENT_HEARTBEAT_CONSUMER)
        >>> await manager.subscribe("agent-heartbeat-processor", handler)
    """

    def __init__(self, client: NATSClient):
        """
        Initialize consumer manager.

        Args:
            client: Connected NATSClient instance
        """
        self.client = client
        self._consumers: Dict[str, ConsumerState] = {}
        self._handlers: Dict[str, Callable[[Message], Awaitable[None]]] = {}
        self._subscription_tasks: Dict[str, asyncio.Task] = {}

    async def create_consumer(self, config: ConsumerConfig) -> ConsumerState:
        """
        Create a durable consumer.

        Args:
            config: Consumer configuration

        Returns:
            ConsumerState tracking the consumer
        """
        if not self.client._js:
            raise RuntimeError("JetStream not available")

        try:
            # Create consumer using JetStream API
            from nats.js.api import ConsumerConfig as NATSConsumerConfig

            nats_config = NATSConsumerConfig(
                durable_name=config.name,
                ack_policy=config.ack_policy.value,
                deliver_policy=config.deliver_policy.value,
                replay_policy=config.replay_policy.value,
                ack_wait=config.ack_wait_seconds,
                max_deliver=config.max_deliver,
                max_ack_pending=config.max_ack_pending,
                filter_subject=config.filter_subject,
                description=config.description,
            )

            await self.client._js.add_consumer(config.stream, nats_config)

            state = ConsumerState(config=config)
            self._consumers[config.name] = state

            logger.info(
                "consumer_created",
                name=config.name,
                stream=config.stream,
                filter=config.filter_subject,
            )

            return state

        except Exception as e:
            if "already exists" in str(e).lower():
                # Consumer exists, just track it
                state = ConsumerState(config=config)
                self._consumers[config.name] = state
                return state
            raise

    async def delete_consumer(self, name: str) -> bool:
        """Delete a consumer."""
        if name not in self._consumers:
            return False

        config = self._consumers[name].config

        try:
            if self.client._js:
                await self.client._js.delete_consumer(config.stream, name)

            # Stop subscription if active
            await self.stop_subscription(name)

            del self._consumers[name]
            logger.info("consumer_deleted", name=name)
            return True

        except Exception as e:
            logger.error("consumer_delete_failed", name=name, error=str(e))
            return False

    async def subscribe(
        self,
        consumer_name: str,
        handler: Callable[[Message], Awaitable[None]],
        queue_group: Optional[str] = None,
    ) -> bool:
        """
        Start consuming messages with handler.

        Args:
            consumer_name: Name of the consumer
            handler: Async message handler
            queue_group: Optional queue group for load balancing

        Returns:
            True if subscription started
        """
        if consumer_name not in self._consumers:
            logger.error("consumer_not_found", name=consumer_name)
            return False

        state = self._consumers[consumer_name]
        config = state.config

        self._handlers[consumer_name] = handler

        # Create subscription
        sub_id = await self.client.subscribe(
            subject=config.filter_subject or f"{config.stream}.>",
            handler=handler,
            queue=queue_group,
            durable=config.name,
            stream=config.stream,
        )

        state.active = True
        logger.info(
            "consumer_subscription_started",
            name=consumer_name,
            subject=config.filter_subject,
        )

        return True

    async def stop_subscription(self, consumer_name: str) -> bool:
        """Stop consuming messages."""
        if consumer_name not in self._consumers:
            return False

        state = self._consumers[consumer_name]

        # Cancel task if exists
        if consumer_name in self._subscription_tasks:
            self._subscription_tasks[consumer_name].cancel()
            try:
                await self._subscription_tasks[consumer_name]
            except asyncio.CancelledError:
                pass
            del self._subscription_tasks[consumer_name]

        state.active = False
        logger.info("consumer_subscription_stopped", name=consumer_name)
        return True

    async def get_consumer_info(self, name: str) -> Optional[Dict[str, Any]]:
        """Get information about a consumer."""
        if name not in self._consumers:
            return None

        state = self._consumers[name]
        config = state.config

        try:
            if self.client._js:
                info = await self.client._js.consumer_info(config.stream, name)
                return {
                    "name": name,
                    "stream": config.stream,
                    "pending": info.num_pending,
                    "waiting": info.num_waiting,
                    "ack_floor": info.ack_floor.stream_seq if info.ack_floor else 0,
                    "delivered": info.delivered.stream_seq if info.delivered else 0,
                    "redelivered": info.num_redelivered,
                    "active": state.active,
                }
        except Exception:
            pass

        return {
            "name": name,
            "stream": config.stream,
            "active": state.active,
        }

    async def list_consumers(self, stream: Optional[str] = None) -> List[Dict[str, Any]]:
        """List all consumers, optionally filtered by stream."""
        consumers = []

        for name, state in self._consumers.items():
            if stream and state.config.stream != stream:
                continue

            info = await self.get_consumer_info(name)
            if info:
                consumers.append(info)

        return consumers

    async def setup_default_consumers(self) -> Dict[str, ConsumerState]:
        """Create default consumers for the agent mesh."""
        defaults = [
            AGENT_HEARTBEAT_CONSUMER,
            COORDINATION_CONSUMER,
            TASK_WORKER_CONSUMER,
        ]

        results = {}
        for config in defaults:
            try:
                state = await self.create_consumer(config)
                results[config.name] = state
            except Exception as e:
                logger.error(
                    "default_consumer_creation_failed",
                    name=config.name,
                    error=str(e),
                )

        return results

    async def pause_consumer(self, name: str) -> bool:
        """Temporarily pause a consumer."""
        return await self.stop_subscription(name)

    async def resume_consumer(
        self,
        name: str,
        handler: Optional[Callable[[Message], Awaitable[None]]] = None,
    ) -> bool:
        """Resume a paused consumer."""
        if name not in self._consumers:
            return False

        handler = handler or self._handlers.get(name)
        if not handler:
            logger.error("no_handler_for_consumer", name=name)
            return False

        return await self.subscribe(name, handler)

    async def get_all_stats(self) -> Dict[str, Any]:
        """Get statistics for all consumers."""
        stats = {}

        for name in self._consumers:
            info = await self.get_consumer_info(name)
            if info:
                stats[name] = info

        return stats
