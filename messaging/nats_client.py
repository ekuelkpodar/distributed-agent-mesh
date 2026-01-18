"""
NATS JetStream Client for Agent Event Streaming.

Provides an async NATS client with JetStream support for:
- Durable message publishing and subscribing
- Exactly-once delivery semantics
- Consumer groups for load balancing
- Message replay and persistence
- Integration with vector clocks
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional, Union

import nats
from nats.aio.client import Client as NATSConnection
from nats.aio.msg import Msg
from nats.js.api import ConsumerConfig as NATSConsumerConfig
from nats.js.api import StreamConfig as NATSStreamConfig
from nats.js.client import JetStreamContext
from nats.js.errors import NotFoundError
import structlog

from coordination.vector_clock import VectorClock


logger = structlog.get_logger(__name__)


# Type alias for message handlers
MessageHandler = Callable[["Message"], Awaitable[None]]


@dataclass
class Message:
    """
    Represents a message in the agent mesh.

    Attributes:
        subject: Message subject/topic
        data: Message payload
        vector_clock: Attached vector clock for causality
        reply: Reply subject for request-reply pattern
        headers: Message headers
        sequence: JetStream sequence number
        timestamp: Message timestamp
        stream: Source stream name
    """

    subject: str
    data: Dict[str, Any]
    vector_clock: Optional[VectorClock] = None
    reply: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)
    sequence: int = 0
    timestamp: Optional[datetime] = None
    stream: Optional[str] = None

    def to_bytes(self) -> bytes:
        """Serialize message to bytes for transmission."""
        payload = {
            "data": self.data,
            "timestamp": datetime.utcnow().isoformat(),
        }

        if self.vector_clock:
            payload["vector_clock"] = self.vector_clock.to_dict()

        return json.dumps(payload).encode("utf-8")

    @classmethod
    def from_nats_msg(cls, msg: Msg) -> Message:
        """Create from NATS message."""
        try:
            payload = json.loads(msg.data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = {"raw": msg.data.decode("utf-8", errors="replace")}

        vector_clock = None
        if "vector_clock" in payload:
            vector_clock = VectorClock.from_dict(payload["vector_clock"])

        timestamp = None
        if "timestamp" in payload:
            try:
                timestamp = datetime.fromisoformat(payload["timestamp"])
            except ValueError:
                pass

        return cls(
            subject=msg.subject,
            data=payload.get("data", payload),
            vector_clock=vector_clock,
            reply=msg.reply,
            headers=dict(msg.headers) if msg.headers else {},
            timestamp=timestamp,
        )


class NATSClient:
    """
    Async NATS JetStream client for agent communication.

    Provides publish/subscribe messaging with durable streams,
    consumer groups, and exactly-once delivery.

    Example:
        >>> async with NATSClient() as client:
        ...     await client.publish("agent.events", {"type": "heartbeat"})
        ...     await client.subscribe("agent.>", handler=process_message)
    """

    def __init__(
        self,
        servers: Union[str, List[str]] = "nats://localhost:4222",
        name: Optional[str] = None,
        max_reconnect_attempts: int = 60,
        reconnect_time_wait: float = 2.0,
    ):
        """
        Initialize NATS client.

        Args:
            servers: NATS server URL(s)
            name: Client name for identification
            max_reconnect_attempts: Max reconnection attempts
            reconnect_time_wait: Wait time between reconnects
        """
        if isinstance(servers, str):
            servers = [servers]

        self.servers = servers
        self.name = name
        self.max_reconnect_attempts = max_reconnect_attempts
        self.reconnect_time_wait = reconnect_time_wait

        self._nc: Optional[NATSConnection] = None
        self._js: Optional[JetStreamContext] = None
        self._subscriptions: Dict[str, Any] = {}
        self._connected = False

    async def __aenter__(self) -> NATSClient:
        """Async context manager entry."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        await self.close()

    @property
    def is_connected(self) -> bool:
        """Check if client is connected."""
        return self._connected and self._nc is not None and self._nc.is_connected

    async def connect(self) -> None:
        """Connect to NATS server(s)."""
        if self._nc is not None and self._nc.is_connected:
            return

        async def error_cb(e: Exception) -> None:
            logger.error("nats_error", error=str(e))

        async def disconnected_cb() -> None:
            logger.warning("nats_disconnected")
            self._connected = False

        async def reconnected_cb() -> None:
            logger.info("nats_reconnected")
            self._connected = True

        async def closed_cb() -> None:
            logger.info("nats_closed")
            self._connected = False

        self._nc = await nats.connect(
            servers=self.servers,
            name=self.name,
            max_reconnect_attempts=self.max_reconnect_attempts,
            reconnect_time_wait=self.reconnect_time_wait,
            error_cb=error_cb,
            disconnected_cb=disconnected_cb,
            reconnected_cb=reconnected_cb,
            closed_cb=closed_cb,
        )

        # Get JetStream context
        self._js = self._nc.jetstream()
        self._connected = True

        logger.info(
            "nats_connected",
            servers=self.servers,
            client_id=self._nc.client_id,
        )

    async def close(self) -> None:
        """Close connection and clean up subscriptions."""
        # Unsubscribe all
        for sub in self._subscriptions.values():
            try:
                await sub.unsubscribe()
            except Exception:
                pass

        self._subscriptions.clear()

        # Close connection
        if self._nc and self._nc.is_connected:
            await self._nc.drain()
            await self._nc.close()

        self._nc = None
        self._js = None
        self._connected = False

        logger.info("nats_connection_closed")

    async def publish(
        self,
        subject: str,
        data: Dict[str, Any],
        vector_clock: Optional[VectorClock] = None,
        headers: Optional[Dict[str, str]] = None,
        stream: Optional[str] = None,
    ) -> Optional[int]:
        """
        Publish a message.

        Args:
            subject: Message subject
            data: Message payload
            vector_clock: Vector clock to attach
            headers: Message headers
            stream: Target stream for JetStream publishing

        Returns:
            Sequence number if published to stream, None otherwise
        """
        if not self.is_connected:
            raise RuntimeError("Not connected to NATS")

        msg = Message(
            subject=subject,
            data=data,
            vector_clock=vector_clock,
            headers=headers or {},
        )

        payload = msg.to_bytes()

        if stream and self._js:
            # Publish to JetStream
            ack = await self._js.publish(
                subject,
                payload,
                headers=headers,
            )
            logger.debug(
                "message_published_js",
                subject=subject,
                stream=ack.stream,
                seq=ack.seq,
            )
            return ack.seq
        else:
            # Core NATS publish
            await self._nc.publish(subject, payload, headers=headers)
            logger.debug("message_published", subject=subject)
            return None

    async def request(
        self,
        subject: str,
        data: Dict[str, Any],
        timeout: float = 5.0,
        vector_clock: Optional[VectorClock] = None,
    ) -> Message:
        """
        Send request and wait for response.

        Args:
            subject: Request subject
            data: Request payload
            timeout: Response timeout in seconds
            vector_clock: Vector clock to attach

        Returns:
            Response message
        """
        if not self.is_connected:
            raise RuntimeError("Not connected to NATS")

        msg = Message(subject=subject, data=data, vector_clock=vector_clock)
        response = await self._nc.request(subject, msg.to_bytes(), timeout=timeout)

        return Message.from_nats_msg(response)

    async def subscribe(
        self,
        subject: str,
        handler: MessageHandler,
        queue: Optional[str] = None,
        durable: Optional[str] = None,
        stream: Optional[str] = None,
    ) -> str:
        """
        Subscribe to messages on a subject.

        Args:
            subject: Subject pattern to subscribe to (supports wildcards)
            handler: Async callback for received messages
            queue: Queue group name for load balancing
            durable: Durable consumer name for JetStream
            stream: Stream name for JetStream subscription

        Returns:
            Subscription ID
        """
        if not self.is_connected:
            raise RuntimeError("Not connected to NATS")

        async def message_handler(msg: Msg) -> None:
            try:
                parsed = Message.from_nats_msg(msg)
                await handler(parsed)

                # Acknowledge if JetStream
                if hasattr(msg, "ack"):
                    await msg.ack()

            except Exception as e:
                logger.error(
                    "message_handler_error",
                    subject=msg.subject,
                    error=str(e),
                )

        if stream and durable and self._js:
            # JetStream pull subscription
            try:
                sub = await self._js.subscribe(
                    subject,
                    queue=queue,
                    durable=durable,
                    stream=stream,
                    cb=message_handler,
                )
            except NotFoundError:
                # Stream doesn't exist, use core NATS
                sub = await self._nc.subscribe(
                    subject,
                    queue=queue,
                    cb=message_handler,
                )
        else:
            # Core NATS subscription
            sub = await self._nc.subscribe(
                subject,
                queue=queue,
                cb=message_handler,
            )

        sub_id = f"{subject}:{queue or 'default'}"
        self._subscriptions[sub_id] = sub

        logger.info(
            "subscribed",
            subject=subject,
            queue=queue,
            durable=durable,
            stream=stream,
        )

        return sub_id

    async def unsubscribe(self, sub_id: str) -> bool:
        """
        Unsubscribe from a subscription.

        Args:
            sub_id: Subscription ID returned from subscribe()

        Returns:
            True if unsubscribed successfully
        """
        if sub_id not in self._subscriptions:
            return False

        sub = self._subscriptions[sub_id]
        await sub.unsubscribe()
        del self._subscriptions[sub_id]

        logger.info("unsubscribed", sub_id=sub_id)
        return True

    async def create_stream(
        self,
        name: str,
        subjects: List[str],
        max_msgs: int = -1,
        max_bytes: int = -1,
        max_age: float = 0,
        replicas: int = 1,
    ) -> Dict[str, Any]:
        """
        Create a JetStream stream.

        Args:
            name: Stream name
            subjects: Subjects to capture
            max_msgs: Max messages to retain (-1 for unlimited)
            max_bytes: Max bytes to retain (-1 for unlimited)
            max_age: Max age in seconds (0 for unlimited)
            replicas: Number of replicas

        Returns:
            Stream info
        """
        if not self._js:
            raise RuntimeError("JetStream not available")

        config = NATSStreamConfig(
            name=name,
            subjects=subjects,
            max_msgs=max_msgs,
            max_bytes=max_bytes,
            max_age=max_age if max_age > 0 else None,
            num_replicas=replicas,
        )

        try:
            info = await self._js.add_stream(config)
            logger.info("stream_created", name=name, subjects=subjects)
            return {
                "name": info.config.name,
                "subjects": info.config.subjects,
                "messages": info.state.messages,
                "bytes": info.state.bytes,
            }
        except Exception as e:
            if "already exists" in str(e).lower():
                # Update existing stream
                info = await self._js.update_stream(config)
                return {
                    "name": info.config.name,
                    "subjects": info.config.subjects,
                    "messages": info.state.messages,
                    "bytes": info.state.bytes,
                }
            raise

    async def delete_stream(self, name: str) -> bool:
        """Delete a JetStream stream."""
        if not self._js:
            return False

        try:
            await self._js.delete_stream(name)
            logger.info("stream_deleted", name=name)
            return True
        except NotFoundError:
            return False

    async def get_stream_info(self, name: str) -> Optional[Dict[str, Any]]:
        """Get information about a stream."""
        if not self._js:
            return None

        try:
            info = await self._js.stream_info(name)
            return {
                "name": info.config.name,
                "subjects": info.config.subjects,
                "messages": info.state.messages,
                "bytes": info.state.bytes,
                "first_seq": info.state.first_seq,
                "last_seq": info.state.last_seq,
                "consumer_count": info.state.consumer_count,
            }
        except NotFoundError:
            return None

    async def health_check(self) -> Dict[str, Any]:
        """Check NATS connection health."""
        if not self._nc:
            return {"status": "disconnected", "error": "No connection"}

        try:
            if self._nc.is_connected:
                return {
                    "status": "healthy",
                    "connected_url": str(self._nc.connected_url),
                    "client_id": self._nc.client_id,
                    "max_payload": self._nc.max_payload,
                }
            else:
                return {"status": "unhealthy", "error": "Connection lost"}
        except Exception as e:
            return {"status": "unhealthy", "error": str(e)}
