"""
Task Coordinator for Distributed Task Management.

Provides distributed task coordination capabilities:
- Task creation and assignment
- Task status tracking
- Distributed task execution
- Result aggregation
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set
from uuid import uuid4

import structlog

from agents.capability import CapabilityRequirement
from agents.discovery import DiscoveryService, DiscoveredAgent
from coordination.vector_clock import VectorClock
from messaging.nats_client import NATSClient, Message


logger = structlog.get_logger(__name__)


class TaskStatus(Enum):
    """Status of a task."""

    PENDING = "pending"  # Waiting to be assigned
    ASSIGNED = "assigned"  # Assigned to an agent
    RUNNING = "running"  # Currently executing
    COMPLETED = "completed"  # Successfully completed
    FAILED = "failed"  # Execution failed
    CANCELLED = "cancelled"  # Cancelled before completion
    TIMEOUT = "timeout"  # Timed out


class TaskPriority(Enum):
    """Task priority levels."""

    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3


@dataclass
class Task:
    """
    Represents a task in the distributed system.

    Attributes:
        task_id: Unique task identifier
        name: Human-readable task name
        data: Task payload/parameters
        requirements: Required capabilities
        priority: Task priority
        status: Current status
        assigned_to: Agent assigned to execute
        created_by: Agent that created the task
        timeout_seconds: Execution timeout
        created_at: Creation timestamp
        started_at: Execution start timestamp
        completed_at: Completion timestamp
        result: Task result (if completed)
        error: Error message (if failed)
        dependencies: Task IDs this depends on
        vector_clock: Vector clock at creation
    """

    task_id: str = ""
    name: str = ""
    data: Dict[str, Any] = field(default_factory=dict)
    requirements: List[CapabilityRequirement] = field(default_factory=list)
    priority: TaskPriority = TaskPriority.NORMAL
    status: TaskStatus = TaskStatus.PENDING
    assigned_to: Optional[str] = None
    created_by: Optional[str] = None
    timeout_seconds: float = 300.0
    created_at: datetime = field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    dependencies: List[str] = field(default_factory=list)
    vector_clock: Optional[VectorClock] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Generate task ID if not provided."""
        if not self.task_id:
            self.task_id = f"task-{uuid4().hex[:12]}"

    def is_complete(self) -> bool:
        """Check if task is in a terminal state."""
        return self.status in (
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.TIMEOUT,
        )

    def is_runnable(self) -> bool:
        """Check if task can be run."""
        return self.status in (TaskStatus.PENDING, TaskStatus.ASSIGNED)

    @property
    def duration_seconds(self) -> Optional[float]:
        """Get task duration if completed."""
        if self.started_at and self.completed_at:
            return (self.completed_at - self.started_at).total_seconds()
        return None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "task_id": self.task_id,
            "name": self.name,
            "data": self.data,
            "requirements": [r.to_dict() for r in self.requirements],
            "priority": self.priority.value,
            "status": self.status.value,
            "assigned_to": self.assigned_to,
            "created_by": self.created_by,
            "timeout_seconds": self.timeout_seconds,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "result": self.result,
            "error": self.error,
            "dependencies": self.dependencies,
            "vector_clock": self.vector_clock.to_dict() if self.vector_clock else None,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> Task:
        """Deserialize from dictionary."""
        requirements = [
            CapabilityRequirement.from_dict(r) for r in data.get("requirements", [])
        ]

        vc = None
        if data.get("vector_clock"):
            vc = VectorClock.from_dict(data["vector_clock"])

        return cls(
            task_id=data.get("task_id", ""),
            name=data.get("name", ""),
            data=data.get("data", {}),
            requirements=requirements,
            priority=TaskPriority(data.get("priority", 1)),
            status=TaskStatus(data.get("status", "pending")),
            assigned_to=data.get("assigned_to"),
            created_by=data.get("created_by"),
            timeout_seconds=data.get("timeout_seconds", 300.0),
            created_at=datetime.fromisoformat(data["created_at"]),
            started_at=(
                datetime.fromisoformat(data["started_at"])
                if data.get("started_at")
                else None
            ),
            completed_at=(
                datetime.fromisoformat(data["completed_at"])
                if data.get("completed_at")
                else None
            ),
            result=data.get("result"),
            error=data.get("error"),
            dependencies=data.get("dependencies", []),
            vector_clock=vc,
            metadata=data.get("metadata", {}),
        )


# Type alias for task handlers
TaskHandler = Callable[[Task], Awaitable[Dict[str, Any]]]


class TaskCoordinator:
    """
    Coordinates task distribution and execution across agents.

    Handles task assignment, execution tracking, and result collection.

    Example:
        >>> coordinator = TaskCoordinator(agent_id, nats_client, discovery)
        >>> await coordinator.start()
        >>>
        >>> # Create and submit task
        >>> task = Task(name="process-data", data={"input": "data.json"})
        >>> result = await coordinator.submit_task(task)
    """

    def __init__(
        self,
        agent_id: str,
        nats_client: NATSClient,
        discovery: DiscoveryService,
        max_concurrent: int = 10,
    ):
        """
        Initialize task coordinator.

        Args:
            agent_id: Local agent ID
            nats_client: NATS client for messaging
            discovery: Discovery service for finding agents
            max_concurrent: Max concurrent task executions
        """
        self.agent_id = agent_id
        self.nats = nats_client
        self.discovery = discovery
        self.max_concurrent = max_concurrent

        self._tasks: Dict[str, Task] = {}
        self._handlers: Dict[str, TaskHandler] = {}
        self._pending_results: Dict[str, asyncio.Future] = {}
        self._running_count = 0
        self._running = False

    async def start(self) -> None:
        """Start the task coordinator."""
        self._running = True

        # Subscribe to task events
        await self.nats.subscribe(
            "task.assigned",
            handler=self._handle_task_assigned,
            queue="task-workers",  # Load balance
        )

        await self.nats.subscribe(
            "task.completed",
            handler=self._handle_task_completed,
        )

        await self.nats.subscribe(
            "task.failed",
            handler=self._handle_task_failed,
        )

        logger.info("task_coordinator_started", agent_id=self.agent_id)

    async def stop(self) -> None:
        """Stop the task coordinator."""
        self._running = False

        # Cancel pending results
        for future in self._pending_results.values():
            if not future.done():
                future.cancel()

        self._pending_results.clear()

        logger.info("task_coordinator_stopped")

    def register_handler(self, task_name: str, handler: TaskHandler) -> None:
        """
        Register a handler for a specific task type.

        Args:
            task_name: Task name pattern
            handler: Async handler function
        """
        self._handlers[task_name] = handler
        logger.info("task_handler_registered", task_name=task_name)

    async def submit_task(
        self,
        task: Task,
        wait_for_result: bool = True,
        timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Submit a task for execution.

        Args:
            task: Task to submit
            wait_for_result: Whether to wait for completion
            timeout: Override task timeout

        Returns:
            Task result if wait_for_result, None otherwise
        """
        task.created_by = self.agent_id

        # Store task
        self._tasks[task.task_id] = task

        # Find best agent
        agent = self.discovery.find_best_agent(
            task.requirements,
            available_only=True,
        )

        if not agent:
            logger.warning("no_agent_available", task_id=task.task_id)
            task.status = TaskStatus.PENDING
            # Could implement retry logic here
            return None

        # Assign task
        task.assigned_to = agent.agent_id
        task.status = TaskStatus.ASSIGNED

        # Publish assignment
        await self.nats.publish(
            "task.assigned",
            task.to_dict(),
        )

        logger.info(
            "task_submitted",
            task_id=task.task_id,
            assigned_to=agent.agent_id,
        )

        if not wait_for_result:
            return None

        # Wait for result
        future: asyncio.Future = asyncio.Future()
        self._pending_results[task.task_id] = future

        try:
            result = await asyncio.wait_for(
                future,
                timeout=timeout or task.timeout_seconds,
            )
            return result

        except asyncio.TimeoutError:
            task.status = TaskStatus.TIMEOUT
            logger.warning("task_timeout", task_id=task.task_id)
            return None

        finally:
            self._pending_results.pop(task.task_id, None)

    async def _handle_task_assigned(self, msg: Message) -> None:
        """Handle incoming task assignment."""
        task = Task.from_dict(msg.data)

        # Check if assigned to us
        if task.assigned_to != self.agent_id:
            return

        # Check if we have capacity
        if self._running_count >= self.max_concurrent:
            logger.warning("at_capacity", task_id=task.task_id)
            # Reject task - could publish rejection event
            return

        # Check if we have a handler
        handler = self._handlers.get(task.name)
        if not handler:
            logger.warning("no_handler", task_id=task.task_id, name=task.name)
            await self._fail_task(task, "No handler registered")
            return

        # Execute task
        asyncio.create_task(self._execute_task(task, handler))

    async def _execute_task(self, task: Task, handler: TaskHandler) -> None:
        """Execute a task."""
        self._running_count += 1
        task.status = TaskStatus.RUNNING
        task.started_at = datetime.utcnow()

        logger.info("task_started", task_id=task.task_id, name=task.name)

        try:
            # Run handler with timeout
            result = await asyncio.wait_for(
                handler(task),
                timeout=task.timeout_seconds,
            )

            task.status = TaskStatus.COMPLETED
            task.result = result
            task.completed_at = datetime.utcnow()

            # Publish completion
            await self.nats.publish(
                "task.completed",
                task.to_dict(),
            )

            logger.info(
                "task_completed",
                task_id=task.task_id,
                duration=task.duration_seconds,
            )

        except asyncio.TimeoutError:
            await self._fail_task(task, "Execution timeout")

        except Exception as e:
            await self._fail_task(task, str(e))

        finally:
            self._running_count -= 1

    async def _fail_task(self, task: Task, error: str) -> None:
        """Mark task as failed and publish event."""
        task.status = TaskStatus.FAILED
        task.error = error
        task.completed_at = datetime.utcnow()

        await self.nats.publish(
            "task.failed",
            task.to_dict(),
        )

        logger.error("task_failed", task_id=task.task_id, error=error)

    async def _handle_task_completed(self, msg: Message) -> None:
        """Handle task completion event."""
        task = Task.from_dict(msg.data)

        # Update local task state
        if task.task_id in self._tasks:
            self._tasks[task.task_id] = task

        # Resolve pending result
        future = self._pending_results.get(task.task_id)
        if future and not future.done():
            future.set_result(task.result)

    async def _handle_task_failed(self, msg: Message) -> None:
        """Handle task failure event."""
        task = Task.from_dict(msg.data)

        # Update local task state
        if task.task_id in self._tasks:
            self._tasks[task.task_id] = task

        # Resolve pending result with error
        future = self._pending_results.get(task.task_id)
        if future and not future.done():
            future.set_exception(Exception(task.error))

    def get_task(self, task_id: str) -> Optional[Task]:
        """Get a task by ID."""
        return self._tasks.get(task_id)

    def get_pending_tasks(self) -> List[Task]:
        """Get all pending tasks."""
        return [t for t in self._tasks.values() if t.status == TaskStatus.PENDING]

    def get_running_tasks(self) -> List[Task]:
        """Get all running tasks."""
        return [t for t in self._tasks.values() if t.status == TaskStatus.RUNNING]

    def get_task_stats(self) -> Dict[str, Any]:
        """Get task statistics."""
        status_counts: Dict[str, int] = {}
        for task in self._tasks.values():
            status = task.status.value
            status_counts[status] = status_counts.get(status, 0) + 1

        return {
            "total": len(self._tasks),
            "running": self._running_count,
            "by_status": status_counts,
        }

    async def cancel_task(self, task_id: str) -> bool:
        """Cancel a pending or running task."""
        task = self._tasks.get(task_id)
        if not task:
            return False

        if task.is_complete():
            return False

        task.status = TaskStatus.CANCELLED
        task.completed_at = datetime.utcnow()

        await self.nats.publish(
            "task.cancelled",
            {"task_id": task_id, "cancelled_by": self.agent_id},
        )

        logger.info("task_cancelled", task_id=task_id)
        return True
