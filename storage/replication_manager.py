"""
CouchDB Replication Manager for Multi-Master Synchronization.

Manages bidirectional continuous replication between CouchDB nodes
in the agent mesh cluster. Provides:

- Automatic replication setup between nodes
- Replication monitoring and health checks
- Failover and recovery handling
- Replication statistics
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
import structlog

from storage.couchdb_client import CouchDBClient, CouchDBError


logger = structlog.get_logger(__name__)


class ReplicationState(Enum):
    """State of a replication job."""

    INITIALIZING = "initializing"
    RUNNING = "running"
    PAUSED = "paused"
    ERROR = "error"
    COMPLETED = "completed"


@dataclass
class ReplicationJob:
    """
    Represents a replication job between two CouchDB nodes.

    Attributes:
        job_id: Unique identifier for this replication
        source: Source database URL
        target: Target database URL
        continuous: Whether replication is continuous
        state: Current replication state
        docs_read: Number of documents read
        docs_written: Number of documents written
        last_seq: Last processed sequence ID
        error: Error message if in error state
    """

    job_id: str
    source: str
    target: str
    continuous: bool = True
    state: ReplicationState = ReplicationState.INITIALIZING
    docs_read: int = 0
    docs_written: int = 0
    last_seq: str = ""
    error: Optional[str] = None
    created_at: datetime = field(default_factory=datetime.utcnow)
    updated_at: datetime = field(default_factory=datetime.utcnow)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "job_id": self.job_id,
            "source": self.source,
            "target": self.target,
            "continuous": self.continuous,
            "state": self.state.value,
            "docs_read": self.docs_read,
            "docs_written": self.docs_written,
            "last_seq": self.last_seq,
            "error": self.error,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class ClusterNode:
    """
    Represents a CouchDB node in the cluster.

    Attributes:
        node_id: Unique node identifier
        url: HTTP URL to the node
        username: Authentication username
        password: Authentication password
        healthy: Whether node is currently healthy
    """

    node_id: str
    url: str
    username: str = "admin"
    password: str = "password"
    healthy: bool = True
    last_check: Optional[datetime] = None

    @property
    def auth_url(self) -> str:
        """URL with embedded credentials."""
        # Parse URL and insert credentials
        if "://" in self.url:
            protocol, rest = self.url.split("://", 1)
            return f"{protocol}://{self.username}:{self.password}@{rest}"
        return self.url


class ReplicationManager:
    """
    Manages CouchDB replication for the agent mesh cluster.

    Sets up bidirectional continuous replication between all nodes
    in the cluster, monitors replication health, and handles recovery.

    Example:
        >>> manager = ReplicationManager()
        >>> manager.add_node("alpha", "http://localhost:5984", "admin", "password")
        >>> manager.add_node("beta", "http://localhost:5985", "admin", "password")
        >>> await manager.setup_replication("agent_states")
        >>> status = await manager.get_replication_status()
    """

    def __init__(self, databases: Optional[List[str]] = None):
        """
        Initialize replication manager.

        Args:
            databases: List of database names to replicate
        """
        self.databases = databases or ["agent_states", "coordination", "events"]
        self.nodes: Dict[str, ClusterNode] = {}
        self.replications: Dict[str, ReplicationJob] = {}
        self._clients: Dict[str, CouchDBClient] = {}
        self._running = False
        self._monitor_task: Optional[asyncio.Task] = None

    def add_node(
        self,
        node_id: str,
        url: str,
        username: str = "admin",
        password: str = "password",
    ) -> ClusterNode:
        """
        Add a node to the cluster.

        Args:
            node_id: Unique identifier for the node
            url: HTTP URL to the node
            username: Authentication username
            password: Authentication password

        Returns:
            The created ClusterNode
        """
        node = ClusterNode(
            node_id=node_id,
            url=url.rstrip("/"),
            username=username,
            password=password,
        )
        self.nodes[node_id] = node

        # Create client for this node
        self._clients[node_id] = CouchDBClient(
            url=url,
            username=username,
            password=password,
        )

        logger.info("node_added", node_id=node_id, url=url)
        return node

    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the cluster."""
        if node_id not in self.nodes:
            return False

        del self.nodes[node_id]
        if node_id in self._clients:
            del self._clients[node_id]

        logger.info("node_removed", node_id=node_id)
        return True

    async def setup_replication(
        self,
        db_name: str,
        bidirectional: bool = True,
    ) -> List[ReplicationJob]:
        """
        Set up replication for a database across all nodes.

        Args:
            db_name: Database name to replicate
            bidirectional: Create replications in both directions

        Returns:
            List of created ReplicationJobs
        """
        jobs = []
        node_list = list(self.nodes.values())

        # Ensure database exists on all nodes
        for node in node_list:
            client = self._clients[node.node_id]
            await client.connect()
            await client.create_database(db_name)

        # Create replication pairs
        for i, source_node in enumerate(node_list):
            for target_node in node_list[i + 1:]:
                # Forward replication
                job = await self._create_replication(
                    source_node, target_node, db_name
                )
                jobs.append(job)

                # Reverse replication if bidirectional
                if bidirectional:
                    job = await self._create_replication(
                        target_node, source_node, db_name
                    )
                    jobs.append(job)

        logger.info(
            "replication_setup_complete",
            database=db_name,
            num_jobs=len(jobs),
            bidirectional=bidirectional,
        )

        return jobs

    async def _create_replication(
        self,
        source_node: ClusterNode,
        target_node: ClusterNode,
        db_name: str,
    ) -> ReplicationJob:
        """Create a single replication job."""
        job_id = f"{source_node.node_id}->{target_node.node_id}:{db_name}"

        # Use the first healthy node to create the replication
        admin_client = None
        for client in self._clients.values():
            try:
                await client.connect()
                health = await client.health_check()
                if health["status"] == "healthy":
                    admin_client = client
                    break
            except Exception:
                continue

        if not admin_client:
            raise CouchDBError("No healthy nodes available")

        # Create replication document
        replication_doc = {
            "_id": job_id,
            "source": f"{source_node.auth_url}/{db_name}",
            "target": f"{target_node.auth_url}/{db_name}",
            "continuous": True,
            "create_target": True,
        }

        try:
            # Create _replicator database if needed
            await admin_client.create_database("_replicator")

            # Create replication document
            await admin_client._request(
                "PUT",
                f"/_replicator/{job_id}",
                data=replication_doc,
            )

            job = ReplicationJob(
                job_id=job_id,
                source=f"{source_node.url}/{db_name}",
                target=f"{target_node.url}/{db_name}",
                continuous=True,
                state=ReplicationState.RUNNING,
            )
            self.replications[job_id] = job

            logger.info(
                "replication_created",
                job_id=job_id,
                source=source_node.node_id,
                target=target_node.node_id,
                database=db_name,
            )

            return job

        except CouchDBError as e:
            if e.status_code == 409:  # Already exists
                job = ReplicationJob(
                    job_id=job_id,
                    source=f"{source_node.url}/{db_name}",
                    target=f"{target_node.url}/{db_name}",
                    continuous=True,
                    state=ReplicationState.RUNNING,
                )
                self.replications[job_id] = job
                return job
            raise

    async def stop_replication(self, job_id: str) -> bool:
        """Stop a replication job."""
        if job_id not in self.replications:
            return False

        for client in self._clients.values():
            try:
                await client.connect()
                # Get current revision
                result = await client._request("GET", f"/_replicator/{job_id}")
                rev = result.get("_rev")

                if rev:
                    await client._request(
                        "DELETE",
                        f"/_replicator/{job_id}",
                        params={"rev": rev},
                    )

                del self.replications[job_id]
                logger.info("replication_stopped", job_id=job_id)
                return True

            except Exception:
                continue

        return False

    async def get_replication_status(self) -> Dict[str, Any]:
        """Get status of all replications."""
        status = {
            "healthy": True,
            "nodes": {},
            "replications": {},
        }

        # Check node health
        for node_id, node in self.nodes.items():
            client = self._clients[node_id]
            try:
                await client.connect()
                health = await client.health_check()
                node.healthy = health["status"] == "healthy"
                node.last_check = datetime.utcnow()
                status["nodes"][node_id] = {
                    "healthy": node.healthy,
                    "url": node.url,
                    "last_check": node.last_check.isoformat(),
                }
            except Exception as e:
                node.healthy = False
                status["healthy"] = False
                status["nodes"][node_id] = {
                    "healthy": False,
                    "error": str(e),
                }

        # Check replication status
        for job_id, job in self.replications.items():
            status["replications"][job_id] = job.to_dict()

        return status

    async def check_replication_health(self) -> List[str]:
        """
        Check health of all replications.

        Returns:
            List of job IDs with issues
        """
        issues = []

        for client in self._clients.values():
            try:
                await client.connect()
                # Get active tasks
                result = await client._request("GET", "/_active_tasks")

                for task in result:
                    if task.get("type") == "replication":
                        # Check for errors
                        if "error" in task:
                            job_id = task.get("doc_id", "unknown")
                            if job_id in self.replications:
                                self.replications[job_id].state = ReplicationState.ERROR
                                self.replications[job_id].error = task.get("error")
                                issues.append(job_id)

                break  # Only need to check one node

            except Exception:
                continue

        return issues

    async def start_monitoring(self, interval: float = 30.0) -> None:
        """Start background monitoring of replications."""
        self._running = True

        async def monitor_loop():
            while self._running:
                try:
                    issues = await self.check_replication_health()
                    if issues:
                        logger.warning(
                            "replication_issues_detected",
                            issues=issues,
                        )
                except Exception as e:
                    logger.error("monitoring_error", error=str(e))

                await asyncio.sleep(interval)

        self._monitor_task = asyncio.create_task(monitor_loop())
        logger.info("replication_monitoring_started", interval=interval)

    async def stop_monitoring(self) -> None:
        """Stop background monitoring."""
        self._running = False
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
        logger.info("replication_monitoring_stopped")

    async def close(self) -> None:
        """Close all connections."""
        await self.stop_monitoring()
        for client in self._clients.values():
            await client.close()

    def get_node_clients(self) -> Dict[str, CouchDBClient]:
        """Get all node clients."""
        return self._clients.copy()
