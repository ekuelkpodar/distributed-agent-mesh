"""
Async CouchDB Client for Distributed Agent State Storage.

Provides an async client wrapper for CouchDB with support for:
- CRUD operations on documents
- Conflict detection and resolution
- Bulk operations
- Change feeds for real-time updates
- Integration with vector clocks
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple
from urllib.parse import urljoin

import aiohttp
import structlog

from coordination.vector_clock import VectorClock
from coordination.conflict_resolver import (
    ConflictResolver,
    ConflictResolutionStrategy,
    ConflictingState,
)


logger = structlog.get_logger(__name__)


class CouchDBError(Exception):
    """Base exception for CouchDB errors."""

    def __init__(self, message: str, status_code: int = 0, response: Optional[Dict] = None):
        super().__init__(message)
        self.status_code = status_code
        self.response = response or {}


class DocumentNotFoundError(CouchDBError):
    """Document not found in database."""

    pass


class ConflictError(CouchDBError):
    """Document update conflict."""

    pass


class DatabaseNotFoundError(CouchDBError):
    """Database not found."""

    pass


@dataclass
class Document:
    """
    Represents a CouchDB document with metadata.

    Attributes:
        id: Document ID
        rev: Current revision
        data: Document data
        vector_clock: Associated vector clock
        conflicts: List of conflicting revisions
    """

    id: str
    rev: Optional[str] = None
    data: Dict[str, Any] = field(default_factory=dict)
    vector_clock: Optional[VectorClock] = None
    conflicts: List[str] = field(default_factory=list)

    def to_couchdb(self) -> Dict[str, Any]:
        """Convert to CouchDB document format."""
        doc = {"_id": self.id, **self.data}

        if self.rev:
            doc["_rev"] = self.rev

        if self.vector_clock:
            doc["_vector_clock"] = self.vector_clock.to_dict()

        return doc

    @classmethod
    def from_couchdb(cls, doc: Dict[str, Any]) -> Document:
        """Create from CouchDB document format."""
        doc_copy = doc.copy()

        doc_id = doc_copy.pop("_id", "")
        rev = doc_copy.pop("_rev", None)
        conflicts = doc_copy.pop("_conflicts", [])
        vc_data = doc_copy.pop("_vector_clock", None)

        vector_clock = VectorClock.from_dict(vc_data) if vc_data else None

        return cls(
            id=doc_id,
            rev=rev,
            data=doc_copy,
            vector_clock=vector_clock,
            conflicts=conflicts,
        )


class CouchDBClient:
    """
    Async client for CouchDB with distributed coordination support.

    Example:
        >>> async with CouchDBClient("http://localhost:5984") as client:
        ...     await client.create_database("agents")
        ...     doc = await client.save_document("agents", "agent-1", {"status": "active"})
        ...     print(doc.rev)
    """

    def __init__(
        self,
        url: str = "http://localhost:5984",
        username: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 30.0,
        conflict_strategy: ConflictResolutionStrategy = ConflictResolutionStrategy.LAST_WRITE_WINS,
    ):
        """
        Initialize CouchDB client.

        Args:
            url: CouchDB server URL
            username: Authentication username
            password: Authentication password
            timeout: Request timeout in seconds
            conflict_strategy: Default conflict resolution strategy
        """
        self.url = url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.conflict_resolver = ConflictResolver(strategy=conflict_strategy)

        self._session: Optional[aiohttp.ClientSession] = None
        self._auth: Optional[aiohttp.BasicAuth] = None

        if username and password:
            self._auth = aiohttp.BasicAuth(username, password)

    async def __aenter__(self) -> CouchDBClient:
        """Async context manager entry."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Async context manager exit."""
        await self.close()

    async def connect(self) -> None:
        """Create HTTP session."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=self.timeout,
                auth=self._auth,
                headers={"Content-Type": "application/json"},
            )

    async def close(self) -> None:
        """Close HTTP session."""
        if self._session and not self._session.closed:
            await self._session.close()

    async def _request(
        self,
        method: str,
        path: str,
        data: Optional[Dict] = None,
        params: Optional[Dict] = None,
    ) -> Dict[str, Any]:
        """Make HTTP request to CouchDB."""
        if not self._session:
            await self.connect()

        url = urljoin(self.url + "/", path.lstrip("/"))

        async with self._session.request(
            method,
            url,
            json=data,
            params=params,
        ) as response:
            result = await response.json()

            if response.status == 404:
                if "no_db_file" in str(result.get("reason", "")):
                    raise DatabaseNotFoundError(
                        f"Database not found: {path}",
                        status_code=404,
                        response=result,
                    )
                raise DocumentNotFoundError(
                    f"Document not found: {path}",
                    status_code=404,
                    response=result,
                )

            if response.status == 409:
                raise ConflictError(
                    f"Document conflict: {path}",
                    status_code=409,
                    response=result,
                )

            if response.status >= 400:
                raise CouchDBError(
                    f"CouchDB error: {result.get('reason', 'Unknown')}",
                    status_code=response.status,
                    response=result,
                )

            return result

    # Database operations

    async def list_databases(self) -> List[str]:
        """List all databases."""
        return await self._request("GET", "/_all_dbs")

    async def create_database(self, db_name: str) -> bool:
        """
        Create a new database.

        Args:
            db_name: Database name

        Returns:
            True if created, False if already exists
        """
        try:
            await self._request("PUT", f"/{db_name}")
            logger.info("database_created", database=db_name)
            return True
        except CouchDBError as e:
            if e.status_code == 412:  # Already exists
                return False
            raise

    async def delete_database(self, db_name: str) -> bool:
        """Delete a database."""
        try:
            await self._request("DELETE", f"/{db_name}")
            logger.info("database_deleted", database=db_name)
            return True
        except DatabaseNotFoundError:
            return False

    async def database_exists(self, db_name: str) -> bool:
        """Check if database exists."""
        try:
            await self._request("HEAD", f"/{db_name}")
            return True
        except DatabaseNotFoundError:
            return False

    async def database_info(self, db_name: str) -> Dict[str, Any]:
        """Get database information."""
        return await self._request("GET", f"/{db_name}")

    # Document operations

    async def get_document(
        self,
        db_name: str,
        doc_id: str,
        include_conflicts: bool = False,
    ) -> Document:
        """
        Get a document by ID.

        Args:
            db_name: Database name
            doc_id: Document ID
            include_conflicts: Include conflicting revisions

        Returns:
            Document instance
        """
        params = {}
        if include_conflicts:
            params["conflicts"] = "true"

        result = await self._request("GET", f"/{db_name}/{doc_id}", params=params)
        return Document.from_couchdb(result)

    async def save_document(
        self,
        db_name: str,
        doc_id: str,
        data: Dict[str, Any],
        vector_clock: Optional[VectorClock] = None,
        rev: Optional[str] = None,
    ) -> Document:
        """
        Save or update a document.

        Args:
            db_name: Database name
            doc_id: Document ID
            data: Document data
            vector_clock: Vector clock to attach
            rev: Revision for updates (optional, will be fetched if needed)

        Returns:
            Updated Document with new revision
        """
        doc = Document(id=doc_id, data=data, vector_clock=vector_clock, rev=rev)

        # Try to get existing revision if not provided
        if not rev:
            try:
                existing = await self.get_document(db_name, doc_id)
                doc.rev = existing.rev
            except DocumentNotFoundError:
                pass

        result = await self._request("PUT", f"/{db_name}/{doc_id}", data=doc.to_couchdb())

        doc.rev = result.get("rev")
        logger.debug("document_saved", database=db_name, doc_id=doc_id, rev=doc.rev)

        return doc

    async def delete_document(
        self,
        db_name: str,
        doc_id: str,
        rev: Optional[str] = None,
    ) -> bool:
        """
        Delete a document.

        Args:
            db_name: Database name
            doc_id: Document ID
            rev: Document revision (will be fetched if not provided)

        Returns:
            True if deleted
        """
        if not rev:
            try:
                doc = await self.get_document(db_name, doc_id)
                rev = doc.rev
            except DocumentNotFoundError:
                return False

        await self._request("DELETE", f"/{db_name}/{doc_id}", params={"rev": rev})
        logger.info("document_deleted", database=db_name, doc_id=doc_id)
        return True

    async def document_exists(self, db_name: str, doc_id: str) -> bool:
        """Check if document exists."""
        try:
            await self._request("HEAD", f"/{db_name}/{doc_id}")
            return True
        except DocumentNotFoundError:
            return False

    # Bulk operations

    async def bulk_get(
        self,
        db_name: str,
        doc_ids: List[str],
    ) -> List[Document]:
        """
        Get multiple documents by ID.

        Args:
            db_name: Database name
            doc_ids: List of document IDs

        Returns:
            List of Documents
        """
        result = await self._request(
            "POST",
            f"/{db_name}/_all_docs",
            data={"keys": doc_ids},
            params={"include_docs": "true"},
        )

        documents = []
        for row in result.get("rows", []):
            if "doc" in row:
                documents.append(Document.from_couchdb(row["doc"]))

        return documents

    async def bulk_save(
        self,
        db_name: str,
        documents: List[Document],
    ) -> List[Dict[str, Any]]:
        """
        Save multiple documents.

        Args:
            db_name: Database name
            documents: List of Documents to save

        Returns:
            List of results with id, rev, and ok status
        """
        docs = [doc.to_couchdb() for doc in documents]
        result = await self._request("POST", f"/{db_name}/_bulk_docs", data={"docs": docs})

        return result

    # Query operations

    async def find(
        self,
        db_name: str,
        selector: Dict[str, Any],
        fields: Optional[List[str]] = None,
        limit: int = 100,
        skip: int = 0,
        sort: Optional[List[Dict[str, str]]] = None,
    ) -> List[Document]:
        """
        Find documents using Mango query.

        Args:
            db_name: Database name
            selector: Mango selector
            fields: Fields to return
            limit: Maximum documents to return
            skip: Number of documents to skip
            sort: Sort specification

        Returns:
            List of matching Documents
        """
        query = {
            "selector": selector,
            "limit": limit,
            "skip": skip,
        }

        if fields:
            query["fields"] = fields
        if sort:
            query["sort"] = sort

        result = await self._request("POST", f"/{db_name}/_find", data=query)

        return [Document.from_couchdb(doc) for doc in result.get("docs", [])]

    async def all_docs(
        self,
        db_name: str,
        include_docs: bool = True,
        limit: int = 100,
        skip: int = 0,
    ) -> List[Document]:
        """Get all documents in database."""
        params = {
            "include_docs": str(include_docs).lower(),
            "limit": str(limit),
            "skip": str(skip),
        }

        result = await self._request("GET", f"/{db_name}/_all_docs", params=params)

        documents = []
        for row in result.get("rows", []):
            if "doc" in row:
                documents.append(Document.from_couchdb(row["doc"]))

        return documents

    # Conflict handling

    async def get_conflicts(self, db_name: str, doc_id: str) -> List[Document]:
        """
        Get all conflicting versions of a document.

        Args:
            db_name: Database name
            doc_id: Document ID

        Returns:
            List of conflicting Document versions
        """
        doc = await self.get_document(db_name, doc_id, include_conflicts=True)

        if not doc.conflicts:
            return [doc]

        # Fetch all conflicting revisions
        conflicts = [doc]
        for rev in doc.conflicts:
            result = await self._request(
                "GET", f"/{db_name}/{doc_id}", params={"rev": rev}
            )
            conflicts.append(Document.from_couchdb(result))

        return conflicts

    async def resolve_conflicts(
        self,
        db_name: str,
        doc_id: str,
        strategy: Optional[ConflictResolutionStrategy] = None,
    ) -> Document:
        """
        Automatically resolve conflicts for a document.

        Args:
            db_name: Database name
            doc_id: Document ID
            strategy: Resolution strategy (uses default if not provided)

        Returns:
            Resolved Document
        """
        conflicts = await self.get_conflicts(db_name, doc_id)

        if len(conflicts) <= 1:
            return conflicts[0] if conflicts else Document(id=doc_id)

        # Build ConflictingState objects
        conflicting_states = []
        for doc in conflicts:
            state = ConflictingState(
                value=doc.data,
                vector_clock=doc.vector_clock or VectorClock(),
                timestamp=datetime.utcnow(),  # CouchDB doesn't store timestamps
                agent_id=doc.data.get("agent_id", "unknown"),
                revision=doc.rev,
            )
            conflicting_states.append(state)

        # Resolve
        resolver = self.conflict_resolver
        if strategy:
            resolver = ConflictResolver(strategy=strategy)

        result = resolver.resolve(conflicting_states)

        # Save resolved document
        resolved_doc = await self.save_document(
            db_name,
            doc_id,
            result.resolved_value,
            vector_clock=result.merged_clock,
            rev=conflicts[0].rev,  # Use winning revision
        )

        # Delete losing revisions
        for doc in conflicts[1:]:
            if doc.rev:
                try:
                    await self._request(
                        "DELETE",
                        f"/{db_name}/{doc_id}",
                        params={"rev": doc.rev},
                    )
                except CouchDBError:
                    pass  # Revision may have been deleted

        logger.info(
            "conflicts_resolved",
            database=db_name,
            doc_id=doc_id,
            num_conflicts=len(conflicts),
            strategy=resolver.strategy.value,
        )

        return resolved_doc

    # Change feed

    async def changes(
        self,
        db_name: str,
        since: str = "now",
        include_docs: bool = True,
        timeout: int = 60000,
    ) -> AsyncIterator[Document]:
        """
        Subscribe to database changes (continuous feed).

        Args:
            db_name: Database name
            since: Starting sequence ID
            include_docs: Include document data
            timeout: Long-poll timeout in ms

        Yields:
            Changed Documents
        """
        params = {
            "feed": "continuous",
            "since": since,
            "include_docs": str(include_docs).lower(),
            "timeout": str(timeout),
        }

        url = urljoin(self.url + "/", f"{db_name}/_changes")

        if not self._session:
            await self.connect()

        async with self._session.get(url, params=params) as response:
            async for line in response.content:
                line = line.decode().strip()
                if not line:
                    continue

                try:
                    change = json.loads(line)
                    if "doc" in change:
                        yield Document.from_couchdb(change["doc"])
                except json.JSONDecodeError:
                    continue

    # Health check

    async def health_check(self) -> Dict[str, Any]:
        """Check CouchDB server health."""
        try:
            result = await self._request("GET", "/")
            return {
                "status": "healthy",
                "version": result.get("version"),
                "vendor": result.get("vendor", {}).get("name"),
            }
        except Exception as e:
            return {
                "status": "unhealthy",
                "error": str(e),
            }
