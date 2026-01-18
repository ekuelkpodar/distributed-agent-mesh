"""
Agents module for distributed agent mesh.

This module provides the core agent implementations:
- Base Agent class with state synchronization
- Capability definitions and matching
- Agent discovery service
- Task coordination and delegation
"""

from agents.agent import Agent
from agents.capability import AgentCapability, CapabilityMatcher
from agents.state import AgentState, AgentStatus
from agents.discovery import DiscoveryService
from agents.task_coordinator import TaskCoordinator, Task, TaskStatus

__all__ = [
    "Agent",
    "AgentCapability",
    "CapabilityMatcher",
    "AgentState",
    "AgentStatus",
    "DiscoveryService",
    "TaskCoordinator",
    "Task",
    "TaskStatus",
]
